#include <AggregateFunctions/AggregateFunctionCount.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Allocator.h>
#include <Common/Exception.h>
#include <Common/TiFlashException.h>
#include <DataTypes/DataTypeNullable.h>
#include <Flash/Coprocessor/AggregationInterpreterHelper.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Coprocessor/DAGUtils.h>
#include <Flash/Coprocessor/InterpreterUtils.h>
#include <Flash/Executor/PipelineExecutorContext.h>
#include <Flash/Pipeline/Schedule/Tasks/Impls/EventTask.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ProcessList.h>
#include <Operators/BlockInputStreamSourceOp.h>
#include <TiDB/Collation/Collator.h>
#include <TiDB/Schema/TiDB.h>
#include <city.h>
#include <common/logger_useful.h>

#include <algorithm>
#include <limits>
#include <map>
#include <new>
#include <sstream>
#include <tuple>
#include <unordered_set>
#include <utility>

#include "../tiflash-bound/BoundDiagnostic.h"
#include "../tiflash-bound/BoundPlan.h"
#include "../tiflash-bound/DagSettings.h"
#include "../tiflash-bound/NativeBlock.h"
#include "../tiflash-bound/RouteLog.h"
#include "../tiflash/BridgeFailure.h"
#include "../tiflash/RetainedTrackerChain.h"
#include "State.h"

namespace DB::TiForthCount
{
namespace
{
UInt32 nativeUnaryValueHash(StringRef bytes)
{
    return static_cast<UInt32>(CityHash_v1_0_2::CityHash64(bytes.data, bytes.size));
}

struct QueryRun
{
    Run & run;
    const PipelineExecutorContext * executor = nullptr;
};
std::mutex queries_mutex;
std::map<const Context *, QueryRun> queries;
std::map<const PipelineExecutorContext *, Run *> executors;

// The registration outlives the native executor and its workers. Legacy
// fixture traces still own their own Run and can only see their own Context.
Run * registeredQuery(const Context & ctx, const PipelineExecutorContext & exec)
{
    if (!TiForthBound::registered(ctx))
        return nullptr;
    std::lock_guard lock(queries_mutex);
    const auto entry = queries.find(&ctx);
    if (entry == queries.end())
        return nullptr;
    auto & query = entry->second;
    if (!query.executor)
    {
        require(executors.emplace(&exec, &query.run).second, "duplicate aggregate executor registration");
        query.executor = &exec;
    }
    require(query.executor == &exec, "aggregate executor belongs to another query");
    return &query.run;
}
Run * registeredExecutor(const PipelineExecutorContext & exec)
{
    std::lock_guard lock(queries_mutex);
    const auto entry = executors.find(&exec);
    return entry == executors.end() ? nullptr : entry->second;
}

using TiForthGroupedCount::RetainedTrackerChain;
struct Origin
{
    MemoryTrackerPtr tracker;
    std::shared_ptr<Audit> audit;
    const PipelineExecutorContext & exec;
    std::optional<RetainedTrackerChain> retained;
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
    std::shared_ptr<Audit> fixture_grants;
    Audit & grantAudit() const { return fixture_grants ? *fixture_grants : *audit; }
#endif

    Origin(MemoryTrackerPtr account, std::shared_ptr<Audit> events, const PipelineExecutorContext & exec_, bool retain)
        : tracker(std::move(account))
        , audit(std::move(events))
        , exec(exec_)
    {
        if (retain)
            retained.emplace(tracker);
    }
};
int allocate(
    void * ptr,
    size_t bytes,
    size_t align,
    size_t charge,
    [[maybe_unused]] uint16_t version,
    [[maybe_unused]] uint16_t site,
    void ** out) noexcept
{
    auto & origin = *static_cast<Origin *>(ptr);
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
    auto & grants = origin.grantAudit();
#endif
    try
    {
        require(charge <= static_cast<size_t>(std::numeric_limits<Int64>::max()), "invalid native charge");
        TemporarilyDisableMemoryTracker tls;
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
        {
            std::lock_guard lock(grants.product_sites_mutex);
            grants.product_sites.try_emplace({version, site});
        }
#endif
        origin.tracker->alloc(static_cast<Int64>(charge));
        try
        {
            *out = bytes ? Allocator<false>().alloc(bytes, align) : reinterpret_cast<void *>(align);
        }
        catch (...)
        {
            origin.tracker->free(charge);
            throw;
        }
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
        grants.grants.fetch_add(1, std::memory_order_relaxed);
        grants.live_grant_bytes.fetch_add(charge, std::memory_order_relaxed);
        {
            std::lock_guard lock(grants.product_sites_mutex);
            auto & scoped = grants.product_sites.at({version, site});
            ++scoped.allocations;
            scoped.admitted += charge;
        }
        if (version == 1 && site >= 0x4f10 && site <= 0x4f13)
            grants.site_grants[site - 0x4f10].fetch_add(1, std::memory_order_relaxed);
#endif
        return 0;
    }
    catch (const TiFlashException & e)
    {
        origin.audit->error = std::current_exception();
        if (e.getError().is(Errors::Coprocessor::MemoryLimitExceeded))
        {
            origin.audit->quota_refused = true;
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
            origin.audit->denied_version = version;
            origin.audit->denied_site = site;
            origin.audit->denied_charge = charge;
            origin.audit->live_at_denial = origin.tracker->get();
            origin.audit->bp_bytes_at_denial = grants.live_grant_bytes.load(std::memory_order_relaxed);
#endif
            return 1;
        }
        return 2;
    }
    catch (...)
    {
        origin.audit->error = std::current_exception();
        return 2;
    }
}
void release(
    void * ptr,
    void * data,
    size_t bytes,
    size_t charge,
    [[maybe_unused]] uint16_t version,
    [[maybe_unused]] uint16_t site) noexcept
{
    auto & origin = *static_cast<Origin *>(ptr);
    TemporarilyDisableMemoryTracker tls;
    if (bytes)
        Allocator<false>().free(data, bytes);
    origin.tracker->free(charge);
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
    auto & grants = origin.grantAudit();
    grants.releases.fetch_add(1, std::memory_order_relaxed);
    grants.live_grant_bytes.fetch_sub(charge, std::memory_order_relaxed);
    {
        std::lock_guard lock(grants.product_sites_mutex);
        auto & scoped = grants.product_sites.at({version, site});
        ++scoped.refunds;
        scoped.refunded += charge;
    }
    if (version == 1 && site >= 0x4f10 && site <= 0x4f13)
        grants.site_releases[site - 0x4f10].fetch_add(1, std::memory_order_relaxed);
    if (std::this_thread::get_id() == origin.audit->last_consumer
        && origin.audit->last_consumer != origin.audit->producer)
    {
        grants.off_thread_keys.fetch_add(version == 1 && site == 0xa628, std::memory_order_relaxed);
        grants.off_thread_counts.fetch_add(version == 1 && site == 0xa627, std::memory_order_relaxed);
    }
#endif
}
bool cancelled(void * ptr) noexcept
{
    return static_cast<const Origin *>(ptr)->exec.isCancelled();
}
void dropOrigin(void * ptr) noexcept
{
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
    std::unique_ptr<Origin> origin(static_cast<Origin *>(ptr));
    origin->grantAudit().origins.fetch_add(1, std::memory_order_relaxed);
#else
    delete static_cast<Origin *>(ptr);
#endif
}

void close(Run & run)
{
    if (run.traced && run.fragment)
        scheduled_count_stats(run.fragment.get(), &run.stats);
    run.fragment.reset();
}
// Report a failed bridge call whose reason (none for a quota refusal) was
// already taken on this thread. The host's own error wins.
[[noreturn]] void failBridge(const Audit & audit, int rc, const char * phase, const std::optional<std::string> & reason)
{
    if (audit.error)
    {
        require((rc == 1) == audit.quota_refused, "bridge lost native error classification");
        std::rethrow_exception(audit.error);
    }
    if (!reason)
        throw std::logic_error(
            "internal error: TiForth COUNT bridge returned " + std::to_string(rc) + " at " + phase
            + " without a reason");
    throw std::runtime_error(
        TiForthBridge::describeFailure(std::string("scheduled grouped COUNT failed at ") + phase, reason));
}
[[noreturn]] void failBridge(Run & run, int rc, const char * phase, const std::optional<std::string> & reason)
{
    run.audit->failure_phase = phase;
    close(run);
    failBridge(*run.audit, rc, phase, reason);
}
void checkBridge(Run & run, int rc, const char * phase)
{
    if (rc == 0)
        return;
    // A quota refusal (1) leaves no bridge reason. Take any other reason on
    // this thread now, even when the host's own error wins below.
    std::optional<std::string> reason;
    if (rc != 1)
        reason = TiForthBridge::takeFailure();
    failBridge(run, rc, phase, reason);
}

// A task holds at most one native input. On cancellation the shared BP
// graph can keep an input past the lifetime of its native Transform.
template <bool count_release>
void dropInput(void * ptr) noexcept
{
    auto & audit = *static_cast<Audit *>(ptr);
    if constexpr (count_release)
        audit.inputs.fetch_add(1, std::memory_order_relaxed);
    audit.pending_input.store(false, std::memory_order_release);
}

void writeInput(Run & run, Block && block, bool transform, TiForthBound::BoundaryLane * lane)
{
    require(
        !run.audit->pending_input.load(std::memory_order_acquire),
        "BP still owns a previous native aggregate input");
    const UInt64 arrived = lane ? lane->arrival() : 0;
    auto owner = std::make_unique<TiForthBound::NativePage>();
    owner->block = std::move(block);
    const auto page = owner->describe(run.input_names, run.prehashed_input, nativeUnaryValueHash, lane);
    owner->release_context = run.audit;
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
    owner->released = dropInput<true>;
#else
    owner->released = lane ? dropInput<true> : dropInput<false>;
#endif
    run.audit->pending_input.store(true, std::memory_order_relaxed);
    owner.release();
    if (lane)
        lane->beforeImport();
    const auto status = transform ? scheduled_count_transform(run.fragment.get(), &page)
                                  : scheduled_count_offer(run.fragment.get(), &page);
    if (lane)
        lane->imported(arrived);
    checkBridge(run, status, transform ? "transform input" : "build input");
}

// A result page's native columns, placed while its bridge batch is alive.
void placeResult(TiForthBound::BoundaryLane * lane, const Block & block, size_t rows)
{
    if (lane)
        lane->written(block.bytes(), rows);
}

class Build final
    : public SinkOp
    , public TiForthBound::Metered
{
    Run & run;

public:
    Build(PipelineExecutorContext & exec, const String & req, Run & run_)
        : SinkOp(exec, req)
        , run(run_)
    {
        boundary = TiForthBound::boundaryLane(run.ctx, run.bound_executor_id, getName(), 0, log);
        if (boundary)
            boundary->attachFragment(run.boundary_receipt);
    }
    String getName() const override { return "TiForthCountBuildSinkOp"; }
    void operatePrefixImpl() override { recordOpen(log); }
    OperatorStatus writeImpl(Block && block) override
    {
        const TiForthBound::BoundaryLane::Call call(boundary.get());
        if (!block)
        {
            checkBridge(run, scheduled_count_seal(run.fragment.get()), "build EOF");
            ++run.seals;
            return OperatorStatus::FINISHED;
        }
        writeInput(run, std::move(block), false, boundary.get());
        return OperatorStatus::NEED_INPUT;
    }
};

#ifdef TIFORTH_SERVER_ADAPTER
enum class CountWorker
{
    Build,
    Merge,
    Result
};

// This identifies the worker making a grant. The allocation retains that
// identity when another worker or the query teardown releases it.
thread_local size_t count_worker = 0;

class CountWorkerScope
{
public:
    CountWorkerScope(size_t lanes, CountWorker phase, size_t lane)
        : previous(std::exchange(count_worker, 1 + lanes * static_cast<size_t>(phase) + lane))
    {}
    ~CountWorkerScope() { count_worker = previous; }
    CountWorkerScope(const CountWorkerScope &) = delete;
    CountWorkerScope & operator=(const CountWorkerScope &) = delete;

private:
    const size_t previous;
};

struct ParallelCountOrigin
{
    struct Charge
    {
        std::atomic<size_t> granted = 0;
        std::atomic<size_t> refunded = 0;
    };

    ParallelCountOrigin(PipelineExecutorContext & exec_, const Context & ctx_, const LoggerPtr & log_, size_t lanes_)
        : tracker(exec_.getMemoryTracker())
        , exec(exec_)
        , ctx(ctx_)
        , log(log_)
        , lanes(lanes_)
        , charges(std::make_unique<Charge[]>(1 + 3 * lanes))
    {}

    MemoryTrackerPtr tracker;
    const PipelineExecutorContext & exec;
    const Context & ctx;
    const LoggerPtr log;
    const size_t lanes;
    std::unique_ptr<Charge[]> charges;
    std::mutex error_mutex;
    std::exception_ptr error;
};

struct CountGrant
{
    size_t worker;
    size_t prefix;
};

size_t grantPrefix(size_t alignment)
{
    return std::max(alignment, sizeof(CountGrant));
}

int allocateParallel(
    void * ptr,
    size_t bytes,
    size_t alignment,
    size_t charge,
    uint16_t,
    uint16_t,
    void ** out) noexcept
{
    auto & origin = **static_cast<std::shared_ptr<ParallelCountOrigin> *>(ptr);
    try
    {
        const auto prefix = grantPrefix(alignment);
        require(count_worker <= 3 * origin.lanes, "invalid COUNT memory worker");
        require(
            prefix <= std::numeric_limits<size_t>::max() - bytes
                && charge <= static_cast<size_t>(std::numeric_limits<Int64>::max())
                && prefix <= static_cast<size_t>(std::numeric_limits<Int64>::max()) - charge,
            "invalid parallel COUNT allocation");
        TemporarilyDisableMemoryTracker tls;
        const auto charged = static_cast<Int64>(charge + prefix);
        origin.tracker->alloc(charged);
        try
        {
            auto * base = static_cast<char *>(
                Allocator<false>().alloc(bytes + prefix, std::max(alignment, alignof(CountGrant))));
            auto * data = base + prefix;
            new (data - sizeof(CountGrant)) CountGrant{count_worker, prefix};
            *out = data;
        }
        catch (...)
        {
            origin.tracker->free(charged);
            throw;
        }
        origin.charges[count_worker].granted.fetch_add(charged, std::memory_order_relaxed);
        return 0;
    }
    catch (...)
    {
        const auto error = std::current_exception();
        {
            std::lock_guard lock(origin.error_mutex);
            if (!origin.error)
                origin.error = error;
        }
        try
        {
            std::rethrow_exception(error);
        }
        catch (const TiFlashException & ex)
        {
            return ex.getError().is(Errors::Coprocessor::MemoryLimitExceeded) ? 1 : 2;
        }
        catch (...)
        {
            return 2;
        }
    }
}

void releaseParallel(
    void * ptr,
    void * data,
    size_t bytes,
    size_t charge,
    uint16_t,
    uint16_t) noexcept
{
    auto & origin = **static_cast<std::shared_ptr<ParallelCountOrigin> *>(ptr);
    auto * payload = static_cast<char *>(data);
    const auto grant = *reinterpret_cast<const CountGrant *>(payload - sizeof(CountGrant));
    auto * base = payload - grant.prefix;
    TemporarilyDisableMemoryTracker tls;
    Allocator<false>().free(base, bytes + grant.prefix);
    const auto charged = static_cast<Int64>(charge + grant.prefix);
    origin.tracker->free(charged);
    origin.charges[grant.worker].refunded.fetch_add(charged, std::memory_order_relaxed);
}

bool cancelledParallel(void * ptr) noexcept
{
    return (*static_cast<std::shared_ptr<ParallelCountOrigin> *>(ptr))->exec.isCancelled();
}

void releaseParallelOrigin(void * ptr) noexcept
{
    std::unique_ptr<ParallelCountOrigin> origin(static_cast<ParallelCountOrigin *>(ptr));
    static constexpr const char * phases[] = {"build", "merge", "result"};
    try
    {
        for (size_t worker = 1; worker < 1 + 3 * origin->lanes; ++worker)
        {
            const auto granted = origin->charges[worker].granted.load(std::memory_order_relaxed);
            if (granted)
                LOG_TRACE(
                    origin->log,
                    "TiForth COUNT memory phase={} lane={} granted={} refunded={}",
                    phases[(worker - 1) / origin->lanes],
                    (worker - 1) % origin->lanes,
                    granted,
                    origin->charges[worker].refunded.load(std::memory_order_relaxed));
        }
    }
    catch (...)
    {}
}

void dropParallelHandle(void * ptr) noexcept
{
    delete static_cast<std::shared_ptr<ParallelCountOrigin> *>(ptr);
}

std::exception_ptr parallelError(ParallelCountOrigin & origin)
{
    std::lock_guard account(origin.error_mutex);
    return origin.error;
}

int reportParallelCondition(
    void * state,
    bool warning,
    uint16_t code,
    const char *,
    const char * message,
    size_t size) noexcept
{
    auto & origin = *static_cast<ParallelCountOrigin *>(state);
    try
    {
        const String text(message, size);
        if (!warning)
            throw DB::Exception(text, code);
        tipb::Error condition;
        condition.set_code(code);
        TiForthBound::setWireMessage(condition, text);
        origin.ctx.getDAGContext()->appendWarning(condition);
        return 0;
    }
    catch (...)
    {
        std::lock_guard account(origin.error_mutex);
        if (!origin.error)
            origin.error = std::current_exception();
        return 1;
    }
}

// As failBridge, for a multi-lane fragment.
[[noreturn]] void failParallel(
    const Run & run, int status, const char * phase, const std::optional<std::string> & reason)
{
    std::exception_ptr error;
    if (run.parallel_origin)
        error = parallelError(*static_cast<ParallelCountOrigin *>(run.parallel_origin));
    if (error)
        std::rethrow_exception(error);
    if (!reason)
        throw std::logic_error(
            "internal error: TiForth multi-lane COUNT bridge returned " + std::to_string(status) + " at " + phase
            + " without a reason");
    throw std::runtime_error(
        TiForthBridge::describeFailure(std::string("scheduled multi-lane COUNT failed at ") + phase, reason));
}

void checkParallel(const Run & run, int status, const char * phase)
{
    if (status == 0)
        return;
    // As in checkBridge: a quota refusal (1) leaves no bridge reason.
    std::optional<std::string> reason;
    if (status != 1)
        reason = TiForthBridge::takeFailure();
    failParallel(run, status, phase, reason);
}

class ParallelBuild final
    : public SinkOp
    , public TiForthBound::Metered
{
public:
    ParallelBuild(PipelineExecutorContext & exec, const String & req, Run & run_, size_t lane_)
        : SinkOp(exec, req)
        , run(run_)
        , lane(lane_)
    {
        boundary = TiForthBound::boundaryLane(run.ctx, run.bound_executor_id, getName(), lane, log);
        if (boundary)
            boundary->attachFragment(run.boundary_receipt);
    }

    String getName() const override { return "TiForthCountBuildSinkOp"; }
    void operatePrefixImpl() override { recordOpen(log); }

    OperatorStatus writeImpl(Block && block) override
    {
        const CountWorkerScope worker(run.parallel_inputs, CountWorker::Build, lane);
        const TiForthBound::BoundaryLane::Call call(boundary.get());
        if (!block)
        {
            checkParallel(run, scheduled_count_parallel_offer(run.parallel_fragment.get(), lane, nullptr), "build EOF");
            return OperatorStatus::FINISHED;
        }
        auto * metered = boundary.get();
        const UInt64 arrived = metered ? metered->arrival() : 0;
        auto owner = std::make_unique<TiForthBound::NativePage>();
        owner->block = std::move(block);
        const auto page = owner->describe(run.input_names, run.prehashed_input, nativeUnaryValueHash, metered);
        owner.release();
        if (metered)
            metered->beforeImport();
        const int status = scheduled_count_parallel_offer(run.parallel_fragment.get(), lane, &page);
        if (metered)
            metered->imported(arrived);
        checkParallel(run, status, "build input");
        return OperatorStatus::NEED_INPUT;
    }

private:
    Run & run;
    const size_t lane;
};

class ParallelMergeTask final : public EventTask
{
public:
    ParallelMergeTask(
        PipelineExecutorContext & exec,
        const String & req,
        const EventPtr & event,
        Run & run_,
        size_t partition_)
        : EventTask(exec, req, event)
        , run(run_)
        , partition(partition_)
    {}

protected:
    ExecTaskStatus executeImpl() override
    {
        if (TiForthBound::routeReceipt(run.ctx))
        {
            Poco::JSON::Object record;
            record.set("host", "tiflash");
            record.set("stmt", TiForthBound::routeStatement(run.ctx));
            record.set("plan_id", run.bound_executor_id);
            record.set("operator", "Aggregation");
            record.set("engine", "tiforth");
            record.set("switch", "on");
            std::ostringstream line;
            record.stringify(line);
            TiForthBound::probeRecord(line.str());
            LOG_INFO(run.ctx.getDAGContext()->log, "TiForth executor route {}", line.str());
        }
        const CountWorkerScope worker(run.parallel_inputs, CountWorker::Merge, partition);
        checkParallel(run, scheduled_count_parallel_merge(run.parallel_fragment.get(), partition), "merge");
        return ExecTaskStatus::FINISHED;
    }

private:
    Run & run;
    const size_t partition;
};

class ParallelMergeEvent final : public Event
{
public:
    ParallelMergeEvent(PipelineExecutorContext & exec, const String & req, Run & run_)
        : Event(exec, req)
        , run(run_)
    {}

protected:
    void scheduleImpl() override
    {
        for (size_t partition = 0; partition < run.parallel_outputs; ++partition)
            addTask(
                std::make_unique<ParallelMergeTask>(
                    exec_context,
                    log->identifier(),
                    shared_from_this(),
                    run,
                    partition));
    }

    void finishImpl() override
    {
        if (!exec_context.isCancelled())
            checkParallel(run, scheduled_count_parallel_publish(run.parallel_fragment.get()), "publish");
    }

private:
    Run & run;
};
#endif

bool isProjection(const ExpressionActionsPtr & actions)
{
    return actions && !actions->getActions().empty()
        && std::all_of(actions->getActions().begin(), actions->getActions().end(), [](const auto & action) {
            return action.type == ExpressionAction::PROJECT || action.type == ExpressionAction::REMOVE_COLUMN
                || action.type == ExpressionAction::COPY_COLUMN;
        });
}

ColumnPtr materialize(const BoundFlashOutput & input, const DataTypePtr & type, size_t rows)
{
    auto result = type->createColumn();
    // Grouping keys arrive at their declared width and COUNT values as 64-bit
    // words. Both are copied into the native ColumnVector in bulk, nulls included.
    if (TiForthBound::appendIntegers(input, *result, rows))
        return result;
    const bool unsigned_type = removeNullable(type)->isUnsignedInteger();
    const auto valid = [&](size_t row) {
        return !input.validity || (input.validity[row / 8] & (1 << (row % 8)));
    };
    for (size_t row = 0; row < rows; ++row)
    {
        if (!valid(row + input.valid_offset))
        {
            result->insertDefault();
            continue;
        }
        if (auto value = TiForthBound::integerField(input, row))
        {
            if (unsigned_type && value->getType() == Field::Types::Int64)
                value = Field(static_cast<UInt64>(value->get<Int64>()));
            result->insert(*value);
            continue;
        }
        if (auto value = TiForthBound::decimalField(input, type, row))
        {
            result->insert(*value);
            continue;
        }
        switch (input.kind)
        {
            case 3:
                result->insert(Field(static_cast<const Float64 *>(input.values)[row]));
                break;
            case 12:
                result->insert(Field(static_cast<Float64>(static_cast<const Float32 *>(input.values)[row])));
                break;
            case 4: {
                const auto start = input.offsets[row], end = input.offsets[row + 1];
                result->insert(Field(String(static_cast<const char *>(input.values) + start, end - start)));
                break;
            }
            default:
                throw std::logic_error("invalid physical HashAgg output column");
        }
    }
    return result;
}

#ifdef TIFORTH_SERVER_ADAPTER
class ParallelResult final
    : public SourceOp
    , public TiForthBound::Metered
{
public:
    ParallelResult(PipelineExecutorContext & exec, const String & req, Run & run_, size_t lane_)
        : SourceOp(exec, req)
        , run(run_)
        , lane(lane_)
    {
        header = run.aggregate_header;
        boundary = TiForthBound::boundaryLane(run.ctx, run.bound_executor_id, getName(), lane, log);
        if (boundary)
            boundary->attachFragment(run.boundary_receipt);
    }

    String getName() const override { return "TiForthCountConvergentSourceOp"; }
    void operatePrefixImpl() override { recordOpen(log); }

    OperatorStatus readImpl(Block & block) override
    {
        const TiForthBound::BoundaryLane::Call call(boundary.get());
        CountPage page{};
        page.boundary = boundary ? boundary->bridge() : nullptr;
        const CountWorkerScope worker(run.parallel_inputs, CountWorker::Result, lane);
        const int status = scheduled_count_parallel_read(run.parallel_fragment.get(), lane, &page);
        if (status == 3)
            return OperatorStatus::HAS_OUTPUT;
        checkParallel(run, status, "result source");
        std::unique_ptr<void, decltype(&scheduled_count_drop_page)> owner(page.handle, scheduled_count_drop_page);
        require(owner && page.rows && page.width == header.columns(), "invalid parallel COUNT result page");
        Columns columns(page.width);
        for (size_t slot = 0; slot < page.width; ++slot)
            columns[slot] = materialize(page.columns[slot], header.getByPosition(slot).type, page.rows);
        block = header.cloneWithColumns(std::move(columns));
        placeResult(boundary.get(), block, page.rows);
        return OperatorStatus::HAS_OUTPUT;
    }

private:
    Run & run;
    const size_t lane;
};
#endif

class Result final
    : public SourceOp
    , public TiForthBound::Metered
{
    Run & run;
    size_t key_output = 0;

public:
    Result(PipelineExecutorContext & exec, const String & req, Run & run_)
        : SourceOp(exec, req)
        , run(run_)
    {
        // This native source is the sole owner of the bound result header.
        header = std::move(run.aggregate_header);
        boundary = TiForthBound::boundaryLane(run.ctx, run.bound_executor_id, getName(), 0, log);
        if (boundary)
            boundary->attachFragment(run.boundary_receipt);
    }
    // Pure column actions preserve ownership. Apply them once to the header,
    // then emit native key and count columns in the resulting physical slots.
    bool project(const ExpressionActionsPtr & actions)
    {
        if (!isProjection(actions) || !run.scalar_count_layout)
            return false;
        Block projected = header;
        actions->execute(projected);
        if (projected.columns() != 2)
            return false;
        const auto & key = header.getByPosition(key_output).column;
        const auto & count = header.getByPosition(1 - key_output).column;
        const size_t index = size_t(projected.getByPosition(0).column != key);
        if (!key || !count || projected.getByPosition(index).column != key
            || projected.getByPosition(1 - index).column != count)
            return false;
        header = std::move(projected);
        key_output = index;
        return true;
    }
    bool projectFinal(const ExpressionActionsPtr & actions)
    {
        if (!project(actions))
            return false;
        run.folded_final_projection = true;
        return true;
    }
    String getName() const override { return "TiForthCountConvergentSourceOp"; }
    void operatePrefixImpl() override { recordOpen(log); }
    OperatorStatus readImpl(Block & block) override
    {
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
        if (run.output_pressure_page == run.produced_pages + 1)
        {
            auto tracker = run.ctx.getProcessListElement()->getMemoryTrackerPtr();
            run.output_pressure_limit = tracker->get() + run.output_pressure_allowance;
            tracker->setLimit(run.output_pressure_limit);
        }
#endif
        const TiForthBound::BoundaryLane::Call call(boundary.get());
        CountPage page{};
        page.boundary = boundary ? boundary->bridge() : nullptr;
        const int rc = scheduled_count_read(run.fragment.get(), &page);
        if (rc == 3)
        {
            require(run.final_source_page == run.produced_pages, "EOF disagrees with the final BP source page");
            close(run);
            return OperatorStatus::HAS_OUTPUT;
        }
        checkBridge(run, rc, "result source");
        std::unique_ptr<void, decltype(&scheduled_count_drop_page)> owner(page.handle, scheduled_count_drop_page);
        require(page.rows && owner, "empty Rust output page");
        require(page.width == header.columns(), "native HashAgg output width changed");
        Columns columns(page.width);
        for (size_t slot = 0; slot < page.width; ++slot)
        {
            const auto native_slot = run.scalar_count_layout ? (slot == 0 ? key_output : 1 - key_output) : slot;
            columns[native_slot] = materialize(page.columns[slot], header.getByPosition(native_slot).type, page.rows);
        }
        block = header.cloneWithColumns(std::move(columns));
        placeResult(boundary.get(), block, page.rows);
        require(!run.final_source_page, "BP produced a second terminal result page");
        ++run.produced_pages;
        if (page.eof_after)
            run.final_source_page = run.produced_pages;
        if (run.produced_pages == run.retain_page)
        {
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
            run.audit->producer = std::this_thread::get_id();
#endif
            require(run.scalar_count_layout, "retained probe requires a scalar grouping key and COUNT");
            run.retained.reset(scheduled_count_retain(page.handle));
            if (!run.retained)
                throw std::runtime_error(TiForthBridge::failureMessage("retained Arrow output missing"));
        }
        return OperatorStatus::HAS_OUTPUT;
    }
};

using FragmentPtr = std::unique_ptr<CountFragment, decltype(&scheduled_count_drop)>;

// One lane's local fragment, constructed before the transform's route is
// committed, with the audit its native allocator charges.
struct TransformLane
{
    FragmentPtr fragment{nullptr, scheduled_count_drop};
    std::shared_ptr<Audit> audit = std::make_shared<Audit>();
};

class AggregateTransform final
    : public TransformOp
    , public TiForthBound::Metered
{
    Run run;
    CountExecution execution;
    bool scalar;

public:
    AggregateTransform(
        PipelineExecutorContext & exec,
        const String & req,
        const Context & ctx,
        const Block & result,
        const Names & input,
        const ColumnNumbers & prehashed_input,
        TransformLane && lane,
        CountExecution execution_,
        bool scalar_,
        const String & executor_id,
        size_t index,
        const std::shared_ptr<TiForthBound::FragmentBoundaryReceipt> & receipt)
        : TransformOp(exec, req)
        , run(ctx, true, false, 0)
        , execution(execution_)
        , scalar(scalar_)
    {
        boundary = TiForthBound::boundaryLane(ctx, executor_id, getName(), index, log);
        if (boundary)
            boundary->attachFragment(receipt);
        run.input_names = input;
        run.prehashed_input = prehashed_input;
        run.aggregate_header = result;
        run.audit = std::move(lane.audit);
        run.fragment = std::move(lane.fragment);
    }

    void operatePrefixImpl() override { recordOpen(log); }

    String getName() const override
    {
        if (scalar)
            return "TiForthScalarAggLocal";
        return execution == CountExecution::Streaming ? "TiForthHashAggForceStreaming" : "TiForthHashAggLocal";
    }

protected:
    void transformHeaderImpl(Block & header_) override { header_ = run.aggregate_header; }

    OperatorStatus transformImpl(Block & block) override
    {
        const TiForthBound::BoundaryLane::Call call(boundary.get());
        if (block)
        {
            writeInput(run, std::move(block), !scalar, boundary.get());
            if (scalar)
                return OperatorStatus::NEED_INPUT;
        }
        else if (scalar)
        {
            checkBridge(run, scheduled_count_seal(run.fragment.get()), "local scalar EOF");
            checkBridge(run, scheduled_count_merge(run.fragment.get()), "local scalar convergence");
            scalar_reading = true;
        }
        else
            checkBridge(run, scheduled_count_transform(run.fragment.get(), nullptr), "transform EOF");
        return tryOutputImpl(block);
    }

    OperatorStatus tryOutputImpl(Block & block) override
    {
        if (!run.fragment)
        {
            block = {};
            return OperatorStatus::HAS_OUTPUT;
        }
        if (scalar && !scalar_reading)
            return OperatorStatus::NEED_INPUT;
        const TiForthBound::BoundaryLane::Call call(boundary.get());
        CountPage page{};
        page.boundary = boundary ? boundary->bridge() : nullptr;
        const auto status = scheduled_count_read(run.fragment.get(), &page);
        if (status == 4)
            return OperatorStatus::NEED_INPUT;
        if (status == count_transform_cancelled)
        {
            block = {};
            close(run);
            return OperatorStatus::CANCELLED;
        }
        if (status == 3)
        {
            block = {};
            close(run);
            return OperatorStatus::HAS_OUTPUT;
        }
        checkBridge(run, status, "transform result");
        std::unique_ptr<void, decltype(&scheduled_count_drop_page)> owner(page.handle, scheduled_count_drop_page);
        const auto & header_ = run.aggregate_header;
        require(owner && page.rows && page.width == header_.columns(), "invalid native aggregation transform page");
        Columns columns(page.width);
        for (size_t slot = 0; slot < page.width; ++slot)
            columns[slot] = materialize(page.columns[slot], header_.getByPosition(slot).type, page.rows);
        block = header_.cloneWithColumns(std::move(columns));
        placeResult(boundary.get(), block, page.rows);
        if (exec_context.isCancelled())
        {
            block = {};
            close(run);
            return OperatorStatus::CANCELLED;
        }
        return OperatorStatus::HAS_OUTPUT;
    }

private:
    bool scalar_reading = false;
};

Run * bound(PipelineExecutorContext & exec, const AggregateContext * aggregate)
{
    auto * run = registeredExecutor(exec);
    if (!run)
        run = active.load();
    if (!run)
        return nullptr;
    if (run->exec == &exec && run->aggregate == aggregate)
        return run;
    std::lock_guard lock(run->branches_mutex);
    const auto it = run->branches.find(aggregate);
    return it != run->branches.end() && it->second->exec == &exec ? it->second.get() : nullptr;
}
std::optional<size_t> projectBuildKey(
    const Run * run, const Context & ctx, PipelineExecGroupBuilder & group,
    const ExpressionActionsPtr & actions, const Names & keys, Block & projected)
{
    if (!run || &run->ctx != &ctx || !run->enabled || keys.size() != 1 || !isProjection(actions))
        return {};
    const Block input = group.getCurrentHeader();
    if (!input.has(keys.front()))
        return {};
    const auto slot = input.getPositionByName(keys.front());
    projected = input;
    actions->execute(projected);
    if (projected.columns() != 1 || !projected.has(keys.front()))
        return {};
    const auto & from = input.getByPosition(slot);
    const auto & to = projected.getByName(keys.front());
    if (!from.column || from.column != to.column || !from.type->equals(*to.type))
        return {};
    return slot;
}
constexpr int32_t binary_collation = TiDB::ITiDBCollator::BINARY;

int32_t boundCollation(TiDB::TiDBCollatorPtr collator)
{
    // Native descriptors carry a collator only in the new TiDB collation mode.
    return collator ? -collator->getCollatorId() : binary_collation;
}

std::optional<BoundFlashType> nativeType(const DataTypePtr & type, int32_t collation)
{
    const auto inner = removeNullable(type);
    const int32_t flags = (type->isNullable() ? 0 : TiDB::ColumnFlagNotNull)
        | (inner->isUnsignedInteger() ? TiDB::ColumnFlagUnsigned : 0);
    int32_t tp;
    switch (inner->getTypeId())
    {
        case TypeIndex::Int8: case TypeIndex::UInt8: tp = TiDB::TypeTiny; break;
        case TypeIndex::Int16: case TypeIndex::UInt16: tp = TiDB::TypeShort; break;
        case TypeIndex::Int32: case TypeIndex::UInt32: tp = TiDB::TypeLong; break;
        case TypeIndex::Int64: case TypeIndex::UInt64: tp = TiDB::TypeLongLong; break;
        case TypeIndex::Float32: tp = TiDB::TypeFloat; break;
        case TypeIndex::Float64: tp = TiDB::TypeDouble; break;
        case TypeIndex::MyDate:
        case TypeIndex::MyDateTime:
            // Native GROUP BY compares packed civil words. Carry those words
            // losslessly, including values already materialized by the host.
            return BoundFlashType{TiDB::TypeLongLong, flags | TiDB::ColumnFlagUnsigned, -1, -1, 0, 0};
        case TypeIndex::String:
            return BoundFlashType{TiDB::TypeVarString, flags, -1, 0, collation, 0};
        case TypeIndex::Decimal32: case TypeIndex::Decimal64: case TypeIndex::Decimal128: case TypeIndex::Decimal256:
            return BoundFlashType{TiDB::TypeNewDecimal, flags,
                static_cast<int32_t>(getDecimalPrecision(*inner, 0)), static_cast<int32_t>(getDecimalScale(*inner, 0)),
                0, 0};
        case TypeIndex::Nothing: tp = TiDB::TypeNull; break;
        default: return {};
    }
    return BoundFlashType{tp, flags, -1, -1, 0, 0};
}

// A capability TiFlash runs but this adapter or TiForth does not bind, found
// before the aggregate's route is committed. It never fails the statement:
// the binding entry catches it, records the inventory code and the cause
// "<source>: <text>" on the native route record, and the aggregate runs
// natively. binding_gate.py (TiForth CI) checks that every raising function
// runs before the route is committed.
struct BindingDecline : std::exception
{
    BindingDecline(const char * code_, String source_, String text_)
        : code(code_)
        , source(std::move(source_))
        , text(std::move(text_))
    {}
    const char * what() const noexcept override
    {
        return "TiForth aggregate binding decline escaped its route decision";
    }
    const char * code;
    String source, text;
};

void declineBinding(bool condition, const char * code, const char * reason)
{
    if (!condition)
        throw BindingDecline(code, "tiflash_aggregate_binding", reason);
}

// A contract between TiFlash's planner and this adapter that does not hold.
// It is not a missing capability, so neither a decline nor a SQL rejection:
// an internal error that names the check.
void bindingInvariant(bool condition, const char * check)
{
    if (!condition)
        throw std::logic_error(String("internal error: TiForth aggregate binding: ") + check);
}

std::optional<String> countName(const tipb::Expr & expr, const Block & original_input)
{
    Names names;
    TiDB::TiDBCollators collators;
    for (const auto & arg : expr.children())
    {
        // The native analyzer assigns names for constants and computed
        // arguments. Bind those by descriptor order when it is unambiguous.
        if (arg.tp() != tipb::ColumnRef)
            return {};
        const auto slot = decodeDAGInt64(arg.val());
        bindingInvariant(slot >= 0 && size_t(slot) < original_input.columns(), "an invalid native COUNT slot");
        const auto & field = original_input.getByPosition(slot);
        if (!expr.has_distinct() && expr.children_size() == 1 && !field.type->isNullable())
            return genFuncString("count", {}, {});
        names.push_back(field.name);
        collators.push_back(removeNullable(field.type)->isString() ? getCollatorFromExpr(arg) : nullptr);
    }
    return genFuncString(expr.has_distinct() ? "uniqExact" : "count", names, collators);
}

// TiDB describes the final stage of an MPP COUNT as a SUM over its
// non-null signed BIGINT subtotal. Ordinary SQL SUM has a different
// result contract, including nullable or DECIMAL output.
std::optional<size_t> finalCountDescriptor(
    const tipb::Expr & expr, const Block & original_input, const AggregateDescriptions & aggregates, bool grouped)
{
    const auto signed_count = [](const tipb::FieldType & field) {
        return field.tp() == TiDB::TypeLongLong
            && (field.flag() & TiDB::ColumnFlagNotNull)
            && !(field.flag() & TiDB::ColumnFlagUnsigned);
    };
    if (expr.tp() != tipb::Sum || !expr.has_aggfuncmode() || expr.aggfuncmode() != tipb::AggFunctionMode::FinalMode
        || expr.has_distinct() || expr.order_by_size() != 0 || expr.children_size() != 1
        || !expr.has_field_type() || !signed_count(expr.field_type()))
        return {};
    const auto & argument = expr.children(0);
    if (argument.tp() != tipb::ColumnRef || !argument.has_field_type() || !signed_count(argument.field_type()))
        return {};
    const auto slot = decodeDAGInt64(argument.val());
    if (slot < 0 || size_t(slot) >= original_input.columns())
        return {};
    const auto & subtotal = original_input.getByPosition(slot);
    if (subtotal.type->getTypeId() != TypeIndex::Int64)
        return {};

    const String native_name = grouped ? "sumWithOverflow" : "countSecondStage";
    const auto name = genFuncString(native_name, {subtotal.name}, {nullptr});
    const auto descriptor = std::find_if(aggregates.begin(), aggregates.end(), [&](const auto & candidate) {
        return candidate.column_name == name && candidate.function->getName() == native_name
            && candidate.function->getReturnType()->getTypeId() == TypeIndex::Int64;
    });
    if (descriptor == aggregates.end())
        return {};
    return descriptor - aggregates.begin();
}

bool valueSumDescriptor(const AggregateDescription & descriptor)
{
    const auto name = descriptor.function->getName();
    const auto result = removeNullable(descriptor.function->getReturnType());
    return (name == "sum" || name == "sumWithOverflow")
        && (result->isDecimal() || result->getTypeId() == TypeIndex::Int64 || result->getTypeId() == TypeIndex::UInt64);
}

bool hasUnboundFinalSum(
    const tipb::Aggregation & original,
    const Block & original_input,
    const AggregateDescriptions & aggregates,
    const Names * aggregate_call_names)
{
    for (int i = 0; i < original.agg_func_size(); ++i)
    {
        const auto & expr = original.agg_func(i);
        if (expr.tp() != tipb::Sum || !expr.has_aggfuncmode() || expr.aggfuncmode() != tipb::AggFunctionMode::FinalMode
            || finalCountDescriptor(expr, original_input, aggregates, original.group_by_size() != 0))
            continue;
        if (!aggregate_call_names || size_t(i) >= aggregate_call_names->size())
            return true;
        const auto & name = (*aggregate_call_names)[i];
        const auto descriptor = std::find_if(aggregates.begin(), aggregates.end(),
            [&](const auto & candidate) { return candidate.column_name == name; });
        if (descriptor == aggregates.end() || !valueSumDescriptor(*descriptor))
            return true;
    }
    return false;
}

std::vector<CountCall> bindAggregates(
    const tipb::Aggregation & original, const Block & original_input, const Block & input,
    const Names & keys, const AggregateDescriptions & aggregates, const KeyRefAggFuncMap & key_aliases,
    const AggFuncRefKeyMap & aliases, bool final, const Names * aggregate_call_names,
    std::vector<int32_t> & argument_collations)
{
    bindingInvariant(!aggregate_call_names || aggregate_call_names->size() == size_t(original.agg_func_size()),
        "a different number of native aggregate calls");
    const auto find_descriptor = [&](const String & name) -> std::optional<size_t> {
        const auto match = std::find_if(aggregates.begin(), aggregates.end(),
            [&](const auto & desc) { return desc.column_name == name; });
        if (match == aggregates.end())
            return {};
        return size_t(match - aggregates.begin());
    };
    // The planner names each call's descriptor: one it did not create breaks
    // the contract.
    const auto descriptor_index = [&](const String & name) {
        const auto index = find_descriptor(name);
        bindingInvariant(index.has_value(), "a missing native aggregate descriptor");
        return *index;
    };
    std::vector<std::optional<CountCall>> bound(aggregates.size());
    const auto bind_first_row = [&](size_t index) {
        const auto & desc = aggregates[index];
        declineBinding(desc.function->getName() == "first_row" && desc.arguments.size() == 1,
            "F23", "an unsupported native FIRST_ROW descriptor");
        bound[index] = CountCall{CountKind::FirstRow, desc.arguments.data(), 1};
    };
    std::unordered_set<String> used_aliases;
    size_t count_exprs = 0;
    for (const auto & expr : original.agg_func())
        count_exprs += expr.tp() == tipb::Count;

    const auto mode = final ? tipb::AggFunctionMode::CompleteMode : tipb::AggFunctionMode::Partial1Mode;
    size_t ordinal = 0;
    for (int call_index = 0; call_index < original.agg_func_size(); ++call_index)
    {
        const auto & expr = original.agg_func(call_index);
        const auto * native_name = aggregate_call_names ? &aggregate_call_names->at(call_index) : nullptr;
        if (final)
        {
            if (const auto index = finalCountDescriptor(expr, original_input, aggregates, !keys.empty()))
            {
                const auto & arguments = aggregates[*index].arguments;
                declineBinding(arguments.size() == 1
                        && input.getByPosition(arguments.front()).type->getTypeId() == TypeIndex::Int64,
                    "F21", "an invalid signed COUNT subtotal");
                bound[*index] = CountCall{CountKind::Subtotal, arguments.data(), arguments.size()};
                ++ordinal;
                continue;
            }
        }

        if (native_name && expr.tp() == tipb::Sum)
        {
            const auto index = descriptor_index(*native_name);
            const auto & desc = aggregates[index];
            declineBinding(!expr.has_distinct() && expr.order_by_size() == 0 && expr.children_size() == 1
                    && expr.aggfuncmode() != tipb::AggFunctionMode::DedupMode
                    && valueSumDescriptor(desc) && desc.arguments.size() == 1,
                "F23", "a SUM declaration without the native value carrier");
            const auto argument = removeNullable(input.getByPosition(desc.arguments.front()).type);
            const auto result = removeNullable(desc.function->getReturnType());
            if (result->isDecimal())
            {
                const auto output_type = nativeType(desc.function->getReturnType(), binary_collation);
                declineBinding(argument->isDecimal() && output_type.has_value(),
                    "F23", "a DECIMAL SUM with a different input carrier");
                bound[index] = CountCall{CountKind::DecimalSum, desc.arguments.data(), 1, *output_type};
            }
            else
            {
                declineBinding(argument->isInteger() && argument->isUnsignedInteger() == result->isUnsignedInteger(),
                    "F23", "a BIGINT SUM with a different input carrier");
                bound[index] = CountCall{CountKind::SumInt, desc.arguments.data(), 1};
            }
            continue;
        }
        if (native_name && (expr.tp() == tipb::Min || expr.tp() == tipb::Max))
        {
            const size_t index = descriptor_index(*native_name);
            const auto & desc = aggregates[index];
            const bool is_min = expr.tp() == tipb::Min;
            declineBinding(!expr.has_distinct() && expr.order_by_size() == 0
                    && expr.aggfuncmode() != tipb::AggFunctionMode::DedupMode
                    && expr.children_size() == 1 && desc.arguments.size() == 1
                    && desc.function->getName() == (is_min ? "min" : "max"),
                "F23", "an unsupported native MIN/MAX descriptor");
            // The partial, final and complete MIN/MAX state has the same value
            // type, and TiForth orders exactly the values the bridge carries:
            // integers, strings under their collation, FLOAT and DOUBLE,
            // DECIMAL of any width by value (as working words), and DATE and
            // DATETIME by their packed civil words, as native MIN/MAX does.
            const auto type = removeNullable(input.getByPosition(desc.arguments.front()).type);
            const auto id = type->getTypeId();
            declineBinding((type->isInteger() || type->isString() || type->isDecimal() || id == TypeIndex::Float32
                               || id == TypeIndex::Float64 || id == TypeIndex::MyDate || id == TypeIndex::MyDateTime)
                    && type->equals(*removeNullable(desc.function->getReturnType())),
                "F23", "a MIN/MAX value without a bound native ordering");
            if (type->isString())
                argument_collations[index] = boundCollation(getCollatorFromExpr(expr.children(0)));
            const auto kind = is_min ? CountKind::Min : CountKind::Max;
            declineBinding(!bound[index] || bound[index]->kind == kind,
                "F23", "deduplicated native MIN/MAX descriptors with different operations");
            bound[index] = CountCall{kind, desc.arguments.data(), 1};
            continue;
        }

        if (native_name && expr.tp() == tipb::First && aliases.find(*native_name) == aliases.end())
        {
            declineBinding(!expr.has_distinct() && expr.order_by_size() == 0 && expr.children_size() == 1
                    && expr.aggfuncmode() != tipb::AggFunctionMode::DedupMode,
                "F23", "an unsupported native FIRST_ROW declaration");
            bind_first_row(descriptor_index(*native_name));
            continue;
        }

        if (native_name && expr.tp() == tipb::ApproxCountDistinct)
        {
            const auto index = descriptor_index(*native_name);
            const auto & desc = aggregates[index];
            declineBinding(!expr.has_distinct() && expr.order_by_size() == 0 && expr.children_size() == 1
                    && expr.aggfuncmode() != tipb::AggFunctionMode::DedupMode
                    && desc.function->getName() == "uniqRawRes" && desc.arguments.size() == 1,
                "F23", "a raw approximate DISTINCT call without its native unary value");
            declineBinding(removeNullable(input.getByPosition(desc.arguments.front()).type)->isString()
                    && !getCollatorFromExpr(expr.children(0)) && desc.function->getReturnType()->isString(),
                "F23", "a raw approximate DISTINCT argument outside the native binary hash domain");
            bound[index] = CountCall{CountKind::RawApproxDistinct, desc.arguments.data(), 1};
            continue;
        }

        // The native COUNT descriptor determines whether the input is raw.
        // FinalMode alone does not make this a merge of COUNT subtotals.
        declineBinding(
            (expr.tp() == tipb::Count || expr.aggfuncmode() == mode
                || (final && expr.tp() == tipb::First && expr.aggfuncmode() == tipb::AggFunctionMode::FinalMode))
                && expr.order_by_size() == 0 && (final || !expr.has_distinct()),
            "F21", "a native phase or ordering requiring a different carrier");
        if (expr.tp() == tipb::First)
        {
            declineBinding(!expr.has_distinct() && expr.children_size() == 1 && expr.children(0).tp() == tipb::ColumnRef,
                "F23", "an aggregate other than COUNT or a projected group");
            String alias_name;
            if (native_name)
            {
                // Native analysis proves this alias by comparing resolved
                // arguments. The input pipeline can reorder protobuf slots.
                alias_name = *native_name;
            }
            else
            {
                const auto slot = decodeDAGInt64(expr.children(0).val());
                bindingInvariant(slot >= 0 && size_t(slot) < original_input.columns(), "an invalid FIRST_ROW slot");
                const auto & group = original_input.getByPosition(slot).name;
                alias_name = genFuncString("first_row", {group}, {nullptr});
                const auto alias = aliases.find(alias_name);
                declineBinding(alias != aliases.end() && alias->second == group,
                    "F23", "FIRST_ROW on a different expression from the native grouping key");
            }
            const auto alias = aliases.find(alias_name);
            declineBinding(alias != aliases.end() && std::find(keys.begin(), keys.end(), alias->second) != keys.end(),
                "F23", "a FIRST_ROW alias without its native grouping key");
            used_aliases.insert(alias_name);
            continue;
        }
        declineBinding(expr.tp() == tipb::Count, "F23", "an unresolved native aggregate function");
        auto index = ordinal++;
        if (native_name)
            index = descriptor_index(*native_name);
        else if (const auto name = countName(expr, original_input))
        {
            // Without the planner's call names the adapter derives the name,
            // which need not be the one the planner chose.
            const auto found = find_descriptor(*name);
            declineBinding(found.has_value(), "F24", "a native COUNT descriptor the adapter could not name");
            index = *found;
            declineBinding(count_exprs != aggregates.size() || index + 1 == ordinal,
                "F24", "a reordered native COUNT descriptor");
        }
        else
            declineBinding(count_exprs == aggregates.size(),
                "F24", "deduplicated native COUNT descriptors with ambiguous operands");
        bindingInvariant(index < aggregates.size(), "a missing native COUNT descriptor");
        const auto & desc = aggregates[index];
        const auto & arguments = desc.arguments;
        const auto function = desc.function->getName();
        CountCall call{};
        if (expr.has_distinct())
        {
            declineBinding(function == "uniqExact" && !arguments.empty() && size_t(expr.children_size()) == arguments.size(),
                "F25", "a DISTINCT implementation other than bound exact COUNT");
            for (const auto slot : arguments)
                declineBinding(removeNullable(input.getByPosition(slot).type)->isInteger(),
                    "F25", "a DISTINCT key type without a native equality proof");
            call = CountCall{CountKind::Distinct, arguments.data(), arguments.size()};
        }
        else
        {
            declineBinding(function == "count" && expr.children_size() <= 1 && arguments.size() <= 1,
                "F25", "a different native COUNT argument shape");
            const bool null_literal = expr.children_size() == 1 && expr.children(0).tp() == tipb::Null;
            call = null_literal ? CountCall{CountKind::Null, nullptr, 0}
                : arguments.empty() ? CountCall{CountKind::Rows, nullptr, 0}
                                    : CountCall{CountKind::Column, arguments.data(), 1};
        }
        // A deduplicated native descriptor must keep the same COUNT
        // semantics for each original declaration that references it.
        declineBinding(!bound[index] || bound[index]->kind == call.kind,
            "F24", "deduplicated native COUNT descriptors with different operands");
        bound[index] = call;
    }
    declineBinding(aliases.size() == used_aliases.size(), "F23", "unverified native FIRST_ROW aliases");
    for (const auto & [key, result] : key_aliases)
    {
        const size_t index = descriptor_index(result);
        declineBinding(aggregates[index].argument_names.size() == 1 && aggregates[index].argument_names[0] == key,
            "F22", "a collated grouping key with a different native representative");
        bind_first_row(index);
    }
    std::vector<CountCall> calls;
    calls.reserve(bound.size());
    for (const auto & call : bound)
    {
        bindingInvariant(call.has_value(), "a physical aggregate without a matching original call");
        calls.push_back(*call);
    }
    return calls;
}

const tipb::Aggregation & originalAggregation(const Context & ctx, const String & executor_id)
{
    const tipb::Aggregation * original = nullptr;
    ctx.getDAGContext()->dag_request.traverse([&](const tipb::Executor & node) {
        if (node.executor_id() == executor_id && node.has_aggregation())
            original = &node.aggregation();
        return true;
    });
    bindingInvariant(original != nullptr, "missing original aggregate executor");
    return *original;
}

struct Prepared
{
    ColumnNumbers groups;
    ColumnNumbers output_groups;
    ColumnNumbers prehashed_input;
    std::vector<CountCall> calls;
    // CountCall borrows these slots until the bridge constructs the fragment.
    ColumnNumbers arguments;
    std::vector<BoundFlashType> fields;
    Names input;
    Block output;
};

// Each lane copies the resolved zone. Only TIMESTAMP keys require a
// civil-to-UTC conversion. Scalar COUNT has no grouping zone.
using ZonePtr = std::unique_ptr<CountZone, decltype(&scheduled_count_drop_zone)>;
ZonePtr bindZone(const Context & ctx, const Prepared & plan)
{
    CountZone * zone = nullptr;
    if (!plan.groups.empty())
    {
        const bool needs_zone = std::any_of(plan.groups.begin(), plan.groups.end(),
            [&](size_t index) { return plan.fields.at(index).tp == TiDB::TypeTimestamp; });
        const auto dag = TiForthBound::dagSettings(*ctx.getDAGContext()->dag_request);
        TiForthBound::Failure failure;
        zone = scheduled_count_zone(dag, needs_zone, failure.receiver());
        failure.check(zone != nullptr);
    }
    return ZonePtr(zone, scheduled_count_drop_zone);
}

Prepared bindPrepared(
    const Context & ctx, const tipb::Aggregation & original, CountExecution execution, bool final,
    const Block & original_input, const Block & input, const Names & keys, const AggregateDescriptions & aggregates,
    const std::unordered_map<String, TiDB::TiDBCollatorPtr> & collators, const KeyRefAggFuncMap & key_ref_agg_func,
    const AggFuncRefKeyMap & agg_func_ref_key, const Names * aggregate_call_names)
{
    // A blocking COUNT can produce Partial1 subtotals or final rows.
    // The native Local and ForceStreaming routes still have distinct phase contracts.
    const bool compatible_phase = execution == CountExecution::Breaker
        || (keys.empty() ? execution == CountExecution::Local
                         : final == (execution == CountExecution::Local));
    declineBinding(compatible_phase, "F21", "a native execution phase that uses a different carrier");
    declineBinding(ctx.getSettingsRef().max_bytes_before_external_group_by == 0,
        "F21", "native external aggregation storage without a bound spill service");
    // In particular, COUNT(unknown) must not bind as COUNT(NULL) just
    // because an unknown tp reads back as the default enum value.
    for (const auto & expr : original.agg_func())
    {
        if (const auto id = TiForthBound::unknownExprId(expr))
            throw BindingDecline("F38", id->source, std::to_string(id->raw));
        for (const auto & arg : expr.children())
            if (const auto id = TiForthBound::unknownExprId(arg))
                throw BindingDecline("F38", id->source, std::to_string(id->raw));
    }
    for (const auto & key : original.group_by())
    {
        if (const auto id = TiForthBound::unknownExprId(key))
            throw BindingDecline("F38", id->source, std::to_string(id->raw));
        declineBinding(!key.has_field_type() || key.field_type().tp() != TiDB::TypeTimestamp,
            "F22", "a TIMESTAMP grouping key without a bound UTC carrier");
    }
    Prepared bound;
    bound.groups.reserve(keys.size());
    for (const auto & key : keys)
    {
        const auto type = removeNullable(input.getByName(key).type);
        const auto id = type->getTypeId();
        declineBinding(type->isInteger() || type->isString() || id == TypeIndex::Float32 || id == TypeIndex::Float64
                || id == TypeIndex::MyDate || id == TypeIndex::MyDateTime,
            "F22", "a grouping key without bound native equality");
        if (!key_ref_agg_func.count(key))
            bound.output_groups.push_back(bound.groups.size());
        bound.groups.push_back(input.getPositionByName(key));
    }
    std::vector<int32_t> argument_collations(aggregates.size(), binary_collation);
    bound.calls = bindAggregates(
        original, original_input, input, keys, aggregates, key_ref_agg_func, agg_func_ref_key, final,
        aggregate_call_names, argument_collations);
    bound.output = Aggregator::Params::getHeader(input, bound.groups, aggregates, key_ref_agg_func, true);
    bindingInvariant(bound.output.columns() == bound.output_groups.size() + bound.calls.size(),
        "a different native result width");
    for (size_t i = 0; i < bound.calls.size(); ++i)
    {
        auto & call = bound.calls[i];
        const auto & result_type = bound.output.getByPosition(bound.output_groups.size() + i).type;
        // The native receiver's declaration can be stricter than the core's
        // result type, for example MAX on a declared NOT NULL argument.
        if (result_type->isNullable())
            call.output_type.flags &= ~TiDB::ColumnFlagNotNull;
        else
            call.output_type.flags |= TiDB::ColumnFlagNotNull;
        const auto kind = call.kind;
        if (kind == CountKind::Min || kind == CountKind::Max || kind == CountKind::FirstRow
            || kind == CountKind::RawApproxDistinct || kind == CountKind::DecimalSum || kind == CountKind::SumInt)
            continue;
        const auto expected = kind == CountKind::Subtotal ? TypeIndex::Int64 : TypeIndex::UInt64;
        declineBinding(result_type->getTypeId() == expected, "F22", "a COUNT value outside its native output type");
    }
    // The native output header uses native input slots. The bridge receives
    // only group keys and aggregate arguments, in its own dense slot order.
    constexpr size_t missing = std::numeric_limits<size_t>::max();
    ColumnNumbers slots(input.columns(), missing);
    // The same physical string can have different comparison semantics
    // in its GROUP BY key and in calls that read it.
    std::map<std::tuple<size_t, int32_t, bool>, size_t> adjusted_slots;
    const auto read_slot = [&](size_t native_slot, int32_t collation, bool prehashed = false) {
        auto & slot = collation == binary_collation && !prehashed
            ? slots.at(native_slot)
            : adjusted_slots.try_emplace({native_slot, collation, prehashed}, missing).first->second;
        if (slot != missing)
            return slot;
        const auto & field = input.getByPosition(native_slot);
        const auto type = nativeType(field.type, collation);
        declineBinding(type.has_value(), "F22", "a native input type without a bound Arrow carrier");
        slot = bound.fields.size();
        if (prehashed)
            bound.prehashed_input.push_back(slot);
        bound.fields.push_back(*type);
        bound.input.push_back(field.name);
        return slot;
    };
    for (size_t i = 0; i < bound.groups.size(); ++i)
        bound.groups[i] = read_slot(bound.groups[i], boundCollation(collators.at(keys[i])));

    size_t argument_count = 0;
    for (const auto & call : bound.calls)
        argument_count += call.width;
    bound.arguments.resize(argument_count);
    size_t next_argument = 0;
    for (size_t i = 0; i < bound.calls.size(); ++i)
    {
        auto & call = bound.calls[i];
        if (call.width == 0)
            continue;
        auto * arguments = bound.arguments.data() + next_argument;
        std::transform(call.arguments, call.arguments + call.width, arguments,
            [&](size_t slot) {
                return read_slot(slot, argument_collations[i], call.kind == CountKind::RawApproxDistinct);
            });
        call.arguments = arguments;
        next_argument += call.width;
    }
    return bound;
}

// A fragment constructor runs before its route is committed, so take its
// failure now. A capability the bridge declines (FailureKind::Decline) runs
// the aggregate natively, with the inventory code of the part of the request
// it declined (DeclineScope): the execution phase or mode F21, a grouping key
// F22, an aggregate function or its value type F23, a COUNT form F25. A
// request that broke the bridge contract, or a kind or scope the bridge could
// not classify, is an internal error. Any other reason is returned for the
// caller to report once the route is committed, as before; the host's own
// error (such as a quota refusal) wins over the bridge's classification.
std::optional<std::string> takeInitializationFailure(
    int status,
    bool host_error,
    const char * phase,
    bool allow_decline = true)
{
    if (status == 0 || status == 1)
        return {};
    auto failure = TiForthBridge::takeClassifiedFailure();
    if (!failure)
        return {};
    if (!host_error && failure->kind == TiForthBridge::FailureKind::Decline)
    {
        if (!allow_decline)
            throw std::logic_error(
                "TiForth aggregate planned for this route refused the runtime shape: " + failure->reason);
        const String source = "tiforth_aggregate_decline";
        const String reason = failure->reason.empty()
            ? "the bridge declined a construction whose reason could not be copied"
            : failure->reason;
        switch (failure->scope)
        {
            case TiForthBridge::DeclineScope::Phase:
                throw BindingDecline("F21", source, reason);
            case TiForthBridge::DeclineScope::Key:
                throw BindingDecline("F22", source, reason);
            case TiForthBridge::DeclineScope::Function:
                throw BindingDecline("F23", source, reason);
            case TiForthBridge::DeclineScope::Count:
                throw BindingDecline("F25", source, reason);
            case TiForthBridge::DeclineScope::None:
                break;
        }
        throw std::logic_error(
            "internal error: TiForth aggregate bridge decline without a scope at " + std::string(phase) + ": "
            + failure->reason);
    }
    if (!host_error && failure->kind == TiForthBridge::FailureKind::Mismatch)
        throw std::logic_error(
            "internal error: TiForth aggregate bridge contract mismatch at " + std::string(phase) + ": "
            + failure->reason);
    return std::move(failure->reason);
}

using BoundCountPtr = std::unique_ptr<BoundCountPlan, decltype(&scheduled_count_drop_plan)>;

BoundCountPtr bindBridgePlan(
    const Context & ctx,
    const Prepared & plan,
    CountExecution execution,
    bool final,
    int & status)
{
    const auto zone = bindZone(ctx, plan);
    const NativeCountPlan declarations{
        ctx.getSettingsRef().max_block_size,
        plan.fields.data(),
        plan.fields.size(),
        plan.groups.data(),
        plan.groups.size(),
        plan.output_groups.data(),
        plan.output_groups.size(),
        plan.calls.data(),
        plan.calls.size(),
        zone.get(),
        execution,
        final,
    };
    BoundCountPlan * bound = nullptr;
    status = scheduled_count_bind(&declarations, &bound);
    require(status != 0 || bound != nullptr, "missing bound aggregate plan");
    return BoundCountPtr(bound, scheduled_count_drop_plan);
}

// Record a decline found before the route was committed. The aggregate runs
// natively, and its route record carries the inventory code and the cause
// (RouteLog.cpp, routes.md).
void declineRoute(
    Run & run, const Context & ctx, const LoggerPtr & log, const String & executor_id, const BindingDecline & decline)
{
    const auto cause = TiForthBound::declineCause(decline.source, decline.text);
    TiForthBound::declineStage(ctx, executor_id, decline.source, decline.text, decline.code);
    ++run.native_aggregates;
    run.native_aggregate_ids.push_back(executor_id);
    run.declines.push_back({executor_id, decline.code, cause});
    if (!TiForthBound::routeReceipt(ctx))
        return;
    Json record;
    record.set("host", "tiflash");
    record.set("stmt", TiForthBound::routeStatement(ctx));
    record.set("plan_id", executor_id);
    record.set("operator", "Aggregation");
    record.set("switch", "on");
    record.set("reason", decline.code);
    record.set("cause", cause);
    std::ostringstream line;
    record.stringify(line);
    TiForthBound::probeRecord(line.str());
    LOG_INFO(log, "TiForth executor decline {}", line.str());
}

// TiForth binds no spill service for a native aggregate that may spill.
bool spillRequested(const Context & ctx)
{
    const auto & settings = ctx.getSettingsRef();
    return settings.max_bytes_before_external_group_by != 0 || settings.auto_memory_revoke_trigger_threshold.get() > 0
        || ctx.getDAGContext()->isInAutoSpillMode();
}

} // namespace

struct PreparedCount
{
    struct Prefix
    {
        TiForthBound::ExpressionInput expressions;
        ColumnNumbers slots;
        Block aggregate_input;
    };
    std::optional<Prepared> descriptor;
    BoundCountPtr bound{nullptr, scheduled_count_drop_plan};
    std::optional<BindingDecline> decline;
    std::optional<Prefix> prefix;
};

PhysicalPlanNodePtr fragmentSource(const PreparedCount * prepared)
{ return prepared && prepared->prefix ? prepared->prefix->expressions.source : nullptr; }

namespace
{
std::optional<PreparedCount::Prefix> preparePrefix(
    const BoundCountPlan * bound,
    const Prepared & aggregate,
    const PhysicalPlanNodePtr & child,
    const ExpressionActionsPtr & actions)
{
    if (!aggregate.prehashed_input.empty() || !actions || (!actions->getActions().empty() && !isProjection(actions)))
        return {};
    auto expressions = TiForthBound::expressionInput(child);
    if (!expressions)
        return {};

    // Run only column aliases on distinct empty carriers to recover their
    // source positions, including repeated aliases, without evaluating SQL.
    Block source = child->getSampleBlock();
    std::unordered_map<const IColumn *, size_t> positions;
    for (size_t slot = 0; slot < source.columns(); ++slot)
    {
        auto & entry = source.getByPosition(slot);
        entry.column = entry.type->createColumn();
        positions.emplace(entry.column.get(), slot);
    }
    Block projected = source;
    actions->execute(projected);
    ColumnNumbers slots;
    slots.reserve(aggregate.input.size());
    for (const auto & name : aggregate.input)
        slots.push_back(positions.at(projected.getByName(name).column.get()));
    if (!scheduled_count_prefix_matches(bound, &expressions->pipes.back(), slots.data(), slots.size()))
        return {};

    return PreparedCount::Prefix{std::move(*expressions), std::move(slots), actions->getSampleBlock()};
}
} // namespace

std::shared_ptr<const PreparedCount> prepareAggregate(
    const Context & ctx,
    const String & executor_id,
    const tipb::Aggregation & aggregation,
    CountExecution execution,
    bool final,
    const PhysicalPlanNodePtr & child,
    const ExpressionActionsPtr & before_aggregate,
    const Names & keys,
    const AggregateDescriptions & aggregates,
    const std::unordered_map<String, TiDB::TiDBCollatorPtr> & collators,
    const KeyRefAggFuncMap & key_ref_agg_func,
    const AggFuncRefKeyMap & agg_func_ref_key,
    const Names * aggregate_call_names)
{
    const auto * dag = ctx.getDAGContext();
    if (!dag || !dag->tiforth.enabled || !TiForthBound::registered(ctx)
        || dag->getExecutionMode() != ExecutionMode::Pipeline)
        return {};
    const auto & original_input = child->getSampleBlock();
    const auto & input = before_aggregate->getSampleBlock();
    if (final && hasUnboundFinalSum(aggregation, original_input, aggregates, aggregate_call_names))
        return {};

    auto plan = std::make_shared<PreparedCount>();
    try
    {
        if (execution == CountExecution::Breaker)
            declineBinding(!spillRequested(ctx), "F21", "native aggregation spill without a bound spill service");
        if (execution == CountExecution::Local)
            declineBinding(
                !dag->isInAutoSpillMode(),
                "F21",
                "local native automatic spill without a bound spill service");
        auto numbered = aggregates;
        AggregationInterpreterHelper::fillArgColumnNumbers(numbered, input);
        plan->descriptor.emplace(bindPrepared(
            ctx,
            aggregation,
            execution,
            final,
            original_input,
            input,
            keys,
            numbered,
            collators,
            key_ref_agg_func,
            agg_func_ref_key,
            aggregate_call_names));
        int status = 0;
        plan->bound = bindBridgePlan(ctx, *plan->descriptor, execution, final, status);
        if (status != 0)
            failBridge(Audit{}, status, "binding", takeInitializationFailure(status, false, "binding"));
        if (execution == CountExecution::Breaker)
        {
            plan->prefix = preparePrefix(plan->bound.get(), *plan->descriptor, child, before_aggregate);
            if (plan->prefix)
                TiForthBound::recordFoldedInput(ctx, executor_id, plan->prefix->expressions.members);
        }
    }
    catch (const BindingDecline & decline)
    {
        plan->decline = decline;
    }
    return plan;
}

namespace
{
struct StartedTransforms
{
    std::vector<TransformLane> lanes;
    // The first lane whose construction failed for a reason reported once
    // the route is committed.
    int status = 0;
    std::optional<std::string> reason;
    std::shared_ptr<Audit> audit;
};

// Construct the fragment before the transform's route is committed. The
// same SQL plan opens every scalar lane or one grouped task group; actual
// task counts affect execution state only.
StartedTransforms startTransforms(
    const Context & ctx,
    PipelineExecutorContext & exec,
    const Prepared & plan,
    CountExecution execution,
    bool final,
    const BoundCountPlan * bound,
    size_t lanes,
    [[maybe_unused]] const std::shared_ptr<Audit> & fixture_grants)
{
    StartedTransforms started;
    if (!lanes)
        return started;
    const bool planned = bound != nullptr;
    BoundCountPtr late_plan(nullptr, scheduled_count_drop_plan);
    if (!bound)
    {
        late_plan = bindBridgePlan(ctx, plan, execution, final, started.status);
        if (started.status != 0)
        {
            started.audit = std::make_shared<Audit>();
            started.reason = takeInitializationFailure(started.status, false, "binding");
            return started;
        }
        bound = late_plan.get();
    }
    started.lanes.resize(lanes);
    const auto & tracker = exec.getMemoryTracker();
    if (!plan.groups.empty())
    {
        std::vector<std::unique_ptr<Origin>> owners;
        std::vector<FlashCountHost> hosts;
        std::vector<CountFragment *> fragments(lanes);
        owners.reserve(lanes);
        hosts.reserve(lanes);
        for (auto & lane : started.lanes)
        {
            auto owner = std::make_unique<Origin>(tracker, lane.audit, exec, false);
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
            owner->fixture_grants = fixture_grants;
#endif
            owners.push_back(std::move(owner));
            hosts.push_back({owners.back().get(), allocate, release, dropOrigin});
        }
        for (auto & owner : owners)
            owner.release();
        started.status = scheduled_count_transform_group_open(bound, hosts.data(), lanes, cancelled, fragments.data());
        for (size_t lane = 0; lane < lanes; ++lane)
            started.lanes[lane].fragment.reset(fragments[lane]);
        if (started.status != 0)
        {
            const auto failed = std::find_if(started.lanes.begin(), started.lanes.end(), [](const auto & lane) {
                return static_cast<bool>(lane.audit->error);
            });
            const bool host_error = failed != started.lanes.end();
            started.audit = host_error ? failed->audit : started.lanes.front().audit;
            started.reason
                = takeInitializationFailure(started.status, host_error, "transform initialization", !planned);
        }
        return started;
    }
    // Scalar Local has its own per-lane build/merge/result lifecycle.
    for (auto & lane : started.lanes)
    {
        auto origin = std::make_unique<Origin>(tracker, lane.audit, exec, false);
        CountFragment * fragment = nullptr;
        const auto status
            = scheduled_count_open(bound, {origin.release(), allocate, release, dropOrigin}, cancelled, &fragment);
        lane.fragment.reset(fragment);
        if (status != 0)
        {
            started.reason = takeInitializationFailure(
                status,
                static_cast<bool>(lane.audit->error),
                "transform initialization",
                !planned);
            started.status = status;
            started.audit = lane.audit;
            break;
        }
    }
    return started;
}

bool installBuild(
    Run * run,
    const Context & ctx,
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    const LoggerPtr & log,
    const String & executor_id,
    const AggregateContext * aggregate,
    const Block & original_input,
    const Block & input_header,
    const Names & keys,
    const AggregateDescriptions & aggregates,
    const std::unordered_map<String, TiDB::TiDBCollatorPtr> & collators,
    const KeyRefAggFuncMap & key_ref_agg_func,
    const AggFuncRefKeyMap & agg_func_ref_key,
    bool final,
    const std::optional<size_t> & projected_key,
    const Names * aggregate_call_names,
    const PreparedCount * prepared)
{
    if (!run || &run->ctx != &ctx)
        return false;
    require(!run->exec, "duplicate physical aggregate binding");
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
    run->mock_scan_buffer_bytes = observeMockScan(*group.getCurBuilder(0).source_op, run->mock_scan_page_rows);
    if (run->mock_scan_page_rows)
    {
        auto tracker = ctx.getProcessListElement()->getMemoryTrackerPtr();
        tracker->setLimit(tracker->getLimit() + run->mock_scan_buffer_bytes);
    }
    if (run->planner_call_names)
        aggregate_call_names = &*run->planner_call_names;
#endif
    if (run->traced)
    {
        run->input_header = input_header;
        if (keys.size() == 1)
            run->key = input_header.getByName(keys.front()).name;
        if (aggregates.size() == 1)
            run->args = aggregates.front().arguments.size();
    }
    if (!run->enabled)
    {
        run->exec = &exec;
        ++run->native_aggregates;
        run->native_aggregate_ids.push_back(executor_id);
        return false;
    }
    const auto & agg = originalAggregation(ctx, executor_id);
    const size_t build_lanes = group.concurrency();
    bindingInvariant(build_lanes > 0, "a native aggregate without a build lane");
    bool parallel = false;
#ifdef TIFORTH_SERVER_ADAPTER
    // The server opens the same build and merge phases at any DOP. The
    // fixture trace still needs its dedicated queue and audit hooks.
    parallel = !run->traced;
#endif
    // Prepare and construct the native aggregate before committing its route.
    // A decline up to the commit leaves this Run unbound: the aggregate runs
    // natively, and finishBuild and bindResult find no bound executor.
    std::optional<Prepared> late_plan;
    const Prepared * plan = nullptr;
    FragmentPtr fragment{nullptr, scheduled_count_drop};
#ifdef TIFORTH_SERVER_ADAPTER
    std::shared_ptr<ParallelCountOrigin> parallel_origin;
    std::unique_ptr<ParallelCountFragment, decltype(&scheduled_count_parallel_drop)> parallel_fragment{
        nullptr,
        scheduled_count_parallel_drop};
    size_t parallel_outputs = 0;
#endif
    int status = 0;
    std::optional<std::string> failure;
    try
    {
        BoundCountPtr late_bound(nullptr, scheduled_count_drop_plan);
        const BoundCountPlan * bound = nullptr;
        if (prepared)
        {
            if (prepared->decline)
                throw *prepared->decline;
            require(parallel, "a planned native aggregate requires the server task-group driver");
            plan = &*prepared->descriptor;
            bound = prepared->bound.get();
            for (const auto & name : plan->input)
                bindingInvariant(input_header.has(name), "a planned aggregate input was pruned");
        }
        else
        {
            declineBinding(!spillRequested(ctx), "F21", "native aggregation spill without a bound spill service");
            declineBinding(
                parallel || build_lanes == 1,
                "F19",
                "a native concurrency that requires multiple build lanes");
            late_plan.emplace(bindPrepared(
                ctx,
                agg,
                CountExecution::Breaker,
                final,
                original_input,
                input_header,
                keys,
                aggregates,
                collators,
                key_ref_agg_func,
                agg_func_ref_key,
                aggregate_call_names));
            plan = &*late_plan;
            late_bound = bindBridgePlan(ctx, *plan, CountExecution::Breaker, final, status);
            if (status != 0)
                failBridge(*run->audit, status, "binding", takeInitializationFailure(status, false, "binding"));
            bound = late_bound.get();
        }
#ifdef TIFORTH_SERVER_ADAPTER
        if (parallel)
        {
            parallel_origin = std::shared_ptr<ParallelCountOrigin>(
                new ParallelCountOrigin(exec, ctx, log, build_lanes),
                releaseParallelOrigin);
            // Keep an owner in C++ through initialization so a Rust bind error
            // can still propagate the originating tracker exception.
            auto * owner = new std::shared_ptr<ParallelCountOrigin>(parallel_origin);
            std::optional<NativeCountPrefix> prefix;
            if (prepared && prepared->prefix)
            {
                const auto & input = *prepared->prefix;
                prefix.emplace(
                    NativeCountPrefix{
                        input.expressions.pipes.data(),
                        input.expressions.pipes.size(),
                        input.slots.data(),
                        input.slots.size(),
                        {parallel_origin.get(), reportParallelCondition},
                    });
            }
            ParallelCountFragment * started = nullptr;
            status = scheduled_count_parallel_open(
                bound,
                prefix ? &*prefix : nullptr,
                {owner, allocateParallel, releaseParallel, dropParallelHandle},
                build_lanes,
                build_lanes,
                cancelledParallel,
                &started,
                &parallel_outputs);
            parallel_fragment.reset(started);
            failure = takeInitializationFailure(
                status,
                static_cast<bool>(parallelError(*parallel_origin)),
                "initialization",
                !prepared);
        }
        else
#endif
        {
            const auto & tracker = exec.getMemoryTracker();
            auto origin = std::make_unique<Origin>(tracker, run->audit, exec, run->retain_page != 0);
            CountFragment * started = nullptr;
            status
                = scheduled_count_open(bound, {origin.release(), allocate, release, dropOrigin}, cancelled, &started);
            fragment.reset(started);
            failure = takeInitializationFailure(status, static_cast<bool>(run->audit->error), "build initialization");
        }
    }
    catch (const BindingDecline & decline)
    {
        declineRoute(*run, ctx, log, executor_id, decline);
        return false;
    }

    // Commit the route. Nothing from here on may decline (binding_gate.py).
    run->exec = &exec;
    run->route = Route::Unsupported;
    ++run->bind_attempts;
    run->bound_executor_id = executor_id;
    run->submitted_aggregations.push_back(agg.SerializeAsString());
    run->boundary_receipt = TiForthBound::fragmentBoundaryReceipt(ctx, executor_id, log->identifier());
    run->aggregate_header = plan->output;
    run->input_names = plan->input;
    run->prehashed_input = plan->prehashed_input;
    run->scalar_count_layout = plan->groups.size() == 1 && plan->output_groups.size() == 1 && plan->calls.size() == 1
        && removeNullable(input_header.getByName(run->input_names[plan->groups[0]]).type)->getTypeId() == TypeIndex::Int64;
    if (projected_key)
        run->input_names[plan->groups.front()] = group.getCurrentHeader().getByPosition(*projected_key).name;
    if (prepared && prepared->prefix)
        run->input_names = prepared->prefix->expressions.input_names;
#ifdef TIFORTH_SERVER_ADAPTER
    if (parallel)
    {
        run->parallel_inputs = build_lanes;
        run->parallel_origin = parallel_origin.get();
        run->parallel_fragment = std::move(parallel_fragment);
        run->parallel_outputs = parallel_outputs;
        if (status != 0)
            failParallel(*run, status, "initialization", failure);
        require(run->parallel_fragment && run->parallel_outputs, "missing multi-lane HashAgg");
        run->route = Route::Selected;
        run->aggregate = aggregate;
        run->folded_input_projection = projected_key.has_value() || (prepared && prepared->prefix.has_value());
        size_t lane = 0;
        group.transform([&](auto & builder) {
            auto sink = std::make_unique<ParallelBuild>(exec, log->identifier(), *run, lane++);
            TiForthBound::linkLane(builder, *sink);
            builder.setSinkOp(std::move(sink));
        });
        return true;
    }
#endif
    run->fragment = std::move(fragment);
    run->route = Route::Selected;
    if (status != 0)
        failBridge(*run, status, "build initialization", failure);
    require(static_cast<bool>(run->fragment), "missing bound HashAgg");
    run->aggregate = aggregate;
    run->folded_input_projection = projected_key.has_value();
    auto & builder = group.getCurBuilder(0);
    auto sink = std::make_unique<Build>(exec, log->identifier(), *run);
    TiForthBound::linkLane(builder, *sink);
    builder.setSinkOp(std::move(sink));
    return true;
}
} // namespace

void registerQuery(Run & run)
{
    std::lock_guard lock(queries_mutex);
    require(queries.emplace(&run.ctx, QueryRun{run}).second, "duplicate grouped aggregate registration");
}

void unregisterQuery(Run & run)
{
    std::lock_guard lock(queries_mutex);
    const auto query = queries.find(&run.ctx);
    if (query->second.executor)
        executors.erase(query->second.executor);
    queries.erase(query);
}

bool bindBuild(
    const Context & ctx,
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    const LoggerPtr & log,
    const String & executor_id,
    const AggregateContext * aggregate,
    const ExpressionActionsPtr & actions,
    Block & input_header,
    const Names & keys,
    AggregateDescriptions & aggregates,
    const std::unordered_map<String, TiDB::TiDBCollatorPtr> & collators,
    const KeyRefAggFuncMap & key_ref_agg_func,
    const AggFuncRefKeyMap & agg_func_ref_key,
    bool final,
    const Names * aggregate_call_names,
    const PreparedCount * prepared)
{
    auto * query = registeredQuery(ctx, exec);
    auto * run = query ? query : active.load();
    const auto * prefix = prepared && prepared->prefix ? &*prepared->prefix : nullptr;
    if (prefix)
        require(query && query->enabled, "a folded aggregate input requires the Pipeline query registration");
    // Without TiForth state the native build copies no header for TiForth.
    const auto original_input = run ? group.getCurrentHeader() : Block{};
    if (!prefix && query && query->enabled && final
        && hasUnboundFinalSum(originalAggregation(ctx, executor_id), original_input, aggregates, aggregate_call_names))
    {
        // The route record retains the F17 inventory reason. This diagnostic
        // records the specific unimplemented SUM without changing the schema.
        LOG_INFO(log, "TiForth F17: adapter does not bind Sum/FinalMode, executor {}", executor_id);
        run = nullptr;
    }
    // Each build and convergence pair owns its fragment. The older fixture
    // uses the root Run for its traced single-aggregate contract.
    if (run && &run->ctx == &ctx
        && (query || (!run->traced && ctx.getDAGContext()->dag_request.rootExecutor().has_join())))
    {
        std::lock_guard lock(run->branches_mutex);
        if (!run->enabled)
        {
            ++run->native_aggregates;
            run->native_aggregate_ids.push_back(executor_id);
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
            ++run->native_nested_aggregates;
#endif
            run = nullptr;
        }
        else
        {
            auto & branch = run->branches[aggregate];
            require(!branch, "duplicate aggregate in branch");
            branch = std::make_unique<Run>(ctx, true, false, 0);
            run = branch.get();
        }
    }
    const auto projected_key
        = prefix ? std::optional<size_t>{} : projectBuildKey(run, ctx, group, actions, keys, input_header);
    if (prefix)
    {
        input_header = prefix->aggregate_input;
    }
    else if (!projected_key)
    {
        executeExpression(exec, group, actions, log);
        input_header = group.getCurrentHeader();
    }
    AggregationInterpreterHelper::fillArgColumnNumbers(aggregates, input_header);
    // A declined binding returns false like any native route: the host then
    // applies the projection it left unapplied.
    const bool selected = installBuild(
        run,
        ctx,
        exec,
        group,
        log,
        executor_id,
        aggregate,
        original_input,
        input_header,
        keys,
        aggregates,
        collators,
        key_ref_agg_func,
        agg_func_ref_key,
        final,
        projected_key,
        aggregate_call_names,
        prepared);
    if (projected_key && !selected)
        executeExpression(exec, group, actions, log);
    return selected;
}

bool bindTransform(
    const Context & ctx,
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    const LoggerPtr & log,
    const String & executor_id,
    bool local,
    bool streaming,
    bool final,
    const Block & original_input,
    const Block & input,
    const Names & keys,
    const AggregateDescriptions & aggregates,
    const std::unordered_map<String, TiDB::TiDBCollatorPtr> & collators,
    const KeyRefAggFuncMap & key_ref_agg_func,
    const AggFuncRefKeyMap & agg_func_ref_key,
    const Names * aggregate_call_names,
    const PreparedCount * prepared)
{
    auto * query = registeredQuery(ctx, exec);
    auto * run = query ? query : active.load();
    if (!run || &run->ctx != &ctx)
        return false;
    const bool eligible = run->enabled && (local || streaming);
    if (!eligible)
    {
        std::lock_guard lock(run->branches_mutex);
        ++run->native_aggregates;
        run->native_aggregate_ids.push_back(executor_id);
        return false;
    }
    const auto & original = originalAggregation(ctx, executor_id);
    if (query && final && hasUnboundFinalSum(original, original_input, aggregates, aggregate_call_names))
    {
        LOG_INFO(log, "TiForth F17: adapter does not bind Sum/FinalMode, executor {}", executor_id);
        return false;
    }
    // Prepare and construct every lane before committing the route. A
    // decline up to the commit runs this aggregate natively.
    const auto execution = local ? CountExecution::Local : CountExecution::Streaming;
    std::optional<Prepared> late_plan;
    const Prepared * plan = nullptr;
    StartedTransforms started;
    try
    {
        if (prepared)
        {
            if (prepared->decline)
                throw *prepared->decline;
            plan = &*prepared->descriptor;
            for (const auto & name : plan->input)
                bindingInvariant(input.has(name), "a planned aggregate input was pruned");
        }
        else
        {
            declineBinding(
                !local || !ctx.getDAGContext()->isInAutoSpillMode(),
                "F21",
                "local native automatic spill without a bound spill service");
            late_plan.emplace(bindPrepared(
                ctx,
                original,
                execution,
                final,
                original_input,
                input,
                keys,
                aggregates,
                collators,
                key_ref_agg_func,
                agg_func_ref_key,
                aggregate_call_names));
            plan = &*late_plan;
        }
        // The legacy fixture reports the whole transform group. Each task
        // keeps its own input and allocator error state.
        started = startTransforms(
            ctx,
            exec,
            *plan,
            execution,
            final,
            prepared ? prepared->bound.get() : nullptr,
            group.concurrency(),
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
            query ? nullptr : run->audit
#else
            nullptr
#endif
        );
    }
    catch (const BindingDecline & decline)
    {
        std::lock_guard lock(run->branches_mutex);
        declineRoute(*run, ctx, log, executor_id, decline);
        return false;
    }

    // Commit the route. Nothing from here on may decline (binding_gate.py).
    if (query)
    {
        auto transform = std::make_unique<Run>(ctx, true, false, 0);
        run = transform.get();
        std::lock_guard lock(query->branches_mutex);
        query->transforms.push_back(std::move(transform));
    }
    run->exec = &exec;
    run->route = Route::Selected;
    ++run->bind_attempts;
    run->bound_executor_id = executor_id;
    run->submitted_aggregations.push_back(original.SerializeAsString());
    if (started.status != 0)
    {
        started.audit->failure_phase = "transform initialization";
        failBridge(*started.audit, started.status, "transform initialization", started.reason);
    }
    const auto receipt = TiForthBound::fragmentBoundaryReceipt(ctx, executor_id, log->identifier());
    size_t lane = 0;
    group.transform([&](auto & builder) {
        const size_t index = lane++;
        auto transform = std::make_unique<AggregateTransform>(
            exec,
            log->identifier(),
            ctx,
            plan->output,
            plan->input,
            plan->prehashed_input,
            std::move(started.lanes.at(index)),
            execution,
            plan->groups.empty(),
            executor_id,
            index,
            receipt);
        TiForthBound::linkLane(builder, *transform);
        builder.appendTransformOp(std::move(transform));
        ++run->pipe_transforms;
    });
    return true;
}

bool finishBuild(PipelineExecutorContext & exec, const AggregateContext * aggregate, EventPtr * event)
{
    auto * run = bound(exec, aggregate);
    if (!run)
        return false;
    if (exec.isCancelled())
        return true;
#ifdef TIFORTH_SERVER_ADAPTER
    if (run->parallel_fragment)
    {
        require(event, "multi-lane COUNT needs a native merge event");
        *event = std::make_shared<ParallelMergeEvent>(exec, run->ctx.getDAGContext()->log->identifier(), *run);
        return true;
    }
#else
    static_cast<void>(event);
#endif
    require(run->seals == 1 && run->fragment, "build-complete event before native EOF");
    checkBridge(*run, scheduled_count_merge(run->fragment.get()), "frontend");
    ++run->merges;
    if (run->traced)
        run->merge_thread = threadId();
    return true;
}

bool bindResult(
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    const String & req,
    const AggregateContext * aggregate,
    const ExpressionActionsPtr & actions,
    bool & folded_projection)
{
    auto * run = bound(exec, aggregate);
    if (!run)
        return false;
#ifdef TIFORTH_SERVER_ADAPTER
    if (run->parallel_fragment)
    {
        require(group.empty(), "unexpected input before COUNT convergence");
        run->folded_result_projection = folded_projection = false;
        for (size_t lane = 0; lane < run->parallel_outputs; ++lane)
            group.addConcurrency(std::make_unique<ParallelResult>(exec, req, *run, lane));
        return true;
    }
#endif
    require(run->merges == 1 && run->fragment && group.empty(), "convergence before merge");
    auto source = std::make_unique<Result>(exec, req, *run);
    run->folded_result_projection = folded_projection = source->project(actions);
    group.addConcurrency(std::move(source));
    return true;
}

bool projectResult(PipelineExecutorContext & exec, PipelineExecGroupBuilder & group, const ExpressionActionsPtr & actions)
{
    auto * fixture = active.load();
    if (!registeredExecutor(exec) && (!fixture || fixture->exec != &exec || fixture->route != Route::Selected))
        return false;
    if (group.concurrency() != 1)
        return false;
    auto & builder = group.getCurBuilder(0);
    if (!builder.transform_ops.empty() || builder.sink_op)
        return false;
    auto * source = dynamic_cast<Result *>(builder.source_op.get());
    return source && source->projectFinal(actions);
}
} // namespace DB::TiForthCount
