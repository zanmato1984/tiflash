#include <AggregateFunctions/AggregateFunctionCount.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Allocator.h>
#include <Common/Exception.h>
#include <Common/ThresholdUtils.h>
#include <Common/TiFlashException.h>
#include <Core/FineGrainedOperatorSpillContext.h>
#include <DataTypes/DataTypeNullable.h>
#include <Flash/Coprocessor/AggregationInterpreterHelper.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Coprocessor/DAGUtils.h>
#include <Flash/Coprocessor/InterpreterUtils.h>
#include <Flash/Executor/PipelineExecutorContext.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ProcessList.h>
#include <Operators/BlockInputStreamSourceOp.h>
#include <TiDB/Collation/Collator.h>
#include <TiDB/Schema/TiDB.h>
#include <common/logger_useful.h>

#include <algorithm>
#include <limits>
#include <map>
#include <sstream>
#include <tuple>
#include <unordered_set>
#include <utility>

#include "../tiflash-bound/BoundDiagnostic.h"
#include "../tiflash-bound/BoundPlan.h"
#include "../tiflash-bound/FoldedProfile.h"
#include "../tiflash-bound/NativeBlock.h"
#include "../tiflash-bound/RouteLog.h"
#include "../tiflash/BridgeFailure.h"
#include "../tiflash/QueryAllocator.h"
#include "../tiflash/RetainedTrackerChain.h"
#ifdef TIFORTH_SERVER_ADAPTER
#include "../tiflash-spill/AggregateSpill.h"
#endif
#include "Binding.h"
#include "State.h"

namespace DB::TiForthCount
{
namespace
{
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
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
        {
            std::lock_guard lock(grants.product_sites_mutex);
            grants.product_sites.try_emplace({version, site});
        }
        // The quota cases refuse one exact grant. Charge each at once, and leave
        // TiFlash's own allocations in the thread's delta.
        const TemporarilyDisableMemoryTracker exact;
#endif
        *out = TiForthBridge::QueryAllocator::allocate(*origin.tracker, bytes, align, charge);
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
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
    const TemporarilyDisableMemoryTracker exact;
#endif
    TiForthBridge::QueryAllocator::release(*origin.tracker, data, bytes, charge);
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
        // An integer key column is a slice of the group index's words (0xa622);
        // it has no output allocation of its own.
        grants.off_thread_keys.fetch_add(version == 1 && site == 0xa622, std::memory_order_relaxed);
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
void rethrowCallError(const Run & run)
{
    if (auto error = run.call_error ? run.call_error->get() : nullptr)
        std::rethrow_exception(error);
}
[[noreturn]] void failBridge(Run & run, int rc, const char * phase, const std::optional<std::string> & reason)
{
    run.audit->failure_phase = phase;
    close(run);
    rethrowCallError(run);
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
    const auto page = owner->describe(run.input_names, run.hashed_input, lane);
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
struct ParallelCountOrigin
{
    ParallelCountOrigin(PipelineExecutorContext & exec_, const Context & ctx_)
        : tracker(exec_.getMemoryTracker())
        , exec(exec_)
        , ctx(ctx_)
    {}

    MemoryTrackerPtr tracker;
    const PipelineExecutorContext & exec;
    const Context & ctx;
    // The input expressions of each build lane.
    std::vector<TiForthBound::FoldedProfile> expressions;
    std::mutex error_mutex;
    std::exception_ptr error;
    // The last allocation over the query's limit. A lane that can write its groups
    // into a file goes on without it, so only a call that fails for want of memory
    // reports it.
    std::exception_ptr refused;

    void fail(std::exception_ptr value)
    {
        std::lock_guard lock(error_mutex);
        if (!error)
            error = std::move(value);
    }
};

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
        *out = TiForthBridge::QueryAllocator::allocate(*origin.tracker, bytes, alignment, charge);
        return 0;
    }
    catch (const TiFlashException & ex)
    {
        if (ex.getError().is(Errors::Coprocessor::MemoryLimitExceeded))
        {
            std::lock_guard lock(origin.error_mutex);
            origin.refused = std::current_exception();
            return 1;
        }
        origin.fail(std::current_exception());
        return 2;
    }
    catch (...)
    {
        origin.fail(std::current_exception());
        return 2;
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
    TiForthBridge::QueryAllocator::release(*origin.tracker, data, bytes, charge);
}

bool cancelledParallel(void * ptr) noexcept
{
    return (*static_cast<std::shared_ptr<ParallelCountOrigin> *>(ptr))->exec.isCancelled();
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
    const char * sqlstate,
    const char * message,
    size_t size) noexcept
{
    auto & origin = *static_cast<ParallelCountOrigin *>(state);
    try
    {
        const String text(message, size);
        if (!warning)
        {
            TiForthBound::recordExecutionFailure(origin.ctx, {code, String(sqlstate, 5), "tiforth_execution", text});
            origin.fail(std::make_exception_ptr(DB::Exception(text, code)));
            return 0;
        }
        tipb::Error condition;
        condition.set_code(code);
        TiForthBound::setWireMessage(condition, text);
        origin.ctx.getDAGContext()->appendWarning(condition);
        return 0;
    }
    catch (...)
    {
        origin.fail(std::current_exception());
        return 1;
    }
}

void calledParallelExpression(void * state, size_t lane, BoundFlashPipeCall call) noexcept
{
    static_cast<ParallelCountOrigin *>(state)->expressions[lane].add(call);
}

// As failBridge, for a multi-lane fragment.
[[noreturn]] void failParallel(
    const Run & run, int status, const char * phase, const std::optional<std::string> & reason)
{
    std::exception_ptr error, refused;
    if (run.parallel_origin)
    {
        auto & origin = *static_cast<ParallelCountOrigin *>(run.parallel_origin);
        std::lock_guard lock(origin.error_mutex);
        error = origin.error;
        refused = origin.refused;
    }
    if (error)
        std::rethrow_exception(error);
    if (run.spill)
        run.spill->files->rethrowFailure();
    if (status == 1 && refused)
        std::rethrow_exception(refused);
    rethrowCallError(run);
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

// What the operator of a lane returns when the lane has not finished its call: it
// waits for the other lanes, or for a temporary file.
std::optional<OperatorStatus> parkedOn(int status)
{
    switch (status)
    {
    case count_lane_waits:
        return OperatorStatus::WAIT_FOR_NOTIFY;
    case count_lane_reads:
        return OperatorStatus::IO_IN;
    case count_lane_writes:
        return OperatorStatus::IO_OUT;
    default:
        return {};
    }
}

// A fragment with lanes that build and merge, opened before the route is committed.
struct OpenedLanes
{
    std::shared_ptr<ParallelCountOrigin> origin;
    // Both outlive the fragment, whose lanes use them.
    std::unique_ptr<TiForthBridge::Barriers> barriers = std::make_unique<TiForthBridge::Barriers>();
    std::shared_ptr<TiForthSpill::AggregateSpill> spill;
    std::unique_ptr<ParallelCountFragment, decltype(&scheduled_count_parallel_drop)> fragment{
        nullptr,
        scheduled_count_parallel_drop};
    size_t outputs = 0;
    int status = 0;
    std::optional<std::string> failure;

    // Hand it to `run`, whose route is committed, or report why it did not open.
    void moveTo(Run & run)
    {
        run.parallel_origin = origin.get();
        run.barriers = std::move(barriers);
        run.spill = std::move(spill);
        run.parallel_fragment = std::move(fragment);
        run.parallel_outputs = outputs;
        if (status != 0)
            failParallel(run, status, "initialization", failure);
        require(run.parallel_fragment && run.parallel_outputs, "missing multi-lane HashAgg");
    }
};

// A lane that builds: its input, and after it the merge.
class BuildLane
{
public:
    BuildLane(Run & run_, size_t lane_)
        : run(run_)
        , lane(lane_)
    {}

    // Without a block, the input ends.
    std::optional<OperatorStatus> offer(Block && block, TiForthBound::BoundaryLane * boundary)
    {
        if (!block)
        {
            ended = true;
            return after(scheduled_count_parallel_offer(run.parallel_fragment.get(), lane, nullptr));
        }
        const UInt64 arrived = boundary ? boundary->arrival() : 0;
        auto owner = std::make_unique<TiForthBound::NativePage>();
        owner->block = std::move(block);
        const auto page = owner->describe(run.input_names, run.hashed_input, boundary);
        owner.release();
        if (boundary)
            boundary->beforeImport();
        const int status = scheduled_count_parallel_offer(run.parallel_fragment.get(), lane, &page);
        if (boundary)
            boundary->imported(arrived);
        return after(status);
    }
    bool isParked() const { return parked; }
    std::optional<OperatorStatus> resume()
    {
        return after(scheduled_count_parallel_resume(run.parallel_fragment.get(), lane));
    }
    bool hasEnded() const { return ended; }

private:
    // Nothing when the lane has done what it was called for.
    std::optional<OperatorStatus> after(int status)
    {
        if (run.spill)
        {
            // The first lane that goes on after the end of all input asks for every
            // lane once more. From there this one may wait for the merge.
            if (ended && (parked || status != count_lane_waits))
                run.spill->endInput();
            else if (!ended && status == 0)
                run.spill->written(lane);
        }
        const auto wait = parkedOn(status);
        parked = wait.has_value();
        if (!parked)
            checkParallel(run, status, ended ? "merge" : "build input");
        return wait;
    }

    Run & run;
    const size_t lane;
    bool ended = false, parked = false;
};

class ParallelBuild final
    : public SinkOp
    , public TiForthBound::Metered
{
public:
    ParallelBuild(PipelineExecutorContext & exec, const String & req, Run & run_, size_t lane_)
        : SinkOp(exec, req)
        , run(run_)
        , lane(lane_)
        , build(run, lane)
    {
        boundary = TiForthBound::boundaryLane(run.ctx, run.bound_executor_id, getName(), lane, log);
        if (boundary)
            boundary->attachFragment(run.boundary_receipt);
    }

    String getName() const override { return "TiForthCountBuildSinkOp"; }
    void operatePrefixImpl() override { recordOpen(log); }
    void operateSuffixImpl() override
    {
        const auto & origin = *static_cast<const ParallelCountOrigin *>(run.parallel_origin);
        if (!origin.expressions.empty())
            origin.expressions[lane].excludeFrom(profile_info);
    }

    OperatorStatus prepareImpl() override
    {
        if (!build.isParked())
            return OperatorStatus::NEED_INPUT;
        const TiForthBound::BoundaryLane::Call call(boundary.get());
        return built(build.resume());
    }

    OperatorStatus writeImpl(Block && block) override
    {
        const TiForthBound::BoundaryLane::Call call(boundary.get());
        return built(build.offer(std::move(block), boundary.get()));
    }

    OperatorStatus executeIOImpl() override
    {
        checkParallel(run, scheduled_count_parallel_run_io(run.parallel_fragment.get(), lane), "temporary file");
        // The pipeline goes on with `prepare`.
        return OperatorStatus::NEED_INPUT;
    }

private:
    OperatorStatus built(const std::optional<OperatorStatus> & wait) const
    {
        return wait.value_or(build.hasEnded() ? OperatorStatus::FINISHED : OperatorStatus::NEED_INPUT);
    }

    Run & run;
    const size_t lane;
    BuildLane build;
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
    TiForthBound::appendResult(input, type, *result, rows);
    return result;
}

#ifdef TIFORTH_SERVER_ADAPTER
// The next page of a lane's output, or an empty block after the last one, unless
// the lane has to wait for a temporary file.
OperatorStatus readParallel(
    Run & run,
    size_t lane,
    const Block & header,
    TiForthBound::BoundaryLane * boundary,
    Block & block)
{
    CountPage page{};
    page.boundary = boundary ? boundary->bridge() : nullptr;
    const int status = scheduled_count_parallel_read(run.parallel_fragment.get(), lane, &page);
    if (const auto wait = parkedOn(status))
        return *wait;
    block = {};
    if (status == 3)
        return OperatorStatus::HAS_OUTPUT;
    checkParallel(run, status, "result source");
    std::unique_ptr<void, decltype(&scheduled_count_drop_page)> owner(page.handle, scheduled_count_drop_page);
    require(owner && page.rows && page.width == header.columns(), "invalid parallel COUNT result page");
    Columns columns(page.width);
    for (size_t slot = 0; slot < page.width; ++slot)
        columns[slot] = materialize(page.columns[slot], header.getByPosition(slot).type, page.rows);
    block = header.cloneWithColumns(std::move(columns));
    placeResult(boundary, block, page.rows);
    return OperatorStatus::HAS_OUTPUT;
}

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
        return readParallel(run, lane, header, boundary.get(), block);
    }

    OperatorStatus executeIOImpl() override
    {
        checkParallel(run, scheduled_count_parallel_run_io(run.parallel_fragment.get(), lane), "temporary file");
        // The pipeline goes on with `read`.
        return OperatorStatus::HAS_OUTPUT;
    }

private:
    Run & run;
    const size_t lane;
};

// A lane of a fine-grained aggregate that may write its groups into temporary
// files: a fragment of its own, with all of the build, the merge and the output.
class SpillingTransform final
    : public TransformOp
    , public TiForthBound::Metered
{
public:
    SpillingTransform(
        PipelineExecutorContext & exec,
        const String & req,
        const Context & ctx,
        const Prepared & plan,
        OpenedLanes && lane,
        const String & executor_id,
        size_t index,
        const std::shared_ptr<TiForthBound::FragmentBoundaryReceipt> & receipt)
        : TransformOp(exec, req)
        , run(ctx, true, false, 0)
        , build(run, 0)
    {
        boundary = TiForthBound::boundaryLane(ctx, executor_id, getName(), index, log);
        if (boundary)
            boundary->attachFragment(receipt);
        run.input_names = plan.input;
        run.hashed_input = plan.hashed_input;
        run.call_error = plan.error;
        run.aggregate_header = plan.output;
        lane.moveTo(run);
        require(run.parallel_outputs == 1, "a lone lane with several outputs");
    }

    String getName() const override { return "TiForthHashAggLocal"; }
    void operatePrefixImpl() override { recordOpen(log); }

protected:
    void transformHeaderImpl(Block & header_) override { header_ = run.aggregate_header; }

    OperatorStatus transformImpl(Block & block) override
    {
        const TiForthBound::BoundaryLane::Call call(boundary.get());
        return built(build.offer(std::move(block), boundary.get()), block);
    }

    OperatorStatus tryOutputImpl(Block & block) override
    {
        const TiForthBound::BoundaryLane::Call call(boundary.get());
        if (reads)
            return read(block);
        return build.isParked() ? built(build.resume(), block) : OperatorStatus::NEED_INPUT;
    }

    OperatorStatus executeIOImpl() override
    {
        checkParallel(run, scheduled_count_parallel_run_io(run.parallel_fragment.get(), 0), "temporary file");
        // The pipeline goes on with `tryOutput`.
        return OperatorStatus::HAS_OUTPUT;
    }

private:
    OperatorStatus built(const std::optional<OperatorStatus> & wait, Block & block)
    {
        if (wait)
            return *wait;
        if (!build.hasEnded())
            return OperatorStatus::NEED_INPUT;
        checkParallel(run, scheduled_count_parallel_publish(run.parallel_fragment.get()), "publish");
        reads = true;
        return read(block);
    }

    OperatorStatus read(Block & block)
    {
        block = {};
        if (!run.parallel_fragment)
            return OperatorStatus::HAS_OUTPUT;
        const auto status = readParallel(run, 0, run.aggregate_header, boundary.get(), block);
        if (status == OperatorStatus::HAS_OUTPUT && !block)
            run.parallel_fragment.reset();
        return status;
    }

    Run run;
    BuildLane build;
    bool reads = false;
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
        const Prepared & plan,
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
        run.input_names = plan.input;
        run.hashed_input = plan.hashed_input;
        run.call_error = plan.error;
        run.aggregate_header = plan.output;
        run.audit = std::move(lane.audit);
        run.fragment = std::move(lane.fragment);
    }

    void operatePrefixImpl() override { recordOpen(log); }

    String getName() const override
    {
        if (scalar)
            return "TiForthScalarAggLocal";
        if (execution == CountExecution::Auto)
            return "TiForthHashAggAuto";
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
// An aggregate that TiForth has no service for. TiFlash runs it, and its route
// record names the inventory code and the cause.
struct RouteDecline
{
    const char * code;
    String text;
};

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

// Pending failure reasons belong to the calling thread. Read them before
// another bridge operation. A quota refusal carries the host's own exception.
std::optional<TiForthBridge::ClassifiedFailure> takeFailureForStatus(int status)
{
    if (status == 0 || status == 1)
        return {};
    return TiForthBridge::takeClassifiedFailure();
}

std::optional<std::string> takeBindingFailure(int status)
{
    auto failure = takeFailureForStatus(status);
    if (!failure)
        return {};
    if (failure->kind == TiForthBridge::FailureKind::Mismatch)
        throw std::logic_error(
            "internal error: TiForth aggregate bridge contract mismatch at binding: " + failure->reason);
    return std::move(failure->reason);
}

// Opening a prepared plan can fail due to quota, cancellation or a broken
// bridge contract. It cannot change the planner's choice of route.
std::optional<std::string> takeOpenFailure(int status, bool host_error, const char * phase)
{
    auto failure = takeFailureForStatus(status);
    if (!failure)
        return {};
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
    Run & run, const Context & ctx, const LoggerPtr & log, const String & executor_id, const RouteDecline & decline)
{
    const String source = "tiflash_aggregate_binding";
    const auto cause = TiForthBound::declineCause(source, decline.text);
    TiForthBound::declineStage(ctx, executor_id, source, decline.text, decline.code);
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

#ifndef TIFORTH_SERVER_ADAPTER
// The classic driver has no temporary files, so TiFlash runs an aggregate that may
// spill. TiDB sends a spill ratio with every request, but the query is in auto spill
// mode only when it also has a memory limit (prepareQueryLevelMemoryTracker).
std::optional<RouteDecline> declineSpill(const Context & ctx, CountExecution execution)
{
    const bool automatic = ctx.getDAGContext()->isInAutoSpillMode();
    if (ctx.getSettingsRef().max_bytes_before_external_group_by != 0
        || (automatic && execution == CountExecution::Breaker))
        return RouteDecline{"F21", "native aggregation spill without a bound spill service"};
    if (automatic && execution != CountExecution::Streaming)
        return RouteDecline{"F21", "local native automatic spill without a bound spill service"};
    return {};
}
#endif
} // namespace

struct PreparedCount
{
    explicit PreparedCount(CountExecution execution_)
        : execution(execution_)
    {}

    struct Prefix
    {
        TiForthBound::ExpressionInput expressions;
        Block aggregate_input;
    };
    const CountExecution execution;
    std::optional<Prepared> descriptor;
    BoundCountPtr bound{nullptr, scheduled_count_drop_plan};
    std::optional<RouteDecline> decline;
    std::optional<Prefix> prefix;
};

PhysicalPlanNodePtr fragmentSource(const PreparedCount * prepared)
{ return prepared && prepared->prefix ? prepared->prefix->expressions.source : nullptr; }

Names aggregateInputs(const PreparedCount * prepared)
{ return prepared && prepared->descriptor ? prepared->descriptor->input : Names{}; }

namespace
{
std::optional<PreparedCount::Prefix> preparePrefix(
    const BoundCountPlan * bound,
    const Prepared & aggregate,
    const PhysicalPlanNodePtr & child,
    const ExpressionActionsPtr & actions)
{
    if (!aggregate.hashed_input.empty() || !actions)
        return {};
    // COUNT of a literal may leave its constant in the host's sample block
    // even after binding has removed the argument slot. Such an unused
    // constant has no evaluation effect. Actual aggregate inputs must still
    // come from the preceding expression's output columns.
    const auto position_only = [](const auto & action) {
        return action.type == ExpressionAction::PROJECT || action.type == ExpressionAction::REMOVE_COLUMN
            || action.type == ExpressionAction::COPY_COLUMN || action.type == ExpressionAction::ADD_COLUMN;
    };
    if (!std::all_of(actions->getActions().begin(), actions->getActions().end(), position_only))
        return {};
    if (!TiForthBound::feedsAggregation(child))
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
    {
        const auto found = positions.find(projected.getByName(name).column.get());
        if (found == positions.end())
            return {};
        slots.push_back(found->second);
    }
    auto expressions = TiForthBound::expressionInput(child, slots);
    if (!expressions)
        return {};
    const auto & exports = expressions->columns->exports;
    if (!scheduled_count_prefix_matches(
            bound,
            expressions->pipes.data(),
            expressions->pipes.size(),
            expressions->columns->input_names.size(),
            exports.data(),
            exports.size()))
        return {};

    return PreparedCount::Prefix{std::move(*expressions), actions->getSampleBlock()};
}
} // namespace

// Only the server's driver runs the expressions in front of an aggregate as its
// input. The classic one opens the aggregate alone, so they keep their own stage.
#ifdef TIFORTH_SERVER_ADAPTER
constexpr bool folds_input = true;
#else
constexpr bool folds_input = false;
#endif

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
    const Names & planner_call_names)
{
    const auto * dag = ctx.getDAGContext();
#ifdef TIFORTH_SERVER_ADAPTER
    if (!dag || !dag->tiforth.enabled || dag->getExecutionMode() != ExecutionMode::Pipeline)
        return {};
#else
    // The classic fixture builds against stock TiFlash, whose DAGContext has no
    // TiForth switch; its registration below decides instead.
    if (!dag || dag->getExecutionMode() != ExecutionMode::Pipeline)
        return {};
#endif
    const auto * fixture = active.load();
    const bool classic = fixture && &fixture->ctx == &ctx;
    if (classic ? !fixture->enabled : !TiForthBound::registered(ctx))
        return {};

    const Names * call_names = &planner_call_names;
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
    if (classic && fixture->planner_call_names)
        call_names = &*fixture->planner_call_names;
#endif
    const auto & aggregate_call_names = *call_names;
    auto plan = std::make_shared<PreparedCount>(execution);
#ifndef TIFORTH_SERVER_ADAPTER
    plan->decline = declineSpill(ctx, execution);
    if (plan->decline)
        return plan;
#endif
    // TiDB marks no phase on an aggregate without functions. Its groups are
    // the same rows in either phase, and only a partial one passes them through.
    const bool final_calls = final && aggregation.agg_func_size() != 0;
    auto numbered = aggregates;
    AggregationInterpreterHelper::fillArgColumnNumbers(numbered, before_aggregate->getSampleBlock());
    plan->descriptor.emplace(
        Binder(ctx, executor_id, aggregation, child->getSampleBlock(), *before_aggregate, numbered, final_calls)
            .bind(execution, keys, collators, key_ref_agg_func, agg_func_ref_key, aggregate_call_names));
    int status = 0;
    plan->bound = bindBridgePlan(ctx, *plan->descriptor, execution, final_calls, status);
    if (status != 0)
        failBridge(Audit{}, status, "binding", takeBindingFailure(status));
    if (execution == CountExecution::Breaker && !classic)
    {
        if (folds_input)
            plan->prefix = preparePrefix(plan->bound.get(), *plan->descriptor, child, before_aggregate);
        if (plan->prefix)
            TiForthBound::recordFoldedInput(ctx, executor_id, plan->prefix->expressions.members);
        else
            TiForthBound::recordSegmentCut(ctx, executor_id, child);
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
    PipelineExecutorContext & exec,
    const Prepared & plan,
    const BoundCountPlan * bound,
    size_t lanes,
    [[maybe_unused]] const std::shared_ptr<Audit> & fixture_grants)
{
    StartedTransforms started;
    require(lanes && bound, "missing native aggregate transform plan or lanes");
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
            started.reason = takeOpenFailure(started.status, host_error, "transform initialization");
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
            started.reason = takeOpenFailure(status, static_cast<bool>(lane.audit->error), "transform initialization");
            started.status = status;
            started.audit = lane.audit;
            break;
        }
    }
    return started;
}

#ifdef TIFORTH_SERVER_ADAPTER
// Where and when the lanes of a keyed aggregate write their groups: one for all lanes
// that build together, and one for each lane of a fine-grained aggregate. Empty when
// TiFlash keeps the groups in memory, as it always does those of an aggregate that
// passes rows through.
std::vector<std::shared_ptr<TiForthSpill::AggregateSpill>> aggregateSpills(
    const Context & ctx,
    PipelineExecutorContext & exec,
    const PreparedCount & prepared,
    size_t lanes,
    const String & executor_id,
    const LoggerPtr & log)
{
    const size_t threshold = ctx.getSettingsRef().max_bytes_before_external_group_by;
    const bool automatic = ctx.getDAGContext()->isInAutoSpillMode();
    const bool fine_grained = prepared.execution == CountExecution::Local;
    if ((!threshold && !automatic) || prepared.descriptor->groups.empty()
        || !(fine_grained || prepared.execution == CountExecution::Breaker))
        return {};
    const auto files
        = TiForthSpill::openFiles(ctx, fmt::format("{}_{}_aggregation", log->identifier(), executor_id), log);
    const size_t count = fine_grained ? lanes : 1;
    // Lanes of one executor that TiFlash asks for memory together.
    std::shared_ptr<FineGrainedOperatorSpillContext> together;
    if (automatic && count > 1)
        together = std::make_shared<FineGrainedOperatorSpillContext>("aggregation", log);
    std::vector<std::shared_ptr<TiForthSpill::AggregateSpill>> spills(count);
    for (auto & spill : spills)
    {
        spill = std::make_shared<TiForthSpill::AggregateSpill>(
            files,
            fine_grained ? 1 : lanes,
            getAverageThreshold(threshold, count),
            log);
        if (together)
            together->addOperatorSpillContext(spill->context);
        else
            exec.registerOperatorSpillContext(spill->context);
    }
    if (together)
        exec.registerOperatorSpillContext(together);
    return spills;
}

OpenedLanes openLanes(
    const Context & ctx,
    PipelineExecutorContext & exec,
    const PreparedCount & prepared,
    size_t lanes,
    std::shared_ptr<TiForthSpill::AggregateSpill> spill)
{
    OpenedLanes opened{
        .origin = std::make_shared<ParallelCountOrigin>(exec, ctx),
        .spill = std::move(spill),
    };
    auto & origin = opened.origin;
    std::optional<NativeCountPrefix> prefix;
    if (prepared.prefix)
    {
        const auto & input = prepared.prefix->expressions;
        prefix.emplace(NativeCountPrefix{
            input.pipes.data(),
            input.pipes.size(),
            input.columns->input_names.size(),
            input.columns->exports.data(),
            input.columns->exports.size(),
            {origin.get(), reportParallelCondition, calledParallelExpression},
        });
        origin->expressions.reserve(lanes);
        for (size_t lane = 0; lane < lanes; ++lane)
            origin->expressions.emplace_back(input.members.size());
    }
    std::optional<CountSpill> files;
    if (opened.spill)
        files.emplace(CountSpill{
            TiForthSpill::bridge(opened.spill->files),
            opened.spill.get(),
            TiForthSpill::AggregateSpill::requested,
        });
    // Keep an owner in C++ through initialization so a Rust bind error
    // can still propagate the originating tracker exception.
    auto * owner = new std::shared_ptr<ParallelCountOrigin>(origin);
    ParallelCountFragment * started = nullptr;
    size_t stages = 0;
    opened.status = scheduled_count_parallel_open(
        prepared.bound.get(),
        prefix ? &*prefix : nullptr,
        files ? &*files : nullptr,
        {owner, allocateParallel, releaseParallel, dropParallelHandle},
        lanes,
        cancelledParallel,
        opened.barriers->exports(),
        &started,
        &stages,
        &opened.outputs);
    opened.fragment.reset(started);
    opened.barriers->expect(exec, stages);
    opened.failure = takeOpenFailure(opened.status, static_cast<bool>(parallelError(*origin)), "initialization");
    return opened;
}
#endif

bool installBuild(
    Run * run,
    const Context & ctx,
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    const LoggerPtr & log,
    const String & executor_id,
    const AggregateContext * aggregate,
    const Block & input_header,
    const Names & keys,
    const AggregateDescriptions & aggregates,
    const std::optional<size_t> & projected_key,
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
    if (!prepared)
        return false;
    const size_t build_lanes = group.concurrency();
    bindingInvariant(build_lanes > 0, "a native aggregate without a build lane");
    bool parallel = false;
#ifdef TIFORTH_SERVER_ADAPTER
    // The server opens the same build and merge phases at any DOP. The
    // fixture trace still needs its dedicated queue and audit hooks.
    parallel = !run->traced;
#endif
    // Only the classic driver lacks multiple build lanes. This execution
    // constraint does not cause a second SQL binding.
    if (!parallel && build_lanes != 1)
    {
        declineRoute(
            *run,
            ctx,
            log,
            executor_id,
            {"F19", "a native concurrency that requires multiple build lanes"});
        return false;
    }
    if (prepared->decline)
    {
        declineRoute(*run, ctx, log, executor_id, *prepared->decline);
        return false;
    }

    require(prepared->execution == CountExecution::Breaker, "expected a planned blocking aggregate");
    const auto & plan = *prepared->descriptor;
    const auto * bound = prepared->bound.get();
    for (const auto & name : plan.input)
        bindingInvariant(input_header.has(name), "a planned aggregate input was pruned");

    FragmentPtr fragment{nullptr, scheduled_count_drop};
    int status = 0;
    std::optional<std::string> failure;
#ifdef TIFORTH_SERVER_ADAPTER
    OpenedLanes opened;
    if (parallel)
    {
        auto spills = aggregateSpills(ctx, exec, *prepared, build_lanes, executor_id, log);
        opened = openLanes(ctx, exec, *prepared, build_lanes, spills.empty() ? nullptr : std::move(spills.front()));
    }
    else
#endif
    {
        require(!prepared->prefix, "this driver does not run the expressions in front of an aggregate");
        const auto & tracker = exec.getMemoryTracker();
        auto origin = std::make_unique<Origin>(tracker, run->audit, exec, run->retain_page != 0);
        CountFragment * started = nullptr;
        status = scheduled_count_open(bound, {origin.release(), allocate, release, dropOrigin}, cancelled, &started);
        fragment.reset(started);
        failure = takeOpenFailure(status, static_cast<bool>(run->audit->error), "build initialization");
    }

    // Commit the route.
    run->exec = &exec;
    run->route = Route::Unsupported;
    ++run->bind_attempts;
    run->bound_executor_id = executor_id;
    run->submitted_aggregations.push_back(originalAggregation(ctx, executor_id).SerializeAsString());
    run->boundary_receipt = TiForthBound::fragmentBoundaryReceipt(ctx, executor_id, log->identifier());
    run->aggregate_header = plan.output;
    run->input_names = plan.input;
    run->hashed_input = plan.hashed_input;
    run->call_error = plan.error;
    run->scalar_count_layout = plan.groups.size() == 1 && plan.output_groups.size() == 1 && plan.calls.size() == 1
        && removeNullable(input_header.getByName(run->input_names[plan.groups[0]]).type)->getTypeId()
            == TypeIndex::Int64;
    if (projected_key)
        run->input_names[plan.groups.front()] = group.getCurrentHeader().getByPosition(*projected_key).name;
    if (prepared->prefix)
        run->input_names = prepared->prefix->expressions.columns->input_names;
#ifdef TIFORTH_SERVER_ADAPTER
    if (parallel)
    {
        opened.moveTo(*run);
        if (prepared->prefix)
        {
            Names ids;
            for (const auto & [id, op] : prepared->prefix->expressions.members)
                ids.push_back(id);
            std::vector<const TiForthBound::FoldedProfile *> profiles;
            for (const auto & profile : opened.origin->expressions)
                profiles.push_back(&profile);
            TiForthBound::FoldedProfile::publish(*ctx.getDAGContext(), ids, profiles);
        }
        run->route = Route::Selected;
        run->aggregate = aggregate;
        run->folded_input_projection = projected_key.has_value() || prepared->prefix.has_value();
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
    const PreparedCount * prepared)
{
    auto * query = registeredQuery(ctx, exec);
    auto * run = query ? query : active.load();
    const auto * prefix = prepared && prepared->prefix ? &*prepared->prefix : nullptr;
    if (prefix)
        require(query && query->enabled, "a folded aggregate input requires the Pipeline query registration");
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
    const auto projected_key = !prepared || prepared->decline || prefix
        ? std::optional<size_t>{}
        : projectBuildKey(run, ctx, group, actions, keys, input_header);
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
    // A declined route returns false like any native one: the host then
    // applies the projection it left unapplied.
    const bool selected = installBuild(
        run,
        ctx,
        exec,
        group,
        log,
        executor_id,
        aggregate,
        input_header,
        keys,
        aggregates,
        projected_key,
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
    const Block & input,
    const PreparedCount * prepared)
{
    auto * query = registeredQuery(ctx, exec);
    auto * run = query ? query : active.load();
    if (!run || &run->ctx != &ctx)
        return false;
    if (!run->enabled || !prepared)
    {
        std::lock_guard lock(run->branches_mutex);
        ++run->native_aggregates;
        run->native_aggregate_ids.push_back(executor_id);
        return false;
    }
    if (prepared->decline)
    {
        std::lock_guard lock(run->branches_mutex);
        declineRoute(*run, ctx, log, executor_id, *prepared->decline);
        return false;
    }
    const auto execution = prepared->execution;
    require(execution != CountExecution::Breaker, "expected a planned aggregate transform");
    const auto & plan = *prepared->descriptor;
    for (const auto & name : plan.input)
        bindingInvariant(input.has(name), "a planned aggregate input was pruned");
    StartedTransforms started;
#ifdef TIFORTH_SERVER_ADAPTER
    std::vector<OpenedLanes> spilling;
    for (auto & spill : aggregateSpills(ctx, exec, *prepared, group.concurrency(), executor_id, log))
        spilling.push_back(openLanes(ctx, exec, *prepared, 1, std::move(spill)));
    if (spilling.empty())
#endif
        // Each task keeps its own input and allocator error state.
        started = startTransforms(
            exec,
            plan,
            prepared->bound.get(),
            group.concurrency(),
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
            query ? nullptr : run->audit
#else
        nullptr
#endif
        );

    // Commit the route.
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
    run->submitted_aggregations.push_back(originalAggregation(ctx, executor_id).SerializeAsString());
    if (started.status != 0)
    {
        started.audit->failure_phase = "transform initialization";
        failBridge(*started.audit, started.status, "transform initialization", started.reason);
    }
    const auto receipt = TiForthBound::fragmentBoundaryReceipt(ctx, executor_id, log->identifier());
    size_t lane = 0;
    group.transform([&](auto & builder) {
        const size_t index = lane++;
        const auto append = [&](auto transform) {
            TiForthBound::linkLane(builder, *transform);
            builder.appendTransformOp(std::move(transform));
            ++run->pipe_transforms;
        };
#ifdef TIFORTH_SERVER_ADAPTER
        if (!spilling.empty())
            return append(std::make_unique<SpillingTransform>(
                exec,
                log->identifier(),
                ctx,
                plan,
                std::move(spilling.at(index)),
                executor_id,
                index,
                receipt));
#endif
        append(std::make_unique<AggregateTransform>(
            exec,
            log->identifier(),
            ctx,
            plan,
            std::move(started.lanes.at(index)),
            execution,
            plan.groups.empty(),
            executor_id,
            index,
            receipt));
    });
    return true;
}

bool finishBuild(PipelineExecutorContext & exec, const AggregateContext * aggregate)
{
    auto * run = bound(exec, aggregate);
    if (!run)
        return false;
    if (exec.isCancelled())
        return true;
#ifdef TIFORTH_SERVER_ADAPTER
    if (run->parallel_fragment)
    {
        checkParallel(*run, scheduled_count_parallel_publish(run->parallel_fragment.get()), "publish");
        return true;
    }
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
