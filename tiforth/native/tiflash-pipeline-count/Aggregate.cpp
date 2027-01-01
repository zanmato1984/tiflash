#include <Common/Exception.h>
#include <Common/ThresholdUtils.h>
#include <Common/TiFlashException.h>
#include <Core/FineGrainedOperatorSpillContext.h>
#include <Flash/Coprocessor/AggregationInterpreterHelper.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Coprocessor/InterpreterUtils.h>
#include <Flash/Executor/PipelineExecutorContext.h>
#include <Flash/Statistics/traverseExecutors.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Operators/Operator.h>

#include <algorithm>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <utility>

#include "../tiflash-bound/BoundDiagnostic.h"
#include "../tiflash-bound/BoundPlan.h"
#include "../tiflash-bound/FragmentRun.h"
#include "../tiflash-bound/NativeBlock.h"
#include "../tiflash-bound/RouteLog.h"
#include "../tiflash-spill/AggregateSpill.h"
#include "../tiflash/BridgeFailure.h"
#include "../tiflash/QueryAllocator.h"
#include "Binding.h"
#include "CountBridge.h"

namespace DB::ErrorCodes
{
extern const int QUERY_WAS_CANCELLED;
} // namespace DB::ErrorCodes

namespace DB::TiForthCount
{
// What TiForth runs for an aggregate. Bound while the query is planned.
struct PreparedCount
{
    CountExecution execution;
    Prepared described;
    std::unique_ptr<BoundCountPlan, decltype(&scheduled_count_drop_plan)> bound{nullptr, scheduled_count_drop_plan};
    // Of a blocking aggregate.
    std::shared_ptr<TiForthBound::AggregateInput> input;
};

namespace
{
void require(bool ok, const char * message)
{
    if (!ok)
        throw std::runtime_error(message);
}

// The query that a fragment runs for: its memory, and the errors of TiFlash's own that
// a call of the bridge runs into.
struct Origin
{
    Origin(
        PipelineExecutorContext & exec_,
        const Context & ctx_,
        const PreparedCount & plan,
        const String & executor_id)
        : tracker(exec_.getMemoryTracker())
        , exec(exec_)
        , ctx(ctx_)
        , call_error(plan.described.error)
        , tables(ctx_.getDAGContext()->getAggregationProfileInfo(executor_id))
    {}

    const MemoryTrackerPtr tracker;
    const PipelineExecutorContext & exec;
    const Context & ctx;
    const CallErrorPtr call_error;
    // For the execution summary.
    const AggregationProfileInfoPtr tables;
    TiForthSpill::FilesPtr files;

    void fail(std::exception_ptr value)
    {
        std::lock_guard lock(mutex);
        if (!error)
            error = std::move(value);
    }
    void refuse(std::exception_ptr value)
    {
        std::lock_guard lock(mutex);
        refused = std::move(value);
    }

    // Report a failed call. TiFlash's own error wins over the bridge's reason.
    void check(int status, const char * phase)
    {
        if (status == 0)
            return;
        // A quota refusal (1) leaves no reason. Take any other one on this thread now,
        // also when an error of TiFlash's wins below.
        std::optional<std::string> reason;
        if (status != 1)
            reason = TiForthBridge::takeFailure();
        report(status, phase, reason);
    }
    // The same when a fragment opens. Its plan is bound, so what fails is the query,
    // or a broken contract with the bridge.
    void checkOpen(int status)
    {
        constexpr auto phase = "initialization";
        if (status == 0)
            return;
        if (status == count_lane_cancelled)
            throw Exception("Query was cancelled", ErrorCodes::QUERY_WAS_CANCELLED);
        std::optional<std::string> reason;
        if (status != 1)
            if (auto failure = TiForthBridge::takeClassifiedFailure())
            {
                if (failure->kind == TiForthBridge::FailureKind::Mismatch && !hostError(status))
                    throw std::logic_error(
                        "internal error: TiForth aggregate bridge contract mismatch at " + std::string(phase) + ": "
                        + failure->reason);
                reason = std::move(failure->reason);
            }
        report(status, phase, reason);
    }

    // Throw the error of TiFlash's own that made a call fail, if there is one. An SQL
    // error wins over a temporary file's, and that over a refused allocation, which
    // only fails a call that wanted `memory`.
    void rethrowFailure(bool memory)
    {
        if (const auto failure = hostError(0))
            std::rethrow_exception(failure);
        if (files)
            files->rethrowFailure();
        if (const auto failure = hostError(memory ? 1 : 0))
            std::rethrow_exception(failure);
        if (const auto failure = call_error->get())
            std::rethrow_exception(failure);
    }

private:
    std::exception_ptr hostError(int status)
    {
        std::lock_guard lock(mutex);
        return error || status != 1 ? error : refused;
    }
    [[noreturn]] void report(int status, const char * phase, const std::optional<std::string> & reason)
    {
        rethrowFailure(status == 1);
        if (!reason)
            throw std::logic_error(
                "internal error: TiForth multi-lane COUNT bridge returned " + std::to_string(status) + " at " + phase
                + " without a reason");
        throw std::runtime_error(
            TiForthBridge::describeFailure(std::string("scheduled multi-lane COUNT failed at ") + phase, reason));
    }

    std::mutex mutex;
    std::exception_ptr error;
    // The last allocation over the query's limit. A lane that can write its groups
    // into a file goes on without it, so only a call that fails for want of memory
    // reports it.
    std::exception_ptr refused;
};
using OriginPtr = std::shared_ptr<Origin>;

// Each of the bridge's hosts holds an owner of its origin.
Origin & originOf(void * host) { return **static_cast<OriginPtr *>(host); }

int allocate(void * host, size_t bytes, size_t alignment, size_t charge, uint16_t, uint16_t, void ** out) noexcept
{
    auto & origin = originOf(host);
    try
    {
        *out = TiForthBridge::QueryAllocator::allocate(*origin.tracker, bytes, alignment, charge);
        return 0;
    }
    catch (const TiFlashException & ex)
    {
        if (ex.getError().is(Errors::Coprocessor::MemoryLimitExceeded))
        {
            origin.refuse(std::current_exception());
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

bool room(void * host, size_t charge) noexcept
{
    return TiForthBridge::QueryAllocator::hasRoom(*originOf(host).tracker, charge);
}

void release(void * host, void * data, size_t bytes, size_t charge, uint16_t, uint16_t) noexcept
{
    TiForthBridge::QueryAllocator::release(*originOf(host).tracker, data, bytes, charge);
}

void filled(void * host, size_t groups, size_t bytes) noexcept
{
    if (const auto & tables = originOf(host).tables)
        tables->mergeHashTableStats(
            {.size = groups, .size_kind = HashTableSizeKind::DistinctKeyCount, .memory_bytes = bytes});
}

void dropHost(void * host) noexcept { delete static_cast<OriginPtr *>(host); }

FlashCountHost exportHost(const OriginPtr & origin)
{
    return {new OriginPtr(origin), allocate, room, release, filled, dropHost};
}

bool cancelled(void * host) noexcept { return originOf(host).exec.isCancelled(); }

} // namespace

// The lanes of an aggregate that build together and then hand on the merged groups.
struct Run final : public TiForthBound::AggregateBuild
{
    Run(std::shared_ptr<const PreparedCount> plan_,
        OriginPtr origin_,
        const String & executor_id_,
        const std::shared_ptr<TiForthBound::FragmentBoundaryReceipt> & receipt_,
        std::shared_ptr<TiForthSpill::AggregateSpill> spill_)
        : plan(std::move(plan_))
        , origin(std::move(origin_))
        , executor_id(executor_id_)
        , boundaries(receipt_)
        , spill(std::move(spill_))
    {}

    const std::shared_ptr<const PreparedCount> plan;
    const OriginPtr origin;
    const String executor_id;
    const std::shared_ptr<TiForthBound::FragmentBoundaryReceipt> boundaries;
    // Both outlive the fragment, whose lanes use them. The barriers are those of a
    // lone lane.
    TiForthBridge::Barriers barriers;
    const std::shared_ptr<TiForthSpill::AggregateSpill> spill;
    std::unique_ptr<ParallelCountFragment, decltype(&scheduled_count_parallel_drop)> fragment{
        nullptr,
        scheduled_count_parallel_drop};
    // The lanes that return the result: at most so many until it is published.
    size_t outputs = 0;

    const ParallelCountFragment * handle() const override { return fragment.get(); }
    const TiForthBound::RowHashes & hashes() const override { return plan->described.hashed_input; }
    const std::shared_ptr<TiForthBound::FragmentBoundaryReceipt> & receipt() const override { return boundaries; }
    void rethrowFailure(bool memory) const override { origin->rethrowFailure(memory); }

    // The receipt of the lane `lane`, whose operator is `op`.
    TiForthBound::BoundaryLanePtr boundary(const Operator & op, size_t lane, const LoggerPtr & log) const
    {
        auto made = TiForthBound::boundaryLane(origin->ctx, executor_id, op.getName(), lane, log);
        if (made)
            made->attachFragment(boundaries);
        return made;
    }
    void check(int status, const char * phase) const { origin->check(status, phase); }
    void runIO(size_t lane) const
    {
        check(scheduled_count_parallel_run_io(fragment.get(), lane), "temporary file");
    }
    void publish() { check(scheduled_count_parallel_publish(fragment.get(), &outputs), "publish"); }
};

namespace
{
// What the operator of a lane returns when the lane has not finished its call: it
// waits for the other lanes, or for a temporary file, or its query was cancelled.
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
    case count_lane_cancelled:
        return OperatorStatus::CANCELLED;
    default:
        return {};
    }
}

// Hand a block to `offer`, a call of the bridge that takes the page over.
template <typename Offer>
int offerBlock(
    Block && block,
    const Names & input,
    const TiForthBound::RowHashes & hashes,
    TiForthBound::BoundaryLane * boundary,
    Offer && offer)
{
    const UInt64 arrived = boundary ? boundary->arrival() : 0;
    auto owner = std::make_unique<TiForthBound::NativePage>();
    owner->block = std::move(block);
    const auto page = owner->describe(input, hashes, boundary);
    owner.release();
    if (boundary)
        boundary->beforeImport();
    const int status = offer(&page);
    if (boundary)
        boundary->imported(arrived);
    return status;
}

// The page that `read`, a call of the bridge, gives as a block of `header`.
template <typename Read>
int readBlock(const Block & header, TiForthBound::BoundaryLane * boundary, Block & block, Read && read)
{
    CountPage page{};
    page.boundary = boundary ? boundary->bridge() : nullptr;
    const int status = read(&page);
    if (status != 0)
        return status;
    const std::unique_ptr<void, decltype(&scheduled_count_drop_page)> owner(page.handle, scheduled_count_drop_page);
    require(owner && page.rows && page.width == header.columns(), "invalid aggregate result page");
    MutableColumns columns;
    columns.reserve(page.width);
    for (size_t slot = 0; slot < page.width; ++slot)
    {
        const auto & type = header.getByPosition(slot).type;
        TiForthBound::appendResult(page.columns[slot], type, *columns.emplace_back(type->createColumn()), page.rows);
    }
    block = header.cloneWithColumns(std::move(columns));
    if (boundary)
        boundary->written(block.bytes(), page.rows);
    return 0;
}

// The next page of a lane's output, or an empty block after the last one, unless
// the lane has to wait for a temporary file.
OperatorStatus readLane(const Run & run, size_t lane, TiForthBound::BoundaryLane * boundary, Block & block)
{
    block = {};
    const int status = readBlock(run.plan->described.output, boundary, block, [&](CountPage * page) {
        return scheduled_count_parallel_read(run.fragment.get(), lane, page);
    });
    if (const auto wait = parkedOn(status))
        return *wait;
    if (status != count_lane_ended)
        run.check(status, "result source");
    return OperatorStatus::HAS_OUTPUT;
}

class ResultSource final
    : public SourceOp
    , public TiForthBound::Metered
{
public:
    ResultSource(
        PipelineExecutorContext & exec,
        const String & req,
        const std::shared_ptr<const Run> & run_,
        size_t lane_)
        : SourceOp(exec, req)
        , run(run_)
        , lane(lane_)
    {
        header = run->plan->described.output;
        boundary = run->boundary(*this, lane, log);
    }

    String getName() const override { return "TiForthCountConvergentSourceOp"; }
    void operatePrefixImpl() override { recordOpen(log); }

    OperatorStatus readImpl(Block & block) override
    {
        const TiForthBound::BoundaryLane::Call call(boundary.get());
        return readLane(*run, lane, boundary.get(), block);
    }

    OperatorStatus executeIOImpl() override
    {
        run->runIO(lane);
        // The pipeline goes on with `read`.
        return OperatorStatus::HAS_OUTPUT;
    }

private:
    const std::shared_ptr<const Run> run;
    const size_t lane;
};

// A lane of a fine-grained aggregate that is a fragment of its own, with all of the
// build, the merge and the output: one without keys, or one that may write its groups
// into temporary files.
class LoneLane final
    : public TransformOp
    , public TiForthBound::Metered
{
public:
    LoneLane(
        PipelineExecutorContext & exec,
        const String & req,
        std::unique_ptr<Run> && run_,
        size_t lane)
        : TransformOp(exec, req)
        , run(std::move(run_))
    {
        require(run->outputs == 1, "a lone lane with several outputs");
        boundary = run->boundary(*this, lane, log);
    }

    String getName() const override
    { return run->plan->described.groups.empty() ? "TiForthScalarAggLocal" : "TiForthHashAggLocal"; }
    void operatePrefixImpl() override { recordOpen(log); }

protected:
    void transformHeaderImpl(Block & header_) override { header_ = run->plan->described.output; }

    OperatorStatus transformImpl(Block & block) override
    {
        const TiForthBound::BoundaryLane::Call call(boundary.get());
        const auto & described = run->plan->described;
        const auto offer = [&](const BoundFlashPage * page) {
            return scheduled_count_parallel_offer(run->fragment.get(), 0, page);
        };
        ended = !block;
        const int status = ended
            ? offer(nullptr)
            : offerBlock(std::move(block), described.input, described.hashed_input, boundary.get(), offer);
        return built(status, block);
    }

    OperatorStatus tryOutputImpl(Block & block) override
    {
        const TiForthBound::BoundaryLane::Call call(boundary.get());
        if (reads)
            return read(block);
        if (!parked)
            return OperatorStatus::NEED_INPUT;
        return built(scheduled_count_parallel_resume(run->fragment.get(), 0), block);
    }

    OperatorStatus executeIOImpl() override
    {
        run->runIO(0);
        // The pipeline goes on with `tryOutput`.
        return OperatorStatus::HAS_OUTPUT;
    }

private:
    // After a call for the input or, once that has ended, for the merge.
    OperatorStatus built(int status, Block & block)
    {
        const auto wait = parkedOn(status);
        parked = wait.has_value();
        if (wait)
            return *wait;
        run->check(status, ended ? "merge" : "build input");
        if (!ended)
            return OperatorStatus::NEED_INPUT;
        run->publish();
        reads = true;
        return read(block);
    }

    OperatorStatus read(Block & block)
    {
        block = {};
        if (!run->fragment)
            return OperatorStatus::HAS_OUTPUT;
        const auto status = readLane(*run, 0, boundary.get(), block);
        if (status == OperatorStatus::HAS_OUTPUT && !block)
            run->fragment.reset();
        return status;
    }

    const std::unique_ptr<Run> run;
    bool ended = false, parked = false, reads = false;
};

using FragmentPtr = std::unique_ptr<CountFragment, decltype(&scheduled_count_drop)>;

// A lane that hands on groups while it reads its input, or at the end of it.
class TransformLane final
    : public TransformOp
    , public TiForthBound::Metered
{
public:
    TransformLane(
        PipelineExecutorContext & exec,
        const String & req,
        const String & executor_id,
        const std::shared_ptr<const PreparedCount> & plan_,
        const OriginPtr & origin_,
        FragmentPtr && fragment_,
        size_t lane,
        const std::shared_ptr<TiForthBound::FragmentBoundaryReceipt> & receipt)
        : TransformOp(exec, req)
        , plan(plan_)
        , origin(origin_)
        , fragment(std::move(fragment_))
    {
        boundary = TiForthBound::boundaryLane(origin->ctx, executor_id, getName(), lane, log);
        if (boundary)
            boundary->attachFragment(receipt);
    }

    String getName() const override
    {
        switch (plan->execution)
        {
        case CountExecution::Auto:
            return "TiForthHashAggAuto";
        case CountExecution::Streaming:
            return "TiForthHashAggForceStreaming";
        default:
            return "TiForthHashAggLocal";
        }
    }
    void operatePrefixImpl() override { recordOpen(log); }

protected:
    void transformHeaderImpl(Block & header_) override { header_ = plan->described.output; }

    OperatorStatus transformImpl(Block & block) override
    {
        const TiForthBound::BoundaryLane::Call call(boundary.get());
        const auto & described = plan->described;
        const auto offer
            = [&](const BoundFlashPage * page) { return scheduled_count_transform(fragment.get(), page); };
        if (block)
            origin->check(
                offerBlock(std::move(block), described.input, described.hashed_input, boundary.get(), offer),
                "transform input");
        else
            origin->check(offer(nullptr), "transform EOF");
        return read(block);
    }

    OperatorStatus tryOutputImpl(Block & block) override
    {
        const TiForthBound::BoundaryLane::Call call(boundary.get());
        return read(block);
    }

private:
    OperatorStatus read(Block & block)
    {
        block = {};
        if (!fragment)
            return OperatorStatus::HAS_OUTPUT;
        const int status = readBlock(plan->described.output, boundary.get(), block, [&](CountPage * page) {
            return scheduled_count_read(fragment.get(), page);
        });
        switch (status)
        {
        case count_lane_needs_input:
            return OperatorStatus::NEED_INPUT;
        case count_lane_ended:
            fragment.reset();
            return OperatorStatus::HAS_OUTPUT;
        case count_lane_cancelled:
            fragment.reset();
            return OperatorStatus::CANCELLED;
        default:
            origin->check(status, "transform result");
            return OperatorStatus::HAS_OUTPUT;
        }
    }

    const std::shared_ptr<const PreparedCount> plan;
    const OriginPtr origin;
    FragmentPtr fragment;
};

// What the bridge binds `prepared.described` from. It borrows `prepared`.
NativeCountPlan declare(const Context & ctx, const PreparedCount & prepared, bool final)
{
    const auto & plan = prepared.described;
    return {
        ctx.getSettingsRef().max_block_size,
        plan.fields.data(),
        plan.fields.size(),
        plan.groups.data(),
        plan.groups.size(),
        plan.output_groups.data(),
        plan.output_groups.size(),
        plan.calls.data(),
        plan.calls.size(),
        prepared.execution,
        final,
    };
}

// Bind `prepared.described`. A plan that TiForth does not take fails the query.
void bindBridgePlan(PreparedCount & prepared, const NativeCountPlan & declarations)
{
    BoundCountPlan * bound = nullptr;
    const int status = scheduled_count_bind(&declarations, &bound);
    prepared.bound.reset(bound);
    if (status == 0)
        return require(bound != nullptr, "missing bound aggregate plan");
    std::optional<std::string> reason;
    if (auto failure = TiForthBridge::takeClassifiedFailure())
    {
        if (failure->kind == TiForthBridge::FailureKind::Mismatch)
            throw std::logic_error(
                "internal error: TiForth aggregate bridge contract mismatch at binding: " + failure->reason);
        reason = std::move(failure->reason);
    }
    throw std::runtime_error(TiForthBridge::describeFailure("scheduled multi-lane COUNT failed at binding", reason));
}

// The input of the aggregate in the fragment of `child`. Null if it has to take the
// blocks of `child` or of `actions`.
std::shared_ptr<TiForthBound::AggregateInput> foldInput(
    const Context & ctx,
    const String & executor_id,
    const PreparedCount & plan,
    const NativeCountPlan & declarations,
    const PhysicalPlanNodePtr & child,
    const ExpressionActionsPtr & actions)
{
    const auto & aggregate = plan.described;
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
    return TiForthBound::AggregateInput::fold(
        ctx,
        executor_id,
        child,
        slots,
        aggregate.fields,
        [&](const auto & below) {
            return scheduled_count_takes(plan.bound.get(), &declarations, below.data());
        });
}
} // namespace

void buildInput(
    const PreparedCount & plan,
    PipelineBuilder & builder,
    Context & ctx,
    PipelineExecutorContext & exec,
    const String & req)
{ plan.input->buildPipeline(builder, ctx, exec, req); }

Names aggregateInputs(const PreparedCount * plan)
{ return plan ? plan->described.input : Names{}; }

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
    const Names & call_names)
{
    if (!TiForthBound::enabled(ctx) || ctx.getDAGContext()->getExecutionMode() != ExecutionMode::Pipeline)
        return {};
    // TiDB marks no phase on an aggregate without functions. Its groups are
    // the same rows in either phase, and only a partial one passes them through.
    const bool final_calls = final && aggregation.agg_func_size() != 0;
    auto numbered = aggregates;
    AggregationInterpreterHelper::fillArgColumnNumbers(numbered, before_aggregate->getSampleBlock());
    auto plan = std::make_shared<PreparedCount>(PreparedCount{
        .execution = execution,
        .described
        = Binder(ctx, executor_id, aggregation, child->getSampleBlock(), *before_aggregate, numbered, final_calls)
              .bind(execution, keys, collators, key_ref_agg_func, agg_func_ref_key, call_names),
    });
    const auto declarations = declare(ctx, *plan, final_calls);
    bindBridgePlan(*plan, declarations);
    if (execution == CountExecution::Breaker)
    {
        plan->input = foldInput(ctx, executor_id, *plan, declarations, child, before_aggregate);
        if (!plan->input)
            plan->input = std::make_shared<TiForthBound::AggregateInput>(child, plan->described.input);
    }
    return plan;
}

namespace
{
// Where and when the lanes of a keyed aggregate write their groups: one for all lanes
// that build together, and one for each lane of a fine-grained aggregate. Empty when
// TiFlash keeps the groups in memory, as it always does those of an aggregate that
// passes rows through.
std::vector<std::shared_ptr<TiForthSpill::AggregateSpill>> aggregateSpills(
    const Context & ctx,
    PipelineExecutorContext & exec,
    const PreparedCount & plan,
    size_t lanes,
    const String & executor_id,
    const LoggerPtr & log)
{
    const size_t threshold = ctx.getSettingsRef().max_bytes_before_external_group_by;
    const bool automatic = ctx.getDAGContext()->isInAutoSpillMode();
    const bool fine_grained = plan.execution == CountExecution::Local;
    if ((!threshold && !automatic) || plan.described.groups.empty()
        || !(fine_grained || plan.execution == CountExecution::Breaker))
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

// Open an aggregate that `lanes` lanes build and merge: those of a run of a fragment
// or, for a `lone` one, its operator.
std::unique_ptr<Run> openLanes(
    const Context & ctx,
    PipelineExecutorContext & exec,
    const std::shared_ptr<const PreparedCount> & plan,
    size_t lanes,
    size_t groups_per_lane,
    bool lone,
    std::shared_ptr<TiForthSpill::AggregateSpill> spill,
    const String & executor_id,
    const std::shared_ptr<TiForthBound::FragmentBoundaryReceipt> & receipt)
{
    auto run = std::make_unique<Run>(
        plan,
        std::make_shared<Origin>(exec, ctx, *plan, executor_id),
        executor_id,
        receipt,
        std::move(spill));
    auto & origin = *run->origin;
    std::optional<CountSpill> files;
    if (run->spill)
    {
        origin.files = run->spill->files;
        files.emplace(CountSpill{
            TiForthSpill::bridge(run->spill->files),
            run->spill->laneThreshold(),
            run->spill.get(),
            TiForthSpill::AggregateSpill::requested,
            TiForthSpill::AggregateSpill::written,
            TiForthSpill::AggregateSpill::ended,
        });
    }
    const auto barriers = run->barriers.exports();
    ParallelCountFragment * fragment = nullptr;
    size_t stages = 0;
    const int status = scheduled_count_parallel_open(
        plan->bound.get(),
        files ? &*files : nullptr,
        exportHost(run->origin),
        lanes,
        groups_per_lane,
        cancelled,
        lone ? &barriers : nullptr,
        &fragment,
        &stages,
        &run->outputs);
    run->fragment.reset(fragment);
    origin.checkOpen(status);
    require(run->fragment && run->outputs, "missing multi-lane HashAgg");
    if (lone)
        run->barriers.expect(exec, stages);
    return run;
}

// The groups for which one more lane pays that reads the result of an aggregate:
// TiFlash takes longer to start a lane than a lane takes for fewer. How many these are
// depends on what the pipeline above the aggregate does with a group.
class GroupsPerLane
{
public:
    static size_t of(const tipb::DAGRequest & request, const String & aggregate)
    {
        GroupsPerLane above;
        if (request.has_root_executor())
            above.visitTree(request.root_executor(), aggregate);
        for (const auto & executor : request.executors())
        {
            if (above.reached)
                above.visit(executor);
            above.reached = above.reached || executor.executor_id() == aggregate;
        }
        // A group may find any number of rows to join.
        return above.joins ? 1 : handed_on / (1 + calls_as_groups * above.calls);
    }

private:
    // Where it only hands the groups on.
    static constexpr size_t handed_on = 16384;
    // A call for a group takes as long as to hand on so many. One that takes much
    // longer, as those on JSON or with a regular expression may, counts no more: so few
    // groups TiFlash's own aggregate returns on one lane too.
    static constexpr size_t calls_as_groups = 2;

    // The functions that it calls for a group.
    size_t calls = 0;
    bool joins = false;
    bool reached = false;
    bool ended = false;

    // Visit what stands above the aggregate in the tree of `executor`, from below.
    void visitTree(const tipb::Executor & executor, const String & aggregate)
    {
        if (executor.executor_id() == aggregate)
        {
            reached = true;
            return;
        }
        getChildren(executor).forEach([&](const tipb::Executor & child) {
            if (!reached)
                visitTree(child, aggregate);
        });
        if (reached)
            visit(executor);
    }

    void visit(const tipb::Executor & executor)
    {
        if (ended)
            return;
        switch (executor.tp())
        {
        case tipb::ExecType::TypeProjection:
            read(executor.projection().exprs());
            break;
        case tipb::ExecType::TypeSelection:
            read(executor.selection().conditions());
            break;
        case tipb::ExecType::TypeExpand2:
            for (const auto & level : executor.expand2().proj_exprs())
                read(level.exprs());
            break;
        case tipb::ExecType::TypeAggregation:
        case tipb::ExecType::TypeStreamAgg:
            read(executor.aggregation().group_by());
            read(executor.aggregation().agg_func());
            ended = true;
            break;
        case tipb::ExecType::TypeTopN:
            for (const auto & item : executor.topn().order_by())
                read(item.expr());
            ended = true;
            break;
        case tipb::ExecType::TypeSort:
            ended = true;
            break;
        case tipb::ExecType::TypeJoin:
            joins = true;
            ended = true;
            break;
        default:
            break;
        }
    }

    void read(const google::protobuf::RepeatedPtrField<tipb::Expr> & exprs)
    {
        for (const auto & expr : exprs)
            read(expr);
    }

    void read(const tipb::Expr & expr)
    {
        if (expr.tp() == tipb::ExprType::ScalarFunc)
            ++calls;
        read(expr.children());
    }
};

// Whether `actions` only drop columns, all but the key `key`. The aggregate then
// reads the key from the blocks as they are.
bool onlyKeepsKey(const ExpressionActionsPtr & actions, const Block & input, const String & key)
{
    const auto positions = [](const auto & action) {
        return action.type == ExpressionAction::PROJECT || action.type == ExpressionAction::REMOVE_COLUMN
            || action.type == ExpressionAction::COPY_COLUMN;
    };
    if (!actions || !input.has(key)
        || !std::all_of(actions->getActions().begin(), actions->getActions().end(), positions))
        return false;
    auto kept = input;
    actions->execute(kept);
    if (kept.columns() != 1 || !kept.has(key))
        return false;
    const auto & from = input.getByName(key).column;
    return from && from == kept.getByName(key).column;
}
} // namespace

std::shared_ptr<Run> bindBuild(
    Context & ctx,
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    const LoggerPtr & log,
    const String & executor_id,
    const ExpressionActionsPtr & actions,
    const Names & keys,
    const std::shared_ptr<const PreparedCount> & plan)
{
    require(plan->execution == CountExecution::Breaker, "expected a planned blocking aggregate");
    auto & input = *plan->input;
    if (!input.folded() && !(keys.size() == 1 && onlyKeepsKey(actions, group.getCurrentHeader(), keys.front())))
        executeExpression(exec, group, actions, log);
    const auto header = group.getCurrentHeader();
    for (const auto & name : input.names())
        bindingInvariant(header.has(name), "a planned aggregate input was pruned");

    std::shared_ptr<Run> run;
    input.install(exec, group, ctx, log->identifier(), executor_id, [&](size_t lanes) {
        bindingInvariant(lanes > 0, "a native aggregate without a build lane");
        auto spills = aggregateSpills(ctx, exec, *plan, lanes, executor_id, log);
        run = openLanes(
            ctx,
            exec,
            plan,
            lanes,
            GroupsPerLane::of(*ctx.getDAGContext()->dag_request, executor_id),
            /*lone=*/false,
            spills.empty() ? nullptr : std::move(spills.front()),
            executor_id,
            TiForthBound::fragmentBoundaryReceipt(ctx, executor_id, log->identifier()));
        return run;
    });
    return run;
}

void finishBuild(PipelineExecutorContext & exec, Run & run)
{
    if (!exec.isCancelled())
        run.publish();
}

void bindResult(
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    const String & req,
    const std::shared_ptr<const Run> & run)
{
    require(group.empty(), "unexpected input before COUNT convergence");
    for (size_t lane = 0; lane < run->outputs; ++lane)
        group.addConcurrency(std::make_unique<ResultSource>(exec, req, run, lane));
}

void bindTransform(
    const Context & ctx,
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    const LoggerPtr & log,
    const String & executor_id,
    const std::shared_ptr<const PreparedCount> & plan)
{
    require(plan->execution != CountExecution::Breaker, "expected a planned aggregate transform");
    const auto & described = plan->described;
    const auto input = group.getCurrentHeader();
    for (const auto & name : described.input)
        bindingInvariant(input.has(name), "a planned aggregate input was pruned");
    const size_t lanes = group.concurrency();
    const auto receipt = TiForthBound::fragmentBoundaryReceipt(ctx, executor_id, log->identifier());
    const auto append = [&](auto op, auto & builder) {
        TiForthBound::linkLane(builder, *op);
        builder.appendTransformOp(std::move(op));
    };

    auto spills = aggregateSpills(ctx, exec, *plan, lanes, executor_id, log);
    if (described.groups.empty())
        spills.resize(lanes);
    size_t lane = 0;
    if (!spills.empty())
    {
        std::vector<std::unique_ptr<Run>> runs;
        runs.reserve(lanes);
        for (auto & spill : spills)
            runs.push_back(openLanes(
                ctx,
                exec,
                plan,
                1,
                /*groups_per_lane=*/1,
                /*lone=*/true,
                std::move(spill),
                executor_id,
                receipt));
        group.transform([&](auto & builder) {
            append(std::make_unique<LoneLane>(exec, log->identifier(), std::move(runs[lane]), lane), builder);
            ++lane;
        });
        return;
    }

    const auto origin = std::make_shared<Origin>(exec, ctx, *plan, executor_id);
    std::vector<FlashCountHost> hosts;
    hosts.reserve(lanes);
    std::vector<CountFragment *> opened(lanes);
    for (size_t i = 0; i < lanes; ++i)
        hosts.push_back(exportHost(origin));
    const int status
        = scheduled_count_transform_group_open(plan->bound.get(), hosts.data(), lanes, cancelled, opened.data());
    std::vector<FragmentPtr> fragments;
    fragments.reserve(lanes);
    for (auto * fragment : opened)
        fragments.emplace_back(fragment, scheduled_count_drop);
    origin->checkOpen(status);
    group.transform([&](auto & builder) {
        append(
            std::make_unique<TransformLane>(
                exec,
                log->identifier(),
                executor_id,
                plan,
                origin,
                std::move(fragments[lane]),
                lane,
                receipt),
            builder);
        ++lane;
    });
}
} // namespace DB::TiForthCount
