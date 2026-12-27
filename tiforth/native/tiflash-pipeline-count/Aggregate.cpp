#include <Common/Exception.h>
#include <Common/ThresholdUtils.h>
#include <Common/TiFlashException.h>
#include <Core/FineGrainedOperatorSpillContext.h>
#include <Flash/Coprocessor/AggregationInterpreterHelper.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Coprocessor/InterpreterUtils.h>
#include <Flash/Executor/PipelineExecutorContext.h>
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
#include "../tiflash-bound/FoldedProfile.h"
#include "../tiflash-bound/NativeBlock.h"
#include "../tiflash-bound/RouteLog.h"
#include "../tiflash/BridgeFailure.h"
#include "../tiflash/QueryAllocator.h"
#include "../tiflash-spill/AggregateSpill.h"
#include "Binding.h"
#include "CountBridge.h"

namespace DB::TiForthCount
{
// What TiForth runs for an aggregate. Bound while the query is planned.
struct PreparedCount
{
    CountExecution execution;
    Prepared described;
    std::unique_ptr<BoundCountPlan, decltype(&scheduled_count_drop_plan)> bound{nullptr, scheduled_count_drop_plan};
    // The fragment below, whose expressions the build lanes run too.
    std::optional<TiForthBound::ExpressionInput> prefix;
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
    Origin(PipelineExecutorContext & exec_, const Context & ctx_, const PreparedCount & plan)
        : tracker(exec_.getMemoryTracker())
        , exec(exec_)
        , ctx(ctx_)
        , call_error(plan.described.error)
    {}

    const MemoryTrackerPtr tracker;
    const PipelineExecutorContext & exec;
    const Context & ctx;
    const CallErrorPtr call_error;
    TiForthSpill::FilesPtr files;
    // The input expressions of each build lane.
    std::vector<TiForthBound::FoldedProfile> expressions;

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

private:
    std::exception_ptr hostError(int status)
    {
        std::lock_guard lock(mutex);
        return error || status != 1 ? error : refused;
    }
    [[noreturn]] void report(int status, const char * phase, const std::optional<std::string> & reason)
    {
        // An SQL error wins over a temporary file's, and that over a refused allocation.
        if (const auto failure = hostError(0))
            std::rethrow_exception(failure);
        if (files)
            files->rethrowFailure();
        if (const auto failure = hostError(status))
            std::rethrow_exception(failure);
        if (const auto failure = call_error->get())
            std::rethrow_exception(failure);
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

void release(void * host, void * data, size_t bytes, size_t charge, uint16_t, uint16_t) noexcept
{
    TiForthBridge::QueryAllocator::release(*originOf(host).tracker, data, bytes, charge);
}

void dropHost(void * host) noexcept { delete static_cast<OriginPtr *>(host); }

FlashCountHost exportHost(const OriginPtr & origin) { return {new OriginPtr(origin), allocate, release, dropHost}; }

bool cancelled(void * host) noexcept { return originOf(host).exec.isCancelled(); }

int reportCondition(
    void * state,
    bool warning,
    uint16_t code,
    const char * sqlstate,
    const char * message,
    size_t size) noexcept
{
    auto & origin = *static_cast<Origin *>(state);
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

void calledExpression(void * state, size_t lane, BoundFlashPipeCall call) noexcept
{
    static_cast<Origin *>(state)->expressions[lane].add(call);
}
} // namespace

// The lanes of an aggregate that build together and then hand on the merged groups.
struct Run
{
    const std::shared_ptr<const PreparedCount> plan;
    const OriginPtr origin;
    const String executor_id;
    const std::shared_ptr<TiForthBound::FragmentBoundaryReceipt> receipt;
    // The columns of the blocks that the lanes take.
    Names input;
    // Both outlive the fragment, whose lanes use them.
    TiForthBridge::Barriers barriers;
    std::shared_ptr<TiForthSpill::AggregateSpill> spill;
    std::unique_ptr<ParallelCountFragment, decltype(&scheduled_count_parallel_drop)> fragment{
        nullptr,
        scheduled_count_parallel_drop};
    size_t outputs = 0;

    // The receipt of the lane `lane`, whose operator is `op`.
    TiForthBound::BoundaryLanePtr boundary(const Operator & op, size_t lane, const LoggerPtr & log) const
    {
        auto made = TiForthBound::boundaryLane(origin->ctx, executor_id, op.getName(), lane, log);
        if (made)
            made->attachFragment(receipt);
        return made;
    }
    void check(int status, const char * phase) const { origin->check(status, phase); }
    void runIO(size_t lane) const
    {
        check(scheduled_count_parallel_run_io(fragment.get(), lane), "temporary file");
    }
    void publish() { check(scheduled_count_parallel_publish(fragment.get()), "publish"); }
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

// A lane that builds: its input, and after it the merge.
class BuildLane
{
public:
    BuildLane(const Run & run_, size_t lane_)
        : run(run_)
        , lane(lane_)
    {}

    // Without a block, the input ends.
    std::optional<OperatorStatus> offer(Block && block, TiForthBound::BoundaryLane * boundary)
    {
        const auto offer = [&](const BoundFlashPage * page) {
            return scheduled_count_parallel_offer(run.fragment.get(), lane, page);
        };
        if (block)
            return after(offerBlock(std::move(block), run.input, run.plan->described.hashed_input, boundary, offer));
        ended = true;
        return after(offer(nullptr));
    }
    bool isParked() const { return parked; }
    std::optional<OperatorStatus> resume()
    {
        return after(scheduled_count_parallel_resume(run.fragment.get(), lane));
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
            run.check(status, ended ? "merge" : "build input");
        return wait;
    }

    const Run & run;
    const size_t lane;
    bool ended = false, parked = false;
};

class BuildSink final
    : public SinkOp
    , public TiForthBound::Metered
{
public:
    BuildSink(
        PipelineExecutorContext & exec,
        const String & req,
        const std::shared_ptr<const Run> & run_,
        size_t lane_)
        : SinkOp(exec, req)
        , run(run_)
        , lane(lane_)
        , build(*run, lane)
    {
        boundary = run->boundary(*this, lane, log);
    }

    String getName() const override { return "TiForthCountBuildSinkOp"; }
    void operatePrefixImpl() override { recordOpen(log); }
    void operateSuffixImpl() override
    {
        const auto & expressions = run->origin->expressions;
        if (!expressions.empty())
            expressions[lane].excludeFrom(profile_info);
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
        run->runIO(lane);
        // The pipeline goes on with `prepare`.
        return OperatorStatus::NEED_INPUT;
    }

private:
    OperatorStatus built(const std::optional<OperatorStatus> & wait) const
    {
        return wait.value_or(build.hasEnded() ? OperatorStatus::FINISHED : OperatorStatus::NEED_INPUT);
    }

    const std::shared_ptr<const Run> run;
    const size_t lane;
    BuildLane build;
};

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
        , build(*run, 0)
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
        run->runIO(0);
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
    BuildLane build;
    bool reads = false;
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

// Bind `plan.described`. A plan that TiForth does not take fails the query.
void bindBridgePlan(const Context & ctx, PreparedCount & prepared, bool final)
{
    const auto & plan = prepared.described;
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
        prepared.execution,
        final,
    };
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

std::optional<TiForthBound::ExpressionInput> preparePrefix(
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

    return expressions;
}
} // namespace

PhysicalPlanNodePtr fragmentSource(const PreparedCount * plan)
{ return plan && plan->prefix ? plan->prefix->source : nullptr; }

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
    bindBridgePlan(ctx, *plan, final_calls);
    if (execution == CountExecution::Breaker)
    {
        plan->prefix = preparePrefix(plan->bound.get(), plan->described, child, before_aggregate);
        if (plan->prefix)
            TiForthBound::recordFoldedInput(ctx, executor_id, plan->prefix->members);
        else
            TiForthBound::recordSegmentCut(ctx, executor_id, child);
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

// Open the lanes of a fragment that builds and merges.
std::unique_ptr<Run> openLanes(
    const Context & ctx,
    PipelineExecutorContext & exec,
    const std::shared_ptr<const PreparedCount> & plan,
    size_t lanes,
    std::shared_ptr<TiForthSpill::AggregateSpill> spill,
    const String & executor_id,
    const std::shared_ptr<TiForthBound::FragmentBoundaryReceipt> & receipt)
{
    std::unique_ptr<Run> run(new Run{
        .plan = plan,
        .origin = std::make_shared<Origin>(exec, ctx, *plan),
        .executor_id = executor_id,
        .receipt = receipt,
        .input = plan->prefix ? plan->prefix->columns->input_names : plan->described.input,
        .spill = std::move(spill),
    });
    auto & origin = *run->origin;
    std::optional<NativeCountPrefix> prefix;
    if (plan->prefix)
    {
        const auto & input = *plan->prefix;
        prefix.emplace(NativeCountPrefix{
            input.pipes.data(),
            input.pipes.size(),
            input.columns->input_names.size(),
            input.columns->exports.data(),
            input.columns->exports.size(),
            {&origin, reportCondition, calledExpression},
        });
        origin.expressions.reserve(lanes);
        for (size_t lane = 0; lane < lanes; ++lane)
            origin.expressions.emplace_back(input.members.size());
    }
    std::optional<CountSpill> files;
    if (run->spill)
    {
        origin.files = run->spill->files;
        files.emplace(CountSpill{
            TiForthSpill::bridge(run->spill->files),
            run->spill.get(),
            TiForthSpill::AggregateSpill::requested,
        });
    }
    ParallelCountFragment * fragment = nullptr;
    size_t stages = 0;
    const int status = scheduled_count_parallel_open(
        plan->bound.get(),
        prefix ? &*prefix : nullptr,
        files ? &*files : nullptr,
        exportHost(run->origin),
        lanes,
        cancelled,
        run->barriers.exports(),
        &fragment,
        &stages,
        &run->outputs);
    run->fragment.reset(fragment);
    origin.checkOpen(status);
    require(run->fragment && run->outputs, "missing multi-lane HashAgg");
    run->barriers.expect(exec, stages);
    return run;
}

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
    const Context & ctx,
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    const LoggerPtr & log,
    const String & executor_id,
    const ExpressionActionsPtr & actions,
    const Names & keys,
    const std::shared_ptr<const PreparedCount> & plan)
{
    require(plan->execution == CountExecution::Breaker, "expected a planned blocking aggregate");
    if (!plan->prefix && !(keys.size() == 1 && onlyKeepsKey(actions, group.getCurrentHeader(), keys.front())))
        executeExpression(exec, group, actions, log);
    const auto header = group.getCurrentHeader();

    const size_t lanes = group.concurrency();
    bindingInvariant(lanes > 0, "a native aggregate without a build lane");
    auto spills = aggregateSpills(ctx, exec, *plan, lanes, executor_id, log);
    const std::shared_ptr<Run> run = openLanes(
        ctx,
        exec,
        plan,
        lanes,
        spills.empty() ? nullptr : std::move(spills.front()),
        executor_id,
        TiForthBound::fragmentBoundaryReceipt(ctx, executor_id, log->identifier()));
    for (const auto & name : run->input)
        bindingInvariant(header.has(name), "a planned aggregate input was pruned");
    if (plan->prefix)
    {
        Names ids;
        for (const auto & [id, op] : plan->prefix->members)
            ids.push_back(id);
        std::vector<const TiForthBound::FoldedProfile *> profiles;
        for (const auto & profile : run->origin->expressions)
            profiles.push_back(&profile);
        TiForthBound::FoldedProfile::publish(*ctx.getDAGContext(), ids, profiles);
    }
    size_t lane = 0;
    group.transform([&](auto & builder) {
        auto sink = std::make_unique<BuildSink>(exec, log->identifier(), run, lane++);
        TiForthBound::linkLane(builder, *sink);
        builder.setSinkOp(std::move(sink));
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
            runs.push_back(openLanes(ctx, exec, plan, 1, std::move(spill), executor_id, receipt));
        group.transform([&](auto & builder) {
            append(std::make_unique<LoneLane>(exec, log->identifier(), std::move(runs[lane]), lane), builder);
            ++lane;
        });
        return;
    }

    const auto origin = std::make_shared<Origin>(exec, ctx, *plan);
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
