#include <Core/Field.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Coprocessor/DAGUtils.h>
#include <Flash/Executor/PipelineExecutorContext.h>
#include <Flash/Planner/FinalizeHelper.h>
#include <Flash/Planner/Plans/PhysicalUnary.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Operators/BlockInputStreamSourceOp.h>
#include <TiDB/Decode/TypeMapping.h>
#include <TiDB/Schema/TiDB.h>

#include "../../tiflash/BridgeFailure.h"
#include "State.h"


namespace DB::TiForthSelectionPipeline
{
using namespace TiForthBlocks;

namespace
{
// The physical plan fixes the predicate fields and the output layout. Only
// predicate operands cross into Arrow; the output slots refer to the original
// native block retained behind that same Arrow lease.
struct BoundFields
{
    std::array<size_t, 4> operands{};
    size_t operand_count = 2;
    Block header;
    std::vector<std::optional<size_t>> outputs;
};

// The shared SQL account remains the sole grant authority. Concurrent workers
// synchronize the original allocation exception, retaining its native type.
class GroupMemory
{
public:
    GroupMemory(MemoryTrackerPtr tracker, const Run & run, bool parallel_)
        : account(std::make_shared<Account>(Account{std::move(tracker), run.audit, {}}))
        , quota_proof(run.quota_proof)
        , parallel(parallel_)
    {
        if (quota_proof)
            quota_proof->origin = account->tracker;
    }

    static FlashMemory service(const std::shared_ptr<GroupMemory> & self)
    {
        if (!self->parallel && !self->quota_proof)
            return exportMemory(self->account);
        return {
            new std::shared_ptr<GroupMemory>(self),
            [](void * raw, size_t bytes, size_t align, size_t charge, void ** output) {
                auto & group = **static_cast<std::shared_ptr<GroupMemory> *>(raw);
                std::unique_lock lock(group.mutex, std::defer_lock);
                if (group.parallel)
                    lock.lock();
                const auto result = allocate(&group.account, bytes, align, charge, output);
                if (result == 0 && group.quota_proof)
                    group.quota_proof->granted_bytes += charge;
                return result;
            },
            [](void * raw, void * address, size_t bytes, size_t charge) {
                auto & group = **static_cast<std::shared_ptr<GroupMemory> *>(raw);
                release(&group.account, address, bytes, charge);
                if (group.quota_proof)
                    group.quota_proof->released_bytes += charge;
            },
            [](void * raw) {
                std::unique_ptr<std::shared_ptr<GroupMemory>> owner(static_cast<std::shared_ptr<GroupMemory> *>(raw));
                ++(*owner)->account->audit->bridge_releases;
            }};
    }

    void checkFailure() const
    {
        if (parallel)
        {
            std::lock_guard lock(mutex);
            if (account->failure)
                std::rethrow_exception(account->failure);
        }
        else if (account->failure)
            std::rethrow_exception(account->failure);
    }

private:
    std::shared_ptr<Account> account;
    std::shared_ptr<QuotaProof> quota_proof;
    bool parallel;
    mutable std::mutex mutex;
};

struct SelectionTask
{
    SelectionTask(Run & run_, const BoundFields & plan_, size_t id)
        : run(run_)
        , plan(plan_)
        , proof(run.parallel ? &run.parallel->workers[id] : nullptr)
    {}

    OperatorStatus transform(Block & block, const FlashSelection & group, const GroupMemory & account, size_t id)
    {
        require(!continuation && !offered && !finished, "source advanced before Selection was ready");
        staged = std::exchange(block, {});
        offered = true; // An empty offered block is TiFlash's real EOF.
        return advance(block, group, account, id);
    }

    static int read(void * raw, FlashInput * out) noexcept
    {
        auto & self = *static_cast<SelectionTask *>(raw);
        try
        {
            require(std::exchange(self.offered, false), "BP attempted to read beyond the single native input");
            // BP drops the previous input before requesting another one. Keep
            // the native Block and descriptors in the group-owned task slot,
            // which outlives every lease it issues.
            require(!self.borrowed, "previous BP input still borrows its native block");
            self.current = std::move(self.staged);
            if (!self.current)
            {
                if (self.proof)
                    ++self.proof->bp_eof;
                else
                    ++self.run.audit->eof;
                return 1;
            }
            for (size_t i = 0; i < self.plan.operand_count; ++i)
                self.source_columns[i] = describe(self.current.getByPosition(self.plan.operands[i]).column);
            self.input_rows = self.current.rows();
            *out = {self.source_columns.data(), self.plan.operand_count, self.input_rows, &self, releaseInput};
            self.borrowed = true;
            return 0;
        }
        catch (...)
        {
            self.error = std::current_exception();
            return 2;
        }
    }

    static void releaseInput(void * raw) noexcept
    {
        auto & self = *static_cast<SelectionTask *>(raw);
        self.borrowed = false;
        ++self.run.audit->input_releases;
        if (self.proof)
            ++self.proof->releases;
    }

    static int accept(void * raw, const int64_t * const * values, size_t width, size_t start, size_t count) noexcept
    {
        auto & self = *static_cast<SelectionTask *>(raw);
        try
        {
            require(
                self.current && self.borrowed && self.used < self.ranges.size() && width == self.plan.operand_count
                    && count && start <= self.input_rows && count <= self.input_rows - start,
                "invalid BP survivor slice");
            for (size_t i = 0; i < width; ++i)
                require(
                    static_cast<const int64_t *>(self.source_columns[i].values) + start == values[i],
                    "output is not the originating native column slice");
            self.ranges[self.used++] = {start, count};
            self.survivors += count;
            if (self.run.trace_enabled)
            {
                Json::Ptr observed = new Json;
                observed->set("source_block", U64(self.proof ? self.proof->blocks : self.run.blocks));
                observed->set("start", U64(start));
                observed->set("rows", U64(count));
                (self.proof ? self.proof->ranges : self.run.bp_runs)->add(observed);
            }
            return 0;
        }
        catch (...)
        {
            self.error = std::current_exception();
            return 2;
        }
    }

    Block materialize() const
    {
        Block result = plan.header;
        result.info = current.info;
        for (size_t i = 0; i < plan.outputs.size(); ++i)
        {
            auto & field = result.getByPosition(i);
            if (!plan.outputs[i])
            {
                field.column = field.column->cloneResized(survivors);
                continue;
            }
            field = current.getByPosition(*plan.outputs[i]);
            if (used == 1)
            {
                if (survivors != field.column->size())
                    field.column = field.column->cut(ranges[0].first, survivors);
            }
            else
                field.column = TiForthSelection::packSignedColumn(*field.column, std::span(ranges).first(used), survivors);
        }
        result.checkNumberOfRows();
        return result;
    }

    OperatorStatus advance(Block & block, const FlashSelection & group, const GroupMemory & account, size_t id)
    {
        used = survivors = 0;
        auto & counts = proof ? proof->bp : run.audit->bp;
        // A BP continuation resumes only this input. The first survivor still
        // goes directly to the result queue, before joining later runs.
        const auto status = flash_selection_step_batch(&group, id, &counts, emitted ? ranges.size() : 1);
        // Take the bridge's reason before the binding probes below call it
        // again, even when a host error is rethrown instead.
        std::optional<std::string> bridge_failure;
        if (status == WhereStep::Error)
            bridge_failure = TiForthBridge::takeFailure();
        account.checkFailure();
        if (run.trace_enabled && proof && !proof->binding.executed_operator && counts.inputs)
        {
            if (!flash_selection_binding(&group, id, &proof->binding))
                throw std::runtime_error(TiForthBridge::failureMessage("missing executed BP task binding"));
            proof->group = reinterpret_cast<uintptr_t>(&group);
            proof->plan = reinterpret_cast<uintptr_t>(&plan);
            proof->task = reinterpret_cast<uintptr_t>(this);
        }
        if (!proof && run.trace_enabled && plan.operand_count == 4 && counts.inputs
            && !run.disk_binding.executed_operator && !flash_selection_binding(&group, id, &run.disk_binding))
            throw std::runtime_error(TiForthBridge::failureMessage("missing executed disk comparison binding"));
        if (error)
            std::rethrow_exception(error);
        if (status == WhereStep::Error)
            throw std::runtime_error(TiForthBridge::describeFailure("BP Selection step failed", bridge_failure));
        require(!offered, "BP failed to consume the native offer");
        continuation = status == WhereStep::OutputWithContinuation;
        if (used)
        {
            block = materialize();
            emitted = true;
        }
        if (status == WhereStep::Finished)
        {
            require(!used && (proof ? proof->bp_eof : run.audit->eof) == 1, "BP finish without the native EOF");
            finished = true;
            return OperatorStatus::HAS_OUTPUT;
        }
        return used ? OperatorStatus::HAS_OUTPUT : OperatorStatus::NEED_INPUT;
    }

    Run & run;
    const BoundFields & plan;
    WorkerProof * proof;
    bool continuation = false, offered = false, finished = false, emitted = false, borrowed = false;
    Block staged, current;
    std::array<FlashColumn, 4> source_columns;
    size_t input_rows = 0;
    // Each entry is two offsets into a single, retained native input.
    std::array<std::pair<size_t, size_t>, 32> ranges;
    size_t used = 0, survivors = 0;
    std::exception_ptr error;
};

// The group owns the compiled stage and the native callback state. An early-
// canceled worker's input remains live until all BP views have been released.
struct SelectionGroup
{
    SelectionGroup(
        Run & run,
        PipelineExecutorContext & exec,
        std::shared_ptr<const BoundFields> fields,
        size_t dop,
        std::shared_ptr<Run> native_run)
        : owner(std::move(native_run))
        , plan(std::move(fields))
        , account(std::make_shared<GroupMemory>(exec.getMemoryTracker(), run, dop > 1))
        , active(dop)
    {
        std::array<FlashField, 4> operands{};
        for (size_t i = 0; i < plan->operand_count; ++i)
        {
            const auto & field = run.header.getByPosition(plan->operands[i]);
            operands[i] = {field.name.c_str(), i, 0, field.type->isNullable()};
        }
        std::vector<WhereTerminals> terminals;
        for (size_t i = 0; i < dop; ++i)
        {
            tasks.push_back(std::make_unique<SelectionTask>(run, *plan, i));
            terminals.push_back({tasks.back().get(), SelectionTask::read, SelectionTask::accept});
        }
        auto memory = GroupMemory::service(account);
        if (plan->operand_count == 4)
            compiled.reset(flash_selection_bind_ordered_group(
                operands.data(), terminals.data(), terminals.size(), run.trace_enabled, memory));
        else if (run.parallel && run.parallel->first_partition_rows && run.trace_enabled)
            compiled.reset(flash_selection_bind_observed_lt_group(
                operands.data(), terminals.data(), terminals.size(), memory));
        else
            compiled.reset(flash_selection_bind_group(
                operands.data(), plan->operand_count, 0, 1, terminals.data(), terminals.size(), memory));
        if (!compiled)
            throw std::runtime_error(TiForthBridge::failureMessage("could not bind native group's BP Selection"));
        ++run.group_binds;
        ++run.audit->opens;
    }

    std::shared_ptr<Run> owner;
    std::shared_ptr<const BoundFields> plan;
    std::shared_ptr<GroupMemory> account;
    std::atomic_size_t active;
    std::vector<std::unique_ptr<SelectionTask>> tasks;
    // Drop every pending Arrow view before destroying any callback state.
    std::unique_ptr<FlashSelection, decltype(&flash_selection_drop)> compiled{nullptr, flash_selection_drop};
};

class SelectionTransform final : public TransformOp
{
public:
    SelectionTransform(
        PipelineExecutorContext & exec,
        const String & req,
        std::shared_ptr<SelectionGroup> group_,
        size_t id_)
        : TransformOp(exec, req)
        , group(std::move(group_))
        , id(id_)
    {}

    String getName() const override { return "TiForthSelectionTransformOp"; }
    void transformHeaderImpl(Block & block) override { block = group->plan->header; }
    OperatorStatus transformImpl(Block & block) override
    {
        auto & task = *group->tasks[id];
        const auto status = task.transform(block, *group->compiled, *group->account, id);
        if (task.finished && group->active.fetch_sub(1) == 1)
        {
            group->compiled.reset(); // All native tasks have left the BP handle.
            if (group->owner && group->owner->completed)
                group->owner->completed(*group->owner);
        }
        return status;
    }
    OperatorStatus tryOutputImpl(Block & block) override
    {
        if (!group->tasks[id]->continuation)
            return OperatorStatus::NEED_INPUT;
        return group->tasks[id]->advance(block, *group->compiled, *group->account, id);
    }

private:
    std::shared_ptr<SelectionGroup> group;
    size_t id;
};

bool expectedSelectionSource(const SourceOp * source, const Run & run, const std::shared_ptr<Run> & native_run)
{
    return native_run || run.mock_storage ? dynamic_cast<const BlockInputStreamSourceOp *>(source) != nullptr
                                          : registeredSourceRun(source) == &run;
}

void installGroup(
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & builders,
    Run & run,
    const String & req,
    std::shared_ptr<const BoundFields> plan,
    const std::shared_ptr<Run> & native_run = {})
{
    require(
        builders.concurrency() == (run.parallel ? run.parallel->workers.size() : 1) && exec.getMemoryTracker(),
        "native signed scan group and query account differ from their binding");
    const auto group = std::make_shared<SelectionGroup>(run, exec, std::move(plan), builders.concurrency(), native_run);
    size_t id = 0;
    builders.transform([&](auto & builder) {
        require(
            expectedSelectionSource(builder.source_op.get(), run, native_run) && builder.transform_ops.empty(),
            "signed filter lost its bound native input");
        builder.appendTransformOp(std::make_unique<SelectionTransform>(exec, req, group, id++));
        ++run.native_tasks;
    });
    run.bind_reads = run.parallel ? run.parallel->blocks.load() + run.parallel->eof.load() : run.blocks + run.eof;
    run.reason = group->plan->operand_count == 4 ? "bound two signed less-than comparisons" : "bound signed less-than Selection";
    run.filter = "TiForthSelectionTransformOp";
}

class SignedFilterPlan final : public PhysicalUnary
{
public:
    SignedFilterPlan(
        const String & id,
        const String & req,
        const PhysicalPlanNodePtr & child_,
        Run & run_,
        std::array<size_t, 2> operands_,
        String name,
        DataTypePtr type)
        : PhysicalUnary(id, PlanType::Filter, child_->getSchema(), child_->getFineGrainedShuffle(), req, child_)
        , run(run_)
        , sample(child->getSampleBlock())
        , operands(operands_)
    {
        sample.insert({nullptr, std::move(type), std::move(name)});
    }

    const Block & getSampleBlock() const override { return sample; }

    void finalizeImpl(const Names & required) override
    {
        FinalizeHelper::checkSampleBlockContainsParentRequire(sample, required);
        auto predicate = sample.getByPosition(run.header.columns());
        auto fields = std::make_shared<BoundFields>();
        std::copy(operands.begin(), operands.end(), fields->operands.begin());
        Block pruned;
        Names inputs;
        for (size_t i = 0; i < run.header.columns(); ++i)
        {
            const auto & field = run.header.getByPosition(i);
            const bool output = std::find(required.begin(), required.end(), field.name) != required.end();
            if (output)
            {
                pruned.insert(sample.getByName(field.name));
                fields->header.insert(field);
                fields->outputs.push_back(i);
            }
            if (output || i == fields->operands[0] || i == fields->operands[1])
                inputs.push_back(field.name);
        }
        child->finalize(inputs);
        pruned.insert(predicate);
        sample = std::move(pruned);
        predicate.column = predicate.type->createColumnConst(0, static_cast<UInt64>(1));
        fields->header.insert(predicate);
        fields->outputs.push_back(std::nullopt);
        bound = std::move(fields);
    }

private:
    void buildPipelineExecGroupImpl(PipelineExecutorContext & exec, PipelineExecGroupBuilder & group, Context &, size_t)
        override
    {
        installGroup(exec, group, run, log->identifier(), bound);
    }

    Run & run;
    Block sample;
    const std::array<size_t, 2> operands;
    std::shared_ptr<const BoundFields> bound;
};
} // namespace

PhysicalPlanNodePtr planSelection(
    const Context & ctx,
    const String & executor,
    const String & req,
    const tipb::Selection & selection,
    const PhysicalPlanNodePtr & child)
{
    auto * run = fixtureRun(ctx);
    if (!run || run->mock_storage || !run->enabled || !child || child->tp() != PlanType::MockTableScan || selection.conditions_size() != 1)
        return {};
    const auto & dag = *ctx.getDAGContext();
    const auto & root = dag.dag_request.rootExecutor();
    const bool projection_child = root.has_projection() && &root.projection().child().selection() == &selection;
    if (dag.getExecutionMode() != ExecutionMode::Pipeline
        || dag.initialize_concurrency != (run->parallel ? run->parallel->workers.size() : 1)
        || child->execId() != dag.table_scan_executor_id || !projection_child)
        return {};
    const auto & expr = selection.conditions(0);
    const auto & input = run->header;
    const auto & schema = child->getSchema();
    if (!isScalarFunctionExpr(expr) || expr.sig() != tipb::LTInt || expr.children_size() != 2 || !expr.has_field_type()
        || expr.field_type().tp() != TiDB::TypeLongLong || expr.field_type().collate() != 0
        || schema.size() != input.columns())
        return {};
    for (size_t i = 0; i < schema.size(); ++i)
    {
        const auto & field = input.getByPosition(i);
        if (field.name != schema[i].name || input.getPositionByName(field.name) != i
            || !field.type->equals(*schema[i].type) || removeNullable(field.type)->getTypeId() != TypeIndex::Int64)
            return {};
    }
    std::array<size_t, 2> slots;
    for (size_t i = 0; i < slots.size(); ++i)
    {
        const auto & arg = expr.children(static_cast<int>(i));
        if (!isColumnExpr(arg) || !arg.has_field_type() || arg.field_type().tp() != TiDB::TypeLongLong
            || arg.val().size() != sizeof(Int64))
            return {};
        const auto offset = decodeDAGInt64(arg.val());
        if (offset < 0 || static_cast<size_t>(offset) >= schema.size()
            || !schema[offset].type->equals(*getDataTypeByFieldTypeForComputingLayer(arg.field_type())))
            return {}; // TiFlash owns casts and malformed-reference diagnostics.
        slots[i] = static_cast<size_t>(offset);
    }
    const bool nullable = schema[slots[0]].type->isNullable() || schema[slots[1]].type->isNullable();
    const auto compare_flag = nullable ? 0U : TiDB::ColumnFlagNotNull;
    if (expr.field_type().flag() != compare_flag)
        return {};
    auto name = genFuncString("less", {schema[slots[0]].name, schema[slots[1]].name}, {nullptr});
    if (slots[0] == slots[1] || input.has(name))
        return {};
    DataTypePtr type = std::make_shared<DataTypeUInt8>();
    if (nullable)
        type = makeNullable(type);
    ++run->early_binds;
    return std::make_shared<SignedFilterPlan>(executor, req, child, *run, slots, std::move(name), std::move(type));
}

namespace
{
// Admit only the resolved physical program measured on the native disk
// Pipeline: two signed comparisons in order, then NULL-as-false conjunction.
// Column removals are the finalizer's lifetime markers.
std::optional<std::array<size_t, 4>>
orderedOperands(const Block & input, const ExpressionActions & actions, const String & predicate)
{
    std::array<const ExpressionAction *, 3> calls{};
    size_t size = 0;
    for (const auto & action : actions.getActions())
    {
        if (action.type == ExpressionAction::REMOVE_COLUMN && action.source_name != predicate
            && (input.has(action.source_name) || std::any_of(calls.begin(), calls.begin() + size, [&](const auto * call) {
                    return call->result_name == action.source_name;
                })))
            continue;
        if (size == calls.size() || action.type != ExpressionAction::APPLY_FUNCTION || !action.function
            || action.collator || action.argument_names.size() != 2)
            return std::nullopt;
        calls[size++] = &action;
    }
    if (size != calls.size())
        return std::nullopt;
    const auto & [first, second, both] = calls;
    if (both->function->getName() != "two_value_and" || both->result_name != predicate
        || both->function->getReturnType()->getTypeId() != TypeIndex::UInt8
        || both->argument_names[0] != first->result_name || both->argument_names[1] != second->result_name
        || first->result_name == second->result_name || input.has(first->result_name) || input.has(second->result_name))
        return std::nullopt;
    const auto & and_types = both->function->getArgumentTypes();
    if (and_types.size() != 2)
        return std::nullopt;
    std::array<size_t, 4> operands{};
    for (size_t i = 0; i < 2; ++i)
    {
        const auto & call = *calls[i];
        const auto & types = call.function->getArgumentTypes();
        const auto & result = call.function->getReturnType();
        if (call.function->getName() != "less" || types.size() != 2
            || removeNullable(result)->getTypeId() != TypeIndex::UInt8
            || result->isNullable() != (types[0]->isNullable() || types[1]->isNullable())
            || !result->equals(*and_types[i]))
            return std::nullopt;
        for (size_t arg = 0; arg < 2; ++arg)
        {
            const auto & name = call.argument_names[arg];
            if (!input.has(name) || !input.getByName(name).type->equals(*types[arg])
                || removeNullable(types[arg])->getTypeId() != TypeIndex::Int64)
                return std::nullopt;
            const auto slot = input.getPositionByName(name);
            const auto count = 2 * i + arg;
            if (std::find(operands.begin(), operands.begin() + count, slot) != operands.begin() + count)
                return std::nullopt;
            operands[count] = slot;
        }
    }
    return operands;
}

Json::Ptr finalizedFilter(const Block & input, const ExpressionActions & actions, const String & predicate)
{
    Json::Ptr report = new Json;
    report->set("predicate", predicate);
    report->set("input", fields(input));
    Array::Ptr program = new Array;
    for (const auto & action : actions.getActions())
    {
        Json::Ptr entry = new Json;
        entry->set("type", static_cast<int>(action.type));
        entry->set("source", action.source_name);
        entry->set("result", action.result_name);
        if (action.function)
        {
            entry->set("function", action.function->getName());
            entry->set("result_type", action.function->getReturnType()->getName());
            entry->set("collator", bool(action.collator));
            Array::Ptr arguments = new Array;
            const auto & types = action.function->getArgumentTypes();
            require(types.size() == action.argument_names.size(), "finalized filter argument types differ");
            for (size_t i = 0; i < types.size(); ++i)
            {
                const auto & name = action.argument_names[i];
                Json::Ptr arg = new Json;
                arg->set("name", name);
                arg->set("type", types[i]->getName());
                if (input.has(name))
                    arg->set("slot", U64(input.getPositionByName(name)));
                arguments->add(arg);
            }
            entry->set("arguments", arguments);
        }
        program->add(entry);
    }
    report->set("actions", program);
    return report;
}
} // namespace

// Keep the previous finalized-actions admission for other shapes that TiFlash
// knows how to bind. Both admission paths install one plan for the entire group.
namespace
{
bool admitSelectionGroup(
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & builders,
    const Block & input,
    const String & req,
    const ExpressionActionsPtr & actions,
    const String & predicate,
    Run & run,
    const std::shared_ptr<Run> & native_run)
{
    if (run.trace_enabled && run.mock_storage)
        run.finalized_filter = finalizedFilter(input, *actions, predicate);
    run.bind_reads = run.parallel ? run.parallel->blocks.load() + run.parallel->eof.load() : run.blocks + run.eof;
    auto native = [&](const char * reason) {
        run.reason = reason;
        run.filter = "FilterTransformOp";
        return false;
    };
    if (!run.enabled)
        return native("disabled");
    const auto tasks = run.mock_storage && run.parallel ? run.parallel->workers.size() : 1;
    if (builders.concurrency() != tasks || !exec.getMemoryTracker())
        return native("unsupported source or query account");
    for (size_t i = 0; i < tasks; ++i)
    {
        const auto & worker = builders.getCurBuilder(i);
        if (!expectedSelectionSource(worker.source_op.get(), run, native_run) || !worker.transform_ops.empty())
            return native("unsupported source or query account");
    }
    if (input.has(predicate))
        return native("filter name aliases an input");
    for (const auto & field : input)
    {
        if (removeNullable(field.type)->getTypeId() != TypeIndex::Int64)
            return native("unsupported source field");
    }
    if (run.mock_storage)
    {
        if (auto ordered = orderedOperands(input, *actions, predicate))
        {
            const auto & source = run.header;
            const auto retained = std::all_of(ordered->begin(), ordered->end(), [&](auto slot) {
                return slot < source.columns()
                    && source.getByPosition(slot).name == input.getByPosition(slot).name
                    && source.getByPosition(slot).type->equals(*input.getByPosition(slot).type);
            });
            if (!retained)
                return native("unsupported ordered predicate input layout");
            auto bound = std::make_shared<BoundFields>();
            bound->operands = *ordered;
            bound->operand_count = ordered->size();
            bound->header = actions->getSampleBlock();
            for (auto & field : bound->header)
            {
                if (field.name == predicate)
                {
                    field.column = field.type->createColumnConst(0, static_cast<UInt64>(1));
                    bound->outputs.push_back(std::nullopt);
                    continue;
                }
                if (!source.has(field.name) || !input.has(field.name)
                    || !field.type->equals(*input.getByName(field.name).type)
                    || source.getPositionByName(field.name) != input.getPositionByName(field.name))
                    return native("unsupported filtered schema");
                bound->outputs.push_back(input.getPositionByName(field.name));
            }
            installGroup(exec, builders, run, req, std::move(bound), native_run);
            return true;
        }
    }
    if (tasks != 1)
        return native("unsupported finalized predicate actions");
    // PhysicalFilter::finalize prunes unused inputs after evaluating the
    // predicate. Accept this concrete actions program and keep the stock
    // FilterTransformAction header, including its synthetic true column.
    const ExpressionAction * less = nullptr;
    for (const auto & action : actions->getActions())
    {
        if (less && action.type == ExpressionAction::REMOVE_COLUMN && action.source_name != predicate
            && input.has(action.source_name))
            continue;
        if (less || action.type != ExpressionAction::APPLY_FUNCTION || !action.function
            || action.function->getName() != "less" || action.collator || action.result_name != predicate
            || action.argument_names.size() != 2)
            return native("unsupported finalized predicate actions");
        less = &action;
    }
    if (!less || !input.has(less->argument_names[0]) || !input.has(less->argument_names[1]))
        return native("unsupported predicate operands");
    size_t left = input.getPositionByName(less->argument_names[0]),
           right = input.getPositionByName(less->argument_names[1]);
    const auto & types = less->function->getArgumentTypes();
    const auto & result = less->function->getReturnType();
    if (types.size() != 2 || !input.getByPosition(left).type->equals(*types[0])
        || !input.getByPosition(right).type->equals(*types[1])
        || removeNullable(result)->getTypeId() != TypeIndex::UInt8
        || result->isNullable() != (types[0]->isNullable() || types[1]->isNullable()))
        return native("unsupported comparison signature");
    // Reuse the sample block that the physical planner already finalized.
    // This admitted signature is a nonconstant, dense native signed comparison.
    Block header = actions->getSampleBlock();
    auto & truth = header.getByName(predicate);
    truth.column = truth.type->createColumnConst(0, static_cast<UInt64>(1));
    for (const auto & field : header)
        if (field.name != predicate
            && (!input.has(field.name) || !input.getByName(field.name).type->equals(*field.type)))
            return native("unsupported filtered schema");
    auto bound = std::make_shared<BoundFields>();
    bound->operands = {left, right};
    for (const auto & field : header)
        bound->outputs.push_back(
            field.name == predicate ? std::nullopt : std::optional(input.getPositionByName(field.name)));
    bound->header = std::move(header);
    installGroup(exec, builders, run, req, std::move(bound), native_run);
    return true;
}
}

bool bindSelectionGroup(
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & builders,
    const Block & input,
    const String & req,
    const ExpressionActionsPtr & actions,
    const String & predicate)
{
    if (builders.empty())
        return false;
    auto * run = registeredSourceRun(builders.getCurBuilder(0).source_op.get());
    return run && admitSelectionGroup(exec, builders, input, req, actions, predicate, *run, {});
}

bool bindMockStorageSelectionGroup(
    const Context & context,
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & builders,
    const Block & input,
    const String & req,
    const ExpressionActionsPtr & actions,
    const String & predicate)
{
    auto * run = fixtureRun(context);
    if (!run || !run->mock_storage || !context.isExecutorTest() || builders.empty())
        return false;
    run->exec = &exec;
    return admitSelectionGroup(exec, builders, input, req, actions, predicate, *run, {});
}

bool bindNativeSelectionGroup(
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & builders,
    const Block & input,
    const String & req,
    const ExpressionActionsPtr & actions,
    const String & predicate,
    const std::shared_ptr<Run> & run)
{
    return !builders.empty() && admitSelectionGroup(exec, builders, input, req, actions, predicate, *run, run);
}
} // namespace DB::TiForthSelectionPipeline
