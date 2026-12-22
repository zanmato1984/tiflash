#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypeNullable.h>
#include <Flash/Executor/PipelineExecutorContext.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>

#include <algorithm>

#include "../../tiflash/BridgeFailure.h"
#include "State.h"

namespace DB::TiForthProjectionPipeline
{
namespace
{
using namespace TiForthBlocks;

struct Node
{
    size_t id;
    uint8_t kind;
    bool nullable;
};

struct InputSlot
{
    size_t position;
    const void * arrow_values = nullptr;
};

struct Bound
{
    std::vector<FlashField> input, outputs, and_operands;
    std::vector<FlashCall> calls;
    std::vector<InputSlot> input_slots;
};

// Follow the actual finalized action names. Physical PROJECT/REMOVE can prune
// unreferenced columns before a function or reorder the intermediate header.
String translate(const Table & table, const Block & input, const Block & result, const ExpressionActions & actions, Bound & bound)
{
    std::map<std::string_view, Node> nodes;
    std::map<std::string_view, String> type_names;
    for (const auto & required : actions.getRequiredColumnsWithTypes())
    {
        const auto slot = input.getPositionByName(required.name);
        const auto & col = input.getByPosition(slot);
        const auto index = bound.input.size();
        bound.input_slots.push_back({slot});
        const auto type = removeNullable(col.type)->getTypeId();
        if (type != TypeIndex::Int64 && type != TypeIndex::UInt64)
            return "unsupported input " + col.type->getName();
        const auto kind = type == TypeIndex::UInt64 ? FlashUnsigned : FlashSigned;
        nodes.emplace(col.name, Node{index, kind, col.type->isNullable()});
        int32_t width = -1;
        if (table.header.has(col.name))
        {
            const auto & declared = table.types.at(table.header.getPositionByName(col.name));
            if (declared.has_flen())
                width = declared.flen();
        }
        bound.input.push_back({col.name.c_str(), index, kind, col.type->isNullable(), width});
    }
    for (const auto & step : actions.getActions())
    {
        if (step.type == ExpressionAction::PROJECT)
        {
            std::map<std::string_view, Node> projected;
            for (const auto & [name, alias] : step.projections)
            {
                auto source = nodes.find(name);
                if (source == nodes.end())
                    return "unsupported intermediate projection";
                projected.emplace(alias.empty() ? name : alias, source->second);
            }
            nodes.swap(projected);
            continue;
        }
        if (step.type == ExpressionAction::REMOVE_COLUMN)
        {
            nodes.erase(step.source_name);
            type_names.erase(step.source_name);
            continue;
        }
        if (step.type == ExpressionAction::ADD_COLUMN && step.added_column && step.added_column->isColumnConst()
            && step.result_type && step.result_type->getTypeId() == TypeIndex::String)
        {
            const auto & column = typeid_cast<const ColumnConst &>(*step.added_column);
            type_names.emplace(step.result_name, column.getField().safeGet<String>());
            continue;
        }
        if (step.type != ExpressionAction::APPLY_FUNCTION || !step.function || step.argument_names.size() != 2)
            return "unsupported native action";
        const auto function = step.function->getName();
        const auto left = nodes.find(step.argument_names[0]);
        const auto right = nodes.find(step.argument_names[1]);
        const auto & types = step.function->getArgumentTypes();
        const auto & return_type = step.function->getReturnType();
        if (types.size() != 2 || left == nodes.end())
            return "unbound native argument";
        if (function == "CAST")
        {
            // TiFlash already bound the signed result conversion. Only true/false/NULL
            // from an observed Boolean producer may widen to the matching BIGINT slot.
            const auto target = type_names.find(step.argument_names[1]);
            if (left->second.kind != FlashBoolean || target == type_names.end() || target->second != return_type->getName()
                || removeNullable(types[0])->getTypeId() != TypeIndex::UInt8
                || removeNullable(return_type)->getTypeId() != TypeIndex::Int64
                || (left->second.nullable && !return_type->isNullable()))
                return "unsupported native cast";
            nodes.emplace(step.result_name, left->second);
            continue;
        }
        if (function != "less" && function != "greater" && function != "and")
            return "unsupported function " + function;
        if (right == nodes.end() || removeNullable(return_type)->getTypeId() != TypeIndex::UInt8)
            return "unsupported predicate signature";
        const bool logical = function == "and";
        for (size_t i = 0; i < types.size(); ++i)
        {
            const auto & node = i == 0 ? left->second : right->second;
            const auto type = removeNullable(types[i])->getTypeId();
            if ((node.kind == FlashBoolean) != logical
                || (type != TypeIndex::Int64 && type != TypeIndex::UInt64 && !(logical && type == TypeIndex::UInt8)))
                return "unsupported predicate argument";
            if (logical)
                bound.and_operands.push_back({step.argument_names[i].c_str(), node.id, FlashBoolean, node.nullable});
        }
        const auto id = bound.input.size() + bound.calls.size();
        bound.calls.push_back(
            {static_cast<uint8_t>(logical ? FlashAnd : function == "greater" ? FlashGreater : FlashLess), left->second.id, right->second.id});
        nodes.emplace(step.result_name, Node{id, FlashBoolean, left->second.nullable || right->second.nullable});
    }
    for (const auto & field : result)
    {
        const auto found = nodes.find(field.name);
        if (found == nodes.end())
            return "unbound native output";
        const auto & node = found->second;
        auto type = removeNullable(field.type)->getTypeId();
        if ((type != TypeIndex::Int64 && type != TypeIndex::UInt64 && !(node.kind == FlashBoolean && type == TypeIndex::UInt8))
            || (node.nullable && !field.type->isNullable()))
            return "unsupported native result";
        bound.outputs.push_back({field.name.c_str(), node.id, node.kind, node.nullable});
    }
    return {};
}

inline bool atBit(const uint8_t * data, size_t i)
{
    return (data[i / 8] >> (i % 8)) & 1;
}

template <typename Column>
ColumnPtr unpack(const FlashResult & field, size_t rows)
{
    auto values = Column::create(rows);
    for (size_t i = 0; i < rows; ++i)
        values->getData()[i] = atBit(field.values, field.value_bit_offset + i);
    return values;
}

// Arrow borrows dense storage. The current native page keeps its original fields for PROJECT.
struct ColumnLease
{
    Columns retained;
    std::vector<FlashColumn> descriptors;
    std::shared_ptr<BlockAudit> audit;
    ~ColumnLease() { ++audit->input_releases; }
};

FlashInput borrowColumns(
    const Block & block,
    std::vector<InputSlot> & input_slots,
    bool & has_constants,
    const std::shared_ptr<BlockAudit> & audit)
{
    auto lease = std::make_unique<ColumnLease>();
    lease->audit = audit;
    lease->descriptors.reserve(input_slots.size());
    lease->retained.reserve(input_slots.size());
    has_constants = false;
    for (auto & slot : input_slots)
    {
        const auto & original = block.getByPosition(slot.position).column;
        auto dense = original->convertToFullColumnIfConst();
        has_constants |= bool(dense);
        lease->retained.push_back(dense ? std::move(dense) : original);
        lease->descriptors.push_back(describe(lease->retained.back()));
        slot.arrow_values = lease->descriptors.back().values;
    }
    FlashInput out{lease->descriptors.data(), lease->descriptors.size(), block.rows(), lease.get(), [](void * p) {
                       delete static_cast<ColumnLease *>(p);
                   }};
    lease.release();
    return out;
}

struct ComputedStorage
{
    FlashCall call;
    size_t bp_slot = SIZE_MAX; // Needed only if this predicate is an operand of AND.
    bool constant = false;
};

class ProjectionTransform final : public TransformOp
{
public:
    ProjectionTransform(
        PipelineExecutorContext & exec,
        const String & req,
        Run & run_,
        Block result_,
        Bound & plan)
        : TransformOp(exec, req)
        , run(run_)
        , result(std::move(result_))
        , input_slots(std::move(plan.input_slots))
        , account(std::make_shared<Account>(Account{exec.getMemoryTracker(), run.audit, {}}))
    {
        require(
            account->tracker && account->tracker == run.context.getProcessListElement()->getMemoryTrackerPtr(),
            "projection bridge did not receive the originating query tracker");
        computed.reserve(plan.calls.size());
        output_nodes.reserve(plan.outputs.size());
        for (const auto & call : plan.calls)
            computed.push_back({call});
        for (const auto & field : plan.outputs)
            output_nodes.push_back(field.node);
        // A constant false child saturates AND even with a dense peer. Ask the same
        // BP projection for that child's already-bound value, sharing its producer.
        // These private slots never become columns in the native result block.
        for (const auto & operand : plan.and_operands)
        {
            auto it = std::find_if(plan.outputs.begin(), plan.outputs.end(), [&](const auto & f) {
                return f.node == operand.node;
            });
            const size_t slot = it - plan.outputs.begin();
            if (it == plan.outputs.end())
                plan.outputs.push_back(operand);
            computed.at(operand.node - input_slots.size()).bp_slot = slot;
        }
        bp_width = plan.outputs.size();
        ++run.audit->bind_attempts;
        fragment.reset(flash_projection_bind(
            plan.input.data(),
            plan.input.size(),
            plan.calls.data(),
            plan.calls.size(),
            plan.outputs.data(),
            plan.outputs.size(),
            {this, read, accept},
            exportMemory(account)));
        if (!fragment)
            throw std::runtime_error(
                TiForthBridge::failureMessage("could not start the bound scheduled BP projection"));
        ++run.audit->fragments;
    }
    String getName() const override { return "TiForthProjectionTransformOp"; }
    bool canHandleSelectiveBlock() const override { return true; }
    void transformHeaderImpl(Block & block) override { block = result; }

    OperatorStatus transformImpl(Block & block) override
    {
        require(!offered && !finished, "duplicate native projection offer");
        current = std::move(block);
        offered = true;
        const bool eof = !current;
        const int status = flash_projection_next(fragment.get(), &run.audit->bp);
        // Take the bridge's reason on this thread even when a host error wins.
        std::optional<std::string> bridge_failure;
        if (status == 2)
            bridge_failure = TiForthBridge::takeFailure();
        if (account->failure)
            std::rethrow_exception(account->failure);
        if (failure)
            std::rethrow_exception(failure);
        if (status == 2)
            throw std::runtime_error(TiForthBridge::describeFailure("BP projection failed", bridge_failure));
        require(!offered && status == int(eof) && bool(current) == !eof, "unexpected BP projection transition");
        block = std::move(current);
        finished = eof;
        return OperatorStatus::HAS_OUTPUT;
    }

private:
    static int read(void * raw, FlashInput * out) noexcept
    {
        auto & self = *static_cast<ProjectionTransform *>(raw);
        try
        {
            require(std::exchange(self.offered, false), "BP read beyond its native input");
            if (!self.current)
            {
                ++self.run.audit->source_eof;
                return 1;
            }
            *out = borrowColumns(self.current, self.input_slots, self.has_constants, self.run.audit);
            return 0;
        }
        catch (...)
        {
            self.failure = std::current_exception();
            return 2;
        }
    }

    void updateComputedStorage(const FlashResult * output)
    {
        auto operand = [&](size_t node) -> const IColumn & {
            return *current.getByPosition(input_slots.at(node).position).column;
        };
        auto isFalse = [&](const ComputedStorage & child) {
            if (!child.constant)
                return false;
            const auto & bits = output[child.bp_slot];
            return (!bits.validity || atBit(bits.validity, bits.validity_bit_offset))
                && !atBit(bits.values, bits.value_bit_offset);
        };
        for (auto & node : computed)
        {
            const auto & call = node.call;
            if (call.op != FlashAnd)
            {
                const auto & lhs = operand(call.left);
                const auto & rhs = operand(call.right);
                node.constant = lhs.onlyNull() || rhs.onlyNull() || (lhs.isColumnConst() && rhs.isColumnConst());
            }
            else
            {
                const auto & lhs = computed.at(call.left - input_slots.size());
                const auto & rhs = computed.at(call.right - input_slots.size());
                node.constant = (lhs.constant && rhs.constant) || isFalse(lhs) || isFalse(rhs);
            }
        }
    }

    static int accept(void * raw, const FlashResult * output, size_t width, size_t rows) noexcept
    {
        auto & self = *static_cast<ProjectionTransform *>(raw);
        try
        {
            auto & input = self.current;
            require(rows == input.rows() && width == self.bp_width, "invalid BP output shape");
            const bool check_storage = self.has_constants && rows;
            if (check_storage)
                self.updateComputedStorage(output);
            Block projected = self.result;
            for (size_t i = 0; i < projected.columns(); ++i)
            {
                const auto & desc = output[i];
                auto & field = projected.getByPosition(i);
                if (desc.input_slot != SIZE_MAX)
                {
                    const auto & slot = self.input_slots.at(desc.input_slot);
                    const auto & from = input.safeGetByPosition(slot.position);
                    require(
                        from.type->equals(*field.type)
                            && (!rows || reinterpret_cast<const uint8_t *>(slot.arrow_values) == desc.values),
                        "BP passthrough lost its imported Arrow storage");
                    field = from;
                    field.name = self.result.getByPosition(i).name;
                }
                else
                {
                    require(desc.values, "missing projection bitmap");
                    const auto type = removeNullable(field.type)->getTypeId();
                    const bool nullable = field.type->isNullable();
                    require(nullable || !desc.validity, "unexpected nullable BP result");
                    if (check_storage && self.computed.at(self.output_nodes[i] - self.input_slots.size()).constant)
                    {
                        const bool valid = !desc.validity || atBit(desc.validity, desc.validity_bit_offset);
                        const bool value = atBit(desc.values, desc.value_bit_offset);
                        const Field scalar = type == TypeIndex::Int64 ? Field(Int64{value}) : Field(UInt64{value});
                        field.column = field.type->createColumnConst(rows, valid ? scalar : Field());
                        continue;
                    }
                    field.column
                        = type == TypeIndex::Int64 ? unpack<ColumnInt64>(desc, rows) : unpack<ColumnUInt8>(desc, rows);
                    if (nullable)
                    {
                        auto nulls = ColumnUInt8::create(rows, 0);
                        if (desc.validity)
                            for (size_t j = 0; j < rows; ++j)
                                nulls->getData()[j] = !atBit(desc.validity, desc.validity_bit_offset + j);
                        field.column = ColumnNullable::create(field.column, std::move(nulls));
                    }
                }
            }
            if (input.info.selective)
                projected.info = input.info;
            input.swapCloumnData(projected);
            return 0;
        }
        catch (...)
        {
            self.failure = std::current_exception();
            return 2;
        }
    }

    Run & run;
    Block result, current;
    std::vector<InputSlot> input_slots;
    std::vector<ComputedStorage> computed;
    std::vector<size_t> output_nodes;
    size_t bp_width = 0;
    bool has_constants = false;
    std::shared_ptr<Account> account;
    std::exception_ptr failure;
    bool offered = false, finished = false;
    std::unique_ptr<FlashProjection, decltype(&flash_projection_drop)> fragment{nullptr, flash_projection_drop};
};
} // namespace

bool selectProjection(
    Run & run,
    PipelineExecutorContext & exec,
    const String & req,
    PipelineExecGroupBuilder & group,
    const ExpressionActionsPtr & actions)
{
    require(group.concurrency() == 1, "scheduled expression control expects one projection task");
    const auto & input = group.getCurrentHeader();
    const Block & child_schema = actions->getSampleBlock();
    Bound plan;
    run.audit->routing = translate(run.table, input, child_schema, *actions, plan);
    if (!run.audit->routing.empty())
        return false;

    const auto & root = run.root_actions->getActions();
    if (root.size() != 1 || root.front().type != ExpressionAction::PROJECT)
    {
        run.audit->routing = "unsupported final projection";
        return false;
    }
    // Bind the actual parent PROJECT to the child nodes, including repeated slots.
    // Its unique physical aliases become the output names of the real BP pipe.
    // A fully dense scan has no folding-dependent physical header. Preserve
    // native field descriptors and supply an empty column wherever the planner
    // recorded only a type. A constant header still goes through the stock
    // header calculation so the native constant value and storage survive.
    Block final_result = run.root_actions->getSampleBlock();
    if (std::any_of(input.begin(), input.end(), [](const auto & field) { return field.column->isColumnConst(); }))
    {
        final_result = input;
        actions->execute(final_result);
        run.root_actions->execute(final_result);
    }
    else
    {
        for (auto & field : final_result)
            if (!field.column)
                field.column = field.type->createColumn();
    }
    auto intermediate = std::move(plan.outputs);
    for (const auto & [name, alias] : root.front().projections)
    {
        auto out = intermediate.at(child_schema.getPositionByName(name));
        const auto & field = final_result.safeGetByPosition(plan.outputs.size());
        require(field.name == (alias.empty() ? name : alias), "native final projection alias differs");
        out.name = field.name.c_str();
        plan.outputs.push_back(out);
    }
    run.audit->routing = "bound project-expressions";
    group.getCurBuilder(0).appendTransformOp(std::make_unique<ProjectionTransform>(exec, req, run, final_result, plan));
    run.fused = true;
    return true;
}
} // namespace DB::TiForthProjectionPipeline
