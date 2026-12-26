#include "BoundPlan.h"
#include "DagSettings.h"
#include "NativeBlock.h"
#include "RouteLog.h"

#include <Common/Exception.h>
#include <Common/Stopwatch.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Coprocessor/DAGUtils.h>
#include <Flash/Coprocessor/DAGExpressionAnalyzer.h>
#include <Flash/Planner/FinalizeHelper.h>
#include <Flash/Planner/PhysicalPlanHelper.h>
#include <Flash/Planner/Plans/PhysicalUnary.h>
#include <Interpreters/Context.h>
#include <Poco/JSON/Object.h>
#include <TiDB/Decode/TypeMapping.h>
#include <TiDB/Schema/TiDB.h>
#include <common/logger_useful.h>

#ifdef TIFORTH_SERVER_ADAPTER
#include <Flash/Planner/Plans/PhysicalMockTableScan.h>
#include <Flash/Planner/Plans/PhysicalTableScan.h>
#endif

#include <bit>
#include <cstdlib>
#include <deque>
#include <limits>
#include <sstream>
#include <string_view>

namespace DB::TiForthBound
{
static_assert(tipb::LocalMatchAgainstBoolean == 5250); // TiFlash-only F11 diagnostic in bound/mod.rs

std::optional<UnknownExprId> unknownExprId(const tipb::Expr & expr)
{
    // A decoded value (including zero) wins regardless of wire order.
    // ScalarFunc is the only node that consumes sig.
    const bool scalar = expr.tp() == tipb::ScalarFunc;
    if (expr.has_tp() && (!scalar || expr.has_sig()))
        return {};
    const auto & fields = expr.unknown_fields();
    const int number = scalar ? tipb::Expr::kSigFieldNumber : tipb::Expr::kTpFieldNumber;
    for (int i = fields.field_count(); i > 0; --i)
    {
        const auto & field = fields.field(i - 1);
        if (field.number() != number || field.type() != google::protobuf::UnknownField::TYPE_VARINT)
            continue;
        const auto raw = std::bit_cast<Int32>(static_cast<UInt32>(field.varint()));
        return UnknownExprId{scalar ? "unknown_scalar" : "unknown_expr_type", raw};
    }
    return {};
}

namespace
{
std::mutex registration_mutex;
struct RegistrationInfo
{
    Observation * audit;
    bool enabled;
    std::optional<FullReadWarnings> full_read;
};
std::map<const Context *, RegistrationInfo> registrations;
std::atomic<ReceiptProbe *> receipt_probe{nullptr};

using Expressions = google::protobuf::RepeatedPtrField<tipb::Expr>;
bool hasLogicalGuard(const tipb::Expr & node)
{
    if (node.tp() == tipb::ScalarFunc && (node.sig() == tipb::LogicalAnd || node.sig() == tipb::LogicalOr))
        return true;
    return std::any_of(node.children().begin(), node.children().end(), hasLogicalGuard);
}

// Restrict the proof to a whole single-source read. Other native operators
// may issue conditions or bound demand even when the root is a Projection.
bool isFullScanChain(const tipb::DAGRequest & request, Int64 table_id)
{
    const tipb::Executor * scan;
    const tipb::Projection * project;
    const tipb::Selection * select;
    if (request.has_root_executor() && !request.executors_size())
    {
        const auto & root = request.root_executor();
        if (!root.has_projection() || !root.projection().has_child())
            return false;
        project = &root.projection();
        const auto & filter = project->child();
        if (!filter.has_selection() || !filter.selection().has_child())
            return false;
        select = &filter.selection();
        scan = &select->child();
    }
    else if (!request.has_root_executor() && request.executors_size() == 3)
    {
        if (!request.executors(2).has_projection() || request.executors(2).projection().has_child()
            || !request.executors(1).has_selection() || request.executors(1).selection().has_child())
            return false;
        project = &request.executors(2).projection();
        select = &request.executors(1).selection();
        scan = &request.executors(0);
    }
    else
        return false;
    if (!scan->has_tbl_scan() || select->conditions_size() != 1 || select->rpn_conditions_size()
        || project->rpn_exprs_size() || hasLogicalGuard(select->conditions(0))
        || std::any_of(project->exprs().begin(), project->exprs().end(), hasLogicalGuard))
        return false;
    const auto & table = scan->tbl_scan();
    return table.table_id() == table_id && !table.pushed_down_filter_conditions_size() && !table.runtime_filter_list_size()
        && !table.has_deprecated_ann_query() && !table.used_columnar_indexes_size();
}

BoundFlashType describe(const tipb::FieldType & f)
{ return {f.tp(), static_cast<int32_t>(f.flag()), f.has_flen() ? f.flen() : -1, f.decimal(), f.collate(), f.array()}; }

BoundFlashField describeField(const tipb::FieldType & f)
{ return {describe(f), f.charset().c_str(), static_cast<size_t>(f.elems_size())}; }

// The plan exactly as tipb states it: the shared binding reads each call's
// signature, declarations and raw metadata and derives every option itself.
struct Encoding
{
    std::vector<BoundFlashType> fields;
    std::vector<bool> copied_civil;
    std::vector<BoundFlashExpr> exprs;
    std::deque<std::vector<size_t>> children;
    std::optional<UnknownExprId> unknown;

    // Keep referenced input slots in native order. All expressions and their
    // result columns stay in the program, including those that report errors.
    std::optional<std::vector<size_t>> pruneInputs()
    {
        std::vector<bool> used(fields.size());
        for (const auto & expr : exprs)
            if (expr.tag == 0)
                used[expr.number] = true;
        if (std::all_of(used.begin(), used.end(), [](bool keep) { return keep; }))
            return {};

        std::vector<size_t> inputs;
        std::vector<size_t> remap(fields.size());
        std::vector<BoundFlashType> compact;
        for (size_t slot = 0; slot < fields.size(); ++slot)
        {
            if (!used[slot])
                continue;
            remap[slot] = inputs.size();
            inputs.push_back(slot);
            compact.push_back(fields[slot]);
        }
        for (auto & expr : exprs)
            if (expr.tag == 0)
                expr.number = remap[expr.number];
        fields = std::move(compact);
        return inputs;
    }

    std::optional<size_t> add(const tipb::Expr & e)
    {
        auto & args = children.emplace_back();
        for (const auto & child : e.children())
        {
            const auto index = add(child);
            if (!index)
                return {};
            args.push_back(*index);
        }
        unknown = unknownExprId(e);
        if (unknown)
            return {};
        BoundFlashExpr item{};
        item.field = describeField(e.field_type());
        item.children = args.data();
        item.arity = args.size();
        switch (e.tp())
        {
        case tipb::ColumnRef:
            item.tag = 0;
            item.number = decodeDAGInt64(e.val());
            if (item.number >= fields.size())
                throw std::logic_error("bound column index is outside the TiFlash child schema");
            // A reference without its own declaration reads the child slot's.
            if (!e.has_field_type())
                item.field = {fields[item.number], "", 0};
            else if (!copied_civil.empty() && copied_civil[item.number])
            {
                auto carrier = fields[item.number];
                carrier.flags = (carrier.flags & ~TiDB::ColumnFlagNotNull)
                    | (static_cast<int32_t>(e.field_type().flag()) & TiDB::ColumnFlagNotNull);
                item.field = {carrier, "", 0};
            }
            break;
        case tipb::Int64:
            item.tag = 1;
            item.number = decodeDAGInt64(e.val());
            break;
        case tipb::Uint64:
            item.tag = 2;
            item.number = decodeDAGUInt64(e.val());
            break;
        case tipb::Float64:
            item.tag = 3;
            item.number = std::bit_cast<UInt64>(decodeDAGFloat64(e.val()));
            break;
        case tipb::String:
        case tipb::Bytes:
            item.tag = 4;
            item.bytes = reinterpret_cast<const uint8_t *>(e.val().data());
            item.size = e.val().size();
            break;
        case tipb::MysqlTime:
            item.tag = 5;
            item.number = decodeDAGUInt64(e.val());
            break;
        case tipb::Null:
            item.tag = 6;
            break;
        case tipb::ScalarFunc:
            item.tag = 7;
            item.signature = static_cast<int32_t>(e.sig());
            item.bytes = reinterpret_cast<const uint8_t *>(e.val().data());
            item.size = e.val().size();
            break;
        case tipb::MysqlBit:
            // Go serializes a KindBinaryLiteral constant as MysqlBit.
            item.tag = 8;
            item.bytes = reinterpret_cast<const uint8_t *>(e.val().data());
            item.size = e.val().size();
            break;
        default:
            throw std::logic_error("unrepresentable TiFlash expression " + tipb::ExprType_Name(e.tp()));
        }
        exprs.push_back(item);
        return exprs.size() - 1;
    }
};
// The page importer reads more than a byte width. Packed temporal values,
// vector offsets and string offsets also need their corresponding carriers.
enum class InputLayout
{
    Signed, Unsigned, Float, Double, Decimal, Bytes, Date, DateTime, Duration, Vector, Unsupported,
};

InputLayout nativeLayout(const DataTypePtr & data)
{
    const auto native = removeNullable(data);
    switch (native->getTypeId())
    {
    case TypeIndex::Int8: case TypeIndex::Int16: case TypeIndex::Int32: case TypeIndex::Int64:
        return InputLayout::Signed;
    case TypeIndex::UInt8: case TypeIndex::UInt16: case TypeIndex::UInt32: case TypeIndex::UInt64:
        return InputLayout::Unsigned;
    case TypeIndex::Float32: return InputLayout::Float;
    case TypeIndex::Float64: return InputLayout::Double;
    case TypeIndex::Decimal32: case TypeIndex::Decimal64: case TypeIndex::Decimal128: case TypeIndex::Decimal256:
        return InputLayout::Decimal;
    case TypeIndex::String: return InputLayout::Bytes;
    case TypeIndex::MyDate: return InputLayout::Date;
    case TypeIndex::MyDateTime: return InputLayout::DateTime;
    case TypeIndex::MyTime: return InputLayout::Duration;
    case TypeIndex::Array:
    {
        const auto & array = typeid_cast<const DataTypeArray &>(*native);
        return array.getNestedType()->getTypeId() == TypeIndex::Float32
            ? InputLayout::Vector : InputLayout::Unsupported;
    }
    default: return InputLayout::Unsupported;
    }
}

InputLayout bindingLayout(const BoundFlashType & field)
{
    if (field.array)
        return InputLayout::Unsupported;
    switch (field.tp)
    {
    case TiDB::TypeTiny: case TiDB::TypeShort: case TiDB::TypeLong:
    case TiDB::TypeInt24: case TiDB::TypeLongLong:
        return field.flags & TiDB::ColumnFlagUnsigned ? InputLayout::Unsigned : InputLayout::Signed;
    case TiDB::TypeFloat: return InputLayout::Float;
    case TiDB::TypeDouble: return InputLayout::Double;
    case TiDB::TypeNewDecimal: return InputLayout::Decimal;
    case TiDB::TypeVarchar: case TiDB::TypeTinyBlob: case TiDB::TypeMediumBlob:
    case TiDB::TypeLongBlob: case TiDB::TypeBlob: case TiDB::TypeVarString: case TiDB::TypeString:
        return InputLayout::Bytes;
    case TiDB::TypeDate: case TiDB::TypeNewDate: return InputLayout::Date;
    case TiDB::TypeDatetime: case TiDB::TypeTimestamp:
        return field.decimal >= -1 && field.decimal <= 6 ? InputLayout::DateTime : InputLayout::Unsupported;
    case TiDB::TypeTime:
        return field.decimal >= -1 && field.decimal <= 6 ? InputLayout::Duration : InputLayout::Unsupported;
    case TiDB::TypeTiDBVectorFloat32: return InputLayout::Vector;
    default: return InputLayout::Unsupported;
    }
}

// Admission compares the signedness of an integer carrier, not its width.
// TiForth stores each integer at its declared width; a native carrier of a
// different width (an Int64 column declared SMALLINT, a UInt8 column declared
// BIGINT UNSIGNED) stays admitted and the bridge converts it at handoff, see
// integerHandoff.
bool sameInputLayout(const DataTypePtr & native, const BoundFlashType & bound)
{
    const auto expected = bindingLayout(bound);
    if (expected == InputLayout::Decimal)
    {
        const auto type = removeNullable(native);
        return type->isDecimal() && bound.decimal == static_cast<int32_t>(getDecimalScale(*type, 0));
    }
    return expected != InputLayout::Unsupported && expected == nativeLayout(native);
}

// TiForth's declared storage of an admitted integer declaration: TINYINT 8,
// SMALLINT 16, MEDIUMINT and INT 32, BIGINT 64 bits, signed per its flag.
BoundFlashInteger declaredInteger(const BoundFlashType & field)
{
    const bool is_unsigned = field.flags & TiDB::ColumnFlagUnsigned;
    switch (field.tp)
    {
    case TiDB::TypeTiny: return is_unsigned ? BoundFlashUInt8 : BoundFlashInt8;
    case TiDB::TypeShort: return is_unsigned ? BoundFlashUInt16 : BoundFlashInt16;
    case TiDB::TypeInt24: case TiDB::TypeLong: return is_unsigned ? BoundFlashUInt32 : BoundFlashInt32;
    case TiDB::TypeLongLong: return is_unsigned ? BoundFlashUInt64 : BoundFlashInt64;
    default: return BoundFlashNotInteger;
    }
}

bool compatibleDeclarations(const BoundFlashType & source, const BoundFlashType & ref)
{
    switch (bindingLayout(source))
    {
    case InputLayout::Bytes:
        return source.collate == ref.collate;
    case InputLayout::Decimal:
        return source.decimal == ref.decimal && source.width == ref.width;
    case InputLayout::DateTime:
    case InputLayout::Duration:
        return source.tp == ref.tp && std::max(0, source.decimal) == std::max(0, ref.decimal);
    case InputLayout::Vector:
        return source.width < 0 || ref.width < 0 || source.width == ref.width;
    default:
        return true;
    }
}

bool captureTypes(const tipb::Expr & e, const NamesAndTypes & schema, std::vector<std::optional<BoundFlashType>> & source)
{
    if (e.tp() == tipb::ColumnRef)
    {
        const auto slot = decodeDAGInt64(e.val());
        if (slot < 0 || size_t(slot) >= schema.size())
            return false;
        if (!e.has_field_type())
            return true;
        const auto reference = describe(e.field_type());
        if (!sameInputLayout(schema[slot].type, reference))
            return false;
        auto & declared = source[slot];
        if (declared && !compatibleDeclarations(*declared, reference))
            return false;
        if (!declared)
            declared = reference;
    }
    return std::all_of(e.children().begin(), e.children().end(),
        [&](const auto & child) { return captureTypes(child, schema, source); });
}
class PhysicalBound final : public PhysicalUnary
{
public:
    PhysicalBound(
        const String & id,
        const String & req,
        const PhysicalPlanNodePtr & child_,
        Block output,
        PlanPtr plan_,
        std::optional<std::vector<size_t>> input_slots_,
        bool filter,
        Observation & observation_)
        : PhysicalUnary(
              id,
              filter ? PlanType::Filter : PlanType::Projection,
              output.getNamesAndTypes(),
              child_->getFineGrainedShuffle(),
              req,
              child_)
        , sample(std::move(output))
        , plan(std::move(plan_))
        , input_slots(std::move(input_slots_))
        , carries_row_count(!sample.columns())
        , observation(observation_)
    {
        if (input_slots)
        {
            const auto & schema = child->getSchema();
            for (const auto slot : *input_slots)
                input_names.emplace_back(schema[slot].name);
        }
        else
            for (const auto & field : child->getSchema())
                input_names.emplace_back(field.name);
        // A TiFlash Block with no columns signals EOF. Keep an internal
        // column for row counts without advertising it as a logical field.
        if (carries_row_count)
        {
            auto type = std::make_shared<DataTypeUInt8>();
            sample.insert({type->createColumn(), type, "tiforth_" + id + "_row_count"});
        }
        // Each operator evaluates a whole input block. A row's error fails its
        // block before any of its rows reach the parent, as natively and as a
        // TiDB chunk does; the client sees a prefix of the reference rows.
        if (tiflash_plan_may_report(plan.get()))
            guardOversizedInputs();
    }
    // A LIMIT computes nothing. On its own it keeps the child's columns.
    PhysicalBound(
        const String & id,
        const String & req,
        const PhysicalPlanNodePtr & child_,
        UInt64 rows,
        Observation & observation_)
        : PhysicalUnary(id, PlanType::Limit, child_->getSchema(), child_->getFineGrainedShuffle(), req, child_)
        , limit(rows)
        , observation(observation_)
    {}
    void allowFullReadWarnings(DAGContext & dag, const FullReadWarnings & full_read)
    {
        if (tp() != PlanType::Projection || !dag.isCop())
            return;
        // Each column has its own Arrow Binary offset buffer. Adding a new
        // input batch must neither overflow its signed offsets nor overflow
        // the allocation of one offset per row plus the trailing offset.
        if (full_read.max_binary_column_bytes > static_cast<size_t>(std::numeric_limits<int32_t>::max())
            || full_read.max_rows >= std::numeric_limits<size_t>::max() / sizeof(int32_t))
            return;
        auto * selection = dynamic_cast<PhysicalBound *>(child.get());
        if (!selection || selection->tp() != PlanType::Filter)
            return;
        const auto scan_type = selection->child->tp();
        if (scan_type != PlanType::TableScan && scan_type != PlanType::MockTableScan)
            return;
        const auto & request = *dag.dag_request;
        const auto flags = request.flags();
        constexpr auto write_flags = TiDBSQLFlags::IN_INSERT_STMT | TiDBSQLFlags::IN_UPDATE_OR_DELETE_STMT
            | TiDBSQLFlags::IN_LOAD_DATA_STMT;
        if (!(flags & TiDBSQLFlags::IN_SELECT_STMT) || (flags & write_flags)
            || !isFullScanChain(request, full_read.table_id))
            return;
        // The pinned host collector caps details even when the wire omits its
        // own limit. Respect an advertised limit as well, including zero.
        auto cap = std::min<UInt64>(getMaxErrorCount(request), full_read.remaining_warning_slots);
        if (request.has_max_warning_count())
            cap = std::min<UInt64>(cap, request.max_warning_count());
        // This scope owns all warning publishers and starts with a fresh ledger.
        if (dag.getWarningCount() || !cap)
            return;
        size_t filter_warnings, projection_warnings;
        if (!tiflash_plan_warning_bound(selection->plan.get(), &filter_warnings)
            || !tiflash_plan_warning_bound(plan.get(), &projection_warnings)
            || !(filter_warnings || projection_warnings) || !full_read.max_rows)
            return;
        // Selection cannot enlarge the source. Reserve both allowances before
        // either worker opens, using the whole input bound for each stage.
        const auto per_row = cap / full_read.max_rows;
        if (filter_warnings > per_row || projection_warnings > per_row - filter_warnings)
            return;
        warning_budget = BoundFlashWarningBudget{projection_warnings * full_read.max_rows, full_read.max_rows};
        selection->warning_budget = BoundFlashWarningBudget{filter_warnings * full_read.max_rows, full_read.max_rows};
        observation.warning_budgets[execId()] = *warning_budget;
        observation.warning_budgets[selection->execId()] = *selection->warning_budget;
    }
    void foldPredecessors(const Context & ctx)
    {
        auto predecessor = std::dynamic_pointer_cast<PhysicalBound>(child);
        if (!predecessor)
            return;
        // The first expression decides which columns the fragment reads.
        if (predecessor->readsColumns())
            input_names = predecessor->input_names;
        if (limit)
        {
            sample = predecessor->sample;
            carries_row_count = predecessor->carries_row_count;
        }
        child = predecessor->child;
        folded = std::move(predecessor->folded);
        folded.push_back(std::move(predecessor));
        // Boundaries between the stages retain the layout and row order of
        // the offered page. Splitting a whole block could reorder errors,
        // except under a LIMIT, where the first failing row's error counts.
        split_oversized_input = hasLimit() && readsColumns();
        if (routeReceipt(ctx))
        {
            observation.folded_routes.erase(folded.back()->execId());
            auto & routes = observation.folded_routes[execId()];
            for (const auto & member : folded)
                routes.emplace_back(member->execId(), member->tp().toString());
        }
    }
    const Block & getSampleBlock() const override { return readsColumns() ? sample : child->getSampleBlock(); }
    void finalizeImpl(const Names & required) override
    {
        if (!readsColumns())
        {
            child->finalize(required);
            return;
        }
        FinalizeHelper::checkSampleBlockContainsParentRequire(sample, required);
        if (input_names.empty() && child->getSampleBlock().columns())
            child->finalize({child->getSampleBlock().getByPosition(0).name});
        else
            child->finalize(input_names);
    }

    std::optional<ExpressionInput> fragmentInput() const
    {
        if (hasLimit() || split_oversized_input)
            return {};
        FoldedRoutes members;
        members.reserve(folded.size() + 1);
        for (const auto & member : folded)
            members.emplace_back(member->execId(), member->tp().toString());
        members.emplace_back(execId(), tp().toString());
        return ExpressionInput{child, input_names, fragmentPipes(), std::move(members)};
    }
    bool hasLimit() const
    {
        return anyMember([](const PhysicalBound & member) { return member.limit.has_value(); });
    }

private:
    template <typename Predicate>
    bool anyMember(Predicate && predicate) const
    {
        return predicate(*this)
            || std::any_of(folded.begin(), folded.end(), [&](const auto & member) { return predicate(*member); });
    }
    // Without an expression TiForth only counts the rows of the host's block.
    bool readsColumns() const
    {
        return anyMember([](const PhysicalBound & member) { return member.plan != nullptr; });
    }
    std::vector<BoundFlashFragmentPipe> fragmentPipes() const
    {
        std::vector<BoundFlashFragmentPipe> pipes;
        pipes.reserve(folded.size() + 1);
        bool first_expression = true;
        const auto append = [&](const PhysicalBound & member) {
            // NativePage already uses the first program's selected input names.
            const bool prune = !first_expression && member.input_slots.has_value();
            first_expression &= !member.plan;
            pipes.push_back({
                member.plan.get(),
                member.warning_budget ? &*member.warning_budget : nullptr,
                prune ? member.input_slots->data() : nullptr,
                prune ? member.input_slots->size() : 0,
                prune,
                member.limit ? &*member.limit : nullptr,
            });
        };
        for (const auto & member : folded)
            append(*member);
        append(*this);
        return pipes;
    }
    void guardOversizedInputs()
    {
        // A warning-only parent used to make every bound filter yield rows.
        // Keep the offset check on those filters when their inputs are batched.
        split_oversized_input = tp() == PlanType::Filter;
        if (auto * input = dynamic_cast<PhysicalBound *>(child.get()))
            input->guardOversizedInputs();
    }
    void buildPipelineExecGroupImpl(
        PipelineExecutorContext & exec,
        PipelineExecGroupBuilder & group,
        Context & ctx,
        size_t) override
    {
        const auto pipes = fragmentPipes();
        Names folded_ids;
        folded_ids.reserve(folded.size());
        for (const auto & member : folded)
            folded_ids.push_back(member->execId());
        install(
            exec,
            group,
            ctx,
            log->identifier(),
            execId(),
            folded_ids,
            pipes,
            input_names,
            getSampleBlock(),
            readsColumns(),
            carries_row_count,
            split_oversized_input,
            observation);
    }
    Block sample;
    PlanPtr plan;
    std::optional<std::vector<size_t>> input_slots;
    std::optional<UInt64> limit;
    std::vector<std::shared_ptr<PhysicalBound>> folded;
    bool carries_row_count = false;
    bool split_oversized_input = false;
    std::optional<BoundFlashWarningBudget> warning_budget;
    Names input_names;
    Observation & observation;
};

PhysicalPlanNodePtr plan(
    const Context & ctx,
    const String & id,
    const String & req,
    const Expressions & roots,
    const String & wire,
    const PhysicalPlanNodePtr & child,
    bool filter)
{
    Observation * audit;
    std::optional<FullReadWarnings> full_read;
    {
        std::lock_guard lock(registration_mutex);
        auto it = registrations.find(&ctx);
        if (it == registrations.end() || !it->second.enabled)
            return {};
        audit = it->second.audit;
        full_read = it->second.full_read;
    }
    Encoding encoded;
    const auto & dag = ctx.getDAGContext()->dag_request;
    const auto & child_schema = child->getSchema();
    std::vector<std::optional<BoundFlashType>> source(child_schema.size());
    bool mismatched_scan_width = false;
    // The scan is the authoritative declaration for all its slots, including
    // columns not referenced by this operator but carried by the native page.
    dag.traverse([&](const tipb::Executor & op) {
        if (op.executor_id() == child->execId() && op.has_tbl_scan())
        {
            if (size_t(op.tbl_scan().columns_size()) != source.size())
                mismatched_scan_width = true;
            else
                for (size_t i = 0; i < source.size(); ++i)
                {
                    const auto & f = op.tbl_scan().columns(i);
                    source[i] = BoundFlashType{f.tp(), f.flag(), f.columnlen(), f.decimal(), f.collation(), f.array()};
                }
        }
        return true;
    });
    if (mismatched_scan_width)
    {
        audit->recordStage(id, {.native_reason = "F06"});
        return {};
    }
    auto fields = resolveInputFields(child_schema, std::move(source), roots);
    if (!fields)
    {
        audit->recordStage(id, {.native_reason = "F07"});
        return {};
    }
    encoded.fields = std::move(*fields);
    if (!filter && std::all_of(roots.begin(), roots.end(), [](const auto & expr) { return expr.tp() == tipb::ColumnRef; }))
    {
        // A projection of column references only copies native words. Keep
        // its SQL result types below, and use UInt64 to transport civil words
        // without decoding them as calendar values.
        encoded.copied_civil.resize(encoded.fields.size());
        for (size_t i = 0; i < encoded.fields.size(); ++i)
        {
            auto & field = encoded.fields[i];
            if (field.tp == TiDB::TypeDate || field.tp == TiDB::TypeDatetime || field.tp == TiDB::TypeTimestamp)
            {
                encoded.copied_civil[i] = true;
                const int32_t flags = (field.flags & TiDB::ColumnFlagNotNull) | TiDB::ColumnFlagUnsigned;
                field = {TiDB::TypeLongLong, flags, -1, -1, 0, 0};
            }
        }
    }
    audit->recordStage(id, {.submissions = 1});
    ++audit->submissions;
    audit->plans.push_back(wire);
    // Record capabilities that the adapter explicitly declines. Errors from
    // the bridge or local preparation fail the statement.
    const auto decline = [&](const String & source, const String & reason, const char * inventory) {
        audit->recordStage(id, {.catalog_decline = reason, .decline_source = source, .native_reason = inventory});
        return PhysicalPlanNodePtr{};
    };
    std::vector<size_t> outputs;
    try
    {
        for (const auto & e : roots)
        {
            const auto index = encoded.add(e);
            if (!index)
                return decline(encoded.unknown->source, std::to_string(encoded.unknown->raw), "F38");
            outputs.push_back(*index);
        }
    }
    catch (const std::logic_error & e)
    {
        return decline("host_encoding", e.what(), "F08");
    }
    catch (const DB::Exception & e)
    {
        return decline("host_encoding", e.message(), "F08");
    }
    // A Projection result's native type, taken from its tipb declaration.
    std::vector<DataTypePtr> result_types;
    if (!filter)
    {
        try
        {
            for (const auto & e : roots)
                result_types.push_back(getDataTypeByFieldTypeForComputingLayer(e.field_type()));
        }
        catch (const DB::Exception & e)
        {
            return decline("host_result_type", e.message(), "F09");
        }
    }
    std::optional<std::vector<size_t>> input_slots;
#ifdef TIFORTH_SERVER_ADAPTER
    if (!filter)
        input_slots = encoded.pruneInputs();
#endif
    Failure failure;
    auto handle = tiflash_bind_plan(
        encoded.fields.data(),
        encoded.fields.size(),
        encoded.exprs.data(),
        encoded.exprs.size(),
        outputs.data(),
        outputs.size(),
        filter,
        dagSettings(*dag),
        failure.receiver());
    if (!handle)
    {
        if (failure.origin == "unknown_scalar")
            return decline(failure.origin, failure.message, "S21");
        if (failure.origin == "tiforth_catalog_decline")
            return decline(failure.origin, failure.message, "F11");
        audit->recordFailure(failure);
        failure.check(false);
    }
    PlanPtr bound(handle, tiflash_drop_plan);
    if (auto * probe = receipt_probe.load())
        ++probe->expression_binds;
    Block result;
    if (filter)
        result = child_schema.empty() ? Block{} : child->getSampleBlock().cloneEmpty();
    else
    {
        // Preserve real TiFlash field names when the stock analyzer knows the operation.
        // For new TiForth-only expressions the declared output type still comes from tipb.
        DAGExpressionAnalyzer names(child_schema, ctx);
        auto actions = PhysicalPlanHelper::newActions(child->getSampleBlock());
        for (int i = 0; i < roots.size(); ++i)
        {
            const auto & e = roots.Get(i);
            String name;
            try
            {
                name = names.getActions(e, actions);
            }
            catch (const DB::Exception &)
            {
                name = "tiforth_" + id + "_" + std::to_string(i);
            }
            const auto & type = result_types[static_cast<size_t>(i)];
            const auto & native_sample = actions->getSampleBlock();
            ColumnPtr column;
            if ((isLiteralExpr(e) || e.tp() == tipb::ColumnRef) && native_sample.has(name))
            {
                const auto & native = native_sample.getByName(name);
                if (native.column && native.column->isColumnConst() && type->equals(*native.type))
                    column = native.column->cloneEmpty();
            }
            if (!column)
                column = type->createColumn();
            // Like PhysicalProjection, leave repeated names to the final projection's alias generator.
            result.insert({std::move(column), type, name});
        }
    }
    auto physical = std::make_shared<
        PhysicalBound>(id, req, child, std::move(result), std::move(bound), std::move(input_slots), filter, *audit);
    if (full_read)
        physical->allowFullReadWarnings(*ctx.getDAGContext(), *full_read);
#ifdef TIFORTH_SERVER_ADAPTER
    physical->foldPredecessors(ctx);
#endif
    return physical;
}
} // namespace
IntegerHandoff integerHandoff(const DataTypePtr & native, const BoundFlashType & declared)
{
    const auto carrier = NativePage::integerCarrier(removeNullable(native)->getTypeId());
    const auto expected = declaredInteger(declared);
    if (!carrier || !expected)
        return IntegerHandoff::NotInteger;
    return carrier == expected ? IntegerHandoff::Borrowed : IntegerHandoff::Converted;
}
std::optional<std::vector<BoundFlashType>> resolveInputFields(
    const NamesAndTypes & schema, std::vector<std::optional<BoundFlashType>> source, const Expressions & roots)
{
    if (schema.size() != source.size())
        return {};
    for (const auto & expression : roots)
        if (!captureTypes(expression, schema, source))
            return {};
    std::vector<BoundFlashType> fields;
    fields.reserve(schema.size());
    for (size_t slot = 0; slot < schema.size(); ++slot)
    {
        const auto & field = schema[slot];
        const auto native = removeNullable(field.type);
        const auto type = native->getTypeId();
        int tp = TiDB::TypeLongLong;
        if (type == TypeIndex::String)
            tp = TiDB::TypeVarString;
        else if (type == TypeIndex::Float32)
            tp = TiDB::TypeFloat;
        else if (type == TypeIndex::Float64)
            tp = TiDB::TypeDouble;
        else if (native->isDecimal())
            tp = TiDB::TypeNewDecimal;
        else if (type == TypeIndex::MyDate)
            tp = TiDB::TypeDate;
        else if (type == TypeIndex::MyDateTime)
            tp = TiDB::TypeDatetime;
        else if (type == TypeIndex::MyTime)
            tp = TiDB::TypeTime;
        else if (type == TypeIndex::Array)
            tp = -1; // A native Float32 array needs an explicit SQL VECTOR declaration.
        else if (type == TypeIndex::Int8 || type == TypeIndex::UInt8)
            tp = TiDB::TypeTiny;
        else if (type == TypeIndex::Int16 || type == TypeIndex::UInt16)
            tp = TiDB::TypeShort;
        else if (type == TypeIndex::Int32 || type == TypeIndex::UInt32)
            tp = TiDB::TypeLong;
        const int flags = (field.type->isNullable() ? 0 : TiDB::ColumnFlagNotNull)
            | (native->isUnsignedInteger() ? TiDB::ColumnFlagUnsigned : 0);
        const auto width = native->isDecimal() ? static_cast<int32_t>(getDecimalPrecision(*native, 0)) : -1;
        const auto scale = native->isDecimal() ? static_cast<int32_t>(getDecimalScale(*native, 0)) : 0;
        auto declared = source[slot].value_or(BoundFlashType{tp, flags, width, scale, 63, 0});
        if (!sameInputLayout(field.type, declared))
            return {};
        if (field.type->isNullable())
            declared.flags &= ~TiDB::ColumnFlagNotNull;
        // The legacy scan tag is valid only on the native MyDate carrier.
        if (declared.tp == TiDB::TypeNewDate)
            declared.tp = TiDB::TypeDate;
        fields.push_back(declared);
    }
    return fields;
}

Registration::Registration(
    const Context & ctx, Observation & observation, bool on, std::optional<FullReadWarnings> full_read)
    : query(&ctx)
{
    {
        std::lock_guard lock(registration_mutex);
        TiForthBlocks::require(
            registrations.emplace(&ctx, RegistrationInfo{&observation, on, full_read}).second,
            "duplicate bound registration");
    }
    if (auto * probe = receipt_probe.load())
        ++probe->registrations;
}
Registration::~Registration()
{
    std::lock_guard lock(registration_mutex);
    registrations.erase(query);
}
bool registered(const Context & ctx)
{
#ifdef TIFORTH_SERVER_ADAPTER
    const auto * dag = ctx.getDAGContext();
    return dag && dag->tiforth.registered();
#else
    static_cast<void>(ctx);
    return true;
#endif
}
String routeStatement(const Context & ctx)
{
    auto id = ctx.getCurrentQueryId();
    if (ctx.isTest() && id.find(':') != String::npos)
        return id;
    if (id.empty())
        id = ctx.getDAGContext()->log->identifier();
    // The SQL replay indexes its statements when collecting the request log.
    return id + ":1";
}
bool routeReceipt(const Context & ctx)
{
#ifdef TIFORTH_SERVER_ADAPTER
    const auto * dag = ctx.getDAGContext();
    return dag && dag->tiforth.route_receipt;
#else
    static_cast<void>(ctx);
    return true;
#endif
}
void installReceiptProbe(ReceiptProbe * probe)
{
    receipt_probe.store(probe);
}
void probeRecord(const String & record)
{
    if (auto * probe = receipt_probe.load())
    {
        std::lock_guard lock(probe->mutex);
        probe->records.push_back(record);
    }
}
void probeExpressionCompilation()
{
    if (auto * probe = receipt_probe.load())
        ++probe->expression_compiles;
}
namespace
{
UInt64 coarseClock()
{
    return clock_gettime_ns(CLOCK_MONOTONIC_COARSE);
}
} // namespace
BoundaryLane::BoundaryLane(
    const Context & ctx,
    const String & plan_id_,
    const String & op_,
    size_t lane_,
    const LoggerPtr & log_)
    : stmt(ctx.getDAGContext() ? routeStatement(ctx) : ctx.getCurrentQueryId())
    , plan_id(plan_id_)
    , op(op_)
    , lane(lane_)
    , log(log_)
    , live(tiflash_boundary_live(), tiflash_boundary_release_live)
{
    const auto * probe = receipt_probe.load();
    exchange.clock = probe && probe->clock ? probe->clock : coarseClock;
    exchange.live = live.get();
}
// The lane's receipt record (plan #190 section 10). Times are ns and sizes
// bytes. A crossing between adjacent TiForth operators is named round_trip_
// instead of boundary_; repeat_decimal_ is the bridge's second DECIMAL
// conversion; materialize_ns is the bridge gathering carried rows before
// output, TiForth's execution like the native Filter's. tiforth_exec_ns is the
// operator's time less its boundaries and includes both.
void Metered::recordOpen(const LoggerPtr & log) const
{
    if (boundary)
        boundary->openFragment();
    if (!open_records)
        return;
    for (const auto & line : *open_records)
    {
        probeRecord(line);
        LOG_INFO(log, "TiForth executor route {}", line);
    }
}

FragmentBoundaryReceipt::FragmentBoundaryReceipt(String stmt_, String plan_id_, LoggerPtr log_)
    : stmt(std::move(stmt_))
    , plan_id(std::move(plan_id_))
    , log(std::move(log_))
{}

void FragmentBoundaryReceipt::addLane(UInt64 imported, UInt64 exported, UInt64 in_ns, UInt64 out_ns)
{
    std::lock_guard lock(lanes);
    import_pages += imported;
    export_pages += exported;
    import_ns += in_ns;
    export_ns += out_ns;
}

FragmentBoundaryReceipt::~FragmentBoundaryReceipt()
{
    if (!opened.load(std::memory_order_relaxed))
        return;
    try
    {
        Poco::JSON::Object record;
        record.set("host", "tiflash");
        record.set("stmt", stmt);
        record.set("plan_id", plan_id);
        record.set("switch", "on");
        record.set("record", "close");
        record.set("imports", static_cast<Poco::UInt64>(import_pages > 0));
        record.set("exports", static_cast<Poco::UInt64>(export_pages > 0));
        record.set("import_pages", static_cast<Poco::UInt64>(import_pages));
        record.set("export_pages", static_cast<Poco::UInt64>(export_pages));
        record.set("import_ns", static_cast<Poco::UInt64>(import_ns));
        record.set("export_ns", static_cast<Poco::UInt64>(export_ns));
        std::ostringstream json;
        record.stringify(json);
        const auto line = std::move(json).str();
        if (auto * probe = receipt_probe.load())
        {
            std::lock_guard lock(probe->mutex);
            probe->closes.push_back(line);
        }
        LOG_INFO(log, "TiForth executor route {}", line);
    }
    catch (...)
    {}
}

void BoundaryLane::openFragment() const
{
    if (fragment)
        fragment->open();
}

BoundaryLane::~BoundaryLane()
{
    try
    {
        const auto minus = [](UInt64 a, UInt64 b) {
            return a > b ? a - b : 0;
        };
        const UInt64 in_ns = minus(in_span, exchange.repeat_ns);
        if (fragment)
            fragment
                ->addLane(imported_pages, exported_pages, imported_pages ? in_ns : 0, exported_pages ? out_span : 0);
        const String in = round_trip_in ? "round_trip_in_" : "boundary_in_";
        const String out = round_trip_out ? "round_trip_out_" : "boundary_out_";
        Poco::JSON::Object record;
        const auto set = [&record](const String & key, UInt64 value) {
            record.set(key, static_cast<Poco::UInt64>(value));
        };
        record.set("host", "tiflash");
        record.set("stmt", stmt);
        record.set("plan_id", plan_id);
        record.set("operator", op);
        set("lane", lane);
        set("total_ns", total);
        set(in + "ns", in_ns);
        set(in + "bridge_ns", minus(exchange.import_ns, exchange.repeat_ns));
        set(in + "rows", in_rows);
        set(in + "blocks", in_blocks);
        set(in + "borrowed_bytes", exchange.borrowed_bytes);
        set(in + "converted_bytes", in_staged + exchange.converted_bytes);
        set(out + "ns", out_span);
        set(out + "bridge_ns", exchange.output_ns);
        set(out + "rows", out_rows);
        set(out + "bytes", out_bytes);
        set("repeat_decimal_ns", exchange.repeat_ns);
        set("repeat_decimal_bytes", exchange.repeat_bytes);
        set("materialize_ns", exchange.materialize_ns);
        set(round_trip_in && round_trip_out ? "round_trip_peak_overlap_bytes" : "boundary_peak_overlap_bytes",
            tiflash_boundary_peak(live.get()));
        set("tiforth_exec_ns", minus(total, (round_trip_in ? 0 : in_ns) + (round_trip_out ? 0 : out_span)));
        std::ostringstream json;
        record.stringify(json);
        const auto line = std::move(json).str();
        if (auto * probe = receipt_probe.load())
        {
            std::lock_guard lock(probe->mutex);
            probe->boundaries.push_back(line);
        }
        LOG_INFO(log, "TiForth boundary receipt {}", line);
    }
    catch (...)
    {}
}
// Boundary records (plan #190 section 10) cost clock reads and allocation
// accounting, so a timing run must not carry them. The server follows the
// route receipt; fixture builds, whose route receipt is always on, meter only
// with TIFORTH_BOUNDARY_RECEIPT=on so timing and receipt runs stay separate.
namespace
{
bool boundaryReceipt(const Context & ctx)
{
#ifdef TIFORTH_SERVER_ADAPTER
    return routeReceipt(ctx);
#else
    static_cast<void>(ctx);
    static const bool on = [] {
        const char * value = std::getenv("TIFORTH_BOUNDARY_RECEIPT");
        return value && std::string_view(value) == "on";
    }();
    return on;
#endif
}
} // namespace
std::shared_ptr<FragmentBoundaryReceipt> fragmentBoundaryReceipt(
    const Context & ctx,
    const String & plan_id,
    const String & request_id)
{
    if (!boundaryReceipt(ctx))
        return {};
    const auto stmt = ctx.getDAGContext() ? routeStatement(ctx) : ctx.getCurrentQueryId();
    return std::make_shared<FragmentBoundaryReceipt>(stmt, plan_id, Logger::get(request_id));
}
BoundaryLanePtr boundaryLane(
    const Context & ctx,
    const String & plan_id,
    const String & op,
    size_t lane,
    const LoggerPtr & log)
{
    return boundaryReceipt(ctx) ? std::make_unique<BoundaryLane>(ctx, plan_id, op, lane, log) : nullptr;
}
bool enabled(const Context & ctx)
{
    if (!registered(ctx))
        return false;
    std::lock_guard lock(registration_mutex);
    const auto it = registrations.find(&ctx);
    return it != registrations.end() && it->second.enabled;
}
RouteChildren * routeChildren(const Context & ctx)
{
    if (!routeReceipt(ctx))
        return nullptr;
    std::lock_guard lock(registration_mutex);
    const auto found = registrations.find(&ctx);
    return found == registrations.end() ? nullptr : &found->second.audit->route_children;
}
FoldedRoutes foldedRoutes(const Context & ctx, const String & root_id)
{
    std::lock_guard lock(registration_mutex);
    const auto registration = registrations.find(&ctx);
    if (registration == registrations.end())
        return {};
    const auto & routes = registration->second.audit->folded_routes;
    const auto found = routes.find(root_id);
    return found == routes.end() ? FoldedRoutes{} : found->second;
}

std::optional<ExpressionInput> expressionInput(const PhysicalPlanNodePtr & child)
{
    const auto * bound = dynamic_cast<const PhysicalBound *>(child.get());
    return bound ? bound->fragmentInput() : std::nullopt;
}

void recordSegmentCut(const Context & ctx, const String & root_id, const PhysicalPlanNodePtr & child)
{
    const auto * bound = dynamic_cast<const PhysicalBound *>(child.get());
    if (!bound || !bound->hasLimit())
        return;
    std::lock_guard lock(registration_mutex);
    if (const auto it = registrations.find(&ctx); it != registrations.end())
        it->second.audit->segment_cuts[root_id] = "segment.chain_tasks";
}

String segmentCut(const Context & ctx, const String & root_id)
{
    std::lock_guard lock(registration_mutex);
    const auto registration = registrations.find(&ctx);
    if (registration == registrations.end())
        return {};
    const auto & cuts = registration->second.audit->segment_cuts;
    const auto found = cuts.find(root_id);
    return found == cuts.end() ? String{} : found->second;
}

void recordExecutionFailure(const Context & ctx, const Failure & failure)
{
    std::lock_guard lock(registration_mutex);
    const auto entry = registrations.find(&ctx);
    if (entry != registrations.end())
        entry->second.audit->recordFailure(failure);
}

void recordFoldedInput(const Context & ctx, const String & root_id, const FoldedRoutes & members)
{
    if (!routeReceipt(ctx))
        return;
    std::lock_guard lock(registration_mutex);
    const auto registration = registrations.find(&ctx);
    if (registration == registrations.end())
        return;
    auto & routes = registration->second.audit->folded_routes;
    routes.erase(members.back().first);
    auto & fragment = routes[root_id];
    fragment.insert(fragment.begin(), members.begin(), members.end());
}

std::optional<RouteDecision> routeDecision(const Context & ctx, const String & id)
{
    if (!registered(ctx))
        return {};
    std::lock_guard lock(registration_mutex);
    const auto registration = registrations.find(&ctx);
    if (registration == registrations.end())
        return {};
    auto & audit = *registration->second.audit;
    std::lock_guard stages_lock(audit.stages_mutex);
    const auto stage = audit.stages.find(id);
    if (stage == audit.stages.end())
        return RouteDecision{registration->second.enabled, {}, {}};
    const auto & recorded = stage->second;
    return RouteDecision{
        registration->second.enabled,
        recorded.native_reason,
        recorded.catalog_decline.empty() || recorded.decline_reason != recorded.native_reason
            ? String{}
            : declineCause(recorded.decline_source, recorded.catalog_decline)};
}
void declineStage(const Context & ctx, const String & id, const String & source, const String & text, const char * inventory)
{
    if (!registered(ctx))
        return;
    std::lock_guard lock(registration_mutex);
    if (const auto it = registrations.find(&ctx); it != registrations.end())
        it->second.audit->recordStage(
            id, {.submissions = 1, .catalog_decline = text, .decline_source = source, .native_reason = inventory});
}
String declineCause(const String & source, const String & text)
{
    if (source == "unknown_scalar" || source == "unknown_expr_type")
        return source + ":" + text;
    String cause = source + ": " + text;
    // The route validator requires printable text on one line.
    for (auto & c : cause)
        if (static_cast<unsigned char>(c) < 0x20 || c == 0x7f)
            c = ' ';
    return cause;
}
void nativeCompute(const Context & ctx, const String & id)
{
    if (!registered(ctx))
        return;
    std::lock_guard lock(registration_mutex);
    if (const auto it = registrations.find(&ctx); it != registrations.end())
    {
        it->second.audit->recordStage(id, {.native = 1});
        ++it->second.audit->native_calls;
    }
}
BoundFlashMessage Failure::receiver()
{
    return {
        this,
        [](void * state, uint16_t code, const char * sqlstate, const char * origin, const char * text, size_t n) {
            *static_cast<Failure *>(state) = {code, String(sqlstate, 5), origin, String(text, n)};
        }};
}
void Failure::check(bool success) const
{
    if (success)
        return;
    if (code)
        throw DB::Exception(message, code);
    throw std::runtime_error(origin + " " + state + " " + message);
}
PhysicalPlanNodePtr planProjection(
    const Context & ctx,
    const String & id,
    const String & req,
    const tipb::Projection & p,
    const PhysicalPlanNodePtr & child)
{ return registered(ctx) ? plan(ctx, id, req, p.exprs(), p.SerializeAsString(), child, false) : nullptr; }
PhysicalPlanNodePtr planFilter(
    const Context & ctx,
    const String & id,
    const String & req,
    const tipb::Selection & p,
    const PhysicalPlanNodePtr & child)
{ return registered(ctx) ? plan(ctx, id, req, p.conditions(), p.SerializeAsString(), child, true) : nullptr; }
#ifdef TIFORTH_SERVER_ADAPTER
PhysicalPlanNodePtr planScanFilter(
    const Context & ctx,
    const String & id,
    const String & req,
    const tipb::Selection & p,
    const PhysicalPlanNodePtr & scan)
{
    // The storage reader itself evaluates the conditions under this setting.
    if (ctx.getSettingsRef().force_push_down_all_filters_to_scan)
        return scan;
    auto filter = planFilter(ctx, id, req, p, scan);
    if (!filter)
        return scan;
    if (auto * table = dynamic_cast<PhysicalTableScan *>(scan.get()))
        table->runFilterAbove();
    else
        dynamic_cast<PhysicalMockTableScan &>(*scan).runFilterAbove();
    return filter;
}
#endif
PhysicalPlanNodePtr planLimit(
    const Context & ctx,
    const String & id,
    const String & req,
    const tipb::Limit & p,
    const PhysicalPlanNodePtr & child)
{
    if (!registered(ctx))
        return nullptr;
    Observation * audit;
    {
        std::lock_guard lock(registration_mutex);
        const auto it = registrations.find(&ctx);
        if (it == registrations.end() || !it->second.enabled)
            return nullptr;
        audit = it->second.audit;
    }
    auto physical = std::make_shared<PhysicalBound>(id, req, child, p.limit(), *audit);
#ifdef TIFORTH_SERVER_ADAPTER
    physical->foldPredecessors(ctx);
#endif
    return physical;
}
} // namespace DB::TiForthBound
