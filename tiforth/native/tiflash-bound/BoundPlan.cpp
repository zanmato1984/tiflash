#include "BoundPlan.h"
#include "NativeBlock.h"

#include <Common/Exception.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Coprocessor/DAGExpressionAnalyzer.h>
#include <Flash/Planner/FinalizeHelper.h>
#include <Flash/Planner/PhysicalPlanHelper.h>
#include <Flash/Planner/Plans/PhysicalUnary.h>
#include <Interpreters/Context.h>
#include <TiDB/Collation/Collator.h>
#include <TiDB/Decode/TypeMapping.h>
#include <TiDB/Schema/TiDB.h>
#include <tipb/metadata.pb.h>

#include <bit>
#include <deque>
#include <limits>

namespace DB::TiForthBound
{
namespace
{
constexpr uint64_t missing_charset_conversion_policy = 2;
std::mutex registration_mutex;
struct RegistrationInfo
{
    Observation * audit;
    bool enabled;
    std::optional<FullReadWarnings> full_read;
};
std::map<const Context *, RegistrationInfo> registered;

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

struct Encoding
{
    std::vector<BoundFlashType> fields;
    std::vector<BoundFlashExpr> exprs;
    std::deque<std::vector<size_t>> children;

    size_t add(const tipb::Expr & e, bool string_cast_argument = false)
    {
        auto & args = children.emplace_back();
        for (const auto & child : e.children())
            args.push_back(add(child, e.tp() == tipb::ScalarFunc && e.sig() == tipb::CastStringAsString));
        BoundFlashExpr item{};
        item.type = describe(e.field_type());
        item.children = args.data();
        item.arity = args.size();
        switch (e.tp())
        {
        case tipb::ColumnRef:
            item.tag = 0;
            item.number = decodeDAGInt64(e.val());
            if (item.number >= fields.size())
                throw std::logic_error("bound column index is outside the TiFlash child schema");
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
            item.signature = tipb::ScalarFuncSig_Name(e.sig()).c_str();
            if (e.sig() == tipb::FromBinary)
                item.storage_charset = e.field_type().charset().c_str();
            else if (e.sig() == tipb::ToBinary && e.children_size() == 1)
            {
                item.storage_charset = e.children(0).field_type().charset().c_str();
                // Go writes the evaluation collation in the protobuf. The
                // value returned by ToBinary has the declared binary charset.
                if (e.field_type().charset() == "binary")
                {
                    constexpr auto binary = TiDB::ITiDBCollator::BINARY;
                    item.type.collate = item.type.collate < 0 ? -binary : binary;
                }
            }
            if (e.sig() == tipb::FromBinary && string_cast_argument && e.val().empty())
                item.number = missing_charset_conversion_policy;
            else if (!e.val().empty() && (e.sig() == tipb::CastStringAsInt || e.sig() == tipb::FromBinary))
            {
                // Both protobuf metadata messages carry the selected boolean at field one.
                tipb::InUnionMetadata meta;
                if (!meta.ParseFromString(e.val()))
                    throw std::logic_error("invalid TiFlash bound cast metadata");
                item.number = meta.in_union();
            }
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
    Signed, Unsigned, Float, Double, Bytes, Date, DateTime, Duration, Vector, Unsupported,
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
// Go formats a FLOAT argument of castrealasstring with 32-bit shortest
// formatting, and TiForth binds the call only for a DOUBLE argument. The
// argument of a column reference is the bound child slot.
bool castsFloatToString(const tipb::Expr & e, const std::vector<BoundFlashType> & fields)
{
    if (e.tp() == tipb::ScalarFunc && e.sig() == tipb::CastRealAsString && e.children_size() == 1)
    {
        const auto & arg = e.children(0);
        int tp = arg.has_field_type() ? arg.field_type().tp() : -1;
        if (arg.tp() == tipb::ColumnRef)
        {
            const auto slot = decodeDAGInt64(arg.val());
            if (slot >= 0 && size_t(slot) < fields.size())
                tp = fields[slot].tp;
        }
        if (tp == TiDB::TypeFloat)
            return true;
    }
    return std::any_of(e.children().begin(), e.children().end(),
        [&](const auto & child) { return castsFloatToString(child, fields); });
}
// Most calls bind without their declared result, so TiForth would drop a
// rewrite that Go applies when it produces a FLOAT or DOUBLE (M,D), UNSIGNED
// real or DECIMAL UNSIGNED value. The shared mapping decides each call's
// declaration; a column reference is a stored input and stays admitted.
bool declaresUnproducedResult(const tipb::Expr & e)
{
    if (e.tp() == tipb::ScalarFunc)
    {
        const auto declared = describe(e.field_type());
        if (!tiflash_admits_result(&declared))
            return true;
    }
    return std::any_of(e.children().begin(), e.children().end(), declaresUnproducedResult);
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
        bool filter_,
        Observation & observation_)
        : PhysicalUnary(
              id,
              filter_ ? PlanType::Filter : PlanType::Projection,
              output.getNamesAndTypes(),
              child_->getFineGrainedShuffle(),
              req,
              child_)
        , sample(std::move(output))
        , plan(std::move(plan_))
        , is_filter(filter_)
        , observation(observation_)
    {
        for (const auto & f : child->getSchema())
            input_names.emplace_back(f.name);
        if (tiflash_plan_may_report(plan.get()))
        {
            size_t warnings_per_row = 0;
            if (!tiflash_plan_warning_bound(plan.get(), &warnings_per_row))
                requireOrderedSurvivors();
            else
                guardOversizedInputs();
        }
    }
    void allowFullReadWarnings(DAGContext & dag, const FullReadWarnings & full_read)
    {
        if (is_filter || !dag.isCop())
            return;
        // Each column has its own Arrow Binary offset buffer. Adding a new
        // input batch must neither overflow its signed offsets nor overflow
        // the allocation of one offset per row plus the trailing offset.
        if (full_read.max_binary_column_bytes > static_cast<size_t>(std::numeric_limits<int32_t>::max())
            || full_read.max_rows >= std::numeric_limits<size_t>::max() / sizeof(int32_t))
            return;
        auto * selection = dynamic_cast<PhysicalBound *>(child.get());
        if (!selection || !selection->is_filter)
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
        selection->yield_survivors = false;
        observation.warning_budgets[execId()] = *warning_budget;
        observation.warning_budgets[selection->execId()] = *selection->warning_budget;
    }
    void setParentLimit(const String & parent, UInt64 rows)
    {
        demand = std::make_shared<ParentLimit>(rows);
        observation.parent_limits[execId()] = {parent, rows};
    }
    const Block & getSampleBlock() const override { return sample; }
    void finalizeImpl(const Names & required) override
    {
        FinalizeHelper::checkSampleBlockContainsParentRequire(sample, required);
        child->finalize(input_names);
    }

private:
    void requireOrderedSurvivors()
    {
        yield_survivors = is_filter;
        if (auto * input = dynamic_cast<PhysicalBound *>(child.get()))
            input->requireOrderedSurvivors();
    }
    void guardOversizedInputs()
    {
        // A warning-only parent used to make every bound filter yield rows.
        // Keep the offset check on those filters when their inputs are batched.
        split_oversized_input = is_filter;
        if (auto * input = dynamic_cast<PhysicalBound *>(child.get()))
            input->guardOversizedInputs();
    }
    void buildPipelineExecGroupImpl(
        PipelineExecutorContext & exec,
        PipelineExecGroupBuilder & group,
        Context & ctx,
        size_t) override
    {
        install(
            exec, group, ctx, log->identifier(), execId(), plan, input_names, sample, yield_survivors,
            split_oversized_input, warning_budget, demand, observation);
    }
    Block sample;
    PlanPtr plan;
    bool is_filter;
    bool yield_survivors = false, split_oversized_input = false;
    std::optional<BoundFlashWarningBudget> warning_budget;
    std::shared_ptr<ParentLimit> demand;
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
        auto it = registered.find(&ctx);
        if (it == registered.end() || !it->second.enabled)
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
        return {};
    auto fields = resolveInputFields(child_schema, std::move(source), roots);
    if (!fields)
        return {};
    encoded.fields = std::move(*fields);
    // Some declarations deliberately use native evaluation before trying the
    // catalog. The TiForth bind error for a FLOAT argument
    // of castrealasstring must not reach the client; a DOUBLE argument stays
    // delegated. A call anywhere in a root whose declared result the shared
    // mapping rejects as FieldPurpose::Result also keeps the operator native.
    // Neither check records a submission.
    // See docs/mysql-field-mapping.md#input-real-and-decimal-attributes.
    if (std::any_of(roots.begin(), roots.end(), [&](const auto & e) {
            return castsFloatToString(e, encoded.fields) || declaresUnproducedResult(e);
        }))
        return {};
    std::vector<size_t> outputs;
    for (const auto & e : roots)
        outputs.push_back(encoded.add(e));
    audit->recordStage(id, {.submissions = 1});
    ++audit->submissions;
    audit->plans.push_back(wire);
    Failure failure;
    auto handle = tiflash_bind_plan(
        encoded.fields.data(),
        encoded.fields.size(),
        encoded.exprs.data(),
        encoded.exprs.size(),
        outputs.data(),
        outputs.size(),
        filter,
        dag->sql_mode(),
        dag->flags(),
        failure.receiver());
    if (!handle)
    {
        if (failure.origin == "tiforth_catalog_decline")
        {
            audit->recordStage(id, {.catalog_decline = failure.message});
            return {};
        }
        audit->recordFailure(failure);
        failure.check(false);
    }
    PlanPtr bound(handle, tiflash_drop_plan);
    Block result;
    if (filter)
        result = child->getSampleBlock().cloneEmpty();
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
            if (result.has(name))
                name += "_tiforth_" + std::to_string(i);
            auto type = getDataTypeByFieldTypeForComputingLayer(e.field_type());
            result.insert({type->createColumn(), type, name});
        }
    }
    auto physical = std::make_shared<PhysicalBound>(id, req, child, std::move(result), std::move(bound), filter, *audit);
    if (full_read)
        physical->allowFullReadWarnings(*ctx.getDAGContext(), *full_read);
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
        auto declared = source[slot].value_or(BoundFlashType{tp, flags, -1, 0, 63, 0});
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

void limitChild(const PhysicalPlanNodePtr & child, const String & parent_id, UInt64 rows)
{
    if (auto * bound = dynamic_cast<PhysicalBound *>(child.get()))
        bound->setParentLimit(parent_id, rows);
}
Registration::Registration(
    const Context & ctx, Observation & observation, bool on, std::optional<FullReadWarnings> full_read)
    : query(&ctx)
{
    {
        std::lock_guard lock(registration_mutex);
        TiForthBlocks::require(
            registered.emplace(&ctx, RegistrationInfo{&observation, on, full_read}).second,
            "duplicate bound registration");
    }
}
Registration::~Registration()
{
    std::lock_guard lock(registration_mutex);
    registered.erase(query);
}
bool enabled(const Context & ctx)
{
    std::lock_guard lock(registration_mutex);
    const auto it = registered.find(&ctx);
    return it != registered.end() && it->second.enabled;
}
void nativeCompute(const Context & ctx, const String & id)
{
    std::lock_guard lock(registration_mutex);
    if (const auto it = registered.find(&ctx); it != registered.end())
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
{ return plan(ctx, id, req, p.exprs(), p.SerializeAsString(), child, false); }
PhysicalPlanNodePtr planFilter(
    const Context & ctx,
    const String & id,
    const String & req,
    const tipb::Selection & p,
    const PhysicalPlanNodePtr & child)
{ return plan(ctx, id, req, p.conditions(), p.SerializeAsString(), child, true); }
} // namespace DB::TiForthBound
