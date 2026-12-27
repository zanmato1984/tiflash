#include "BoundPlan.h"
#include "DagSettings.h"
#include "NativeBlock.h"
#include "RouteLog.h"

#include <Common/Exception.h>
#include <Common/FmtUtils.h>
#include <Common/MyTime.h>
#include <Common/Stopwatch.h>
#include <Common/TiFlashException.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMyDateTime.h>
#include <DataTypes/DataTypeMyDuration.h>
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
#include <Interpreters/Expand.h>
#include <Poco/JSON/Object.h>
#include <TiDB/Decode/TypeMapping.h>
#include <TiDB/Schema/TiDB.h>
#include <common/DateLUT.h>
#include <common/logger_useful.h>

#ifdef TIFORTH_SERVER_ADAPTER
#include <Flash/Planner/Plans/PhysicalMockTableScan.h>
#include <Flash/Planner/Plans/PhysicalTableScan.h>
#endif

#include <array>
#include <bit>
#include <cstdlib>
#include <deque>
#include <limits>
#include <set>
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

// A TIMESTAMP constant in the session's time zone, as the columns an expression
// reads are. Go encodes it in UTC (codec.EncodeMySQLTime).
UInt64 sessionTimestamp(UInt64 utc, const TimezoneInfo & zone)
{
    if (zone.is_utc_timezone)
        return utc;
    UInt64 local = 0;
    if (zone.is_name_based)
        convertTimeZone(utc, local, DateLUT::instance("UTC"), *zone.timezone);
    else
        convertTimeZoneByOffset(utc, local, /*from_utc=*/true, zone.timezone_offset);
    return local;
}

// The plan exactly as tipb states it: the shared binding reads each call's
// signature, declarations and raw metadata and derives every option itself.
struct Encoding
{
    Encoding(const TimezoneInfo & zone_, const ColumnReads & reads_)
        : zone(zone_)
        , reads(reads_)
    {}

    const TimezoneInfo & zone;
    const ColumnReads & reads;
    std::vector<BoundFlashExpr> exprs;
    std::deque<std::vector<size_t>> children;
    std::optional<UnknownExprId> unknown;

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
        {
            const auto referenced = static_cast<size_t>(decodeDAGInt64(e.val()));
            const auto slot = std::lower_bound(reads.slots.begin(), reads.slots.end(), referenced);
            if (slot == reads.slots.end() || *slot != referenced)
                throw std::logic_error("bound column index is outside the TiFlash child schema");
            item.number = slot - reads.slots.begin();
            // A reference without its own declaration reads the child slot's.
            if (!e.has_field_type())
                item.field = {reads.fields[item.number], "", 0};
            break;
        }
        case tipb::Int64:
            item.tag = 1;
            item.number = decodeDAGInt64(e.val());
            break;
        case tipb::Uint64:
        // The number of an ENUM from a correlated column.
        case tipb::MysqlEnum:
            item.tag = 2;
            item.number = decodeDAGUInt64(e.val());
            break;
        case tipb::Float32:
        case tipb::Float64:
            item.tag = e.tp() == tipb::Float32 ? 12 : 3;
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
            if (e.field_type().tp() == TiDB::TypeTimestamp)
                item.number = sessionTimestamp(item.number, zone);
            break;
        case tipb::MysqlDuration:
            item.tag = 9;
            item.number = decodeDAGInt64(e.val());
            break;
        case tipb::MysqlDecimal:
            item.tag = 10;
            item.bytes = reinterpret_cast<const uint8_t *>(e.val().data());
            item.size = e.val().size();
            break;
        case tipb::TiDBVectorFloat32:
            item.tag = 11;
            item.bytes = reinterpret_cast<const uint8_t *>(e.val().data());
            item.size = e.val().size();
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
    Signed, Unsigned, Float, Double, Decimal, Bytes, Date, DateTime, Duration, Vector, Json, Year, Enum, Null,
    Unsupported,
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
    case TypeIndex::Enum16: return InputLayout::Enum;
    case TypeIndex::Nothing: return InputLayout::Null;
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
    case TiDB::TypeJSON: return InputLayout::Json;
    case TiDB::TypeYear: return InputLayout::Year;
    case TiDB::TypeEnum: return InputLayout::Enum;
    case TiDB::TypeNull: return InputLayout::Null;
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
    const auto type = removeNullable(native);
    switch (const auto expected = bindingLayout(bound); expected)
    {
    case InputLayout::Unsupported: return false;
    case InputLayout::Decimal:
        return type->isDecimal() && bound.decimal == static_cast<int32_t>(getDecimalScale(*type, 0));
    // TiFlash keeps a JSON in a String and a YEAR in a 16-bit integer. Only
    // the plan tells them apart.
    case InputLayout::Json: return type->getTypeId() == TypeIndex::String;
    case InputLayout::Year:
        return type->getTypeId() == TypeIndex::Int16 || type->getTypeId() == TypeIndex::UInt16;
    default: return expected == nativeLayout(native);
    }
}

// TiForth's declared storage of an admitted integer declaration: TINYINT 8,
// SMALLINT 16, MEDIUMINT and INT 32, BIGINT 64 bits, signed per its flag. A
// YEAR and the number of an ENUM are 16 bits, unsigned.
BoundFlashInteger declaredInteger(const BoundFlashType & field)
{
    const bool is_unsigned = field.flags & TiDB::ColumnFlagUnsigned;
    switch (field.tp)
    {
    case TiDB::TypeTiny: return is_unsigned ? BoundFlashUInt8 : BoundFlashInt8;
    case TiDB::TypeShort: return is_unsigned ? BoundFlashUInt16 : BoundFlashInt16;
    case TiDB::TypeInt24: case TiDB::TypeLong: return is_unsigned ? BoundFlashUInt32 : BoundFlashInt32;
    case TiDB::TypeLongLong: return is_unsigned ? BoundFlashUInt64 : BoundFlashInt64;
    case TiDB::TypeYear: return BoundFlashUInt16;
    case TiDB::TypeEnum: return BoundFlashEnum16;
    default: return BoundFlashNotInteger;
    }
}

bool compatibleDeclarations(const BoundFlashType & source, const BoundFlashType & ref)
{
    const auto layout = bindingLayout(source);
    if (layout != bindingLayout(ref))
        return false;
    switch (layout)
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
        auto reference = describe(e.field_type());
        // A native DECIMAL column states its own width and scale. Below a
        // CAST to DOUBLE, Go rewrites them in the reference (`PropagateType`).
        if (const auto native = removeNullable(schema[slot].type);
            native->isDecimal() && bindingLayout(reference) == InputLayout::Decimal)
        {
            reference.width = static_cast<int32_t>(getDecimalPrecision(*native, 0));
            reference.decimal = static_cast<int32_t>(getDecimalScale(*native, 0));
        }
        if (!sameInputLayout(schema[slot].type, reference))
            return false;
        auto & declared = source[slot];
        // 0 names no collation. TiDB states one for every column; the plans of
        // TiFlash's own tests leave it out of the scan.
        if (declared && !declared->collate)
            declared->collate = reference.collate;
        else if (declared && !reference.collate)
            reference.collate = declared->collate;
        if (declared && !compatibleDeclarations(*declared, reference))
            return false;
        if (!declared)
            declared = reference;
    }
    return std::all_of(e.children().begin(), e.children().end(),
        [&](const auto & child) { return captureTypes(child, schema, source); });
}
void readSlots(const tipb::Expr & e, std::set<size_t> & slots)
{
    if (e.tp() == tipb::ColumnRef)
        slots.insert(static_cast<size_t>(decodeDAGInt64(e.val())));
    for (const auto & child : e.children())
        readSlots(child, slots);
}
// Each reference: its slot, the type of the child's column and the MySQL type
// number the plan gives it.
void describeReferences(const tipb::Expr & e, const NamesAndTypes & schema, FmtBuffer & out)
{
    if (e.tp() == tipb::ColumnRef)
    {
        const auto slot = static_cast<size_t>(decodeDAGInt64(e.val()));
        const auto native = slot < schema.size() ? schema[slot].type->getName() : "missing";
        out.fmtAppend(" #{} {} as {}", slot, native, e.field_type().tp());
    }
    for (const auto & child : e.children())
        describeReferences(child, schema, out);
}
// The child slot that a Projection output passes on unchanged. TiForth never
// reads it: the host's own column becomes the output.
std::optional<size_t> carriedSlot(const tipb::Expr & e, const NamesAndTypes & schema)
{
    if (e.tp() != tipb::ColumnRef)
        return {};
    const auto slot = static_cast<size_t>(decodeDAGInt64(e.val()));
    if (slot >= schema.size())
        return {};
    try
    {
        if (getDataTypeByFieldTypeForComputingLayer(e.field_type())->equals(*schema[slot].type))
            return slot;
    }
    catch (const DB::Exception &)
    {
        // plan() declines this output type.
    }
    return {};
}
// Whether one import of a host column serves programs that declare it as `a`
// and as `b`.
bool sameImport(const BoundFlashType & a, const BoundFlashType & b)
{
    return declaredInteger(a) == declaredInteger(b) && compatibleDeclarations(a, b)
        && !((a.flags ^ b.flags) & TiDB::ColumnFlagNotNull);
}
// The header of an operator that passes the child's columns on. A native Window
// describes its columns by type alone, but a native parent runs its functions
// on this header, so every column must exist. A constant column stays constant.
Block passedOn(const Block & child)
{
    return child.cloneWithColumns(child.cloneEmptyColumns());
}
class PhysicalBound final : public PhysicalUnary
{
public:
    // For each output of a Projection or an Expand, the child slot it passes on;
    // nothing for a result of the program or a number.
    using Outputs = std::vector<std::optional<size_t>>;
    // What each level of an Expand puts into its outputs.
    struct Levels
    {
        size_t count;
        // For each output, the levels that make it NULL.
        std::vector<std::vector<bool>> nulls;
        // For each output that no child slot has, its number on each level.
        std::vector<std::vector<UInt64>> numbers;
    };
    // A Projection with `outputs_`, otherwise a Filter.
    PhysicalBound(
        const String & id,
        const String & req,
        const PhysicalPlanNodePtr & child_,
        const NamesAndTypes & schema_,
        Block output,
        PlanPtr plan_,
        ColumnReads reads_,
        std::optional<Outputs> outputs_,
        Observation & observation_)
        : PhysicalUnary(
              id,
              outputs_ ? PlanType::Projection : PlanType::Filter,
              schema_,
              child_->getFineGrainedShuffle(),
              req,
              child_)
        , sample(std::move(output))
        , plan(std::move(plan_))
        , reads(std::move(reads_))
        , outputs(std::move(outputs_))
        , observation(observation_)
    {
        // A TiFlash Block with no columns signals EOF. Keep an internal
        // column for row counts without advertising it as a logical field.
        if (outputs && outputs->empty())
        {
            auto type = std::make_shared<DataTypeUInt8>();
            sample.insert({type->createColumn(), type, "tiforth_" + id + "_row_count"});
        }
        overSource();
        // Each operator evaluates a whole input block. A row's error fails its
        // block before any of its rows reach the parent, as natively and as a
        // TiDB chunk does; the client sees a prefix of the reference rows.
        if (tiflash_plan_may_report(plan.get()))
            guardOversizedInputs();
    }
    // A LIMIT computes nothing.
    PhysicalBound(
        const String & id,
        const String & req,
        const PhysicalPlanNodePtr & child_,
        UInt64 rows,
        Observation & observation_)
        : PhysicalUnary(id, PlanType::Limit, child_->getSchema(), child_->getFineGrainedShuffle(), req, child_)
        , sample(passedOn(child_->getSampleBlock()))
        , limit(rows)
        , observation(observation_)
    {
        overSource();
    }
    // An Expand computes nothing either.
    PhysicalBound(
        const String & id,
        const String & req,
        const PhysicalPlanNodePtr & child_,
        Block output,
        Outputs outputs_,
        Levels levels_,
        Observation & observation_)
        : PhysicalUnary(id, PlanType::Expand, output.getNamesAndTypes(), child_->getFineGrainedShuffle(), req, child_)
        , sample(std::move(output))
        , outputs(std::move(outputs_))
        , levels(std::move(levels_))
        , observation(observation_)
    {
        overSource();
    }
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
        child = predecessor->child;
        folded = std::move(predecessor->folded);
        folded.push_back(predecessor);
        if (!outputs)
        {
            sample = predecessor->sample;
            results = predecessor->results;
        }
        nulled = predecessor->nulled;
        resolve(predecessor->columns);
        // Boundaries between the stages retain the layout and row order of
        // the offered page. Splitting a whole block could reorder errors,
        // except under a LIMIT, where the first failing row's error counts.
        split_oversized_input = hasLimit();
        if (routeReceipt(ctx))
        {
            observation.folded_routes.erase(folded.back()->execId());
            auto & routes = observation.folded_routes[execId()];
            for (const auto & member : folded)
                routes.emplace_back(member->execId(), member->tp().toString());
        }
    }
    const Block & getSampleBlock() const override { return sample; }
    void finalizeImpl(const Names & required) override
    {
        FinalizeHelper::checkSampleBlockContainsParentRequire(sample, required);
        // A host column that nothing above reads stays below, unless it is the
        // last one: a Block of no columns signals EOF.
        const NameSet kept(required.begin(), required.end());
        for (size_t slot = results.size(); slot-- > 0 && results.size() > 1;)
        {
            if (results[slot].kind != ResultColumn::Kind::Host || kept.count(sample.getByPosition(slot).name))
                continue;
            results.erase(results.begin() + slot);
            sample.erase(slot);
        }
        Names names;
        NameSet seen;
        const auto require = [&](const std::vector<ResultColumn> & from) {
            for (const auto & column : from)
                if (column.kind == ResultColumn::Kind::Host && seen.insert(column.host).second)
                    names.push_back(column.host);
        };
        for (const auto * member : members())
            require(member->inputs);
        require(results);
        if (names.empty() && child->getSampleBlock().columns())
            names.push_back(child->getSampleBlock().getByPosition(0).name);
        child->finalize(names);
    }

    // The result that an expression folded onto this fragment reads as the
    // column at `slot` of its schema.
    BoundFlashResult result(size_t slot) const
    {
        const auto & column = columns[slot];
        if (column.kind != ResultColumn::Kind::Computed)
            return {};
        return {members()[column.pipe]->plan.get(), column.index};
    }
    bool feedsAggregation() const { return !hasLimit() && !hasExpand() && !split_oversized_input; }
    std::optional<ExpressionInput> fragmentInput(std::span<const size_t> slots) const
    {
        std::vector<ResultColumn> wanted;
        wanted.reserve(slots.size());
        for (const auto slot : slots)
        {
            if (results[slot].kind == ResultColumn::Kind::RowCount)
                return {};
            wanted.push_back(results[slot]);
        }
        FoldedRoutes routes;
        for (const auto * member : members())
            routes.emplace_back(member->execId(), member->tp().toString());
        auto columns = placeColumns(wanted, {});
        auto pipes = fragmentPipes(*columns);
        return ExpressionInput{child, std::move(columns), std::move(pipes), std::move(routes)};
    }
    bool hasLimit() const
    {
        const auto all = members();
        return std::any_of(all.begin(), all.end(), [](const auto * member) { return member->limit.has_value(); });
    }
    bool hasExpand() const
    {
        const auto all = members();
        return std::any_of(all.begin(), all.end(), [](const auto * member) { return member->levels.has_value(); });
    }

private:
    // The columns of one source that an Expand makes NULL on the same levels.
    // Above it they are a source of their own.
    struct Nulled
    {
        size_t pipe; // of the Expand
        size_t below; // the source in its input
        std::vector<bool> levels;
        bool operator==(const Nulled &) const = default;
    };
    // A column of a page: from 0, the column `index` of the host's page; from
    // pipe + 1, the result `index` of that pipe.
    struct PageColumn
    {
        size_t from, index, source;
        auto operator<=>(const PageColumn &) const = default;
    };
    // The fragment's executors from its source upward.
    std::vector<const PhysicalBound *> members() const
    {
        std::vector<const PhysicalBound *> all;
        all.reserve(folded.size() + 1);
        for (const auto & member : folded)
            all.push_back(member.get());
        all.push_back(this);
        return all;
    }
    static ResultColumn hostColumn(const String & name)
    {
        return {.kind = ResultColumn::Kind::Host, .host = name};
    }
    // Before folding, every column of the child is the host's.
    void overSource()
    {
        std::vector<ResultColumn> below;
        for (const auto & field : child->getSchema())
            below.push_back(hostColumn(field.name));
        if (!outputs)
            for (const auto & column : sample)
                results.push_back(hostColumn(column.name));
        resolve(below);
    }
    // Find this executor's columns among `below`, the columns of its child's schema.
    void resolve(const std::vector<ResultColumn> & below)
    {
        inputs.clear();
        for (const auto slot : reads.slots)
            inputs.push_back(below[slot]);
        if (!outputs)
        {
            columns = below;
            return;
        }
        columns.clear();
        size_t computed = 0;
        for (const auto & carried : *outputs)
            columns.push_back(
                carried ? below[*carried]
                        : ResultColumn{.kind = ResultColumn::Kind::Computed, .pipe = folded.size(), .index = computed++});
        if (levels)
            for (size_t i = 0; i < columns.size(); ++i)
                columns[i].source = sourceAbove(columns[i].source, levels->nulls[i]);
        // The schema can repeat a name, `sample` has each once.
        results.clear();
        for (size_t i = 0; i < columns.size(); ++i)
            if (sample.getPositionByName(schema[i].name) == results.size())
                results.push_back(columns[i]);
        if (results.empty())
            results.push_back({.kind = ResultColumn::Kind::RowCount});
    }
    // The source of the columns of `source` above this Expand, which makes them
    // NULL on `on`.
    size_t sourceAbove(size_t source, const std::vector<bool> & on)
    {
        if (std::find(on.begin(), on.end(), true) == on.end())
            return source;
        const Nulled entry{folded.size(), source, on};
        const auto known = std::find(nulled.begin(), nulled.end(), entry);
        const size_t position = known - nulled.begin();
        if (known == nulled.end())
            nulled.push_back(entry);
        return position + 1;
    }
    // The source in the input of `pipe` of the columns of `source` in its page.
    size_t sourceBelow(size_t source, size_t pipe) const
    { return source && nulled[source - 1].pipe == pipe ? nulled[source - 1].below : source; }
    // Whether `level` of the Expand `pipe` makes the columns of `source` NULL.
    bool nullOn(size_t source, size_t pipe, size_t level) const
    {
        while (source && nulled[source - 1].pipe > pipe)
            source = nulled[source - 1].below;
        return source && nulled[source - 1].pipe == pipe && nulled[source - 1].levels[level];
    }
    // Take the host columns that the expressions, or `wanted`, read. Between
    // the pipes a Projection or an Expand keeps only what a later pipe or
    // `wanted` reads. The columns that stay with the host are of `sources`.
    FragmentColumnsPtr placeColumns(const std::vector<ResultColumn> & wanted, std::vector<size_t> sources) const
    {
        const auto pipes = members();
        auto placed = std::make_shared<FragmentColumns>();
        placed->sources = std::move(sources);
        const auto & host = child->getSampleBlock();
        std::vector<std::optional<BoundFlashType>> declared;
        const auto place = [&](const ResultColumn & column, std::optional<BoundFlashType> type) -> PageColumn {
            if (column.kind == ResultColumn::Kind::Computed)
                return {column.pipe + 1, column.index, column.source};
            // The host's own column is NOT NULL though an Expand made it Nullable.
            if (type && column.source && !host.getByName(column.host).type->isNullable())
                type->flags |= TiDB::ColumnFlagNotNull;
            auto & names = placed->input_names;
            for (size_t i = 0; i < names.size(); ++i)
                if (names[i] == column.host && declared[i] && (!type || sameImport(*declared[i], *type)))
                    return {0, i, column.source};
            names.push_back(column.host);
            declared.push_back(type);
            return {0, names.size() - 1, column.source};
        };
        std::vector<std::vector<PageColumn>> read(pipes.size());
        for (size_t pipe = 0; pipe < pipes.size(); ++pipe)
            for (size_t i = 0; i < pipes[pipe]->inputs.size(); ++i)
                read[pipe].push_back(place(pipes[pipe]->inputs[i], pipes[pipe]->reads.fields[i]));
        std::vector<PageColumn> exported;
        for (const auto & column : wanted)
            exported.push_back(place(column, {}));

        const auto below = [this](PageColumn column, size_t pipe) {
            column.source = sourceBelow(column.source, pipe);
            return column;
        };
        std::set<PageColumn> live(exported.begin(), exported.end());
        std::vector<std::set<PageColumn>> live_after(pipes.size());
        for (size_t pipe = pipes.size(); pipe-- > 0;)
        {
            live_after[pipe] = std::move(live);
            live = std::set<PageColumn>(read[pipe].begin(), read[pipe].end());
            for (const auto & column : live_after[pipe])
                if (column.from != pipe + 1)
                    live.insert(below(column, pipe));
        }
        std::vector<PageColumn> page;
        for (size_t i = 0; i < placed->input_names.size(); ++i)
            page.push_back({0, i, 0});
        const auto position = [&page](const PageColumn & column) {
            const auto found = std::find(page.begin(), page.end(), column);
            RUNTIME_CHECK(found != page.end());
            return static_cast<size_t>(found - page.begin());
        };
        for (size_t pipe = 0; pipe < pipes.size(); ++pipe)
        {
            auto & slots = placed->pipes.emplace_back();
            for (const auto & column : read[pipe])
                slots.reads.push_back(position(column));
            if (const auto & expand = pipes[pipe]->levels)
            {
                std::vector<PageColumn> next(live_after[pipe].begin(), live_after[pipe].end());
                for (size_t level = 0; level < expand->count; ++level)
                {
                    for (const auto & column : next)
                        if (column.from == pipe + 1)
                            slots.levels.push_back(
                                {BoundFlashLevelColumn::NUMBER, expand->numbers[column.index][level]});
                        else
                            slots.levels.push_back(
                                {nullOn(column.source, pipe, level) ? BoundFlashLevelColumn::NULL_VALUE
                                                                    : BoundFlashLevelColumn::INPUT,
                                 position(below(column, pipe))});
                    for (const auto source : placed->sources)
                        slots.absent.push_back(nullOn(source, pipe, level));
                }
                page = std::move(next);
                continue;
            }
            const auto & projected = pipes[pipe]->outputs;
            if (!projected)
                continue;
            std::vector<PageColumn> next;
            for (size_t i = 0; i < page.size(); ++i)
                if (live_after[pipe].count(page[i]))
                {
                    slots.carried.push_back(i);
                    next.push_back(page[i]);
                }
            const size_t computed = std::count(projected->begin(), projected->end(), std::nullopt);
            for (size_t i = 0; i < computed; ++i)
                next.push_back({pipe + 1, i, 0});
            page = std::move(next);
        }
        for (const auto & column : exported)
            placed->exports.push_back(position(column));
        return placed;
    }
    std::vector<BoundFlashFragmentPipe> fragmentPipes(const FragmentColumns & placed) const
    {
        std::vector<BoundFlashFragmentPipe> pipes;
        for (const auto * member : members())
        {
            const auto & slots = placed.pipes[pipes.size()];
            BoundFlashLevels expand{};
            if (const size_t count = member->levels ? member->levels->count : 0)
                expand
                    = {count,
                       slots.levels.data(),
                       slots.levels.size() / count,
                       slots.absent.data(),
                       placed.sources.size()};
            pipes.push_back({
                member->plan.get(),
                member->warning_budget ? &*member->warning_budget : nullptr,
                slots.reads.data(),
                slots.reads.size(),
                slots.carried.data(),
                slots.carried.size(),
                member->limit ? &*member->limit : nullptr,
                expand,
            });
        }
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
        std::vector<ResultColumn> computed;
        std::set<size_t> sources;
        for (const auto & column : results)
            if (column.kind == ResultColumn::Kind::Computed)
                computed.push_back(column);
            else if (column.kind == ResultColumn::Kind::Host)
                sources.insert(column.source);
        const auto placed = placeColumns(computed, std::vector(sources.begin(), sources.end()));
        const auto pipes = fragmentPipes(*placed);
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
            placed,
            sample,
            results,
            split_oversized_input,
            observation);
    }
    Block sample;
    std::vector<ResultColumn> results; // of `sample`
    std::vector<ResultColumn> columns; // of the schema
    std::vector<ResultColumn> inputs; // of `reads`
    PlanPtr plan;
    ColumnReads reads;
    std::optional<Outputs> outputs;
    std::optional<UInt64> limit;
    std::optional<Levels> levels;
    std::vector<Nulled> nulled; // the source n is nulled[n - 1]
    std::vector<std::shared_ptr<PhysicalBound>> folded;
    bool split_oversized_input = false;
    std::optional<BoundFlashWarningBudget> warning_budget;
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
    const auto operation = fmt::format("{} {}", filter ? "Filter" : "Projection", id);
    const auto & dag = ctx.getDAGContext()->dag_request;
    const auto & child_schema = child->getSchema();
    std::vector<std::optional<BoundFlashType>> source(child_schema.size());
    // The scan is the authoritative declaration for all its slots.
    dag.traverse([&](const tipb::Executor & op) {
        if (op.executor_id() == child->execId() && op.has_tbl_scan())
        {
            if (size_t(op.tbl_scan().columns_size()) != source.size())
                rejectPlan(
                    operation,
                    fmt::format("the scan declares {} columns of {}", op.tbl_scan().columns_size(), source.size()));
            for (size_t i = 0; i < source.size(); ++i)
            {
                const auto & f = op.tbl_scan().columns(i);
                source[i] = BoundFlashType{f.tp(), f.flag(), f.columnlen(), f.decimal(), f.collation(), f.array()};
            }
        }
        return true;
    });
    // The roots TiForth evaluates.
    const Expressions * computed = &roots;
    Expressions projected;
    std::optional<PhysicalBound::Outputs> outputs;
    if (!filter)
    {
        computed = &projected;
        outputs.emplace();
        for (const auto & e : roots)
            if (!outputs->emplace_back(carriedSlot(e, child_schema)))
                *projected.Add() = e;
    }
    auto reads = requireReads(operation, child_schema, std::move(source), *computed);
    audit->recordStage(id, {.submissions = 1});
    ++audit->submissions;
    audit->plans.push_back(wire);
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
            rejectPlan(operation, e.message());
        }
    }
    std::vector<BoundFlashResult> below(reads.slots.size());
#ifdef TIFORTH_SERVER_ADAPTER
    if (const auto * fragment = dynamic_cast<const PhysicalBound *>(child.get()))
        std::transform(reads.slots.begin(), reads.slots.end(), below.begin(), [&](size_t slot) {
            return fragment->result(slot);
        });
#endif
    auto program = bindProgram(ctx, operation, reads, below, *computed, filter, *audit);
    if (const auto * why = std::get_if<ProgramDecline>(&program))
    {
        audit->recordStage(
            id,
            {.catalog_decline = why->reason, .decline_source = why->source, .native_reason = why->inventory});
        return {};
    }
    Block result;
    NamesAndTypes schema;
    if (filter)
    {
        result = passedOn(child->getSampleBlock());
        schema = child_schema;
    }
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
            // TiFlash gives a DECIMAL literal the type of its value and names it
            // after that one. A column of TiForth has the declared type, so its
            // name must tell two declarations of one value apart.
            if (result.has(name) && !type->equals(*result.getByName(name).type))
                name += "_" + type->getName();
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
            // As in PhysicalProjection, the schema can repeat a name and the Block
            // has each once. A native parent relies on that.
            schema.emplace_back(name, type);
            if (!result.has(name))
                result.insert({std::move(column), type, name});
        }
    }
    auto physical = std::make_shared<PhysicalBound>(
        id,
        req,
        child,
        schema,
        std::move(result),
        std::get<PlanPtr>(std::move(program)),
        std::move(reads),
        std::move(outputs),
        *audit);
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
    // A YEAR has the same words in either type TiFlash gives it.
    const bool year = declared.tp == TiDB::TypeYear;
    return year || carrier == expected ? IntegerHandoff::Borrowed : IntegerHandoff::Converted;
}
std::optional<BoundFlashType> nativeDeclaration(const DataTypePtr & type, int32_t collation)
{
    constexpr int32_t binary = 63;
    const auto inner = removeNullable(type);
    const int32_t flags = (type->isNullable() ? 0 : TiDB::ColumnFlagNotNull)
        | (inner->isUnsignedInteger() ? TiDB::ColumnFlagUnsigned : 0);
    const auto declared = [&](int32_t tp, int32_t width = -1, int32_t decimal = -1) {
        return BoundFlashType{tp, flags, width, decimal, binary, 0};
    };
    switch (inner->getTypeId())
    {
    case TypeIndex::Int8: case TypeIndex::UInt8: return declared(TiDB::TypeTiny);
    case TypeIndex::Int16: case TypeIndex::UInt16: return declared(TiDB::TypeShort);
    case TypeIndex::Int32: case TypeIndex::UInt32: return declared(TiDB::TypeLong);
    case TypeIndex::Int64: case TypeIndex::UInt64: return declared(TiDB::TypeLongLong);
    case TypeIndex::Float32: return declared(TiDB::TypeFloat);
    case TypeIndex::Float64: return declared(TiDB::TypeDouble);
    case TypeIndex::Decimal32: case TypeIndex::Decimal64: case TypeIndex::Decimal128: case TypeIndex::Decimal256:
        return declared(
            TiDB::TypeNewDecimal,
            static_cast<int32_t>(getDecimalPrecision(*inner, 0)),
            static_cast<int32_t>(getDecimalScale(*inner, 0)));
    case TypeIndex::String: return BoundFlashType{TiDB::TypeVarString, flags, -1, 0, collation, 0};
    case TypeIndex::MyDate: return declared(TiDB::TypeDate);
    case TypeIndex::MyDateTime:
        return declared(TiDB::TypeDatetime, -1, typeid_cast<const DataTypeMyDateTime &>(*inner).getFraction());
    case TypeIndex::MyTime:
        return declared(
            TiDB::TypeTime,
            -1,
            static_cast<int32_t>(typeid_cast<const DataTypeMyDuration &>(*inner).getFsp()));
    case TypeIndex::Array:
        if (typeid_cast<const DataTypeArray &>(*inner).getNestedType()->getTypeId() != TypeIndex::Float32)
            return {};
        return declared(TiDB::TypeTiDBVectorFloat32);
    case TypeIndex::Nothing: return declared(TiDB::TypeNull);
    default: return {};
    }
}
std::optional<std::vector<BoundFlashType>> resolveInputFields(
    const NamesAndTypes & schema,
    std::vector<std::optional<BoundFlashType>> source,
    const Expressions & roots,
    std::span<const size_t> slots)
{
    if (schema.size() != source.size())
        return {};
    for (const auto & expression : roots)
        if (!captureTypes(expression, schema, source))
            return {};
    std::vector<BoundFlashType> fields;
    fields.reserve(slots.size());
    for (const auto slot : slots)
    {
        const auto & field = schema[slot];
        const auto stated = source[slot] ? source[slot] : nativeDeclaration(field.type, 63);
        if (!stated)
            return {};
        auto declared = *stated;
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
std::optional<ColumnReads> resolveReads(
    const NamesAndTypes & schema,
    std::vector<std::optional<BoundFlashType>> declared,
    const Expressions & roots)
{
    std::set<size_t> slots;
    for (const auto & root : roots)
        readSlots(root, slots);
    ColumnReads reads{{slots.begin(), slots.end()}, {}};
    auto fields = resolveInputFields(schema, std::move(declared), roots, reads.slots);
    if (!fields)
        return {};
    reads.fields = std::move(*fields);
    return reads;
}
void rejectPlan(const String & operation, const String & problem)
{
    throw TiFlashException(Errors::Coprocessor::BadRequest, "TiForth cannot run {}: {}", operation, problem);
}
ColumnReads requireReads(
    const String & operation,
    const NamesAndTypes & schema,
    std::vector<std::optional<BoundFlashType>> declared,
    const Expressions & roots)
{
    auto reads = resolveReads(schema, std::move(declared), roots);
    if (!reads)
    {
        FmtBuffer references;
        for (const auto & e : roots)
            describeReferences(e, schema, references);
        rejectPlan(operation, "column types:" + references.toString());
    }
    return std::move(*reads);
}
std::variant<PlanPtr, ProgramDecline> bindProgram(
    const Context & ctx,
    const String & operation,
    const ColumnReads & reads,
    std::span<const BoundFlashResult> below,
    const Expressions & roots,
    bool filter,
    Observation & audit)
{
    Encoding encoded(ctx.getTimezoneInfo(), reads);
    std::vector<size_t> programs;
    try
    {
        for (const auto & e : roots)
        {
            const auto index = encoded.add(e);
            if (!index)
                rejectPlan(operation, fmt::format("{} {}", encoded.unknown->source, encoded.unknown->raw));
            programs.push_back(*index);
        }
    }
    catch (const TiFlashException &)
    {
        throw;
    }
    catch (const std::logic_error & e)
    {
        rejectPlan(operation, e.what());
    }
    catch (const DB::Exception & e)
    {
        rejectPlan(operation, e.message());
    }
    Failure failure;
    auto handle = tiflash_bind_plan(
        reads.fields.data(),
        below.data(),
        reads.fields.size(),
        encoded.exprs.data(),
        encoded.exprs.size(),
        programs.data(),
        programs.size(),
        filter,
        dagSettings(*ctx.getDAGContext()),
        failure.receiver());
    if (!handle)
    {
        // TiForth's catalog lacks a function, so the operator runs natively.
        // Any other failure fails the statement.
        if (failure.origin == "unknown_scalar")
            return ProgramDecline{failure.origin, failure.message, "S21"};
        if (failure.origin == "tiforth_catalog_decline")
            return ProgramDecline{failure.origin, failure.message, "F11"};
        audit.recordFailure(failure);
        failure.check(false);
    }
    if (auto * probe = receipt_probe.load())
        ++probe->expression_binds;
    return PlanPtr(handle, tiflash_drop_plan);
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
// instead of boundary_; materialize_ns is the bridge gathering the results of
// the kept rows and the host filtering its own columns, TiForth's execution
// like the native Filter's. tiforth_exec_ns is the operator's time less its boundaries
// and includes both.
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
        if (fragment)
            fragment
                ->addLane(imported_pages, exported_pages, imported_pages ? in_span : 0, exported_pages ? out_span : 0);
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
        set(in + "ns", in_span);
        set(in + "bridge_ns", exchange.import_ns);
        set(in + "rows", in_rows);
        set(in + "blocks", in_blocks);
        set(in + "borrowed_bytes", exchange.borrowed_bytes);
        set(in + "converted_bytes", in_staged + exchange.converted_bytes);
        set(out + "ns", out_span);
        set(out + "bridge_ns", exchange.output_ns);
        set(out + "rows", out_rows);
        set(out + "bytes", out_bytes);
        set("materialize_ns", exchange.materialize_ns);
        set(round_trip_in && round_trip_out ? "round_trip_peak_overlap_bytes" : "boundary_peak_overlap_bytes",
            tiflash_boundary_peak(live.get()));
        set("tiforth_exec_ns", minus(total, (round_trip_in ? 0 : in_span) + (round_trip_out ? 0 : out_span)));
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

bool feedsAggregation(const PhysicalPlanNodePtr & child)
{
    const auto * bound = dynamic_cast<const PhysicalBound *>(child.get());
    return bound && bound->feedsAggregation();
}

std::optional<ExpressionInput> expressionInput(const PhysicalPlanNodePtr & child, std::span<const size_t> slots)
{ return dynamic_cast<const PhysicalBound &>(*child).fragmentInput(slots); }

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
namespace
{
// The audit of a query whose executors TiForth runs, or null.
Observation * activeAudit(const Context & ctx)
{
    if (!registered(ctx))
        return nullptr;
    std::lock_guard lock(registration_mutex);
    const auto it = registrations.find(&ctx);
    return it == registrations.end() || !it->second.enabled ? nullptr : it->second.audit;
}
} // namespace
PhysicalPlanNodePtr planLimit(
    const Context & ctx,
    const String & id,
    const String & req,
    const tipb::Limit & p,
    const PhysicalPlanNodePtr & child)
{
    auto * audit = activeAudit(ctx);
    if (!audit)
        return nullptr;
    auto physical = std::make_shared<PhysicalBound>(id, req, child, p.limit(), *audit);
#ifdef TIFORTH_SERVER_ADAPTER
    physical->foldPredecessors(ctx);
#endif
    return physical;
}
namespace
{
// A level as a request states it. The child's column behind a NULL follows from
// the other levels.
using LevelColumns = std::vector<BoundFlashLevelColumn>;

template <typename... Args>
[[noreturn]] void refuseExpand(const String & id, const std::string & format, Args &&... args)
{ throw TiFlashException(Errors::Planner::BadRequest, "Expand {}: " + format, id, std::forward<Args>(args)...); }

// The slot that `e`, the column `column` of a level, reads of a child with
// `width` columns.
size_t levelSlot(const String & id, size_t level, size_t column, const tipb::Expr & e, size_t width)
{
    const auto slot = decodeDAGInt64(e.val());
    if (slot < 0 || static_cast<size_t>(slot) >= width)
        refuseExpand(id, "level {}, column {}: reads column {} of {}", level, column, slot, width);
    return static_cast<size_t>(slot);
}

PhysicalPlanNodePtr planLevels(
    [[maybe_unused]] const Context & ctx,
    const String & id,
    const String & req,
    const std::vector<LevelColumns> & levels,
    const Names & generated_names,
    const PhysicalPlanNodePtr & child,
    Observation & audit)
{
    if (levels.empty() || levels.front().empty())
        refuseExpand(id, "has no {}", levels.empty() ? "level" : "column");
    const auto & schema = child->getSchema();
    const size_t width = levels.front().size();
    for (size_t level = 1; level < levels.size(); ++level)
        if (levels[level].size() != width)
            refuseExpand(id, "level {}: {} columns, not {}", level, levels[level].size(), width);
    if (width > schema.size() + generated_names.size())
        refuseExpand(id, "column {}: has no name", schema.size() + generated_names.size());

    const Block header = passedOn(child->getSampleBlock());
    Block result;
    PhysicalBound::Outputs outputs;
    PhysicalBound::Levels bound{.count = levels.size(), .nulls = {}, .numbers = {}};
    UniqueNameGenerator names;
    for (size_t column = 0; column < width; ++column)
    {
        const BoundFlashLevelColumn * known = nullptr;
        auto & nulls = bound.nulls.emplace_back();
        std::vector<UInt64> numbers;
        for (size_t level = 0; level < levels.size(); ++level)
        {
            const auto & stated = levels[level][column];
            nulls.push_back(stated.kind == BoundFlashLevelColumn::NULL_VALUE);
            if (nulls.back())
                continue;
            if (!known)
                known = &stated;
            if (stated.kind != known->kind)
                refuseExpand(id, "level {}, column {}: a number on some levels and a column on others", level, column);
            if (stated.kind == BoundFlashLevelColumn::NUMBER)
                numbers.push_back(stated.value);
            else if (stated.value != known->value)
                refuseExpand(
                    id,
                    "level {}, column {}: is column {}, on another level column {}",
                    level,
                    column,
                    stated.value,
                    known->value);
        }
        if (!known)
            refuseExpand(id, "column {}: is NULL on every level", column);
        const auto name = names.toUniqueName(
            column < schema.size() ? schema[column].name : generated_names[column - schema.size()]);
        const bool nullable = std::find(nulls.begin(), nulls.end(), true) != nulls.end();
        if (known->kind == BoundFlashLevelColumn::NUMBER)
        {
            if (nullable)
                refuseExpand(id, "column {}: a number on some levels and NULL on others", column);
            bound.numbers.push_back(std::move(numbers));
            outputs.emplace_back();
            result.insert({std::make_shared<DataTypeUInt64>(), name});
            continue;
        }
        outputs.emplace_back(known->value);
        auto field = header.getByName(schema[known->value].name);
        field.name = name;
        if (nullable)
            field = {makeNullable(field.type), name};
        result.insert(std::move(field));
    }
    auto physical = std::make_shared<PhysicalBound>(
        id,
        req,
        child,
        std::move(result),
        std::move(outputs),
        std::move(bound),
        audit);
#ifdef TIFORTH_SERVER_ADAPTER
    physical->foldPredecessors(ctx);
#endif
    return physical;
}
} // namespace
PhysicalPlanNodePtr planExpand(
    const Context & ctx,
    const String & id,
    const String & req,
    const tipb::Expand & p,
    const PhysicalPlanNodePtr & child)
{
    auto * audit = activeAudit(ctx);
    if (!audit)
        return nullptr;
    // A level keeps the columns of its grouping set and those of no set. A
    // number, counted from 1, names it.
    const size_t width = child->getSchema().size();
    std::vector<bool> grouped(width);
    std::vector<std::vector<bool>> sets;
    for (const auto & set : p.grouping_sets())
    {
        const size_t level = sets.size();
        auto & kept = sets.emplace_back(width);
        size_t column = 0;
        for (const auto & exprs : set.grouping_exprs())
            for (const auto & e : exprs.grouping_expr())
            {
                if (e.tp() != tipb::ColumnRef)
                    refuseExpand(id, "level {}, grouping column {}: is not a column", level, column);
                const auto slot = levelSlot(id, level, column++, e, width);
                kept[slot] = grouped[slot] = true;
            }
    }
    std::vector<LevelColumns> levels;
    for (const auto & kept : sets)
    {
        auto & columns = levels.emplace_back();
        for (size_t slot = 0; slot < width; ++slot)
            columns.push_back(
                {grouped[slot] && !kept[slot] ? BoundFlashLevelColumn::NULL_VALUE : BoundFlashLevelColumn::INPUT,
                 slot});
        columns.push_back({BoundFlashLevelColumn::NUMBER, levels.size()});
    }
    return planLevels(ctx, id, req, levels, {Expand::grouping_identifier_column_name}, child, *audit);
}
PhysicalPlanNodePtr planExpand(
    const Context & ctx,
    const String & id,
    const String & req,
    const tipb::Expand2 & p,
    const PhysicalPlanNodePtr & child)
{
    auto * audit = activeAudit(ctx);
    if (!audit)
        return nullptr;
    const size_t width = child->getSchema().size();
    std::vector<LevelColumns> levels;
    for (const auto & projections : p.proj_exprs())
    {
        const size_t level = levels.size();
        auto & columns = levels.emplace_back();
        for (const auto & e : projections.exprs())
        {
            const size_t column = columns.size();
            // An expression of an unknown type reads as a NULL.
            if (e.tp() == tipb::ColumnRef)
                columns.push_back({BoundFlashLevelColumn::INPUT, levelSlot(id, level, column, e, width)});
            else if (e.tp() == tipb::Uint64)
                columns.push_back({BoundFlashLevelColumn::NUMBER, decodeDAGUInt64(e.val())});
            else if (e.tp() == tipb::Null && !unknownExprId(e))
                columns.push_back({BoundFlashLevelColumn::NULL_VALUE, 0});
            else
                refuseExpand(
                    id,
                    "level {}, column {}: is neither a column, NULL nor an unsigned number",
                    level,
                    column);
        }
    }
    const Names names(p.generated_output_names().begin(), p.generated_output_names().end());
    return planLevels(ctx, id, req, levels, names, child, *audit);
}
} // namespace DB::TiForthBound
