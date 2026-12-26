#include "BoundPlan.h"
#include "DagSettings.h"
#include "NativeBlock.h"
#include "RouteLog.h"

#include <Common/Exception.h>
#include <Common/Stopwatch.h>
#include <Common/TiFlashException.h>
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
#include <Operators/SharedQueue.h>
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
#include <numeric>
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

// The registration of a query that runs on TiForth.
std::optional<RegistrationInfo> enabledQuery(const Context & ctx)
{
    std::lock_guard lock(registration_mutex);
    const auto it = registrations.find(&ctx);
    if (it == registrations.end() || !it->second.enabled)
        return {};
    return it->second;
}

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
    // The child slots the expressions read, ascending, and their declarations.
    // The program sees these columns alone, in this order.
    std::vector<size_t> slots;
    std::vector<BoundFlashType> fields;
    std::vector<BoundFlashExpr> exprs;
    std::vector<size_t> roots; // of `exprs`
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
            const auto slot = std::lower_bound(slots.begin(), slots.end(), referenced);
            if (slot == slots.end() || *slot != referenced)
                throw std::logic_error("bound column index is outside the TiFlash child schema");
            item.number = slot - slots.begin();
            // A reference without its own declaration reads the child slot's.
            if (!e.has_field_type())
                item.field = {fields[item.number], "", 0};
            break;
        }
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
void readSlots(const tipb::Expr & e, std::set<size_t> & slots)
{
    if (e.tp() == tipb::ColumnRef)
        slots.insert(static_cast<size_t>(decodeDAGInt64(e.val())));
    for (const auto & child : e.children())
        readSlots(child, slots);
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
    return bindingLayout(a) == bindingLayout(b) && declaredInteger(a) == declaredInteger(b)
        && compatibleDeclarations(a, b) && !((a.flags ^ b.flags) & TiDB::ColumnFlagNotNull);
}
// The header of an operator that passes the child's columns on. A native Window
// describes its columns by type alone, but a native parent runs its functions
// on this header, so every column must exist. A constant column stays constant.
Block passedOn(const Block & child)
{
    return child.cloneWithColumns(child.cloneEmptyColumns());
}
// A lane above the queue that spreads the rows of a fragment over the lanes. It
// opens for the fragment's executors.
class RestoredLane final
    : public SharedQueueSourceOp
    , public Metered
{
public:
    using SharedQueueSourceOp::SharedQueueSourceOp;
    void operatePrefixImpl() override { recordOpen(log); }
};
class PhysicalBound final : public PhysicalUnary
{
public:
    // The child slots a program reads, and how it declares them.
    struct Reads
    {
        std::vector<size_t> slots;
        std::vector<BoundFlashType> fields;
    };
    // For each output of a Projection, the child slot it passes on; nothing for
    // a result of the program.
    using Outputs = std::vector<std::optional<size_t>>;
    // How a TopN or a Sort orders the child's rows. Its keys are its `reads`.
    struct Ordering
    {
        std::vector<bool> descending; // of each key
        std::optional<UInt64> limit; // of a TopN
        bool per_lane; // each lane orders its own rows
        size_t page_rows;
        std::shared_ptr<BoundFlashOrder> bound;
    };
    // A Projection with `outputs_`, otherwise a Filter.
    PhysicalBound(
        const String & id,
        const String & req,
        const PhysicalPlanNodePtr & child_,
        Block output,
        PlanPtr plan_,
        Reads reads_,
        std::optional<Outputs> outputs_,
        Observation & observation_)
        : PhysicalUnary(
              id,
              outputs_ ? PlanType::Projection : PlanType::Filter,
              outputs_ ? output.getNamesAndTypes() : child_->getSchema(),
              child_->getFineGrainedShuffle(),
              req,
              child_)
        , sample(std::move(output))
        , plan(std::move(plan_))
        , reads(std::move(reads_))
        , outputs(std::move(outputs_))
        , observation(observation_)
    {
        keepRowCount();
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
    // A TopN or a Sort hands on the first columns of its child, `output`.
    PhysicalBound(
        const String & id,
        const PlanType & operation,
        const FineGrainedShuffle & shuffle,
        const String & req,
        const PhysicalPlanNodePtr & child_,
        Block output,
        Reads keys,
        Ordering ordering_,
        Observation & observation_)
        : PhysicalUnary(id, operation, output.getNamesAndTypes(), shuffle, req, child_)
        , sample(std::move(output))
        , reads(std::move(keys))
        , outputs(Outputs(sample.columns()))
        , ordering(std::move(ordering_))
        , split_oversized_input(true)
        , observation(observation_)
    {
        std::iota(outputs->begin(), outputs->end(), size_t(0));
        keepRowCount();
        overSource();
    }
    // This Projection computes keys of the order above it, whose executor it
    // belongs to.
    void computeKeys() { computes_keys = true; }
    // Bind the order, once the members below it are known.
    bool bindOrder(Failure & failure)
    {
        const auto below = members();
        std::vector<BoundFlashOrderKey> keys;
        for (size_t i = 0; i < inputs.size(); ++i)
        {
            const bool computed = inputs[i].kind == ResultColumn::Kind::Computed;
            keys.push_back({
                reads.fields[i],
                computed ? below[inputs[i].pipe]->plan.get() : nullptr,
                inputs[i].index,
                ordering->descending[i],
            });
        }
        auto * bound = tiflash_bind_order(
            keys.data(),
            keys.size(),
            ordering->limit ? &*ordering->limit : nullptr,
            ordering->per_lane,
            ordering->page_rows,
            failure.receiver());
        if (bound)
            ordering->bound.reset(bound, tiflash_drop_order);
        return bound;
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
    // Take the fragment below into this one. The child stays as it is, for a
    // native operator in place of this one.
    void foldPredecessors()
    {
#ifdef TIFORTH_SERVER_ADAPTER
        auto predecessor = std::dynamic_pointer_cast<PhysicalBound>(child);
        if (!predecessor)
            return;
        child = predecessor->child;
        folded = predecessor->folded;
        folded.push_back(predecessor);
        if (!outputs)
        {
            sample = predecessor->sample;
            results = predecessor->results;
        }
        resolve(predecessor->columns);
        // Boundaries between the stages retain the layout and row order of
        // the offered page. Splitting a whole block could reorder errors,
        // except under a LIMIT, where the first failing row's error counts. An
        // order takes its rows in anyway.
        split_oversized_input = joinsLanes();
#endif
    }
    // The executors that report as part of this one.
    void recordFolded(const Context & ctx) const
    {
        if (!routeReceipt(ctx))
            return;
        FoldedRoutes routes;
        for (const auto & member : folded)
            if (!member->computes_keys)
                routes.emplace_back(member->execId(), member->tp().toString());
        if (routes.empty())
            return;
        observation.folded_routes.erase(routes.back().first);
        observation.folded_routes[execId()] = std::move(routes);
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

    bool feedsAggregation() const { return !joinsLanes() && !split_oversized_input; }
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
        auto columns = placeColumns(wanted);
        auto pipes = fragmentPipes(*columns);
        return ExpressionInput{child, std::move(columns), std::move(pipes), std::move(routes)};
    }
    // Whether the rows of a lane depend on the other lanes: a LIMIT counts them
    // as they come, and an order hands them on together.
    bool joinsLanes() const
    {
        const auto all = members();
        return std::any_of(all.begin(), all.end(), [](const auto * member) {
            return member->limit || member->ordering;
        });
    }

private:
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
    // A TiFlash Block with no columns signals EOF. Keep an internal column for
    // row counts without advertising it as a logical field.
    void keepRowCount()
    {
        if (!outputs || !outputs->empty())
            return;
        auto type = std::make_shared<DataTypeUInt8>();
        sample.insert({type->createColumn(), type, "tiforth_" + execId() + "_row_count"});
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
        results = columns;
        if (results.empty())
            results.push_back({.kind = ResultColumn::Kind::RowCount});
    }
    // Take the host columns that the expressions, or `wanted`, read. Between
    // the pipes a Projection keeps only what a later pipe or `wanted` reads.
    FragmentColumnsPtr placeColumns(const std::vector<ResultColumn> & wanted) const
    {
        // {0, position in the host's page} or {pipe + 1, result of the pipe}.
        using PageColumn = std::pair<size_t, size_t>;
        const auto pipes = members();
        auto placed = std::make_shared<FragmentColumns>();
        std::vector<const BoundFlashType *> declared;
        const auto place = [&](const ResultColumn & column, const BoundFlashType * type) -> PageColumn {
            if (column.kind == ResultColumn::Kind::Computed)
                return {column.pipe + 1, column.index};
            auto & names = placed->input_names;
            for (size_t i = 0; i < names.size(); ++i)
                if (names[i] == column.host && declared[i] && (!type || sameImport(*declared[i], *type)))
                    return {0, i};
            names.push_back(column.host);
            declared.push_back(type);
            return {0, names.size() - 1};
        };
        std::vector<std::vector<PageColumn>> read(pipes.size());
        for (size_t pipe = 0; pipe < pipes.size(); ++pipe)
            for (size_t i = 0; i < pipes[pipe]->inputs.size(); ++i)
                read[pipe].push_back(place(pipes[pipe]->inputs[i], &pipes[pipe]->reads.fields[i]));
        std::vector<PageColumn> exported;
        for (const auto & column : wanted)
            exported.push_back(place(column, nullptr));

        std::set<PageColumn> live(exported.begin(), exported.end());
        std::vector<std::set<PageColumn>> live_after(pipes.size());
        for (size_t pipe = pipes.size(); pipe-- > 0;)
        {
            live_after[pipe] = live;
            live.insert(read[pipe].begin(), read[pipe].end());
        }
        std::vector<PageColumn> page;
        for (size_t i = 0; i < placed->input_names.size(); ++i)
            page.emplace_back(0, i);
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
                next.emplace_back(pipe + 1, i);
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
            pipes.push_back({
                member->plan.get(),
                member->warning_budget ? &*member->warning_budget : nullptr,
                slots.reads.data(),
                slots.reads.size(),
                slots.carried.data(),
                slots.carried.size(),
                member->limit ? &*member->limit : nullptr,
                member->ordering ? member->ordering->bound.get() : nullptr,
            });
        }
        return pipes;
    }
    void guardOversizedInputs()
    {
        // A warning-only parent used to make every bound filter yield rows.
        // Keep the offset check on those filters when their inputs are batched.
        split_oversized_input = joinsLanes() || tp() == PlanType::Filter;
        if (auto * input = dynamic_cast<PhysicalBound *>(child.get()))
            input->guardOversizedInputs();
    }
    void buildPipelineExecGroupImpl(
        PipelineExecutorContext & exec,
        PipelineExecGroupBuilder & group,
        Context & ctx,
        size_t concurrency) override
    {
        std::vector<ResultColumn> computed;
        std::copy_if(results.begin(), results.end(), std::back_inserter(computed), [](const auto & column) {
            return column.kind == ResultColumn::Kind::Computed;
        });
        const auto placed = placeColumns(computed);
        const auto pipes = fragmentPipes(*placed);
        Names folded_ids;
        folded_ids.reserve(folded.size());
        for (const auto & member : folded)
            folded_ids.push_back(member->computes_keys ? String{} : member->execId());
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
        if (is_restore_concurrency && concurrency > 1 && !group.empty() && endsOnOneLane(group.concurrency()))
            restoreLanes(exec, group, concurrency, ctx.getSettingsRef().max_buffered_bytes_in_executor);
    }
    // The rows of a TopN come on one lane. Those of a small one are not worth a
    // queue, by the measure of PhysicalTopN.
    bool endsOnOneLane(size_t lanes) const
    {
        const auto all = members();
        return std::any_of(all.begin(), all.end(), [lanes](const auto * member) {
            const auto & order = member->ordering;
            return order && !order->per_lane && order->limit && *order->limit > 10000 / lanes;
        });
    }
    // What restoreConcurrency does for a native operator that ends with one lane.
    void restoreLanes(
        PipelineExecutorContext & exec,
        PipelineExecGroupBuilder & group,
        size_t concurrency,
        Int64 max_buffered_bytes) const
    {
        const auto queue = SharedQueue::build(exec, group.concurrency(), concurrency, max_buffered_bytes);
        group.transform([&](auto & builder) {
            builder.setSinkOp(std::make_unique<SharedQueueSinkOp>(exec, log->identifier(), queue.first));
        });
        const auto header = group.getCurrentHeader();
        group.addGroup();
        for (size_t lane = 0; lane < concurrency; ++lane)
            group.addConcurrency(std::make_unique<RestoredLane>(exec, log->identifier(), header, queue.second));
    }
    Block sample;
    std::vector<ResultColumn> results; // of `sample`
    std::vector<ResultColumn> columns; // of the schema
    std::vector<ResultColumn> inputs; // of `reads`
    PlanPtr plan;
    Reads reads;
    std::optional<Outputs> outputs;
    std::optional<UInt64> limit;
    std::optional<Ordering> ordering;
    bool computes_keys = false;
    std::vector<std::shared_ptr<PhysicalBound>> folded;
    bool split_oversized_input = false;
    std::optional<BoundFlashWarningBudget> warning_budget;
    Observation & observation;
};

// TiForth or its adapter declines a stage before the route is committed, and it
// runs natively.
void decline(
    Observation & audit,
    const String & id,
    const String & source,
    const String & reason,
    const char * inventory)
{
    audit.recordStage(id, {.catalog_decline = reason, .decline_source = source, .native_reason = inventory});
}
// The bridge did not bind a stage. Any failure but a decline fails the statement.
void refused(Observation & audit, const String & id, const Failure & failure)
{
    if (failure.origin == "unknown_scalar")
        return decline(audit, id, failure.origin, failure.message, "S21");
    if (failure.origin == "tiforth_catalog_decline")
        return decline(audit, id, failure.origin, failure.message, "F11");
    audit.recordFailure(failure);
    failure.check(false);
}
// How `child` declares its columns `slots`, which `expressions` read. Nothing
// when TiForth cannot read one.
std::optional<std::vector<BoundFlashType>> declareInputs(
    const Context & ctx,
    Observation & audit,
    const String & id,
    const PhysicalPlanNodePtr & child,
    const Expressions & expressions,
    std::span<const size_t> slots)
{
    const auto & child_schema = child->getSchema();
    std::vector<std::optional<BoundFlashType>> source(child_schema.size());
    bool mismatched_scan_width = false;
    // The scan is the authoritative declaration for all its slots.
    ctx.getDAGContext()->dag_request.traverse([&](const tipb::Executor & op) {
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
        audit.recordStage(id, {.native_reason = "F06"});
        return {};
    }
    auto fields = resolveInputFields(child_schema, std::move(source), expressions, slots);
    if (!fields)
        audit.recordStage(id, {.native_reason = "F07"});
    return fields;
}
// Find the columns of `child` that `expressions` read.
bool readInputs(
    const Context & ctx,
    Observation & audit,
    const String & id,
    const PhysicalPlanNodePtr & child,
    const Expressions & expressions,
    Encoding & encoded)
{
    std::set<size_t> slots;
    for (const auto & e : expressions)
        readSlots(e, slots);
    encoded.slots.assign(slots.begin(), slots.end());
    auto fields = declareInputs(ctx, audit, id, child, expressions, encoded.slots);
    if (!fields)
        return false;
    encoded.fields = std::move(*fields);
    return true;
}
void submit(Observation & audit, const String & id, const String & wire)
{
    audit.recordStage(id, {.submissions = 1});
    ++audit.submissions;
    audit.plans.push_back(wire);
}
// Encode `expressions` as the roots of a program.
bool encode(Observation & audit, const String & id, const Expressions & expressions, Encoding & encoded)
{
    try
    {
        for (const auto & e : expressions)
        {
            const auto index = encoded.add(e);
            if (!index)
            {
                decline(audit, id, encoded.unknown->source, std::to_string(encoded.unknown->raw), "F38");
                return false;
            }
            encoded.roots.push_back(*index);
        }
        return true;
    }
    catch (const std::logic_error & e)
    {
        decline(audit, id, "host_encoding", e.what(), "F08");
    }
    catch (const DB::Exception & e)
    {
        decline(audit, id, "host_encoding", e.message(), "F08");
    }
    return false;
}
// The native types of the results of `expressions`, from their tipb declarations.
std::optional<DataTypes> resultTypes(Observation & audit, const String & id, const Expressions & expressions)
{
    try
    {
        DataTypes types;
        for (const auto & e : expressions)
            types.push_back(getDataTypeByFieldTypeForComputingLayer(e.field_type()));
        return types;
    }
    catch (const DB::Exception & e)
    {
        decline(audit, id, "host_result_type", e.message(), "F09");
        return {};
    }
}
PlanPtr bindProgram(const Context & ctx, Observation & audit, const String & id, const Encoding & encoded, bool filter)
{
    Failure failure;
    auto * handle = tiflash_bind_plan(
        encoded.fields.data(),
        encoded.fields.size(),
        encoded.exprs.data(),
        encoded.exprs.size(),
        encoded.roots.data(),
        encoded.roots.size(),
        filter,
        dagSettings(*ctx.getDAGContext()->dag_request),
        failure.receiver());
    if (!handle)
    {
        refused(audit, id, failure);
        return {};
    }
    PlanPtr bound(handle, tiflash_drop_plan);
    if (auto * probe = receipt_probe.load())
        ++probe->expression_binds;
    return bound;
}
PhysicalPlanNodePtr plan(
    const Context & ctx,
    const String & id,
    const String & req,
    const Expressions & roots,
    const String & wire,
    const PhysicalPlanNodePtr & child,
    bool filter)
{
    const auto query = enabledQuery(ctx);
    if (!query)
        return {};
    auto & audit = *query->audit;
    const auto & child_schema = child->getSchema();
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
    Encoding encoded;
    if (!readInputs(ctx, audit, id, child, *computed, encoded))
        return {};
    submit(audit, id, wire);
    if (!encode(audit, id, *computed, encoded))
        return {};
    std::optional<DataTypes> result_types;
    if (!filter && !(result_types = resultTypes(audit, id, roots)))
        return {};
    auto bound = bindProgram(ctx, audit, id, encoded, filter);
    if (!bound)
        return {};
    Block result;
    if (filter)
        result = passedOn(child->getSampleBlock());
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
            const auto & type = (*result_types)[static_cast<size_t>(i)];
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
    auto physical = std::make_shared<PhysicalBound>(
        id,
        req,
        child,
        std::move(result),
        std::move(bound),
        PhysicalBound::Reads{std::move(encoded.slots), std::move(encoded.fields)},
        std::move(outputs),
        audit);
    if (query->full_read)
        physical->allowFullReadWarnings(*ctx.getDAGContext(), *query->full_read);
    physical->foldPredecessors();
    physical->recordFolded(ctx);
    return physical;
}
// The header of an operator that passes the columns of a node's schema on.
Block schemaColumns(const PhysicalPlanNode & node)
{
    Block block;
    for (const auto & field : node.getSchema())
        block.insert(node.getSampleBlock().getByName(field.name));
    return passedOn(block);
}
// A Projection that hands on the columns of `child` and then the results of
// `keys`, by which the executor `id` orders its rows.
std::shared_ptr<PhysicalBound> planKeys(
    const Context & ctx,
    Observation & audit,
    const String & id,
    const String & req,
    const Expressions & keys,
    const PhysicalPlanNodePtr & child)
{
    Encoding encoded;
    if (!readInputs(ctx, audit, id, child, keys, encoded) || !encode(audit, id, keys, encoded))
        return {};
    const auto types = resultTypes(audit, id, keys);
    if (!types)
        return {};
    auto bound = bindProgram(ctx, audit, id, encoded, false);
    if (!bound)
        return {};
    Block result = schemaColumns(*child);
    PhysicalBound::Outputs outputs(result.columns());
    std::iota(outputs.begin(), outputs.end(), size_t(0));
    for (size_t i = 0; i < types->size(); ++i)
    {
        const auto & type = (*types)[i];
        result.insert({type->createColumn(), type, "tiforth_" + id + "_key_" + std::to_string(i)});
        outputs.emplace_back();
    }
    auto physical = std::make_shared<PhysicalBound>(
        id,
        req,
        child,
        std::move(result),
        std::move(bound),
        PhysicalBound::Reads{std::move(encoded.slots), std::move(encoded.fields)},
        std::move(outputs),
        audit);
    physical->computeKeys();
    physical->foldPredecessors();
    return physical;
}
PhysicalPlanNodePtr planOrder(
    const Context & ctx,
    const String & id,
    const PlanType & type,
    const FineGrainedShuffle & shuffle,
    const String & req,
    const google::protobuf::RepeatedPtrField<tipb::ByItem> & items,
    const String & wire,
    std::optional<UInt64> limit,
    bool per_lane,
    const PhysicalPlanNodePtr & child)
{
    auto & audit = *enabledQuery(ctx)->audit;
    submit(audit, id, wire);
    const auto & settings = ctx.getSettingsRef();
    if (settings.max_bytes_before_external_sort > 0 || ctx.getDAGContext()->isInAutoSpillMode())
    {
        decline(audit, id, "tiflash_order_binding", "an order that may spill", "F28");
        return {};
    }
    // A key that is no column of the child is one of a Projection between them,
    // behind the child's columns.
    const size_t width = child->getSchema().size();
    PhysicalBound::Reads keys;
    PhysicalBound::Ordering ordering{
        .descending = {},
        .limit = limit,
        .per_lane = per_lane,
        .page_rows = settings.max_block_size,
        .bound = {}};
    Expressions columns, computed;
    std::vector<size_t> slots; // of `columns`
    for (const auto & item : items)
    {
        const auto & key = item.expr();
        ordering.descending.push_back(item.desc());
        if (key.tp() == tipb::ColumnRef)
        {
            slots.push_back(static_cast<size_t>(decodeDAGInt64(key.val())));
            keys.slots.push_back(slots.back());
            *columns.Add() = key;
        }
        else
        {
            keys.slots.push_back(width + computed.size());
            *computed.Add() = key;
        }
    }
    const auto declared = declareInputs(ctx, audit, id, child, columns, slots);
    if (!declared)
        return {};
    auto column = declared->begin();
    for (const auto & item : items)
        keys.fields.push_back(item.expr().tp() == tipb::ColumnRef ? *column++ : describe(item.expr().field_type()));
    PhysicalPlanNodePtr input = child;
    if (!computed.empty() && !(input = planKeys(ctx, audit, id, req, computed, child)))
        return {};
    auto physical = std::make_shared<PhysicalBound>(
        id,
        type,
        shuffle,
        req,
        input,
        schemaColumns(*child),
        std::move(keys),
        std::move(ordering),
        audit);
    physical->foldPredecessors();
    Failure failure;
    if (!physical->bindOrder(failure))
    {
        refused(audit, id, failure);
        return {};
    }
    physical->recordFolded(ctx);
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
    if (!bound || !bound->joinsLanes())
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
    const auto query = registered(ctx) ? enabledQuery(ctx) : std::nullopt;
    if (!query)
        return nullptr;
    auto physical = std::make_shared<PhysicalBound>(id, req, child, p.limit(), *query->audit);
    physical->foldPredecessors();
    physical->recordFolded(ctx);
    return physical;
}
PhysicalPlanNodePtr planTopN(
    const Context & ctx,
    const String & id,
    const String & req,
    const tipb::TopN & p,
    const PhysicalPlanNodePtr & child)
{
    // PhysicalTopN refuses a TopN without a key.
    if (!enabled(ctx) || p.order_by_size() == 0)
        return nullptr;
    // TiDB derives such a TopN from a window for TiKV only.
    if (p.partition_by_size() != 0)
        throw TiFlashException("TopN executor with partition by exprs", Errors::Planner::BadRequest);
    return planOrder(
        ctx,
        id,
        PlanType::TopN,
        child->getFineGrainedShuffle(),
        req,
        p.order_by(),
        p.SerializeAsString(),
        p.limit(),
        false,
        child);
}
PhysicalPlanNodePtr planSort(
    const Context & ctx,
    const String & id,
    const String & req,
    const tipb::Sort & p,
    const FineGrainedShuffle & shuffle,
    const PhysicalPlanNodePtr & child)
{
    // PhysicalWindowSort refuses any other Sort than a window's.
    if (!enabled(ctx) || !p.ispartialsort())
        return nullptr;
    return planOrder(
        ctx,
        id,
        PlanType::WindowSort,
        shuffle,
        req,
        p.byitems(),
        p.SerializeAsString(),
        std::nullopt,
        shuffle.enabled(),
        child);
}
} // namespace DB::TiForthBound
