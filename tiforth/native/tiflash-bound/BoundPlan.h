#pragma once
#include <Core/Block.h>
#include <Flash/Coprocessor/FineGrainedShuffle.h>
#include <Flash/Planner/PhysicalPlanNode.h>
#include <tipb/select.pb.h>

#include <array>
#include <limits>
#include <optional>
#include <span>
#include <variant>

#include "../projection/tiflash/NativeBlocks.h"
#include "BoundBridge.h"

namespace DB::TiForthBound
{
// A proto2 decoder can retain an unknown enum only in the unknown field
// set. Such a number is evidence for a refusal, never a dispatch key.
struct UnknownExprId
{
    const char * source;
    Int32 raw;
};
std::optional<UnknownExprId> unknownExprId(const tipb::Expr & expr);

struct Failure
{
    uint16_t code = 0;
    String state, origin, message;
    BoundFlashMessage receiver();
    void check(bool success) const;
};
using RouteChildren = std::map<String, Names>;
using FoldedRoutes = std::vector<std::pair<String, String>>;
struct Observation
{
    struct Stage
    {
        size_t submissions = 0, opens = 0, native = 0;
        // Why the operator stayed native after a bind attempt, and which side
        // refused it: the shared binding, the bridge or the C++ encoder.
        String catalog_decline, decline_source;
        String native_reason;
        // The native reason recorded with the catalog decline. A later
        // reason for another check makes the decline no longer the cause.
        String decline_reason;
    };
    std::map<String, Stage> stages;
    // The pre-fragment edges, filled during physical planning and read
    // once the plan is built. Per-lane operators share these edges.
    RouteChildren route_children;
    std::map<String, FoldedRoutes> folded_routes;
    // Why a TiForth root does not take the fragment below it as its input
    // (tests/host-parity/routes.md, segment cuts).
    std::map<String, String> segment_cuts;
    std::map<String, BoundFlashWarningBudget> warning_budgets;
    std::mutex stages_mutex;
    void recordStage(const String & id, Stage delta)
    {
        std::lock_guard lock(stages_mutex);
        auto & stage = stages[id];
        stage.submissions += delta.submissions;
        stage.opens += delta.opens;
        stage.native += delta.native;
        if (!delta.native_reason.empty())
            stage.native_reason = std::move(delta.native_reason);
        if (!delta.catalog_decline.empty())
        {
            stage.catalog_decline = std::move(delta.catalog_decline);
            stage.decline_source = std::move(delta.decline_source);
            stage.decline_reason = stage.native_reason;
        }
    }
    size_t submissions = 0;
    std::function<void(const String &, const Block &, const Names &)> on_input;
    std::atomic_size_t native_calls{0}, started{0}, pipe_calls{0}, source_rows{0}, eof{0}, result_rows{0};
    std::vector<String> plans;
    struct Condition
    {
        bool warning;
        UInt16 code;
        String state, message;
    };
    std::vector<Condition> * fixture_conditions = nullptr;
    Failure failure;
    std::mutex failure_mutex;
    void recordFailure(const Failure & value)
    {
        std::lock_guard lock(failure_mutex);
        if (failure.origin.empty())
            failure = value;
    }
    std::shared_ptr<TiForthBlocks::BlockAudit> memory = std::make_shared<TiForthBlocks::BlockAudit>();
};
class AggregateRegistration
{
public:
    AggregateRegistration(const Context &, bool enabled);
    ~AggregateRegistration();
    void observe(Observation &);
    AggregateRegistration(const AggregateRegistration &) = delete;

private:
    struct State;
    std::unique_ptr<State> state;
};
// A local caller owns the entire read and only exposes its output on success.
// Its sealed source bounds all rows and the bytes that can feed any single
// Arrow Binary offset buffer, including any materialized constants. The
// result owner retains this many additional warning details. Remote DAG bytes do not carry
// these facts about the SQL caller or its demand.
struct FullReadWarnings
{
    Int64 table_id;
    size_t max_rows, max_binary_column_bytes, remaining_warning_slots;
};
class Registration
{
public:
    Registration(const Context &, Observation &, bool, std::optional<FullReadWarnings> = {});
    ~Registration();
    Registration(const Registration &) = delete;

private:
    const Context * query;
};
// Whether the query may hold a Registration. The server reads the state its
// DAGContext took from the settings before planning, without a lock (C-1).
// Fixtures register directly and always consult the registry.
bool registered(const Context &);
// Test seam: while installed, counts registrations and expression stage
// construction and keeps a copy of each route and boundary receipt.
// Lanes constructed meanwhile read `clock` when one is given.
struct ReceiptProbe
{
    std::atomic_size_t registrations{0}, expression_binds{0}, expression_compiles{0};
    std::mutex mutex;
    std::vector<String> records, boundaries, closes;
    uint64_t (*clock)() = nullptr;
};
void installReceiptProbe(ReceiptProbe *);
void probeRecord(const String &);
void probeExpressionCompilation();
bool enabled(const Context &);
struct RouteDecision
{
    bool enabled;
    String native_reason;
    // The check that sent a bound stage native: "<source>: <text>" from its
    // catalog decline (routes.md, cause). Empty when none was recorded.
    String cause;
};
// One printable line for a route record's cause.
String declineCause(const String & source, const String & text);
std::optional<RouteDecision> routeDecision(const Context &, const String & id);
RouteChildren * routeChildren(const Context &);
FoldedRoutes foldedRoutes(const Context &, const String & root_id);
// A stage that declined its one bind attempt before the route was committed
// runs natively. Record the attempt, the inventory code as its native reason
// and the decline as its cause.
void declineStage(const Context &, const String & id, const String & source, const String & text, const char * inventory);
// How an admitted input column reaches TiForth (#bootstrap:#130). TiFlash
// stores integers at their declared width, so the bridge borrows the native
// buffer. A carrier of another width is copied once into the declared width,
// metered under the bridge's own conversion site.
enum class IntegerHandoff
{
    NotInteger,
    Borrowed,
    Converted,
};
IntegerHandoff integerHandoff(const DataTypePtr & native, const BoundFlashType & declared);
// The declaration of a native column by its type alone, or nothing for a type
// no TiDB plan hands TiForth undeclared: an ENUM, SET or BIT. A JSON reads as
// the String, and a YEAR as the integer, that TiFlash stores it in.
std::optional<BoundFlashType> nativeDeclaration(const DataTypePtr & type, int32_t collation);
// Whether one import of a host column serves programs that declare it as `a`
// and as `b`.
bool sameImport(const BoundFlashType & a, const BoundFlashType & b);
// The declarations of the input columns `slots`, the ones the expressions read.
// Nothing when TiForth cannot read one as it is declared.
std::optional<std::vector<BoundFlashType>> resolveInputFields(
    const NamesAndTypes &,
    std::vector<std::optional<BoundFlashType>>,
    const google::protobuf::RepeatedPtrField<tipb::Expr> &,
    std::span<const size_t> slots);
// The columns of a schema that a program reads, ascending, and how it declares
// them. The program sees these columns alone, in this order.
struct ColumnReads
{
    std::vector<size_t> slots;
    std::vector<BoundFlashType> fields;
};
// Those that `roots` read, or nothing when TiForth cannot read one as it is
// declared. `declared` has what the caller knows of each column of the schema.
std::optional<ColumnReads> resolveReads(
    const NamesAndTypes &,
    std::vector<std::optional<BoundFlashType>> declared,
    const google::protobuf::RepeatedPtrField<tipb::Expr> & roots);
// Fails the request: TiDB sends no such plan, so `operation` does not run
// natively either.
[[noreturn]] void rejectPlan(const String & operation, const String & problem);
// `resolveReads`, for expressions whose columns TiDB always declares as they are
// stored. Rejects the plan when one is not.
ColumnReads requireReads(
    const String & operation,
    const NamesAndTypes &,
    std::vector<std::optional<BoundFlashType>> declared,
    const google::protobuf::RepeatedPtrField<tipb::Expr> & roots);
// Why TiForth does not take an expression: the check that refused it, its text
// and the inventory code (tests/host-parity/routes.md).
struct ProgramDecline
{
    String source, reason;
    const char * inventory;
};
using PlanPtr = std::shared_ptr<BoundFlashPlan>;
// Bind `roots` over the columns `reads`, of which `below` says what the fragment
// computes. Declines a function that TiForth's catalog lacks, rejects a plan that
// TiDB does not send, and throws when TiForth cannot prepare one it takes.
std::variant<PlanPtr, ProgramDecline> bindProgram(
    const Context &,
    const String & operation,
    const ColumnReads & reads,
    std::span<const BoundFlashResult> below,
    const google::protobuf::RepeatedPtrField<tipb::Expr> & roots,
    bool filter,
    Observation &);
void nativeCompute(const Context &, const String & executor_id);
PhysicalPlanNodePtr planProjection(
    const Context &,
    const String &,
    const String &,
    const tipb::Projection &,
    const PhysicalPlanNodePtr &);
PhysicalPlanNodePtr planFilter(
    const Context &,
    const String &,
    const String &,
    const tipb::Selection &,
    const PhysicalPlanNodePtr &);
// The Filter whose conditions `scan` has taken. When TiForth runs it, it is a
// member of the fragment above the scan, and the scan no longer evaluates it.
// Otherwise returns `scan`, which does.
PhysicalPlanNodePtr planScanFilter(
    const Context &,
    const String &,
    const String &,
    const tipb::Selection &,
    const PhysicalPlanNodePtr & scan);
PhysicalPlanNodePtr planLimit(
    const Context &,
    const String &,
    const String &,
    const tipb::Limit &,
    const PhysicalPlanNodePtr &);
// An Expand hands on each page once for every level. In the first form a level is
// a grouping set, in the second a list of projections. Throws for levels that
// TiDB does not plan: a column takes a column of the child on some levels, always
// the same one, and is NULL on the others, or it is a number on every level.
PhysicalPlanNodePtr planExpand(
    const Context &,
    const String &,
    const String &,
    const tipb::Expand &,
    const PhysicalPlanNodePtr &);
PhysicalPlanNodePtr planExpand(
    const Context &,
    const String &,
    const String &,
    const tipb::Expand2 &,
    const PhysicalPlanNodePtr &);
PhysicalPlanNodePtr planJoin(
    const Context &,
    const String &,
    const String &,
    const tipb::Join &,
    const FineGrainedShuffle &,
    const PhysicalPlanNodePtr & left,
    const PhysicalPlanNodePtr & right);
struct FragmentColumns;
using FragmentColumnsPtr = std::shared_ptr<const FragmentColumns>;
// Where a join finds the columns of its two input pages.
struct JoinColumns
{
    // The page of an input: its columns as an expression reads them, and the
    // sources of those that stay with the host.
    struct Page
    {
        std::vector<BoundFlashType> types;
        std::vector<BoundFlashResult> results;
        std::vector<size_t> sources;
    };
    std::array<Page, 2> pages; // the left and the right one
    std::vector<BoundFlashJoinKey> keys;
    std::array<size_t, 2> filters;
    std::vector<size_t> condition_places, output;
    FragmentColumnsPtr build; // of the fragment on its build side
};
// Which columns of the host's blocks a fragment takes, and where each of its
// pipes finds the columns of its page. A column that no expression reads stays
// with the host, which applies the rows the fragment kept to it. The sources of
// such columns are numbered over the whole fragment with its build sides.
struct FragmentColumns
{
    struct Slots
    {
        std::vector<size_t> reads, carried;
        // Of an Expand, level by level: the columns of its page, and whether the
        // level makes each of the `sources` sources of a page NULL.
        std::vector<BoundFlashLevelColumn> levels;
        std::vector<uint8_t> absent;
        size_t sources = 0;
        std::shared_ptr<const JoinColumns> join;
    };
    Names input_names;
    std::vector<Slots> pipes;
    std::vector<size_t> exports;
    // The sources of the fragment's own blocks, and those of its last page.
    std::vector<size_t> sources, named;
};
// Where a column of a fragment's result comes from.
struct ResultColumn
{
    enum class Kind
    {
        Host, // the column `host` of the blocks of the leaf `leaf`
        // The result `index` of the pipe `pipe`. A join has those that its build
        // side computes, by their number among all columns there, and MARK.
        Computed,
        RowCount, // no logical column; keeps a Block of no columns from signalling EOF
    };
    // Whether a row has a partner in the join.
    static constexpr size_t MARK = std::numeric_limits<size_t>::max();

    Kind kind;
    String host;
    // 0 for the blocks on the probe side of every join (Fragment::source).
    size_t leaf = 0;
    size_t pipe = 0, index = 0;
    // Columns with the same source are NULL in the same rows because of an Expand
    // or an outer join. Nothing makes the columns of source 0 NULL.
    size_t source = 0;
    bool operator==(const ResultColumn &) const = default;
};
struct ExpressionInput
{
    PhysicalPlanNodePtr source;
    FragmentColumnsPtr columns;
    std::vector<BoundFlashFragmentPipe> pipes; // point into `columns` and the fragment
    FoldedRoutes members;
};
// Whether an aggregation can take `child`, a TiForth fragment, as its input.
bool feedsAggregation(const PhysicalPlanNodePtr & child);
// That input, exporting the columns `slots` of the child's sample block.
std::optional<ExpressionInput> expressionInput(const PhysicalPlanNodePtr & child, std::span<const size_t> slots);
// An aggregation ends the fragment below it at a LIMIT: its build tasks would
// reach the LIMIT in no order, and the LIMIT ends their input early.
void recordSegmentCut(const Context &, const String & root_id, const PhysicalPlanNodePtr & child);
String segmentCut(const Context &, const String & root_id);
void recordExecutionFailure(const Context &, const Failure &);
void recordFoldedInput(const Context &, const String & root_id, const FoldedRoutes &);
} // namespace DB::TiForthBound
