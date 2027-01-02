#pragma once

#include "../tiflash-spill/SpillBridge.h"
#include "../tiflash/Barriers.h"

#include <cstddef>
#include <limits>

extern "C" {
// Memory of the host's query. The account passes to the bridge, also when the
// call fails. `alloc` returns 0, 1 for a quota refusal or 2 for another failure.
struct FlashMemory
{
    void * account;
    int (*alloc)(void *, size_t size, size_t align, size_t charge, void **);
    bool (*room)(void *, size_t charge);
    void (*free)(void *, void *, size_t size, size_t charge);
    void (*drop)(void *);
};
// The TiFlash physical planner supplies the resolved tipb FieldType and
// postorder expression tree. Charsets and all temporary slices are borrowed
// only while binding. Column references are physical input offsets.
struct BoundFlashType
{
    int32_t tp, flags, width, decimal, collate, array;
};
// A node's tipb FieldType on the bound path only: BoundFlashType, whose
// layout COUNT shares, plus the declared charset (borrowed, "" when absent).
struct BoundFlashField
{
    BoundFlashType type;
    const char * charset;
};
// tag: 0 ColumnRef, 1 Int64, 2 Uint64, 3 Float64, 4 String/Bytes, 5 MysqlTime,
// 6 Null, 7 ScalarFunc, 8 MysqlBit, 9 MysqlDuration, 10 MysqlDecimal,
// 11 TiDBVectorFloat32, 12 Float32 (widened to a double). A constant's encoded
// bytes, or a call's raw tipb Expr.val, are borrowed in bytes/size.
struct BoundFlashExpr
{
    BoundFlashField field;
    uint32_t tag;
    int32_t signature; // ScalarFuncSig number for tag 7
    uint64_t number;
    const uint8_t * bytes;
    size_t size;
    const size_t * children;
    size_t arity;
};
static_assert(sizeof(BoundFlashExpr) == 80 && alignof(BoundFlashExpr) == 8);
static_assert(offsetof(BoundFlashExpr, field) == 0);
static_assert(offsetof(BoundFlashExpr, tag) == 32);
static_assert(offsetof(BoundFlashExpr, signature) == 36);
static_assert(offsetof(BoundFlashExpr, number) == 40);
static_assert(offsetof(BoundFlashExpr, bytes) == 48);
static_assert(offsetof(BoundFlashExpr, size) == 56);
static_assert(offsetof(BoundFlashExpr, children) == 64);
static_assert(offsetof(BoundFlashExpr, arity) == 72);
// The statement fields of the tipb DAGRequest, as the request carries them,
// and the clock TiFlash read for it.
struct BoundFlashDagSettings
{
    uint64_t flags, sql_mode;
    const char * time_zone_name; // borrowed for time_zone_len bytes
    size_t time_zone_len;
    int64_t time_zone_offset;
    bool has_div_precision_increment;
    uint32_t div_precision_increment;
    bool has_max_allowed_packet;
    uint64_t max_allowed_packet;
    int64_t now_seconds; // since the Unix epoch
    uint32_t now_nanos;
};
struct BoundFlashMessage
{
    void * state;
    void (*write)(void *, uint16_t code, const char * sqlstate, const char * origin, const char * text, size_t bytes);
};
struct BoundFlashPlan;
// An input column that a member below computes in the same fragment.
struct BoundFlashResult
{
    // Null for a column of the host, and for one that no expression computes.
    const BoundFlashPlan * plan;
    size_t index;
    // A member between can make the result NULL.
    bool nulled;
    // Without a plan: whether the row passed a Filter. TiForth has a Boolean
    // there, whatever the plan declares.
    bool truth;
    // Without a plan: whether the row has a partner in a join, a TINYINT.
    bool mark;
};
static_assert(sizeof(BoundFlashResult) == 24 && offsetof(BoundFlashResult, mark) == 18);
// A null plan with origin "tiforth_catalog_decline" or "unknown_scalar"
// leaves the operator native. Other failures must reach the caller.
BoundFlashPlan * tiflash_bind_plan(
    const BoundFlashType *,
    const BoundFlashResult *,
    size_t width,
    const BoundFlashExpr *,
    size_t nodes,
    const size_t * outputs,
    size_t count,
    bool filter,
    BoundFlashDagSettings,
    BoundFlashMessage);
bool tiflash_plan_may_report(const BoundFlashPlan *);
void tiflash_drop_plan(BoundFlashPlan *);
// A TopN or a Sort. Its keys are columns as tiflash_bind_plan takes them, NULL
// first or, for one that is `descending`, last. A TopN hands on `limit` rows, and a
// Sort, with a null `limit`, all of them, on pages of up to `page_rows` rows. With
// `per_lane` each lane orders its own rows, otherwise all rows come in one order,
// on the first lane. Null with origin "tiforth_catalog_decline" for a key that
// TiForth has no order for.
struct BoundFlashOrder;
BoundFlashOrder * tiflash_bind_order(
    const BoundFlashType *,
    const BoundFlashResult *,
    const bool * descending,
    size_t keys,
    const uint64_t * limit,
    bool per_lane,
    size_t page_rows,
    BoundFlashMessage);
void tiflash_drop_order(BoundFlashOrder *);
// A function of a window: its tipb ExprType, the declared type of its result, and
// the expressions of its arguments.
struct BoundFlashWindowFunction
{
    int32_t tp;
    BoundFlashField result;
    const size_t * arguments;
    size_t argument_count;
};
static_assert(sizeof(BoundFlashWindowFunction) == 56);
// One end of a frame, with its tipb WindowBoundType. A ROWS frame counts `offset`
// rows. A RANGE frame compares its key with the expression `range`, the key plus or
// minus an offset, which is null for the current row and an unbounded end.
struct BoundFlashWindowBound
{
    int32_t kind;
    bool unbounded;
    uint64_t offset;
    const size_t * range;
};
struct BoundFlashWindowFrame
{
    int32_t kind; // tipb WindowFrameType
    BoundFlashWindowBound start, end;
};
static_assert(sizeof(BoundFlashWindowFrame) == 56);
// A Window over rows that come in the order of its keys, the partitions of a lane
// one after the other. A key is a column that the window reads, by its slot.
struct BoundFlashWindowPlan
{
    const size_t * partition_keys;
    size_t partition_count;
    const size_t * order_keys;
    size_t order_count;
    bool descending; // the first order key
    const BoundFlashWindowFrame * frame; // null without one
    const BoundFlashWindowFunction * functions;
    size_t function_count;
};
static_assert(sizeof(BoundFlashWindowPlan) == 64);
// The columns and expressions are those of tiflash_bind_plan. A page that the window
// hands on has up to `page_rows` rows. Null with origin "tiforth_catalog_decline" for
// a window that TiForth does not run.
struct BoundFlashWindow;
BoundFlashWindow * tiflash_bind_window(
    const BoundFlashWindowPlan *,
    const BoundFlashType *,
    const BoundFlashResult *,
    size_t width,
    const BoundFlashExpr *,
    size_t nodes,
    size_t page_rows,
    BoundFlashDagSettings,
    BoundFlashMessage);
// Its results as those of a plan, which the members above it read. The window owns
// them.
const BoundFlashPlan * tiflash_window_results(const BoundFlashWindow *);
void tiflash_drop_window(BoundFlashWindow *);
// The native carrier of an integer column. TiFlash stores every TiDB integer
// at its declared width (TiDBTypes.h), and the bridge borrows that
// ColumnVector<T> buffer. A carrier that differs from TiForth's declared width
// is still admitted; the bridge copies it once into the declared width.
enum BoundFlashInteger : uint32_t
{
    BoundFlashNotInteger = 0,
    BoundFlashInt8,
    BoundFlashInt16,
    BoundFlashInt32,
    BoundFlashInt64,
    BoundFlashUInt8,
    BoundFlashUInt16,
    BoundFlashUInt32,
    BoundFlashUInt64,
    // DataTypeEnum16 holds the unsigned ENUM ordinal in Int16 words. The
    // bridge reads the same bytes as TiForth's UInt16 ordinal.
    BoundFlashEnum16,
};
// The native carrier of a DECIMAL column. The first three are two's
// complement integers, which the bridge reads in place.
enum BoundFlashDecimal : uint32_t
{
    BoundFlashNotDecimal = 0,
    BoundFlashDecimal32,
    BoundFlashDecimal64,
    BoundFlashDecimal128,
    BoundFlashDecimal256,
};
struct BoundFlashArray
{
    const void * values; // primitive, civil, binary, or vector element values
    const int32_t * offsets; // Arrow binary byte or vector element offsets
    const uint8_t * nulls; // TiFlash null map, one byte per row
    size_t bytes;
    uint32_t integer; // BoundFlashInteger carrier of an integer column
    uint32_t decimal; // BoundFlashDecimal carrier of a DECIMAL column
    // Decimal256 is a signed magnitude only the host can read: write `rows`
    // of its coefficients from `first` as 32-byte two's complement words. False
    // if one does not fit them; Rust calls it, so it does not throw.
    bool (*coefficients)(const void * values, size_t first, size_t rows, uint8_t * words);
    // The buffers hold one value, which every row of the page has.
    bool constant;
};
// The boundary conversion receipt of one TiForth operator lane (plan #190
// section 10, bridge/src/boundary.rs). The host passes it only with the route
// receipt. The bridge reads `clock`, stamps when arrays::import returns and
// when an output terminal takes its batch, and adds its own parts. Grants
// the bridge converts in count toward `live` until released.
struct BoundFlashLive;
struct BoundFlashBoundary
{
    uint64_t (*clock)();
    const BoundFlashLive * live;
    uint64_t imported_at, output_at;
    uint64_t import_ns, output_ns, borrowed_bytes, converted_bytes;
    // The bridge's gathering of carried rows before output: TiForth's execution.
    uint64_t materialize_ns;
};
const BoundFlashLive * tiflash_boundary_live();
void tiflash_boundary_release_live(const BoundFlashLive *);
void tiflash_boundary_add(const BoundFlashLive *, int64_t);
uint64_t tiflash_boundary_peak(const BoundFlashLive *);
struct BoundFlashPage
{
    const BoundFlashArray * columns;
    size_t width, rows;
    void * owner;
    void (*release)(void *);
    BoundFlashBoundary * boundary; // null without the route receipt
    // Of the memory that `owner` holds, the bytes that no value needs.
    size_t spare;
};
struct BoundFlashOutput
{
    // 0 Int64, 1 UInt64, 2 Boolean, 3 Float64, 4 bytes, 5 DATETIME, then the
    // narrower declared integer widths: 6 Int8, 7 Int16, 8 Int32, 9 UInt8,
    // 10 UInt16, 11 UInt32. 12 Float32, 13 Decimal128, 14 Decimal256, 15 VECTOR
    // as Float32 elements, 16 NULL in every row. TIME is Int64 nanoseconds.
    uint32_t kind;
    const void * values;
    const int32_t * offsets; // of bytes, or of a VECTOR's elements
    const uint8_t * validity;
    size_t bit_offset, valid_offset;
};
// One call of the pipe of a fragment's member: its position counted from the
// source, the rows the call handed on and the time it took.
struct BoundFlashPipeCall
{
    size_t member, rows;
    uint64_t nanoseconds;
};
// The columns of a result that no expression computes stay with the host. Those
// that always take the same rows are one source: the blocks a scan or a native
// operator hands in, on the probe side or on the build side of a join. The
// columns that an Expand makes NULL on the same levels are a source of their
// own. A chunk is one block's part of a source. TiForth names the rows of a
// source and never looks into a chunk (tiforth-types/src/host_rows.rs).
//
// Consecutive rows of one chunk, or as many that are NULL in every column.
struct BoundFlashHostRun
{
    static constexpr uint32_t NO_CHUNK = std::numeric_limits<uint32_t>::max();
    uint32_t chunk, first, rows;
};
// The rows of a source that belong to the rows of a page: runs, or if `row` is
// not null a row number for each.
struct BoundFlashHostRows
{
    const void * chunks; // null when no row of the page has one
    const BoundFlashHostRun * runs;
    size_t run_count;
    const uint32_t * chunk; // null when every row is in the first chunk
    const uint32_t * row; // UINT32_MAX for a row that is NULL in every column
    size_t rows;
    // If not null, a bit for each row of the only run, the first in the lowest. The
    // page has those whose bit is set, which are `rows`.
    const uint8_t * kept = nullptr;
};
// One or more chunks. Whoever holds this releases it.
struct BoundFlashChunks
{
    const void * chunks;
    size_t bytes; // held memory, without the buffers a BoundFlashPage lends
    void (*release)(const void *);
};
// Where TiFlash writes the bytes of rows for a temporary file, in order. `write` is
// false if TiForth does not take them.
struct BoundFlashOutputBytes
{
    void * state;
    bool (*write)(void *, const uint8_t *, size_t bytes);
};
// The same bytes again. `read` is false if there are not as many.
struct BoundFlashInputBytes
{
    void * state;
    bool (*read)(void *, uint8_t *, size_t bytes);
};
// What TiForth calls for the chunks of one source, from any lane at any time.
struct BoundFlashSource
{
    void * columns;
    // The result declares its columns Nullable, since TiForth can leave rows of
    // the source out.
    bool nullable;
    void (*drop)(void * columns);
    // Each returns 0 with new chunks, 2 when the memory limit refused them, and
    // otherwise 1 with a message. `list` puts all chunks of `parts` in one list
    // and copies no value; its `bytes` are without those of the parts.
    int (*list)(const void * columns, const void * const * parts, size_t count, BoundFlashChunks *, BoundFlashMessage);
    int (*gather)(const void * columns, BoundFlashHostRows, BoundFlashChunks *, BoundFlashMessage);
    // Rows that a join puts into a temporary file: how many bytes `encode` writes
    // for them, those bytes, and the rows again as one chunk. The bytes are read by
    // the process that wrote them.
    int (*encoded_size)(const void * columns, BoundFlashHostRows, size_t * bytes, BoundFlashMessage);
    int (*encode)(const void * columns, BoundFlashHostRows, BoundFlashOutputBytes, BoundFlashMessage);
    int (*decode)(const void * columns, size_t rows, BoundFlashInputBytes, BoundFlashChunks *, BoundFlashMessage);
};
// A source for every run and join that has its columns. The host keeps it until
// the last of them started. The columns live as long as any of them.
struct BoundFlashColumns;
BoundFlashColumns * tiflash_share_source(BoundFlashSource);
void tiflash_drop_source(BoundFlashColumns *);
// The host needs no further page that enters a join.
inline constexpr int bound_flash_enough = 2;
struct BoundFlashSink
{
    void * state;
    // Takes one page of output: the columns the host asked for, and the rows of
    // each source. All of it is borrowed for the call. Returns 0, 1 for an error
    // or, for the pages that enter a join, bound_flash_enough.
    int (*write)(void *, const BoundFlashOutput *, size_t width, size_t rows, const BoundFlashHostRows * sources);
    void (*pipe)(void *, BoundFlashPipeCall);
    void (*condition)(void *, bool warning, uint16_t code, const char * state, const char * message, size_t bytes);
};
struct BoundFlashLane
{
    FlashMemory memory;
    BoundFlashSink sink;
};
// What a level of an Expand has in a column of its page: the input column
// `value`, a NULL of that column's type, or the number `value` as UInt64.
struct BoundFlashLevelColumn
{
    static constexpr uint32_t INPUT = 0, NULL_VALUE = 1, NUMBER = 2;
    uint32_t kind;
    uint64_t value;
};
// The levels of an Expand, which hands on one page for each of them, first to
// last. A pipe that is no Expand has none.
struct BoundFlashLevels
{
    size_t count;
    // `width` columns for each level.
    const BoundFlashLevelColumn * columns;
    size_t width;
    // For each level, whether it makes each of the host's `sources` NULL.
    const uint8_t * absent;
    size_t sources;
};
// Where the lanes of an order put the rows that they do not keep in memory. After
// each page a lane asks whether to write the rows that it has, which take `held`
// bytes, and one last time when the input of all lanes has `ended`. What it keeps then
// stays in memory. Before that, each lane says when its own input ends. Several lanes
// call at the same time. `state` outlives the run.
struct BoundFlashOrderSpill
{
    FlashSpillFiles files;
    void * state;
    bool (*requested)(void * state, size_t lane, size_t held, bool ended);
    void (*ended)(void * state, size_t lane);
};
static_assert(sizeof(BoundFlashOrderSpill) == 104);
struct BoundFlashJoinRun;
struct BoundFlashFragmentPipe
{
    const BoundFlashPlan * plan;
    // The page columns the plan or the window reads, in its slot order, or those of
    // the keys of the order.
    const size_t * input_slots;
    size_t input_count;
    // The page columns that a Projection or a window hands on ahead of its results,
    // or an order. A Filter hands on its page.
    const size_t * carried_slots;
    size_t carried_count;
    // A LIMIT in place of a plan: the rows it passes over all lanes.
    const uint64_t * limit;
    // An Expand in place of a plan.
    BoundFlashLevels levels;
    // The probe of a join in place of a plan.
    const BoundFlashJoinRun * join;
    // A TopN or a Sort in place of a plan.
    const BoundFlashOrder * order;
    // Null for one that keeps all rows in memory.
    const BoundFlashOrderSpill * order_spill;
    // A Window, with its results as the plan.
    const BoundFlashWindow * window;
    // A Filter that keeps every row and adds a column to its page: whether the
    // row passed.
    bool flags;
};
struct ParallelCountFragment; // CountBridge.h
// A column of the host's pages that one of the sources has too.
struct BoundFlashKept
{
    static constexpr size_t NO_SOURCE = std::numeric_limits<size_t>::max();
    size_t source = NO_SOURCE;
    size_t column = 0; // of the source
};
// The width of the host's pages, every column of which some pipe reads, the
// columns of the last pipe's page that the host receives, and the sources of the
// columns that it keeps of its own pages.
struct BoundFlashFragmentColumns
{
    size_t input_width;
    const size_t * exports;
    size_t export_count;
    const BoundFlashColumns * const * sources;
    size_t source_count;
    // The join or the aggregate that takes the pages as its build input, if any,
    // and which columns. The host then receives its columns of each page before
    // that does, and none of its sources.
    const BoundFlashJoinRun * join;
    const ParallelCountFragment * aggregate;
    const size_t * built;
    size_t built_count;
    // For each column of the host's pages. An order that copies its rows reads the
    // values of such a column in the source's copy.
    const BoundFlashKept * kept;
    // Describes one column of a single chunk, with all its rows, as a page that
    // TiForth owns. Returns as the calls of a source do.
    int (*view)(const void * chunks, size_t column, BoundFlashPage *, BoundFlashMessage);
};
// Which rows a join returns (tiforth's JoinMode). The probe side's pages stream,
// the other input is built first. A mark join returns each row of its side with
// whether it has a partner, NULL when an IN cannot tell.
enum BoundFlashJoinMode : uint32_t
{
    BoundFlashInner = 0,
    BoundFlashProbeOuter,
    BoundFlashBuildOuter,
    BoundFlashFullOuter,
    BoundFlashProbeSemi,
    BoundFlashProbeAnti,
    BoundFlashProbeMark,
    BoundFlashProbeAntiMark,
    BoundFlashBuildSemi,
    BoundFlashBuildAnti,
};
enum BoundFlashKeyEquality : uint32_t
{
    BoundFlashEqual = 0,
    BoundFlashNullSafe, // <=>
    BoundFlashIn, // NULL leaves a pair unknown
};
// One equality of a join, between the columns `left` and `right` of its inputs.
struct BoundFlashJoinKey
{
    size_t left, right;
    uint32_t equality;
    // Of the comparison of two strings. The columns may be declared with others.
    int32_t collate;
};
static_assert(sizeof(BoundFlashJoinKey) == 24);
// A join over a page of its left and one of its right input. A place counts the
// columns of the left page and then those of the right one. A key and a filter
// count within the page of their own input.
struct BoundFlashJoin
{
    uint32_t mode;
    bool build_left;
    const BoundFlashJoinKey * keys;
    size_t key_count;
    // The Boolean column of an input with what the conditions on that input alone
    // gave, or SIZE_MAX.
    size_t left_filter, right_filter;
    // The conditions on a pair as a Filter, null without one, and the place of
    // each column it reads. The first `in_equalities` are the `=` of an IN.
    const BoundFlashPlan * conditions;
    const size_t * condition_places;
    size_t condition_place_count;
    size_t in_equalities;
    // The places of the columns it returns, SIZE_MAX for the mark.
    const size_t * output;
    size_t output_count;
};
static_assert(sizeof(BoundFlashJoin) == 88);
// The pages of one input of a join: their columns as tiflash_bind_plan takes
// them, and the sources of those that stay with the host.
struct BoundFlashJoinPage
{
    const BoundFlashType * types;
    const BoundFlashResult * results;
    size_t width;
    const BoundFlashColumns * const * sources;
    size_t source_count;
};
// Where a join puts the partitions of its inputs that it does not keep in memory.
struct BoundFlashJoinSpill
{
    FlashSpillFiles files;
    // How much of the build input stays in memory.
    size_t target_build_bytes;
    // While the build goes on, the lanes ask with the bytes that they hold together
    // how many of them may stay. Several lanes ask at the same time. `build`
    // outlives the join and the runs.
    void * build;
    size_t (*allowed_build_bytes)(void * build, size_t held);
    // Of a page in the files.
    size_t max_page_rows;
    // How often a partition is divided again that is still too large.
    uint8_t max_restore_rounds;
};
static_assert(sizeof(FlashSpillFiles) == 80);
static_assert(sizeof(BoundFlashJoinSpill) == 120);
// One join of a query. A run builds it, and then another one probes it. All of
// the description is borrowed for the call, but the files transfer regardless of
// outcome. A page that the join hands on has the sources of the probe side and then
// those of the build side, or those of the one side that it returns, and up to
// `page_rows` rows. A join without a `spill` keeps its build input in memory. Null
// with origin "tiforth_catalog_decline" for a join that TiForth does not run.
BoundFlashJoinRun * tiflash_make_join(
    const BoundFlashJoin *,
    const BoundFlashJoinPage * left,
    const BoundFlashJoinPage * right,
    size_t page_rows,
    const BoundFlashJoinSpill *,
    BoundFlashMessage);
// What a join has done so far.
struct BoundFlashJoinStats
{
    // The rows in the hash tables: those with a key that can match.
    uint64_t table_rows;
    // The memory of the hash tables, without the rows.
    uint64_t table_bytes;
    // The most memory that the rows of the build input took at a time.
    uint64_t peak_build_bytes;
    // The pairs of rows with equal keys, before the conditions on a pair.
    uint64_t joined_rows;
    // Some of the build input went to temporary files.
    bool spilled;
};
static_assert(sizeof(BoundFlashJoinStats) == 40);
void tiflash_join_stats(const BoundFlashJoinRun *, BoundFlashJoinStats *);
void tiflash_drop_join(BoundFlashJoinRun *);
struct BoundFlashRun;
// The pipe descriptors are borrowed for compilation, the sources and the joins
// for the call. Lane memory leases and the files of the orders transfer regardless
// of outcome; the host keeps each sink live while it drives its lane. The barriers
// outlive the run. The host prepares them for `stages` stages before a lane runs.
BoundFlashRun * tiflash_start_expression_fragment(
    const BoundFlashFragmentPipe *,
    size_t pipe_count,
    BoundFlashFragmentColumns,
    FlashBarriers,
    size_t * stages,
    const BoundFlashLane *,
    size_t lane_count,
    BoundFlashMessage);
// A non-null page comes with one chunk for each source, all its rows. The page's
// owner and the chunks transfer regardless of outcome. A null page signals EOF.
// A fragment that reads no column takes pages of none.
// A call writes at most one page of output. Returns 0 when the lane is ready for
// the next page of input, 1 for a new error, 2 when a sibling has already failed,
// 3 when the call wrote a page and the lane must be resumed before the next push,
// 4 when it must be resumed once a barrier has let it go on, 5 or 6 when it must be
// resumed after tiflash_run_io, which reads or writes temporary files.
inline constexpr int bound_flash_cancelled = 2;
inline constexpr int bound_flash_more = 3;
inline constexpr int bound_flash_waiting = 4;
inline constexpr int bound_flash_reads = 5;
inline constexpr int bound_flash_writes = 6;
int tiflash_push_plan(
    const BoundFlashRun *,
    size_t task,
    const BoundFlashPage *,
    const BoundFlashChunks *,
    BoundFlashMessage);
// Continue after bound_flash_more and the results above it, with the same results as
// a push. The last call may write no page.
int tiflash_resume_plan(const BoundFlashRun *, size_t task, BoundFlashMessage);
// The disk work of the lane after bound_flash_reads or bound_flash_writes, once, on a
// thread that may wait for it. The next resume reports its failure. Returns 0, or 1
// if there is no work.
int tiflash_run_io(const BoundFlashRun *, size_t task, BoundFlashMessage);
// A LIMIT of the run has all its rows. Signal EOF on each lane without
// offering another page.
bool tiflash_limit_satisfied(const BoundFlashRun *);
// A join that the run probes has no row, whatever the lanes push. Known when the
// run that builds the join has ended.
bool tiflash_join_settled(const BoundFlashRun *);
// The host leaves a lane that has not ended. No lane of the run waits for it: each
// ends at its next step.
void tiflash_stop_run(const BoundFlashRun *);
void tiflash_drop_plan_run(BoundFlashRun *);
}
