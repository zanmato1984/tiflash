#pragma once

#include "../projection/tiflash/ProjectionBridge.h"

#include <cstddef>

extern "C" {
// The TiFlash physical planner supplies the resolved tipb FieldType and
// postorder expression tree. Charsets and all temporary slices are borrowed
// only while binding. Column references are physical input offsets.
struct BoundFlashType
{
    int32_t tp, flags, width, decimal, collate, array;
};
// A node's tipb FieldType on the bound path only: BoundFlashType, whose
// layout COUNT shares, plus the declared charset (borrowed, "" when absent)
// and the ENUM/SET member count.
struct BoundFlashField
{
    BoundFlashType type;
    const char * charset;
    size_t elems;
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
static_assert(sizeof(BoundFlashExpr) == 88 && alignof(BoundFlashExpr) == 8);
static_assert(offsetof(BoundFlashExpr, field) == 0);
static_assert(offsetof(BoundFlashExpr, tag) == 40);
static_assert(offsetof(BoundFlashExpr, signature) == 44);
static_assert(offsetof(BoundFlashExpr, number) == 48);
static_assert(offsetof(BoundFlashExpr, bytes) == 56);
static_assert(offsetof(BoundFlashExpr, size) == 64);
static_assert(offsetof(BoundFlashExpr, children) == 72);
static_assert(offsetof(BoundFlashExpr, arity) == 80);
// The statement fields of the tipb DAGRequest, as the request carries them.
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
};
struct BoundFlashMessage
{
    void * state;
    void (*write)(void *, uint16_t code, const char * sqlstate, const char * origin, const char * text, size_t bytes);
};
struct BoundFlashPlan;
// An input column that the expression below computes in the same fragment.
// Without a plan it is a column of the host.
struct BoundFlashResult
{
    const BoundFlashPlan * plan;
    size_t index;
};
static_assert(sizeof(BoundFlashResult) == 16);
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
bool tiflash_plan_warning_bound(const BoundFlashPlan *, size_t * warnings_per_row);
void tiflash_drop_plan(BoundFlashPlan *);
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
    // of its coefficients from `first` as 32-byte two's complement words.
    void (*coefficients)(const void * values, size_t first, size_t rows, uint8_t * words);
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
// The rows of the host's page that an output kept, ascending: `rows` positions
// at `indices`, or when that is null the rows from `first` on. The host applies
// them to the columns it did not hand over.
struct BoundFlashKeptRows
{
    const uint32_t * indices;
    size_t first, rows;
};
struct BoundFlashSink
{
    void * state;
    int (*write)(void *, const BoundFlashOutput *, size_t width, BoundFlashKeptRows);
    void (*pipe)(void *, BoundFlashPipeCall);
    void (*condition)(void *, bool warning, uint16_t code, const char * state, const char * message, size_t bytes);
};
struct BoundFlashWarningBudget
{
    size_t slots, max_rows;
};
struct BoundFlashLane
{
    FlashMemory memory;
    BoundFlashSink sink;
};
struct BoundFlashFragmentPipe
{
    const BoundFlashPlan * plan;
    const BoundFlashWarningBudget * warning_budget;
    // The page columns the plan reads, in its slot order.
    const size_t * input_slots;
    size_t input_count;
    // The page columns a Projection hands on ahead of its results. A Filter
    // hands on its page.
    const size_t * carried_slots;
    size_t carried_count;
    // A LIMIT in place of a plan: the rows it passes over all lanes.
    const uint64_t * limit;
};
// The width of the host's pages, every column of which some pipe reads, and
// the columns of the last pipe's page that the host receives.
struct BoundFlashFragmentColumns
{
    size_t input_width;
    const size_t * exports;
    size_t export_count;
};
struct BoundFlashRun;
// The pipe descriptors are borrowed for compilation. Lane memory leases transfer;
// the host keeps each sink live while it drives its lane.
BoundFlashRun * tiflash_start_expression_fragment(
    const BoundFlashFragmentPipe *,
    size_t pipe_count,
    BoundFlashFragmentColumns,
    const BoundFlashLane *,
    size_t lane_count,
    BoundFlashMessage);
// Non-null page transfers its owner regardless of outcome. A null page signals EOF.
// A fragment that reads no column takes pages of none.
// A call writes at most one page of output. Returns 0 when the lane is ready for
// the next page of input, 1 for a new error, 2 when a sibling has already failed,
// 3 when the call wrote a page and the lane must be resumed before the next push.
inline constexpr int bound_flash_cancelled = 2;
inline constexpr int bound_flash_more = 3;
int tiflash_push_plan(const BoundFlashRun *, size_t task, const BoundFlashPage *, BoundFlashMessage);
// Continue after bound_flash_more, with the same results as a push. The last call
// may write no page.
int tiflash_resume_plan(const BoundFlashRun *, size_t task, BoundFlashMessage);
// A LIMIT of the run has all its rows. Signal EOF on each lane without
// offering another page.
bool tiflash_limit_satisfied(const BoundFlashRun *);
void tiflash_drop_plan_run(BoundFlashRun *);
}
