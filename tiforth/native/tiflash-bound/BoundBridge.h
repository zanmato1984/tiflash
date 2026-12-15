#pragma once

#include "../projection/tiflash/ProjectionBridge.h"

extern "C" {
// The TiFlash physical planner supplies the resolved tipb FieldType and
// postorder expression tree. Names and all temporary slices are borrowed
// only while binding. Column references are physical input offsets.
struct BoundFlashType
{
    int32_t tp, flags, width, decimal, collate, array;
};
struct BoundFlashExpr
{
    BoundFlashType type;
    uint32_t tag;
    uint64_t number;
    const uint8_t * bytes;
    size_t size;
    const char * signature;
    const char * storage_charset;
    const size_t * children;
    size_t arity;
};
struct BoundFlashMessage
{
    void * state;
    void (*write)(void *, uint16_t code, const char * sqlstate, const char * origin, const char * text, size_t bytes);
};
struct BoundFlashPlan;
// Whether the shared mapping lets TiForth produce a call result of this
// declaration. Go rewrites FLOAT and DOUBLE (M,D), UNSIGNED FLOAT and DOUBLE
// and DECIMAL UNSIGNED values it produces, so these are not admitted.
bool tiflash_admits_result(const BoundFlashType *);
BoundFlashPlan * tiflash_bind_plan(
    const BoundFlashType *,
    size_t width,
    const BoundFlashExpr *,
    size_t nodes,
    const size_t * outputs,
    size_t count,
    bool filter,
    uint64_t sql_mode,
    uint64_t flags,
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
struct BoundFlashArray
{
    const void * values; // primitive, civil, binary, or vector element values
    const int32_t * offsets; // Arrow binary byte or vector element offsets
    const uint8_t * nulls; // TiFlash null map, one byte per row
    size_t bytes;
    uint32_t integer; // BoundFlashInteger carrier of an integer column
};
struct BoundFlashPage
{
    const BoundFlashArray * columns;
    size_t width, rows;
    void * owner;
    void (*release)(void *);
};
struct BoundFlashOutput
{
    // 0 Int64, 1 UInt64, 2 Boolean, 3 Float64, 4 bytes, 5 DATETIME, then the
    // narrower declared integer widths: 6 Int8, 7 Int16, 8 Int32, 9 UInt8,
    // 10 UInt16, 11 UInt32.
    uint32_t kind;
    const void * values;
    const int32_t * offsets;
    const uint8_t * validity;
    size_t bit_offset, valid_offset;
};
struct BoundFlashSink
{
    void * state;
    int (*write)(void *, const BoundFlashOutput *, size_t width, size_t rows);
    void (*pipe)(void *);
    void (*condition)(void *, bool warning, uint16_t code, const char * state, const char * message, size_t bytes);
};
struct BoundFlashWarningBudget
{
    size_t slots, max_rows;
};
struct BoundFlashTask;
BoundFlashTask * tiflash_start_plan(
    const BoundFlashPlan *, const BoundFlashWarningBudget *, FlashMemory, BoundFlashSink, BoundFlashMessage);
// Non-null page transfers its owner regardless of outcome. A null page signals EOF.
int tiflash_push_plan(BoundFlashTask *, const BoundFlashPage *, BoundFlashMessage);
void tiflash_drop_task(BoundFlashTask *);
}
