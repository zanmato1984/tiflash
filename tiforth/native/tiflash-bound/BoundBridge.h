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
struct BoundFlashArray
{
    const void * values; // primitive, civil, binary, or vector element values
    const int32_t * offsets; // Arrow binary byte or vector element offsets
    const uint8_t * nulls; // TiFlash null map, one byte per row
    size_t bytes;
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
    uint32_t kind; // 0 signed, 1 unsigned, 2 Boolean, 3 Float64, 4 bytes, 5 DATETIME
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
