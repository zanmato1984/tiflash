#pragma once

#include "../../projection/tiflash/ProjectionBridge.h"
#include "../../tiflash/BridgeFailure.h"

// Private host adaptation of ColumnString. Each native offset includes one trailing NUL.
// A constant uses one physical value. Pointers are borrowed only during the synchronous call.
struct LocatePage
{
    const uint8_t * chars;
    const uint64_t * ends;
    const uint8_t * nulls;
    size_t bytes, physical_rows, rows;
    bool constant; // A dense one-row column is still dense.
};
// The physical constant owns arbitrary native octets. Binding takes the retained column lease.
struct LocateLiteral
{
    const uint8_t * data;
    size_t size;
    void * owner;
    void (*drop)(void *);
};
struct LocateDispatch
{
    size_t logical_rows, physical_rows;
    bool scalar;
    size_t physical_nulls, payload_bytes, first_slot, last_slot;
};
struct LocateTrace
{
    size_t pipe_calls, sink_pages;
    LocateDispatch dispatch;
    size_t overload_calls[2];
    size_t bound_projection;
    size_t bound_calls[2];
    size_t task_state;
};
// The sink borrows physical result slots and their validity for this call only.
using LocateEmit = int (*)(void *, const int64_t *, const uint8_t *, size_t offset, size_t physical, size_t rows);
struct LocateDualPage
{
    LocatePage strings[2];
    const int32_t * starts;
    const uint8_t * start_nulls;
};
struct LocateColumnResult
{
    const int64_t * values;
    const uint8_t * validity;
    size_t offset;
};
using LocateDualEmit = int (*)(void *, const LocateColumnResult *, size_t rows);
extern "C" {
struct FlashLocate;
struct FlashDualBinding;
FlashLocate * flash_locate_bind(LocateLiteral literal, int32_t collation, FlashMemory memory, bool tracing);
FlashDualBinding * flash_locate_dual_bind(int32_t collation);
void flash_locate_dual_drop(FlashDualBinding *);
FlashLocate * flash_locate_dual_start(const FlashDualBinding *, FlashMemory, bool tracing);
// Both nexts return 0 for a page and 1 for EOF; 2 is a failure that leaves its reason (BridgeFailure.h).
int flash_locate_next(FlashLocate *, const LocatePage *, void *, LocateEmit, LocateTrace *);
int flash_locate_dual_next(FlashLocate *, const LocateDualPage *, void *, LocateDualEmit, LocateTrace *);
void flash_locate_drop(FlashLocate *);
}
