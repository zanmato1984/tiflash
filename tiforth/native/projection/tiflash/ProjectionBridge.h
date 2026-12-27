#pragma once

// Private to the TiFlash experiment. All lengths count elements. The synchronous
// DOP-1 fragment calls read/accept on the current next() caller. The host may
// hand the stream to another thread between exclusive, synchronized calls.
#include <cstddef>
#include <cstdint>

extern "C" {
enum FlashFieldKind : uint8_t
{
    FlashSigned,
    FlashBoolean,
    FlashUnsigned
};

struct FlashField
{
    const char * name;
    size_t node;
    uint8_t kind, nullable;
    int32_t display_width = -1;
};

enum FlashOp : uint8_t
{
    FlashLess,
    FlashAnd,
    FlashGreater
};
struct FlashCall
{
    uint8_t op;
    size_t left, right;
};

struct FlashColumn
{
    const void * values;
    const uint8_t * null_map; // TiFlash: one byte per row, nonzero means NULL
};

struct FlashInput
{
    const FlashColumn * columns;
    size_t width, rows;
    void * owner; // transferred exactly once on a successful read
    void (*release)(void *);
};

struct FlashResult
{
    size_t input_slot; // a retained original Arrow array, or SIZE_MAX for Boolean
    const uint8_t * values;
    const uint8_t * validity;
    size_t value_bit_offset, validity_bit_offset;
};

struct FlashTerminals
{
    void * stream; // borrowed exclusively until the fragment is dropped
    int (*read)(void *, FlashInput *); // 0 page, 1 EOF, 2 native error
    int (*accept)(void *, const FlashResult *, size_t width, size_t rows);
};

struct FlashMemory
{
    void * account; // transferred at bind, including on failure
    int (*alloc)(void *, size_t size, size_t align, size_t charge, void **);
    void (*free)(void *, void *, size_t size, size_t charge);
    void (*drop)(void *);
};

struct FlashCounts
{
    size_t pipe_calls, sink_pages, borrowed_columns, reused_columns;
};

struct FlashProjection;
FlashProjection * flash_projection_bind(
    const FlashField *,
    size_t,
    const FlashCall *,
    size_t,
    const FlashField *,
    size_t,
    FlashTerminals,
    FlashMemory);
int flash_projection_next(FlashProjection *, FlashCounts *); // 0 page, 1 EOF, 2 error
void flash_projection_drop(FlashProjection *);
}
