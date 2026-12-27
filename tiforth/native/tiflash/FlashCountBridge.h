#pragma once

#include <stddef.h>
#include <stdint.h>

// Private, link-time interface for this fixed experiment. All callbacks are noexcept.
// run consumes the two owned handles even on failure. Input points at immutable,
// nonempty, aligned Int64 column storage valid until release_owner. The host service
// remains live until all successful grants have been returned, including escaped slices.
extern "C" {
struct FlashCountInput
{
    const int64_t * keys;
    size_t length;
    void * owner;
    void (*release_owner)(void *);
};
struct FlashCountHost
{
    void * origin;
    // 0 transfers exclusive writable aligned storage, 1 is a native quota refusal,
    // 2 is a backing allocation failure. Charge includes padding and declared overhead.
    int32_t (*allocate)(void *, size_t bytes, size_t alignment, size_t charge, uint16_t version, uint16_t site, void ** out);
    void (*release)(void *, void * data, size_t bytes, size_t charge, uint16_t version, uint16_t site);
    void (*release_origin)(void *);
};
struct FlashCountSink
{
    void * context;
    // Synchronous borrowed page; return zero on acceptance.
    int32_t (*accept)(void *, const int64_t * keys, const int64_t * counts, size_t rows);
};
struct FlashCountRun
{
    size_t merge_calls;
    size_t source_calls;
    // True when the built Arrow array's first values address equals the supplied C++ pointer.
    uint8_t borrowed_input;
    void * slice;
};
// DOP 1, up to 64 groups/page, overhead 0. Optionally retain a one-row slice of the
// first actual output page. On success only, ownership transfers through out->slice.
// 0 success, 1 host quota refusal, 2 other failure. No fallback.
int32_t flash_count_run(FlashCountInput, FlashCountHost, FlashCountSink, uint8_t retain_first, FlashCountRun * out);
// The handle can be read and destroyed on a different thread after run returns.
int32_t flash_count_slice_read(const void * slice, int64_t * key, int64_t * count);
void flash_count_slice_drop(void * slice);
}
