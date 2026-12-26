#pragma once

#include <cstddef>
#include <cstdint>

// Temporary files that spilling operators share, for bridge/src/spill.rs. The
// bridge owns every buffer and knows which pages form a run. TiFlash compresses
// single pages into frames and stores frames in encrypted, limited files; it
// does not know what a page holds.
//
// All callbacks are noexcept. A nonzero status is a failure, and `files` keeps
// the first exception. Only `append` and `read` wait for a disk, so only an I/O
// thread may call them. Any thread may call the others at any time.
extern "C" {
// A piece of one file that holds whole frames. The file stays until every
// extent in it is released.
struct FlashSpillExtent
{
    void * file;
    uint64_t begin;
    uint64_t end;
};
struct FlashSpillFiles
{
    void * files;
    // How much read-ahead all readers together may keep. 0 sets no limit.
    uint64_t max_read_ahead_bytes;
    // The largest frame that a page of this size can need. Pages have at most
    // 1 GiB.
    int32_t (*frame_bound)(void *, size_t page_bytes, size_t * frame_bytes);
    // Compress one nonempty page into `frame`, which has room for its bound.
    int32_t (*compress)(void *, const uint8_t * page, size_t page_bytes, uint8_t * frame, size_t * frame_bytes);
    // Read the sizes of a frame and of its page from the frame's first
    // FLASH_SPILL_FRAME_HEADER bytes.
    int32_t (*frame_sizes)(void *, const uint8_t * header, size_t * frame_bytes, size_t * page_bytes);
    int32_t (*decompress)(void *, const uint8_t * frame, size_t frame_bytes, uint8_t * page, size_t page_bytes);
    // Store whole frames in one piece. Encryption overwrites the buffer. `rows`
    // and `page_bytes` count what the frames hold before compression; they
    // decide when a file is full.
    int32_t (
        *append)(void *, uint8_t * frames, size_t bytes, uint64_t rows, uint64_t page_bytes, FlashSpillExtent * out);
    int32_t (*read)(void *, void * file, uint64_t offset, uint8_t * out, size_t bytes);
    void (*release_extent)(void *, void * file);
    // The bridge will not use `files` again. Every extent was released before.
    void (*release)(void *);
};
}

inline constexpr size_t FLASH_SPILL_FRAME_HEADER = 25;
