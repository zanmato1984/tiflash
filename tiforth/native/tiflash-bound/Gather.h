#pragma once

#include <Core/Block.h>

#include <limits>
#include <memory>
#include <span>
#include <vector>

namespace DB::TiForthBound
{
// Rows of a list of blocks in the order of a page. TiForth names them in one of
// two forms (`RowMap` in tiforth-types/src/host_rows.rs).

/// Consecutive rows of one block.
struct HostRun
{
    /// The rows are in no block: every column is NULL.
    static constexpr UInt32 NO_CHUNK = std::numeric_limits<UInt32>::max();
    UInt32 chunk;
    UInt32 first;
    UInt32 rows;
};

/// Each row by its block and its row in it.
struct HostIndex
{
    /// The row is in no block: every column is NULL, and its `chunk` means nothing.
    static constexpr UInt32 NO_ROW = std::numeric_limits<UInt32>::max();
    /// Null if every row is in the only block.
    const UInt32 * chunk;
    const UInt32 * row;
    size_t rows;
};

/// Where the values of one column of one block are.
struct HostColumnChunk
{
    /// The element array, or the bytes of the strings.
    const void * values = nullptr;
    /// The end of each string, as in ColumnString. Null for other columns.
    const UInt64 * offsets = nullptr;
    /// Null if no row can be NULL.
    const UInt8 * nulls = nullptr;
};

/// Blocks with the same columns, whose rows TiForth names. Finding the arrays of
/// each column is done once, here, not for each page that is copied out.
/// Immutable: any thread may gather from it.
class HostChunks
{
public:
    /// `header` has the name and the type of every gathered column. A type may be
    /// Nullable where the block's is not, for a source that an outer join or an
    /// Expand can leave out.
    HostChunks(const Block & header, Block block);
    /// All chunks of `parts`, in order. Copies no value.
    HostChunks(const Block & header, const std::vector<std::shared_ptr<const HostChunks>> & parts);

    size_t chunks() const { return blocks.size(); }

    /// The named rows in columns of the header's types. One run over a whole block
    /// is that block's columns, not a copy.
    Block gather(std::span<const HostRun> runs) const;
    Block gather(const HostIndex & index) const;

private:
    struct Column
    {
        /// One for each block.
        std::vector<HostColumnChunk> chunks;
        /// Some block has a null map.
        bool nulls = false;
    };

    void checkMissing() const;

    Block header;
    /// Its columns in the header's order, none of them constant.
    std::vector<Block> blocks;
    std::vector<Column> columns;
};
} // namespace DB::TiForthBound
