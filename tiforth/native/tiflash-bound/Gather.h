#pragma once

#include <Columns/IColumn.h>
#include <Core/ColumnWithTypeAndName.h>
#include <DataTypes/IDataType.h>

#include <limits>
#include <memory>
#include <span>
#include <vector>

#include "BoundBridge.h"

namespace DB::TiForthBound
{
// Rows of a source's blocks in the order of a page. TiForth names them in one of
// two forms (`RowMap` in tiforth-types/src/host_rows.rs).

/// Consecutive rows of one block.
using HostRun = BoundFlashHostRun;

/// Each row by its block and its row in it.
struct HostIndex
{
    /// The row is in no block: every column is NULL, and its `chunk` means nothing.
    static constexpr UInt32 NO_ROW = std::numeric_limits<UInt32>::max();
    /// Null if every row is in the first block.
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
    /// Every row of the block has the value of row 0.
    bool constant = false;
};

/// The types of the gathered columns of a source. One may be Nullable where the
/// column of a block is not, for a source that an outer join or an Expand can
/// leave out.
using HostTypes = std::shared_ptr<const DataTypes>;

/// Blocks of one source, whose rows TiForth names. Immutable: any thread may
/// gather from it.
class HostChunks
{
public:
    /// The columns of one block of `rows` rows, in the order of `types`.
    HostChunks(HostTypes types, Columns columns, size_t rows);
    /// All chunks of `parts`, in order. Copies no value. Finding the arrays of
    /// each column is done once, here, not for each page that is copied out.
    HostChunks(HostTypes types, std::span<const HostChunks * const> parts);

    size_t chunks() const { return blocks.size(); }
    /// A column of the only block.
    ColumnWithTypeAndName column(size_t position) const;

    /// The named rows in columns of the source's types. All rows of one block are
    /// its columns, not a copy. A column with one value for a whole block stays
    /// such a column when every row is in that block.
    Columns gather(std::span<const HostRun> runs) const;
    Columns gather(const HostIndex & index) const;
    /// The rows of `run` whose bit is set in `kept`, which are `rows`.
    Columns keep(const HostRun & run, const UInt8 * kept, size_t rows) const;

private:
    struct Chunk
    {
        Columns columns;
        size_t rows;
    };
    struct Column
    {
        /// One for each block.
        std::vector<HostColumnChunk> chunks;
        /// Some block has a null map.
        bool nulls = false;
        /// Some block has one value for all its rows.
        bool constant = false;

        void add(const IColumn & column);
    };

    /// `column` in its type of the source.
    ColumnPtr typed(size_t position, const ColumnPtr & column) const;
    void checkMissing() const;
    Columns filter(const HostIndex & index) const;
    ColumnPtr copy(size_t position, const HostIndex & index, bool missing) const;
    ColumnPtr copy(size_t position, std::span<const HostRun> runs, size_t rows) const;
    ColumnPtr keep(size_t position, const HostRun & run, const UInt8 * kept, size_t rows) const;

    HostTypes types;
    std::vector<Chunk> blocks;
    /// The arrays of each column, for a list.
    std::vector<Column> columns;
};

/// The rows of `rows` in columns of `types`.
Columns gather(const HostTypes & types, const BoundFlashHostRows & rows);

/// `chunks` for TiForth, which owns it. They hold `bytes` bytes.
BoundFlashChunks shareChunks(std::unique_ptr<const HostChunks> chunks, size_t bytes);

/// A source with columns of `types` for TiForth, which owns it. `nullable` says
/// whether TiForth can leave its rows out.
BoundFlashSource makeSource(HostTypes types, bool nullable);

/// `BoundFlashFragmentColumns::view` for the chunks of any source.
int viewColumn(const void * chunks, size_t column, BoundFlashPage *, BoundFlashMessage);
} // namespace DB::TiForthBound
