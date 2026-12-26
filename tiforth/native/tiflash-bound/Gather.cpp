#include "Gather.h"

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Decimal.h>
#include <Common/Exception.h>
#include <Common/memcpySmall.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeNullable.h>

#include <cassert>
#include <cstring>
#include <type_traits>

namespace DB::TiForthBound
{
namespace
{
/// How far ahead of a copy its value is prefetched. The rows of a join's page are
/// anywhere in the build side, so each value is a cache miss of its own. The
/// distance is that of the native hash join (`join_v2_probe_prefetch_step`).
constexpr size_t PREFETCH_ROWS = 16;

/// Call `copy` for every row, and `prefetch` for the row that far ahead.
template <typename Prefetch, typename Copy>
ALWAYS_INLINE void forEachRow(size_t rows, Prefetch && prefetch, Copy && copy)
{
    size_t row = 0;
    for (; row + PREFETCH_ROWS < rows; ++row)
    {
        prefetch(row + PREFETCH_ROWS);
        copy(row);
    }
    for (; row < rows; ++row)
        copy(row);
}

/// The rows of an index in one column. `many`: they name their chunk. `missing`:
/// some are in no chunk.
template <bool many, bool missing>
struct Rows
{
    static constexpr bool has_missing = missing;

    const HostColumnChunk * chunks;
    HostIndex index;

    ALWAYS_INLINE bool isMissing(size_t i) const { return missing && index.row[i] == HostIndex::NO_ROW; }
    ALWAYS_INLINE const HostColumnChunk & chunk(size_t i) const { return chunks[many ? index.chunk[i] : 0]; }
    ALWAYS_INLINE size_t row(size_t i) const { return index.row[i]; }
};

template <typename F>
void withRows(const HostColumnChunk * chunks, const HostIndex & index, bool missing, F && f)
{
    if (index.chunk && missing)
        f(Rows<true, true>{chunks, index});
    else if (index.chunk)
        f(Rows<true, false>{chunks, index});
    else if (missing)
        f(Rows<false, true>{chunks, index});
    else
        f(Rows<false, false>{chunks, index});
}

template <typename... Columns>
struct ColumnTypes
{
    /// Call `f` with the element array of `column`, if it is one of these types.
    template <typename Column, typename F>
    static bool visit(Column & column, F && f)
    { return (visitOne<std::conditional_t<std::is_const_v<Column>, const Columns, Columns>>(column, f) || ...); }

private:
    template <typename Typed, typename Column, typename F>
    static bool visitOne(Column & column, F && f)
    {
        auto * typed = typeid_cast<Typed *>(&column);
        if (typed)
            f(typed->getData());
        return typed != nullptr;
    }
};

/// Columns that are an array of values of one width. DATE, DATETIME, TIME, ENUM
/// and YEAR are stored as integers.
using FixedColumns = ColumnTypes<
    ColumnUInt8,
    ColumnUInt16,
    ColumnUInt32,
    ColumnUInt64,
    ColumnInt8,
    ColumnInt16,
    ColumnInt32,
    ColumnInt64,
    ColumnFloat32,
    ColumnFloat64,
    ColumnDecimal<Decimal32>,
    ColumnDecimal<Decimal64>,
    ColumnDecimal<Decimal128>,
    ColumnDecimal<Decimal256>>;

template <typename T>
void gatherFixed(const auto & from, T * to)
{
    // A Decimal256 of zero bytes is not zero, so a missing row copies a value too.
    const T none{};
    forEachRow(
        from.index.rows,
        [&](size_t i) {
            if (!from.isMissing(i))
                __builtin_prefetch(static_cast<const T *>(from.chunk(i).values) + from.row(i));
        },
        [&](size_t i) {
            const T * value = from.isMissing(i) ? &none : static_cast<const T *>(from.chunk(i).values) + from.row(i);
            std::memcpy(static_cast<void *>(to + i), value, sizeof(T));
        });
}

void gatherStrings(const auto & from, ColumnString & to)
{
    // A string is never empty: it ends with a zero byte. Copies are 16 bytes wide.
    static constexpr UInt8 NONE[16] = {};
    const size_t rows = from.index.rows;
    auto & offsets = to.getOffsets();
    offsets.resize(rows);
    PaddedPODArray<const UInt8 *> strings(rows);
    UInt64 size = 0;
    forEachRow(
        rows,
        [&](size_t i) {
            if (!from.isMissing(i))
                __builtin_prefetch(from.chunk(i).offsets + from.row(i));
        },
        [&](size_t i) {
            if (from.isMissing(i))
            {
                strings[i] = NONE;
                size += 1;
            }
            else
            {
                const auto & chunk = from.chunk(i);
                // The offset before the first is zero: PODArray pads its left side.
                const UInt64 * end = chunk.offsets + from.row(i);
                strings[i] = static_cast<const UInt8 *>(chunk.values) + end[-1];
                size += end[0] - end[-1];
            }
            offsets[i] = size;
        });
    auto & chars = to.getChars();
    chars.resize(size);
    forEachRow(
        rows,
        [&](size_t i) { __builtin_prefetch(strings[i]); },
        [&](size_t i) {
            const UInt64 begin = offsets[i - 1];
            memcpySmallAllowReadWriteOverflow15(&chars[begin], strings[i], offsets[i] - begin);
        });
}

void gatherNulls(const auto & from, bool nulls, NullMap & to)
{
    const size_t rows = from.index.rows;
    if (!nulls)
    {
        to.resize_fill_zero(rows);
        if constexpr (std::decay_t<decltype(from)>::has_missing)
        {
            for (size_t i = 0; i < rows; ++i)
                to[i] = from.isMissing(i);
        }
        return;
    }
    to.resize(rows);
    forEachRow(
        rows,
        [&](size_t i) {
            if (from.isMissing(i))
                return;
            if (const UInt8 * map = from.chunk(i).nulls)
                __builtin_prefetch(map + from.row(i));
        },
        [&](size_t i) {
            if (from.isMissing(i))
                to[i] = 1;
            else
            {
                const UInt8 * map = from.chunk(i).nulls;
                to[i] = map ? map[from.row(i)] : 0;
            }
        });
}

/// The values of a column, without its null map.
const IColumn & valuesOf(const IColumn & column)
{
    const auto * nullable = typeid_cast<const ColumnNullable *>(&column);
    return nullable ? nullable->getNestedColumn() : column;
}
} // namespace

HostChunks::HostChunks(const Block & header_, Block block)
    : header(header_.cloneEmpty())
{
    Block ordered;
    for (const auto & wanted : header)
    {
        auto column = block.getByName(wanted.name);
        RUNTIME_CHECK(removeNullable(column.type)->equals(*removeNullable(wanted.type)), column.type->getName());
        RUNTIME_CHECK(wanted.type->isNullable() || !column.type->isNullable(), column.name);
        // As the native join does with the blocks it keeps.
        if (ColumnPtr full = column.column->convertToFullColumnIfConst())
            column.column = full;

        HostColumnChunk chunk;
        const auto & values = valuesOf(*column.column);
        if (const auto * nullable = typeid_cast<const ColumnNullable *>(column.column.get()))
            chunk.nulls = nullable->getNullMapData().data();
        if (const auto * string = typeid_cast<const ColumnString *>(&values))
        {
            chunk.values = string->getChars().data();
            chunk.offsets = string->getOffsets().data();
        }
        else
            FixedColumns::visit(values, [&](const auto & data) { chunk.values = data.data(); });
        columns.push_back({{chunk}, chunk.nulls != nullptr});
        ordered.insert(std::move(column));
    }
    blocks.push_back(std::move(ordered));
}

HostChunks::HostChunks(const Block & header_, const std::vector<std::shared_ptr<const HostChunks>> & parts)
    : header(header_.cloneEmpty())
    , columns(header.columns())
{
    for (const auto & part : parts)
    {
        assertBlocksHaveEqualStructure(part->header, header, "TiForth host rows");
        blocks.insert(blocks.end(), part->blocks.begin(), part->blocks.end());
        for (size_t i = 0; i < columns.size(); ++i)
        {
            const auto & column = part->columns[i];
            columns[i].chunks.insert(columns[i].chunks.end(), column.chunks.begin(), column.chunks.end());
            columns[i].nulls |= column.nulls;
        }
    }
}

/// A page may leave rows of this source out.
void HostChunks::checkMissing() const
{
    for (const auto & column : header)
        RUNTIME_CHECK_MSG(column.type->isNullable(), "TiForth left out a row of {}, which is NOT NULL", column.name);
}

Block HostChunks::gather(const HostIndex & index) const
{
    UInt8 missing = 0;
    for (size_t i = 0; i < index.rows; ++i)
        missing |= index.row[i] == HostIndex::NO_ROW;
    if (missing)
        checkMissing();
#ifndef NDEBUG
    for (size_t i = 0; i < index.rows; ++i)
    {
        const size_t chunk = index.chunk ? index.chunk[i] : 0;
        assert(index.row[i] == HostIndex::NO_ROW || (chunk < blocks.size() && index.row[i] < blocks[chunk].rows()));
    }
#endif

    auto result = header.cloneEmptyColumns();
    for (size_t position = 0; position < result.size(); ++position)
    {
        const auto & column = columns[position];
        auto * nullable = typeid_cast<ColumnNullable *>(result[position].get());
        auto & values = nullable ? nullable->getNestedColumn() : *result[position];
        withRows(column.chunks.data(), index, missing, [&](const auto & rows) {
            if (nullable)
                gatherNulls(rows, column.nulls, nullable->getNullMapData());
            if (auto * strings = typeid_cast<ColumnString *>(&values))
                return gatherStrings(rows, *strings);
            const bool fixed = FixedColumns::visit(values, [&](auto & data) {
                data.resize(index.rows);
                gatherFixed(rows, data.data());
            });
            if (fixed)
                return;
            // A vector: its elements are an array in an array.
            values.reserve(index.rows);
            for (size_t i = 0; i < index.rows; ++i)
            {
                if (rows.isMissing(i))
                    values.insertDefault();
                else
                {
                    const auto & block = blocks[index.chunk ? index.chunk[i] : 0];
                    values.insertFrom(valuesOf(*block.getByPosition(position).column), rows.row(i));
                }
            }
        });
    }
    return header.cloneWithColumns(std::move(result));
}

Block HostChunks::gather(std::span<const HostRun> runs) const
{
    size_t rows = 0;
    for (const auto & run : runs)
    {
        rows += run.rows;
        if (run.chunk == HostRun::NO_CHUNK)
            checkMissing();
        else
            RUNTIME_CHECK(run.chunk < blocks.size() && size_t(run.first) + run.rows <= blocks[run.chunk].rows());
    }
    if (runs.size() == 1 && runs[0].chunk != HostRun::NO_CHUNK && rows == blocks[runs[0].chunk].rows())
    {
        Columns whole;
        for (size_t position = 0; position < header.columns(); ++position)
        {
            const auto & column = blocks[runs[0].chunk].getByPosition(position).column;
            whole.push_back(header.getByPosition(position).type->isNullable() ? makeNullable(column) : column);
        }
        return header.cloneWithColumns(std::move(whole));
    }

    auto result = header.cloneEmptyColumns();
    for (size_t position = 0; position < result.size(); ++position)
    {
        auto * nullable = typeid_cast<ColumnNullable *>(result[position].get());
        auto & values = nullable ? nullable->getNestedColumn() : *result[position];
        values.reserve(rows);
        if (nullable)
            nullable->getNullMapData().reserve(rows);
        for (const auto & run : runs)
        {
            if (run.chunk == HostRun::NO_CHUNK)
            {
                result[position]->insertManyDefaults(run.rows);
                continue;
            }
            const auto & column = *blocks[run.chunk].getByPosition(position).column;
            values.insertRangeFrom(valuesOf(column), run.first, run.rows);
            if (!nullable)
                continue;
            auto & map = nullable->getNullMapData();
            if (const UInt8 * nulls = columns[position].chunks[run.chunk].nulls)
                map.insert(nulls + run.first, nulls + run.first + run.rows);
            else
                map.resize_fill_zero(map.size() + run.rows);
        }
    }
    return header.cloneWithColumns(std::move(result));
}
} // namespace DB::TiForthBound
