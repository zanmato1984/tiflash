#include "Gather.h"

#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Decimal.h>
#include <Common/Exception.h>
#include <Common/TiFlashException.h>
#include <Common/memcpySmall.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeNullable.h>

#include <cassert>
#include <cstring>
#include <type_traits>
#include <utility>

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

/// The rows of an index in one column. `many`: they name their chunk. `special`:
/// some are in no chunk, or in one with a single value for all its rows.
template <bool many, bool special>
struct Rows
{
    static constexpr bool is_special = special;

    const HostColumnChunk * chunks;
    HostIndex index;

    ALWAYS_INLINE bool isMissing(size_t i) const { return special && index.row[i] == HostIndex::NO_ROW; }
    ALWAYS_INLINE const HostColumnChunk & chunk(size_t i) const { return chunks[many ? index.chunk[i] : 0]; }
    ALWAYS_INLINE size_t row(size_t i) const { return special && chunk(i).constant ? 0 : index.row[i]; }
};

template <typename F>
void withRows(const HostColumnChunk * chunks, const HostIndex & index, bool special, F && f)
{
    if (index.chunk && special)
        f(Rows<true, true>{chunks, index});
    else if (index.chunk)
        f(Rows<true, false>{chunks, index});
    else if (special)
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
        if constexpr (std::decay_t<decltype(from)>::is_special)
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

/// A column of a block without what wraps its values.
struct Stored
{
    const IColumn & values;
    /// Null if no row can be NULL.
    const UInt8 * nulls;
    /// Every row has the value of row 0, the only one stored.
    bool constant;
};

Stored stored(const IColumn & column)
{
    const auto * constant = typeid_cast<const ColumnConst *>(&column);
    const auto & data = constant ? constant->getDataColumn() : column;
    const auto * nullable = typeid_cast<const ColumnNullable *>(&data);
    return {
        nullable ? nullable->getNestedColumn() : data,
        nullable ? nullable->getNullMapData().data() : nullptr,
        constant != nullptr};
}
} // namespace

void HostChunks::Column::add(const IColumn & column)
{
    const auto from = stored(column);
    auto & chunk = chunks.emplace_back();
    chunk.nulls = from.nulls;
    chunk.constant = from.constant;
    if (const auto * strings = typeid_cast<const ColumnString *>(&from.values))
    {
        chunk.values = strings->getChars().data();
        chunk.offsets = strings->getOffsets().data();
    }
    else
        FixedColumns::visit(from.values, [&](const auto & data) { chunk.values = data.data(); });
    nulls |= chunk.nulls != nullptr;
    constant |= chunk.constant;
}

HostChunks::HostChunks(HostTypes types_, Columns columns_, size_t rows)
    : types(std::move(types_))
{
    RUNTIME_CHECK(columns_.size() == types->size());
    for (size_t position = 0; position < columns_.size(); ++position)
    {
        const auto & column = *columns_[position];
        RUNTIME_CHECK(column.size() == rows);
        RUNTIME_CHECK_MSG(
            (*types)[position]->isNullable() || !stored(column).nulls,
            "TiForth host column {} is NOT NULL but its block has a null map",
            position);
    }
    blocks.push_back({std::move(columns_), rows});
}

HostChunks::HostChunks(HostTypes types_, std::span<const HostChunks * const> parts)
    : types(std::move(types_))
    , columns(types->size())
{
    for (const auto * part : parts)
    {
        RUNTIME_CHECK(part->types->size() == types->size());
        blocks.insert(blocks.end(), part->blocks.begin(), part->blocks.end());
        for (size_t position = 0; position < columns.size(); ++position)
            for (const auto & block : part->blocks)
                columns[position].add(*block.columns[position]);
    }
}

ColumnPtr HostChunks::typed(size_t position, const ColumnPtr & column) const
{ return (*types)[position]->isNullable() ? makeNullable(column) : column; }

/// A page may leave rows of this source out.
void HostChunks::checkMissing() const
{
    for (size_t position = 0; position < types->size(); ++position)
        RUNTIME_CHECK_MSG(
            (*types)[position]->isNullable(),
            "TiForth left out a row of host column {}, which is NOT NULL",
            position);
}

Columns HostChunks::gather(const HostIndex & index) const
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
        assert(index.row[i] == HostIndex::NO_ROW || (chunk < blocks.size() && index.row[i] < blocks[chunk].rows));
    }
#endif
    if (!index.chunk && !missing && index.rows)
    {
        RUNTIME_CHECK(!blocks.empty());
        UInt8 falls = index.row[index.rows - 1] >= blocks.front().rows;
        for (size_t i = 1; i < index.rows; ++i)
            falls |= index.row[i] <= index.row[i - 1];
        if (!falls)
            return filter(index);
    }

    Columns result;
    result.reserve(types->size());
    for (size_t position = 0; position < types->size(); ++position)
        result.push_back(copy(position, index, missing));
    return result;
}

/// Rows of the first block in the order they have there, as the native Filter
/// copies them.
Columns HostChunks::filter(const HostIndex & index) const
{
    const auto & block = blocks.front();
    Columns result;
    result.reserve(types->size());
    IColumn::Filter mask;
    if (index.rows < block.rows)
    {
        mask.resize_fill(block.rows, 0);
        for (size_t i = 0; i < index.rows; ++i)
            mask[index.row[i]] = 1;
    }
    for (size_t position = 0; position < types->size(); ++position)
    {
        const auto & column = block.columns[position];
        result.push_back(typed(position, mask.empty() ? column : column->filter(mask, index.rows)));
    }
    return result;
}

ColumnPtr HostChunks::copy(size_t position, const HostIndex & index, bool missing) const
{
    Column only;
    if (columns.empty())
    {
        const auto & column = blocks.front().columns[position];
        const auto * constant = typeid_cast<const ColumnConst *>(column.get());
        if (constant && !missing)
            return typed(position, constant->cloneResized(index.rows));
        only.add(*column);
    }
    const auto & from = columns.empty() ? only : columns[position];

    auto result = (*types)[position]->createColumn();
    auto * nullable = typeid_cast<ColumnNullable *>(result.get());
    auto & values = nullable ? nullable->getNestedColumn() : *result;
    withRows(from.chunks.data(), index, missing || from.constant, [&](const auto & rows) {
        if (nullable)
            gatherNulls(rows, from.nulls, nullable->getNullMapData());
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
                values.insertFrom(stored(*block.columns[position]).values, rows.row(i));
            }
        }
    });
    return result;
}

Columns HostChunks::gather(std::span<const HostRun> runs) const
{
    size_t rows = 0;
    for (const auto & run : runs)
    {
        rows += run.rows;
        if (run.chunk == HostRun::NO_CHUNK)
            checkMissing();
        else
            RUNTIME_CHECK(run.chunk < blocks.size() && size_t(run.first) + run.rows <= blocks[run.chunk].rows);
    }
    Columns result;
    result.reserve(types->size());
    for (size_t position = 0; position < types->size(); ++position)
        result.push_back(copy(position, runs, rows));
    return result;
}

ColumnPtr HostChunks::copy(size_t position, std::span<const HostRun> runs, size_t rows) const
{
    if (runs.size() == 1 && runs[0].chunk != HostRun::NO_CHUNK)
    {
        const auto & block = blocks[runs[0].chunk];
        const auto & column = block.columns[position];
        return typed(position, rows == block.rows ? column : column->cut(runs[0].first, rows));
    }
    auto result = (*types)[position]->createColumn();
    auto * nullable = typeid_cast<ColumnNullable *>(result.get());
    auto & values = nullable ? nullable->getNestedColumn() : *result;
    values.reserve(rows);
    if (nullable)
        nullable->getNullMapData().reserve(rows);
    for (const auto & run : runs)
    {
        if (run.chunk == HostRun::NO_CHUNK)
        {
            result->insertManyDefaults(run.rows);
            continue;
        }
        const auto from = stored(*blocks[run.chunk].columns[position]);
        if (from.constant)
            values.insertManyFrom(from.values, 0, run.rows);
        else
            values.insertRangeFrom(from.values, run.first, run.rows);
        if (!nullable)
            continue;
        auto & map = nullable->getNullMapData();
        if (from.nulls && !from.constant)
            map.insert(from.nulls + run.first, from.nulls + run.first + run.rows);
        else
            map.resize_fill(map.size() + run.rows, from.nulls ? from.nulls[0] : 0);
    }
    return result;
}

Columns gather(const HostTypes & types, const BoundFlashHostRows & rows)
{
    const auto from = [&](const HostChunks & chunks) {
        return rows.row ? chunks.gather(HostIndex{rows.chunk, rows.row, rows.rows})
                        : chunks.gather(std::span(rows.runs, rows.run_count));
    };
    if (rows.chunks)
        return from(*static_cast<const HostChunks *>(rows.chunks));
    return from(HostChunks(types, std::span<const HostChunks * const>{}));
}

BoundFlashChunks shareChunks(std::unique_ptr<const HostChunks> chunks, size_t bytes)
{
    return {chunks.release(), bytes, [](const void * raw) { delete static_cast<const HostChunks *>(raw); }};
}

namespace
{
/// The answer to a call of TiForth: the chunks that `make` returns, or why there
/// are none.
template <typename Make>
int answer(BoundFlashChunks * out, BoundFlashMessage message, Make && make) noexcept
{
    const auto failed = [&] {
        const auto text = getCurrentExceptionMessage(false);
        message.write(message.state, 0, "HY000", "tiflash_host_columns", text.data(), text.size());
        return 1;
    };
    try
    {
        *out = make();
        return 0;
    }
    catch (const TiFlashException & error)
    {
        return error.getError().is(Errors::Coprocessor::MemoryLimitExceeded) ? 2 : failed();
    }
    catch (...)
    {
        return failed();
    }
}

int list(
    const void * raw,
    const void * const * raw_parts,
    size_t count,
    BoundFlashChunks * out,
    BoundFlashMessage message)
{
    return answer(out, message, [&] {
        const auto & types = *static_cast<const HostTypes *>(raw);
        std::vector<const HostChunks *> parts;
        for (size_t i = 0; i < count; ++i)
            parts.push_back(static_cast<const HostChunks *>(raw_parts[i]));
        auto chunks = std::make_unique<const HostChunks>(types, parts);
        const size_t bytes = chunks->chunks() * types->size() * sizeof(HostColumnChunk);
        return shareChunks(std::move(chunks), bytes);
    });
}

int gatherSource(const void * raw, BoundFlashHostRows rows, BoundFlashChunks * out, BoundFlashMessage message)
{
    return answer(out, message, [&] {
        const auto & types = *static_cast<const HostTypes *>(raw);
        auto columns = gather(types, rows);
        size_t bytes = 0;
        for (const auto & column : columns)
            bytes += column->allocatedBytes();
        return shareChunks(std::make_unique<const HostChunks>(types, std::move(columns), rows.rows), bytes);
    });
}
} // namespace

BoundFlashSource makeSource(HostTypes types, bool nullable)
{
    return {
        new HostTypes(std::move(types)),
        nullable,
        [](void * raw) { delete static_cast<HostTypes *>(raw); },
        list,
        gatherSource};
}
} // namespace DB::TiForthBound
