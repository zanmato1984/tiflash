#include "Gather.h"

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNothing.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Decimal.h>
#include <Common/Exception.h>
#include <Common/TiFlashException.h>
#include <Common/memcpySmall.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeNullable.h>

#include <bit>
#include <cassert>
#include <cstring>
#include <type_traits>
#include <utility>

#include "NativeBlock.h"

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

/// Call `copy` with the first row and the bits of every 64 rows that have one in `kept`.
template <typename Copy>
ALWAYS_INLINE void forEachWord(const UInt8 * kept, size_t rows, Copy && copy)
{
    size_t row = 0;
    for (; row + 64 <= rows; row += 64)
    {
        UInt64 word;
        std::memcpy(&word, kept + row / 8, sizeof(word));
        if (word)
            copy(row, word);
    }
    if (row == rows)
        return;
    UInt64 word = 0;
    std::memcpy(&word, kept + row / 8, (rows - row + 7) / 8);
    word &= (UInt64(1) << (rows - row)) - 1;
    if (word)
        copy(row, word);
}

/// Of 64 rows, those at the start or at the end are copied at once, others one by one.
template <typename T>
void keepFixed(const T * from, const UInt8 * kept, size_t rows, T * to)
{
    forEachWord(kept, rows, [&](size_t row, UInt64 word) {
        const T * values = from + row;
        const size_t count = std::popcount(word);
        if (count == 64)
            std::memcpy(static_cast<void *>(to), values, 64 * sizeof(T));
        else if (static_cast<size_t>(std::countr_one(word)) == count)
            std::memcpy(static_cast<void *>(to), values, count * sizeof(T));
        else if (static_cast<size_t>(std::countl_one(word)) == count)
            std::memcpy(static_cast<void *>(to), values + 64 - count, count * sizeof(T));
        else
        {
            for (T * out = to; word; word &= word - 1)
                *out++ = values[std::countr_zero(word)];
        }
        to += count;
    });
}

/// `ends` has the end of each row's bytes in `from`, and before it that of the row ahead.
void keepStrings(
    const UInt8 * from,
    const UInt64 * ends,
    const UInt8 * kept,
    size_t rows,
    size_t count,
    ColumnString & to)
{
    auto & offsets = to.getOffsets();
    auto & chars = to.getChars();
    offsets.resize(count);
    // As the native Filter does: the share of the bytes that the rows have, and a tenth more.
    const auto bytes = static_cast<double>(ends[rows - 1] - ends[-1]);
    const double share = static_cast<double>(count) / static_cast<double>(rows);
    chars.reserve(static_cast<size_t>(bytes * share * 1.1) + 64);
    UInt64 * out = offsets.data();
    size_t size = 0;
    forEachWord(kept, rows, [&](size_t row, UInt64 word) {
        while (word)
        {
            // The bytes of rows that follow each other are copied at once.
            const size_t first = std::countr_zero(word);
            const size_t run = std::countr_one(word >> first);
            const UInt64 * end = ends + row + first;
            const UInt64 begin = end[-1];
            for (size_t i = 0; i < run; ++i)
                *out++ = size + (end[i] - begin);
            const size_t length = end[run - 1] - begin;
            chars.resize(size + length);
            memcpySmallAllowReadWriteOverflow15(&chars[size], from + begin, length);
            size += length;
            word = first + run == 64 ? 0 : word & ~UInt64(0) << (first + run);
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

ColumnWithTypeAndName HostChunks::column(size_t position) const
{
    RUNTIME_CHECK(blocks.size() == 1, blocks.size());
    return {blocks.front().columns.at(position), types->at(position), "column"};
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

Columns HostChunks::keep(const HostRun & run, const UInt8 * kept, size_t rows) const
{
    RUNTIME_CHECK(run.chunk < blocks.size() && size_t(run.first) + run.rows <= blocks[run.chunk].rows);
    RUNTIME_CHECK(rows != 0 && rows <= run.rows, rows, run.rows);
    Columns result;
    result.reserve(types->size());
    for (size_t position = 0; position < types->size(); ++position)
        result.push_back(typed(position, keep(position, run, kept, rows)));
    return result;
}

ColumnPtr HostChunks::keep(size_t position, const HostRun & run, const UInt8 * kept, size_t rows) const
{
    const auto & column = blocks[run.chunk].columns[position];
    if (const auto * constant = typeid_cast<const ColumnConst *>(column.get()))
        return constant->cloneResized(rows);
    Column only;
    only.add(*column);
    const auto & from = only.chunks.front();
    auto values = stored(*column).values.cloneEmpty();
    bool copied = true;
    if (auto * strings = typeid_cast<ColumnString *>(values.get()))
        keepStrings(static_cast<const UInt8 *>(from.values), from.offsets + run.first, kept, run.rows, rows, *strings);
    else
        copied = FixedColumns::visit(*values, [&](auto & data) {
            using Value = std::decay_t<decltype(data[0])>;
            data.resize(rows);
            keepFixed(static_cast<const Value *>(from.values) + run.first, kept, run.rows, data.data());
        });
    if (!copied)
    {
        // A vector: its elements are an array in an array.
        IColumn::Filter mask(column->size(), 0);
        forEachWord(kept, run.rows, [&](size_t row, UInt64 word) {
            for (; word; word &= word - 1)
                mask[run.first + row + std::countr_zero(word)] = 1;
        });
        return column->filter(mask, rows);
    }
    if (!from.nulls)
        return values;
    auto nulls = ColumnUInt8::create(rows);
    keepFixed(from.nulls + run.first, kept, run.rows, nulls->getData().data());
    return ColumnNullable::create(std::move(values), std::move(nulls));
}

Columns gather(const HostTypes & types, const BoundFlashHostRows & rows)
{
    const auto from = [&](const HostChunks & chunks) {
        if (rows.kept)
        {
            RUNTIME_CHECK(rows.run_count == 1, rows.run_count);
            return chunks.keep(*rows.runs, rows.kept, rows.rows);
        }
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
/// The answer to a call of TiForth: whether `call` succeeded, or why it did not.
template <typename Call>
int answer(BoundFlashMessage message, Call && call) noexcept
{
    const auto failed = [&] {
        const auto text = getCurrentExceptionMessage(false);
        message.write(message.state, 0, "HY000", "tiflash_host_columns", text.data(), text.size());
        return 1;
    };
    try
    {
        call();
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
    return answer(message, [&] {
        const auto & types = *static_cast<const HostTypes *>(raw);
        std::vector<const HostChunks *> parts;
        for (size_t i = 0; i < count; ++i)
            parts.push_back(static_cast<const HostChunks *>(raw_parts[i]));
        auto chunks = std::make_unique<const HostChunks>(types, parts);
        const size_t bytes = chunks->chunks() * types->size() * sizeof(HostColumnChunk);
        *out = shareChunks(std::move(chunks), bytes);
    });
}

/// `columns` of `types`, new and with `rows` rows, as one chunk.
BoundFlashChunks shareColumns(const HostTypes & types, Columns columns, size_t rows)
{
    size_t bytes = 0;
    for (const auto & column : columns)
        bytes += column->allocatedBytes();
    return shareChunks(std::make_unique<const HostChunks>(types, std::move(columns), rows), bytes);
}

int gatherSource(const void * raw, BoundFlashHostRows rows, BoundFlashChunks * out, BoundFlashMessage message)
{
    return answer(message, [&] {
        const auto & types = *static_cast<const HostTypes *>(raw);
        *out = shareColumns(types, gather(types, rows), rows.rows);
    });
}

/// In a temporary file, a column is its arrays one after the other. The type of the
/// column and the number of its rows say what they are and how long.

/// Call `write` with the address and the bytes of each array of `column`.
template <typename Write>
void writeArrays(const IColumn & column, Write && write)
{
    const auto array = [&](const auto & values) {
        write(values.data(), values.size() * sizeof(values[0]));
    };
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(&column))
    {
        array(nullable->getNullMapData());
        writeArrays(nullable->getNestedColumn(), write);
    }
    else if (const auto * strings = typeid_cast<const ColumnString *>(&column))
    {
        array(strings->getOffsets());
        array(strings->getChars());
    }
    else if (const auto * vectors = typeid_cast<const ColumnArray *>(&column))
    {
        array(vectors->getOffsets());
        writeArrays(vectors->getData(), write);
    }
    else
    {
        const bool known = FixedColumns::visit(column, array) || typeid_cast<const ColumnNothing *>(&column);
        RUNTIME_CHECK_MSG(known, "TiForth cannot put a column {} into a temporary file", column.getName());
    }
}

/// Give the empty `column` its `rows` rows. `read` fills the bytes at an address.
template <typename Read>
void readArrays(IColumn & column, size_t rows, Read && read)
{
    const auto array = [&](auto & values, size_t size) {
        values.resize(size);
        read(values.data(), size * sizeof(values[0]));
    };
    if (auto * nullable = typeid_cast<ColumnNullable *>(&column))
    {
        array(nullable->getNullMapData(), rows);
        readArrays(nullable->getNestedColumn(), rows, read);
    }
    else if (auto * strings = typeid_cast<ColumnString *>(&column))
    {
        array(strings->getOffsets(), rows);
        array(strings->getChars(), rows ? strings->getOffsets().back() : 0);
    }
    else if (auto * vectors = typeid_cast<ColumnArray *>(&column))
    {
        array(vectors->getOffsets(), rows);
        readArrays(vectors->getData(), rows ? vectors->getOffsets().back() : 0, read);
    }
    else if (!FixedColumns::visit(column, [&](auto & values) { array(values, rows); }))
        column.insertManyDefaults(rows);
}

template <typename Write>
void writeRows(const void * raw, const BoundFlashHostRows & rows, Write && write)
{
    // Mostly the rows are one whole chunk, whose columns are not copied.
    for (const auto & column : gather(*static_cast<const HostTypes *>(raw), rows))
    {
        const auto full = column->convertToFullColumnIfConst();
        writeArrays(full ? *full : *column, write);
    }
}

int encodedSize(const void * raw, BoundFlashHostRows rows, size_t * out, BoundFlashMessage message)
{
    return answer(message, [&] {
        size_t all = 0;
        writeRows(raw, rows, [&](const void *, size_t bytes) { all += bytes; });
        *out = all;
    });
}

int encode(const void * raw, BoundFlashHostRows rows, BoundFlashOutputBytes out, BoundFlashMessage message)
{
    return answer(message, [&] {
        writeRows(raw, rows, [&](const void * from, size_t bytes) {
            RUNTIME_CHECK_MSG(
                out.write(out.state, static_cast<const uint8_t *>(from), bytes),
                "TiForth does not take {} bytes of a page for a temporary file",
                bytes);
        });
    });
}

int decode(const void * raw, size_t rows, BoundFlashInputBytes in, BoundFlashChunks * out, BoundFlashMessage message)
{
    return answer(message, [&] {
        const auto & types = *static_cast<const HostTypes *>(raw);
        Columns columns;
        columns.reserve(types->size());
        for (const auto & type : *types)
        {
            auto column = type->createColumn();
            readArrays(*column, rows, [&](void * to, size_t bytes) {
                RUNTIME_CHECK_MSG(
                    in.read(in.state, static_cast<uint8_t *>(to), bytes),
                    "A page of a temporary file ends before {} bytes of a column",
                    bytes);
            });
            columns.push_back(std::move(column));
        }
        *out = shareColumns(types, std::move(columns), rows);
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
        gatherSource,
        encodedSize,
        encode,
        decode};
}

int viewColumn(const void * raw, size_t column, BoundFlashPage * out, BoundFlashMessage message)
{
    return answer(message, [&] {
        auto page = std::make_unique<NativePage>();
        auto viewed = static_cast<const HostChunks *>(raw)->column(column);
        const Names names{viewed.name};
        page->block.insert(std::move(viewed));
        *out = page->describe(names);
        page.release();
    });
}
} // namespace DB::TiForthBound
