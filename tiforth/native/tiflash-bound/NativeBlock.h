#pragma once

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Decimal.h>
#include <Common/memcpySmall.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeDecimal.h>
#include <DataTypes/DataTypeNullable.h>
#include <TiDB/Collation/Collator.h>
#include <city.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>

#include "BoundBridge.h"
#include "Boundary.h"

namespace DB::TiForthBound
{
// TiFlash's own integer buffer. TiForth imports it in place (#bootstrap:#130).
template <typename T>
const void * borrowIntegers(const IColumn & col)
{ return typeid_cast<const ColumnVector<T> &>(col).getData().data(); }

template <typename T>
void borrowDecimals(const IColumn & col, BoundFlashDecimal carrier, BoundFlashArray & array)
{
    array.values = typeid_cast<const ColumnDecimal<T> &>(col).getData().data();
    array.decimal = carrier;
}

// TiFlash's coefficients from `first` as little-endian two's complement words.
// Int256 has its sign apart from 256 bits, so a magnitude of 2^255 or more can
// have none: its words are another number's, and the result is false.
inline bool decimal256Words(const void * values, size_t first, size_t rows, UInt8 * words)
{
    constexpr size_t word_bytes = 32;
    const auto * data = static_cast<const Decimal256 *>(values) + first;
    bool fits = true;
    for (size_t row = 0; row < rows; ++row)
    {
        const auto & coefficient = data[row].value;
        const bool negative = coefficient < 0;
        BoostUInt256 bits(negative ? Int256(-coefficient) : coefficient);
        if (negative)
            bits = (std::numeric_limits<BoostUInt256>::max() ^ bits) + 1;
        // export_bits writes only the significant bytes.
        auto * word = words + row * word_bytes;
        std::fill_n(word, word_bytes, 0);
        boost::multiprecision::export_bits(bits, word, 8, false);
        fits &= negative == ((word[word_bytes - 1] & 0x80) != 0);
    }
    return fits;
}

inline Int256 decimal256Coefficient(const UInt8 * word)
{
    constexpr size_t word_bytes = 32;
    BoostUInt256 bits = 0;
    boost::multiprecision::import_bits(bits, word, word + word_bytes, 8, false);
    if (!(word[word_bytes - 1] & 0x80))
        return Int256(bits);
    return -Int256((std::numeric_limits<BoostUInt256>::max() ^ bits) + 1);
}

// Whether TiForth reads the values of this type where a described page has them.
// It reads the others in a copy that it or the page makes.
inline bool lendsValues(TypeIndex type)
{
    switch (type)
    {
    case TypeIndex::String:
    case TypeIndex::Decimal32:
    case TypeIndex::Decimal64:
    case TypeIndex::Decimal256:
        return false;
    default:
        return true;
    }
}

// A page slot that carries TiFlash's hash of several columns' values, as its
// raw approximate DISTINCT (UniqVariadicHash) computes it: four bytes for each
// row, NULL when any value is. With nulls_only no hash is computed and every
// row's bytes are empty.
struct RowHash
{
    size_t slot;
    Names columns;
    TiDB::TiDBCollators collators;
    bool nulls_only = false;
};
using RowHashes = std::vector<RowHash>;

class RowHasher
{
public:
    RowHasher(const Block & block, const RowHash & hash)
    {
        for (size_t i = 0; i < hash.columns.size(); ++i)
        {
            const auto & column = block.getByName(hash.columns[i]).column;
            const auto * constant = typeid_cast<const ColumnConst *>(column.get());
            const auto & stored = constant ? constant->getDataColumn() : *column;
            const auto * nullable = typeid_cast<const ColumnNullable *>(&stored);
            values.push_back(
                {nullable ? nullable->getNestedColumn() : stored,
                 nullable ? nullable->getNullMapData().data() : nullptr,
                 hash.collators[i],
                 constant != nullptr});
        }
    }

    // The rows with a NULL, one byte for each row of a page.
    std::vector<UInt8> nulls(size_t rows) const
    {
        std::vector<UInt8> result(rows);
        for (const auto & value : values)
            if (value.nulls)
                for (size_t row = 0; row < rows; ++row)
                    result[row] |= value.nulls[value.constant ? 0 : row];
        return result;
    }

    // Nothing for a row with a NULL.
    std::optional<UInt32> operator()(size_t row)
    {
        std::optional<UInt64> hash;
        for (const auto & value : values)
        {
            const size_t at = value.constant ? 0 : row;
            if (value.nulls && value.nulls[at])
                return {};
            auto bytes = value.column.getDataAt(at);
            if (value.collator)
                bytes = value.collator->sortKeyFastPath(bytes.data, bytes.size, sort_key);
            const auto next = CityHash_v1_0_2::CityHash64(bytes.data, bytes.size);
            hash = hash ? CityHash_v1_0_2::Hash128to64(CityHash_v1_0_2::uint128(next, *hash)) : next;
        }
        return static_cast<UInt32>(*hash);
    }

private:
    struct Value
    {
        const IColumn & column;
        const UInt8 * nulls;
        TiDB::TiDBCollatorPtr collator;
        bool constant;
    };
    std::vector<Value> values;
    std::string sort_key;
};

struct NativePage
{
    Block block;
    // With the route receipt: this page's host staging, live in its lane's
    // receipt until the bridge releases the page.
    std::shared_ptr<const BoundFlashLive> live;
    size_t staged = 0;
    ~NativePage()
    {
        if (live)
            tiflash_boundary_add(live.get(), -static_cast<int64_t>(staged));
    }
    std::vector<BoundFlashArray> arrays;
    // Arrow Binary values and offsets, and vector offsets. Every other column is
    // passed on as the Block holds it. The bridge borrows a buffer that Arrow
    // lays out the same way: integers, floats, civil values and Decimal128. It
    // converts Decimal32, Decimal64 and Decimal256 into a buffer of its own.
    struct Converted
    {
        // The payload of a String column, and how much was allocated for it.
        std::unique_ptr<uint8_t[]> strings;
        size_t strings_size = 0;
        std::vector<uint8_t> bytes;
        std::vector<int32_t> offsets;
        std::vector<uint8_t> nulls;
    };
    std::vector<Converted> legacy;
    BoundFlashPage describe(
        const Names & wanted,
        const RowHashes & hashes = {},
        BoundaryLane * lane = nullptr)
    {
        const auto hashed = [&](size_t slot) {
            return std::find_if(hashes.begin(), hashes.end(), [&](const auto & hash) { return hash.slot == slot; });
        };
        for (size_t slot = 0; slot < wanted.size(); ++slot)
        {
            const auto & name = wanted[slot];
            if (const auto hash = hashed(slot); hash != hashes.end())
            {
                arrays.push_back(hashRows(*hash));
                if (lane)
                    staged += stagedBytes(legacy.back());
                continue;
            }
            // Slots that read a column under different collations share its buffers.
            size_t same = 0;
            while (same < slot && (wanted[same] != name || hashed(same) != hashes.end()))
                ++same;
            if (same < slot)
            {
                arrays.push_back(arrays[same]);
                continue;
            }
            const auto & f = block.getByName(name);
            const auto * constant = typeid_cast<const ColumnConst *>(f.column.get());
            const auto & stored = constant ? constant->getDataColumn() : *f.column;
            const size_t n = stored.size();
            const auto * nullable = typeid_cast<const ColumnNullable *>(&stored);
            const auto & col = nullable ? nullable->getNestedColumn() : stored;
            auto & copy = legacy.emplace_back();
            BoundFlashArray a{};
            a.constant = constant;
            a.nulls = nullable ? nullable->getNullMapData().data() : nullptr;
            const auto type = removeNullable(f.type)->getTypeId();
            if (type == TypeIndex::String)
            {
                // TiFlash's strings have a trailing zero per cell. Its host adapter
                // produces the compatible Arrow Binary offsets/payload once per input.
                const auto & strings = typeid_cast<const ColumnString &>(col);
                const auto & chars = strings.getChars();
                const size_t payload = chars.size() - n;
                if (payload > size_t(INT32_MAX))
                    throw std::overflow_error("Arrow Binary payload exceeds INT32");
                // The copy of a cell may read and write 15 bytes past its end.
                // The column has them, and each cell overwrites what the one
                // before it left there.
                static_assert(std::is_same_v<ColumnString::Chars_t, PaddedPODArray<UInt8>>);
                copy.strings_size = payload + 15;
                copy.strings = std::make_unique_for_overwrite<uint8_t[]>(copy.strings_size);
                copy.offsets.resize(n + 1);
                const auto * ends = strings.getOffsets().data();
                auto * offsets = copy.offsets.data();
                size_t begin = 0;
                size_t written = 0;
                for (size_t i = 0; i < n; ++i)
                {
                    const size_t size = ends[i] - begin - 1;
                    memcpySmallAllowReadWriteOverflow15(copy.strings.get() + written, chars.data() + begin, size);
                    written += size;
                    offsets[i + 1] = static_cast<int32_t>(written);
                    begin = ends[i];
                }
                a.values = copy.strings.get();
                a.offsets = offsets;
                a.bytes = written;
            }
            else if (const auto integer = integerCarrier(type))
            {
                a.integer = integer;
                switch (type)
                {
                case TypeIndex::Int8: a.values = borrowIntegers<Int8>(col); break;
                case TypeIndex::Int16: a.values = borrowIntegers<Int16>(col); break;
                case TypeIndex::Int32: a.values = borrowIntegers<Int32>(col); break;
                case TypeIndex::Int64: a.values = borrowIntegers<Int64>(col); break;
                case TypeIndex::UInt8: a.values = borrowIntegers<UInt8>(col); break;
                case TypeIndex::UInt16: a.values = borrowIntegers<UInt16>(col); break;
                case TypeIndex::UInt32: a.values = borrowIntegers<UInt32>(col); break;
                case TypeIndex::UInt64: a.values = borrowIntegers<UInt64>(col); break;
                // DataTypeEnum16 is ColumnVector<Int16>. Known difference: TiFlash's
                // native functions read ordinals above 32767 as negative Int16
                // values, while Go and TiForth read the same bytes as the
                // unsigned ordinal 32768..65535. TiFlash native is unchanged.
                case TypeIndex::Enum16: a.values = borrowIntegers<Int16>(col); break;
                default: throw std::logic_error("unmapped native integer carrier");
                }
            }
            else if (removeNullable(f.type)->isDecimal())
            {
                switch (type)
                {
                    case TypeIndex::Decimal32: borrowDecimals<Decimal32>(col, BoundFlashDecimal32, a); break;
                    case TypeIndex::Decimal64: borrowDecimals<Decimal64>(col, BoundFlashDecimal64, a); break;
                    case TypeIndex::Decimal128: borrowDecimals<Decimal128>(col, BoundFlashDecimal128, a); break;
                    case TypeIndex::Decimal256:
                        borrowDecimals<Decimal256>(col, BoundFlashDecimal256, a);
                        a.coefficients = decimal256Words;
                        break;
                    default: throw std::logic_error("unsupported native DECIMAL width");
                }
            }
            else if (type == TypeIndex::MyTime)
                a.values = typeid_cast<const ColumnInt64 &>(col).getData().data();
            else if (type == TypeIndex::MyDateTime || type == TypeIndex::MyDate)
            {
                a.values = typeid_cast<const ColumnUInt64 &>(col).getData().data();
                a.integer = BoundFlashUInt64;
            }
            else if (type == TypeIndex::Float32)
                a.values = typeid_cast<const ColumnFloat32 &>(col).getData().data();
            else if (type == TypeIndex::Array)
            {
                const auto & array = typeid_cast<const ColumnArray &>(col);
                const auto & values = typeid_cast<const ColumnFloat32 &>(array.getData()).getData();
                copy.offsets.reserve(n + 1);
                copy.offsets.push_back(0);
                for (auto offset : array.getOffsets())
                {
                    if (offset > size_t(INT32_MAX))
                        throw std::overflow_error("Arrow vector offsets exceed INT32");
                    copy.offsets.push_back(static_cast<int32_t>(offset));
                }
                a.values = values.data();
                a.offsets = copy.offsets.data();
                a.bytes = values.size() * sizeof(Float32);
            }
            else if (type == TypeIndex::Float64)
                a.values = typeid_cast<const ColumnFloat64 &>(col).getData().data();
            else if (type == TypeIndex::Nothing)
            {
                // Arrow Null has no value buffer.
            }
            else
                throw std::logic_error("unsupported native bound input carrier " + f.type->getName());
            arrays.push_back(a);
            if (lane)
                staged += stagedBytes(copy);
        }
        if (lane)
        {
            live = lane->liveBytes();
            lane->staged(staged, block.rows());
        }
        return {
            arrays.data(),
            arrays.size(),
            block.rows(),
            this,
            [](void * p) { delete static_cast<NativePage *>(p); },
            lane ? lane->bridge() : nullptr,
            spareBytes()};
    }
    size_t spareBytes() const
    {
        size_t spare = 0;
        for (const auto & column : block)
        {
            const size_t allocated = column.column->allocatedBytes();
            spare += allocated - std::min(allocated, column.column->byteSize());
        }
        return spare;
    }
    static size_t stagedBytes(const Converted & copy)
    {
        return copy.strings_size + copy.bytes.capacity() + copy.offsets.capacity() * sizeof(int32_t)
            + copy.nulls.capacity();
    }
    BoundFlashArray hashRows(const RowHash & row_hash)
    {
        auto & copy = legacy.emplace_back();
        const size_t rows = block.rows();
        if (rows > size_t(INT32_MAX) / sizeof(UInt32))
            throw std::overflow_error("Arrow Binary payload exceeds INT32");
        RowHasher hasher(block, row_hash);
        if (row_hash.nulls_only)
        {
            copy.offsets.resize(rows + 1);
            copy.nulls = hasher.nulls(rows);
        }
        else
        {
            copy.bytes.reserve(rows * sizeof(UInt32));
            copy.offsets.reserve(rows + 1);
            copy.offsets.push_back(0);
            copy.nulls.reserve(rows);
            for (size_t row = 0; row < rows; ++row)
            {
                const auto word = hasher(row);
                copy.nulls.push_back(!word);
                if (word)
                    for (unsigned shift = 0; shift < 32; shift += 8)
                        copy.bytes.push_back(static_cast<UInt8>(*word >> shift));
                copy.offsets.push_back(static_cast<int32_t>(copy.bytes.size()));
            }
        }
        BoundFlashArray array{};
        array.values = copy.bytes.data();
        array.offsets = copy.offsets.data();
        array.nulls = copy.nulls.data();
        array.bytes = copy.bytes.size();
        return array;
    }
    static BoundFlashInteger integerCarrier(TypeIndex type)
    {
        switch (type)
        {
        case TypeIndex::Int8: return BoundFlashInt8;
        case TypeIndex::Int16: return BoundFlashInt16;
        case TypeIndex::Int32: return BoundFlashInt32;
        case TypeIndex::Int64: return BoundFlashInt64;
        case TypeIndex::UInt8: return BoundFlashUInt8;
        case TypeIndex::UInt16: return BoundFlashUInt16;
        case TypeIndex::UInt32: return BoundFlashUInt32;
        case TypeIndex::UInt64: return BoundFlashUInt64;
        case TypeIndex::Enum16: return BoundFlashEnum16;
        default: return BoundFlashNotInteger;
        }
    }
};

// Append one TiForth integer or real result column to a native ColumnVector<To>, or
// to its Nullable wrapper, in bulk: one copy of the value buffer (a memcpy
// when the widths match) and one null map pass. A NULL row stores the
// native default 0, as insertDefault did.
template <typename From, typename To>
bool appendWordsTo(const From * values, const BoundFlashOutput & c, IColumn & nested, NullMap * nulls, size_t rows)
{
    auto * column = typeid_cast<ColumnVector<To> *>(&nested);
    if (!column)
        return false;
    auto & data = column->getData();
    const auto start = data.size();
    if constexpr (std::is_same_v<From, To>)
        data.insert(values, values + rows);
    else
    {
        data.resize(start + rows);
        for (size_t i = 0; i < rows; ++i)
            data[start + i] = static_cast<To>(values[i]);
    }
    const auto null_start = nulls ? nulls->size() : 0;
    if (nulls)
        nulls->resize_fill(null_start + rows, 0);
    if (c.validity)
        for (size_t i = 0; i < rows; ++i)
        {
            const auto bit = c.valid_offset + i;
            if (c.validity[bit / 8] & (1 << (bit % 8)))
                continue;
            data[start + i] = 0;
            if (nulls)
                (*nulls)[null_start + i] = 1;
        }
    return true;
}

template <typename From>
bool appendIntegersFrom(const BoundFlashOutput & c, IColumn & dest, size_t rows)
{
    const auto * values = static_cast<const From *>(c.values);
    auto * nullable = typeid_cast<ColumnNullable *>(&dest);
    auto & nested = nullable ? nullable->getNestedColumn() : dest;
    auto * nulls = nullable ? &nullable->getNullMapData() : nullptr;
    return appendWordsTo<From, Int8>(values, c, nested, nulls, rows)
        || appendWordsTo<From, Int16>(values, c, nested, nulls, rows)
        || appendWordsTo<From, Int32>(values, c, nested, nulls, rows)
        || appendWordsTo<From, Int64>(values, c, nested, nulls, rows)
        || appendWordsTo<From, UInt8>(values, c, nested, nulls, rows)
        || appendWordsTo<From, UInt16>(values, c, nested, nulls, rows)
        || appendWordsTo<From, UInt32>(values, c, nested, nulls, rows)
        || appendWordsTo<From, UInt64>(values, c, nested, nulls, rows);
}

// Bulk writeback of an integer output kind (BoundFlashOutput 0, 1, 5 and
// 6..11), or of a TIME's nanoseconds. False when the column is not an integer
// result or the native destination is not an integer ColumnVector.
inline bool appendIntegers(const BoundFlashOutput & c, IColumn & dest, size_t rows)
{
    switch (c.kind)
    {
    case 0: return appendIntegersFrom<Int64>(c, dest, rows);
    case 1: case 5: return appendIntegersFrom<UInt64>(c, dest, rows);
    case 6: return appendIntegersFrom<Int8>(c, dest, rows);
    case 7: return appendIntegersFrom<Int16>(c, dest, rows);
    case 8: return appendIntegersFrom<Int32>(c, dest, rows);
    case 9: return appendIntegersFrom<UInt8>(c, dest, rows);
    case 10: return appendIntegersFrom<UInt16>(c, dest, rows);
    case 11: return appendIntegersFrom<UInt32>(c, dest, rows);
    default: return false;
    }
}

// Append one TiForth DECIMAL result column to a native ColumnDecimal<To>, or
// to its Nullable wrapper. A value may have more digits than its declaration,
// as in a native column: ROUND declares none for its carry, and SUM at most
// 65. It must fit the column, which is as wide as TiFlash's own result.
template <typename To>
bool appendDecimalsTo(const BoundFlashOutput & c, IColumn & nested, NullMap * nulls, size_t rows)
{
    using Native = typename To::NativeType;
    auto * column = typeid_cast<ColumnDecimal<To> *>(&nested);
    if (!column)
        return false;
    auto & data = column->getData();
    const auto start = data.size();
    data.resize(start + rows);
    const auto null_start = nulls ? nulls->size() : 0;
    if (nulls)
        nulls->resize_fill(null_start + rows, 0);
    const auto place = [&](const auto coefficient) {
        for (size_t i = 0; i < rows; ++i)
        {
            const auto bit = c.valid_offset + i;
            if (c.validity && !(c.validity[bit / 8] & (1 << (bit % 8))))
            {
                data[start + i] = To(static_cast<Native>(0));
                if (nulls)
                    (*nulls)[null_start + i] = 1;
                continue;
            }
            const auto value = coefficient(i);
            // Int256 checks itself, but with an error of its own.
            if constexpr (sizeof(Native) < sizeof(value))
                if (value < std::numeric_limits<Native>::min() || value > std::numeric_limits<Native>::max())
                    throw std::logic_error("internal error: a TiForth DECIMAL result exceeds its native column");
            data[start + i] = To(static_cast<Native>(value));
        }
    };
    // Arrow's coefficients are little-endian two's complement words, as
    // TiFlash's own are up to 128 bits.
    static_assert(std::endian::native == std::endian::little);
    if (c.kind == 14)
        place([bytes = static_cast<const UInt8 *>(c.values)](size_t i) {
            return decimal256Coefficient(bytes + i * 32);
        });
    else
        place([words = static_cast<const Int128 *>(c.values)](size_t i) { return words[i]; });
    return true;
}

// Bulk writeback of a DECIMAL output kind (13 and 14); false for any other.
inline bool appendDecimals(const BoundFlashOutput & c, IColumn & dest, size_t rows)
{
    if (c.kind != 13 && c.kind != 14)
        return false;
    auto * nullable = typeid_cast<ColumnNullable *>(&dest);
    auto & nested = nullable ? nullable->getNestedColumn() : dest;
    auto * nulls = nullable ? &nullable->getNullMapData() : nullptr;
    if (appendDecimalsTo<Decimal32>(c, nested, nulls, rows)
        || appendDecimalsTo<Decimal64>(c, nested, nulls, rows)
        || appendDecimalsTo<Decimal128>(c, nested, nulls, rows)
        || appendDecimalsTo<Decimal256>(c, nested, nulls, rows))
        return true;
    throw std::logic_error("a DECIMAL result has a non-DECIMAL native column");
}

template <typename From>
bool appendReals(const BoundFlashOutput & c, IColumn & nested, NullMap * nulls, size_t rows)
{
    const auto * values = static_cast<const From *>(c.values);
    return appendWordsTo<From, Float32>(values, c, nested, nulls, rows)
        || appendWordsTo<From, Float64>(values, c, nested, nulls, rows);
}

inline bool appendBooleans(const BoundFlashOutput & c, IColumn & dest, size_t rows)
{
    const auto * bits = static_cast<const uint8_t *>(c.values);
    std::vector<UInt8> values(rows);
    for (size_t i = 0; i < rows; ++i)
    {
        const auto bit = c.bit_offset + i;
        values[i] = (bits[bit / 8] >> (bit % 8)) & 1;
    }
    BoundFlashOutput words = c;
    words.kind = 9;
    words.values = values.data();
    return appendIntegers(words, dest, rows);
}

// `append` one non-NULL row at a time; a NULL row stores the native default.
template <typename Append>
void appendRows(const BoundFlashOutput & c, IColumn & nested, NullMap * nulls, size_t rows, Append append)
{
    for (size_t i = 0; i < rows; ++i)
    {
        const auto bit = c.valid_offset + i;
        const bool null = c.validity && !(c.validity[bit / 8] & (1 << (bit % 8)));
        if (null)
            nested.insertDefault();
        else
            append(i);
        if (nulls)
            nulls->push_back(null);
    }
}

// Append one TiForth result column of any kind (BoundFlashOutput) to the
// native column of `type`.
inline void appendResult(const BoundFlashOutput & c, const DataTypePtr & type, IColumn & dest, size_t rows)
{
    if (appendIntegers(c, dest, rows) || appendDecimals(c, dest, rows))
        return;
    auto * nullable = typeid_cast<ColumnNullable *>(&dest);
    auto & nested = nullable ? nullable->getNestedColumn() : dest;
    auto * nulls = nullable ? &nullable->getNullMapData() : nullptr;
    switch (c.kind)
    {
    case 2:
        if (appendBooleans(c, dest, rows))
            return;
        break;
    case 3:
        if (appendReals<Float64>(c, nested, nulls, rows))
            return;
        break;
    case 12:
        if (appendReals<Float32>(c, nested, nulls, rows))
            return;
        break;
    case 4:
        if (auto * strings = typeid_cast<ColumnString *>(&nested))
        {
            appendRows(c, nested, nulls, rows, [&, bytes = static_cast<const char *>(c.values)](size_t i) {
                strings->insertData(bytes + c.offsets[i], c.offsets[i + 1] - c.offsets[i]);
            });
            return;
        }
        break;
    case 15:
        if (auto * array = typeid_cast<ColumnArray *>(&nested))
        {
            auto & elements = typeid_cast<ColumnFloat32 &>(array->getData()).getData();
            auto & ends = array->getOffsets();
            appendRows(c, nested, nulls, rows, [&, values = static_cast<const Float32 *>(c.values)](size_t i) {
                elements.insert(values + c.offsets[i], values + c.offsets[i + 1]);
                ends.push_back(elements.size());
            });
            return;
        }
        break;
    case 16:
        dest.insertManyDefaults(rows);
        return;
    default:
        break;
    }
    throw std::logic_error("a TiForth result does not fit its native column " + type->getName());
}
} // namespace DB::TiForthBound
