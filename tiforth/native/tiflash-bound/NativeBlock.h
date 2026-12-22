#pragma once

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Decimal.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeDecimal.h>
#include <DataTypes/DataTypeNullable.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <optional>
#include <type_traits>

#include "BoundBridge.h"
#include "Boundary.h"

namespace DB::TiForthBound
{
// TiFlash's own integer buffer. TiForth imports it in place (#bootstrap:#130).
template <typename T>
const void * borrowIntegers(const IColumn & col)
{ return typeid_cast<const ColumnVector<T> &>(col).getData().data(); }

// Convert TiFlash's signed coefficient to a fixed-width little-endian
// two's-complement word. Native Decimal256 is signed magnitude.
template <typename DecimalType>
void packDecimalColumn(const IColumn & column, std::vector<uint8_t> & bytes)
{
    constexpr size_t word_bytes = 32;
    const auto & data = typeid_cast<const ColumnDecimal<DecimalType> &>(column).getData();
    if (data.size() > bytes.max_size() / word_bytes)
        throw std::overflow_error("native DECIMAL payload is too large");
    bytes.resize(data.size() * word_bytes);
    for (size_t row = 0; row < data.size(); ++row)
    {
        const auto coefficient = static_cast<Int256>(data[row].value);
        const bool negative = coefficient < 0;
        BoostUInt256 bits(negative ? Int256(-coefficient) : coefficient);
        if (negative)
            bits = (std::numeric_limits<BoostUInt256>::max() ^ bits) + 1;
        boost::multiprecision::export_bits(bits, bytes.begin() + row * word_bytes, 8, false);
    }
}

template <typename DecimalType>
Field decimalValue(const Int256 & coefficient, UInt32 scale)
{
    return Field(DecimalField<DecimalType>(DecimalType(static_cast<typename DecimalType::NativeType>(coefficient)), scale));
}

inline std::optional<Field> decimalField(const BoundFlashOutput & column, const DataTypePtr & type, size_t row)
{
    if (column.kind != 13 && column.kind != 14)
        return {};
    // Arrow i128 and i256 both store their little-endian two's-complement
    // coefficients directly on TiFlash's supported architectures.
    static_assert(std::endian::native == std::endian::little);
    const size_t width = column.kind == 13 ? 16 : 32;
    const auto * bytes = static_cast<const UInt8 *>(column.values) + row * width;
    BoostUInt256 bits = 0;
    boost::multiprecision::import_bits(bits, bytes, bytes + width, 8, false);
    const bool negative = bytes[width - 1] & 0x80;
    if (negative)
    {
        const auto mask = width == 32 ? std::numeric_limits<BoostUInt256>::max() : (BoostUInt256(1) << 128) - 1;
        bits = (bits ^ mask) + 1;
    }
    Int256 coefficient(bits);
    if (negative)
        coefficient = -coefficient;
    const auto native = removeNullable(type);
    const auto scale = getDecimalScale(*native, 0);
    if (!native->isDecimal())
        throw std::logic_error("a DECIMAL result has a non-DECIMAL native column");
    // A result leaves the bridge fitted to its declared precision; narrowing
    // it into the native column must not lose digits.
    const auto max = DecimalMaxValue::get(getDecimalPrecision(*native, 0));
    if (coefficient > max || coefficient < -max)
        throw std::logic_error("internal error: a TiForth DECIMAL result exceeds its native precision");
    switch (native->getTypeId())
    {
        case TypeIndex::Decimal32: return decimalValue<Decimal32>(coefficient, scale);
        case TypeIndex::Decimal64: return decimalValue<Decimal64>(coefficient, scale);
        case TypeIndex::Decimal128: return decimalValue<Decimal128>(coefficient, scale);
        case TypeIndex::Decimal256: return decimalValue<Decimal256>(coefficient, scale);
        default: throw std::logic_error("a DECIMAL result has a non-DECIMAL native column");
    }
}

struct NativePage
{
    Block block;
    std::shared_ptr<void> release_context;
    void (*released)(void *) = nullptr;
    // With the route receipt: this page's host staging, live in its lane's
    // receipt until the bridge releases the page.
    std::shared_ptr<const BoundFlashLive> live;
    size_t staged = 0;
    ~NativePage()
    {
        if (live)
            tiflash_boundary_add(live.get(), -static_cast<int64_t>(staged));
        if (released)
            released(release_context.get());
    }
    std::vector<BoundFlashArray> arrays;
    // Arrow Binary and vector offsets. Every integer, float and civil column
    // is borrowed from the Block, at its native width.
    struct Converted
    {
        std::vector<uint8_t> bytes;
        std::vector<int32_t> offsets;
    };
    std::vector<Converted> legacy;
    Columns dense;
    BoundFlashPage describe(
        const Names & wanted,
        const std::vector<size_t> & prehashed = {},
        UInt32 (*hash)(StringRef) = nullptr,
        BoundaryLane * lane = nullptr)
    {
        const auto n = block.rows();
        for (const auto & name : wanted)
        {
            const auto & f = block.getByName(name);
            auto converted = f.column->convertToFullColumnIfConst();
            // A constant expanded for the bridge is host staging.
            if (lane && converted)
                staged += converted->byteSize();
            const auto & original = dense.emplace_back(converted ? std::move(converted) : f.column);
            const auto * nullable = typeid_cast<const ColumnNullable *>(original.get());
            const auto & col = nullable ? nullable->getNestedColumn() : *original;
            auto & copy = legacy.emplace_back();
            BoundFlashArray a{nullptr, nullptr, nullable ? nullable->getNullMapData().data() : nullptr, 0, BoundFlashNotInteger};
            const auto type = removeNullable(f.type)->getTypeId();
            if (type == TypeIndex::String)
            {
                // TiFlash's strings have a trailing zero per cell. Its host adapter
                // produces the compatible Arrow Binary offsets/payload once per input.
                copy.offsets.reserve(n + 1);
                copy.offsets.push_back(0);
                const bool prehash = hash
                    && std::find(prehashed.begin(), prehashed.end(), arrays.size()) != prehashed.end();
                for (size_t i = 0; i < n; ++i)
                {
                    const auto bytes = col.getDataAt(i);
                    const size_t width = prehash ? sizeof(UInt32) : bytes.size;
                    if (width > size_t(INT32_MAX) - copy.bytes.size())
                        throw std::overflow_error("Arrow Binary payload exceeds INT32");
                    if (prehash)
                    {
                        const auto word = hash(bytes);
                        for (unsigned shift = 0; shift < 32; shift += 8)
                            copy.bytes.push_back(static_cast<UInt8>(word >> shift));
                    }
                    else
                        copy.bytes.insert(copy.bytes.end(), bytes.data, bytes.data + bytes.size);
                    copy.offsets.push_back(static_cast<int32_t>(copy.bytes.size()));
                }
                a.values = copy.bytes.data();
                a.offsets = copy.offsets.data();
                a.bytes = copy.bytes.size();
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
                    case TypeIndex::Decimal32: packDecimalColumn<Decimal32>(col, copy.bytes); break;
                    case TypeIndex::Decimal64: packDecimalColumn<Decimal64>(col, copy.bytes); break;
                    case TypeIndex::Decimal128: packDecimalColumn<Decimal128>(col, copy.bytes); break;
                    case TypeIndex::Decimal256: packDecimalColumn<Decimal256>(col, copy.bytes); break;
                    default: throw std::logic_error("unsupported native DECIMAL width");
                }
                a.values = copy.bytes.data();
                a.bytes = copy.bytes.size();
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
                staged += copy.bytes.size() + copy.offsets.size() * sizeof(int32_t);
        }
        if (lane)
        {
            live = lane->liveBytes();
            lane->staged(staged, n);
        }
        return {
            arrays.data(),
            arrays.size(),
            n,
            this,
            [](void * p) { delete static_cast<NativePage *>(p); },
            lane ? lane->bridge() : nullptr};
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

// Append one TiForth integer result column to a native ColumnVector<To>, or
// to its Nullable wrapper, in bulk: one copy of the value buffer (a memcpy
// when the widths match) and one null map pass. A NULL row stores the
// native default 0, as insertDefault did.
template <typename From, typename To>
bool appendIntegersTo(const From * values, const BoundFlashOutput & c, IColumn & nested, NullMap * nulls, size_t rows)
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
    return appendIntegersTo<From, Int8>(values, c, nested, nulls, rows)
        || appendIntegersTo<From, Int16>(values, c, nested, nulls, rows)
        || appendIntegersTo<From, Int32>(values, c, nested, nulls, rows)
        || appendIntegersTo<From, Int64>(values, c, nested, nulls, rows)
        || appendIntegersTo<From, UInt8>(values, c, nested, nulls, rows)
        || appendIntegersTo<From, UInt16>(values, c, nested, nulls, rows)
        || appendIntegersTo<From, UInt32>(values, c, nested, nulls, rows)
        || appendIntegersTo<From, UInt64>(values, c, nested, nulls, rows);
}

// Bulk writeback of an integer output kind (BoundFlashOutput 0, 1, 5 and
// 6..11). False when the column is not an integer result or the native
// destination is not an integer ColumnVector; the caller then inserts Fields.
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

// The value of one row of an integer output kind, or nothing for other kinds.
inline std::optional<Field> integerField(const BoundFlashOutput & c, size_t row)
{
    switch (c.kind)
    {
    case 0: return Field(static_cast<const Int64 *>(c.values)[row]);
    case 1: case 5: return Field(static_cast<const UInt64 *>(c.values)[row]);
    case 6: return Field(Int64(static_cast<const Int8 *>(c.values)[row]));
    case 7: return Field(Int64(static_cast<const Int16 *>(c.values)[row]));
    case 8: return Field(Int64(static_cast<const Int32 *>(c.values)[row]));
    case 9: return Field(UInt64(static_cast<const UInt8 *>(c.values)[row]));
    case 10: return Field(UInt64(static_cast<const UInt16 *>(c.values)[row]));
    case 11: return Field(UInt64(static_cast<const UInt32 *>(c.values)[row]));
    default: return std::nullopt;
    }
}
} // namespace DB::TiForthBound
