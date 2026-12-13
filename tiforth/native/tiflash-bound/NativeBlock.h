#pragma once

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeNullable.h>

#include "BoundBridge.h"

namespace DB::TiForthBound
{
struct NativePage
{
    Block block;
    void * release_context = nullptr;
    void (*released)(void *) = nullptr;
    ~NativePage()
    {
        if (released)
            released(release_context);
    }
    std::vector<BoundFlashArray> arrays;
    struct Converted
    {
        std::vector<uint8_t> bytes;
        std::vector<int32_t> offsets;
        std::vector<int64_t> signed_values;
        std::vector<uint64_t> unsigned_values;
    };
    std::vector<Converted> legacy;
    Columns dense;
    BoundFlashPage describe(const Names & wanted)
    {
        const auto n = block.rows();
        for (const auto & name : wanted)
        {
            const auto & f = block.getByName(name);
            auto converted = f.column->convertToFullColumnIfConst();
            const auto & original = dense.emplace_back(converted ? std::move(converted) : f.column);
            const auto * nullable = typeid_cast<const ColumnNullable *>(original.get());
            const auto & col = nullable ? nullable->getNestedColumn() : *original;
            auto & copy = legacy.emplace_back();
            BoundFlashArray a{nullptr, nullptr, nullable ? nullable->getNullMapData().data() : nullptr, 0};
            const auto type = removeNullable(f.type)->getTypeId();
            if (type == TypeIndex::String)
            {
                // TiFlash's strings have a trailing zero per cell. Its host adapter
                // produces the compatible Arrow Binary offsets/payload once per input.
                copy.offsets.reserve(n + 1);
                copy.offsets.push_back(0);
                for (size_t i = 0; i < n; ++i)
                {
                    const auto bytes = col.getDataAt(i);
                    if (bytes.size > size_t(INT32_MAX) - copy.bytes.size())
                        throw std::overflow_error("Arrow Binary payload exceeds INT32");
                    copy.bytes.insert(copy.bytes.end(), bytes.data, bytes.data + bytes.size);
                    copy.offsets.push_back(static_cast<int32_t>(copy.bytes.size()));
                }
                a.values = copy.bytes.data();
                a.offsets = copy.offsets.data();
                a.bytes = copy.bytes.size();
            }
            else if (type == TypeIndex::Int64 || type == TypeIndex::MyTime)
                a.values = typeid_cast<const ColumnInt64 &>(col).getData().data();
            else if (type == TypeIndex::UInt64 || type == TypeIndex::MyDateTime || type == TypeIndex::MyDate)
                a.values = typeid_cast<const ColumnUInt64 &>(col).getData().data();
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
            else if (removeNullable(f.type)->isUnsignedInteger())
            {
                copy.unsigned_values.reserve(n);
                for (size_t i = 0; i < n; ++i)
                    copy.unsigned_values.push_back(col.getUInt(i));
                a.values = copy.unsigned_values.data();
            }
            else
            {
                copy.signed_values.reserve(n);
                for (size_t i = 0; i < n; ++i)
                    copy.signed_values.push_back(col.getInt(i));
                a.values = copy.signed_values.data();
            }
            arrays.push_back(a);
        }
        return {arrays.data(), arrays.size(), n, this, [](void * p) { delete static_cast<NativePage *>(p); }};
    }
};
} // namespace DB::TiForthBound
