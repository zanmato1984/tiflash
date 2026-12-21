#pragma once
#include <Core/Block.h>
#include <Common/FieldVisitors.h>
#include <Common/hex.h>
#include <DataTypes/DataTypeNullable.h>
#include <Poco/JSON/Array.h>
#include <cmath>

namespace DB::TiForthBlocks
{
using Array = Poco::JSON::Array;

inline String hexBytes(const String & bytes)
{
    String result(bytes.size() * 2, '0');
    for (size_t i = 0; i < bytes.size(); ++i)
        writeHexByteLowercase(static_cast<UInt8>(bytes[i]), result.data() + 2 * i);
    return result;
}

inline void appendFloat(Array & output, Float64 value)
{
    if (std::isfinite(value))
        output.add(value);
    else if (std::isnan(value))
        output.add(String("NaN"));
    else
        output.add(String(value < 0 ? "-Infinity" : "Infinity"));
}

inline void appendRows(const Block & block, Array & output)
{
    for (size_t i = 0; i < block.rows(); ++i)
    {
        Array::Ptr row = new Array;
        for (const auto & col : block.getColumnsWithTypeAndName())
        {
            auto val = (*col.column)[i];
            if (val.isNull())
                row->add(Poco::Dynamic::Var());
            else if (val.getType() == Field::Types::String)
                row->add(hexBytes(val.safeGet<String>()));
            else if (val.getType() == Field::Types::Int64)
                row->add(static_cast<Poco::Int64>(val.safeGet<Int64>()));
            else if (val.getType() == Field::Types::Float64)
                appendFloat(*row, val.safeGet<Float64>());
            else if (val.getType() == Field::Types::Array)
            {
                Array::Ptr values = new Array;
                for (const auto & item : val.safeGet<DB::Array>())
                    appendFloat(*values, item.safeGet<Float64>());
                row->add(values);
            }
            else if (
                val.getType() == Field::Types::Decimal32 || val.getType() == Field::Types::Decimal64
                || val.getType() == Field::Types::Decimal128 || val.getType() == Field::Types::Decimal256)
                // The decimal text at the column's scale, e.g. "-2.4" for DECIMAL(9,1).
                row->add(applyVisitor(FieldVisitorToString(false), val));
            else
                row->add(static_cast<Poco::UInt64>(val.safeGet<UInt64>()));
        }
        output.add(row);
    }
}

} // namespace DB::TiForthBlocks
