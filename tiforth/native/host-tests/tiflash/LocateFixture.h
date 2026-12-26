#pragma once

#include <Common/hex.h>
#include <DataTypes/DataTypesNumber.h>
#include <TiDB/Decode/TypeMapping.h>
#include <TiDB/Schema/TiDB.h>
#include <kvproto/coprocessor.pb.h>

#include <fstream>

#include "HostTest.h"
#include "../../projection/tiflash-pipeline/Tables.h"

namespace DB::tests
{
class LocateFixture : public TiForthHostTest
{
protected:
    static std::pair<String, tipb::DAGRequest> readRequest(simdjson::dom::element path)
    {
        std::ifstream file(String(path.get_string().value()), std::ios::binary);
        String wire{std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>()};
        coprocessor::Request envelope;
        tipb::DAGRequest request;
        if (!envelope.ParseFromString(wire) || envelope.tp() != 103 || !request.ParseFromString(envelope.data()))
            throw std::logic_error("invalid archived TiFlash coprocessor request");
        return {std::move(wire), std::move(request)};
    }

    static String fromHex(std::string_view hex)
    {
        if (hex.size() % 2)
            throw std::logic_error("LOCATE input is not whole hexadecimal bytes");
        String bytes;
        for (size_t pos = 0; pos < hex.size(); pos += 2)
            bytes.push_back(unhex2(hex.data() + pos));
        return bytes;
    }

    TiForthProjectionPipeline::Table addBytes(
        const String & name, const tipb::TableScan & scan, simdjson::dom::element fixture, size_t workers = 1, bool delta_merge = false)
    {
        using namespace TiForthProjectionPipeline;
        Table table{0, {}, {}};
        MockColumnInfoVec schema;
        std::vector<std::pair<size_t, String>> unused_ids;
        if (delta_merge)
            schema.push_back({"_tidb_rowid", TiDB::TP::TypeLongLong, false});
        size_t slot = 0;
        for (auto column : fixture["columns"].get_array().value())
        {
            const auto decl = column.get_string().value();
            const auto & src = scan.columns(static_cast<int>(slot));
            // Ordinary MockStorage assigns sequential IDs starting at zero.
            // A Go table can retain ID 7 after columns 1..6 were dropped.
            while (!delta_merge && static_cast<Int64>(schema.size()) < src.column_id())
            {
                const auto pos = schema.size();
                auto unused = "__unused_mock_column_" + std::to_string(pos);
                unused_ids.emplace_back(pos, unused);
                schema.push_back({std::move(unused), TiDB::TP::TypeLongLong, false});
            }
            auto & descriptor = table.types.emplace_back();
            descriptor.set_tp(src.tp());
            descriptor.set_flag(src.flag());
            descriptor.set_flen(src.columnlen());
            descriptor.set_collate(src.collation());
            descriptor.set_decimal(src.decimal());
            const auto type = getDataTypeByFieldTypeForComputingLayer(descriptor);
            const String field(decl.substr(0, decl.find(' ')));
            table.header.insert({type->createColumn(), type, field});
            schema.push_back({field, static_cast<TiDB::TP>(src.tp()), type->isNullable()});
            ++slot;
        }
        auto data = table.header.cloneEmptyColumns();
        const auto rows = fixture["rows"].get_array().value();
        for (auto row : rows)
        {
            size_t i = 0;
            for (auto item : row.get_array().value())
            {
                const auto kind = removeNullable(table.header.getByPosition(i).type)->getTypeId();
                auto & target = data.at(i++);
                if (item.is_null())
                    target->insertDefault();
                else if (item.is_string())
                    target->insert(fromHex(item.get_string().value()));
                else if (kind == TypeIndex::Float32 || kind == TypeIndex::Float64)
                    target->insert(item.get_double().value());
                else if (kind == TypeIndex::Array)
                {
                    DB::Array vector;
                    for (auto value : item.get_array().value())
                        vector.emplace_back(value.get_double().value());
                    target->insert(vector);
                }
                else if (kind == TypeIndex::UInt64 || kind == TypeIndex::MyDateTime || kind == TypeIndex::MyDate)
                    target->insert(item.get_uint64().value());
                else
                    target->insert(item.get_int64().value());
            }
        }
        auto block = table.header.cloneWithColumns(std::move(data));
        auto reserved_type = std::make_shared<DataTypeInt64>();
        if (delta_merge)
        {
            auto handles = ColumnInt64::create();
            for (auto handle : fixture["handles"].get_array().value())
                handles->getData().push_back(handle.get_int64().value());
            if (handles->size() != rows.size())
                throw std::logic_error("stored rows and their original Go handles differ");
            block.insert(0, {std::move(handles), reserved_type, "_tidb_rowid"});
            context.addMockDeltaMerge({"tiforth", name}, schema, block.getColumnsWithTypeAndName(), workers);
            table.id = context.mockStorage()->getTableInfoForDeltaMerge("tiforth." + name).id;
            return table;
        }
        for (const auto & [pos, column] : unused_ids)
            block.insert(pos, {reserved_type->createColumnConst(rows.size(), Int64{0}), reserved_type, column});
        context.addMockTable("tiforth", name, schema, block.getColumnsWithTypeAndName(), workers);
        table.id = context.mockStorage()->getTableInfo("tiforth." + name).id;
        return table;
    }
};
}
