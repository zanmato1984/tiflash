#pragma once

#include <Debug/MockKVStore/MockUtils.h>
#include <IO/Buffer/WriteBufferFromString.h>
#include <Storages/DeltaMerge/ColumnFile/ColumnFileInMemory.h>
#include <Storages/DeltaMerge/ColumnFile/ColumnFilePersisted.h>
#include <Storages/DeltaMerge/DMContext.h>
#include <Storages/KVStore/Decode/PartitionStreams.h>
#include <Storages/KVStore/Decode/RegionBlockReader.h>
#include <Storages/KVStore/Region.h>
#include <Storages/KVStore/TiKVHelpers/TiKVRecordFormat.h>
#include <TiDB/tests/RowCodecTestUtils.h>

#include "../../projection/tiflash/NativeBlocks.h"
#include "HostTest.h"

namespace DB::tests
{
struct WireRegionInput
{
    String dag;
    std::pair<String, String> range;
    std::vector<std::pair<String, String>> records;

    static HostResult::Ptr pair(const String & key, const String & value)
    {
        HostResult::Ptr row = new HostResult;
        row->set("key_hex", TiForthBlocks::hexBytes(key));
        row->set("value_hex", TiForthBlocks::hexBytes(value));
        return row;
    }

    HostResult::Ptr describe(const String & id) const
    {
        HostResult::Ptr result = new HostResult;
        HostRows::Ptr bounds = new HostRows, values = new HostRows;
        result->set("id", id);
        result->set("dag_hex", TiForthBlocks::hexBytes(dag));
        bounds->add(TiForthBlocks::hexBytes(range.first));
        bounds->add(TiForthBlocks::hexBytes(range.second));
        result->set("range", bounds);
        for (const auto & [key, value] : records)
            values->add(pair(key, value));
        result->set("records", values);
        return result;
    }
};

struct WireRegionRead
{
    HostResult::Ptr audit = new HostResult;
    Block decoded;
    TiDB::TableInfo table;
};

inline WireRegionRead readWireRegion(
    const WireRegionInput & input, const tipb::TableScan & scan, UInt64 id, const Context & context)
{
    auto region = RegionBench::makeRegionForRange(
        id,
        RecordKVFormat::encodeAsTiKVKey(input.range.first).toString(),
        RecordKVFormat::encodeAsTiKVKey(input.range.second).toString());
    constexpr Timestamp prewrite = 1, commit = 2;
    for (const auto & [key, value] : input.records)
    {
        const auto raw = DecodedTiKVKey(String(key));
        TiForthBlocks::require(RecordKVFormat::isRecord(raw) && RecordKVFormat::getTableId(raw) == scan.table_id(),
                               "physical record belongs to a different table");
        TiForthBlocks::require(key >= input.range.first && key < input.range.second, "physical record outside the region");
        const auto encoded = RecordKVFormat::encodeAsTiKVKey(raw);
        auto write = RecordKVFormat::appendTs(encoded, commit);
        if (value.size() <= RecordKVFormat::SHORT_VALUE_MAX_LEN)
            region->insertDebug("write", std::move(write), RecordKVFormat::encodeWriteCfValue(Region::PutFlag, prewrite, value));
        else
        {
            region->insertDebug("default", RecordKVFormat::appendTs(encoded, prewrite), TiKVValue(String(value)));
            region->insertDebug("write", std::move(write), RecordKVFormat::encodeWriteCfValue(Region::PutFlag, prewrite));
        }
    }

    auto rows = ReadRegionCommitCache(region, true);
    TiForthBlocks::require(rows.has_value(), "TiFlash committed region returned no records");
    WireRegionRead out;
    HostRows::Ptr kvs = new HostRows, bounds = new HostRows, fields = new HostRows, attempts = new HostRows;
    const auto [lo, hi] = region->getRange()->rawKeys();
    bounds->add(TiForthBlocks::hexBytes(*lo));
    bounds->add(TiForthBlocks::hexBytes(*hi));
    out.audit->set("range", bounds);
    out.audit->set("readback", kvs);
    out.audit->set("columns", fields);
    out.audit->set("attempts", attempts);
    out.audit->set("reader", "ReadRegionCommitCache/RegionBlockReader");
    out.audit->set("prewrite_ts", Poco::UInt64(prewrite));
    out.audit->set("commit_ts", Poco::UInt64(commit));
    for (const auto & row : *rows)
    {
        TiForthBlocks::require(row.value && row.commit_ts == commit, "missing committed region value");
        kvs->add(WireRegionInput::pair(RecordKVFormat::genRawKey(scan.table_id(), static_cast<HandleID>(row.pk)), row.value->getStr()));
    }

    auto & table = out.table;
    table.id = scan.table_id();
    table.name = "tiforth.region_" + std::to_string(table.id);
    for (const auto & src : scan.columns())
    {
        auto column = TiDB::toTiDBColumnInfo(src);
        column.name = getTestColumnName(column.id);
        column.offset = table.columns.size();
        table.columns.push_back(std::move(column));
        fields->add(TiForthBlocks::hexBytes(src.SerializeAsString()));
    }
    auto schema = getDecodingStorageSchemaSnapshot(table);
    const auto header = createBlockSortByColumnID(schema);
    HostRows::Ptr storage_fields = new HostRows;
    for (const auto & column : table.columns)
    {
        const auto & native = header.getByName(column.name);
        HostResult::Ptr field = new HostResult;
        field->set("column_id", Poco::Int64(native.column_id));
        field->set("name", native.name);
        field->set("type", native.type->getName());
        field->set("nullable", native.type->isNullable());
        storage_fields->add(field);
    }
    out.audit->set("storage_fields", storage_fields);
    for (bool force : {false, true})
    {
        HostResult::Ptr attempt = new HostResult;
        attempt->set("force_decode", force);
        attempts->add(attempt);
        auto block = header.cloneEmpty();
        RegionBlockReader reader(schema);
        try
        {
            if (!reader.read(block, *rows, force))
            {
                attempt->set("outcome", "schema_mismatch");
                continue;
            }
        }
        catch (const DB::Exception & error)
        {
            attempt->set("outcome", "exception");
            attempt->set("native_class", error.name());
            attempt->set("code", error.code());
            attempt->set("message", error.displayText());
            break;
        }
        catch (const std::exception & error)
        {
            attempt->set("outcome", "exception");
            attempt->set("native_class", String(typeid(error).name()));
            attempt->set("message", String(error.what()));
            break;
        }
        // Pass the committed Region block through DeltaMerge's ordinary column
        // file. A lookup by the original column IDs uses the same definitions
        // as replication, including each declared type and default.
        auto read_columns = std::make_shared<DM::ColumnDefines>();
        Block region_columns;
        for (const auto & field : table.columns)
        {
            const auto & source = block.getByName(field.name);
            const auto index = schema->getColId2DefPosMap().at(field.id);
            read_columns->push_back(schema->column_defines->at(index));
            read_columns->back().default_value = field.defaultValueToField();
            region_columns.insert(source);
        }
        HostRows::Ptr region_values = new HostRows;
        TiForthBlocks::appendRows(region_columns, *region_values);
        out.audit->set("region_rows", region_values);
        auto dm = DM::DMContext::createUnique(
            context, nullptr, nullptr, 0, NullspaceID, table.id, 0, false, 1, context.getSettingsRef());
        DM::ColumnFileInMemory pack(std::make_shared<DM::ColumnFileSchema>(block));
        WriteBufferFromOwnString packed_schema;
        DM::serializeSchema(packed_schema, pack.getSchema()->getSchema());
        out.audit->set("pack_schema_hex", TiForthBlocks::hexBytes(packed_schema.str()));
        const auto append = pack.append(*dm, block, 0, block.rows(), block.bytes());
        TiForthBlocks::require(append.success && pack.getRows() == block.rows(), "DeltaMerge rejected the region block");
        HostRows::Ptr pack_columns = new HostRows;
        const auto flush = pack.readDataForFlush();
        for (const auto & col : flush)
        {
            WriteBufferFromOwnString bytes;
            const auto & settings = context.getSettingsRef();
            DM::serializeColumn(bytes, *col.column, col.type, 0, flush.rows(),
                                settings.dt_compression_method, settings.dt_compression_level);
            HostResult::Ptr encoded = new HostResult;
            encoded->set("column_id", Poco::Int64(col.column_id));
            encoded->set("data_hex", TiForthBlocks::hexBytes(bytes.str()));
            pack_columns->add(encoded);
        }
        out.audit->set("pack_columns", pack_columns);
        DM::ColumnFileInMemoryReader stored(pack, read_columns);
        out.decoded = stored.readNextBlock();
        TiForthBlocks::require(out.decoded.rows() == block.rows() && !stored.readNextBlock(),
                               "incomplete DeltaMerge region pack");
        out.audit->set("pack_reader", "ColumnFileInMemory::append/ColumnFileInMemoryReader::readNextBlock");
        attempt->set("outcome", "decoded");
        break;
    }
    return out;
}
} // namespace DB::tests
