#include <Common/hex.h>
#include <DataTypes/DataTypeNullable.h>
#include <TiDB/Schema/TiDB.h>
#include <Storages/DeltaMerge/ColumnFile/ColumnFileInMemory.h>

#include "../../projection/tiflash-pipeline/Tables.h"
#include "HostTest.h"
#include "ProjectionControls.h"

namespace DB::tests
{
class TiForthProjectionControls : public TiForthHostTest
{
protected:
    // Each old pack contains exactly one column. The DeltaMerge reader must
    // materialize the absent field from the current column definition.
    static MutableColumns readHistoricalPacks(const Block & header, simdjson::dom::element defaults)
    {
        auto result = header.cloneEmptyColumns();
        auto definitions = std::make_shared<DM::ColumnDefines>();
        for (size_t index = 0; index < header.columns(); ++index)
        {
            const auto & field = header.getByPosition(index);
            const auto value = defaults.at(index).value();
            auto default_value = removeNullable(field.type)->getTypeId() == TypeIndex::UInt64
                ? Field(UInt64(value.get_uint64().value())) : Field(Int64(value.get_int64().value()));
            definitions->emplace_back(index + 1, field.name, field.type, default_value);
        }
        for (size_t stored_slot : {size_t{1}, size_t{0}})
        {
            auto present = header.getByPosition(stored_slot);
            auto value = present.type->createColumn();
            value->insert(stored_slot == 1 ? Field(UInt64{0}) : Field(Int64{0}));
            present.column = std::move(value);
            present.column_id = definitions->at(stored_slot).id;
            Block stored{present};
            auto schema = std::make_shared<DM::ColumnFileSchema>(stored);
            auto cache = DM::ColumnFileInMemory(schema).getCache();
            cache->block = std::move(stored);
            DM::ColumnFileInMemory pack(schema, cache);
            DM::ColumnFileInMemoryReader reader(pack, definitions);
            auto decoded = reader.readNextBlock();
            TiForthBlocks::require(decoded.columns() == header.columns() && decoded.rows() == 1 && !reader.readNextBlock(),
                                  "incomplete DeltaMerge historical pack");
            for (size_t i = 0; i < result.size(); ++i)
                result[i]->insertFrom(*decoded.getByPosition(i).column, 0);
        }
        return result;
    }

    std::pair<TiForthProjectionPipeline::Table, tipb::DAGRequest> registerRequest(
        const String & name,
        simdjson::dom::element spec,
        bool historical = false)
    {
        using namespace TiForthProjectionPipeline;
        auto table = readTable(0, spec);
        auto columns = table.header.cloneEmptyColumns();
        if (historical)
            columns = readHistoricalPacks(table.header, spec["defaults"]);
        else
            for (auto row : spec["rows"].get_array().value())
                appendFixtureRow(table.header, columns, row);
        MockColumnInfoVec schema;
        for (const auto & field : table.header)
            schema.push_back({field.name, TiDB::TP::TypeLongLong, field.type->isNullable()});
        context.addMockTable(
            "tiforth",
            name,
            schema,
            table.header.cloneWithColumns(std::move(columns)).getColumnsWithTypeAndName(),
            1);

        String bytes;
        const auto hex = spec["dag"].get_string().value();
        require(hex.size() % 2 == 0, "odd protobuf hex");
        for (size_t i = 0; i < hex.size(); i += 2)
            bytes.push_back(unhex2(hex.data() + i));
        tipb::DAGRequest request;
        require(request.ParseFromString(bytes), "invalid projection DAG");
        auto * scan = request.mutable_root_executor()->mutable_projection()->mutable_child()->mutable_tbl_scan();
        table.id = context.mockStorage()->getTableInfo("tiforth." + name).id;
        scan->set_table_id(table.id);
        for (int i = 0; i < scan->columns_size(); ++i)
            scan->mutable_columns(i)->set_column_id(i);
        return {std::move(table), std::move(request)};
    }
};

TEST_F(TiForthProjectionControls, MockStoragePagesAndCaller)
{
    using namespace TiForthProjectionPipeline;
    simdjson::dom::parser parser;
    const auto fixture = parser.load(inputPath()).value();
    size_t ordinal = 0;
    for (auto spec : fixture.get_array().value())
    {
        const String label(spec["label"].get_string().value());
        const String kind(spec["kind"].get_string().value());
        const String name = "projection_controls_" + std::to_string(++ordinal);
        SCOPED_TRACE(label);
        const auto [table, request] = registerRequest(name, spec);
        const auto historical = label == "integer-defaults"
            ? std::optional(registerRequest(name + "_default_packs", spec, true)) : std::nullopt;
        HostResult modes;
        for (bool enabled : {false, true})
        {
            SCOPED_TRACE(enabled ? "on" : "off");
            HostResult::Ptr defaults;
            HostRows::Ptr historical_rows;
            if (historical)
            {
                auto query = queryContext(name + (enabled ? "_defaults_on" : "_defaults_off"));
                const auto & [stored, dag] = *historical;
                TiForthProjectionPipeline::Run probe(query, stored, enabled, true);
                Registration registration(probe);
                defaults = runPipeline(query, dag, {}, {}, nullptr, 1, {}, true);
                historical_rows = probe.source_rows;
                ASSERT_EQ(probe.audit->bind_attempts, size_t(enabled));
                ASSERT_EQ(probe.audit->fragments, size_t(enabled));
            }
            ProjectionControl control(kind, label, enabled, spec["repeated"].get_bool().value());
            for (auto page : spec["constants"].get_array().value())
            {
                auto & page_names = control.constants.emplace_back();
                for (auto col : page.get_array().value())
                    page_names.emplace_back(col.get_string().value());
            }
            auto query = queryContext(name + (enabled ? "_on" : "_off"));
            query.setSetting("max_memory_usage", Field(UInt64{64} << 20));
            TiForthProjectionPipeline::Run run(query, table, enabled, true);
            Registration registration(run);
            MemoryTrackerPtr account;
            HostRows::Ptr sample;
            auto result = runPipeline(
                query,
                request,
                [&](const Block & page) { control.received(page); },
                [&](std::exception_ptr e) { control.diagnose(e); },
                &account,
                1,
                [&](const Block & header) { sample = fields(header); },
                true);
            ASSERT_TRUE(account);
            auto details = control.finish();
            details->set("sample_fields", sample);
            details->set("query_limit", Poco::Int64(account->getLimit()));
            details->set("query_peak", Poco::Int64(account->getPeak()));
            const auto & audit = *run.audit;
            const bool selected = audit.fragments > 0;
            ASSERT_EQ(audit.bind_attempts, size_t(enabled));
            ASSERT_EQ(selected, enabled);
            ASSERT_EQ(audit.grants.load(), audit.releases.load());
            size_t native_calls = 0;
            for (const auto & event : *run.events)
            {
                const auto e = event.extract<HostResult::Ptr>();
                native_calls += e->getValue<String>("op") == "ExpressionTransformOp"
                    && e->getValue<String>("action") == "transform";
            }
            HostResult::Ptr evidence = new HostResult;
            evidence->set("bind_attempts", U64(audit.bind_attempts));
            evidence->set("bp_calls", U64(audit.fragments));
            evidence->set("fragments", U64(audit.fragments));
            evidence->set("native_calls", U64(native_calls));
            evidence->set("binding", audit.routing);
            evidence->set("pipe_calls", U64(audit.bp.pipe_calls));
            evidence->set("sink_pages", U64(audit.bp.sink_pages));
            evidence->set("bp_eof", U64(audit.source_eof));
            evidence->set("bridge_releases", U64(audit.bridge_releases.load()));
            evidence->set("input_releases", U64(audit.input_releases.load()));
            evidence->set("borrowed_columns", U64(audit.bp.borrowed_columns));
            evidence->set("reused_columns", U64(audit.bp.reused_columns));
            evidence->set("grants", U64(audit.grants.load()));
            evidence->set("releases", U64(audit.releases.load()));
            evidence->set("operators", run.events);
            result->set("route", selected ? "tiforth" : "native");
            result->set("route_evidence", evidence);
            result->set("scan_rows", run.source_rows);
            result->set("dag_hex", TiForthBlocks::hexBytes(request.SerializeAsString()));
            result->set("control", details);
            if (historical)
            {
                result->set("default_reader", "DM::ColumnFileInMemoryReader");
                result->set("default_rows", historical_rows);
                result->set("default_projection", defaults->get("rows"));
                result->set("default_warnings", defaults->get("warnings"));
            }
            modes.set(enabled ? "on" : "off", result);
        }
        report("projection_control/" + label, modes);
    }
}
} // namespace DB::tests
