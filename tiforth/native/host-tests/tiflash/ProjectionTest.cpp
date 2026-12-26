#include <DataTypes/DataTypeNullable.h>
#include <TiDB/Schema/TiDB.h>

#include "HostTest.h"
#include "../../projection/tiflash-pipeline/State.h"

namespace DB::tests
{
class TiForthProjectionTest : public TiForthHostTest
{
protected:
    TiForthProjectionPipeline::Table addTable(const String & name, simdjson::dom::element spec)
    {
        using namespace TiForthProjectionPipeline;
        auto table = readTable(0, spec);
        auto columns = table.header.cloneEmptyColumns();
        for (auto row : spec["rows"].get_array().value())
            appendFixtureRow(table.header, columns, row);

        MockColumnInfoVec schema;
        for (const auto & field : table.header)
            schema.push_back({field.name, TiDB::TP::TypeLongLong, field.type->isNullable()});
        context.addMockTable("tiforth", name, schema, table.header.cloneWithColumns(std::move(columns)).getColumnsWithTypeAndName(), 1);
        table.id = context.mockStorage()->getTableInfo("tiforth." + name).id;
        return table;
    }
};

TEST_F(TiForthProjectionTest, ExistingProjectionCases)
{
    using namespace TiForthProjectionPipeline;
    simdjson::dom::parser parser;
    const auto fixture = parser.load(inputPath()).value();
    std::map<String, Table> tables;
    for (auto item : fixture["tables"].get_object().value())
        tables.emplace(String(item.key), addTable(String(item.key), item.value));

    for (auto item : fixture["cases"].get_object().value())
    {
        const String id(item.key);
        SCOPED_TRACE(id);
        const auto spec = item.value;
        const auto & table = tables.at(String(spec["table"].get_string().value()));
        auto request = requestFor(id, table);
        auto * scan = request.mutable_root_executor()->mutable_projection()->mutable_child()->mutable_tbl_scan();
        // MockStorage uses zero-based column IDs. Keep the original field descriptors and expression offsets.
        for (int i = 0; i < scan->columns_size(); ++i)
            scan->mutable_columns(i)->set_column_id(i);

        HostResult modes;
        for (bool enabled : {false, true})
        {
            auto query = queryContext(id + (enabled ? "_on" : "_off"));
            TiForthProjectionPipeline::Run run(query, table, enabled, true);
            Registration registration(run);
            size_t output_pages = 0, shared_alias_pages = 0;
            auto result = runPipeline(query, request, [&](const Block & block) {
                ++output_pages;
                if (id == "repeated_column"
                    && block.getByPosition(0).column.get() == block.getByPosition(2).column.get())
                    ++shared_alias_pages;
            }, {}, nullptr, 1, {}, true);
            const auto & audit = *run.audit;
            const bool delegated = audit.fragments > 0;
            ASSERT_EQ(audit.bind_attempts, size_t(enabled));
            ASSERT_EQ(delegated, enabled);
            ASSERT_EQ(audit.grants.load(), audit.releases.load());
            if (id == "repeated_column")
            {
                EXPECT_GT(output_pages, 0);
                EXPECT_EQ(shared_alias_pages, output_pages);
            }
            if (delegated)
            {
                EXPECT_GT(audit.bp.pipe_calls, 0);
                EXPECT_GT(audit.bp.sink_pages, 0);
                EXPECT_EQ(audit.source_eof, 1);
                EXPECT_EQ(audit.bridge_releases.load(), 1);
            }

            size_t native_calls = 0;
            for (const auto & event : *run.events)
            {
                const auto call = event.extract<HostResult::Ptr>();
                native_calls += call->getValue<String>("op") == "ExpressionTransformOp"
                    && call->getValue<String>("action") == "transform";
            }
            if (!delegated)
                EXPECT_GT(native_calls, 0);

            HostResult::Ptr evidence = new HostResult;
            evidence->set("bind_attempts", U64(audit.bind_attempts));
            evidence->set("bp_calls", U64(audit.bp.pipe_calls));
            evidence->set("native_calls", U64(native_calls));
            evidence->set("binding", audit.routing);
            evidence->set("fragments", U64(audit.fragments));
            evidence->set("pipe_calls", U64(audit.bp.pipe_calls));
            evidence->set("bp_eof", U64(audit.source_eof));
            evidence->set("grants", U64(audit.grants.load()));
            evidence->set("releases", U64(audit.releases.load()));
            evidence->set("alias_pages", U64(shared_alias_pages));
            evidence->set("operators", run.events);
            result->set("route", delegated ? "tiforth" : "native");
            result->set("route_evidence", evidence);
            result->set("scan_rows", run.source_rows);
            result->set("dag_hex", TiForthBlocks::hexBytes(request.SerializeAsString()));
            modes.set(enabled ? "on" : "off", result);
        }
        report("projection/" + id, modes);
    }
}
}
