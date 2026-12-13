#include <Flash/Statistics/ExecutorStatisticsCollector.h>
#include <Storages/DeltaMerge/DeltaMergeStore.h>
#include <Storages/DeltaMerge/RowKeyRange.h>
#include <Storages/RegionQueryInfo.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageDeltaMerge.h>
#include <TiDB/Schema/TiDB.h>

#include "HostTest.h"
#include "../../projection/tiflash-pipeline/State.h"

namespace DB::tests
{
namespace
{
using Bounds = std::vector<std::pair<Int64, Int64>>;

struct RangeInput
{
    String query;
    TableID table;
    Bounds bounds;
    size_t supplied = 0;
    std::vector<std::pair<String, String>> region_keys{};
};

// The MockStorage test adapter has no region input. Supply the same half-open
// handle ranges its real DeltaMerge read takes from the coprocessor request.
std::mutex ranges_mutex;
std::optional<RangeInput> range_input;

Bounds boundsFor(const String & shape, bool two)
{
    const auto first = shape == "restricted" ? 200 : (shape == "source_right" ? 256 : 1);
    const auto end = shape == "restricted" ? 306 : (shape == "source_left" ? 256 : 449);
    return two && first < 256 && 256 < end ? Bounds{{first, 256}, {256, end}} : Bounds{{first, end}};
}

HostRows::Ptr rangeValues(const Bounds & bounds)
{
    HostRows::Ptr values = new HostRows;
    for (const auto & [lo, hi] : bounds)
    {
        HostRows::Ptr pair = new HostRows;
        pair->add(Poco::Int64(lo));
        pair->add(Poco::Int64(hi));
        values->add(pair);
    }
    return values;
}

HostResult::Ptr summaries(DAGContext & dag)
{
    ExecutorStatisticsCollector collector("bounded_read", true);
    collector.initialize(&dag);
    collector.setLocalRUConsumption({});
    const auto response = collector.genExecutionSummaryResponse();
    HostResult::Ptr stages = new HostResult;
    for (const auto & summary : response.execution_summaries())
    {
        HostResult::Ptr stage = new HostResult;
        stage->set("rows", Poco::UInt64(summary.num_produced_rows()));
        stage->set("iterations", Poco::UInt64(summary.num_iterations()));
        stages->set(summary.executor_id(), stage);
    }
    return stages;
}
}

void supplyBoundedReadRanges(Context & query, Int64 table, MvccQueryInfo & mvcc)
{
    std::lock_guard lock(ranges_mutex);
    if (!range_input || range_input->query != query.getCurrentQueryId() || range_input->table != table)
        return;
    range_input->region_keys.clear();
    for (const auto & [start, end] : range_input->bounds)
    {
        auto encoded = DM::RowKeyRange::fromHandleRange(DM::HandleRange(start, end)).toRegionRange(table);
        mvcc.regions_query_info.emplace_back(
            mvcc.regions_query_info.size() + 1, 1, 1, table, encoded, std::vector{encoded});
        const auto & required = mvcc.regions_query_info.back().required_handle_ranges.front();
        range_input->region_keys.emplace_back(
            TiForthBlocks::hexBytes(required.first->toString()), TiForthBlocks::hexBytes(required.second->toString()));
    }
    ++range_input->supplied;
}

class TiForthBoundedReadTest : public TiForthHostTest
{
protected:
    std::map<TableID, HostResult::Ptr> physical_tables;
    tipb::FieldType comparison_field;

    TiForthProjectionPipeline::Table addInput(const String & name, simdjson::dom::element fixture)
    {
        using namespace TiForthProjectionPipeline;
        auto table = readTable(0, fixture);
        auto columns = table.header.cloneEmptyColumns();
        for (auto row : fixture["rows"].get_array().value())
            appendFixtureRow(table.header, columns, row);
        MockColumnInfoVec schema;
        for (const auto & f : table.header)
            schema.push_back({f.name, TiDB::TP::TypeLongLong, f.type->isNullable()});
        context.mockStorage()->setUseDeltaMerge(true);
        context.addMockDeltaMerge(
            {"bounded", name}, schema, table.header.cloneWithColumns(std::move(columns)).getColumnsWithTypeAndName(), 1);
        table.id = context.mockStorage()->getTableInfoForDeltaMerge("bounded." + name).id;
        auto [storage, names, info] = context.mockStorage()->prepareForRead(*context.context, table.id, true);
        EXPECT_EQ(storage->getStore()->getHandle().id, MutSup::extra_handle_id);
        EXPECT_EQ(storage->getStore()->getHandle().name, MutSup::extra_handle_column_name);
        EXPECT_FALSE(storage->getTableInfo().pk_is_handle);
        EXPECT_EQ(storage->getTableInfo().columns.size() + 1, table.header.columns());
        HostResult::Ptr metadata = new HostResult;
        metadata->set("id", Poco::Int64(storage->getTableInfo().id));
        metadata->set("handle_id", Poco::Int64(storage->getStore()->getHandle().id));
        metadata->set("handle_name", storage->getStore()->getHandle().name);
        metadata->set("pk_is_handle", storage->getTableInfo().pk_is_handle);
        HostRows::Ptr declared = new HostRows;
        for (const auto & column : storage->getTableInfo().columns)
        {
            HostResult::Ptr field = new HostResult;
            field->set("id", Poco::Int64(column.id));
            field->set("name", column.name);
            field->set("type", Poco::Int64(column.tp));
            field->set("flags", Poco::UInt64(column.flag));
            declared->add(field);
        }
        metadata->set("declared", declared);
        physical_tables.emplace(table.id, metadata);
        return table;
    }

    tipb::DAGRequest build(const String & name, const String & shape, bool read)
    {
        auto plan = context.scan("bounded", name, true);
        if (!read && !shape.starts_with("source_") && shape != "projection")
            plan.filter(lt(col(shape == "handles" ? "tag" : "a"), shape == "fault_predicate" ? col("b") : lit(Field(Int64{0}))));
        // The stock DeltaMerge mock scan exposes an ascending ordered read.
        // Express descending result order as an actual native TopN over the handle.
        if (shape == "ordered")
            plan.topN("_tidb_rowid", true, 448);
        if (!read && !shape.starts_with("source_") && shape != "predicate")
        {
            if (shape == "handles")
                plan.project({col("_tidb_rowid"), lt(col("tag"), col("_tidb_rowid"))});
            else if (shape == "reordered")
                plan.project({col("a"), lt(col("b"), col("a")), col("b"), col("b")});
            else if (shape == "unsupported" || shape == "wrong_projection")
                plan.project({col("b"), gt(col("a"), col("b"))});
            else
                plan.project({col("b"), lt(col("a"), col("b"))});
            if (shape == "limit" || shape == "wrong_projection" || shape == "reordered" || shape == "offset" || shape == "recovery_limit2")
                plan.limit(shape == "offset" ? 13 : (shape == "recovery_limit2" ? 2 : 10));
        }
        auto request = *plan.build(context);
        // The generic mock SQL binder gives LT/GT an unsigned result. Carry
        // the actual comparison descriptor of these pinned Go statements.
        auto * root = request.mutable_root_executor();
        if (root->has_limit())
            root = root->mutable_limit()->mutable_child();
        if (root->has_projection())
            for (auto & expr : *root->mutable_projection()->mutable_exprs())
                if (expr.tp() == tipb::ExprType::ScalarFunc)
                    expr.mutable_field_type()->CopyFrom(comparison_field);
        request.set_collect_execution_summaries(true);
        return request;
    }

    HostResult::Ptr execute(
        const String & id,
        const TiForthProjectionPipeline::Table & table,
        const tipb::DAGRequest & request,
        const Bounds & bounds,
        bool enabled)
    {
        using namespace TiForthProjectionPipeline;
        auto query = queryContext(id);
        {
            std::lock_guard lock(ranges_mutex);
            range_input.emplace(RangeInput{query.getCurrentQueryId(), table.id, bounds});
        }
        SCOPE_EXIT({ std::lock_guard lock(ranges_mutex); range_input.reset(); });
        TiForthProjectionPipeline::Run run(query, table, enabled, true);
        Registration registration(run);
        HostResult::Ptr stages;
        auto result = runPipeline(query, request, {}, {}, nullptr, 1, {}, true,
                                  [&](DAGContext & dag) { stages = summaries(dag); });
        result->set("stages", stages);
        result->set("request_hex", TiForthBlocks::hexBytes(request.SerializeAsString()));
        result->set("ranges", rangeValues(bounds));
        {
            std::lock_guard lock(ranges_mutex);
            EXPECT_GT(range_input->supplied, 0);
            result->set("mvcc_range_setups", U64(range_input->supplied));
            HostRows::Ptr keys = new HostRows;
            for (const auto & [start, end] : range_input->region_keys)
            {
                HostRows::Ptr pair = new HostRows;
                pair->add(start);
                pair->add(end);
                keys->add(pair);
            }
            result->set("range_keys", keys);
        }
        const auto & audit = *run.audit;
        EXPECT_EQ(audit.grants.load(), audit.releases.load());
        EXPECT_EQ(audit.fragments > 0, audit.bp.pipe_calls > 0);
        result->set("enabled", enabled);
        result->set("route", audit.fragments ? "tiforth" : "native");
        result->set("binding", audit.routing);
        result->set("fragments", U64(audit.fragments));
        result->set("bp_calls", U64(audit.bp.pipe_calls));
        result->set("dm_table", physical_tables.at(table.id));
        return result;
    }
};

TEST_F(TiForthBoundedReadTest, OriginalSparseTable)
try
{
    simdjson::dom::parser parser;
    const auto fixture = parser.load(inputPath()).value();
    const auto field = fixture["comparison_field"];
    comparison_field.set_tp(field["type"].get_int64().value());
    comparison_field.set_flag(field["flags"].get_uint64().value());
    comparison_field.set_flen(field["width"].get_int64().value());
    comparison_field.set_decimal(field["decimal"].get_int64().value());
    const auto current = addInput("sparse_rows", fixture["current"]);
    const auto legacy = addInput("legacy_sparse_rows", fixture["legacy"]);
    SCOPE_EXIT({ context.mockStorage()->clear(); });
    for (auto item : fixture["probes"].get_object().value())
    {
        const String id(item.key);
        const String shape(item.value["shape"].get_string().value());
        const auto bounds = boundsFor(shape, item.value["ranges"].get_uint64().value() == 2);
        const bool old = id.starts_with("legacy/");
        const String name = old ? "legacy_sparse_rows" : "sparse_rows";
        const auto & table = old ? legacy : current;
        auto read = build(name, shape, true);
        auto portable = build(name, shape, false);
        HostResult modes;
        for (bool enabled : {false, true})
        {
            const String mode = enabled ? "on" : "off";
            HostResult::Ptr arm = new HostResult;
            arm->set("read", execute(id + "_read_" + mode, table, read, bounds, enabled));
            arm->set("portable", execute(id + "_portable_" + mode, table, portable, bounds, enabled));
            modes.set(mode, arm);
        }
        report(id, modes);
    }
}
CATCH
}
