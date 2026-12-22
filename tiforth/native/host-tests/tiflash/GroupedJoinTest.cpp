#include <DataTypes/DataTypesNumber.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Statistics/ExecutorStatisticsCollector.h>
#include <IO/Buffer/WriteBufferFromString.h>
#include <TiDB/Schema/TiDB.h>

#include "HostTest.h"
#include "../../tiflash-pipeline-count/State.h"

#include <map>

namespace DB::tests
{
namespace
{
using namespace TiForthCount;

tipb::DAGRequest joinedRequest(MockDAGRequestContext & context, const Table & table)
{
    // Use the host binder for the inner join and its key types. A complete
    // aggregate exposes [count, key], unlike its underlying one-column scan.
    auto left = context.scan("tiforth", "joined_t");
    auto right = context.scan("tiforth", "joined_t");
    auto request = *left.join(right, tipb::TypeInnerJoin, {col("stored_group")}).build(context);
    auto * root = request.mutable_root_executor();
    auto * join = root->mutable_join();
    root->set_executor_id("inner_join");
    auto group = requestFor(table, false, CountOutput::KeyCount).root_executor();
    for (int side = 0; side < 2; ++side)
    {
        const String prefix = side ? "right" : "left";
        group.set_executor_id(prefix + "_group");
        group.mutable_aggregation()->mutable_child()->set_executor_id(prefix + "_scan");
        *join->mutable_children(side) = group;
    }
    WriteBufferFromOwnString slot;
    encodeDAGInt64(1, slot);
    const String group_slot = slot.releaseStr();
    join->mutable_left_join_keys(0)->set_val(group_slot);
    join->mutable_right_join_keys(0)->set_val(group_slot);
    request.clear_output_offsets();
    for (auto position : {1, 0, 2}) // a.k, a.n, b.n
        request.add_output_offsets(position);
    request.set_collect_execution_summaries(true);
    return request;
}

HostResult::Ptr executionSummaries(DAGContext & dag)
{
    ExecutorStatisticsCollector collector("grouped_join", true);
    collector.initialize(&dag);
    collector.setLocalRUConsumption({});
    const auto response = collector.genExecutionSummaryResponse();
    HostResult::Ptr observed = new HostResult;
    for (const auto & summary : response.execution_summaries())
    {
        HostResult::Ptr stage = new HostResult;
        stage->set("rows", U64(summary.num_produced_rows()));
        stage->set("iterations", U64(summary.num_iterations()));
        if (summary.has_tiflash_join_stats())
            stage->set("joined_rows", U64(summary.tiflash_join_stats().joined_rows()));
        observed->set(summary.executor_id(), stage);
    }
    return observed;
}
}

class TiForthGroupedJoinTest : public TiForthHostTest
{
protected:
    TiForthCount::Table addTable(const String & name, simdjson::dom::array keys, bool id_column)
    {
        auto group = ColumnInt64::create();
        auto id = ColumnInt64::create();
        for (auto key : keys)
        {
            if (id_column)
                id->getData().push_back(static_cast<Int64>(group->size()));
            group->getData().push_back(key.get_int64().value());
        }
        auto type = std::make_shared<DataTypeInt64>();
        Block block;
        MockColumnInfoVec schema;
        if (id_column)
        {
            block.insert({std::move(id), type, "stored_id"});
            schema.push_back({"stored_id", TiDB::TP::TypeLongLong, false});
        }
        block.insert({std::move(group), type, "stored_group"});
        schema.push_back({"stored_group", TiDB::TP::TypeLongLong, false});
        context.addMockTable("tiforth", name, schema, block.getColumnsWithTypeAndName(), 1);
        return {context.mockStorage()->getTableInfo("tiforth." + name).id, block.cloneEmpty()};
    }
};

TEST_F(TiForthGroupedJoinTest, BothGroupsReadTheOriginalTable)
{
    using namespace TiForthCount;
    simdjson::dom::parser parser;
    const auto fixture = parser.load(inputPath()).value();
    const auto keys = fixture["t"]["keys"].get_array().value();
    const auto table = addTable("joined_t", keys, false);
    auto joined = joinedRequest(context, table);
    auto read = *context.scan("tiforth", "joined_t").build(context);
    HostResult modes;
    for (bool enabled : {false, true})
    {
        const String id = enabled ? "joined_on" : "joined_off";
        auto bare_query = queryContext(id + "_input");
        auto bare = runPipeline(bare_query, read, {}, {}, nullptr, 1, {}, true);
        bare->set("request_wire_hex", TiForthBlocks::hexBytes(read.SerializeAsString()));
        auto scan_rows = bare->getArray("rows");
        ASSERT_EQ(scan_rows->size(), keys.size());
        for (size_t i = 0; auto key : keys)
            EXPECT_EQ(scan_rows->getArray(i++)->getElement<I64>(0), key.get_int64().value());

        auto query = queryContext(id);
        // Use native per-executor profiles for this two-branch request.
        TiForthCount::Run run(query, enabled, false, 0);
        ASSERT_EQ(active.exchange(&run), nullptr);
        SCOPE_EXIT({ active = nullptr; });
        HostResult::Ptr summaries;
        auto result = runPipeline(query, joined, [&](const Block & page) {
            ASSERT_EQ(page.columns(), 3);
            EXPECT_EQ(page.getByPosition(0).type->getTypeId(), TypeIndex::Int64);
            EXPECT_EQ(page.getByPosition(1).type->getTypeId(), TypeIndex::UInt64);
            EXPECT_EQ(page.getByPosition(2).type->getTypeId(), TypeIndex::UInt64);
        }, {}, nullptr, 1, {}, true, [&](DAGContext & dag) { summaries = executionSummaries(dag); });
        const auto delivered = result->getArray("rows")->size();
        ASSERT_EQ(summaries->size(), 5);
        U64 native_calls = 0;
        for (const String stage : {"left_scan", "right_scan", "left_group", "right_group", "inner_join"})
        {
            auto stats = summaries->getObject(stage);
            ASSERT_TRUE(stats);
            EXPECT_EQ(stats->getValue<U64>("rows"), stage.ends_with("_scan") ? keys.size() : delivered);
            EXPECT_GT(stats->getValue<U64>("iterations"), 0);
            native_calls += stats->getValue<U64>("iterations");
        }
        EXPECT_EQ(summaries->getObject("inner_join")->getValue<U64>("joined_rows"), delivered);
        EXPECT_EQ(run.native_nested_aggregates, enabled ? 0 : 2);
        EXPECT_EQ(run.branches.size(), enabled ? 2 : 0);
        size_t merges = 0, submissions = 0;
        HostRows::Ptr plans = new HostRows;
        for (const auto & [_, branch] : run.branches)
        {
            EXPECT_EQ(branch->merges, 1);
            EXPECT_EQ(branch->audit->grants.load(), branch->audit->releases.load());
            merges += branch->merges;
            submissions += branch->bind_attempts;
            for (const auto & pb : branch->submitted_aggregations)
                plans->add(TiForthBlocks::hexBytes(pb));
        }
        EXPECT_FALSE(run.fragment);
        EXPECT_EQ(run.merges, 0);
        EXPECT_EQ(run.audit->grants.load(), 0);
        HostResult::Ptr evidence = new HostResult;
        evidence->set("enabled", run.enabled);
        evidence->set("native_calls", U64(run.native_nested_aggregates));
        evidence->set("join_iterations", summaries->getObject("inner_join")->getValue<U64>("iterations"));
        evidence->set("native_profile_iterations", native_calls);
        evidence->set("bind_attempts", U64(submissions));
        evidence->set("bound_plans", plans);
        evidence->set("bp_calls", U64(merges));
        evidence->set("execution_summaries", summaries);
        evidence->set("native_nested_aggregates", U64(run.native_nested_aggregates));
        result->set("route", merges ? "tiforth" : "native");
        result->set("route_evidence", evidence);
        result->set("request_wire_hex", TiForthBlocks::hexBytes(joined.SerializeAsString()));
        result->set("bare_scan", bare);
        modes.set(enabled ? "on" : "off", result);
    }
    report("count/joined", modes);
}

TEST_F(TiForthGroupedJoinTest, ClusteredTableColumns)
{
    using namespace TiForthCount;
    simdjson::dom::parser parser;
    const auto fixture = parser.load(inputPath()).value();
    const auto keys = fixture["t"]["keys"].get_array().value();
    const auto table = addTable("clustered_t", keys, true);
    const auto read = *context.scan("tiforth", "clustered_t").build(context);
    const auto group = requestFor(table, false, CountOutput::KeyCount);
    HostResult modes;
    for (bool enabled : {false, true})
    {
        const String id = enabled ? "clustered_on" : "clustered_off";
        auto input = queryContext(id + "_input");
        auto bare = runPipeline(input, read, {}, {}, nullptr, 1, {}, true);
        bare->set("request_wire_hex", TiForthBlocks::hexBytes(read.SerializeAsString()));
        auto source = bare->getArray("rows");
        ASSERT_EQ(source->size(), keys.size());
        for (size_t i = 0; auto key : keys)
        {
            auto row = source->getArray(i);
            EXPECT_EQ(row->getElement<I64>(0), static_cast<I64>(i));
            EXPECT_EQ(row->getElement<I64>(1), key.get_int64().value());
            ++i;
        }
        auto query = queryContext(id);
        TiForthCount::Run run(query, enabled, true, 0);
        ASSERT_EQ(active.exchange(&run), nullptr);
        tracing = true;
        SCOPE_EXIT({ tracing = false; active = nullptr; });
        auto result = runPipeline(query, group, {}, {}, nullptr, 1, {}, true);
        U64 native_calls = 0, bp_calls = 0;
        for (const auto & event : *run.events)
        {
            const auto call = event.extract<HostResult::Ptr>();
            const auto op = call->getValue<String>("op");
            const auto action = call->getValue<String>("action");
            native_calls += op == "AggregateBuildSinkOp" && action == "prefix";
            bp_calls += op == "TiForthCountBuildSinkOp" && action == "write";
        }
        EXPECT_EQ(native_calls != 0, !enabled);
        EXPECT_EQ(bp_calls != 0, enabled);
        EXPECT_EQ(run.merges, size_t(enabled));
        EXPECT_EQ(run.source_keys->size(), keys.size());
        HostResult::Ptr evidence = new HostResult;
        evidence->set("enabled", run.enabled);
        evidence->set("native_calls", native_calls);
        evidence->set("bp_calls", bp_calls);
        HostRows::Ptr plans = new HostRows;
        for (const auto & pb : run.submitted_aggregations)
            plans->add(TiForthBlocks::hexBytes(pb));
        evidence->set("bind_attempts", U64(run.bind_attempts));
        evidence->set("bound_plans", plans);
        evidence->set("merge_calls", U64(run.merges));
        evidence->set("input_releases", U64(run.audit->inputs.load()));
        result->set("route", bp_calls ? "tiforth" : "native");
        result->set("route_evidence", evidence);
        result->set("source_keys", run.source_keys);
        result->set("bare_scan", bare);
        result->set("request_wire_hex", TiForthBlocks::hexBytes(group.SerializeAsString()));
        modes.set(enabled ? "on" : "off", result);
    }
    report("count/clustered_t", modes);
}
}
