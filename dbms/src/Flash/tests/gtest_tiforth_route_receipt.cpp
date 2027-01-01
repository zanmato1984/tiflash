// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// BoundDiagnostic.h pulls in simdjson, which must precede the `eq` macro
// that TestUtils/mockExecutor.h defines.
// clang-format off
#include "../../../../tiforth/native/tiflash-bound/BoundDiagnostic.h"
#include "../../../../tiforth/native/tiflash-bound/BoundPlan.h"
#include "../../../../tiforth/native/tiflash-bound/LaneMemory.h"
#include "../../../../tiforth/native/tiflash-bound/NativeBlock.h"
#include "../../../../tiforth/native/tiflash/QueryAllocator.h"
// clang-format on

#include <Common/FailPoint.h>
#include <Common/MemoryTrackerSetter.h>
#include <Common/TiFlashException.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypesNumber.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Executor/PipelineExecutorContext.h>
#include <Flash/Pipeline/Exec/PipelineExecBuilder.h>
#include <Flash/Pipeline/PipelineBuilder.h>
#include <Flash/Planner/PhysicalPlan.h>
#include <Flash/Planner/PhysicalPlanVisitor.h>
#include <IO/Buffer/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTOrderByElement.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <TestUtils/ExecutorTestUtils.h>
#include <TestUtils/mockExecutor.h>

#include <algorithm>
#include <atomic>
#include <ext/scope_guard.h>
#include <limits>
#include <map>
#include <numeric>
#include <optional>
#include <string_view>
#include <tuple>

namespace DB
{
namespace FailPoints
{
extern const char exception_during_spill[];
extern const char random_marked_for_auto_spill[];
} // namespace FailPoints
namespace tests
{
namespace
{
// A receipt clock that advances one microsecond per read: every span a lane
// measures is positive, and spans that do not overlap add up.
UInt64 tick()
{
    static std::atomic<UInt64> now{0};
    return now += 1000;
}

class CollectingSinkOp : public SinkOp
{
public:
    CollectingSinkOp(PipelineExecutorContext & exec, Blocks & blocks_)
        : SinkOp(exec, "")
        , blocks(blocks_)
    {}
    String getName() const override { return "CollectingSinkOp"; }

protected:
    OperatorStatus writeImpl(Block && block) override
    {
        if (!block)
            return OperatorStatus::FINISHED;
        blocks.push_back(std::move(block));
        return OperatorStatus::NEED_INPUT;
    }

private:
    Blocks & blocks;
};

// The Pipeline lanes of one TiForth execution, which the test steps one at a
// time: the order in which lanes reach a shared LIMIT is the test's.
class SteppedLanes
{
public:
    SteppedLanes(Context & ctx, MockStorage * storage, tipb::DAGRequest & request, size_t concurrency)
        : dag(request, "stepped_lanes", concurrency)
        , exec("", "stepped_lanes", MemoryTracker::create(), &dag)
        , blocks(concurrency)
    {
        TiFlashTestEnv::setUpTestContext(ctx, &dag, storage, TestType::EXECUTOR_TEST);
        dag.switchToPipelineMode();
        dag.tiforth = {.enabled = true, .route_receipt = true};
        registration.emplace(ctx, observation, true);
        PhysicalPlan plan(ctx, "stepped_lanes");
        plan.build(&request);
        const auto root = plan.outputAndOptimize();
        PipelineBuilder pipeline("stepped_lanes");
        root->buildPipeline(pipeline, ctx, exec);
        PipelineExecGroupBuilder group;
        PhysicalPlanVisitor::visitPostOrder(root, [&](const PhysicalPlanNodePtr & node) {
            node->buildPipelineExecGroup(exec, group, ctx, concurrency);
        });
        RUNTIME_CHECK(group.concurrency() == concurrency, group.concurrency());
        for (size_t lane = 0; lane < concurrency; ++lane)
            group.getCurBuilder(lane).setSinkOp(std::make_unique<CollectingSinkOp>(exec, blocks[lane]));
        lanes = group.build(false);
        for (auto & lane : lanes)
            lane->executePrefix();
    }

    // Reads at most one block from the lane's source.
    OperatorStatus step(size_t lane) { return lanes[lane]->execute(); }
    void drain(size_t lane)
    {
        while (step(lane) != OperatorStatus::FINISHED) {}
    }
    // Rows an executor has given the one above it, over all lanes.
    size_t produced(const String & executor)
    {
        size_t rows = 0;
        for (const auto & lane : dag.getOperatorProfileInfosMap().at(executor))
            rows += lane->rows;
        return rows;
    }
    std::vector<Int64> rows(size_t lane) const
    {
        std::vector<Int64> values;
        for (const auto & block : blocks[lane])
            for (size_t row = 0; row < block.rows(); ++row)
                values.push_back((*block.getByPosition(0).column)[row].get<Int64>());
        return values;
    }

private:
    DAGContext dag;
    PipelineExecutorContext exec;
    TiForthBound::Observation observation;
    std::optional<TiForthBound::Registration> registration;
    std::vector<Blocks> blocks;
    PipelineExecGroup lanes;
};
} // namespace

// The TiForth switch costs nothing while it is off (plan.md C-1). Without a
// route receipt the query constructs no TiForth registration and writes no
// route record. The receipt alone records the off arm exactly as before: the
// scan on the host, every other executor native with reason `switch_off`.
// The switch alone binds through its registration but writes no record.
class TiForthRouteReceiptTest : public ExecutorTest
{
public:
    void initializeContext() override
    {
        ExecutorTest::initializeContext();
        context.addMockTable(
            {"test_db", "receipt"},
            {{"a", TiDB::TP::TypeLongLong}, {"b", TiDB::TP::TypeLongLong}},
            {toNullableVec<Int64>("a", {1, 2, 3, {}}), toNullableVec<Int64>("b", {4, 5, 6, 7})});
        context.addMockTable(
            {"test_db", "boundary"},
            {{"a", TiDB::TP::TypeLongLong}, {"s", TiDB::TP::TypeString}},
            {toNullableVec<Int64>("a", {1, 2, 3, 4}), toNullableVec<String>("s", {"x", "yy", "zzz", "wwww"})});
    }

    struct Arm
    {
        ColumnsWithTypeAndName result;
        size_t registrations = 0;
        size_t expression_binds = 0;
        size_t expression_compiles = 0;
        std::vector<String> records, boundaries, closes;
        // What each executor reports to TiDB's EXPLAIN ANALYZE.
        std::map<String, size_t> rows;
        std::map<String, UInt64> times;
    };

    // An internal query has no memory limit of its own.
    Arm runArm(
        const std::shared_ptr<tipb::DAGRequest> & request,
        bool enabled,
        bool receipt,
        size_t concurrency = 1,
        bool internal = true)
    {
        context.context->setSetting("tiforth_enabled", Field(UInt64(enabled)));
        context.context->setSetting("tiforth_route_receipt", Field(UInt64(receipt)));
        TiForthBound::ReceiptProbe probe;
        probe.clock = tick;
        TiForthBound::installReceiptProbe(&probe);
        SCOPE_EXIT({ TiForthBound::installReceiptProbe(nullptr); });
        Arm arm;
        DAGContext dag(*request, dag_context_ptr->log->identifier(), concurrency);
        arm.result = executeStreams(&dag, internal);
        for (const auto & [id, lanes] : dag.getOperatorProfileInfosMap())
            for (const auto & lane : lanes)
            {
                arm.rows[id] += lane->rows;
                arm.times[id] += lane->execution_time;
            }
        std::lock_guard lock(probe.mutex);
        arm.registrations = probe.registrations.load();
        arm.expression_binds = probe.expression_binds.load();
        arm.expression_compiles = probe.expression_compiles.load();
        arm.records = probe.records;
        arm.boundaries = probe.boundaries;
        arm.closes = probe.closes;
        return arm;
    }

    // Declare the request the way TiDB does where the mock differs; TiForth's
    // catalog declines each mock form (F11). TiDB declares a collation on every
    // string column its table scan reads, where the mock leaves 0. Go declares
    // a comparison, and BIGINT arithmetic over signed operands, as signed
    // BIGINT, where the mock declares every such call UNSIGNED (tiforth-host-
    // binding call.rs compatible_result). This test's calls take signed BIGINT.
    static void signedCalls(tipb::Expr & expr)
    {
        if (expr.tp() != tipb::ExprType::ScalarFunc)
            return;
        expr.mutable_field_type()->set_flag(expr.field_type().flag() & ~static_cast<UInt32>(TiDB::ColumnFlagUnsigned));
        for (auto & child : *expr.mutable_children())
            signedCalls(child);
    }

    // ORDER BY the expressions, each with whether it is descending.
    static ASTPtr orderBy(const std::vector<std::pair<ASTPtr, bool>> & keys)
    {
        auto items = std::make_shared<ASTExpressionList>();
        for (const auto & [key, desc] : keys)
        {
            const int direction = desc ? -1 : 1;
            ASTPtr no_locale;
            items->children.push_back(std::make_shared<ASTOrderByElement>(direction, direction, false, no_locale));
            items->children.back()->children.push_back(key);
        }
        return items;
    }

    // A key is such a call, or names a column that may be the result of one.
    static void signedKey(tipb::Expr & expr)
    {
        if (expr.tp() == tipb::ExprType::ColumnRef)
            expr.mutable_field_type()->set_flag(
                expr.field_type().flag() & ~static_cast<UInt32>(TiDB::ColumnFlagUnsigned));
        signedCalls(expr);
    }

    static std::shared_ptr<tipb::DAGRequest> likeTiDB(std::shared_ptr<tipb::DAGRequest> request)
    {
        auto * executor = request->mutable_root_executor();
        while (!executor->has_tbl_scan() && !executor->has_exchange_receiver())
        {
            if (executor->has_selection())
            {
                for (auto & condition : *executor->mutable_selection()->mutable_conditions())
                    signedCalls(condition);
                executor = executor->mutable_selection()->mutable_child();
            }
            else if (executor->has_projection())
            {
                for (auto & expr : *executor->mutable_projection()->mutable_exprs())
                    signedCalls(expr);
                executor = executor->mutable_projection()->mutable_child();
            }
            else if (executor->has_limit())
                executor = executor->mutable_limit()->mutable_child();
            else if (executor->has_topn())
            {
                for (auto & item : *executor->mutable_topn()->mutable_order_by())
                    signedKey(*item.mutable_expr());
                executor = executor->mutable_topn()->mutable_child();
            }
            else if (executor->has_sort())
            {
                for (auto & item : *executor->mutable_sort()->mutable_byitems())
                    signedKey(*item.mutable_expr());
                executor = executor->mutable_sort()->mutable_child();
            }
            else if (executor->has_window())
            {
                auto & window = *executor->mutable_window();
                for (auto * keys : {window.mutable_partition_by(), window.mutable_order_by()})
                    for (auto & item : *keys)
                        signedKey(*item.mutable_expr());
                if (window.frame().start().has_frame_range())
                    signedCalls(*window.mutable_frame()->mutable_start()->mutable_frame_range());
                if (window.frame().end().has_frame_range())
                    signedCalls(*window.mutable_frame()->mutable_end()->mutable_frame_range());
                executor = window.mutable_child();
            }
            else if (executor->has_aggregation())
                executor = executor->mutable_aggregation()->mutable_child();
            else
                throw Exception("likeTiDB expects unary executors over a table scan");
        }
        if (executor->has_tbl_scan())
            for (auto & column : *executor->mutable_tbl_scan()->mutable_columns())
                if (column.tp() == TiDB::TypeString)
                    column.set_collation(-TiDB::ITiDBCollator::UTF8MB4_BIN);
        return request;
    }

    static std::map<String, Poco::JSON::Object::Ptr> byPlan(const std::vector<String> & lines)
    {
        std::map<String, Poco::JSON::Object::Ptr> records;
        std::map<String, std::string_view> serialized;
        for (const auto & line : lines)
        {
            auto record = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
            EXPECT_EQ(record->getValue<String>("host"), "tiflash") << line;
            // An aggregation that runs natively first records why: no route.
            if (record->has("reason") && !record->has("engine"))
                continue;
            const auto id = record->getValue<String>("plan_id");
            // Each task can open the same node. The routing decision must agree across opens.
            if (const auto [previous, inserted] = serialized.emplace(id, line); inserted)
                records.emplace(id, std::move(record));
            else
                EXPECT_EQ(previous->second, std::string_view{line}) << id;
        }
        return records;
    }

    /// Every executor of the request ran in TiForth or belongs to the host. The
    /// final projection TiFlash adds for its client stays native (F04).
    static void expectNoNativeExecutor(const std::vector<String> & lines)
    {
        for (const auto & [id, record] : byPlan(lines))
            if (!id.ends_with(":final_projection"))
                EXPECT_NE(record->getValue<String>("engine"), "native") << id;
    }

    void expectBadRequest(const std::shared_ptr<tipb::DAGRequest> & request, const String & problem)
    {
        try
        {
            runArm(request, true, true);
            ADD_FAILURE() << "the statement did not fail";
        }
        catch (const Exception & e)
        {
            EXPECT_NE(e.message().find("TiForth cannot run"), String::npos) << e.message();
            EXPECT_NE(e.message().find(problem), String::npos) << e.message();
        }
    }

    /// `projection_opens` defaults to one open per input stream. A native
    /// Projection whose actions are empty adds no operator and so records no
    /// open: see the DECIMAL SUM case.
    static void expectBlockingAggregateOpens(
        const std::vector<String> & lines,
        const tipb::Executor & aggregate,
        size_t input_streams,
        std::optional<size_t> projection_opens = std::nullopt)
    {
        std::map<String, size_t> opens;
        for (const auto & line : lines)
        {
            const auto record = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
            ++opens[record->getValue<String>("plan_id")];
        }
        const auto & projection = aggregate.aggregation().child();
        EXPECT_EQ(opens[projection.projection().child().executor_id()], input_streams);
        EXPECT_EQ(opens[projection.executor_id()], projection_opens.value_or(input_streams));
        // There is also one source that publishes the aggregated result.
        EXPECT_EQ(opens[aggregate.executor_id()], input_streams + 1);
    }
};

TEST_F(TiForthRouteReceiptTest, SwitchOffWithoutReceiptCostsNothing)
try
{
    const auto request
        = context.scan("test_db", "receipt").filter(gt(col("a"), lit(Field(static_cast<Int64>(1))))).build(context);
    const auto & selection = request->root_executor();
    const auto & scan = selection.selection().child();
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });

    // Production: the switch and the receipt are off.
    const auto off = runArm(request, false, false);
    EXPECT_EQ(off.registrations, 0U);
    EXPECT_TRUE(off.records.empty());

    // The receipt registers the query and records the off arm.
    const auto receipt = runArm(request, false, true);
    ASSERT_COLUMNS_EQ_UR(off.result, receipt.result);
    EXPECT_EQ(receipt.registrations, 1U);
    std::map<String, std::pair<String, String>> routes;
    for (const auto & line : receipt.records)
    {
        SCOPED_TRACE(line);
        const auto record = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
        EXPECT_EQ(record->getValue<String>("host"), "tiflash");
        EXPECT_EQ(record->getValue<String>("switch"), "off");
        EXPECT_FALSE(record->has("cause"));
        const auto engine = record->getValue<String>("engine");
        const auto reason = record->has("reason") ? record->getValue<String>("reason") : String{};
        EXPECT_TRUE(engine == "host" || engine == "native");
        EXPECT_EQ(reason, engine == "native" ? "switch_off" : "");
        routes[record->getValue<String>("plan_id")] = {engine, reason};
    }
    EXPECT_EQ(routes[scan.executor_id()], (std::pair<String, String>{"host", ""}));
    EXPECT_EQ(routes[selection.executor_id()], (std::pair<String, String>{"native", "switch_off"}));

    // The switch alone registers the query and writes no record.
    const auto enabled = runArm(request, true, false);
    ASSERT_COLUMNS_EQ_UR(off.result, enabled.result);
    EXPECT_EQ(enabled.registrations, 1U);
    EXPECT_TRUE(enabled.records.empty());
}
CATCH

TEST_F(TiForthRouteReceiptTest, RecordsOriginalChildrenForTreeAndFlatRequests)
{
    enablePipeline(true);
    const auto tree = likeTiDB(
        context.scan("test_db", "receipt").project({plusInt(col("a"), lit(Field(Int64{1})))}).build(context));
    const auto & project = tree->root_executor();
    const auto & scan = project.projection().child();
    auto flat = std::make_shared<tipb::DAGRequest>(*tree);
    flat->clear_root_executor();
    *flat->add_executors() = scan;
    *flat->add_executors() = project;
    flat->mutable_executors(1)->mutable_projection()->clear_child();

    const auto projection_id = project.executor_id();
    const auto scan_id = scan.executor_id();
    const auto final_id = projection_id + ":final_projection";
    const std::map<String, std::vector<String>> expected{
        {scan_id, {}},
        {projection_id, {scan_id}},
        {final_id, {projection_id}},
        {"get_result_sink", {final_id}},
    };
    for (const bool enabled : {false, true})
    {
        SCOPED_TRACE(enabled);
        const auto tree_arm = runArm(tree, enabled, true);
        const auto flat_arm = runArm(flat, enabled, true);
        ASSERT_COLUMNS_EQ_UR(tree_arm.result, flat_arm.result);
        for (const auto * arm : {&tree_arm, &flat_arm})
        {
            const auto routes = byPlan(arm->records);
            ASSERT_EQ(routes.size(), expected.size());
            for (const auto & [id, child_ids] : expected)
            {
                ASSERT_TRUE(routes.contains(id)) << id;
                const auto children = routes.at(id)->getArray("children");
                ASSERT_TRUE(children) << id;
                ASSERT_EQ(children->size(), child_ids.size()) << id;
                for (size_t i = 0; i < child_ids.size(); ++i)
                    EXPECT_EQ(children->getElement<String>(i), child_ids[i]) << id;
            }
        }
    }
}

TEST_F(TiForthRouteReceiptTest, ProjectionPrunesInputsWithoutDroppingRows)
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });

    for (const bool filter : {false, true})
    {
        for (const bool constant : {false, true})
        {
            SCOPED_TRACE(fmt::format("filter={} constant={}", filter, constant));
            auto input = context.scan("test_db", "boundary");
            if (filter)
                input.filter(gt(col("a"), lit(Field(Int64{1}))));
            const auto request = likeTiDB(input.project({constant ? lit(Field(Int64{7})) : col("s")}).build(context));
            const auto off = runArm(request, false, true);
            const auto on = runArm(request, true, true);
            ASSERT_COLUMNS_EQ_UR(off.result, on.result);
            ASSERT_EQ(on.result.size(), 1);
            EXPECT_EQ(on.result.front().column->size(), filter ? 3 : 4);
            EXPECT_EQ(on.expression_binds, filter ? 2 : 1);
            EXPECT_EQ(on.expression_compiles, 1);
            EXPECT_EQ(on.closes.size(), 1);
        }
    }
}

TEST_F(TiForthRouteReceiptTest, ExpressionStageCompilesOnceForTwoTasks)
try
{
    enablePipeline(true);
    context.addMockTable(
        {"test_db", "two_tasks"},
        {{"a", TiDB::TP::TypeLongLong}},
        {toNullableVec<Int64>("a", {1, 2, 3, 4})},
        2);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    const auto request
        = likeTiDB(context.scan("test_db", "two_tasks").filter(gt(col("a"), lit(Field(Int64(1))))).build(context));
    const auto & filter_id = request->root_executor().executor_id();

    const auto off = runArm(request, false, true, 2);
    EXPECT_EQ(off.expression_binds, 0U);
    EXPECT_EQ(off.expression_compiles, 0U);
    const auto on = runArm(request, true, true, 2);
    ASSERT_COLUMNS_EQ_UR(off.result, on.result);
    EXPECT_EQ(on.expression_binds, 1U);
    EXPECT_EQ(on.expression_compiles, 1U);

    std::map<UInt64, UInt64> task_rows;
    for (const auto & line : on.boundaries)
    {
        const auto record = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
        if (record->getValue<String>("plan_id") != filter_id)
            continue;
        SCOPED_TRACE(line);
        const auto rows = record->getValue<Poco::UInt64>("boundary_out_rows");
        EXPECT_GT(rows, 0U);
        EXPECT_TRUE(task_rows.emplace(record->getValue<Poco::UInt64>("lane"), rows).second);
    }
    ASSERT_EQ(task_rows.size(), 2U);
    ASSERT_EQ(task_rows.count(0), 1U);
    ASSERT_EQ(task_rows.count(1), 1U);
    EXPECT_EQ(task_rows.at(0) + task_rows.at(1), 3U);

    EXPECT_TRUE(off.closes.empty());
    ASSERT_EQ(on.closes.size(), 1U);
    const auto close = Poco::JSON::Parser().parse(on.closes.front()).extract<Poco::JSON::Object::Ptr>();
    EXPECT_EQ(close->getValue<String>("record"), "close");
    EXPECT_EQ(close->getValue<String>("plan_id"), filter_id);
    EXPECT_EQ(close->getValue<Poco::UInt64>("imports"), 1U);
    EXPECT_EQ(close->getValue<Poco::UInt64>("exports"), 1U);
    EXPECT_GE(close->getValue<Poco::UInt64>("import_pages"), 2U);
    EXPECT_GE(close->getValue<Poco::UInt64>("export_pages"), 2U);
}
CATCH

// The healthy sibling may observe BP cancellation before the failing task
// reports the SQL error to the host scheduler.
TEST_F(TiForthRouteReceiptTest, ExpressionSiblingCancellationPreservesSqlError)
try
{
    enablePipeline(true);
    context.addMockTable(
        {"test_db", "two_tasks"},
        {{"a", TiDB::TP::TypeLongLong}},
        {toNullableVec<Int64>("a", {1, std::numeric_limits<Int64>::max(), 2, 3, 4, 5, 6, 7})},
        2);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    context.context->setSetting("tiforth_enabled", Field(UInt64(1)));
    context.context->setSetting("tiforth_route_receipt", Field(UInt64(1)));
    const auto request = likeTiDB(
        context.scan("test_db", "two_tasks").project({plusInt(col("a"), lit(Field(Int64(1))))}).build(context));
    const auto & projection_id = request->root_executor().executor_id();

    for (int attempt = 0; attempt < 20; ++attempt)
    {
        SCOPED_TRACE(attempt);
        TiForthBound::ReceiptProbe probe;
        TiForthBound::installReceiptProbe(&probe);
        SCOPE_EXIT({ TiForthBound::installReceiptProbe(nullptr); });
        try
        {
            executeStreams(request, 2);
            FAIL() << "expected BIGINT overflow";
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), 1690);
            EXPECT_NE(e.message().find("BIGINT value is out of range"), String::npos) << e.message();
        }

        std::lock_guard lock(probe.mutex);
        size_t tiforth_opens = 0;
        for (const auto & line : probe.records)
        {
            const auto record = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
            if (record->getValue<String>("plan_id") != projection_id)
                continue;
            SCOPED_TRACE(line);
            EXPECT_EQ(record->getValue<String>("switch"), "on");
            EXPECT_EQ(record->getValue<String>("engine"), "tiforth");
            ++tiforth_opens;
        }
        EXPECT_GT(tiforth_opens, 0U);
    }
}
CATCH

TEST_F(TiForthRouteReceiptTest, FusedProjectionsPreserveWholeBlockErrorOrder)
try
{
    enablePipeline(true);
    constexpr size_t rows = 16384;
    std::vector<Int64> first_values(rows, 0);
    std::vector<Int64> second_values(rows, 0);
    first_values[8192] = std::numeric_limits<Int64>::max();
    second_values[4096] = std::numeric_limits<Int64>::max();
    context.addMockTable(
        {"test_db", "projection_errors"},
        {{"a", TiDB::TP::TypeLongLong, false}, {"b", TiDB::TP::TypeLongLong, false}},
        {toVec<Int64>("a", first_values), toVec<Int64>("b", second_values)},
        1);
    const UInt64 was_block_size = context.context->getSettingsRef().max_block_size;
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("max_block_size", Field(was_block_size));
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    context.context->setSetting("max_block_size", Field(UInt64{rows}));
    context.context->setSetting("tiforth_route_receipt", Field(UInt64{1}));
    const auto first_expr = plusInt(col("a"), lit(Field(Int64{3})));
    const auto second_expr = plusInt(col("b"), lit(Field(Int64{1})));
    const auto first
        = likeTiDB(context.scan("test_db", "projection_errors").project({col("b"), first_expr}).build(context));
    const auto second = likeTiDB(context.scan("test_db", "projection_errors").project({second_expr}).build(context));
    const auto chain = likeTiDB(context.scan("test_db", "projection_errors")
                                    .project({col("b"), first_expr})
                                    .project({col(first_expr->getColumnName()), second_expr})
                                    .build(context));

    const auto failure = [&](const auto & request) -> std::pair<int, String> {
        try
        {
            executeStreams(request, 1);
        }
        catch (const DB::Exception & error)
        {
            return {error.code(), error.message()};
        }
        ADD_FAILURE() << "expected a Projection overflow";
        return {};
    };
    // Native TiFlash wraps signed addition overflow (#refine:#94).
    // Go reports 1690, which both standalone TiForth stages and the fused plan must preserve.
    context.context->setSetting("tiforth_enabled", Field(UInt64{1}));
    const auto first_error = failure(first);
    const auto second_error = failure(second);
    EXPECT_EQ(first_error.first, 1690);
    EXPECT_EQ(second_error.first, 1690);
    ASSERT_NE(first_error, second_error);
    TiForthBound::ReceiptProbe probe;
    TiForthBound::installReceiptProbe(&probe);
    SCOPE_EXIT({ TiForthBound::installReceiptProbe(nullptr); });
    EXPECT_EQ(failure(chain), first_error);
    const auto & root = chain->root_executor();
    const auto & child = root.projection().child();
    const auto routes = byPlan(probe.records);
    ASSERT_TRUE(routes.contains(child.executor_id()));
    EXPECT_EQ(routes.at(child.executor_id())->getValue<String>("folded_into"), root.executor_id());
}
CATCH

// Two lanes of four two-row blocks share one LIMIT. A lane stops before its
// next block once another lane has taken the last row.
TEST_F(TiForthRouteReceiptTest, LimitStopsEveryLaneBeforeItsNextBlock)
try
{
    enablePipeline(true);
    std::vector<Int64> values(16);
    std::iota(values.begin(), values.end(), 1);
    context.addMockTable(
        {"test_db", "limit_lanes"},
        {{"a", TiDB::TP::TypeLongLong, false}},
        {toVec<Int64>("a", values)},
        2);
    const UInt64 was_block_size = context.context->getSettingsRef().max_block_size;
    SCOPE_EXIT({ context.context->setSetting("max_block_size", Field(was_block_size)); });
    context.context->setSetting("max_block_size", Field(UInt64{2}));

    const auto positive = gt(col("a"), lit(Field(Int64{0})));
    const auto scan = [&] {
        return context.scan("test_db", "limit_lanes");
    };
    const std::vector<std::shared_ptr<tipb::DAGRequest>> requests{
        likeTiDB(scan().limit(5).build(context)),
        likeTiDB(scan().filter(positive).limit(5).build(context)),
        likeTiDB(scan().project({plusInt(col("a"), lit(Field(Int64{0})))}).limit(5).build(context)),
        likeTiDB(scan().limit(5).project({plusInt(col("a"), lit(Field(Int64{0})))}).build(context)),
        likeTiDB(scan().filter(positive).limit(5).limit(9).build(context)),
    };
    for (size_t index = 0; index < requests.size(); ++index)
    {
        SCOPED_TRACE(index);
        TiForthBound::ReceiptProbe probe;
        probe.clock = tick;
        TiForthBound::installReceiptProbe(&probe);
        SCOPE_EXIT({ TiForthBound::installReceiptProbe(nullptr); });
        {
            SteppedLanes lanes(*context.context, context.mockStorage(), *requests[index], 2);
            EXPECT_EQ(lanes.step(1), OperatorStatus::NEED_INPUT);
            lanes.drain(0);
            EXPECT_EQ(lanes.step(1), OperatorStatus::FINISHED);
            EXPECT_EQ(lanes.rows(0), (std::vector<Int64>{1, 2, 3}));
            EXPECT_EQ(lanes.rows(1), (std::vector<Int64>{9, 10}));
            // Nor does the scan read a block that nobody takes.
            EXPECT_EQ(lanes.produced("table_scan_0"), 6U);
        }
        std::map<UInt64, UInt64> blocks;
        for (const auto & line : probe.boundaries)
        {
            const auto record = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
            blocks[record->getValue<Poco::UInt64>("lane")] += record->getValue<Poco::UInt64>("boundary_in_blocks");
        }
        EXPECT_EQ(blocks, (std::map<UInt64, UInt64>{{0, 2}, {1, 1}}));

        // One fragment holds every executor above the scan.
        const auto & root = requests[index]->root_executor();
        for (const auto & [id, record] : byPlan(probe.records))
        {
            const auto name = record->getValue<String>("operator");
            if (name != "Limit" && name != "Filter" && (name != "Projection" || id.ends_with(":final_projection")))
                continue;
            EXPECT_EQ(record->getValue<String>("engine"), "tiforth") << id;
            EXPECT_EQ(record->optValue<String>("folded_into", root.executor_id()), root.executor_id()) << id;
            EXPECT_EQ(record->has("folded_into"), id != root.executor_id()) << id;
        }
    }
}
CATCH

// A LIMIT that has its rows never reports the error of a later row. One row
// short, it hands on the rows ahead of the failing one and then the error
// (Raft #refine:#189, 708ad974). The lanes count together.
TEST_F(TiForthRouteReceiptTest, LimitDecidesWhetherALaterRowsErrorIsReported)
try
{
    enablePipeline(true);
    context.addMockTable(
        {"test_db", "limit_errors"},
        {{"a", TiDB::TP::TypeLongLong, false}},
        {toVec<Int64>("a", {1, 2, 3, std::numeric_limits<Int64>::max(), 5, 6, 7, 8})},
        2);
    const auto next = plusInt(col("a"), lit(Field(Int64{1})));
    const auto scan = [&] {
        return context.scan("test_db", "limit_errors");
    };
    using Rows = std::vector<Int64>;
    const auto expect_overflow = [](SteppedLanes & lanes, size_t lane) {
        try
        {
            lanes.drain(lane);
            ADD_FAILURE() << "expected a BIGINT overflow";
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), 1690) << e.message();
        }
    };
    for (const bool filter : {false, true})
    {
        const auto shift = filter ? 0 : 1;
        const auto limited = [&](int rows) {
            auto input = scan();
            if (filter)
                input.filter(gt(next, lit(Field(Int64{0}))));
            else
                input.project({next});
            return likeTiDB(input.limit(rows).build(context));
        };
        const Rows ahead{1 + shift, 2 + shift, 3 + shift};
        const Rows sibling{5 + shift, 6 + shift, 7 + shift, 8 + shift};
        for (const int rows : {3, 4})
        {
            SCOPED_TRACE(fmt::format("filter={} one lane, limit {}", filter, rows));
            SteppedLanes lanes(*context.context, context.mockStorage(), *limited(rows), 1);
            if (rows == 3)
                lanes.drain(0);
            else
                expect_overflow(lanes, 0);
            EXPECT_EQ(lanes.rows(0), ahead);
        }
        for (const int rows : {7, 8})
        {
            SCOPED_TRACE(fmt::format("filter={} two lanes, limit {}", filter, rows));
            SteppedLanes lanes(*context.context, context.mockStorage(), *limited(rows), 2);
            EXPECT_EQ(lanes.step(0), OperatorStatus::NEED_INPUT);
            EXPECT_EQ(lanes.step(1), OperatorStatus::NEED_INPUT);
            if (rows == 7)
            {
                lanes.drain(0);
                lanes.drain(1);
            }
            else
                expect_overflow(lanes, 0);
            EXPECT_EQ(lanes.rows(0), ahead);
            EXPECT_EQ(lanes.rows(1), sibling);
        }
    }
    // The failing row passes the LIMIT below the Projection, so its error is
    // reported although the LIMIT has all its rows.
    for (const int rows : {3, 4})
    {
        SCOPED_TRACE(fmt::format("projection above limit {}", rows));
        const auto request = likeTiDB(scan().limit(rows).project({next}).build(context));
        SteppedLanes lanes(*context.context, context.mockStorage(), *request, 1);
        if (rows == 3)
            lanes.drain(0);
        else
            expect_overflow(lanes, 0);
        EXPECT_EQ(lanes.rows(0), (Rows{2, 3, 4}));
    }
}
CATCH

// A fragment of LIMITs alone leaves every column with the host.
TEST_F(TiForthRouteReceiptTest, LimitAloneKeepsTheHostsColumns)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    for (const int rows : {0, 1, 3, 4, 9})
    {
        SCOPED_TRACE(rows);
        const auto request = context.scan("test_db", "boundary").limit(rows).build(context);
        const auto off = runArm(request, false, true);
        const auto on = runArm(request, true, true);
        ASSERT_COLUMNS_EQ_R(off.result, on.result);
        const auto id = request->root_executor().executor_id();
        EXPECT_EQ(byPlan(off.records).at(id)->getValue<String>("reason"), "switch_off");
        const auto record = byPlan(on.records).at(id);
        EXPECT_EQ(record->getValue<String>("engine"), "tiforth");
        EXPECT_FALSE(record->has("reason"));
        for (const auto & line : on.boundaries)
        {
            const auto stats = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
            EXPECT_EQ(stats->getValue<Poco::UInt64>("boundary_in_borrowed_bytes"), 0U) << line;
            EXPECT_EQ(stats->getValue<Poco::UInt64>("boundary_in_converted_bytes"), 0U) << line;
            EXPECT_EQ(stats->getValue<Poco::UInt64>("boundary_out_bytes"), 0U) << line;
        }
    }
}
CATCH

// A column that a fragment only passes on never enters TiForth. TiFlash applies
// the rows the fragment kept to its own column, whatever its type.
TEST_F(TiForthRouteReceiptTest, PassThroughColumnsStayWithTheHost)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    const auto scan = [&] {
        return context.scan("test_db", "boundary");
    };
    const auto above = [](Int64 value) {
        return gt(col("a"), lit(Field(value)));
    };
    const auto next = plusInt(col("a"), lit(Field(Int64{1})));
    const auto after = plusInt(col(next->getColumnName()), lit(Field(Int64{1})));
    constexpr UInt64 a = 4 * 8, nullable_int = 8 + 1;
    // The bytes TiForth reads of the 4 rows, and the bytes of the results it writes.
    const std::vector<std::tuple<String, std::shared_ptr<tipb::DAGRequest>, UInt64, UInt64>> cases{
        {"references", scan().project({col("s"), col("a")}).build(context), 0, 0},
        {"references and a result", scan().project({col("s"), next, col("a")}).build(context), a, 4 * nullable_int},
        {"every row", scan().filter(above(0)).build(context), a, 0},
        {"no row", scan().filter(above(9)).build(context), a, 0},
        {"last rows", scan().filter(above(2)).project({col("s"), next}).build(context), a, 2 * nullable_int},
        {"scattered rows", scan().filter(Not_eq(col("a"), lit(Field(Int64{2})))).build(context), a, 0},
        {"a kept result",
         scan()
             .filter(above(1))
             .project({col("s"), next})
             .project({after, col(next->getColumnName()), col("s")})
             .build(context),
         a,
         2 * 3 * nullable_int},
        {"a dropped result",
         scan().filter(above(1)).project({col("s"), next}).project({col("s")}).build(context),
         a,
         0},
        {"a limit", scan().filter(above(1)).project({col("s"), next}).limit(2).build(context), a, 2 * nullable_int},
    };
    for (const auto & [name, request, read, written] : cases)
    {
        SCOPED_TRACE(name);
        likeTiDB(request);
        const auto off = runArm(request, false, true);
        const auto on = runArm(request, true, true);
        ASSERT_COLUMNS_EQ_R(off.result, on.result);
        expectNoNativeExecutor(on.records);
        UInt64 borrowed = 0, converted = 0, results = 0;
        for (const auto & line : on.boundaries)
        {
            const auto stats = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
            borrowed += stats->getValue<Poco::UInt64>("boundary_in_borrowed_bytes");
            converted += stats->getValue<Poco::UInt64>("boundary_in_converted_bytes");
            results += stats->getValue<Poco::UInt64>("boundary_out_bytes");
        }
        EXPECT_EQ(borrowed, read);
        EXPECT_EQ(converted, 0U);
        EXPECT_EQ(results, written);
    }
}
CATCH

// GROUP BY s reads s under its collation and COUNT(s) as bytes. Both read the
// one Arrow copy of the strings, whether or not a Filter feeds the aggregation.
TEST_F(TiForthRouteReceiptTest, AStringReadUnderTwoCollationsIsConvertedOnce)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    constexpr size_t rows = 4;
    constexpr size_t width = 100;
    std::vector<String> strings;
    for (size_t row = 0; row < rows; ++row)
        strings.emplace_back(width, static_cast<char>('a' + row));
    context.addMockTable(
        {"test_db", "strings"},
        {{"a", TiDB::TP::TypeLongLong}, {"s", TiDB::TP::TypeString}},
        {toVec<Int64>("a", {1, 2, 3, 4}), toVec<String>("s", strings)});
    const auto converted = [&](bool filter, const ASTPtr & counted, Int32 collation) {
        auto input = context.scan("test_db", "strings");
        if (filter)
            input.filter(gt(col("a"), lit(Field(Int64{1}))));
        const auto request = likeTiDB(input.aggregation({Count(counted)}, {col("s")}).build(context));
        auto & aggregation = *request->mutable_root_executor()->mutable_aggregation();
        aggregation.mutable_group_by(0)->mutable_field_type()->set_collate(collation);
        const auto off = runArm(request, false, true);
        const auto on = runArm(request, true, true);
        EXPECT_TRUE(columnsEqual(off.result, on.result, /*_restrict=*/false));
        expectNoNativeExecutor(on.records);
        UInt64 bytes = 0;
        for (const auto & line : on.boundaries)
        {
            const auto stats = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
            bytes += stats->getValue<Poco::UInt64>("boundary_in_converted_bytes");
        }
        return bytes;
    };
    // A key without a collator is read as bytes, once. A key with one is read
    // under it, and as bytes by the FIRST_ROW that returns the key and by COUNT(s).
    for (const bool filter : {false, true})
    {
        for (const auto * const counted : {"a", "s"})
        {
            SCOPED_TRACE(fmt::format("filter={} counted={}", filter, counted));
            const auto bytes = converted(filter, col(counted), TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI);
            const auto collated = converted(filter, col(counted), -TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI);
            EXPECT_GE(bytes, rows * width);
            EXPECT_LT(collated, bytes + rows * width);
        }
    }
}
CATCH

// A Projection that stays native hands on a literal as one value for all rows.
TEST_F(TiForthRouteReceiptTest, AConstantColumnIsReadAsOneValue)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    const auto value = lit(Field(String(100, 'v')));
    // TiForth's catalog has no bitwise AND, so the Projection stays native.
    const auto declined = makeASTFunction("bitand", col("a"), lit(Field(Int64{1})));
    for (const auto * const other : {"u", "w"})
    {
        SCOPED_TRACE(other);
        auto request = context.scan("test_db", "boundary")
                           .project({value, declined})
                           .filter(gt(col(value->getColumnName()), lit(Field(String(other)))))
                           .build(context);
        // The mock compares every type as integers.
        auto & condition = *request->mutable_root_executor()->mutable_selection()->mutable_conditions(0);
        signedCalls(condition);
        condition.set_sig(tipb::ScalarFuncSig::GTString);
        const auto off = runArm(request, false, true);
        const auto on = runArm(request, true, true);
        ASSERT_COLUMNS_EQ_UR(off.result, on.result);
        EXPECT_EQ(on.rows, off.rows);
        const auto records = byPlan(on.records);
        const auto & filter = request->root_executor();
        EXPECT_EQ(records.at(filter.executor_id())->getValue<String>("engine"), "tiforth");
        EXPECT_EQ(records.at(filter.selection().child().executor_id())->getValue<String>("engine"), "native");
        UInt64 converted = 0;
        for (const auto & line : on.boundaries)
            converted += Poco::JSON::Parser()
                             .parse(line)
                             .extract<Poco::JSON::Object::Ptr>()
                             ->getValue<Poco::UInt64>("boundary_in_converted_bytes");
        // The string, the 15 bytes its copy may write past it, and its two offsets.
        EXPECT_EQ(converted, 100U + 15 + 2 * sizeof(Int32));
    }
}
CATCH

// The native Projection above a fragment with a Window finds a column to run its
// function on.
TEST_F(TiForthRouteReceiptTest, ANativeFunctionReadsAWindowOfAFragment)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    const auto number = col("RowNumber()");
    for (const bool limit : {false, true})
    {
        SCOPED_TRACE(limit ? "LIMIT" : "Filter");
        auto input = context.scan("test_db", "boundary")
                         .sort(MockOrderByItem{"a", false}, true)
                         .window(
                             RowNumber(),
                             MockOrderByItemVec{{"a", false}},
                             MockPartitionByItemVec{},
                             buildDefaultRowsFrame());
        if (limit)
            input.limit(3);
        else
            input.filter(gt(number, lit(Field(Int64{1}))));
        // TiForth's catalog has no bitwise AND, so the Projection stays native.
        const auto request = input.project({makeASTFunction("bitand", number, lit(Field(Int64{1})))}).build(context);
        auto & fragment = *request->mutable_root_executor()->mutable_projection()->mutable_child();
        if (!limit)
            signedCalls(*fragment.mutable_selection()->mutable_conditions(0));
        const auto off = runArm(request, false, true);
        const auto on = runArm(request, true, true);
        ASSERT_COLUMNS_EQ_R(off.result, on.result);
        EXPECT_EQ(on.result.at(0).column->size(), 3U);
        const auto records = byPlan(on.records);
        EXPECT_EQ(records.at(fragment.executor_id())->getValue<String>("engine"), "tiforth");
        EXPECT_EQ(records.at(request->root_executor().executor_id())->getValue<String>("engine"), "native");
    }
}
CATCH

// TiFlash stores a JSON in a String, a YEAR in an Int16 and an ENUM in an
// Enum16. TiForth takes what they are from the plan.
TEST_F(TiForthRouteReceiptTest, ColumnsThatOnlyThePlanTypesAreRead)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    // BinaryJSON: the tag of a signed integer, then its eight bytes.
    const String five("\x09\x05\0\0\0\0\0\0\0", 9), minus("\x09\xff\xff\xff\xff\xff\xff\xff\xff", 9);
    const auto member
        = makeNullable(std::make_shared<DataTypeEnum16>(DataTypeEnum16::Values{{"x", 1}, {"y", 2}, {"z", 3}}));
    auto members = member->createColumn();
    for (const Int64 number : {3, 1, 2})
        members->insert(Field(number));
    members->insert(Field());
    context.addMockTable(
        {"test_db", "typed"},
        {{"j", TiDB::TP::TypeJSON}, {"y", TiDB::TP::TypeYear}, {"e", TiDB::TP::TypeEnum}},
        {toNullableVec<String>("j", {five, {}, minus, five}),
         toNullableVec<Int16>("y", {1901, 2155, {}, 0}),
         ColumnWithTypeAndName{std::move(members), member, "e"}});
    const auto request = context.scan("test_db", "typed").project({col("j"), col("y"), col("e")}).build(context);
    auto & exprs = *request->mutable_root_executor()->mutable_projection()->mutable_exprs();
    const auto wrap = [](tipb::Expr & expr, tipb::ScalarFuncSig sig, TiDB::TP tp, bool twice) {
        const auto argument = expr;
        expr.Clear();
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(sig);
        *expr.add_children() = argument;
        if (twice)
            *expr.add_children() = argument;
        auto & type = *expr.mutable_field_type();
        type.set_tp(tp);
        type.set_flen(-1);
        type.set_decimal(-1);
        type.set_collate(-TiDB::ITiDBCollator::BINARY);
    };
    wrap(exprs[0], tipb::ScalarFuncSig::IfNullJson, TiDB::TP::TypeJSON, true);
    wrap(exprs[1], tipb::ScalarFuncSig::PlusInt, TiDB::TP::TypeLongLong, true);
    auto & reference = *exprs[2].mutable_field_type();
    reference.set_collate(-TiDB::ITiDBCollator::UTF8MB4_BIN);
    for (const auto * const name : {"x", "y", "z"})
        reference.add_elems(name);
    wrap(exprs[2], tipb::ScalarFuncSig::CastIntAsReal, TiDB::TP::TypeDouble, false);
    const auto off = runArm(request, false, true);
    const auto on = runArm(request, true, true);
    ASSERT_COLUMNS_EQ_UR(off.result, on.result);
    ASSERT_COLUMNS_EQ_UR(
        on.result,
        (ColumnsWithTypeAndName{
            toNullableVec<String>({five, {}, minus, five}),
            toNullableVec<Int64>({3802, 4310, {}, 0}),
            toNullableVec<Float64>({3, 1, 2, {}})}));
    const auto record = byPlan(on.records).at(request->root_executor().executor_id());
    EXPECT_EQ(record->getValue<String>("engine"), "tiforth");
}
CATCH

// A comparison is UInt8 in TiFlash and a signed BIGINT in the plan. A native
// Projection hands it on as the plan declares it, so TiForth can read it.
TEST_F(TiForthRouteReceiptTest, ANativeResultIsReadInItsDeclaredType)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    const auto greater = gt(col("a"), lit(Field(Int64{1})));
    // TiForth's catalog has no bitwise AND, so the lower Projection stays native.
    const auto declined = makeASTFunction("bitand", col("a"), lit(Field(Int64{1})));
    const auto request = likeTiDB(context.scan("test_db", "receipt")
                                      .project({greater, declined})
                                      .project({plusInt(col(greater->getColumnName()), lit(Field(Int64{1})))})
                                      .build(context));
    const auto & upper = request->root_executor();
    auto & sum = *request->mutable_root_executor()->mutable_projection()->mutable_exprs(0);
    sum.mutable_children(0)->mutable_field_type()->set_flag(0);
    const auto off = runArm(request, false, true);
    const auto on = runArm(request, true, true);
    ASSERT_COLUMNS_EQ_UR(off.result, on.result);
    ASSERT_COLUMNS_EQ_UR(on.result, (ColumnsWithTypeAndName{toNullableVec<Int64>({1, 2, 2, {}})}));
    const auto records = byPlan(on.records);
    EXPECT_EQ(records.at(upper.executor_id())->getValue<String>("engine"), "tiforth");
    EXPECT_EQ(records.at(upper.projection().child().executor_id())->getValue<String>("engine"), "native");
}
CATCH

// An aggregation is the end of the fragment below it, which a LIMIT and a TopN are
// members of like any other. Only the many rows of a TopN, which all come on one
// lane, are spread over the lanes first. The aggregation's record says so.
TEST_F(TiForthRouteReceiptTest, AnAggregationEndsTheFragmentBelowIt)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    enum Below
    {
        Nothing,
        Limit,
        TopN,
        LargeTopN,
    };
    for (const auto & [filtered, below] :
         {std::pair{true, Nothing},
          {true, Limit},
          {false, Limit},
          {true, TopN},
          {false, TopN},
          {true, LargeTopN},
          {false, LargeTopN}})
    {
        for (const size_t lanes : {1, 4})
        {
            SCOPED_TRACE(fmt::format("filtered={} below={} lanes={}", filtered, static_cast<int>(below), lanes));
            const bool cut = below == LargeTopN && lanes > 1;
            auto input = context.scan("test_db", "receipt");
            if (filtered)
                input.filter(gt(col("b"), lit(Field(Int64{4}))));
            if (below == Limit)
                input.limit(2);
            else if (below != Nothing)
                input.topN("b", true, below == TopN ? 2 : 10000);
            const auto request = likeTiDB(input.aggregation({Count(col("b"))}, {}).build(context));
            const auto off = runArm(request, false, true, lanes);
            const auto on = runArm(request, true, true, lanes);
            // Each lane of a small native TopN hands on its own first rows, for the
            // TopN of TiDB above it. TiForth hands on the first ones of all lanes.
            if (below == TopN && lanes > 1)
                ASSERT_COLUMNS_EQ_R(ColumnsWithTypeAndName{toVec<UInt64>({2})}, on.result);
            else
                ASSERT_COLUMNS_EQ_R(off.result, on.result);
            const auto & aggregate = request->root_executor();
            const auto & child = aggregate.aggregation().child();
            const auto routes = byPlan(on.records);
            const auto & root = routes.at(aggregate.executor_id());
            EXPECT_EQ(root->getValue<String>("engine"), "tiforth");
            EXPECT_EQ(root->optValue<String>("segment_cut", ""), cut ? "segment.chain_tasks" : "");
            EXPECT_EQ(routes.at(child.executor_id())->getValue<String>("engine"), "tiforth");
            EXPECT_EQ(
                routes.at(child.executor_id())->optValue<String>("folded_into", ""),
                cut ? "" : aggregate.executor_id());
            if (filtered && below != Nothing)
            {
                const auto & filter = below == Limit ? child.limit().child() : child.topn().child();
                EXPECT_EQ(
                    routes.at(filter.executor_id())->getValue<String>("folded_into"),
                    cut ? child.executor_id() : aggregate.executor_id());
            }
        }
    }
}
CATCH

// The rows of a TopN come in one order from all lanes, so they are those of a
// native TopN on one lane. It is a member of the fragment, above or below any
// other.
TEST_F(TiForthRouteReceiptTest, TopNOrdersTheRowsOfAllLanes)
try
{
    enablePipeline(true);
    const auto settings = context.context->getSettingsRef();
    SCOPE_EXIT({ context.context->setSettings(settings); });
    // Less than the rows of a lane and of some results.
    context.context->setSetting("max_block_size", Field(UInt64{5}));
    constexpr Int64 rows = 40;
    std::vector<std::optional<Int64>> a, b;
    std::vector<std::optional<String>> s;
    for (Int64 row = 0; row < rows; ++row)
    {
        const Int64 mixed = row * 7 % rows;
        a.push_back(mixed == 11 ? std::optional<Int64>{} : mixed);
        b.push_back(row % 9 == 4 ? std::optional<Int64>{} : row % 4);
        s.push_back(std::string(row % 3, 'x') + std::to_string(mixed));
    }
    context.addMockTable(
        {"test_db", "ordered"},
        {{"a", TiDB::TP::TypeLongLong}, {"b", TiDB::TP::TypeLongLong}, {"s", TiDB::TP::TypeString}},
        {toNullableVec<Int64>("a", a), toNullableVec<Int64>("b", b), toNullableVec<String>("s", s)});
    const auto scan = [&] {
        return context.scan("test_db", "ordered");
    };
    const auto positive = gt(col("b"), lit(Field(Int64{0})));
    const auto next = plusInt(col("b"), lit(Field(Int64{1})));
    const auto seven = lit(Field(UInt64{7}));
    const MockOrderByItemVec b_a{{"b", true}, {"a", false}};
    const std::vector<std::pair<String, std::shared_ptr<tipb::DAGRequest>>> cases{
        {"over a scan", scan().topN(b_a, 7).build(context)},
        {"all rows", scan().topN(b_a, 100).build(context)},
        {"NULL first", scan().topN("a", false, 3).build(context)},
        {"NULL last", scan().topN("a", true, 100).build(context)},
        {"by a string", scan().topN("s", false, 11).build(context)},
        {"over a Filter", scan().filter(positive).topN(b_a, 7).build(context)},
        {"by a computed column",
         scan()
             .project({next, col("a"), col("s")})
             .topN(MockOrderByItemVec{{next->getColumnName(), true}, {"a", false}}, 7)
             .build(context)},
        {"below a Projection", scan().topN(b_a, 7).project({next, col("s")}).build(context)},
        {"below a Filter", scan().topN(b_a, 20).filter(positive).build(context)},
        {"below a LIMIT", scan().topN(b_a, 20).limit(9).build(context)},
        {"below a TopN", scan().topN(b_a, 20).topN("a", false, 6).build(context)},
        {"by a call", scan().topN(orderBy({{next, true}, {col("a"), false}}), seven).build(context)},
        {"by calls over a Projection",
         scan()
             .project({next, col("a")})
             .topN(orderBy({{plusInt(col("a"), lit(Field(Int64{5}))), true}}), seven)
             .project({col("a")})
             .build(context)},
        {"by a constant too",
         scan().topN(orderBy({{lit(Field(UInt64{1})), true}, {col("a"), true}}), seven).build(context)},
    };
    for (const auto & [name, request] : cases)
    {
        likeTiDB(request);
        const auto off = runArm(request, false, true);
        for (const size_t lanes : {1, 4})
        {
            SCOPED_TRACE(fmt::format("{} lanes={}", name, lanes));
            const auto on = runArm(request, true, true, lanes);
            ASSERT_COLUMNS_EQ_R(off.result, on.result);
            const auto & root = request->root_executor();
            for (const auto & [id, record] : byPlan(on.records))
            {
                if (record->getValue<String>("engine") == "host" || id.ends_with(":final_projection"))
                    continue;
                EXPECT_EQ(record->getValue<String>("engine"), "tiforth") << id;
                EXPECT_EQ(record->optValue<String>("folded_into", root.executor_id()), root.executor_id()) << id;
            }
        }
    }
    // TiDB plans no TopN of no rows. The native one takes 0 for all rows.
    const auto none = likeTiDB(scan().topN(b_a, 0).build(context));
    EXPECT_EQ(Block(runArm(none, true, false, 4).result).rows(), 0U);
}
CATCH

// Keys compare as in TiDB: strings under their collation, -0.0 as 0.0, NULL as
// the smallest value.
TEST_F(TiForthRouteReceiptTest, TopNComparesEachKindOfKey)
try
{
    enablePipeline(true);
    const auto settings = context.context->getSettingsRef();
    const auto collation = context.getCollation();
    SCOPE_EXIT({
        context.context->setSettings(settings);
        context.setCollation(collation);
    });
    const auto day = [](UInt8 number) {
        return MyDate(2024, 2, number).toPackedUInt();
    };
    const auto second = [](UInt8 number) {
        return MyDateTime(2024, 2, 29, 23, 59, number, 0).toPackedUInt();
    };
    context.addMockTable(
        {"test_db", "keys"},
        {{"id", TiDB::TP::TypeLongLong, false},
         {"tiny", TiDB::TP::TypeTiny},
         {"f", TiDB::TP::TypeFloat},
         {"d", TiDB::TP::TypeDouble},
         {"day", TiDB::TP::TypeDate},
         {"at", TiDB::TP::TypeDatetime},
         {"s", TiDB::TP::TypeString}},
        {toVec<Int64>("id", {1, 2, 3, 4, 5, 6, 7, 8}),
         toNullableVec<Int8>("tiny", {3, -128, {}, 127, 3, 0, {}, -1}),
         toNullableVec<Float32>("f", {0.0f, -0.0f, 1.5f, {}, -1.5f, 0.0f, 1.5f, {}}),
         toNullableVec<Float64>("d", {-0.0, 0.0, {}, 2.5, 1e300, -1e300, 2.5, -0.0}),
         toNullableVec<MyDate>("day", {day(3), {}, day(1), day(29), day(3), {}, day(2), day(1)}),
         toNullableVec<MyDateTime>("at", {second(3), {}, second(1), second(59), second(3), {}, second(2), second(1)}),
         toNullableVec<String>("s", {"b", "A", "a", {}, "B ", "", "a ", "ab"})});
    context.setCollation(TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI);
    for (const auto * const key : {"tiny", "f", "d", "day", "at", "s"})
    {
        for (const bool desc : {false, true})
        {
            const auto request
                = context.scan("test_db", "keys").topN(MockOrderByItemVec{{key, desc}, {"id", true}}, 6).build(context);
            for (auto & column : *request->mutable_root_executor()
                                      ->mutable_topn()
                                      ->mutable_child()
                                      ->mutable_tbl_scan()
                                      ->mutable_columns())
                if (column.tp() == TiDB::TypeString)
                    column.set_collation(-TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI);
            const auto off = runArm(request, false, true);
            for (const size_t lanes : {1, 4})
            {
                SCOPED_TRACE(fmt::format("{} desc={} lanes={}", key, desc, lanes));
                const auto on = runArm(request, true, true, lanes);
                ASSERT_COLUMNS_EQ_R(off.result, on.result);
                expectNoNativeExecutor(on.records);
            }
        }
    }
}
CATCH

// A TopN of many rows gives what is above the fragment all lanes back, as the
// native one does. Each lane opens for the fragment's executors.
TEST_F(TiForthRouteReceiptTest, TopNOfManyRowsGivesTheLanesBack)
try
{
    enablePipeline(true);
    const auto settings = context.context->getSettingsRef();
    SCOPE_EXIT({ context.context->setSettings(settings); });
    constexpr size_t lanes = 4;
    for (const int limit : {2500, 2501})
    {
        SCOPED_TRACE(limit);
        const auto request = likeTiDB(context.scan("test_db", "receipt")
                                          .topN("b", true, limit)
                                          .project({plusInt(col("b"), lit(Field(Int64{1})))})
                                          .build(context));
        const auto off = runArm(request, false, true, lanes);
        const auto on = runArm(request, true, true, lanes);
        ASSERT_COLUMNS_EQ_UR(off.result, on.result);
        EXPECT_EQ(on.rows, off.rows);
        const auto & root = request->root_executor();
        std::map<String, size_t> opens;
        for (const auto & line : on.records)
        {
            const auto record = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
            if (record->getValue<String>("engine") == "tiforth")
                ++opens[record->getValue<String>("plan_id")];
        }
        EXPECT_EQ(
            opens,
            (std::map<String, size_t>{{root.executor_id(), lanes}, {root.projection().child().executor_id(), lanes}}));
    }
}
CATCH

// The error of a key fails the statement, whether or not its row would be one of
// the first.
TEST_F(TiForthRouteReceiptTest, TopNReportsTheErrorOfAKey)
try
{
    enablePipeline(true);
    const auto settings = context.context->getSettingsRef();
    SCOPE_EXIT({ context.context->setSettings(settings); });
    context.addMockTable(
        {"test_db", "key_errors"},
        {{"a", TiDB::TP::TypeLongLong, false}},
        {toVec<Int64>("a", {1, 2, 3, std::numeric_limits<Int64>::max(), 5, 6, 7, 8})});
    const auto next = plusInt(col("a"), lit(Field(Int64{1})));
    const auto request = likeTiDB(
        context.scan("test_db", "key_errors").topN(orderBy({{next, false}}), lit(Field(UInt64{2}))).build(context));
    for (const size_t lanes : {1, 4})
    {
        SCOPED_TRACE(lanes);
        try
        {
            runArm(request, true, false, lanes);
            ADD_FAILURE() << "expected a BIGINT overflow";
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), 1690) << e.message();
        }
    }
}
CATCH

// A window and the Sort below it are members of one fragment. Without fine-grained
// shuffle one lane has all rows in one order, and with it each lane sorts the
// partitions it receives.
TEST_F(TiForthRouteReceiptTest, SortFeedsAWindow)
try
{
    enablePipeline(true);
    const auto settings = context.context->getSettingsRef();
    SCOPE_EXIT({ context.context->setSettings(settings); });
    context.context->setSetting("max_block_size", Field(UInt64{5}));
    constexpr Int64 rows = 40;
    std::vector<std::optional<Int64>> p, o;
    for (Int64 row = 0; row < rows; ++row)
    {
        p.push_back(row % 9 == 4 ? std::optional<Int64>{} : row % 4);
        o.push_back(row * 7 % rows);
    }
    const MockColumnInfoVec schema{{"p", TiDB::TP::TypeLongLong}, {"o", TiDB::TP::TypeLongLong}};
    const ColumnsWithTypeAndName columns{toNullableVec<Int64>("p", p), toNullableVec<Int64>("o", o)};
    context.addMockTable({"test_db", "partitions"}, schema, columns);
    constexpr size_t lanes = 4;
    context.addExchangeReceiver("partitions", schema, columns, lanes, {{"p", TiDB::TP::TypeLongLong}});
    const auto numbered = [&](DAGRequestBuilder input, size_t streams) {
        return input.sort({{"p", false}, {"o", true}}, true, streams)
            .window(RowNumber(), {"o", true}, {"p", false}, buildDefaultRowsFrame(), streams)
            .build(context);
    };
    const auto odd = gt(col("o"), lit(Field(Int64{2})));
    const auto next = plusInt(col("o"), lit(Field(Int64{1})));
    const auto scan = [&] {
        return context.scan("test_db", "partitions");
    };
    const std::vector<std::tuple<String, std::shared_ptr<tipb::DAGRequest>, size_t>> cases{
        {"over a scan", likeTiDB(numbered(scan(), 0)), 1},
        {"over a scan", likeTiDB(numbered(scan(), 0)), lanes},
        {"over a Filter", likeTiDB(numbered(scan().filter(odd), 0)), lanes},
        {"over a Projection", likeTiDB(numbered(scan().project({col("o"), next, col("p")}), 0)), lanes},
        {"fine-grained", numbered(context.receive("partitions", lanes), lanes), lanes},
    };
    for (const auto & [name, request, streams] : cases)
    {
        SCOPED_TRACE(fmt::format("{} lanes={}", name, streams));
        const auto off = runArm(request, false, true, streams);
        const auto on = runArm(request, true, true, streams);
        ASSERT_COLUMNS_EQ_UR(off.result, on.result);
        EXPECT_EQ(on.rows, off.rows);
        const auto routes = byPlan(on.records);
        const auto & window = request->root_executor();
        EXPECT_EQ(routes.at(window.executor_id())->getValue<String>("engine"), "tiforth");
        const auto & sort = window.window().child();
        EXPECT_EQ(routes.at(sort.executor_id())->getValue<String>("folded_into"), window.executor_id());
        const auto & input = sort.sort().child();
        if (input.has_selection() || input.has_projection())
            EXPECT_EQ(routes.at(input.executor_id())->getValue<String>("folded_into"), window.executor_id());
    }
}
CATCH

class TiForthWindowTest : public TiForthRouteReceiptTest
{
public:
    void initializeContext() override
    {
        TiForthRouteReceiptTest::initializeContext();
        enablePipeline(true);
        // Less than the rows of a partition.
        context.context->setSetting("max_block_size", Field(UInt64{5}));
        // `o` is NOT NULL.
        std::vector<Int64> o;
        std::vector<std::optional<Int64>> p, r, v;
        for (Int64 row = 0; row < rows; ++row)
        {
            const Int64 mixed = row * 8 % rows;
            p.push_back(row % 9 == 4 ? std::optional<Int64>{} : row % 4);
            o.push_back(mixed);
            r.push_back(mixed / 5);
            v.push_back(row % 5 == 2 ? std::optional<Int64>{} : row * 11 % 17);
        }
        const ColumnsWithTypeAndName columns{
            toNullableVec<Int64>("p", p),
            toVec<Int64>("o", o),
            toNullableVec<Int64>("r", r),
            toNullableVec<Int64>("v", v)};
        MockColumnInfoVec schema;
        for (const auto & column : columns)
            schema.push_back({column.name, TiDB::TP::TypeLongLong});
        context.addMockTable({"test_db", "windowed"}, schema, columns);
        context.addMockTable(
            {"test_db", "side"},
            {{"p", TiDB::TP::TypeLongLong}, {"w", TiDB::TP::TypeLongLong}},
            {toNullableVec<Int64>("p", {0, 1, 3, 3, {}}), toNullableVec<Int64>("w", {5, 6, 7, 8, 9})});
        context.addExchangeReceiver("windowed", schema, columns, lanes, {{"p", TiDB::TP::TypeLongLong}});
    }

    static constexpr Int64 rows = 63;
    static constexpr size_t lanes = 4;

    DAGRequestBuilder scan() { return context.scan("test_db", "windowed"); }
    // The rows of `p` in the order of `key`: `o` has each value once, `r` has peers.
    static DAGRequestBuilder sorted(DAGRequestBuilder input, const String & key, size_t streams = 0)
    { return input.sort({{"p", false}, {key, false}}, true, streams); }

    using Bound = mock::MockWindowFrameBound;
    static MockWindowFrame between(tipb::WindowFrameType type, const Bound & start, const Bound & end)
    {
        MockWindowFrame frame;
        frame.type = type;
        frame.start = start;
        frame.end = end;
        return frame;
    }

    // The result of the arm on, which is that of the native one.
    Arm expectNative(const std::shared_ptr<tipb::DAGRequest> & request, size_t streams)
    {
        const auto off = runArm(request, false, true, streams);
        auto on = runArm(request, true, true, streams);
        [&] { ASSERT_COLUMNS_EQ_UR(off.result, on.result); }();
        EXPECT_EQ(on.rows, off.rows);
        expectNoNativeExecutor(on.records);
        return on;
    }
};

// With all partitions on one lane, and with a share of them on each.
TEST_F(TiForthWindowTest, FunctionsGiveWhatTheNativeOnesDo)
try
{
    using enum tipb::WindowBoundType;
    using enum tipb::WindowFrameType;
    const auto number = [](Int64 value) {
        return lit(Field(value));
    };
    // What a RANGE frame compares its key with.
    const auto range = [&](tipb::WindowBoundType type, const ASTPtr & value) {
        return Bound(type, tipb::RangeCmpDataType::Int, {value, context.context});
    };
    const auto v = col("v");
    const auto r = col("r");
    const MockAstVec neighbours{
        Lead1(v),
        Lead2(v, number(2)),
        Lead3(v, number(3), number(-1)),
        Lag1(v),
        Lag2(v, number(2)),
        Lag3(v, number(3), number(-1))};
    const MockAstVec ends{FirstValue(v), LastValue(v)};
    const MockAstVec aggregates{Count(v), MinForWindow(v), MaxForWindow(v)};
    struct Case
    {
        String name;
        MockAstVec functions;
        String key;
        std::function<MockWindowFrame()> frame;
    };
    const std::vector<Case> cases{
        {"numbers", {RowNumber()}, "o", buildDefaultRowsFrame},
        {"ranks", {Rank(), DenseRank()}, "r", [] { return MockWindowFrame{}; }},
        {"neighbours", neighbours, "o", [] { return MockWindowFrame{}; }},
        {"ends of ROWS", ends, "o", [&] { return between(Rows, {Preceding, false, 2}, {Following, false, 1}); }},
        {"ends of the rest", ends, "o", [&] { return between(Rows, {CurrentRow, false, 0}, {Following, true, 0}); }},
        {"up to the row", aggregates, "o", [&] { return between(Rows, {Preceding, true, 0}, {CurrentRow, false, 0}); }},
        {"before the row",
         aggregates,
         "o",
         [&] { return between(Rows, {Preceding, false, 3}, {Preceding, false, 1}); }},
        {"up to the peers",
         aggregates,
         "r",
         [&] { return between(Ranges, {Preceding, true, 0}, {CurrentRow, false, 0}); }},
        {"near values",
         aggregates,
         "r",
         [&] {
             return between(Ranges, range(Preceding, minusInt(r, number(2))), range(Following, plusInt(r, number(1))));
         }},
    };
    for (const auto & [name, functions, key, frame] : cases)
    {
        const auto windowed = [&](const DAGRequestBuilder & input, size_t streams) {
            return likeTiDB(sorted(input, key, streams)
                                .window(functions, {{key, false}}, {{"p", false}}, frame(), streams)
                                .build(context));
        };
        SCOPED_TRACE(name);
        expectNative(windowed(scan(), 0), 1);
        expectNative(windowed(scan(), 0), lanes);
        expectNative(windowed(context.receive("windowed", lanes), lanes), lanes);
    }
}
CATCH

// The numbers of a VECTOR key decide: 0 and -0 are one value, in a partition and as peers.
TEST_F(TiForthWindowTest, AVectorKeyComparesItsNumbers)
try
{
    const auto type = makeNullable(std::make_shared<DataTypeArray>(std::make_shared<DataTypeFloat32>()));
    auto keys = type->createColumn();
    for (const auto & [first, second] :
         {std::pair{0.0, 1.0}, {-0.0, 1.0}, {0.0, 2.0}, {-0.0, 1.0}, {0.0, 1.0}, {1.0, -0.0}})
        keys->insert(Field(Array{Field(first), Field(second)}));
    keys->insert(Field());
    keys->insert(Field());
    context.addMockTable(
        {"test_db", "vectors"},
        {{"id", TiDB::TP::TypeLongLong}, {"key", TiDB::TP::TypeTiDBVectorFloat32}},
        {toNullableVec<Int64>("id", {1, 2, 3, 4, 5, 6, 7, 8}), {std::move(keys), type, "key"}});
    const auto ordered = [&] {
        return context.scan("test_db", "vectors").sort({{"key", false}, {"id", false}}, true);
    };
    // The mock declares VECTOR(0).
    const auto declared = [](const std::shared_ptr<tipb::DAGRequest> & request) {
        auto & window = *request->mutable_root_executor()->mutable_projection()->mutable_child()->mutable_window();
        auto & sort = *window.mutable_child()->mutable_sort();
        for (auto * items : {window.mutable_partition_by(), window.mutable_order_by(), sort.mutable_byitems()})
            for (auto & item : *items)
                if (auto & key = *item.mutable_expr()->mutable_field_type(); key.tp() == TiDB::TypeTiDBVectorFloat32)
                    key.set_flen(2);
        sort.mutable_child()->mutable_tbl_scan()->mutable_columns(1)->set_columnlen(2);
        return request;
    };
    const auto partitioned = ordered()
                                 .window(
                                     RowNumber(),
                                     MockOrderByItem{"id", false},
                                     MockPartitionByItem{"key", false},
                                     buildDefaultRowsFrame())
                                 .project({col("id"), col("RowNumber()")})
                                 .build(context);
    const auto ranked = ordered()
                            .window(
                                MockAstVec{Rank(), DenseRank()},
                                MockOrderByItemVec{{"key", false}},
                                MockPartitionByItemVec{},
                                MockWindowFrame{})
                            .project({col("id"), col("Rank()"), col("DenseRank()")})
                            .build(context);
    const auto ids = toNullableVec<Int64>({1, 2, 3, 4, 5, 6, 7, 8});
    for (const size_t streams : {size_t(1), lanes})
    {
        SCOPED_TRACE(streams);
        ASSERT_COLUMNS_EQ_UR(
            (ColumnsWithTypeAndName{ids, toNullableVec<Int64>({1, 2, 1, 3, 4, 1, 1, 2})}),
            expectNative(declared(partitioned), streams).result);
        ASSERT_COLUMNS_EQ_UR(
            (ColumnsWithTypeAndName{
                ids,
                toNullableVec<Int64>({3, 3, 7, 3, 3, 8, 1, 1}),
                toNullableVec<Int64>({2, 2, 3, 2, 2, 4, 1, 1})}),
            expectNative(declared(ranked), streams).result);
    }
}
CATCH

// A window without partitions takes the rows of all lanes on one, and gives what is
// above the fragment all lanes back.
TEST_F(TiForthWindowTest, WithoutPartitionsOneLaneHasAllRows)
try
{
    const auto request = likeTiDB(
        scan()
            .filter(gt(col("o"), lit(Field(Int64{-1}))))
            .window(RowNumber(), MockOrderByItemVec{}, MockPartitionByItemVec{}, buildDefaultRowsFrame())
            .project({col("RowNumber()")})
            .build(context));
    std::vector<std::optional<Int64>> numbers(rows);
    std::iota(numbers.begin(), numbers.end(), 1);
    for (const size_t streams : {size_t(1), lanes})
    {
        SCOPED_TRACE(streams);
        const auto on = expectNative(request, streams);
        ASSERT_COLUMNS_EQ_UR(ColumnsWithTypeAndName{toNullableVec<Int64>(numbers)}, on.result);
        const auto & root = request->root_executor();
        size_t opens = 0;
        for (const auto & line : on.records)
            opens += Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>()->getValue<String>("plan_id")
                == root.executor_id();
        EXPECT_EQ(opens, streams);
    }
}
CATCH

// Above and below a window stands any other executor.
TEST_F(TiForthWindowTest, AWindowIsAMemberOfItsFragment)
try
{
    const auto number = col("RowNumber()");
    const auto one = lit(Field(Int64{1}));
    const auto numbered = [&](const DAGRequestBuilder & input) {
        return sorted(input, "o").window(RowNumber(), {"o", false}, {"p", false}, buildDefaultRowsFrame());
    };
    const auto counted = [&](DAGRequestBuilder input, const String & key) {
        return input.window(
            Count(number),
            {key, false},
            {"p", false},
            between(
                tipb::WindowFrameType::Rows,
                {tipb::WindowBoundType::Preceding, false, 1},
                {tipb::WindowBoundType::CurrentRow, false, 0}));
    };
    // How many fragments there are on one lane and on several. An aggregation and a
    // join work on all lanes, and the window hands on its rows on one.
    struct Case
    {
        String name;
        std::shared_ptr<tipb::DAGRequest> request;
        size_t alone, together;
    };
    const std::vector<Case> cases{
        {"a Filter", likeTiDB(numbered(scan()).filter(gt(number, one)).build(context)), 1, 1},
        {"a Projection", likeTiDB(numbered(scan()).project({plusInt(number, one), col("v")}).build(context)), 1, 1},
        {"a LIMIT", likeTiDB(numbered(scan()).limit(rows + 1).build(context)), 1, 1},
        {"a TopN", likeTiDB(numbered(scan()).topN("o", true, rows + 1).build(context)), 1, 1},
        {"a window of the same order", likeTiDB(counted(numbered(scan()), "o").build(context)), 1, 1},
        {"a window of another order", likeTiDB(counted(sorted(numbered(scan()), "o"), "o").build(context)), 1, 1},
        {"an aggregation", likeTiDB(numbered(scan()).aggregation({Count(number)}, {col("p")}).build(context)), 1, 2},
        {"a join",
         numbered(scan())
             .join(context.scan("test_db", "side"), tipb::JoinType::TypeInnerJoin, {col("p")})
             .build(context),
         1,
         2},
    };
    for (const auto & [name, request, alone, together] : cases)
        for (const size_t streams : {size_t(1), lanes})
        {
            SCOPED_TRACE(fmt::format("{} lanes={}", name, streams));
            const auto on = expectNative(request, streams);
            size_t ends = 0, cuts = 0;
            for (const auto & [id, record] : byPlan(on.records))
                if (record->getValue<String>("engine") == "tiforth" && !record->has("folded_into"))
                {
                    ++ends;
                    cuts += record->has("segment_cut");
                }
            EXPECT_EQ(ends, streams == 1 ? alone : together);
            EXPECT_EQ(cuts, ends - 1);
        }
}
CATCH

// An order writes rows to files when they take more memory than a setting allows,
// or when TiFlash wants some of it back, as the native one does.
TEST_F(TiForthRouteReceiptTest, OrdersWriteRowsToFiles)
try
{
    enablePipeline(true);
    const auto settings = context.context->getSettingsRef();
    SCOPE_EXIT({
        context.context->setSettings(settings);
        FailPointHelper::disableFailPoint(FailPoints::random_marked_for_auto_spill);
    });
    const auto set = [&](const String & name, UInt64 value) {
        context.context->setSetting(name, Field(value));
    };
    set("max_block_size", 100);
    constexpr Int64 rows = 5000;
    std::vector<std::optional<Int64>> p, o;
    std::vector<std::optional<String>> s;
    for (Int64 row = 0; row < rows; ++row)
    {
        p.push_back(row % 9 == 4 ? std::optional<Int64>{} : row % 7);
        o.push_back(row * 7 % rows);
        s.push_back(row % 11 == 5 ? std::optional<String>{} : String(row % 13, 'a'));
    }
    const MockColumnInfoVec schema{{"p", TiDB::TP::TypeLongLong}, {"o", TiDB::TP::TypeLongLong}};
    const ColumnsWithTypeAndName columns{toNullableVec<Int64>("p", p), toNullableVec<Int64>("o", o)};
    context.addMockTable(
        {"test_db", "many"},
        {schema[0], schema[1], {"s", TiDB::TP::TypeString}},
        {columns[0], columns[1], toNullableVec<String>("s", s)});
    constexpr size_t lanes = 4;
    context.addExchangeReceiver("many", schema, columns, lanes, {{"p", TiDB::TP::TypeLongLong}});
    const auto numbered = [&](DAGRequestBuilder input, size_t streams) {
        return input.sort({{"p", false}, {"o", true}}, true, streams)
            .window(RowNumber(), {"o", true}, {"p", false}, buildDefaultRowsFrame(), streams)
            .build(context);
    };
    const auto first = [&](size_t limit) {
        return likeTiDB(
            context.scan("test_db", "many").topN(MockOrderByItemVec{{"s", true}, {"o", false}}, limit).build(context));
    };
    // What fails when no file can be written, if the order writes one.
    const auto failure = [&](const std::shared_ptr<tipb::DAGRequest> & request, size_t streams) {
        FailPointHelper::enableFailPoint(FailPoints::exception_during_spill);
        SCOPE_EXIT({ FailPointHelper::disableFailPoint(FailPoints::exception_during_spill); });
        try
        {
            runArm(request, true, false, streams, /*internal=*/false);
        }
        catch (const DB::Exception & e)
        {
            return e.message();
        }
        return String{};
    };
    const std::vector<std::tuple<String, std::shared_ptr<tipb::DAGRequest>, std::vector<size_t>>> cases{
        {"all rows", first(rows), {1, lanes}},
        {"most rows", first(rows / 2), {1, lanes}},
        {"few rows", first(70), {1, lanes}},
        {"window", likeTiDB(numbered(context.scan("test_db", "many"), 0)), {1, lanes}},
        {"fine-grained window", numbered(context.receive("many", lanes), lanes), {lanes}},
    };
    for (const auto & [name, request, all_streams] : cases)
        for (const auto streams : all_streams)
        {
            SCOPED_TRACE(fmt::format("{} lanes={}", name, streams));
            const auto & root = request->root_executor();
            const bool has_window = root.has_window();
            // TiFlash spreads the rows of a large TopN over its lanes.
            const bool ordered = !has_window && (streams == 1 || root.topn().limit() < rows);
            const auto expected = runArm(request, false, false, has_window ? streams : 1).result;
            const auto check = [&] {
                const auto on = runArm(request, true, true, streams, /*internal=*/false);
                if (ordered)
                    ASSERT_COLUMNS_EQ_R(expected, on.result);
                else
                    ASSERT_COLUMNS_EQ_UR(expected, on.result);
                const auto & order = has_window ? root.window().child() : root;
                EXPECT_EQ(byPlan(on.records).at(order.executor_id())->getValue<String>("engine"), "tiforth");
            };
            EXPECT_EQ(failure(request, streams), "");
            for (const UInt64 bytes : {1, 20'000})
            {
                SCOPED_TRACE(bytes);
                set("max_bytes_before_external_sort", bytes);
                check();
                EXPECT_NE(failure(request, streams).find(FailPoints::exception_during_spill), String::npos);
            }
            set("max_bytes_before_external_sort", 0);

            set("max_memory_usage", UInt64{1} << 30);
            context.context->setSetting("auto_memory_revoke_trigger_threshold", Field(0.7));
            EXPECT_EQ(failure(request, streams), "");
            for (const double rate : {0.5, 1.0})
            {
                SCOPED_TRACE(rate);
                FailPointHelper::enableRandomFailPoint(FailPoints::random_marked_for_auto_spill, rate);
                check();
            }
            EXPECT_NE(failure(request, streams).find(FailPoints::exception_during_spill), String::npos);
            FailPointHelper::disableFailPoint(FailPoints::random_marked_for_auto_spill);
            set("max_memory_usage", 0);
            context.context->setSetting("auto_memory_revoke_trigger_threshold", Field(0.0));
        }
}
CATCH

// An executor folded into a fragment has no operator of its own, and still
// reports the rows it produced and the time it took.
TEST_F(TiForthRouteReceiptTest, FoldedExecutorsKeepTheirStatistics)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    const auto filtered = [&] {
        return context.scan("test_db", "receipt").filter(gt(col("b"), lit(Field(Int64{4}))));
    };
    const auto next = plusInt(col("b"), lit(Field(Int64{1})));
    const std::vector<std::tuple<String, std::shared_ptr<tipb::DAGRequest>, size_t>> cases{
        {"topn", filtered().project({next}).topN(next->getColumnName(), true, 2).build(context), 1},
        {"below topn", filtered().topN("b", true, 2).project({next}).build(context), 1},
        // The key's Projection is no executor, and its time is the TopN's.
        {"topn by a call",
         filtered().topN(orderBy({{next, true}}), lit(Field(UInt64{2}))).project({next}).build(context),
         1},
        {"projection", filtered().project({next}).build(context), 1},
        {"projection", filtered().project({next}).build(context), 4},
        {"limit", filtered().project({next}).limit(2).build(context), 1},
        {"aggregation", filtered().project({col("b")}).aggregation({Count(col("b"))}, {}).build(context), 1},
        {"aggregation", filtered().project({col("b")}).aggregation({Count(col("b"))}, {}).build(context), 4},
        {"grouping", filtered().project({col("b")}).aggregation({Count(col("b"))}, {col("b")}).build(context), 4},
    };
    for (const auto & [name, request, lanes] : cases)
    {
        SCOPED_TRACE(fmt::format("{} lanes={}", name, lanes));
        likeTiDB(request);
        const auto off = runArm(request, false, true, lanes);
        const auto on = runArm(request, true, true, lanes);
        ASSERT_COLUMNS_EQ_UR(off.result, on.result);
        EXPECT_EQ(on.rows, off.rows);
        size_t folded = 0;
        for (const auto & [id, record] : byPlan(on.records))
            if (record->has("folded_into"))
            {
                ++folded;
                EXPECT_GT(on.rows.count(id) ? on.rows.at(id) : 0, 0U) << id;
                EXPECT_GT(on.times.count(id) ? on.times.at(id) : 0, 0U) << id;
            }
        EXPECT_GT(folded, 0U);
    }
}
CATCH

// TiFlash folds a Filter above a table scan into the scan. TiForth takes it
// back into its fragment, and the scan evaluates only what TiForth declines.
class TiForthScanFilterTest : public TiForthRouteReceiptTest
{
public:
    void initializeContext() override
    {
        TiForthRouteReceiptTest::initializeContext();
        context.mockStorage()->setUseDeltaMerge(true);
        context.addMockDeltaMerge(
            {"test_db", "scanned"},
            {{"id", TiDB::TP::TypeLongLong, false}, {"a", TiDB::TP::TypeLongLong}, {"s", TiDB::TP::TypeString}},
            {toVec<Int64>("id", {1, 2, 3, 4, 5, 6, 7, 8}),
             toNullableVec<Int64>("a", {1, 2, {}, 3, std::numeric_limits<Int64>::max(), 5, 6, 7}),
             toNullableVec<String>("s", {"a", {}, "ccc", "d", "e", "f", "g", "h"})});
        enablePipeline(true);
        was_enabled = context.context->getSettingsRef().tiforth_enabled;
        was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    }
    void TearDown() override
    {
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
        context.context->setSetting("force_push_down_all_filters_to_scan", Field(UInt64(0)));
        TiForthRouteReceiptTest::TearDown();
    }
    auto scanned(const ASTPtr & condition) { return context.scan("test_db", "scanned").filter(condition); }
    static const tipb::Executor & selection(const tipb::DAGRequest & request)
    {
        const auto * executor = &request.root_executor();
        while (!executor->has_selection())
            executor = executor->has_projection() ? &executor->projection().child()
                : executor->has_limit()           ? &executor->limit().child()
                                                  : &executor->aggregation().child();
        return *executor;
    }

private:
    UInt64 was_enabled = 0, was_receipt = 0;
};

TEST_F(TiForthScanFilterTest, JoinsTheFragmentAboveTheScan)
try
{
    const auto above = [&](Int64 bound) {
        return scanned(gt(col("a"), lit(Field(bound))));
    };
    const auto less = lt(col("a"), lit(Field(Int64{100})));
    // The bound keeps some, none or all of the rows that are not NULL.
    for (const Int64 bound : {Int64{2}, std::numeric_limits<Int64>::max(), Int64{-1}})
    {
        const std::vector<std::shared_ptr<tipb::DAGRequest>> requests{
            above(bound).build(context),
            above(bound).project({col("s"), less}).build(context),
            above(bound).aggregation({Count(col("a"))}, {}).build(context),
            above(bound).limit(100).build(context),
        };
        for (const auto & request : requests)
        {
            likeTiDB(request);
            const auto root = request->root_executor().executor_id();
            const auto & filter = selection(*request);
            for (const size_t lanes : {1, 4})
            {
                SCOPED_TRACE(fmt::format("bound={} root={} lanes={}", bound, root, lanes));
                const auto off = runArm(request, false, true, lanes);
                const auto on = runArm(request, true, true, lanes);
                ASSERT_COLUMNS_EQ_UR(off.result, on.result);
                // DAGStorageInterpreter reports the scan and its Filter apart.
                // The mock scan reports only the rows its own Filter kept.
                const auto scan_id = filter.selection().child().executor_id();
                auto expected_rows = off.rows;
                expected_rows[filter.executor_id()] = off.rows.at(scan_id);
                expected_rows[scan_id] = 8;
                EXPECT_EQ(on.rows, expected_rows);
                const auto routes = byPlan(on.records);
                const auto & record = routes.at(filter.executor_id());
                EXPECT_EQ(record->getValue<String>("engine"), "tiforth");
                EXPECT_FALSE(record->has("reason"));
                EXPECT_EQ(record->optValue<String>("folded_into", ""), root == filter.executor_id() ? "" : root);
                EXPECT_EQ(routes.at(scan_id)->getValue<String>("engine"), "host");
                const auto native = byPlan(off.records).at(filter.executor_id());
                EXPECT_EQ(native->getValue<String>("engine"), "native");
                EXPECT_EQ(native->getValue<String>("reason"), "switch_off");
            }
        }
    }
}
CATCH

// The scan's Filter shares a fragment with the LIMIT above it, so the LIMIT
// decides whether the error of the fifth row is reported.
TEST_F(TiForthScanFilterTest, LimitSettlesTheErrorOfALaterRow)
try
{
    const auto next = plusInt(col("a"), lit(Field(Int64{1})));
    for (const int rows : {3, 4})
    {
        SCOPED_TRACE(rows);
        const auto request = likeTiDB(scanned(gt(next, lit(Field(Int64{0})))).limit(rows).build(context));
        if (rows == 3)
        {
            const auto on = runArm(request, true, true);
            ASSERT_EQ(on.result.at(0).column->size(), 3U);
            // One block holds the failing row too.
            EXPECT_EQ(on.rows.at(selection(*request).selection().child().executor_id()), 8U);
            continue;
        }
        try
        {
            runArm(request, true, true);
            ADD_FAILURE() << "expected a BIGINT overflow";
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), 1690) << e.message();
        }
    }
}
CATCH

TEST_F(TiForthScanFilterTest, StaysInTheScanWhenTiForthDeclinesIt)
try
{
    // The mock declares this call UNSIGNED, which TiForth's catalog declines.
    const auto declined
        = scanned(gt(plusInt(col("id"), lit(Field(Int64{1}))), lit(Field(Int64{4})))).build(context);
    const auto check = [&](const std::shared_ptr<tipb::DAGRequest> & request, const String & reason, bool cause) {
        const auto off = runArm(request, false, true);
        const auto on = runArm(request, true, true);
        ASSERT_COLUMNS_EQ_UR(off.result, on.result);
        EXPECT_EQ(on.rows, off.rows);
        const auto record = byPlan(on.records).at(selection(*request).executor_id());
        EXPECT_EQ(record->getValue<String>("engine"), "native");
        EXPECT_EQ(record->getValue<String>("reason"), reason);
        EXPECT_EQ(record->has("cause"), cause);
    };
    check(declined, "F11", true);
    // The storage reader evaluates every condition itself.
    const auto bound = likeTiDB(scanned(gt(col("id"), lit(Field(Int64{4})))).build(context));
    context.context->setSetting("force_push_down_all_filters_to_scan", Field(UInt64(1)));
    check(bound, "F03", false);
}
CATCH

// Three rows of 900 MiB overflow Arrow's 32-bit offsets together. Takes about
// 20 GB, so run it by name.
TEST_F(TiForthRouteReceiptTest, DISABLED_LimitSplitsAnOversizedBlock)
try
{
    enablePipeline(true);
    const String wide(900UL << 20, 'x');
    context.addMockTable(
        {"test_db", "oversized"},
        {{"a", TiDB::TP::TypeLongLong, false}, {"s", TiDB::TP::TypeString, false}},
        {toVec<Int64>("a", {1, 2, 3}), toVec<String>("s", {wide, wide, wide})},
        1);
    for (const int rows : {2, 3})
    {
        // The Filter reads `s`: a column that only passes through stays with the host.
        const auto request = likeTiDB(context.scan("test_db", "oversized")
                                          .filter(gt(col("s"), lit(Field(String{}))))
                                          .limit(rows)
                                          .build(context));
        // The mock compares every type as integers.
        auto & condition = *request->mutable_root_executor()
                                ->mutable_limit()
                                ->mutable_child()
                                ->mutable_selection()
                                ->mutable_conditions(0);
        condition.set_sig(tipb::ScalarFuncSig::GTString);
        condition.mutable_field_type()->set_collate(-TiDB::ITiDBCollator::UTF8MB4_BIN);
        for (auto & operand : *condition.mutable_children())
            operand.mutable_field_type()->set_collate(-TiDB::ITiDBCollator::UTF8MB4_BIN);
        TiForthBound::ReceiptProbe probe;
        probe.clock = tick;
        TiForthBound::installReceiptProbe(&probe);
        SCOPE_EXIT({ TiForthBound::installReceiptProbe(nullptr); });
        SteppedLanes lanes(*context.context, context.mockStorage(), *request, 1);
        lanes.drain(0);
        expectNoNativeExecutor(probe.records);
        std::vector<Int64> expected{1, 2, 3};
        expected.resize(rows);
        EXPECT_EQ(lanes.rows(0), expected);
    }
}
CATCH

TEST_F(TiForthRouteReceiptTest, GroupedLocalDrainsEachNativeTask)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });

    constexpr size_t streams = 4;
    const MockColumnInfoVec schema{{"g", TiDB::TP::TypeLongLong, false}, {"v", TiDB::TP::TypeLongLong, true}};
    context.addExchangeReceiver(
        "count_partitioned",
        schema,
        {toVec<Int64>("g", {7, 9, 8, 7, 9, 11, 11, 8}), toNullableVec<Int64>("v", {9, {}, {}, 3, 2, {}, 8, {}})},
        streams,
        {schema.front()});
    const auto request = context.receive("count_partitioned", streams)
                             .aggregation({Count(col("v"))}, {col("g")}, streams)
                             .build(context);
    const auto & aggregate = request->root_executor();
    ASSERT_EQ(aggregate.fine_grained_shuffle_stream_count(), streams);

    const auto native = runArm(request, false, true, streams);
    const auto tiforth = runArm(request, true, true, streams);
    ASSERT_COLUMNS_EQ_UR(native.result, tiforth.result);
    ASSERT_EQ(tiforth.result.size(), 2U);
    std::map<Int64, UInt64> groups;
    const auto & counts = *tiforth.result[0].column;
    const auto & keys = *tiforth.result[1].column;
    for (size_t row = 0; row < keys.size(); ++row)
        EXPECT_TRUE(groups.emplace(keys[row].safeGet<Int64>(), counts[row].safeGet<UInt64>()).second);
    EXPECT_EQ(groups, (std::map<Int64, UInt64>{{7, 2}, {8, 0}, {9, 1}, {11, 1}}));

    std::map<UInt64, UInt64> task_rows;
    for (const auto & line : tiforth.boundaries)
    {
        const auto record = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
        if (record->getValue<String>("plan_id") != aggregate.executor_id())
            continue;
        SCOPED_TRACE(line);
        EXPECT_EQ(record->getValue<String>("operator"), "TiForthHashAggLocal");
        const auto rows = record->getValue<Poco::UInt64>("boundary_out_rows");
        EXPECT_TRUE(task_rows.emplace(record->getValue<Poco::UInt64>("lane"), rows).second);
    }
    ASSERT_EQ(task_rows.size(), streams);
    UInt64 total_rows = 0;
    for (const auto & [lane, rows] : task_rows)
    {
        EXPECT_LT(lane, streams);
        total_rows += rows;
    }
    EXPECT_EQ(total_rows, groups.size());
}
CATCH

TEST_F(TiForthRouteReceiptTest, ProjectionFeedsBlockingCountWithoutAnIntermediateBlock)
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    for (const auto & argument : {col("a"), lit(Field(UInt64{1}))})
    {
        const auto request
            = context.scan("test_db", "receipt").project({col("a")}).aggregation({Count(argument)}, {}).build(context);
        const auto & aggregate = request->root_executor();
        const auto & projection = aggregate.aggregation().child();
        ASSERT_TRUE(projection.has_projection());
        for (const size_t lanes : {1, 4})
        {
            SCOPED_TRACE(lanes);
            const auto native = runArm(request, false, true, lanes);
            const auto selected = runArm(request, true, true, lanes);
            ASSERT_COLUMNS_EQ_UR(native.result, selected.result);
            expectBlockingAggregateOpens(native.records, aggregate, lanes);
            expectBlockingAggregateOpens(selected.records, aggregate, lanes);
            const auto routes = byPlan(selected.records);
            ASSERT_TRUE(routes.contains(projection.executor_id()));
            EXPECT_EQ(routes.at(projection.executor_id())->getValue<String>("folded_into"), aggregate.executor_id());
            ASSERT_EQ(selected.closes.size(), 1);
            const auto close = Poco::JSON::Parser().parse(selected.closes.front()).extract<Poco::JSON::Object::Ptr>();
            EXPECT_EQ(close->getValue<String>("plan_id"), aggregate.executor_id());
            EXPECT_EQ(close->getValue<Poco::UInt64>("imports"), 1);
            EXPECT_EQ(close->getValue<Poco::UInt64>("exports"), 1);
            for (const auto & line : selected.boundaries)
            {
                const auto stats = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
                EXPECT_FALSE(stats->has("round_trip_in_rows") || stats->has("round_trip_out_rows")) << line;
            }
        }
    }
}

// SELECT COUNT(u) FROM (SELECT JSON_UNQUOTE(s) u FROM t). The Projection runs as
// the aggregate's input, and COUNT reads no value of it. Its error still fails the
// statement with Go's code and text, which is 1105 where Go gives no code.
TEST_F(TiForthRouteReceiptTest, AnErrorInFrontOfABlockingCountKeepsItsCode)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    const auto unquoted = [&](const String & table, const String & value) {
        context.addMockTable(
            {"test_db", table},
            {{"s", TiDB::TP::TypeString}},
            {toNullableVec<String>("s", {R"("a")", {}, value})});
        const auto request = likeTiDB(
            context.scan("test_db", table).project({col("s")}).aggregation({Count(col("s"))}, {}).build(context));
        auto & projection
            = *request->mutable_root_executor()->mutable_aggregation()->mutable_child()->mutable_projection();
        auto argument = projection.exprs(0);
        argument.mutable_field_type()->set_collate(-TiDB::ITiDBCollator::UTF8MB4_BIN);
        tipb::Expr call;
        call.set_tp(tipb::ExprType::ScalarFunc);
        call.set_sig(tipb::ScalarFuncSig::JsonUnquoteSig);
        *call.mutable_field_type() = argument.field_type();
        *call.add_children() = argument;
        *projection.mutable_exprs(0) = call;
        return request;
    };
    const auto valid = unquoted("unquoted", "b");
    const auto trailing = unquoted("unquoted_trailing", R"("a"b")");
    const auto surrogate = unquoted("unquoted_surrogate", R"("\ud800")");
    const auto expect_error = [&](const auto & request, size_t lanes, int code, const String & text) {
        try
        {
            runArm(request, true, true, lanes);
            ADD_FAILURE() << "expected " << text;
        }
        catch (const DB::Exception & error)
        {
            EXPECT_EQ(error.code(), code);
            EXPECT_EQ(error.message(), text);
        }
    };
    for (const size_t lanes : {1, 4})
    {
        SCOPED_TRACE(lanes);
        const auto selected = runArm(valid, true, true, lanes);
        ASSERT_COLUMNS_EQ_UR(runArm(valid, false, true, lanes).result, selected.result);
        const auto & aggregate = valid->root_executor();
        const auto routes = byPlan(selected.records);
        const auto & projection = aggregate.aggregation().child().executor_id();
        ASSERT_TRUE(routes.contains(projection));
        EXPECT_EQ(routes.at(projection)->getValue<String>("folded_into"), aggregate.executor_id());
        expect_error(
            trailing,
            lanes,
            3140,
            "Invalid JSON text: The document root must not be followed by other values.");
        expect_error(surrogate, lanes, 1105, "Invalid unicode: d800");
    }
}
CATCH

TEST_F(TiForthRouteReceiptTest, ProjectionFeedsDecimalSumWithoutAnIntermediateBlock)
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    context.addMockTable(
        {"test_db", "decimal_prefix"},
        {{"d128", TiDB::TP::TypeNewDecimal}, {"d256", TiDB::TP::TypeNewDecimal}},
        {createColumn<Nullable<Decimal128>>(std::make_tuple(30, 2), {"1.50", "-2.25", {}, {}}, "d128"),
         createColumn<Nullable<Decimal256>>(
             std::make_tuple(50, 2),
             {"1234567890123456789012345678901234567890.25", "-1234567890123456789012345678901234567888.75", {}, {}},
             "d256")});
    const auto request = context.scan("test_db", "decimal_prefix")
                             .project({col("d128"), col("d256")})
                             .aggregation({Sum(col("d128")), Sum(col("d256"))}, {})
                             .build(context);
    auto & aggregate = *request->mutable_root_executor();
    auto & agg = *aggregate.mutable_aggregation();
    auto & projection = *agg.mutable_child();
    ASSERT_TRUE(projection.has_projection());
    auto & project = *projection.mutable_projection();
    auto & scan = *project.mutable_child()->mutable_tbl_scan();
    const auto declare = [](tipb::FieldType * target, int precision) {
        target->set_tp(TiDB::TypeNewDecimal);
        target->set_flag(0);
        target->set_flen(precision);
        target->set_decimal(2);
    };
    for (int slot = 0; slot < 2; ++slot)
    {
        const int precision = slot == 0 ? 30 : 50;
        scan.mutable_columns(slot)->set_columnlen(precision);
        scan.mutable_columns(slot)->set_decimal(2);
        declare(project.mutable_exprs(slot)->mutable_field_type(), precision);
        auto & sum = *agg.mutable_agg_func(slot);
        sum.set_aggfuncmode(tipb::AggFunctionMode::CompleteMode);
        declare(sum.mutable_children(0)->mutable_field_type(), precision);
        declare(sum.mutable_field_type(), 65);
    }
    const auto native = runArm(request, false, true);
    const auto selected = runArm(request, true, true);
    ASSERT_COLUMNS_EQ_UR(native.result, selected.result);
    // Natively this Projection has no actions: each expression is a column
    // reference whose declared type equals the scan column's, so
    // DAGExpressionAnalyzer::getActions adds nothing (PhysicalProjection.cpp
    // build, the loop over projection.exprs()), and executeExpression appends a
    // transform only for non-empty actions (InterpreterUtils.cpp, both
    // overloads). The native pipeline before and after it is the same source
    // operator (#refine:#190 msg=63db07b7), so it records no open. TiForth
    // folds the Projection into the aggregate input and records one per stream.
    expectBlockingAggregateOpens(native.records, aggregate, 1, /*projection_opens=*/0);
    expectBlockingAggregateOpens(selected.records, aggregate, 1);
    const auto routes = byPlan(selected.records);
    ASSERT_TRUE(routes.contains(aggregate.executor_id()));
    EXPECT_EQ(routes.at(aggregate.executor_id())->getValue<String>("engine"), "tiforth");
    ASSERT_TRUE(routes.contains(projection.executor_id()));
    EXPECT_EQ(routes.at(projection.executor_id())->getValue<String>("engine"), "tiforth");
    ASSERT_TRUE(routes.at(projection.executor_id())->has("folded_into"));
    EXPECT_EQ(routes.at(projection.executor_id())->getValue<String>("folded_into"), aggregate.executor_id());
    ASSERT_EQ(selected.closes.size(), 1);
    const auto close = Poco::JSON::Parser().parse(selected.closes.front()).extract<Poco::JSON::Object::Ptr>();
    EXPECT_EQ(close->getValue<String>("plan_id"), aggregate.executor_id());
    EXPECT_EQ(close->getValue<Poco::UInt64>("imports"), 1);
    EXPECT_EQ(close->getValue<Poco::UInt64>("exports"), 1);
    // TiFlash packs each of the 8 values into 32 bytes.
    UInt64 converted = 0, peak = 0;
    for (const auto & line : selected.boundaries)
    {
        const auto stats = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
        converted += stats->getValue<Poco::UInt64>("boundary_in_converted_bytes");
        peak += stats->getValue<Poco::UInt64>("boundary_peak_overlap_bytes");
    }
    EXPECT_GE(converted, 8U * 32);
    EXPECT_GE(peak, 8U * 32);
}

// Go sends a constant in its datum's encoding and declares its type apart
// (pkg/expression/expr_to_pb.go encodeDatum). The stage that reads one runs in
// TiForth, and returns what TiFlash and Go do.
TEST_F(TiForthRouteReceiptTest, AConstantOfEveryPushedKindRunsInTiForth)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    const auto packed = [](UInt16 month, UInt16 day, UInt16 hour) {
        return MyDateTime(1994, month, day, hour, 0, 0, 0).toPackedUInt();
    };
    context.addMockTable(
        {"test_db", "constants"},
        {{"d", TiDB::TP::TypeNewDecimal},
         {"f", TiDB::TP::TypeFloat},
         {"day", TiDB::TP::TypeDate},
         {"at", TiDB::TP::TypeTimestamp},
         {"span", TiDB::TP::TypeTime}},
        {createColumn<Nullable<Decimal64>>(std::make_tuple(12, 3), {"9.989", "9.991", "1.245", {}}, "d"),
         toNullableVec<Float32>("f", {1.1F, 1.0F, 2.0F, {}}),
         toNullableVec<MyDate>("day", {packed(1, 1, 0), packed(1, 2, 0), packed(12, 31, 0), {}}),
         toNullableVec<MyDateTime>("at", {packed(1, 1, 11), packed(1, 1, 12), packed(1, 1, 13), {}}),
         createColumn<Nullable<MyDuration>>({3'600'000'000'000L, -3'600'000'000'000L, 0L, {}}, "span")});
    enum Slot
    {
        D,
        F,
        DAY,
        AT,
        SPAN
    };

    const auto type = [](int tp, int width, int scale) {
        tipb::FieldType result;
        result.set_tp(tp);
        result.set_flag(0);
        result.set_flen(width);
        result.set_decimal(scale);
        result.set_collate(-TiDB::ITiDBCollator::BINARY);
        return result;
    };
    const auto decimal = [&](int width, int scale) {
        return type(TiDB::TypeNewDecimal, width, scale);
    };
    const auto integer = type(TiDB::TypeLongLong, 20, 0);
    const std::vector<tipb::FieldType> columns{
        decimal(12, 3),
        type(TiDB::TypeFloat, 12, -1),
        type(TiDB::TypeDate, 10, 0),
        type(TiDB::TypeTimestamp, 19, 0),
        type(TiDB::TypeTime, 10, 0)};
    const auto column = [&](Slot slot) {
        WriteBufferFromOwnString encoded;
        encodeDAGInt64(slot, encoded);
        tipb::Expr expr;
        expr.set_tp(tipb::ExprType::ColumnRef);
        expr.set_val(encoded.releaseStr());
        *expr.mutable_field_type() = columns[slot];
        return expr;
    };
    const auto constant = [](tipb::ExprType tp, const tipb::FieldType & declared, const auto & encode) {
        WriteBufferFromOwnString encoded;
        encode(encoded);
        tipb::Expr expr;
        expr.set_tp(tp);
        expr.set_val(encoded.releaseStr());
        *expr.mutable_field_type() = declared;
        return expr;
    };
    const auto number = [&](Int32 coefficient, UInt32 scale, const tipb::FieldType & declared) {
        return constant(tipb::ExprType::MysqlDecimal, declared, [&](WriteBuffer & out) {
            encodeDAGDecimal(DecimalField<Decimal32>(Decimal32(coefficient), scale), out);
        });
    };
    const auto time = [&](UInt64 value, const tipb::FieldType & declared) {
        return constant(tipb::ExprType::MysqlTime, declared, [&](WriteBuffer & out) { encodeDAGUInt64(value, out); });
    };
    const auto null = [&](const tipb::FieldType & declared) {
        return constant(tipb::ExprType::Null, declared, [](WriteBuffer &) {});
    };
    const auto two = constant(tipb::ExprType::Int64, integer, [](WriteBuffer & out) { encodeDAGInt64(2, out); });
    const auto narrow
        = constant(tipb::ExprType::Float32, columns[F], [](WriteBuffer & out) { encodeDAGFloat32(1.1F, out); });
    const auto folded
        = constant(tipb::ExprType::Float64, columns[F], [](WriteBuffer & out) { encodeDAGFloat64(1.1, out); });
    const auto zero
        = constant(tipb::ExprType::MysqlDuration, columns[SPAN], [](WriteBuffer & out) { encodeDAGInt64(0, out); });
    const auto call = [](tipb::ScalarFuncSig sig, const tipb::FieldType & declared, std::vector<tipb::Expr> arguments) {
        tipb::Expr expr;
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(sig);
        *expr.mutable_field_type() = declared;
        for (auto & argument : arguments)
            *expr.add_children() = std::move(argument);
        return expr;
    };
    using Sig = tipb::ScalarFuncSig;
    const auto dearer = call(Sig::GTDecimal, integer, {column(D), number(999, 2, decimal(3, 2))});
    using Ints = std::vector<std::optional<Int64>>;
    using Texts = std::vector<std::optional<String>>;
    const auto ints = [](const Ints & values) {
        return toNullableVec<Int64>(values);
    };
    const auto decimals = [](int width, int scale, const Texts & values) {
        return createColumn<Nullable<Decimal64>>(std::make_tuple(width, scale), values);
    };
    struct Case
    {
        String name;
        tipb::Expr expr;
        ColumnWithTypeAndName expected;
    };
    const std::vector<Case> cases{
        {"d > 9.99", dearer, ints({0, 1, 0, {}})},
        {"d * 1.1",
         call(Sig::MultiplyDecimal, decimal(14, 4), {column(D), number(11, 1, decimal(2, 1))}),
         decimals(14, 4, {"10.9879", "10.9901", "1.3695", {}})},
        {"CASE WHEN d > 9.99 THEN 2 END", call(Sig::CaseWhenInt, integer, {dearer, two}), ints({{}, 2, {}, {}})},
        {"CASE WHEN d > 9.99 THEN 0.5 END",
         call(Sig::CaseWhenDecimal, decimal(2, 1), {dearer, number(5, 1, decimal(2, 1))}),
         createColumn<Nullable<Decimal32>>(std::make_tuple(2, 1), Texts{{}, "0.5", {}, {}})},
        // Go declares the constant at the comparison's scale and sends its own.
        {"d > 1 declared DECIMAL(4,1)",
         call(Sig::GTDecimal, integer, {column(D), number(1, 0, decimal(4, 1))}),
         ints({1, 1, 1, {}})},
        // Go folds 1/3 to nine digits and declares four.
        {"d * (1/3)",
         call(Sig::MultiplyDecimal, decimal(18, 7), {column(D), number(333333333, 9, decimal(6, 4))}),
         decimals(18, 7, {"3.3296667", "3.3303333", "0.4150000", {}})},
        {"IFNULL(d, NULL)",
         call(Sig::IfNullDecimal, decimal(12, 3), {column(D), null(decimal(12, 3))}),
         decimals(12, 3, {"9.989", "9.991", "1.245", {}})},
        {"f >= 1.1 declared FLOAT", call(Sig::GEReal, integer, {column(F), narrow}), ints({1, 0, 1, {}})},
        // Go folds CAST(1.1 AS FLOAT) to a double, and reads it as one.
        {"f = CAST(1.1 AS FLOAT)", call(Sig::EQReal, integer, {column(F), folded}), ints({0, 0, 0, {}})},
        {"day > DATE '1994-01-01'",
         call(Sig::GTTime, integer, {column(DAY), time(packed(1, 1, 0), columns[DAY])}),
         ints({0, 1, 1, {}})},
        // 04:00 in UTC is noon in the session's zone.
        {"at >= TIMESTAMP '1994-01-01 12:00:00'",
         call(Sig::GETime, integer, {column(AT), time(packed(1, 1, 4), columns[AT])}),
         ints({0, 1, 1, {}})},
        {"span >= TIME '00:00:00'", call(Sig::GEDuration, integer, {column(SPAN), zero}), ints({1, 0, 1, {}})},
    };
    for (const auto & [name, expr, expected] : cases)
    {
        SCOPED_TRACE(name);
        const auto request = context.scan("test_db", "constants")
                                 .project({col("d"), col("f"), col("day"), col("at"), col("span")})
                                 .build(context);
        request->set_time_zone_name("Asia/Shanghai");
        auto & project = *request->mutable_root_executor()->mutable_projection();
        project.clear_exprs();
        *project.add_exprs() = expr;
        request->clear_output_offsets();
        request->add_output_offsets(0);
        auto & scan = *project.mutable_child()->mutable_tbl_scan();
        for (size_t slot = 0; slot < columns.size(); ++slot)
        {
            scan.mutable_columns(slot)->set_columnlen(columns[slot].flen());
            scan.mutable_columns(slot)->set_decimal(columns[slot].decimal());
        }
        const auto off = runArm(request, false, true);
        const auto on = runArm(request, true, true);
        ASSERT_COLUMNS_EQ_R(ColumnsWithTypeAndName{expected}, off.result);
        ASSERT_COLUMNS_EQ_R(off.result, on.result);
        expectNoNativeExecutor(on.records);
    }
}
CATCH

namespace
{
tipb::FieldType declaredDecimal(int width, int scale)
{
    tipb::FieldType result;
    result.set_tp(TiDB::TypeNewDecimal);
    result.set_flag(0);
    result.set_flen(width);
    result.set_decimal(scale);
    result.set_collate(-TiDB::ITiDBCollator::BINARY);
    return result;
}
tipb::Expr decimalColumn(Int64 slot, const tipb::FieldType & declared)
{
    WriteBufferFromOwnString encoded;
    encodeDAGInt64(slot, encoded);
    tipb::Expr expr;
    expr.set_tp(tipb::ExprType::ColumnRef);
    expr.set_val(encoded.releaseStr());
    *expr.mutable_field_type() = declared;
    return expr;
}
tipb::Expr decimalConstant(Int32 coefficient, UInt32 scale, const tipb::FieldType & declared)
{
    WriteBufferFromOwnString encoded;
    encodeDAGDecimal(DecimalField<Decimal32>(Decimal32(coefficient), scale), encoded);
    tipb::Expr expr;
    expr.set_tp(tipb::ExprType::MysqlDecimal);
    expr.set_val(encoded.releaseStr());
    *expr.mutable_field_type() = declared;
    return expr;
}
tipb::Expr calls(
    tipb::ScalarFuncSig sig,
    const tipb::FieldType & declared,
    const tipb::Expr & left,
    const tipb::Expr & right)
{
    tipb::Expr expr;
    expr.set_tp(tipb::ExprType::ScalarFunc);
    expr.set_sig(sig);
    *expr.mutable_field_type() = declared;
    *expr.add_children() = left;
    *expr.add_children() = right;
    return expr;
}
} // namespace

// SELECT q * 6 FROM (SELECT a / b q FROM t) s WHERE q < 0.1667, or >=. TiDB
// divides an AVG below its HAVING in the same way. TiFlash's columns hold 0.1667
// for 1/6, so TiForth computes with it too, wherever its fragments end: the row
// is not below 0.1667, and six times it is 1.0002. Go computes with 0.166666666.
TEST_F(TiForthRouteReceiptTest, AFragmentComputesWithTheDeclaredDigitsOfAQuotient)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    using Texts = std::vector<std::optional<String>>;
    const auto operands = [](const Texts & values, const String & name) {
        return createColumn<Nullable<Decimal64>>(std::make_tuple(10, 0), values, name);
    };
    context.addMockTable(
        {"test_db", "quotients"},
        {{"a", TiDB::TP::TypeNewDecimal}, {"b", TiDB::TP::TypeNewDecimal}},
        {operands({"1", "2", "-1", "5", "0", "1667"}, "a"), operands({"6", "3", "6", {}, "7", "10000"}, "b")});
    const auto operand = declaredDecimal(10, 0);
    const auto quotient = declaredDecimal(14, 4);
    tipb::FieldType integer;
    integer.set_tp(TiDB::TypeLongLong);
    integer.set_flag(0);
    integer.set_flen(20);
    integer.set_decimal(0);
    integer.set_collate(-TiDB::ITiDBCollator::BINARY);
    using Sig = tipb::ScalarFuncSig;
    for (const auto & [sig, expected] :
         {std::pair{Sig::LTDecimal, Texts{"-1.0002", "0.0000"}},
          std::pair{Sig::GEDecimal, Texts{"1.0002", "4.0002", "1.0002"}}})
    {
        SCOPED_TRACE(tipb::ScalarFuncSig_Name(sig));
        const auto request = context.scan("test_db", "quotients")
                                 .project({col("a")})
                                 .filter(eq(col("a"), col("a")))
                                 .project({col("a")})
                                 .build(context);
        auto & last = *request->mutable_root_executor()->mutable_projection();
        auto & selection = *last.mutable_child()->mutable_selection();
        auto & first = *selection.mutable_child()->mutable_projection();
        auto & scan = *first.mutable_child()->mutable_tbl_scan();
        ASSERT_EQ(scan.columns_size(), 2);
        for (auto & column : *scan.mutable_columns())
        {
            column.set_columnlen(10);
            column.set_decimal(0);
        }
        *first.mutable_exprs(0)
            = calls(Sig::DivideDecimal, quotient, decimalColumn(0, operand), decimalColumn(1, operand));
        *selection.mutable_conditions(0)
            = calls(sig, integer, decimalColumn(0, quotient), decimalConstant(1667, 4, declaredDecimal(4, 4)));
        *last.mutable_exprs(0) = calls(
            Sig::MultiplyDecimal,
            declaredDecimal(15, 4),
            decimalColumn(0, quotient),
            decimalConstant(6, 0, declaredDecimal(1, 0)));
        const ColumnsWithTypeAndName rows{createColumn<Nullable<Decimal64>>(std::make_tuple(15, 4), expected)};
        ASSERT_COLUMNS_EQ_R(rows, runArm(request, false, false).result);
        const auto on = runArm(request, true, true);
        ASSERT_COLUMNS_EQ_R(rows, on.result);
        expectNoNativeExecutor(on.records);
    }
}
CATCH

// SELECT 0.00, 0.00 of a UNION ALL whose other branch makes the first column a
// DECIMAL(30,2) and the second a DECIMAL(8,2) (issue_8111.test).
TEST_F(TiForthRouteReceiptTest, OneConstantUnderTwoDeclarationsIsTwoColumns)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    const auto request = context.scan("test_db", "receipt").project({col("a"), col("b")}).build(context);
    auto & project = *request->mutable_root_executor()->mutable_projection();
    *project.mutable_exprs(0) = decimalConstant(0, 2, declaredDecimal(30, 2));
    *project.mutable_exprs(1) = decimalConstant(0, 2, declaredDecimal(8, 2));
    const auto on = runArm(request, true, true);
    const std::vector<std::optional<String>> zeros(4, "0.00");
    ASSERT_COLUMNS_EQ_R(
        (ColumnsWithTypeAndName{
            createColumn<Nullable<Decimal128>>(std::make_tuple(30, 2), zeros),
            createColumn<Nullable<Decimal32>>(std::make_tuple(8, 2), zeros)}),
        on.result);
    expectNoNativeExecutor(on.records);
}
CATCH

// Go declares a DECIMAL result UNSIGNED where it converts an unsigned integer
// (the argument of an AVG, for one) or where every branch of an IFNULL, a CASE
// or a COALESCE is UNSIGNED, and never for arithmetic. The flag changes one
// value: the cast converts a signed operand of an UNSIGNED result through
// uint64 (types/datum.go ProduceDecWithSpecifiedTp, builtin_cast.go
// builtinCastIntAsDecimalSig). TiFlash's own cast does not read it.
TEST_F(TiForthRouteReceiptTest, ADecimalUnsignedResultRunsInTiForth)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    using Texts = std::vector<std::optional<String>>;
    const auto narrow = [](const Texts & values, const String & name = "") {
        return createColumn<Nullable<Decimal64>>(std::make_tuple(10, 2), values, name);
    };
    const auto wide = [](int width, int scale, const Texts & values) {
        return createColumn<Nullable<Decimal128>>(std::make_tuple(width, scale), values);
    };
    context.addMockTable(
        {"test_db", "unsigned_decimals"},
        {{"u", TiDB::TP::TypeLongLong},
         {"i", TiDB::TP::TypeLongLong},
         {"p", TiDB::TP::TypeNewDecimal},
         {"q", TiDB::TP::TypeNewDecimal}},
        {toNullableVec<UInt64>("u", {0, 7, std::numeric_limits<UInt64>::max(), {}}),
         toNullableVec<Int64>("i", {-1, 7, std::numeric_limits<Int64>::min(), {}}),
         narrow({"12.34", "99999999.99", {}, "0.00"}, "p"),
         narrow({"1.00", "2.00", "3.50", {}}, "q")});
    enum Slot
    {
        WORD,
        INTEGER,
        LEFT,
        RIGHT
    };

    const auto type = [](int tp, int width, int scale, bool is_unsigned) {
        tipb::FieldType result;
        result.set_tp(tp);
        result.set_flag(is_unsigned ? TiDB::ColumnFlagUnsigned : 0);
        result.set_flen(width);
        result.set_decimal(scale);
        result.set_collate(-TiDB::ITiDBCollator::BINARY);
        return result;
    };
    const auto integer = type(TiDB::TypeLongLong, 20, 0, false);
    const auto cast_result = type(TiDB::TypeNewDecimal, 20, 0, true);
    const auto operand = type(TiDB::TypeNewDecimal, 10, 2, true);
    const std::vector<tipb::FieldType> columns{type(TiDB::TypeLongLong, 20, 0, true), integer, operand, operand};
    const auto column = [&](Slot slot) {
        WriteBufferFromOwnString encoded;
        encodeDAGInt64(slot, encoded);
        tipb::Expr expr;
        expr.set_tp(tipb::ExprType::ColumnRef);
        expr.set_val(encoded.releaseStr());
        *expr.mutable_field_type() = columns[slot];
        return expr;
    };
    const auto call = [](tipb::ScalarFuncSig sig, const tipb::FieldType & declared, std::vector<tipb::Expr> arguments) {
        tipb::Expr expr;
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(sig);
        *expr.mutable_field_type() = declared;
        for (auto & argument : arguments)
            *expr.add_children() = std::move(argument);
        return expr;
    };
    using Sig = tipb::ScalarFuncSig;
    struct Case
    {
        String name;
        tipb::Expr expr;
        // Go's result, and TiFlash's own where it differs.
        ColumnWithTypeAndName expected;
        std::optional<ColumnWithTypeAndName> native = std::nullopt;
    };
    const std::vector<Case> cases{
        {"CAST(u)",
         call(Sig::CastIntAsDecimal, cast_result, {column(WORD)}),
         wide(20, 0, {"0", "7", "18446744073709551615", {}})},
        {"CAST(i)",
         call(Sig::CastIntAsDecimal, cast_result, {column(INTEGER)}),
         wide(20, 0, {"18446744073709551615", "7", "9223372036854775808", {}}),
         wide(20, 0, {"-1", "7", "-9223372036854775808", {}})},
        {"IFNULL(p, q)",
         call(Sig::IfNullDecimal, operand, {column(LEFT), column(RIGHT)}),
         narrow({"12.34", "99999999.99", "3.50", "0.00"})},
        {"COALESCE(p, q)",
         call(Sig::CoalesceDecimal, operand, {column(LEFT), column(RIGHT)}),
         narrow({"12.34", "99999999.99", "3.50", "0.00"})},
        {"CASE WHEN p > q THEN p ELSE q END",
         call(
             Sig::CaseWhenDecimal,
             operand,
             {call(Sig::GTDecimal, integer, {column(LEFT), column(RIGHT)}), column(LEFT), column(RIGHT)}),
         narrow({"12.34", "99999999.99", "3.50", {}})},
        {"p * q",
         call(Sig::MultiplyDecimal, type(TiDB::TypeNewDecimal, 20, 4, false), {column(LEFT), column(RIGHT)}),
         wide(20, 4, {"12.3400", "199999999.9800", {}, {}})},
    };
    for (const auto & [name, expr, expected, native] : cases)
    {
        SCOPED_TRACE(name);
        const auto request = context.scan("test_db", "unsigned_decimals")
                                 .project({col("u"), col("i"), col("p"), col("q")})
                                 .build(context);
        auto & project = *request->mutable_root_executor()->mutable_projection();
        project.clear_exprs();
        *project.add_exprs() = expr;
        request->clear_output_offsets();
        request->add_output_offsets(0);
        auto & scan = *project.mutable_child()->mutable_tbl_scan();
        for (size_t slot = 0; slot < columns.size(); ++slot)
        {
            scan.mutable_columns(slot)->set_flag(columns[slot].flag());
            scan.mutable_columns(slot)->set_columnlen(columns[slot].flen());
            scan.mutable_columns(slot)->set_decimal(columns[slot].decimal());
        }
        const auto off = runArm(request, false, true);
        const auto on = runArm(request, true, true);
        ASSERT_COLUMNS_EQ_R(ColumnsWithTypeAndName{native.value_or(expected)}, off.result);
        ASSERT_COLUMNS_EQ_R(ColumnsWithTypeAndName{expected}, on.result);
        expectNoNativeExecutor(on.records);
    }
}
CATCH

// The bridge borrows a DECIMAL of up to 128 bits, so the coefficient that
// TiFlash left under a NULL enters TiForth too. One beyond the declared
// precision changes no result and raises no error.
TEST_F(TiForthRouteReceiptTest, ADecimalUnderANullIsNeverRead)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    const auto declare = [](tipb::Expr & expr, int precision, int scale = 2) {
        auto & type = *expr.mutable_field_type();
        type.set_tp(TiDB::TypeNewDecimal);
        type.set_flag(0);
        type.set_flen(precision);
        type.set_decimal(scale);
    };
    const auto check = [&]<typename T>(int precision, UInt32 stored_precision) {
        SCOPED_TRACE(precision);
        const auto type = makeNullable(std::make_shared<DataTypeDecimal<T>>(precision, 2));
        const auto poisoned = [&](const String & name, const std::vector<std::optional<Int64>> & cells) {
            auto column = type->createColumn();
            auto & nullable = typeid_cast<ColumnNullable &>(*column);
            auto & values = typeid_cast<ColumnDecimal<T> &>(nullable.getNestedColumn()).getData();
            for (const auto & cell : cells)
            {
                const Int256 stored = cell ? Int256(*cell) : DecimalMaxValue::get(stored_precision);
                values.push_back(T(static_cast<typename T::NativeType>(stored)));
                nullable.getNullMapData().push_back(!cell);
            }
            return ColumnWithTypeAndName{std::move(column), type, name};
        };
        const String table = "under_null_" + std::to_string(precision);
        context.addMockTable(
            {"test_db", table},
            {{"d", TiDB::TP::TypeNewDecimal}, {"e", TiDB::TP::TypeNewDecimal}},
            {poisoned("d", {150, {}, 325, {}, 75}), poisoned("e", {100, 200, {}, {}, 200})});
        const auto scan = [&] {
            return context.scan("test_db", table);
        };
        const auto product = scan().project({plusDecimal(col("d"), col("e"))}).build(context);
        auto & multiply = *product->mutable_root_executor()->mutable_projection()->mutable_exprs(0);
        multiply.set_sig(tipb::ScalarFuncSig::MultiplyDecimal);
        declare(multiply, 2 * precision, 4);
        const auto compared = likeTiDB(scan().filter(gt(col("d"), col("e"))).build(context));
        auto & greater = *compared->mutable_root_executor()->mutable_selection()->mutable_conditions(0);
        greater.set_sig(tipb::ScalarFuncSig::GTDecimal);
        const auto total = scan().aggregation({Sum(col("d"))}, {}).build(context);
        auto & call = *total->mutable_root_executor()->mutable_aggregation()->mutable_agg_func(0);
        call.set_aggfuncmode(tipb::AggFunctionMode::CompleteMode);
        declare(call, 65);
        for (auto * expr : {&multiply, &greater, &call})
            for (auto & argument : *expr->mutable_children())
                declare(argument, precision);
        for (const auto & [name, request] :
             std::map<String, std::shared_ptr<tipb::DAGRequest>>{{"*", product}, {">", compared}, {"SUM", total}})
        {
            SCOPED_TRACE(name);
            auto * executor = request->mutable_root_executor();
            executor = executor->has_projection() ? executor->mutable_projection()->mutable_child()
                : executor->has_selection()       ? executor->mutable_selection()->mutable_child()
                                                  : executor->mutable_aggregation()->mutable_child();
            for (auto & column : *executor->mutable_tbl_scan()->mutable_columns())
            {
                column.set_columnlen(precision);
                column.set_decimal(2);
            }
            const auto off = runArm(request, false, true);
            const auto on = runArm(request, true, true);
            ASSERT_COLUMNS_EQ_R(off.result, on.result);
            expectNoNativeExecutor(on.records);
        }
    };
    check.operator()<Decimal32>(5, 9);
    check.operator()<Decimal64>(12, 18);
    check.operator()<Decimal128>(30, 38);
}
CATCH

TEST_F(TiForthRouteReceiptTest, AutoAggregationFeedsFinalCount)
{
    enablePipeline(true);
    const auto original_block_size = context.context->getSettingsRef().max_block_size;
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("max_block_size", Field(UInt64(original_block_size)));
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    context.context->setSetting("max_block_size", Field(UInt64{2}));
    context.addMockTable(
        {"test_db", "auto_receipt"},
        {{"g", TiDB::TP::TypeLongLong, false}, {"v", TiDB::TP::TypeLongLong, true}},
        {toVec<Int64>("g", {1, 2, 1, 3, 2, 4}), toNullableVec<Int64>("v", {10, {}, 11, 12, 13, 14})});

    const auto count = Count(col("v"));
    const auto request = context.scan("test_db", "auto_receipt")
                             .aggregation({count}, {col("g")})
                             .aggregation({Sum(col(count->getColumnName()))}, {col("g")})
                             .build(context);
    auto & final = *request->mutable_root_executor()->mutable_aggregation();
    auto & partial = *final.mutable_child()->mutable_aggregation();
    partial.set_pre_agg_mode(tipb::TiFlashPreAggMode::Auto);
    auto & subtotal = *partial.mutable_agg_func(0);
    auto & sum = *final.mutable_agg_func(0);
    subtotal.set_aggfuncmode(tipb::AggFunctionMode::Partial1Mode);
    sum.set_aggfuncmode(tipb::AggFunctionMode::FinalMode);
    for (auto * field :
         {subtotal.mutable_field_type(), sum.mutable_field_type(), sum.mutable_children(0)->mutable_field_type()})
    {
        field->set_tp(TiDB::TypeLongLong);
        field->set_flag(TiDB::ColumnFlagNotNull);
    }
    const auto native = runArm(request, false, true);
    const auto selected = runArm(request, true, true);
    ASSERT_COLUMNS_EQ_UR(native.result, selected.result);
    const auto routes = byPlan(selected.records);
    ASSERT_TRUE(routes.contains(final.child().executor_id()));
    EXPECT_EQ(routes.at(final.child().executor_id())->getValue<String>("engine"), "tiforth");
    ASSERT_TRUE(routes.contains(request->root_executor().executor_id()));
    EXPECT_EQ(routes.at(request->root_executor().executor_id())->getValue<String>("engine"), "tiforth");
    ASSERT_EQ(selected.result.size(), 2U);
    EXPECT_EQ(selected.result.front().column->size(), 4U);
}

// TiDB sends tiflash_query_spill_ratio, 0.7 by default, with every request. By that
// ratio a GROUP BY spills under a memory limit, which TiDB leaves unset by default.
// It runs in TiForth with the limit and without.
TEST_F(TiForthRouteReceiptTest, AggregationsThatMaySpillRunInTiForth)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
        context.context->setSetting("auto_memory_revoke_trigger_threshold", Field(0.0));
        context.context->setSetting("max_memory_usage", Field(UInt64{0}));
    });
    context.context->setSetting("auto_memory_revoke_trigger_threshold", Field(0.7));
    const auto request = context.scan("test_db", "boundary").aggregation({Count(col("a"))}, {col("a")}).build(context);
    const auto & plan_id = request->root_executor().executor_id();
    for (const UInt64 limit : {UInt64{0}, UInt64{1} << 30})
        for (const size_t lanes : {1, 4})
        {
            SCOPED_TRACE(fmt::format("limit={} lanes={}", limit, lanes));
            context.context->setSetting("max_memory_usage", Field(limit));
            const auto off = runArm(request, false, true, lanes, /*internal=*/false);
            const auto on = runArm(request, true, true, lanes, /*internal=*/false);
            ASSERT_COLUMNS_EQ_UR(off.result, on.result);
            ASSERT_FALSE(on.result.empty());
            EXPECT_EQ(on.result.front().column->size(), 4U);
            const auto routes = byPlan(on.records);
            ASSERT_TRUE(routes.contains(plan_id));
            EXPECT_EQ(routes.at(plan_id)->getValue<String>("engine"), "tiforth");
        }
}
CATCH

TEST_F(TiForthRouteReceiptTest, InternalAggregationIsNotLimitedByMaxMemoryUsage)
try
{
    enablePipeline(true);
    context.context->setSetting("max_memory_usage", Field(UInt64{1}));
    SCOPE_EXIT({ context.context->setSetting("max_memory_usage", Field(UInt64{0})); });
    const auto request = context.scan("test_db", "boundary").aggregation({Count(col("a"))}, {col("a")}).build(context);
    const auto & plan_id = request->root_executor().executor_id();
    const auto off = runArm(request, false, true);
    const auto on = runArm(request, true, true);
    ASSERT_COLUMNS_EQ_UR(off.result, on.result);
    ASSERT_FALSE(on.result.empty());
    EXPECT_EQ(on.result.front().column->size(), 4U);
    EXPECT_TRUE(std::any_of(on.records.begin(), on.records.end(), [&](const String & line) {
        const auto record = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
        return record->getValue<String>("plan_id") == plan_id && record->getValue<String>("engine") == "tiforth";
    }));
}
CATCH

// Boundary conversion is measured apart from TiForth's execution (plan #190
// section 10). Each TiForth operator lane writes one boundary record with the
// receipt, and none without it. On known data the byte and row counts are
// exact: the BIGINT values are borrowed, the strings are staged once with
// their offsets, and the filter writes its two surviving rows back. A Filter
// feeding a TiForth Projection shares its input page with the next pipe.
TEST_F(TiForthRouteReceiptTest, BoundaryConversionIsMeasuredApart)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    const auto where = likeTiDB(
        context.scan("test_db", "boundary").filter(gt(col("a"), lit(Field(static_cast<Int64>(2))))).build(context));
    const auto & filter_id = where->root_executor().executor_id();

    // The switch alone: TiForth runs, and no lane exists to read a clock.
    const auto quiet = runArm(where, true, false);
    EXPECT_TRUE(quiet.boundaries.empty());
    EXPECT_TRUE(runArm(where, false, true).boundaries.empty());

    const auto on = runArm(where, true, true);
    ASSERT_COLUMNS_EQ_UR(quiet.result, on.result);
    const auto records = byPlan(on.boundaries);
    ASSERT_EQ(records.size(), 1U);
    ASSERT_EQ(records.count(filter_id), 1U);
    const auto & filter = records.at(filter_id);
    SCOPED_TRACE(on.boundaries.front());
    const auto value = [&filter](const String & key) {
        return filter->getValue<Poco::UInt64>(key);
    };
    EXPECT_EQ(filter->getValue<String>("operator"), "TiForthBoundExpressionTransformOp");
    EXPECT_EQ(value("lane"), 0U);
    // Input: 4 rows. a is a borrowed Int64 buffer; its null map has no NULL,
    // so the bridge converts nothing. No expression reads s.
    ASSERT_GE(value("boundary_in_blocks"), 1U);
    EXPECT_EQ(value("boundary_in_rows"), 4U);
    EXPECT_EQ(value("boundary_in_borrowed_bytes"), 4U * 8);
    EXPECT_EQ(value("boundary_in_converted_bytes"), 0U);
    // Output: the positions of rows 3 and 4, which TiFlash applies to its own
    // columns.
    EXPECT_EQ(value("boundary_out_rows"), 2U);
    EXPECT_EQ(value("boundary_out_bytes"), 0U);
    for (const auto * key : {"boundary_in_ns", "boundary_in_bridge_ns", "boundary_out_ns", "boundary_out_bridge_ns"})
        EXPECT_GT(value(key), 0U) << key;
    const auto in = value("boundary_in_ns"), out = value("boundary_out_ns");
    EXPECT_GE(in, value("boundary_in_bridge_ns"));
    EXPECT_GE(out, value("boundary_out_bridge_ns"));
    EXPECT_GT(value("tiforth_exec_ns"), 0U);
    EXPECT_EQ(value("tiforth_exec_ns"), value("total_ns") - in - out);
    // Applying the two surviving rows is TiForth's execution, as it is the
    // native Filter's: reported apart, inside tiforth_exec_ns and outside the
    // output boundary.
    EXPECT_GT(value("materialize_ns"), 0U);
    EXPECT_LE(value("materialize_ns"), value("tiforth_exec_ns"));
    EXPECT_EQ(value("boundary_peak_overlap_bytes"), 0U);
    EXPECT_FALSE(filter->has("round_trip_in_ns") || filter->has("round_trip_out_ns"));

    const auto chain = likeTiDB(context.scan("test_db", "boundary")
                                    .filter(gt(col("a"), lit(Field(static_cast<Int64>(2)))))
                                    .project({plusInt(col("a"), lit(Field(static_cast<Int64>(1))))})
                                    .build(context));
    const auto & projection = chain->root_executor();
    const auto & selection = projection.projection().child();
    const auto native_chain = runArm(chain, false, true);
    const auto bound_chain = runArm(chain, true, true);
    ASSERT_COLUMNS_EQ_UR(native_chain.result, bound_chain.result);
    EXPECT_EQ(bound_chain.expression_binds, 2U);
    EXPECT_EQ(bound_chain.expression_compiles, 1U);
    const auto chained = byPlan(bound_chain.boundaries);
    ASSERT_EQ(chained.size(), 1U);
    ASSERT_EQ(chained.count(projection.executor_id()), 1U);
    const auto & fragment = chained.at(projection.executor_id());
    EXPECT_EQ(fragment->getValue<Poco::UInt64>("boundary_in_rows"), 4U);
    EXPECT_EQ(fragment->getValue<Poco::UInt64>("boundary_out_rows"), 2U);
    // a + 1 for rows 3 and 4 in Nullable(Int64): 2 * 8 + 2 null bytes.
    EXPECT_EQ(fragment->getValue<Poco::UInt64>("boundary_in_borrowed_bytes"), 4U * 8);
    EXPECT_EQ(fragment->getValue<Poco::UInt64>("boundary_out_bytes"), 18U);
    EXPECT_GT(fragment->getValue<Poco::UInt64>("boundary_peak_overlap_bytes"), 0U);
    EXPECT_FALSE(fragment->has("round_trip_in_rows") || fragment->has("round_trip_out_rows"));

    const auto routes = byPlan(bound_chain.records);
    ASSERT_TRUE(routes.contains(selection.executor_id()));
    const auto & folded = routes.at(selection.executor_id());
    EXPECT_EQ(folded->getValue<String>("folded_into"), projection.executor_id());
    ASSERT_EQ(bound_chain.closes.size(), 1U);
    const auto close = Poco::JSON::Parser().parse(bound_chain.closes.front()).extract<Poco::JSON::Object::Ptr>();
    EXPECT_EQ(close->getValue<String>("plan_id"), projection.executor_id());
    EXPECT_EQ(close->getValue<Poco::UInt64>("imports"), 1U);
    EXPECT_EQ(close->getValue<Poco::UInt64>("exports"), 1U);
}
CATCH

// With the switch off a coprocessor error carries upstream's message byte for
// byte, including one that is not UTF-8 (DAGDriver::recordError). With it on,
// the displayed message is sanitized and the MySQL bytes travel in field 3.
TEST(TiForthErrorMessageTest, SwitchOffKeepsUpstreamWireMessage)
{
    const String message = "Data too long for column 's' at row 1";
    const String raw = String("bad bytes \xff\xfe in ") + "'" + String("\xff") + "'";
    for (const auto & text : {message, raw})
    {
        tipb::Error upstream;
        upstream.set_code(1366);
        upstream.set_msg(text);

        tipb::Error off;
        off.set_code(1366);
        TiForthBound::setErrorMessage(false, off, text);
        ASSERT_EQ(off.SerializeAsString(), upstream.SerializeAsString());
        ASSERT_EQ(off.msg(), text);
        ASSERT_EQ(off.unknown_fields().field_count(), 0);

        tipb::Error on;
        on.set_code(1366);
        TiForthBound::setErrorMessage(true, on, text);
        ASSERT_EQ(TiForthBound::mysqlMessage(on), text);
    }
    tipb::Error on;
    TiForthBound::setErrorMessage(true, on, raw);
    ASSERT_NE(on.msg(), raw);
    ASSERT_EQ(on.unknown_fields().field_count(), 1);
}

// A proto2 decoder exposes an unrecognized tp as the default Null. It must not
// bind as NULL, nor COUNT(unknown) as COUNT(NULL): the statement fails.
TEST_F(TiForthRouteReceiptTest, UnknownTypeDoesNotBindAsNull)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    const auto refuse = [&](const auto & request, tipb::Expr * arg, const ColumnWithTypeAndName & native) {
        EXPECT_EQ(arg->tp(), tipb::ColumnRef);
        arg->clear_tp();
        arg->clear_val();
        arg->mutable_unknown_fields()->AddVarint(tipb::Expr::kTpFieldNumber, static_cast<UInt64>(-7));
        auto decoded = std::make_shared<tipb::DAGRequest>();
        EXPECT_TRUE(decoded->ParseFromString(request->SerializeAsString()));
        const auto off = runArm(decoded, false, true);
        ASSERT_COLUMNS_EQ_UR(off.result, (ColumnsWithTypeAndName{native}));
        expectBadRequest(decoded, "unknown_expr_type -7");
    };
    const auto count = context.scan("test_db", "receipt").aggregation({Count(col("a"))}, {}).build(context);
    refuse(
        count,
        count->mutable_root_executor()->mutable_aggregation()->mutable_agg_func(0)->mutable_children(0),
        toVec<UInt64>({0}));
    const auto projection = context.scan("test_db", "receipt").project({col("a")}).build(context);
    refuse(
        projection,
        projection->mutable_root_executor()->mutable_projection()->mutable_exprs(0),
        createConstColumn<Nullable<Int64>>(4, std::nullopt));
}
CATCH

// TiDB never sends these plans. Each fails the request and names the check,
// where TiFlash alone would have run it or failed later.
TEST_F(TiForthRouteReceiptTest, APlanThatTiDBCannotSendIsABadRequest)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    const std::vector<std::pair<String, std::function<void(tipb::Expr &)>>> cases{
        {"column types: #7 missing as 8",
         [](tipb::Expr & sum) {
             WriteBufferFromOwnString slot;
             encodeDAGInt64(7, slot);
             sum.mutable_children(0)->set_val(slot.releaseStr());
         }},
        {"column types: #0 Nullable(Int64) as 5",
         [](tipb::Expr & sum) {
             sum.mutable_children(0)->mutable_field_type()->set_tp(TiDB::TypeDouble);
         }},
        {"unrepresentable TiFlash expression MysqlSet",
         [](tipb::Expr & sum) {
             sum.mutable_children(1)->set_tp(tipb::ExprType::MysqlSet);
         }},
        {"Invalid type from column info",
         [](tipb::Expr & sum) {
             sum.mutable_field_type()->set_tp(200);
         }},
    };
    const auto request = [&] {
        return context.scan("test_db", "receipt").project({plusInt(col("a"), lit(Field(Int64{1})))}).build(context);
    };
    for (const auto & [problem, change] : cases)
    {
        SCOPED_TRACE(problem);
        const auto changed = request();
        change(*changed->mutable_root_executor()->mutable_projection()->mutable_exprs(0));
        expectBadRequest(changed, problem);
    }
    const auto wide = request();
    auto & scan = *wide->mutable_root_executor()->mutable_projection()->mutable_child()->mutable_tbl_scan();
    *scan.add_columns() = scan.columns(0);
    expectBadRequest(wide, "the scan declares 3 columns of 2");
}
CATCH

// Keep the host's result names, constant columns and final aliases. The mock
// sender uses the same buildRootFinal step as a real MPP exchange sender.
TEST_F(TiForthRouteReceiptTest, ProjectionDescriptionsAcrossTheNumericBridge)
try
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });

    const auto compare = [&](const std::shared_ptr<tipb::DAGRequest> & request) {
        const auto & root = request->root_executor();
        const auto & projection = root.has_exchange_sender() ? root.exchange_sender().child() : root;
        ASSERT_TRUE(projection.has_projection());
        const auto off = runArm(request, false, true);
        const auto on = runArm(request, true, true);
        const auto id = projection.executor_id();
        const auto native = byPlan(off.records);
        const auto bound = byPlan(on.records);
        ASSERT_TRUE(native.count(id) && bound.count(id));
        ASSERT_EQ(native.at(id)->getValue<String>("engine"), "native");
        ASSERT_EQ(bound.at(id)->getValue<String>("engine"), "tiforth");
        ASSERT_EQ(off.result.size(), static_cast<size_t>(request->output_offsets_size()));
        ASSERT_COLUMNS_EQ_UR(off.result, on.result);
        for (size_t i = 0; i < off.result.size(); ++i)
        {
            SCOPED_TRACE(i);
            EXPECT_EQ(on.result[i].name, off.result[i].name);
            EXPECT_EQ(on.result[i].column->isColumnConst(), off.result[i].column->isColumnConst());
        }
        if (root.has_exchange_sender())
            EXPECT_TRUE(on.result.front().name.starts_with(root.executor_id() + "_"));
        if (request->time_zone_offset() == 8 * 3600)
        {
            ASSERT_EQ(on.result.size(), 2U);
            EXPECT_NE(on.result[0].name.find("ConvertTimeZoneByOffsetToUTC"), String::npos);
            const MyDateTime utc{2024, 2, 29, 17, 2, 3, 0};
            EXPECT_EQ((*on.result[0].column)[0], Field(utc.toPackedUInt()));
        }
    };

    for (const bool mpp : {false, true})
    {
        SCOPED_TRACE(mpp);
        auto projection = context.scan("test_db", "receipt");
        projection.project({col("a"), col("a"), lit(Field(static_cast<Int64>(7)))});
        if (mpp)
            projection.exchangeSender(tipb::PassThrough);
        const auto request = projection.build(context);
        request->set_time_zone_name("UTC");
        request->set_time_zone_offset(0);
        ASSERT_EQ(request->output_offsets_size(), 3);
        compare(request);
    }

    // A nested call must retain its native result description too.
    const auto calculated = likeTiDB(context.scan("test_db", "receipt")
                                         .project({plusInt(col("a"), lit(Field(static_cast<Int64>(1))))})
                                         .build(context));
    calculated->set_time_zone_offset(0);
    compare(calculated);

    // The mock table supplies session-local words. TypeDefault converts them
    // back to UTC in the host's root final projection, across a day boundary.
    context.addMockTable(
        "test_db",
        "timestamp_projection",
        {{"ts", TiDB::TP::TypeTimestamp}},
        {createDateTimeColumn({{{2024, 3, 1, 1, 2, 3, 0}}}, 0)});
    // A literal keeps the native projection from folding away as an identity.
    const auto timestamp = context.scan("test_db", "timestamp_projection")
                               .project({col("ts"), lit(Field(static_cast<Int64>(7)))})
                               .build(context);
    timestamp->clear_time_zone_name();
    timestamp->set_time_zone_offset(8 * 3600);
    timestamp->set_encode_type(tipb::EncodeType::TypeDefault);
    compare(timestamp);
}
CATCH

// TiForth's memory is charged to its query as TiFlash charges its own: in the
// thread's local delta on a thread that works for the query, and on the
// query's tracker otherwise.
class TiForthQueryAllocatorTest : public ::testing::Test
{
protected:
    using QueryAllocator = TiForthBridge::QueryAllocator;
    static constexpr size_t threshold = 1024 * 1024;

    // What the query is charged, with this thread's part submitted.
    Int64 settled() const
    {
        CurrentMemoryTracker::submitLocalDeltaMemory();
        return query->get();
    }

    MemoryTrackerPtr query = MemoryTracker::create(0, nullptr, false);
};

TEST_F(TiForthQueryAllocatorTest, ChargesTheThreadsDelta)
try
{
    const MemoryTrackerSetter working(true, query.get());
    auto * small = QueryAllocator::allocate(*query, 64, 8, 100);
    EXPECT_EQ(query->get(), 0);
    EXPECT_EQ(CurrentMemoryTracker::getLocalDeltaMemory(), 100);
    auto * large = QueryAllocator::allocate(*query, 64, 8, threshold);
    EXPECT_EQ(query->get(), threshold + 100);
    EXPECT_EQ(CurrentMemoryTracker::getLocalDeltaMemory(), 0);
    QueryAllocator::release(*query, small, 64, 100);
    EXPECT_EQ(query->get(), threshold + 100);
    QueryAllocator::release(*query, large, 64, threshold);
    EXPECT_EQ(settled(), 0);
}
CATCH

TEST_F(TiForthQueryAllocatorTest, AnotherThreadSettlesWithTheQuery)
try
{
    void * memory = nullptr;
    {
        const MemoryTrackerSetter working(true, query.get());
        memory = QueryAllocator::allocate(*query, 64, 8, 100);
    }
    EXPECT_EQ(query->get(), 100);
    const auto other = MemoryTracker::create(0, nullptr, false);
    const MemoryTrackerSetter elsewhere(true, other.get());
    auto * more = QueryAllocator::allocate(*query, 64, 8, 50);
    EXPECT_EQ(query->get(), 150);
    QueryAllocator::release(*query, more, 64, 50);
    QueryAllocator::release(*query, memory, 64, 100);
    EXPECT_EQ(query->get(), 0);
    EXPECT_EQ(CurrentMemoryTracker::getLocalDeltaMemory(), 0);
    EXPECT_EQ(other->get(), 0);
}
CATCH

// The question whether there is room reads the amounts and limits of the query, its user
// and all queries. It changes none of them, and a refusal leaves no failure behind.
TEST_F(TiForthQueryAllocatorTest, AQuestionForRoomReadsTheBooks)
try
{
    const auto all = MemoryTracker::create(0, nullptr, false);
    const auto user = MemoryTracker::create(0, all.get(), false);
    query->setParent(user.get());
    const auto lane = std::make_shared<TiForthBound::LaneMemory>();
    lane->tracker = query;
    const auto memory = TiForthBound::exportMemory(lane);
    for (const bool working : {true, false})
    {
        SCOPED_TRACE(working);
        const MemoryTrackerSetter thread(true, working ? query.get() : nullptr);
        auto * submitted = QueryAllocator::allocate(*query, 64, 8, 2 * threshold);
        // A thread that works for the query keeps these to itself for now.
        auto * held = QueryAllocator::allocate(*query, 64, 8, 100);
        for (const auto & limited : {query, user, all})
        {
            const auto used = query->get();
            const auto peak = query->getPeak();
            EXPECT_TRUE(memory.room(memory.account, 100 * threshold));
            limited->setLimit(5 * threshold + 100);
            EXPECT_TRUE(memory.room(memory.account, 3 * threshold));
            EXPECT_FALSE(memory.room(memory.account, 3 * threshold + 1));
            EXPECT_FALSE(memory.room(memory.account, std::numeric_limits<size_t>::max()));
            for (const auto & tracker : {query, user, all})
            {
                EXPECT_EQ(tracker->get(), used);
                EXPECT_EQ(tracker->getPeak(), peak);
            }
            EXPECT_EQ(CurrentMemoryTracker::getLocalDeltaMemory(), working ? 100 : 0);
            EXPECT_EQ(lane->failure, nullptr);
            limited->setLimit(0);
        }
        QueryAllocator::release(*query, held, 64, 100);
        QueryAllocator::release(*query, submitted, 64, 2 * threshold);
        EXPECT_EQ(settled(), 0);
    }
    memory.drop(memory.account);
}
CATCH

// A refused charge was never added, so nothing is refunded.
TEST_F(TiForthQueryAllocatorTest, RefusedChargeLeavesTheAccountAsItWas)
try
{
    query->setLimit(threshold);
    for (const bool working : {true, false})
    {
        SCOPED_TRACE(working);
        const MemoryTrackerSetter thread(true, working ? query.get() : nullptr);
        auto * held = QueryAllocator::allocate(*query, 64, 8, 100);
        try
        {
            QueryAllocator::allocate(*query, 64, 8, 2 * threshold);
            FAIL() << "the charge exceeds the query's limit";
        }
        catch (const TiFlashException & refused)
        {
            EXPECT_TRUE(refused.getError().is(Errors::Coprocessor::MemoryLimitExceeded));
        }
        EXPECT_EQ(settled(), 100);
        QueryAllocator::release(*query, held, 64, 100);
        EXPECT_EQ(settled(), 0);
    }
}
CATCH

// An allocation that fails after its charge refunds it the way it was charged.
TEST_F(TiForthQueryAllocatorTest, FailedAllocationRefundsItsCharge)
try
{
    constexpr size_t impossible = size_t{1} << 62;
    for (const size_t charge : {size_t{100}, 2 * threshold})
        for (const bool working : {true, false})
        {
            SCOPED_TRACE(fmt::format("charge={} working={}", charge, working));
            const MemoryTrackerSetter thread(true, working ? query.get() : nullptr);
            auto * held = QueryAllocator::allocate(*query, 64, 8, 10);
            EXPECT_THROW(QueryAllocator::allocate(*query, impossible, 8, charge), DB::Exception);
            EXPECT_EQ(settled(), 10);
            QueryAllocator::release(*query, held, 64, 10);
            EXPECT_EQ(settled(), 0);
        }
}
CATCH

// The bridge reads a DECIMAL column of up to 128 bits in place, and the host
// unpacks a Decimal256 once. A result returns in Arrow's words, once too.
TEST(TiForthNativeDecimalTest, EveryWidthCrossesTheBridgeUnchanged)
try
{
    const auto largest = [](UInt32 precision) {
        return DecimalMaxValue::get(precision);
    };
    const auto check = [&]<typename T>(UInt32 precision, BoundFlashDecimal carrier) {
        SCOPED_TRACE(precision);
        const auto type = std::make_shared<DataTypeDecimal<T>>(precision, 2);
        auto source = type->createColumn();
        const std::vector<Int256> coefficients{0, 1, -1, 255, -256, largest(precision), -largest(precision)};
        for (const auto & coefficient : coefficients)
            source->insert(Field(DecimalField<T>(T(static_cast<typename T::NativeType>(coefficient)), 2)));
        auto page = std::make_unique<TiForthBound::NativePage>();
        page->block = Block{{std::move(source), type, "d"}};
        const auto described = page->describe({"d"});
        const auto & array = described.columns[0];
        const auto & native = typeid_cast<const ColumnDecimal<T> &>(*page->block.getByPosition(0).column).getData();
        EXPECT_EQ(array.values, native.data());
        EXPECT_EQ(array.decimal, carrier);

        const auto rows = coefficients.size();
        const bool wide = carrier == BoundFlashDecimal256;
        // A block can have no row.
        auto none = std::make_unique<TiForthBound::NativePage>();
        none->block = Block{{type->createColumn(), type, "d"}};
        const auto empty = none->describe({"d"});
        EXPECT_EQ(empty.rows, 0U);
        if (wide)
            EXPECT_TRUE(empty.columns[0].coefficients(empty.columns[0].values, 0, 0, nullptr));
        ASSERT_EQ(array.coefficients != nullptr, wide);
        std::vector<Int128> words(rows * 2);
        if (wide)
            EXPECT_TRUE(array.coefficients(array.values, 0, rows, reinterpret_cast<UInt8 *>(words.data())));
        else
            for (size_t row = 0; row < rows; ++row)
                words[row] = static_cast<Int128>(coefficients[row]);
        // The second row of the result is NULL.
        const UInt8 valid = 0b1111101;
        const BoundFlashOutput output{wide ? 14U : 13U, words.data(), nullptr, &valid, 0, 0};
        const auto nullable = makeNullable(type);
        auto result = nullable->createColumn();
        ASSERT_TRUE(TiForthBound::appendDecimals(output, *result, rows));
        ASSERT_EQ(result->size(), rows);
        for (size_t row = 0; row < rows; ++row)
        {
            SCOPED_TRACE(row);
            if (row == 1)
                EXPECT_TRUE(result->isNullAt(row));
            else
                EXPECT_EQ((*result)[row], (*page->block.getByPosition(0).column)[row]);
        }
        // A column has the digits of a result past its declaration, and
        // refuses a result that it does not hold.
        const auto narrower = makeNullable(std::make_shared<DataTypeDecimal<T>>(precision - 1, 2));
        auto longer = narrower->createColumn();
        ASSERT_TRUE(TiForthBound::appendDecimals(output, *longer, rows));
        for (size_t row = 0; row < rows; ++row)
            EXPECT_EQ((*longer)[row], (*result)[row]);
        if constexpr (!std::is_same_v<T, Decimal32>)
        {
            auto refused = makeNullable(std::make_shared<DataTypeDecimal<Decimal32>>(9, 2))->createColumn();
            EXPECT_THROW(TiForthBound::appendDecimals(output, *refused, rows), std::logic_error);
        }
    };
    check.operator()<Decimal32>(9, BoundFlashDecimal32);
    check.operator()<Decimal64>(18, BoundFlashDecimal64);
    check.operator()<Decimal128>(38, BoundFlashDecimal128);
    check.operator()<Decimal256>(65, BoundFlashDecimal256);
}
CATCH

// TiFlash's Int256 has 256 bits and a sign, the bridge's words 256 with it.
TEST(TiForthNativeDecimalTest, ACoefficientPastItsWordsIsReported)
{
    const Int256 half = Int256(1) << 255;
    const auto crosses = [](const Int256 & coefficient) {
        // The first row fits; one that does not fit is seen in any row.
        const Decimal256 values[] = {Decimal256(Int256(-1)), Decimal256(coefficient)};
        std::array<UInt8, 64> words;
        const bool fits = TiForthBound::decimal256Words(values, 0, 2, words.data());
        EXPECT_EQ(TiForthBound::decimal256Words(values, 1, 1, words.data() + 32), fits);
        EXPECT_EQ(TiForthBound::decimal256Coefficient(words.data()), Int256(-1));
        EXPECT_EQ(TiForthBound::decimal256Coefficient(words.data() + 32) == coefficient, fits);
        return fits;
    };
    EXPECT_TRUE(crosses(half - 1));
    EXPECT_TRUE(crosses(-half));
    EXPECT_FALSE(crosses(half));
    EXPECT_FALSE(crosses(-half - 1));
    EXPECT_FALSE(crosses(half - 1 + half));
    EXPECT_FALSE(crosses(-half + 1 - half));
}

} // namespace tests
} // namespace DB
