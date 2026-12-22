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
// clang-format on

#include <DataTypes/DataTypesNumber.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Interpreters/Context.h>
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
#include <optional>
#include <sstream>
#include <tuple>

namespace DB::tests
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
        std::vector<String> records, boundaries;
    };

    Arm runArm(const std::shared_ptr<tipb::DAGRequest> & request, bool enabled, bool receipt, size_t concurrency = 1)
    {
        context.context->setSetting("tiforth_enabled", Field(UInt64(enabled)));
        context.context->setSetting("tiforth_route_receipt", Field(UInt64(receipt)));
        TiForthBound::ReceiptProbe probe;
        probe.clock = tick;
        TiForthBound::installReceiptProbe(&probe);
        SCOPE_EXIT({ TiForthBound::installReceiptProbe(nullptr); });
        Arm arm;
        arm.result = executeStreams(request, concurrency);
        std::lock_guard lock(probe.mutex);
        arm.registrations = probe.registrations.load();
        arm.expression_binds = probe.expression_binds.load();
        arm.expression_compiles = probe.expression_compiles.load();
        arm.records = probe.records;
        arm.boundaries = probe.boundaries;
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

    static std::shared_ptr<tipb::DAGRequest> likeTiDB(std::shared_ptr<tipb::DAGRequest> request)
    {
        auto * executor = request->mutable_root_executor();
        while (!executor->has_tbl_scan())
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
            else
                throw Exception("likeTiDB expects Selection and Projection over a table scan");
        }
        for (auto & column : *executor->mutable_tbl_scan()->mutable_columns())
            if (column.tp() == TiDB::TypeString)
                column.set_collation(-TiDB::ITiDBCollator::UTF8MB4_BIN);
        return request;
    }

    static std::map<String, Poco::JSON::Object::Ptr> byPlan(const std::vector<String> & lines)
    {
        std::map<String, Poco::JSON::Object::Ptr> records;
        for (const auto & line : lines)
        {
            auto record = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
            EXPECT_EQ(record->getValue<String>("host"), "tiflash") << line;
            EXPECT_TRUE(records.emplace(record->getValue<String>("plan_id"), record).second) << line;
        }
        return records;
    }
};

TEST_F(TiForthRouteReceiptTest, SelectionProjectionCastWarningsGoComparison)
{
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });
    context.context->setSetting("tiforth_route_receipt", Field(UInt64{1}));
    struct Case
    {
        String name;
        std::optional<Int64> left;
        std::vector<std::optional<String>> right;
        std::vector<String> selection_warnings;
        std::vector<String> projection_warnings;
        bool mixed = false;
    };
    // Go 455ad14a unistore inputs and expected warning operands, in row order.
    const std::vector<Case> cases{
        {"null_prefix", {}, {"1x"}, {"1x"}, {}},
        {"null_invalid", {}, {"x"}, {"x"}, {}},
        {"null_pair", {}, {"1x", "x"}, {"1x", "x"}, {}},
        {"zero_pair", 0, {"1x", "x"}, {"1x", "x"}, {"1x", "x"}},
        {"null_clean", {}, {"1"}, {}, {}},
        {"mixed", {}, {"1x", "x"}, {}, {}, true},
    };
    for (const auto & input : cases)
    {
        std::vector<Int64> ids;
        for (size_t row = 0; row < input.right.size(); ++row)
            ids.push_back(static_cast<Int64>(row + 1));
        const auto table = "cast_warning_" + input.name;
        MockColumnInfoVec schema{
            {"id", TiDB::TP::TypeLongLong, false},
            {"a", TiDB::TP::TypeLongLong},
            {"s", TiDB::TP::TypeString}};
        ColumnsWithTypeAndName columns{
            toVec<Int64>("id", ids),
            toNullableVec<Int64>("a", std::vector<std::optional<Int64>>(ids.size(), input.left)),
            toNullableVec<String>("s", input.right)};
        if (input.mixed)
        {
            schema.push_back({"v", TiDB::TP::TypeTiDBVectorFloat32});
            columns.push_back(
                createColumn<Nullable<Array>>(
                    std::make_tuple(std::make_shared<DataTypeFloat32>()),
                    std::vector<std::optional<Array>>(ids.size()),
                    "v"));
        }
        context.addMockTable({"test_db", table}, schema, std::move(columns));

        for (const bool project : {false, true})
        {
            if (input.mixed && project)
                continue;
            const auto predicate
                = makeASTFunction("isnull", plusInt(col("a"), makeASTFunction("cast_string_int", col("s"))));
            auto builder = context.scan("test_db", table);
            if (project)
                builder.project({col("id"), predicate});
            else
                builder.filter(predicate);
            const auto request = likeTiDB(builder.build(context));
            if (!project)
            {
                request->clear_output_offsets();
                request->add_output_offsets(0);
            }
            if (input.mixed)
            {
                auto * selection = request->mutable_root_executor()->mutable_selection();
                // Hide the row-only vector comparison under an integer IS
                // NULL, which is vectorizable by itself.
                const auto projection = context.scan("test_db", table).project({col("v")}).build(context);
                const auto vector = projection->root_executor().projection().exprs(0);
                auto condition = selection->conditions(0);
                auto * comparison = condition.mutable_children(0);
                comparison->set_sig(tipb::ScalarFuncSig::EQVectorFloat32);
                comparison->clear_children();
                *comparison->add_children() = vector;
                *comparison->add_children() = vector;
                *selection->add_conditions() = std::move(condition);
            }
            request->set_flags(request->flags() | TiDBSQLFlags::IN_SELECT_STMT);
            for (const bool enabled : {false, true})
            {
                const auto name = fmt::format("{}_{}_{}", input.name, project ? "proj" : "sel", enabled ? "on" : "off");
                SCOPED_TRACE(name);
                context.context->setSetting("tiforth_enabled", Field(UInt64(enabled)));
                DAGContext dag(*request, name, 1);
                TiForthBound::ReceiptProbe probe;
                TiForthBound::installReceiptProbe(&probe);
                SCOPE_EXIT({ TiForthBound::installReceiptProbe(nullptr); });
                const auto result = executeStreams(&dag);
                const auto routes = byPlan(probe.records);
                const auto & id = request->root_executor().executor_id();
                ASSERT_TRUE(routes.contains(id));
                EXPECT_EQ(routes.at(id)->getValue<String>("engine"), enabled ? "tiforth" : "native");
                const auto rows = result.empty() ? 0 : result[0].column->size();
                ASSERT_EQ(rows, project || !input.left ? ids.size() : 0);
                Poco::JSON::Array observed_rows;
                for (size_t row = 0; row < rows; ++row)
                {
                    Poco::JSON::Array::Ptr item = new Poco::JSON::Array;
                    const auto row_id = (*result[0].column)[row].safeGet<Int64>();
                    EXPECT_EQ(row_id, ids[row]);
                    item->add(row_id);
                    if (project)
                    {
                        ASSERT_EQ(result.size(), 2);
                        const auto predicate_value = result[1].column->get64(row);
                        EXPECT_EQ(predicate_value, input.left ? 0 : 1);
                        item->add(predicate_value);
                    }
                    observed_rows.add(item);
                }
                std::ostringstream row_record;
                observed_rows.stringify(row_record);
                RecordProperty(name + "_rows", row_record.str());
                std::vector<tipb::Error> warnings;
                dag.consumeWarnings(warnings);
                if (enabled)
                {
                    const auto & expected = project ? input.projection_warnings : input.selection_warnings;
                    ASSERT_EQ(warnings.size(), expected.size());
                    for (size_t row = 0; row < warnings.size(); ++row)
                    {
                        EXPECT_EQ(warnings[row].code(), 1292);
                        EXPECT_EQ(
                            TiForthBound::mysqlMessage(warnings[row]),
                            fmt::format("Truncated incorrect INTEGER value: '{}'", expected[row]));
                    }
                }
                Poco::JSON::Array observed;
                for (const auto & warning : warnings)
                {
                    Poco::JSON::Array::Ptr item = new Poco::JSON::Array;
                    item->add(warning.code());
                    item->add(TiForthBound::mysqlMessage(warning));
                    observed.add(item);
                }
                std::ostringstream record;
                observed.stringify(record);
                RecordProperty(name + "_warnings", record.str());
            }
        }
    }
}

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
// feeding a TiForth Projection hands a Block back to the host between them:
// both sides of that crossing are round trips, not boundary.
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
    const auto where
        = likeTiDB(context.scan("test_db", "boundary")
                                .filter(gt(col("a"), lit(Field(static_cast<Int64>(2)))))
                                .build(context));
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
    // so the bridge converts nothing. s is staged as 1 + 2 + 3 + 4 payload
    // bytes and one Int32 offset per row plus one per block.
    const auto blocks = value("boundary_in_blocks");
    ASSERT_GE(blocks, 1U);
    EXPECT_EQ(value("boundary_in_rows"), 4U);
    EXPECT_EQ(value("boundary_in_borrowed_bytes"), 4U * 8);
    EXPECT_EQ(value("boundary_in_converted_bytes"), 10U + 4 * (4 + blocks));
    EXPECT_EQ(value("repeat_decimal_bytes"), 0U);
    EXPECT_EQ(value("repeat_decimal_ns"), 0U);
    // Output: rows 3 and 4 written to Nullable(Int64): 2 * 8 + 2 null bytes,
    // and Nullable(String): "zzz\0wwww\0", 2 * 8 offset bytes, 2 null bytes.
    EXPECT_EQ(value("boundary_out_rows"), 2U);
    EXPECT_EQ(value("boundary_out_bytes"), 18U + 27U);
    for (const auto * key : {"boundary_in_ns", "boundary_in_bridge_ns", "boundary_out_ns", "boundary_out_bridge_ns"})
        EXPECT_GT(value(key), 0U) << key;
    const auto in = value("boundary_in_ns"), out = value("boundary_out_ns");
    EXPECT_GE(in, value("boundary_in_bridge_ns"));
    EXPECT_GE(out, value("boundary_out_bridge_ns"));
    EXPECT_GT(value("tiforth_exec_ns"), 0U);
    EXPECT_EQ(value("tiforth_exec_ns"), value("total_ns") - in - out);
    // Gathering the two surviving rows before output is TiForth's execution,
    // as the native Filter's own gathering is: reported apart, inside
    // tiforth_exec_ns and outside the output boundary.
    EXPECT_GT(value("materialize_ns"), 0U);
    EXPECT_LE(value("materialize_ns"), value("tiforth_exec_ns"));
    EXPECT_GT(value("boundary_peak_overlap_bytes"), 0U);
    EXPECT_LE(value("boundary_peak_overlap_bytes"), value("boundary_in_converted_bytes") + value("boundary_out_bytes"));
    EXPECT_FALSE(filter->has("round_trip_in_ns") || filter->has("round_trip_out_ns"));

    const auto chain = likeTiDB(context.scan("test_db", "boundary")
                                             .filter(gt(col("a"), lit(Field(static_cast<Int64>(2)))))
                                             .project({plusInt(col("a"), lit(Field(static_cast<Int64>(1))))})
                                             .build(context));
    const auto & projection = chain->root_executor();
    const auto & selection = projection.projection().child();
    const auto chained = byPlan(runArm(chain, true, true).boundaries);
    ASSERT_EQ(chained.count(selection.executor_id()), 1U);
    ASSERT_EQ(chained.count(projection.executor_id()), 1U);
    const auto & below = chained.at(selection.executor_id());
    const auto & above = chained.at(projection.executor_id());
    EXPECT_TRUE(below->has("boundary_in_ns") && below->has("round_trip_out_ns") && !below->has("boundary_out_ns"));
    EXPECT_TRUE(above->has("round_trip_in_ns") && above->has("boundary_out_ns") && !above->has("boundary_in_ns"));
    EXPECT_EQ(below->getValue<Poco::UInt64>("round_trip_out_rows"), 2U);
    EXPECT_EQ(above->getValue<Poco::UInt64>("round_trip_in_rows"), 2U);
    EXPECT_EQ(above->getValue<Poco::UInt64>("boundary_out_rows"), 2U);
    // The round trips stay in TiForth's execution time.
    EXPECT_EQ(
        below->getValue<Poco::UInt64>("tiforth_exec_ns"),
        below->getValue<Poco::UInt64>("total_ns") - below->getValue<Poco::UInt64>("boundary_in_ns"));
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

// A proto2 decoder exposes an unrecognized tp as the default Null. Preserve
// that native result, while keeping the original number in the route.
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

    for (const bool aggregate : {false, true})
    {
        SCOPED_TRACE(aggregate);
        const auto request = aggregate
            ? context.scan("test_db", "receipt").aggregation({Count(col("a"))}, {}).build(context)
            : context.scan("test_db", "receipt").project({col("a")}).build(context);
        auto * root = request->mutable_root_executor();
        auto * arg = aggregate ? root->mutable_aggregation()->mutable_agg_func(0)->mutable_children(0)
                               : root->mutable_projection()->mutable_exprs(0);
        ASSERT_EQ(arg->tp(), tipb::ColumnRef);
        arg->clear_tp();
        arg->clear_val();
        arg->mutable_unknown_fields()->AddVarint(tipb::Expr::kTpFieldNumber, static_cast<UInt64>(-7));
        auto decoded = std::make_shared<tipb::DAGRequest>();
        ASSERT_TRUE(decoded->ParseFromString(request->SerializeAsString()));

        const auto off = runArm(decoded, false, true);
        const auto on = runArm(decoded, true, true);
        ASSERT_COLUMNS_EQ_UR(off.result, on.result);
        ASSERT_EQ(on.result.size(), 1U);
        const auto & column = *on.result.front().column;
        if (aggregate)
        {
            ASSERT_EQ(column.size(), 1U);
            EXPECT_EQ(column[0].safeGet<UInt64>(), 0U);
        }
        else
        {
            ASSERT_EQ(column.size(), 4U);
            for (size_t row = 0; row < column.size(); ++row)
                EXPECT_TRUE(column[row].isNull());
        }

        // A native aggregation opens multiple stages with the same plan ID.
        const auto check = [&](const Arm & arm, bool enabled) {
            size_t routes = 0;
            size_t declines = 0;
            for (const auto & line : arm.records)
            {
                const auto record = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
                if (record->getValue<String>("plan_id") != root->executor_id())
                    continue;
                SCOPED_TRACE(line);
                // COUNT also reports the binding decision before opening its stages.
                if (record->has("engine"))
                {
                    ++routes;
                    EXPECT_EQ(record->getValue<String>("engine"), "native");
                }
                else
                    ++declines;
                EXPECT_EQ(record->getValue<String>("switch"), enabled ? "on" : "off");
                EXPECT_EQ(record->getValue<String>("reason"), enabled ? "F38" : "switch_off");
                if (enabled)
                    EXPECT_EQ(record->getValue<String>("cause"), "unknown_expr_type:-7");
                else
                    EXPECT_FALSE(record->has("cause"));
            }
            EXPECT_GT(routes, 0U);
            EXPECT_EQ(declines, aggregate && enabled ? 1U : 0U);
        };
        check(off, false);
        check(on, true);
    }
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
} // namespace DB::tests
