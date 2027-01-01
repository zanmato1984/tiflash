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

#include <AggregateFunctions/AggregateFunctionUniq.h>
#include <Common/FailPoint.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMyDuration.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Flash/Coprocessor/AggregationInterpreterHelper.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/executeQuery.h>
#include <IO/Buffer/ReadBufferFromString.h>
#include <Interpreters/Context.h>
#include <TestUtils/ColumnGenerator.h>
#include <TestUtils/ExecutorTestUtils.h>
#include <TestUtils/mockExecutor.h>
#include <TiDB/Decode/TypeMapping.h>

#include <algorithm>
#include <cstdlib>
#include <ext/scope_guard.h>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <vector>

#include "../../../../tiforth/native/tiflash-bound/BoundPlan.h"

namespace DB::FailPoints
{
extern const char exception_during_spill[];
extern const char random_marked_for_auto_spill[];
extern const char random_restore_from_disk_failpoint[];
} // namespace DB::FailPoints

namespace DB::tests
{
// Every aggregate a TiDB plan can hand to TiFlash runs on TiForth when its
// switch is on, and returns what TiFlash's own aggregate returns or, where that
// differs from TiDB, what TiDB returns.
class TiForthAggregationTest : public ExecutorTest
{
public:
    using Request = std::shared_ptr<tipb::DAGRequest>;
    using Lanes = std::vector<size_t>;

    static constexpr Int64 second = 1'000'000'000;

    void initializeContext() override
    {
        ExecutorTest::initializeContext();

        const MockColumnInfoVec schema{
            {"n", TiDB::TP::TypeLongLong},
            {"g", TiDB::TP::TypeLong},
            {"f", TiDB::TP::TypeFloat},
            {"d", TiDB::TP::TypeDouble},
            {"dec", TiDB::TP::TypeNewDecimal},
            {"day", TiDB::TP::TypeDate},
            {"dt", TiDB::TP::TypeDatetime},
            {"dur", TiDB::TP::TypeTime},
            {"s", TiDB::TP::TypeString},
            {"vec", TiDB::TP::TypeTiDBVectorFloat32},
            {"js", TiDB::TP::TypeJSON}};
        const auto day = [](UInt8 value) {
            return MyDate(2024, 2, value).toPackedUInt();
        };
        const auto millis = [](UInt32 value) {
            return MyDateTime(2024, 2, 29, 23, 59, 59, value * 1000).toPackedUInt();
        };
        const auto time = [](Int64 value) {
            return Field(value * (second / 1000));
        };
        const auto vector = [](std::initializer_list<Float64> values) {
            Array array;
            for (const auto value : values)
                array.push_back(Field(value));
            return Field(array);
        };
        const Field null;
        const auto time_type = makeNullable(std::make_shared<DataTypeMyDuration>(3));
        const auto vector_type = makeNullable(std::make_shared<DataTypeArray>(std::make_shared<DataTypeFloat32>()));
        const auto json_type = makeNullable(std::make_shared<DataTypeString>());
        // Twelve rows, three per lane on four lanes. Every group of g has rows
        // in more than one lane, group 3 has only NULLs but for n, and the
        // binary fractions add up to the same sum in any order.
        context.addMockTable(
            {"test_db", "t"},
            schema,
            {toNullableVec<Int64>("n", {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}),
             toNullableVec<Int32>("g", {1, 2, {}, 1, 2, 3, 1, 2, 3, 1, 2, {}}),
             toNullableVec<Float32>("f", {0.5f, -1.25f, 3.0f, 0.5f, {}, {}, 7.75f, -1.25f, {}, 0.25f, 2.0f, 3.0f}),
             toNullableVec<Float64>("d", {0.5, 1e6, {}, -0.5, 1e6, {}, 0.125, {}, {}, 0.5, -3.0, 8.0}),
             createColumn<Nullable<Decimal64>>(
                 std::make_tuple(10, 2),
                 {"1.50", "-2.25", {}, "1.50", "99999999.99", {}, "-99999999.99", "-2.25", {}, "0.00", "1.50", "0.01"},
                 "dec"),
             toNullableVec<MyDate>(
                 "day",
                 {day(1), day(2), {}, day(1), day(2), {}, day(29), day(2), {}, day(29), day(3), day(1)}),
             createColumn<Nullable<MyDateTime>>(
                 std::make_tuple(3),
                 {millis(1), millis(2), {}, millis(1), millis(2), {}, millis(999), millis(0), {}, millis(1), {}, {}},
                 "dt"),
             fields(
                 "dur",
                 time_type,
                 {time(1),
                  time(-1),
                  null,
                  time(1),
                  time(3020399000),
                  null,
                  time(-3020399000),
                  time(-1),
                  null,
                  time(0),
                  time(1000),
                  time(1)}),
             toNullableVec<String>("s", {"a", "B", {}, "b", "B", {}, "", "a", {}, "c", "ab", "A"}),
             fields(
                 "vec",
                 vector_type,
                 {vector({1, 2}),
                  vector({}),
                  null,
                  vector({1, 2}),
                  vector({1}),
                  null,
                  vector({-1, 5, 6}),
                  vector({}),
                  null,
                  vector({1, 2.5}),
                  vector({1}),
                  vector({0})}),
             fields(
                 "js",
                 json_type,
                 {json(Int64(1)),
                  json(Int64(256)),
                  null,
                  json(1.0),
                  json(Int64(1)),
                  null,
                  json(String("a")),
                  json(256.0),
                  null,
                  json(String("b")),
                  json(Int64(2)),
                  json(String("a"))})});
        context.addMockTable(
            {"test_db", "none"},
            schema,
            {toNullableVec<Int64>("n", {}),
             toNullableVec<Int32>("g", {}),
             toNullableVec<Float32>("f", {}),
             toNullableVec<Float64>("d", {}),
             createColumn<Nullable<Decimal64>>(
                 std::make_tuple(10, 2),
                 InferredDataVector<Nullable<Decimal64>>{},
                 "dec"),
             toNullableVec<MyDate>("day", {}),
             createColumn<Nullable<MyDateTime>>(std::make_tuple(3), InferredDataVector<Nullable<MyDateTime>>{}, "dt"),
             fields("dur", time_type, {}),
             toNullableVec<String>("s", {}),
             fields("vec", vector_type, {}),
             fields("js", json_type, {})});
    }

    static ColumnWithTypeAndName fields(const String & name, const DataTypePtr & type, const std::vector<Field> & rows)
    {
        auto column = type->createColumn();
        for (const auto & row : rows)
            column->insert(row);
        return {std::move(column), type, name};
    }

    // TiDB's binary JSON: a type code, then the value in little-endian order.
    static String json(Int64 value) { return "\x09" + words(value); }
    static String json(double value) { return "\x0b" + words(value); }
    static String json(const String & value) { return "\x0c" + String(1, static_cast<char>(value.size())) + value; }

    template <typename T>
    static String words(T value)
    { return String(reinterpret_cast<const char *>(&value), sizeof(value)); }

    DAGRequestBuilder scan(const String & table = "t") { return context.scan("test_db", table); }

    // The aggregations of a request, the top one first.
    static std::vector<tipb::Executor *> aggregations(const Request & request)
    {
        std::vector<tipb::Executor *> found;
        for (auto * node = request->mutable_root_executor(); node->has_aggregation();
             node = node->mutable_aggregation()->mutable_child())
            found.push_back(node);
        return found;
    }

    static tipb::Expr & call(const Request & request, int index = 0)
    { return *request->mutable_root_executor()->mutable_aggregation()->mutable_agg_func(index); }

    // Declare what the mock columns leave out, the way TiDB declares it: the
    // DECIMAL(10,2), DATETIME(3) and TIME(3) columns, and SUM's DOUBLE result.
    static Request declare(Request request)
    {
        const auto scale = [](Int32 tp) {
            return tp == TiDB::TypeNewDecimal ? 2 : 3;
        };
        const auto scaled = [](Int32 tp) {
            return tp == TiDB::TypeNewDecimal || tp == TiDB::TypeDatetime || tp == TiDB::TypeTime;
        };
        const auto expression = [&](tipb::Expr & expr) {
            auto * type = expr.mutable_field_type();
            if (!scaled(type->tp()))
                return;
            type->set_decimal(scale(type->tp()));
            if (type->tp() == TiDB::TypeNewDecimal)
                type->set_flen(10);
        };
        tipb::Executor * source = request->mutable_root_executor();
        for (auto * node : aggregations(request))
        {
            auto * aggregation = node->mutable_aggregation();
            for (auto & function : *aggregation->mutable_agg_func())
            {
                expression(function);
                for (auto & argument : *function.mutable_children())
                    expression(argument);
                for (auto & item : *function.mutable_order_by())
                    expression(*item.mutable_expr());
                if (function.tp() == tipb::Sum
                    && (function.children(0).field_type().tp() == TiDB::TypeDouble
                        || function.children(0).field_type().tp() == TiDB::TypeFloat))
                    resultType(function, TiDB::TypeDouble);
            }
            for (auto & key : *aggregation->mutable_group_by())
                expression(key);
            source = aggregation->mutable_child();
        }
        while (source->has_selection())
            source = source->mutable_selection()->mutable_child();
        if (source->has_tbl_scan())
        {
            for (auto & column : *source->mutable_tbl_scan()->mutable_columns())
            {
                if (!scaled(column.tp()))
                    continue;
                column.set_decimal(scale(column.tp()));
                if (column.tp() == TiDB::TypeNewDecimal)
                    column.set_columnlen(10);
            }
        }
        return request;
    }

    static void resultType(tipb::Expr & expr, Int32 tp, UInt32 flag = 0)
    {
        auto * type = expr.mutable_field_type();
        type->set_tp(tp);
        type->set_flag(flag);
        type->set_flen(-1);
        type->set_decimal(-1);
    }

    static Request phase(Request request, tipb::AggFunctionMode mode)
    {
        for (auto & function : *aggregations(request).back()->mutable_aggregation()->mutable_agg_func())
            function.set_aggfuncmode(mode);
        return request;
    }

    static Request partial(Request request) { return phase(std::move(request), tipb::AggFunctionMode::Partial1Mode); }

    // The mock compiler knows no DISTINCT and no GROUP_CONCAT. Both are made
    // from a call of APPROX_COUNT_DISTINCT, which takes any arguments.
    static ASTPtr arguments(const std::vector<String> & columns)
    {
        const auto list = std::make_shared<ASTExpressionList>();
        const auto function = std::make_shared<ASTFunction>();
        for (const auto & column : columns)
            list->children.push_back(col(column));
        function->name = "uniqRawRes";
        function->arguments = list;
        function->children.push_back(list);
        return function;
    }

    static void countDistinct(tipb::Expr & expr)
    {
        expr.set_tp(tipb::Count);
        expr.set_has_distinct(true);
        resultType(expr, TiDB::TypeLongLong, TiDB::ColumnFlagNotNull);
    }

    struct Concat
    {
        String separator = ",";
        // The last arguments that are ORDER BY items, true for DESC.
        std::vector<bool> order;
        bool distinct = false;
        UInt64 max_len = 1024;
    };

    static void groupConcat(tipb::Expr & expr, const Concat & concat_)
    {
        const int values = expr.children_size() - static_cast<int>(concat_.order.size());
        for (size_t i = 0; i < concat_.order.size(); ++i)
        {
            auto * item = expr.add_order_by();
            *item->mutable_expr() = expr.children(values + static_cast<int>(i));
            item->set_desc(concat_.order[i]);
        }
        expr.mutable_children()->DeleteSubrange(values, static_cast<int>(concat_.order.size()));
        auto * separator = expr.add_children();
        separator->set_tp(tipb::String);
        separator->set_val(concat_.separator);
        separator->mutable_field_type()->set_tp(TiDB::TypeString);
        separator->mutable_field_type()->set_flag(TiDB::ColumnFlagNotNull);
        expr.set_tp(tipb::GroupConcat);
        expr.set_has_distinct(concat_.distinct);
        WriteBufferFromOwnString max_len;
        encodeDAGUInt64(concat_.max_len, max_len);
        expr.set_val(max_len.releaseStr());
        const auto collation = expr.children(0).field_type().collate();
        resultType(expr, TiDB::TypeString);
        expr.mutable_field_type()->set_collate(collation);
    }

    void set(const String & name, UInt64 value) { context.context->setSetting(name, Field(value)); }

    // The groups may take `threshold` bytes of memory, or any number at 0.
    void spillAbove(UInt64 threshold) { set("max_bytes_before_external_group_by", threshold); }

    // The query may use `bytes`, and TiFlash spills when it uses 70% of them.
    void limitMemory(UInt64 bytes)
    {
        set("max_memory_usage", bytes);
        context.context->setSetting("auto_memory_revoke_trigger_threshold", Field(bytes ? 0.7 : 0.0));
    }

    struct Outcome
    {
        ColumnsWithTypeAndName result;
        std::vector<Int32> warnings;
    };

    // One run on the pipeline model. Every aggregation runs where the switch
    // says. A memory limit holds for a query that is not internal.
    Outcome run(const Request & request, bool on, size_t lanes, bool internal = true)
    {
        enablePipeline(true);
        set("tiforth_enabled", on);
        set("tiforth_route_receipt", 1);
        context.context->getClientInfo().current_query_id = fmt::format("TiForthAggregationTest.route:{}", ++statement);
        DAGContext dag(*request, "tiforth_aggregation", lanes);
        TiFlashTestEnv::setUpTestContext(*context.context, &dag, context.mockStorage(), TestType::EXECUTOR_TEST);
        Blocks blocks;
        auto executor = queryExecute(*context.context, internal);
        executor->execute([&blocks](const Block & block) { blocks.push_back(block); }).verify();
        for (const auto * node : aggregations(request))
        {
            const auto route = TiForthBound::routeDecision(*context.context, node->executor_id());
            EXPECT_TRUE(route.has_value()) << node->executor_id();
            if (!route)
                continue;
            EXPECT_EQ(route->enabled, on) << node->executor_id();
            EXPECT_EQ(route->native_reason, String{}) << node->executor_id();
            EXPECT_EQ(route->cause, String{}) << node->executor_id();
        }
        executor.reset();
        Outcome outcome;
        if (!blocks.empty())
            outcome.result = vstackBlocks(std::move(blocks)).getColumnsWithTypeAndName();
        std::vector<tipb::Error> warnings;
        dag.consumeWarnings(warnings);
        for (const auto & warning : warnings)
            outcome.warnings.push_back(warning.code());
        return outcome;
    }

    // The stream executor's result. It never routes to TiForth.
    ColumnsWithTypeAndName native(const Request & request)
    {
        set("tiforth_enabled", 0);
        enablePipeline(false);
        SCOPE_EXIT({ enablePipeline(true); });
        return executeStreams(request, 1);
    }

    static bool tiforthAllowed(const Context & ctx)
    { return !std::getenv("TIFLASH_TEST_TIFORTH") || ctx.getSettingsRef().tiforth_enabled; }

    // TiForth's result, and the native pipeline's, is `expected` on every
    // number of lanes, and also when TiForth's go into temporary files.
    void check(const String & shape, const Request & request, const ColumnsWithTypeAndName & expected, bool both = true)
    {
        for (const bool on : {false, true})
        {
            if (on ? !tiforth : !both)
                continue;
            for (const size_t lanes : {1, 4})
            {
                SCOPED_TRACE(fmt::format("{} switch {} lanes {}", shape, on, lanes));
                ASSERT_COLUMNS_EQ_UR(expected, run(request, on, lanes).result);
                if (!on)
                    continue;
                SCOPED_TRACE("spilled");
                spillAbove(1);
                SCOPE_EXIT({ spillAbove(0); });
                ASSERT_COLUMNS_EQ_UR(expected, run(request, on, lanes).result);
            }
        }
    }

    void check(const String & shape, const Request & request) { check(shape, request, native(request)); }

    // The same calls with the group column and without, over rows and over
    // none, in a complete and in a partial aggregate.
    void checkCalls(const MockAstVec & calls, const std::function<void(tipb::Expr &)> & change = {})
    {
        for (const String table : {"t", "none"})
        {
            for (const bool grouped : {true, false})
            {
                for (const bool first_phase : {false, true})
                {
                    auto request
                        = scan(table).aggregation(calls, grouped ? MockAstVec{col("g")} : MockAstVec{}).build(context);
                    if (change)
                    {
                        for (int i = 0; i < request->root_executor().aggregation().agg_func_size(); ++i)
                            change(call(request, i));
                    }
                    declare(request);
                    // The mock declares the final phase, which reads subtotals.
                    phase(
                        request,
                        first_phase ? tipb::AggFunctionMode::Partial1Mode : tipb::AggFunctionMode::CompleteMode);
                    check(fmt::format("{} grouped {} partial {}", table, grouped, first_phase), request);
                }
            }
        }
    }

    // What TiForth fails with when no temporary file can be written, if anything.
    String failureToSpill(const Request & request, size_t lanes, bool internal = true)
    {
        FailPointHelper::enableFailPoint(FailPoints::exception_during_spill);
        SCOPE_EXIT({ FailPointHelper::disableFailPoint(FailPoints::exception_during_spill); });
        try
        {
            run(request, true, lanes, internal);
        }
        catch (const Exception & e)
        {
            return e.message();
        }
        return {};
    }

    // A partial aggregate between two window functions, whose lanes share no group.
    Request fineGrained(size_t lanes)
    {
        const MockColumnInfoVec schema{{"k", TiDB::TP::TypeLongLong, false}, {"v", TiDB::TP::TypeDouble, true}};
        context.addExchangeReceiver(
            "fine_grained",
            schema,
            {toVec<Int64>("k", {7, 9, 8, 7, 9, 11, 11, 8}), toNullableVec<Float64>("v", {9, {}, {}, 3, 2, {}, 8, {}})},
            lanes,
            {schema.front()});
        return partial(declare(context.receive("fine_grained", lanes)
                                   .aggregation({Count(col("v")), Sum(col("v"))}, {col("k")}, lanes)
                                   .build(context)));
    }

    // With TiForth on, `request` fails with an error that holds `text`.
    void checkRefused(const Request & request, const String & text, size_t lanes = 1)
    {
        if (!tiforth)
            return;
        SCOPED_TRACE(text);
        try
        {
            run(request, true, lanes);
            ADD_FAILURE() << "the statement did not fail";
        }
        catch (const Exception & e)
        {
            EXPECT_NE(e.message().find(text), String::npos) << e.message();
        }
    }

    void SetUp() override
    {
        ExecutorTest::SetUp();
        tiforth = tiforthAllowed(*context.context);
    }

    void TearDown() override
    {
        context.setCollation(TiDB::ITiDBCollator::UTF8MB4_BIN);
        ExecutorTest::TearDown();
    }

    bool tiforth = true;
    size_t statement = 0;
};

TEST_F(TiForthAggregationTest, SumOfReals)
try
{
    checkCalls({Sum(col("d")), Sum(col("f"))});
    // The final phase adds up DOUBLE sums.
    for (const auto & keys : {MockAstVec{col("g")}, MockAstVec{}})
    {
        const auto request
            = scan()
                  .aggregation({Sum(col("d")), Sum(col("f"))}, keys)
                  .aggregation(
                      {Sum(col(Sum(col("d"))->getColumnName())), Sum(col(Sum(col("f"))->getColumnName()))},
                      keys)
                  .build(context);
        check("two phases", partial(declare(request)));
    }
}
CATCH

// Go caps the declaration of a DECIMAL SUM at 65 digits, not its value: these
// rows add up to 66 (Go 455ad14a returns them all).
TEST_F(TiForthAggregationTest, SumBeyondTheDeclaredPrecision)
try
{
    const std::vector<String> rows(20, String(62, '9') + ".99");
    context.addMockTable(
        {"test_db", "wide"},
        {{"k", TiDB::TP::TypeLongLong}, {"w", TiDB::TP::TypeNewDecimal}},
        {toVec<Int64>("k", std::vector<Int64>(rows.size(), 1)),
         createColumn<Decimal256>(std::make_tuple(64, 2), rows, "w")});
    const auto sum = Sum(col("w"));
    const auto declared = [](auto & type, UInt32 precision) {
        type.set_flen(precision);
        type.set_decimal(2);
    };
    for (const auto & keys : {MockAstVec{}, MockAstVec{col("k")}})
    {
        for (const bool two_phases : {false, true})
        {
            auto builder = scan("wide").aggregation({sum}, keys);
            if (two_phases)
                builder.aggregation({Sum(col(sum->getColumnName()))}, keys);
            const auto request = builder.build(context);
            const auto nodes = aggregations(request);
            for (auto * node : nodes)
            {
                auto & function = *node->mutable_aggregation()->mutable_agg_func(0);
                function.mutable_field_type()->set_tp(TiDB::TypeNewDecimal);
                declared(*function.mutable_field_type(), 65);
                declared(*function.mutable_children(0)->mutable_field_type(), node == nodes.back() ? 64 : 65);
            }
            auto & column = *nodes.back()->mutable_aggregation()->mutable_child()->mutable_tbl_scan()->mutable_columns(1);
            column.set_columnlen(64);
            column.set_decimal(2);
            phase(request, two_phases ? tipb::AggFunctionMode::Partial1Mode : tipb::AggFunctionMode::CompleteMode);
            const auto expected = native(request);
            const auto value = (*expected.at(0).column)[0].safeGet<DecimalField<Decimal256>>();
            // Decimal256::toString() refuses more than 65 digits.
            EXPECT_EQ(value.getScale(), 2);
            EXPECT_TRUE(value.getValue().value == Int256("1" + String(63, '9') + "80"));
            check(fmt::format("grouped {} two phases {}", !keys.empty(), two_phases), request, expected);
        }
    }
}
CATCH

TEST_F(TiForthAggregationTest, KeysOfEveryType)
try
{
    const std::vector<String> columns{"f", "d", "dec", "day", "dt", "dur", "s", "vec"};
    for (const auto & key : columns)
        check(key, declare(scan().aggregation({Count(col("n"))}, {col(key)}).build(context)));
    check(
        "several",
        declare(scan().aggregation({Count(col("n"))}, {col("dec"), col("dur"), col("vec"), col("g")}).build(context)));
    check("no call", declare(scan().aggregation(MockAstVec{}, {col("dec"), col("vec")}).build(context)));
}
CATCH

// Strings that a collation takes for one come back as a string that the group
// has, byte for byte: with the spaces at its end and in its case.
TEST_F(TiForthAggregationTest, AGroupReturnsAStringThatItHas)
try
{
    using Text = std::optional<String>;
    const std::vector<Text> texts{"a ", "a", "A", "", "  ", {}, "b", "B ", "b  ", "ab", "Ab", " a", {}, "a", " ", "B"};
    std::vector<std::optional<Int64>> numbers;
    InferredDataVector<Nullable<String>> strings;
    for (size_t row = 0; row < texts.size(); ++row)
    {
        // Two rows of a string are in one group, and two in different ones.
        numbers.push_back(row % 5 == 4 ? std::optional<Int64>{} : Int64(row / 8));
        strings.push_back(texts[row]);
    }
    context.addMockTable(
        {"test_db", "texts"},
        {{"n", TiDB::TP::TypeLongLong}, {"k", TiDB::TP::TypeLongLong}, {"s", TiDB::TP::TypeString}},
        {toVec<Int64>("n", std::vector<Int64>(texts.size(), 1)),
         toNullableVec<Int64>("k", numbers),
         toNullableVec<String>("s", strings)});
    for (const int collation : {TiDB::ITiDBCollator::UTF8MB4_BIN, TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI})
    {
        context.setCollation(collation);
        // What is the same for all strings of a group.
        const auto compared = [&](const Text & text) {
            auto same = text;
            if (same)
            {
                same->erase(same->find_last_not_of(' ') + 1);
                if (collation != TiDB::ITiDBCollator::UTF8MB4_BIN)
                    std::transform(same->begin(), same->end(), same->begin(), ::tolower);
            }
            return same;
        };
        for (const bool numbered : {false, true})
        {
            using Key = std::pair<Text, std::optional<Int64>>;
            const auto keys = numbered ? MockAstVec{col("s"), col("k")} : MockAstVec{col("s")};
            std::map<Key, std::vector<Text>> groups;
            for (size_t row = 0; row < texts.size(); ++row)
                groups[{compared(texts[row]), numbered ? numbers[row] : std::nullopt}].push_back(texts[row]);
            const auto count = Count(col("n"));
            auto one = scan("texts").aggregation({count}, keys);
            auto two = scan("texts").aggregation({count}, keys).aggregation({Sum(col(count->getColumnName()))}, keys);
            const Request phases[]{one.build(context), partial(two.build(context))};
            for (const bool on : {false, true})
                for (const size_t phase : {0, 1})
                    for (const size_t lanes : {1, 4})
                        for (const bool spilled : {false, true})
                        {
                            if (on ? !tiforth : spilled)
                                continue;
                            SCOPED_TRACE(fmt::format(
                                "collation {} numbered {} switch {} phase {} lanes {} spilled {}",
                                collation,
                                numbered,
                                on,
                                phase,
                                lanes,
                                spilled));
                            spillAbove(spilled);
                            SCOPE_EXIT({ spillAbove(0); });
                            const auto result = run(phases[phase], on, lanes).result;
                            ASSERT_EQ(result.size(), keys.size() + 1);
                            std::set<Key> seen;
                            for (size_t row = 0; row < result.front().column->size(); ++row)
                            {
                                const auto cell = (*result[1].column)[row];
                                const auto text = cell.isNull() ? Text{} : Text{cell.get<String>()};
                                std::optional<Int64> number;
                                if (numbered && !(*result[2].column)[row].isNull())
                                    number = (*result[2].column)[row].get<Int64>();
                                const auto group = groups.find({compared(text), number});
                                ASSERT_NE(group, groups.end());
                                EXPECT_TRUE(seen.insert(group->first).second) << "a group twice";
                                const auto & members = group->second;
                                EXPECT_NE(std::find(members.begin(), members.end(), text), members.end())
                                    << "no row of the group has '" << text.value_or("NULL") << "'";
                                // One lane reads the rows in their order.
                                if (lanes == 1)
                                    EXPECT_EQ(members.front(), text);
                            }
                            EXPECT_EQ(seen.size(), groups.size());
                        }
        }
    }
}
CATCH

// The scan has moved a TIMESTAMP to the session's time zone, and TiDB groups by
// that civil time: two instants of the hour that daylight saving repeats are
// one group (Go 455ad14a, 2026-11-01 08:30 and 09:30 UTC in Los Angeles).
TEST_F(TiForthAggregationTest, TimestampKeys)
try
{
    auto request = declare(scan().aggregation({Count(col("n"))}, {col("dt")}).build(context));
    request->set_time_zone_name("America/Los_Angeles");
    auto & aggregation = *request->mutable_root_executor()->mutable_aggregation();
    aggregation.mutable_group_by(0)->mutable_field_type()->set_tp(TiDB::TypeTimestamp);
    for (auto & column : *aggregation.mutable_child()->mutable_tbl_scan()->mutable_columns())
    {
        if (column.tp() == TiDB::TypeDatetime)
            column.set_tp(TiDB::TypeTimestamp);
    }
    check("TIMESTAMP", request);
}
CATCH

// TiDB compares JSON numbers by value, whatever their encoding, and orders a
// string above every number. TiFlash's own aggregate compares the encodings.
TEST_F(TiForthAggregationTest, JsonByValue)
try
{
    // 1 and 1.0, 256 and 256.0, "a" twice, "b", 2 and NULL.
    const auto grouped = scan().aggregation({Count(col("n"))}, {col("js")}).build(context);
    if (tiforth)
    {
        for (const size_t lanes : {1, 4})
        {
            SCOPED_TRACE(lanes);
            const auto result = run(grouped, true, lanes).result;
            ASSERT_EQ(result.size(), 2U);
            ASSERT_COLUMNS_EQ_UR(
                (ColumnsWithTypeAndName{toVec<UInt64>({3, 2, 2, 1, 1, 3})}),
                (ColumnsWithTypeAndName{result.front()}));
        }
    }
    const auto text = [](const std::vector<Field> & rows) {
        return fields("js", makeNullable(std::make_shared<DataTypeString>()), rows);
    };
    // The first three rows are 1, 256 and NULL. The bytes of 256 sort first.
    check(
        "numbers",
        scan()
            .filter(lt(col("n"), lit(Field(static_cast<Int64>(3)))))
            .aggregation({Min(col("js")), Max(col("js"))}, {})
            .build(context),
        {text({json(Int64(1))}), text({json(Int64(256))})},
        false);
    check("strings", scan().aggregation({Max(col("js"))}, {}).build(context), {text({json(String("b"))})}, false);
    auto distinct = scan().aggregation({arguments({"js"})}, {}).build(context);
    countDistinct(call(distinct));
    check("distinct", distinct, {toVec<Int64>({5})}, false);
}
CATCH

TEST_F(TiForthAggregationTest, MinMaxOfVectors)
try
{
    checkCalls({Min(col("vec")), Max(col("vec"))});
}
CATCH

TEST_F(TiForthAggregationTest, CountDistinct)
try
{
    for (const int collation : {TiDB::ITiDBCollator::UTF8MB4_BIN, TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI})
    {
        SCOPED_TRACE(collation);
        context.setCollation(collation);
        checkCalls(
            {arguments({"n"}),
             arguments({"f"}),
             arguments({"d"}),
             arguments({"dec"}),
             arguments({"day"}),
             arguments({"dt"}),
             arguments({"s"}),
             arguments({"vec"}),
             arguments({"s", "dec"}),
             arguments({"vec", "f", "s"})},
            countDistinct);
    }
}
CATCH

// TiDB drops the DISTINCT of COUNT(DISTINCT x, id) when id is unique. The COUNT
// of several arguments that is left counts the rows without a NULL.
TEST_F(TiForthAggregationTest, CountOfSeveralArguments)
try
{
    const auto count = [](tipb::Expr & expr) {
        countDistinct(expr);
        expr.set_has_distinct(false);
    };
    checkCalls({arguments({"n", "s"}), arguments({"f", "vec", "s"}), arguments({"js", "dec"})}, count);

    context.addMockTable(
        {"test_db", "keyed"},
        {{"id", TiDB::TP::TypeLongLong, false}, {"x", TiDB::TP::TypeLongLong}, {"m", TiDB::TP::TypeLongLong, false}},
        {toVec<Int64>("id", {1, 2, 3, 4, 5}),
         toNullableVec<Int64>("x", {{}, 5, 5, 7, {}}),
         toVec<Int64>("m", {1, 1, 2, 2, 2})});
    auto request
        = scan("keyed")
              .aggregation(
                  {arguments({"x", "id"}), arguments({"id", "x"}), arguments({"id", "m"}), arguments({"x", "id", "m"})},
                  {})
              .build(context);
    for (int i = 0; i < 4; ++i)
        count(call(request, i));
    check("keyed", partial(request), {toVec<Int64>({3}), toVec<Int64>({3}), toVec<Int64>({5}), toVec<Int64>({3})});
}
CATCH

TEST_F(TiForthAggregationTest, GroupConcat)
try
{
    // n orders the rows of every group, so the text does not depend on lanes.
    const std::vector<std::pair<std::vector<String>, Concat>> cases{
        {{"s", "n"}, {.order = {false}}},
        {{"s", "n"}, {.separator = "", .order = {true}}},
        {{"s", "s", "n"}, {.separator = "--", .order = {false}}},
        {{"s", "dur", "n"}, {.order = {true, false}}},
        {{"s", "dec", "vec", "n"}, {.order = {false, true, false}}},
        {{"s", "s"}, {.order = {true}, .distinct = true}},
    };
    for (const auto & [columns, concat_] : cases)
    {
        SCOPED_TRACE(fmt::format("{}", fmt::join(columns, ",")));
        checkCalls({arguments(columns)}, [&](tipb::Expr & expr) { groupConcat(expr, concat_); });
    }

    // Without ORDER BY the text follows the input, which one lane keeps.
    auto plain = scan().aggregation({arguments({"s"})}, {col("g")}).build(context);
    groupConcat(call(plain), {});
    const auto expected = native(plain);
    if (tiforth)
        ASSERT_COLUMNS_EQ_UR(expected, run(plain, true, 1).result);
}
CATCH

// Calls over one column that differ only in the separator, the direction or
// the length are different calls. TiFlash's own aggregate takes them for one.
TEST_F(TiForthAggregationTest, GroupConcatsThatDifferInOneDetail)
try
{
    auto request = scan()
                       .filter(lt(col("n"), lit(Field(static_cast<Int64>(5)))))
                       .aggregation(
                           {arguments({"s", "n"}), arguments({"s", "n"}), arguments({"s", "n"}), arguments({"s", "n"})},
                           {})
                       .build(context);
    request->set_flags(TiDBSQLFlags::TRUNCATE_AS_WARNING);
    groupConcat(call(request, 0), {.separator = ",", .order = {false}});
    groupConcat(call(request, 1), {.separator = ";", .order = {false}});
    groupConcat(call(request, 2), {.separator = ",", .order = {true}});
    groupConcat(call(request, 3), {.separator = ",", .order = {false}, .max_len = 4});
    check(
        "four calls",
        request,
        {toNullableVec<String>({"a,B,b,B"}),
         toNullableVec<String>({"a;B;b;B"}),
         toNullableVec<String>({"B,b,B,a"}),
         toNullableVec<String>({"a,B,"})},
        false);
}
CATCH

TEST_F(TiForthAggregationTest, CutGroupConcat)
try
{
    const auto request = [&](UInt64 flags) {
        auto built = scan().aggregation({arguments({"s", "n"}), arguments({"s", "n"})}, {col("g")}).build(context);
        groupConcat(call(built, 0), {.order = {false}, .max_len = 4});
        groupConcat(call(built, 1), {.order = {false}});
        built->set_flags(flags);
        return built;
    };
    const auto cut = request(TiDBSQLFlags::TRUNCATE_AS_WARNING);
    if (!tiforth)
        return;
    const ColumnsWithTypeAndName expected{
        toNullableVec<String>({"A", "a,b,", "B,B,", {}}),
        toNullableVec<String>({"A", "a,b,,c", "B,B,a,ab", {}}),
        toNullableVec<Int32>({{}, 1, 2, 3})};
    for (const size_t lanes : {1, 4})
    {
        SCOPED_TRACE(lanes);
        // Two groups are cut and the call warns once.
        const auto warned = run(cut, true, lanes);
        ASSERT_COLUMNS_EQ_UR(expected, warned.result);
        EXPECT_EQ(warned.warnings, std::vector<Int32>{1260});

        // SET and DO send IGNORE_TRUNCATE, which Go does not read here.
        for (const UInt64 flags : {UInt64(0), UInt64(TiDBSQLFlags::IGNORE_TRUNCATE)})
        {
            SCOPED_TRACE(flags);
            try
            {
                run(request(flags), true, lanes);
                ADD_FAILURE() << "the statement did not fail";
            }
            catch (const Exception & e)
            {
                EXPECT_EQ(e.code(), 1260) << e.message();
            }
        }
    }
}
CATCH

// A partial APPROX_COUNT_DISTINCT holds hashes that another node merges, so
// TiForth must hash a row as TiFlash does. Merge states that each of them made
// of one half of the rows.
TEST_F(TiForthAggregationTest, ApproxCountDistinctMergesWithNative)
try
{
    using State = AggregateFunctionUniqUniquesHashSetDataForVariadicRawRes;
    if (!tiforth)
        return;
    const auto read = [](const ColumnsWithTypeAndName & columns) {
        EXPECT_EQ(columns.size(), 1U);
        State state;
        const auto text = columns.front().column->getDataAt(0).toString();
        ReadBufferFromString buffer(text);
        // The function returns its set alone.
        state.set.read(buffer);
        EXPECT_TRUE(buffer.eof());
        return state;
    };
    const std::vector<std::vector<String>> cases{
        {"n"},
        {"g"},
        {"f"},
        {"d"},
        {"dec"},
        {"day"},
        {"dt"},
        {"s"},
        {"vec"},
        {"g", "s"},
        {"s", "dec", "dt"},
        {"vec", "d", "s", "f"}};
    const auto low = [] {
        return lt(col("n"), lit(Field(static_cast<Int64>(6))));
    };
    const auto high = [] {
        return gt(col("n"), lit(Field(static_cast<Int64>(5))));
    };
    for (const int collation :
         {TiDB::ITiDBCollator::BINARY, TiDB::ITiDBCollator::UTF8MB4_BIN, TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI})
    {
        context.setCollation(collation);
        for (const auto & columns : cases)
        {
            const auto half = [&](const ASTPtr & rows) {
                return partial(declare(scan().filter(rows).aggregation({arguments(columns)}, {}).build(context)));
            };
            const auto all = partial(declare(scan().aggregation({arguments(columns)}, {}).build(context)));
            const auto expected = read(native(all)).set.size();
            const auto low_native = read(native(half(low()))), high_native = read(native(half(high())));
            for (const size_t lanes : {1, 4})
            {
                SCOPED_TRACE(fmt::format("{} collation {} lanes {}", fmt::join(columns, ","), collation, lanes));
                EXPECT_EQ(read(run(all, true, lanes).result).set.size(), expected);

                auto merged = read(run(half(low()), true, lanes).result);
                EXPECT_EQ(merged.set.size(), low_native.set.size());
                merged.set.merge(high_native.set);
                EXPECT_EQ(merged.set.size(), expected);

                auto reversed = low_native;
                reversed.set.merge(read(run(half(high()), true, lanes).result).set);
                EXPECT_EQ(reversed.set.size(), expected);
            }
        }
    }
}
CATCH

// Every pre-aggregation mode of a grouped partial aggregate, below its final
// phase.
TEST_F(TiForthAggregationTest, PreAggregationModes)
try
{
    const auto subtotal = [](const ASTPtr & function) {
        return col(function->getColumnName());
    };
    const auto count = Count(col("n")), sum = Sum(col("d")), min = Min(col("dec")), max = Max(col("s"));
    for (const auto mode :
         {tipb::TiFlashPreAggMode::ForcePreAgg, tipb::TiFlashPreAggMode::Auto, tipb::TiFlashPreAggMode::ForceStreaming})
    {
        SCOPED_TRACE(tipb::TiFlashPreAggMode_Name(mode));
        const auto switcher = std::make_shared<AutoPassThroughSwitcher>(true, mode);
        for (const auto & keys : {MockAstVec{col("g")}, MockAstVec{col("s"), col("dec")}})
        {
            check(
                "calls",
                partial(declare(
                    scan()
                        .aggregation({count, sum, min, max}, keys, 0, switcher)
                        .aggregation(
                            {Sum(subtotal(count)), Sum(subtotal(sum)), Min(subtotal(min)), Max(subtotal(max))},
                            keys)
                        .build(context))));
            // Only groups, as the first stages of a COUNT(DISTINCT) do. A
            // group may leave the first aggregate more than once.
            check(
                "no call",
                declare(
                    scan()
                        .aggregation(MockAstVec{}, keys, 0, switcher)
                        .aggregation(MockAstVec{}, keys)
                        .build(context)));
        }
    }
}
CATCH

// A partial aggregate between two window functions keeps their streams.
TEST_F(TiForthAggregationTest, FineGrainedPartial)
try
{
    constexpr size_t streams = 4;
    const auto request = fineGrained(streams);
    const auto expected = run(request, false, streams).result;
    if (!tiforth)
        return;
    ASSERT_COLUMNS_EQ_UR(expected, run(request, true, streams).result);
    spillAbove(1);
    SCOPE_EXIT({ spillAbove(0); });
    ASSERT_COLUMNS_EQ_UR(expected, run(request, true, streams).result);
}
CATCH

// As in TiFlash, a limit for the groups holds for an aggregate that has keys and
// passes no rows through.
TEST_F(TiForthAggregationTest, WhichAggregatesSpill)
try
{
    if (!tiforth)
        return;
    const auto above = [&](DAGRequestBuilder input,
                           const MockAstVec & keys,
                           std::optional<tipb::TiFlashPreAggMode> mode = {}) {
        const auto switcher = mode ? std::make_shared<AutoPassThroughSwitcher>(true, *mode) : nullptr;
        return partial(declare(input.aggregation({Count(col("n")), Max(col("s"))}, keys, 0, switcher).build(context)));
    };
    const auto aggregate = [&](const MockAstVec & keys, std::optional<tipb::TiFlashPreAggMode> mode) {
        return above(scan(), keys, mode);
    };
    struct Case
    {
        String name;
        Request request;
        bool spills;
    };
    const std::vector<Case> cases{
        {"grouped", aggregate({col("g")}, {}), true},
        {"pre-aggregated", aggregate({col("g")}, tipb::TiFlashPreAggMode::ForcePreAgg), true},
        {"fine-grained", fineGrained(4), true},
        {"above a LIMIT", above(scan().limit(100), {col("g")}), true},
        {"above a TopN", above(scan().topN("n", true, 100), {col("g")}), true},
        {"above a Filter", above(scan().filter(gt(col("n"), lit(Field(Int64{0})))), {col("g")}), true},
        {"scalar", aggregate({}, {}), false},
        {"automatic", aggregate({col("g")}, tipb::TiFlashPreAggMode::Auto), false},
        {"streaming", aggregate({col("g")}, tipb::TiFlashPreAggMode::ForceStreaming), false}};
    for (const auto & [name, request, spills] : cases)
        for (const size_t lanes : {1, 4})
        {
            if (lanes == 1 && name == "fine-grained")
                continue;
            SCOPED_TRACE(fmt::format("{} lanes {}", name, lanes));
            EXPECT_EQ(failureToSpill(request, lanes), "");
            spillAbove(1);
            SCOPE_EXIT({ spillAbove(0); });
            const auto failure = failureToSpill(request, lanes);
            // The client gets the reason, not that a lane of TiForth failed.
            if (spills)
                EXPECT_NE(failure.find(FailPoints::exception_during_spill), String::npos) << failure;
            else
                EXPECT_EQ(failure, "");
        }
}
CATCH

TEST_F(TiForthAggregationTest, AFileThatCannotBeRead)
try
{
    if (!tiforth)
        return;
    const auto grouped = declare(scan().aggregation({Count(col("n"))}, {col("g")}).build(context));
    phase(grouped, tipb::AggFunctionMode::CompleteMode);
    spillAbove(1);
    FailPointHelper::enableRandomFailPoint(FailPoints::random_restore_from_disk_failpoint, 1);
    SCOPE_EXIT({
        spillAbove(0);
        FailPointHelper::disableFailPoint(FailPoints::random_restore_from_disk_failpoint);
    });
    for (const auto & request : {grouped, fineGrained(4)})
        checkRefused(request, FailPoints::random_restore_from_disk_failpoint, 4);
    checkRefused(grouped, FailPoints::random_restore_from_disk_failpoint);
}
CATCH

// Whenever a lane asks, TiFlash may tell it to write its groups.
TEST_F(TiForthAggregationTest, TiFlashTakesTheMemoryOfALaneBack)
try
{
    if (!tiforth)
        return;
    const auto grouped = declare(scan().aggregation({Count(col("n")), Max(col("dec"))}, {col("s")}).build(context));
    phase(grouped, tipb::AggFunctionMode::CompleteMode);
    limitMemory(1 << 30);
    SCOPE_EXIT({
        limitMemory(0);
        FailPointHelper::disableFailPoint(FailPoints::random_marked_for_auto_spill);
    });
    for (const auto & [request, all_lanes] :
         std::vector<std::pair<Request, Lanes>>{{grouped, {1, 4}}, {fineGrained(4), {4}}})
        for (const size_t lanes : all_lanes)
        {
            SCOPED_TRACE(fmt::format("{} lanes {}", request->root_executor().executor_id(), lanes));
            const auto expected = run(request, false, lanes).result;
            EXPECT_EQ(failureToSpill(request, lanes, false), "");
            for (const double rate : {0.5, 1.0})
            {
                FailPointHelper::enableRandomFailPoint(FailPoints::random_marked_for_auto_spill, rate);
                ASSERT_COLUMNS_EQ_UR(expected, run(request, true, lanes, false).result);
            }
            EXPECT_NE(failureToSpill(request, lanes, false).find(FailPoints::exception_during_spill), String::npos);
            FailPointHelper::disableFailPoint(FailPoints::random_marked_for_auto_spill);
        }
}
CATCH

TEST_F(TiForthAggregationTest, AQueryNearItsMemoryLimitSpills)
try
{
    if (!tiforth)
        return;
    constexpr size_t count = 2'000'000;
    std::vector<std::optional<Int64>> keys(count);
    for (size_t row = 0; row < count; ++row)
        keys[row] = row;
    context.addMockTable({"test_db", "large"}, {{"a", TiDB::TP::TypeLongLong}}, {toNullableVec<Int64>("a", keys)});
    // The upper aggregate leaves one row, so that the query holds only the groups.
    const auto rows = Count(col("a"));
    const auto largest = Max(col("a"));
    const auto request = scan("large")
                             .aggregation({rows, largest}, {col("a")})
                             .aggregation(
                                 {Count(col(rows->getColumnName())),
                                  Max(col(rows->getColumnName())),
                                  Max(col(largest->getColumnName()))},
                                 {})
                             .build(context);
    set("max_block_size", 8192);
    SCOPE_EXIT({
        limitMemory(0);
        spillAbove(0);
    });
    for (const size_t lanes : {1, 4})
    {
        SCOPED_TRACE(lanes);
        spillAbove(0);
        limitMemory(4UL << 30);
        const auto expected = run(request, false, lanes, false).result;
        ASSERT_COLUMNS_EQ_UR(expected, run(request, true, lanes, false).result);
        EXPECT_EQ(failureToSpill(request, lanes, false), "");
        limitMemory(64 << 20);
        ASSERT_COLUMNS_EQ_UR(expected, run(request, true, lanes, false).result);
        EXPECT_NE(failureToSpill(request, lanes, false).find(FailPoints::exception_during_spill), String::npos);
        // The same limit, and TiFlash asks no lane to write: the threshold is beyond it. A
        // table that has no room to double beside the old one is refused, not the query.
        context.context->setSetting("auto_memory_revoke_trigger_threshold", Field(0.0));
        spillAbove(4UL << 30);
        ASSERT_COLUMNS_EQ_UR(expected, run(request, true, lanes, false).result);
        EXPECT_NE(failureToSpill(request, lanes, false).find(FailPoints::exception_during_spill), String::npos);
    }
}
CATCH

TEST_F(TiForthAggregationTest, NullLiterals)
try
{
    if (!tiforth)
        return;
    const auto null = [](tipb::Expr & expr) {
        expr.set_tp(tipb::Null);
        expr.clear_val();
        resultType(expr, TiDB::TypeNull);
    };
    const auto request
        = scan().aggregation({Count(col("n")), arguments({"s", "n"}), arguments({"s", "n"})}, {}).build(context);
    null(*call(request, 0).mutable_children(0));
    // NULL as one of several DISTINCT arguments, and as the ORDER BY item.
    countDistinct(call(request, 1));
    null(*call(request, 1).mutable_children(1));
    groupConcat(call(request, 2), {.separator = "", .order = {false}});
    null(*call(request, 2).mutable_order_by(0)->mutable_expr());
    const auto result = run(request, true, 1).result;
    ASSERT_COLUMNS_EQ_R(
        (ColumnsWithTypeAndName{toVec<UInt64>({0}), toVec<Int64>({0}), toNullableVec<String>({"aBbBacabA"})}),
        result);
}
CATCH

// A plan that TiDB never sends is an error of the statement.
TEST_F(TiForthAggregationTest, MalformedPlans)
try
{
    const auto built = [&](const MockAstVec & calls, const std::function<void(tipb::Expr &)> & change) {
        auto request = scan().aggregation(calls, {col("g")}).build(context);
        change(call(request));
        return declare(request);
    };
    checkRefused(
        built({Max(col("d"))}, [](auto & expr) { *expr.add_order_by()->mutable_expr() = expr.children(0); }),
        "ORDER BY in an aggregate function other than GROUP_CONCAT");
    checkRefused(
        built({Max(col("d"))}, [](auto & expr) { expr.set_aggfuncmode(tipb::AggFunctionMode::DedupMode); }),
        "an aggregate function in DedupMode");
    checkRefused(
        built({arguments({"n"})}, [](auto & expr) { groupConcat(expr, {}); }),
        "a GROUP_CONCAT value that is not a string");
    checkRefused(
        declare(
            scan()
                .aggregation(
                    {Count(col("n"))},
                    {col("g")},
                    0,
                    std::make_shared<AutoPassThroughSwitcher>(true, tipb::TiFlashPreAggMode::ForceStreaming))
                .build(context)),
        "pre-aggregation that is not a grouped partial aggregate");
}
CATCH
} // namespace DB::tests
