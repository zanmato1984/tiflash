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

// BoundPlan.h pulls in simdjson, which must precede the `eq` macro that
// TestUtils/mockExecutor.h defines.
// clang-format off
#include "../../../../tiforth/native/tiflash-bound/BoundPlan.h"
// clang-format on

#include <Common/MemoryTrackerSetter.h>
#include <Common/TiFlashException.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Statistics/traverseExecutors.h>
#include <Flash/executeQuery.h>
#include <IO/Buffer/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Operators/AutoPassThroughHashAggContext.h>
#include <TestUtils/ExecutorTestUtils.h>
#include <TestUtils/mockExecutor.h>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-parameter"
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#pragma GCC diagnostic pop

#include <algorithm>
#include <ext/scope_guard.h>
#include <functional>
#include <limits>
#include <map>
#include <numeric>
#include <thread>

namespace DB::tests
{
// Whole queries with the TiForth switch off and on: COUNT in the shapes that
// TiForth's recorded requests do not have, and how a query ends early.
class TiForthQueryTest : public ExecutorTest
{
protected:
    using Rows = std::vector<std::vector<Field>>;

    struct Options
    {
        size_t lanes = 1;
        UInt64 block_rows = 2;
        UInt64 memory_limit = 0;
        // Called with every result page, on the caller's thread.
        std::function<void(const Block &, QueryExecutor &, MemoryTracker &)> consume;
    };

    struct Result
    {
        Rows rows;
        size_t pages = 0;
        std::exception_ptr failure;
        MemoryTrackerPtr account;
        std::map<String, String> engines; // by executor ID
        std::map<String, size_t> lanes; // that an executor returned its rows on
    };

    void SetUp() override
    {
        ExecutorTest::SetUp();
        enablePipeline(true);
        context.context->setSetting("tiforth_route_receipt", Field(UInt64{1}));
        // COUNT(DISTINCT) is exact in TiDB.
        context.context->setSetting("count_distinct_implementation", "uniqExact");
    }

    static void append(Rows & rows, const Block & block)
    {
        for (size_t row = 0; row < block.rows(); ++row)
        {
            auto & values = rows.emplace_back();
            for (const auto & column : block)
                values.push_back((*column.column)[row]);
        }
    }

    Result run(const tipb::DAGRequest & plan, bool enabled, const Options & options)
    {
        Context query = *context.context;
        query.setSetting("tiforth_enabled", Field(UInt64(enabled)));
        query.setSetting("max_block_size", Field(options.block_rows));
        query.setSetting("max_memory_usage", Field(options.memory_limit));
        query.getClientInfo().current_query_id.clear();
        query.setCurrentQueryId(fmt::format("tiforth_query:{}", ++sequence));
        auto request = plan;
        DAGContext dag(request, query.getCurrentQueryId(), options.lanes);
        TiFlashTestEnv::setUpTestContext(query, &dag, context.mockStorage(), TestType::EXECUTOR_TEST);
        SCOPE_EXIT({ query.setDAGContext(nullptr); });
        // The caller's own releases reach the query's account here.
        SCOPE_EXIT({ CurrentMemoryTracker::submitLocalDeltaMemory(); });
        TiForthBound::ReceiptProbe probe;
        TiForthBound::installReceiptProbe(&probe);
        SCOPE_EXIT({ TiForthBound::installReceiptProbe(nullptr); });

        Result result;
        auto executor = queryExecute(query, /*internal=*/false);
        result.account = query.getProcessListElement()->getMemoryTrackerPtr();
        const auto status = executor->execute([&](const Block & block) {
            ++result.pages;
            append(result.rows, block);
            if (options.consume)
                options.consume(block, *executor, *result.account);
        });
        result.failure = status.exception;
        for (const auto & [id, profiles] : dag.getOperatorProfileInfosMap())
            result.lanes[id] = profiles.size();

        std::lock_guard lock(probe.mutex);
        for (const auto & line : probe.records)
        {
            const auto record = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
            const auto engine = record->getValue<String>("engine");
            const auto [previous, inserted] = result.engines.emplace(record->getValue<String>("plan_id"), engine);
            EXPECT_TRUE(inserted || previous->second == engine) << line;
        }
        return result;
    }

    // The rows of a successful run, in any order. `executors` must have run in
    // TiForth with the switch on, and natively with it off.
    void expectRows(
        const tipb::DAGRequest & plan,
        const std::vector<String> & executors,
        Rows expected,
        const Options & options)
    {
        std::sort(expected.begin(), expected.end());
        for (const bool enabled : {false, true})
        {
            SCOPED_TRACE(fmt::format("enabled={} lanes={}", enabled, options.lanes));
            auto result = run(plan, enabled, options);
            if (result.failure)
                std::rethrow_exception(result.failure);
            std::sort(result.rows.begin(), result.rows.end());
            EXPECT_EQ(result.rows, expected);
            expectEngine(result, executors, enabled);
            EXPECT_EQ(result.account->get(), 0);
        }
    }

    static void expectEngine(const Result & result, const std::vector<String> & executors, bool enabled)
    {
        for (const auto & id : executors)
        {
            ASSERT_TRUE(result.engines.contains(id)) << id;
            EXPECT_EQ(result.engines.at(id), enabled ? "tiforth" : "native") << id;
        }
    }

    static void expectMemoryLimit(const Result & result)
    {
        ASSERT_TRUE(result.failure);
        try
        {
            std::rethrow_exception(result.failure);
        }
        catch (const TiFlashException & error)
        {
            EXPECT_TRUE(error.getError().is(Errors::Coprocessor::MemoryLimitExceeded)) << error.displayText();
        }
    }

    // A table with rows 1..`rows` in column `a`.
    void addSequence(const String & name, size_t rows)
    {
        std::vector<Int64> values(rows);
        std::iota(values.begin(), values.end(), 1);
        context.addMockTable(
            {"test_db", name},
            {{"a", TiDB::TP::TypeLongLong, false}},
            {toVec<Int64>("a", values)},
            /*concurrency_hint=*/1);
    }

    // SELECT a + 1, a + 2, ... Go declares them as signed BIGINT, the mock does not.
    std::shared_ptr<tipb::DAGRequest> additions(const String & table, size_t count)
    {
        MockAstVec sums;
        for (size_t i = 1; i <= count; ++i)
            sums.push_back(plusInt(col("a"), lit(Field(static_cast<Int64>(i)))));
        auto request = context.scan("test_db", table).project(sums).build(context);
        for (auto & sum : *request->mutable_root_executor()->mutable_projection()->mutable_exprs())
            sum.mutable_field_type()->set_flag(
                sum.field_type().flag() & ~static_cast<UInt32>(TiDB::ColumnFlagUnsigned));
        return request;
    }

private:
    size_t sequence = 0;
};

namespace
{
Field signedInt(Int64 value)
{ return Field(value); }
Field unsignedInt(UInt64 value)
{ return Field(value); }
} // namespace

class TiForthCountQueryTest : public TiForthQueryTest
{
protected:
    static constexpr UInt64 high = std::numeric_limits<UInt64>::max();

    void SetUp() override
    {
        TiForthQueryTest::SetUp();
        const MockColumnInfoVec schema{
            {"small", TiDB::TP::TypeTiny, true},
            {"large", TiDB::TP::TypeLongLong, false},
            {"value", TiDB::TP::TypeLongLong, true},
            {"other", TiDB::TP::TypeLongLong, true}};
        context.addMockTable(
            {"test_db", "counts"},
            schema,
            {toNullableVec<Int8>("small", {-5, -5, -5, -5, -5, -5, {}}),
             toVec<UInt64>("large", {high, high, high, high, high, 2, high}),
             toNullableVec<Int64>("value", {6, 6, 6, 9, {}, 7, {}}),
             toNullableVec<Int64>("other", {3, 3, 4, {}, 2, 0, {}})},
            /*concurrency_hint=*/1);
        context.addMockTable(
            {"test_db", "no_counts"},
            schema,
            {toNullableVec<Int8>("small", {}),
             toVec<UInt64>("large", {}),
             toNullableVec<Int64>("value", {}),
             toNullableVec<Int64>("other", {})},
            /*concurrency_hint=*/1);
    }

    // SELECT COUNT(1), COUNT(value), COUNT(NULL), COUNT(DISTINCT value, other)
    // [, small, large ... GROUP BY small, large]
    std::shared_ptr<tipb::DAGRequest> counts(const String & table, bool grouped, bool distinct)
    {
        auto request = context.scan("test_db", table)
                           .aggregation(
                               {Count(lit(Field(UInt64{1}))), Count(col("value")), Count(col("other"))},
                               grouped ? MockAstVec{col("small"), col("large")} : MockAstVec{})
                           .build(context);
        auto & aggregation = *request->mutable_root_executor()->mutable_aggregation();
        const auto other = aggregation.agg_func(2).children(0);
        auto & null = *aggregation.mutable_agg_func(2)->mutable_children(0);
        null.Clear();
        null.set_tp(tipb::Null);
        null.mutable_field_type()->set_tp(TiDB::TypeNull);
        if (distinct)
        {
            auto pairs = aggregation.agg_func(1);
            pairs.set_has_distinct(true);
            *pairs.add_children() = other;
            *aggregation.add_agg_func() = pairs;
        }
        const auto large = TiDB::ColumnFlagNotNull | TiDB::ColumnFlagUnsigned;
        aggregation.mutable_child()->mutable_tbl_scan()->mutable_columns(1)->set_flag(large);
        if (grouped)
            aggregation.mutable_group_by(1)->mutable_field_type()->set_flag(large);
        request->clear_output_offsets();
        for (int slot = 0; slot < aggregation.agg_func_size() + aggregation.group_by_size(); ++slot)
            request->add_output_offsets(slot);
        return request;
    }
};

TEST_F(TiForthCountQueryTest, SeveralKeysAndCalls)
try
{
    const Rows grouped{
        {unsignedInt(5), unsignedInt(4), unsignedInt(0), unsignedInt(2), signedInt(-5), unsignedInt(high)},
        {unsignedInt(1), unsignedInt(1), unsignedInt(0), unsignedInt(1), signedInt(-5), unsignedInt(2)},
        {unsignedInt(1), unsignedInt(0), unsignedInt(0), unsignedInt(0), Field(), unsignedInt(high)}};
    const Rows total{{unsignedInt(7), unsignedInt(5), unsignedInt(0), unsignedInt(3)}};
    const Rows zero{{unsignedInt(0), unsignedInt(0), unsignedInt(0), unsignedInt(0)}};
    for (const size_t lanes : {1, 4})
        for (const auto & [table, by_key, expected] : std::vector<std::tuple<String, bool, Rows>>{
                 {"counts", true, grouped},
                 {"counts", false, total},
                 {"no_counts", true, {}},
                 {"no_counts", false, zero}})
        {
            SCOPED_TRACE(fmt::format("{} grouped={}", table, by_key));
            const auto request = counts(table, by_key, /*distinct=*/true);
            expectRows(*request, {request->root_executor().executor_id()}, expected, {.lanes = lanes});
        }
}
CATCH

// A partial COUNT without keys has no row over an empty input. A final one has
// a zero.
TEST_F(TiForthCountQueryTest, ScalarPhases)
try
{
    struct Phase
    {
        String name;
        tipb::ExecType type;
        tipb::AggFunctionMode mode;
        bool local;
    };
    const Rows total{{unsignedInt(7), unsignedInt(5), unsignedInt(0)}};
    const Rows zero{{unsignedInt(0), unsignedInt(0), unsignedInt(0)}};
    for (const auto & phase : std::vector<Phase>{
             {"stream", tipb::TypeStreamAgg, tipb::AggFunctionMode::FinalMode, false},
             {"partial", tipb::TypeAggregation, tipb::AggFunctionMode::Partial1Mode, false},
             {"local_partial", tipb::TypeAggregation, tipb::AggFunctionMode::Partial1Mode, true},
             {"local_final", tipb::TypeAggregation, tipb::AggFunctionMode::FinalMode, true}})
        for (const bool empty : {false, true})
        {
            SCOPED_TRACE(fmt::format("{} empty={}", phase.name, empty));
            const auto request = counts(empty ? "no_counts" : "counts", /*grouped=*/false, /*distinct=*/false);
            auto & root = *request->mutable_root_executor();
            root.set_tp(phase.type);
            if (phase.local)
                root.set_fine_grained_shuffle_stream_count(1);
            for (auto & call : *root.mutable_aggregation()->mutable_agg_func())
                call.set_aggfuncmode(phase.mode);
            const bool final = phase.mode == tipb::AggFunctionMode::FinalMode;
            expectRows(*request, {root.executor_id()}, !empty ? total : final ? zero : Rows{}, {});
        }
}
CATCH

// The argument is NOT NULL and not a grouping key, and the request returns its
// COUNT twice.
TEST_F(TiForthCountQueryTest, NotNullArgumentOutsideTheKeys)
try
{
    const auto request = context.scan("test_db", "counts")
                             .aggregation({Count(lit(Field(UInt64{1}))), Count(col("large"))}, {col("small")})
                             .build(context);
    request->clear_output_offsets();
    for (const auto slot : {2, 1, 0, 1})
        request->add_output_offsets(slot);
    expectRows(
        *request,
        {request->root_executor().executor_id()},
        {{signedInt(-5), unsignedInt(6), unsignedInt(6), unsignedInt(6)},
         {Field(), unsignedInt(1), unsignedInt(1), unsignedInt(1)}},
        {});
}
CATCH

// ForceStreaming turns every input row into a partial COUNT of its own.
TEST_F(TiForthCountQueryTest, ForceStreaming)
try
{
    context.addMockTable(
        {"test_db", "streaming"},
        {{"g", TiDB::TP::TypeLongLong, false}, {"v", TiDB::TP::TypeLongLong, true}},
        {toVec<Int64>("g", {7, 7, 8, 7}), toNullableVec<Int64>("v", {9, {}, {}, 3})},
        /*concurrency_hint=*/1);
    const auto switcher = std::make_shared<AutoPassThroughSwitcher>(true, tipb::TiFlashPreAggMode::ForceStreaming);
    const auto request
        = context.scan("test_db", "streaming").aggregation({Count(col("v"))}, {col("g")}, 0, switcher).build(context);
    auto & root = *request->mutable_root_executor();
    root.mutable_aggregation()->mutable_agg_func(0)->set_aggfuncmode(tipb::AggFunctionMode::Partial1Mode);
    expectRows(
        *request,
        {root.executor_id()},
        {{unsignedInt(1), signedInt(7)},
         {unsignedInt(0), signedInt(7)},
         {unsignedInt(0), signedInt(8)},
         {unsignedInt(1), signedInt(7)}},
        {});
}
CATCH

// SELECT ... FROM (SELECT COUNT(v), g FROM t GROUP BY g) a
//   JOIN (SELECT COUNT(v), g FROM t GROUP BY g) b ON a.g = b.g
TEST_F(TiForthQueryTest, BothSidesOfAJoinAggregateTheSameTable)
try
{
    context.addMockTable(
        {"test_db", "joined"},
        {{"g", TiDB::TP::TypeLongLong, false}, {"v", TiDB::TP::TypeLongLong, true}},
        {toVec<Int64>("g", {7, 9, 8, 7, 9, 11, 11, 8}), toNullableVec<Int64>("v", {9, {}, {}, 3, 2, {}, 8, {}})});
    const auto request = context.scan("test_db", "joined")
                             .join(context.scan("test_db", "joined"), tipb::TypeInnerJoin, {col("g")})
                             .build(context);
    auto & join = *request->mutable_root_executor()->mutable_join();
    ASSERT_EQ(join.children_size(), 2);
    for (int side = 0; side < 2; ++side)
    {
        // Every build numbers its executors from zero.
        const String name = side ? "right" : "left";
        auto group = context.scan("test_db", "joined").aggregation({Count(col("v"))}, {col("g")}).build(context);
        auto & root = *group->mutable_root_executor();
        root.set_executor_id(name + "_group");
        root.mutable_aggregation()->mutable_child()->set_executor_id(name + "_scan");
        *join.mutable_children(side) = root;
    }
    // The key follows the COUNT in an aggregate's output.
    WriteBufferFromOwnString slot;
    encodeDAGInt64(1, slot);
    const auto key = slot.releaseStr();
    join.mutable_left_join_keys(0)->set_val(key);
    join.mutable_right_join_keys(0)->set_val(key);
    Rows expected;
    for (const auto & [group, count] : std::map<Int64, UInt64>{{7, 2}, {8, 0}, {9, 1}, {11, 1}})
        expected.push_back({unsignedInt(count), signedInt(group), unsignedInt(count), signedInt(group)});
    for (const size_t lanes : {1, 4})
        expectRows(*request, {"left_group", "right_group"}, expected, {.lanes = lanes});
}
CATCH

// Fewer lanes read a small result than built it. How many depends on what the pipeline
// above the aggregate does with a group: 16,384 of them on a lane, and fewer the more
// functions it calls.
TEST_F(TiForthQueryTest, WhatIsAboveAnAggregateSetsTheLanesThatReadIt)
try
{
    constexpr size_t groups = 20000, all = 16;
    std::vector<Int64> keys(groups);
    std::iota(keys.begin(), keys.end(), 0);
    context.addMockTable({"test_db", "many"}, {{"k", TiDB::TP::TypeLongLong, false}}, {toVec<Int64>("k", keys)});
    const auto scan = [&] {
        return context.scan("test_db", "many");
    };
    const auto aggregate = [&] {
        return scan().aggregation({Count(lit(Field(UInt64{1})))}, {col("k")});
    };
    const auto call = [] {
        return plusInt(col("k"), lit(Field(Int64{1})));
    };
    const auto lanes = [&](DAGRequestBuilder plan) {
        const auto request = plan.build(context);
        // The lowest aggregate of the left side.
        String id;
        traverseExecutors(request.get(), [&](const tipb::Executor & executor) {
            if (executor.has_aggregation())
                id = executor.executor_id();
            return true;
        });
        const auto result = run(*request, /*enabled=*/true, {.lanes = all, .block_rows = 500});
        if (result.failure)
            std::rethrow_exception(result.failure);
        expectEngine(result, {id}, true);
        return result.lanes.at(id);
    };
    // Nothing is computed with the groups.
    EXPECT_EQ(lanes(aggregate()), 2);
    EXPECT_EQ(lanes(aggregate().project({"k"})), 2);
    EXPECT_EQ(lanes(aggregate().limit(3)), 2);
    EXPECT_EQ(lanes(aggregate().topN("k", false, 3)), 2);
    EXPECT_EQ(lanes(aggregate().aggregation(MockAstVec{}, {col("k")})), 2);
    // One function is called.
    EXPECT_EQ(lanes(aggregate().project({call()})), 4);
    EXPECT_EQ(lanes(aggregate().topN(MockOrderByItemVec{{"k", false}}, 3).project({call()})), 2);
    EXPECT_EQ(lanes(aggregate().project({"k"}).project({call()})), 4);
    EXPECT_EQ(lanes(aggregate().aggregation({Max(call())}, MockAstVec{})), 4);
    // Two are, and three.
    EXPECT_EQ(lanes(aggregate().filter(eq(call(), lit(Field(Int64{7}))))), 7);
    EXPECT_EQ(lanes(aggregate().project({call(), plusInt(call(), lit(Field(Int64{1})))})), 9);
    // Any number of rows may join a group.
    EXPECT_EQ(lanes(aggregate().join(scan(), tipb::TypeInnerJoin, {col("k")})), all);
}
CATCH

// A refused aggregation fails the query with TiFlash's error and returns all
// its memory. The same query answers without the limit.
// The limit admits the input, which the mock scan copies, but not the groups.
TEST_F(TiForthQueryTest, ARefusedAggregationReturnsItsMemory)
try
{
    constexpr size_t groups = 1 << 18;
    addSequence("distinct_keys", groups);
    const auto request
        = context.scan("test_db", "distinct_keys").aggregation({Count(col("a"))}, {col("a")}).build(context);
    const auto & id = request->root_executor().executor_id();
    for (const size_t lanes : {1, 4})
        for (const bool enabled : {false, true})
        {
            SCOPED_TRACE(fmt::format("enabled={} lanes={}", enabled, lanes));
            const auto refused = run(*request, enabled, {.lanes = lanes, .block_rows = 8192, .memory_limit = 6 << 20});
            expectMemoryLimit(refused);
            EXPECT_EQ(refused.pages, 0U);
            expectEngine(refused, {id}, enabled);
            EXPECT_EQ(refused.account->get(), 0);

            auto answered = run(*request, enabled, {.lanes = lanes, .block_rows = 8192});
            ASSERT_FALSE(answered.failure);
            expectEngine(answered, {id}, enabled);
            EXPECT_EQ(answered.account->get(), 0);
            ASSERT_EQ(answered.rows.size(), groups);
            std::sort(answered.rows.begin(), answered.rows.end());
            for (size_t row = 0; row < groups; ++row)
                ASSERT_EQ(answered.rows[row], (std::vector<Field>{unsignedInt(1), signedInt(row + 1)}));
        }
}
CATCH

// Every block makes 16 columns of the size of its input. The limit admits the
// input but not the result.
TEST_F(TiForthQueryTest, AProjectionRefusedBeforeItsFirstPage)
try
{
    constexpr size_t rows = 1 << 18;
    addSequence("one_block", rows);
    const auto request = additions("one_block", 16);
    for (const bool enabled : {false, true})
    {
        SCOPED_TRACE(enabled);
        const auto refused = run(*request, enabled, {.block_rows = rows, .memory_limit = 16 << 20});
        expectMemoryLimit(refused);
        EXPECT_EQ(refused.pages, 0U);
        expectEngine(refused, {request->root_executor().executor_id()}, enabled);
        EXPECT_EQ(refused.account->get(), 0);
    }
}
CATCH

// The pages that the caller already has stay valid, and the error follows them.
TEST_F(TiForthQueryTest, AProjectionRefusedAfterItsSecondPage)
try
{
    constexpr size_t blocks = 16, block_rows = 1 << 16;
    addSequence("many_blocks", blocks * block_rows);
    const auto request = additions("many_blocks", 8);
    for (const bool enabled : {false, true})
    {
        SCOPED_TRACE(enabled);
        size_t pages = 0;
        const auto refused = run(
            *request,
            enabled,
            {.block_rows = block_rows, .consume = [&](const Block &, QueryExecutor &, MemoryTracker & account) {
                 if (++pages == 2)
                     account.setLimit(1);
             }});
        expectMemoryLimit(refused);
        EXPECT_GE(refused.pages, 2U);
        EXPECT_LT(refused.pages, blocks);
        for (size_t row = 0; row < refused.rows.size(); ++row)
            ASSERT_EQ(refused.rows[row].front(), signedInt(row + 2));
        expectEngine(refused, {request->root_executor().executor_id()}, enabled);
        EXPECT_EQ(refused.account->get(), 0);
    }
}
CATCH

// A caller that stops after one page ends the query. Its own exception is the
// query's error, and nothing replaces it.
TEST_F(TiForthQueryTest, TheCallerStopsAfterOnePage)
try
{
    addSequence("pages", 4096);
    const std::vector<std::shared_ptr<tipb::DAGRequest>> requests{
        additions("pages", 1),
        context.scan("test_db", "pages").aggregation({Count(col("a"))}, {col("a")}).build(context)};
    for (const auto & request : requests)
        for (const bool enabled : {false, true})
            for (const bool fails : {false, true})
            {
                const auto & id = request->root_executor().executor_id();
                SCOPED_TRACE(fmt::format("{} enabled={} fails={}", id, enabled, fails));
                const auto stopped = run(
                    *request,
                    enabled,
                    {.block_rows = 64, .consume = [&](const Block &, QueryExecutor & executor, MemoryTracker &) {
                         if (fails)
                             throw Exception("the caller stopped");
                         executor.cancel();
                     }});
                EXPECT_EQ(stopped.pages, 1U);
                ASSERT_EQ(stopped.failure != nullptr, fails);
                if (fails)
                {
                    try
                    {
                        std::rethrow_exception(stopped.failure);
                    }
                    catch (const DB::Exception & error)
                    {
                        EXPECT_EQ(error.message(), "the caller stopped");
                    }
                }
                expectEngine(stopped, {id}, enabled);
                EXPECT_EQ(stopped.account->get(), 0);
            }
}
CATCH

// A page can outlive its query and die on another thread. Its memory stays
// charged to the query until then.
TEST_F(TiForthQueryTest, APageOutlivesItsQuery)
try
{
    addSequence("retained", 1000);
    const auto request = context.scan("test_db", "retained").aggregation({Count(col("a"))}, {col("a")}).build(context);
    for (const bool enabled : {false, true})
    {
        SCOPED_TRACE(enabled);
        Block page;
        const auto result = run(
            *request,
            enabled,
            {.block_rows = 1000, .consume = [&](const Block & block, QueryExecutor &, MemoryTracker &) {
                 if (!page)
                     page = block;
             }});
        ASSERT_FALSE(result.failure);
        ASSERT_TRUE(page);
        expectEngine(result, {request->root_executor().executor_id()}, enabled);
        EXPECT_GT(result.account->get(), 0);
        Rows read;
        std::thread([&] {
            const MemoryTrackerSetter origin(true, result.account.get());
            append(read, page);
            page.clear();
        }).join();
        const Rows expected(result.rows.begin(), result.rows.begin() + read.size());
        EXPECT_EQ(read, expected);
        EXPECT_EQ(result.account->get(), 0);
    }
}
CATCH
} // namespace DB::tests
