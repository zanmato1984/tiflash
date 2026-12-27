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

// TiForthExecutorTest.h must precede the `eq` macro of TestUtils/mockExecutor.h.
#include "TiForthExecutorTest.h"

#include <Common/FailPoint.h>

#include <random>

namespace DB
{
namespace FailPoints
{
extern const char exception_during_spill[];
extern const char random_marked_for_auto_spill[];
extern const char random_restore_from_disk_failpoint[];
} // namespace FailPoints

namespace tests
{
namespace
{
using tipb::JoinType;

ASTPtr number(Int64 value)
{
    return lit(Field(value));
}

struct Conditions
{
    String name;
    // On the columns of the left side, of the right side, and of a pair.
    MockAstVec left, right, pair;
};
} // namespace

class TiForthJoinExecutorTest : public TiForthExecutorTest
{
public:
    void initializeContext() override
    {
        ExecutorTest::initializeContext();
        addTable("l", "b", "s", 60, 1);
        addTable("r", "c", "t", 40, 2);
        addTable("m", "d", "u", 30, 3);
        addTable("none_l", "b", "s", 0, 4);
        addTable("none_r", "c", "t", 0, 5);
        for (const auto & [name, value, text] :
             {std::tuple{"received_l", "b", "s"}, std::tuple{"received_none_r", "c", "t"}})
            context.addExchangeReceiver(
                name,
                columns(value, text),
                rows(value, text, String(name) == "received_l" ? 60 : 0, 6));
    }

    static MockColumnInfoVec columns(const String & value, const String & text)
    {
        return {{"a", TiDB::TP::TypeLongLong}, {value, TiDB::TP::TypeLongLong}, {text, TiDB::TP::TypeString, false}};
    }
    // Keys that some rows of a table share, that some have alone, and NULLs.
    static ColumnsWithTypeAndName rows(const String & value, const String & text, size_t count, UInt32 seed)
    {
        std::mt19937 random(seed);
        std::vector<std::optional<Int64>> keys, values;
        std::vector<String> texts;
        for (size_t row = 0; row < count; ++row)
        {
            keys.push_back(random() % 8 ? std::optional<Int64>(random() % 25) : std::nullopt);
            values.push_back(random() % 8 ? std::optional<Int64>(random() % 10) : std::nullopt);
            texts.push_back(fmt::format("{}{}", text, String(random() % 4, 'x') + std::to_string(row)));
        }
        return {toNullableVec<Int64>("a", keys), toNullableVec<Int64>(value, values), toVec<String>(text, texts)};
    }
    void addTable(const String & name, const String & value, const String & text, size_t count, UInt32 seed)
    { context.addMockTable({"test_db", name}, columns(value, text), rows(value, text, count, seed)); }

    auto table(const String & name) { return context.scan("test_db", name); }

    struct Kind
    {
        JoinType type;
        Int64 build;
        bool keyless;
    };
    // Every join that TiFlash takes, with a key or without one.
    static std::vector<Kind> kinds()
    {
        std::vector<Kind> all;
        for (const auto type :
             {JoinType::TypeInnerJoin,
              JoinType::TypeLeftOuterJoin,
              JoinType::TypeRightOuterJoin,
              JoinType::TypeFullOuterJoin,
              JoinType::TypeSemiJoin,
              JoinType::TypeAntiSemiJoin})
            for (const Int64 build : {0, 1})
                all.push_back({type, build, false});
        for (const auto type : {JoinType::TypeLeftOuterSemiJoin, JoinType::TypeAntiLeftOuterSemiJoin})
            all.push_back({type, 1, false});
        for (const auto type :
             {JoinType::TypeInnerJoin,
              JoinType::TypeLeftOuterJoin,
              JoinType::TypeRightOuterJoin,
              JoinType::TypeSemiJoin,
              JoinType::TypeAntiSemiJoin,
              JoinType::TypeLeftOuterSemiJoin,
              JoinType::TypeAntiLeftOuterSemiJoin})
            all.push_back({type, 1, true});
        return all;
    }
    static String nameOf(const Kind & kind)
    { return fmt::format("{} builds child {}{}", tipb::JoinType_Name(kind.type), kind.build, kind.keyless ? " without a key" : ""); }

    // The conditions TiDB leaves in a join of this type, not below it.
    static std::vector<Conditions> conditionsOf(JoinType type)
    {
        const auto left = MockAstVec{gt(col("b"), number(3))};
        const auto right = MockAstVec{lt(col("c"), number(7))};
        const auto pair = MockAstVec{lt(col("b"), col("c"))};
        std::vector<Conditions> all{{"no condition", {}, {}, {}}, {"on a pair", {}, {}, pair}};
        // TiFlash takes one on a child alone only if an outer join keeps its rows.
        const bool keeps_right = type == JoinType::TypeRightOuterJoin || type == JoinType::TypeFullOuterJoin;
        const bool keeps_left = type == JoinType::TypeLeftOuterJoin || type == JoinType::TypeFullOuterJoin;
        if (keeps_left)
            all.push_back({"on the left", left, {}, {}});
        if (keeps_right)
            all.push_back({"on the right", {}, right, {}});
        if (keeps_left || keeps_right)
            all.push_back({"on each", keeps_left ? left : MockAstVec{}, keeps_right ? right : MockAstVec{}, pair});
        return all;
    }

    static DAGRequestBuilder join(
        DAGRequestBuilder left,
        const DAGRequestBuilder & right,
        const Kind & kind,
        const Conditions & conditions = {},
        size_t fine_grained_streams = 0)
    {
        return left.join(
            right,
            kind.type,
            kind.keyless ? MockAstVec{} : MockAstVec{col("a")},
            conditions.left,
            conditions.right,
            conditions.pair,
            {},
            fine_grained_streams,
            false,
            kind.build);
    }
    static bool returnsRight(JoinType type)
    {
        return type == JoinType::TypeInnerJoin || type == JoinType::TypeLeftOuterJoin
            || type == JoinType::TypeRightOuterJoin || type == JoinType::TypeFullOuterJoin;
    }

    // Few requests of a loop need every size of a block.
    void expectSame(const DAGRequestBuilder & request, const std::vector<size_t> & block_sizes = {3, WHOLE_BLOCK})
    { expectSameRows(likeTiDB(DAGRequestBuilder(request).build(context)), block_sizes); }

    // The rows alone: how many of a side TiFlash reads can differ once a build side
    // without a row has decided the join.
    void expectSameResult(const DAGRequestBuilder & request, size_t lanes, size_t block_size)
    {
        const auto plan = likeTiDB(DAGRequestBuilder(request).build(context));
        const auto off = runArm(plan, false, lanes, block_size);
        const auto on = runArm(plan, true, lanes, block_size);
        ASSERT_COLUMNS_EQ_UR(off.result(), on.result());
        expectTiForth(on);
    }

    // With TiForth's joins, each of which keeps `kept` bytes of its build side.
    Arm runSpilling(const std::shared_ptr<tipb::DAGRequest> & plan, size_t kept, size_t lanes, size_t block_size)
    {
        context.context->setSetting("max_bytes_before_external_join", Field(UInt64(kept)));
        SCOPE_EXIT({ context.context->setSetting("max_bytes_before_external_join", Field(UInt64(0))); });
        return runArm(plan, true, lanes, block_size);
    }
    // The rows are those of the native join, which keeps all rows in memory.
    void expectSameSpilled(const DAGRequestBuilder & request)
    {
        const auto plan = likeTiDB(DAGRequestBuilder(request).build(context));
        for (const size_t lanes : {1, 10})
        {
            const auto off = runArm(plan, false, lanes);
            // No row of a build side stays in memory, or some of them do.
            for (const auto & [kept, block_size] :
                 {std::pair{size_t(1), size_t(7)},
                  std::pair{size_t(1), WHOLE_BLOCK},
                  std::pair{size_t(6000), size_t(7)}})
            {
                SCOPED_TRACE(fmt::format("lanes={} kept={} block_size={}", lanes, kept, block_size));
                const auto on = runSpilling(plan, kept, lanes, block_size);
                ASSERT_COLUMNS_EQ_UR(off.result(), on.result());
                expectTiForth(on);
            }
        }
    }
};

TEST_F(TiForthJoinExecutorTest, EveryKindReturnsTheRowsOfTheNativeJoin)
try
{
    for (const auto & kind : kinds())
        for (const auto & conditions : conditionsOf(kind.type))
        {
            SCOPED_TRACE(nameOf(kind) + ", " + conditions.name);
            expectSame(join(table("l"), table("r"), kind, conditions));
        }
}
CATCH

// NULL in a key of an IN makes the outcome unknown.
TEST_F(TiForthJoinExecutorTest, AnInThatCannotTellReturnsWhatTheNativeJoinDoes)
try
{
    for (const auto type :
         {JoinType::TypeAntiSemiJoin, JoinType::TypeLeftOuterSemiJoin, JoinType::TypeAntiLeftOuterSemiJoin})
        for (const bool condition : {false, true})
            for (const auto * right : {"r", "none_r"})
            {
                SCOPED_TRACE(fmt::format("{} condition={} {}", tipb::JoinType_Name(type), condition, right));
                const auto pair = condition ? MockAstVec{lt(col("b"), col("c"))} : MockAstVec{};
                expectSame(table("l").join(table(right), type, {col("a")}, {}, {}, pair, {}, 0, true));
            }
}
CATCH

TEST_F(TiForthJoinExecutorTest, ASideWithoutARow)
try
{
    const std::vector<std::pair<String, std::function<DAGRequestBuilder()>>> lefts{
        {"l", [&] { return table("l"); }},
        {"none_l", [&] { return table("none_l"); }},
        {"received_l", [&] { return context.receive("received_l"); }}};
    const std::vector<std::pair<String, std::function<DAGRequestBuilder()>>> rights{
        {"r", [&] { return table("r"); }},
        {"none_r", [&] { return table("none_r"); }},
        {"received_none_r", [&] { return context.receive("received_none_r"); }}};
    for (const auto & kind : kinds())
        for (const auto & [left, left_side] : lefts)
            for (const auto & [right, right_side] : rights)
                for (const size_t lanes : {1, 10})
                {
                    SCOPED_TRACE(fmt::format("{}: {} and {}, lanes={}", nameOf(kind), left, right, lanes));
                    expectSameResult(join(left_side(), right_side(), kind), lanes, 7);
                }
}
CATCH

// Executors on both sides of a join and above it, which read columns that stay
// with TiFlash, that an expression computes, and that the join makes NULL.
TEST_F(TiForthJoinExecutorTest, SharesAFragmentWithItsNeighbours)
try
{
    const auto sum = plusInt(col("b"), number(1));
    const auto difference = plusInt(col("c"), number(2));
    const auto below_left = [&] {
        return table("l").filter(gt(col("b"), number(0))).project({col("l.a"), col("s"), sum});
    };
    const auto below_right = [&] {
        return table("r").project({col("a"), difference, col("t")}).filter(gt(col("a"), number(2)));
    };
    for (const auto & kind : kinds())
    {
        SCOPED_TRACE(nameOf(kind));
        const auto whole = [&] {
            return join(below_left(), below_right(), kind);
        };
        expectSame(whole());
        expectSame(whole().filter(gt(col("l.a"), number(5))));
        expectSame(whole().project({col("s")}));
        expectSame(whole().project({plusInt(col(sum->getColumnName()), number(1)), col("s")}));
        expectSame(whole().aggregation({Count(col("s"))}, {}));
        expectSame(whole().aggregation({Count(col("s")), Max(col(sum->getColumnName()))}, {col("l.a")}));
        if (returnsRight(kind.type))
        {
            expectSame(whole().filter(gt(col(difference->getColumnName()), number(4))));
            expectSame(whole().project({plusInt(col(difference->getColumnName()), col("l.a")), col("t")}));
            expectSame(whole().aggregation({Count(col("l.a")), Max(col("t"))}, {col(difference->getColumnName())}));
        }
    }
}
CATCH

// Joins as the probe side and as the build side of another one.
TEST_F(TiForthJoinExecutorTest, JoinsStandOnEachOther)
try
{
    const std::vector<Kind> outer{
        {JoinType::TypeInnerJoin, 0, false},
        {JoinType::TypeInnerJoin, 1, false},
        {JoinType::TypeLeftOuterJoin, 0, false},
        {JoinType::TypeLeftOuterJoin, 1, false},
        {JoinType::TypeRightOuterJoin, 1, false},
        {JoinType::TypeSemiJoin, 0, false},
        {JoinType::TypeAntiLeftOuterSemiJoin, 1, false}};
    for (const auto & lower : kinds())
        for (const auto & upper : outer)
        {
            SCOPED_TRACE(nameOf(lower) + " below " + nameOf(upper));
            const auto two = [&] {
                return join(table("l"), table("r"), lower).project({col("l.a"), col("b"), col("s")});
            };
            const auto on_a_pair = Conditions{"", {}, {}, {lt(col("b"), col("d"))}};
            for (const size_t lanes : {1, 10})
            {
                expectSameResult(join(two(), table("m"), upper, on_a_pair), lanes, WHOLE_BLOCK);
                expectSameResult(join(table("m"), two(), upper, on_a_pair), lanes, WHOLE_BLOCK);
            }
        }
}
CATCH

TEST_F(TiForthJoinExecutorTest, AJoinPutsItsRowsIntoTemporaryFiles)
try
{
    for (const auto & kind : kinds())
        for (const auto & conditions : conditionsOf(kind.type))
        {
            SCOPED_TRACE(nameOf(kind) + ", " + conditions.name);
            expectSameSpilled(join(table("l"), table("r"), kind, conditions));
        }
    for (const auto type :
         {JoinType::TypeAntiSemiJoin, JoinType::TypeLeftOuterSemiJoin, JoinType::TypeAntiLeftOuterSemiJoin})
    {
        SCOPED_TRACE(fmt::format("{} of an IN", tipb::JoinType_Name(type)));
        expectSameSpilled(table("l").join(table("r"), type, {col("a")}, {}, {}, {lt(col("b"), col("c"))}, {}, 0, true));
    }
}
CATCH

TEST_F(TiForthJoinExecutorTest, AJoinReportsWhatItHasDone)
try
{
    // Which pairs a join takes that stops at the first partner of a row depends on
    // the order of the partners, and natively on its steps too.
    enum class Pairs
    {
        All,
        First,
        FirstThatPasses,
    };
    const auto expect_reports = [&](const DAGRequestBuilder & request, bool has_key, Pairs pairs) {
        const auto plan = likeTiDB(DAGRequestBuilder(request).build(context));
        for (const size_t lanes : {1, 10})
        {
            SCOPED_TRACE(lanes);
            const auto off = runArm(plan, false, lanes);
            const auto on = runArm(plan, true, lanes);
            const auto spilled = runSpilling(plan, 1, lanes, 7);
            ASSERT_EQ(on.joins.size(), off.joins.size());
            for (const auto & [id, whole] : on.joins)
            {
                SCOPED_TRACE(id);
                const auto & parts = spilled.joins.at(id);
                ASSERT_TRUE(whole->getJoinedRows());
                if (pairs != Pairs::FirstThatPasses)
                    EXPECT_EQ(whole->getJoinedRows(), parts->getJoinedRows());
                if (pairs == Pairs::All)
                    EXPECT_EQ(whole->getJoinedRows(), off.joins.at(id)->getJoinedRows());
                EXPECT_FALSE(whole->is_spill_enabled || whole->is_spilled);
                EXPECT_EQ(parts->is_spill_enabled, has_key);
                EXPECT_EQ(parts->is_spilled, has_key);
                EXPECT_GT(whole->peak_build_bytes_usage, 0);
                const auto table = whole->getHashTableStats(), tables = parts->getHashTableStats();
                ASSERT_EQ(table.has_value(), has_key);
                ASSERT_EQ(tables.has_value(), has_key);
                if (!has_key)
                    continue;
                EXPECT_EQ(table->size_kind, HashTableSizeKind::BuildRowCount);
                EXPECT_GT(table->size, 0);
                EXPECT_EQ(table->size, tables->size);
                EXPECT_GT(table->memory_bytes, 0);
                EXPECT_GT(tables->memory_bytes, 0);
            }
        }
    };
    for (const auto & kind : kinds())
        for (const auto & conditions : conditionsOf(kind.type))
        {
            SCOPED_TRACE(nameOf(kind) + ", " + conditions.name);
            const auto pairs = returnsRight(kind.type) ? Pairs::All
                : conditions.pair.empty()              ? Pairs::First
                                                       : Pairs::FirstThatPasses;
            expect_reports(join(table("l"), table("r"), kind, conditions), !kind.keyless, pairs);
        }
    const Kind inner{JoinType::TypeInnerJoin, 1, false};
    const auto two = [&] {
        return join(table("l"), table("r"), inner).project({col("l.a"), col("b"), col("s")});
    };
    expect_reports(join(two(), table("m"), inner), true, Pairs::All);
    expect_reports(join(table("m"), two(), inner), true, Pairs::All);
}
CATCH

TEST_F(TiForthJoinExecutorTest, SeveralJoinsOfAFragmentSpill)
try
{
    for (const auto & lower : kinds())
    {
        SCOPED_TRACE(nameOf(lower));
        const auto two = [&] {
            return join(table("l"), table("r"), lower).project({col("l.a"), col("b"), col("s")});
        };
        for (const auto type : {JoinType::TypeInnerJoin, JoinType::TypeFullOuterJoin})
        {
            expectSameSpilled(join(two(), table("m"), {type, 1, false}));
            expectSameSpilled(join(table("m"), two(), {type, 1, false}));
        }
        const auto plan
            = likeTiDB(join(two(), table("m"), {JoinType::TypeInnerJoin, 1, false}).limit(3).build(context));
        const auto rows = runArm(plan, false).count();
        for (const size_t lanes : {1, 10})
            EXPECT_EQ(runSpilling(plan, 1, lanes, 7).count(), rows);
    }
}
CATCH

// Whenever a lane asks, TiFlash may take back half of what the build has.
TEST_F(TiForthJoinExecutorTest, TiFlashTakesRowsOfABuildBack)
try
{
    constexpr size_t kept = 1 << 30;
    const auto failure = [&](const auto & plan) {
        FailPointHelper::enableFailPoint(FailPoints::exception_during_spill);
        SCOPE_EXIT({ FailPointHelper::disableFailPoint(FailPoints::exception_during_spill); });
        try
        {
            runSpilling(plan, kept, 1, 7);
        }
        catch (const Exception & e)
        {
            return e.message();
        }
        return String();
    };
    for (const auto & kind : kinds())
    {
        SCOPED_TRACE(nameOf(kind));
        const auto plan = likeTiDB(join(table("l"), table("r"), kind).build(context));
        const auto off = runArm(plan, false);
        EXPECT_EQ(failure(plan), "");
        FailPointHelper::enableRandomFailPoint(FailPoints::random_marked_for_auto_spill, 0.5);
        SCOPE_EXIT({ FailPointHelper::disableFailPoint(FailPoints::random_marked_for_auto_spill); });
        for (const size_t lanes : {1, 10})
            ASSERT_COLUMNS_EQ_UR(off.result(), runSpilling(plan, kept, lanes, 7).result());
        // They do go to a file.
        FailPointHelper::disableFailPoint(FailPoints::random_marked_for_auto_spill);
        FailPointHelper::enableRandomFailPoint(FailPoints::random_marked_for_auto_spill, 1);
        if (!kind.keyless)
            EXPECT_NE(failure(plan).find(FailPoints::exception_during_spill), String::npos);
    }
}
CATCH

TEST_F(TiForthJoinExecutorTest, AQueryNearItsMemoryLimitSpills)
try
{
    constexpr size_t count = 1'000'000;
    std::vector<std::optional<Int64>> keys(count), values(count);
    for (size_t row = 0; row < count; ++row)
    {
        keys[row] = row;
        values[row] = row % 10;
    }
    context.addMockTable(
        {"test_db", "large"},
        {{"a", TiDB::TP::TypeLongLong}, {"c", TiDB::TP::TypeLongLong}},
        {toNullableVec<Int64>("a", keys), toNullableVec<Int64>("c", values)});
    const auto plan = likeTiDB(join(table("l"), table("large"), {JoinType::TypeInnerJoin, 1, false}).build(context));
    context.context->setSetting("max_block_size", Field(UInt64(8192)));
    context.context->setSetting("auto_memory_revoke_trigger_threshold", Field(0.7));
    SCOPE_EXIT({
        context.context->setSetting("max_memory_usage", Field(UInt64(0)));
        context.context->setSetting("auto_memory_revoke_trigger_threshold", Field(0.0));
    });
    const auto run = [&](bool enabled, size_t limit, size_t lanes) {
        context.context->setSetting("tiforth_enabled", Field(UInt64(enabled)));
        context.context->setSetting("max_memory_usage", Field(UInt64(limit)));
        return executeStreamsWithMemoryTracker(plan, lanes);
    };
    const auto expected = run(false, 0, 1);
    for (const size_t lanes : {1, 4})
    {
        SCOPED_TRACE(lanes);
        ASSERT_COLUMNS_EQ_UR(expected, run(true, 0, lanes));
        ASSERT_COLUMNS_EQ_UR(expected, run(true, 1 << 30, lanes));
        ASSERT_COLUMNS_EQ_UR(expected, run(true, 64 << 20, lanes));
        // Only the last one had to spill.
        FailPointHelper::enableFailPoint(FailPoints::exception_during_spill);
        SCOPE_EXIT({ FailPointHelper::disableFailPoint(FailPoints::exception_during_spill); });
        EXPECT_NO_THROW(run(true, 1 << 30, lanes));
        EXPECT_ANY_THROW(run(true, 64 << 20, lanes));
    }
}
CATCH

// The client gets the reason, not that a lane of TiForth failed.
TEST_F(TiForthJoinExecutorTest, AFailedTemporaryFileReachesTheClient)
try
{
    const auto plan = likeTiDB(join(table("l"), table("r"), {JoinType::TypeInnerJoin, 1, false}).build(context));
    for (const auto * point : {FailPoints::exception_during_spill, FailPoints::random_restore_from_disk_failpoint})
        for (const size_t lanes : {1, 10})
        {
            SCOPED_TRACE(fmt::format("{} lanes={}", point, lanes));
            if (point == FailPoints::exception_during_spill)
                FailPointHelper::enableFailPoint(point);
            else
                FailPointHelper::enableRandomFailPoint(point, 1);
            SCOPE_EXIT({ FailPointHelper::disableFailPoint(point); });
            try
            {
                runSpilling(plan, 1, lanes, 7);
                ADD_FAILURE() << "expected a failure";
            }
            catch (const Exception & e)
            {
                EXPECT_NE(e.message().find(point), String::npos) << e.message();
            }
            // Without a limit there is no file.
            EXPECT_NO_THROW(runArm(plan, true, lanes, 7));
        }
}
CATCH

// A lane that has its rows leaves the others, which may wait for it.
TEST_F(TiForthJoinExecutorTest, ALimitEndsEveryLane)
try
{
    for (const auto & kind : kinds())
    {
        const auto all = runArm(likeTiDB(join(table("l"), table("r"), kind).build(context)), false).count();
        for (const size_t rows : {size_t(0), size_t(1), size_t(9), all + 1})
            for (const size_t lanes : {1, 10})
                for (const size_t block_size : {size_t(2), WHOLE_BLOCK})
                {
                    SCOPED_TRACE(
                        fmt::format("{} rows={} lanes={} block_size={}", nameOf(kind), rows, lanes, block_size));
                    const auto request = likeTiDB(join(table("l"), table("r"), kind).limit(rows).build(context));
                    EXPECT_EQ(runArm(request, true, lanes, block_size).count(), std::min(rows, all));
                }
    }
}
CATCH

// The lanes of a fine-grained build run wait for each other.
TEST_F(TiForthJoinExecutorTest, AFineGrainedBuildSide)
try
{
    constexpr size_t streams = 8;
    context.addExchangeReceiver(
        "fine_r",
        columns("c", "t"),
        rows("c", "t", 40, 2),
        streams,
        {{"a", TiDB::TP::TypeLongLong}});
    for (const auto & kind : kinds())
    {
        if (kind.keyless || !kind.build)
            continue;
        SCOPED_TRACE(nameOf(kind));
        const auto fine
            = likeTiDB(join(table("l"), context.receive("fine_r", streams), kind, {}, streams).build(context));
        for (const size_t lanes : {1, 10})
        {
            const auto off = runArm(fine, false, lanes, 7);
            const auto on = runArm(fine, true, lanes, 7);
            ASSERT_COLUMNS_EQ_UR(off.result(), on.result());
            expectTiForth(on);
        }
    }
}
CATCH

// The join opens a record for each executor of its build side, and what runs
// above it one for the join.
TEST_F(TiForthJoinExecutorTest, TheReceiptNamesWhoRunsEachExecutor)
try
{
    const auto request = likeTiDB(join(
                                      table("l"),
                                      table("r").filter(gt(col("c"), number(1))).project({col("a"), col("c")}),
                                      {JoinType::TypeInnerJoin, 1, false})
                                      .filter(lt(col("b"), col("c")))
                                      .aggregation({Count(col("b"))}, {col("s")})
                                      .build(context));
    const auto & aggregate = request->root_executor();
    const auto & filter = aggregate.aggregation().child();
    const auto & join = filter.selection().child();
    const auto & project = join.join().children(1);
    const auto on = runArm(request, true);
    expectTiForth(on);
    const std::map<String, String> folded{
        {filter.executor_id(), aggregate.executor_id()},
        {join.executor_id(), aggregate.executor_id()},
        {project.executor_id(), join.executor_id()},
        {project.projection().child().executor_id(), join.executor_id()}};
    EXPECT_EQ(on.folded_into, folded);
}
CATCH

// An error of the condition on a pair is the client's, with its code.
TEST_F(TiForthJoinExecutorTest, AnErrorInAConditionReachesTheClient)
try
{
    const auto large = number(std::numeric_limits<Int64>::max());
    for (const Int64 build : {0, 1})
    {
        const auto request = likeTiDB(join(
                                          table("l"),
                                          table("r"),
                                          {JoinType::TypeLeftOuterJoin, build, false},
                                          {"", {}, {}, {gt(plusInt(col("b"), large), col("c"))}})
                                          .build(context));
        for (const size_t lanes : {1, 10})
            try
            {
                runArm(request, true, lanes);
                ADD_FAILURE() << "the sum is out of range";
            }
            catch (const Exception & e)
            {
                EXPECT_EQ(e.code(), 1690) << e.message();
            }
    }
}
CATCH

// A scan on the probe side of a join, which skips the packs that no key of the
// build side is in.
class TiForthRuntimeFilterTest : public TiForthExecutorTest
{
public:
    void initializeContext() override
    {
        ExecutorTest::initializeContext();
        context.mockStorage()->setUseDeltaMerge(true);
        // One row in a pack.
        auto & settings = context.context->getSettingsRef();
        settings.dt_segment_stable_pack_rows = 1;
        settings.dt_segment_limit_rows = 1;
        settings.dt_segment_delta_cache_limit_rows = 1;
        settings.dt_segment_force_split_size = 70;
        settings.enable_hash_join_v2 = false;
        context.addMockDeltaMerge(
            {"test_db", "probe"},
            {{"id", TiDB::TP::TypeLongLong, false}, {"k", TiDB::TP::TypeLong}, {"v", TiDB::TP::TypeLong}},
            {toVec<Int64>("id", {0, 1, 2}), toNullableVec<Int32>("k", {1, 2, 3}), toNullableVec<Int32>("v", {1, 2, 3})},
            /*concurrency_hint=*/10);
        const MockColumnInfoVec columns{{"k", TiDB::TP::TypeLong}, {"w", TiDB::TP::TypeLong}};
        context.addExchangeReceiver(
            "build",
            columns,
            {toNullableVec<Int32>("k", {2, 2, 3, 4, {}}), toNullableVec<Int32>("w", {2, 2, 3, 4, 5})});
        context.addExchangeReceiver("nothing", columns);
    }

    // A join with the rows of `build` that pass `condition` reads `scanned` rows
    // of the scan, with TiForth and without it.
    void expectScanned(const String & build, const ASTPtr & condition, size_t scanned)
    {
        // The executors are numbered in the order in which they are made.
        auto scan = context.scan("test_db", "probe", std::vector<int>{1});
        auto built = context.receive(build);
        if (condition)
            built.filter(condition);
        const String source = condition ? "selection_2" : "exchange_receiver_1";
        mock::MockRuntimeFilter filter(1, col("k"), col("k"), source, "table_scan_0");
        const auto request = likeTiDB(
            scan.join(built, tipb::JoinType::TypeInnerJoin, {col("k")}, filter).build(context));
        for (const size_t lanes : {1, 10})
        {
            SCOPED_TRACE(fmt::format("{} {} lanes={}", build, source, lanes));
            const auto off = runArm(request, false, lanes);
            auto on = runArm(request, true, lanes);
            ASSERT_COLUMNS_EQ_UR(off.result(), on.result());
            expectTiForth(on);
            EXPECT_EQ(on.rows, off.rows);
            EXPECT_EQ(on.rows["table_scan_0"], scanned);
        }
    }
};

TEST_F(TiForthRuntimeFilterTest, AScanReadsTheKeysOfTheBuildSide)
try
{
    expectScanned("build", nullptr, 2);
    // Only of the rows that enter the join.
    expectScanned("build", gt(col("w"), number(2)), 1);
    expectScanned("nothing", nullptr, 0);
    // Too many values for a filter.
    context.context->setSetting("rf_max_in_value_set", Field(static_cast<UInt64>(2)));
    expectScanned("build", nullptr, 3);
}
CATCH
} // namespace tests
} // namespace DB
