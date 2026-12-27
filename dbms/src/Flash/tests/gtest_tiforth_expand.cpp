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

// BoundPlan.h must precede the `eq` macro that TestUtils/mockExecutor.h defines.
// clang-format off
#include "../../../../tiforth/native/tiflash-bound/BoundPlan.h"
// clang-format on

#include <Common/TiFlashException.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Planner/PhysicalPlan.h>
#include <Flash/Planner/PhysicalPlanVisitor.h>
#include <Flash/executeQuery.h>
#include <IO/Buffer/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <TestUtils/ColumnGenerator.h>
#include <TestUtils/ExecutorTestUtils.h>
#include <TestUtils/mockExecutor.h>
#include <TiDB/Decode/TypeMapping.h>
#include <TiDB/Schema/TiDB.h>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-parameter"
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#pragma GCC diagnostic pop

#include <ext/scope_guard.h>
#include <functional>
#include <map>
#include <tuple>

namespace DB::tests
{
namespace
{
constexpr size_t WHOLE_BLOCK = 65536;

String slotOf(Int64 slot)
{
    WriteBufferFromOwnString out;
    encodeDAGInt64(slot, out);
    return out.releaseStr();
}

ASTPtr number(UInt64 value)
{
    return lit(Field(value));
}
ASTPtr null()
{
    return lit(Field(Null()));
}

// Go declares a comparison, and BIGINT arithmetic over signed operands, as
// signed BIGINT, where the mock declares every such call UNSIGNED.
void signedCalls(tipb::Expr & expr)
{
    if (expr.tp() != tipb::ExprType::ScalarFunc)
        return;
    expr.mutable_field_type()->set_flag(expr.field_type().flag() & ~static_cast<UInt32>(TiDB::ColumnFlagUnsigned));
    for (auto & child : *expr.mutable_children())
        signedCalls(child);
}

std::shared_ptr<tipb::DAGRequest> likeTiDB(std::shared_ptr<tipb::DAGRequest> request)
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
        else if (executor->has_limit())
            executor = executor->mutable_limit()->mutable_child();
        else if (executor->has_aggregation())
            executor = executor->mutable_aggregation()->mutable_child();
        else if (executor->has_expand2())
            executor = executor->mutable_expand2()->mutable_child();
        else
            throw Exception("likeTiDB expects unary executors over a table scan");
    }
    return request;
}
} // namespace

class TiForthExpandTest : public ExecutorTest
{
public:
    void SetUp() override
    {
        ExecutorTest::SetUp();
        enablePipeline(true);
        const auto & settings = context.context->getSettingsRef();
        was_enabled = settings.tiforth_enabled;
        was_receipt = settings.tiforth_route_receipt;
    }
    void TearDown() override
    {
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
        ExecutorTest::TearDown();
    }
    void initializeContext() override
    {
        ExecutorTest::initializeContext();
        context.addMockTable(
            {"test_db", "sales"},
            {{"a", TiDB::TP::TypeLongLong, false}, {"b", TiDB::TP::TypeString}, {"c", TiDB::TP::TypeLongLong}},
            {toVec<Int64>("a", {1, 2, 3, 4}),
             toNullableVec<String>("b", {"x", {}, "zzz", ""}),
             toNullableVec<Int64>("c", {10, 20, {}, 40})});
    }

    auto sales() { return context.scan("test_db", "sales"); }

    struct Arm
    {
        Blocks blocks;
        std::map<String, String> engines;
        // What each executor reports to TiDB's EXPLAIN ANALYZE.
        std::map<String, size_t> rows;

        ColumnsWithTypeAndName result() const { return vstackBlocks(Blocks(blocks)).getColumnsWithTypeAndName(); }
    };

    Arm runArm(
        const std::shared_ptr<tipb::DAGRequest> & request,
        bool enabled,
        size_t lanes = 1,
        size_t block_size = WHOLE_BLOCK)
    {
        context.context->setSetting("tiforth_enabled", Field(UInt64(enabled)));
        context.context->setSetting("tiforth_route_receipt", Field(UInt64(1)));
        context.context->setSetting("max_block_size", Field(UInt64(block_size)));
        TiForthBound::ReceiptProbe probe;
        TiForthBound::installReceiptProbe(&probe);
        SCOPE_EXIT({ TiForthBound::installReceiptProbe(nullptr); });
        Arm arm;
        DAGContext dag(*request, dag_context_ptr->log->identifier(), lanes);
        TiFlashTestEnv::setUpTestContext(*context.context, &dag, context.mockStorage(), TestType::EXECUTOR_TEST);
        queryExecute(*context.context, /*internal=*/true)
            ->execute([&arm](const Block & block) { arm.blocks.push_back(block); })
            .verify();
        for (const auto & [id, profiles] : dag.getOperatorProfileInfosMap())
            for (const auto & profile : profiles)
                arm.rows[id] += profile->rows;
        std::lock_guard lock(probe.mutex);
        for (const auto & line : probe.records)
        {
            const auto record = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
            if (record->has("engine"))
                arm.engines[record->getValue<String>("plan_id")] = record->getValue<String>("engine");
        }
        return arm;
    }

    // Both arms hand on the same rows, and TiForth runs every executor. The
    // final projection TiFlash adds for its client stays native.
    void expectSameRows(const std::shared_ptr<tipb::DAGRequest> & request)
    {
        for (const size_t lanes : {1, 10})
            for (const size_t block_size : {size_t(1), size_t(2), WHOLE_BLOCK})
            {
                SCOPED_TRACE(fmt::format("lanes={} block_size={}", lanes, block_size));
                const auto off = runArm(request, false, lanes, block_size);
                const auto on = runArm(request, true, lanes, block_size);
                ASSERT_COLUMNS_EQ_UR(off.result(), on.result());
                EXPECT_EQ(on.rows, off.rows);
                for (const auto & [id, engine] : on.engines)
                    if (!id.ends_with(":final_projection"))
                        EXPECT_NE(engine, "native") << id;
            }
    }

    // GROUP BY a, b WITH ROLLUP over the three columns of `child`.
    static auto rollup(DAGRequestBuilder child, const ASTPtr & a, const ASTPtr & b, const ASTPtr & c)
    {
        std::vector<tipb::FieldType> fields(4);
        fields[0].set_tp(TiDB::TypeLongLong);
        fields[1].set_tp(TiDB::TypeString);
        fields[2].set_tp(TiDB::TypeLongLong);
        fields[3].set_tp(TiDB::TypeLongLong);
        fields[3].set_flag(TiDB::ColumnFlagNotNull | TiDB::ColumnFlagUnsigned);
        return child.expand2(
            std::vector<MockAstVec>{{a, b, c, number(3)}, {a, null(), c, number(1)}, {null(), null(), c, number(0)}},
            std::vector<String>{"gid"},
            fields);
    }
    auto rollup() { return rollup(sales(), col("a"), col("b"), col("c")); }

    // The types of the columns that TiForth's Expand hands on. The final
    // projection casts them to those of the request.
    Strings plannedTypes(const std::shared_ptr<tipb::DAGRequest> & request)
    {
        DAGContext dag(*request, "planned_types", 1);
        TiFlashTestEnv::setUpTestContext(*context.context, &dag, context.mockStorage(), TestType::EXECUTOR_TEST);
        dag.switchToPipelineMode();
        dag.tiforth = {.enabled = true, .route_receipt = false};
        TiForthBound::Observation observation;
        const TiForthBound::Registration registration(*context.context, observation, true);
        PhysicalPlan plan(*context.context, "planned_types");
        plan.build(request.get());
        Strings types;
        PhysicalPlanVisitor::visitPostOrder(plan.outputAndOptimize(), [&](const PhysicalPlanNodePtr & node) {
            if (node->tp() == PlanType::Expand)
                for (const auto & column : node->getSchema())
                    types.push_back(column.type->getName());
        });
        return types;
    }

    // The request must fail with `reason`, which names the executor.
    void expectRefused(const std::shared_ptr<tipb::DAGRequest> & request, const String & reason)
    {
        try
        {
            runArm(request, true);
            ADD_FAILURE() << "expected: " << reason;
        }
        catch (const TiFlashException & e)
        {
            EXPECT_TRUE(e.getError().is(Errors::Planner::BadRequest)) << e.standardText();
            EXPECT_EQ(e.message(), reason);
        }
    }

private:
    UInt64 was_enabled = 0, was_receipt = 0;
};

// One block gives one block for each level, first to last, before the next
// block is read.
TEST_F(TiForthExpandTest, HandsOnOneBlockForEachLevel)
try
{
    const auto request = rollup().build(context);
    for (const size_t block_size : {size_t(2), WHOLE_BLOCK})
    {
        SCOPED_TRACE(block_size);
        const auto on = runArm(request, true, 1, block_size);
        const size_t rows = std::min(block_size, size_t(4));
        ASSERT_EQ(on.blocks.size(), 3 * 4 / rows);
        const UInt64 ids[] = {3, 1, 0};
        for (size_t i = 0; i < on.blocks.size(); ++i)
        {
            const auto & block = on.blocks[i];
            const size_t level = i % 3;
            ASSERT_EQ(block.rows(), rows);
            for (size_t row = 0; row < rows; ++row)
            {
                const auto a = (*block.getByPosition(0).column)[row];
                ASSERT_EQ(a.isNull(), level == 2);
                if (!a.isNull())
                    EXPECT_EQ(a.get<Int64>(), static_cast<Int64>(i / 3 * rows + row + 1));
                if (level)
                    EXPECT_TRUE((*block.getByPosition(1).column)[row].isNull());
                EXPECT_EQ((*block.getByPosition(3).column)[row].get<UInt64>(), ids[level]);
            }
        }
    }
    expectSameRows(request);
}
CATCH

// Executors below and above the Expand read its columns, in TiForth and in the
// host's Block, NULL on some level or on none.
TEST_F(TiForthExpandTest, SharesAFragmentWithItsNeighbours)
try
{
    const auto one = lit(Field(Int64{1}));
    const auto over = [&](const String & name) {
        return gt(col(name), one);
    };
    const auto next = plusInt(col("a"), one);
    const auto computed = next->getColumnName();
    const auto below = [&] {
        return sales().project({next, col("b"), col("c")});
    };
    // A key that is a result of the Projection below.
    const auto computed_key = [&] {
        return rollup(below(), col(computed), col("b"), col("c"));
    };
    const std::vector<std::pair<String, std::shared_ptr<tipb::DAGRequest>>> cases{
        {"a level", rollup().filter(eq(col("gid"), number(1))).build(context)},
        {"a key", rollup().filter(over("a")).build(context)},
        {"no key", rollup().filter(over("c")).build(context)},
        {"a key below and above",
         rollup(sales().filter(over("a")), col("a"), col("b"), col("c")).filter(over("a")).build(context)},
        {"no row", rollup().filter(gt(col("a"), lit(Field(Int64{100})))).build(context)},
        {"a computed key", computed_key().build(context)},
        {"a computed key above",
         computed_key().filter(over(computed)).project({plusInt(col(computed), one)}).build(context)},
        {"results", rollup().project({plusInt(col("a"), one), col("gid"), col("b")}).build(context)},
        {"numbers alone", rollup().project({col("gid")}).build(context)},
        {"a host column alone", rollup().project({col("b")}).build(context)},
        {"an aggregation", rollup().aggregation({Count(col("c"))}, {col("a"), col("gid")}).build(context)},
    };
    for (const auto & [name, request] : cases)
    {
        SCOPED_TRACE(name);
        expectSameRows(likeTiDB(request));
    }

    // An argument of an aggregation keeps the values of a key. The request
    // declares it nullable.
    const auto argument
        = rollup(sales().project({col("a"), col("b"), col("a")}), col("a"), col("b"), col("a")).build(context);
    for (auto & level : *argument->mutable_root_executor()->mutable_expand2()->mutable_proj_exprs())
        level.mutable_exprs(2)->set_val(slotOf(2));
    const auto on = runArm(argument, true).result();
    ASSERT_COLUMNS_EQ_UR(
        createColumns(
            {toNullableVec<Int64>({1, 2, 3, 4, 1, 2, 3, 4, {}, {}, {}, {}}),
             toNullableVec<String>({"x", {}, "zzz", "", {}, {}, {}, {}, {}, {}, {}, {}}),
             toNullableVec<Int64>({1, 2, 3, 4, 1, 2, 3, 4, 1, 2, 3, 4}),
             toVec<UInt64>({3, 3, 3, 3, 1, 1, 1, 1, 0, 0, 0, 0})}),
        on);
}
CATCH

// The columns of two Expands, some NULL because of one of them and some because
// of both.
TEST_F(TiForthExpandTest, StandsOnAnotherExpand)
try
{
    std::vector<tipb::FieldType> fields(5);
    fields[0].set_tp(TiDB::TypeLongLong);
    fields[1].set_tp(TiDB::TypeString);
    fields[2].set_tp(TiDB::TypeLongLong);
    for (const size_t i : {3, 4})
    {
        fields[i].set_tp(TiDB::TypeLongLong);
        fields[i].set_flag(TiDB::ColumnFlagNotNull | TiDB::ColumnFlagUnsigned);
    }
    const auto stacked = [&] {
        return rollup().expand2(
            std::vector<MockAstVec>{
                {col("a"), col("b"), col("c"), col("gid"), number(7)},
                {col("a"), null(), null(), col("gid"), number(8)}},
            std::vector<String>{"second"},
            fields);
    };
    expectSameRows(stacked().build(context));
    expectSameRows(likeTiDB(stacked().filter(gt(col("c"), lit(Field(Int64{10})))).build(context)));
}
CATCH

// A native Window describes its columns by type alone. The native Projection
// above the Expand still finds a column to run its function on.
TEST_F(TiForthExpandTest, ANativeFunctionReadsAWindowThroughTheLevels)
try
{
    const auto row_number = col("RowNumber()");
    std::vector<tipb::FieldType> fields(5);
    fields[0].set_tp(TiDB::TypeLongLong);
    fields[1].set_tp(TiDB::TypeString);
    fields[2].set_tp(TiDB::TypeLongLong);
    fields[3].set_tp(TiDB::TypeLongLong);
    fields[3].set_flag(TiDB::ColumnFlagNotNull);
    fields[4].set_tp(TiDB::TypeLongLong);
    fields[4].set_flag(TiDB::ColumnFlagNotNull | TiDB::ColumnFlagUnsigned);
    // TiForth's catalog has no bitwise AND, so the Projection stays native.
    const auto request
        = sales()
              .sort(MockOrderByItem{"a", false}, true)
              .window(RowNumber(), MockOrderByItemVec{{"a", false}}, MockPartitionByItemVec{}, buildDefaultRowsFrame())
              .expand2(
                  std::vector<MockAstVec>{
                      {col("a"), null(), col("c"), row_number, number(1)},
                      {null(), col("b"), col("c"), row_number, number(2)}},
                  std::vector<String>{"gid"},
                  fields)
              .project({makeASTFunction("bitand", row_number, lit(Field(Int64{1})))})
              .build(context);
    const auto off = runArm(request, false);
    const auto on = runArm(request, true);
    ASSERT_COLUMNS_EQ_UR(off.result(), on.result());
    EXPECT_EQ(on.result().at(0).column->size(), 8U);
    const auto & root = request->root_executor();
    EXPECT_EQ(on.engines.at(root.executor_id()), "native");
    EXPECT_EQ(on.engines.at(root.projection().child().executor_id()), "tiforth");
}
CATCH

TEST_F(TiForthExpandTest, ALimitCountsTheRowsOfEveryLevel)
try
{
    for (const int rows : {0, 3, 5, 12, 100})
        for (const size_t lanes : {1, 10})
            for (const size_t block_size : {size_t(1), WHOLE_BLOCK})
            {
                SCOPED_TRACE(fmt::format("rows={} lanes={} block_size={}", rows, lanes, block_size));
                size_t kept = 0;
                for (const auto & block : runArm(rollup().limit(rows).build(context), true, lanes, block_size).blocks)
                    kept += block.rows();
                EXPECT_EQ(kept, static_cast<size_t>(std::min(rows, 12)));
            }
}
CATCH

// The rows of every level, for each type and with and without NULLs of its own.
TEST_F(TiForthExpandTest, KeepsEveryType)
try
{
    constexpr size_t ROWS = 100;
    const std::vector<String> types{
        "Int8",
        "Int16",
        "Int32",
        "Int64",
        "UInt8",
        "UInt16",
        "UInt32",
        "UInt64",
        "Float32",
        "Float64",
        "Decimal(9,2)",
        "Decimal(18,6)",
        "Decimal(38,10)",
        "Decimal(65,30)",
        "String",
        "MyDate",
        "MyDateTime(3)",
        "MyDuration(6)",
        "Enum16('a' = 1,'b' = 2,'c' = 3)",
        "Array(Float32)"};
    std::vector<Int64> keys(ROWS);
    for (size_t row = 0; row < ROWS; ++row)
        keys[row] = static_cast<Int64>(row);
    for (const auto & base : types)
        for (const bool nullable : {false, true})
        {
            const auto name = nullable ? "Nullable(" + base + ")" : base;
            SCOPED_TRACE(name);
            const auto values = ColumnGenerator::instance().generate({ROWS, name, RANDOM, "v"});
            const auto info = reverseGetColumnInfo({"v", makeNullable(values.type)}, 1, Field(), false);
            context.addMockTable(
                {"test_db", "typed"},
                {{"k", TiDB::TP::TypeLongLong, false}, {"v", info.tp, nullable}},
                {toVec<Int64>("k", keys), values});
            std::vector<tipb::FieldType> fields(3);
            fields[0].set_tp(TiDB::TypeLongLong);
            fields[1] = columnInfoToFieldType(info);
            fields[2].set_tp(TiDB::TypeLongLong);
            fields[2].set_flag(TiDB::ColumnFlagNotNull | TiDB::ColumnFlagUnsigned);
            const auto request = context.scan("test_db", "typed")
                                     .expand2(
                                         std::vector<MockAstVec>{
                                             {col("k"), col("v"), number(1)},
                                             {col("k"), null(), number(2)},
                                             {null(), null(), number(3)}},
                                         std::vector<String>{"gid"},
                                         fields)
                                     .build(context);
            for (auto & level : *request->mutable_root_executor()->mutable_expand2()->mutable_proj_exprs())
                *level.mutable_exprs(1)->mutable_field_type() = fields[1];
            for (const bool enabled : {false, true})
            {
                SCOPED_TRACE(enabled);
                const auto arm = runArm(request, enabled);
                ASSERT_EQ(arm.blocks.size(), 3U);
                for (size_t level = 0; level < 3; ++level)
                {
                    SCOPED_TRACE(level);
                    const auto & block = arm.blocks[level];
                    ASSERT_EQ(block.rows(), ROWS);
                    if (enabled)
                        EXPECT_TRUE(block.getByPosition(1).type->equals(*makeNullable(values.type)));
                    const auto & k = *block.getByPosition(0).column;
                    const auto & v = *block.getByPosition(1).column;
                    for (size_t row = 0; row < ROWS; ++row)
                    {
                        ASSERT_TRUE(k[row] == (level == 2 ? Field(Null()) : Field(keys[row]))) << row;
                        ASSERT_TRUE(v[row] == (level ? Field(Null()) : (*values.column)[row])) << row;
                    }
                }
            }
        }
}
CATCH

// The older form names grouping sets. Its number counts them from 1.
TEST_F(TiForthExpandTest, NumbersTheGroupingSets)
try
{
    const auto sets = sales()
                          .expand(MockVVecColumnNameVec{
                              MockVecColumnNameVec{MockColumnNameVec{"b"}},
                              MockVecColumnNameVec{MockColumnNameVec{"c"}}})
                          .build(context);
    const auto on = runArm(sets, true).result();
    ASSERT_COLUMNS_EQ_UR(
        createColumns(
            {toVec<Int64>({1, 2, 3, 4, 1, 2, 3, 4}),
             toNullableVec<String>({"x", {}, "zzz", "", {}, {}, {}, {}}),
             toNullableVec<Int64>({{}, {}, {}, {}, 10, 20, {}, 40}),
             toVec<UInt64>({1, 1, 1, 1, 2, 2, 2, 2})}),
        on);
    expectSameRows(sets);

    // TiDB plans one list of columns for each set, and no column of two sets. The
    // native Expand makes such a column NULL on every level and reads only the
    // first list. A level of TiForth keeps every column of its set.
    const auto lists = sales()
                           .expand(MockVVecColumnNameVec{
                               MockVecColumnNameVec{MockColumnNameVec{"a"}, MockColumnNameVec{"b", "c"}},
                               MockVecColumnNameVec{MockColumnNameVec{"a"}},
                               MockVecColumnNameVec{MockColumnNameVec{"c"}}})
                           .build(context);
    ASSERT_COLUMNS_EQ_UR(
        createColumns(
            {toNullableVec<Int64>({1, 2, 3, 4, 1, 2, 3, 4, {}, {}, {}, {}}),
             toNullableVec<String>({"x", {}, "zzz", "", {}, {}, {}, {}, {}, {}, {}, {}}),
             toNullableVec<Int64>({10, 20, {}, 40, {}, {}, {}, {}, 10, 20, {}, 40}),
             toVec<UInt64>({1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3})}),
        runArm(lists, true).result());

    // A column of every set is NULL on no level and stays NOT NULL, as TiDB
    // declares it. The native Expand makes it Nullable.
    const auto always = sales()
                            .expand(MockVVecColumnNameVec{
                                MockVecColumnNameVec{MockColumnNameVec{"a"}},
                                MockVecColumnNameVec{MockColumnNameVec{"a", "b"}}})
                            .build(context);
    EXPECT_EQ(
        plannedTypes(always),
        (Strings{"Int64", DataTypeString::getNullableDefaultName(), "Nullable(Int64)", "UInt64"}));
    ASSERT_COLUMNS_EQ_UR(
        createColumns(
            {toNullableVec<Int64>({1, 2, 3, 4, 1, 2, 3, 4}),
             toNullableVec<String>({{}, {}, {}, {}, "x", {}, "zzz", ""}),
             toNullableVec<Int64>({10, 20, {}, 40, 10, 20, {}, 40}),
             toVec<UInt64>({1, 1, 1, 1, 2, 2, 2, 2})}),
        runArm(always, true).result());

    // The Projection above gives the DAG its schema without a valid Expand.
    const auto refused = [&](const std::function<void(tipb::Expand &)> & change, const String & reason) {
        SCOPED_TRACE(reason);
        const auto request = sales()
                                 .expand(MockVVecColumnNameVec{
                                     MockVecColumnNameVec{MockColumnNameVec{"b"}},
                                     MockVecColumnNameVec{MockColumnNameVec{"c"}}})
                                 .project({col("groupingID")})
                                 .build(context);
        auto * executor = request->mutable_root_executor()->mutable_projection()->mutable_child();
        change(*executor->mutable_expand());
        expectRefused(request, fmt::format("Expand {}: {}", executor->executor_id(), reason));
    };
    refused([](auto & expand) { expand.clear_grouping_sets(); }, "has no level");
    const auto second = [](tipb::Expand & expand) -> tipb::Expr & {
        return *expand.mutable_grouping_sets(1)->mutable_grouping_exprs(0)->mutable_grouping_expr(0);
    };
    refused(
        [&](auto & expand) { second(expand).set_tp(tipb::ScalarFunc); },
        "level 1, grouping column 0: is not a column");
    refused([&](auto & expand) { second(expand).set_val(slotOf(3)); }, "level 1, column 0: reads column 3 of 3");
}
CATCH

// Levels that TiDB does not plan fail the request and say where.
TEST_F(TiForthExpandTest, RefusesOtherLevels)
try
{
    using Change = std::function<void(tipb::Expand2 &)>;
    const auto at = [](tipb::Expand2 & expand, int level, int column) -> tipb::Expr & {
        return *expand.mutable_proj_exprs(level)->mutable_exprs(column);
    };
    const String neither = "is neither a column, NULL nor an unsigned number";
    const std::vector<std::pair<Change, String>> cases{
        {[](auto & expand) { expand.clear_proj_exprs(); }, "has no level"},
        {[](auto & expand) {
             for (auto & level : *expand.mutable_proj_exprs())
                 level.clear_exprs();
         },
         "has no column"},
        {[](auto & expand) { expand.mutable_proj_exprs(1)->mutable_exprs()->RemoveLast(); },
         "level 1: 3 columns, not 4"},
        {[](auto & expand) { expand.clear_generated_output_names(); }, "column 3: has no name"},
        {[&](auto & expand) { at(expand, 1, 0).set_tp(tipb::ScalarFunc); }, "level 1, column 0: " + neither},
        {[&](auto & expand) { at(expand, 2, 3).set_tp(tipb::Int64); }, "level 2, column 3: " + neither},
        {[&](auto & expand) {
             auto & unknown = at(expand, 2, 1);
             unknown.clear_tp();
             unknown.mutable_unknown_fields()->AddVarint(tipb::Expr::kTpFieldNumber, 99999);
         },
         "level 2, column 1: " + neither},
        {[&](auto & expand) { at(expand, 0, 2).set_val(slotOf(3)); }, "level 0, column 2: reads column 3 of 3"},
        {[&](auto & expand) { at(expand, 0, 2).set_val(slotOf(-1)); }, "level 0, column 2: reads column -1 of 3"},
        {[&](auto & expand) { at(expand, 1, 0).set_val(slotOf(2)); },
         "level 1, column 0: is column 2, on another level column 0"},
        {[&](auto & expand) { at(expand, 1, 3) = at(expand, 1, 0); },
         "level 1, column 3: a number on some levels and a column on others"},
        {[&](auto & expand) { at(expand, 1, 3) = at(expand, 1, 1); },
         "column 3: a number on some levels and NULL on others"},
        {[&](auto & expand) { at(expand, 0, 1) = at(expand, 1, 1); }, "column 1: is NULL on every level"},
    };
    for (const auto & [change, reason] : cases)
    {
        SCOPED_TRACE(reason);
        // The Projection above gives the DAG its schema without a valid Expand.
        const auto request = rollup().project({col("gid")}).build(context);
        auto * executor = request->mutable_root_executor()->mutable_projection()->mutable_child();
        change(*executor->mutable_expand2());
        expectRefused(request, fmt::format("Expand {}: {}", executor->executor_id(), reason));
    }
}
CATCH
} // namespace DB::tests
