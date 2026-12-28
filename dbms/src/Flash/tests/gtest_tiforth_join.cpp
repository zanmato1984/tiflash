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

#include <Common/TiFlashException.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <IO/Buffer/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <TestUtils/FunctionTestUtils.h>
#include <TestUtils/TiFlashTestBasic.h>
#include <TiDB/Collation/Collator.h>
#include <TiDB/Schema/TiDB.h>

#include <array>

#include "../../../../tiforth/native/tiflash-bound/JoinPlan.h"

namespace DB::tests
{
namespace
{
using namespace TiForthBound;
using Collation = TiDB::ITiDBCollator;

tipb::FieldType bigint(UInt32 flag = 0)
{
    tipb::FieldType type;
    type.set_tp(TiDB::TypeLongLong);
    type.set_flag(flag);
    type.set_flen(20);
    type.set_collate(-Collation::BINARY);
    return type;
}

tipb::FieldType text(Int32 collate)
{
    tipb::FieldType type;
    type.set_tp(TiDB::TypeVarchar);
    type.set_flen(20);
    type.set_charset("utf8mb4");
    type.set_collate(collate);
    return type;
}

tipb::Expr column(size_t slot, const tipb::FieldType & type = bigint())
{
    tipb::Expr expr;
    expr.set_tp(tipb::ColumnRef);
    WriteBufferFromOwnString out;
    encodeDAGInt64(static_cast<Int64>(slot), out);
    expr.set_val(out.releaseStr());
    *expr.mutable_field_type() = type;
    return expr;
}

tipb::Expr call(tipb::ScalarFuncSig signature, const std::vector<tipb::Expr> & operands, UInt32 flag = 0)
{
    tipb::Expr expr;
    expr.set_tp(tipb::ScalarFunc);
    expr.set_sig(signature);
    *expr.mutable_field_type() = bigint(flag);
    for (const auto & operand : operands)
        *expr.add_children() = operand;
    return expr;
}

tipb::Join joinOf(tipb::JoinType type, Int64 build_child)
{
    tipb::Join join;
    join.set_join_type(type);
    join.set_join_exec_type(tipb::TypeHashJoin);
    join.set_inner_idx(build_child);
    return join;
}

// Go fills in the type of the `=` for both sides.
void addKey(tipb::Join & join, const tipb::Expr & left, const tipb::Expr & right, const tipb::FieldType & compared)
{
    *join.add_left_join_keys() = left;
    *join.add_right_join_keys() = right;
    *join.add_probe_types() = compared;
    *join.add_build_types() = compared;
}
} // namespace

class TiForthJoinTest : public FunctionTest
{
public:
    // Both children have two BIGINT columns and a string.
    static NamesAndTypes child()
    {
        const auto number = makeNullable(std::make_shared<DataTypeInt64>());
        return {{"a", number}, {"b", number}, {"s", makeNullable(std::make_shared<DataTypeString>())}};
    }

    std::variant<JoinPlan, ProgramDecline> bind(const tipb::Join & join, const NamesAndTypes & schema = child())
    {
        Observation audit;
        const JoinInput host = [](size_t, size_t) {
            return BoundFlashResult{};
        };
        return bindJoin(*context, join, schema, schema, host, audit);
    }
    JoinPlan plan(const tipb::Join & join) { return std::get<JoinPlan>(bind(join)); }

protected:
    // A condition binds under the settings of its request.
    void initializeDAGContext() override
    {
        FunctionTest::initializeDAGContext();
        dag_context_ptr->dag_request.dag_request = &request;
    }

private:
    tipb::DAGRequest request;
};

// TiFlash names a join after the side it probes, the plan after its children.
TEST_F(TiForthJoinTest, EveryKindMapsToAModeAndABuildSide)
try
{
    enum Keys
    {
        Equal,
        NullAware,
        None
    };
    struct Case
    {
        tipb::JoinType type;
        Int64 build_child;
        Keys keys;
        BoundFlashJoinMode mode;
        bool build_left;
    };
    const Case cases[] = {
        {tipb::TypeInnerJoin, 0, Equal, BoundFlashInner, true},
        {tipb::TypeInnerJoin, 1, Equal, BoundFlashInner, false},
        {tipb::TypeLeftOuterJoin, 0, Equal, BoundFlashBuildOuter, true},
        {tipb::TypeLeftOuterJoin, 1, Equal, BoundFlashProbeOuter, false},
        {tipb::TypeRightOuterJoin, 0, Equal, BoundFlashProbeOuter, true},
        {tipb::TypeRightOuterJoin, 1, Equal, BoundFlashBuildOuter, false},
        {tipb::TypeFullOuterJoin, 0, Equal, BoundFlashFullOuter, true},
        {tipb::TypeFullOuterJoin, 1, Equal, BoundFlashFullOuter, false},
        {tipb::TypeSemiJoin, 0, Equal, BoundFlashBuildSemi, true},
        {tipb::TypeSemiJoin, 1, Equal, BoundFlashProbeSemi, false},
        {tipb::TypeAntiSemiJoin, 0, Equal, BoundFlashBuildAnti, true},
        {tipb::TypeAntiSemiJoin, 1, Equal, BoundFlashProbeAnti, false},
        {tipb::TypeLeftOuterSemiJoin, 1, Equal, BoundFlashProbeMark, false},
        {tipb::TypeAntiLeftOuterSemiJoin, 1, Equal, BoundFlashProbeAntiMark, false},
        {tipb::TypeAntiSemiJoin, 1, NullAware, BoundFlashProbeAnti, false},
        {tipb::TypeLeftOuterSemiJoin, 1, NullAware, BoundFlashProbeMark, false},
        {tipb::TypeAntiLeftOuterSemiJoin, 1, NullAware, BoundFlashProbeAntiMark, false},
        {tipb::TypeInnerJoin, 0, None, BoundFlashInner, true},
        {tipb::TypeInnerJoin, 1, None, BoundFlashInner, false},
        // Without keys TiFlash builds the side whose rows may lack a partner.
        {tipb::TypeLeftOuterJoin, 0, None, BoundFlashProbeOuter, false},
        {tipb::TypeLeftOuterJoin, 1, None, BoundFlashProbeOuter, false},
        {tipb::TypeRightOuterJoin, 0, None, BoundFlashProbeOuter, true},
        {tipb::TypeRightOuterJoin, 1, None, BoundFlashProbeOuter, true},
        {tipb::TypeSemiJoin, 1, None, BoundFlashProbeSemi, false},
        {tipb::TypeAntiSemiJoin, 1, None, BoundFlashProbeAnti, false},
        {tipb::TypeLeftOuterSemiJoin, 1, None, BoundFlashProbeMark, false},
        {tipb::TypeAntiLeftOuterSemiJoin, 1, None, BoundFlashProbeAntiMark, false},
    };
    for (const auto & expected : cases)
    {
        SCOPED_TRACE(fmt::format(
            "{} builds child {}, keys {}",
            tipb::JoinType_Name(expected.type),
            expected.build_child,
            static_cast<int>(expected.keys)));
        auto join = joinOf(expected.type, expected.build_child);
        if (expected.keys != None)
            addKey(join, column(1), column(0), bigint());
        join.set_is_null_aware_semi_join(expected.keys == NullAware);
        const auto bound = plan(join);
        EXPECT_EQ(bound.mode, expected.mode);
        EXPECT_EQ(bound.build_left, expected.build_left);
        EXPECT_FALSE(bound.left_filter || bound.right_filter || bound.pairs);
        ASSERT_EQ(bound.keys.size(), expected.keys == None ? 0U : 1U);
        if (expected.keys != None)
        {
            EXPECT_EQ(bound.keys[0].left, 1U);
            EXPECT_EQ(bound.keys[0].right, 0U);
            EXPECT_EQ(bound.keys[0].equality, expected.keys == NullAware ? BoundFlashIn : BoundFlashEqual);
        }
    }
}
CATCH

TEST_F(TiForthJoinTest, AKeyComparesUnderTheCollationOfItsEquality)
try
{
    auto join = joinOf(tipb::TypeInnerJoin, 1);
    const auto general = text(-Collation::UTF8MB4_GENERAL_CI);
    addKey(join, column(2, text(-Collation::UTF8MB4_BIN)), column(2, general), general);
    addKey(join, column(0, bigint(TiDB::ColumnFlagNotNull)), column(1), bigint());
    join.add_is_null_eq(false);
    join.add_is_null_eq(true);
    const auto bound = plan(join);
    ASSERT_EQ(bound.keys.size(), 2U);
    EXPECT_EQ(bound.keys[0].collate, -Collation::UTF8MB4_GENERAL_CI);
    EXPECT_EQ(bound.keys[0].equality, BoundFlashEqual);
    EXPECT_EQ(bound.keys[1].equality, BoundFlashNullSafe);

    // A child states its columns once each, in the order of the page.
    const auto & [left, right] = bound.key_reads;
    EXPECT_EQ(left.slots, (std::vector<size_t>{0, 2}));
    EXPECT_EQ(right.slots, (std::vector<size_t>{1, 2}));
    ASSERT_EQ(left.fields.size(), 2U);
    EXPECT_EQ(left.fields[1].collate, -Collation::UTF8MB4_BIN);
    // The column itself can hold a NULL, whatever the key says.
    EXPECT_EQ(left.fields[0].flags & TiDB::ColumnFlagNotNull, 0);

    join.clear_probe_types();
    join.clear_build_types();
    EXPECT_EQ(plan(join).keys[0].collate, Collation::BINARY);
}
CATCH

TEST_F(TiForthJoinTest, ConditionsReadTheColumnsOfBothChildrenInOrder)
try
{
    auto join = joinOf(tipb::TypeAntiLeftOuterSemiJoin, 1);
    addKey(join, column(0), column(0), bigint());
    *join.add_left_conditions() = call(tipb::GTInt, {column(1), column(0)});
    *join.add_right_conditions() = call(tipb::LTInt, {column(1), column(1)});
    // The columns 1, 3 and 4 are b of the left child, a and b of the right one.
    *join.add_other_conditions() = call(tipb::LTInt, {column(4), column(1)});
    *join.add_other_eq_conditions_from_in() = call(tipb::EQInt, {column(1), column(3)});
    const auto bound = plan(join);
    ASSERT_TRUE(bound.left_filter && bound.right_filter && bound.pairs);
    EXPECT_EQ(bound.left_filter->reads.slots, (std::vector<size_t>{0, 1}));
    EXPECT_EQ(bound.right_filter->reads.slots, (std::vector<size_t>{1}));
    EXPECT_EQ(bound.pairs->reads.slots, (std::vector<size_t>{1, 3, 4}));
    EXPECT_EQ(bound.in_equalities, 1U);
}
CATCH

// The reasons are those of a Selection with the same condition.
TEST_F(TiForthJoinTest, AConditionTiForthLacksKeepsTheJoinNative)
try
{
    // TiDB declares the sum of two signed operands signed.
    const auto unsupported = call(tipb::PlusInt, {column(0), column(1)}, TiDB::ColumnFlagUnsigned);
    auto keyed = joinOf(tipb::TypeInnerJoin, 1);
    addKey(keyed, column(0), column(0), bigint());
    std::array<tipb::Join, 3> joins{keyed, keyed, keyed};
    *joins[0].add_left_conditions() = unsupported;
    *joins[1].add_right_conditions() = unsupported;
    *joins[2].add_other_conditions() = unsupported;
    for (const auto & join : joins)
    {
        const auto bound = bind(join);
        ASSERT_TRUE(std::holds_alternative<ProgramDecline>(bound));
        EXPECT_STREQ(std::get<ProgramDecline>(bound).inventory, "F11");
    }
}
CATCH

// The string column declared as a number. TiDB sends no such condition, but it
// does not check the types of the keys of NOT IN.
TEST_F(TiForthJoinTest, AColumnThatIsNotStoredAsDeclared)
try
{
    auto keyed = joinOf(tipb::TypeInnerJoin, 1);
    addKey(keyed, column(2), column(2), bigint());
    const auto bound = bind(keyed);
    ASSERT_TRUE(std::holds_alternative<ProgramDecline>(bound));
    EXPECT_STREQ(std::get<ProgramDecline>(bound).inventory, "F27");

    auto conditional = joinOf(tipb::TypeInnerJoin, 1);
    addKey(conditional, column(0), column(0), bigint());
    *conditional.add_other_conditions() = call(tipb::GTInt, {column(2), column(0)});
    EXPECT_THROW(bind(conditional), TiFlashException);
}
CATCH

// TiDB compares ENUMs by name and sends TiFlash those of a NOT IN.
TEST_F(TiForthJoinTest, AnEnumIsNoKey)
try
{
    auto member = text(-Collation::UTF8MB4_BIN);
    member.set_tp(TiDB::TypeEnum);
    member.add_elems("x");
    auto join = joinOf(tipb::TypeAntiSemiJoin, 1);
    join.set_is_null_aware_semi_join(true);
    addKey(join, column(0, member), column(0, member), member);
    const auto bound = bind(join, {{"e", std::make_shared<DataTypeEnum16>(DataTypeEnum16::Values{{"x", 1}})}});
    ASSERT_TRUE(std::holds_alternative<ProgramDecline>(bound));
    EXPECT_STREQ(std::get<ProgramDecline>(bound).inventory, "F27");
}
CATCH

TEST_F(TiForthJoinTest, AMalformedJoinFailsTheRequest)
{
    auto keyed = joinOf(tipb::TypeInnerJoin, 1);
    addKey(keyed, column(0), column(0), bigint());

    auto unknown_child = keyed;
    unknown_child.set_inner_idx(2);
    EXPECT_THROW(bind(unknown_child), TiFlashException);

    auto one_sided = keyed;
    one_sided.clear_right_join_keys();
    EXPECT_THROW(bind(one_sided), TiFlashException);

    auto computed = joinOf(tipb::TypeInnerJoin, 1);
    addKey(computed, call(tipb::PlusInt, {column(0), column(1)}), column(0), bigint());
    EXPECT_THROW(bind(computed), TiFlashException);

    // An IN has a key, and its probed side is the left one.
    auto null_aware = joinOf(tipb::TypeAntiSemiJoin, 1);
    null_aware.set_is_null_aware_semi_join(true);
    EXPECT_THROW(bind(null_aware), TiFlashException);
    addKey(null_aware, column(0), column(0), bigint());
    null_aware.set_inner_idx(0);
    EXPECT_THROW(bind(null_aware), TiFlashException);

    auto full = joinOf(tipb::TypeFullOuterJoin, 1);
    EXPECT_THROW(bind(full), TiFlashException);
}
} // namespace DB::tests
