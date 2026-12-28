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

#pragma once

// BoundPlan.h must precede the `eq` macro that TestUtils/mockExecutor.h defines.
// clang-format off
#include "../../../../tiforth/native/tiflash-bound/BoundPlan.h"
// clang-format on

#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/executeQuery.h>
#include <Interpreters/Context.h>
#include <TestUtils/ExecutorTestUtils.h>
#include <TestUtils/mockExecutor.h>
#include <TiDB/Schema/TiDB.h>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-parameter"
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#pragma GCC diagnostic pop

#include <ext/scope_guard.h>
#include <map>

namespace DB::tests
{
// Runs a request with TiForth and without it.
class TiForthExecutorTest : public ExecutorTest
{
public:
    static constexpr size_t WHOLE_BLOCK = 65536;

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

    // Go declares a comparison, and BIGINT arithmetic over signed operands, as
    // signed BIGINT, where the mock declares every such call UNSIGNED.
    static std::shared_ptr<tipb::DAGRequest> likeTiDB(std::shared_ptr<tipb::DAGRequest> request)
    {
        likeTiDB(*request->mutable_root_executor());
        return request;
    }

    struct Arm
    {
        Blocks blocks;
        std::map<String, String> engines, folded_into;
        // What each executor reports to TiDB's EXPLAIN ANALYZE.
        std::map<String, size_t> rows;
        std::map<String, JoinProfileInfoPtr> joins;

        ColumnsWithTypeAndName result() const { return vstackBlocks(Blocks(blocks)).getColumnsWithTypeAndName(); }
        size_t count() const
        {
            size_t all = 0;
            for (const auto & block : blocks)
                all += block.rows();
            return all;
        }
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
        for (const auto & [id, join] : dag.getJoinExecuteInfoMap())
            arm.joins[id] = join.join_profile_info;
        std::lock_guard lock(probe.mutex);
        for (const auto & line : probe.records)
        {
            const auto record = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
            if (!record->has("engine"))
                continue;
            const auto id = record->getValue<String>("plan_id");
            arm.engines[id] = record->getValue<String>("engine");
            if (record->has("folded_into"))
                arm.folded_into[id] = record->getValue<String>("folded_into");
        }
        return arm;
    }

    // TiForth runs every executor. The final projection TiFlash adds for its
    // client stays native.
    static void expectTiForth(const Arm & arm)
    {
        for (const auto & [id, engine] : arm.engines)
            if (!id.ends_with(":final_projection"))
                EXPECT_NE(engine, "native") << id;
    }

    // Both arms hand on the same rows.
    void expectSameRows(
        const std::shared_ptr<tipb::DAGRequest> & request,
        const std::vector<size_t> & block_sizes = {1, 2, WHOLE_BLOCK})
    {
        for (const size_t lanes : {1, 10})
            for (const size_t block_size : block_sizes)
            {
                SCOPED_TRACE(fmt::format("lanes={} block_size={}", lanes, block_size));
                const auto off = runArm(request, false, lanes, block_size);
                const auto on = runArm(request, true, lanes, block_size);
                ASSERT_COLUMNS_EQ_UR(off.result(), on.result());
                EXPECT_EQ(on.rows, off.rows);
                expectTiForth(on);
            }
    }

private:
    template <typename Exprs>
    static void signedCalls(Exprs * exprs)
    {
        for (auto & expr : *exprs)
        {
            if (expr.tp() != tipb::ExprType::ScalarFunc)
                continue;
            expr.mutable_field_type()->set_flag(
                expr.field_type().flag() & ~static_cast<UInt32>(TiDB::ColumnFlagUnsigned));
            signedCalls(expr.mutable_children());
        }
    }
    static void likeTiDB(tipb::Executor & executor)
    {
        if (executor.has_selection())
        {
            signedCalls(executor.mutable_selection()->mutable_conditions());
            likeTiDB(*executor.mutable_selection()->mutable_child());
        }
        else if (executor.has_projection())
        {
            signedCalls(executor.mutable_projection()->mutable_exprs());
            likeTiDB(*executor.mutable_projection()->mutable_child());
        }
        else if (executor.has_join())
        {
            auto & join = *executor.mutable_join();
            for (auto * conditions :
                 {join.mutable_left_conditions(),
                  join.mutable_right_conditions(),
                  join.mutable_other_conditions(),
                  join.mutable_other_eq_conditions_from_in()})
                signedCalls(conditions);
            for (auto & child : *join.mutable_children())
                likeTiDB(child);
        }
        else if (executor.has_limit())
            likeTiDB(*executor.mutable_limit()->mutable_child());
        else if (executor.has_aggregation())
            likeTiDB(*executor.mutable_aggregation()->mutable_child());
        else if (executor.has_expand2())
            likeTiDB(*executor.mutable_expand2()->mutable_child());
        else if (!executor.has_tbl_scan() && !executor.has_exchange_receiver())
            throw Exception("likeTiDB does not know an executor of this request");
    }

    UInt64 was_enabled = 0, was_receipt = 0;
};
} // namespace DB::tests
