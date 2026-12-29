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

#include <Interpreters/ProcessList.h>

#include <algorithm>
#include <chrono>
#include <iostream>
#include <sstream>

namespace DB::tests
{
namespace
{
// The comma-separated numbers of an environment variable.
std::vector<size_t> numbers(const char * name, std::vector<size_t> otherwise)
{
    const char * text = std::getenv(name);
    if (!text)
        return otherwise;
    std::vector<size_t> found;
    std::istringstream list(text);
    for (String number; std::getline(list, number, ',');)
        found.push_back(std::stoul(number));
    return found;
}
} // namespace

// Times TiForth and TiFlash on the same requests, in turn and in one process.
class TiForthTimingTest : public TiForthExecutorTest
{
public:
    static constexpr size_t ROWS = 2'000'000;

    void SetUp() override
    {
        TiForthExecutorTest::SetUp();
        const auto & settings = context.context->getSettingsRef();
        was_limit = settings.max_memory_usage.toString();
        was_threshold = settings.auto_memory_revoke_trigger_threshold.toString();
    }
    void TearDown() override
    {
        context.context->setSetting("max_memory_usage", was_limit);
        context.context->setSetting("auto_memory_revoke_trigger_threshold", was_threshold);
        TiForthExecutorTest::TearDown();
    }

    struct Run
    {
        double ms = 0;
        double peak_mib = 0;
        String failure;
        ColumnsWithTypeAndName result;
    };

    // The route receipt stays off: it costs time.
    Run run(const std::shared_ptr<tipb::DAGRequest> & request, bool enabled, size_t lanes, size_t limit)
    {
        context.context->setSetting("tiforth_enabled", Field(UInt64(enabled)));
        context.context->setSetting("tiforth_route_receipt", Field(UInt64(0)));
        context.context->setSetting("max_block_size", Field(UInt64(WHOLE_BLOCK)));
        limitMemory(limit, limit ? 0.7 : 0);
        DAGContext dag(*request, "timing", lanes);
        TiFlashTestEnv::setUpTestContext(*context.context, &dag, context.mockStorage(), TestType::EXECUTOR_TEST);
        Run run;
        Blocks blocks;
        MemoryTrackerPtr tracker;
        try
        {
            const auto start = std::chrono::steady_clock::now();
            auto executor = queryExecute(*context.context, /*internal=*/false);
            tracker = context.context->getProcessListElement()->getMemoryTrackerPtr();
            executor->execute([&](const Block & block) { blocks.push_back(block); }).verify();
            run.ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
            run.result = vstackBlocks(std::move(blocks)).getColumnsWithTypeAndName();
        }
        catch (const Exception & e)
        {
            run.failure = e.message();
        }
        if (tracker)
            run.peak_mib = static_cast<double>(tracker->getPeak()) / (1 << 20);
        return run;
    }

private:
    // TiFlash asks the query to spill at `threshold` of the limit.
    void limitMemory(UInt64 bytes, double threshold)
    {
        context.context->setSetting("max_memory_usage", Field(bytes));
        context.context->setSetting("auto_memory_revoke_trigger_threshold", Field(threshold));
    }

    String was_limit;
    String was_threshold;
};

// TIFORTH_TIMING_CASES, _LANES, _LIMITS_MIB and _ROUNDS select what runs.
TEST_F(TiForthTimingTest, DISABLED_AggregationAndJoin)
try
{
    const auto lanes = numbers("TIFORTH_TIMING_LANES", {1, 4});
    const auto limits = numbers("TIFORTH_TIMING_LIMITS_MIB", {0, 256});
    const auto rounds = numbers("TIFORTH_TIMING_ROUNDS", {6}).at(0);
    ASSERT_TRUE(rounds > 0);
    const char * chosen = std::getenv("TIFORTH_TIMING_CASES");

    std::vector<std::optional<Int64>> unique(ROWS), few(ROWS), some(ROWS);
    for (size_t row = 0; row < ROWS; ++row)
    {
        unique[row] = (row * 7919) % ROWS;
        few[row] = row % 1000;
        some[row] = (row * 7919) % 20000 * 1'000'003;
    }
    const auto bigint = TiDB::TP::TypeLongLong;
    context.addMockTable(
        {"timing", "build"},
        {{"unique", bigint}, {"few", bigint}, {"some", bigint}},
        {toNullableVec<Int64>("unique", unique), toNullableVec<Int64>("few", few), toNullableVec<Int64>("some", some)});
    context.addMockTable(
        {"timing", "probe"},
        {{"unique", bigint}, {"value", bigint}},
        {toNullableVec<Int64>("unique", unique), toNullableVec<Int64>("value", few)});

    // An outer aggregation keeps the result to one row.
    const auto grouped = [&](const String & key) {
        const auto rows = Count(col("few"));
        const auto largest = Max(col("few"));
        return context.scan("timing", "build")
            .aggregation({rows, largest}, {col(key)})
            .aggregation({Count(col(rows->getColumnName())), Max(col(largest->getColumnName()))}, {})
            .build(context);
    };
    const std::vector<std::pair<String, std::shared_ptr<tipb::DAGRequest>>> cases{
        {"agg-1000-groups", grouped("few")},
        {"agg-20000-groups", grouped("some")},
        {"agg-unique", grouped("unique")},
        {"join",
         likeTiDB(context.scan("timing", "probe")
                      .join(context.scan("timing", "build"), tipb::JoinType::TypeInnerJoin, {col("unique")})
                      .aggregation({Count(col("value")), Max(col("few"))}, {})
                      .build(context))}};

    size_t timed = 0;
    for (const auto & [name, request] : cases)
    {
        if (chosen && ("," + String(chosen) + ",").find("," + name + ",") == String::npos)
            continue;
        ++timed;
        for (const auto lane_count : lanes)
            for (const auto limit : limits)
            {
                SCOPED_TRACE(fmt::format("{} lanes={} limit={}MiB", name, lane_count, limit));
                std::vector<double> times[2];
                Run last[2];
                // Round 0 warms up. The arms take turns to go first.
                for (size_t round = 0; round <= rounds; ++round)
                    for (const size_t on : {round % 2, 1 - round % 2})
                    {
                        last[on] = run(request, on, lane_count, limit << 20);
                        if (round && last[on].failure.empty())
                            times[on].push_back(last[on].ms);
                    }
                for (const size_t on : {0, 1})
                {
                    auto & sorted = times[on];
                    std::sort(sorted.begin(), sorted.end());
                    std::cout << fmt::format(
                        "TIMING {} lanes={} limit={}MiB {} median={:.1f}ms min={:.1f}ms "
                        "peak={:.1f}MiB runs={} {}\n",
                        name,
                        lane_count,
                        limit,
                        on ? "tiforth" : "native",
                        sorted.empty() ? 0 : sorted[sorted.size() / 2],
                        sorted.empty() ? 0 : sorted.front(),
                        last[on].peak_mib,
                        sorted.size(),
                        last[on].failure);
                }
                if (last[0].failure.empty() && last[1].failure.empty())
                    ASSERT_COLUMNS_EQ_UR(last[0].result, last[1].result);
            }
    }
    ASSERT_TRUE(timed > 0) << "TIFORTH_TIMING_CASES names no case";
}
CATCH
} // namespace DB::tests
