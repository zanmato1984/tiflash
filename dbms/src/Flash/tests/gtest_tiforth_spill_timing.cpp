// Temporary: spilling on demand, TiForth against TiFlash. Not for a merge.
#include <Flash/Coprocessor/DAGContext.h>
#include <Interpreters/ProcessList.h>
#include <Poco/File.h>

#include <chrono>

#include "TiForthExecutorTest.h"

namespace DB::tests
{
class TiForthSpillTiming : public TiForthExecutorTest
{
public:
    static void SetUpTestCase()
    {
        ExecutorTest::SetUpTestCase();
    }
    struct Took
    {
        double ms = 0;
        double peak = 0;
        String failure;
        ColumnsWithTypeAndName result;
    };
    Took once(const std::shared_ptr<tipb::DAGRequest> & plan, bool on, size_t lanes, size_t limit)
    {
        context.context->setSetting("tiforth_enabled", Field(UInt64(on)));
        context.context->setSetting("max_memory_usage", Field(UInt64(limit)));
        context.context->setSetting("auto_memory_revoke_trigger_threshold", Field(limit ? 0.7 : 0.0));
        DAGContext dag(*plan, "timing", lanes);
        TiFlashTestEnv::setUpTestContext(*context.context, &dag, context.mockStorage(), TestType::EXECUTOR_TEST);
        Took took;
        Blocks blocks;
        const auto start = std::chrono::steady_clock::now();
        MemoryTrackerPtr tracker;
        try
        {
            auto executor = queryExecute(*context.context, false);
            tracker = context.context->getProcessListElement()->getMemoryTrackerPtr();
            executor->execute([&](const Block & block) { blocks.push_back(block); }).verify();
            took.ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
            took.result = vstackBlocks(std::move(blocks)).getColumnsWithTypeAndName();
        }
        catch (const Exception & e)
        {
            took.failure = e.message().substr(0, 60);
        }
        took.peak = tracker ? tracker->getPeak() / 1048576.0 : 0;
        return took;
    }
};

TEST_F(TiForthSpillTiming, All)
try
{
    constexpr size_t count = 2'000'000;
    std::vector<std::optional<Int64>> keys(count), values(count);
    for (size_t row = 0; row < count; ++row)
    {
        keys[row] = (row * 7919) % count;
        values[row] = row % 1000;
    }
    std::vector<std::optional<Int64>> some(count);
    for (size_t row = 0; row < count; ++row)
        some[row] = (row * 7919) % 20000 * 1'000'003;
    context.addMockTable(
        {"test_db", "build"},
        {{"a", TiDB::TP::TypeLongLong}, {"b", TiDB::TP::TypeLongLong}, {"c", TiDB::TP::TypeLongLong}},
        {toNullableVec<Int64>("a", keys), toNullableVec<Int64>("b", values), toNullableVec<Int64>("c", some)});
    context.addMockTable(
        {"test_db", "probe"},
        {{"a", TiDB::TP::TypeLongLong}, {"p", TiDB::TP::TypeLongLong}},
        {toNullableVec<Int64>("a", keys), toNullableVec<Int64>("p", values)});
    const auto groups = Count(col("b"));
    const auto largest = Max(col("b"));
    // Each group once, 100 rows of each, and 1000 groups in all.
    const auto grouped = [&](const String & key) {
        return context.scan("test_db", "build")
            .aggregation({groups, largest}, {col(key)})
            .aggregation({Count(col(groups->getColumnName())), Max(col(largest->getColumnName()))}, {})
            .build(context);
    };
    const std::vector<std::pair<String, std::shared_ptr<tipb::DAGRequest>>> plans{
        {"agg-unique", grouped("a")},
        {"agg-20000", grouped("c")},
        {"agg-1000", grouped("b")},
        {"join",
         likeTiDB(context.scan("test_db", "probe")
                      .join(context.scan("test_db", "build"), tipb::JoinType::TypeInnerJoin, {col("a")})
                      .aggregation({Count(col("p")), Max(col("b"))}, {})
                      .build(context))}};
    context.context->setSetting("max_block_size", Field(UInt64(65536)));
    // One case again and again, for a profile.
    if (const char * only = std::getenv("TM_CASE"))
    {
        const size_t lanes = std::stoul(std::getenv("TM_LANES")), limit = std::stoul(std::getenv("TM_LIMIT")) << 20;
        for (const auto & [name, plan] : plans)
            if (name == only)
                for (const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(12);
                     std::chrono::steady_clock::now() < end;)
                    ASSERT_EQ(once(plan, std::getenv("TM_ON") != nullptr, lanes, limit).failure, "");
        return;
    }
    for (const auto & [name, plan] : plans)
        for (const size_t lanes : {1, 4})
            for (const size_t limit : {size_t(0), size_t(4) << 30, size_t(256) << 20, size_t(192) << 20})
            {
                std::vector<double> ms[2];
                Took last[2];
                for (int round = 0; round < 7; ++round)
                    for (const int on : {round % 2, 1 - round % 2})
                    {
                        last[on] = once(plan, on, lanes, limit);
                        if (last[on].failure.empty() && round)
                            ms[on].push_back(last[on].ms);
                    }
                for (const int on : {0, 1})
                {
                    std::sort(ms[on].begin(), ms[on].end());
                    std::cout << fmt::format(
                        "TIMING {} lanes={} limit={}MiB {} median={:.1f}ms min={:.1f}ms peak={:.1f}MiB runs={} {}\n",
                        name,
                        lanes,
                        limit >> 20,
                        on ? "tiforth" : "native ",
                        ms[on].empty() ? 0 : ms[on][ms[on].size() / 2],
                        ms[on].empty() ? 0 : ms[on].front(),
                        last[on].peak,
                        ms[on].size(),
                        last[on].failure);
                }
                if (last[0].failure.empty() && last[1].failure.empty())
                    ASSERT_COLUMNS_EQ_UR(last[0].result, last[1].result);
            }
}
CATCH
} // namespace DB::tests
