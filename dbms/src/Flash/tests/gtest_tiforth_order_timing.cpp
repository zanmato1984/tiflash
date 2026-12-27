// Temporary: TopN, Sort and Window, TiForth against TiFlash. Not for a merge.
#include <Flash/Coprocessor/DAGContext.h>
#include <Interpreters/ProcessList.h>

#include <chrono>

#include "TiForthExecutorTest.h"

namespace DB::tests
{
class TiForthOrderTiming : public TiForthExecutorTest
{
public:
    static void signedKeys(google::protobuf::RepeatedPtrField<tipb::ByItem> * keys)
    {
        for (auto & item : *keys)
        {
            auto * type = item.mutable_expr()->mutable_field_type();
            type->set_flag(type->flag() & ~static_cast<UInt32>(TiDB::ColumnFlagUnsigned));
            if (type->tp() == TiDB::TypeString)
                type->set_collate(-TiDB::ITiDBCollator::UTF8MB4_BIN);
        }
    }

    // The request as TiDB sends it.
    static std::shared_ptr<tipb::DAGRequest> asTiDB(std::shared_ptr<tipb::DAGRequest> request)
    {
        auto * executor = request->mutable_root_executor();
        while (!executor->has_tbl_scan() && !executor->has_exchange_receiver())
            if (executor->has_topn())
            {
                signedKeys(executor->mutable_topn()->mutable_order_by());
                executor = executor->mutable_topn()->mutable_child();
            }
            else if (executor->has_sort())
            {
                signedKeys(executor->mutable_sort()->mutable_byitems());
                executor = executor->mutable_sort()->mutable_child();
            }
            else if (executor->has_window())
            {
                signedKeys(executor->mutable_window()->mutable_partition_by());
                signedKeys(executor->mutable_window()->mutable_order_by());
                executor = executor->mutable_window()->mutable_child();
            }
            else
                throw Exception("asTiDB does not know an executor of this request");
        if (executor->has_tbl_scan())
            for (auto & column : *executor->mutable_tbl_scan()->mutable_columns())
                if (column.tp() == TiDB::TypeString)
                    column.set_collation(-TiDB::ITiDBCollator::UTF8MB4_BIN);
        return request;
    }

    struct Took
    {
        double ms = 0, peak = 0;
        size_t rows = 0;
        String failure;
    };
    Took once(const std::shared_ptr<tipb::DAGRequest> & plan, bool on, size_t lanes, size_t limit)
    {
        context.context->setSetting("tiforth_enabled", Field(UInt64(on)));
        context.context->setSetting("max_memory_usage", Field(UInt64(limit)));
        context.context->setSetting("auto_memory_revoke_trigger_threshold", Field(limit ? 0.7 : 0.0));
        DAGContext dag(*plan, "timing", lanes);
        TiFlashTestEnv::setUpTestContext(*context.context, &dag, context.mockStorage(), TestType::EXECUTOR_TEST);
        Took took;
        std::mutex mutex;
        const auto start = std::chrono::steady_clock::now();
        MemoryTrackerPtr tracker;
        try
        {
            auto executor = queryExecute(*context.context, false);
            tracker = context.context->getProcessListElement()->getMemoryTrackerPtr();
            executor
                ->execute([&](const Block & block) {
                    std::lock_guard lock(mutex);
                    took.rows += block.rows();
                })
                .verify();
            took.ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
        }
        catch (const Exception & e)
        {
            took.failure = e.message().substr(0, 100);
        }
        took.peak = tracker ? tracker->getPeak() / 1048576.0 : 0;
        return took;
    }
};

TEST_F(TiForthOrderTiming, All)
try
{
    constexpr size_t count = 2'000'000;
    std::vector<std::optional<Int64>> p(count), o(count), v(count);
    std::vector<std::optional<String>> s(count);
    for (size_t row = 0; row < count; ++row)
    {
        o[row] = (row * 7919) % count;
        p[row] = (row * 104729) % 2000;
        v[row] = row % 1000;
        s[row] = fmt::format("{:012}", (row * 15485863) % count);
    }
    const ColumnsWithTypeAndName columns{
        toNullableVec<Int64>("p", p),
        toNullableVec<Int64>("o", o),
        toNullableVec<Int64>("v", v),
        toNullableVec<String>("s", s)};
    const MockColumnInfoVec schema{
        {"p", TiDB::TP::TypeLongLong},
        {"o", TiDB::TP::TypeLongLong},
        {"v", TiDB::TP::TypeLongLong},
        {"s", TiDB::TP::TypeString}};
    context.addMockTable({"test_db", "many"}, schema, columns);
    constexpr size_t many = 8;
    context.addExchangeReceiver("many", schema, columns, many, {{"p", TiDB::TP::TypeLongLong}});
    const auto scan = [&] {
        return context.scan("test_db", "many");
    };
    using Bound = mock::MockWindowFrameBound;
    const auto between = [](tipb::WindowFrameType type, const Bound & start, const Bound & end) {
        MockWindowFrame frame;
        frame.type = type;
        frame.start = start;
        frame.end = end;
        return frame;
    };
    using enum tipb::WindowBoundType;
    using enum tipb::WindowFrameType;
    const auto windowed = [&](DAGRequestBuilder input, MockAstVec functions, MockWindowFrame frame, size_t streams) {
        return input.sort({{"p", false}, {"o", false}}, true, streams)
            .window(functions, {{"o", false}}, {{"p", false}}, frame, streams);
    };
    struct Case
    {
        String name;
        std::shared_ptr<tipb::DAGRequest> plan;
        std::vector<size_t> lanes;
    };
    const auto number = MockAstVec{RowNumber()};
    const auto aggregates = MockAstVec{Count(col("v")), MaxForWindow(col("v"))};
    std::vector<Case> cases{
        {"topn-100", asTiDB(scan().topN("o", true, 100).build(context)), {1, many}},
        {"topn-100-string", asTiDB(scan().topN("s", true, 100).build(context)), {1, many}},
        {"topn-100000", asTiDB(scan().topN("o", true, 100000).build(context)), {1, many}},
        {"row-number-all",
         asTiDB(scan().window(RowNumber(), MockOrderByItemVec{}, MockPartitionByItemVec{}, buildDefaultRowsFrame()).build(context)),
         {1, many}},
        {"row-number", asTiDB(windowed(scan(), number, buildDefaultRowsFrame(), 0).build(context)), {1, many}},
        {"lead", asTiDB(windowed(scan(), {Lead1(col("v"))}, MockWindowFrame{}, 0).build(context)), {1}},
        {"running-aggregates",
         asTiDB(windowed(scan(), aggregates, between(Rows, {Preceding, true, 0}, {CurrentRow, false, 0}), 0).build(context)),
         {1}},
        {"sliding-aggregates",
         asTiDB(windowed(scan(), aggregates, between(Rows, {Preceding, false, 10}, {Following, false, 10}), 0).build(context)),
         {1}},
        {"fine-row-number", asTiDB(windowed(context.receive("many", many), number, buildDefaultRowsFrame(), many).build(context)), {many}},
        {"fine-running-aggregates",
         asTiDB(windowed(context.receive("many", many), aggregates, between(Rows, {Preceding, true, 0}, {CurrentRow, false, 0}), many).build(context)),
         {many}},
    };
    context.context->setSetting("max_block_size", Field(UInt64(65409)));
    const char * only = std::getenv("TM_CASE");
    const int rounds = std::getenv("TM_ROUNDS") ? std::stoi(std::getenv("TM_ROUNDS")) : 7;
    std::vector<size_t> limits{0};
    if (std::getenv("TM_LIMIT"))
        limits.push_back(std::stoul(std::getenv("TM_LIMIT")) << 20);
    for (const auto & [name, plan, all_lanes] : cases)
    {
        if (only && name.find(only) == String::npos)
            continue;
        for (const size_t lanes : all_lanes)
            for (const size_t limit : limits)
            {
                std::vector<double> ms[2];
                Took last[2];
                for (int round = 0; round < rounds; ++round)
                    for (const int on : {round % 2, 1 - round % 2})
                    {
                        last[on] = once(plan, on, lanes, limit);
                        if (last[on].failure.empty() && round)
                            ms[on].push_back(last[on].ms);
                    }
                double median[2]{};
                for (const int on : {0, 1})
                {
                    std::sort(ms[on].begin(), ms[on].end());
                    median[on] = ms[on].empty() ? 0 : ms[on][ms[on].size() / 2];
                }
                std::cout << fmt::format(
                    "TIMING {:26} lanes={} limit={:4} native {:8.1f}ms {:7.1f}MiB  tiforth {:8.1f}ms {:7.1f}MiB  time x{:.2f} memory x{:.2f} rows {} {} {} {}\n",
                    name,
                    lanes,
                    limit >> 20,
                    median[0],
                    last[0].peak,
                    median[1],
                    last[1].peak,
                    median[0] ? median[1] / median[0] : 0,
                    last[0].peak ? last[1].peak / last[0].peak : 0,
                    last[0].rows,
                    last[1].rows,
                    last[0].failure,
                    last[1].failure)
                          << std::flush;
            }
    }
}
CATCH
} // namespace DB::tests
