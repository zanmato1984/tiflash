#include <chrono>
#include <condition_variable>
#include <future>
#include <set>

#include "ConcurrentLocate.h"
#include "LocateFixture.h"

namespace DB::tests
{
namespace
{
class PlannedQueries
{
public:
    size_t waitUntilAllPlanned(const MemoryTracker * account = nullptr)
    {
        std::unique_lock lock(mutex);
        if (account)
            accounts.insert(account);
        ++ready;
        changed.notify_all();
        if (!changed.wait_for(lock, std::chrono::seconds(30), [&] { return ready == 5; }))
            throw std::runtime_error("five PipelineExecutors did not open together");
        return accounts.size();
    }
    size_t ready = 0;

private:
    std::set<const MemoryTracker *> accounts;
    std::mutex mutex;
    std::condition_variable changed;
};
} // namespace

class TiForthConcurrentLocateTest : public LocateFixture
{
protected:
    HostResult::Ptr executeOne(
        Context & query,
        const tipb::DAGRequest & request,
        const TiForthProjectionPipeline::Table & table,
        const String & hex,
        bool enabled,
        PlannedQueries & planned,
        PlannedQueries & bound)
    {
        using namespace TiForthProjectionPipeline;
        TiForthProjectionPipeline::Run run(query, table, enabled, true);
        LocateQueryControl control(nullptr);
        size_t fragments_bound = 0;
        bool bound_before_execution = false;
        size_t live_accounts = 0;
        ConcurrentLocateRegistration registration(run, control, [&] {
            fragments_bound = run.audit->fragments;
            require(
                run.exec && fragments_bound == size_t(enabled) && run.audit->bp.pipe_calls == 0,
                "LOCATE route did not bind before its first input page");
            bound_before_execution = true;
            const auto & process = query.getProcessListElement();
            require(process != nullptr, "Pipeline query has no process-list entry");
            auto account = process->getMemoryTrackerPtr();
            require(account != nullptr, "Pipeline query did not own its process-list memory tracker");
            live_accounts = bound.waitUntilAllPlanned(account.get());
        });
        size_t fragments_at_open = 0;
        auto observed = runPipeline(
            query,
            request,
            {},
            {},
            nullptr,
            1,
            [&](const Block &) {
                fragments_at_open = run.audit->fragments;
                planned.waitUntilAllPlanned();
            },
            true);
        const auto & audit = *run.audit;
        size_t native = 0;
        for (const auto & event : *run.events)
        {
            const auto entry = event.extract<HostResult::Ptr>();
            native += entry->getValue<String>("op") == "ExpressionTransformOp"
                && entry->getValue<String>("action") == "prefix";
        }
        require(native == (enabled ? 0 : 2) && audit.fragments == size_t(enabled), "wrong query-specific root");
        require(
            audit.bp.pipe_calls == size_t(enabled) && audit.source_eof == size_t(enabled),
            "wrong query-specific BP lifecycle");
        require(
            control.literal_releases.load() == size_t(enabled) && audit.input_releases.load() == size_t(enabled)
                && audit.bridge_releases.load() == size_t(enabled) && audit.grants.load() == audit.releases.load(),
            "binary literal, page or originating account did not retire");
        observed->set("needle_hex", hex);
        observed->set("dag_hex", TiForthBlocks::hexBytes(request.SerializeAsString()));
        observed->set("query_id", query.getCurrentQueryId());
        observed->set("caller", threadId());
        observed->set("scan_rows", run.source_rows);
        observed->set("route", audit.fragments ? "tiforth" : "native");
        observed->set("bound_before_execution", bound_before_execution);
        observed->set("fragments_bound", U64(fragments_bound));
        observed->set("live_accounts", U64(live_accounts));
        HostRows::Ptr charges = new HostRows;
        for (auto bytes : control.grant_charges)
            charges->add(U64(bytes));
        observed->set("grant_bytes", charges);
        observed->set("native_projection_opens", U64(native));
        observed->set("binding", audit.routing);
        observed->set("fragments_at_open", U64(fragments_at_open));
        observed->set("fragments", U64(audit.fragments));
        observed->set("pipe_calls", U64(audit.bp.pipe_calls));
        observed->set("input_releases", U64(audit.input_releases.load()));
        observed->set("literal_releases", U64(control.literal_releases.load()));
        observed->set("bridge_releases", U64(audit.bridge_releases.load()));
        observed->set("eof", U64(audit.source_eof));
        observed->set("grants", U64(audit.grants.load()));
        observed->set("releases", U64(audit.releases.load()));
        return observed;
    }
};

TEST_F(TiForthConcurrentLocateTest, FiveLiveBinaryLiterals)
{
    using namespace TiForthProjectionPipeline;
    const std::array<String, 5> hex{"ff", "00", "", "62", "b8ad"};
    simdjson::dom::parser parser;
    const auto spec = parser.load(inputPath()).value()["cases"]["binary_literal"].value();
    auto original = readRequest(spec["wire_path"]).second;
    const auto table = addBytes("five_locate_literals", original.executors(0).tbl_scan(), spec);
    original.mutable_executors(0)->mutable_tbl_scan()->set_table_id(table.id);
    std::array<tipb::DAGRequest, 5> requests;
    for (size_t i = 0; i < hex.size(); ++i)
    {
        requests[i] = original;
        auto * out = requests[i].mutable_executors(1);
        auto * literal = out->mutable_projection()->mutable_exprs(0)->mutable_children(0);
        ASSERT_EQ(literal->tp(), tipb::Bytes);
        const auto bytes = fromHex(hex[i]);
        literal->set_val(bytes);
        literal->mutable_field_type()->set_flen(static_cast<Int32>(bytes.size()));
    }

    HostResult modes;
    for (bool enabled : {false, true})
    {
        for (size_t i = 0; i < requests.size(); ++i)
            requests[i].mutable_executors(1)->set_executor_id(
                "packed-literal-" + std::to_string(enabled) + "-" + std::to_string(i));
        // Each caller reuses its original typed DAG eight times. Every execution
        // owns a separate native Context, PipelineExecutor, and query tracker.
        std::array<PlannedQueries, 8> planned, bound;
        std::array<std::array<std::unique_ptr<Context>, 8>, 5> queries;
        for (size_t i = 0; i < queries.size(); ++i)
            for (size_t n = 0; n < planned.size(); ++n)
                queries[i][n] = std::make_unique<Context>(queryContext(
                    "five_locate_" + std::to_string(enabled) + "_" + std::to_string(n) + "_" + std::to_string(i)));
        using Reader = std::array<HostResult::Ptr, 8>;
        std::array<std::future<Reader>, 5> running;
        for (size_t i = 0; i < running.size(); ++i)
        {
            running[i] = std::async(std::launch::async, [&, i] {
                Reader results;
                for (size_t n = 0; n < results.size(); ++n)
                    results[n] = executeOne(
                        *queries[i][n],
                        requests[i],
                        table,
                        hex[i],
                        enabled,
                        planned[n],
                        bound[n]);
                return results;
            });
        }
        std::array<Reader, 5> readers;
        for (size_t i = 0; i < running.size(); ++i)
            readers[i] = running[i].get();
        HostRows::Ptr rounds = new HostRows;
        for (size_t n = 0; n < planned.size(); ++n)
        {
            ASSERT_EQ(planned[n].ready, running.size());
            ASSERT_EQ(bound[n].ready, running.size());
            HostRows::Ptr completed = new HostRows;
            for (auto & reader : readers)
                completed->add(reader[n]);
            rounds->add(completed);
        }
        modes.set(enabled ? "on" : "off", rounds);
    }
    report("locate/concurrent_binary_literals", modes);
}
} // namespace DB::tests
