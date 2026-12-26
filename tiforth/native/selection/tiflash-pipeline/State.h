#pragma once
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <simdjson.h>

#include <array>
#include <condition_variable>
#include <functional>
#include <thread>

#include "../tiflash/Selection.h"
#include "Hooks.h"

extern "C" {
FlashSelection * flash_selection_bind_group(
    const FlashField *,
    size_t width,
    size_t left,
    size_t right,
    const WhereTerminals *,
    size_t tasks,
    FlashMemory);
FlashSelection * flash_selection_bind_observed_lt_group(
    const FlashField *, const WhereTerminals *, size_t tasks, FlashMemory);
FlashSelection * flash_selection_bind_ordered_group(
    const FlashField *, const WhereTerminals *, size_t tasks, bool observe_comparisons, FlashMemory);
WhereStep flash_selection_step_task(const FlashSelection *, size_t task, WhereCounts *);
WhereStep flash_selection_step_batch(const FlashSelection *, size_t task, WhereCounts *, size_t max_steps);
struct WhereBinding
{
    size_t pipelines, operators, functions;
    uintptr_t executed_operator, executed_comparisons[2];
};
bool flash_selection_binding(const FlashSelection *, size_t task, WhereBinding *);
}

namespace DB::TiForthSelectionPipeline
{
using Json = Poco::JSON::Object;
using Array = Poco::JSON::Array;
using U64 = Poco::UInt64;
using TiForthBlocks::require;

// The stop controls pause a worker after its first successful native queue
// write, so the query caller can cancel while the BP task retains a survivor.
struct StopGate
{
    std::mutex mutex;
    std::condition_variable cv;
    bool stopped = false;

    void signal()
    {
        std::lock_guard lock(mutex);
        stopped = true;
        cv.notify_all();
    }
    void await()
    {
        std::unique_lock lock(mutex);
        require(cv.wait_for(lock, std::chrono::seconds(5), [&] { return stopped; }), "caller did not stop the query");
    }
};

// Only the separate two-worker probe gathers per-task source rows and observed
// BP ranges. A bounded rendezvous at its first native read makes overlap
// observable without changing either timed route.
struct WorkerProof
{
    Array::Ptr rows = new Array, ranges = new Array;
    size_t blocks = 0, decoded = 0, source_eof = 0, bp_eof = 0, releases = 0;
    WhereCounts bp{};
    WhereBinding binding{};
    uintptr_t group = 0, task = 0, plan = 0;
    String reader_thread;
};

struct ParallelProbe
{
    std::array<WorkerProof, 2> workers;
    std::array<const Operator *, 2> mock_sources{};
    size_t first_partition_rows = 0;
    std::atomic_size_t blocks{0}, rows{0}, eof{0};
    std::mutex mutex;
    std::condition_variable ready;
    size_t arrived = 0;

    void meet()
    {
        std::unique_lock lock(mutex);
        ++arrived;
        ready.notify_all();
        require(
            ready.wait_for(lock, std::chrono::seconds(5), [&] { return arrived == workers.size(); }),
            "two native scheduler workers did not reach their source");
    }
};
struct QuotaProof
{
    MemoryTrackerPtr origin;
    std::atomic_size_t granted_bytes{0}, released_bytes{0};
};

struct Run
{
    static constexpr Int64 fixture_id = 71;
    Run(Context & ctx, bool select, bool verbose, Block input_header, simdjson::dom::array rows)
        : context(ctx)
        , enabled(select)
        , trace_enabled(verbose)
        , header(std::move(input_header))
        , fixture_rows(rows)
    {}

    Context & context;
    bool enabled;
    bool trace_enabled;
    bool mock_storage = false;
    Block header;
    simdjson::dom::array fixture_rows;
    Int64 table_id = fixture_id;
    std::function<void(const Run &)> completed;
    std::shared_ptr<QuotaProof> quota_proof;
    PipelineExecutorContext * exec = nullptr;
    StopGate * stop_gate = nullptr;
    ParallelProbe * parallel = nullptr;
    std::shared_ptr<TiForthSelection::Audit> audit = std::make_shared<TiForthSelection::Audit>();
    Array::Ptr source_rows = new Array, pages = new Array, events = new Array, bp_runs = new Array;
    Json::Ptr headers = new Json;
    Json::Ptr finalized_filter;
    WhereBinding disk_binding{};
    size_t blocks = 0, decoded = 0, eof = 0;
    String filter, reason;
    size_t bind_reads = 0, early_binds = 0, group_binds = 0, native_tasks = 0;
};
Run * fixtureRun(const Context &);
Run * registeredSourceRun(const SourceOp *);
bool bindNativeSelectionGroup(
    PipelineExecutorContext &,
    PipelineExecGroupBuilder &,
    const Block &,
    const String &,
    const ExpressionActionsPtr &,
    const String &,
    const std::shared_ptr<Run> &);

// The executable registers one fixture query at a time. The observer mutex
// also protects lookups made by other native tasks during teardown.
class Registration
{
public:
    explicit Registration(Run &);
    ~Registration();
    Registration(const Registration &) = delete;
    Registration & operator=(const Registration &) = delete;
};
Array::Ptr fields(const Block &);
String threadId();
Json::Ptr sharedGroupProbe(bool ordered = false);

class FixtureSource final : public SourceOp
{
public:
    using Iterator = simdjson::dom::array::iterator;
    FixtureSource(PipelineExecutorContext &, const String &, Run &, Iterator begin, Iterator end, size_t id);
    String getName() const override { return "SignedRowsSourceOp"; }
    OperatorStatus readImpl(Block &) override;
    Run & run;

private:
    Iterator row, end;
    size_t id;
};
} // namespace DB::TiForthSelectionPipeline
