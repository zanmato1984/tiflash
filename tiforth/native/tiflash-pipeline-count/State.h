#pragma once

#include <Common/MemoryTracker.h>
#include <Core/Block.h>
#include <Flash/Pipeline/Schedule/Tasks/OneTimeNotifyFuture.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <tipb/select.pb.h>

#include <array>
#include <atomic>
#include <condition_variable>
#include <map>
#include <mutex>
#include <optional>

#include "../tiflash-bound/BoundBridge.h"
#include "../tiflash-bound/NativeBlock.h"
#include "../tiflash/Barriers.h"
#include "../tiflash/FlashCountBridge.h"
#include "../tiflash/RetainedTrackerChain.h"
#include "Hooks.h"

namespace DB::TiForthBound
{
class FragmentBoundaryReceipt;
}
namespace DB::TiForthSpill
{
class AggregateSpill;
}

extern "C" {
struct CountFragment;
struct BoundCountPlan;
struct ParallelCountFragment;
enum class CountKind : uint32_t
{
    Rows, Null, Column, Distinct, Subtotal, Min, Max, FirstRow, RawApproxDistinct, DecimalSum, SumInt, RealSum,
    GroupConcat,
};
// How a GROUP_CONCAT cut at its byte limit reaches the host. A false `report`
// ends the statement with the host's error.
struct BoundConcatCut
{
    void * state;
    void * (*retain)(void *);
    bool (*report)(void *);
    void (*release)(void *);
};
// The arguments of a GROUP_CONCAT are its values, then its ORDER BY keys.
struct ConcatCall
{
    const char * separator;
    size_t separator_len;
    uint64_t max_len;
    bool distinct;
    const bool * descending;
    size_t order_width;
    BoundConcatCut cut;
};
struct CountCall
{
    CountKind kind = CountKind::Rows;
    const size_t * arguments = nullptr;
    size_t width = 0;
    BoundFlashType output_type{};
    const ConcatCall * concat = nullptr;
};
struct NativeCountPlan
{
    size_t result_page_rows;
    const BoundFlashType * input;
    size_t input_width;
    const size_t * groups;
    size_t group_count;
    const size_t * output_groups;
    size_t output_group_count;
    const CountCall * calls;
    size_t call_count;
    CountExecution execution;
    bool final_agg;
};
int scheduled_count_bind(const NativeCountPlan *, BoundCountPlan **);
void scheduled_count_drop_plan(BoundCountPlan *);
struct CountPrefixObserver
{
    void * state;
    int (*report)(void *, bool, uint16_t, const char *, const char *, size_t);
    void (*pipe)(void *, size_t lane, BoundFlashPipeCall);
};
struct NativeCountPrefix
{
    const BoundFlashFragmentPipe * pipes;
    size_t pipe_count;
    // The columns of the host's pages, and for each aggregate input its column
    // of the last pipe's page.
    size_t input_width;
    const size_t * slots;
    size_t width;
    CountPrefixObserver observer;
};
bool scheduled_count_prefix_matches(
    const BoundCountPlan *,
    const BoundFlashFragmentPipe *,
    size_t pipe_count,
    size_t input_width,
    const size_t * slots,
    size_t width);
struct CountPage
{
    const BoundFlashOutput * columns;
    size_t width;
    size_t rows;
    void * handle;
    bool eof_after;
    BoundFlashBoundary * boundary; // in: the lane's receipt boundary, or null
};
struct CountStats
{
    size_t borrowed, merges, reads, runnable_inputs;
};
int scheduled_count_open(const BoundCountPlan *, FlashCountHost, bool (*)(void *), CountFragment **);
int scheduled_count_offer(CountFragment *, const BoundFlashPage *);
// Temporary files for the groups of a fragment's lanes. A lane that `requested`
// tells to writes its groups out, which take `held` bytes. Another lane can ask for
// it once the input of all lanes has ended.
struct CountSpill
{
    FlashSpillFiles files;
    void * state;
    bool (*requested)(void *, size_t lane, size_t held);
};
// The files are the fragment's, also when it cannot be opened.
int scheduled_count_parallel_open(
    const BoundCountPlan *,
    const NativeCountPrefix *,
    const CountSpill *,
    FlashCountHost,
    size_t lanes,
    bool (*)(void *),
    FlashBarriers,
    ParallelCountFragment **,
    size_t * stage_count,
    size_t * output_count);
// Without a page, the lane's input ends and it goes on to the merge.
int scheduled_count_parallel_offer(const ParallelCountFragment *, size_t, const BoundFlashPage *);
// Run a lane on that returned count_lane_waits, once its barrier has opened, or
// count_lane_reads or count_lane_writes, once run_io has returned.
int scheduled_count_parallel_resume(const ParallelCountFragment *, size_t);
// Work for the disk, on a thread that may wait for it.
int scheduled_count_parallel_run_io(const ParallelCountFragment *, size_t);
// The native completion event calls this between the build and result workers.
int scheduled_count_parallel_publish(ParallelCountFragment *);
int scheduled_count_parallel_read(const ParallelCountFragment *, size_t, CountPage *);
void scheduled_count_parallel_drop(ParallelCountFragment *);
// A shared Local or ForceStreaming task group. Each host lease transfers
// at entry, and success writes one independent fragment handle per lane.
int scheduled_count_transform_group_open(
    const BoundCountPlan *,
    const FlashCountHost *,
    size_t lanes,
    bool (*)(void *),
    CountFragment **);
int scheduled_count_transform(CountFragment *, const BoundFlashPage *);
int scheduled_count_seal(CountFragment *);
int scheduled_count_merge(CountFragment *);
int scheduled_count_read(CountFragment *, CountPage *);
void scheduled_count_stats(const CountFragment *, CountStats *);
void * scheduled_count_retain(const void *);
void scheduled_count_drop_page(void *);
void scheduled_count_drop(CountFragment *);
}

namespace DB::TiForthCount
{
inline constexpr int count_transform_cancelled = 5;
inline constexpr int count_lane_waits = 6;
inline constexpr int count_lane_reads = 7;
inline constexpr int count_lane_writes = 8;
using Json = Poco::JSON::Object;
using Array = Poco::JSON::Array;
using U64 = Poco::UInt64;
using I64 = Poco::Int64;
using Rows = std::vector<std::pair<Int64, UInt64>>;
inline void require(bool ok, const char * message)
{
    if (!ok)
        throw std::runtime_error(message);
}

struct Table
{
    Int64 id;
    Block header;
};

enum class Route
{
    Disabled,
    Unsupported,
    Selected
};

struct Audit
{
    std::atomic_size_t inputs{0};
    std::atomic_bool pending_input{false};
    bool quota_refused = false;
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
    std::atomic_size_t grants{0}, releases{0}, origins{0};
    size_t denied_site = 0, denied_charge = 0;
    uint16_t denied_version = 0;
    std::array<std::atomic_size_t, 4> site_grants{}, site_releases{};
    Int64 live_at_denial = 0;
    std::atomic_size_t live_grant_bytes{0};
    size_t bp_bytes_at_denial = 0;
    std::mutex product_sites_mutex;
    struct Grants
    {
        size_t allocations = 0, refunds = 0, admitted = 0, refunded = 0;
    };
    std::map<std::pair<uint16_t, uint16_t>, Grants> product_sites;
    std::atomic_size_t off_thread_keys{0}, off_thread_counts{0};
    std::thread::id producer, last_consumer;
#endif
    std::exception_ptr error;
    const char * failure_phase = nullptr;
};

// The host's own error of a running call. It wins over the bridge's text.
class CallError
{
public:
    void set(std::exception_ptr value)
    {
        std::lock_guard lock(mutex);
        if (!error)
            error = std::move(value);
    }
    std::exception_ptr get() const
    {
        std::lock_guard lock(mutex);
        return error;
    }

private:
    mutable std::mutex mutex;
    std::exception_ptr error;
};
using CallErrorPtr = std::shared_ptr<CallError>;

struct Run
{
    Run(const Context & context, bool enabled_, bool traced_, size_t retain_page_)
        : ctx(context)
        , enabled(enabled_)
        , traced(traced_)
        , retain_page(retain_page_)
    {}
    const Context & ctx;
    bool enabled, traced;
    bool folded_input_projection = false, folded_result_projection = false, folded_final_projection = false;
    bool scalar_count_layout = false;
    size_t retain_page, produced_pages = 0, final_source_page = 0;
    const PipelineExecutorContext * exec = nullptr;
    const AggregateContext * aggregate = nullptr;
    size_t bind_attempts = 0, native_aggregates = 0;
    String bound_executor_id;
    std::vector<String> native_aggregate_ids;
    // An aggregate declined before its route was committed: it ran natively.
    // The code is its inventory reason and the cause is "<source>: <text>".
    struct Decline
    {
        String executor_id, code, cause;
    };
    std::vector<Decline> declines;
    std::vector<String> submitted_aggregations;
    std::mutex branches_mutex;
    std::map<const AggregateContext *, std::unique_ptr<Run>> branches;
    std::vector<std::unique_ptr<Run>> transforms;
    std::shared_ptr<Audit> audit = std::make_shared<Audit>();
    std::shared_ptr<TiForthBound::FragmentBoundaryReceipt> boundary_receipt;
    Names input_names;
    TiForthBound::RowHashes hashed_input;
    CallErrorPtr call_error;
    std::unique_ptr<CountFragment, decltype(&scheduled_count_drop)> fragment{nullptr, scheduled_count_drop};
    // Both outlive the fragment, whose lanes use them.
    std::unique_ptr<TiForthBridge::Barriers> barriers;
    std::shared_ptr<TiForthSpill::AggregateSpill> spill;
    std::unique_ptr<ParallelCountFragment, decltype(&scheduled_count_parallel_drop)> parallel_fragment{
        nullptr,
        scheduled_count_parallel_drop};
    void * parallel_origin = nullptr;
    size_t parallel_outputs = 0;
    std::unique_ptr<void, decltype(&flash_count_slice_drop)> retained{nullptr, flash_count_slice_drop};
    std::unique_ptr<TiForthGroupedCount::RetainedTrackerChain> retained_native_origin;
    Block retained_native;
    Rows offered_rows;
    struct QueueWait
    {
        size_t offered, queued;
        Int64 tracker, worker_delta;
    };
    std::vector<QueueWait> queue_waits;
    struct ReleaseCheckpoint
    {
        size_t through;
        OneTimeNotifyFuturePtr ready;
        size_t producer_waits = 0;
        Int64 caller_delta = 0, tracker_before = 0, tracker_after = 0;
        bool completed = false;
    };
    std::atomic<size_t> release_through{0};
    std::mutex release_mutex;
    std::vector<ReleaseCheckpoint> release_checkpoints;
    size_t queued_pages = 0, queue_capacity = 0, requested_queue_capacity = 0;
    bool hold_consumer = false;
    // The producer and caller synchronize the held queue under wait_mutex.
    bool first_result_popped = false;
    const void * waiting_queue = nullptr;
    size_t waiting_page = 0, registered_page = 0;
    std::mutex wait_mutex;
    std::condition_variable queue_progress;
    std::vector<size_t> offer_pages;
#ifdef TIFORTH_COUNT_QUEUE_OWNERSHIP_PROBE
    Array::Ptr ownership_offers = new Array, ownership_pushes = new Array, ownership_deliveries = new Array;
#endif
    CountStats stats{};
    Block input_header, aggregate_header;
    String key, merge_thread;
    Route route = Route::Disabled;
    size_t args = 0, seals = 0, merges = 0, pipe_transforms = 0;
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
    size_t mock_scan_buffer_bytes = 0, mock_scan_page_rows = 0;
    size_t output_pressure_page = 0, output_pressure_allowance = 0;
    Int64 output_pressure_limit = 0;
    // A fixture control: the aggregate call names the planner hands the
    // binding, such as names that break its contract.
    std::optional<Names> planner_call_names;
#endif
    Array::Ptr events = new Array, source_keys = new Array;
    Array::Ptr produced_rows;
    std::vector<size_t> source_pages;
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
    std::atomic<size_t> native_nested_aggregates{0};
#endif
};

extern std::atomic<Run *> active;
void registerQuery(Run &);
void unregisterQuery(Run &);
extern std::atomic_bool tracing;
String threadId();
void appendRows(const Block &, Rows &);
Array::Ptr fields(const Block &);
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
size_t observeMockScan(const SourceOp &, size_t page_rows);
#endif
enum class CountOutput
{
    KeyCount,
    Reordered,
    Computed
};
tipb::DAGRequest requestFor(const Table &, bool count_key, CountOutput);
} // namespace DB::TiForthCount
