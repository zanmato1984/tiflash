#pragma once

#include <cstddef>
#include <cstdint>

#include "../tiflash-bound/BoundBridge.h"
#include "../tiflash/Barriers.h"
#include "Hooks.h"

// The aggregates of the bridge (bridge/src/count).
extern "C" {
// Memory of a query for one fragment, whose lease passes to the bridge at entry.
// `allocate` hands over exclusive writable storage (0), or it is a native quota
// refusal (1) or another failure (2). The charge includes padding and overhead.
// `room` tells whether `allocate` would grant this charge now, and takes nothing.
// `filled` hears of each hash table that has all of its groups. The callbacks are
// noexcept and take calls from any thread.
struct FlashCountHost
{
    void * origin;
    int32_t (*allocate)(void *, size_t bytes, size_t alignment, size_t charge, uint16_t version, uint16_t site, void ** out);
    bool (*room)(void *, size_t charge);
    void (*release)(void *, void * data, size_t bytes, size_t charge, uint16_t version, uint16_t site);
    void (*filled)(void *, size_t groups, size_t bytes);
    void (*release_origin)(void *);
};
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
// Whether the aggregate can read inputs that members of a fragment below compute, one
// for each input that it declares. The plan was bound from the declarations, and is
// bound again if it reads another layout of a DECIMAL there.
bool scheduled_count_takes(BoundCountPlan *, const NativeCountPlan *, const BoundFlashResult *);
struct CountPage
{
    const BoundFlashOutput * columns;
    size_t width;
    size_t rows;
    void * handle;
    BoundFlashBoundary * boundary; // in: the lane's receipt boundary, or null
};
// Temporary files for the groups of a fragment's lanes. A lane that `requested`
// tells to writes its groups out, which take `held` bytes. Another lane can ask for
// it once the input of all lanes has ended. The bridge says when a lane has `written`
// them or has taken a page without that, and when the input has `ended` and no lane
// asks any more. A lane also writes its groups before they would move into tables of
// more than `lane_bytes`. 0 is no such limit.
struct CountSpill
{
    FlashSpillFiles files;
    size_t lane_bytes;
    void * state;
    bool (*requested)(void *, size_t lane, size_t held);
    void (*written)(void *, size_t lane);
    void (*ended)(void *);
};
// The files are the fragment's, also when it cannot be opened. A run of
// tiflash_start_expression_fragment builds it on `lanes` lanes or, with barriers, the
// host does with the calls below, up to publish. One lane reads the result for every
// `groups_per_lane` groups. Returns count_lane_cancelled for a cancelled query.
int scheduled_count_parallel_open(
    const BoundCountPlan *,
    const CountSpill *,
    FlashCountHost,
    size_t lanes,
    size_t groups_per_lane,
    bool (*)(void *),
    const FlashBarriers *,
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
// `lanes` is then the number of lanes to read the result with.
int scheduled_count_parallel_publish(ParallelCountFragment *, size_t * lanes);
int scheduled_count_parallel_read(const ParallelCountFragment *, size_t, CountPage *);
void scheduled_count_parallel_drop(ParallelCountFragment *);
// The lanes of a grouped aggregate that never merges them: one fragment for each,
// with its own host.
int scheduled_count_transform_group_open(
    const BoundCountPlan *,
    const FlashCountHost *,
    size_t lanes,
    bool (*)(void *),
    CountFragment **);
// Without a page, the lane's input ends.
int scheduled_count_transform(CountFragment *, const BoundFlashPage *);
// The next page (0), its end (count_lane_ended), or a lane that needs input or whose
// query was cancelled.
int scheduled_count_read(CountFragment *, CountPage *);
void scheduled_count_drop_page(void *);
void scheduled_count_drop(CountFragment *);
}

namespace DB::TiForthCount
{
inline constexpr int count_lane_ended = 3;
inline constexpr int count_lane_needs_input = 4;
inline constexpr int count_lane_cancelled = 5;
inline constexpr int count_lane_waits = 6;
inline constexpr int count_lane_reads = 7;
inline constexpr int count_lane_writes = 8;
} // namespace DB::TiForthCount
