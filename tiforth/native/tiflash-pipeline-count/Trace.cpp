#include <DataTypes/DataTypeNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>

#include <chrono>
#include <sstream>

#include "State.h"

namespace DB::TiForthCount
{
std::atomic<Run *> active{nullptr};
std::atomic_bool tracing{false};

namespace
{
// Parallel producers, the caller and the operator trace report through these
// hooks at the same time. Every write to the active Run's observation state,
// and every read of it that decides what to record, holds this lock. It is a
// leaf lock: it is never held while waiting on wait_mutex or release_mutex.
std::mutex observed_mutex;
} // namespace

String threadId()
{
    std::ostringstream id;
    id << std::this_thread::get_id();
    return id.str();
}

Array::Ptr fields(const Block & block)
{
    Array::Ptr fields = new Array;
    for (const auto & col : block)
    {
        Json::Ptr field = new Json;
        field->set("name", col.name);
        field->set("type", col.type->getName());
        field->set("nullable", col.type->isNullable());
        field->set("column_id", I64(col.column_id));
        field->set("storage", col.column ? Poco::Dynamic::Var(col.column->getName()) : Poco::Dynamic::Var{});
        require(col.default_value.isNull(), "unexpected column default");
        field->set("default_value", Poco::Dynamic::Var{});
        fields->add(field);
    }
    return fields;
}

void appendRows(const Block & block, Rows & rows)
{
    const auto & keys = typeid_cast<const ColumnInt64 &>(*block.getByPosition(0).column).getData();
    const auto & counts = typeid_cast<const ColumnUInt64 &>(*block.getByPosition(1).column).getData();
    require(keys.size() == counts.size(), "unequal native result columns");
    for (size_t i = 0; i < keys.size(); ++i)
        rows.emplace_back(keys[i], counts[i]);
}

size_t resultQueueCapacity(const PipelineExecutorContext &, size_t native_capacity)
{
    auto * run = active.load();
    if (!run)
        return native_capacity;
    // Isolate the requested page's Arrow allocation from the native worker's
    // batched accounting at a full queue. The caller still drains this real
    // queue independently and cancellation may discard any remaining tail.
    std::lock_guard observed(observed_mutex);
    run->queue_capacity = run->requested_queue_capacity ? run->requested_queue_capacity : native_capacity;
    return run->queue_capacity;
}

#ifdef TIFORTH_COUNT_QUEUE_OWNERSHIP_PROBE
namespace
{
Json::Ptr blockOwnership(const Block & block, size_t page)
{
    Json::Ptr event = new Json;
    event->set("page", U64(page));
    event->set("rows", U64(block.rows()));
    Array::Ptr columns = new Array;
    for (const auto & field : block)
        columns->add(U64(reinterpret_cast<uintptr_t>(field.column.get())));
    event->set("columns", columns);
    return event;
}
} // namespace

void recordPushOwnership(const PipelineExecutorContext & exec, const Block & block, const char * result)
{
    auto * run = active.load();
    if (!run || run->exec != &exec)
        return;
    std::lock_guard observed(observed_mutex);
    auto event = blockOwnership(block, run->offer_pages.size());
    event->set("result", result);
    run->ownership_pushes->add(event);
}

void recordDeliveredOwnership(Run & run, const Block & block, size_t page)
{
    std::lock_guard observed(observed_mutex);
    run.ownership_deliveries->add(blockOwnership(block, page));
}
#endif

void offeredResult(const PipelineExecutorContext & exec, const Block & block)
{
    auto * run = active.load();
    if (!run || run->exec != &exec)
        return;
    size_t page;
    bool hold_page;
    {
        std::lock_guard observed(observed_mutex);
        run->offer_pages.push_back(block.rows());
        page = run->offer_pages.size();
        hold_page = run->hold_consumer && page == run->queue_capacity + 1;
#ifdef TIFORTH_COUNT_QUEUE_OWNERSHIP_PROBE
        run->ownership_offers->add(blockOwnership(block, page));
#endif
    }
#ifdef TIFORTH_COUNT_QUEUE_OWNERSHIP_PROBE
    if (hold_page)
    {
        // The first pop makes room for this page. The next offer sees a full
        // queue while the caller holds that first page.
        std::unique_lock lock(run->wait_mutex);
        require(run->queue_progress.wait_for(lock, std::chrono::seconds(5), [&] {
            return run->first_result_popped;
        }), "caller did not pop the first native result page");
    }
#else
    (void)hold_page;
#endif
    std::lock_guard observed(observed_mutex);
    // Only queue and retained-owner cases use the two-column COUNT layout.
    if (run->requested_queue_capacity || run->retain_page)
        appendRows(block, run->offered_rows);
    if (run->retain_page == page && run->route != Route::Selected)
    {
#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
        run->audit->producer = std::this_thread::get_id();
#endif
        run->retained_native_origin = std::make_unique<TiForthGroupedCount::RetainedTrackerChain>(
            run->ctx.getProcessListElement()->getMemoryTrackerPtr());
        run->retained_native = block;
    }
}

void fullResultQueue(PipelineExecutorContext & exec, const void * queue)
{
    auto * run = active.load();
    if (run && run->exec == &exec)
    {
        require(current_memory_tracker == run->ctx.getProcessListElement()->getMemoryTrackerPtr().get(),
                "result queue parked outside its originating query tracker");
        size_t offered;
        {
            std::lock_guard observed(observed_mutex);
            offered = run->offer_pages.size();
        }
        if (run->hold_consumer)
        {
            std::lock_guard lock(run->wait_mutex);
            run->waiting_queue = queue;
            run->waiting_page = offered;
        }
        const auto tracker = current_memory_tracker->get();
        const auto worker_delta = CurrentMemoryTracker::getLocalDeltaMemory();
        {
            std::lock_guard observed(observed_mutex);
            run->queue_waits.push_back({offered, run->queued_pages, tracker, worker_delta});
        }

        // The full queue will park the producer and submit its native worker
        // delta. Once the pending offer is delivered, the caller can publish
        // all completed releases through that page before BP allocates again.
        // A terminal result page only leaves the BP sink's EOF to acknowledge.
        const auto limit = current_memory_tracker->getLimit();
        if (run->route == Route::Selected && offered != run->final_source_page
            && limit > 0 && tracker + worker_delta >= limit && !run->release_through.load())
        {
            auto ready = std::make_shared<OneTimeNotifyFuture>(NotifyType::WAIT_ON_RESULT_QUEUE_WRITE);
            exec.addOneTimeFuture(ready);
            std::lock_guard lock(run->release_mutex);
            run->release_checkpoints.push_back({offered, std::move(ready)});
            run->release_through = offered;
        }
    }
}

bool waitForCallerRelease(const PipelineExecutorContext & exec)
{
    auto * run = active.load();
    if (!run || run->exec != &exec || !run->release_through.load())
        return false;
    std::lock_guard lock(run->release_mutex);
    if (!run->release_through.load())
        return false;
    auto & checkpoint = run->release_checkpoints.back();
    ++checkpoint.producer_waits;
    setNotifyFuture(checkpoint.ready.get());
    return true;
}

void finishedResultPage(const PipelineExecutorContext & exec, Block & block, size_t delivered)
{
    auto * run = active.load();
    if (!run || run->exec != &exec || run->release_through.load() != delivered)
        return;

    OneTimeNotifyFuturePtr ready;
    {
        std::lock_guard lock(run->release_mutex);
        auto & checkpoint = run->release_checkpoints.back();
        require(current_memory_tracker == exec.getMemoryTracker().get(),
                "result caller released outside its originating query tracker");
        checkpoint.tracker_before = current_memory_tracker->get();
        block.clear();
        checkpoint.caller_delta = CurrentMemoryTracker::getLocalDeltaMemory();
        CurrentMemoryTracker::submitLocalDeltaMemory();
        checkpoint.tracker_after = current_memory_tracker->get();
        checkpoint.completed = true;
        ready = checkpoint.ready;
        run->release_through = 0;
    }
    ready->finish();
}

void registeredQueueWait(const void * queue)
{
    auto * run = active.load();
    if (run && queue && run->hold_consumer)
    {
        std::lock_guard lock(run->wait_mutex);
        if (run->waiting_queue == queue)
        {
            run->registered_page = run->waiting_page;
            run->waiting_queue = nullptr;
            run->queue_progress.notify_one();
        }
    }
}

void queuedResult(const PipelineExecutorContext & exec)
{
    auto * run = active.load();
    if (run && run->exec == &exec)
    {
        std::lock_guard observed(observed_mutex);
        ++run->queued_pages;
    }
}

void trace(
    const PipelineExecutorContext & exec,
    const Operator & op,
    const char * action,
    OperatorStatus status,
    const Block * block)
{
    if (!tracing.load(std::memory_order_relaxed))
        return;
    auto * run = active.load();
    if (!run || run->exec != &exec)
        return;
    String name = op.getName();
    String verb(action);
    std::lock_guard observed(observed_mutex);
    if (verb == "read" && name == "BlockInputStreamSourceOp" && block && *block)
    {
        run->source_pages.push_back(block->rows());
        const auto & keys = *block->getByName("stored_group").column;
        for (size_t i = 0; i < keys.size(); ++i)
        {
            const auto key = keys[i];
            run->source_keys->add(key.isNull() ? Poco::Dynamic::Var{} : Poco::Dynamic::Var(I64(key.safeGet<Int64>())));
        }
    }
    if (verb == "read" && name == "TiForthCountConvergentSourceOp" && block && *block)
    {
        // The native result queue can discard an undelivered tail on error.
        // Capture the source's actual order independently of the caller.
        if (!run->produced_rows)
            run->produced_rows = new Array;
        require(block->columns() == 2, "unexpected grouped COUNT source columns");
        const auto is_key = [](const ColumnWithTypeAndName & field) {
            return removeNullable(field.type)->getTypeId() == TypeIndex::Int64;
        };
        const size_t key = is_key(block->getByPosition(0)) ? 0 : 1;
        const IColumn & keys = *block->getByPosition(key).column;
        const auto & counts = typeid_cast<const ColumnUInt64 &>(*block->getByPosition(1 - key).column).getData();
        for (size_t i = 0; i < keys.size(); ++i)
        {
            Array::Ptr row = new Array;
            const auto k = keys[i];
            row->add(k.isNull() ? Poco::Dynamic::Var{} : Poco::Dynamic::Var(I64(k.safeGet<Int64>())));
            row->add(U64(counts[i]));
            run->produced_rows->add(row);
        }
    }
    if (verb != "prefix" && verb != "suffix" && verb != "read" && verb != "write" && verb != "caller-release-wait")
        return;
    Json::Ptr e = new Json;
    e->set("op", name);
    e->set("action", verb);
    e->set("status", String(magic_enum::enum_name(status)));
    e->set("rows", U64(block && *block ? block->rows() : 0));
    e->set("thread", threadId());
    run->events->add(e);
}
} // namespace DB::TiForthCount
