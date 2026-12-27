#pragma once

#include <Common/MemoryTracker.h>

#include <algorithm>
#include <mutex>
#include <vector>

namespace DB::TiForthGroupedCount
{
// A lifetime pin on existing native accounts. The host still owns all byte
// counters, limits, and decisions. The query's parent chain is fixed before
// execution and kept alive by MemoryTracker::next_holder.
class RetainedTrackerChain
{
    std::vector<const MemoryTracker *> chain;
    inline static std::mutex mutex;
    inline static std::vector<const RetainedTrackerChain *> leases;

public:
    explicit RetainedTrackerChain(const MemoryTrackerPtr & origin)
    {
        for (auto ptr = origin; ptr; ptr = parentOf(ptr))
            chain.push_back(ptr.get());
        std::lock_guard lock(mutex);
        leases.push_back(this);
    }

    RetainedTrackerChain(const RetainedTrackerChain &) = delete;
    RetainedTrackerChain & operator=(const RetainedTrackerChain &) = delete;

    ~RetainedTrackerChain()
    {
        std::lock_guard lock(mutex);
        std::erase(leases, this);
    }

    static MemoryTrackerPtr parentOf(const MemoryTrackerPtr & tracker);

    struct ResetFence
    {
        std::unique_lock<std::mutex> guard;
        bool retained;
    };
    static ResetFence lockForReset(const MemoryTracker * tracker)
    {
        std::unique_lock lock(mutex);
        const bool retained = std::any_of(leases.begin(), leases.end(), [tracker](const auto * lease) {
            return std::find(lease->chain.begin(), lease->chain.end(), tracker) != lease->chain.end();
        });
        return {std::move(lock), retained};
    }
};
} // namespace DB::TiForthGroupedCount
