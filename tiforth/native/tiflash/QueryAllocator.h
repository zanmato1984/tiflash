#pragma once

#include <Common/Allocator.h>
#include <Common/MemoryTracker.h>

#include <limits>
#include <stdexcept>

namespace DB::TiForthBridge
{
// Memory TiForth takes from one query, charged as TiFlash charges its own.
// A thread working for that query adds to its local delta, which TiFlash
// submits past 1 MiB. Any other thread, or one that releases after the query
// closed, settles with the query's tracker directly.
class QueryAllocator
{
public:
    // Throws MemoryLimitExceeded when the query has no quota for `charge`.
    static void * allocate(MemoryTracker & query, size_t bytes, size_t alignment, size_t charge)
    {
        if (charge > static_cast<size_t>(std::numeric_limits<Int64>::max()))
            throw std::runtime_error("invalid native allocation charge");
        const auto size = static_cast<Int64>(charge);
        if (current_memory_tracker == &query)
            CurrentMemoryTracker::alloc(size);
        else
            query.alloc(size);
        try
        {
            // `charge` already covers these bytes.
            const TemporarilyDisableMemoryTracker charged;
            return bytes ? Allocator<false>().alloc(bytes, alignment) : reinterpret_cast<void *>(alignment);
        }
        catch (...)
        {
            refund(query, size);
            throw;
        }
    }

    // Whether the query has quota for `charge`. It only reads the books: a request
    // made for a moment would take the memory from others and stay in the peak.
    static bool hasRoom(const MemoryTracker & query, size_t charge) noexcept
    {
        if (charge > static_cast<size_t>(std::numeric_limits<Int64>::max()) / 2)
            return false;
        const auto unsubmitted = current_memory_tracker == &query ? CurrentMemoryTracker::getLocalDeltaMemory() : 0;
        return query.hasRoom(static_cast<Int64>(charge) + unsubmitted);
    }

    static void release(MemoryTracker & query, void * address, size_t bytes, size_t charge) noexcept
    {
        if (bytes)
        {
            const TemporarilyDisableMemoryTracker charged;
            Allocator<false>().free(address, bytes);
        }
        refund(query, static_cast<Int64>(charge));
    }

private:
    static void refund(MemoryTracker & query, Int64 size)
    {
        if (current_memory_tracker == &query)
            CurrentMemoryTracker::free(size);
        else
            query.free(size);
    }
};
} // namespace DB::TiForthBridge
