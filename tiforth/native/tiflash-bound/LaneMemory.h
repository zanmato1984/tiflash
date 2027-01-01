#pragma once

#include <Common/TiFlashException.h>

#include <exception>
#include <memory>

#include "../tiflash/QueryAllocator.h"
#include "BoundBridge.h"

namespace DB::TiForthBound
{
// The memory that a lane of a fragment takes from its query.
struct LaneMemory
{
    MemoryTrackerPtr tracker;
    // Why the last allocation failed.
    std::exception_ptr failure;
};

// The bridge can hold it longer than the lane does.
inline FlashMemory exportMemory(const std::shared_ptr<LaneMemory> & memory)
{
    using Owner = std::shared_ptr<LaneMemory>;
    return {
        .account = new Owner(memory),
        .alloc = [](void * raw, size_t bytes, size_t alignment, size_t charge, void ** out) noexcept -> int {
            auto & lane = **static_cast<Owner *>(raw);
            try
            {
                *out = TiForthBridge::QueryAllocator::allocate(*lane.tracker, bytes, alignment, charge);
                return 0;
            }
            catch (const TiFlashException & error)
            {
                lane.failure = std::current_exception();
                return error.getError().is(Errors::Coprocessor::MemoryLimitExceeded) ? 1 : 2;
            }
            catch (...)
            {
                lane.failure = std::current_exception();
                return 2;
            }
        },
        .room = [](void * raw, size_t charge) noexcept -> bool {
            return TiForthBridge::QueryAllocator::hasRoom(*(**static_cast<Owner *>(raw)).tracker, charge);
        },
        .free = [](void * raw, void * address, size_t bytes, size_t charge) noexcept {
            auto & lane = **static_cast<Owner *>(raw);
            TiForthBridge::QueryAllocator::release(*lane.tracker, address, bytes, charge);
        },
        .drop = [](void * raw) { delete static_cast<Owner *>(raw); }};
}
} // namespace DB::TiForthBound
