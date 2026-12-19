#pragma once
// TiFlash owns the native query account, the input block and every retained column.
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Allocator.h>
#include <Common/MemoryTrackerSetter.h>
#include <Common/TiFlashException.h>
#include <Common/typeid_cast.h>
#include <Core/Block.h>

#include "ProjectionBridge.h"

namespace DB::TiForthBlocks
{
struct BlockAudit
{
    std::atomic_size_t grants{0}, releases{0}, input_releases{0}, bridge_releases{0};
};

inline void require(bool value, const char * reason)
{
    if (!value)
        throw std::runtime_error(reason);
}

struct Account
{
    MemoryTrackerPtr tracker;
    std::shared_ptr<BlockAudit> audit;
    std::exception_ptr failure;
};

inline int allocate(void * raw, size_t bytes, size_t alignment, size_t charge, void ** out) noexcept
{
    auto & account = **static_cast<std::shared_ptr<Account> *>(raw);
    try
    {
        require(charge <= std::numeric_limits<Int64>::max(), "invalid native allocation charge");
        TemporarilyDisableMemoryTracker disable_tls;
        account.tracker->alloc(static_cast<Int64>(charge));
        try
        {
            *out = bytes ? Allocator<false>().alloc(bytes, alignment) : reinterpret_cast<void *>(alignment);
        }
        catch (...)
        {
            account.tracker->free(static_cast<Int64>(charge));
            throw;
        }
        ++account.audit->grants;
        return 0;
    }
    catch (const TiFlashException & error)
    {
        account.failure = std::current_exception();
        return error.getError().is(Errors::Coprocessor::MemoryLimitExceeded) ? 1 : 2;
    }
    catch (...)
    {
        account.failure = std::current_exception();
        return 2;
    }
}

inline void release(void * raw, void * address, size_t bytes, size_t charge) noexcept
{
    auto & account = **static_cast<std::shared_ptr<Account> *>(raw);
    TemporarilyDisableMemoryTracker disable_tls;
    if (bytes)
        Allocator<false>().free(address, bytes);
    account.tracker->free(static_cast<Int64>(charge));
    ++account.audit->releases;
}

struct InputOwner
{
    Block block;
    std::vector<FlashColumn> columns;
    std::shared_ptr<BlockAudit> audit;
    ~InputOwner() { ++audit->input_releases; }
};

inline FlashColumn describe(const ColumnPtr & column)
{
    const auto * nullable = typeid_cast<const ColumnNullable *>(column.get());
    const auto & values = nullable ? nullable->getNestedColumn() : *column;
    const auto * null_map = nullable ? nullable->getNullMapData().data() : nullptr;
    if (const auto * ints = typeid_cast<const ColumnInt64 *>(&values))
        return {ints->getData().data(), null_map};
    const auto & unsigned_ints = typeid_cast<const ColumnUInt64 &>(values);
    return {unsigned_ints.getData().data(), null_map};
}

inline FlashMemory exportMemory(const std::shared_ptr<Account> & account)
{
    return {new std::shared_ptr<Account>(account), allocate, release, [](void * p) {
                std::unique_ptr<std::shared_ptr<Account>> owner(static_cast<std::shared_ptr<Account> *>(p));
                ++(*owner)->audit->bridge_releases;
            }};
}

// On successful return Rust owns the lease. It retains the original value storage.
inline FlashInput exportBlock(const Block & block, const std::shared_ptr<BlockAudit> & audit)
{
    auto lease = std::make_unique<InputOwner>();
    lease->audit = audit;
    lease->block = block;
    for (const auto & column : block.getColumnsWithTypeAndName())
        lease->columns.push_back(describe(column.column));
    FlashInput result{lease->columns.data(), lease->columns.size(), block.rows(), lease.get(), [](void * owner) {
                          delete static_cast<InputOwner *>(owner);
                      }};
    lease.release();
    return result;
}
} // namespace DB::TiForthBlocks
