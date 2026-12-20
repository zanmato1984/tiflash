#pragma once

#include "../../../projection/tiflash/NativeBlocks.h"

#include <Common/MemoryTracker.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <ext/scope_guard.h>

#include "../../../projection/tiflash/FixtureBlocks.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <map>
#include <mutex>

// Observe calls to the actual originating native query account. A requested
// boundary changes its real limit only during one original allocator call.
namespace DB::tests
{
struct MeterAccount;
inline std::atomic<MeterAccount *> activeMeter{nullptr};

struct MeterAccount
{
    String boundary;
    std::mutex mutex;
    std::condition_variable delivered;
    bool saw_output = false;
    std::exception_ptr original;
    Block retained;
    Poco::JSON::Array::Ptr calls = new Poco::JSON::Array;
    std::map<uintptr_t, size_t> live;
    size_t allocated = 0;
    explicit MeterAccount(String boundary_) : boundary(std::move(boundary_))
    {
        TiForthBlocks::require(activeMeter.exchange(this) == nullptr, "overlapping meter fixtures");
    }
    ~MeterAccount() { activeMeter.store(nullptr); }

    void received(const Block & page)
    {
        std::lock_guard lock(mutex);
        if (!saw_output && boundary == "after_prefix")
            retained = page;
        saw_output = true;
        delivered.notify_one();
    }

    void record(bool alloc, size_t bytes, size_t charge, int status, uintptr_t ptr, Int64 before, Int64 after, Int64 limit)
    {
        std::lock_guard lock(mutex);
        Poco::JSON::Object::Ptr event = new Poco::JSON::Object;
        event->set("action", alloc ? "alloc" : "free");
        event->set("bytes", Poco::UInt64(bytes));
        event->set("charge", Poco::UInt64(charge));
        event->set("status", status);
        event->set("before", before);
        event->set("after", after);
        event->set("limit", limit);
        if (!status)
        {
            if (alloc)
                TiForthBlocks::require(ptr && live.emplace(ptr, ++allocated).second, "duplicate grant");
            event->set("allocation", Poco::UInt64(live.at(ptr)));
            if (!alloc)
                live.erase(ptr);
        }
        calls->add(event);
    }

    Poco::JSON::Object::Ptr finish(std::exception_ptr failure, const MemoryTrackerPtr & tracker)
    {
        Poco::JSON::Object::Ptr out = new Poco::JSON::Object;
        Poco::JSON::Array::Ptr rows = new Poco::JSON::Array;
        if (retained)
        {
            TiForthBlocks::appendRows(retained, *rows);
            retained.clear();
        }
        TiForthBlocks::require(live.empty(), "physical grant outlived its result");
        out->set("retained_rows_after_close", rows);
        out->set("calls", calls);
        out->set("original_refusal", original && original == failure);
        out->set("limit_after", tracker->getLimit());
        out->set("peak", tracker->getPeak());
        return out;
    }
};

struct MeterMemory
{
    MeterAccount & control;
    std::shared_ptr<TiForthBlocks::Account> account;
    FlashMemory inner;

    static int allocate(void * raw, size_t bytes, size_t alignment, size_t charge, void ** output) noexcept
    {
        auto & self = *static_cast<MeterMemory *>(raw);
        auto & proof = self.control;
        try
        {
            TemporarilyDisableMemoryTracker disable;
            auto tracker = self.account->tracker;
            const bool late = proof.boundary == "after_prefix" && self.account->audit->input_releases.load() > 0;
            if (late)
            {
                std::unique_lock lock(proof.mutex);
                TiForthBlocks::require(proof.delivered.wait_for(lock, std::chrono::seconds(8), [&] { return proof.saw_output; }),
                                       "missing first consumer page before allocator boundary");
            }
            const bool deny = late || proof.boundary == "early";
            const auto old_limit = tracker->getLimit();
            const auto reserve = deny ? std::max<Int64>(0, 128 - tracker->get()) : 0;
            if (deny)
            {
                tracker->alloc(reserve);
                tracker->setLimit(tracker->get() + static_cast<Int64>(charge) - 1);
            }
            SCOPE_EXIT({
                if (deny)
                {
                    tracker->setLimit(old_limit);
                    tracker->free(reserve);
                }
            });
            const auto before = tracker->get();
            const auto status = self.inner.alloc(self.inner.account, bytes, alignment, charge, output);
            if (status)
                proof.original = self.account->failure;
            proof.record(true, bytes, charge, status, status ? 0 : reinterpret_cast<uintptr_t>(*output),
                         before, tracker->get(), tracker->getLimit());
            return status;
        }
        catch (...)
        {
            self.account->failure = std::current_exception();
            return 2;
        }
    }

    static void release(void * raw, void * ptr, size_t bytes, size_t charge) noexcept
    {
        auto & self = *static_cast<MeterMemory *>(raw);
        TemporarilyDisableMemoryTracker disable;
        auto tracker = self.account->tracker;
        const auto before = tracker->get();
        const auto key = reinterpret_cast<uintptr_t>(ptr);
        self.inner.free(self.inner.account, ptr, bytes, charge);
        self.control.record(false, bytes, charge, 0, key, before, tracker->get(), tracker->getLimit());
    }
    static void drop(void * raw) noexcept
    {
        std::unique_ptr<MeterMemory> self(static_cast<MeterMemory *>(raw));
        self->inner.drop(self->inner.account);
    }
};

inline FlashMemory meterMemory(const std::shared_ptr<TiForthBlocks::Account> & account)
{
    auto inner = TiForthBlocks::exportMemory(account);
    auto * probe = activeMeter.load();
    if (!probe)
        return inner;
    return {new MeterMemory{*probe, account, inner}, MeterMemory::allocate, MeterMemory::release, MeterMemory::drop};
}
}
