#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Common/TiFlashException.h>
#include <DataTypes/IDataType.h>

#include <algorithm>
#include <ext/scope_guard.h>
#include <future>
#include <limits>

#include "../../projection/tiflash/FixtureBlocks.h"
#include "ProjectionControls.h"

namespace DB::tests
{
namespace
{
using TiForthBlocks::require;
using TiForthProjectionPipeline::U64;
std::atomic<ProjectionControl *> active{nullptr};

ProjectionArray::Ptr layout(const Block & block)
{
    ProjectionArray::Ptr page = new ProjectionArray;
    for (const auto & field : block)
    {
        const auto * constant = typeid_cast<const ColumnConst *>(field.column.get());
        const auto & data = constant ? constant->getDataColumn() : *field.column;
        ProjectionJson::Ptr result = new ProjectionJson;
        result->set("logical_rows", U64(block.rows()));
        result->set("physical_rows", U64(data.size()));
        if (const auto * nullable = typeid_cast<const ColumnNullable *>(&data))
        {
            String bits;
            for (auto value : nullable->getNullMapData())
                bits += value ? '1' : '0';
            result->set("null_map", bits);
        }
        page->add(result);
    }
    return page;
}

struct ObservedAccount
{
    ProjectionControl & control;
    TiForthBlocks::Account & account;
    FlashMemory inner;

    static int allocate(void * raw, size_t bytes, size_t alignment, size_t charge, void ** out) noexcept
    {
        auto & self = *static_cast<ObservedAccount *>(raw);
        auto & probe = self.control;
        const auto & tracker = self.account.tracker;
        try
        {
            TemporarilyDisableMemoryTracker observer_tls;
            const bool late = probe.label == "deny-after-prefix" && self.account.audit->input_releases.load() > 0;
            if (late)
            {
                std::unique_lock lock(probe.mutex);
                probe.page_delivered.wait(lock, [&] { return probe.saw_first; });
            }
            const bool deny = late || probe.label == "deny-early";
            const auto original_limit = tracker->getLimit();
            const Int64 initial = tracker->get();
            // MockStorage holds the scan's columns while the query is live.
            // Leave the same one-byte shortfall against its measured balance.
            const Int64 reserve = deny ? std::max<Int64>(0, 128 - initial) : 0;
            if (deny)
            {
                tracker->alloc(reserve);
                tracker->setLimit(tracker->get() + static_cast<Int64>(charge) - 1);
            }
            SCOPE_EXIT({
                if (deny)
                {
                    tracker->setLimit(original_limit);
                    tracker->free(reserve);
                    probe.reservation = ProjectionControl::Reservation{
                        initial,
                        reserve,
                        tracker->get(),
                        original_limit,
                        tracker->getLimit()};
                }
            });
            const auto before = tracker->get();
            const int status = self.inner.alloc(self.inner.account, bytes, alignment, charge, out);
            const auto after = tracker->get();
            if (status)
                probe.original = self.account.failure;
            probe.record(
                {true,
                 bytes,
                 charge,
                 before,
                 after,
                 tracker->getLimit(),
                 status,
                 status == 0 ? reinterpret_cast<uintptr_t>(*out) : 0});
            return status;
        }
        catch (...)
        {
            self.account.failure = std::current_exception();
            return 2;
        }
    }

    static void release(void * raw, void * address, size_t bytes, size_t charge) noexcept
    {
        auto & self = *static_cast<ObservedAccount *>(raw);
        TemporarilyDisableMemoryTracker observer_tls;
        const auto & tracker = self.account.tracker;
        const auto before = tracker->get();
        const auto token = reinterpret_cast<uintptr_t>(address);
        self.inner.free(self.inner.account, address, bytes, charge);
        self.control.record({false, bytes, charge, before, tracker->get(), tracker->getLimit(), 0, token});
    }

    static void drop(void * raw) noexcept
    {
        std::unique_ptr<ObservedAccount> self(static_cast<ObservedAccount *>(raw));
        self->inner.drop(self->inner.account);
    }
};
} // namespace

ProjectionControl::ProjectionControl(String kind_, String label_, bool enabled_, bool repeated_)
    : kind(std::move(kind_))
    , label(std::move(label_))
    , enabled(enabled_)
    , repeated(repeated_)
{
    calls.reserve(64);
    require(active.exchange(this) == nullptr, "overlapping projection controls");
}

ProjectionControl::~ProjectionControl()
{ active.store(nullptr); }

FlashMemory projectionControlMemory(const std::shared_ptr<TiForthBlocks::Account> & account)
{
    auto * control = active.load();
    auto inner = TiForthBlocks::exportMemory(account);
    if (!control || control->kind != "native")
        return inner;
    return {
        new ObservedAccount{*control, *account, inner},
        ObservedAccount::allocate,
        ObservedAccount::release,
        ObservedAccount::drop};
}

void observeProjectionInput(Block & block)
{
    auto * control = active.load();
    if (!control || !block)
        return;
    auto & c = *control;
    std::lock_guard lock(c.mutex);
    const size_t page = c.inputs->size();
    if (c.kind == "field")
    {
        for (const auto & name : c.constants.at(page))
        {
            auto & field = block.getByName(name);
            const auto value = (*field.column)[0];
            for (size_t i = 1; i < block.rows(); ++i)
                require((*field.column)[i] == value, "declared ColumnConst input contains different stored values");
            field.column = field.type->createColumnConst(block.rows(), value);
        }
        if (c.label == "integer-defaults")
        {
            block.getByName("a").default_value = Field(std::numeric_limits<Int64>::min());
            block.getByName("u").default_value = Field(std::numeric_limits<UInt64>::max());
        }
        if (c.repeated)
        {
            auto & b = block.getByName("b");
            b.column_id = static_cast<Int64>((page + 1) * 100 + 1);
            b.default_value = Field(b.column_id + Int64{500});
        }
    }
    if (c.repeated)
        c.originals.push_back(block.getByName("b").column);
    c.inputs->add(TiForthProjectionPipeline::fields(block));
    c.input_layout->add(layout(block));
}

void ProjectionControl::received(const Block & block)
{
    std::lock_guard lock(mutex);
    const size_t page = outputs->size();
    outputs->add(TiForthProjectionPipeline::fields(block));
    result_layout->add(layout(block));
    if (repeated)
    {
        const auto original_input = std::move(originals.at(page));
        require(
            original_input == block.getByPosition(0).column && original_input == block.getByPosition(2).column,
            "caller aliases differ from their physical input");
        ++alias_pages;
    }
    if (page)
        return;
    if ((kind == "field" && repeated) || label == "retain" || label == "caller-failure"
        || (enabled && label == "deny-after-prefix"))
        retained = block;
    saw_first = true;
    page_delivered.notify_one();
    if (label == "caller-failure")
    {
        original = std::make_exception_ptr(std::runtime_error("consumer rejected its first page"));
        std::rethrow_exception(original);
    }
}

void ProjectionControl::record(Call call) noexcept
{
    std::lock_guard lock(mutex);
    try
    {
        calls.push_back(call);
    }
    catch (...)
    {
        observation_error = std::current_exception();
    }
}

void ProjectionControl::diagnose(std::exception_ptr error)
{
    const bool quota = enabled && (label == "deny-early" || label == "deny-after-prefix");
    require(label == "caller-failure" || quota, "unexpected native projection error");
    original_exception = original && error == original;
    require(original_exception, "the pipeline replaced the original exception");
    try
    {
        std::rethrow_exception(error);
    }
    catch (const TiFlashException & e)
    {
        require(quota && e.getError().is(Errors::Coprocessor::MemoryLimitExceeded), "wrong native quota error");
        error_class = e.getError().standardName();
        error_message = e.displayText();
    }
    catch (const std::runtime_error & e)
    {
        require(label == "caller-failure", "expected native quota error");
        error_class = "std::runtime_error";
        error_message = e.what();
    }
}

ProjectionJson::Ptr ProjectionControl::finish()
{
    if (observation_error)
        std::rethrow_exception(observation_error);
    ProjectionJson::Ptr result = new ProjectionJson;
    result->set("input_fields", inputs);
    result->set("result_fields", outputs);
    result->set("input_layout", input_layout);
    result->set("result_layout", result_layout);
    result->set("alias_pages", U64(alias_pages));
    result->set("error_class", error_class);
    result->set("error_message", error_message);
    result->set("original_exception", original_exception);
    if (retained)
    {
        const auto origin = std::this_thread::get_id();
        std::async(std::launch::async, [&, page = std::move(retained)]() mutable {
            auto & first = page.getByPosition(0).column;
            auto & last = page.getByPosition(2).column;
            result->set("released_on_other_thread", std::this_thread::get_id() != origin);
            result->set("owners_before", U64(first->use_count()));
            ProjectionArray::Ptr rows = new ProjectionArray;
            TiForthBlocks::appendRows(page, *rows);
            result->set("retained_rows", rows);
            result->set("retained_fields", TiForthProjectionPipeline::fields(page));
            require(first == last, "retained page aliases no longer share their input");
            first.reset();
            result->set("owners_after_first_release", U64(last->use_count()));
            page.clear();
        }).get();
    }
    if (reservation)
    {
        ProjectionJson::Ptr r = new ProjectionJson;
        r->set("before", Poco::Int64(reservation->before));
        r->set("charge", Poco::Int64(reservation->charge));
        r->set("after", Poco::Int64(reservation->after));
        r->set("original_limit", Poco::Int64(reservation->original_limit));
        r->set("restored_limit", Poco::Int64(reservation->restored_limit));
        result->set("quota_reservation", r);
    }
    std::map<uintptr_t, size_t> live;
    size_t next = 0;
    ProjectionArray::Ptr observed = new ProjectionArray;
    for (const auto & call : calls)
    {
        ProjectionJson::Ptr entry = new ProjectionJson;
        entry->set("action", call.allocation ? "alloc" : "free");
        entry->set("bytes", U64(call.bytes));
        entry->set("charge", U64(call.charge));
        entry->set("status", call.status);
        entry->set("before", Poco::Int64(call.before));
        entry->set("after", Poco::Int64(call.after));
        entry->set("limit", Poco::Int64(call.limit));
        if (!call.status)
        {
            if (call.allocation)
                require(call.address && live.emplace(call.address, ++next).second, "duplicate live Arrow grant");
            entry->set("allocation", U64(live.at(call.address)));
            if (!call.allocation)
                live.erase(call.address);
        }
        observed->add(entry);
    }
    require(live.empty(), "projection grant outlived last owner");
    result->set("memory_calls", observed);
    return result;
}
} // namespace DB::tests
