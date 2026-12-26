#include <Common/MemoryTracker.h>
#include <Common/TiFlashException.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <IO/Buffer/WriteBufferFromString.h>
#include <Interpreters/ProcessList.h>
#include <Operators/AutoPassThroughHashAggContext.h>
#include <TiDB/Schema/TiDB.h>

#include "HostTest.h"
#include "../../tiflash-pipeline-count/State.h"

#include <chrono>
#include <map>
#include <optional>
#include <set>
#include <thread>

namespace DB::tests
{
class TiForthCountTest : public TiForthHostTest
{
protected:
    TiForthCount::Table addKeys(const String & name, simdjson::dom::array keys)
    {
        auto type = std::make_shared<DataTypeInt64>();
        const bool nullable = name == "nullable_t" || name == "nullable_control";
        DataTypePtr group_type = nullable ? makeNullable(type) : type;
        auto ids = ColumnInt64::create();
        auto groups = group_type->createColumn();
        for (auto key : keys)
        {
            ids->getData().push_back(static_cast<Int64>(10000 + groups->size()));
            if (key.is_null())
                groups->insertDefault();
            else
                groups->insert(Field(Int64(key.get_int64().value())));
        }
        Block input{{std::move(ids), type, "stored_id"}, {std::move(groups), group_type, "stored_group"}};
        context.addMockTable(
            "tiforth", name,
            {{"stored_id", TiDB::TP::TypeLongLong, false}, {"stored_group", TiDB::TP::TypeLongLong, nullable}},
            input.getColumnsWithTypeAndName(), 1);
        return {context.mockStorage()->getTableInfo("tiforth." + name).id, input.cloneEmpty()};
    }
};

TEST_F(TiForthCountTest, GroupsQuotaRecoveryAndRetainedOwner)
{
    using namespace TiForthCount;
    simdjson::dom::parser parser;
    const auto fixture = parser.load(inputPath()).value();
    std::map<String, TiForthCount::Table> tables;
    for (auto item : fixture["tables"].get_object().value())
        tables.emplace(String(item.key), addKeys(String(item.key), item.value.get_array().value()));
    MemoryTrackerPtr failed_tracker;
    std::map<String, HostResult> results;

    // These quotas are far below the 1 MiB a thread may hold unsubmitted. Native
    // aggregation runs first, with that allowance; TiForth then runs without it,
    // so a quota refuses the same allocation every time. There is no way back.
    const auto cases = fixture["cases"].get_array().value();
    for (size_t step = 0; step < 2 * cases.size(); ++step)
    {
        const bool enabled = step >= cases.size();
        if (step == cases.size())
            CurrentMemoryTracker::disableThreshold();
        const auto spec = cases.at(step % cases.size()).value();
        const String name(spec["name"].get_string().value());
        SCOPED_TRACE(name);
        const auto & table = tables.at(String(spec["table"].get_string().value()));
        const bool count_key = spec["count_key"].get_bool().value();
        const auto limit = spec["limit"].get_uint64().value();
        const auto optional_size = [&](const char * key, size_t fallback = 0) {
            const auto field = spec[key];
            return field.error() ? fallback : static_cast<size_t>(field.get_uint64().value());
        };
        const auto expected_site = optional_size("expected_denied_site");
        // A refused case can resume on the same input and fixture with this budget.
        const auto resume_limit = optional_size("resume_limit");
        MemoryTrackerPtr refused_tracker;
        const auto queue_capacity = optional_size("queue_capacity");
        const bool queue_control = name.starts_with("queue_");
        const auto retain_page = optional_size("retain_page", name == "retained_owner" ? 1 : 0);
        auto output = CountOutput::KeyCount;
        if (name == "reordered")
            output = CountOutput::Reordered;
        else if (name == "computed")
            output = CountOutput::Computed;
        auto request = requestFor(table, count_key, output);
        const bool has_parent = output != CountOutput::KeyCount;

        auto & modes = results[name];
        if (has_parent && !enabled)
        {
            HostResult::Ptr full = new HostResult;
            HostRows::Ptr fields = new HostRows, names = new HostRows, rows = new HostRows;
            const auto & archived = request.root_executor().projection().child().aggregation().child().tbl_scan();
            for (int i = 0; i < archived.columns_size(); ++i)
            {
                fields->add(TiForthBlocks::hexBytes(archived.columns(i).SerializeAsString()));
                names->add(table.header.getByPosition(i).name);
            }
            const auto actual_table = context.mockStorage()->getColumns(table.id);
            TiForthBlocks::appendRows(Block(actual_table), *rows);
            full->set("rows", rows);
            full->set("columns", names);
            full->set("table_column_hex", fields);
            full->set("dag_hex", TiForthBlocks::hexBytes(request.SerializeAsString()));
            modes.set("bound_fixture", full);
        }
        for (const bool resumed : {false, true})
        {
            if (resumed && !(enabled && resume_limit))
                continue;
            const UInt64 budget = resumed ? resume_limit : limit;
            if (enabled && has_parent)
                continue; // Full parent and child run together in the complete DAG suite.
            HostResult::Ptr result;
            MemoryTrackerPtr tracker;
            std::shared_ptr<TiForthCount::Audit> audit;
            std::unique_ptr<void, decltype(&flash_count_slice_drop)> retained{nullptr, flash_count_slice_drop};
            std::unique_ptr<TiForthGroupedCount::RetainedTrackerChain> native_origin;
            Block retained_native;
            String diagnostic;
            const bool matched_budget = name == "refusal_matched_budget";
            const bool expected_denial = (name == "refusal" || matched_budget || expected_site) && enabled && !resumed;
            std::optional<std::pair<Int64, UInt64>> expected_retained_row;
            {
                auto query = queryContext(name + (resumed ? "_resumed" : enabled ? "_on" : "_off"));
                query.setSetting("max_memory_usage", Field(budget));
                const auto block_rows = spec["max_block_size"];
                if (!block_rows.error())
                    query.setSetting("max_block_size", Field(UInt64(block_rows.get_uint64().value())));
                HostRows::Ptr result_page_rows = new HostRows;
                size_t consumer_parked_page = 0;
                TiForthCount::Run run(query, enabled, true, retain_page);
                run.requested_queue_capacity = queue_capacity;
                run.hold_consumer = optional_size("hold_consumer") != 0;
                run.mock_scan_page_rows = optional_size("scan_block_size");
                run.output_pressure_page = optional_size("output_pressure_page");
                run.output_pressure_allowance = optional_size("output_pressure_allowance");
                ASSERT_EQ(active.exchange(&run), nullptr);
                tracing = true;
                SCOPE_EXIT({ tracing = false; active = nullptr; });
                result = runPipeline(query, request, [&](const Block & page) {
                    result_page_rows->add(U64(page.rows()));
#ifdef TIFORTH_COUNT_QUEUE_OWNERSHIP_PROBE
                    if (queue_control)
                        recordDeliveredOwnership(run, page, result_page_rows->size());
#endif
                    if (run.hold_consumer && result_page_rows->size() == 1)
                    {
                        std::unique_lock lock(run.wait_mutex);
                        run.first_result_popped = true;
                        run.queue_progress.notify_one();
                        const auto target = run.queue_capacity + 2;
                        require(run.queue_progress.wait_for(lock, std::chrono::seconds(5), [&] {
                            return run.registered_page == target;
                        }), "consumer did not observe the target native full-queue wait");
                        consumer_parked_page = run.registered_page;
                    }
                }, [&](std::exception_ptr exception) {
                    try
                    {
                        std::rethrow_exception(exception);
                    }
                    catch (const std::exception & failure)
                    {
                        const auto * flash = dynamic_cast<const TiFlashException *>(&failure);
                        if (!flash)
                            throw;
                        const auto & error = *flash;
                        if (!error.getError().is(Errors::Coprocessor::MemoryLimitExceeded))
                            throw;
                        EXPECT_EQ(exception, run.audit->error);
                        diagnostic = error.displayText();
                    }
                }, &tracker);
                audit = run.audit;
                EXPECT_EQ(!diagnostic.empty(), expected_denial);
                if (expected_denial)
                {
                    EXPECT_EQ(audit->denied_version, 1);
                    EXPECT_GT(audit->denied_site, 0);
                    EXPECT_GT(audit->denied_charge, 0);
                    if (expected_site)
                    {
                        EXPECT_EQ(audit->denied_site, expected_site);
                        if (const auto charge = optional_size("expected_denied_charge"))
                            EXPECT_EQ(audit->denied_charge, charge);
                    }
                }
                EXPECT_FALSE(run.audit->pending_input.load());
                // An error can bypass convergent construction. Release the BP fragment before reading final accounting.
                run.fragment.reset();

                size_t native_calls = 0, delegated_calls = 0, projection_calls = 0;
                for (const auto & event : *run.events)
                {
                    const auto call = event.extract<HostResult::Ptr>();
                    const auto op = call->getValue<String>("op");
                    const auto action = call->getValue<String>("action");
                    native_calls += op == "AggregateBuildSinkOp" && action == "prefix";
                    delegated_calls += op == "TiForthCountBuildSinkOp" && action == "write";
                    projection_calls += op == "ExpressionTransformOp" && action == "prefix";
                }
                // Allocation failure may interrupt the sink before its completed write event.
                const auto bp_calls = delegated_calls + (audit->denied_version != 0);
                const bool delegated = bp_calls > 0;
                // A binding decline runs the aggregate natively before any
                // route is committed: it is never a statement error.
                const bool declined = !run.declines.empty();
                EXPECT_EQ(run.bind_attempts, size_t(enabled && !declined));
                EXPECT_EQ(delegated, enabled && !declined);
                if (has_parent)
                    EXPECT_GT(projection_calls, 0);
                EXPECT_EQ(native_calls > 0, !enabled || declined);
                EXPECT_EQ(run.route == Route::Selected, delegated);
                HostResult::Ptr evidence = new HostResult;
                evidence->set("bind_attempts", U64(run.bind_attempts));
                HostRows::Ptr programs = new HostRows;
                for (const auto & submitted : run.submitted_aggregations)
                    programs->add(TiForthBlocks::hexBytes(submitted));
                evidence->set("bound_plans", programs);
                if (declined)
                {
                    HostRows::Ptr declines = new HostRows;
                    for (const auto & decline : run.declines)
                    {
                        HostResult::Ptr item = new HostResult;
                        item->set("executor_id", decline.executor_id);
                        item->set("reason", decline.code);
                        item->set("cause", decline.cause);
                        declines->add(item);
                    }
                    evidence->set("declines", declines);
                }
                evidence->set("bp_calls", U64(bp_calls));
                evidence->set("native_calls", U64(native_calls));
                if (has_parent)
                    evidence->set("native_projection_calls", U64(projection_calls));
                evidence->set("merge_calls", U64(run.merges));
                evidence->set("denied_charge", U64(audit->denied_charge));
                evidence->set("denied_version", U64(audit->denied_version));
                evidence->set("denied_site", U64(audit->denied_site));
                evidence->set("live_at_denial", I64(audit->live_at_denial));
                evidence->set("bp_bytes_at_denial", U64(audit->bp_bytes_at_denial));
                evidence->set("native_bytes_at_denial", I64(audit->live_at_denial - I64(audit->bp_bytes_at_denial)));
                result->set("quota_bytes", I64(tracker->getLimit()));
                if (run.output_pressure_limit)
                {
                    result->set("output_pressure_page", U64(run.output_pressure_page));
                    result->set("output_pressure_limit", I64(run.output_pressure_limit));
                }
                result->set("fixture_budget_bytes", U64(budget));
                result->set("result_page_rows", result_page_rows);
                result->set("mock_scan_buffer_bytes", U64(run.mock_scan_buffer_bytes));
                HostRows::Ptr scan_pages = new HostRows;
                for (const auto page_rows : run.source_pages)
                    scan_pages->add(U64(page_rows));
                result->set("source_pages", scan_pages);
                evidence->set("failure_phase", audit->failure_phase ? audit->failure_phase : "");
                evidence->set("input_releases", U64(audit->inputs.load()));
                result->set("route", delegated ? "tiforth" : "native");
                result->set("route_evidence", evidence);
                result->set("source_keys", run.source_keys);
                if (!diagnostic.empty())
                {
                    result->set("error", diagnostic);
                    result->set("error_code", "FLASH:Coprocessor:MemoryLimitExceeded");
                }
                if (retain_page && retain_page <= run.offer_pages.size())
                {
                    size_t row = 0;
                    for (size_t i = 1; i < retain_page; ++i)
                        row += run.offer_pages[i - 1];
                    expected_retained_row = run.offered_rows.at(row);
                }
                if (queue_control)
                {
                    EXPECT_EQ(run.queue_capacity, queue_capacity ? queue_capacity : 5);
                    result->set("requested_queue_capacity", U64(queue_capacity));
                    result->set("queue_capacity", U64(run.queue_capacity));
                    result->set("queued_pages", U64(run.queued_pages));
                    result->set("consumer_observed_park", consumer_parked_page != 0);
                    result->set("consumer_parked_page", U64(consumer_parked_page));
                    HostRows::Ptr offered = new HostRows;
                    for (const auto & [key, count] : run.offered_rows)
                    {
                        HostRows::Ptr row = new HostRows;
                        row->add(I64(key));
                        row->add(U64(count));
                        offered->add(row);
                    }
                    result->set("offered_rows", offered);
#ifdef TIFORTH_COUNT_QUEUE_OWNERSHIP_PROBE
                    HostResult::Ptr ownership = new HostResult;
                    ownership->set("offers", run.ownership_offers);
                    ownership->set("attempts", run.ownership_pushes);
                    ownership->set("deliveries", run.ownership_deliveries);
                    result->set("ownership", ownership);
#endif
                }
                retained = std::move(run.retained);
                native_origin = std::move(run.retained_native_origin);
                retained_native = std::move(run.retained_native);
            }

            const auto registered = context.context->getProcessList().size();
            EXPECT_EQ(registered, 0);
            result->set("registered_after_close", U64(registered));
            const auto after_close = tracker->get();
            result->set("tracker_after_close", I64(after_close));
            EXPECT_EQ(bool(retained), expected_retained_row.has_value() && enabled);
            EXPECT_EQ(bool(retained_native), expected_retained_row.has_value() && !enabled);
            if (expected_retained_row)
            {
                EXPECT_GT(after_close, 0);
                auto parent = TiForthGroupedCount::RetainedTrackerChain::parentOf(tracker);
                ASSERT_TRUE(parent);
                auto unrelated = MemoryTracker::create();
                unrelated->alloc(733);
                const auto parent_before = parent->get();
                auto global = TiForthGroupedCount::RetainedTrackerChain::parentOf(parent);
                ASSERT_TRUE(global);
                result->set("global_before_release", I64(global->get()));
                result->set("parent_before_release", I64(parent_before));
                result->set("unrelated_before_release", I64(unrelated->get()));
                Int64 held_key = 0, held_count = 0;
                std::exception_ptr failure;
                std::thread last_owner([&] {
                    try
                    {
                        MemoryTrackerSetter worker(true, unrelated.get());
                        audit->last_consumer = std::this_thread::get_id();
                        if (retained)
                        {
                            require(flash_count_slice_read(retained.get(), &held_key, &held_count) == 0, "unreadable retained COUNT row");
                            retained.reset();
                        }
                        else
                        {
                            {
                                MemoryTrackerSetter origin(true, tracker.get());
                                held_key = (*retained_native.getByPosition(0).column)[0].safeGet<Int64>();
                                held_count = (*retained_native.getByPosition(1).column)[0].safeGet<UInt64>();
                                retained_native.clear();
                            }
                            native_origin.reset();
                        }
                    }
                    catch (...)
                    {
                        failure = std::current_exception();
                    }
                });
                last_owner.join();
                if (failure)
                    std::rethrow_exception(failure);
                EXPECT_EQ(expected_retained_row->first, held_key);
                EXPECT_EQ(expected_retained_row->second, static_cast<UInt64>(held_count));
                HostRows::Ptr retained_row = new HostRows;
                retained_row->add(I64(held_key));
                retained_row->add(U64(held_count));
                EXPECT_EQ(unrelated->get(), 733);
                EXPECT_NE(audit->producer, std::thread::id{});
                EXPECT_NE(audit->producer, audit->last_consumer);
                EXPECT_EQ(audit->off_thread_keys.load(), enabled ? 1 : 0);
                EXPECT_EQ(audit->off_thread_counts.load(), enabled ? 1 : 0);
                EXPECT_EQ(parent_before - parent->get(), after_close - tracker->get());
                result->set("unrelated_after_release", I64(unrelated->get()));
                result->set("parent_after_release", I64(parent->get()));
                result->set("global_after_release", I64(global->get()));
                EXPECT_EQ(parent->get(), 0);
                EXPECT_EQ(global->get(), 0);
                result->set("retained_bytes", I64(after_close - tracker->get()));
                result->set("released_off_producer", audit->producer != audit->last_consumer);
                result->set("off_thread_key_releases", U64(audit->off_thread_keys.load()));
                result->set("off_thread_count_releases", U64(audit->off_thread_counts.load()));
                result->set("retained_row", retained_row);
                unrelated->free(733);
            }
            EXPECT_EQ(tracker->get(), 0);
            EXPECT_EQ(audit->grants.load(), audit->releases.load());
            EXPECT_EQ(audit->live_grant_bytes.load(), 0);
            result->set("tracker_after_release", I64(tracker->get()));
            result->set("grants", U64(audit->grants.load()));
            result->set("releases", U64(audit->releases.load()));
            HostRows::Ptr product_sites = new HostRows;
            size_t product_grants = 0;
            {
                std::lock_guard product_lock(audit->product_sites_mutex);
                for (const auto & [site, grants] : audit->product_sites)
                {
                    EXPECT_EQ(grants.allocations, grants.refunds);
                    EXPECT_EQ(grants.admitted, grants.refunded);
                    HostResult::Ptr details = new HostResult;
                    details->set("version", U64(site.first));
                    details->set("site", U64(site.second));
                    details->set("allocations", U64(grants.allocations));
                    details->set("refunds", U64(grants.refunds));
                    details->set("admitted", U64(grants.admitted));
                    details->set("refunded", U64(grants.refunded));
                    product_sites->add(details);
                    product_grants += grants.allocations;
                }
            }
            EXPECT_EQ(product_grants, audit->grants.load());
            result->set("product_allocations", product_sites);
            if (name.starts_with("quota_"))
            {
                HostRows::Ptr grants_by_site = new HostRows;
                HostRows::Ptr releases_by_site = new HostRows;
                for (const auto & grants : audit->site_grants)
                    grants_by_site->add(U64(grants.load()));
                for (const auto & releases : audit->site_releases)
                    releases_by_site->add(U64(releases.load()));
                result->set("site_grants", grants_by_site);
                result->set("site_releases", releases_by_site);
                auto parent = TiForthGroupedCount::RetainedTrackerChain::parentOf(tracker);
                ASSERT_TRUE(parent);
                auto global = TiForthGroupedCount::RetainedTrackerChain::parentOf(parent);
                ASSERT_TRUE(global);
                result->set("parent_after_release", I64(parent->get()));
                result->set("global_after_release", I64(global->get()));
            }
            if (expected_denial && !matched_budget)
                failed_tracker = tracker;
            if (enabled && (name == "recovery" || name == "quota_one_recovered" || name == "queue_eight_recovered"))
            {
                EXPECT_TRUE(failed_tracker);
                EXPECT_NE(tracker, failed_tracker);
                EXPECT_EQ(failed_tracker->get(), 0);
                result->set("fresh_tracker", true);
                result->set("failed_tracker_after_recovery", I64(failed_tracker->get()));
            }
            if (expected_denial && resume_limit)
                refused_tracker = tracker;
            if (resumed)
            {
                ASSERT_TRUE(refused_tracker);
                EXPECT_NE(tracker, refused_tracker);
                EXPECT_EQ(refused_tracker->get(), 0);
                result->set("fresh_tracker", true);
                result->set("refused_tracker_after_resume", I64(refused_tracker->get()));
            }
            modes.set(resumed ? "resumed" : enabled ? "on" : "off", result);
        }
        if (enabled)
            report("count/" + name, modes);
    }
}
class TiForthHashAggTest : public TiForthHostTest
{
protected:
    TiForthCount::Table addInput(const String & name, bool empty)
    {
        const auto signed_type = std::make_shared<DataTypeInt8>();
        const auto unsigned_type = std::make_shared<DataTypeUInt64>();
        const auto value_type = std::make_shared<DataTypeInt64>();
        Block input{
            {makeNullable(signed_type), "stored_group"},
            {unsigned_type, "group_unsigned"},
            {makeNullable(value_type), "value"},
            {makeNullable(value_type), "tuple_value"},
        };
        input = input.cloneEmpty();
        if (!empty)
        {
            auto columns = input.mutateColumns();
            constexpr UInt64 high = std::numeric_limits<UInt64>::max();
            for (const auto & [key, unsigned_key, value, tuple] : std::vector<std::tuple<Field, UInt64, Field, Field>>{
                     {Field(Int64(-5)), high, Field(Int64(6)), Field(Int64(3))},
                     {Field(Int64(-5)), high, Field(Int64(6)), Field(Int64(3))},
                     {Field(Int64(-5)), high, Field(Int64(6)), Field(Int64(4))},
                     {Field(Int64(-5)), high, Field(Int64(9)), Field()},
                     {Field(Int64(-5)), high, Field(), Field(Int64(2))},
                     {Field(Int64(-5)), 2, Field(Int64(7)), Field(Int64(0))},
                     {Field(), high, Field(), Field()},
                 })
            {
                columns[0]->insert(key);
                columns[1]->insert(Field(unsigned_key));
                columns[2]->insert(value);
                columns[3]->insert(tuple);
            }
            input.setColumns(std::move(columns));
        }
        context.addMockTable("tiforth", name,
            {{"stored_group", TiDB::TP::TypeTiny, true},
             {"group_unsigned", TiDB::TP::TypeLongLong, false},
             {"value", TiDB::TP::TypeLongLong, true},
             {"tuple_value", TiDB::TP::TypeLongLong, true}},
            input.getColumnsWithTypeAndName(), 1);
        return {context.mockStorage()->getTableInfo("tiforth." + name).id, input.cloneEmpty()};
    }

    tipb::DAGRequest request(const TiForthCount::Table & table, bool grouped)
    {
        auto request = TiForthCount::requestFor(table, false, TiForthCount::CountOutput::KeyCount);
        auto & aggregate = *request.mutable_root_executor()->mutable_aggregation();
        auto & scan = *aggregate.mutable_child()->mutable_tbl_scan();
        scan.mutable_columns(0)->set_tp(TiDB::TypeTiny);
        scan.mutable_columns(1)->set_flag(TiDB::ColumnFlagNotNull | TiDB::ColumnFlagUnsigned);
        auto column = [&](size_t slot) {
            const auto & storage = scan.columns(slot);
            tipb::Expr expr;
            expr.set_tp(tipb::ColumnRef);
            expr.mutable_field_type()->set_tp(storage.tp());
            expr.mutable_field_type()->set_flag(storage.flag());
            expr.mutable_field_type()->set_flen(storage.columnlen());
            WriteBufferFromOwnString encoded;
            encodeDAGInt64(slot, encoded);
            expr.set_val(encoded.releaseStr());
            return expr;
        };
        if (grouped)
        {
            *aggregate.mutable_group_by(0) = column(0);
            *aggregate.add_group_by() = column(1);
        }
        else
            aggregate.clear_group_by();
        const auto rows = aggregate.agg_func(0);
        auto & nonnull = *aggregate.add_agg_func();
        nonnull = rows;
        *nonnull.add_children() = column(2);
        auto & null = *aggregate.add_agg_func();
        null = rows;
        null.add_children()->set_tp(tipb::Null);
        null.mutable_children(0)->mutable_field_type()->set_tp(TiDB::TypeNull);
        auto & distinct = *aggregate.add_agg_func();
        distinct = rows;
        distinct.set_has_distinct(true);
        *distinct.add_children() = column(2);
        *distinct.add_children() = column(3);
        request.clear_output_offsets();
        if (grouped)
        {
            request.add_output_offsets(4);
            request.add_output_offsets(5);
        }
        for (int i = 0; i < 4; ++i)
            request.add_output_offsets(i);
        return request;
    }
};

TEST_F(TiForthHashAggTest, PhysicalMultiKeyAndCountCalls)
{
    using namespace TiForthCount;
    const auto table = addInput("multi_hash_agg", false);
    const auto empty = addInput("empty_hash_agg", true);
    using Row = std::tuple<std::optional<Int64>, UInt64, UInt64, UInt64, UInt64, UInt64>;
    constexpr UInt64 high = std::numeric_limits<UInt64>::max();
    const std::array<std::multiset<Row>, 4> expected{
        std::multiset<Row>{{-5, high, 5, 4, 0, 2}, {-5, 2, 1, 1, 0, 1}, {{}, high, 1, 0, 0, 0}},
        std::multiset<Row>{{{}, 0, 7, 5, 0, 3}},
        std::multiset<Row>{},
        std::multiset<Row>{{{}, 0, 0, 0, 0, 0}},
    };
    const std::array<String, 4> names{"grouped", "global", "empty_grouped", "empty_global"};
    for (size_t test = 0; test < expected.size(); ++test)
    {
        const bool grouped = test % 2 == 0;
        const auto req = request(test < 2 ? table : empty, grouped);
        HostResult modes;
        for (const bool enabled : {false, true})
        {
            SCOPED_TRACE(names[test] + (enabled ? "_on" : "_off"));
            auto query = queryContext(names[test] + (enabled ? "_on" : "_off"));
            query.setSetting("count_distinct_implementation", "uniqExact");
            query.setSetting("max_block_size", Field(UInt64{2}));
            TiForthCount::Run run(query, enabled, false, 0);
            ASSERT_EQ(active.exchange(&run), nullptr);
            SCOPE_EXIT({ active = nullptr; });
            std::multiset<Row> seen;
            HostRows::Ptr pages = new HostRows;
            MemoryTrackerPtr tracker;
            auto out = runPipeline(query, req, [&](const Block & block) {
                pages->add(U64(block.rows()));
                ASSERT_EQ(block.columns(), grouped ? 6 : 4);
                size_t count = grouped ? 2 : 0;
                if (grouped)
                {
                    EXPECT_EQ(block.getByPosition(0).type->getName(), "Nullable(Int8)");
                    EXPECT_EQ(block.getByPosition(1).type->getName(), "UInt64");
                }
                for (size_t i = count; i < block.columns(); ++i)
                    EXPECT_EQ(block.getByPosition(i).type->getName(), "UInt64");
                for (size_t row = 0; row < block.rows(); ++row)
                {
                    const auto key = grouped ? (*block.getByPosition(0).column)[row] : Field();
                    const auto ukey = grouped ? block.getByPosition(1).column->getUInt(row) : 0;
                    seen.emplace(key.isNull() ? std::nullopt : std::optional{key.safeGet<Int64>()}, ukey,
                        block.getByPosition(count).column->getUInt(row), block.getByPosition(count + 1).column->getUInt(row),
                        block.getByPosition(count + 2).column->getUInt(row), block.getByPosition(count + 3).column->getUInt(row));
                }
            }, {}, &tracker);
            ASSERT_EQ(seen, expected[test]);
            ASSERT_EQ(run.bind_attempts, size_t(enabled));
            ASSERT_EQ(run.merges, size_t(enabled));
            ASSERT_EQ(run.native_aggregates, size_t(!enabled));
            ASSERT_FALSE(run.audit->pending_input.load());
            ASSERT_EQ(run.audit->grants.load(), run.audit->releases.load());
            ASSERT_EQ(tracker->get(), 0);
            out->set("route", enabled ? "tiforth" : "native");
            out->set("pages", pages);
            out->set("allocator_grants", U64(run.audit->grants.load()));
            out->set("allocator_releases", U64(run.audit->releases.load()));
            modes.set(enabled ? "on" : "off", out);
        }
        report("hash_agg/" + names[test], modes);
    }
}

TEST_F(TiForthHashAggTest, ScalarStreamAggNativeDag)
{
    using namespace TiForthCount;
    const auto table = addInput("scalar_stream_nonempty", false);
    const auto empty = addInput("scalar_stream_empty", true);
    for (const bool is_empty : {false, true})
    {
        auto req = request(is_empty ? empty : table, false);
        auto & root = *req.mutable_root_executor();
        root.set_tp(tipb::TypeStreamAgg);
        auto & aggregate = *root.mutable_aggregation();
        aggregate.mutable_agg_func()->RemoveLast();
        req.mutable_output_offsets()->RemoveLast();
        const std::array<UInt64, 3> expected = is_empty
            ? std::array<UInt64, 3>{0, 0, 0}
            : std::array<UInt64, 3>{7, 5, 0};
        HostResult modes;
        for (const bool enabled : {false, true})
        {
            SCOPED_TRACE(enabled);
            auto query = queryContext(enabled ? "scalar_stream_on" : "scalar_stream_off");
            query.setSetting("max_block_size", Field(UInt64{2}));
            TiForthCount::Run run(query, enabled, false, 0);
            ASSERT_EQ(active.exchange(&run), nullptr);
            SCOPE_EXIT({ active = nullptr; });
            size_t delivered = 0;
            auto out = runPipeline(query, req, [&](const Block & block) {
                ASSERT_EQ(block.columns(), expected.size());
                for (size_t i = 0; i < block.columns(); ++i)
                {
                    EXPECT_EQ(block.getByPosition(i).type->getName(), "UInt64");
                    for (size_t row = 0; row < block.rows(); ++row)
                        EXPECT_EQ(block.getByPosition(i).column->getUInt(row), expected[i]);
                }
                delivered += block.rows();
            });
            ASSERT_EQ(delivered, 1);
            ASSERT_EQ(run.bind_attempts, size_t(enabled));
            ASSERT_EQ(run.merges, size_t(enabled));
            ASSERT_EQ(run.native_aggregates, size_t(!enabled));
            ASSERT_EQ(run.audit->grants.load(), run.audit->releases.load());
            out->set("root_executor", "TypeStreamAgg");
            out->set("route", enabled ? "tiforth" : "native");
            modes.set(enabled ? "on" : "off", out);
        }
        report(is_empty ? "scalar_stream/empty" : "scalar_stream/nonempty", modes);
    }

    auto keyed = request(table, true);
    keyed.mutable_root_executor()->set_tp(tipb::TypeStreamAgg);
    HostResult modes;
    for (const bool enabled : {false, true})
    {
        auto query = queryContext(enabled ? "keyed_stream_on" : "keyed_stream_off");
        TiForthCount::Run run(query, enabled, false, 0);
        ASSERT_EQ(active.exchange(&run), nullptr);
        SCOPE_EXIT({ active = nullptr; });
        String diagnostic;
        try
        {
            runPipeline(query, keyed);
        }
        catch (const std::runtime_error & error)
        {
            diagnostic = error.what();
        }
        ASSERT_NE(diagnostic.find("Group by key is not supported in StreamAgg"), String::npos);
        ASSERT_EQ(run.bind_attempts, 0);
        ASSERT_EQ(run.native_aggregates, 0);
        HostResult::Ptr rejected = new HostResult;
        rejected->set("root_executor", "TypeStreamAgg");
        rejected->set("error", diagnostic);
        modes.set(enabled ? "on" : "off", rejected);
    }
    report("scalar_stream/keyed_rejected", modes);
}

TEST_F(TiForthHashAggTest, ScalarPhysicalPartialAndLocal)
{
    using namespace TiForthCount;
    const auto table = addInput("scalar_physical_nonempty", false);
    const auto empty = addInput("scalar_physical_empty", true);
    for (const auto & [local, final, name] : std::array{
             std::tuple{false, false, "partial"},
             std::tuple{true, false, "local_partial"},
             std::tuple{true, true, "local_final"}})
    {
        for (const bool is_empty : {false, true})
        {
            const String id = String(name) + (is_empty ? "_empty" : "_nonempty");
            auto req = request(is_empty ? empty : table, false);
            auto & root = *req.mutable_root_executor();
            if (local)
                root.set_fine_grained_shuffle_stream_count(1);
            auto & aggregate = *root.mutable_aggregation();
            aggregate.mutable_agg_func()->RemoveLast();
            req.mutable_output_offsets()->RemoveLast();
            for (auto & expression : *aggregate.mutable_agg_func())
                expression.set_aggfuncmode(final ? tipb::AggFunctionMode::FinalMode : tipb::AggFunctionMode::Partial1Mode);

            const std::array<UInt64, 3> expected = is_empty
                ? std::array<UInt64, 3>{0, 0, 0}
                : std::array<UInt64, 3>{7, 5, 0};
            HostResult modes;
            for (const bool enabled : {false, true})
            {
                SCOPED_TRACE(id + (enabled ? "_on" : "_off"));
                auto query = queryContext(id + (enabled ? "_on" : "_off"));
                query.setSetting("max_block_size", Field(UInt64{2}));
                TiForthCount::Run run(query, enabled, false, 0);
                ASSERT_EQ(active.exchange(&run), nullptr);
                SCOPE_EXIT({ active = nullptr; });
                size_t delivered = 0;
                MemoryTrackerPtr tracker;
                auto out = runPipeline(query, req, [&](const Block & block) {
                    ASSERT_EQ(block.columns(), expected.size());
                    for (size_t i = 0; i < block.columns(); ++i)
                    {
                        EXPECT_EQ(block.getByPosition(i).type->getName(), "UInt64");
                        for (size_t row = 0; row < block.rows(); ++row)
                            EXPECT_EQ(block.getByPosition(i).column->getUInt(row), expected[i]);
                    }
                    delivered += block.rows();
                }, {}, &tracker);
                ASSERT_EQ(delivered, size_t(final || !is_empty));
                ASSERT_EQ(run.bind_attempts, size_t(enabled));
                ASSERT_EQ(run.merges, size_t(enabled && !local));
                ASSERT_EQ(run.pipe_transforms, size_t(enabled && local));
                ASSERT_EQ(run.native_aggregates, size_t(!enabled));
                ASSERT_EQ(run.audit->grants.load(), run.audit->releases.load());
                ASSERT_EQ(tracker->get(), 0);
                out->set("route", enabled ? "tiforth" : "native");
                out->set("aggregate_phase", final ? "Final" : "Partial1");
                out->set("local", local);
                modes.set(enabled ? "on" : "off", out);
            }
            report("scalar_hash/" + id, modes);
        }
    }
}

TEST_F(TiForthHashAggTest, PhysicalNonNullOperandOutsideGroup)
{
    using namespace TiForthCount;
    const auto table = addInput("nonnull_operand", false);
    auto req = request(table, true);
    auto & aggregate = *req.mutable_root_executor()->mutable_aggregation();
    const auto rows = aggregate.agg_func(0);
    const auto unrelated = aggregate.group_by(1);
    aggregate.mutable_group_by()->RemoveLast();
    aggregate.clear_agg_func();
    *aggregate.add_agg_func() = rows;
    auto & count = *aggregate.add_agg_func();
    count = rows;
    *count.add_children() = unrelated;
    req.clear_output_offsets();
    for (const auto offset : {2, 1, 0, 1})
        req.add_output_offsets(offset);
    HostResult modes;
    for (const bool enabled : {false, true})
    {
        auto query = queryContext(enabled ? "nonnull_operand_on" : "nonnull_operand_off");
        TiForthCount::Run run(query, enabled, false, 0);
        ASSERT_EQ(active.exchange(&run), nullptr);
        SCOPE_EXIT({ active = nullptr; });
        std::map<std::optional<Int64>, UInt64> seen;
        auto out = runPipeline(query, req, [&](const Block & block) {
            ASSERT_EQ(block.columns(), 4);
            for (size_t row = 0; row < block.rows(); ++row)
            {
                const auto key = (*block.getByPosition(0).column)[row];
                const auto value = block.getByPosition(1).column->getUInt(row);
                EXPECT_EQ(block.getByPosition(2).column->getUInt(row), value);
                EXPECT_EQ(block.getByPosition(3).column->getUInt(row), value);
                ASSERT_TRUE(seen.emplace(key.isNull() ? std::nullopt : std::optional{key.safeGet<Int64>()}, value).second);
            }
        });
        const std::map<std::optional<Int64>, UInt64> expected{{-5, 6}, {std::nullopt, 1}};
        ASSERT_EQ(seen, expected);
        ASSERT_EQ(run.bind_attempts, size_t(enabled));
        ASSERT_EQ(run.merges, size_t(enabled));
        ASSERT_EQ(run.native_aggregates, size_t(!enabled));
        ASSERT_EQ(run.audit->grants.load(), run.audit->releases.load());
        out->set("route", enabled ? "tiforth" : "native");
        modes.set(enabled ? "on" : "off", out);
    }
    report("hash_agg/nonnull_operand", modes);
}

TEST_F(TiForthHashAggTest, PhysicalForceStreamingAndIndependentLocal)
{
    using namespace TiForthCount;
    const MockColumnInfoVec schema{{"g", TiDB::TP::TypeLongLong, false}, {"v", TiDB::TP::TypeLongLong, true}};
    context.addMockTable(
        "tiforth", "stream_partial", schema,
        {toVec<Int64>("g", {7, 7, 8, 7}), toNullableVec<Int64>("v", {9, {}, {}, 3})}, 1);
    const auto switcher = std::make_shared<AutoPassThroughSwitcher>(true, tipb::TiFlashPreAggMode::ForceStreaming);
    const auto streaming = context.scan("tiforth", "stream_partial")
        .aggregation({Count(col("v"))}, {col("g")}, 0, switcher).build(context);
    streaming->mutable_root_executor()->mutable_aggregation()->mutable_agg_func(0)
        ->set_aggfuncmode(tipb::AggFunctionMode::Partial1Mode);

    constexpr size_t streams = 4;
    context.addExchangeReceiver(
        "count_partitioned", schema,
        {toVec<Int64>("g", {7, 9, 8, 7, 9, 11, 11, 8}), toNullableVec<Int64>("v", {9, {}, {}, 3, 2, {}, 8, {}})},
        streams, {schema.front()});
    const auto local = context.receive("count_partitioned", streams)
        .aggregation({Count(col("v"))}, {col("g")}, streams).build(context);
    ASSERT_EQ(local->root_executor().fine_grained_shuffle_stream_count(), streams);
    for (bool stream : {true, false})
    {
        const auto dop = stream ? 1 : streams;
        const auto & request = stream ? streaming : local;
        const String name = stream ? "force_streaming" : "local_partitions";
        HostResult modes;
        for (bool enabled : {false, true})
        {
            SCOPED_TRACE(name + (enabled ? "_on" : "_off"));
            auto query = queryContext(name + (enabled ? "_on" : "_off"));
            query.setSetting("max_block_size", Field(UInt64{2}));
            TiForthCount::Run run(query, enabled, false, 0);
            ASSERT_EQ(active.exchange(&run), nullptr);
            SCOPE_EXIT({ active = nullptr; });
            Rows seen;
            std::vector<size_t> pages;
            MemoryTrackerPtr tracker;
            auto out = runPipeline(query, *request, [&](const Block & block) {
                pages.push_back(block.rows());
                ASSERT_EQ(block.columns(), 2);
                EXPECT_EQ(block.getByPosition(0).type->getName(), "UInt64");
                EXPECT_EQ(block.getByPosition(1).type->getName(), stream ? "Int64" : "Nullable(Int64)");
                for (size_t row = 0; row < block.rows(); ++row)
                {
                    const auto c = (*block.getByPosition(0).column)[row].safeGet<UInt64>();
                    const auto k = (*block.getByPosition(1).column)[row].safeGet<Int64>();
                    seen.emplace_back(k, c);
                }
            }, {}, &tracker, dop);
            if (stream)
                ASSERT_EQ(seen, (Rows{{7, 1}, {7, 0}, {8, 0}, {7, 1}}));
            else
            {
                std::sort(seen.begin(), seen.end());
                ASSERT_EQ(seen, (Rows{{7, 2}, {8, 0}, {9, 1}, {11, 1}}));
            }
            ASSERT_EQ(pages, (stream ? std::vector<size_t>{2, 2} : std::vector<size_t>{1, 1, 1, 1}));
            ASSERT_EQ(run.merges, 0);
            ASSERT_EQ(run.bind_attempts, size_t(enabled));
            ASSERT_EQ(run.native_aggregates, size_t(!enabled));
            ASSERT_EQ(run.pipe_transforms, enabled ? dop : 0);
            ASSERT_EQ(tracker->get(), 0);
            const auto grants = run.audit->grants.load();
            const auto releases = run.audit->releases.load();
            ASSERT_EQ(grants, releases);
            ASSERT_EQ(run.audit->live_grant_bytes.load(), 0);
            // ForceStreaming writes COUNT partial columns with host memory.
            if (enabled)
                ASSERT_GT(grants, 0);
            size_t site_grants = 0;
            {
                std::lock_guard lock(run.audit->product_sites_mutex);
                for (const auto & [site, events] : run.audit->product_sites)
                {
                    SCOPED_TRACE(site.second);
                    EXPECT_EQ(events.allocations, events.refunds);
                    EXPECT_EQ(events.admitted, events.refunded);
                    site_grants += events.allocations;
                }
            }
            EXPECT_EQ(site_grants, grants);
            out->set("grants", U64(grants));
            out->set("releases", U64(releases));
            HostRows::Ptr page_sizes = new HostRows;
            for (size_t size : pages)
                page_sizes->add(U64(size));
            out->set("route", enabled ? "tiforth" : "native");
            out->set("pipeline_concurrency", U64(dop));
            out->set("agg_mode", tipb::AggFunctionMode_Name(request->root_executor().aggregation().agg_func(0).aggfuncmode()));
            out->set("transforms", U64(run.pipe_transforms));
            out->set("pages", page_sizes);
            modes.set(enabled ? "on" : "off", out);
        }
        report("hash_agg/" + name, modes);
    }
}

}
