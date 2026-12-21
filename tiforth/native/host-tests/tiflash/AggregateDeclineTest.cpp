#include <Common/Exception.h>
#include <Core/Field.h>
#include <Poco/JSON/Stringifier.h>
#include <TiDB/Schema/TiDB.h>

#include "HostTest.h"
#include "../../tiflash-bound/BoundPlan.h"
#include "../../tiflash-pipeline-count/State.h"

#include <functional>
#include <optional>
#include <set>
#include <sstream>

namespace DB::tests
{
// TiFlash runs each of these aggregates natively, but the adapter or TiForth
// does not bind it. The binding must decline before the aggregate's route is
// committed: no statement error, the native result, and a native route record
// with the inventory code and the decline as its cause. A broken planner
// contract is an internal error, never a SQL rejection.
//
// This fixture build's planner hands the binding no aggregate call names
// (host.patch), so only COUNT forms bind, and a DECIMAL MIN/MAX declines for
// its phase or call, not its type. gtest_aggregation_executor.cpp covers the
// server's named DECIMAL MIN/MAX, which binds on TiForth, a DECIMAL grouping
// key (F22) and a bridge decline of the ForceStreaming phase (F21) with the
// same route record.
class TiForthAggregateDeclineTest : public TiForthHostTest
{
protected:
    void SetUp() override
    {
        TiForthHostTest::SetUp();
        context.addMockTable(
            "tiforth",
            "decline",
            {{"g", TiDB::TP::TypeLongLong, false},
             {"v", TiDB::TP::TypeLongLong, true},
             {"d", TiDB::TP::TypeNewDecimal, true},
             {"s", TiDB::TP::TypeString, true}},
            {toVec<Int64>("g", {7, 7, 8, 7, 9, 8, 9, 7}),
             toNullableVec<Int64>("v", {9, {}, 3, 4, {}, 8, 2, 1}),
             createColumn<Nullable<Decimal32>>(
                 std::make_tuple(9, 1),
                 {"5.5", {}, "-2.4", "4.0", "-4.0", {}, "5.5", "0.0"},
                 "d"),
             toNullableVec<String>("s", {"a", "b", {}, "a", "c", "b", {}, "c"})});
    }

    using Setup = std::function<void(Context &, TiForthCount::Run &)>;

    struct Arm
    {
        std::multiset<String> rows;
        std::vector<TiForthCount::Run::Decline> declines;
        size_t bind_attempts = 0, native_aggregates = 0;
        bool selected = false;
        std::optional<TiForthBound::RouteDecision> route;
    };

    Arm runArm(
        const String & id, const tipb::DAGRequest & request, bool enabled, size_t concurrency, const Setup & setup)
    {
        auto query = queryContext(id + (enabled ? "_on" : "_off"));
        // This registration only observes the route records. With its switch
        // off it binds no expression, so the aggregate adapter alone decides.
        TiForthBound::Observation observed;
        TiForthBound::Registration routes(query, observed, false);
        TiForthCount::Run run(query, enabled, false, 0);
        if (setup)
            setup(query, run);
        TiForthCount::require(TiForthCount::active.exchange(&run) == nullptr, "another aggregate fixture is active");
        SCOPE_EXIT({ TiForthCount::active = nullptr; });
        const auto result = runPipeline(query, request, {}, {}, nullptr, concurrency);
        Arm arm;
        const auto rows = result->getArray("rows");
        for (size_t i = 0; i < rows->size(); ++i)
        {
            std::ostringstream row;
            Poco::JSON::Stringifier::stringify(rows->get(i), row);
            arm.rows.insert(row.str());
        }
        arm.declines = run.declines;
        arm.bind_attempts = run.bind_attempts;
        arm.native_aggregates = run.native_aggregates;
        arm.selected = run.route == TiForthCount::Route::Selected;
        arm.route = TiForthBound::routeDecision(query, request.root_executor().executor_id());
        return arm;
    }

    void expectDecline(
        const String & id,
        const tipb::DAGRequest & request,
        const char * code,
        const String & cause,
        size_t concurrency = 1,
        const Setup & setup = {})
    {
        const auto off = runArm(id, request, false, concurrency, setup);
        const auto on = runArm(id, request, true, concurrency, setup);
        // The statement completed natively with the native rows.
        EXPECT_FALSE(on.rows.empty());
        EXPECT_EQ(on.rows, off.rows);
        EXPECT_TRUE(off.declines.empty());
        ASSERT_EQ(on.declines.size(), 1) << "bind_attempts=" << on.bind_attempts
                                         << " native_aggregates=" << on.native_aggregates
                                         << " selected=" << on.selected << " rows=" << on.rows.size()
                                         << " route_reason=" << (on.route ? on.route->native_reason : "none")
                                         << " route_cause=" << (on.route ? on.route->cause : "none");
        EXPECT_EQ(on.declines[0].executor_id, request.root_executor().executor_id());
        EXPECT_EQ(on.declines[0].code, code);
        EXPECT_EQ(on.declines[0].cause, cause);
        // Nothing was committed: no bind attempt and no TiForth route.
        EXPECT_EQ(on.bind_attempts, 0);
        EXPECT_EQ(on.native_aggregates, 1);
        EXPECT_FALSE(on.selected);
        // The native route record reads this reason and cause (RouteLog.cpp).
        ASSERT_TRUE(on.route.has_value());
        EXPECT_EQ(on.route->native_reason, code);
        EXPECT_EQ(on.route->cause, cause);

        HostResult::Ptr enabled = new HostResult;
        enabled->set("route", "native");
        enabled->set("reason", on.route->native_reason);
        enabled->set("cause", on.route->cause);
        enabled->set("rows", Poco::UInt64(on.rows.size()));
        HostResult::Ptr disabled = new HostResult;
        disabled->set("route", "native");
        disabled->set("rows", Poco::UInt64(off.rows.size()));
        HostResult modes;
        modes.set("on", enabled);
        modes.set("off", disabled);
        report("aggregate_decline/" + id, modes);
    }

    // The mock column descriptor carries no DECIMAL precision. Declare the
    // stored DECIMAL(9,1) on the scan, keys and calls the way TiDB does, so
    // planning reaches the aggregate binding.
    std::shared_ptr<tipb::DAGRequest> aggregate(MockAstVec functions, MockAstVec keys)
    {
        auto request = context.scan("tiforth", "decline").aggregation(functions, keys).build(context);
        const auto declare = [](tipb::FieldType * type) {
            if (type->tp() != TiDB::TypeNewDecimal)
                return;
            type->set_flen(9);
            type->set_decimal(1);
        };
        auto * aggregation = request->mutable_root_executor()->mutable_aggregation();
        for (auto & call : *aggregation->mutable_agg_func())
        {
            declare(call.mutable_field_type());
            for (auto & argument : *call.mutable_children())
                declare(argument.mutable_field_type());
        }
        for (auto & key : *aggregation->mutable_group_by())
            declare(key.mutable_field_type());
        for (auto & column : *aggregation->mutable_child()->mutable_tbl_scan()->mutable_columns())
        {
            if (column.tp() != TiDB::TypeNewDecimal)
                continue;
            column.set_columnlen(9);
            column.set_decimal(1);
        }
        return request;
    }
};

TEST_F(TiForthAggregateDeclineTest, DecimalMinMaxRunsNatively)
{
    // Without call names a MIN/MAX binds neither in its declared FinalMode
    // phase nor, as a complete aggregate, as any COUNT form.
    expectDecline(
        "min_max_decimal_final",
        *aggregate({Max(col("d")), Min(col("d"))}, {col("g")}),
        "F21",
        "tiflash_aggregate_binding: a native phase or ordering requiring a different carrier");
    const auto complete = aggregate({Max(col("d")), Min(col("d"))}, {col("g")});
    for (auto & call : *complete->mutable_root_executor()->mutable_aggregation()->mutable_agg_func())
        call.set_aggfuncmode(tipb::AggFunctionMode::CompleteMode);
    expectDecline(
        "min_max_decimal_complete",
        *complete,
        "F23",
        "tiflash_aggregate_binding: an unresolved native aggregate function");
}

TEST_F(TiForthAggregateDeclineTest, DecimalGroupingKeyRunsNatively)
{
    expectDecline(
        "decimal_key",
        *aggregate({Count(col("v"))}, {col("d")}),
        "F22",
        "tiflash_aggregate_binding: a grouping key without bound native equality");
}

TEST_F(TiForthAggregateDeclineTest, SpillRunsNatively)
{
    // Native aggregation may spill under automatic memory revocation; TiForth
    // binds no spill service.
    expectDecline(
        "spill",
        *aggregate({Count(col("v"))}, {col("g")}),
        "F21",
        "tiflash_aggregate_binding: native aggregation spill without a bound spill service",
        1,
        [](Context & query, TiForthCount::Run &) {
            query.setSetting("auto_memory_revoke_trigger_threshold", Field(0.5));
        });
}

TEST_F(TiForthAggregateDeclineTest, MultipleBuildLanesRunNatively)
{
    // Without the server's multi-lane fragment, a blocking aggregate binds
    // one build lane only.
    expectDecline(
        "build_lanes",
        *aggregate({Count(col("v"))}, {col("g")}),
        "F19",
        "tiflash_aggregate_binding: a native concurrency that requires multiple build lanes",
        2);
}

TEST_F(TiForthAggregateDeclineTest, StringDistinctCountRunsNatively)
{
    // The mock binder compiles no countDistinct call: it drops it from the
    // aggregation. Mark a COUNT DISTINCT the way TiDB sends it.
    const auto request = aggregate({Count(col("s"))}, {col("g")});
    for (auto & call : *request->mutable_root_executor()->mutable_aggregation()->mutable_agg_func())
        call.set_has_distinct(true);
    expectDecline(
        "distinct_string",
        *request,
        "F25",
        "tiflash_aggregate_binding: a DISTINCT key type without a native equality proof",
        1,
        [](Context & query, TiForthCount::Run &) { query.setSetting("count_distinct_implementation", "uniqExact"); });
}

#ifdef TIFORTH_COUNT_GTEST_ACCOUNT
TEST_F(TiForthAggregateDeclineTest, BrokenPlannerContractIsInternal)
{
    const auto request = aggregate({Count(col("v"))}, {col("g")});
    // Call names the planner never hands over: one fewer than the calls, and
    // a name with no descriptor.
    struct Contract
    {
        String id;
        Names call_names;
        String check;
    };
    for (const auto & contract : std::vector<Contract>{
             {"internal_call_names", {}, "a different number of native aggregate calls"},
             {"internal_descriptor", {"no_such_descriptor"}, "a missing native aggregate descriptor"}})
    {
        SCOPED_TRACE(contract.id);
        auto query = queryContext(contract.id);
        TiForthCount::Run run(query, true, false, 0);
        run.planner_call_names = contract.call_names;
        ASSERT_EQ(TiForthCount::active.exchange(&run), nullptr);
        SCOPE_EXIT({ TiForthCount::active = nullptr; });
        std::exception_ptr failure;
        try
        {
            runPipeline(query, *request, {}, [&](std::exception_ptr error) { failure = error; });
        }
        catch (...)
        {
            failure = std::current_exception();
        }
        ASSERT_TRUE(failure);
        String message;
        bool sql_rejection = false;
        try
        {
            std::rethrow_exception(failure);
        }
        catch (const DB::Exception & error)
        {
            sql_rejection = error.code() == 1235;
            message = error.message();
        }
        catch (const std::exception & error)
        {
            message = error.what();
        }
        EXPECT_FALSE(sql_rejection) << message;
        EXPECT_EQ(message.find("TiForth does not support"), String::npos) << message;
        EXPECT_NE(message.find("internal error: TiForth aggregate binding: " + contract.check), String::npos)
            << message;
        // Neither a decline nor a committed route.
        EXPECT_TRUE(run.declines.empty());
        EXPECT_EQ(run.bind_attempts, 0);
        EXPECT_FALSE(run.route == TiForthCount::Route::Selected);

        HostResult::Ptr enabled = new HostResult;
        enabled->set("route", "internal_error");
        enabled->set("error", message);
        HostResult modes;
        modes.set("on", enabled);
        report("aggregate_decline/" + contract.id, modes);
    }
}
#endif
} // namespace DB::tests
