#include "LocateFixture.h"

#if defined(TIFORTH_LEGACY_FILTER)
#include "../../selection/tiflash-pipeline/State.h"
#else
#include "../../projection/tiflash-pipeline/State.h"
#endif

namespace DB::tests
{
class LegacyRelational : public LocateFixture
{
protected:
    HostResult::Ptr execute(
        const String & id,
        const TiForthProjectionPipeline::Table & table,
        simdjson::dom::element data,
        tipb::DAGRequest request,
        bool enabled)
    {
        auto query = queryContext(id);
#if defined(TIFORTH_LEGACY_FILTER)
        TiForthSelectionPipeline::Run run(query, enabled, true, table.header, data["rows"].get_array().value());
        TiForthSelectionPipeline::Registration registration(run);
        run.mock_storage = true;
#else
        (void)data;
        TiForthProjectionPipeline::Run run(query, table, enabled, true);
        TiForthProjectionPipeline::Registration registration(run);
#endif
        request.mutable_executors(0)->mutable_tbl_scan()->set_table_id(table.id);
        auto result = runPipeline(query, request, {}, {}, nullptr, 1, {}, true);
        auto & audit = *run.audit;
        size_t native_filter = 0, native_projection = 0;
        for (const auto & event : *run.events)
        {
            const auto call = event.extract<HostResult::Ptr>();
            if (call->getValue<String>("action") != "prefix")
                continue;
            const auto op = call->getValue<String>("op");
            native_filter += op == "FilterTransformOp";
            native_projection += op == "ExpressionTransformOp";
        }
#if defined(TIFORTH_LEGACY_FILTER)
        const auto bp_calls = audit.bp.inputs + audit.bp.finishes;
        const bool delegated = bp_calls > 0;
        const auto reason = run.reason;
        const auto fragments = audit.bp.finishes;
#else
        const auto bp_calls = audit.bp.pipe_calls;
        const bool delegated = audit.fragments > 0;
        const auto reason = audit.routing;
        const auto fragments = audit.fragments;
#endif
        EXPECT_TRUE(enabled || !delegated);
        EXPECT_EQ(audit.grants.load(), audit.releases.load());
        result->set("route", delegated ? "tiforth" : "native");
        result->set("binding", reason);
        result->set("native_filter", Poco::UInt64(native_filter));
        result->set("native_projection", Poco::UInt64(native_projection));
        result->set("bp_calls", Poco::UInt64(bp_calls));
        result->set("fragments", Poco::UInt64(fragments));
        result->set("source_eof", Poco::UInt64(run.eof));
        result->set("dag_hex", TiForthBlocks::hexBytes(request.SerializeAsString()));
        return result;
    }
};

TEST_F(LegacyRelational, OriginalQueries)
{
    simdjson::dom::parser parser;
    const auto input = parser.load(inputPath()).value();
    for (auto q : input["queries"].get_array().value())
    {
        if (q["prepared"].get_bool().value())
            continue;
        const String id(q["id"].get_string().value());
#if defined(TIFORTH_LEGACY_FILTER)
        if (!id.starts_with("legacy_filter_projection/"))
#else
        if (!id.starts_with("legacy_projection/"))
#endif
            continue;
        SCOPED_TRACE(id);
        const auto table_name = q["table"].get_string().value();
        const auto data = input["tables"][table_name].value();
        const auto plans = input["plans"][id].value();
        tipb::DAGRequest read, portable;
        ASSERT_TRUE(read.ParseFromString(fromHex(plans["read_dag"].get_string().value())));
        ASSERT_TRUE(portable.ParseFromString(fromHex(plans["portable_dag"].get_string().value())));
        auto all = read;
        while (all.executors_size() > 1)
            all.mutable_executors()->RemoveLast();
        auto * scan = all.mutable_executors(0)->mutable_tbl_scan();
        ASSERT_EQ(scan->columns_size(), 2);
        if (scan->columns(0).column_id() == 2)
            scan->mutable_columns()->SwapElements(0, 1);
        ASSERT_EQ(scan->columns(0).column_id(), 1);
        ASSERT_EQ(scan->columns(1).column_id(), 2);
        all.clear_output_offsets();
        all.add_output_offsets(0);
        all.add_output_offsets(1);
        const auto table = addBytes("legacy_" + id.substr(id.find('/') + 1), *scan, data);
        HostResult modes;
        for (bool enabled : {false, true})
        {
            const auto label = id + (enabled ? "_on" : "_off");
            HostResult::Ptr arm = new HostResult;
            arm->set("table", execute(label + "_table", table, data, all, enabled));
            arm->set("read", execute(label + "_read", table, data, read, enabled));
            arm->set("portable", execute(label + "_portable", table, data, portable, enabled));
            modes.set(enabled ? "on" : "off", arm);
        }
        report(id, modes);
    }
}
} // namespace DB::tests
