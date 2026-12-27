#include "MeterFixture.h"
#include "MeterAccount.h"
#include "../../../selection/tiflash-pipeline/State.h"

namespace DB::tests
{
class MeterSelection : public MeterFixture
{
protected:
    HostResult::Ptr execute(const String & id, const tipb::DAGRequest & request, const Block & header,
                            simdjson::dom::array input, bool enabled, const String & boundary = "normal",
                            UInt64 limit = UInt64{64} << 20)
    {
        using namespace TiForthSelectionPipeline;
        auto query = queryContext(id);
        query.setSetting("max_memory_usage", Field(limit));
        TiForthSelectionPipeline::Run run(query, enabled, true, header, input);
        run.mock_storage = true;
        Registration registration(run);
        MeterAccount control(boundary);
        HostRows::Ptr deliveries = new HostRows;
        std::exception_ptr failure;
        MemoryTrackerPtr account;
        auto result = runPipeline(query, request, [&](const Block & b) { deliveries->add(U64(b.rows())); control.received(b); },
            [&](std::exception_ptr e) { failure = e; }, &account, 1, {}, true);
        describeRequest(*result, request);
        result->set("error", failure ? Poco::Dynamic::Var(diagnostic(failure)) : Poco::Dynamic::Var{});
        result->set("deliveries", deliveries);
        result->set("source_rows", run.source_rows);
        result->set("reason", run.reason);
        result->set("enabled", run.enabled);
        result->set("operators", prefixCounts(*run.events));
        result->set("inputs", U64(run.audit->bp.inputs));
        result->set("finishes", U64(run.audit->bp.finishes));
        result->set("grants", U64(run.audit->grants.load()));
        result->set("releases", U64(run.audit->releases.load()));
        result->set("source_eof", U64(run.eof));
        result->set("account", control.finish(failure, account));
        EXPECT_EQ(run.audit->grants.load(), run.audit->releases.load());
        return result;
    }
};

TEST_F(MeterSelection, PhysicalReads)
{
    simdjson::dom::parser parser;
    auto fixture = parser.load(inputPath()).value();
    size_t index = 0;
    for (auto item : fixture.get_object().value())
    {
        const String id(item.key);
        SCOPED_TRACE(id);
        const auto spec = item.value;
        const auto p = prepare("meter_" + std::to_string(++index), spec);
        auto input = spec["rows"].get_array().value();
        HostResult modes;
        for (bool enabled : {false, true})
        {
            HostResult::Ptr result = new HostResult;
            const auto label = id + (enabled ? "_on_" : "_off_");
            result->set("bare_scan", execute(label + "bare", p.bare, p.table.header, input, enabled));
            result->set("physical_scan", execute(label + "scan", p.physical, p.physical_header, input, enabled));
            result->set("selection", execute(label + "filter", p.filter, p.physical_header, input, enabled));
            result->set("read", execute(label + "read", p.whole, p.physical_header, input, enabled));
            HostResult::Ptr controls = new HostResult;
            for (const String stage : {"selection", "read"})
            {
                HostResult::Ptr probes = new HostResult;
                const auto & request = stage == "read" ? p.whole : p.filter;
                probes->set("early", execute(label + stage + "_early", request, p.physical_header, input, enabled, "early"));
                if (id == "meter/prefix_64" || id == "meter/push_32")
                    probes->set("after_prefix", execute(label + stage + "_late", request, p.physical_header, input, enabled, "after_prefix"));
                HostResult::Ptr limited = new HostResult;
                for (auto entry : spec["quota_controls"].get_object().value())
                {
                    const String key(entry.key);
                    const auto bytes = entry.value.get_uint64().value();
                    limited->set(key, atQuota(bytes, [&] {
                        return execute(label + stage + key, request, p.physical_header, input, enabled, "normal", bytes);
                    }));
                }
                probes->set("sql_limits", limited);
                controls->set(stage, probes);
            }
            result->set("resources", controls);
            modes.set(enabled ? "on" : "off", result);
        }
        report(id, modes);
    }
}
}
