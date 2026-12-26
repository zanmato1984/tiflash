#include "MeterFixture.h"
#include "MeterAccount.h"
#include "../../../projection/tiflash-pipeline/State.h"

namespace DB::tests
{
class MeterProjection : public MeterFixture
{
protected:
    HostResult::Ptr execute(const String & id, const tipb::DAGRequest & request, const TiForthProjectionPipeline::Table & table,
                            bool enabled, const String & boundary, UInt64 limit = UInt64{64} << 20)
    {
        using namespace TiForthProjectionPipeline;
        auto query = queryContext(id);
        query.setSetting("max_memory_usage", Field(limit));
        TiForthProjectionPipeline::Run run(query, table, enabled, true);
        Registration registration(run);
        MeterAccount control(boundary);
        HostRows::Ptr deliveries = new HostRows;
        std::exception_ptr failure;
        MemoryTrackerPtr account;
        auto result = runPipeline(query, request,
            [&](const Block & page) { deliveries->add(U64(page.rows())); control.received(page); },
            [&](std::exception_ptr e) { failure = e; }, &account, 1, {}, true);
        describeRequest(*result, request);
        result->set("error", failure ? Poco::Dynamic::Var(diagnostic(failure)) : Poco::Dynamic::Var{});
        result->set("deliveries", deliveries);
        result->set("enabled", run.enabled);
        result->set("operators", prefixCounts(*run.events));
        result->set("source_rows", run.source_rows);
        result->set("source_eof", U64(run.eof));
        result->set("reason", run.audit->routing);
        result->set("fragments", U64(run.audit->fragments));
        result->set("pipe_calls", U64(run.audit->bp.pipe_calls));
        result->set("bp_eof", U64(run.audit->source_eof));
        result->set("grants", U64(run.audit->grants.load()));
        result->set("releases", U64(run.audit->releases.load()));
        result->set("account", control.finish(failure, account));
        return result;
    }
};

TEST_F(MeterProjection, PhysicalReads)
{
    simdjson::dom::parser parser;
    auto fixture = parser.load(inputPath()).value();
    size_t index = 0;
    for (auto item : fixture.get_object().value())
    {
        const String id(item.key);
        SCOPED_TRACE(id);
        HostResult modes;
        for (bool enabled : {false, true})
        {
            const String mode = enabled ? "on" : "off";
            auto spec = item.value[mode].value();
            const auto full = prepare("meter_full_" + std::to_string(++index), spec["source"].value());
            const auto filtered = prepare("meter_selected_" + std::to_string(index), spec["survivors"].value());
            HostResult::Ptr result = new HostResult;
            for (const String stage : {"read", "projection"})
            {
                const auto & p = stage == "read" ? full : filtered;
                const auto & request = stage == "read" ? p.whole : p.projection;
                HostResult::Ptr probes = new HostResult;
                for (const String point : {"early", "after_prefix", "normal"})
                {
                    if (point == "after_prefix" && id != "meter/prefix_64" && id != "meter/push_32")
                        continue;
                    probes->set(point, execute(id + mode + stage + point, request, p.table, enabled, point));
                }
                HostResult::Ptr limited = new HostResult;
                for (auto entry : spec["source"]["quota_controls"].get_object().value())
                {
                    const String key(entry.key);
                    const auto bytes = entry.value.get_uint64().value();
                    limited->set(key, atQuota(bytes, [&] {
                        return execute(id + mode + stage + key, request, p.table, enabled, "normal", bytes);
                    }));
                }
                probes->set("sql_limits", limited);
                result->set(stage, probes);
            }
            modes.set(mode, result);
        }
        report(id, modes);
    }
}
}
