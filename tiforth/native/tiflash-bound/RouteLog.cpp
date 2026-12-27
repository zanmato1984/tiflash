#include "RouteLog.h"

#include <Common/Logger.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Planner/PhysicalPlanNode.h>
#include <Flash/Planner/Plans/PhysicalExpand2.h>
#include <Flash/Planner/Plans/PhysicalMockTableScan.h>
#include <Flash/Planner/Plans/PhysicalTableScan.h>
#include <Interpreters/Context.h>
#include <Operators/Operator.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <common/logger_useful.h>

#include <sstream>

#include "BoundPlan.h"
#include "Boundary.h"

namespace DB::TiForthBound
{
namespace
{
bool hostOperator(PlanType type)
{
    switch (type.enum_value)
    {
    case PlanType::TableScan:
    case PlanType::MockTableScan:
    case PlanType::ExchangeReceiver:
    case PlanType::MockExchangeReceiver:
    case PlanType::GetResult:
    case PlanType::CTESource:
    case PlanType::CTESink:
        return true;
    default:
        return false;
    }
}

// The reason of a native stage whose own check recorded none. The check of an
// aggregate or a Filter always records one.
const char * nativeReason(PlanType type)
{
    switch (type.enum_value)
    {
    case PlanType::Projection: return "F04";
    case PlanType::Join:
    case PlanType::JoinBuild:
    case PlanType::JoinProbe:
        return "F27";
    case PlanType::TopN:
    case PlanType::Window:
    case PlanType::WindowSort:
        return "F28";
    case PlanType::ExchangeSender:
    case PlanType::MockExchangeSender:
        return "F29";
    default:
        throw std::logic_error("missing TiFlash executor route classification");
    }
}

// TiFlash gives the Expand of a ROLLUP the plan type of a Filter.
PlanType planType(const PhysicalPlanNode & plan)
{
    return dynamic_cast<const PhysicalExpand2 *>(&plan) ? PlanType(PlanType::Expand) : plan.tp();
}

bool aggregation(PlanType type)
{
    return type == PlanType::Aggregation || type == PlanType::AggregationBuild
        || type == PlanType::AggregationConvergent;
}

bool join(PlanType type)
{
    return type == PlanType::Join || type == PlanType::JoinBuild || type == PlanType::JoinProbe;
}

void addRecord(
    Metered * metered,
    const LoggerPtr & log,
    const String & stmt,
    const String & id,
    const String & name,
    const Names & children,
    bool enabled,
    const char * engine,
    const char * reason = nullptr,
    const String & cause = {},
    const String & folded_into = {},
    const String & segment_cut = {})
{
    Poco::JSON::Object record;
    record.set("host", "tiflash");
    record.set("stmt", stmt);
    record.set("plan_id", id);
    record.set("operator", name);
    Poco::JSON::Array::Ptr child_ids = new Poco::JSON::Array();
    for (const auto & child : children)
        child_ids->add(child);
    record.set("children", child_ids);
    record.set("engine", engine);
    record.set("switch", enabled ? "on" : "off");
    if (reason)
        record.set("reason", reason);
    if (!cause.empty())
        record.set("cause", cause);
    if (!folded_into.empty())
        record.set("folded_into", folded_into);
    if (!segment_cut.empty())
        record.set("segment_cut", segment_cut);
    std::ostringstream json;
    record.stringify(json);
    auto line = std::move(json).str();
    if (metered)
        metered->addOpenRecord(std::move(line));
    else
    {
        probeRecord(line);
        LOG_INFO(log, "TiForth executor route {}", line);
    }
}
} // namespace

bool isTiForthExecutor(const Operator & executor)
{ return dynamic_cast<const Metered *>(&executor) != nullptr; }

String routePlanId(const PhysicalPlanNode & plan)
{
    // Host-generated final projections reuse their child's executor ID.
    return plan.tp() == PlanType::Projection && !plan.isTiDBOperator() ? plan.execId() + ":final_projection"
                                                                       : plan.execId();
}

void recordRoute(const Context & ctx, const PhysicalPlanNode & plan, Operator & executor)
{
    const auto type = planType(plan);
    const auto id = routePlanId(plan);
    const auto route = routeDecision(ctx, id);
    if (!route)
        return;
    const auto & log = ctx.getDAGContext()->log;
    auto * metered = dynamic_cast<Metered *>(&executor);
    const auto stmt = routeStatement(ctx);
    const bool on = route->enabled;
    const String name = aggregation(type) ? "Aggregation" : join(type) ? "Join" : type.toString();
    const auto & graph = *routeChildren(ctx);
    if (type == PlanType::GetResult)
        addRecord(metered, log, stmt, id, name, {routePlanId(*plan.children(0))}, on, "host");
    else if (hostOperator(type))
        addRecord(metered, log, stmt, id, name, graph.at(id), on, "host");
    else if (type == PlanType::JoinBuild && metered)
    {
        // The operator that probes the join opens the record of the join itself.
        for (const auto & [child, op] : foldedRoutes(ctx, id + ":build"))
            addRecord(metered, log, stmt, child, op, graph.at(child), on, "tiforth", nullptr, {}, id);
    }
    else if (metered)
    {
        addRecord(metered, log, stmt, id, name, graph.at(id), on, "tiforth", nullptr, {}, {}, segmentCut(ctx, id));
        // A blocking aggregate opens both input sinks and a result source.
        // Folded input expressions open only with the sinks.
        if (type != PlanType::AggregationConvergent)
        {
            for (const auto & [child, op] : foldedRoutes(ctx, id))
                addRecord(metered, log, stmt, child, op, graph.at(child), on, "tiforth", nullptr, {}, id);
        }
    }
    else
        addRecord(
            metered,
            log,
            stmt,
            id,
            name,
            graph.at(id),
            on,
            "native",
            !on ? "switch_off"
                : route->native_reason.empty() ? nativeReason(type)
                                               : route->native_reason.c_str(),
            on ? route->cause : String{});

    // A Filter the scan evaluates opens with it, but its computation is
    // separate from the retained storage read.
    const auto record_filter = [&](const auto * scan) {
        if (!scan || !scan->runsFilter())
            return;
        const auto & filter_id = scan->getFilterConditionsId();
        const auto filter = routeDecision(ctx, filter_id);
        addRecord(
            metered,
            log,
            stmt,
            filter_id,
            "Filter",
            graph.at(filter_id),
            on,
            "native",
            !on ? "switch_off" : filter->native_reason.empty() ? "F03" : filter->native_reason.c_str(),
            on ? filter->cause : String{});
    };
    record_filter(dynamic_cast<const PhysicalTableScan *>(&plan));
    record_filter(dynamic_cast<const PhysicalMockTableScan *>(&plan));
}
} // namespace DB::TiForthBound
