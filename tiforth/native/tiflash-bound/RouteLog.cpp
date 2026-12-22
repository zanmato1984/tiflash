#include "RouteLog.h"

#include <Common/Logger.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Pipeline/Exec/PipelineExecBuilder.h>
#include <Flash/Planner/PhysicalPlanNode.h>
#include <Flash/Planner/Plans/PhysicalMockTableScan.h>
#include <Flash/Planner/Plans/PhysicalTableScan.h>
#include <Interpreters/Context.h>
#include <Operators/Operator.h>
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

const char * nativeReason(PlanType type)
{
    switch (type.enum_value)
    {
    case PlanType::Limit: return "F10";
    case PlanType::Filter: return "F05";
    case PlanType::Projection: return "F04";
    case PlanType::Aggregation:
    case PlanType::AggregationBuild:
    case PlanType::AggregationConvergent:
        return "F17";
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
    case PlanType::Expand: return "F31";
    default:
        throw std::logic_error("missing TiFlash executor route classification");
    }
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
    RouteRecords & records,
    const Operator & executor,
    const String & stmt,
    const String & id,
    const String & name,
    bool enabled,
    const char * engine,
    const char * reason = nullptr,
    const String & cause = {})
{
    Poco::JSON::Object record;
    record.set("host", "tiflash");
    record.set("stmt", stmt);
    record.set("plan_id", id);
    record.set("operator", name);
    record.set("engine", engine);
    record.set("switch", enabled ? "on" : "off");
    if (reason)
        record.set("reason", reason);
    if (!cause.empty())
        record.set("cause", cause);
    std::ostringstream json;
    record.stringify(json);
    records.add(executor, std::move(json).str());
}
} // namespace

void RouteRecordsDeleter::operator()(RouteRecords * records) const noexcept
{ delete records; }

RouteRecords::RouteRecords(LoggerPtr log_)
    : log(std::move(log_))
{}

void RouteRecords::add(const Operator & executor, String line)
{ records[&executor].push_back(std::move(line)); }

void RouteRecords::opened(const Operator & executor) const
{
    if (const auto entry = records.find(&executor); entry != records.end())
        for (const auto & line : entry->second)
        {
            probeRecord(line);
            LOG_INFO(log, "TiForth executor route {}", line);
        }
}

bool isTiForthExecutor(const Operator & executor)
{ return dynamic_cast<const Metered *>(&executor) != nullptr; }

void recordRoute(
    const Context & ctx,
    const PhysicalPlanNode & plan,
    const Operator & executor,
    PipelineExecBuilder & lane)
{
    const auto type = plan.tp();
    // Host-generated final projections reuse their child's executor ID.
    // Give this separate opening a stable ID in the route receipt.
    const auto id = type == PlanType::Projection && !plan.isTiDBOperator()
        ? plan.execId() + ":final_projection"
        : plan.execId();
    const auto route = routeDecision(ctx, id);
    if (!route)
        return;
    if (!lane.route_records)
        lane.route_records.reset(new RouteRecords(ctx.getDAGContext()->log));
    auto & records = *lane.route_records;
    const auto stmt = routeStatement(ctx);
    const bool on = route->enabled;
    const String name = aggregation(type) ? "Aggregation" : join(type) ? "Join" : type.toString();
    if (hostOperator(type))
        addRecord(records, executor, stmt, id, name, on, "host");
    else if (isTiForthExecutor(executor))
        addRecord(records, executor, stmt, id, name, on, "tiforth");
    else
        addRecord(
            records,
            executor,
            stmt,
            id,
            name,
            on,
            "native",
            !on ? "switch_off"
                : route->native_reason.empty() ? nativeReason(type)
                                               : route->native_reason.c_str(),
            on ? route->cause : String{});

    // A pushed-down filter opens with the scan, but its computation is
    // separate from the retained storage read.
    if (const auto * scan = dynamic_cast<const PhysicalTableScan *>(&plan); scan && scan->hasFilterConditions())
        addRecord(
            records,
            executor,
            stmt,
            scan->getFilterConditionsId(),
            "Filter",
            on,
            "native",
            on ? "F03" : "switch_off");
    if (const auto * scan = dynamic_cast<const PhysicalMockTableScan *>(&plan); scan && scan->hasFilterConditions())
        addRecord(
            records,
            executor,
            stmt,
            scan->getFilterConditionsId(),
            "Filter",
            on,
            "native",
            on ? "F03" : "switch_off");
}
} // namespace DB::TiForthBound
