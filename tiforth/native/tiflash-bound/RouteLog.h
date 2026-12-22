#pragma once

#include <Flash/Coprocessor/DAGContext.h>
#include <Interpreters/Context.h>

namespace DB
{
class Context;
class Operator;
class PhysicalPlanNode;

namespace TiForthBound
{
inline String routeStatement(const Context & ctx)
{
    auto id = ctx.getCurrentQueryId();
    if (ctx.isTest() && id.find(':') != String::npos)
        return id;
    if (id.empty())
        id = ctx.getDAGContext()->log->identifier();
    // The SQL replay indexes its statements when collecting the request log.
    return id + ":1";
}

// Whether the query writes route records: its `tiforth_route_receipt`
// setting, read from DAGContext without a lock. Fixtures keep their records.
// Defined beside registered (BoundPlan.cpp), which fixtures also compile.
bool routeReceipt(const Context &);
// Write the executor's route record to the receipt. The caller checks
// routeReceipt first; without a receipt nothing is recorded.
void recordRoute(const Context &, const PhysicalPlanNode &, Operator &);
}
}
