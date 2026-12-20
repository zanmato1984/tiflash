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

void recordRoute(const Context &, const PhysicalPlanNode &, Operator &);
}
}
