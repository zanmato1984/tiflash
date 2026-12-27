#pragma once

#include <common/types.h>

namespace DB
{
class Context;
class Operator;
class PhysicalPlanNode;

namespace TiForthBound
{
String routeStatement(const Context &);
String routePlanId(const PhysicalPlanNode &);
// Whether the query writes route records: its `tiforth_route_receipt`
// setting, read from DAGContext without a lock. Fixtures keep their records.
// Defined beside registered (BoundPlan.cpp), which fixtures also compile.
bool routeReceipt(const Context &);
// Record the planned host route or queue the TiForth route for operator opening.
// The caller checks routeReceipt first.
bool isTiForthExecutor(const Operator &);
void recordRoute(const Context &, const PhysicalPlanNode &, Operator &);
} // namespace TiForthBound
}
