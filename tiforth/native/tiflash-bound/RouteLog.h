#pragma once

#include <Common/Logger_fwd.h>
#include <common/types.h>

#include <unordered_map>
#include <vector>

namespace DB
{
class Context;
class Operator;
class PhysicalPlanNode;
struct PipelineExecBuilder;

namespace TiForthBound
{
class RouteRecords
{
public:
    explicit RouteRecords(LoggerPtr log_);
    void add(const Operator &, String line);
    void opened(const Operator &) const;

private:
    LoggerPtr log;
    std::unordered_map<const Operator *, std::vector<String>> records;
};

String routeStatement(const Context &);
// Whether the query writes route records: its `tiforth_route_receipt`
// setting, read from DAGContext without a lock. Fixtures keep their records.
// Defined beside registered (BoundPlan.cpp), which fixtures also compile.
bool routeReceipt(const Context &);
// Write the executor's route record to the receipt. The caller checks
// routeReceipt first; without a receipt nothing is recorded.
bool isTiForthExecutor(const Operator &);
void recordRoute(const Context &, const PhysicalPlanNode &, const Operator &, PipelineExecBuilder &);
}
}
