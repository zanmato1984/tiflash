#pragma once

#include <Core/NamesAndTypes.h>
#include <Flash/Planner/PhysicalPlanNode.h>
#include <Storages/RegionQueryInfo_fwd.h>

#include <map>

namespace DB
{
class Context;
namespace tests
{
struct BoundRangeRead
{
    Names columns;
    std::vector<std::pair<String, String>> ranges;
    std::vector<std::pair<String, String>> effective_ranges;
    size_t mvcc_setups = 0;
    size_t source_rows = 0;
    bool descending = false;
};
class BoundRangeRegistration
{
public:
    BoundRangeRegistration(const Context &, std::map<Int64, BoundRangeRead>);
    ~BoundRangeRegistration();
    std::map<Int64, BoundRangeRead> tables;

private:
    const Context & query;
};
PhysicalPlanNodePtr boundReadOrder(Context &, Int64, const String &, const LoggerPtr &, const PhysicalPlanNodePtr &);
void boundReadColumns(Context &, Int64, NamesAndTypes &);
void supplyBoundedReadRanges(Context &, Int64, MvccQueryInfo &, Names &);
} // namespace tests
} // namespace DB
