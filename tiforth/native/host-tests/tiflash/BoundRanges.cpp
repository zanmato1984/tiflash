#include "BoundRanges.h"

#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Planner/Plans/PhysicalTopN.h>
#include <IO/Buffer/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Storages/DeltaMerge/RowKeyRange.h>
#include <Storages/RegionQueryInfo.h>
#include <Storages/SelectQueryInfo.h>
#include <TiDB/Schema/TiDB.h>

namespace DB::tests
{
namespace
{
std::mutex readers_mutex;
std::map<String, BoundRangeRegistration *> readers;
BoundRangeRead * lookup(const Context & query, Int64 table)
{
    const auto entry = readers.find(query.getCurrentQueryId());
    if (entry == readers.end())
        return nullptr;
    const auto read = entry->second->tables.find(table);
    return read == entry->second->tables.end() ? nullptr : &read->second;
}
} // namespace
BoundRangeRegistration::BoundRangeRegistration(const Context & context, std::map<Int64, BoundRangeRead> reads)
    : tables(std::move(reads))
    , query(context)
{
    std::lock_guard lock(readers_mutex);
    if (!readers.emplace(query.getCurrentQueryId(), this).second)
        throw std::logic_error("duplicate physical range reader");
}
BoundRangeRegistration::~BoundRangeRegistration()
{
    std::lock_guard lock(readers_mutex);
    readers.erase(query.getCurrentQueryId());
}
PhysicalPlanNodePtr boundReadOrder(
    Context & query,
    Int64 table,
    const String & executor_id,
    const LoggerPtr & log,
    const PhysicalPlanNodePtr & child)
{
    std::lock_guard lock(readers_mutex);
    auto * read = lookup(query, table);
    if (!read || !read->descending)
        return child;
    const auto handle = std::find(read->columns.begin(), read->columns.end(), "_tidb_rowid");
    if (handle == read->columns.end())
        throw std::logic_error("descending record scan lacks its physical handle");
    // The test DeltaMerge source reads forward. Implement the copied
    // descending scan property with TiFlash's native whole-input sorter.
    tipb::TopN order;
    order.set_limit(read->source_rows);
    auto * by = order.add_order_by();
    by->set_desc(true);
    auto * expr = by->mutable_expr();
    expr->set_tp(tipb::ColumnRef);
    expr->mutable_field_type()->set_tp(TiDB::TypeLongLong);
    expr->mutable_field_type()->set_flag(TiDB::ColumnFlagNotNull);
    WriteBufferFromOwnString slot;
    encodeDAGInt64(handle - read->columns.begin(), slot);
    expr->set_val(slot.releaseStr());
    return PhysicalTopN::build(query, executor_id + "_handle_desc", log, order, child);
}
void boundReadColumns(Context & query, Int64 table, NamesAndTypes & schema)
{
    std::lock_guard lock(readers_mutex);
    if (auto * read = lookup(query, table))
    {
        NamesAndTypes output;
        for (const auto & name : read->columns)
        {
            auto it
                = std::find_if(schema.begin(), schema.end(), [&](const auto & column) { return column.name == name; });
            if (it == schema.end())
                throw std::runtime_error("DeltaMerge input lacks selected column " + name);
            output.push_back(*it);
        }
        schema = std::move(output);
    }
}
void supplyBoundedReadRanges(Context & query, Int64 table, MvccQueryInfo & mvcc, Names & names)
{
    std::lock_guard lock(readers_mutex);
    auto * read = lookup(query, table);
    if (!read)
        return;
    names = read->columns;
    // Go and the locally installed DM table have different table IDs.
    // Preserve both encoded half-open handle endpoints byte-for-byte.
    const auto all = DM::RowKeyRange::fromHandleRange(DM::HandleRange(0, 1)).toRegionRange(table);
    const String prefix = all.first->toString().substr(0, 11);
    auto ranges = read->ranges;
    std::sort(ranges.begin(), ranges.end());
    read->effective_ranges.clear();
    for (const auto & range : ranges)
    {
        if (range.first >= range.second)
            throw std::logic_error("invalid half-open record range");
        auto & merged = read->effective_ranges;
        if (merged.empty() || merged.back().second < range.first)
            merged.push_back(range);
        else
            merged.back().second = std::max(merged.back().second, range.second);
    }
    for (const auto & [start, end] : read->effective_ranges)
    {
        auto remap = [&](const String & key) {
            if (key.size() < 11 || key[0] != 't' || key.substr(9, 2) != "_r")
                throw std::logic_error("range is outside the table record keyspace");
            return std::make_shared<DecodedTiKVKey>(prefix + key.substr(11));
        };
        auto bounds = std::pair{remap(start), remap(end)};
        mvcc.regions_query_info
            .emplace_back(mvcc.regions_query_info.size() + 1, 1, 1, table, bounds, std::vector{bounds});
    }
    ++read->mvcc_setups;
}
} // namespace DB::tests
