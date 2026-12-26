#pragma once

#include "../../../projection/tiflash/NativeBlocks.h"

#include <Common/TiFlashException.h>

#include "../LocateFixture.h"

namespace DB::tests
{
// The projection and selection adapters have independently installed native
// planner hooks. Both binaries submit these exact bound expression trees.
class MeterFixture : public LocateFixture
{
protected:
    struct Plans
    {
        TiForthProjectionPipeline::Table table;
        Block physical_header;
        tipb::DAGRequest bare, physical, filter, projection, whole;
    };

    Plans prepare(const String & name, simdjson::dom::element spec)
    {
        Plans p;
        TiForthBlocks::require(p.whole.ParseFromString(fromHex(spec["dag_hex"].get_string().value())), "invalid DAG");
        TiForthBlocks::require(p.whole.executors_size() == 3 && p.whole.executors(0).has_tbl_scan()
            && p.whole.executors(1).has_selection() && p.whole.executors(2).has_projection(), "unexpected meter plan");
        p.bare = p.whole;
        p.bare.mutable_executors()->DeleteSubrange(1, 2);
        p.bare.clear_output_offsets();
        auto * scan = p.bare.mutable_executors(0)->mutable_tbl_scan();
        scan->clear_columns();
        for (auto hex : spec["table_column_hex"].get_array().value())
        {
            p.bare.add_output_offsets(scan->columns_size());
            TiForthBlocks::require(scan->add_columns()->ParseFromString(fromHex(hex.get_string().value())), "invalid column");
        }
        p.table = addBytes(name, *scan, spec);
        scan->set_table_id(p.table.id);
        p.whole.mutable_executors(0)->mutable_tbl_scan()->set_table_id(p.table.id);
        p.physical = p.whole;
        p.physical.mutable_executors()->DeleteSubrange(1, 2);
        p.physical.clear_output_offsets();
        for (const auto & column : p.physical.executors(0).tbl_scan().columns())
        {
            p.physical.add_output_offsets(p.physical.output_offsets_size());
            p.physical_header.insert(p.table.header.getByPosition(static_cast<size_t>(column.column_id() - 1)));
        }
        p.filter = p.whole;
        p.filter.mutable_executors()->RemoveLast();
        *p.filter.mutable_output_offsets() = p.physical.output_offsets();
        p.projection = p.whole;
        p.projection.mutable_executors()->DeleteSubrange(1, 1);
        return p;
    }

    static void describeRequest(HostResult & result, const tipb::DAGRequest & request)
    {
        result.set("dag_hex", TiForthBlocks::hexBytes(request.SerializeAsString()));
        result.set("sql_mode", Poco::UInt64(request.sql_mode()));
        result.set("flags", Poco::UInt64(request.flags()));
    }

    static HostResult::Ptr diagnostic(const std::exception_ptr & failure)
    {
        HostResult::Ptr result = new HostResult;
        try
        {
            std::rethrow_exception(failure);
        }
        catch (const TiFlashException & error)
        {
            result->set("class", error.getError().standardName());
            result->set("code", error.code());
            result->set("message", error.displayText());
        }
        catch (const DB::Exception & error)
        {
            result->set("class", error.className());
            result->set("code", error.code());
            result->set("message", error.displayText());
        }
        return result;
    }

    // Some native query setups may exhaust the low SQL byte value before a
    // PipelineExecutor returns. Preserve the original point of failure.
    static HostResult::Ptr atQuota(UInt64 limit, const std::function<HostResult::Ptr()> & execute)
    {
        HostResult::Ptr observed = new HostResult;
        observed->set("requested_bytes", Poco::UInt64(limit));
        try
        {
            observed->set("physical", execute());
            observed->set("phase", "pipeline");
        }
        catch (const std::runtime_error & e)
        {
            observed->set("phase", "query_setup");
            observed->set("setup_error", e.what());
        }
        return observed;
    }

    static HostResult::Ptr prefixCounts(const HostRows & events)
    {
        HostResult::Ptr counts = new HostResult;
        for (const auto & e : events)
        {
            auto call = e.extract<HostResult::Ptr>();
            if (call->getValue<String>("action") == "prefix")
            {
                auto name = call->getValue<String>("op");
                counts->set(name, counts->optValue<Poco::UInt64>(name, 0) + 1);
            }
        }
        return counts;
    }
};
}
