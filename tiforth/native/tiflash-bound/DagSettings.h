#pragma once

#include "BoundBridge.h"
#include <Flash/Coprocessor/DAGContext.h>
#include <tipb/select.pb.h>

#include <chrono>

namespace DB::TiForthBound
{
// The name is borrowed from the request only during binding. Native
// TableScan already converts TIMESTAMP values to the session's civil time.
inline BoundFlashDagSettings dagSettings(const DAGContext & request)
{
    const tipb::DAGRequest & dag = *request.dag_request;
#ifdef TIFORTH_SERVER_ADAPTER
    const auto now = request.tiforth.now.time_since_epoch();
#else
    // The stock DAGContext of the standalone tests has no clock of its own.
    const auto now = std::chrono::system_clock::now().time_since_epoch();
#endif
    const auto seconds = std::chrono::floor<std::chrono::seconds>(now);
    return {
        .flags = dag.flags(),
        .sql_mode = dag.sql_mode(),
        .time_zone_name = dag.time_zone_name().data(),
        .time_zone_len = dag.time_zone_name().size(),
        .time_zone_offset = dag.time_zone_offset(),
        .has_div_precision_increment = dag.has_div_precision_increment(),
        .div_precision_increment = dag.div_precision_increment(),
        .has_max_allowed_packet = dag.has_max_allowed_packet(),
        .max_allowed_packet = dag.max_allowed_packet(),
        .now_seconds = seconds.count(),
        .now_nanos = static_cast<uint32_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(now - seconds).count()),
    };
}
}
