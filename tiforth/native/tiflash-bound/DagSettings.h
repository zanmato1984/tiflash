#pragma once

#include "BoundBridge.h"
#include <tipb/select.pb.h>

namespace DB::TiForthBound
{
// The name is borrowed from the request only during binding. Native
// TableScan already converts TIMESTAMP values to the session's civil time.
inline BoundFlashDagSettings dagSettings(const tipb::DAGRequest & dag)
{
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
    };
}
}
