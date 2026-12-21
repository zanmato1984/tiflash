#pragma once
#include <exception>
#include <string>

namespace DB
{
class PipelineExecutorContext;
namespace TiForthCount::testing
{
// One TiForth COUNT allocation of `charge` bytes against the query's memory
// tracker, through the single-lane or the multi-lane host allocator; then the
// failure the host raises when the bridge returns `bridge_status` (with
// `bridge_reason` unless the status is a quota refusal, 1). The allocation's
// own status is stored in `allocation_status`.
std::exception_ptr refusedThenFailed(
    PipelineExecutorContext & exec,
    bool parallel,
    size_t charge,
    int bridge_status,
    const std::string & bridge_reason,
    int & allocation_status);
} // namespace TiForthCount::testing
} // namespace DB
