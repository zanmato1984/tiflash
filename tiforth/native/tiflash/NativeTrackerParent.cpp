// This single experiment-only translation unit is compiled with
// -fno-access-control. The host's MemoryTracker class declaration remains
// byte-identical to the headers used to build libdbms and tiflash_common_io.
#include "RetainedTrackerChain.h"

namespace DB::TiForthGroupedCount
{
MemoryTrackerPtr RetainedTrackerChain::parentOf(const MemoryTrackerPtr & tracker)
{
    // Query registration has already established the immutable native chain.
    return tracker->next_holder;
}
} // namespace DB::TiForthGroupedCount
