// The normal TiFlash build grants this class access to the immutable parent
// chain. Historical fixtures still build against the unmodified stock header.
#include "RetainedTrackerChain.h"

namespace DB::TiForthGroupedCount
{
MemoryTrackerPtr RetainedTrackerChain::parentOf(const MemoryTrackerPtr & tracker)
{
    // Query registration has already established the immutable native chain.
    return tracker->next_holder;
}
} // namespace DB::TiForthGroupedCount
