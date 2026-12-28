#pragma once

#include <Common/FailPoint.h>
#include <Core/OperatorSpillContext.h>

#include <algorithm>
#include <atomic>
#include <limits>

namespace DB
{
namespace FailPoints
{
extern const char random_marked_for_auto_spill[];
} // namespace FailPoints

namespace TiForthSpill
{
// The build rows that a join holds in memory. TiFlash takes some of them back when
// the query comes near its memory limit.
class JoinSpillContext final : public OperatorSpillContext
{
public:
    explicit JoinSpillContext(const LoggerPtr & log_)
        : OperatorSpillContext(/*operator_spill_threshold_=*/0, "join", log_)
    {}

    bool supportAutoTriggerSpill() const override { return true; }

    // The lanes of the build hold `bytes` together, and go on with as many as this
    // returns. Several of them ask at the same time.
    size_t allowed(size_t bytes) noexcept
    {
        held = bytes;
        fiu_do_on(FailPoints::random_marked_for_auto_spill, { return bytes / 2; });
        auto most = limit.load();
        if (bytes > most)
            return most;
        // The join has given back what TiFlash wanted, and can grow again.
        if (most != UNLIMITED)
            limit.compare_exchange_strong(most, UNLIMITED);
        return UNLIMITED;
    }

    Int64 triggerSpillImpl(Int64 expected_released_memories) override
    {
        const Int64 bytes = held;
        const auto released = std::min(bytes, expected_released_memories);
        limit = bytes - released;
        return expected_released_memories - released;
    }

protected:
    Int64 getTotalRevocableMemoryImpl() override { return held; }

private:
    static constexpr auto UNLIMITED = std::numeric_limits<size_t>::max();
    std::atomic<size_t> held = 0;
    std::atomic<size_t> limit = UNLIMITED;
};
using JoinSpillContextPtr = std::shared_ptr<JoinSpillContext>;
} // namespace TiForthSpill
} // namespace DB
