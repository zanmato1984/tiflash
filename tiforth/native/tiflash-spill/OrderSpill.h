#pragma once

#include <Interpreters/SortSpillContext.h>

#include <boost/noncopyable.hpp>
#include <utility>
#include <vector>

#include "Files.h"

namespace DB::TiForthSpill
{
// When the lanes of a TopN or a Sort write their rows into temporary files. Each lane
// has a context of TiFlash, which decides it as for one lane of a native Sort.
class OrderSpill : private boost::noncopyable
{
public:
    // Without automatic spilling, each lane may keep `threshold` bytes.
    OrderSpill(const FilesPtr & files_, size_t lanes_, UInt64 threshold, const LoggerPtr & log)
        : files(files_)
        , lanes(lanes_)
    {
        for (auto & lane : lanes)
            lane.context = std::make_shared<SortSpillContext>(files->config, threshold, log);
    }

    // Whether the rows of `lane`, which take `held` bytes, have to go now. The lane
    // asks again only when it has written them, and for the last time when the input of
    // all lanes has `ended`.
    static bool requested(void * spill, size_t lane, size_t held, bool ended) noexcept
    {
        auto & [context, writing] = static_cast<OrderSpill *>(spill)->idle(lane);
        if (ended ? !held || !context->needFinalSpill() : !context->updateRevocableMemory(held))
            return false;
        writing = true;
        context->markSpilled();
        return true;
    }

    // `lane` has all its input. TiFlash can not ask it for more memory. What it asked
    // for before is up to the last call of `requested`.
    static void ended(void * spill, size_t lane) noexcept
    {
        static_cast<OrderSpill *>(spill)->idle(lane).context->finishSpillableStage();
    }

    // The memory that TiFlash can ask each lane for.
    template <typename Register>
    void registerContexts(Register && add) const
    {
        for (const auto & lane : lanes)
            add(lane.context);
    }

    const FilesPtr files;

private:
    // Each lane writes its own.
    struct alignas(64) Lane
    {
        SortSpillContextPtr context;
        bool writing = false;
    };
    std::vector<Lane> lanes;

    // Until TiFlash knows that a lane is not writing any more, it counts on the memory
    // that the lane has already given back.
    Lane & idle(size_t lane)
    {
        if (std::exchange(lanes[lane].writing, false))
            lanes[lane].context->finishOneSpill();
        return lanes[lane];
    }
};
using OrderSpillPtr = std::shared_ptr<OrderSpill>;
} // namespace DB::TiForthSpill
