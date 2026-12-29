#pragma once

#include <Common/ThresholdUtils.h>
#include <Interpreters/AggSpillContext.h>

#include <boost/noncopyable.hpp>
#include <utility>
#include <vector>

#include "Files.h"

namespace DB::TiForthSpill
{
// When the lanes of an aggregate's fragment write their groups into temporary files.
// TiFlash's own context decides it as for a native aggregate.
class AggregateSpill : private boost::noncopyable
{
public:
    // Without automatic spilling, the groups of all lanes may take `threshold` bytes.
    AggregateSpill(const FilesPtr & files_, size_t lanes, UInt64 threshold, const LoggerPtr & log)
        : files(files_)
        , context(std::make_shared<AggSpillContext>(lanes, files->config, threshold, log))
        , writing(lanes)
    {}

    // Whether the groups of `lane`, which take `held` bytes, have to go now. The
    // lane asks again only when it has written them.
    static bool requested(void * spill, size_t lane, size_t held) noexcept
    {
        auto & self = *static_cast<AggregateSpill *>(spill);
        written(spill, lane);
        if (!self.context->updatePerThreadRevocableMemory(held, lane))
            return false;
        self.writing[lane].now = true;
        self.context->markSpilled();
        return true;
    }

    // `lane` is not writing any more. Until TiFlash knows, it counts on the memory
    // that the lane has already given back.
    static void written(void * spill, size_t lane) noexcept
    {
        auto & self = *static_cast<AggregateSpill *>(spill);
        if (std::exchange(self.writing[lane].now, false))
            self.context->finishOneSpill(lane);
    }

    // The input of all lanes has ended, and what it leaves in memory stays there.
    static void ended(void * spill) noexcept
    {
        const auto & context = static_cast<AggregateSpill *>(spill)->context;
        if (context->supportFurtherSpill())
            context->finishSpillableStage();
    }

    // What the groups of one lane may take. 0 when TiFlash decides by the memory of the
    // whole query.
    size_t laneThreshold() const
    {
        if (context->isInAutoSpillMode())
            return 0;
        return getAverageThreshold(context->getOperatorSpillThreshold(), writing.size());
    }

    const FilesPtr files;
    const AggSpillContextPtr context;

private:
    // Each lane writes its own.
    struct alignas(64) Writing
    {
        bool now = false;
    };
    std::vector<Writing> writing;
};
} // namespace DB::TiForthSpill
