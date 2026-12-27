#pragma once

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
    // lane asks again when it has written them.
    static bool requested(void * spill, size_t lane, size_t held) noexcept
    {
        auto & [_, context, writing] = *static_cast<AggregateSpill *>(spill);
        if (std::exchange(writing[lane].now, false))
            context->finishOneSpill(lane);
        if (!context->updatePerThreadRevocableMemory(held, lane))
            return false;
        writing[lane].now = true;
        context->markSpilled();
        return true;
    }

    // The merge has begun, which gives nothing back.
    void endInput()
    {
        if (context->supportFurtherSpill())
            context->finishSpillableStage();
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
