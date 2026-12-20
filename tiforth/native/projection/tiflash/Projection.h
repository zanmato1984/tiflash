#pragma once
#include <DataStreams/IProfilingBlockInputStream.h>
#include <Interpreters/ExpressionActions.h>

#include "NativeBlocks.h"

namespace DB::TiForthProjection
{
struct Audit : TiForthBlocks::BlockAudit
{
    FlashCounts bp{};
    size_t bind_attempts = 0, fragments = 0, source_eof = 0;
    String routing;
};

BlockInputStreamPtr bindProjection(
    bool enabled,
    const BlockInputStreamPtr & source,
    const ExpressionActionsPtr & actions,
    MemoryTrackerPtr tracker,
    const std::shared_ptr<Audit> & audit);
} // namespace DB::TiForthProjection
