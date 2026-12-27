#pragma once

#include "projection/tiflash-pipeline/Hooks.h"
#include "selection/tiflash-pipeline/Hooks.h"
#include "tiflash-pipeline-count/Hooks.h"

namespace DB::TiForthAdapter
{
inline void trace(
    const PipelineExecutorContext & exec,
    const Operator & op,
    const char * event,
    OperatorStatus status,
    const Block * block = nullptr)
{
#if defined(TIFORTH_ADAPTER_PROJECTION)
    TiForthProjectionPipeline::trace(exec, op, event, status, block);
#endif
#if defined(TIFORTH_ADAPTER_SELECTION)
    TiForthSelectionPipeline::trace(exec, op, event, status, block);
#endif
#if defined(TIFORTH_ADAPTER_COUNT)
    TiForthCount::trace(exec, op, event, status, block);
#endif
}
} // namespace DB::TiForthAdapter
