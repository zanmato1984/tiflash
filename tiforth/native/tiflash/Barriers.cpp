#include "Barriers.h"

#include <Flash/Executor/PipelineExecutorContext.h>

namespace DB::TiForthBridge
{
void Barriers::expect(PipelineExecutorContext & exec, size_t stages)
{
    for (size_t stage = 1; stage < stages; ++stage)
    {
        // TiFlash has a type for each reason to wait, which its metrics use. This
        // is the nearest: one phase of an operator waits for all lanes to end
        // another.
        opened.push_back(std::make_shared<OneTimeNotifyFuture>(NotifyType::WAIT_ON_JOIN_PROBE_FINISH));
        exec.addOneTimeFuture(opened.back());
    }
}

void Barriers::wait(void * raw, size_t stage) noexcept
{
    setNotifyFuture(static_cast<Barriers *>(raw)->opened[stage - 1].get());
}

void Barriers::open(void * raw, size_t stage) noexcept
{
    static_cast<Barriers *>(raw)->opened[stage - 1]->finish();
}
} // namespace DB::TiForthBridge
