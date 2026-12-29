#pragma once

#include <Flash/Pipeline/Schedule/Tasks/OneTimeNotifyFuture.h>

#include <vector>

// Where the lanes of a fragment wait for each other: `HostBarriers` of
// bridge/src/stages.rs. A stage opens once, when the stage before it has ended
// on every lane. The callbacks are noexcept.
extern "C" {
struct FlashBarriers
{
    void * state;
    // The calling lane gives up its thread until `stage` is open. Its operator
    // returns WAIT_FOR_NOTIFY next.
    void (*wait)(void *, size_t stage);
    void (*open)(void *, size_t stage);
};
}

namespace DB
{
class PipelineExecutorContext;
}

namespace DB::TiForthBridge
{
class Barriers
{
public:
    // For the bridge, which the barriers outlive.
    FlashBarriers exports() { return {this, wait, open}; }
    // Prepare for `stages` stages, before any lane runs. A cancelled query opens
    // them all, and its lanes do not run again.
    void expect(PipelineExecutorContext & exec, size_t stages);

private:
    static void wait(void * raw, size_t stage) noexcept;
    static void open(void * raw, size_t stage) noexcept;

    // Of each stage after the first, which is always open.
    std::vector<OneTimeNotifyFuturePtr> opened;
};
} // namespace DB::TiForthBridge
