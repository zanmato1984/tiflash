#pragma once

#include <functional>

#include "../../locate/tiflash-bp/LocateControl.h"
#include "../../projection/tiflash-pipeline/State.h"

namespace DB::TiForthProjectionPipeline
{
// Register the observer alongside the address of the actual query Context.
// Result data, typed expressions and routing are supplied only by the host.
LocateQueryControl * locateObserverFor(const Run &);

class ConcurrentLocateRegistration
{
public:
    ConcurrentLocateRegistration(Run &, LocateQueryControl &, std::function<void()> bound);
    ~ConcurrentLocateRegistration();
    ConcurrentLocateRegistration(const ConcurrentLocateRegistration &) = delete;

private:
    Run & run;
};
} // namespace DB::TiForthProjectionPipeline
