#include "../tiflash-pipeline-count/State.h"
#include "BoundPlan.h"

namespace DB::TiForthBound
{
namespace count = TiForthCount;

struct AggregateRegistration::State
{
    State(const Context & query, bool enabled)
        : run(query, enabled, false, 0)
    {
        count::registerQuery(run);
    }
    ~State() { count::unregisterQuery(run); }
    count::Run run;
    bool observed = false;
};
AggregateRegistration::AggregateRegistration(const Context & query, bool enabled)
    : state(std::make_unique<State>(query, enabled))
{}
AggregateRegistration::~AggregateRegistration() = default;

void AggregateRegistration::observe(Observation & audit)
{
    if (state->observed)
        return;
    state->observed = true;
    const auto record = [&](const count::Run & run) {
        for (const auto & id : run.native_aggregate_ids)
            audit.recordStage(id, {.native = 1});
        if (run.bind_attempts)
            audit.recordStage(run.bound_executor_id,
                {.submissions = run.bind_attempts, .opens = size_t(run.route == count::Route::Selected)});
        audit.submissions += run.bind_attempts;
        audit.native_calls += run.native_aggregates;
        audit.started += run.route == count::Route::Selected;
        audit.pipe_calls += run.audit->inputs + run.merges;
        audit.eof += run.seals;
        for (const auto & submitted : run.submitted_aggregations)
            audit.plans.push_back(submitted);
        if (run.core_rejection)
            audit.failure
                = {run.core_rejection->getValue<UInt16>("code"),
                   run.core_rejection->getValue<String>("sqlstate"),
                   "tiforth_operator",
                   run.core_rejection->getValue<String>("message")};
    };
    record(state->run);
    for (const auto & [_, child] : state->run.branches)
        record(*child);
    for (const auto & child : state->run.transforms)
        record(*child);
}
} // namespace DB::TiForthBound
