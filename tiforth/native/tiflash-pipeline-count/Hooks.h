#pragma once
#include <Flash/Pipeline/Exec/PipelineExecBuilder.h>
#include <Flash/Planner/PhysicalPlanNode.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/ExpressionActions.h>

#include <cstdint>
#include <memory>

namespace tipb
{
class Aggregation;
}

namespace DB
{
class PipelineBuilder;
}

enum class CountExecution : uint32_t
{
    Breaker,
    Local,
    Streaming,
    Auto
};

namespace DB::TiForthCount
{
struct PreparedCount;
struct Run;

// The aggregate as TiForth runs it. Null when TiFlash does.
std::shared_ptr<const PreparedCount> prepareAggregate(
    const Context &,
    const String & executor_id,
    const tipb::Aggregation &,
    CountExecution,
    bool final,
    const PhysicalPlanNodePtr & input,
    const ExpressionActionsPtr & before_aggregate,
    const Names &,
    const AggregateDescriptions &,
    const std::unordered_map<String, TiDB::TiDBCollatorPtr> &,
    const KeyRefAggFuncMap &,
    const AggFuncRefKeyMap &,
    const Names & call_names);
// Give what a blocking aggregate reads to the pipeline of its build.
void buildInput(const PreparedCount &, PipelineBuilder &, Context &, PipelineExecutorContext &, const String & req);
// The columns TiForth reads from the aggregate's input expressions.
Names aggregateInputs(const PreparedCount *);

// The build of a blocking aggregate, on the lanes of `group`, with the expressions
// `before_aggregate` in front of it.
std::shared_ptr<Run> bindBuild(
    Context &,
    PipelineExecutorContext &,
    PipelineExecGroupBuilder & group,
    const LoggerPtr &,
    const String & executor_id,
    const ExpressionActionsPtr & before_aggregate,
    const Names & keys,
    const std::shared_ptr<const PreparedCount> &);
// Between the last lane of the build and the first one of the result.
void finishBuild(PipelineExecutorContext &, Run &);
void bindResult(PipelineExecutorContext &, PipelineExecGroupBuilder &, const String & req, const std::shared_ptr<const Run> &);
// Any other aggregate, which is a transform of each lane.
void bindTransform(
    const Context &,
    PipelineExecutorContext &,
    PipelineExecGroupBuilder &,
    const LoggerPtr &,
    const String & executor_id,
    const std::shared_ptr<const PreparedCount> &);
} // namespace DB::TiForthCount
