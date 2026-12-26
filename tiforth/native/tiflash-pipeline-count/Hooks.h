#pragma once
#include <Flash/Pipeline/Exec/PipelineExecBuilder.h>
#include <Flash/Pipeline/Schedule/Events/Event.h>
#include <Flash/Planner/PhysicalPlanNode.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/ExpressionActions.h>

#include <cstdint>
#include <memory>

namespace tipb
{
class Aggregation;
}

enum class CountExecution : uint32_t
{
    Breaker,
    Local,
    Streaming,
    Auto
};

namespace DB
{
class AggregateContext;
namespace TiForthCount
{
struct Run;
struct PreparedCount;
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
    const Names & aggregate_call_names);
PhysicalPlanNodePtr fragmentSource(const PreparedCount *);
// The columns TiForth reads from the aggregate's input expressions.
Names aggregateInputs(const PreparedCount *);
size_t resultQueueCapacity(const PipelineExecutorContext &, size_t);
void fullResultQueue(PipelineExecutorContext &, const void * queue);
bool waitForCallerRelease(const PipelineExecutorContext &);
void finishedResultPage(const PipelineExecutorContext &, Block &, size_t delivered);
void registeredQueueWait(const void * queue);
void queuedResult(const PipelineExecutorContext &);
void offeredResult(const PipelineExecutorContext &, const Block &);
#ifdef TIFORTH_COUNT_QUEUE_OWNERSHIP_PROBE
void recordPushOwnership(const PipelineExecutorContext &, const Block &, const char *);
void recordDeliveredOwnership(Run &, const Block &, size_t);
#endif
void trace(const PipelineExecutorContext &, const Operator &, const char *, OperatorStatus, const Block * = nullptr);
bool bindBuild(
    const Context &,
    PipelineExecutorContext &,
    PipelineExecGroupBuilder &,
    const LoggerPtr &,
    const String & executor_id,
    const AggregateContext *,
    const ExpressionActionsPtr &,
    Block & input_header,
    const Names & keys,
    AggregateDescriptions & aggregates,
    const PreparedCount * prepared);
bool bindTransform(
    const Context &,
    PipelineExecutorContext &,
    PipelineExecGroupBuilder &,
    const LoggerPtr &,
    const String &,
    const Block & input,
    const PreparedCount * prepared);
bool projectResult(PipelineExecutorContext &, PipelineExecGroupBuilder &, const ExpressionActionsPtr &);
bool finishBuild(PipelineExecutorContext &, const AggregateContext *, EventPtr * = nullptr);
bool bindResult(
    PipelineExecutorContext &, PipelineExecGroupBuilder &, const String &, const AggregateContext *,
    const ExpressionActionsPtr &, bool & folded_projection);
} // namespace TiForthCount
} // namespace DB
