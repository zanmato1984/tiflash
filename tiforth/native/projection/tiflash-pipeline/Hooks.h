#pragma once
#include <Flash/Pipeline/Exec/PipelineExecBuilder.h>
#include <Interpreters/ExpressionActions.h>

namespace DB
{
class PhysicalPlanNode;
namespace TiForthProjectionPipeline
{
void recordRoot(const Context &, const PhysicalPlanNode *, const ExpressionActionsPtr &);
bool consumedRoot(const Context &, const ExpressionActionsPtr &);
bool buildProjection(
    const Context &,
    const PhysicalPlanNode *,
    PipelineExecutorContext &,
    PipelineExecGroupBuilder &,
    const String &,
    const ExpressionActionsPtr &);
void trace(const PipelineExecutorContext &, const Operator &, const char *, OperatorStatus, const Block * = nullptr);
} // namespace TiForthProjectionPipeline
} // namespace DB
