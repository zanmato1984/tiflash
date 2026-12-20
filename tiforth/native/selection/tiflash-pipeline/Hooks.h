#pragma once

#include <Flash/Pipeline/Exec/PipelineExecBuilder.h>
#include <Interpreters/ExpressionActions.h>

namespace DB
{
class PhysicalPlanNode;
}
namespace tipb
{
class Selection;
}

namespace DB::TiForthSelectionPipeline
{
// Private replay hooks. Each lookup is restricted to a registered fixture query.
size_t mockSelectionFirstPartition(const Context &);
const Block * fixtureHeader(const Context &, Int64 table_id);
bool buildFixtureSource(
    const Context &,
    Int64 table_id,
    PipelineExecutorContext &,
    PipelineExecGroupBuilder &,
    const String &);
std::shared_ptr<PhysicalPlanNode> planSelection(
    const Context &,
    const String &,
    const String &,
    const tipb::Selection &,
    const std::shared_ptr<PhysicalPlanNode> &);
bool bindSelectionGroup(
    PipelineExecutorContext &,
    PipelineExecGroupBuilder &,
    const Block &,
    const String &,
    const ExpressionActionsPtr &,
    const String &);
void trace(
    const PipelineExecutorContext &,
    const Operator &,
    const char * action,
    OperatorStatus,
    const Block * = nullptr);
bool bindMockStorageSelectionGroup(
    const Context &,
    PipelineExecutorContext &,
    PipelineExecGroupBuilder &,
    const Block &,
    const String &,
    const ExpressionActionsPtr &,
    const String &);
} // namespace DB::TiForthSelectionPipeline
