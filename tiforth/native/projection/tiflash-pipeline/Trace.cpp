#include <Flash/Executor/PipelineExecutorContext.h>
#include <Interpreters/Context.h>

#include <sstream>

#include "../tiflash/FixtureBlocks.h"
#include "State.h"

namespace DB::TiForthProjectionPipeline
{
namespace
{
std::mutex registry;
Run * active = nullptr;
std::atomic_bool tracing{false};

Poco::Dynamic::Var defaultValue(const Field & field)
{
    if (field.isNull())
        return {};
    if (field.getType() == Field::Types::UInt64)
        return static_cast<U64>(field.safeGet<UInt64>());
    return static_cast<Poco::Int64>(field.safeGet<Int64>());
}
} // namespace

Registration::Registration(Run & run)
{
    std::lock_guard lock(registry);
    require(!active, "overlapping requests in the single-query harness");
    active = &run;
    tracing.store(run.tracing);
}

Registration::~Registration()
{
    std::lock_guard lock(registry);
    tracing.store(false);
    active = nullptr;
}

String threadId()
{
    std::ostringstream id;
    id << std::this_thread::get_id();
    return id.str();
}

Array::Ptr fields(const Block & block)
{
    Array::Ptr result = new Array;
    for (const auto & field : block)
    {
        Json::Ptr f = new Json;
        f->set("name", field.name);
        f->set("type", field.type->getName());
        f->set("nullable", field.type->isNullable());
        f->set("column_id", static_cast<Poco::Int64>(field.column_id));
        f->set("storage", field.column ? Poco::Dynamic::Var(field.column->getName()) : Poco::Dynamic::Var());
        f->set("default_value", defaultValue(field.default_value));
        result->add(f);
    }
    return result;
}

void recordRoot(const Context & ctx, const PhysicalPlanNode * child, const ExpressionActionsPtr & actions)
{
    std::lock_guard lock(registry);
    if (active && &active->context == &ctx)
    {
        active->root_child = child;
        active->root_actions = actions;
    }
}

bool consumedRoot(const Context & ctx, const ExpressionActionsPtr & actions)
{
    std::lock_guard lock(registry);
    return active && &active->context == &ctx && active->fused && active->root_actions == actions;
}

bool buildProjection(
    const Context & ctx,
    const PhysicalPlanNode * node,
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    const String & req,
    const ExpressionActionsPtr & actions)
{
    std::lock_guard lock(registry);
    if (!active || &active->context != &ctx || active->root_child != node)
        return false;
    auto & run = *active;
    require(!run.exec, "duplicate projection binding");
    run.exec = &exec;
    if (run.observe_source)
        for (size_t task = 0; task < group.concurrency(); ++task)
            run.observe_source(task, *group.getCurBuilder(task).source_op);
    if (run.tracing)
        run.actions = actions->dumpActions();
    if (!run.enabled)
    {
        run.audit->routing = "disabled";
        return false;
    }
    return selectProjection(run, exec, req, group, actions);
}

void trace(
    const PipelineExecutorContext & exec,
    const Operator & op,
    const char * action,
    OperatorStatus status,
    const Block * block)
{
    if (!tracing.load(std::memory_order_relaxed))
        return;
    std::lock_guard lock(registry);
    if (!active || active->exec != &exec || !active->tracing)
        return;
    auto & run = *active;
    const String operation(action);
    if (operation == "read")
    {
        if (block && *block)
        {
            ++run.read_blocks;
            run.read_rows += block->rows();
            TiForthBlocks::appendRows(*block, *run.source_rows);
        }
        else
            ++run.eof;
    }
    Json::Ptr e = new Json;
    e->set("op", op.getName());
    e->set("action", operation);
    e->set(
        "status",
        operation == "prefix" || operation == "suffix" || operation == "offer"
            ? Poco::Dynamic::Var()
            : Poco::Dynamic::Var(String(magic_enum::enum_name(status))));
    e->set("bp_pipe_calls", U64(run.audit->bp.pipe_calls));
    e->set("bp_eof", U64(run.audit->source_eof));
    e->set("thread", threadId());
    e->set("rows", U64(block && *block ? block->rows() : 0));
    e->set("source_blocks", U64(run.read_blocks));
    e->set("source_eof", U64(run.eof));
    if (operation == "prefix")
        e->set("fields", fields(op.getHeader()));
    run.events->add(e);
}
} // namespace DB::TiForthProjectionPipeline
