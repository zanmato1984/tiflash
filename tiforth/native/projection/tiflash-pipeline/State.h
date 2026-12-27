#pragma once

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>

#include <functional>

#include "../tiflash/Projection.h"
#include "Hooks.h"
#include "Tables.h"

namespace DB::TiForthProjectionPipeline
{
using Json = Poco::JSON::Object;
using Array = Poco::JSON::Array;
using U64 = Poco::UInt64;
using TiForthBlocks::require;

struct Run
{
    Run(const Context & ctx, const Table & table_, bool selected, bool traced)
        : context(ctx)
        , table(table_)
        , enabled(selected)
        , tracing(traced)
    {}
    const Context & context;
    const Table & table;
    bool enabled, tracing;
    std::function<void(size_t, const SourceOp &)> observe_source;
    PipelineExecutorContext * exec = nullptr;
    const PhysicalPlanNode * root_child = nullptr;
    ExpressionActionsPtr root_actions;
    bool fused = false;
    std::shared_ptr<TiForthProjection::Audit> audit = std::make_shared<TiForthProjection::Audit>();
    size_t read_blocks = 0, read_rows = 0, eof = 0;
    Array::Ptr source_rows = new Array, events = new Array;
    String actions;
};
class Registration
{
public:
    explicit Registration(Run &);
    ~Registration();
    Registration(const Registration &) = delete;
    Registration & operator=(const Registration &) = delete;
};
Array::Ptr fields(const Block &);
String threadId();
bool selectProjection(
    Run &,
    PipelineExecutorContext &,
    const String &,
    PipelineExecGroupBuilder &,
    const ExpressionActionsPtr &);
} // namespace DB::TiForthProjectionPipeline
