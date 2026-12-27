#include <Operators/BlockInputStreamSourceOp.h>

#include <algorithm>
#include <sstream>

#include "../../projection/tiflash/FixtureBlocks.h"
#include "State.h"

namespace DB::TiForthSelectionPipeline
{
namespace
{
std::mutex registry_mutex;
Run * active = nullptr;
std::atomic_bool tracing{false};
} // namespace

Registration::Registration(Run & run)
{
    std::lock_guard lock(registry_mutex);
    require(active == nullptr, "fixture query already active");
    active = &run;
    tracing.store(run.trace_enabled);
}

Registration::~Registration()
{
    std::lock_guard lock(registry_mutex);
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
    for (const auto & f : block)
    {
        Json::Ptr value = new Json;
        value->set("name", f.name);
        value->set("type", f.type->getName());
        value->set("nullable", f.type->isNullable());
        value->set("column_id", static_cast<Poco::Int64>(f.column_id));
        value->set("storage", f.column->getName());
        value->set(
            "default_value",
            f.default_value.isNull() ? Poco::Dynamic::Var()
                                     : Poco::Dynamic::Var(static_cast<Poco::Int64>(f.default_value.safeGet<Int64>())));
        result->add(value);
    }
    return result;
}

Run * fixtureRun(const Context & context)
{
    std::lock_guard lock(registry_mutex);
    return active && &active->context == &context ? active : nullptr;
}

size_t mockSelectionFirstPartition(const Context & context)
{
    const auto * run = fixtureRun(context);
    return run && run->mock_storage && run->parallel ? run->parallel->first_partition_rows : 0;
}

const Block * fixtureHeader(const Context & context, Int64 id)
{
    std::lock_guard lock(registry_mutex);
    return active && !active->mock_storage && &active->context == &context && id == active->table_id ? &active->header : nullptr;
}

Run * registeredSourceRun(const SourceOp * source)
{
    if (const auto * fixture = dynamic_cast<const FixtureSource *>(source))
        return &fixture->run;
    return nullptr;
}

bool buildFixtureSource(
    const Context & context,
    Int64 id,
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    const String & req)
{
    std::lock_guard lock(registry_mutex);
    if (!active || active->mock_storage || &active->context != &context || id != active->table_id)
        return false;
    auto & run = *active;
    require(!run.exec && group.empty(), "signed scan must be the native source");
    run.exec = &exec;
    auto begin = run.fixture_rows.begin();
    auto end = run.fixture_rows.end();
    if (run.parallel)
    {
        // Assign whole 32-row fixture blocks exactly once; the odd block
        // belongs to the first worker. Each source advances only its own cursor.
        const size_t first_rows = std::min(run.fixture_rows.size(), ((run.fixture_rows.size() + 63) / 64) * 32);
        auto middle = begin;
        for (size_t i = 0; i < first_rows; ++i)
            ++middle;
        group.addConcurrency(std::make_unique<FixtureSource>(exec, req, run, begin, middle, 0));
        group.addConcurrency(std::make_unique<FixtureSource>(exec, req, run, middle, end, 1));
    }
    else
        group.addConcurrency(std::make_unique<FixtureSource>(exec, req, run, begin, end, 0));
    return true;
}

FixtureSource::FixtureSource(
    PipelineExecutorContext & exec,
    const String & req,
    Run & run_,
    Iterator begin,
    Iterator end_,
    size_t id_)
    : SourceOp(exec, req)
    , run(run_)
    , row(begin)
    , end(end_)
    , id(id_)
{
    setHeader(run.header);
}

OperatorStatus FixtureSource::readImpl(Block & block)
{
    auto * proof = run.parallel ? &run.parallel->workers[id] : nullptr;
    if (proof && proof->reader_thread.empty())
    {
        proof->reader_thread = threadId();
        run.parallel->meet();
    }
    if (row == end)
    {
        if (proof)
        {
            ++proof->source_eof;
            ++run.parallel->eof;
        }
        else
            ++run.eof;
        return OperatorStatus::HAS_OUTPUT;
    }
    auto & decoded = proof ? proof->decoded : run.decoded;
    auto values = header.cloneEmptyColumns();
    for (size_t local = 0; local < 32 && row != end; ++local, ++row)
    {
        auto data = (*row).get_array().value();
        require(data.size() == values.size(), "fixture row width disagrees with scan schema");
        size_t slot = 0;
        for (auto value : data)
        {
            if (value.is_null())
            {
                require(header.safeGetByPosition(slot).type->isNullable(), "NULL in not-null source column");
                values[slot]->insertDefault();
            }
            else
                values[slot]->insert(static_cast<Int64>(value.get_int64().value()));
            ++slot;
        }
        ++decoded;
    }
    block = header.cloneWithColumns(std::move(values));
    if (proof)
    {
        ++proof->blocks;
        ++run.parallel->blocks;
        run.parallel->rows += block.rows();
        TiForthBlocks::appendRows(block, *proof->rows);
    }
    else
    {
        ++run.blocks;
        if (run.trace_enabled)
            TiForthBlocks::appendRows(block, *run.source_rows);
    }
    return OperatorStatus::HAS_OUTPUT;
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
    std::unique_lock lock(registry_mutex);
    auto * run = active;
    if (!run || !run->trace_enabled || run->exec != &exec)
        return;
    Json::Ptr event = new Json;
    event->set("op", op.getName());
    event->set("action", String(action));
    String operation(action);
    if (operation == "prefix" || operation == "suffix" || operation == "offer")
        event->set("status", Poco::Dynamic::Var());
    else
        event->set("status", String(magic_enum::enum_name(status)));
    event->set("thread", threadId());
    event->set("rows", U64(block && *block ? block->rows() : 0));
    // Follow the concrete mock source across scheduler threads. Its actual
    // source blocks identify the two partitions independently of output order.
    WorkerProof * mock_worker = nullptr;
    if (run->mock_storage && run->parallel && op.getName() == "BlockInputStreamSourceOp")
    {
        auto & sources = run->parallel->mock_sources;
        auto slot = std::find(sources.begin(), sources.end(), &op);
        if (slot == sources.end())
        {
            slot = std::find(sources.begin(), sources.end(), nullptr);
            require(operation == "prefix" && slot != sources.end(), "unexpected native mock source");
            *slot = &op;
        }
        mock_worker = &run->parallel->workers[slot - sources.begin()];
    }
    if (run->mock_storage && operation == "read" && op.getName() == "BlockInputStreamSourceOp")
    {
        if (block && *block)
        {
            ++run->blocks;
            run->decoded += block->rows();
            TiForthBlocks::appendRows(*block, *run->source_rows);
            if (mock_worker)
            {
                if (run->parallel->first_partition_rows && mock_worker->reader_thread.empty())
                {
                    mock_worker->reader_thread = threadId();
                    // Both native scheduler threads must reach their own
                    // source. The other reader also needs the trace mutex.
                    lock.unlock();
                    run->parallel->meet();
                    lock.lock();
                }
                ++mock_worker->blocks;
                TiForthBlocks::appendRows(*block, *mock_worker->rows);
            }
        }
        else
        {
            ++run->eof;
            if (mock_worker)
                ++mock_worker->source_eof;
        }
    }
    const auto * parallel_source = run->mock_storage ? nullptr : run->parallel;
    event->set("source_blocks", U64(parallel_source ? parallel_source->blocks.load() : run->blocks));
    event->set("source_rows", U64(parallel_source ? parallel_source->rows.load() : run->decoded));
    event->set("source_eof", U64(parallel_source ? parallel_source->eof.load() : run->eof));
    run->events->add(event);
    if (operation == "prefix")
    {
        auto schema = fields(op.getHeader());
        run->headers->set(op.getName(), schema);
        event->set("fields", schema);
    }
    if (operation == "offer" && block && *block)
        run->pages->add(event);
    if (run->stop_gate && operation == "write" && op.getName() == "GetResultSinkOp"
        && status == OperatorStatus::NEED_INPUT)
    {
        auto * gate = run->stop_gate;
        lock.unlock();
        gate->await();
    }
}
} // namespace DB::TiForthSelectionPipeline
