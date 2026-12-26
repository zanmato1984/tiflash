#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Common/Exception.h>
#include <DataTypes/DataTypeNullable.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Executor/PipelineExecutorContext.h>
#include <Flash/Pipeline/Exec/PipelineExecBuilder.h>
#include <Interpreters/Context.h>
#include <Operators/Operator.h>

#include <algorithm>
#include <limits>

#include "BoundDiagnostic.h"
#include "BoundPlan.h"
#include "FoldedProfile.h"
#include "Gather.h"
#include "NativeBlock.h"

namespace DB::TiForthBound
{
namespace
{
bool bit(const uint8_t * p, size_t n)
{ return p[n / 8] & (1 << (n % 8)); }
using RunPtr = std::shared_ptr<BoundFlashRun>;

// The columns of a fragment's result that stay with the host and are of one
// source: they take the same rows of the input blocks. Only an Expand makes more
// than one source, and a column of the blocks can then be in several.
class HostColumns
{
public:
    HostColumns(const Block & result, const std::vector<ResultColumn> & sources, size_t source, const Names & read)
        : nulled(source != 0)
    {
        auto types = std::make_shared<DataTypes>();
        for (size_t slot = 0; slot < sources.size(); ++slot)
        {
            if (sources[slot].kind != ResultColumn::Kind::Host || sources[slot].source != source)
                continue;
            const auto & name = sources[slot].host;
            const auto known = std::find(names.begin(), names.end(), name);
            places.emplace_back(slot, known - names.begin());
            if (known != names.end())
                continue;
            const auto & field = result.getByPosition(slot);
            names.push_back(name);
            types->push_back(field.type);
            no_rows.push_back(field.column ? field.column->cloneEmpty() : field.type->createColumn());
            lent.push_back(
                std::find(read.begin(), read.end(), name) != read.end()
                && lendsValues(removeNullable(field.type)->getTypeId()));
        }
        column_types = std::move(types);
    }
    const HostTypes & types() const { return column_types; }
    // The source as TiForth takes it.
    BoundFlashSource make() const { return makeSource(column_types, nulled); }

    // Those of `block`, for TiForth.
    BoundFlashChunks share(const Block & block) const
    {
        Columns columns;
        columns.reserve(names.size());
        size_t bytes = 0;
        for (size_t i = 0; i < names.size(); ++i)
        {
            const auto & column = columns.emplace_back(block.getByName(names[i]).column);
            if (!lent[i])
                bytes += column->allocatedBytes();
            else if (const auto * nullable = typeid_cast<const ColumnNullable *>(column.get()))
                bytes += nullable->getNullMapColumn().allocatedBytes();
        }
        return shareChunks(std::make_unique<HostChunks>(column_types, std::move(columns), block.rows()), bytes);
    }
    // Put the columns that a page named, if there is one, into their places in a
    // result.
    void place(const Columns & page, ColumnsWithTypeAndName & into) const
    {
        const auto & from = page.empty() ? no_rows : page;
        for (const auto & [slot, position] : places)
            into[slot].column = from[position];
    }

private:
    bool nulled; // an Expand leaves rows out
    Names names; // of the input block
    HostTypes column_types; // of the result
    Columns no_rows;
    // TiForth reads the values of this column where the block has them.
    std::vector<bool> lent;
    // Each result column that is one of them, and which.
    std::vector<std::pair<size_t, size_t>> places;
};
using HostSources = std::vector<HostColumns>;

// What `make` gives for each source, for TiForth to own. If it throws for one,
// `drop` takes back the others.
template <typename T, typename Make, typename Drop>
std::vector<T> forEachSource(const HostSources & sources, Make && make, Drop && drop)
{
    std::vector<T> made;
    made.reserve(sources.size());
    try
    {
        for (const auto & source : sources)
            made.push_back(make(source));
    }
    catch (...)
    {
        for (const auto & one : made)
            drop(one);
        throw;
    }
    return made;
}

#ifndef TIFORTH_SERVER_ADAPTER
// Keep a named capture point for the classic fixture's binary inventory.
[[gnu::noinline]] void captureFixtureCondition(
    Observation & audit,
    bool warning,
    uint16_t code,
    const char * sqlstate,
    const char * msg,
    size_t n)
{
    std::lock_guard lock(audit.failure_mutex);
    audit.fixture_conditions->push_back({warning, code, String(sqlstate, 5), String(msg, n)});
}
#endif

class Transform final
    : public TransformOp
    , public Metered
{
public:
    Transform(
        PipelineExecutorContext & exec,
        const String & req,
        Context & ctx_,
        const FragmentColumnsPtr & columns_,
        const Block & result_,
        const std::vector<ResultColumn> & sources_,
        const std::shared_ptr<const HostSources> & host_,
        bool split_oversized_input_,
        Observation & audit_,
        const String & executor_id,
        size_t lane,
        size_t folded_members,
        const std::shared_ptr<FragmentBoundaryReceipt> & receipt)
        : TransformOp(exec, req)
        , ctx(ctx_)
        , columns(columns_)
        , result(result_)
        , sources(sources_)
        , host(host_)
        , split_oversized_input(split_oversized_input_)
        , audit(audit_)
        , task_id(lane)
        , folded(folded_members)
        , account(
              std::make_shared<TiForthBlocks::Account>(
                  TiForthBlocks::Account{exec.getMemoryTracker(), audit.memory, {}}))
        , gathered(host->size())
    {
        boundary = boundaryLane(ctx, executor_id, getName(), lane, log);
        if (boundary)
            boundary->attachFragment(receipt);
        for (size_t slot = 0; slot < sources.size(); ++slot)
            if (sources[slot].kind == ResultColumn::Kind::Computed)
                computed.push_back(slot);
    }
    BoundFlashLane exportLane()
    {
        return {
            TiForthBlocks::exportMemory(account),
            {this, write, called, condition}};
    }
    void attach(RunPtr shared_run)
    {
        run = std::move(shared_run);
        ++audit.started;
    }
    String getName() const override { return "TiForthBoundExpressionTransformOp"; }
    const FoldedProfile & foldedProfile() const { return folded; }
    void operatePrefixImpl() override { recordOpen(log); }
    void operateSuffixImpl() override { folded.excludeFrom(profile_info); }
    void transformHeaderImpl(Block & b) override { b = result; }
    OperatorStatus tryOutputImpl(Block & block) override
    {
        const BoundaryLane::Call call(boundary.get());
        // The other pages of the last block, which a LIMIT below them does not
        // end.
        if (more)
        {
            const auto status = resume(block);
            if (status != OperatorStatus::HAS_OUTPUT || block.rows())
                return status;
            block = {};
        }
        // An empty Block ends the stream, after the lane's last page.
        if (ended)
            return OperatorStatus::HAS_OUTPUT;
        // Stop before the source reads another block.
        if (tiflash_limit_satisfied(run.get()))
            return finish(block);
        return pending ? nextRange(block) : OperatorStatus::NEED_INPUT;
    }
    OperatorStatus transformImpl(Block & block) override
    {
        const BoundaryLane::Call call(boundary.get());
        audit.eof += !block;
        if (!block || tiflash_limit_satisfied(run.get()))
            return finish(block);
        if (block.rows() && split_oversized_input && exceedsArrowOffsets(block, 0, block.rows()))
        {
            pending = std::move(block);
            next_row = 0;
            return nextRange(block);
        }
        return transformBlock(block);
    }

private:
    // End this lane's input. It raises an error the lane still holds, unless
    // a LIMIT has its rows without the failing one.
    OperatorStatus finish(Block & block)
    {
        pending = {};
        ended = true;
        expectPage();
        return takePage(tiflash_push_plan(run.get(), task_id, nullptr, nullptr, failure.receiver()), block);
    }

    OperatorStatus transformBlock(Block & block)
    {
        expectPage();
        return takePage(push(std::move(block)), block);
    }

    OperatorStatus resume(Block & block)
    {
        expectPage();
        return takePage(tiflash_resume_plan(run.get(), task_id, failure.receiver()), block);
    }

    // Each call of the bridge writes at most one page, which becomes one Block.
    void expectPage()
    {
        page_rows = 0;
        for (auto & page : gathered)
            page.clear();
        output.clear();
        for (const auto slot : computed)
            output.push_back(result.getByPosition(slot).type->createColumn());
    }

    // The page a call of the bridge wrote. Without one, `block` has no rows,
    // and no columns either once the lane has ended.
    OperatorStatus takePage(int rc, Block & block)
    {
        if (!checkPush(rc))
            return OperatorStatus::CANCELLED;
        more = rc == bound_flash_more;
        block = ended && !page_rows ? Block{} : finishOutput();
        return OperatorStatus::HAS_OUTPUT;
    }

    // The page a call wrote, or no row: the host's own columns, which TiForth
    // never saw or only read, and the results it computed.
    Block finishOutput()
    {
        const UInt64 since = boundary ? boundary->now() : 0;
        ColumnsWithTypeAndName placed;
        placed.reserve(sources.size());
        for (const auto & column : result)
            placed.emplace_back(nullptr, column.type, column.name);
        for (size_t source = 0; source < host->size(); ++source)
        {
            (*host)[source].place(gathered[source], placed);
            // Whoever takes the block may write to a column that nobody else holds.
            gathered[source].clear();
        }
        size_t written = 0;
        for (size_t slot = 0; slot < sources.size(); ++slot)
        {
            const auto & sample = result.getByPosition(slot).column;
            auto & column = placed[slot].column;
            if (sources[slot].kind == ResultColumn::Kind::RowCount)
            {
                auto rows = placed[slot].type->createColumn();
                rows->insertManyDefaults(page_rows);
                column = std::move(rows);
            }
            else if (sources[slot].kind == ResultColumn::Kind::Computed)
            {
                column = std::move(output[written++]);
                // The bridge writes Arrow values. Restore TiFlash's constant
                // column from an emitted value, never the planner's value.
                if (!sample || !sample->isColumnConst())
                    continue;
                if (page_rows)
                    column = ColumnConst::create(std::move(column), page_rows);
                else
                    column = sample->cloneEmpty();
            }
        }
        if (boundary)
            boundary->placed(since);
        return Block(std::move(placed));
    }

    bool exceedsArrowOffsets(const Block & block, size_t first, size_t rows) const
    {
        constexpr size_t bound = std::numeric_limits<Int32>::max();
        for (const auto & name : columns->input_names)
        {
            const auto & field = block.getByName(name);
            const auto kind = removeNullable(field.type)->getTypeId();
            if (kind != TypeIndex::String && kind != TypeIndex::Array)
                continue;
            const auto native_bytes = field.column->byteSize(first, rows);
            if (native_bytes > bound)
                return true;
        }
        return false;
    }

    // Feed a block whose column bytes would overflow Arrow's 32-bit offsets
    // in ranges of rows that fit. PipelineExec drains the downstream
    // transforms and the sink before asking for the next range.
    OperatorStatus nextRange(Block & block)
    {
        while (next_row < pending.rows())
        {
            size_t rows = pending.rows() - next_row;
            while (rows > 1 && exceedsArrowOffsets(pending, next_row, rows))
                rows = (rows + 1) / 2;
            block = pending.cloneEmpty();
            for (size_t slot = 0; slot < pending.columns(); ++slot)
                block.getByPosition(slot).column = pending.getByPosition(slot).column->cut(next_row, rows);
            next_row += rows;
            const auto status = transformBlock(block);
            if (status != OperatorStatus::HAS_OUTPUT || block.rows())
                return status;
            if (tiflash_limit_satisfied(run.get()))
                return finish(block);
        }
        pending = {};
        block = {};
        return OperatorStatus::NEED_INPUT;
    }

    // The bridge holds the block until it has read the columns and has handed on
    // the last page of it.
    int push(Block block)
    {
        auto * lane = boundary.get();
        const UInt64 arrived = lane ? lane->arrival() : 0;
        if (audit.on_input)
            audit.on_input(log->identifier(), block, block.getNames());
        auto owner = std::make_unique<NativePage>();
        owner->block = std::move(block);
        const auto page = owner->describe(columns->input_names, {}, nullptr, lane);
        const auto chunks = forEachSource<BoundFlashChunks>(
            *host,
            [&](const auto & source) { return source.share(owner->block); },
            [](const auto & chunk) { chunk.release(chunk.chunks); });
        owner.release();
        audit.source_rows += page.rows;
        if (lane)
            lane->beforeImport();
        const int rc = tiflash_push_plan(run.get(), task_id, &page, chunks.data(), failure.receiver());
        if (lane)
            lane->imported(arrived);
        return rc;
    }
    bool checkPush(int rc)
    {
        if (account->failure)
            std::rethrow_exception(account->failure);
        if (callback_error)
            std::rethrow_exception(callback_error);
        if (rc == bound_flash_cancelled)
            return false;
        if (rc && rc != bound_flash_more)
        {
            audit.recordFailure(failure);
            failure.check(false);
        }
        return true;
    }

    static void called(void * raw, BoundFlashPipeCall call) noexcept
    {
        auto & self = *static_cast<Transform *>(raw);
        ++self.audit.pipe_calls;
        self.folded.add(call);
    }
    static int write(
        void * raw,
        const BoundFlashOutput * cols,
        size_t width,
        size_t rows,
        const BoundFlashHostRows * host_rows) noexcept
    {
        auto & self = *static_cast<Transform *>(raw);
        try
        {
            const auto native_bytes = [&self] {
                size_t bytes = 0;
                for (const auto & column : self.output)
                    bytes += column->byteSize();
                return bytes;
            };
            const size_t before = self.boundary ? native_bytes() : 0;
            TiForthBlocks::require(width == self.output.size(), "bound output width changed");
            TiForthBlocks::require(!self.page_rows, "a second page in one call of the bridge");
            for (size_t j = 0; j < width; ++j)
            {
                const auto & c = cols[j];
                auto & dest = *self.output[j];
                const auto & type = self.result.getByPosition(self.computed[j]).type;
                // One value of a constant result makes the whole native column.
                const auto & sample = self.result.getByPosition(self.computed[j]).column;
                const size_t written = sample && sample->isColumnConst() ? 1 : rows;
                // Integer and DECIMAL results are copied into the native column
                // in bulk.
                if (appendIntegers(c, dest, written) || appendDecimals(c, type, dest, written))
                    continue;
                const bool native_unsigned = removeNullable(type)->isUnsignedInteger();
                for (size_t i = 0; i < written; ++i)
                {
                    if (c.validity && !bit(c.validity, c.valid_offset + i))
                    {
                        dest.insertDefault();
                        continue;
                    }
                    if (auto value = integerField(c, i))
                    {
                        dest.insert(*value);
                        continue;
                    }
                    switch (c.kind)
                    {
                    case 2:
                    {
                        const bool v = bit(static_cast<const uint8_t *>(c.values), c.bit_offset + i);
                        dest.insert(native_unsigned ? Field(UInt64(v)) : Field(Int64(v)));
                        break;
                    }
                    case 3:
                        dest.insert(Field(static_cast<const Float64 *>(c.values)[i]));
                        break;
                    case 12:
                        dest.insert(Field(static_cast<Float64>(static_cast<const Float32 *>(c.values)[i])));
                        break;
                    case 4:
                    {
                        const auto first = c.offsets[i], last = c.offsets[i + 1];
                        const auto * data = static_cast<const char *>(c.values);
                        dest.insert(Field(String(data + first, last - first)));
                        break;
                    }
                    default:
                        throw std::logic_error("unknown bound result type");
                    }
                }
            }
            self.page_rows = rows;
            self.audit.result_rows += rows;
            if (self.boundary)
                self.boundary->written(native_bytes() - before, rows);
            const UInt64 since = self.boundary ? self.boundary->now() : 0;
            for (size_t source = 0; source < self.host->size(); ++source)
                self.gathered[source] = gather((*self.host)[source].types(), host_rows[source]);
            if (self.boundary)
                self.boundary->filtered(since);
            return 0;
        }
        catch (...)
        {
            self.callback_error = std::current_exception();
            return 1;
        }
    }
    static void condition(
        void * raw,
        bool warning,
        uint16_t code,
        const char * sqlstate,
        const char * msg,
        size_t n) noexcept
    {
        auto & self = *static_cast<Transform *>(raw);
        try
        {
#ifndef TIFORTH_SERVER_ADAPTER
            if (self.audit.fixture_conditions)
                captureFixtureCondition(self.audit, warning, code, sqlstate, msg, n);
#endif
            if (warning)
            {
                tipb::Error condition;
                condition.set_code(code);
                setWireMessage(condition, String(msg, n));
                self.ctx.getDAGContext()->appendWarning(condition);
            }
            else
            {
                String message(msg, n);
                self.audit.recordFailure({code, String(sqlstate, 5), "tiforth_execution", message});
                // Preserve the SQL error when the BP task subsequently reports
                // that evaluation failed. No exception may cross the callback.
                if (!self.callback_error)
                    self.callback_error = std::make_exception_ptr(DB::Exception(message, code));
            }
        }
        catch (...)
        {
            self.callback_error = std::current_exception();
        }
    }
    Context & ctx;
    FragmentColumnsPtr columns;
    Block result;
    std::vector<ResultColumn> sources; // of `result`
    ColumnNumbers computed; // the columns of `result` that TiForth writes
    std::shared_ptr<const HostSources> host; // the ones it only names the rows of
    bool split_oversized_input;
    Block pending;
    size_t next_row = 0;
    bool more = false; // the bridge owes a page
    bool ended = false; // the bridge has the end of the lane's input
    Observation & audit;
    size_t task_id;
    FoldedProfile folded;
    std::shared_ptr<TiForthBlocks::Account> account;
    RunPtr run;
    // The page of the current call.
    size_t page_rows = 0;
    MutableColumns output; // of `computed`
    std::vector<Columns> gathered; // of each source of `host`
    std::exception_ptr callback_error;
    Failure failure;
};
} // namespace
void install(
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    Context & ctx,
    const String & req,
    const String & executor_id,
    std::span<const String> folded_ids,
    std::span<const BoundFlashFragmentPipe> pipes,
    const FragmentColumnsPtr & columns,
    const Block & result,
    const std::vector<ResultColumn> & sources,
    bool split_oversized_input,
    Observation & audit)
{
    const auto concurrency = group.concurrency();
    if (!concurrency)
        return;

    const auto receipt = fragmentBoundaryReceipt(ctx, executor_id, req);
    TiForthBlocks::require(sources.size() == result.columns(), "a fragment result column has no source");
    const auto host = std::make_shared<HostSources>();
    host->reserve(columns->sources.size());
    for (const auto source : columns->sources)
        host->emplace_back(result, sources, source, columns->input_names);
    std::vector<std::unique_ptr<Transform>> transforms;
    transforms.reserve(concurrency);
    for (size_t lane = 0; lane < concurrency; ++lane)
        transforms.push_back(
            std::make_unique<Transform>(
                exec,
                req,
                ctx,
                columns,
                result,
                sources,
                host,
                split_oversized_input,
                audit,
                executor_id,
                lane,
                folded_ids.size(),
                receipt));

    std::vector<BoundFlashLane> lanes;
    lanes.reserve(concurrency);
    std::vector<BoundFlashSource> host_sources;
    try
    {
        for (const auto & transform : transforms)
            lanes.push_back(transform->exportLane());
        host_sources = forEachSource<BoundFlashSource>(
            *host,
            [](const auto & source) { return source.make(); },
            [](const auto & source) { source.drop(source.columns); });
    }
    catch (...)
    {
        for (auto & lane : lanes)
            lane.memory.drop(lane.memory.account);
        throw;
    }

    Failure failure;
    RunPtr run(
        tiflash_start_expression_fragment(
            pipes.data(),
            pipes.size(),
            {columns->input_names.size(),
             columns->exports.data(),
             columns->exports.size(),
             host_sources.data(),
             host_sources.size()},
            lanes.data(),
            lanes.size(),
            failure.receiver()),
        tiflash_drop_plan_run);
    if (!run)
    {
        audit.recordFailure(failure);
        failure.check(false);
    }
    probeExpressionCompilation();
    std::vector<const FoldedProfile *> profiles;
    profiles.reserve(concurrency);
    for (const auto & transform : transforms)
        profiles.push_back(&transform->foldedProfile());
    FoldedProfile::publish(*ctx.getDAGContext(), folded_ids, profiles);
    for (size_t lane = 0; lane < concurrency; ++lane)
    {
        auto & builder = group.getCurBuilder(lane);
        auto & transform = transforms[lane];
        transform->attach(run);
        linkLane(builder, *transform);
        builder.appendTransformOp(std::move(transform));
        audit.recordStage(executor_id, {.opens = 1});
    }
}
} // namespace DB::TiForthBound
