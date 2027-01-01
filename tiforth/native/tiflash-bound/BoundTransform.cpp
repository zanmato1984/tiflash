#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Common/Exception.h>
#include <Common/ThresholdUtils.h>
#include <Core/FineGrainedOperatorSpillContext.h>
#include <DataTypes/DataTypeNullable.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Coprocessor/InterpreterUtils.h>
#include <Flash/Executor/PipelineExecutorContext.h>
#include <Flash/Pipeline/Exec/PipelineExecBuilder.h>
#include <Interpreters/Context.h>
#include <Operators/Operator.h>

#include <algorithm>
#include <atomic>
#include <limits>

#include "../tiflash-spill/OrderSpill.h"
#include "../tiflash/Barriers.h"
#include "BoundDiagnostic.h"
#include "FoldedProfile.h"
#include "FragmentRun.h"
#include "LaneMemory.h"
#include "NativeBlock.h"

namespace DB::TiForthBound
{
HostColumns::HostColumns(
    const Block & result,
    const std::vector<ResultColumn> & origins,
    const Fragment::Kept & source,
    const Names & read)
{
    auto types = std::make_shared<DataTypes>();
    for (size_t slot = 0; slot < origins.size(); ++slot)
    {
        const auto & origin = origins[slot];
        if (origin.kind != ResultColumn::Kind::Host || origin.leaf != source.leaf || origin.source != source.source)
            continue;
        const auto known = std::find(names.begin(), names.end(), origin.host);
        places.emplace_back(slot, known - names.begin());
        if (known != names.end())
            continue;
        const auto & type = result.getByPosition(slot).type;
        names.push_back(origin.host);
        types->push_back(type);
        lent.push_back(
            std::find(read.begin(), read.end(), origin.host) != read.end()
            && lendsValues(removeNullable(type)->getTypeId()));
    }
    column_types = std::move(types);
    // Above an Expand or an outer join, rows of the source can be left out.
    shared.reset(tiflash_share_source(makeSource(column_types, source.source != 0)), tiflash_drop_source);
}

std::optional<size_t> HostColumns::lends(const String & name) const
{
    const size_t position = std::find(names.begin(), names.end(), name) - names.begin();
    return position < names.size() && lent[position] ? std::optional(position) : std::nullopt;
}

BoundFlashChunks HostColumns::share(const Block & block) const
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

void HostColumns::place(const Columns & page, ColumnsWithTypeAndName & into) const
{
    for (const auto & [slot, position] : places)
        into[slot].column = page[position];
}

namespace
{
std::vector<const BoundFlashColumns *> handles(const HostSources & host, const std::vector<size_t> & sources)
{
    std::vector<const BoundFlashColumns *> all;
    all.reserve(sources.size());
    for (const auto source : sources)
        all.push_back(host[source].handle());
    return all;
}

// For each column that TiForth takes of the host's blocks: which source has it too.
std::vector<BoundFlashKept> keptColumns(const HostSources & host, const FragmentColumns & columns)
{
    std::vector<BoundFlashKept> kept(columns.input_names.size());
    for (size_t column = 0; column < kept.size(); ++column)
        for (size_t source = 0; source < columns.sources.size(); ++source)
            if (const auto lent = host[columns.sources[source]].lends(columns.input_names[column]))
                kept[column] = {source, *lent};
    return kept;
}

// The run that the lanes of one pipeline share.
struct SharedRun
{
    FragmentColumnsPtr columns;
    std::shared_ptr<const HostSources> host;
    bool split_oversized_input;
    // Nobody waits for the blocks of the source.
    bool local_source;
    // The joins that the lanes probe, and then the one that they build.
    std::vector<JoinRunPtr> joins;
    size_t probed = 0;
    // Or the aggregate that they build.
    AggregateBuildPtr aggregate;
    // Of the orders that can write rows to files.
    std::vector<TiForthSpill::OrderSpillPtr> orders;
    // The lanes that the host is not done with.
    std::atomic_size_t running = 0;
    size_t stages = 0;
    // They outlive the run.
    TiForthBridge::Barriers barriers;
    std::unique_ptr<BoundFlashRun, decltype(&tiflash_drop_plan_run)> run{nullptr, tiflash_drop_plan_run};
};


// One lane of a run: hands the blocks of the source to TiForth, and calls it until
// it wants the next one.
class Lane
{
public:
    // Why the calls of a lane stopped.
    enum class Turn
    {
        Page, // `receive` has got a page
        NeedsInput,
        Waits, // at a barrier, for other lanes
        Reads, // from temporary files, in `runIO`
        Writes, // to them
        Ended, // TiForth has the end of the input and owes no page
        Cancelled,
    };

    Lane(
        PipelineExecutorContext & exec,
        Context & ctx_,
        const std::shared_ptr<SharedRun> & shared_,
        FoldedProfile folded_,
        Observation & audit_,
        size_t number_)
        : shared(shared_)
        , ctx(ctx_)
        , audit(audit_)
        , query(exec)
        , number(number_)
        , folded(std::move(folded_))
        , memory(std::make_shared<LaneMemory>(LaneMemory{exec.getMemoryTracker(), {}}))
    {}
    virtual ~Lane() = default;
    Lane(const Lane &) = delete;
    Lane & operator=(const Lane &) = delete;

    BoundFlashLane exported() { return {exportMemory(memory), {this, write, called, condition}}; }
    const FoldedProfile & foldedProfile() const { return folded; }

protected:
    // Before the first call, with the lane of the receipt if there is one.
    void begin(BoundaryLane * receipt_)
    {
        receipt = receipt_;
        settled = tiflash_join_settled(shared->run.get());
    }
    // The host is done with the lane, whose operator has `profile`.
    void leave(OperatorProfileInfo & profile)
    {
        folded.excludeFrom(profile);
        if (shared->stages > 1 && (owed || !end_pushed))
            tiflash_stop_run(shared->run.get());
        if (--shared->running == 0)
            for (size_t join = 0; join < shared->probed; ++join)
                shared->joins[join]->report();
    }

    // The lane has no use for a block of the source, and nobody waits for one.
    bool skipsSource() const { return settled && shared->local_source; }

    // A block of the source, or its end.
    void take(Block && block)
    {
        if (!block)
            end();
        else if (!settled)
            pending = std::move(block);
    }

    // Go on until there is a page or something to wait for. The steps of a join or an
    // order between two pages can take long.
    Turn advance()
    {
        while (!query.isCancelled())
        {
            auto * run = shared->run.get();
            written = false;
            int rc = 0;
            if (owed)
                rc = tiflash_resume_plan(run, number, failure.receiver());
            else if (ended && end_pushed)
                return Turn::Ended;
            // Stop before the source reads another block.
            else if (ended || skipsSource() || tiflash_limit_satisfied(run))
            {
                end();
                end_pushed = true;
                rc = tiflash_push_plan(run, number, nullptr, nullptr, failure.receiver());
            }
            else if (pending)
                rc = push(nextRange());
            else
                return Turn::NeedsInput;
            if (!succeeded(rc))
                return Turn::Cancelled;
            owed = rc >= bound_flash_more;
            if (written)
                return Turn::Page;
            if (rc == bound_flash_waiting)
                return Turn::Waits;
            if (rc == bound_flash_reads)
                return Turn::Reads;
            if (rc == bound_flash_writes)
                return Turn::Writes;
        }
        return Turn::Cancelled;
    }
    // The work that the lane waits for after Reads or Writes. The next `advance` has
    // its outcome.
    void runIO() { failure.check(tiflash_run_io(shared->run.get(), number, failure.receiver()) == 0); }

    enum class Took
    {
        Page, // which the operator hands on
        Keys, // of a page that enters a join
        LastKeys, // and needs no others
    };
    // A page of output.
    virtual Took receive(const BoundFlashOutput *, size_t width, size_t rows, const BoundFlashHostRows * sources) = 0;

    const std::shared_ptr<SharedRun> shared;
    Context & ctx;
    Observation & audit;
    BoundaryLane * receipt = nullptr;

private:
    // It raises an error the lane still holds, unless a LIMIT has its rows
    // without the failing one.
    void end()
    {
        pending = {};
        ended = true;
    }

    bool exceedsArrowOffsets(const Block & block, size_t first, size_t rows) const
    {
        constexpr size_t bound = std::numeric_limits<Int32>::max();
        for (const auto & name : shared->columns->input_names)
        {
            const auto & field = block.getByName(name);
            const auto kind = removeNullable(field.type)->getTypeId();
            if (kind != TypeIndex::String && kind != TypeIndex::Array)
                continue;
            const auto native_bytes = field.column->byteSize(first, rows);
            // A constant crosses as one value, but a function writes its result
            // for every row.
            if (native_bytes > bound || (field.column->isColumnConst() && native_bytes > bound / rows))
                return true;
        }
        return false;
    }

    // The next rows of the last block, as many as fit Arrow's offsets. The host
    // drains the operators above before it asks for others.
    Block nextRange()
    {
        size_t rows = pending.rows() - next_row;
        while (shared->split_oversized_input && rows > 1 && exceedsArrowOffsets(pending, next_row, rows))
            rows = (rows + 1) / 2;
        if (rows == pending.rows())
            return std::exchange(pending, {});
        auto range = pending.cloneEmpty();
        for (size_t slot = 0; slot < pending.columns(); ++slot)
            range.getByPosition(slot).column = pending.getByPosition(slot).column->cut(next_row, rows);
        next_row += rows;
        if (next_row == pending.rows())
        {
            pending = {};
            next_row = 0;
        }
        return range;
    }

    // The bridge holds the block until it has read the columns and has handed on
    // the last page of it.
    int push(Block block)
    {
        const UInt64 arrived = receipt ? receipt->arrival() : 0;
        const auto & columns = *shared->columns;
        std::vector<BoundFlashChunks> chunks;
        chunks.reserve(columns.sources.size());
        auto owner = std::make_unique<NativePage>();
        owner->block = std::move(block);
        static const RowHashes none;
        const auto & hashes = shared->aggregate ? shared->aggregate->hashes() : none;
        const auto page = owner->describe(columns.input_names, hashes, receipt);
        try
        {
            for (const auto source : columns.sources)
                chunks.push_back((*shared->host)[source].share(owner->block));
        }
        catch (...)
        {
            for (const auto & chunk : chunks)
                chunk.release(chunk.chunks);
            throw;
        }
        owner.release();
        if (receipt)
            receipt->beforeImport();
        const int rc
            = tiflash_push_plan(shared->run.get(), number, &page, chunks.data(), failure.receiver());
        if (receipt)
            receipt->imported(arrived);
        return rc;
    }

    bool succeeded(int rc)
    {
        if (callback_error)
            std::rethrow_exception(callback_error);
        // An operator that is refused memory can go on with temporary files.
        const auto refused = std::exchange(memory->failure, nullptr);
        if (rc == 1)
        {
            for (const auto & join : shared->joins)
                if (join->files)
                    join->files->rethrowFailure();
            for (const auto & order : shared->orders)
                order->files->rethrowFailure();
            if (refused)
                std::rethrow_exception(refused);
            if (shared->aggregate)
                shared->aggregate->rethrowFailure(failure.origin == "tiforth_memory");
            audit.recordFailure(failure);
            failure.check(false);
        }
        return rc != bound_flash_cancelled;
    }

    static void called(void * raw, BoundFlashPipeCall call) noexcept
    {
        auto & self = *static_cast<Lane *>(raw);
        self.folded.add(call);
    }
    static int write(
        void * raw,
        const BoundFlashOutput * columns,
        size_t width,
        size_t rows,
        const BoundFlashHostRows * sources) noexcept
    {
        auto & self = *static_cast<Lane *>(raw);
        try
        {
            require(!self.written, "a second page in one call of the bridge");
            const auto took = self.receive(columns, width, rows, sources);
            self.written = took == Took::Page && rows != 0;
            return took == Took::LastKeys ? bound_flash_enough : 0;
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
        auto & self = *static_cast<Lane *>(raw);
        try
        {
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

    const PipelineExecutorContext & query;
    const size_t number;
    FoldedProfile folded;
    std::shared_ptr<LaneMemory> memory;
    // The build of a join left it without a row.
    bool settled = false;
    Block pending;
    size_t next_row = 0;
    bool owed = false; // a page, or what the lane does after a barrier
    bool written = false; // in the current call
    bool ended = false, end_pushed = false;
    std::exception_ptr callback_error;
    Failure failure;
};

class Transform final
    : public TransformOp
    , public Metered
    , public Lane
{
public:
    // The pages become blocks of the columns `result_`, which come from `origins_`.
    Transform(
        PipelineExecutorContext & exec,
        const String & req,
        Context & ctx_,
        const std::shared_ptr<SharedRun> & shared_,
        FoldedProfile folded_,
        Observation & audit_,
        size_t lane,
        const Block & result_,
        const std::vector<ResultColumn> & origins_)
        : TransformOp(exec, req)
        , Lane(exec, ctx_, shared_, std::move(folded_), audit_, lane)
        , result(result_)
        , origins(origins_)
    {
        for (size_t slot = 0; slot < origins.size(); ++slot)
            if (origins[slot].kind == ResultColumn::Kind::Computed)
                computed.push_back(slot);
    }

    String getName() const override { return "TiForthBoundExpressionTransformOp"; }
    void operatePrefixImpl() override
    {
        recordOpen(log);
        begin(boundary.get());
    }
    void operateSuffixImpl() override { leave(profile_info); }
    void transformHeaderImpl(Block & b) override { b = result; }
    bool shouldSkipSource() const override { return skipsSource(); }

    OperatorStatus tryOutputImpl(Block & block) override
    {
        const BoundaryLane::Call call(boundary.get());
        return output(block);
    }
    OperatorStatus transformImpl(Block & block) override
    {
        const BoundaryLane::Call call(boundary.get());
        take(std::move(block));
        block = {};
        return output(block);
    }
    OperatorStatus executeIOImpl() override
    {
        runIO();
        // The pipeline goes on with `tryOutput`.
        return OperatorStatus::HAS_OUTPUT;
    }

private:
    OperatorStatus output(Block & block)
    {
        switch (advance())
        {
        case Turn::Page:
            block = finishOutput();
            return OperatorStatus::HAS_OUTPUT;
        case Turn::Ended: // An empty Block ends the stream.
            return OperatorStatus::HAS_OUTPUT;
        case Turn::NeedsInput:
            return OperatorStatus::NEED_INPUT;
        case Turn::Waits:
            return OperatorStatus::WAIT_FOR_NOTIFY;
        case Turn::Reads:
            return OperatorStatus::IO_IN;
        case Turn::Writes:
            return OperatorStatus::IO_OUT;
        case Turn::Cancelled:
            return OperatorStatus::CANCELLED;
        }
    }

    Took receive(const BoundFlashOutput * columns, size_t width, size_t rows, const BoundFlashHostRows * sources)
        override
    {
        auto * lane = boundary.get();
        require(width == computed.size(), "bound output width changed");
        page_rows = rows;
        written_columns.clear();
        size_t bytes = 0;
        for (size_t i = 0; i < width; ++i)
        {
            const auto & field = result.getByPosition(computed[i]);
            auto & column = *written_columns.emplace_back(field.type->createColumn());
            // One value of a constant result makes the whole native column.
            const bool constant = field.column && field.column->isColumnConst();
            appendResult(columns[i], field.type, column, constant ? 1 : rows);
            bytes += column.byteSize();
        }
        if (lane)
            lane->written(bytes, rows);
        const UInt64 since = lane ? lane->now() : 0;
        const auto & named = shared->columns->named;
        gathered.clear();
        for (size_t i = 0; i < named.size(); ++i)
            gathered.push_back(gather((*shared->host)[named[i]].types(), sources[i]));
        if (lane)
            lane->filtered(since);
        return Took::Page;
    }

    // The page as a Block: the host's own columns, which TiForth never saw or only
    // read, and the results it computed. Whoever takes the block may write to a
    // column that nobody else holds, so nothing of it stays here.
    Block finishOutput()
    {
        auto * lane = boundary.get();
        const UInt64 since = lane ? lane->now() : 0;
        ColumnsWithTypeAndName placed;
        placed.reserve(origins.size());
        for (const auto & column : result)
            placed.emplace_back(nullptr, column.type, column.name);
        const auto & named = shared->columns->named;
        for (size_t i = 0; i < named.size(); ++i)
            (*shared->host)[named[i]].place(gathered[i], placed);
        gathered.clear();
        for (size_t i = 0; i < computed.size(); ++i)
        {
            const auto & sample = result.getByPosition(computed[i]).column;
            auto & column = placed[computed[i]].column;
            column = std::move(written_columns[i]);
            // The bridge writes Arrow values. Restore TiFlash's constant column
            // from an emitted value, never the planner's value.
            if (sample && sample->isColumnConst())
                column = ColumnConst::create(std::move(column), page_rows);
        }
        for (size_t slot = 0; slot < origins.size(); ++slot)
            if (origins[slot].kind == ResultColumn::Kind::RowCount)
            {
                auto rows = placed[slot].type->createColumn();
                rows->insertManyDefaults(page_rows);
                placed[slot].column = std::move(rows);
            }
        if (lane)
            lane->placed(since);
        return Block(std::move(placed));
    }

    Block result;
    std::vector<ResultColumn> origins;
    ColumnNumbers computed; // the columns of `result` that TiForth writes
    // The page of the last call.
    size_t page_rows = 0;
    MutableColumns written_columns; // of `computed`
    std::vector<Columns> gathered; // of each source that the page names
};

// The runtime filters of a scan on the probe side of a join, which the lanes make
// from the keys of the build side.
class KeyFilters
{
public:
    explicit KeyFilters(const std::vector<KeyFilter> & filters_)
        : filters(filters_)
    {}

    // `keys` has the key of each filter in `rows` rows. Whether one of them wants
    // more: a filter gives up when it has too many values.
    bool add(const BoundFlashOutput * keys, size_t width, size_t rows, const LoggerPtr & log) const
    {
        require(width == filters.size(), "the keys of a build side changed");
        bool more = false;
        for (size_t i = 0; i < width; ++i)
        {
            const auto & [filter, key, type] = filters[i];
            if (filter->isFailed())
                continue;
            auto values = type->createColumn();
            appendResult(keys[i], type, *values, rows);
            filter->updateValues({std::move(values), type, filter->getSourceColumnName()}, log);
            more |= !filter->isFailed();
        }
        return more;
    }
    // All lanes have ended their input. The scan can start.
    void finish(const LoggerPtr & log)
    {
        if (!finished.exchange(true))
            for (const auto & one : filters)
                one.filter->finalize(log);
    }
    // A lane is left. Unless they are finished, the scan must not wait for them.
    void leave(const LoggerPtr & log)
    {
        if (!finished.exchange(true))
            for (const auto & one : filters)
                one.filter->cancel(log, "the build side of the join has not ended");
    }

private:
    const std::vector<KeyFilter> filters;
    std::atomic_bool finished = false;
};

// The build side of a join or of an aggregate.
class BuildSink final
    : public SinkOp
    , public Metered
    , public Lane
{
public:
    // `filters_` may be null.
    BuildSink(
        PipelineExecutorContext & exec,
        const String & req,
        Context & ctx_,
        const std::shared_ptr<SharedRun> & shared_,
        FoldedProfile folded_,
        Observation & audit_,
        size_t lane,
        const std::shared_ptr<KeyFilters> & filters_)
        : SinkOp(exec, req)
        , Lane(exec, ctx_, shared_, std::move(folded_), audit_, lane)
        , filters(filters_)
    {}

    String getName() const override { return shared->aggregate ? "TiForthCountBuildSinkOp" : "TiForthJoinBuildSinkOp"; }
    void operatePrefixImpl() override
    {
        recordOpen(log);
        begin(boundary.get());
    }
    void operateSuffixImpl() override
    {
        leave(profile_info);
        if (filters)
            filters->leave(log);
    }

    OperatorStatus prepareImpl() override
    {
        const BoundaryLane::Call call(boundary.get());
        return built();
    }
    OperatorStatus writeImpl(Block && block) override
    {
        const BoundaryLane::Call call(boundary.get());
        take(std::move(block));
        return built();
    }
    OperatorStatus executeIOImpl() override
    {
        runIO();
        // The pipeline goes on with `prepare`.
        return OperatorStatus::NEED_INPUT;
    }

private:
    OperatorStatus built()
    {
        switch (advance())
        {
        case Turn::Page:
            throw std::logic_error("the build of a join or an aggregate gave TiFlash a page");
        case Turn::Ended:
            if (filters)
                filters->finish(log);
            return OperatorStatus::FINISHED;
        case Turn::NeedsInput:
            return OperatorStatus::NEED_INPUT;
        case Turn::Waits:
            return OperatorStatus::WAIT_FOR_NOTIFY;
        case Turn::Reads:
            return OperatorStatus::IO_IN;
        case Turn::Writes:
            return OperatorStatus::IO_OUT;
        case Turn::Cancelled:
            return OperatorStatus::CANCELLED;
        }
    }
    Took receive(const BoundFlashOutput * keys, size_t width, size_t rows, const BoundFlashHostRows *) override
    {
        require(filters != nullptr, "a build without runtime filters gave TiFlash keys");
        return filters->add(keys, width, rows, log) ? Took::Keys : Took::LastKeys;
    }

    const std::shared_ptr<KeyFilters> filters;
};

// The join or the aggregate that takes the pages of a run, and the keys that the
// operators of a join read.
struct BuildTarget
{
    JoinRunPtr join;
    AggregateBuildPtr aggregate;
    std::vector<size_t> keys;
};

// The temporary files of an order in `lanes` lanes, if its memory has a limit. TiFlash
// counts `per_lane` lanes as one operator, as it does for a native Sort.
TiForthSpill::OrderSpillPtr orderSpill(
    PipelineExecutorContext & exec,
    const Context & ctx,
    const String & id,
    size_t lanes,
    bool per_lane)
{
    const size_t threshold = ctx.getSettingsRef().max_bytes_before_external_sort;
    const bool automatic = ctx.getDAGContext()->isInAutoSpillMode();
    if (!threshold && !automatic)
        return {};
    const auto log = Logger::get(id);
    auto spill = std::make_shared<TiForthSpill::OrderSpill>(
        TiForthSpill::openFiles(ctx, id + "_sort", log),
        lanes,
        getAverageThreshold(threshold, lanes),
        log);
    if (automatic && per_lane && lanes > 1)
    {
        const auto together = std::make_shared<FineGrainedOperatorSpillContext>("sort", log);
        spill->registerContexts([&](const auto & lane) { together->addOperatorSpillContext(lane); });
        exec.registerOperatorSpillContext(together);
    }
    else
        spill->registerContexts([&](const auto & lane) { exec.registerOperatorSpillContext(lane); });
    return spill;
}

// The lanes that `fragment` reads: one, if it starts with a window over all rows.
void gather(
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    Context & ctx,
    const String & req,
    const Fragment & fragment)
{
    if (fragment.readsOneLane())
        executeUnion(exec, group, ctx.getSettingsRef().max_buffered_bytes_in_executor, Logger::get(req));
}

// Start the run of `plan` on operators that `make` gives for each lane. Its pages
// go to `build` or, without one, to the operators. `folded` are the executors
// other than the one that the operators stand for.
template <typename Make>
auto start(
    PipelineExecutorContext & exec,
    Context & ctx,
    const String & req,
    const String & executor_id,
    const FragmentRun & plan,
    const std::optional<BuildTarget> & build,
    const Names & folded,
    size_t concurrency,
    Observation & audit,
    Make && make)
{
    const auto & columns = *plan.columns;
    const auto shared = std::make_shared<SharedRun>();
    shared->columns = plan.columns;
    shared->host = plan.host;
    shared->split_oversized_input = plan.split_oversized_input;
    shared->local_source = !plan.fragment.source()->subtreeContainsExchangeReceiver();
    for (const auto & join : plan.joins)
        if (join)
            shared->joins.push_back(join);
    shared->probed = shared->joins.size();
    shared->running = concurrency;
    if (build && build->join)
        shared->joins.push_back(build->join);
    if (build)
        shared->aggregate = build->aggregate;

    const auto receipt
        = shared->aggregate ? shared->aggregate->receipt() : fragmentBoundaryReceipt(ctx, executor_id, req);
    std::vector<decltype(make(shared, FoldedProfile(0), size_t(0)))> operators;
    operators.reserve(concurrency);
    for (size_t lane = 0; lane < concurrency; ++lane)
    {
        auto & op = *operators.emplace_back(
            make(shared, FoldedProfile(folded.size(), plan.fragment.executorsOfPipes()), lane));
        op.boundary = boundaryLane(ctx, executor_id, op.getName(), lane, Logger::get(req));
        if (op.boundary)
            op.boundary->attachFragment(receipt);
    }

    auto pipes = fragmentPipes(plan.fragment, columns);
    for (size_t pipe = 0; pipe < pipes.size(); ++pipe)
        pipes[pipe].join = plan.joins[pipe] ? plan.joins[pipe]->run.get() : nullptr;
    const auto sources = handles(*plan.host, columns.sources);
    const auto kept = keptColumns(*plan.host, columns);
    std::vector<BoundFlashLane> lanes;
    lanes.reserve(concurrency);
    std::vector<BoundFlashOrderSpill> files;
    files.reserve(pipes.size());
    try
    {
        for (const auto & op : operators)
            lanes.push_back(op->exported());
        for (size_t pipe = 0; pipe < pipes.size(); ++pipe)
        {
            const auto & stated = plan.fragment.pipes[pipe];
            if (!stated.order)
                continue;
            const auto id = fmt::format("{}_{}", req, stated.id);
            const auto spill = orderSpill(exec, ctx, id, concurrency, stated.order->per_lane);
            if (!spill)
                continue;
            shared->orders.push_back(spill);
            files.push_back(
                {TiForthSpill::bridge(spill->files),
                 spill.get(),
                 TiForthSpill::OrderSpill::requested,
                 TiForthSpill::OrderSpill::ended});
            pipes[pipe].order_spill = &files.back();
        }
    }
    catch (...)
    {
        for (auto & lane : lanes)
            lane.memory.drop(lane.memory.account);
        for (auto & file : files)
            file.files.release(file.files.files);
        throw;
    }
    const auto & exports = build ? build->keys : columns.exports;
    Failure failure;
    shared->run.reset(tiflash_start_expression_fragment(
        pipes.data(),
        pipes.size(),
        {columns.input_names.size(),
         exports.data(),
         exports.size(),
         sources.data(),
         sources.size(),
         build && build->join ? build->join->run.get() : nullptr,
         shared->aggregate ? shared->aggregate->handle() : nullptr,
         build ? columns.exports.data() : nullptr,
         build ? columns.exports.size() : 0,
         kept.data(),
         viewColumn},
        shared->barriers.exports(),
        &shared->stages,
        lanes.data(),
        lanes.size(),
        failure.receiver()));
    if (!shared->run)
    {
        if (shared->aggregate)
            shared->aggregate->rethrowFailure(failure.origin == "tiforth_memory");
        audit.recordFailure(failure);
        failure.check(false);
    }
    shared->barriers.expect(exec, shared->stages);
    probeExpressionCompilation();
    std::vector<const FoldedProfile *> profiles;
    profiles.reserve(concurrency);
    for (const auto & op : operators)
        profiles.push_back(&op->foldedProfile());
    FoldedProfile::publish(*ctx.getDAGContext(), folded, profiles);
    audit.recordStage(executor_id, {.opens = concurrency});
    return operators;
}

Names ids(const FoldedRoutes & executors)
{
    Names all;
    for (const auto & [id, type] : executors)
        all.push_back(id);
    return all;
}

// Start the run of `plan` that ends in `build`, on the lanes of `group`.
void startBuild(
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    Context & ctx,
    const String & req,
    const String & executor_id,
    const FragmentRun & plan,
    const BuildTarget & build,
    const std::shared_ptr<KeyFilters> & filters,
    Observation & audit)
{
    auto sinks = start(
        exec,
        ctx,
        req,
        executor_id,
        plan,
        build,
        ids(plan.fragment.executors()),
        group.concurrency(),
        audit,
        [&](const auto & shared, FoldedProfile profile, size_t lane) {
            return std::make_unique<BuildSink>(exec, req, ctx, shared, std::move(profile), audit, lane, filters);
        });
    size_t lane = 0;
    group.transform([&](auto & builder) {
        auto & sink = sinks[lane++];
        linkLane(builder, *sink);
        builder.setSinkOp(std::move(sink));
    });
}
} // namespace

void JoinRun::report() const
{
    BoundFlashJoinStats stats;
    tiflash_join_stats(run.get(), &stats);
    profile->peak_build_bytes_usage = stats.peak_build_bytes;
    profile->is_spill_enabled = files != nullptr;
    profile->is_spilled = stats.spilled;
    if (has_key)
        profile->setHashTableStats(
            {.size = stats.table_rows,
             .size_kind = HashTableSizeKind::BuildRowCount,
             .memory_bytes = stats.table_bytes});
    profile->addJoinedRows(stats.joined_rows);
}

std::variant<JoinRunPtr, ProgramDecline> makeJoin(
    const Join & join,
    const JoinColumns & columns,
    const HostSources & host,
    size_t page_rows,
    const std::optional<JoinSpill> & spill,
    JoinProfileInfoPtr profile,
    Observation & audit)
{
    std::array<std::vector<const BoundFlashColumns *>, 2> sources;
    std::array<BoundFlashJoinPage, 2> pages;
    for (size_t side = 0; side < 2; ++side)
    {
        const auto & page = columns.pages[side];
        sources[side] = handles(host, page.sources);
        pages[side]
            = {page.types.data(),
               page.results.data(),
               page.types.size(),
               sources[side].data(),
               sources[side].size()};
    }
    const BoundFlashJoin stated{
        .mode = join.mode,
        .build_left = join.build_left,
        .keys = columns.keys.data(),
        .key_count = columns.keys.size(),
        .left_filter = columns.filters[0],
        .right_filter = columns.filters[1],
        .conditions = join.conditions.get(),
        .condition_places = columns.condition_places.data(),
        .condition_place_count = columns.condition_places.size(),
        .in_equalities = join.in_equalities,
        .output = columns.output.data(),
        .output_count = columns.output.size(),
    };
    std::optional<BoundFlashJoinSpill> files;
    if (spill)
        files = {
            .files = TiForthSpill::bridge(spill->files),
            .target_build_bytes = spill->target_build_bytes,
            .build = spill->context.get(),
            .allowed_build_bytes = [](void * build, size_t held) noexcept {
                return static_cast<TiForthSpill::JoinSpillContext *>(build)->allowed(held);
            },
            .max_page_rows = spill->max_page_rows,
            // Each round divides a partition by 32. What is too large after so many
            // has too many rows of one key, and then no round makes it smaller.
            .max_restore_rounds = 4,
        };
    Failure failure;
    auto * made = tiflash_make_join(
        &stated,
        &pages[0],
        &pages[1],
        page_rows,
        files ? &*files : nullptr,
        failure.receiver());
    if (made)
        return std::make_shared<const JoinRun>(JoinRun{
            .run = {made, tiflash_drop_join},
            .files = spill ? spill->files : nullptr,
            .context = spill ? spill->context : nullptr,
            .profile = std::move(profile),
            .has_key = !join.keys.empty(),
        });
    if (failure.origin != "tiforth_catalog_decline")
    {
        audit.recordFailure(failure);
        failure.check(false);
    }
    return ProgramDecline{failure.origin, failure.message, "F27"};
}

void install(
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    Context & ctx,
    const String & req,
    const String & executor_id,
    const FragmentRun & run,
    const Block & result,
    const std::vector<ResultColumn> & origins,
    Observation & audit)
{
    require(origins.size() == result.columns(), "a fragment result column has no source");
    if (!group.concurrency())
        return;
    gather(exec, group, ctx, req, run.fragment);
    auto folded = ids(run.fragment.executors());
    folded.pop_back(); // the last one owns the transforms
    auto transforms = start(
        exec,
        ctx,
        req,
        executor_id,
        run,
        /*build=*/{},
        folded,
        group.concurrency(),
        audit,
        [&](const auto & shared, FoldedProfile profile, size_t lane) {
            return std::make_unique<
                Transform>(exec, req, ctx, shared, std::move(profile), audit, lane, result, origins);
        });
    size_t lane = 0;
    group.transform([&](auto & builder) {
        auto & transform = transforms[lane++];
        linkLane(builder, *transform);
        builder.appendTransformOp(std::move(transform));
    });
}

void installBuild(
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    Context & ctx,
    const String & req,
    const String & executor_id,
    const FragmentRun & run,
    const Join & join,
    const JoinColumns & placed,
    const JoinRunPtr & target,
    Observation & audit)
{
    if (!group.concurrency())
        return;
    gather(exec, group, ctx, req, run.fragment);
    BuildTarget build{.join = target, .aggregate = {}, .keys = {}};
    for (const auto & filter : join.key_filters)
    {
        const auto & key = placed.keys[filter.key];
        build.keys.push_back(run.columns->exports[join.build_left ? key.left : key.right]);
    }
    const auto filters = std::make_shared<KeyFilters>(join.key_filters);
    startBuild(exec, group, ctx, req, executor_id, run, build, filters, audit);
}

void installAggregate(
    PipelineExecutorContext & exec,
    PipelineExecGroupBuilder & group,
    Context & ctx,
    const String & req,
    const String & executor_id,
    const FragmentRun & run,
    const std::function<AggregateBuildPtr(size_t lanes)> & open,
    Observation & audit)
{
    gather(exec, group, ctx, req, run.fragment);
    const BuildTarget build{.join = {}, .aggregate = open(group.concurrency()), .keys = {}};
    startBuild(exec, group, ctx, req, executor_id, run, build, /*filters=*/{}, audit);
}
} // namespace DB::TiForthBound
