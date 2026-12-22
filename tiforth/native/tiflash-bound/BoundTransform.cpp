#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Common/Exception.h>
#include <DataTypes/DataTypeNullable.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Executor/PipelineExecutorContext.h>
#include <Flash/Pipeline/Exec/PipelineExecBuilder.h>
#include <Interpreters/Context.h>
#include <Operators/Operator.h>

#include <limits>

#include "BoundDiagnostic.h"
#include "BoundPlan.h"
#include "NativeBlock.h"

namespace DB::TiForthBound
{
namespace
{
bool bit(const uint8_t * p, size_t n)
{ return p[n / 8] & (1 << (n % 8)); }
using RunPtr = std::shared_ptr<BoundFlashRun>;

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
        const Names & names,
        const Block & result_,
        bool carries_row_count_,
        bool split_oversized_input_,
        std::shared_ptr<ParentLimit> demand_,
        Observation & audit_,
        const String & executor_id,
        size_t lane,
        const std::shared_ptr<FragmentBoundaryReceipt> & receipt)
        : TransformOp(exec, req)
        , ctx(ctx_)
        , input_names(names)
        , result(result_)
        , carries_row_count(carries_row_count_)
        , split_oversized_input(split_oversized_input_)
        , demand(std::move(demand_))
        , audit(audit_)
        , task_id(lane)
        , account(
              std::make_shared<TiForthBlocks::Account>(
                  TiForthBlocks::Account{exec.getMemoryTracker(), audit.memory, {}}))
    {
        boundary = boundaryLane(ctx, executor_id, getName(), lane, log);
        if (boundary)
            boundary->attachFragment(receipt);
        for (size_t slot = 0; slot < result.columns(); ++slot)
            if (const auto & column = result.getByPosition(slot).column; column && column->isColumnConst())
                constant_outputs.push_back(slot);
    }
    BoundFlashLane exportLane()
    {
        return {
            TiForthBlocks::exportMemory(account),
            {this, write, [](void * p) { ++static_cast<Transform *>(p)->audit.pipe_calls; }, condition}};
    }
    void attach(RunPtr shared_run)
    {
        run = std::move(shared_run);
        ++audit.started;
    }
    String getName() const override { return "TiForthBoundExpressionTransformOp"; }
    void operatePrefixImpl() override { recordOpen(log); }
    void transformHeaderImpl(Block & b) override { b = result; }
    OperatorStatus tryOutputImpl(Block & block) override
    {
        const BoundaryLane::Call call(boundary.get());
        if (pending)
            return nextSurvivor(block);
        if (demand)
        {
            std::lock_guard lock(demand->mutex);
            if (!demand->remaining)
            {
                block = {};
                return OperatorStatus::HAS_OUTPUT;
            }
        }
        return OperatorStatus::NEED_INPUT;
    }
    OperatorStatus transformImpl(Block & block) override
    {
        const BoundaryLane::Call call(boundary.get());
        if (block && block.rows() && split_oversized_input && exceedsArrowOffsets(block))
        {
            pending = std::move(block);
            next_row = 0;
            return nextSurvivor(block);
        }
        std::unique_lock<std::mutex> guard;
        if (demand)
        {
            guard = std::unique_lock(demand->mutex);
            if (demand->remaining == 0)
            {
                block = {};
                return OperatorStatus::HAS_OUTPUT;
            }
        }
        if (!block)
        {
            if (!checkPush(tiflash_push_plan(run.get(), task_id, nullptr, failure.receiver())))
                return OperatorStatus::CANCELLED;
            ++audit.eof;
            return OperatorStatus::HAS_OUTPUT;
        }
        resetOutput();
        if (demand)
        {
            for (size_t i = 0; i < block.rows() && demand->remaining; ++i)
            {
                const auto before = emitted;
                if (!pushRow(block, i))
                    return OperatorStatus::CANCELLED;
                demand->remaining -= emitted - before;
            }
        }
        else if (!push(std::move(block)))
            return OperatorStatus::CANCELLED;
        block = finishOutput();
        return OperatorStatus::HAS_OUTPUT;
    }

private:
    void resetOutput()
    {
        output = result.cloneEmptyColumns();
        for (const auto slot : constant_outputs)
            output[slot] = result.getByPosition(slot).type->createColumn();
        emitted = 0;
    }

    Block finishOutput()
    {
        const UInt64 since = boundary ? boundary->now() : 0;
        if (carries_row_count)
            output.front()->insertManyDefaults(emitted);
        // The bridge writes Arrow values. Restore TiFlash's constant column
        // representation using an emitted value, never the planner's value.
        for (const auto slot : constant_outputs)
        {
            if (emitted)
                output[slot] = ColumnConst::create(output[slot]->cut(0, 1), emitted);
            else
                output[slot] = result.getByPosition(slot).column->cloneEmpty();
        }
        auto placed = result.cloneWithColumns(std::move(output));
        if (boundary)
            boundary->placed(since);
        return placed;
    }

    bool exceedsArrowOffsets(const Block & block) const
    {
        constexpr size_t bound = std::numeric_limits<Int32>::max();
        for (const auto & name : input_names)
        {
            const auto & field = block.getByName(name);
            const auto kind = removeNullable(field.type)->getTypeId();
            if (kind != TypeIndex::String && kind != TypeIndex::Array)
                continue;
            const auto native_bytes = field.column->byteSize();
            if (native_bytes > bound || (field.column->isColumnConst() && native_bytes > bound / block.rows()))
                return true;
        }
        return false;
    }

    // Feed an input row by row when its column bytes would overflow Arrow's
    // 32-bit offsets, or under a parent's row demand. PipelineExec drains the
    // downstream transforms and the sink before asking for another block.
    OperatorStatus nextSurvivor(Block & block)
    {
        std::unique_lock<std::mutex> guard;
        if (demand)
        {
            guard = std::unique_lock(demand->mutex);
            if (!demand->remaining)
            {
                pending = {};
                block = {};
                return OperatorStatus::HAS_OUTPUT;
            }
        }
        resetOutput();
        while (next_row < pending.rows())
        {
            if (!pushRow(pending, next_row++))
                return OperatorStatus::CANCELLED;
            if (emitted)
            {
                if (demand)
                    --demand->remaining;
                if (next_row == pending.rows())
                    pending = {};
                block = finishOutput();
                return OperatorStatus::HAS_OUTPUT;
            }
        }
        pending = {};
        return OperatorStatus::NEED_INPUT;
    }

    bool pushRow(const Block & input, size_t index)
    {
        Columns row;
        for (const auto & column : input)
            row.push_back(column.column->cut(index, 1));
        const auto before = emitted;
        if (!push(input.cloneWithColumns(std::move(row))))
            return false;
        TiForthBlocks::require(emitted - before <= 1, "a single input row expanded");
        return true;
    }
    bool push(Block block)
    {
        auto * lane = boundary.get();
        const UInt64 arrived = lane ? lane->arrival() : 0;
        if (audit.on_input)
            audit.on_input(log->identifier(), block, input_names);
        auto owner = std::make_unique<NativePage>();
        owner->block = std::move(block);
        const auto page = owner->describe(input_names, {}, nullptr, lane);
        owner.release();
        audit.source_rows += page.rows;
        if (lane)
            lane->beforeImport();
        const int rc = tiflash_push_plan(run.get(), task_id, &page, failure.receiver());
        if (lane)
            lane->imported(arrived);
        return checkPush(rc);
    }
    bool checkPush(int rc)
    {
        if (account->failure)
            std::rethrow_exception(account->failure);
        if (callback_error)
            std::rethrow_exception(callback_error);
        if (rc == bound_flash_cancelled)
            return false;
        if (rc)
        {
            audit.recordFailure(failure);
            failure.check(false);
        }
        return true;
    }

    static int write(void * raw, const BoundFlashOutput * cols, size_t width, size_t rows) noexcept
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
            const size_t expected_width = self.carries_row_count ? 0 : self.output.size();
            TiForthBlocks::require(width == expected_width, "bound output width changed");
            for (size_t j = 0; j < width; ++j)
            {
                const auto & c = cols[j];
                auto & dest = *self.output[j];
                // Integer results arrive at their declared width and are copied
                // into the native ColumnVector in bulk.
                if (appendIntegers(c, dest, rows))
                    continue;
                const bool native_unsigned = removeNullable(self.result.getByPosition(j).type)->isUnsignedInteger();
                for (size_t i = 0; i < rows; ++i)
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
                    if (auto value = decimalField(c, self.result.getByPosition(j).type, i))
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
            self.emitted += rows;
            self.audit.result_rows += rows;
            if (self.boundary)
                self.boundary->written(native_bytes() - before, rows);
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
    Names input_names;
    Block result;
    bool carries_row_count;
    bool split_oversized_input;
    Block pending;
    size_t next_row = 0;
    std::shared_ptr<ParentLimit> demand;
    Observation & audit;
    size_t task_id;
    std::shared_ptr<TiForthBlocks::Account> account;
    RunPtr run;
    ColumnNumbers constant_outputs;
    MutableColumns output;
    size_t emitted = 0;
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
    std::span<const BoundFlashFragmentPipe> pipes,
    const Names & inputs,
    const Block & result,
    bool carries_row_count,
    bool split_oversized_input,
    const std::shared_ptr<ParentLimit> & demand,
    Observation & audit)
{
    const auto concurrency = group.concurrency();
    if (!concurrency)
        return;

    const auto receipt = fragmentBoundaryReceipt(ctx, executor_id, req);
    std::vector<std::unique_ptr<Transform>> transforms;
    transforms.reserve(concurrency);
    for (size_t lane = 0; lane < concurrency; ++lane)
        transforms.push_back(
            std::make_unique<Transform>(
                exec,
                req,
                ctx,
                inputs,
                result,
                carries_row_count,
                split_oversized_input,
                demand,
                audit,
                executor_id,
                lane,
                receipt));

    std::vector<BoundFlashLane> lanes;
    lanes.reserve(concurrency);
    try
    {
        for (const auto & transform : transforms)
            lanes.push_back(transform->exportLane());
    }
    catch (...)
    {
        for (auto & lane : lanes)
            lane.memory.drop(lane.memory.account);
        throw;
    }

    Failure failure;
    RunPtr run(
        tiflash_start_expression_fragment(pipes.data(), pipes.size(), lanes.data(), lanes.size(), failure.receiver()),
        tiflash_drop_plan_run);
    if (!run)
    {
        audit.recordFailure(failure);
        failure.check(false);
    }
    probeExpressionCompilation();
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
