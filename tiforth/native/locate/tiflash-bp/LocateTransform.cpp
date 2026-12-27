#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Executor/PipelineExecutorContext.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <TiDB/Schema/TiDB.h>

#include <algorithm>
#include <array>
#include <boost/container/small_vector.hpp>
#include <optional>

#include "../../projection/tiflash-pipeline/State.h"
#include "../../projection/tiflash/FixtureBlocks.h"
#include "LocateBridge.h"
#include "LocateControl.h"

namespace DB::TiForthProjectionPipeline
{
namespace
{
using namespace TiForthBlocks;
std::atomic<LocateQueryControl *> query_control{nullptr};

struct LiteralOwner
{
    ColumnPtr column;
    std::atomic_size_t * releases;
    ~LiteralOwner()
    {
        if (releases)
            ++*releases;
    }
};

struct BoundLocate
{
    size_t slot = 0;
    int collation = 0;
    ColumnPtr needle;
    Block result;
};

bool binaryField(const tipb::FieldType & type)
{
    return type.tp() == TiDB::TypeVarString && type.flag() == TiDB::ColumnFlagBinary
        && (type.collate() == 63 || type.collate() == -63) && type.charset() == "binary" && !type.array();
}

struct BoundDualLocate
{
    std::array<size_t, 3> slots;
    int collation;
    Block result;
};

std::optional<BoundDualLocate> bindDualActions(const Run & run, const Block & input, const ExpressionActions & actions)
{
    const auto & request = *run.context.getDAGContext()->dag_request;
    if (request.executors_size() != 2 || request.executors(0).tp() != tipb::TypeTableScan
        || request.executors(1).tp() != tipb::TypeProjection || request.output_offsets_size() != 2
        || request.output_offsets(0) != 0 || request.output_offsets(1) != 1)
        return {};
    const auto & scan = request.executors(0).tbl_scan();
    const auto & projection = request.executors(1).projection();
    if (projection.exprs_size() != 2)
        return {};

    const std::array signatures{tipb::Locate2Args, tipb::Locate3Args};
    const std::array<std::string_view, 2> names{"position", "positionFrom"};
    const std::array types{TypeIndex::String, TypeIndex::String, TypeIndex::Int32};
    BoundDualLocate bound{};
    bound.collation = projection.exprs(1).children_size() == 3 ? projection.exprs(1).children(0).field_type().collate() : 0;
    if (bound.collation != 63 && bound.collation != -63)
        return {};
    using Slot = std::pair<std::string_view, size_t>;
    using Slots = boost::container::small_vector<Slot, 8>;
    Slots slots;
    for (size_t col = 0; col < bound.slots.size(); ++col)
    {
        const auto & field = projection.exprs(1).children(static_cast<int>(col));
        if (field.tp() != tipb::ColumnRef || field.children_size() != 0 || field.val().size() != sizeof(Int64))
            return {};
        const auto offset = decodeDAGInt64(field.val());
        if (offset < 0 || offset >= scan.columns_size())
            return {};
        const auto & stored = scan.columns(static_cast<int>(offset));
        const auto & declared = field.field_type();
        if (stored.column_id() <= 0 || static_cast<size_t>(stored.column_id()) > run.table.header.columns()
            || stored.tp() != declared.tp() || static_cast<UInt32>(stored.flag()) != declared.flag()
            || stored.columnlen() != declared.flen() || stored.collation() != bound.collation
            || declared.collate() != bound.collation
            || (col == 2 ? declared.tp() != TiDB::TypeInt24 || declared.flag() != 0 || declared.flen() != 9
                         : !binaryField(declared)))
            return {};
        const size_t stored_index = stored.column_id() - 1;
        const auto & physical = run.table.types.at(stored_index);
        if (physical.tp() != declared.tp() || physical.flag() != declared.flag() || physical.flen() != declared.flen()
            || physical.collate() != declared.collate())
            return {};
        const auto & name = run.table.header.getByPosition(stored_index).name;
        if (!input.has(name) || !input.getByName(name).type->isNullable()
            || removeNullable(input.getByName(name).type)->getTypeId() != types[col])
            return {};
        bound.slots[col] = input.getPositionByName(name);
        slots.push_back({name, col});
    }
    if (bound.slots[0] == bound.slots[1])
        return {};
    for (size_t i = 0; i < signatures.size(); ++i)
    {
        const auto & call = projection.exprs(static_cast<int>(i));
        const auto & field = call.field_type();
        if (call.tp() != tipb::ScalarFunc || call.sig() != signatures[i] || !call.val().empty()
            || call.children_size() != static_cast<int>(2 + i) || field.array()
            || field.tp() != TiDB::TypeLongLong || field.flag() != TiDB::ColumnFlagBinary
            || field.flen() != 20 || field.decimal() != 0 || field.charset() != "binary" || field.collate() != bound.collation)
            return {};
        for (int j = 0; j < call.children_size(); ++j)
            if (call.children(j).SerializeAsString() != projection.exprs(1).children(j).SerializeAsString())
                return {};
    }

    auto lookup = [&](std::string_view name) {
        return std::find_if(slots.begin(), slots.end(), [&](const Slot & value) { return name == value.first; });
    };
    std::array<bool, 2> evaluated{};
    for (const auto & step : actions.getActions())
    {
        if (step.type == ExpressionAction::PROJECT)
        {
            Slots projected;
            for (const auto & [from, alias] : step.projections)
                if (const auto slot = lookup(from); slot != slots.end())
                    projected.push_back({alias.empty() ? from : alias, slot->second});
            slots = std::move(projected);
        }
        else if (step.type == ExpressionAction::REMOVE_COLUMN)
        {
            if (const auto slot = lookup(step.source_name); slot != slots.end())
                slots.erase(slot);
        }
        else if (step.type == ExpressionAction::APPLY_FUNCTION && step.function)
        {
            const auto native_name = step.function->getName();
            const size_t call = native_name == names[0] ? 0 : native_name == names[1] ? 1 : names.size();
            if (call == names.size() || evaluated[call] || step.argument_names.size() != 2 + call)
                return {};
            const auto & argument_types = step.function->getArgumentTypes();
            const auto & result_type = step.function->getReturnType();
            if (argument_types.size() != 2 + call || !result_type->isNullable()
                || removeNullable(result_type)->getTypeId() != TypeIndex::Int64)
                return {};
            for (size_t i = 0; i < argument_types.size(); ++i)
            {
                const auto slot = lookup(step.argument_names[i]);
                if (slot == slots.end() || slot->second != i || !argument_types[i]->isNullable()
                    || removeNullable(argument_types[i])->getTypeId() != types[i])
                    return {};
            }
            slots.push_back({step.result_name, types.size() + call});
            evaluated[call] = true;
        }
        else
            return {};
    }

    const auto & root = run.root_actions->getActions();
    if (!evaluated[0] || !evaluated[1] || root.size() != 1 || root.front().type != ExpressionAction::PROJECT
        || root.front().projections.size() != names.size())
        return {};
    bound.result = run.root_actions->getSampleBlock();
    if (bound.result.columns() != names.size())
        return {};
    for (size_t i = 0; i < names.size(); ++i)
    {
        const auto & [from, alias] = root.front().projections[i];
        const auto slot = lookup(from);
        auto & field = bound.result.getByPosition(i);
        if (slot == slots.end() || slot->second != types.size() + i || field.name != (alias.empty() ? from : alias)
            || !field.type->isNullable() || removeNullable(field.type)->getTypeId() != TypeIndex::Int64)
            return {};
        if (!field.column)
            field.column = field.type->createColumn();
    }
    return bound;
}

String bindActions(Run & run, const Block & input, const ExpressionActions & actions, BoundLocate & bound)
{
    const auto & request = *run.context.getDAGContext()->dag_request;
    if (request.executors_size() != 2 || request.executors(0).tp() != tipb::TypeTableScan
        || request.executors(1).tp() != tipb::TypeProjection || request.output_offsets_size() != 1
        || request.output_offsets(0) != 0 || request.executors(1).projection().exprs_size() != 1)
        return "unsupported LOCATE plan";
    const auto & scan = request.executors(0).tbl_scan();
    const auto & call = request.executors(1).projection().exprs(0);
    const auto & result_type = call.field_type();
    if (call.tp() != tipb::ScalarFunc || call.sig() != tipb::Locate2Args || call.children_size() != 2
        || !call.val().empty() || result_type.tp() != TiDB::TypeLongLong || result_type.flag() != TiDB::ColumnFlagBinary
        || result_type.flen() != 20 || result_type.decimal() != 0 || result_type.charset() != "binary"
        || result_type.array())
        return "unsupported LOCATE signature";
    const auto & literal = call.children(0);
    const auto & hay = call.children(1);
    if (literal.tp() != tipb::Bytes || literal.children_size() || hay.tp() != tipb::ColumnRef || hay.children_size()
        || hay.val().size() != sizeof(Int64))
        return "unsupported LOCATE operands";
    const auto offset = decodeDAGInt64(hay.val());
    if (offset < 0 || offset >= scan.columns_size() || !binaryField(literal.field_type())
        || !binaryField(hay.field_type()))
        return "unsupported LOCATE binary fields";
    const auto & stored = scan.columns(static_cast<int>(offset));
    bound.collation = hay.field_type().collate();
    if (literal.field_type().collate() != bound.collation || result_type.collate() != bound.collation
        || stored.tp() != hay.field_type().tp() || static_cast<UInt32>(stored.flag()) != hay.field_type().flag()
        || stored.collation() != bound.collation || stored.columnlen() != hay.field_type().flen()
        || stored.column_id() <= 0 || static_cast<size_t>(stored.column_id()) > run.table.header.columns())
        return "unsupported LOCATE binary fields";
    const auto & physical_type = run.table.types.at(static_cast<size_t>(stored.column_id() - 1));
    if (physical_type.tp() != stored.tp() || physical_type.flag() != static_cast<UInt32>(stored.flag())
        || physical_type.flen() != stored.columnlen() || physical_type.collate() != stored.collation())
        return "unsupported stored LOCATE descriptor";
    const auto & name = run.table.header.getByPosition(stored.column_id() - 1).name;
    if (!input.has(name) || !input.getByName(name).type->isNullable()
        || removeNullable(input.getByName(name).type)->getTypeId() != TypeIndex::String)
        return "unsupported native LOCATE haystack";
    bound.slot = input.getPositionByName(name);

    // The three native values normally fit inline, including their aliases. The action
    // names can contain an entire literal, so borrow them from the finalized actions.
    enum class Role
    {
        Haystack,
        Needle,
        Position
    };
    struct Slot
    {
        std::string_view name;
        Role role;
    };
    using Slots = boost::container::small_vector<Slot, 4>;
    Slots slots{{name, Role::Haystack}};
    auto lookup = [&](const String & key) {
        return std::find_if(slots.begin(), slots.end(), [&](const Slot & slot) { return key == slot.name; });
    };
    auto has_role = [&](const String & key, Role role) {
        const auto slot = lookup(key);
        return slot != slots.end() && slot->role == role;
    };
    bool evaluated = false;
    for (const auto & step : actions.getActions())
    {
        if (step.type == ExpressionAction::PROJECT)
        {
            Slots projected;
            for (const auto & [from, alias] : step.projections)
                if (const auto slot = lookup(from); slot != slots.end())
                    projected.push_back({alias.empty() ? from : alias, slot->role});
            slots = std::move(projected);
        }
        else if (step.type == ExpressionAction::REMOVE_COLUMN)
        {
            if (const auto slot = lookup(step.source_name); slot != slots.end())
                slots.erase(slot);
        }
        else if (
            step.type == ExpressionAction::ADD_COLUMN && step.added_column && step.added_column->isColumnConst()
            && step.result_type && removeNullable(step.result_type)->getTypeId() == TypeIndex::String)
        {
            const auto & constant = static_cast<const ColumnConst &>(*step.added_column);
            const auto * native = typeid_cast<const ColumnString *>(&constant.getDataColumn());
            if (!native || bound.needle)
                return "unsupported native LOCATE literal";
            const auto raw = native->getDataAt(0);
            if (std::string_view(raw.data, raw.size) != literal.val())
                return "unsupported native LOCATE literal";
            bound.needle = step.added_column;
            slots.push_back({step.result_name, Role::Needle});
        }
        else if (
            step.type == ExpressionAction::APPLY_FUNCTION && !evaluated && step.function
            && step.function->getName() == "position" && step.argument_names.size() == 2)
        {
            const auto & types = step.function->getArgumentTypes();
            const auto & res = step.function->getReturnType();
            if (!has_role(step.argument_names[0], Role::Needle) || !has_role(step.argument_names[1], Role::Haystack)
                || types.size() != 2 || !res->isNullable() || removeNullable(res)->getTypeId() != TypeIndex::Int64
                || removeNullable(types[0])->getTypeId() != TypeIndex::String
                || removeNullable(types[1])->getTypeId() != TypeIndex::String || !types[1]->isNullable())
                return "unsupported native LOCATE binding";
            slots.push_back({step.result_name, Role::Position});
            evaluated = true;
        }
        else
            return "unsupported native LOCATE action";
    }
    const auto & root = run.root_actions->getActions();
    if (!evaluated || root.size() != 1 || root.front().type != ExpressionAction::PROJECT
        || root.front().projections.size() != 1)
        return "unsupported final LOCATE projection";
    const auto & [from, alias] = root.front().projections.front();
    if (!has_role(from, Role::Position))
        return "unbound native LOCATE output";
    bound.result = run.root_actions->getSampleBlock();
    if (bound.result.columns() != 1)
        return "unsupported native LOCATE width";
    auto & field = bound.result.getByPosition(0);
    if (field.name != (alias.empty() ? from : alias) || !field.type->isNullable()
        || removeNullable(field.type)->getTypeId() != TypeIndex::Int64)
        return "unsupported native LOCATE output";
    if (!field.column)
        field.column = field.type->createColumn();
    return {};
}

// Every query uses the originating MemoryTracker and TiFlash allocator. The
// ordinary service contains no probe counters. Only untimed queries record grants.
struct LocateAccount
{
    MemoryTrackerPtr tracker;
    LocateQueryControl * probe;
    std::shared_ptr<BlockAudit> audit;
    std::exception_ptr failure;
    DualWorkerProof * worker = nullptr;
};
using AccountOwner = std::shared_ptr<LocateAccount>;

int grant(LocateAccount & account, size_t bytes, size_t alignment, size_t charge, void ** out) noexcept
{
    try
    {
        require(charge <= std::numeric_limits<Int64>::max(), "invalid native allocation charge");
        TemporarilyDisableMemoryTracker disable_tls;
        account.tracker->alloc(static_cast<Int64>(charge));
        try
        {
            *out = bytes ? Allocator<false>().alloc(bytes, alignment) : reinterpret_cast<void *>(alignment);
        }
        catch (...)
        {
            account.tracker->free(static_cast<Int64>(charge));
            throw;
        }
        return 0;
    }
    catch (const TiFlashException & e)
    {
        account.failure = std::current_exception();
        return e.getError().is(Errors::Coprocessor::MemoryLimitExceeded) ? 1 : 2;
    }
    catch (...)
    {
        account.failure = std::current_exception();
        return 2;
    }
}

int requestGrant(LocateAccount & account, size_t size, size_t align, size_t charge, void ** out) noexcept
{
    auto * denial = account.probe ? account.probe->denial : nullptr;
    if (!denial || !charge || ++denial->attempts < 2)
        return grant(account, size, align, charge, out);
    const auto previous_limit = account.tracker->getLimit();
    const Int64 seed = std::max<Int64>(0, -account.tracker->get()) + 128;
    try
    {
        account.tracker->alloc(seed);
        SCOPE_EXIT({
            account.tracker->setLimit(previous_limit);
            account.tracker->free(seed);
        });
        account.tracker->setLimit(account.tracker->get() + static_cast<Int64>(charge) - 1);
        int rc = grant(account, size, align, charge, out);
        denial->original = account.failure;
        return rc;
    }
    catch (...)
    {
        account.failure = std::current_exception();
        return 2;
    }
}

template <bool observe>
FlashMemory memoryService(const AccountOwner & account)
{
    return {
        new AccountOwner(account),
        [](void * raw, size_t size, size_t align, size_t charge, void ** out) noexcept {
            auto & account = **static_cast<AccountOwner *>(raw);
            if constexpr (observe)
            {
                auto & charges = account.worker ? account.worker->grant_charges : account.probe->grant_charges;
                // Reserve metadata before admitting bytes so a failed observation cannot leak a grant.
                try
                {
                    charges.push_back(charge);
                }
                catch (...)
                {
                    account.failure = std::current_exception();
                    return 2;
                }
                const int rc = requestGrant(account, size, align, charge, out);
                if (rc)
                    charges.pop_back();
                else
                    ++account.audit->grants;
                return rc;
            }
            return requestGrant(account, size, align, charge, out);
        },
        [](void * raw, void * ptr, size_t bytes, size_t charge) noexcept {
            auto & account = **static_cast<AccountOwner *>(raw);
            TemporarilyDisableMemoryTracker disable_tls;
            if (bytes)
                Allocator<false>().free(ptr, bytes);
            account.tracker->free(static_cast<Int64>(charge));
            if constexpr (observe)
            {
                ++account.audit->releases;
                if (account.worker)
                    account.worker->refunded_bytes += charge;
            }
        },
        [](void * raw) {
            std::unique_ptr<AccountOwner> owner(static_cast<AccountOwner *>(raw));
            if constexpr (observe)
                ++(*owner)->audit->bridge_releases;
        }};
}

class LocateTransform final : public TransformOp
{
public:
    LocateTransform(PipelineExecutorContext & context, const String & req, Run & run_, BoundLocate plan)
        : TransformOp(context, req)
        , run(run_)
        , slot(plan.slot)
        , result(std::move(plan.result))
        , observation(query_control.load())
        , account(
              std::make_shared<LocateAccount>(LocateAccount{context.getMemoryTracker(), observation, run.audit, {}}))
    {
        require(
            account->tracker && account->tracker == run.context.getProcessListElement()->getMemoryTrackerPtr(),
            "LOCATE did not receive the originating query tracker");
        // This single private Arrow slot is positional. A generated native result name may
        // contain arbitrary bytes or an entire literal; the result Block retains it verbatim.
        const auto raw = plan.needle->getDataAt(0);
        auto owner = std::unique_ptr<LiteralOwner>(
            new LiteralOwner{std::move(plan.needle), run.tracing ? &observation->literal_releases : nullptr});
        auto service = run.tracing ? memoryService<true>(account) : memoryService<false>(account);
        LocateLiteral literal{reinterpret_cast<const uint8_t *>(raw.data), raw.size, owner.release(), [](void * ptr) {
                                  delete static_cast<LiteralOwner *>(ptr);
                              }};
        fragment.reset(flash_locate_bind(literal, plan.collation, service, run.tracing));
        if (!fragment)
            throw std::runtime_error(TiForthBridge::failureMessage("could not compile the bound LOCATE BP fragment"));
        if (run.tracing)
            ++run.audit->fragments;
    }
    String getName() const override { return "TiForthLocateTransformOp"; }
    bool canHandleSelectiveBlock() const override { return true; }
    void transformHeaderImpl(Block & block) override { block = result; }
    OperatorStatus transformImpl(Block & block) override
    {
        require(!finished, "LOCATE received another offer after native EOF");
        current = &block;
        const bool eof = !block;
        int rc;
        LocateTrace trace{};
        LocateTrace * probe = run.tracing ? &trace : nullptr;
        if (eof)
        {
            rc = flash_locate_next(fragment.get(), nullptr, this, emit, probe);
            if (run.tracing && rc == 1)
                ++run.audit->source_eof;
        }
        else
        {
            ColumnPtr owner = block.safeGetByPosition(slot).column;
            SCOPE_EXIT({
                owner.reset();
                if (run.tracing)
                    ++run.audit->input_releases;
            });
            const auto * constant = typeid_cast<const ColumnConst *>(owner.get());
            const auto & physical = constant ? constant->getDataColumn() : *owner;
            const auto & nullable = typeid_cast<const ColumnNullable &>(physical);
            const auto & strings = typeid_cast<const ColumnString &>(nullable.getNestedColumn());
            const auto & chars = strings.getChars();
            const auto & ends = strings.getOffsets();
            const LocatePage page{
                chars.data(),
                ends.data(),
                nullable.getNullMapData().data(),
                chars.size(),
                ends.size(),
                block.rows(),
                constant != nullptr};
            rc = flash_locate_next(fragment.get(), &page, this, emit, probe);
            if (run.tracing && rc == 0)
                observation->dispatches.push_back(trace.dispatch);
        }
        if (run.tracing)
        {
            run.audit->bp.pipe_calls = trace.pipe_calls;
            run.audit->bp.sink_pages = trace.sink_pages;
        }
        current = nullptr;
        // The host's originating exception wins; the bridge reason is taken
        // on this thread either way.
        std::optional<std::string> bridge_failure;
        if (rc == 2)
            bridge_failure = TiForthBridge::takeFailure();
        if (account->failure)
            std::rethrow_exception(account->failure);
        if (failure)
            std::rethrow_exception(failure);
        if (rc == 2)
            throw std::runtime_error(TiForthBridge::describeFailure("LOCATE BP task failed", bridge_failure));
        require(rc == static_cast<int>(eof), "unexpected LOCATE BP task transition");
        finished = eof;
        return OperatorStatus::HAS_OUTPUT;
    }

private:
    static int emit(
        void * raw,
        const int64_t * values,
        const uint8_t * validity,
        size_t offset,
        size_t physical_rows,
        size_t rows) noexcept
    {
        auto & self = *static_cast<LocateTransform *>(raw);
        try
        {
            auto & input = *self.current;
            const bool constant = input.getByPosition(self.slot).column->isColumnConst();
            require(
                rows && rows == input.rows() && physical_rows == (constant ? 1 : rows) && values,
                "wrong BP LOCATE result shape");
            auto is_null = [&](size_t i) {
                return validity && !(validity[(i + offset) / 8] & (1u << ((i + offset) % 8)));
            };
            Block returned = self.result;
            auto & field = returned.getByPosition(0);
            if (constant)
                field.column = field.type->createColumnConst(rows, is_null(0) ? Field() : Field(values[0]));
            else
            {
                auto data = ColumnInt64::create(rows);
                if (rows)
                    std::copy_n(values, rows, data->getData().begin());
                // With one nullable argument and a non-NULL literal, native
                // wrapInNullable retains the haystack's exact COW null map.
                const auto & source = typeid_cast<const ColumnNullable &>(*input.getByPosition(self.slot).column);
                if (self.run.tracing)
                {
                    const auto & nulls = source.getNullMapData();
                    for (size_t i = 0; i < rows; ++i)
                        if (is_null(i) != (nulls[i] != 0))
                            throw std::runtime_error("LOCATE result validity differs from its nullable argument");
                }
                ColumnPtr values_owner = std::move(data);
                field.column = ColumnNullable::create(values_owner, source.getNullMapColumnPtr());
            }
            // Stock ExpressionTransformOp retains the complete BlockInfo on a selective page.
            if (input.info.selective)
                returned.info = input.info;
            input.swapCloumnData(returned);
            return 0;
        }
        catch (...)
        {
            self.failure = std::current_exception();
            return 2;
        }
    }
    Run & run;
    size_t slot;
    Block result;
    Block * current = nullptr;
    LocateQueryControl * observation;
    AccountOwner account;
    std::exception_ptr failure;
    bool finished = false;
    std::unique_ptr<FlashLocate, decltype(&flash_locate_drop)> fragment{nullptr, flash_locate_drop};
};

class DualLocateTransform final : public TransformOp
{
public:
    DualLocateTransform(
        PipelineExecutorContext & context,
        const String & req,
        Run & run_,
        std::shared_ptr<const BoundDualLocate> plan_,
        const FlashDualBinding & bound,
        size_t id)
        : TransformOp(context, req)
        , run(run_)
        , plan(std::move(plan_))
        , observation(query_control.load())
        , worker(observation && !observation->workers.empty() ? &observation->workers.at(id) : nullptr)
        , audit(worker ? worker->audit : run.audit)
        , account(std::make_shared<LocateAccount>(LocateAccount{context.getMemoryTracker(), observation, audit, {}, worker}))
    {
        require(
            account->tracker && account->tracker == run.context.getProcessListElement()->getMemoryTrackerPtr(),
            "dual LOCATE did not receive the originating query tracker");
        auto service = run.tracing ? memoryService<true>(account) : memoryService<false>(account);
        fragment.reset(flash_locate_dual_start(&bound, service, run.tracing));
        if (!fragment)
            throw std::runtime_error(
                TiForthBridge::failureMessage("could not compile the bound dual LOCATE BP fragment"));
        if (run.tracing)
            ++audit->fragments;
    }

    String getName() const override { return "TiForthDualLocateTransformOp"; }
    bool canHandleSelectiveBlock() const override { return true; }
    void transformHeaderImpl(Block & block) override { block = plan->result; }

    OperatorStatus transformImpl(Block & block) override
    {
        require(!finished, "dual LOCATE received another offer after native EOF");
        const bool eof = !block;
        current = &block;
        LocateTrace trace{};
        LocateTrace * probe = run.tracing ? &trace : nullptr;
        int rc;
        if (eof)
            rc = flash_locate_dual_next(fragment.get(), nullptr, this, emit, probe);
        else
        {
            const auto & slots = plan->slots;
            if (worker)
            {
                const auto physical = reinterpret_cast<uintptr_t>(plan.get());
                require(!worker->host_projection || worker->host_projection == physical,
                        "physical LOCATE projection changed between native pages");
                worker->host_projection = physical;
                appendRows(block, *worker->evaluation_input);
            }
            const std::array owners{block.getByPosition(slots[0]).column,
                                    block.getByPosition(slots[1]).column,
                                    block.getByPosition(slots[2]).column};
            auto bytes = [&](size_t i) {
                const auto & nullable = typeid_cast<const ColumnNullable &>(*owners[i]);
                const auto & strings = typeid_cast<const ColumnString &>(nullable.getNestedColumn());
                const auto & chars = strings.getChars();
                const auto & ends = strings.getOffsets();
                return LocatePage{chars.data(), ends.data(), nullable.getNullMapData().data(),
                                  chars.size(), ends.size(), block.rows(), false};
            };
            const auto & start = typeid_cast<const ColumnNullable &>(*owners[2]);
            const auto & values = typeid_cast<const ColumnInt32 &>(start.getNestedColumn()).getData();
            const LocateDualPage page{{bytes(0), bytes(1)}, values.data(), start.getNullMapData().data()};
            rc = flash_locate_dual_next(fragment.get(), &page, this, emit, probe);
        }
        if (run.tracing)
        {
            if (eof && rc == 1)
                ++audit->source_eof;
            if (!eof && rc == 0)
                ++audit->input_releases;
            audit->bp.pipe_calls = trace.pipe_calls;
            audit->bp.sink_pages = trace.sink_pages;
            if (worker)
                worker->evaluation = trace;
            else
                observation->overload_calls = {trace.overload_calls[0], trace.overload_calls[1]};
        }
        current = nullptr;
        // As for the literal LOCATE: take the reason, prefer the host's exception.
        std::optional<std::string> bridge_failure;
        if (rc == 2)
            bridge_failure = TiForthBridge::takeFailure();
        if (account->failure)
            std::rethrow_exception(account->failure);
        if (failure)
            std::rethrow_exception(failure);
        if (rc == 2)
            throw std::runtime_error(TiForthBridge::describeFailure("dual LOCATE BP task failed", bridge_failure));
        require(rc == static_cast<int>(eof), "unexpected dual LOCATE BP task transition");
        finished = eof;
        return OperatorStatus::HAS_OUTPUT;
    }

private:
    static int emit(void * raw, const LocateColumnResult * columns, size_t rows) noexcept
    {
        auto & self = *static_cast<DualLocateTransform *>(raw);
        try
        {
            require(rows && rows == self.current->rows(), "wrong dual LOCATE result shape");
            Block returned = self.plan->result;
            for (size_t column = 0; column < returned.columns(); ++column)
            {
                const auto & source = columns[column];
                require(source.values, "missing dual LOCATE result values");
                auto values = ColumnInt64::create(rows);
                std::copy_n(source.values, rows, values->getData().begin());
                auto nulls = ColumnUInt8::create(rows, 0);
                if (source.validity)
                    for (size_t i = 0; i < rows; ++i)
                    {
                        const auto bit = i + source.offset;
                        nulls->getData()[i] = !(source.validity[bit / 8] & (1u << (bit % 8)));
                    }
                returned.getByPosition(column).column = ColumnNullable::create(std::move(values), std::move(nulls));
            }
            if (self.current->info.selective)
                returned.info = self.current->info;
            if (self.worker)
                appendRows(returned, *self.worker->output);
            self.current->swapCloumnData(returned);
            return 0;
        }
        catch (...)
        {
            self.failure = std::current_exception();
            return 2;
        }
    }

    Run & run;
    std::shared_ptr<const BoundDualLocate> plan;
    Block * current = nullptr;
    LocateQueryControl * observation;
    DualWorkerProof * worker;
    std::shared_ptr<TiForthProjection::Audit> audit;
    AccountOwner account;
    std::exception_ptr failure;
    bool finished = false;
    std::unique_ptr<FlashLocate, decltype(&flash_locate_drop)> fragment{nullptr, flash_locate_drop};
};
} // namespace

void observeLocateQuery(LocateQueryControl * observation)
{ query_control.store(observation); }

LocateQueryControl * locateQueryObservation()
{ return query_control.load(); }

bool selectProjection(
    Run & run,
    PipelineExecutorContext & exec,
    const String & req,
    PipelineExecGroupBuilder & group,
    const ExpressionActionsPtr & actions)
{
    const auto input = group.getCurrentHeader();
    const auto & request = *run.context.getDAGContext()->dag_request;
    if (request.output_offsets_size() == 2)
    {
        auto plan = bindDualActions(run, input, *actions);
        if (!plan)
        {
            if (run.tracing)
                run.audit->routing = "unsupported dual LOCATE actions";
            return false;
        }
        if (run.tracing)
        {
            run.audit->routing = "bound binary Locate2Args and Locate3Args";
            auto & observed = *query_control.load();
            ++observed.dual_bindings;
            observed.dual_input_slots = plan->slots;
            for (size_t i = 0; i < plan->slots.size(); ++i)
                observed.dual_input_names[i] = input.getByPosition(plan->slots[i]).name;
        }
        const auto binding = std::make_shared<const BoundDualLocate>(std::move(*plan));
        const std::unique_ptr<FlashDualBinding, decltype(&flash_locate_dual_drop)> bound{
            flash_locate_dual_bind(binding->collation), flash_locate_dual_drop};
        if (!bound)
            throw std::runtime_error(TiForthBridge::failureMessage("could not bind both binary LOCATE functions"));
        for (size_t id = 0; id < group.concurrency(); ++id)
            group.getCurBuilder(id).appendTransformOp(
                std::make_unique<DualLocateTransform>(exec, req, run, binding, *bound, id));
        run.fused = true;
        return true;
    }
    require(group.concurrency() == 1, "expected one literal LOCATE task");
    BoundLocate plan;
    auto reason = bindActions(run, input, *actions, plan);
    if (!reason.empty())
    {
        if (run.tracing)
            run.audit->routing = std::move(reason);
        return false;
    }
    auto selected = std::make_unique<LocateTransform>(exec, req, run, std::move(plan));
    if (run.tracing)
        run.audit->routing = "bound binary Locate2Args";
    run.fused = true;
    group.getCurBuilder(0).appendTransformOp(std::move(selected));
    return true;
}
} // namespace DB::TiForthProjectionPipeline
