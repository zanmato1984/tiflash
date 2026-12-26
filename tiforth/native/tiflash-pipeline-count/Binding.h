#pragma once

#include <Common/TiFlashException.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMyDuration.h>
#include <DataTypes/DataTypeNullable.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Coprocessor/DAGUtils.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <TiDB/Collation/Collator.h>
#include <TiDB/Schema/TiDB.h>

#include <algorithm>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <tuple>
#include <unordered_set>
#include <utility>

#include "../tiflash-bound/BoundDiagnostic.h"
#include "../tiflash-bound/BoundPlan.h"
#include "../tiflash-bound/NativeBlock.h"
#include "State.h"

// One TiFlash aggregate as the bridge's declarations. A TiDB plan TiForth
// cannot run is an error of the statement: with TiForth on, only the spill
// decision in Aggregate.cpp leaves an aggregate to TiFlash.
namespace DB::TiForthCount
{
constexpr int32_t binary_collation = TiDB::ITiDBCollator::BINARY;

inline int32_t boundCollation(TiDB::TiDBCollatorPtr collator)
{
    // Native descriptors carry a collator only in the new TiDB collation mode.
    return collator ? -collator->getCollatorId() : binary_collation;
}

// The bridge's declaration of a native column, or nothing for a type no TiDB
// plan hands an aggregate (ENUM, SET and BIT are never pushed). TiFlash
// stores JSON as a String, so only the plan can tell them apart.
inline std::optional<BoundFlashType> nativeType(const DataTypePtr & type, int32_t collation, bool json = false)
{
    const auto inner = removeNullable(type);
    const int32_t flags = (type->isNullable() ? 0 : TiDB::ColumnFlagNotNull)
        | (inner->isUnsignedInteger() ? TiDB::ColumnFlagUnsigned : 0);
    int32_t tp;
    switch (inner->getTypeId())
    {
        case TypeIndex::Int8: case TypeIndex::UInt8: tp = TiDB::TypeTiny; break;
        case TypeIndex::Int16: case TypeIndex::UInt16: tp = TiDB::TypeShort; break;
        case TypeIndex::Int32: case TypeIndex::UInt32: tp = TiDB::TypeLong; break;
        case TypeIndex::Int64: case TypeIndex::UInt64: tp = TiDB::TypeLongLong; break;
        case TypeIndex::Float32: tp = TiDB::TypeFloat; break;
        case TypeIndex::Float64: tp = TiDB::TypeDouble; break;
        case TypeIndex::MyDate:
        case TypeIndex::MyDateTime:
            // Packed civil words order and group as the values do. A TIMESTAMP
            // is one too: the table scan has converted it to the session zone.
            return BoundFlashType{TiDB::TypeLongLong, flags | TiDB::ColumnFlagUnsigned, -1, -1, 0, 0};
        case TypeIndex::MyTime:
            return BoundFlashType{TiDB::TypeTime, flags, -1,
                static_cast<int32_t>(typeid_cast<const DataTypeMyDuration &>(*inner).getFsp()), 0, 0};
        case TypeIndex::String:
            if (json)
                return BoundFlashType{TiDB::TypeJSON, flags, -1, -1, binary_collation, 0};
            return BoundFlashType{TiDB::TypeVarString, flags, -1, 0, collation, 0};
        case TypeIndex::Decimal32: case TypeIndex::Decimal64: case TypeIndex::Decimal128: case TypeIndex::Decimal256:
            return BoundFlashType{TiDB::TypeNewDecimal, flags,
                static_cast<int32_t>(getDecimalPrecision(*inner, 0)), static_cast<int32_t>(getDecimalScale(*inner, 0)),
                0, 0};
        case TypeIndex::Array:
            if (typeid_cast<const DataTypeArray &>(*inner).getNestedType()->getTypeId() != TypeIndex::Float32)
                return {};
            tp = TiDB::TypeTiDBVectorFloat32;
            break;
        case TypeIndex::Nothing: tp = TiDB::TypeNull; break;
        default: return {};
    }
    return BoundFlashType{tp, flags, -1, -1, binary_collation, 0};
}

// A contract between TiFlash's planner and this adapter that does not hold:
// an internal error that names the check.
inline void bindingInvariant(bool condition, const char * check)
{
    if (!condition)
        throw std::logic_error(String("internal error: TiForth aggregate binding: ") + check);
}

// Go's ErrCutValueGroupConcat for one GROUP_CONCAT: a warning, or the
// statement's error when the request does not turn truncation into warnings
// (group_concat's handleTruncateError, func_group_concat.go:86 at 455ad14a).
// IGNORE_TRUNCATE alone, as SET and DO send it, is an error there too. Each
// node reports its own first cut.
class ConcatCut
{
public:
    ConcatCut(const Context & ctx_, CallErrorPtr error_)
        : ctx(ctx_)
        , error(std::move(error_))
    {}

    static BoundConcatCut declare(const std::shared_ptr<ConcatCut> & cut)
    {
        // The bridge takes its own owner before `cut` can go away.
        return {const_cast<std::shared_ptr<ConcatCut> *>(&cut), retain, report, release};
    }

private:
    static constexpr UInt16 code = 1260;

    static void * retain(void * state) noexcept
    {
        return new std::shared_ptr<ConcatCut>(*static_cast<std::shared_ptr<ConcatCut> *>(state));
    }
    static void release(void * state) noexcept { delete static_cast<std::shared_ptr<ConcatCut> *>(state); }
    static bool report(void * state) noexcept { return (*static_cast<std::shared_ptr<ConcatCut> *>(state))->report(); }

    bool report() noexcept
    {
        try
        {
            const String text = "Some rows were cut by GROUPCONCAT()";
            auto & dag = *ctx.getDAGContext();
            if (dag.getFlags() & TiDBSQLFlags::TRUNCATE_AS_WARNING)
            {
                dag.appendWarning(text, code);
                return true;
            }
            TiForthBound::recordExecutionFailure(ctx, {code, "HY000", "tiforth_execution", text});
            error->set(std::make_exception_ptr(DB::Exception(text, code)));
        }
        catch (...)
        {
            error->set(std::current_exception());
        }
        return false;
    }

    const Context & ctx;
    const CallErrorPtr error;
};

// What a CountCall of kind GroupConcat points to.
struct BoundConcat
{
    String separator;
    // std::vector<bool> has no buffer to lend.
    std::unique_ptr<bool[]> descending;
    std::shared_ptr<ConcatCut> cut;
    ConcatCall call{};
};

struct Prepared
{
    ColumnNumbers groups;
    ColumnNumbers output_groups;
    TiForthBound::RowHashes hashed_input;
    // The calls borrow the slots and the GROUP_CONCAT declarations below
    // until the bridge has bound the plan.
    std::vector<CountCall> calls;
    std::vector<ColumnNumbers> arguments;
    std::vector<std::unique_ptr<BoundConcat>> concats;
    std::vector<BoundFlashType> fields;
    Names input;
    Block output;
    CallErrorPtr error = std::make_shared<CallError>();
};

class Binder
{
public:
    Binder(
        const Context & ctx_,
        const String & executor_id_,
        const tipb::Aggregation & original_,
        const Block & original_input_,
        const ExpressionActions & before_aggregate_,
        const AggregateDescriptions & aggregates_,
        bool final_)
        : ctx(ctx_)
        , executor_id(executor_id_)
        , original(original_)
        , original_input(original_input_)
        , before_aggregate(before_aggregate_)
        , input(before_aggregate_.getSampleBlock())
        , aggregates(aggregates_)
        , final(final_)
    {}

    Prepared bind(
        CountExecution execution,
        const Names & keys,
        const std::unordered_map<String, TiDB::TiDBCollatorPtr> & collators,
        const KeyRefAggFuncMap & key_ref_agg_func,
        const AggFuncRefKeyMap & agg_func_ref_key,
        const Names & call_names)
    {
        if (execution == CountExecution::Streaming || execution == CountExecution::Auto)
            check(!keys.empty() && !final, "pre-aggregation that is not a grouped partial aggregate");
        checkExpressions();
        findJsonKeys();
        bindCalls(keys, key_ref_agg_func, agg_func_ref_key, call_names);

        Block header_input = input;
        ColumnNumbers native_groups;
        for (const auto & key : keys)
        {
            if (!key_ref_agg_func.count(key))
                bound.output_groups.push_back(native_groups.size());
            native_groups.push_back(input.getPositionByName(key));
            bound.groups.push_back(readColumn(key, boundCollation(collators.at(key))));
            // Planning samples can declare a grouping column without holding a column object.
            auto & sample = header_input.getByPosition(native_groups.back());
            if (!sample.column)
                sample.column = sample.type->createColumn();
        }
        bound.output = Aggregator::Params::getHeader(header_input, native_groups, aggregates, key_ref_agg_func, true);
        declareResults();
        return std::move(bound);
    }

private:
    // A condition every plan TiDB sends meets.
    void check(bool condition, const char * problem) const
    {
        if (!condition)
            throw TiFlashException(
                Errors::Coprocessor::BadRequest,
                "TiForth cannot run aggregation {}: {}",
                executor_id,
                problem);
    }

    // COUNT(unknown) must not bind as COUNT(NULL) just because an unknown tp
    // reads back as the default enum value.
    void checkExpressions() const
    {
        const auto known = [&](const tipb::Expr & expr) {
            if (const auto id = TiForthBound::unknownExprId(expr))
                throw TiFlashException(
                    Errors::Coprocessor::BadRequest,
                    "TiForth cannot run aggregation {}: {} {}",
                    executor_id,
                    id->source,
                    id->raw);
        };
        for (const auto & expr : original.agg_func())
        {
            known(expr);
            for (const auto & argument : expr.children())
                known(argument);
            for (const auto & item : expr.order_by())
                known(item.expr());
        }
        for (const auto & key : original.group_by())
            known(key);
    }

    static bool isJson(const tipb::Expr & expr)
    {
        return expr.has_field_type() && expr.field_type().tp() == TiDB::TypeJSON;
    }

    void findJsonKeys()
    {
        for (const auto & key : original.group_by())
        {
            if (!isJson(key))
                continue;
            // TiDB computes every other key in a Projection below.
            check(key.tp() == tipb::ColumnRef, "a JSON grouping key that is not a column");
            const auto slot = decodeDAGInt64(key.val());
            check(slot >= 0 && size_t(slot) < original_input.columns(), "a grouping key outside the input");
            json.insert(original_input.getByPosition(slot).name);
        }
    }

    // The slot of an input column in the bridge's dense order. One string
    // column can be read under different collations.
    size_t readColumn(const String & name, int32_t collation)
    {
        const auto & column = input.getByName(name);
        const auto type = nativeType(column.type, collation, json.count(name));
        if (!type)
            check(false, ("an input of type " + column.type->getName()).c_str());
        const auto [slot, added] = slots.try_emplace({name, type->collate}, bound.fields.size());
        if (added)
        {
            bound.fields.push_back(*type);
            bound.input.push_back(name);
        }
        return slot->second;
    }

    // The slot of the native hash of one row's values.
    size_t readHash(const Names & names, const TiDB::TiDBCollators & collators)
    {
        const bool nullable = std::any_of(
            names.begin(), names.end(), [&](const auto & name) { return input.getByName(name).type->isNullable(); });
        const size_t slot = bound.fields.size();
        bound.fields.push_back(
            {TiDB::TypeVarString, nullable ? 0 : int32_t(TiDB::ColumnFlagNotNull), -1, 0, binary_collation, 0});
        bound.input.push_back(names.front());
        bound.hashed_input.push_back({slot, names, collators});
        return slot;
    }

    static TiDB::TiDBCollatorPtr collatorOf(const DataTypePtr & type, const tipb::Expr & expr)
    {
        return removeNullable(type)->isString() ? getCollatorFromExpr(expr) : nullptr;
    }

    size_t readArgument(const String & name, const tipb::Expr & expr)
    {
        if (isJson(expr))
            json.insert(name);
        return readColumn(name, boundCollation(collatorOf(input.getByName(name).type, expr)));
    }

    bool isNull(const String & name) const
    {
        return removeNullable(input.getByName(name).type)->getTypeId() == TypeIndex::Nothing;
    }

    void bindCalls(
        const Names & keys,
        const KeyRefAggFuncMap & key_ref_agg_func,
        const AggFuncRefKeyMap & agg_func_ref_key,
        const Names & call_names)
    {
        bindingInvariant(
            call_names.size() == size_t(original.agg_func_size()),
            "a different number of native aggregate calls");
        bound.calls.resize(aggregates.size());
        bound.arguments.resize(aggregates.size());
        std::vector<bool> known(aggregates.size());
        const auto find = [&](const String & name) {
            const auto match = std::find_if(aggregates.begin(), aggregates.end(), [&](const auto & candidate) {
                return candidate.column_name == name;
            });
            bindingInvariant(match != aggregates.end(), "a missing native aggregate descriptor");
            return size_t(match - aggregates.begin());
        };
        const auto place = [&](size_t index, CountCall call, ColumnNumbers arguments) {
            known[index] = true;
            auto & slots_of_call = bound.arguments[index] = std::move(arguments);
            call.arguments = slots_of_call.data();
            call.width = slots_of_call.size();
            bound.calls[index] = call;
        };
        for (int i = 0; i < original.agg_func_size(); ++i)
        {
            const auto & expr = original.agg_func(i);
            const auto & name = call_names[i];
            if (const auto alias = agg_func_ref_key.find(name); alias != agg_func_ref_key.end())
            {
                // The planner reads this FIRST_ROW from its grouping key.
                bindingInvariant(
                    expr.tp() == tipb::First && std::find(keys.begin(), keys.end(), alias->second) != keys.end(),
                    "a FIRST_ROW alias without its native grouping key");
                continue;
            }
            const size_t index = find(name);
            // A descriptor's name holds its function, arguments and collators,
            // so calls that share a descriptor are the same call.
            if (known[index])
                continue;
            ColumnNumbers arguments;
            const auto call = bindCall(expr, aggregates[index], arguments);
            place(index, call, std::move(arguments));
        }
        for (const auto & [key, result] : key_ref_agg_func)
        {
            // A collated key's output is the FIRST_ROW of its group.
            const size_t index = find(result);
            const auto & desc = aggregates[index];
            bindingInvariant(
                desc.argument_names.size() == 1 && desc.argument_names[0] == key,
                "a collated grouping key with a different native representative");
            if (!known[index])
                place(index, {CountKind::FirstRow}, {readColumn(key, binary_collation)});
        }
        for (const bool call : known)
            bindingInvariant(call, "a native aggregate without a matching call");
    }

    CountCall bindCall(const tipb::Expr & expr, const AggregateDescription & desc, ColumnNumbers & arguments)
    {
        const auto & names = desc.argument_names;
        check(expr.aggfuncmode() != tipb::AggFunctionMode::DedupMode, "an aggregate function in DedupMode");
        if (expr.tp() == tipb::GroupConcat)
            return bindConcat(expr, desc, arguments);
        check(expr.order_by_size() == 0, "ORDER BY in an aggregate function other than GROUP_CONCAT");
        if (expr.tp() == tipb::Count)
            return bindCount(expr, names, arguments);
        // Native TiFlash has refused it by now (getAggFunctionName).
        bindingInvariant(!expr.has_distinct(), "DISTINCT in an aggregate function other than COUNT and GROUP_CONCAT");
        bindingInvariant(size_t(expr.children_size()) == names.size(), "a native descriptor with other arguments");
        if (expr.tp() == tipb::ApproxCountDistinct)
        {
            check(!names.empty(), "APPROX_COUNT_DISTINCT without an argument");
            TiDB::TiDBCollators collators;
            for (int i = 0; i < expr.children_size(); ++i)
                collators.push_back(collatorOf(input.getByName(names[i]).type, expr.children(i)));
            arguments = {readHash(names, collators)};
            return {CountKind::RawApproxDistinct};
        }
        check(names.size() == 1, "an aggregate function without its one argument");
        const auto & name = names.front();
        arguments = {readArgument(name, expr.children(0))};
        // Every other function of a NULL literal is NULL.
        if (isNull(name))
            return {CountKind::Max};
        switch (expr.tp())
        {
        case tipb::Sum:
        case tipb::SumInt:
            return bindSum(expr, desc);
        case tipb::Min:
        case tipb::Max:
            return {expr.tp() == tipb::Min ? CountKind::Min : CountKind::Max};
        case tipb::First:
            return {CountKind::FirstRow};
        default:
            check(false, ("the aggregate function " + desc.function->getName()).c_str());
            return {};
        }
    }

    CountCall bindCount(const tipb::Expr & expr, const Names & names, ColumnNumbers & arguments)
    {
        // The planner drops the argument of COUNT(a NOT NULL column).
        bindingInvariant(
            names.size() == size_t(expr.children_size()) || (!expr.has_distinct() && names.empty()),
            "a native descriptor with other arguments");
        if (std::any_of(names.begin(), names.end(), [&](const auto & name) { return isNull(name); }))
            return {CountKind::Null};
        if (expr.has_distinct())
        {
            check(!names.empty(), "COUNT(DISTINCT) without an argument");
            for (size_t i = 0; i < names.size(); ++i)
                arguments.push_back(readArgument(names[i], expr.children(i)));
            return {CountKind::Distinct};
        }
        // TiDB drops the DISTINCT when one argument is a unique key, which
        // leaves a COUNT of several. As in native TiFlash, a row counts when
        // none of them is NULL. Go's own COUNT, and Rust TiDB's after it,
        // reads the first argument only and counts too many rows.
        std::vector<int> nullable;
        for (size_t i = 0; i < names.size(); ++i)
            if (input.getByName(names[i]).type->isNullable())
                nullable.push_back(static_cast<int>(i));
        if (nullable.empty())
            return {CountKind::Rows};
        if (nullable.size() == 1)
            arguments = {readArgument(names[nullable[0]], expr.children(nullable[0]))};
        else
        {
            // The hash is NULL when any of its values is; its bytes do not matter.
            Names hashed;
            for (const int i : nullable)
                hashed.push_back(names[i]);
            arguments = {readHash(hashed, TiDB::TiDBCollators(hashed.size()))};
        }
        return {CountKind::Column};
    }

    CountCall bindSum(const tipb::Expr & expr, const AggregateDescription & desc) const
    {
        const auto & argument = input.getByName(desc.argument_names.front()).type;
        const auto & declared = desc.function->getReturnType();
        const auto value = removeNullable(argument), result = removeNullable(declared);
        // The final stage of a COUNT is a SUM over its NOT NULL signed BIGINT
        // subtotals, which is 0 and not NULL for an empty input.
        const auto counts = [](const DataTypePtr & type) { return type->getTypeId() == TypeIndex::Int64; };
        if (final && counts(argument) && counts(declared)
            && (expr.field_type().flag() & TiDB::ColumnFlagNotNull))
            return {CountKind::Subtotal};
        if (result->isDecimal() && value->isDecimal())
            return {CountKind::DecimalSum, nullptr, 0, *nativeType(declared, binary_collation)};
        if (result->getTypeId() == TypeIndex::Float64 && value->isFloatingPoint())
            return {CountKind::RealSum, nullptr, 0, *nativeType(declared, binary_collation)};
        // TiDB casts the argument to the type of the sum.
        check(
            value->isInteger() && value->isUnsignedInteger() == result->isUnsignedInteger()
                && (result->getTypeId() == TypeIndex::Int64 || result->getTypeId() == TypeIndex::UInt64),
            ("a SUM of " + argument->getName() + " declared " + declared->getName()).c_str());
        return {CountKind::SumInt};
    }

    // Native GROUP_CONCAT reads one column, a tuple when the call has several
    // values or an ORDER BY. TiForth reads the tuple's elements.
    Names concatColumns(const tipb::Expr & expr, const String & argument) const
    {
        const size_t values = expr.children_size() - 1;
        if (values == 1 && expr.order_by_size() == 0)
            return {argument};
        const auto & actions = before_aggregate.getActions();
        const auto tuple = std::find_if(actions.begin(), actions.end(), [&](const auto & action) {
            return action.type == ExpressionAction::APPLY_FUNCTION && action.result_name == argument;
        });
        bindingInvariant(
            tuple != actions.end() && tuple->argument_names.size() == values + expr.order_by_size(),
            "a GROUP_CONCAT without its native tuple");
        return tuple->argument_names;
    }

    CountCall bindConcat(const tipb::Expr & expr, const AggregateDescription & desc, ColumnNumbers & arguments)
    {
        bindingInvariant(expr.children_size() >= 2 && desc.argument_names.size() == 1, "a GROUP_CONCAT without a value");
        const int values = expr.children_size() - 1;
        const auto & separator = expr.children(values);
        check(separator.tp() == tipb::String, "a GROUP_CONCAT separator that is not a string");
        const auto names = concatColumns(expr, desc.argument_names.front());
        for (int i = 0; i < values; ++i)
        {
            check(
                isNull(names[i]) || (removeNullable(input.getByName(names[i]).type)->isString() && !isJson(expr.children(i))),
                "a GROUP_CONCAT value that is not a string");
            arguments.push_back(readArgument(names[i], expr.children(i)));
        }
        auto concat = std::make_unique<BoundConcat>();
        concat->separator = separator.val();
        concat->descending = std::make_unique<bool[]>(expr.order_by_size());
        for (int i = 0; i < expr.order_by_size(); ++i)
        {
            const auto & item = expr.order_by(i);
            arguments.push_back(readArgument(names[values + i], item.expr()));
            concat->descending[i] = item.desc();
        }
        concat->cut = std::make_shared<ConcatCut>(ctx, bound.error);
        concat->call = {
            concat->separator.data(),
            concat->separator.size(),
            decodeDAGUInt64(expr.val()),
            expr.has_distinct(),
            concat->descending.get(),
            size_t(expr.order_by_size()),
            ConcatCut::declare(concat->cut),
        };
        const auto type = nativeType(desc.function->getReturnType(), boundCollation(getCollatorFromExpr(expr)));
        bindingInvariant(type.has_value(), "a GROUP_CONCAT that does not return a string");
        const CountCall call{CountKind::GroupConcat, nullptr, 0, *type, &concat->call};
        bound.concats.push_back(std::move(concat));
        return call;
    }

    void declareResults()
    {
        bindingInvariant(
            bound.output.columns() == bound.output_groups.size() + bound.calls.size(),
            "a different native result width");
        for (size_t i = 0; i < bound.calls.size(); ++i)
        {
            auto & call = bound.calls[i];
            const auto & type = bound.output.getByPosition(bound.output_groups.size() + i).type;
            // The native receiver's declaration can be stricter than the core's
            // result type, for example MAX on a declared NOT NULL argument.
            if (type->isNullable())
                call.output_type.flags &= ~TiDB::ColumnFlagNotNull;
            else
                call.output_type.flags |= TiDB::ColumnFlagNotNull;
        }
    }

    const Context & ctx;
    const String & executor_id;
    const tipb::Aggregation & original;
    const Block & original_input;
    const ExpressionActions & before_aggregate;
    const Block & input;
    const AggregateDescriptions & aggregates;
    const bool final;

    // Input columns the plan declares JSON.
    std::unordered_set<String> json;
    std::map<std::pair<String, int32_t>, size_t> slots;
    Prepared bound;
};
} // namespace DB::TiForthCount
