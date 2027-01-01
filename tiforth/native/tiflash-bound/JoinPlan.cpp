#include "JoinPlan.h"

#include <Common/Logger.h>
#include <Common/TiFlashException.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Coprocessor/JoinInterpreterHelper.h>
#include <Interpreters/Context.h>
#include <TiDB/Schema/TiDB.h>

#include <algorithm>
#include <unordered_map>

namespace DB::TiForthBound
{
namespace
{
using Expressions = google::protobuf::RepeatedPtrField<tipb::Expr>;

// TiFlash calls the side that it probes the left one.
BoundFlashJoinMode joinMode(ASTTableJoin::Kind kind)
{
    using Kind = ASTTableJoin::Kind;
    switch (kind)
    {
    case Kind::Inner:
    case Kind::Cross:
        return BoundFlashInner;
    case Kind::LeftOuter:
    case Kind::Cross_LeftOuter:
        return BoundFlashProbeOuter;
    case Kind::RightOuter:
        return BoundFlashBuildOuter;
    case Kind::Full:
        return BoundFlashFullOuter;
    case Kind::Semi:
    case Kind::Cross_Semi:
        return BoundFlashProbeSemi;
    case Kind::Anti:
    case Kind::Cross_Anti:
    case Kind::NullAware_Anti:
        return BoundFlashProbeAnti;
    case Kind::LeftOuterSemi:
    case Kind::Cross_LeftOuterSemi:
    case Kind::NullAware_LeftOuterSemi:
        return BoundFlashProbeMark;
    case Kind::LeftOuterAnti:
    case Kind::Cross_LeftOuterAnti:
    case Kind::NullAware_LeftOuterAnti:
        return BoundFlashProbeAntiMark;
    case Kind::RightSemi:
        return BoundFlashBuildSemi;
    case Kind::RightAnti:
        return BoundFlashBuildAnti;
    default:
        throw TiFlashException(
            Errors::Coprocessor::Internal,
            "TiFlash plans no join of kind {}",
            static_cast<int>(kind));
    }
}

// TiDB computes a key that is an expression below the join.
size_t keySlot(const tipb::Expr & key)
{
    if (key.tp() != tipb::ColumnRef)
        throw TiFlashException(
            Errors::Coprocessor::BadRequest,
            "a join key is {} and not a column",
            tipb::ExprType_Name(key.tp()));
    return static_cast<size_t>(decodeDAGInt64(key.val()));
}

// Whether TiFlash filters a scan of the keys `probe` by values of `build`. It
// casts neither to the other's type (PhysicalJoin::build).
bool filters(const tipb::Expr & probe, const tipb::Expr & build)
{
    if (!exprHasValidFieldType(probe) || !exprHasValidFieldType(build))
        return false;
    const auto & a = probe.field_type();
    const auto & b = build.field_type();
    return a.tp() == b.tp() && hasUnsignedFlag(a) == hasUnsignedFlag(b)
        && (a.tp() != TiDB::TypeNewDecimal || (a.flen() == b.flen() && a.decimal() == b.decimal()));
}

std::vector<KeyFilter> keyFilters(
    const Context & ctx,
    const tipb::Join & join,
    JoinInterpreterHelper::TiFlashJoin & native,
    const JoinPlan & plan,
    const NamesAndTypes & build)
{
    if (join.runtime_filter_list().empty() || native.shouldDisableRuntimeFilter())
        return {};
    std::unordered_map<String, String> names;
    std::unordered_map<String, size_t> keys;
    for (size_t i = 0; i < plan.keys.size(); ++i)
    {
        if (!filters(join.left_join_keys(i), join.right_join_keys(i)))
            return {};
        const auto & name = build[plan.build_left ? plan.keys[i].left : plan.keys[i].right].name;
        names.emplace(name, name);
        keys.emplace(name, i);
    }
    std::vector<KeyFilter> all;
    for (auto & filter : native.genRuntimeFilterList(ctx, build, names, Logger::get("TiForthJoin")))
    {
        const auto key = keys.at(filter->getSourceColumnName());
        const auto slot = plan.build_left ? plan.keys[key].left : plan.keys[key].right;
        all.push_back({std::move(filter), key, build[slot].type});
    }
    return all;
}
} // namespace

std::variant<JoinPlan, ProgramDecline> bindJoin(
    const Context & ctx,
    const tipb::Join & join,
    const NamesAndTypes & left,
    const NamesAndTypes & right,
    const JoinInput & input,
    Observation & audit)
{
    // It checks the request, so a malformed one gets TiFlash's error.
    JoinInterpreterHelper::TiFlashJoin native(join, ctx.isTest());
    JoinPlan plan{.mode = joinMode(native.kind), .build_left = native.build_side_index == 0};

    const auto undeclared = [](const NamesAndTypes & schema) {
        return std::vector<std::optional<BoundFlashType>>(schema.size());
    };
    // TiDB checks the types of `=` keys before it pushes a join down, but not
    // those of NOT IN (`canExprsInJoinPushdown`), which can be BIT, SET or ENUM.
    // It compares ENUMs by name, and TiForth has only their numbers here.
    const auto by_name = [](const Expressions & keys) {
        return std::ranges::any_of(keys, [](const auto & key) { return key.field_type().tp() == TiDB::TypeEnum; });
    };
    auto left_keys = resolveReads(left, undeclared(left), join.left_join_keys());
    auto right_keys = resolveReads(right, undeclared(right), join.right_join_keys());
    if (!left_keys || !right_keys || by_name(join.left_join_keys()) || by_name(join.right_join_keys()))
        return ProgramDecline{"host_input", "TiForth reads no column of a join key's type", "F27"};
    plan.key_reads = {std::move(*left_keys), std::move(*right_keys)};
    // Without the types of the comparison TiFlash compares bytes.
    const bool collated = join.probe_types_size() == join.left_join_keys_size()
        && join.build_types_size() == join.left_join_keys_size();
    for (int i = 0; i < join.left_join_keys_size(); ++i)
        plan.keys.push_back(
            {.left = keySlot(join.left_join_keys(i)),
             .right = keySlot(join.right_join_keys(i)),
             .equality = join.is_null_aware_semi_join() ? BoundFlashIn
                 : native.is_null_eq[i]                 ? BoundFlashNullSafe
                                                        : BoundFlashEqual,
             .collate = collated ? join.probe_types(i).collate() : TiDB::ITiDBCollator::BINARY});

    std::optional<ProgramDecline> declined;
    const auto bind = [&](const char * what,
                          const NamesAndTypes & schema,
                          const Expressions & roots,
                          auto && below) -> std::optional<JoinPlan::Conditions> {
        if (declined || roots.empty())
            return {};
        const auto operation = fmt::format("the {} of a join", what);
        auto columns = requireReads(operation, schema, undeclared(schema), roots);
        std::vector<BoundFlashResult> results;
        for (const auto slot : columns.slots)
            results.push_back(below(slot));
        auto program = bindProgram(ctx, operation, columns, results, roots, /*filter=*/true, audit);
        if (auto * why = std::get_if<ProgramDecline>(&program))
        {
            declined = std::move(*why);
            return {};
        }
        return JoinPlan::Conditions{std::get<PlanPtr>(std::move(program)), std::move(columns)};
    };
    plan.left_filter
        = bind("left conditions", left, join.left_conditions(), [&](size_t slot) { return input(0, slot); });
    plan.right_filter
        = bind("right conditions", right, join.right_conditions(), [&](size_t slot) { return input(1, slot); });

    NamesAndTypes pair = left;
    pair.insert(pair.end(), right.begin(), right.end());
    Expressions conditions = join.other_eq_conditions_from_in();
    plan.in_equalities = conditions.size();
    conditions.MergeFrom(join.other_conditions());
    plan.pairs = bind("conditions", pair, conditions, [&](size_t slot) {
        return slot < left.size() ? input(0, slot) : input(1, slot - left.size());
    });
    if (declined)
        return std::move(*declined);
    plan.key_filters = keyFilters(ctx, join, native, plan, plan.build_left ? left : right);
    return plan;
}
} // namespace DB::TiForthBound
