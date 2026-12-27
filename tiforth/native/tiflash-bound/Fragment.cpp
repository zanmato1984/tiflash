#include "Fragment.h"

#include <Common/Exception.h>
#include <DataTypes/IDataType.h>
#include <Flash/Planner/PhysicalPlanNode.h>
#include <TiDB/Schema/TiDB.h>

#include <algorithm>
#include <limits>
#include <map>
#include <set>

namespace DB::TiForthBound
{
namespace
{
constexpr size_t no_column = std::numeric_limits<size_t>::max();

using Kind = ResultColumn::Kind;

ResultColumn computed(size_t pipe, size_t index)
{ return {.kind = Kind::Computed, .pipe = pipe, .index = index}; }

// The number that an Expand puts into a column.
BoundFlashType numberType()
{
    return {
        .tp = TiDB::TypeLongLong,
        .flags = TiDB::ColumnFlagUnsigned | TiDB::ColumnFlagNotNull,
        .width = 20,
        .decimal = 0,
        .collate = 63,
        .array = 0};
}

// Whether a join of this mode returns the rows of its probe and of its build
// input, and whether it makes them NULL for a row without a partner.
struct Sides
{
    bool returns[2], nulls[2];
};
Sides sidesOf(BoundFlashJoinMode mode)
{
    switch (mode)
    {
    case BoundFlashInner:
        return {{true, true}, {false, false}};
    case BoundFlashProbeOuter:
        return {{true, true}, {false, true}};
    case BoundFlashBuildOuter:
        return {{true, true}, {true, false}};
    case BoundFlashFullOuter:
        return {{true, true}, {true, true}};
    case BoundFlashProbeSemi:
    case BoundFlashProbeAnti:
    case BoundFlashProbeMark:
    case BoundFlashProbeAntiMark:
        return {{true, false}, {false, false}};
    case BoundFlashBuildSemi:
    case BoundFlashBuildAnti:
        return {{false, true}, {false, false}};
    }
    throw std::logic_error("unknown join mode");
}

const BoundFlashType & typeOf(const ColumnReads & reads, size_t slot)
{
    const auto known = std::lower_bound(reads.slots.begin(), reads.slots.end(), slot);
    RUNTIME_CHECK(known != reads.slots.end() && *known == slot);
    return reads.fields[known - reads.slots.begin()];
}
} // namespace

Fragment::Fragment(PhysicalPlanNodePtr source)
    : source_node(std::move(source))
{
    for (const auto & field : source_node->getSchema())
        columns.push_back({.kind = Kind::Host, .host = field.name});
}

void Fragment::append(Pipe pipe)
{
    pipe.inputs.clear();
    for (const auto slot : pipe.reads.slots)
        pipe.inputs.push_back(columns[slot]);
    if (pipe.outputs)
    {
        std::vector<ResultColumn> next;
        size_t results = 0;
        for (const auto & carried : *pipe.outputs)
            next.push_back(carried ? columns[*carried] : computed(pipes.size(), results++));
        if (pipe.levels)
            for (size_t i = 0; i < next.size(); ++i)
            {
                const auto & on = pipe.levels->nulls[i];
                if (std::find(on.begin(), on.end(), true) != on.end())
                    next[i].source = nulledSource(next[i].source, on);
            }
        columns = std::move(next);
    }
    pipes.push_back(std::move(pipe));
}

Fragment Fragment::joined(
    const String & id,
    JoinPlan plan,
    std::array<Fragment, 2> inputs,
    const FineGrainedShuffle & build_shuffle)
{
    std::array<size_t, 2> filters{no_column, no_column};
    std::array<std::vector<Wanted>, 2> reads;
    for (size_t side = 0; side < 2; ++side)
    {
        auto & input = inputs[side];
        for (const auto & key : plan.keys)
        {
            const size_t slot = side ? key.right : key.left;
            reads[side].push_back({input.columns[slot], typeOf(plan.key_reads[side], slot)});
        }
        if (auto & filter = side ? plan.right_filter : plan.left_filter)
        {
            input.append(
                {.id = id,
                 .type = PlanType::Join,
                 .plan = std::move(filter->plan),
                 .reads = std::move(filter->reads),
                 .flags = true});
            filters[side] = reads[side].size();
            reads[side].push_back({computed(input.pipes.size() - 1, 0), {}});
        }
    }
    auto keys = std::move(plan.keys);
    for (size_t i = 0; i < keys.size(); ++i)
        keys[i].left = keys[i].right = i;
    std::vector<std::pair<size_t, size_t>> condition_reads;
    if (plan.pairs)
        for (size_t i = 0; i < plan.pairs->reads.slots.size(); ++i)
        {
            const size_t slot = plan.pairs->reads.slots[i];
            const size_t left = inputs[0].columns.size();
            const size_t side = slot < left ? 0 : 1;
            condition_reads.emplace_back(side, reads[side].size());
            reads[side].push_back({inputs[side].columns[slot - side * left], plan.pairs->reads.fields[i]});
        }

    const auto sides = sidesOf(plan.mode);
    Fragment whole = std::move(inputs[plan.build_left ? 1 : 0]);
    Fragment build = std::move(inputs[plan.build_left ? 0 : 1]);
    const size_t pipe = whole.pipes.size();
    const size_t first_leaf = whole.leaf_count;
    whole.leaf_count += build.leaf_count;

    std::array<std::vector<ResultColumn>, 2> returned; // of the probe and of the build side
    if (sides.returns[0])
        for (auto column : whole.columns)
        {
            if (sides.nulls[0])
                column.source = whole.nulledSource(column.source, {});
            returned[0].push_back(std::move(column));
        }
    if (sides.returns[1])
        for (size_t slot = 0; slot < build.columns.size(); ++slot)
        {
            const auto & below = build.columns[slot];
            auto column = computed(pipe, slot);
            if (below.kind == Kind::Host)
                column = {.kind = Kind::Host, .host = below.host, .leaf = first_leaf + below.leaf};
            // The sources of the build side have numbers of their own.
            if (below.source || sides.nulls[1])
                column.source = whole.nulledSource(below.source, {});
            returned[1].push_back(std::move(column));
        }
    whole.columns = std::move(returned[plan.build_left ? 1 : 0]);
    const auto & right = returned[plan.build_left ? 0 : 1];
    whole.columns.insert(whole.columns.end(), right.begin(), right.end());
    if (plan.mode == BoundFlashProbeMark || plan.mode == BoundFlashProbeAntiMark)
        whole.columns.push_back(computed(pipe, ResultColumn::MARK));

    whole.pipes.push_back(
        {.id = id,
         .type = PlanType::Join,
         .join = std::make_shared<Join>(
             Join{
                 .mode = plan.mode,
                 .build_left = plan.build_left,
                 .build = std::move(build),
                 .build_shuffle = build_shuffle,
                 .first_leaf = first_leaf,
                 .reads = std::move(reads),
                 .keys = std::move(keys),
                 .filters = filters,
                 .conditions = plan.pairs ? std::move(plan.pairs->plan) : nullptr,
                 .condition_reads = std::move(condition_reads),
                 .in_equalities = plan.in_equalities,
                 .key_filters = std::move(plan.key_filters)})});
    return whole;
}

const PhysicalPlanNodePtr & Fragment::source(size_t leaf) const
{
    if (!leaf)
        return source_node;
    const auto & join = *pipes[joinOf(leaf)].join;
    return join.build.source(leaf - join.first_leaf);
}

bool Fragment::hasLimit() const
{
    return std::any_of(pipes.begin(), pipes.end(), [](const auto & pipe) { return pipe.limit.has_value(); });
}
bool Fragment::hasExpand() const
{
    return std::any_of(pipes.begin(), pipes.end(), [](const auto & pipe) { return pipe.levels.has_value(); });
}
bool Fragment::hasJoin() const
{
    return std::any_of(pipes.begin(), pipes.end(), [](const auto & pipe) { return pipe.join != nullptr; });
}

bool Fragment::hasOrder() const
{
    return std::any_of(pipes.begin(), pipes.end(), [](const auto & pipe) { return pipe.order.has_value(); });
}

bool Fragment::hasWindow() const
{
    return std::any_of(pipes.begin(), pipes.end(), [](const auto & pipe) { return pipe.window.has_value(); });
}

bool Fragment::endsOnOneLane() const
{
    for (auto pipe = pipes.rbegin(); pipe != pipes.rend(); ++pipe)
    {
        if (pipe->order)
            return !pipe->order->per_lane;
        if (pipe->window)
            return !pipe->window->per_lane;
        // Any lane can hand on rows of the build side.
        if (pipe->join)
            return false;
    }
    return false;
}

bool Fragment::readsOneLane() const
{ return !pipes.empty() && pipes.front().window && !pipes.front().window->per_lane; }

FineGrainedShuffle Fragment::shuffle() const
{
    // The lanes that probe a join wait for each other.
    return hasJoin() || endsOnOneLane() ? FineGrainedShuffle{} : source_node->getFineGrainedShuffle();
}

FoldedRoutes Fragment::executors() const
{
    FoldedRoutes all;
    for (const auto & pipe : pipes)
        if (pipe.isExecutor())
            all.emplace_back(pipe.id, pipe.type.toString());
    return all;
}
std::vector<size_t> Fragment::executorsOfPipes() const
{
    std::vector<size_t> positions;
    size_t ended = 0;
    for (const auto & pipe : pipes)
    {
        positions.push_back(ended);
        ended += pipe.isExecutor();
    }
    return positions;
}

BoundFlashResult Fragment::result(const ResultColumn & column) const
{
    if (column.kind != Kind::Computed)
        return {};
    const auto & pipe = pipes[column.pipe];
    BoundFlashResult result{};
    if (pipe.join && column.index == ResultColumn::MARK)
        result.mark = result.nulled = true;
    else if (pipe.join)
        result = pipe.join->build.result(pipe.join->build.columns[column.index]);
    else if (pipe.flags)
        result.truth = true;
    else if (pipe.plan)
        result = {.plan = pipe.plan.get(), .index = column.index};
    result.nulled |= column.source != 0;
    return result;
}

void Fragment::readNames(std::vector<Names> & read, size_t first_leaf) const
{
    const auto add = [&](size_t first, const ResultColumn & column) {
        if (column.kind == Kind::Host)
            read[first + column.leaf].push_back(column.host);
    };
    for (const auto & pipe : pipes)
    {
        for (const auto & column : pipe.inputs)
            add(first_leaf, column);
        if (!pipe.join)
            continue;
        const auto & join = *pipe.join;
        for (size_t side = 0; side < 2; ++side)
            for (const auto & wanted : join.reads[side])
                add(join.build_left == (side == 0) ? first_leaf + join.first_leaf : first_leaf, wanted.column);
        join.build.readNames(read, first_leaf + join.first_leaf);
    }
}

size_t Fragment::nulledSource(size_t source, const std::vector<bool> & levels)
{
    const Nulled entry{pipes.size(), source, levels};
    const auto known = std::find(nulled.begin(), nulled.end(), entry);
    const size_t position = known - nulled.begin();
    if (known == nulled.end())
        nulled.push_back(entry);
    return position + 1;
}

size_t Fragment::sourceBelow(size_t source, size_t pipe) const
{ return source && nulled[source - 1].pipe == pipe ? nulled[source - 1].below : source; }

size_t Fragment::sourceAt(size_t source, size_t pipe) const
{
    while (source && nulled[source - 1].pipe > pipe)
        source = nulled[source - 1].below;
    return source;
}

bool Fragment::nullOn(size_t source, size_t pipe, size_t level) const
{
    source = sourceAt(source, pipe);
    return source && nulled[source - 1].pipe == pipe && nulled[source - 1].levels[level];
}

size_t Fragment::joinOf(size_t leaf) const
{
    for (size_t pipe = pipes.size(); pipe-- > 0;)
        if (pipes[pipe].join && pipes[pipe].join->first_leaf <= leaf)
            return pipe;
    throw std::logic_error("no join brings in the columns of a leaf");
}

std::pair<BoundFlashType, BoundFlashResult> Fragment::describe(const Wanted & wanted) const
{
    const auto & column = wanted.column;
    const auto below = result(column);
    if (below.plan || below.truth || below.mark)
        return {{}, below};
    auto type = numberType();
    bool nullable = column.source != 0;
    if (column.kind == Kind::Host)
    {
        RUNTIME_CHECK(wanted.type);
        type = *wanted.type;
        nullable |= source(column.leaf)->getSampleBlock().getByName(column.host).type->isNullable();
    }
    if (nullable)
        type.flags &= ~TiDB::ColumnFlagNotNull;
    return {type, {}};
}

struct Fragment::Placement
{
    const Fragment & fragment;
    const std::vector<Kept> & kept;
    FragmentColumns placed{};
    // Of the columns that the fragment takes from the host's blocks.
    std::vector<std::optional<BoundFlashType>> declared{};
    // For each join, the columns of its build side that it or a later pipe reads.
    std::vector<std::vector<Wanted>> built{};
    // How each column was first asked for, by its place without its source.
    std::map<std::pair<size_t, size_t>, Wanted> known{};
    std::vector<std::vector<PageColumn>> read{}; // by each pipe
    // By the join, of its left and its right input. Of its build side the places.
    std::vector<std::array<std::vector<PageColumn>, 2>> joined{};

    size_t build(size_t pipe, Wanted wanted)
    {
        auto & all = built[pipe];
        const auto found = std::find_if(all.begin(), all.end(), [&](const Wanted & one) {
            return one.column == wanted.column
                && (one.column.kind != Kind::Host || sameImport(one.type.value(), wanted.type.value()));
        });
        const size_t place = found - all.begin();
        if (found == all.end())
            all.push_back(std::move(wanted));
        return place;
    }

    PageColumn place(const ResultColumn & column, std::optional<BoundFlashType> type)
    {
        const size_t from = column.kind == Kind::Computed ? column.pipe : column.leaf ? fragment.joinOf(column.leaf) : 0;
        const auto at = [&](size_t page, size_t index) {
            known.try_emplace({page, index}, column, type);
            return PageColumn{page, index, column.source};
        };
        if (column.kind == Kind::Computed && (!fragment.pipes[from].join || column.index == ResultColumn::MARK))
            return at(from + 1, column.index);
        if (column.kind == Kind::Computed)
        {
            const auto & below = fragment.pipes[from].join->build;
            return at(from + 1, build(from, {below.columns[column.index], type}));
        }
        // The host's own column is NOT NULL though a pipe made it Nullable.
        const auto & block = fragment.source(column.leaf)->getSampleBlock();
        if (type && column.source && !block.getByName(column.host).type->isNullable())
            type->flags |= TiDB::ColumnFlagNotNull;
        if (column.leaf)
        {
            auto own = column;
            own.leaf -= fragment.pipes[from].join->first_leaf;
            own.source = fragment.sourceBelow(fragment.sourceAt(column.source, from), from);
            return at(from + 1, build(from, {std::move(own), type}));
        }
        auto & names = placed.input_names;
        for (size_t i = 0; i < names.size(); ++i)
            if (names[i] == column.host && declared[i] && (!type || sameImport(*declared[i], *type)))
                return at(0, i);
        names.push_back(column.host);
        declared.push_back(type);
        return at(0, names.size() - 1);
    }

    // A column of the page below `pipe`.
    PageColumn below(PageColumn column, size_t pipe) const
    {
        column.source = fragment.sourceBelow(column.source, pipe);
        return column;
    }

    void layOut(const std::vector<Wanted> & wanted)
    {
        const auto & pipes = fragment.pipes;
        built.resize(pipes.size());
        read.resize(pipes.size());
        joined.resize(pipes.size());
        for (size_t pipe = 0; pipe < pipes.size(); ++pipe)
        {
            for (size_t i = 0; i < pipes[pipe].inputs.size(); ++i)
                read[pipe].push_back(place(pipes[pipe].inputs[i], pipes[pipe].reads.fields[i]));
            if (!pipes[pipe].join)
                continue;
            const auto & join = *pipes[pipe].join;
            const size_t build_side = join.build_left ? 0 : 1;
            for (size_t side = 0; side < 2; ++side)
                for (const auto & one : join.reads[side])
                    joined[pipe][side].push_back(
                        side == build_side ? PageColumn{pipe + 1, build(pipe, one), 0} : place(one.column, one.type));
            const auto & probed = joined[pipe][1 - build_side];
            read[pipe].insert(read[pipe].end(), probed.begin(), probed.end());
        }
        std::vector<PageColumn> exported;
        for (const auto & [column, type] : wanted)
            exported.push_back(place(column, type));

        std::set<PageColumn> live(exported.begin(), exported.end());
        std::vector<std::set<PageColumn>> live_after(pipes.size());
        for (size_t pipe = pipes.size(); pipe-- > 0;)
        {
            live_after[pipe] = std::move(live);
            live = std::set<PageColumn>(read[pipe].begin(), read[pipe].end());
            for (const auto & column : live_after[pipe])
                if (column.from != pipe + 1)
                    live.insert(below(column, pipe));
        }

        std::vector<PageColumn> page;
        for (size_t i = 0; i < placed.input_names.size(); ++i)
            page.push_back({0, i, 0});
        std::vector<const Kept *> named;
        for (const auto & one : kept)
            if (!one.leaf)
                named.push_back(&one);
        placed.sources = ids(named);
        for (size_t pipe = 0; pipe < pipes.size(); ++pipe)
        {
            auto & slots = placed.pipes.emplace_back();
            if (pipes[pipe].join)
                page = layOutJoin(pipe, page, live_after[pipe], named, slots);
            else
                page = layOutPipe(pipe, std::move(page), live_after[pipe], named, slots);
        }
        for (const auto & column : exported)
            placed.exports.push_back(position(page, column));
        placed.named = ids(named);
    }

    static std::vector<size_t> ids(const std::vector<const Kept *> & sources)
    {
        std::vector<size_t> all;
        for (const auto * source : sources)
            all.push_back(source->id);
        return all;
    }

    static size_t position(const std::vector<PageColumn> & page, const PageColumn & column)
    {
        const auto found = std::find(page.begin(), page.end(), column);
        RUNTIME_CHECK(found != page.end());
        return static_cast<size_t>(found - page.begin());
    }

    // The page after a pipe that is no join, for the page `page`.
    std::vector<PageColumn> layOutPipe(
        size_t pipe,
        std::vector<PageColumn> page,
        const std::set<PageColumn> & live,
        const std::vector<const Kept *> & named,
        FragmentColumns::Slots & slots) const
    {
        const auto & stated = fragment.pipes[pipe];
        for (const auto & column : read[pipe])
            slots.reads.push_back(position(page, column));
        if (stated.flags)
        {
            page.push_back({pipe + 1, 0, 0});
            return page;
        }
        std::vector<PageColumn> next;
        if (const auto & expand = stated.levels)
        {
            next.assign(live.begin(), live.end());
            for (size_t level = 0; level < expand->count; ++level)
            {
                for (const auto & column : next)
                    if (column.from == pipe + 1)
                        slots.levels.push_back({BoundFlashLevelColumn::NUMBER, expand->numbers[column.index][level]});
                    else
                        slots.levels.push_back(
                            {fragment.nullOn(column.source, pipe, level) ? BoundFlashLevelColumn::NULL_VALUE
                                                                         : BoundFlashLevelColumn::INPUT,
                             position(page, below(column, pipe))});
                for (const auto * source : named)
                    slots.absent.push_back(fragment.nullOn(source->source, pipe, level));
            }
            slots.sources = named.size();
            return next;
        }
        if (!stated.outputs)
            return page;
        for (size_t i = 0; i < page.size(); ++i)
            if (live.count(page[i]))
            {
                slots.carried.push_back(i);
                next.push_back(page[i]);
            }
        const size_t results = std::count(stated.outputs->begin(), stated.outputs->end(), std::nullopt);
        for (size_t i = 0; i < results; ++i)
            next.push_back({pipe + 1, i, 0});
        return next;
    }

    // The page after a join. `named` are the sources that a page names, before
    // and then after it.
    std::vector<PageColumn> layOutJoin(
        size_t pipe,
        const std::vector<PageColumn> & page,
        const std::set<PageColumn> & live,
        std::vector<const Kept *> & named,
        FragmentColumns::Slots & slots) const
    {
        const auto & join = *fragment.pipes[pipe].join;
        const size_t build_side = join.build_left ? 0 : 1;
        auto stated = std::make_shared<JoinColumns>();

        std::vector<Kept> own;
        for (const auto & one : kept)
            if (one.leaf >= join.first_leaf && one.leaf < join.first_leaf + join.build.leaves())
                own.push_back(
                    {one.id,
                     one.leaf - join.first_leaf,
                     fragment.sourceBelow(fragment.sourceAt(one.source, pipe), pipe)});
        stated->build = join.build.place(built[pipe], own);

        const auto add = [](JoinColumns::Page & to, std::pair<BoundFlashType, BoundFlashResult> column) {
            to.types.push_back(column.first);
            to.results.push_back(column.second);
        };
        auto & build_page = stated->pages[build_side];
        build_page.sources = stated->build->named;
        for (const auto & column : built[pipe])
            add(build_page, join.build.describe(column));
        auto & probe_page = stated->pages[1 - build_side];
        probe_page.sources = ids(named);
        for (const auto & column : page)
            add(probe_page, describe(column));

        const auto at = [&](size_t side, size_t reader) {
            const auto & column = joined[pipe][side][reader];
            return side == build_side ? column.index : position(page, column);
        };
        // As a place in both pages, first the left and then the right one.
        const auto pair = [&](size_t side, size_t slot) { return side ? stated->pages[0].types.size() + slot : slot; };
        for (auto key : join.keys)
        {
            key.left = at(0, key.left);
            key.right = at(1, key.right);
            stated->keys.push_back(key);
        }
        for (size_t side = 0; side < 2; ++side)
            stated->filters[side] = join.filters[side] == no_column ? no_column : at(side, join.filters[side]);
        for (const auto & [side, reader] : join.condition_reads)
            stated->condition_places.push_back(pair(side, at(side, reader)));

        std::vector<PageColumn> next(live.begin(), live.end());
        for (const auto & column : next)
            stated->output.push_back(
                column.from != pipe + 1               ? pair(1 - build_side, position(page, below(column, pipe)))
                    : column.index == ResultColumn::MARK ? no_column
                                                         : pair(build_side, column.index));
        for (const auto id : stated->build->named)
            named.push_back(&*std::find_if(kept.begin(), kept.end(), [&](const auto & one) { return one.id == id; }));
        slots.join = std::move(stated);
        return next;
    }

    std::pair<BoundFlashType, BoundFlashResult> describe(const PageColumn & column) const
    {
        const auto reader = known.find({column.from, column.index});
        // A Projection has all its results on its page, though nothing may read one.
        auto wanted = reader == known.end() ? Wanted{computed(column.from - 1, column.index), {}} : reader->second;
        wanted.column.source = column.source;
        return fragment.describe(wanted);
    }
};

std::shared_ptr<const FragmentColumns> Fragment::place(
    const std::vector<Wanted> & wanted,
    const std::vector<Kept> & kept) const
{
    Placement placement{.fragment = *this, .kept = kept};
    placement.layOut(wanted);
    return std::make_shared<FragmentColumns>(std::move(placement.placed));
}

std::vector<BoundFlashFragmentPipe> fragmentPipes(const Fragment & fragment, const FragmentColumns & placed)
{
    std::vector<BoundFlashFragmentPipe> pipes;
    for (const auto & pipe : fragment.pipes)
    {
        const auto & slots = placed.pipes[pipes.size()];
        BoundFlashLevels expand{};
        if (const size_t count = pipe.levels ? pipe.levels->count : 0)
            expand
                = {count, slots.levels.data(), slots.levels.size() / count, slots.absent.data(), slots.sources};
        pipes.push_back({
            .plan = pipe.plan.get(),
            .input_slots = slots.reads.data(),
            .input_count = slots.reads.size(),
            .carried_slots = slots.carried.data(),
            .carried_count = slots.carried.size(),
            .limit = pipe.limit ? &*pipe.limit : nullptr,
            .levels = expand,
            .join = nullptr,
            .order = pipe.order ? pipe.order->bound.get() : nullptr,
            .order_spill = nullptr,
            .window = pipe.window ? pipe.window->bound.get() : nullptr,
            .flags = pipe.flags,
        });
    }
    return pipes;
}
} // namespace DB::TiForthBound
