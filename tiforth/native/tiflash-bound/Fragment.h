#pragma once

#include <Flash/Coprocessor/FineGrainedShuffle.h>
#include <Flash/Planner/PlanType.h>

#include <array>
#include <memory>
#include <optional>
#include <vector>

#include "BoundPlan.h"
#include "JoinPlan.h"

namespace DB::TiForthBound
{
struct Join;

// A column that something reads, and how it declares a column of the host.
struct Wanted
{
    ResultColumn column;
    std::optional<BoundFlashType> type;
};

// The executors that TiForth runs as one over the blocks of `source`, from the
// source upward. The build side of a join among them is a fragment too.
class Fragment
{
public:
    // For each output of a Projection or an Expand, the child slot it passes on;
    // nothing for a result of the program or a number.
    using Outputs = std::vector<std::optional<size_t>>;
    // What each level of an Expand puts into its outputs.
    struct Levels
    {
        size_t count;
        // For each output, the levels that make it NULL.
        std::vector<std::vector<bool>> nulls;
        // For each output that no child slot has, its number on each level.
        std::vector<std::vector<UInt64>> numbers;
    };
    // How a TopN, with a limit, or a Sort orders the rows of its input.
    struct Order
    {
        std::shared_ptr<BoundFlashOrder> bound;
        std::optional<UInt64> limit;
        // Each lane orders its own rows. Otherwise the first lane hands on all.
        bool per_lane;
    };
    // The functions of a Window, whose results are the plan of its pipe.
    struct Window
    {
        std::shared_ptr<const BoundFlashWindow> bound;
        // Each lane has partitions of its own. Otherwise one lane has all rows.
        bool per_lane;
    };
    // What one pipe of TiForth does: a Projection has a plan and outputs, a
    // Filter only a plan, an Expand outputs and levels, and an order outputs. Its
    // keys are what it reads. A Window has the plan and the outputs of a Projection.
    struct Pipe
    {
        String id; // of the executor
        PlanType type;
        PlanPtr plan;
        ColumnReads reads;
        std::optional<Outputs> outputs;
        std::optional<UInt64> limit;
        std::optional<Levels> levels;
        std::shared_ptr<const Join> join;
        std::optional<Order> order;
        std::optional<Window> window;
        // The conditions of a join on this side alone. The rows that fail them
        // stay, and the join reads which ones did.
        bool flags = false;
        // A Projection for the keys of the order above it that are no columns.
        bool computes_keys = false;
        std::vector<ResultColumn> inputs; // of `reads`

        // Whether it is all that its executor does.
        bool isExecutor() const { return !flags && !computes_keys; }
    };

    // No executor yet, over the blocks of `source`.
    explicit Fragment(PhysicalPlanNodePtr source);

    // Run `pipe` above the others. `columns` are then those of its schema.
    void append(Pipe pipe);
    // The join `id` of two fragments, the left and the right input of `plan`.
    static Fragment joined(
        const String & id,
        JoinPlan plan,
        std::array<Fragment, 2> inputs,
        const FineGrainedShuffle & build_shuffle);

    // The node whose blocks are the leaf `leaf`: 0 is the fragment's own source.
    // Then come those of each join's build side.
    const PhysicalPlanNodePtr & source(size_t leaf = 0) const;
    size_t leaves() const { return leaf_count; }

    bool hasLimit() const;
    bool hasExpand() const;
    bool hasJoin() const;
    bool hasOrder() const;
    bool hasWindow() const;
    // Whether all rows come on the first lane, in one order.
    bool endsOnOneLane() const;
    // Whether the first pipe wants the rows of all lanes on one.
    bool readsOneLane() const;
    // The partitions of its source, if its lanes still have them.
    FineGrainedShuffle shuffle() const;
    // The executors with their types, without those of the build sides, and for
    // each pipe the position of its executor. The position of a pipe that works for
    // a join or an order further up is that of the join or the order.
    FoldedRoutes executors() const;
    std::vector<size_t> executorsOfPipes() const;

    // The result that an expression above the fragment reads as `column`.
    BoundFlashResult result(const ResultColumn & column) const;
    // The names of the columns that TiForth reads of each leaf, added to `read`.
    void readNames(std::vector<Names> & read, size_t first_leaf = 0) const;

    // A source of the columns that stay with the host, by its number among
    // those of the whole statement's fragment, as the last page has it.
    struct Kept
    {
        size_t id;
        size_t leaf, source;
    };
    // Take the columns of the source's blocks that the pipes, or `wanted`, read.
    // Between the pipes a Projection, an Expand or a join keeps only what a later
    // pipe or `wanted` reads.
    std::shared_ptr<const FragmentColumns> place(
        const std::vector<Wanted> & wanted,
        const std::vector<Kept> & kept) const;

    std::vector<Pipe> pipes;
    std::vector<ResultColumn> columns; // of the last executor's schema

private:
    // The columns of one source that an Expand makes NULL on the same levels, or
    // an outer join for the rows without a partner. Above it they are a source of
    // their own.
    struct Nulled
    {
        size_t pipe; // of the Expand or the join
        size_t below; // the source in its input
        std::vector<bool> levels; // none for a join
        bool operator==(const Nulled &) const = default;
    };
    // A column of a page: from 0, the column `index` of the source's page; from
    // pipe + 1, the result `index` of that pipe. A join brings in the columns of
    // its build side's last page.
    struct PageColumn
    {
        size_t from, index, source;
        auto operator<=>(const PageColumn &) const = default;
    };
    struct Placement;

    size_t nulledSource(size_t source, const std::vector<bool> & levels);
    // The source in the input of `pipe` of the columns of `source` in its page.
    size_t sourceBelow(size_t source, size_t pipe) const;
    // That source of the last page, or of a page above `pipe`, in its page.
    size_t sourceAt(size_t source, size_t pipe) const;
    // Whether `level` of the Expand `pipe` makes the columns of `source` NULL.
    bool nullOn(size_t source, size_t pipe, size_t level) const;
    // The join that brings in the columns of `leaf`.
    size_t joinOf(size_t leaf) const;
    // How a program that reads `wanted` sees it.
    std::pair<BoundFlashType, BoundFlashResult> describe(const Wanted & wanted) const;

    PhysicalPlanNodePtr source_node;
    size_t leaf_count = 1;
    std::vector<Nulled> nulled; // the source n is nulled[n - 1]
};

// The probe side of a join is the fragment that has it.
struct Join
{
    BoundFlashJoinMode mode;
    bool build_left;
    Fragment build;
    FineGrainedShuffle build_shuffle;
    // The first leaf of the build side among those of the fragment.
    size_t first_leaf;
    // The columns that the join reads of its left and of its right input.
    std::array<std::vector<Wanted>, 2> reads;
    // A key, a filter and a condition name a column by its place in `reads`.
    std::vector<BoundFlashJoinKey> keys;
    std::array<size_t, 2> filters;
    PlanPtr conditions;
    std::vector<std::pair<size_t, size_t>> condition_reads; // the input and the place
    size_t in_equalities;
    std::vector<KeyFilter> key_filters;
};

// The pipes for the bridge, which point into the fragment and into `placed`. The
// joins still lack their handles.
std::vector<BoundFlashFragmentPipe> fragmentPipes(const Fragment &, const FragmentColumns & placed);
} // namespace DB::TiForthBound
