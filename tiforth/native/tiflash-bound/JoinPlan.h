#pragma once
#include <DataStreams/RuntimeFilter.h>

#include <array>
#include <functional>

#include "BoundPlan.h"

namespace DB::TiForthBound
{
// A runtime filter that a scan on the probe side takes from a key of the build
// side.
struct KeyFilter
{
    RuntimeFilterPtr filter;
    size_t key; // among the keys of the join
    DataTypePtr type;
};
// A tipb::Join as TiForth's HashJoin takes it. Left and right are the children
// of the plan; which of them is built first does not change that.
struct JoinPlan
{
    // Conditions over the columns `reads` of some schema, bound as a Filter.
    struct Conditions
    {
        PlanPtr plan;
        ColumnReads reads;
    };

    BoundFlashJoinMode mode;
    bool build_left;
    std::vector<BoundFlashJoinKey> keys;
    // The key columns of the left and the right child.
    std::array<ColumnReads, 2> key_reads;
    // An outer join returns a row of the side it preserves without a partner when
    // these conditions on that side alone fail.
    std::optional<Conditions> left_filter, right_filter;
    // The conditions on a pair of rows, over the columns of the left child and
    // then those of the right one. TiForth evaluates them in this order. The
    // first `in_equalities` are the `=` of an IN: their NULL is not FALSE.
    std::optional<Conditions> pairs;
    size_t in_equalities = 0;
    // Not registered yet, so no scan waits for them.
    std::vector<KeyFilter> key_filters;
};
// The result that a fragment below the join computes as the column `slot` of a
// child, 0 for the left one.
using JoinInput = std::function<BoundFlashResult(size_t child, size_t slot)>;
// Throws TiFlash's own request error for a join that TiFlash does not take either.
std::variant<JoinPlan, ProgramDecline> bindJoin(
    const Context &,
    const tipb::Join &,
    const NamesAndTypes & left,
    const NamesAndTypes & right,
    const JoinInput &,
    Observation &);
} // namespace DB::TiForthBound
