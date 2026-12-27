#pragma once

#include <Core/ColumnsWithTypeAndName.h>

#include <memory>
#include <vector>

#include "BoundPlan.h"
#include "Fragment.h"
#include "Gather.h"

namespace DB::TiForthBound
{
// The columns of a fragment's result that stay with the host and are of one
// source: they take the same rows of the blocks of one leaf. An Expand or an
// outer join makes further sources of a leaf, and a column of its blocks can
// then be in several.
class HostColumns
{
public:
    // Those of `result` that are of `source`. `origins` says where each column of
    // `result` comes from, and `read` which columns of the leaf TiForth reads.
    HostColumns(
        const Block & result,
        const std::vector<ResultColumn> & origins,
        const Fragment::Kept & source,
        const Names & read);

    const HostTypes & types() const { return column_types; }
    // The source as each run and join of the fragment takes it.
    const BoundFlashColumns * handle() const { return shared.get(); }
    // Those of `block`, for TiForth.
    BoundFlashChunks share(const Block & block) const;
    // Put the columns of a page into their places in a result.
    void place(const Columns & page, ColumnsWithTypeAndName & into) const;

private:
    Names names; // of the leaf's blocks
    HostTypes column_types; // of the result
    // TiForth reads the values of this column where the block has them.
    std::vector<bool> lent;
    // Each result column that is one of them, and which.
    std::vector<std::pair<size_t, size_t>> places;
    std::shared_ptr<BoundFlashColumns> shared;
};
// By their numbers in the FragmentColumns.
using HostSources = std::vector<HostColumns>;

using JoinRunPtr = std::shared_ptr<BoundFlashJoinRun>;
// Why a join does not run in TiForth, or the join.
std::variant<JoinRunPtr, ProgramDecline> makeJoin(
    const Join &,
    const JoinColumns &,
    const HostSources &,
    size_t page_rows,
    Observation &);

// What the lanes of a pipeline run over the blocks of a fragment's source.
struct FragmentRun
{
    const Fragment & fragment;
    FragmentColumnsPtr columns;
    std::shared_ptr<const HostSources> host;
    // The join of each pipe that is one.
    std::vector<JoinRunPtr> joins;
    // Push a block in several ranges of rows when its bytes would overflow
    // Arrow's 32-bit offsets.
    bool split_oversized_input;
};
// TiFlash takes the pages: `result`, whose columns come from `origins`.
void install(
    PipelineExecutorContext &,
    PipelineExecGroupBuilder &,
    Context &,
    const String & req,
    const String & executor_id,
    const FragmentRun &,
    const Block & result,
    const std::vector<ResultColumn> & origins,
    Observation &);
// The build side of `join`, whose run is `target`, takes the pages.
void installBuild(
    PipelineExecutorContext &,
    PipelineExecGroupBuilder &,
    Context &,
    const String & req,
    const String & executor_id,
    const FragmentRun &,
    const Join & join,
    const JoinColumns &,
    const JoinRunPtr & target,
    Observation &);
} // namespace DB::TiForthBound
