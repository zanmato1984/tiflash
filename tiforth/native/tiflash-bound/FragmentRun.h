#pragma once

#include <Core/ColumnsWithTypeAndName.h>
#include <Flash/Coprocessor/DAGContext.h>

#include <memory>
#include <optional>
#include <vector>

#include "../tiflash-spill/Files.h"
#include "../tiflash-spill/JoinSpillContext.h"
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

// How a join keeps to a limit on its memory.
struct JoinSpill
{
    TiForthSpill::FilesPtr files;
    TiForthSpill::JoinSpillContextPtr context;
    // How much of the build side stays in memory.
    size_t target_build_bytes;
    // Of a page in the files.
    size_t max_page_rows;
};
// One join of a query for the runs that build and probe it.
struct JoinRun
{
    std::unique_ptr<BoundFlashJoinRun, decltype(&tiflash_drop_join)> run;
    // The files have the reason when a run fails that cannot write or read them.
    // Both are null for a join that keeps its build side in memory.
    TiForthSpill::FilesPtr files;
    TiForthSpill::JoinSpillContextPtr context;
    // For the statistics of the query. Null for a join that never runs.
    JoinProfileInfoPtr profile;
    // Without a key a join has no hash table to report.
    bool has_key;

    // Fill `profile`, once, when no lane probes the join any more.
    void report() const;
};
using JoinRunPtr = std::shared_ptr<const JoinRun>;
// Why a join does not run in TiForth, or the join.
std::variant<JoinRunPtr, ProgramDecline> makeJoin(
    const Join &,
    const JoinColumns &,
    const HostSources &,
    size_t page_rows,
    const std::optional<JoinSpill> &,
    JoinProfileInfoPtr,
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
