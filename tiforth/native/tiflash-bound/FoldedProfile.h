#pragma once

#include <Flash/Coprocessor/DAGContext.h>
#include <Operators/OperatorProfileInfo.h>

#include <algorithm>
#include <numeric>
#include <span>
#include <utility>
#include <vector>

#include "BoundBridge.h"

namespace DB::TiForthBound
{
// The execution statistics, on one lane, of the TiDB executors that run inside
// another executor's TiForth operator. TiFlash counts rows and time per
// operator, so it sees only the owner. Bytes stay zero: the rows between
// members are never TiFlash Blocks.
class FoldedProfile
{
public:
    // Each member has a pipe.
    explicit FoldedProfile(size_t members)
        : FoldedProfile(members, std::vector<size_t>(members))
    { std::iota(executors.begin(), executors.end(), 0); }
    // `executors_` has the member of each pipe, or `members` for one of the owner.
    // TiFlash counts the owner's rows itself.
    FoldedProfile(size_t members, std::vector<size_t> executors_)
        : executors(std::move(executors_))
    {
        infos.reserve(members);
        for (size_t member = 0; member < members; ++member)
            infos.push_back(std::make_shared<OperatorProfileInfo>());
    }
    void add(const BoundFlashPipeCall & call)
    {
        const size_t pipe = call.member;
        if (pipe >= executors.size() || executors[pipe] >= infos.size())
            return;
        auto & info = *infos[executors[pipe]];
        // The last pipe of an executor hands on its rows.
        if (pipe + 1 == executors.size() || executors[pipe + 1] != executors[pipe])
        {
            info.rows += call.rows;
            info.blocks += call.rows != 0;
        }
        info.execution_time += call.nanoseconds;
        time += call.nanoseconds;
    }
    // TiFlash timed the owner's operator with its members inside.
    void excludeFrom(OperatorProfileInfo & owner) const
    { owner.execution_time -= std::min(owner.execution_time, time); }

    static void publish(DAGContext & dag, std::span<const String> ids, std::span<const FoldedProfile * const> lanes)
    {
        for (size_t member = 0; member < ids.size(); ++member)
        {
            OperatorProfileInfos profiles;
            profiles.reserve(lanes.size());
            for (const auto * lane : lanes)
                profiles.push_back(lane->infos[member]);
            dag.addOperatorProfileInfos(ids[member], std::move(profiles));
        }
    }

private:
    std::vector<size_t> executors;
    OperatorProfileInfos infos;
    UInt64 time = 0;
};
} // namespace DB::TiForthBound
