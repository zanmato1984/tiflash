#pragma once

#include <Flash/Coprocessor/DAGContext.h>
#include <Operators/OperatorProfileInfo.h>

#include <algorithm>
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
    explicit FoldedProfile(size_t members)
    {
        infos.reserve(members);
        for (size_t member = 0; member < members; ++member)
            infos.push_back(std::make_shared<OperatorProfileInfo>());
    }
    // `ids` names the executor of each member below the owner, from the source
    // upward. A member without a name computes the keys of the order above it.
    explicit FoldedProfile(std::span<const String> ids)
        : FoldedProfile(ids.size())
    {
        for (size_t member = 0; member < ids.size(); ++member)
            if (ids[member].empty())
                infos[member].reset();
    }
    // The owner is the last member, or an aggregation above them all. TiFlash
    // counts its rows itself.
    void add(const BoundFlashPipeCall & call)
    {
        auto member = call.member;
        const bool keys = member < infos.size() && !infos[member];
        member += keys;
        if (member >= infos.size())
            return;
        auto & info = *infos[member];
        if (!keys)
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
            if (ids[member].empty())
                continue;
            OperatorProfileInfos profiles;
            profiles.reserve(lanes.size());
            for (const auto * lane : lanes)
                profiles.push_back(lane->infos[member]);
            dag.addOperatorProfileInfos(ids[member], std::move(profiles));
        }
    }

private:
    OperatorProfileInfos infos;
    UInt64 time = 0;
};
} // namespace DB::TiForthBound
