#pragma once

#include <Common/Logger.h>
#include <Core/Types.h>
#include <Flash/Pipeline/Exec/PipelineExecBuilder.h>
#include <Operators/Operator.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "BoundBridge.h"

namespace DB
{
class Context;
}

namespace DB::TiForthBound
{
// A unary fragment has one potential import edge and one potential export
// edge. Each physical group holds one receipt across its tasks and phases.
class FragmentBoundaryReceipt
{
public:
    FragmentBoundaryReceipt(String stmt_, String plan_id_, LoggerPtr log_);
    ~FragmentBoundaryReceipt();

    void open() { opened.store(true, std::memory_order_relaxed); }
    void addLane(UInt64 imported, UInt64 exported, UInt64 in_ns, UInt64 out_ns);

private:
    const String stmt;
    const String plan_id;
    const LoggerPtr log;
    std::atomic_bool opened{false};
    std::mutex lanes;
    UInt64 import_pages = 0, export_pages = 0, import_ns = 0, export_ns = 0;
};

std::shared_ptr<FragmentBoundaryReceipt> fragmentBoundaryReceipt(
    const Context &,
    const String & plan_id,
    const String & request_id);

// The boundary conversion of one TiForth operator lane (plan #190 section 10),
// written to the route receipt when the operator is destroyed. A lane exists
// only with the receipt; without it the operator holds null and reads no clock.
// All times are on TiFlash's coarse clock, a few reads per block.
//   in:  from the Block's arrival (transformImpl/writeImpl) until the bridge's
//        arrays::import returns, host staging and the bridge's part together.
//   out: from the bridge's output terminal taking its batch until the native
//        columns are in a Block. Gathering the rows a batch carries comes
//        before it and is TiForth's execution (materialize_ns), as the native
//        Filter does the same to the columns it hands on.
// The bridge's DECIMAL conversion repeats the host's packing, and a crossing
// between two adjacent TiForth operators of one pipeline lane is a host round
// trip inside what will be one fragment: both are TiForth's loss, recorded
// apart from the boundary and left in tiforth_exec_ns.
class BoundaryLane
{
public:
    BoundaryLane(const Context &, const String & plan_id, const String & op, size_t lane, const LoggerPtr &);
    ~BoundaryLane();
    BoundaryLane(const BoundaryLane &) = delete;
    BoundaryLane & operator=(const BoundaryLane &) = delete;

    BoundFlashBoundary * bridge() { return &exchange; }
    UInt64 now() const { return exchange.clock(); }

    // The operator's own time: its outermost calls.
    class Call
    {
    public:
        explicit Call(BoundaryLane * lane_)
            : lane(lane_)
        {
            if (lane && !lane->depth++)
                lane->arrived = lane->entered = lane->now();
        }
        ~Call()
        {
            if (lane && !--lane->depth)
                lane->total += lane->now() - lane->entered;
        }
        Call(const Call &) = delete;
        Call & operator=(const Call &) = delete;

    private:
        BoundaryLane * lane;
    };

    // When the Block a page is described from arrived: the call's entry for
    // its first page, otherwise now.
    UInt64 arrival()
    {
        const auto at = arrived ? arrived : now();
        arrived = 0;
        return at;
    }
    // Host staging of a described page: live until the bridge releases it.
    void staged(size_t bytes, size_t rows)
    {
        in_staged += bytes;
        in_rows += rows;
        ++in_blocks;
        tiflash_boundary_add(live.get(), static_cast<int64_t>(bytes));
    }
    const std::shared_ptr<const BoundFlashLive> & liveBytes() const { return live; }
    void openFragment() const;
    void attachFragment(const std::shared_ptr<FragmentBoundaryReceipt> & receipt) { fragment = receipt; }
    void beforeImport() { exchange.imported_at = 0; }
    void imported(UInt64 since)
    {
        if (exchange.imported_at)
        {
            ++imported_pages;
            if (exchange.imported_at > since)
                in_span += exchange.imported_at - since;
        }
    }
    // Native columns written from a bridge batch that is still alive. Ends the
    // output span the bridge started.
    void written(size_t bytes, size_t rows)
    {
        out_bytes += bytes;
        out_rows += rows;
        ++exported_pages;
        tiflash_boundary_add(live.get(), static_cast<int64_t>(bytes));
        tiflash_boundary_add(live.get(), -static_cast<int64_t>(bytes));
        if (exchange.output_at)
            out_span += now() - exchange.output_at;
        exchange.output_at = 0;
    }
    // Host placement of written columns into the result Block.
    void placed(UInt64 since) { out_span += now() - since; }
    // The host applying the kept rows to its own columns, as its Filter does.
    void filtered(UInt64 since) { exchange.materialize_ns += now() - since; }

    bool round_trip_in = false, round_trip_out = false;

private:
    String stmt, plan_id, op;
    size_t lane;
    LoggerPtr log;
    std::shared_ptr<const BoundFlashLive> live;
    std::shared_ptr<FragmentBoundaryReceipt> fragment;
    BoundFlashBoundary exchange{};
    size_t depth = 0;
    UInt64 entered = 0, arrived = 0, total = 0;
    UInt64 in_span = 0, in_staged = 0, in_rows = 0, in_blocks = 0;
    UInt64 out_span = 0, out_bytes = 0, out_rows = 0;
    UInt64 imported_pages = 0, exported_pages = 0;
};
using BoundaryLanePtr = std::unique_ptr<BoundaryLane>;

// The lane of a TiForth operator: null without the route receipt.
BoundaryLanePtr boundaryLane(const Context &, const String & plan_id, const String & op, size_t lane, const LoggerPtr &);

// A TiForth operator that keeps a receipt lane.
struct Metered
{
    BoundaryLanePtr boundary;

    void addOpenRecord(String line)
    {
        if (!open_records)
            open_records = std::make_unique<std::vector<String>>();
        open_records->push_back(std::move(line));
    }

    void recordOpen(const LoggerPtr &) const;

private:
    std::unique_ptr<std::vector<String>> open_records;
};

// Before `op` joins a pipeline lane: when the operator before it is also
// TiForth, the Block between them is a host round trip for both.
inline void linkLane(const PipelineExecBuilder & builder, Metered & op)
{
    Operator * before = builder.transform_ops.empty() ? static_cast<Operator *>(builder.source_op.get())
                                                      : builder.transform_ops.back().get();
    auto * upstream = dynamic_cast<Metered *>(before);
    if (!op.boundary || !upstream || !upstream->boundary)
        return;
    upstream->boundary->round_trip_out = true;
    op.boundary->round_trip_in = true;
}
} // namespace DB::TiForthBound
