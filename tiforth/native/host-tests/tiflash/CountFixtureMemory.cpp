#include <DataStreams/MockTableScanBlockInputStream.h>
#include <Operators/BlockInputStreamSourceOp.h>

#include "../../tiflash-pipeline-count/State.h"

namespace DB::TiForthCount
{
size_t observeMockScan(const SourceOp & source, size_t page_rows)
{
    const auto & wrapper = dynamic_cast<const BlockInputStreamSourceOp &>(source);
    auto & scan = dynamic_cast<MockTableScanBlockInputStream &>(*wrapper.impl);
    if (page_rows)
        scan.max_block_size = page_rows;

    // Observe the columns cut by the stock fixture planner and retained by
    // the scan for the entire request. In the small quota controls the read
    // batch size is set independently of the single-row result pages.
    size_t bytes = 0;
    for (const auto & column : scan.columns)
        bytes += column.column->allocatedBytes();
    return bytes;
}
}
