// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <Columns/ColumnString.h>
#include <Columns/ColumnUtil.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/JoinV2/HashJoinRowLayout.h>
#include <benchmark/benchmark.h>
#include <common/unaligned.h>

#include <algorithm>
#include <compare>
#include <memory>
#include <numeric>
#include <optional>
#include <random>
#include <vector>

#include "../../../../tiforth/native/tiflash-bound/Gather.h"

/// Copying the build columns of a join's result, by TiForth's adapter and by
/// the two native joins. The rows are in random order and each is copied once
/// before any is copied again, as in a join on a key that is unique on both sides.
namespace DB::tests
{
namespace
{
using TiForthBound::HostChunks;
using TiForthBound::HostIndex;

constexpr size_t CHUNK_ROWS = 65536;
/// The rows of a result block, `join_v2_max_block_size`.
constexpr size_t PAGE_ROWS = 8192;
/// `join_v2_probe_prefetch_step` and `join_v2_probe_insert_batch_size`.
constexpr size_t PREFETCH_STEP = 16;
constexpr size_t INSERT_BATCH = 128;
constexpr size_t STRING_BYTES = 20;

struct Shape
{
    size_t rows;
    size_t columns;
    bool strings;

    explicit Shape(const benchmark::State & state)
        : rows(state.range(0))
        , columns(state.range(1))
        , strings(state.range(2) != 0)
    {}

    auto operator<=>(const Shape &) const = default;
};

Block makeHeader(const Shape & shape)
{
    DataTypePtr type;
    if (shape.strings)
        type = std::make_shared<DataTypeString>();
    else
        type = std::make_shared<DataTypeInt64>();
    Block header;
    for (size_t column = 0; column < shape.columns; ++column)
        header.insert({type->createColumn(), type, fmt::format("c{}", column)});
    return header;
}

Block makeBlock(const Block & header, size_t first, size_t rows)
{
    auto columns = header.cloneEmptyColumns();
    for (auto & column : columns)
    {
        column->reserve(rows);
        for (size_t row = first; row < first + rows; ++row)
        {
            if (auto * strings = typeid_cast<ColumnString *>(column.get()))
                strings->insertData(String(STRING_BYTES, static_cast<char>('a' + row % 26)).data(), STRING_BYTES);
            else
                typeid_cast<ColumnInt64 &>(*column).getData().push_back(row);
        }
    }
    return header.cloneWithColumns(std::move(columns));
}

/// Every row number once, in random order.
std::vector<UInt32> shuffled(size_t rows)
{
    std::vector<UInt32> order(rows);
    std::iota(order.begin(), order.end(), 0);
    std::shuffle(order.begin(), order.end(), std::mt19937_64(208));
    return order;
}

/// The build side as Blocks: what TiForth's adapter and the first native join keep.
struct BlockStore
{
    Block header;
    std::vector<Block> blocks;
    std::unique_ptr<const HostChunks> list;
    std::vector<UInt32> chunk;
    std::vector<UInt32> row;

    explicit BlockStore(const Shape & shape)
        : header(makeHeader(shape))
    {
        auto types = std::make_shared<DataTypes>();
        for (const auto & column : header)
            types->push_back(column.type);
        std::vector<std::unique_ptr<const HostChunks>> kept;
        std::vector<const HostChunks *> parts;
        for (size_t first = 0; first < shape.rows; first += CHUNK_ROWS)
        {
            blocks.push_back(makeBlock(header, first, std::min(CHUNK_ROWS, shape.rows - first)));
            const auto & block = blocks.back();
            kept.push_back(std::make_unique<const HostChunks>(types, block.getColumns(), block.rows()));
            parts.push_back(kept.back().get());
        }
        list = std::make_unique<const HostChunks>(types, parts);
        for (const auto position : shuffled(shape.rows))
        {
            chunk.push_back(position / CHUNK_ROWS);
            row.push_back(position % CHUNK_ROWS);
        }
    }
};

/// The build side as rows (HashJoinRowLayout.h): the next pointer, a BIGINT key
/// and the columns. As in HashJoinBuild.cpp, a row whose pointer and key would
/// cross a cache line starts at the next line.
struct RowStore
{
    static constexpr size_t HEADER_BYTES = sizeof(RowPtr) + sizeof(UInt64);

    Block header;
    std::vector<RowContainer> containers;
    RowPtrs rows;

    explicit RowStore(const Shape & shape)
        : header(makeHeader(shape))
    {
        RowPtrs in_order;
        for (size_t first = 0; first < shape.rows; first += CHUNK_ROWS)
        {
            const size_t count = std::min(CHUNK_ROWS, shape.rows - first);
            const auto block = makeBlock(header, first, count);
            PaddedPODArray<size_t> sizes(count, HEADER_BYTES);
            for (const auto & column : block)
                column.column->countSerializeByteSize(sizes);
            std::vector<size_t> starts;
            size_t end = 0;
            for (const size_t size : sizes)
            {
                end = (end + ROW_ALIGN - 1) / ROW_ALIGN * ROW_ALIGN;
                const size_t left = CPU_CACHE_LINE_SIZE - end % CPU_CACHE_LINE_SIZE;
                if (left < HEADER_BYTES)
                    end += left;
                starts.push_back(end);
                end += size;
            }
            auto & container = containers.emplace_back();
            container.data.resize(end, CPU_CACHE_LINE_SIZE);
            RowPtrs payload;
            for (size_t i = 0; i < count; ++i)
            {
                const RowPtr ptr = container.data.data() + starts[i];
                unalignedStore<RowPtr>(ptr, nullptr);
                unalignedStore<UInt64>(ptr + sizeof(RowPtr), first + i);
                in_order.push_back(ptr);
                payload.push_back(ptr + HEADER_BYTES);
            }
            for (const auto & column : block)
                column.column->serializeToPos(payload, 0, count, false);
        }
        for (const auto position : shuffled(shape.rows))
            rows.push_back(in_order[position]);
    }
};

/// Repeated runs of a case share one build side; the last one is freed first.
template <typename Data>
const Data & prepared(const Shape & shape)
{
    static std::unique_ptr<Data> data;
    static std::optional<Shape> last;
    if (last != shape)
    {
        data.reset();
        data = std::make_unique<Data>(shape);
        last = shape;
    }
    return *data;
}

/// Call `page` with the first row of the next page, over and over.
void forEachPage(benchmark::State & state, size_t rows, auto && page)
{
    size_t first = 0;
    for (auto _ : state)
    {
        page(first);
        first += PAGE_ROWS;
        if (first + PAGE_ROWS > rows)
            first = 0;
    }
    state.SetItemsProcessed(state.iterations() * PAGE_ROWS);
}

/// TiForth's adapter.
void gatherChunks(benchmark::State & state)
{
    const Shape shape(state);
    const auto & data = prepared<BlockStore>(shape);
    forEachPage(state, shape.rows, [&](size_t first) {
        benchmark::DoNotOptimize(data.list->gather(HostIndex{&data.chunk[first], &data.row[first], PAGE_ROWS}));
    });
}

/// The first native join: `insertFrom` for each row and column (JoinPartition.cpp).
void insertFromBlocks(benchmark::State & state)
{
    const Shape shape(state);
    const auto & data = prepared<BlockStore>(shape);
    forEachPage(state, shape.rows, [&](size_t first) {
        auto columns = data.header.cloneEmptyColumns();
        for (auto & column : columns)
            column->reserve(PAGE_ROWS);
        for (size_t i = first; i < first + PAGE_ROWS; ++i)
        {
            const auto & block = data.blocks[data.chunk[i]];
            for (size_t column = 0; column < columns.size(); ++column)
                columns[column]->insertFrom(*block.getByPosition(column).column, data.row[i]);
        }
        benchmark::DoNotOptimize(columns);
    });
}

/// The second native join. Its probe has read the pointer and the key of a row
/// before it copies the row, so `copies` off gives the part of the time that is
/// not the copy's.
template <bool copies>
void deserializeRows(benchmark::State & state)
{
    const Shape shape(state);
    const auto & data = prepared<RowStore>(shape);
    RowPtrs batch;
    forEachPage(state, shape.rows, [&](size_t first) {
        auto columns = data.header.cloneEmptyColumns();
        if constexpr (copies)
        {
            for (auto & column : columns)
                column->reserveAlign(PAGE_ROWS, FULL_VECTOR_SIZE_AVX2);
        }
        UInt64 keys = 0;
        for (size_t i = first; i < first + PAGE_ROWS; ++i)
        {
            if (i + PREFETCH_STEP < data.rows.size())
                __builtin_prefetch(data.rows[i + PREFETCH_STEP]);
            const RowPtr ptr = data.rows[i];
            keys += unalignedLoad<UInt64>(ptr + sizeof(RowPtr)) + (getNextRowPtr(ptr) != nullptr);
            batch.push_back(ptr + RowStore::HEADER_BYTES);
            if (batch.size() < INSERT_BATCH && i + 1 < first + PAGE_ROWS)
                continue;
            if constexpr (copies)
            {
                for (auto & column : columns)
                    column->deserializeAndInsertFromPos(batch, true);
            }
            batch.clear();
        }
        if constexpr (copies)
        {
            for (auto & column : columns)
                column->flushNTAlignBuffer();
        }
        benchmark::DoNotOptimize(keys);
        benchmark::DoNotOptimize(columns);
    });
}

/// Build rows, columns, and whether they are strings of 20 bytes.
void shapes(benchmark::internal::Benchmark * bench)
{
    bench->ArgNames({"rows", "columns", "strings"});
    for (const Int64 columns : {1, 10, 50})
        bench->Args({1'000'000, columns, 0});
    for (const Int64 columns : {1, 10})
        bench->Args({10'000'000, columns, 0});
    for (const Int64 columns : {1, 10})
        bench->Args({1'000'000, columns, 1});
}

BENCHMARK(gatherChunks)->Apply(shapes);
BENCHMARK(insertFromBlocks)->Apply(shapes);
BENCHMARK_TEMPLATE(deserializeRows, true)->Apply(shapes);
BENCHMARK_TEMPLATE(deserializeRows, false)->Apply(shapes);
} // namespace
} // namespace DB::tests
