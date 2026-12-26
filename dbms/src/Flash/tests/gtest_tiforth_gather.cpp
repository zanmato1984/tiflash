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

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeNullable.h>
#include <TestUtils/FunctionTestUtils.h>
#include <TestUtils/TiFlashTestBasic.h>

#include <functional>

#include "../../../../tiforth/native/tiflash-bound/Gather.h"

namespace DB::tests
{
namespace
{
using TiForthBound::HostChunks;
using TiForthBound::HostIndex;
using TiForthBound::HostRun;

constexpr UInt32 NO_ROW = HostIndex::NO_ROW;
constexpr UInt32 NO_CHUNK = HostRun::NO_CHUNK;

// A page long enough that its first rows are prefetched and its last are not.
constexpr size_t PAGE_ROWS = 100;

using MakeColumn = std::function<ColumnWithTypeAndName(size_t chunk, size_t rows)>;

template <typename T>
MakeColumn numbers()
{
    return [](size_t chunk, size_t rows) {
        InferredDataVector<T> values;
        for (size_t row = 0; row < rows; ++row)
            values.push_back(static_cast<typename TypeTraits<T>::FieldType>(chunk * 50 + row + 1));
        return createColumn<T>(values);
    };
}

template <typename T>
MakeColumn decimals(UInt32 precision, UInt32 scale)
{
    return [=](size_t chunk, size_t rows) {
        std::vector<String> values;
        for (size_t row = 0; row < rows; ++row)
            values.push_back(fmt::format("{}{}.5", row % 2 ? "-" : "", chunk * 100 + row));
        return createColumn<T>(std::make_tuple(precision, scale), values);
    };
}

// Lengths from an empty string to one of several copies of 16 bytes, some with
// a zero byte inside.
ColumnWithTypeAndName strings(size_t chunk, size_t rows)
{
    InferredDataVector<String> values;
    for (size_t row = 0; row < rows; ++row)
    {
        String value(row * 7 % 60, static_cast<char>('a' + chunk));
        if (value.size() > 3)
            value[2] = '\0';
        values.push_back(value);
    }
    return createColumn<String>(values);
}

ColumnWithTypeAndName vectors(size_t chunk, size_t rows)
{
    InferredDataVector<Array> values;
    for (size_t row = 0; row < rows; ++row)
    {
        Array value;
        for (size_t i = 0; i < row % 4; ++i)
            value.push_back(static_cast<Float64>(chunk * 10 + i));
        values.push_back(value);
    }
    return createVecFloat32Column<Array>(values);
}

ColumnWithTypeAndName constants(size_t chunk, size_t rows)
{ return createConstColumn<Int64>(rows, 1000 + chunk); }

// `column` as Nullable, with a NULL in each third row.
ColumnWithTypeAndName withNulls(ColumnWithTypeAndName column)
{
    auto map = ColumnUInt8::create();
    for (size_t row = 0; row < column.column->size(); ++row)
        map->insert(Field(static_cast<UInt64>(row % 3 == 1)));
    return {ColumnNullable::create(column.column, std::move(map)), makeNullable(column.type), column.name};
}

class TiForthGatherTest : public ::testing::Test
{
protected:
    using Location = std::pair<UInt32, UInt32>;

    // Three chunks with one column. `nulls` says which of them have NULLs.
    static std::vector<Block> makeBlocks(const MakeColumn & make, UInt32 nulls)
    {
        std::vector<Block> blocks;
        for (size_t chunk = 0; chunk < 3; ++chunk)
        {
            auto column = make(chunk, 40 + chunk);
            if (nulls & (1 << chunk))
                column = withNulls(std::move(column));
            column.name = "c";
            Block block;
            block.insert(std::move(column));
            blocks.push_back(std::move(block));
        }
        return blocks;
    }

    static Block makeHeader(const Block & block, bool nullable)
    {
        const auto & column = block.getByPosition(0);
        const auto type = nullable ? makeNullable(column.type) : column.type;
        Block header;
        header.insert({type->createColumn(), type, column.name});
        return header;
    }

    static std::shared_ptr<const HostChunks> makeList(const Block & header, const std::vector<Block> & blocks)
    {
        std::vector<std::shared_ptr<const HostChunks>> parts;
        for (const auto & block : blocks)
            parts.push_back(std::make_shared<HostChunks>(header, block));
        return std::make_shared<HostChunks>(header, parts);
    }

    // One field at a time, as slow as it is plain.
    static Block expect(const Block & header, const std::vector<Block> & blocks, const std::vector<Location> & rows)
    {
        auto columns = header.cloneEmptyColumns();
        for (const auto & [chunk, row] : rows)
        {
            if (row == NO_ROW)
                columns[0]->insertDefault();
            else
                columns[0]->insert((*blocks[chunk].getByPosition(0).column)[row]);
        }
        return header.cloneWithColumns(std::move(columns));
    }

    static Block gather(const HostChunks & list, const std::vector<Location> & rows, bool names_chunks)
    {
        std::vector<UInt32> chunk;
        std::vector<UInt32> row;
        for (const auto & location : rows)
        {
            chunk.push_back(location.first);
            row.push_back(location.second);
        }
        return list.gather(HostIndex{names_chunks ? chunk.data() : nullptr, row.data(), row.size()});
    }

    static void check(const MakeColumn & make)
    {
        for (UInt32 nulls : {0b000, 0b010, 0b111})
        {
            const auto blocks = makeBlocks(make, nulls);
            for (bool nullable : {false, true})
            {
                if (!nullable && nulls != 0)
                    continue;
                const auto header = makeHeader(blocks[0], nullable);
                const auto list = makeList(header, blocks);
                ASSERT_EQ(list->chunks(), 3);

                std::vector<Location> many;
                std::vector<Location> one;
                for (size_t i = 0; i < PAGE_ROWS; ++i)
                {
                    many.emplace_back(i * 5 % 3, i * 17 % 40);
                    one.emplace_back(1, i * 17 % 41);
                }
                ASSERT_BLOCK_EQ(expect(header, blocks, many), gather(*list, many, true));
                const HostChunks single(header, blocks[1]);
                ASSERT_BLOCK_EQ(expect(header, blocks, one), gather(single, one, false));
                ASSERT_BLOCK_EQ(header, gather(*list, {}, true));

                std::vector<HostRun> runs{{2, 40, 2}, {0, 0, 40}, {1, 7, 1}, {1, 7, 1}, {1, 3, 0}};
                std::vector<Location> run_rows{{2, 40}, {2, 41}};
                for (UInt32 i = 0; i < 40; ++i)
                    run_rows.emplace_back(0, i);
                run_rows.insert(run_rows.end(), 2, {1, 7});

                if (nullable)
                {
                    // A missing row's chunk is not to be looked at.
                    for (size_t i = 0; i < PAGE_ROWS; i += 4)
                    {
                        many[i] = {NO_CHUNK, NO_ROW};
                        one[i] = {NO_CHUNK, NO_ROW};
                    }
                    ASSERT_BLOCK_EQ(expect(header, blocks, many), gather(*list, many, true));
                    ASSERT_BLOCK_EQ(expect(header, blocks, one), gather(single, one, false));
                    runs.push_back({NO_CHUNK, 0, 3});
                    run_rows.insert(run_rows.end(), 3, {NO_CHUNK, NO_ROW});
                }
                ASSERT_BLOCK_EQ(expect(header, blocks, run_rows), list->gather(runs));
            }
        }
    }
};
} // namespace

TEST_F(TiForthGatherTest, FixedWidths)
try
{
    check(numbers<UInt8>());
    check(numbers<Int16>());
    check(numbers<UInt32>());
    check(numbers<Int64>());
    check(numbers<Float32>());
    check(numbers<Float64>());
    check(decimals<Decimal32>(9, 1));
    check(decimals<Decimal64>(15, 1));
    check(decimals<Decimal128>(30, 1));
    check(decimals<Decimal256>(60, 1));
}
CATCH

TEST_F(TiForthGatherTest, StringsVectorsAndConstants)
try
{
    check(strings);
    check(vectors);
    check(constants);
}
CATCH

// A page that is one whole block takes its columns as they are. A source that
// can be left out still gets its null map.
TEST_F(TiForthGatherTest, WholeBlockIsNotCopied)
try
{
    const auto blocks = makeBlocks(numbers<Int64>(), 0);
    const std::vector<HostRun> whole{{1, 0, 41}};
    {
        const auto list = makeList(makeHeader(blocks[0], false), blocks);
        const auto result = list->gather(whole);
        ASSERT_EQ(result.getByPosition(0).column.get(), blocks[1].getByPosition(0).column.get());
    }
    {
        const auto header = makeHeader(blocks[0], true);
        const auto result = makeList(header, blocks)->gather(whole);
        const auto & column = typeid_cast<const ColumnNullable &>(*result.getByPosition(0).column);
        ASSERT_EQ(column.getNestedColumnPtr().get(), blocks[1].getByPosition(0).column.get());
        ASSERT_BLOCK_EQ(header, result.cloneEmpty());
    }
}
CATCH

// All rows of the source are missing, and no block of it was ever kept.
TEST_F(TiForthGatherTest, EmptyListHasOnlyMissingRows)
try
{
    const auto blocks = makeBlocks(strings, 0);
    const auto header = makeHeader(blocks[0], true);
    const HostChunks empty(header, std::vector<std::shared_ptr<const HostChunks>>{});
    const std::vector<Location> rows(PAGE_ROWS, Location{NO_CHUNK, NO_ROW});
    ASSERT_BLOCK_EQ(expect(header, blocks, rows), gather(empty, rows, true));
    ASSERT_BLOCK_EQ(expect(header, blocks, rows), empty.gather(std::vector<HostRun>{{NO_CHUNK, 0, PAGE_ROWS}}));
}
CATCH

TEST_F(TiForthGatherTest, RefusesRowsThatCannotBe)
try
{
    const auto blocks = makeBlocks(numbers<Int64>(), 0);
    const auto list = makeList(makeHeader(blocks[0], false), blocks);
    ASSERT_THROW(gather(*list, {{0, 1}, {0, NO_ROW}}, true), DB::Exception);
    ASSERT_THROW(list->gather(std::vector<HostRun>{{NO_CHUNK, 0, 1}}), DB::Exception);
    ASSERT_THROW(list->gather(std::vector<HostRun>{{0, 39, 2}}), DB::Exception);
    ASSERT_THROW(list->gather(std::vector<HostRun>{{3, 0, 1}}), DB::Exception);
    // The header must say that a column has NULLs.
    ASSERT_THROW(HostChunks(makeHeader(blocks[0], false), makeBlocks(numbers<Int64>(), 1)[0]), DB::Exception);
}
CATCH
} // namespace DB::tests
