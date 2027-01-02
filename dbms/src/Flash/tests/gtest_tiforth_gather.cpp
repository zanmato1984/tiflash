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

#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeNullable.h>
#include <TestUtils/FunctionTestUtils.h>
#include <TestUtils/TiFlashTestBasic.h>

#include <ext/scope_guard.h>
#include <functional>
#include <string_view>

#include "../../../../tiforth/native/tiflash-bound/Gather.h"

namespace DB::tests
{
namespace
{
using TiForthBound::HostChunks;
using TiForthBound::HostIndex;
using TiForthBound::HostRun;
using TiForthBound::HostTypes;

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
{
    return createConstColumn<Int64>(rows, 1000 + chunk);
}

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

    static HostTypes typesOf(const Block & header)
    {
        return std::make_shared<const DataTypes>(DataTypes{header.getByPosition(0).type});
    }

    static std::unique_ptr<const HostChunks> makeChunk(const Block & header, const Block & block)
    {
        return std::make_unique<const HostChunks>(typesOf(header), block.getColumns(), block.rows());
    }

    static std::unique_ptr<const HostChunks> makeList(const Block & header, const std::vector<Block> & blocks)
    {
        std::vector<std::unique_ptr<const HostChunks>> kept;
        std::vector<const HostChunks *> parts;
        for (const auto & block : blocks)
            parts.push_back(kept.emplace_back(makeChunk(header, block)).get());
        return std::make_unique<const HostChunks>(typesOf(header), parts);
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

    // The columns of a page with their types.
    static Block page(const Block & header, Columns columns)
    {
        // `expect` has no constant column.
        for (auto & column : columns)
            if (ColumnPtr full = column->convertToFullColumnIfConst())
                column = full;
        return header.cloneWithColumns(std::move(columns));
    }

    static Columns gather(const HostChunks & list, const std::vector<Location> & rows, bool names_chunks)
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

    // The rows of a block that a Filter passed, by their bits.
    static void checkKept(const MakeColumn & make, bool nulls)
    {
        // All of 64 rows, none, the first ones, the last ones, some, and some of the rest.
        const std::vector<UInt64> words{~0ULL, 0, 0x3ff, 0xfffff00000000000, 0x8421f00000c30f01, 0x5a5a5a5a5a5a5a5a};
        const size_t block_rows = 5 * 64 + 40;
        auto column = make(0, block_rows);
        if (nulls)
            column = withNulls(std::move(column));
        column.name = "c";
        const std::vector<Block> blocks{Block{{column}}};
        for (bool nullable : {false, true})
        {
            if (!nullable && nulls)
                continue;
            const auto header = makeHeader(blocks[0], nullable);
            const auto chunk = makeChunk(header, blocks[0]);
            // The last word has bits behind the last row, which say nothing.
            for (const HostRun run : {HostRun{0, 0, block_rows}, HostRun{0, 9, block_rows - 9}, HostRun{0, 3, 64}})
            {
                std::vector<Location> rows;
                for (UInt32 i = 0; i < run.rows; ++i)
                    if (words[i / 64] >> (i % 64) & 1)
                        rows.emplace_back(0, run.first + i);
                const BoundFlashHostRows kept{
                    chunk.get(),
                    &run,
                    1,
                    nullptr,
                    nullptr,
                    rows.size(),
                    reinterpret_cast<const uint8_t *>(words.data())};
                ASSERT_BLOCK_EQ(
                    expect(header, blocks, rows),
                    page(header, TiForthBound::gather(typesOf(header), kept)));
            }
        }
    }

    static void check(const MakeColumn & make)
    {
        for (bool nulls : {false, true})
            checkKept(make, nulls);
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
                // Rows in the order of their block, as a Filter hands them on.
                std::vector<Location> ascending;
                for (size_t i = 1; i < 41; i += i % 3 + 1)
                    ascending.emplace_back(1, i);
                for (size_t i = 0; i < PAGE_ROWS; ++i)
                {
                    many.emplace_back(i * 5 % 3, i * 17 % 40);
                    one.emplace_back(1, i * 17 % 41);
                }
                const auto single = makeChunk(header, blocks[1]);
                ASSERT_BLOCK_EQ(expect(header, blocks, many), page(header, gather(*list, many, true)));
                ASSERT_BLOCK_EQ(expect(header, blocks, one), page(header, gather(*single, one, false)));
                ASSERT_BLOCK_EQ(expect(header, blocks, ascending), page(header, gather(*single, ascending, false)));
                ASSERT_BLOCK_EQ(header, page(header, gather(*list, {}, true)));
                const std::vector<HostRun> cut{{0, 3, 17}};
                std::vector<Location> cut_rows;
                for (UInt32 i = 3; i < 20; ++i)
                    cut_rows.emplace_back(1, i);
                ASSERT_BLOCK_EQ(expect(header, blocks, cut_rows), page(header, single->gather(cut)));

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
                    ASSERT_BLOCK_EQ(expect(header, blocks, many), page(header, gather(*list, many, true)));
                    ASSERT_BLOCK_EQ(expect(header, blocks, one), page(header, gather(*single, one, false)));
                    runs.push_back({NO_CHUNK, 0, 3});
                    run_rows.insert(run_rows.end(), 3, {NO_CHUNK, NO_ROW});
                }
                ASSERT_BLOCK_EQ(expect(header, blocks, run_rows), page(header, list->gather(runs)));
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
        ASSERT_EQ(list->gather(whole)[0].get(), blocks[1].getByPosition(0).column.get());
    }
    {
        const auto header = makeHeader(blocks[0], true);
        const auto result = makeList(header, blocks)->gather(whole);
        const auto & column = typeid_cast<const ColumnNullable &>(*result[0]);
        ASSERT_EQ(column.getNestedColumnPtr().get(), blocks[1].getByPosition(0).column.get());
    }
}
CATCH

// One value for a whole block is not written out for rows of that block.
TEST_F(TiForthGatherTest, ConstantStaysConstantInOneBlock)
try
{
    const auto blocks = makeBlocks(constants, 0);
    for (bool nullable : {false, true})
    {
        const auto header = makeHeader(blocks[0], nullable);
        const auto single = makeChunk(header, blocks[1]);
        const std::vector<HostRun> whole{{0, 0, 41}};
        const std::vector<HostRun> cut{{0, 5, 2}};
        for (const auto & [columns, rows] : std::vector<std::pair<Columns, size_t>>{
                 {single->gather(whole), 41},
                 {single->gather(cut), 2},
                 {gather(*single, {{0, 1}, {0, 7}, {0, 9}}, false), 3},
                 {gather(*single, {{0, 9}, {0, 1}, {0, 1}, {0, 7}}, false), 4}})
        {
            const auto & column = typeid_cast<const ColumnConst &>(*columns[0]);
            ASSERT_EQ(column.size(), rows);
            ASSERT_EQ(column.getDataColumn().isColumnNullable(), nullable);
            ASSERT_EQ(column[0], Field(Int64(1001)));
        }
    }
}
CATCH

// All rows of the source are missing, and no block of it was ever kept.
TEST_F(TiForthGatherTest, EmptyListHasOnlyMissingRows)
try
{
    const auto blocks = makeBlocks(strings, 0);
    const auto header = makeHeader(blocks[0], true);
    const auto empty = makeList(header, {});
    const std::vector<Location> rows(PAGE_ROWS, Location{NO_CHUNK, NO_ROW});
    const std::vector<HostRun> runs{{NO_CHUNK, 0, PAGE_ROWS}};
    ASSERT_BLOCK_EQ(expect(header, blocks, rows), page(header, gather(*empty, rows, true)));
    ASSERT_BLOCK_EQ(expect(header, blocks, rows), page(header, empty->gather(runs)));
}
CATCH

// What TiForth calls, as it calls it.
TEST_F(TiForthGatherTest, SourceAnswersTiForth)
try
{
    const auto blocks = makeBlocks(strings, 0b010);
    const auto header = makeHeader(blocks[1], true);
    const auto source = TiForthBound::makeSource(typesOf(header), true);
    SCOPE_EXIT({ source.drop(source.columns); });
    ASSERT_TRUE(source.nullable);
    String error;
    const BoundFlashMessage message{
        &error,
        [](void * state, uint16_t, const char *, const char *, const char * text, size_t size) {
            static_cast<String *>(state)->assign(text, size);
        }};

    std::vector<BoundFlashChunks> owned;
    SCOPE_EXIT({
        for (const auto & chunks : owned)
            chunks.release(chunks.chunks);
    });
    std::vector<const void *> parts;
    for (const auto & block : blocks)
        parts.push_back(owned.emplace_back(TiForthBound::shareChunks(makeChunk(header, block), 7)).chunks);
    ASSERT_EQ(owned[0].bytes, 7);
    BoundFlashChunks list{};
    ASSERT_EQ(source.list(source.columns, parts.data(), parts.size(), &list, message), 0) << error;
    owned.push_back(list);

    const std::vector<UInt32> chunk{2, 0, 1};
    const std::vector<UInt32> row{5, NO_ROW, 1};
    const std::vector<HostRun> runs{{1, 0, 2}, {NO_CHUNK, 0, 1}};
    const std::vector<HostRun> none{{NO_CHUNK, 0, 2}};
    const std::vector<std::pair<BoundFlashHostRows, std::vector<Location>>> cases{
        {{list.chunks, nullptr, 0, chunk.data(), row.data(), 3}, {{2, 5}, {0, NO_ROW}, {1, 1}}},
        {{list.chunks, runs.data(), 2, nullptr, nullptr, 3}, {{1, 0}, {1, 1}, {0, NO_ROW}}},
        {{nullptr, none.data(), 1, nullptr, nullptr, 2}, {{0, NO_ROW}, {0, NO_ROW}}}};
    for (const auto & [rows, locations] : cases)
    {
        const auto expected = expect(header, blocks, locations);
        ASSERT_BLOCK_EQ(expected, page(header, TiForthBound::gather(typesOf(header), rows)));
        BoundFlashChunks copied{};
        ASSERT_EQ(source.gather(source.columns, rows, &copied, message), 0) << error;
        owned.push_back(copied);
        ASSERT_GT(copied.bytes, 0);
        const HostRun whole{0, 0, static_cast<UInt32>(rows.rows)};
        const BoundFlashHostRows all{copied.chunks, &whole, 1, nullptr, nullptr, rows.rows};
        ASSERT_BLOCK_EQ(expected, page(header, TiForthBound::gather(typesOf(header), all)));
    }

    const HostRun outside{3, 0, 1};
    BoundFlashChunks refused{};
    ASSERT_EQ(source.gather(source.columns, {list.chunks, &outside, 1, nullptr, nullptr, 1}, &refused, message), 1);
    ASSERT_EQ(refused.chunks, nullptr);
    ASSERT_FALSE(error.empty());
}
CATCH

// An order reads a key in the copy that TiFlash made of its rows.
TEST_F(TiForthGatherTest, LendsAColumnOfOneBlock)
try
{
    String error;
    const BoundFlashMessage message{
        &error,
        [](void * state, uint16_t, const char *, const char *, const char * text, size_t size) {
            static_cast<String *>(state)->assign(text, size);
        }};
    for (const bool nullable : {false, true})
    {
        SCOPED_TRACE(nullable);
        const auto blocks = makeBlocks(numbers<Int64>(), nullable ? 0b010 : 0);
        const auto header = makeHeader(blocks[0], nullable);
        const auto list = makeList(header, blocks);
        const std::vector<Location> rows{{1, 40}, {0, 3}, {1, 1}, {2, 41}};
        const auto expected = expect(header, blocks, rows);
        auto copy = std::make_unique<const HostChunks>(typesOf(header), gather(*list, rows, true), rows.size());
        BoundFlashPage lent{};
        ASSERT_EQ(TiForthBound::viewColumn(copy.get(), 0, &lent, message), 0) << error;
        // The page holds the column.
        copy.reset();
        SCOPE_EXIT({ lent.release(lent.owner); });
        ASSERT_EQ(lent.width, 1);
        ASSERT_EQ(lent.rows, rows.size());
        const auto & column = lent.columns[0];
        ASSERT_EQ(column.nulls != nullptr, nullable);
        for (size_t row = 0; row < rows.size(); ++row)
        {
            const auto value = (*expected.getByPosition(0).column)[row];
            if (nullable)
                ASSERT_EQ(column.nulls[row] != 0, value.isNull());
            if (!value.isNull())
                ASSERT_EQ(static_cast<const Int64 *>(column.values)[row], value.get<Int64>());
        }

        BoundFlashPage none{};
        ASSERT_EQ(TiForthBound::viewColumn(list.get(), 0, &none, message), 1);
        ASSERT_EQ(none.owner, nullptr);
        ASSERT_FALSE(error.empty());
    }
}
CATCH

// Rows that a join put into a temporary file and reads again.
TEST_F(TiForthGatherTest, RowsComeBackFromTheirBytes)
try
{
    String error;
    const BoundFlashMessage message{
        &error,
        [](void * state, uint16_t, const char *, const char *, const char * text, size_t size) {
            static_cast<String *>(state)->assign(text, size);
        }};
    const std::vector<MakeColumn> makes{
        numbers<UInt8>(),
        numbers<Int16>(),
        numbers<Float32>(),
        decimals<Decimal128>(30, 1),
        decimals<Decimal256>(60, 1),
        strings,
        vectors,
        constants};
    for (size_t make = 0; make < makes.size(); ++make)
    {
        for (const bool nullable : {false, true})
        {
            SCOPED_TRACE(fmt::format("column {}, nullable: {}", make, nullable));
            const auto blocks = makeBlocks(makes[make], nullable ? 0b010 : 0);
            const auto header = makeHeader(blocks[0], nullable);
            const auto source = TiForthBound::makeSource(typesOf(header), nullable);
            const auto list = makeList(header, blocks);
            const auto one = makeChunk(header, blocks[1]);

            std::vector<HostRun> runs{{2, 40, 2}, {0, 0, 40}, {1, 7, 1}};
            std::vector<Location> run_rows{{2, 40}, {2, 41}};
            for (UInt32 i = 0; i < 40; ++i)
                run_rows.emplace_back(0, i);
            run_rows.emplace_back(1, 7);
            if (nullable)
            {
                runs.push_back({NO_CHUNK, 0, 3});
                run_rows.insert(run_rows.end(), 3, {NO_CHUNK, NO_ROW});
            }
            const HostRun whole{0, 0, 41};
            std::vector<Location> whole_rows;
            for (UInt32 i = 0; i < 41; ++i)
                whole_rows.emplace_back(1, i);
            const std::vector<std::pair<BoundFlashHostRows, std::vector<Location>>> cases{
                {{list.get(), runs.data(), runs.size(), nullptr, nullptr, run_rows.size()}, run_rows},
                {{one.get(), &whole, 1, nullptr, nullptr, whole_rows.size()}, whole_rows},
                {{one.get(), nullptr, 0, nullptr, nullptr, 0}, {}}};
            for (const auto & [rows, locations] : cases)
            {
                size_t size = 0;
                ASSERT_EQ(source.encoded_size(source.columns, rows, &size, message), 0) << error;
                String bytes;
                const BoundFlashOutputBytes output{&bytes, [](void * state, const uint8_t * from, size_t count) {
                                                       static_cast<String *>(state)->append(
                                                           reinterpret_cast<const char *>(from),
                                                           count);
                                                       return true;
                                                   }};
                ASSERT_EQ(source.encode(source.columns, rows, output, message), 0) << error;
                ASSERT_EQ(bytes.size(), size);

                std::string_view left = bytes;
                const BoundFlashInputBytes input{&left, [](void * state, uint8_t * to, size_t count) {
                                                     auto & rest = *static_cast<std::string_view *>(state);
                                                     if (count > rest.size())
                                                         return false;
                                                     memcpy(to, rest.data(), count);
                                                     rest.remove_prefix(count);
                                                     return true;
                                                 }};
                BoundFlashChunks restored{};
                ASSERT_EQ(source.decode(source.columns, locations.size(), input, &restored, message), 0) << error;
                SCOPE_EXIT({ restored.release(restored.chunks); });
                ASSERT_TRUE(left.empty());
                const HostRun all{0, 0, static_cast<UInt32>(locations.size())};
                ASSERT_BLOCK_EQ(
                    expect(header, blocks, locations),
                    page(header, static_cast<const HostChunks *>(restored.chunks)->gather(std::span(&all, 1))));
                if (locations.empty())
                    continue;

                ASSERT_GT(restored.bytes, 0);
                left = std::string_view(bytes).substr(0, size - 1);
                error.clear();
                BoundFlashChunks none{};
                ASSERT_EQ(source.decode(source.columns, locations.size(), input, &none, message), 1);
                ASSERT_EQ(none.chunks, nullptr);
                ASSERT_FALSE(error.empty());
                const auto refuse = [](void *, const uint8_t *, size_t) {
                    return false;
                };
                const BoundFlashOutputBytes full{nullptr, refuse};
                error.clear();
                ASSERT_EQ(source.encode(source.columns, rows, full, message), 1);
                ASSERT_FALSE(error.empty());
            }
            source.drop(source.columns);
        }
    }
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
    const UInt8 kept = 0b11;
    ASSERT_THROW(list->keep({0, 39, 2}, &kept, 2), DB::Exception);
    ASSERT_THROW(list->keep({NO_CHUNK, 0, 2}, &kept, 2), DB::Exception);
    ASSERT_THROW(list->keep({0, 0, 1}, &kept, 2), DB::Exception);
    // The header must say that a column has NULLs.
    ASSERT_THROW(makeChunk(makeHeader(blocks[0], false), makeBlocks(numbers<Int64>(), 1)[0]), DB::Exception);
}
CATCH
} // namespace DB::tests
