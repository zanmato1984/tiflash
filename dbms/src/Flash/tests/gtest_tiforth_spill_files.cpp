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

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/SpillLimiter.h>
#include <Core/TaskOperatorSpillContexts.h>
#include <Debug/TiFlashTestEnv.h>
#include <IO/Encryption/MockKeyManager.h>
#include <IO/FileProvider/FileProvider.h>
#include <Poco/File.h>
#include <TestUtils/TiFlashTestBasic.h>

#include <atomic>
#include <ext/scope_guard.h>
#include <fstream>
#include <functional>
#include <iterator>
#include <thread>

#include "../../../../tiforth/native/tiflash-spill/AggregateSpill.h"
#include "../../../../tiforth/native/tiflash-spill/Files.h"
#include "../../../../tiforth/native/tiflash-spill/JoinSpillContext.h"
#include "../../../../tiforth/native/tiflash-spill/OrderSpill.h"

namespace DB::tests
{
using TiForthSpill::Files;

class TiForthSpillFilesTest : public testing::Test
{
protected:
    void SetUp() override
    {
        directory = TiFlashTestEnv::getTemporaryPath("tiforth_spill_files");
        if (Poco::File(directory).exists())
            Poco::File(directory).remove(true);
        Poco::File(directory).createDirectories();
    }

    void TearDown() override { Poco::File(directory).remove(true); }

    std::shared_ptr<Files> openFiles(TiForthSpill::FileLimits limits = {0, 0}, bool encrypted = false) const
    {
        const auto provider = std::make_shared<FileProvider>(std::make_shared<MockKeyManager>(encrypted), encrypted);
        // The limits in the config are for native spillers: one row fills their file.
        const SpillConfig config(directory, "query 1:2", 0, 1, 1, provider);
        return std::make_shared<Files>(config, limits, Logger::get("TiForthSpillFilesTest"));
    }

    std::vector<String> paths() const
    {
        std::vector<String> result;
        Poco::File(directory).list(result);
        for (auto & path : result)
            path = directory + "/" + path;
        return result;
    }

    // A page that does not compress to nothing, and its frame.
    static String page(size_t bytes, UInt64 seed)
    {
        String result(bytes, '\0');
        for (size_t i = 0; i < bytes; ++i)
            result[i] = static_cast<char>((i * seed) >> 3);
        return result;
    }

    static String frame(const String & page)
    {
        String result(Files::frameBound(page.size()), '\0');
        result.resize(Files::compress(page.data(), page.size(), result.data()));
        return result;
    }

    static Files::Extent append(Files & files, String frames, UInt64 rows, UInt64 page_bytes)
    {
        const auto bytes = frames.size();
        const auto extent = files.append(frames.data(), bytes, rows, page_bytes);
        EXPECT_EQ(extent.end - extent.begin, bytes);
        return extent;
    }

    // Read one page back as the bridge does: the header first, then the frame.
    static std::pair<String, UInt64> read(Files & files, const Files::Extent & extent, UInt64 offset)
    {
        String header(FLASH_SPILL_FRAME_HEADER, '\0');
        files.read(*extent.file, offset, header.data(), header.size());
        const auto [frame_bytes, page_bytes] = Files::frameSizes(header.data());
        String frame(frame_bytes, '\0');
        files.read(*extent.file, offset, frame.data(), frame.size());
        String page(page_bytes, '\0');
        Files::decompress(frame.data(), frame.size(), page.data(), page.size());
        return {page, offset + frame_bytes};
    }

    static void expectFailure(const std::function<void()> & call, const std::vector<String> & texts)
    {
        try
        {
            call();
            FAIL() << "expected a failure";
        }
        catch (const Exception & e)
        {
            for (const auto & text : texts)
                EXPECT_NE(e.message().find(text), String::npos) << e.message();
        }
    }

    String directory;
};

TEST_F(TiForthSpillFilesTest, RunsShareAFileAndReadFromAnyFrame)
try
{
    for (const bool encrypted : {false, true})
    {
        const auto spill = openFiles({0, 0}, encrypted);
        const auto first = page(100, 7);
        const auto second = page(70'000, 11);
        const auto third = page(1, 3);
        const auto run = append(*spill, frame(first) + frame(second), 2, first.size() + second.size());
        const auto other = append(*spill, frame(third), 1, third.size());
        ASSERT_EQ(run.file, other.file);
        ASSERT_EQ(run.end, other.begin);
        const auto stored = paths();
        ASSERT_EQ(stored.size(), 1);
        ASSERT_NE(stored[0].find("/tmp_query_1_2_tiforth_"), String::npos) << stored[0];

        const auto [restored_third, end] = read(*spill, other, other.begin);
        ASSERT_EQ(restored_third, third);
        ASSERT_EQ(end, other.end);
        const auto [restored_first, middle] = read(*spill, run, run.begin);
        ASSERT_EQ(restored_first, first);
        ASSERT_EQ(read(*spill, run, middle), std::make_pair(second, run.end));

        std::ifstream raw(stored[0], std::ios::binary);
        const String bytes((std::istreambuf_iterator<char>(raw)), {});
        ASSERT_EQ(bytes.size(), other.end);
        ASSERT_EQ(bytes.find(frame(first)) == String::npos, encrypted);

        spill->release(*run.file);
        spill->release(*other.file);
    }
    ASSERT_TRUE(paths().empty());
}
CATCH

TEST_F(TiForthSpillFilesTest, FullFilesTakeNoMoreRuns)
try
{
    const auto bytes = frame(page(1000, 7));
    for (const auto & limits : std::vector<TiForthSpill::FileLimits>{{20, 0}, {0, 2000}})
    {
        const auto spill = openFiles(limits);
        std::vector<Files::Extent> runs;
        for (size_t i = 0; i < 5; ++i)
            runs.push_back(append(*spill, bytes, 10, 1000));
        ASSERT_EQ(paths().size(), 3);
        for (size_t i = 0; i < 5; ++i)
        {
            ASSERT_EQ(runs[i].begin, i % 2 == 0 ? 0 : bytes.size());
            ASSERT_EQ(read(*spill, runs[i], runs[i].begin).first, page(1000, 7));
        }
        for (const auto & run : runs)
            spill->release(*run.file);
    }
}
CATCH

TEST_F(TiForthSpillFilesTest, ReleasedFilesAreDeletedByTheNextCall)
try
{
    const auto bytes = frame(page(1000, 7));
    const auto spill = openFiles({20, 0});
    const auto full = append(*spill, bytes, 20, 1000);
    const auto kept = append(*spill, bytes, 1, 1000);
    const auto dropped = append(*spill, bytes, 1, 1000);
    ASSERT_EQ(kept.file, dropped.file);
    ASSERT_EQ(paths().size(), 2);

    spill->release(*full.file);
    spill->release(*dropped.file);
    ASSERT_EQ(paths().size(), 2) << "a release never waits for the disk";
    ASSERT_EQ(read(*spill, kept, kept.begin).first, page(1000, 7));
    ASSERT_EQ(paths().size(), 1);

    // A file that could take more runs goes too once it holds none.
    spill->release(*kept.file);
    const auto next = append(*spill, bytes, 1, 1000);
    ASSERT_EQ(next.begin, 0);
    ASSERT_EQ(paths().size(), 1);
    spill->release(*next.file);
}
CATCH

TEST_F(TiForthSpillFilesTest, TheDiskLimitCountsFilesUntilTheyAreDeleted)
try
{
    const auto bytes = frame(page(1000, 7));
    const auto before = SpillLimiter::instance->getCurrentSpilledBytes();
    SCOPE_EXIT({ SpillLimiter::instance->setMaxSpilledBytes(0); });
    SpillLimiter::instance->setMaxSpilledBytes(before + bytes.size() * 2 + 1);

    // One row fills a file, so each run has its own.
    const auto spill = openFiles({1, 0});
    const auto first = append(*spill, bytes, 1, 1000);
    const auto second = append(*spill, bytes, 1, 1000);
    ASSERT_EQ(SpillLimiter::instance->getCurrentSpilledBytes(), before + bytes.size() * 2);
    expectFailure(
        [&] { append(*spill, bytes, 1, 1000); },
        {"Failed to spill blocks to disk for file " + directory, "exceeds max_spilled_bytes"});
    ASSERT_EQ(paths().size(), 2) << "the failed file holds no run";
    ASSERT_EQ(read(*spill, second, second.begin).first, page(1000, 7));

    spill->release(*first.file);
    const auto third = append(*spill, bytes, 1, 1000);
    ASSERT_EQ(SpillLimiter::instance->getCurrentSpilledBytes(), before + bytes.size() * 2);
    spill->release(*second.file);
    spill->release(*third.file);
}
CATCH

TEST_F(TiForthSpillFilesTest, DamagedFramesAreRefused)
try
{
    const auto original = page(1000, 7);
    const auto good = frame(original);
    String restored(original.size(), '\0');
    for (const size_t at : {size_t{0}, FLASH_SPILL_FRAME_HEADER - 1, good.size() - 1})
    {
        auto bad = good;
        bad[at] ^= 1;
        expectFailure(
            [&] { Files::decompress(bad.data(), bad.size(), restored.data(), restored.size()); },
            {"Checksum doesn't match"});
    }
    Files::decompress(good.data(), good.size(), restored.data(), restored.size());
    ASSERT_EQ(restored, original);

    const auto spill = openFiles();
    const auto run = append(*spill, good, 1, 1000);
    String past(good.size() + 1, '\0');
    expectFailure([&] { spill->read(*run.file, 0, past.data(), past.size()); }, {"it ends at"});
    spill->release(*run.file);
}
CATCH

TEST_F(TiForthSpillFilesTest, ConcurrentAppendsUseOneFileEach)
try
{
    constexpr size_t threads = 8;
    constexpr size_t runs = 200;
    const auto spill = openFiles();
    std::vector<std::thread> workers;
    std::atomic<size_t> wrong = 0;
    for (size_t thread = 0; thread < threads; ++thread)
        workers.emplace_back([&, thread] {
            std::vector<std::pair<Files::Extent, String>> written;
            for (size_t i = 0; i < runs; ++i)
            {
                auto expected = page(1 + (i * 37) % 5000, thread * runs + i + 1);
                const auto extent = append(*spill, frame(expected), 1, expected.size());
                written.emplace_back(extent, std::move(expected));
            }
            for (const auto & [extent, expected] : written)
            {
                if (read(*spill, extent, extent.begin).first != expected)
                    ++wrong;
                spill->release(*extent.file);
            }
        });
    for (auto & worker : workers)
        worker.join();
    ASSERT_EQ(wrong.load(), 0);
    ASSERT_LE(paths().size(), threads);
}
CATCH

TEST_F(TiForthSpillFilesTest, TheBridgeKeepsTheFirstFailure)
try
{
    auto spill = openFiles();
    auto bridge = TiForthSpill::bridge(spill);
    auto bytes = frame(page(1000, 7));
    auto * raw = reinterpret_cast<uint8_t *>(bytes.data());
    FlashSpillExtent extent{};
    ASSERT_NO_THROW(spill->rethrowFailure());

    FailPointHelper::enableFailPoint("exception_during_spill");
    SCOPE_EXIT({ FailPointHelper::disableFailPoint("exception_during_spill"); });
    ASSERT_NE(bridge.append(bridge.files, raw, bytes.size(), 1, 1000, &extent), 0);
    FailPointHelper::disableFailPoint("exception_during_spill");
    ASSERT_TRUE(paths().empty());

    ASSERT_EQ(bridge.append(bridge.files, raw, bytes.size(), 1, 1000, &extent), 0);
    size_t frame_bytes = 0;
    size_t page_bytes = 0;
    ASSERT_EQ(bridge.frame_sizes(bridge.files, raw, &frame_bytes, &page_bytes), 0);
    ASSERT_EQ(std::make_pair(frame_bytes, page_bytes), std::make_pair(bytes.size(), size_t{1000}));
    ASSERT_NE(bridge.frame_bound(bridge.files, size_t{2} << 30, &frame_bytes), 0);
    expectFailure([] { Files::frameBound(size_t{2} << 30); }, {"2147483648 bytes", "1073741824 bytes"});
    ASSERT_NE(bridge.read(bridge.files, extent.file, extent.end, raw, 1), 0);
    expectFailure([&] { spill->rethrowFailure(); }, {"Failed to spill blocks to disk", "exception_during_spill"});

    bridge.release_extent(bridge.files, extent.file);
    spill.reset();
    ASSERT_EQ(paths().size(), 1) << "the bridge still holds the files";
    bridge.release(bridge.files);
    ASSERT_TRUE(paths().empty());
}
CATCH

// `threshold` is what the groups of all lanes may take.
TEST_F(TiForthSpillFilesTest, ALaneOfAnAggregateWritesItsGroupsAboveItsShare)
{
    constexpr size_t MB = 1 << 20;
    TiForthSpill::AggregateSpill spill(openFiles(), 2, 40 * MB, Logger::get());
    EXPECT_EQ(spill.laneThreshold(), 20 * MB);
    EXPECT_FALSE(spill.requested(&spill, 0, 20 * MB));
    EXPECT_FALSE(spill.context->isSpilled());
    EXPECT_TRUE(spill.requested(&spill, 1, 20 * MB + 1));
    EXPECT_TRUE(spill.context->isSpilled());
    EXPECT_FALSE(spill.requested(&spill, 1, 0));
    EXPECT_FALSE(spill.requested(&spill, 0, 20 * MB));
    spill.ended(&spill);
    EXPECT_FALSE(spill.requested(&spill, 1, 30 * MB));
}

TEST_F(TiForthSpillFilesTest, AnAggregateGivesBackWhatTiFlashAsksFor)
{
    constexpr size_t MB = 1 << 20;
    TiForthSpill::AggregateSpill spill(openFiles(), 2, 0, Logger::get());
    TaskOperatorSpillContexts task;
    task.registerOperatorSpillContext(spill.context);
    EXPECT_EQ(spill.laneThreshold(), 0);
    EXPECT_FALSE(spill.requested(&spill, 0, 30 * MB));
    EXPECT_FALSE(spill.requested(&spill, 1, 12 * MB));
    EXPECT_EQ(task.totalRevocableMemories(), 42 * MB);

    // One lane has enough.
    EXPECT_EQ(task.triggerAutoSpill(30 * MB), 0);
    EXPECT_FALSE(spill.requested(&spill, 1, 12 * MB));
    EXPECT_TRUE(spill.requested(&spill, 0, 31 * MB));
    // Its groups count until they are written, also when it asks no more.
    EXPECT_EQ(task.totalRevocableMemories(), 43 * MB);
    spill.written(&spill, 0);
    EXPECT_EQ(task.totalRevocableMemories(), 12 * MB);
    EXPECT_FALSE(spill.context->isThreadMarkedForAutoSpill(0));
    EXPECT_FALSE(spill.requested(&spill, 0, 11 * MB));
    spill.written(&spill, 0);
    EXPECT_EQ(task.totalRevocableMemories(), 23 * MB);
    EXPECT_EQ(task.triggerAutoSpill(11 * MB), 0);
    EXPECT_TRUE(spill.requested(&spill, 0, 11 * MB));
    EXPECT_FALSE(spill.requested(&spill, 0, 1 * MB));
    EXPECT_EQ(task.totalRevocableMemories(), 13 * MB);

    spill.ended(&spill);
    EXPECT_EQ(task.triggerAutoSpill(10 * MB), 10 * MB);
    EXPECT_FALSE(spill.requested(&spill, 0, 30 * MB));
}

TEST_F(TiForthSpillFilesTest, ALaneOfASortWritesItsRowsAboveTheThreshold)
{
    constexpr size_t MB = 1 << 20;
    TiForthSpill::OrderSpill spill(openFiles(), 2, 20 * MB, Logger::get());
    EXPECT_FALSE(spill.requested(&spill, 0, 20 * MB, false));
    EXPECT_TRUE(spill.requested(&spill, 1, 20 * MB + 1, false));
    EXPECT_FALSE(spill.requested(&spill, 1, 1 * MB, false));
    // What is below it at the end stays in memory.
    EXPECT_FALSE(spill.requested(&spill, 0, 20 * MB, true));
    EXPECT_FALSE(spill.requested(&spill, 1, 1 * MB, true));
}

TEST_F(TiForthSpillFilesTest, ASortGivesBackWhatTiFlashAsksFor)
{
    constexpr size_t MB = 1 << 20;
    TiForthSpill::OrderSpill spill(openFiles(), 3, 0, Logger::get());
    TaskOperatorSpillContexts task;
    spill.registerContexts([&](const auto & lane) { task.registerOperatorSpillContext(lane); });
    EXPECT_FALSE(spill.requested(&spill, 0, 30 * MB, false));
    EXPECT_FALSE(spill.requested(&spill, 1, 12 * MB, false));
    EXPECT_FALSE(spill.requested(&spill, 2, 11 * MB, false));
    EXPECT_EQ(task.totalRevocableMemories(), 53 * MB);

    // One lane has enough.
    EXPECT_EQ(task.triggerAutoSpill(30 * MB), 0);
    EXPECT_FALSE(spill.requested(&spill, 1, 12 * MB, false));
    EXPECT_TRUE(spill.requested(&spill, 0, 31 * MB, false));
    // Its rows count until they are written.
    EXPECT_EQ(task.totalRevocableMemories(), 54 * MB);
    EXPECT_FALSE(spill.requested(&spill, 0, 2 * MB, false));
    EXPECT_EQ(task.totalRevocableMemories(), 25 * MB);

    // A lane that has all its input leaves the request to the others.
    EXPECT_FALSE(spill.requested(&spill, 0, 30 * MB, false));
    spill.ended(&spill, 0);
    EXPECT_EQ(task.totalRevocableMemories(), 23 * MB);
    EXPECT_EQ(task.triggerAutoSpill(20 * MB), 0);
    // A lane writes what it has when its input ends before it asks again.
    spill.ended(&spill, 1);
    spill.ended(&spill, 2);
    EXPECT_TRUE(spill.requested(&spill, 1, 12 * MB, true));
    EXPECT_FALSE(spill.requested(&spill, 2, 0, true));
    EXPECT_FALSE(spill.requested(&spill, 0, 30 * MB, true));
    EXPECT_EQ(task.totalRevocableMemories(), 0);
    EXPECT_EQ(task.triggerAutoSpill(20 * MB), 20 * MB);
}

TEST(TiForthJoinSpillContextTest, AJoinGivesBackWhatTiFlashAsksFor)
{
    constexpr Int64 MB = 1 << 20;
    constexpr auto everything = std::numeric_limits<size_t>::max();
    const auto context = std::make_shared<TiForthSpill::JoinSpillContext>(Logger::get());
    TaskOperatorSpillContexts task;
    task.registerOperatorSpillContext(context);
    EXPECT_EQ(context->allowed(30 * MB), everything);
    EXPECT_EQ(task.totalRevocableMemories(), 30 * MB);

    EXPECT_EQ(task.triggerAutoSpill(12 * MB), 0);
    EXPECT_EQ(context->allowed(30 * MB), 18 * MB);
    EXPECT_EQ(context->allowed(24 * MB), 18 * MB);
    // That is enough, and it can grow again.
    EXPECT_EQ(context->allowed(18 * MB), everything);
    EXPECT_EQ(context->allowed(40 * MB), everything);

    // It has less than TiFlash wants.
    EXPECT_EQ(task.triggerAutoSpill(50 * MB), 10 * MB);
    EXPECT_EQ(context->allowed(40 * MB), 0);
    // The build has ended.
    EXPECT_EQ(context->allowed(0), everything);
    EXPECT_EQ(task.triggerAutoSpill(5 * MB), 5 * MB);
}
} // namespace DB::tests
