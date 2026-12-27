#pragma once

#include <Common/Logger.h>
#include <Core/SpillConfig.h>
#include <IO/Compression/ICompressionCodec.h>

#include <boost/noncopyable.hpp>
#include <exception>
#include <list>
#include <memory>
#include <mutex>

#include "SpillBridge.h"

namespace DB
{
class Context;
}

namespace DB::TiForthSpill
{
/// What a file may hold before it takes no more runs. A file can pass a limit
/// by one append. 0 sets no limit.
struct FileLimits
{
    /// Rows.
    UInt64 rows;
    /// Bytes before compression.
    UInt64 bytes;
};

/// Temporary files that spilling operators of a query share. They hold frames
/// of pages; which frames form a run is up to the caller. Many runs share a
/// file, because an operator writes one run for each of its tasks, partitions
/// and spills, and most runs are small. A file is deleted with its last run, so
/// smaller files give disk space back earlier and cost more encryption keys.
///
/// An append uses its file alone and gives it back when it returns. So there are
/// never more files that take appends than there were appends at the same time,
/// however many runs are being written.
class Files : private boost::noncopyable
{
public:
    class File;
    struct Extent
    {
        File * file;
        UInt64 begin;
        UInt64 end;
    };

    /// Creates the directory if it is missing. Only `limits` decides when a file
    /// is full; the limits in `config` are not read.
    Files(const SpillConfig & config_, const FileLimits & limits_, const LoggerPtr & log_);
    /// Deletes every file. No extent may be in use.
    ~Files();

    const SpillConfig config;

    UInt64 maxReadAheadBytes() const { return config.max_cached_data_bytes_in_spiller; }

    static size_t frameBound(size_t page_bytes);
    static size_t compress(const char * page, size_t page_bytes, char * frame);
    /// Returns the bytes of the frame and of its page.
    static std::pair<size_t, size_t> frameSizes(const char * header);
    static void decompress(const char * frame, size_t frame_bytes, char * page, size_t page_bytes);

    /// Append whole frames to a file that nobody else writes to, in one piece.
    /// Encryption overwrites the buffer. A failed file is deleted with its last
    /// extent. Waits for the disk.
    Extent append(char * frames, size_t bytes, UInt64 rows, UInt64 page_bytes);
    /// Waits for the disk.
    void read(File & file, UInt64 offset, char * out, size_t bytes);
    /// The next append or read deletes the file if this was its last extent, so
    /// this never waits for the disk.
    void release(File & file) noexcept;

    /// Keep the first failure of a bridge call for the query's error.
    void fail(std::exception_ptr failure) noexcept;
    void rethrowFailure();

private:
    std::list<File> open();
    void deleteUnused();

    const FileLimits limits;
    const LoggerPtr log;

    std::mutex mutex;
    /// Files that the next append may use.
    std::list<File> idle;
    std::list<File> full;
    /// Files without extents.
    std::list<File> unused;
    std::exception_ptr first_failure;
};

using FilesPtr = std::shared_ptr<Files>;

/// Files with the settings of `ctx`, whose names begin with `name`.
FilesPtr openFiles(const Context & ctx, const String & name, const LoggerPtr & log);

/// The callbacks hold `files` until the bridge releases them.
FlashSpillFiles bridge(const FilesPtr & files);
} // namespace DB::TiForthSpill
