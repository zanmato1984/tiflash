#include "Files.h"

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/SpillLimiter.h>
#include <Core/Spiller.h>
#include <IO/BaseFile/RandomAccessFile.h>
#include <IO/BaseFile/WritableFile.h>
#include <IO/Compression/CompressionCodecFactory.h>
#include <IO/Compression/CompressionInfo.h>
#include <IO/Compression/CompressionSettings.h>
#include <IO/FileProvider/EncryptionPath.h>
#include <IO/FileProvider/FileProvider.h>
#include <Interpreters/Context.h>
#include <Poco/File.h>
#include <city.h>
#include <common/logger_useful.h>

#include <atomic>
#include <cerrno>
#include <cstring>
#include <tuple>

namespace ProfileEvents
{
extern const Event ReadBufferFromFileDescriptorRead;
extern const Event ReadBufferFromFileDescriptorReadBytes;
extern const Event WriteBufferFromFileDescriptorWrite;
extern const Event WriteBufferFromFileDescriptorWriteBytes;
} // namespace ProfileEvents

namespace DB
{
namespace ErrorCodes
{
extern const int CANNOT_READ_ALL_DATA;
extern const int CANNOT_READ_FROM_FILE_DESCRIPTOR;
extern const int CANNOT_WRITE_TO_FILE_DESCRIPTOR;
extern const int CHECKSUM_DOESNT_MATCH;
extern const int FAIL_POINT_ERROR;
extern const int TOO_LARGE_SIZE_COMPRESSED;
} // namespace ErrorCodes

namespace FailPoints
{
extern const char exception_during_spill[];
extern const char random_restore_from_disk_failpoint[];
extern const char random_spill_to_disk_failpoint[];
} // namespace FailPoints

namespace TiForthSpill
{
namespace
{
using Checksum = CityHash_v1_0_2::uint128;
// A frame is the block of CompressedWriteBuffer: a checksum of the rest, then
// the codec's own header with both sizes, then the data.
static_assert(sizeof(Checksum) + COMPRESSED_BLOCK_HEADER_SIZE == FLASH_SPILL_FRAME_HEADER);

// FAIL_POINT_TRIGGER_EXCEPTION does nothing in a release build, where the tests
// of a failed file run too.
void failOn([[maybe_unused]] const char * point)
{
    fiu_do_on(point, throw Exception(fmt::format("Fail point {} is triggered.", point), ErrorCodes::FAIL_POINT_ERROR););
}

const ICompressionCodec & codec()
{
    static const auto instance = CompressionCodecFactory::create(CompressionSettings());
    return *instance;
}

String nextPath(const SpillConfig & config)
{
    static std::atomic<UInt64> next = 0;
    return fmt::format(
        "{}tmp_{}_tiforth_{}",
        config.spill_dir,
        config.spill_id_as_file_name_prefix,
        next.fetch_add(1, std::memory_order_relaxed));
}
} // namespace

class Files::File
{
public:
    File(const SpillConfig & config, const String & path)
        : file(path, config.file_provider)
        , provider(config.file_provider)
        , encryption(path, "")
        , writer(provider->newWritableFile(
              path,
              encryption,
              /*truncate_if_exists=*/true,
              /*create_new_encryption_info=*/true,
              /*write_limiter=*/nullptr,
              /*flags=*/-1,
              /*mode=*/0666,
              SpillLimiter::instance))
    {}

    /// After a failure the file takes no more writes. The rest of a short write
    /// cannot follow, because the cipher has already moved past it.
    void write(char * frames, size_t bytes)
    {
        ProfileEvents::increment(ProfileEvents::WriteBufferFromFileDescriptorWrite);
        const auto result = writer->write(frames, bytes);
        if (result < 0 || static_cast<size_t>(result) != bytes)
        {
            // Mostly the disk is full after a short write. Only one more write
            // tells the reason.
            if (result < 0 || writer->write(frames + result, bytes - result) < 0)
                throwFromErrno("Cannot write to file " + file.path(), ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR);
            throw Exception(
                ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR,
                "Cannot write to file {}: the disk took {} of {} bytes",
                file.path(),
                result,
                bytes);
        }
        ProfileEvents::increment(ProfileEvents::WriteBufferFromFileDescriptorWriteBytes, bytes);
        written += bytes;
    }

    void read(UInt64 offset, char * out, size_t bytes)
    {
        std::call_once(reader_opened, [&] { reader = provider->newRandomAccessFile(file.path(), encryption); });
        while (bytes != 0)
        {
            ProfileEvents::increment(ProfileEvents::ReadBufferFromFileDescriptorRead);
            const auto result = reader->pread(out, bytes, static_cast<off_t>(offset));
            if (result < 0 && errno == EINTR)
                continue;
            if (result < 0)
                throwFromErrno("Cannot read from file " + file.path(), ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR);
            if (result == 0)
                throw Exception(
                    ErrorCodes::CANNOT_READ_ALL_DATA,
                    "Cannot read from file {}: it ends at {}, before {} more bytes",
                    file.path(),
                    offset,
                    bytes);
            ProfileEvents::increment(ProfileEvents::ReadBufferFromFileDescriptorReadBytes, result);
            offset += result;
            out += result;
            bytes -= result;
        }
    }

    /// Deletes the file at last, after both handles are closed.
    SpilledFile file;
    const FileProviderPtr provider;
    const EncryptionPath encryption;
    /// Counts the file's bytes against the limit on the temporary directory
    /// (`storage.temp.capacity`), and gives them back when it is destroyed. It is
    /// kept after it is closed, because the bytes are on the disk until the file
    /// is deleted.
    WritableFilePtr writer;
    std::once_flag reader_opened;
    RandomAccessFilePtr reader;
    UInt64 written = 0;
    UInt64 rows = 0;
    UInt64 page_bytes = 0;

    /// `mutex` of Files guards the rest.
    enum class Place
    {
        Writing,
        Idle,
        Full,
    } place = Place::Writing;
    size_t extents = 0;
    std::list<File>::iterator self;
};

Files::Files(const SpillConfig & config_, const FileLimits & limits_, const LoggerPtr & log_)
    : config(config_)
    , limits(limits_)
    , log(log_)
{
    Poco::File directory(config.spill_dir);
    directory.createDirectories();
    RUNTIME_CHECK_MSG(directory.isDirectory(), "Spill dir {} is a file", directory.path());
}

Files::~Files() = default;

size_t Files::frameBound(size_t page_bytes)
{
    if (page_bytes > DBMS_MAX_COMPRESSED_SIZE)
        throw Exception(
            ErrorCodes::TOO_LARGE_SIZE_COMPRESSED,
            "Cannot spill a page of {} bytes: the limit is {} bytes",
            page_bytes,
            DBMS_MAX_COMPRESSED_SIZE);
    return sizeof(Checksum) + codec().getCompressedReserveSize(static_cast<UInt32>(page_bytes));
}

size_t Files::compress(const char * page, size_t page_bytes, char * frame)
{
    char * block = frame + sizeof(Checksum);
    const size_t bytes = codec().compress(page, static_cast<UInt32>(page_bytes), block);
    const Checksum checksum = CityHash_v1_0_2::CityHash128(block, bytes);
    std::memcpy(frame, &checksum, sizeof(checksum));
    return sizeof(Checksum) + bytes;
}

std::pair<size_t, size_t> Files::frameSizes(const char * header)
{
    const char * block = header + sizeof(Checksum);
    const size_t bytes = ICompressionCodec::readCompressedBlockSize(block);
    const size_t page_bytes = ICompressionCodec::readDecompressedBlockSize(block);
    if (bytes > DBMS_MAX_COMPRESSED_SIZE || page_bytes > DBMS_MAX_COMPRESSED_SIZE)
        throw Exception(
            ErrorCodes::TOO_LARGE_SIZE_COMPRESSED,
            "Too large spilled page: {} bytes, {} before compression. Most likely corrupted data.",
            bytes,
            page_bytes);
    return {sizeof(Checksum) + bytes, page_bytes};
}

void Files::decompress(const char * frame, size_t frame_bytes, char * page, size_t page_bytes)
{
    const char * block = frame + sizeof(Checksum);
    const size_t bytes = frame_bytes - sizeof(Checksum);
    const Checksum checksum = CityHash_v1_0_2::CityHash128(block, bytes);
    if (std::memcmp(frame, &checksum, sizeof(checksum)) != 0)
        throw Exception("Checksum doesn't match: corrupted spilled page", ErrorCodes::CHECKSUM_DOESNT_MATCH);
    codec().decompress(block, static_cast<UInt32>(bytes), page, static_cast<UInt32>(page_bytes));
}

Files::Extent Files::append(char * frames, size_t bytes, UInt64 rows, UInt64 page_bytes)
{
    deleteUnused();
    std::list<File> own;
    {
        std::lock_guard lock(mutex);
        if (!idle.empty())
        {
            own.splice(own.end(), idle, idle.begin());
            own.front().place = File::Place::Writing;
        }
    }
    if (own.empty())
        own = open();

    File & file = own.front();
    const auto path = file.file.path();
    const UInt64 begin = file.written;
    bool is_full = false;
    try
    {
        failOn(FailPoints::exception_during_spill);
        failOn(FailPoints::random_spill_to_disk_failpoint);
        file.write(frames, bytes);
        file.rows += rows;
        file.page_bytes += page_bytes;
        is_full
            = (limits.rows > 0 && file.rows >= limits.rows) || (limits.bytes > 0 && file.page_bytes >= limits.bytes);
        if (is_full)
        {
            file.writer->close();
            LOG_DEBUG(
                log,
                "Spilled {} rows, {} bytes, {} compressed, into file {}",
                file.rows,
                file.page_bytes,
                file.written,
                path);
        }
    }
    catch (...)
    {
        const auto message = getCurrentExceptionMessage(false, false);
        {
            // Extents of earlier appends keep the file.
            std::lock_guard lock(mutex);
            if (file.extents != 0)
            {
                file.place = File::Place::Full;
                full.splice(full.end(), own);
            }
        }
        throw Exception(fmt::format("Failed to spill blocks to disk for file {}, error: {}", path, message));
    }

    std::lock_guard lock(mutex);
    ++file.extents;
    file.place = is_full ? File::Place::Full : File::Place::Idle;
    auto & list = is_full ? full : idle;
    list.splice(list.end(), own);
    return {&file, begin, file.written};
}

void Files::read(File & file, UInt64 offset, char * out, size_t bytes)
{
    deleteUnused();
    failOn(FailPoints::random_restore_from_disk_failpoint);
    file.read(offset, out, bytes);
}

void Files::release(File & file) noexcept
{
    std::lock_guard lock(mutex);
    if (--file.extents != 0 || file.place == File::Place::Writing)
        return;
    unused.splice(unused.end(), file.place == File::Place::Full ? full : idle, file.self);
}

void Files::fail(std::exception_ptr failure) noexcept
{
    std::lock_guard lock(mutex);
    if (!first_failure)
        first_failure = std::move(failure);
}

void Files::rethrowFailure()
{
    std::lock_guard lock(mutex);
    if (first_failure)
        std::rethrow_exception(first_failure);
}

std::list<Files::File> Files::open()
{
    std::list<File> opened;
    const auto path = nextPath(config);
    try
    {
        opened.emplace_back(config, path);
    }
    catch (...)
    {
        throw Exception(
            fmt::format(
                "Failed to spill blocks to disk for file {}, error: {}",
                path,
                getCurrentExceptionMessage(false, false)));
    }
    opened.front().self = opened.begin();
    return opened;
}

void Files::deleteUnused()
{
    // The files are deleted after the lock is released.
    std::list<File> deleted;
    std::lock_guard lock(mutex);
    deleted.swap(unused);
}

namespace
{
Files & filesOf(void * files)
{ return **static_cast<FilesPtr *>(files); }

template <typename Call>
int32_t guarded(void * files, Call && call) noexcept
{
    try
    {
        call(filesOf(files));
        return 0;
    }
    catch (...)
    {
        filesOf(files).fail(std::current_exception());
        return 1;
    }
}

const char * chars(const uint8_t * bytes)
{ return reinterpret_cast<const char *>(bytes); }

char * chars(uint8_t * bytes)
{ return reinterpret_cast<char *>(bytes); }

int32_t frameBound(void * files, size_t page_bytes, size_t * frame_bytes) noexcept
{
    return guarded(files, [&](Files &) { *frame_bytes = Files::frameBound(page_bytes); });
}

int32_t compress(void * files, const uint8_t * page, size_t page_bytes, uint8_t * frame, size_t * frame_bytes) noexcept
{
    return guarded(files, [&](Files &) { *frame_bytes = Files::compress(chars(page), page_bytes, chars(frame)); });
}

int32_t frameSizes(void * files, const uint8_t * header, size_t * frame_bytes, size_t * page_bytes) noexcept
{
    return guarded(files, [&](Files &) { std::tie(*frame_bytes, *page_bytes) = Files::frameSizes(chars(header)); });
}

int32_t decompress(void * files, const uint8_t * frame, size_t frame_bytes, uint8_t * page, size_t page_bytes) noexcept
{
    return guarded(files, [&](Files &) { Files::decompress(chars(frame), frame_bytes, chars(page), page_bytes); });
}

int32_t append(
    void * files,
    uint8_t * frames,
    size_t bytes,
    uint64_t rows,
    uint64_t page_bytes,
    FlashSpillExtent * out) noexcept
{
    return guarded(files, [&](Files & self) {
        const auto extent = self.append(chars(frames), bytes, rows, page_bytes);
        *out = {extent.file, extent.begin, extent.end};
    });
}

int32_t read(void * files, void * file, uint64_t offset, uint8_t * out, size_t bytes) noexcept
{
    return guarded(files, [&](Files & self) {
        self.read(*static_cast<Files::File *>(file), offset, chars(out), bytes);
    });
}

void releaseExtent(void * files, void * file) noexcept
{ filesOf(files).release(*static_cast<Files::File *>(file)); }

void release(void * files) noexcept
{ delete static_cast<FilesPtr *>(files); }
} // namespace

FilesPtr openFiles(const Context & ctx, const String & name, const LoggerPtr & log)
{
    const auto & settings = ctx.getSettingsRef();
    const UInt64 rows = settings.max_spilled_rows_per_file;
    const UInt64 bytes = settings.max_spilled_bytes_per_file;
    const SpillConfig config(
        ctx.getTemporaryPath(),
        name,
        settings.max_cached_data_bytes_in_spiller,
        rows,
        bytes,
        ctx.getFileProvider());
    return std::make_shared<Files>(config, FileLimits{.rows = rows, .bytes = bytes}, log);
}

FlashSpillFiles bridge(const FilesPtr & files)
{
    return {
        .files = new FilesPtr(files),
        .max_read_ahead_bytes = files->maxReadAheadBytes(),
        .frame_bound = frameBound,
        .compress = compress,
        .frame_sizes = frameSizes,
        .decompress = decompress,
        .append = append,
        .read = read,
        .release_extent = releaseExtent,
        .release = release,
    };
}
} // namespace TiForthSpill
} // namespace DB
