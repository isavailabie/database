#include "tsdb.h"

#include <algorithm>
#include <array>
#include <variant>
#include <atomic>
#include <chrono>
#include <cerrno>
#include <cctype>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <limits>
#include <map>
#include <mutex>
#include <numeric>
#include <queue>
#include <set>
#include <sstream>
#include <cstdio>
#include <stdexcept>
#include <system_error>
#include <sys/stat.h>
#include <tuple>
#include <unistd.h>
#include <sys/resource.h>
#include <condition_variable>
#include <thread>
#include <deque>
#include <unordered_map>
#include <unordered_set>

#if defined(__APPLE__)
#include <mach/mach.h>
#endif

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#endif

namespace tsdb {
namespace {

std::mutex fault_hook_mutex;
std::function<void(const char*)> fault_hook;

void FaultPoint(const char* stage) {
    std::function<void(const char*)> hook;
    {
        std::lock_guard lock(fault_hook_mutex);
        hook = fault_hook;
    }
    if (hook) hook(stage);
}

bool SyncData(int fd) {
#if defined(__APPLE__)
    // fsync alone may leave acknowledged data in the drive's volatile cache.
    return ::fcntl(fd, F_FULLFSYNC) == 0;
#else
    return ::fsync(fd) == 0;
#endif
}

// One 128-point page inside a series chunk. Records are time-sorted within a
// chunk, so a page's [min,max] lets a selective scan seek past pages that do
// not intersect the query range instead of decoding the whole chunk.
struct SstablePageIndexEntry {
    uint64_t offset{};
    int64_t min_timestamp{std::numeric_limits<int64_t>::max()};
    int64_t max_timestamp{std::numeric_limits<int64_t>::min()};
};

static_assert(sizeof(SstablePageIndexEntry) == 24);

struct SstableIndexEntry {
    uint64_t series_id{};
    uint64_t offset{};
    uint64_t byte_length{};
    uint64_t point_count{};
    int64_t min_timestamp{std::numeric_limits<int64_t>::max()};
    int64_t max_timestamp{std::numeric_limits<int64_t>::min()};
    // Per-series deltas, in memory only. A wide series switches losslessly
    // to full entries. The encoded SST and the 128-record stride are unchanged.
    static constexpr unsigned offset_bits = 24, time_bits = 27, span_bits = 13;
    static_assert(offset_bits + time_bits + span_bits == 64);
    static constexpr uint64_t offset_limit = uint64_t{1} << offset_bits;
    static constexpr uint64_t time_limit = uint64_t{1} << time_bits;
    static constexpr uint64_t span_limit = uint64_t{1} << span_bits;
    using Compact = std::vector<uint64_t>;
    using Wide = std::vector<SstablePageIndexEntry>;
    std::variant<Compact, Wide> pages;
    int64_t page_base{};

    SstablePageIndexEntry Decode(uint64_t bits) const {
        const auto delta = (bits >> offset_bits) & (time_limit - 1);
        const auto start = page_base + static_cast<int64_t>(delta);
        const auto span = bits >> (offset_bits + time_bits);
        return {offset + (bits & (offset_limit - 1)), start,
                start + static_cast<int64_t>(span)};
    }
    SstablePageIndexEntry Decode(const SstablePageIndexEntry& full) const {
        return full;
    }
    void AddPage(const SstablePageIndexEntry& page) {
        if (auto* compact = std::get_if<Compact>(&pages)) {
            if (compact->empty()) page_base = page.min_timestamp;
            // Unsigned differences also handle timestamps crossing zero.
            const uint64_t pos = page.offset - offset;
            const uint64_t delta = uint64_t(page.min_timestamp) - uint64_t(page_base);
            const uint64_t span = uint64_t(page.max_timestamp) - uint64_t(page.min_timestamp);
            if (pos < offset_limit && delta < time_limit && span < span_limit) {
                compact->push_back(pos | (delta << offset_bits) |
                                   (span << (offset_bits + time_bits)));
                return;
            }
            Wide full;
            full.reserve(compact->size() + 1);
            for (auto bits : *compact) full.push_back(Decode(bits));
            pages = std::move(full);
        }
        std::get<Wide>(pages).push_back(page);
    }
};

struct SstableMetadata {
    std::filesystem::path path;
    size_t shard_id{};
    size_t level{0};
    uint64_t point_count{};
    uint32_t encoding{0};
    uint64_t page_index_entry_count{0};
    int64_t min_timestamp{std::numeric_limits<int64_t>::max()};
    int64_t max_timestamp{std::numeric_limits<int64_t>::min()};
    std::map<uint64_t, SstableIndexEntry> series;
    mutable size_t refs{0};
};

constexpr uint32_t kWalMagic = 0x54534442;
constexpr uint8_t kTxnRecord = 1;
constexpr uint8_t kExpireRecord = 2;
constexpr uint8_t kCommitRangeRecord = 3;
constexpr uint64_t kDiskPageRecords = 128;
constexpr uint32_t kEncodedSstableMagic = 0x53535445;
constexpr uint32_t kEncodedWalPayloadMagic = 0x57564c45;

uint64_t Checksum(const std::string& payload) {
    uint64_t hash = 1469598103934665603ULL;
    for (unsigned char byte : payload) {
        hash ^= byte;
        hash *= 1099511628211ULL;
    }
    return hash;
}

uint64_t HashRecord(uint64_t hash, const char* bytes, size_t length) {
    for (size_t i = 0; i < length; ++i) {
        hash ^= static_cast<unsigned char>(bytes[i]);
        hash *= 1099511628211ULL;
    }
    return hash;
}


bool SyncDirectory(const std::filesystem::path& path) {
    const int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) return false;
    const bool ok = ::fsync(fd) == 0;
    ::close(fd);
    return ok;
}

template <typename T>
void Append(std::string& out, T value) {
    const auto* bytes = reinterpret_cast<const char*>(&value);
    out.append(bytes, sizeof(T));
}

template <typename T>
bool Read(const std::string& data, size_t& offset, T* value) {
    if (offset + sizeof(T) > data.size()) return false;
    std::memcpy(value, data.data() + offset, sizeof(T));
    offset += sizeof(T);
    return true;
}

void AppendUvarint(std::string& output, uint64_t value) {
    while (value >= 0x80) {
        output.push_back(static_cast<char>((value & 0x7f) | 0x80));
        value >>= 7;
    }
    output.push_back(static_cast<char>(value));
}

bool ReadUvarint(const std::string& input, size_t& offset, uint64_t* value) {
    uint64_t result = 0;
    unsigned shift = 0;
    while (offset < input.size() && shift < 64) {
        const uint8_t byte =
            static_cast<uint8_t>(static_cast<unsigned char>(input[offset++]));
        result |= static_cast<uint64_t>(byte & 0x7f) << shift;
        if ((byte & 0x80) == 0) {
            *value = result;
            return true;
        }
        shift += 7;
    }
    return false;
}

// C++20 defines >> on a negative signed value as an arithmetic shift; before
// that it was implementation-defined. ZigzagEncode depends on it (see below),
// and the build sets CMAKE_CXX_STANDARD 20. If that ever drops to 17, use
// static_cast<uint64_t>(-(value < 0)) instead of the sign fill.
static_assert(__cplusplus >= 202002L,
              "ZigzagEncode requires C++20 arithmetic right shift");

uint64_t ZigzagEncode(int64_t value) {
    // Go through unsigned for the left shift, but the sign fill has to come from
    // an arithmetic right shift on the signed value: a logical shift yields 1
    // instead of all ones and encodes every negative timestamp as ~2^64, which
    // then decodes to garbage and becomes unreadable once it hits the WAL or an
    // SSTable.
    return (static_cast<uint64_t>(value) << 1) ^
           static_cast<uint64_t>(value >> 63);
}

int64_t ZigzagDecode(uint64_t value) {
    return static_cast<int64_t>((value >> 1) ^
                                -static_cast<int64_t>(value & 1));
}


bool SyncFile(const std::filesystem::path& path) {
    const int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) return false;
    const bool ok = SyncData(fd);
    ::close(fd);
    return ok;
}

// Absolute, lexically-normalized path used to detect a changed WAL directory
// between runs (changing it would orphan unflushed WAL segments).
std::filesystem::path NormalizePath(const std::filesystem::path& path) {
    std::error_code ec;
    const auto absolute = std::filesystem::absolute(path, ec);
    if (ec) return path.lexically_normal();
    return absolute.lexically_normal();
}

// Sync the whole ancestor chain: create_directories may have introduced more
// than one directory, and an external WAL root need not share the DB parent.
bool SyncDirectoryChain(const std::filesystem::path& path) {
    auto directory = NormalizePath(path);
    while (true) {
        if (!SyncDirectory(directory)) return false;
        const auto parent = directory.parent_path();
        if (parent.empty() || parent == directory) return true;
        directory = parent;
    }
}

// WAL segments live in db/wal/000001.log, 000002.log, ... and are replayed in
// numeric order. Rotation lets a flush retire the segments it has already
// covered instead of truncating one shared file.
std::filesystem::path WalSegmentPath(const std::filesystem::path& dir,
                                     uint64_t number) {
    char name[32];
    std::snprintf(name, sizeof(name), "%06llu.log",
                  static_cast<unsigned long long>(number));
    return dir / name;
}

std::vector<uint64_t> ListSegmentNumbers(const std::filesystem::path& dir) {
    std::vector<uint64_t> segments;
    std::error_code ec;
    if (!std::filesystem::exists(dir, ec)) return segments;
    for (const auto& entry : std::filesystem::directory_iterator(dir, ec)) {
        if (!entry.is_regular_file()) continue;
        if (entry.path().extension() != ".log") continue;
        const std::string stem = entry.path().stem().string();
        if (stem.empty()) continue;
        bool digits = true;
        for (const char c : stem) {
            if (std::isdigit(static_cast<unsigned char>(c)) == 0) {
                digits = false;
                break;
            }
        }
        if (!digits) continue;
        try {
            segments.push_back(std::stoull(stem));
        } catch (...) {
            continue;
        }
    }
    std::sort(segments.begin(), segments.end());
    return segments;
}

// Best-effort rollback of a partially written WAL record. A failure here is not
// actionable: the caller reports the original write error to the client anyway.
void TruncateWalBestEffort(int fd, off_t size) {
    const int truncated = ::ftruncate(fd, size);
    const int synced = ::fsync(fd);
    (void)truncated;
    (void)synced;
}

// Capture once on the Open caller, before any role worker narrows its mask.
// Children must never invent absolute CPU numbers outside this inherited set.
std::vector<int> WorkerCpus(size_t cpu_budget) {
    std::vector<int> result;
#if defined(__linux__)
    cpu_set_t allowed;
    CPU_ZERO(&allowed);
    if (::sched_getaffinity(0, sizeof(allowed), &allowed) != 0) return result;
    result.reserve(cpu_budget);
    for (int cpu = 0; cpu < CPU_SETSIZE && result.size() < cpu_budget; ++cpu)
        if (CPU_ISSET(cpu, &allowed)) result.push_back(cpu);
#else
    (void)cpu_budget;
#endif
    return result;
}

void PinCurrentThread(const std::vector<int>& cpus, size_t index) {
    (void)cpus;
    (void)index;
#if defined(__linux__)
    if (cpus.empty()) return; // Best effort: retain the inherited mask on failure.
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(cpus[index % cpus.size()], &set);
    pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
#endif
}

// Timestamp arithmetic needs a wider type than int64_t: [start, end) can span
// more than INT64_MAX, so `timestamp - start` does not fit. __extension__ keeps
// -Wpedantic quiet about the built-in type; GCC and Clang both provide it.
#if defined(__SIZEOF_INT128__)
__extension__ typedef __int128 Int128;
#else
#error "the engine requires 128-bit integer support"
#endif

// Adds the lifetime of the enclosing scope to a nanosecond counter. Used to
// report where the import time goes; it also covers early returns.
struct NsTimer {
    std::chrono::steady_clock::time_point started{
        std::chrono::steady_clock::now()};
    uint64_t* total;
    explicit NsTimer(uint64_t* counter) : total(counter) {}
    ~NsTimer() {
        *total += static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - started)
                .count());
    }
    NsTimer(const NsTimer&) = delete;
    NsTimer& operator=(const NsTimer&) = delete;
};

struct VersionedPoint {
    DataPoint point;
    CommitVersion version{};
};

class SeriesPoints {
public:
    // 只有闲置容量足够大时才重建，避免小 buffer 反复过期引起分配震荡。
    static constexpr size_t kShrinkCapacityThreshold = 4096;
    static constexpr size_t kShrinkCapacityRatio = 4;

    size_t size() const { return points_.size(); }
    size_t capacity() const { return points_.capacity(); }
    bool empty() const { return points_.empty(); }
    const VersionedPoint& front() const { return points_.front(); }
    const VersionedPoint& back() const { return points_.back(); }
    const VersionedPoint& operator[](size_t index) const { return points_[index]; }
    auto begin() const { return points_.begin(); }
    auto end() const { return points_.end(); }

    size_t LowerBoundIndex(int64_t timestamp) const {
        return static_cast<size_t>(std::lower_bound(
            points_.begin(), points_.end(), timestamp,
            [](const VersionedPoint& point, int64_t value) {
                return point.point.timestamp_ms < value;
            }) - points_.begin());
    }

    bool Upsert(const VersionedPoint& point) {
        const int64_t timestamp = point.point.timestamp_ms;
        // 正常写入严格递增，追加为摊销 O(1)，仅恢复乱序记录时二分插入。
        if (points_.empty() || points_.back().point.timestamp_ms < timestamp) {
            points_.push_back(point);
            return true;
        }
        const size_t index = LowerBoundIndex(timestamp);
        if (points_[index].point.timestamp_ms == timestamp) {
            if (point.version > points_[index].version) points_[index] = point;
            return false;
        }
        points_.insert(points_.begin() + index, point);
        return true;
    }

    size_t ExpireBefore(int64_t cutoff) {
        const size_t removed = LowerBoundIndex(cutoff);
        points_.erase(points_.begin(), points_.begin() + removed);
        // vector::erase 不释放 capacity：逻辑点数额度已经归还，但多条 series
        // 各留下少量点时闲置缓冲会长期累积，实际 RSS 可以绕过内存背压。
        // 调用方必须先经 COW 保证本 buffer 独占；这里只在闲置显著时重建。
        // size 受 512 MiB 预算约束，size * ratio 不会溢出 size_t。
        if (!points_.empty() &&
            points_.capacity() >= kShrinkCapacityThreshold &&
            points_.capacity() > points_.size() * kShrinkCapacityRatio) {
            std::vector<VersionedPoint> compacted(points_.begin(), points_.end());
            points_.swap(compacted);
        }
        return removed;
    }

private:
    std::vector<VersionedPoint> points_;
};

struct ShardData {
    // 快照共享每条 series 的 buffer；提交只复制实际写入且仍被共享的 series。
    // 外层 map 仅保存 shared_ptr，复制成本不随驻留点数增长。
    std::map<uint64_t, std::shared_ptr<SeriesPoints>> series;
    size_t point_count() const {
        size_t count = 0;
        for (const auto& [_, points] : series) count += points->size();
        return count;
    }
};

struct ReadView {
    CommitVersion version{};
    int64_t cutoff{std::numeric_limits<int64_t>::min()};
    // Large queries keep the original whole-shard snapshot. Small queries use
    // the per-series snapshot below so a concurrent commit cannot be forced to
    // copy an entire shard's series map merely because one reader is active.
    // The per-series form pins exactly the SeriesPoints buffers the query
    // needs; writes to any other series remain in-place.
    std::vector<std::shared_ptr<const ShardData>> shards;
    // MemTables frozen by an in-flight flush. Their points are not in any
    // SSTable yet, so a reader must merge them with the active shards until
    // the flush publishes the manifest that covers them.
    std::vector<std::vector<std::shared_ptr<const ShardData>>> immutables;
    bool per_series{false};
    // For query series i, its MemTable generations are in
    // memtable_buffers[memtable_offsets[i] .. memtable_offsets[i + 1]).
    // Buffers are ordered active first, then frozen generations.
    std::vector<std::shared_ptr<const SeriesPoints>> memtable_buffers;
    std::vector<size_t> memtable_offsets;
    std::vector<std::shared_ptr<const SstableMetadata>> sstables;
};

std::string WalPayloadTxn(CommitVersion version,
                          const std::vector<DataPoint>& points) {
    std::string payload;
    Append(payload, kEncodedWalPayloadMagic);
    Append(payload, version);
    const uint32_t count = static_cast<uint32_t>(points.size());
    Append(payload, count);
    for (const auto& point : points) {
        AppendUvarint(payload, point.series_id);
        AppendUvarint(payload, ZigzagEncode(point.timestamp_ms));
        Append(payload, point.value);
    }
    return payload;
}

std::string WalPayloadExpire(CommitVersion version, int64_t cutoff) {
    std::string payload;
    Append(payload, version);
    Append(payload, cutoff);
    return payload;
}

bool AppendWalRecord(int fd, uint8_t type,
                     const std::string& payload) {
    if (fd < 0) return false;
    off_t record_start = ::lseek(fd, 0, SEEK_END);
    if (record_start < 0) return false;
    const uint32_t magic = kWalMagic;
    const uint64_t length = payload.size();
    const uint64_t checksum = Checksum(payload);
    std::string record;
    Append(record, magic);
    Append(record, type);
    Append(record, length);
    Append(record, checksum);
    record.append(payload);
    size_t written = 0;
    while (written < record.size()) {
        const ssize_t result =
            ::write(fd, record.data() + written, record.size() - written);
        if (result <= 0) {
            TruncateWalBestEffort(fd, record_start);
            return false;
        }
        written += static_cast<size_t>(result);
    }
    FaultPoint("wal_before_sync");
    if (SyncData(fd)) {
        FaultPoint("wal_after_sync");
        return true;
    }
    TruncateWalBestEffort(fd, record_start);
    return false;
}

bool AppendWalRecordNoSync(int fd, uint8_t type,
                           const std::string& payload) {
    if (fd < 0) return false;
    off_t record_start = ::lseek(fd, 0, SEEK_END);
    if (record_start < 0) return false;
    const uint32_t magic = kWalMagic;
    const uint64_t length = payload.size();
    const uint64_t checksum = Checksum(payload);
    std::string record;
    Append(record, magic);
    Append(record, type);
    Append(record, length);
    Append(record, checksum);
    record.append(payload);
    size_t written = 0;
    while (written < record.size()) {
        const ssize_t result =
            ::write(fd, record.data() + written, record.size() - written);
        if (result <= 0) {
            TruncateWalBestEffort(fd, record_start);
            return false;
        }
        written += static_cast<size_t>(result);
    }
    return true;
}

bool ReadFile(const std::filesystem::path& path, std::string* data) {
    std::ifstream in(path, std::ios::binary);
    if (!in) return false;
    *data = std::string(std::istreambuf_iterator<char>(in), {});
    return true;
}

struct SstableWriter {
    std::ofstream out;
    uint64_t hash{1469598103934665603ULL};
    uint64_t count{0};
    uint64_t payload_bytes{0};
    SstableMetadata metadata;
    uint32_t magic{kEncodedSstableMagic};
    // Page index being accumulated for the current series.
    SstablePageIndexEntry page;
    uint64_t page_series{0};
    bool have_page{false};
    SstableIndexEntry* current_entry{nullptr};

    void FlushPage() {
        if (!have_page) return;
        metadata.series[page_series].AddPage(page);
        ++metadata.page_index_entry_count;
        have_page = false;
    }

    bool Open(const std::filesystem::path& temp) {
        out.open(temp, std::ios::binary | std::ios::trunc);
        if (!out) return false;
        out.write(reinterpret_cast<const char*>(&magic), sizeof(magic));
        const uint64_t zero = 0;
        out.write(reinterpret_cast<const char*>(&zero), sizeof(zero));
        return true;
    }

    void Append(uint64_t series_id, int64_t timestamp, double value,
                CommitVersion version) {
        const uint64_t record_offset =
            sizeof(uint32_t) + sizeof(uint64_t) + payload_bytes;
        if (!current_entry || current_entry->series_id != series_id) {
            current_entry = &metadata.series[series_id];
            current_entry->series_id = series_id;
        }
        auto& entry = *current_entry;
        if (entry.point_count == 0) {
            entry.offset = record_offset;
        }
        // Encode exactly the same bytes into one bounded stack record, then
        // perform one stream write/hash rather than four per point.
        char record[38];
        size_t length = 0;
        const auto encode = [&](uint64_t v) {
            while (v >= 0x80) {
                record[length++] = static_cast<char>((v & 0x7f) | 0x80);
                v >>= 7;
            }
            record[length++] = static_cast<char>(v);
        };
        encode(series_id);
        encode(ZigzagEncode(timestamp));
        std::memcpy(record + length, &value, sizeof(value));
        length += sizeof(value);
        encode(version);
        WriteAndHash(record, length);
        ++entry.point_count;
        entry.byte_length = sizeof(uint32_t) + sizeof(uint64_t) + payload_bytes -
                            entry.offset;
        entry.min_timestamp = std::min(entry.min_timestamp, timestamp);
        entry.max_timestamp = std::max(entry.max_timestamp, timestamp);
        metadata.min_timestamp = std::min(metadata.min_timestamp, timestamp);
        metadata.max_timestamp = std::max(metadata.max_timestamp, timestamp);
        if (!have_page || page_series != series_id ||
            (entry.point_count - 1) % kDiskPageRecords == 0) {
            FlushPage();
            page = SstablePageIndexEntry{};
            page.offset = record_offset;
            page_series = series_id;
            have_page = true;
        }
        page.min_timestamp = std::min(page.min_timestamp, timestamp);
        page.max_timestamp = std::max(page.max_timestamp, timestamp);
        ++count;
    }

    void WriteAndHash(const char* bytes, size_t length) {
        out.write(bytes, static_cast<std::streamsize>(length));
        hash = HashRecord(hash, bytes, length);
        payload_bytes += length;
    }

    bool Finish() {
        FlushPage();
        out.write(reinterpret_cast<const char*>(&hash), sizeof(hash));
        out.flush();
        out.seekp(sizeof(uint32_t), std::ios::beg);
        out.write(reinterpret_cast<const char*>(&count), sizeof(count));
        out.flush();
        out.close();
        metadata.point_count = count;
        metadata.encoding = magic;
        return !out.fail();
    }

    void Discard() {
        out.close();
    }
};

struct StreamingReader {
    std::ifstream in;
    uint64_t hash{1469598103934665603ULL};
    uint64_t bytes{0};
    std::array<char, 64 * 1024> buffer;
    size_t position{0}, size{0};
    explicit StreamingReader(const std::filesystem::path& path)
        : in(path, std::ios::binary) {}
    bool ReadRaw(void* output, size_t length, bool hashed = true) {
        auto* out = static_cast<char*>(output);
        while (length) {
            if (position == size) {
                in.read(buffer.data(), buffer.size());
                size = static_cast<size_t>(in.gcount());
                position = 0;
                if (!size) return false;
            }
            const size_t count = std::min(length, size - position);
            std::memcpy(out, buffer.data() + position, count);
            if (hashed) {
                hash = HashRecord(hash, buffer.data() + position, count);
                bytes += count;
            }
            position += count; out += count; length -= count;
        }
        return true;
    }
    bool ReadUvarint(uint64_t* value) {
        uint64_t result = 0;
        for (unsigned shift = 0; shift < 64; shift += 7) {
            if (position == size) {
                in.read(buffer.data(), buffer.size());
                size = static_cast<size_t>(in.gcount()); position = 0;
                if (!size) return false;
            }
            const auto byte = static_cast<uint8_t>(buffer[position++]);
            hash = HashRecord(hash, reinterpret_cast<const char*>(&byte), 1); ++bytes;
            if (shift == 63 && byte > 1) return false;
            result |= static_cast<uint64_t>(byte & 0x7f) << shift;
            if (!(byte & 0x80)) { *value = result; return true; }
        }
        return false;
    }
    bool ReadDouble(double* value) { return ReadRaw(value, sizeof(*value)); }
};

// 查询只解码已在 Open 时校验过的 SST；每源固定 8 KiB，不再逐字节计算 hash。
// 同一次 Scan 内的 series sources 共用 SST 文件描述符，减少多 ID 查询的 fd 数。
class QueryFile {
public:
    explicit QueryFile(const std::filesystem::path& path) {
        fd_ = ::open(path.c_str(), O_RDONLY);
        if (fd_ < 0) {
            throw std::system_error(errno, std::generic_category(), "open SST query");
        }
    }
    ~QueryFile() { if (fd_ >= 0) ::close(fd_); }
    QueryFile(const QueryFile&) = delete;
    QueryFile& operator=(const QueryFile&) = delete;
    int fd() const { return fd_; }

private:
    int fd_{-1};
};

class QueryReader {
public:
    QueryReader(std::shared_ptr<QueryFile> file, uint64_t offset, uint64_t end)
        : file_(std::move(file)), offset_(offset), end_(end),
          capacity_(static_cast<size_t>(std::min<uint64_t>(8192, end - offset))),
          buffer_(new char[capacity_]) {}

    QueryReader(const QueryReader&) = delete;
    QueryReader& operator=(const QueryReader&) = delete;

    uint64_t ReadUvarint() {
        // Ten available bytes cover every legal uint64 encoding. Preserve
        // overflow checks and the refill path at buffer boundaries.
        if (size_ - position_ >= 10) {
            uint64_t value = 0;
            const auto* bytes = reinterpret_cast<const unsigned char*>(buffer_.get() + position_);
            for (unsigned i = 0; i < 10; ++i) {
                const uint8_t byte = bytes[i];
                if (i == 9 && byte > 1) throw std::runtime_error("invalid SST query varint");
                value |= static_cast<uint64_t>(byte & 0x7f) << (7 * i);
                if ((byte & 0x80) == 0) { position_ += i + 1; return value; }
            }
            throw std::runtime_error("invalid SST query varint");
        }
        uint64_t value = 0;
        for (unsigned shift = 0; shift < 64; shift += 7) {
            if (position_ == size_) Refill();
            const uint8_t byte = static_cast<uint8_t>(buffer_[position_++]);
            if (shift == 63 && byte > 1) {
                throw std::runtime_error("invalid SST query varint");
            }
            value |= static_cast<uint64_t>(byte & 0x7f) << shift;
            if ((byte & 0x80) == 0) return value;
        }
        throw std::runtime_error("invalid SST query varint");
    }

    double ReadDouble() {
        double value;
        if (size_ - position_ >= sizeof(value)) {
            std::memcpy(&value, buffer_.get() + position_, sizeof(value));
            position_ += sizeof(value);
        } else {
            ReadBytes(&value, sizeof(value));
        }
        return value;
    }

    void ReadBytes(void* output, size_t length) {
        auto* target = static_cast<char*>(output);
        while (length != 0) {
            if (position_ == size_) Refill();
            const size_t count = std::min(length, size_ - position_);
            std::memcpy(target, buffer_.get() + position_, count);
            position_ += count;
            target += count;
            length -= count;
        }
    }

    // One encoded record is series_id, zigzag timestamp, value and version:
    // at most three 10-byte varints plus a double. When the whole record is
    // buffered, decode it through a local pointer and publish the position
    // once. Updating position_ per field forms a store/load chain whose cost
    // depends on inlining; this keeps the hot loop independent of call-site
    // code layout. Validation matches ReadUvarint exactly.
    static constexpr size_t kMaxEncodedRecord = 10 + 10 + sizeof(double) + 10;
    bool DecodeRecord(uint64_t* zigzag_timestamp, double* value, uint64_t* version) {
        if (size_ - position_ < kMaxEncodedRecord) return false;
        const auto* const begin =
            reinterpret_cast<const unsigned char*>(buffer_.get() + position_);
        const unsigned char* p = begin;
        (void)DecodeVarint(&p);  // series_id is fixed by the validated index
        *zigzag_timestamp = DecodeVarint(&p);
        std::memcpy(value, p, sizeof(double));
        p += sizeof(double);
        *version = DecodeVarint(&p);
        position_ += static_cast<size_t>(p - begin);
        return true;
    }

private:
    static uint64_t DecodeVarint(const unsigned char** cursor) {
        const unsigned char* p = *cursor;
        uint64_t value = 0;
        for (unsigned i = 0; i < 10; ++i) {
            const uint8_t byte = p[i];
            if (i == 9 && byte > 1) throw std::runtime_error("invalid SST query varint");
            value |= static_cast<uint64_t>(byte & 0x7f) << (7 * i);
            if ((byte & 0x80) == 0) { *cursor = p + i + 1; return value; }
        }
        throw std::runtime_error("invalid SST query varint");
    }

    void Refill() {
        offset_ += position_;
        position_ = size_ = 0;
        if (offset_ >= end_) {
            throw std::runtime_error("truncated SST query record");
        }
        const size_t length = static_cast<size_t>(
            std::min<uint64_t>(capacity_, end_ - offset_));
        ssize_t count;
        do {
            count = ::pread(file_->fd(), buffer_.get(), length,
                            static_cast<off_t>(offset_));
        } while (count < 0 && errno == EINTR);
        if (count < 0) {
            throw std::system_error(errno, std::generic_category(), "pread SST query");
        }
        if (count == 0) {
            throw std::runtime_error("truncated SST query record");
        }
        // 正数短读仍可继续从实际读取的末尾 refill，只有 0 才表示截断。
        size_ = static_cast<size_t>(count);
    }

    std::shared_ptr<QueryFile> file_;
    uint64_t offset_;
    uint64_t end_;
    size_t position_{0};
    size_t size_{0};
    // A reader is confined to one indexed series chunk. Short chunks cannot
    // use a full 8 KiB buffer; allocating one per source amplifies fan-out RSS.
    // new char[] leaves the bytes uninitialized: pread fills before any read.
    size_t capacity_;
    std::unique_ptr<char[]> buffer_;
};

// 每个输入 SST 只持有固定缓冲和当前点；跨 series 复用文件描述符。
class SeriesReader {
public:
    explicit SeriesReader(const SstableMetadata& sstable)
        : fd_(::open(sstable.path.c_str(), O_RDONLY)),
          raw_(sstable.encoding == kWalMagic) {}
    ~SeriesReader() {
        if (fd_ >= 0) ::close(fd_);
    }
    SeriesReader(const SeriesReader&) = delete;
    SeriesReader& operator=(const SeriesReader&) = delete;

    bool IsOpen() const { return fd_ >= 0; }
    void Start(const SstableIndexEntry& entry) {
        series_id_ = entry.series_id;
        offset_ = entry.offset;
        unread_bytes_ = entry.byte_length;
        remaining = entry.point_count;
        position_ = size_ = 0;
        have_timestamp_ = false;
    }

    bool Next(VersionedPoint* point) {
        uint64_t series_id = 0;
        int64_t timestamp = 0;
        double value = 0.0;
        CommitVersion version = 0;
        if (raw_) {
            if (!ReadBytes(&series_id, sizeof(series_id)) ||
                !ReadBytes(&timestamp, sizeof(timestamp)) ||
                !ReadBytes(&value, sizeof(value)) ||
                !ReadBytes(&version, sizeof(version))) return false;
        } else {
            uint64_t zigzag_timestamp = 0;
            if (!ReadVarint(&series_id) || !ReadVarint(&zigzag_timestamp) ||
                !ReadBytes(&value, sizeof(value)) || !ReadVarint(&version)) {
                return false;
            }
            timestamp = ZigzagDecode(zigzag_timestamp);
        }
        if (series_id != series_id_ ||
            (have_timestamp_ && timestamp < last_timestamp_)) return false;
        last_timestamp_ = timestamp;
        have_timestamp_ = true;
        --remaining;
        // 必须恰好消费索引中的整个 chunk，截断/错误长度不能当作 EOF。
        if (remaining == 0 && (unread_bytes_ != 0 || position_ != size_)) {
            return false;
        }
        *point = {{series_id, timestamp, value}, version};
        return true;
    }

    uint64_t remaining{0};

private:
    bool Refill() {
        const size_t length = static_cast<size_t>(
            std::min<uint64_t>(unread_bytes_, sizeof(buffer_)));
        if (length == 0) return false;
        ssize_t bytes;
        do {
            bytes = ::pread(fd_, buffer_, length, static_cast<off_t>(offset_));
        } while (bytes < 0 && errno == EINTR);
        if (bytes <= 0) return false;
        size_ = static_cast<size_t>(bytes);
        position_ = 0;
        offset_ += size_;
        unread_bytes_ -= size_;
        return true;
    }

    bool ReadBytes(void* output, size_t length) {
        auto* bytes = static_cast<char*>(output);
        while (length != 0) {
            if (position_ == size_ && !Refill()) return false;
            const size_t count = std::min(length, size_ - position_);
            std::memcpy(bytes, buffer_ + position_, count);
            bytes += count;
            length -= count;
            position_ += count;
        }
        return true;
    }

    bool ReadVarint(uint64_t* value) {
        uint64_t result = 0;
        for (unsigned shift = 0; shift < 64; shift += 7) {
            if (position_ == size_ && !Refill()) return false;
            const auto byte = static_cast<uint8_t>(buffer_[position_++]);
            if (shift == 63 && byte > 1) return false;
            result |= static_cast<uint64_t>(byte & 0x7f) << shift;
            if ((byte & 0x80) == 0) {
                *value = result;
                return true;
            }
        }
        return false;
    }

    int fd_;
    bool raw_;
    char buffer_[64 * 1024];
    uint64_t series_id_{0};
    uint64_t offset_{0};
    uint64_t unread_bytes_{0};
    size_t position_{0};
    size_t size_{0};
    int64_t last_timestamp_{0};
    bool have_timestamp_{false};
};

}  // namespace

Cursor::Cursor(std::vector<DataPoint> points) : points_(std::move(points)) {}

Cursor::Cursor(std::function<std::optional<DataPoint>()> generator)
    : point_generator_(std::move(generator)) {}

Cursor::Cursor(std::function<std::optional<DataPoint>()> generator,
               std::function<void()> close_callback)
    : point_generator_(std::move(generator)),
      close_callback_(std::move(close_callback)) {}

Cursor::Cursor(std::vector<AggregateResult> results)
    : aggregates_(std::move(results)), aggregate_(true) {}

Cursor::Cursor(std::function<std::optional<AggregateResult>()> generator)
    : aggregate_generator_(std::move(generator)), aggregate_(true) {}

std::optional<DataPoint> Cursor::NextPoint() {
    if (closed_ || aggregate_) return std::nullopt;
    if (point_generator_) {
        try {
            auto point = point_generator_();
            if (!point) Close();
            return point;
        } catch (...) {
            Close();
            throw;
        }
    }
    if (index_ >= points_.size()) return std::nullopt;
    return points_[index_++];
}

std::optional<AggregateResult> Cursor::NextAggregate() {
    if (closed_ || !aggregate_) return std::nullopt;
    if (aggregate_generator_) {
        try {
            auto result = aggregate_generator_();
            if (!result) Close();
            return result;
        } catch (...) { Close(); throw; }
    }
    if (index_ >= aggregates_.size()) return std::nullopt;
    return aggregates_[index_++];
}

void Cursor::Close() {
    closed_ = true;
    auto callback = std::move(close_callback_);
    close_callback_ = {};
    points_.clear();
    aggregates_.clear();
    point_generator_ = {};
    aggregate_generator_ = {};
    if (!close_callback_called_) {
        close_callback_called_ = true;
        if (callback) callback();
    }
}

Cursor::~Cursor() {
    Close();
}

struct BatchSeriesStats {
    uint64_t points{};
    int64_t first_timestamp{};
    int64_t last_timestamp{};
    uint64_t projected_points{};
};

struct PendingWrite {
    std::vector<DataPoint> points;
    // Summarized once on the caller side and consumed after durable commit.
    // This avoids repeated global hash-table updates for hot series.
    std::unordered_map<uint64_t, BatchSeriesStats> series_stats;
    CommitVersion version{0};
    off_t wal_start{0};
    off_t wal_end{0};
    Status status{Status::Ok()};
    bool done{false};
};

// One commit split by shard: the unit of work of a shard worker.
struct ShardFragment {
    std::vector<VersionedPoint> points;
};

struct Engine::Impl {
    explicit Impl(std::filesystem::path root, Options opts)
        : root(std::move(root)), options(opts) {}
    ~Impl() {
        if (wal_fd >= 0) ::close(wal_fd);
        if (commit_wal_fd >= 0) ::close(commit_wal_fd);
        for (const int fd : shard_wal_fd) if (fd >= 0) ::close(fd);
    }

    std::filesystem::path root;
    Options options;
    std::vector<int> worker_cpus;
    std::filesystem::path wal_dir;
    uint64_t wal_segment{1};
    // Sharded WAL state (Options::sharded_wal). Each shard appends to its own
    // log; a separate commit log records which versions are durable.
    bool sharded_wal{false};
    std::filesystem::path shard_wal_dir;
    std::filesystem::path commit_wal_dir;
    std::vector<int> shard_wal_fd;
    int commit_wal_fd{-1};
    std::vector<uint64_t> shard_wal_segment;
    uint64_t commit_wal_segment{1};
    std::vector<std::pair<CommitVersion, CommitVersion>> committed_ranges;
    uint32_t wal_format{1};
    std::filesystem::path manifest_path;
    mutable std::mutex mutex;
    std::condition_variable flush_cv;
    std::thread flush_worker;
    std::condition_variable compaction_cv;
    // Signalled by the compaction worker whenever the live SSTable count drops,
    // so writers waiting on max_live_sstables can make progress.
    std::condition_variable compaction_done_cv;
    std::thread compaction_worker;
    std::condition_variable write_cv;
    // 写协调线程专用：只在队列由空变非空、停止或存储失败时通知。原先与等待
    // done/容量的写线程共用 write_cv，notify_one 可能唤醒别的等待者，只能靠
    // 200 µs 超时轮询兜底，空闲时每秒数千次空唤醒并争抢全局锁。
    std::condition_variable coordinator_cv;
    std::thread write_worker;
    std::deque<std::shared_ptr<PendingWrite>> write_queue;
    bool stopping_write{false};
    bool flush_requested{false};
    bool stopping_flush{false};
    // True while a flush owns a frozen generation and is building SSTables
    // outside the global mutex. New flush requests wait on flush_done_cv
    // instead of freezing a second generation.
    bool flushing{false};
    std::condition_variable flush_done_cv;
    bool compaction_requested{false};
    bool compacting{false};
    bool stopping_compaction{false};
    std::condition_variable close_cv;
    Engine* owner{nullptr};
    std::vector<std::shared_ptr<ShardData>> shards;
    // Each entry is one frozen MemTable generation (one snapshot per shard)
    // whose SSTables are being written. Guarded by mutex; only the single
    // in-flight flush appends an entry and removes it after publishing.
    std::vector<std::vector<std::shared_ptr<ShardData>>> immutable_shards;
    // Per-shard execution: each shard owns a mutex, a queue and a worker, so a
    // commit is applied by the shards in parallel instead of by one thread.
    std::vector<std::unique_ptr<std::mutex>> shard_mutex;
    std::vector<std::unique_ptr<std::condition_variable>> shard_cv;
    std::vector<std::deque<std::shared_ptr<ShardFragment>>> shard_queue;
    std::vector<std::thread> shard_worker;
    // 每个分片 worker 的停止标志，只在 shard_mutex[i] 下读写。不用
    // vector<bool>：按位打包会让相邻分片的标志落在同一字节上互相竞争。
    std::vector<unsigned char> shard_stopping;
    std::mutex ack_mutex;
    std::condition_variable ack_cv;
    size_t inflight_fragments{0};
    // Highest commit version whose fragments have all been applied; readers
    // never observe a partially applied batch.
    CommitVersion visible_version{0};
    CommitVersion next_version{1};
    int64_t cutoff{std::numeric_limits<int64_t>::min()};
    bool closed{false};
    bool closing{false};
    size_t points_since_flush{0};
    std::vector<std::filesystem::path> current_files;
    std::vector<std::shared_ptr<SstableMetadata>> sstable_metadata;
    uint64_t wal_bytes_replayed{0};
    uint64_t wal_valid_bytes{0};
    uint64_t wal_syncs{0};
    // Instrumentation for the performance report: time spent inside the WAL
    // fsync, inside a whole flush and inside a whole compaction round, plus the
    // bytes actually appended to the WAL (wal_bytes above only reflects the
    // segments still on disk, which is 0 after a clean close).
    uint64_t wal_sync_ns{0};
    uint64_t flush_ns{0};
    // Split of flush_ns: time under the global mutex (freeze + publish) versus
    // time spent building SSTables with the mutex released.
    uint64_t flush_lock_ns{0};
    uint64_t flush_write_ns{0};
    uint64_t compaction_ns{0};
    uint64_t wal_bytes_written{0};
    size_t active_writers{0};
    uint64_t next_file_number{1};
    int wal_fd{-1};
    uint64_t compaction_count{0};
    uint64_t flush_count{0};
    size_t memtable_bytes{0};
    Status storage_error{Status::Ok()};
    // Persistence failure may happen after rename: the durable file set is then
    // ambiguous. Never continue writes or unlink files; reopen to reconcile.
    void RecordStorageError(Status status) {
        if (storage_error.ok) storage_error = std::move(status);
        write_cv.notify_all();
        coordinator_cv.notify_all();
        compaction_done_cv.notify_all();
        flush_done_cv.notify_all();
    }
    std::unordered_map<uint64_t, uint64_t> hot_series_points;
    std::vector<CommitVersion> covered_commit_versions;
    CommitVersion metadata_covered_commit_version{0};
    size_t active_read_views{0};
    std::vector<std::shared_ptr<SstableMetadata>> obsolete_sstables;
    CommitVersion last_flushed_version{0};
    std::unordered_map<uint64_t, int64_t> last_timestamps;

    // Each streaming cursor holds one decoder per (series, SSTable) pair it
    // touches, so this cap bounds open descriptors rather than result memory.
    static constexpr size_t kMaxConcurrentScans = 16;
    std::mutex scan_mu;
    std::condition_variable scan_cv;
    size_t active_scans{0};
    // Close 必须唤醒等待准入的查询，否则 gate 占满时关闭会永久阻塞。
    // 读（等待谓词）与写（Close）都必须在 scan_mu 下发生：否则通知可能落在
    // 「谓词求值」与「进入 wait」之间，notify_all 丢失，等待者永不醒来。
    std::atomic<bool> scan_gate_stopping{false};

    size_t ShardFor(uint64_t series_id) const {
        uint64_t value = series_id;
        value ^= value >> 30;
        value *= 0xbf58476d1ce4e5b9ULL;
        value ^= value >> 27;
        value *= 0x94d049bb133111ebULL;
        value ^= value >> 31;
        return value % options.shard_count;
    }

    ReadView ViewLocked(const std::vector<uint64_t>& query_series,
                        int64_t start, int64_t end) const {
        ReadView view;
        // Only fully applied batches are visible: a reader never observes half
        // of a cross-shard commit.
        view.version = visible_version;
        view.cutoff = cutoff;
        // Small-query snapshots pin only the queried series. This keeps a
        // concurrent commit from copying the whole series map of a shard just
        // because a single reader is active (the common mixed workload).
        // Large queries keep the whole-shard snapshot: walking thousands of
        // selected series through every generation would add metadata work to
        // read-heavy scans that already touch all shards and files.
        constexpr size_t kPerSeriesSnapshotLimit = 1024;
        if (query_series.size() <= kPerSeriesSnapshotLimit) {
            view.per_series = true;
            view.memtable_offsets.resize(query_series.size() + 1);
            view.memtable_buffers.reserve(
                query_series.size() * (1 + immutable_shards.size()));
            const int64_t effective_start = std::max(start, view.cutoff);
            const auto intersects = [&](const std::shared_ptr<const SeriesPoints>& points) {
                // Buffers whose current range does not intersect the query do
                // not need to be pinned. This matters for historical/narrow
                // reads while writes are appending to an active MemTable: the
                // view must not force a COW of a buffer it will never read.
                return points && !points->empty() &&
                       points->front().point.timestamp_ms < end &&
                       points->back().point.timestamp_ms >= effective_start;
            };
            for (size_t i = 0; i < query_series.size(); ++i) {
                const uint64_t series_id = query_series[i];
                const size_t shard_id = ShardFor(series_id);
                {
                    std::lock_guard lock(*shard_mutex[shard_id]);
                    const auto& table = shards[shard_id]->series;
                    const auto it = table.find(series_id);
                    if (it != table.end() && intersects(it->second)) {
                        view.memtable_buffers.push_back(it->second);
                    }
                }
                for (const auto& frozen : immutable_shards) {
                    const auto& table = frozen[shard_id]->series;
                    const auto it = table.find(series_id);
                    if (it != table.end() && intersects(it->second)) {
                        view.memtable_buffers.push_back(it->second);
                    }
                }
                view.memtable_offsets[i + 1] = view.memtable_buffers.size();
            }
        } else {
            view.shards.reserve(shards.size());
            for (size_t i = 0; i < shards.size(); ++i) {
                std::lock_guard lock(*shard_mutex[i]);
                view.shards.push_back(shards[i]);
            }
            view.immutables.reserve(immutable_shards.size());
            for (const auto& frozen : immutable_shards) {
                view.immutables.emplace_back(frozen.begin(), frozen.end());
            }
        }
        // Filter by immutable file bounds before pinning. Do not look up
        // individual series in the on-disk index under the global lock.
        const int64_t lower = std::max(start, view.cutoff);
        if (query_series.empty() || lower >= end) return view;
        const bool single = query_series.size() == 1;
        const size_t shard = single ? ShardFor(query_series.front()) : 0;
        view.sstables.reserve(sstable_metadata.size());
        for (const auto& sstable : sstable_metadata) {
            if ((single && sstable->shard_id != shard) ||
                sstable->max_timestamp < lower || sstable->min_timestamp >= end) continue;
            view.sstables.push_back(sstable);
            ++sstable->refs;
        }
        return view;
    }

    Status ValidateBatch(
        const std::vector<DataPoint>& points,
        const std::unordered_map<uint64_t, BatchSeriesStats>& series_stats) const {
        if (points.empty()) return Status::Error("empty batch");
        for (const auto& point : points) {
            if (point.timestamp_ms < cutoff) {
                return Status::Error("point is before expiration cutoff");
            }
        }
        for (const auto& [series, stats] : series_stats) {
            const auto committed = last_timestamps.find(series);
            if (committed != last_timestamps.end() &&
                stats.first_timestamp <= committed->second) {
                return Status::Error("timestamp is not greater than last committed timestamp");
            }
        }
        // Pending writes are already summarized by series. Compare their last
        // timestamp with this batch's first timestamp instead of rescanning
        // every pending point while holding the global write lock.
        for (const auto& pending : write_queue) {
            for (const auto& [series, pending_stats] : pending->series_stats) {
                const auto current = series_stats.find(series);
                if (current != series_stats.end() &&
                    current->second.first_timestamp <= pending_stats.last_timestamp) {
                    return Status::Error("batch timestamps are not strictly increasing");
                }
            }
        }
        return Status::Ok();
    }

    // 恢复时按需复制 series，乱序插入或重复版本只在新增 timestamp 时计数。
    void AppendToMemtable(uint64_t series_id, int64_t timestamp,
                          const DataPoint& point, CommitVersion version) {
        auto& slot = shards[ShardFor(series_id)]->series[series_id];
        if (!slot) {
            slot = std::make_shared<SeriesPoints>();
        } else if (slot.use_count() != 1) {
            slot = std::make_shared<SeriesPoints>(*slot);
        }
        const bool inserted = slot->Upsert(VersionedPoint{point, version});
        auto [last, first] = last_timestamps.emplace(series_id, timestamp);
        if (!first) last->second = std::max(last->second, timestamp);
        if (inserted) {
            memtable_bytes += sizeof(DataPoint) + sizeof(CommitVersion);
            ++hot_series_points[series_id];
            ++points_since_flush;
        }
    }

    void ApplyPoints(const std::vector<DataPoint>& points, CommitVersion version) {
        std::set<size_t> touched;
        for (const auto& point : points) touched.insert(ShardFor(point.series_id));
        for (const auto shard_id : touched) {
            if (shards[shard_id].use_count() != 1) {
                shards[shard_id] = std::make_shared<ShardData>(*shards[shard_id]);
            }
        }
        for (const auto& point : points) {
            AppendToMemtable(point.series_id, point.timestamp_ms, point, version);
        }
    }

    // 清理失效的写入跟踪项。last_timestamps 只用于拒绝不递增的写入，而早于
    // cutoff 的时间戳本就会被 ValidateBatch 拒绝：last < cutoff 的条目对任何
    // 判定都不再起作用。计数归零的热点项同理。否则 series 持续更替时两张表
    // 只增不减（过期只回收数据，不回收跟踪项）。
    void PruneWriteTrackingLocked() {
        for (auto it = last_timestamps.begin(); it != last_timestamps.end();) {
            if (it->second < cutoff) {
                it = last_timestamps.erase(it);
            } else {
                ++it;
            }
        }
        for (auto it = hot_series_points.begin(); it != hot_series_points.end();) {
            if (it->second == 0) {
                it = hot_series_points.erase(it);
            } else {
                ++it;
            }
        }
    }

    void ClearMemtableLocked() {
        for (size_t i = 0; i < shards.size(); ++i) {
            std::lock_guard lock(*shard_mutex[i]);
            shards[i] = std::make_shared<ShardData>();
        }
        memtable_bytes = 0;
    }

    // Splits a committed group by shard, hands every fragment to that shard's
    // worker and waits until all of them have been applied. Called with the
    // global mutex held, so no flush or expire can interleave with a commit.
    void DispatchGroup(const std::vector<std::shared_ptr<PendingWrite>>& group) {
        std::vector<std::shared_ptr<ShardFragment>> fragments(shards.size());
        std::vector<size_t> fragment_sizes(shards.size(), 0);
        for (const auto& request : group) {
            for (const auto& [series_id, stats] : request->series_stats) {
                fragment_sizes[ShardFor(series_id)] += stats.points;
            }
        }
        for (size_t shard_id = 0; shard_id < fragments.size(); ++shard_id) {
            if (!fragment_sizes[shard_id]) continue;
            fragments[shard_id] = std::make_shared<ShardFragment>();
            fragments[shard_id]->points.reserve(fragment_sizes[shard_id]);
        }
        for (const auto& request : group) {
            for (const auto& point : request->points) {
                const size_t shard_id = ShardFor(point.series_id);
                fragments[shard_id]->points.push_back(
                    VersionedPoint{point, request->version});
                memtable_bytes += sizeof(DataPoint) + sizeof(CommitVersion);
            }
            for (const auto& [series_id, stats] : request->series_stats) {
                last_timestamps[series_id] = stats.last_timestamp;
                hot_series_points[series_id] += stats.points;
            }
        }
        size_t pending = 0;
        for (const auto& fragment : fragments) {
            if (fragment) ++pending;
        }
        if (pending == 0) return;
        {
            std::lock_guard guard(ack_mutex);
            inflight_fragments = pending;
        }
        for (size_t i = 0; i < fragments.size(); ++i) {
            if (!fragments[i]) continue;
            {
                std::lock_guard lock(*shard_mutex[i]);
                shard_queue[i].push_back(fragments[i]);
            }
            shard_cv[i]->notify_one();
        }
        std::unique_lock ack_lock(ack_mutex);
        ack_cv.wait(ack_lock, [&] { return inflight_fragments == 0; });
    }

    void ApplyFragment(size_t shard_id, const ShardFragment& fragment) {
        std::lock_guard lock(*shard_mutex[shard_id]);
        if (shards[shard_id].use_count() != 1) {
            shards[shard_id] = std::make_shared<ShardData>(*shards[shard_id]);
        }
        for (const auto& point : fragment.points) {
            auto& slot = shards[shard_id]->series[point.point.series_id];
            if (!slot) {
                slot = std::make_shared<SeriesPoints>();
            } else if (slot.use_count() != 1) {
                // shard 已独占时，未修改过的 series 仍可能被更早的快照共享。
                slot = std::make_shared<SeriesPoints>(*slot);
            }
            slot->Upsert(point);
        }
    }

    Status WriteMergedShard(
        const std::vector<std::shared_ptr<SstableMetadata>>& sources,
        SstableWriter* writer, int64_t merge_cutoff, CommitVersion merge_version) {
        using SeriesIterator = decltype(SstableMetadata::series)::const_iterator;
        using SeriesItem = std::pair<uint64_t, size_t>;
        std::vector<SeriesIterator> positions;
        std::vector<std::unique_ptr<SeriesReader>> readers(sources.size());
        std::priority_queue<SeriesItem, std::vector<SeriesItem>,
                            std::greater<SeriesItem>> series_heap;
        positions.reserve(sources.size());
        for (size_t i = 0; i < sources.size(); ++i) {
            positions.push_back(sources[i]->series.begin());
            if (positions[i] == sources[i]->series.end()) continue;
            readers[i] = std::make_unique<SeriesReader>(*sources[i]);
            if (!readers[i]->IsOpen()) {
                return Status::Error("compaction open failed: " +
                                     sources[i]->path.string());
            }
            series_heap.emplace(positions[i]->first, i);
        }
        struct Item {
            VersionedPoint point;
            size_t source;
        };
        struct ItemGreater {
            bool operator()(const Item& left, const Item& right) const {
                return std::tie(left.point.point.timestamp_ms, left.source) >
                       std::tie(right.point.point.timestamp_ms, right.source);
            }
        };
        std::priority_queue<Item, std::vector<Item>, ItemGreater> point_heap;
        const auto advance = [&](size_t i) {
            if (readers[i]->remaining == 0) return true;
            VersionedPoint point;
            if (!readers[i]->Next(&point)) return false;
            point_heap.push({point, i});
            return true;
        };
        const auto read_error = [&](size_t i) {
            return Status::Error("compaction read failed: " +
                                 sources[i]->path.string());
        };
        struct ChunkRange { size_t source; int64_t first; int64_t last; };
        std::vector<ChunkRange> ranges;
        ranges.reserve(sources.size());
        // Disjoint chunks still decode and validate every record. Only heap
        // maintenance is skipped; overlapping timestamps use the old merge.
        while (!series_heap.empty()) {
            ranges.clear();
            const uint64_t series_id = series_heap.top().first;
            do {
                const size_t i = series_heap.top().second;
                series_heap.pop();
                readers[i]->Start(positions[i]->second);
                ranges.push_back({i, positions[i]->second.min_timestamp,
                                     positions[i]->second.max_timestamp});
                if (++positions[i] != sources[i]->series.end()) {
                    series_heap.emplace(positions[i]->first, i);
                }
            } while (!series_heap.empty() &&
                     series_heap.top().first == series_id);
            std::sort(ranges.begin(), ranges.end(), [](const auto& a, const auto& b) {
                return std::tie(a.first, a.source) < std::tie(b.first, b.source);
            });
            bool disjoint = true;
            for (size_t n = 1; n < ranges.size(); ++n)
                if (ranges[n - 1].last >= ranges[n].first) disjoint = false;
            if (disjoint) {
                for (const auto& chunk : ranges) {
                    std::optional<VersionedPoint> pending;
                    const auto emit = [&] {
                        if (pending->point.timestamp_ms < merge_cutoff ||
                            pending->version > merge_version) return;
                        writer->Append(series_id, pending->point.timestamp_ms,
                                       pending->point.value, pending->version);
                    };
                    while (readers[chunk.source]->remaining) {
                        VersionedPoint point;
                        if (!readers[chunk.source]->Next(&point)) return read_error(chunk.source);
                        if (pending && pending->point.timestamp_ms == point.point.timestamp_ms) {
                            if (point.version > pending->version) pending = point;
                        } else {
                            if (pending) emit();
                            pending = point;
                        }
                        if (!writer->out) return Status::Error("SSTable write failed");
                    }
                    if (pending) emit();
                    if (!writer->out) return Status::Error("SSTable write failed");
                }
                continue;
            }
            for (const auto& chunk : ranges)
                if (!advance(chunk.source)) return read_error(chunk.source);
            while (!point_heap.empty()) {
                Item best = point_heap.top();
                point_heap.pop();
                if (!advance(best.source)) return read_error(best.source);
                while (!point_heap.empty() &&
                       point_heap.top().point.point.timestamp_ms ==
                           best.point.point.timestamp_ms) {
                    const Item duplicate = point_heap.top();
                    point_heap.pop();
                    if (duplicate.point.version > best.point.version) {
                        best = duplicate;
                    }
                    if (!advance(duplicate.source)) {
                        return read_error(duplicate.source);
                    }
                }
                // 与原实现一致：先取最大版本，再应用合并视图的版本上界。
                if (best.point.point.timestamp_ms < merge_cutoff ||
                    best.point.version > merge_version) continue;
                writer->Append(series_id, best.point.point.timestamp_ms,
                               best.point.point.value, best.point.version);
                if (!writer->out) return Status::Error("SSTable write failed");
            }
        }
        return Status::Ok();
    }

    bool ShouldCompactLocked(size_t threshold) const {
        for (size_t shard_id = 0; shard_id < shards.size(); ++shard_id) {
            std::map<size_t, size_t> counts;
            for (const auto& sstable : sstable_metadata) {
                if (sstable->shard_id == shard_id) {
                    ++counts[sstable->level];
                }
            }
            for (const auto& [level, count] : counts) {
                if (count >= threshold) return true;
            }
        }
        return false;
    }

    struct CompactionJob {
        size_t shard_id{};
        size_t level{};
        int64_t cutoff{};
        CommitVersion version{};
        std::vector<std::shared_ptr<SstableMetadata>> sources;
        std::filesystem::path file;
        std::filesystem::path temp;
    };

    std::vector<CompactionJob> PlanCompactionLocked(size_t threshold) {
        std::vector<CompactionJob> jobs;
        const size_t kNoLevel = std::numeric_limits<size_t>::max();
        std::vector<size_t> compact_level(shards.size(), kNoLevel);
        for (size_t shard_id = 0; shard_id < shards.size(); ++shard_id) {
            std::map<size_t, size_t> counts;
            for (const auto& sstable : sstable_metadata) {
                if (sstable->shard_id == shard_id) ++counts[sstable->level];
            }
            for (const auto& [level, count] : counts) {
                if (count >= threshold) {
                    compact_level[shard_id] = level;
                    break;
                }
            }
        }
        for (size_t shard_id = 0; shard_id < shards.size(); ++shard_id) {
            if (compact_level[shard_id] == kNoLevel) continue;
            CompactionJob job;
            job.shard_id = shard_id;
            job.level = compact_level[shard_id];
            job.cutoff = cutoff;
            job.version = visible_version;
            for (const auto& sstable : sstable_metadata) {
                if (sstable->shard_id == shard_id &&
                    sstable->level == job.level) {
                    job.sources.push_back(sstable);
                    ++sstable->refs;
                }
            }
            std::string filename = "shard-";
            filename += shard_id < 10 ? "0" : "";
            filename += std::to_string(shard_id);
            filename += "-" + std::to_string(next_file_number) + ".sst";
            job.file = root / "sst" / filename;
            job.temp = job.file.string() + ".tmp";
            ++next_file_number;
            jobs.push_back(std::move(job));
        }
        return jobs;
    }

    Status MergeCompactionJob(const CompactionJob& job,
                              std::shared_ptr<SstableMetadata>* out) {
        SstableWriter writer;
        if (!writer.Open(job.temp)) return Status::Error("cannot create SSTable");
        auto status = WriteMergedShard(job.sources, &writer, job.cutoff, job.version);
        if (!status.ok) {
            writer.Discard();
            std::error_code ec;
            std::filesystem::remove(job.temp, ec);
            return status;
        }
        if (writer.count == 0) {
            writer.Discard();
            std::error_code ec;
            std::filesystem::remove(job.temp, ec);
            *out = nullptr;
            return Status::Ok();
        }
        if (!writer.Finish()) {
            std::error_code ec;
            std::filesystem::remove(job.temp, ec);
            return Status::Error("SSTable write failed");
        }
        if (!SyncFile(job.temp)) return Status::Error("SSTable sync failed");
        std::error_code ec;
        std::filesystem::rename(job.temp, job.file, ec);
        if (ec) return Status::Error("SSTable publish failed");
        if (!SyncDirectory(job.file.parent_path())) {
            return Status::Error("SSTable directory sync failed");
        }
        auto metadata =
            std::make_shared<SstableMetadata>(std::move(writer.metadata));
        metadata->path = job.file;
        metadata->shard_id = job.shard_id;
        metadata->level = job.level + 1;
        *out = std::move(metadata);
        return Status::Ok();
    }

    Status PublishCompactionLocked(
        const std::vector<CompactionJob>& jobs,
        const std::vector<std::shared_ptr<SstableMetadata>>& published) {
        for (const auto& job : jobs) {
            for (const auto& source : job.sources) {
                if (source->refs > 0) --source->refs;
            }
        }
        std::unordered_set<const SstableMetadata*> source_ptrs;
        for (const auto& job : jobs) {
            for (const auto& source : job.sources) {
                source_ptrs.insert(source.get());
            }
        }
        std::vector<std::shared_ptr<SstableMetadata>> retained;
        retained.reserve(sstable_metadata.size());
        for (const auto& sstable : sstable_metadata) {
            if (source_ptrs.count(sstable.get()) != 0) {
                obsolete_sstables.push_back(sstable);
            } else {
                retained.push_back(sstable);
            }
        }
        sstable_metadata = std::move(retained);
        sstable_metadata.insert(sstable_metadata.end(), published.begin(),
                                published.end());
        current_files.clear();
        current_files.reserve(sstable_metadata.size());
        for (const auto& sstable : sstable_metadata) {
            current_files.push_back(sstable->path);
        }
        FaultPoint("compaction_before_manifest");
        auto status = PublishManifestLocked(current_files);
        if (!status.ok) {
            RecordStorageError(status);
            return status;
        }
        FaultPoint("compaction_after_manifest");
        ++compaction_count;
        return Status::Ok();
    }

    Status GarbageCollectLocked() {
        if (!storage_error.ok) return storage_error;
        bool deleted = false;
        Status result = Status::Ok();
        std::vector<std::shared_ptr<SstableMetadata>> retained;
        retained.reserve(obsolete_sstables.size());
        for (const auto& obsolete : obsolete_sstables) {
            if (obsolete->refs == 0) {
                std::error_code ec;
                FaultPoint("gc_before_delete");
                const bool removed = std::filesystem::remove(obsolete->path, ec);
                if (ec) {
                    retained.push_back(obsolete);
                    result = Status::Error("GC file removal failed: " + ec.message());
                } else {
                    deleted = deleted || removed;
                    FaultPoint("gc_after_delete");
                }
            } else {
                retained.push_back(obsolete);
            }
        }
        obsolete_sstables = std::move(retained);
        if (deleted && !SyncDirectory(root / "sst")) {
            return Status::Error("GC directory sync failed");
        }
        return result;
    }

    // 启动时回收孤儿 SST：被 Compaction / 过期替换、当时仍被查询引用而来不及
    // GC 的旧文件（待删除列表只在内存中，重启即丢失），以及已改名就位但
    // Manifest 尚未发布就崩溃留下的 Flush / Compaction 输出。前提是 Manifest
    // 已成功加载；删除前先持久化读到的 Manifest 与根目录项，保证删除依据的
    // 文件集合在掉电后不会回退到仍引用这些文件的旧 Manifest。未发布输出的数据
    // 仍在 WAL 中（WAL 只在 Manifest 发布后轮转），删除不丢已确认写入。
    Status RemoveOrphanSstables() {
        if (!SyncFile(manifest_path) || !SyncDirectory(root)) {
            return Status::Error("cannot persist Manifest before orphan cleanup");
        }
        std::unordered_set<std::string> live;
        for (const auto& file : current_files) {
            live.insert(file.lexically_normal().string());
        }
        const auto dir = root / "sst";
        std::vector<std::filesystem::path> orphans;
        std::error_code ec;
        std::filesystem::directory_iterator it(dir, ec);
        for (; !ec && it != std::filesystem::directory_iterator(); it.increment(ec)) {
            std::error_code entry_ec;
            if (!it->is_regular_file(entry_ec) || entry_ec) continue;
            const auto& path = it->path();
            if (path.extension() != ".sst") continue;
            if (live.count(path.lexically_normal().string()) == 0) {
                orphans.push_back(path);
            }
        }
        // 列目录或删除失败都只影响空间回收：已识别的照删，其余留给下次打开。
        bool removed = false;
        for (const auto& path : orphans) {
            std::error_code remove_ec;
            if (std::filesystem::remove(path, remove_ec)) removed = true;
        }
        if (removed) (void)SyncDirectory(dir);
        return Status::Ok();
    }

    Status PublishManifestLocked(
        const std::vector<std::filesystem::path>& files,
        const std::vector<std::shared_ptr<SstableMetadata>>&
            additional_metadata = {}) {
        const auto manifest_tmp = manifest_path.string() + ".tmp";
        {
            std::ofstream manifest(manifest_tmp, std::ios::trunc);
            if (!manifest) return Status::Error("cannot create Manifest");
            std::string manifest_text;
            manifest_text += std::to_string(cutoff) + " " +
                             std::to_string(next_version) + " " +
                             std::to_string(next_file_number) + "\n";
            manifest_text +=
                std::string("WAL_FORMAT ") + (sharded_wal ? "2" : "1") + "\n";
            manifest_text += "WAL_DIR " + NormalizePath(wal_dir).string() + "\n";
            for (size_t shard_id = 0;
                 shard_id < covered_commit_versions.size(); ++shard_id) {
                manifest_text += "COVERED " + std::to_string(shard_id) + " " +
                                 std::to_string(
                                     covered_commit_versions[shard_id]) +
                                 "\n";
            }
            std::unordered_map<std::string, size_t> levels_by_path;
            levels_by_path.reserve(sstable_metadata.size() +
                                   additional_metadata.size());
            const auto add_metadata = [&levels_by_path](const auto& metadata) {
                for (const auto& sstable : metadata) {
                    levels_by_path.insert_or_assign(
                        sstable->path.lexically_normal().string(),
                        sstable->level);
                }
            };
            add_metadata(sstable_metadata);
            add_metadata(additional_metadata);
            for (size_t i = 0; i < files.size(); ++i) {
                const auto level_it =
                    levels_by_path.find(files[i].lexically_normal().string());
                if (level_it == levels_by_path.end()) {
                    return Status::Error("missing SSTable level metadata");
                }
                manifest_text +=
                    std::to_string(i) + " " +
                    std::filesystem::relative(files[i], root).string() + " " +
                    std::to_string(level_it->second) + "\n";
            }
            manifest << manifest_text;
            manifest << "CHECKSUM " << Checksum(manifest_text) << '\n';
        }
        if (!SyncFile(manifest_tmp)) return Status::Error("Manifest sync failed");
        std::error_code ec;
        std::filesystem::rename(manifest_tmp, manifest_path, ec);
        if (ec) return Status::Error("Manifest publish failed");
        if (!SyncDirectory(root)) {
            return Status::Error("Manifest directory sync failed");
        }
        const auto current_tmp = root / "CURRENT.tmp";
        {
            std::ofstream current(current_tmp, std::ios::trunc);
            if (!current) return Status::Error("cannot create CURRENT");
            current << "MANIFEST\n";
            current.close();
        }
        if (!SyncFile(current_tmp)) return Status::Error("CURRENT sync failed");
        std::error_code current_ec;
        std::filesystem::rename(current_tmp, root / "CURRENT", current_ec);
        if (current_ec) return Status::Error("CURRENT publish failed");
        if (!SyncDirectory(root)) {
            return Status::Error("CURRENT directory sync failed");
        }
        return Status::Ok();
    }

    Status ReadSstableMetadata(const std::filesystem::path& path,
                               size_t shard_id,
                               std::shared_ptr<SstableMetadata>* metadata) {
        std::ifstream in(path, std::ios::binary);
        if (!in) return Status::Error("cannot read SSTable metadata");
        uint32_t magic = 0;
        uint64_t count = 0;
        in.read(reinterpret_cast<char*>(&magic), sizeof(magic));
        in.read(reinterpret_cast<char*>(&count), sizeof(count));
        if (!in || (magic != kWalMagic && magic != kEncodedSstableMagic)) {
            return Status::Error("invalid SSTable metadata");
        }
        auto result = std::make_shared<SstableMetadata>();
        result->path = path;
        result->shard_id = shard_id;
        result->point_count = count;
        result->encoding = magic;
        if (magic == kEncodedSstableMagic) {
            StreamingReader reader(path);
            reader.in.seekg(sizeof(uint32_t) + sizeof(uint64_t),
                            std::ios::beg);
            if (!reader.in) return Status::Error("cannot read SSTable");
            // Records arrive grouped by series and time-sorted within a series,
            // so pages are simply every kDiskPageRecords consecutive records.
            SstablePageIndexEntry page;
            uint64_t page_series = 0;
            bool have_page = false;
            const auto flush_page = [&]() {
                if (!have_page) return;
                result->series[page_series].AddPage(page);
                ++result->page_index_entry_count;
                have_page = false;
            };
            for (uint64_t i = 0; i < count; ++i) {
                const uint64_t record_offset =
                    sizeof(uint32_t) + sizeof(uint64_t) + reader.bytes;
                uint64_t series_id = 0;
                uint64_t zigzag_timestamp = 0;
                double value = 0.0;
                uint64_t version = 0;
                if (!reader.ReadUvarint(&series_id) ||
                    !reader.ReadUvarint(&zigzag_timestamp) ||
                    !reader.ReadDouble(&value) ||
                    !reader.ReadUvarint(&version)) {
                    return Status::Error("truncated encoded SSTable");
                }
                const int64_t timestamp = ZigzagDecode(zigzag_timestamp);
                auto& entry = result->series[series_id];
                entry.series_id = series_id;
                if (entry.point_count == 0) entry.offset = record_offset;
                ++entry.point_count;
                entry.byte_length = sizeof(uint32_t) + sizeof(uint64_t) +
                                    reader.bytes - entry.offset;
                entry.min_timestamp = std::min(entry.min_timestamp, timestamp);
                entry.max_timestamp = std::max(entry.max_timestamp, timestamp);
                result->min_timestamp =
                    std::min(result->min_timestamp, timestamp);
                result->max_timestamp =
                    std::max(result->max_timestamp, timestamp);

                if (!have_page || page_series != series_id ||
                    (entry.point_count - 1) % kDiskPageRecords == 0) {
                    flush_page();
                    page = SstablePageIndexEntry{};
                    page.offset = record_offset;
                    page_series = series_id;
                    have_page = true;
                }
                page.min_timestamp = std::min(page.min_timestamp, timestamp);
                page.max_timestamp = std::max(page.max_timestamp, timestamp);
            }
            flush_page();
            uint64_t recorded_checksum = 0;
            if (!reader.ReadRaw(&recorded_checksum, sizeof(recorded_checksum), false) ||
                reader.hash != recorded_checksum) {
                return Status::Error("SSTable checksum mismatch");
            }
            *metadata = std::move(result);
            return Status::Ok();
        }
        uint64_t hash = 1469598103934665603ULL;
        for (uint64_t i = 0; i < count; ++i) {
            uint64_t series_id = 0;
            int64_t timestamp = 0;
            double value = 0.0;
            CommitVersion version = 0;
            in.read(reinterpret_cast<char*>(&series_id), sizeof(uint64_t));
            in.read(reinterpret_cast<char*>(&timestamp), sizeof(int64_t));
            in.read(reinterpret_cast<char*>(&value), sizeof(double));
            in.read(reinterpret_cast<char*>(&version), sizeof(CommitVersion));
            if (!in) return Status::Error("truncated SSTable metadata");
            char raw[sizeof(uint64_t) + sizeof(int64_t) +
                     sizeof(double) + sizeof(CommitVersion)];
            std::memcpy(raw, &series_id, sizeof(uint64_t));
            std::memcpy(raw + sizeof(uint64_t), &timestamp, sizeof(int64_t));
            std::memcpy(raw + sizeof(uint64_t) + sizeof(int64_t),
                        &value, sizeof(double));
            std::memcpy(raw + sizeof(uint64_t) + sizeof(int64_t) +
                            sizeof(double),
                        &version, sizeof(CommitVersion));
            hash = HashRecord(hash, raw, sizeof(raw));
            auto& entry = result->series[series_id];
            entry.series_id = series_id;
            if (entry.point_count == 0) {
                entry.offset =
                    sizeof(uint32_t) + sizeof(uint64_t) +
                    i * (sizeof(uint64_t) + sizeof(int64_t) +
                         sizeof(double) + sizeof(CommitVersion));
            }
            ++entry.point_count;
            entry.byte_length = entry.point_count *
                                (sizeof(uint64_t) + sizeof(int64_t) +
                                 sizeof(double) + sizeof(CommitVersion));
            entry.min_timestamp = std::min(entry.min_timestamp, timestamp);
            entry.max_timestamp = std::max(entry.max_timestamp, timestamp);
            result->min_timestamp =
                std::min(result->min_timestamp, timestamp);
            result->max_timestamp =
                std::max(result->max_timestamp, timestamp);
        }
        uint64_t checksum = 0;
        in.read(reinterpret_cast<char*>(&checksum), sizeof(checksum));
        if (!in || checksum != hash) {
            return Status::Error("SSTable metadata checksum mismatch");
        }
        *metadata = std::move(result);
        return Status::Ok();
    }

    Status LoadManifest() {
        std::filesystem::path active_manifest = manifest_path;
        const auto current_path = root / "CURRENT";
        if (std::filesystem::exists(current_path)) {
            std::string name;
            std::ifstream current(current_path);
            std::getline(current, name);
            if (name == "MANIFEST") active_manifest = manifest_path;
        }
        if (!std::filesystem::exists(active_manifest)) {
            // CURRENT 只在 MANIFEST 改名就位之后才写入，所以 CURRENT 存在而
            // MANIFEST 缺失只能是外部删除或损坏。按空库打开会静默丢掉全部 SST，
            // 启动清理还会把它们当作孤儿删除，因此拒绝打开。
            if (std::filesystem::exists(current_path)) {
                return Status::Error("Manifest missing although CURRENT exists");
            }
            return Status::Ok();
        }
        std::ifstream in(active_manifest);
        if (!in) return Status::Error("cannot read Manifest");
        size_t shard_id = 0;
        std::string file;
        std::string header;
        std::getline(in, header);
        std::istringstream header_in(header);
        header_in >> cutoff >> next_version;
        if (!(header_in >> next_file_number)) next_file_number = 1;
        std::string manifest_payload = header + "\n";
        std::string line;
        uint64_t recorded_checksum = 0;
        bool checksum_seen = false;
        struct Pending { std::filesystem::path path; size_t shard; size_t level;
            std::shared_ptr<SstableMetadata> metadata; Status status; };
        std::vector<Pending> pending;
        while (std::getline(in, line)) {
            if (line.rfind("CHECKSUM ", 0) == 0) {
                if (checksum_seen) return Status::Error("duplicate Manifest checksum");
                std::istringstream checksum_line(line);
                std::string label;
                checksum_line >> label >> recorded_checksum;
                checksum_seen = true;
                continue;
            }
            if (checksum_seen) return Status::Error("data after Manifest checksum");
            manifest_payload += line + "\n";
            if (line.rfind("WAL_FORMAT ", 0) == 0) {
                std::istringstream format_line(line);
                std::string label;
                uint32_t format = 1;
                format_line >> label >> format;
                wal_format = format;
                continue;
            }
            if (line.rfind("WAL_DIR ", 0) == 0) {
                // A different WAL directory would orphan unflushed segments,
                // silently losing data, so refuse to open.
                const std::string recorded = line.substr(8);
                if (NormalizePath(recorded) != NormalizePath(wal_dir)) {
                    return Status::Error(
                        "WAL directory changed since last open");
                }
                continue;
            }
            if (line.rfind("COVERED ", 0) == 0) {
                size_t shard_id_line = 0;
                CommitVersion covered = 0;
                std::istringstream covered_line(line);
                std::string label;
                covered_line >> label >> shard_id_line >> covered;
                if (shard_id_line < covered_commit_versions.size()) {
                    covered_commit_versions[shard_id_line] = covered;
                }
                continue;
            }
            std::istringstream row(line);
            if (!(row >> shard_id >> file)) return Status::Error("invalid Manifest row");
            size_t level = 0;
            std::string level_text;
            if (row >> level_text) {
                std::istringstream level_in(level_text);
                if (!(level_in >> level) ||
                    level_in.peek() != std::char_traits<char>::eof()) {
                    return Status::Error("invalid SSTable level in Manifest");
                }
                std::string extra;
                if (row >> extra) return Status::Error("invalid Manifest row");
            }
            const std::string filename = std::filesystem::path(file).filename().string();
            const std::string prefix = "shard-";
            size_t parsed_shard = shard_id;
            if (filename.rfind(prefix, 0) == 0) {
                try {
                    parsed_shard = std::stoull(filename.substr(prefix.size(), 2));
                } catch (...) {
                    return Status::Error("invalid SSTable shard name");
                }
            }
            if (parsed_shard >= shards.size()) return Status::Error("invalid shard in Manifest");
            pending.push_back({root / file, parsed_shard, level, nullptr, Status::Ok()});
        }
        CommitVersion min_covered = 0;
        if (!covered_commit_versions.empty()) {
            min_covered = covered_commit_versions[0];
            for (const CommitVersion covered : covered_commit_versions) {
                min_covered = std::min(min_covered, covered);
            }
        }
        last_flushed_version = min_covered;
        if (!checksum_seen ||
            recorded_checksum == 0 ||
            recorded_checksum != Checksum(manifest_payload)) {
            return Status::Error("Manifest checksum mismatch");
        }
        // Validate independent immutable SSTs concurrently; merge in Manifest order.
        // Do not publish metadata or clean orphans until every worker has joined.
        std::atomic<size_t> next{0};
        auto work = [&]() {
            while (true) {
                const size_t index = next.fetch_add(1);
                if (index >= pending.size()) return;
                auto& job = pending[index];
                try { job.status = ReadSstableMetadata(job.path, job.shard, &job.metadata); }
                catch (const std::exception& error) { job.status = Status::Error(error.what()); }
            }
        };
        std::vector<std::jthread> workers;
        for (size_t i = 0; i < std::min<size_t>(4, pending.size()); ++i)
            workers.emplace_back(work);
        for (auto& worker : workers) worker.join();
        for (auto& job : pending) {
            if (!job.status.ok) return job.status;
            job.metadata->level = job.level;
            for (const auto& [series_id, entry] : job.metadata->series) {
                auto [it, inserted] = last_timestamps.try_emplace(series_id, entry.max_timestamp);
                if (!inserted) it->second = std::max(it->second, entry.max_timestamp);
            }
            sstable_metadata.push_back(std::move(job.metadata));
            current_files.push_back(job.path);
        }
        return Status::Ok();
    }

    // Parses one WAL transaction payload and applies it. Returns false when the
    // payload is malformed (a torn tail), in which case nothing is applied.
    bool ApplyWalTxn(const std::string& payload, CommitVersion* version) {
        size_t payload_offset = 0;
        uint32_t encoded_magic = 0;
        if (Read(payload, payload_offset, &encoded_magic) &&
            encoded_magic == kEncodedWalPayloadMagic) {
            if (!Read(payload, payload_offset, version)) return false;
            uint32_t count = 0;
            if (!Read(payload, payload_offset, &count)) return false;
            if (count > payload.size()) return false;
            std::vector<DataPoint> points(count);
            for (auto& point : points) {
                uint64_t series_id = 0;
                uint64_t zigzag_timestamp = 0;
                if (!ReadUvarint(payload, payload_offset, &series_id) ||
                    !ReadUvarint(payload, payload_offset, &zigzag_timestamp) ||
                    !Read(payload, payload_offset, &point.value)) {
                    return false;
                }
                point.series_id = series_id;
                point.timestamp_ms = ZigzagDecode(zigzag_timestamp);
            }
            ApplyPoints(points, *version);
            return true;
        }
        payload_offset = 0;
        if (!Read(payload, payload_offset, version)) return false;
        uint32_t count = 0;
        if (!Read(payload, payload_offset, &count)) return false;
        if (count > payload.size()) return false;
        std::vector<DataPoint> points(count);
        for (auto& point : points) {
            if (!Read(payload, payload_offset, &point.series_id) ||
                !Read(payload, payload_offset, &point.timestamp_ms) ||
                !Read(payload, payload_offset, &point.value)) {
                return false;
            }
        }
        ApplyPoints(points, *version);
        return true;
    }

    std::vector<uint64_t> ListWalSegments() const {
        return ListSegmentNumbers(wal_dir);
    }

    // Replays complete records only. A torn tail (crash between the write and
    // the fsync, or a partially written record) is only legal in the newest
    // segment: it is truncated there, while older segments must be intact.
    bool ReplaySegment(const std::string& data, size_t* valid_bytes) {
        *valid_bytes = 0;
        size_t offset = 0;
        while (offset < data.size()) {
            const size_t record_start = offset;
            uint32_t magic = 0;
            uint8_t type = 0;
            uint64_t length = 0;
            uint64_t checksum = 0;
            if (!Read(data, offset, &magic) || !Read(data, offset, &type) ||
                !Read(data, offset, &length)) {
                break;
            }
            if (magic != kWalMagic) break;
            if (length > data.size() - offset ||
                offset + sizeof(checksum) + length > data.size()) {
                break;
            }
            if (!Read(data, offset, &checksum)) break;
            std::string payload = data.substr(offset, length);
            offset += length;
            if (checksum != Checksum(payload)) break;

            const size_t record_end = offset;
            size_t payload_offset = 0;
            CommitVersion version = 0;
            bool applied = false;
            if (type == kTxnRecord) {
                applied = ApplyWalTxn(payload, &version);
            } else if (type == kExpireRecord) {
                applied = Read(payload, payload_offset, &version) &&
                          Read(payload, payload_offset, &cutoff);
            }
            if (!applied) break;

            wal_bytes_replayed += record_end - record_start;
            next_version = std::max(next_version, version + 1);
            *valid_bytes = record_end;
        }
        return *valid_bytes == data.size();
    }

    Status ReplayWal() {
        const auto segments = ListWalSegments();
        for (size_t i = 0; i < segments.size(); ++i) {
            const auto path = WalSegmentPath(wal_dir, segments[i]);
            std::string data;
            if (!ReadFile(path, &data)) return Status::Error("cannot read WAL");
            size_t valid = 0;
            const bool complete = ReplaySegment(data, &valid);
            if (!complete && i + 1 != segments.size()) {
                return Status::Error("corrupt WAL segment");
            }
            wal_valid_bytes = valid;
            wal_segment = segments[i];
        }
        return Status::Ok();
    }

    // Called by a flush while it holds the global lock and after it published a
    // manifest covering every record written so far: the older segments can be
    // dropped, and later commits continue in a fresh one. With `prune` false
    // the segment is only sealed: records written while the SSTables are built
    // land in the new segment, and the sealed one is dropped by a later publish
    // once a manifest covers them.
    bool RotateWalLocked(bool prune = true) {
        const uint64_t next = wal_segment + 1;
        const auto path = WalSegmentPath(wal_dir, next);
        const int fd =
            ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_APPEND, 0644);
        if (fd < 0) return false;
        if (!SyncData(fd) || !SyncDirectory(wal_dir)) {
            ::close(fd);
            return false;
        }
        if (wal_fd >= 0) ::close(wal_fd);
        wal_fd = fd;
        wal_segment = next;
        // Deleting the retired segments does not depend on the directory sync
        // succeeding: the manifest already covers them either way.
        const bool synced = SyncDirectory(wal_dir);
        if (prune) {
            for (const uint64_t number : ListWalSegments()) {
                if (number >= wal_segment) continue;
                std::error_code ec;
                std::filesystem::remove(WalSegmentPath(wal_dir, number), ec);
            }
        }
        return synced;
    }

    void PruneWalBeforeLocked(uint64_t limit) {
        for (const uint64_t number : ListWalSegments()) {
            if (number >= limit) continue;
            std::error_code ec;
            std::filesystem::remove(WalSegmentPath(wal_dir, number), ec);
        }
    }

    void PruneSegmentsBeforeLocked(const std::filesystem::path& dir, uint64_t limit) {
        for (const uint64_t number : ListSegmentNumbers(dir)) {
            if (number >= limit) continue;
            std::error_code ec;
            std::filesystem::remove(WalSegmentPath(dir, number), ec);
        }
    }

    // ---- sharded WAL -------------------------------------------------------

    std::filesystem::path ShardWalDir(size_t shard_id) const {
        return shard_wal_dir / ("shard-" + std::to_string(shard_id));
    }

    bool ContainsCommitted(CommitVersion version) const {
        for (const auto& range : committed_ranges) {
            if (version >= range.first && version <= range.second) return true;
        }
        return false;
    }

    // Appends every request's points to the WAL of the shard they belong to,
    // fsyncs each touched shard once, then records one commit range covering
    // all versions of the group.
    bool AppendGroupSharded(
        const std::vector<std::shared_ptr<PendingWrite>>& group,
        CommitVersion first_version) {
        std::vector<std::vector<const PendingWrite*>> per_shard(shards.size());
        for (const auto& request : group) {
            std::set<size_t> touched;
            for (const auto& point : request->points) {
                touched.insert(ShardFor(point.series_id));
            }
            for (const size_t shard_id : touched) {
                per_shard[shard_id].push_back(request.get());
            }
        }
        bool ok = true;
        std::vector<char> shard_ok(per_shard.size(), 0);
        std::vector<std::thread> writers;
        for (size_t shard_id = 0; shard_id < per_shard.size(); ++shard_id) {
            if (per_shard[shard_id].empty()) continue;
            shard_ok[shard_id] = 1;
            writers.emplace_back([this, shard_id, &per_shard, &shard_ok] {
                for (const PendingWrite* request : per_shard[shard_id]) {
                    std::vector<DataPoint> points;
                    for (const auto& point : request->points) {
                        if (ShardFor(point.series_id) == shard_id) {
                            points.push_back(point);
                        }
                    }
                    if (!AppendWalRecordNoSync(
                            shard_wal_fd[shard_id], kTxnRecord,
                            WalPayloadTxn(request->version, points))) {
                        shard_ok[shard_id] = 0;
                        return;
                    }
                }
                if (!SyncData(shard_wal_fd[shard_id])) shard_ok[shard_id] = 0;
            });
        }
        for (auto& writer : writers) writer.join();
        for (size_t shard_id = 0; shard_id < per_shard.size(); ++shard_id) {
            if (per_shard[shard_id].empty()) continue;
            if (shard_ok[shard_id] == 0) {
                ok = false;
            } else {
                ++wal_syncs;
            }
        }
        if (!ok) return false;
        std::string payload;
        Append(payload, first_version);
        Append(payload, next_version - 1);
        if (!AppendWalRecordNoSync(commit_wal_fd, kCommitRangeRecord, payload)) {
            return false;
        }
        FaultPoint("wal_before_sync");
        if (!SyncData(commit_wal_fd)) return false;
        FaultPoint("wal_after_sync");
        ++wal_syncs;
        return true;
    }

    Status ReplayCommitWal() {
        const auto segments = ListSegmentNumbers(commit_wal_dir);
        if (segments.empty()) return Status::Ok();
        for (size_t i = 0; i < segments.size(); ++i) {
            const auto path = WalSegmentPath(commit_wal_dir, segments[i]);
            std::string data;
            if (!ReadFile(path, &data)) return Status::Error("cannot read commit WAL");
            size_t offset = 0;
            size_t valid = 0;
            while (offset < data.size()) {
                uint32_t magic = 0;
                uint8_t type = 0;
                uint64_t length = 0;
                uint64_t checksum = 0;
                if (!Read(data, offset, &magic) || !Read(data, offset, &type) ||
                    !Read(data, offset, &length)) {
                    break;
                }
                if (magic != kWalMagic) break;
                if (length > data.size() - offset ||
                    offset + sizeof(checksum) + length > data.size()) {
                    break;
                }
                if (!Read(data, offset, &checksum)) break;
                std::string payload = data.substr(offset, length);
                offset += length;
                if (checksum != Checksum(payload)) break;
                size_t payload_offset = 0;
                if (type == kCommitRangeRecord) {
                    CommitVersion first = 0;
                    CommitVersion last = 0;
                    if (!Read(payload, payload_offset, &first) ||
                        !Read(payload, payload_offset, &last)) {
                        break;
                    }
                    committed_ranges.emplace_back(first, last);
                } else if (type == kExpireRecord) {
                    CommitVersion version = 0;
                    if (!Read(payload, payload_offset, &version) ||
                        !Read(payload, payload_offset, &cutoff)) {
                        break;
                    }
                    next_version = std::max(next_version, version + 1);
                } else {
                    break;
                }
                valid = offset;
            }
            const bool last = (i + 1 == segments.size());
            if (last) {
                std::error_code ec;
                const auto size = std::filesystem::file_size(path, ec);
                if (!ec && size > valid) {
                    if (::truncate(path.c_str(), static_cast<off_t>(valid)) != 0) {
                        return Status::Error("cannot truncate WAL tail");
                    }
                }
                commit_wal_segment = segments[i];
            } else if (valid != data.size()) {
                return Status::Error("corrupt commit WAL segment");
            }
        }
        return Status::Ok();
    }

    Status ReplayShardWal(size_t shard_id) {
        const auto dir = ShardWalDir(shard_id);
        const auto segments = ListSegmentNumbers(dir);
        if (segments.empty()) {
            shard_wal_segment[shard_id] = 1;
            return Status::Ok();
        }
        for (size_t i = 0; i < segments.size(); ++i) {
            const auto path = WalSegmentPath(dir, segments[i]);
            std::string data;
            if (!ReadFile(path, &data)) return Status::Error("cannot read shard WAL");
            size_t offset = 0;
            size_t valid = 0;
            while (offset < data.size()) {
                uint32_t magic = 0;
                uint8_t type = 0;
                uint64_t length = 0;
                uint64_t checksum = 0;
                if (!Read(data, offset, &magic) || !Read(data, offset, &type) ||
                    !Read(data, offset, &length)) {
                    break;
                }
                if (magic != kWalMagic) break;
                if (length > data.size() - offset ||
                    offset + sizeof(checksum) + length > data.size()) {
                    break;
                }
                if (!Read(data, offset, &checksum)) break;
                std::string payload = data.substr(offset, length);
                offset += length;
                if (checksum != Checksum(payload)) break;
                size_t payload_offset = 0;
                uint32_t payload_magic = 0;
                CommitVersion version = 0;
                if (type != kTxnRecord) break;
                if (!Read(payload, payload_offset, &payload_magic) ||
                    payload_magic != kEncodedWalPayloadMagic ||
                    !Read(payload, payload_offset, &version)) {
                    break;
                }
                next_version = std::max(next_version, version + 1);
                // Only committed versions are replayed; uncommitted fragments
                // stay in the log but are skipped.
                if (ContainsCommitted(version)) {
                    if (!ApplyWalTxn(payload, &version)) break;
                }
                valid = offset;
            }
            const bool last = (i + 1 == segments.size());
            if (last) {
                std::error_code ec;
                const auto size = std::filesystem::file_size(path, ec);
                if (!ec && size > valid) {
                    if (::truncate(path.c_str(), static_cast<off_t>(valid)) != 0) {
                        return Status::Error("cannot truncate WAL tail");
                    }
                }
            } else if (valid != data.size()) {
                return Status::Error("corrupt shard WAL segment");
            }
            shard_wal_segment[shard_id] = segments[i];
        }
        return Status::Ok();
    }

    Status ReplayShardedWal() {
        auto status = ReplayCommitWal();
        if (!status.ok) return status;
        for (size_t i = 0; i < shards.size(); ++i) {
            status = ReplayShardWal(i);
            if (!status.ok) return status;
        }
        return Status::Ok();
    }

    bool OpenShardedWalFds() {
        for (size_t i = 0; i < shards.size(); ++i) {
            const auto dir = ShardWalDir(i);
            std::error_code ec;
            std::filesystem::create_directories(dir, ec);
            if (ec) return false;
            const auto path = WalSegmentPath(dir, shard_wal_segment[i]);
            shard_wal_fd[i] = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
            if (shard_wal_fd[i] < 0) return false;
        }
        std::error_code ec;
        std::filesystem::create_directories(commit_wal_dir, ec);
        if (ec) return false;
        const auto path = WalSegmentPath(commit_wal_dir, commit_wal_segment);
        commit_wal_fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
        if (commit_wal_fd < 0) return false;
        for (size_t i = 0; i < shards.size(); ++i) {
            if (!SyncData(shard_wal_fd[i]) || !SyncDirectory(ShardWalDir(i))) return false;
        }
        return SyncData(commit_wal_fd) && SyncDirectory(commit_wal_dir) &&
               SyncDirectoryChain(wal_dir) && SyncDirectoryChain(root);
    }

    // Called by a flush while holding the lock and after the manifest covered
    // every record written so far. With `prune` false the segments are only
    // sealed; a later publish reclaims those that are already covered.
    bool RotateShardedWalLocked(bool prune = true) {
        auto rotate = [prune](const std::filesystem::path& dir, uint64_t* segment,
                              int* fd) {
            const uint64_t next = *segment + 1;
            const auto path = WalSegmentPath(dir, next);
            const int new_fd =
                ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_APPEND, 0644);
            if (new_fd < 0) return false;
            if (!SyncData(new_fd) || !SyncDirectory(dir)) {
                ::close(new_fd);
                return false;
            }
            if (*fd >= 0) ::close(*fd);
            *fd = new_fd;
            *segment = next;
            if (prune) {
                for (const uint64_t number : ListSegmentNumbers(dir)) {
                    if (number >= *segment) continue;
                    std::error_code ec;
                    std::filesystem::remove(WalSegmentPath(dir, number), ec);
                }
            }
            return true;
        };
        for (size_t i = 0; i < shards.size(); ++i) {
            if (!rotate(ShardWalDir(i), &shard_wal_segment[i], &shard_wal_fd[i])) {
                return false;
            }
        }
        return rotate(commit_wal_dir, &commit_wal_segment, &commit_wal_fd);
    }
};

Engine::Engine(std::shared_ptr<Impl> impl) : impl_(std::move(impl)) {
    impl_->owner = this;
    impl_->worker_cpus = WorkerCpus(impl_->options.cpu_budget);
    impl_->write_worker = std::thread([this] {
        PinCurrentThread(impl_->worker_cpus, 0);
        while (true) {
            std::unique_lock lock(impl_->mutex);
            // 谓词与所有通知点都在全局 mutex 下修改，不会丢失唤醒，无需超时。
            impl_->coordinator_cv.wait(lock, [&] {
                return !impl_->write_queue.empty() || impl_->stopping_write;
            });
            if (impl_->stopping_write && impl_->write_queue.empty()) return;
            if (impl_->write_queue.empty()) continue;
            if (!impl_->storage_error.ok) {
                for (const auto& request : impl_->write_queue) {
                    request->status = impl_->storage_error;
                    request->done = true;
                }
                impl_->write_queue.clear();
                impl_->write_cv.notify_all();
                continue;
            }

            // Collect a group before committing. When several writers are
            // already waiting, block until they have all queued their batch so
            // that one WAL fsync covers all of them; with a single writer there
            // is nothing to wait for, so the fast path pays no extra latency.
            // The lock is released while waiting, so the writers can enqueue.
            const size_t target = std::min<size_t>(impl_->active_writers, 8);
            if (target > 1) {
                impl_->coordinator_cv.wait_for(lock, std::chrono::milliseconds(2), [&] {
                    return impl_->write_queue.size() >= target ||
                           impl_->stopping_write;
                });
            }

            // Backpressure: a burst of flushes can outrun compaction, and every
            // live SSTable keeps a full per-series index. Pause the group until
            // compaction drains the backlog so peak RSS stays bounded.
            if (impl_->options.max_live_sstables > 0 &&
                impl_->options.enable_background_compaction) {
                while (impl_->sstable_metadata.size() >
                           impl_->options.max_live_sstables &&
                       !impl_->stopping_write &&
                       !impl_->stopping_compaction && impl_->storage_error.ok) {
                    // The normal size-tier threshold may never be reached.
                    // Force a two-file round under pressure. A file set with
                    // one file per shard/level cannot shrink; treat the limit as
                    // soft in that irreducible state instead of deadlocking.
                    if (!impl_->compacting && !impl_->ShouldCompactLocked(2)) break;
                    impl_->compaction_requested = true;
                    impl_->compaction_cv.notify_one();
                    impl_->compaction_done_cv.wait_for(
                        lock, std::chrono::milliseconds(5));
                }
            }

            if (!impl_->storage_error.ok) continue;
            std::vector<std::shared_ptr<PendingWrite>> group;
            size_t queued_bytes = 0;
            while (!impl_->write_queue.empty() &&
                   group.size() < 64 &&
                   queued_bytes < 256 * 1024) {
                auto request = impl_->write_queue.front();
                impl_->write_queue.pop_front();
                queued_bytes += request->points.size() * sizeof(DataPoint);
                group.push_back(std::move(request));
            }

            bool ok = true;
            for (const auto& request : group) {
                request->version = impl_->next_version++;
            }
            const CommitVersion first_version = group.front()->version;
            if (impl_->sharded_wal) {
                ok = impl_->AppendGroupSharded(group, first_version);
            } else {
                off_t wal_record_start = ::lseek(impl_->wal_fd, 0, SEEK_END);
                for (const auto& request : group) {
                    request->wal_start = ::lseek(impl_->wal_fd, 0, SEEK_END);
                    if (!AppendWalRecordNoSync(
                            impl_->wal_fd, kTxnRecord,
                            WalPayloadTxn(request->version, request->points))) {
                        ok = false;
                        break;
                    }
                    request->wal_end = ::lseek(impl_->wal_fd, 0, SEEK_END);
                }
                if (ok) {
                    const auto sync_started =
                        std::chrono::steady_clock::now();
                    FaultPoint("wal_before_sync");
                    ok = SyncData(impl_->wal_fd);
                    if (ok) FaultPoint("wal_after_sync");
                    impl_->wal_sync_ns += static_cast<uint64_t>(
                        std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - sync_started)
                            .count());
                }
                if (ok) ++impl_->wal_syncs;
                if (ok) {
                    for (const auto& request : group) {
                        impl_->wal_bytes_written += static_cast<uint64_t>(
                            request->wal_end - request->wal_start);
                    }
                }
                if (!ok && wal_record_start >= 0) {
                    TruncateWalBestEffort(impl_->wal_fd, wal_record_start);
                }
            }
            if (ok) {
                // Hand the batch to the shard workers and wait for every shard
                // to apply it; only then does the commit become visible.
                impl_->DispatchGroup(group);
                impl_->visible_version = impl_->next_version - 1;
                for (const auto& request : group) {
                    impl_->points_since_flush += request->points.size();
                    request->status = Status::Ok();
                    request->done = true;
                }
            } else {
                // Failed fsync is indeterminate, especially for shard fragments:
                // reusing these versions can resurrect an old failed batch.
                impl_->RecordStorageError(Status::Error("WAL sync failed; reopen required"));
                for (const auto& request : group) {
                    request->status = Status::Error("WAL sync failed");
                    request->done = true;
                }
            }
            impl_->write_cv.notify_all();
        }
    });
    impl_->flush_worker = std::thread([this] {
        PinCurrentThread(impl_->worker_cpus, 1);
        while (true) {
            std::unique_lock lock(impl_->mutex);
            impl_->flush_cv.wait(lock, [&] {
                return impl_->flush_requested || impl_->stopping_flush;
            });
            if (impl_->stopping_flush) return;
            impl_->flush_requested = false;
            const auto flush_status = FlushLocked(lock, true);
            const bool flushed = flush_status.ok;
            if (!flushed) impl_->RecordStorageError(flush_status);
            impl_->write_cv.notify_all();
            if (flushed && impl_->options.enable_background_gc) {
                const auto gc_status = impl_->GarbageCollectLocked();
                if (!gc_status.ok) impl_->RecordStorageError(gc_status);
            }
            if (flushed && impl_->options.enable_background_compaction &&
                impl_->ShouldCompactLocked(
                    impl_->options.compaction_sstable_threshold)) {
                impl_->compaction_requested = true;
                impl_->compaction_cv.notify_one();
            }
        }
    });
    if (impl_->options.enable_background_compaction) {
        impl_->compaction_worker = std::thread([this] {
            PinCurrentThread(impl_->worker_cpus, 2);
            while (true) {
                std::unique_lock lock(impl_->mutex);
                impl_->compaction_cv.wait(lock, [&] {
                    return impl_->compaction_requested ||
                           impl_->stopping_compaction;
                });
                if (impl_->stopping_compaction) return;
                impl_->compaction_requested = false;
                // Bounded per wakeup: foreground flushing must not be starved by
                // a merge loop that is refilled as fast as it drains.
                for (size_t round = 0; round < 32; ++round) {
                    const bool pressure = impl_->options.max_live_sstables > 0 &&
                        impl_->sstable_metadata.size() > impl_->options.max_live_sstables;
                    const size_t threshold = pressure ? 2 :
                        impl_->options.compaction_sstable_threshold;
                    if (impl_->stopping_compaction || !impl_->ShouldCompactLocked(threshold)) break;
                    const auto compact_status = CompactRoundLocked(lock, threshold);
                    if (!compact_status.ok) {
                        impl_->RecordStorageError(compact_status);
                        break;
                    }
                }
                if (impl_->options.enable_background_gc) {
                    (void)impl_->GarbageCollectLocked();
                }
                // Wake writers paused by max_live_sstables backpressure.
                impl_->compaction_done_cv.notify_all();
            }
        });
    }
    for (size_t i = 0; i < impl_->shards.size(); ++i) {
        impl_->shard_worker.emplace_back([this, i] {
            // Shard workers are bursty (they sleep between commits); pinning
            // them to the same cores as the coordinator and readers only adds
            // contention, so they stay unpinned inside the 4-core budget.
            while (true) {
                std::shared_ptr<ShardFragment> fragment;
                {
                    std::unique_lock lock(*impl_->shard_mutex[i]);
                    impl_->shard_cv[i]->wait(lock, [&] {
                        return impl_->shard_stopping[i] ||
                               !impl_->shard_queue[i].empty();
                    });
                    if (impl_->shard_queue[i].empty()) {
                        if (impl_->shard_stopping[i]) return;
                        continue;
                    }
                    fragment = impl_->shard_queue[i].front();
                    impl_->shard_queue[i].pop_front();
                }
                impl_->ApplyFragment(i, *fragment);
                {
                    std::lock_guard guard(impl_->ack_mutex);
                    if (impl_->inflight_fragments > 0) --impl_->inflight_fragments;
                }
                impl_->ack_cv.notify_all();
            }
        });
    }
}

std::unique_ptr<Engine> Engine::Open(const std::filesystem::path& path,
                                     const Options& options, Status* status) {
    auto fail = [&](Status value) -> std::unique_ptr<Engine> {
        if (status) *status = std::move(value);
        return nullptr;
    };
    if (options.shard_count == 0 || options.shard_count > 99) {
        return fail(Status::Error("shard_count must be between 1 and 99"));
    }
    if (options.max_pending_batches == 0 || options.memtable_max_points == 0 ||
        options.hot_series_point_limit == 0 ||
        options.max_memtable_bytes < sizeof(DataPoint) + sizeof(CommitVersion)) {
        return fail(Status::Error("write capacity limits must be positive"));
    }
    if (options.cpu_budget == 0 || options.cpu_budget > 4) {
        return fail(Status::Error("cpu_budget must be between 1 and 4"));
    }
    std::error_code ec;
    std::filesystem::create_directories(path / "sst", ec);
    std::filesystem::create_directories(path / "tmp", ec);
    if (ec) return fail(Status::Error("cannot create database directory"));
    std::error_code cleanup_ec;
    const auto sst_dir = path / "sst";
    if (std::filesystem::exists(sst_dir, cleanup_ec)) {
        for (const auto& entry :
             std::filesystem::directory_iterator(sst_dir, cleanup_ec)) {
            if (entry.is_regular_file() &&
                entry.path().extension() == ".tmp") {
                std::filesystem::remove(entry.path(), cleanup_ec);
            }
        }
    }
    auto impl = std::make_shared<Impl>(path, options);
    // WAL segments may live on a separate disk: Options::wal_dir overrides the
    // default <db>/wal location.
    impl->wal_dir = options.wal_dir.empty() ? (path / "wal") : options.wal_dir;
    impl->manifest_path = path / "MANIFEST";
    std::filesystem::create_directories(impl->wal_dir, ec);
    if (ec) return fail(Status::Error("cannot create WAL directory"));
    impl->sharded_wal = options.sharded_wal;
    impl->shard_wal_dir = impl->wal_dir;
    impl->commit_wal_dir = impl->wal_dir / "commit";
    impl->shards.resize(options.shard_count);
    for (auto& shard : impl->shards) shard = std::make_shared<ShardData>();
    impl->shard_mutex.resize(options.shard_count);
    impl->shard_cv.resize(options.shard_count);
    impl->shard_queue.resize(options.shard_count);
    impl->shard_stopping.assign(options.shard_count, 0);
    for (size_t i = 0; i < options.shard_count; ++i) {
        impl->shard_mutex[i] = std::make_unique<std::mutex>();
        impl->shard_cv[i] = std::make_unique<std::condition_variable>();
    }
    impl->covered_commit_versions.assign(options.shard_count, 0);
    auto load_status = impl->LoadManifest();
    if (!load_status.ok) return fail(load_status);
    if (std::filesystem::exists(impl->manifest_path) &&
        impl->wal_format != (options.sharded_wal ? 2u : 1u)) {
        return fail(Status::Error("WAL format mismatch"));
    }
    if (std::filesystem::exists(impl->manifest_path)) {
        load_status = impl->RemoveOrphanSstables();
        if (!load_status.ok) return fail(load_status);
    }
    if (options.sharded_wal) {
        impl->shard_wal_fd.assign(options.shard_count, -1);
        impl->shard_wal_segment.assign(options.shard_count, 1);
        load_status = impl->ReplayShardedWal();
        if (!load_status.ok) return fail(load_status);
        if (!impl->OpenShardedWalFds()) {
            return fail(Status::Error("cannot open shard WAL"));
        }
        impl->PruneWriteTrackingLocked();
        impl->visible_version = impl->next_version - 1;
        if (status) *status = Status::Ok();
        return std::unique_ptr<Engine>(new Engine(std::move(impl)));
    }
    load_status = impl->ReplayWal();
    if (!load_status.ok) return fail(load_status);
    impl->PruneWriteTrackingLocked();
    impl->visible_version = impl->next_version - 1;
    // Drop a torn tail in the newest segment before appending again: otherwise
    // the next crash would leave a valid record behind a malformed one and the
    // log could never be replayed again.
    const auto active_path = WalSegmentPath(impl->wal_dir, impl->wal_segment);
    if (std::filesystem::exists(active_path)) {
        std::error_code size_ec;
        const auto wal_size = std::filesystem::file_size(active_path, size_ec);
        if (!size_ec && wal_size > impl->wal_valid_bytes &&
            ::truncate(active_path.c_str(),
                       static_cast<off_t>(impl->wal_valid_bytes)) != 0) {
            return fail(Status::Error("cannot truncate WAL tail"));
        }
    }
    impl->wal_fd = ::open(active_path.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (impl->wal_fd < 0) return fail(Status::Error("cannot open WAL"));
    if (!SyncData(impl->wal_fd) || !SyncDirectoryChain(impl->wal_dir) ||
        !SyncDirectoryChain(path)) {
        return fail(Status::Error("cannot persist WAL directory"));
    }
    if (status) *status = Status::Ok();
    return std::unique_ptr<Engine>(new Engine(std::move(impl)));
}

Engine::~Engine() {
    if (impl_ && !impl_->closed) Close();
}

Status Engine::Put(const DataPoint& point, CommitVersion* version) {
    return WriteBatch({point}, version);
}

Status Engine::WriteBatch(const std::vector<DataPoint>& points,
                          CommitVersion* version) {
    std::unique_lock lock(impl_->mutex);
    if (impl_->closed || impl_->closing) return Status::Error("engine is closed");
    if (!impl_->storage_error.ok) return impl_->storage_error;
    constexpr size_t kPointBytes = sizeof(DataPoint) + sizeof(CommitVersion);
    if (points.size() > impl_->options.max_memtable_bytes / kPointBytes) {
        return Status::Error("batch exceeds memtable capacity");
    }
    const size_t batch_bytes = points.size() * kPointBytes;
    std::unordered_map<uint64_t, BatchSeriesStats> series_stats;
    series_stats.reserve(std::min<uint64_t>(points.size(), impl_->options.hot_series_point_limit));
    for (const auto& point : points) {
        auto [it, inserted] = series_stats.try_emplace(point.series_id);
        auto& stats = it->second;
        if (inserted) {
            stats.first_timestamp = point.timestamp_ms;
        } else if (point.timestamp_ms <= stats.last_timestamp) {
            return Status::Error("batch timestamps are not strictly increasing");
        }
        if (++stats.points > impl_->options.hot_series_point_limit) {
            return Status::Error("batch exceeds hot series capacity");
        }
        stats.last_timestamp = point.timestamp_ms;
    }
    while (true) {
        if (impl_->closed || impl_->closing) return Status::Error("engine is closed");
        if (!impl_->storage_error.ok) return impl_->storage_error;
        // Waits release the mutex: another writer or ExpireBefore can invalidate
        // this batch. Validate again before reserving capacity, not just once.
        auto status = impl_->ValidateBatch(points, series_stats);
        if (!status.ok) return status;
        if (impl_->write_queue.size() >= impl_->options.max_pending_batches) {
            FaultPoint("write_queue_wait");
            impl_->write_cv.wait(lock);
            continue;
        }
        size_t reserved_bytes = 0;
        // Only the candidate's series can violate its hot-series reservation.
        // Copying the entire live-series map here costs O(series_count) per
        // batch (10000 allocations in the normal uniform workload).
        for (auto& [series, stats] : series_stats) {
            const auto current = impl_->hot_series_points.find(series);
            stats.projected_points = current == impl_->hot_series_points.end()
                                         ? 0
                                         : current->second;
        }
        for (const auto& pending : impl_->write_queue) {
            reserved_bytes += pending->points.size() * kPointBytes;
            for (const auto& [series, pending_stats] : pending->series_stats) {
                const auto found = series_stats.find(series);
                if (found != series_stats.end()) {
                    found->second.projected_points += pending_stats.points;
                }
            }
        }
        bool pressure = impl_->memtable_bytes >
                            impl_->options.max_memtable_bytes - batch_bytes ||
                        reserved_bytes > impl_->options.max_memtable_bytes -
                            batch_bytes - impl_->memtable_bytes;
        for (const auto& [series, stats] : series_stats) {
            (void)series;
            if (stats.projected_points >
                impl_->options.hot_series_point_limit - stats.points) {
                pressure = true;
            }
        }
        if (!pressure) break;
        impl_->flush_requested = true;
        impl_->flush_cv.notify_one();
        FaultPoint("write_pressure_wait");
        impl_->write_cv.wait(lock);
    }
    if (impl_->points_since_flush + points.size() > impl_->options.memtable_max_points) {
        impl_->flush_requested = true;
        impl_->flush_cv.notify_one();
    }
    auto request = std::make_shared<PendingWrite>();
    request->points = points;
    request->series_stats = std::move(series_stats);
    impl_->write_queue.push_back(request);
    // Lets the coordinator know how many writers a group can contain, so it
    // waits for them instead of committing one request per WAL fsync.
    ++impl_->active_writers;
    impl_->coordinator_cv.notify_one();
    impl_->write_cv.wait(lock, [&] { return request->done; });
    --impl_->active_writers;
    if (request->status.ok && version) *version = request->version;
    return request->status;
}

Status Engine::Scan(const std::vector<uint64_t>& series_ids, int64_t start,
                    int64_t end, std::unique_ptr<Cursor>* cursor) const {
    // Small id lists keep the original code path; duplicates do not matter
    // for the choice because both paths deduplicate.
    return series_ids.size() > 8
        ? ScanImpl<true>(series_ids, start, end, false, cursor)
        : ScanImpl<false>(series_ids, start, end, false, cursor);
}

template <bool kMulti>
Status Engine::ScanImpl(const std::vector<uint64_t>& series_ids, int64_t start,
                        int64_t end, bool series_major, std::unique_ptr<Cursor>* cursor) const try {
    if (!cursor) return Status::Error("cursor output is null");
    if (start > end) return Status::Error("start must not exceed end");
    // 查询打开/首条解码失败也必须归还 view 和 gate；获取顺序保持不变。
    struct ScanLease {
        std::shared_ptr<Impl> impl;
        ReadView view;
        bool active_view{false};
        bool active_scan{false};

        ~ScanLease() {
            if (active_view) {
                std::lock_guard lock(impl->mutex);
                --impl->active_read_views;
                for (const auto& sstable : view.sstables) --sstable->refs;
            }
            view = {};
            if (active_scan) {
                {
                    std::lock_guard gate(impl->scan_mu);
                    --impl->active_scans;
                }
                impl->scan_cv.notify_one();
            }
        }
    };
    auto lease = std::make_shared<ScanLease>();
    lease->impl = impl_;
    // 先在 gate 排队，等待期间不持有 ReadView：否则大量等待中的查询会
    // 固定旧 memtable、索引与待回收 SST，旧快照生命周期不受 16 名额约束。
    // 名额到手后再取同一可见版本快照；失败路径由 lease 归还名额。
    {
        std::unique_lock gate(impl_->scan_mu);
        impl_->scan_cv.wait(gate, [&] {
            return impl_->active_scans < Impl::kMaxConcurrentScans ||
                   impl_->scan_gate_stopping.load();
        });
        if (impl_->scan_gate_stopping.load()) {
            return Status::Error("engine is closed");
        }
        ++impl_->active_scans;
        lease->active_scan = true;
    }
    // The query series set is known before the snapshot is taken. Both scan
    // paths use a sorted, de-duplicated vector so the snapshot can address
    // each requested series by position.
    std::vector<uint64_t> unique_series(series_ids.begin(), series_ids.end());
    std::sort(unique_series.begin(), unique_series.end());
    unique_series.erase(std::unique(unique_series.begin(), unique_series.end()),
                        unique_series.end());
    std::unique_lock lock(impl_->mutex);
    if (impl_->closed || impl_->closing) return Status::Error("engine is closed");
    if (!impl_->storage_error.ok) return impl_->storage_error;
    lease->view = impl_->ViewLocked(unique_series, start, end);
    const auto& view = lease->view;
    ++impl_->active_read_views;
    lease->active_view = true;
    // The view (shard snapshots + referenced SSTables) is immutable, so the
    // cursor decodes and merges without the global lock: a long scan no longer
    // blocks writers, and its memory does not grow with the result size.
    lock.unlock();

    // Streaming scan: one source per (series, SSTable) plus one per series for
    // the memtable snapshot. Sources decode on demand and are merged by
    // (timestamp, series_id), so memory is proportional to the number of
    // sources rather than to the number of points returned.
    struct Source {
        uint64_t series_id{};
        int64_t min_timestamp{std::numeric_limits<int64_t>::max()};
        int64_t max_timestamp{std::numeric_limits<int64_t>::min()};
        std::shared_ptr<const SeriesPoints> memtable;
        size_t mem_index{0};
        size_t mem_end{0};
        std::unique_ptr<QueryReader> file;
        uint64_t remaining{0};
        // Legacy raw (fixed record) SSTables are still readable.
        bool raw{false};
    };
    struct Item {
        int64_t timestamp{};
        uint64_t series_id{};
        double value{};
        CommitVersion version{};
        size_t source{};
    };
    struct ItemGreater {
        bool operator()(const Item& left, const Item& right) const {
            return std::tie(left.timestamp, left.series_id) >
                   std::tie(right.timestamp, right.series_id);
        }
    };
    // Defer removal until the successor is known: replacing a consumed
    // root needs one downward repair instead of separate pop and push.
    struct ScanHeap {
        std::vector<Item> items;
        bool pending = false;
        void Down() {
            size_t i = 0;
            const Item value = items[0];
            const ItemGreater greater;
            while (i * 2 + 1 < items.size()) {
                size_t child = i * 2 + 1;
                if (child + 1 < items.size() && greater(items[child], items[child + 1])) ++child;
                if (!greater(value, items[child])) break;
                items[i] = items[child]; i = child;
            }
            items[i] = value;
        }
        void Finish() {
            if (!pending) return;
            pending = false;
            if (items.size() == 1) { items.pop_back(); return; }
            items[0] = items.back(); items.pop_back(); Down();
        }
        bool empty() { Finish(); return items.empty(); }
        const Item& top() { Finish(); return items.front(); }
        void pop() { Finish(); pending = true; }
        void push(const Item& value) {
            if (pending) { pending = false; items[0] = value; Down(); }
            else { items.push_back(value); std::push_heap(items.begin(), items.end(), ItemGreater{}); }
        }
    };
    struct StreamState {
        // ScanLease owns the pinned buffers/files for the cursor lifetime.
        CommitVersion visible{};
        std::vector<std::shared_ptr<Source>> sources;
        std::priority_queue<Item, std::vector<Item>, ItemGreater> heap;
        ScanHeap merge_heap;
        int64_t start{};
        int64_t end{};
        bool single_series_disjoint{false};
        bool series_major{false};
    };

    auto state = std::make_shared<StreamState>();
    state->visible = view.version;
    state->start = std::max(start, view.cutoff);
    state->end = end;
    if constexpr (kMulti) state->series_major = series_major;
    else (void)series_major;

    // One descriptor per SST per Scan, shared by all selected series. Each
    // QueryReader keeps its own byte range and buffer; pread is positionless.
    std::unordered_map<const SstableMetadata*, std::shared_ptr<QueryFile>> query_files;
    // The same series may live in the active MemTable and in one or more
    // frozen (flushing) MemTables, so emit one source per generation. The
    // k-way merge below orders them by (timestamp, series_id) and picks the
    // highest version, so overlapping generations stay correct.
    const auto add_series_source = [&](uint64_t series_id,
                                       const std::shared_ptr<const SeriesPoints>& memtable) {
        if (!memtable) return;
        const size_t mem_index = memtable->LowerBoundIndex(
            std::max(start, view.cutoff));
        const size_t mem_end = memtable->LowerBoundIndex(end);
        if (mem_index >= mem_end) return;
        auto source = std::make_shared<Source>();
        source->series_id = series_id;
        source->memtable = memtable;
        source->mem_index = mem_index;
        source->mem_end = mem_end;
        source->min_timestamp = (*memtable)[mem_index].point.timestamp_ms;
        source->max_timestamp = (*memtable)[mem_end - 1].point.timestamp_ms;
        state->sources.push_back(std::move(source));
    };
    const auto add_memtable_source = [&](const std::shared_ptr<const ShardData>& shard,
                                         uint64_t series_id) {
        const auto series_it = shard->series.find(series_id);
        if (series_it == shard->series.end()) return;
        add_series_source(series_id, series_it->second);
    };
    // Pay one pass over file metadata rather than one pass for every selected id.
    // Keep tiny lookups allocation-free and retain the lease for every file.
    std::vector<decltype(view.sstables)> by_shard;
    if (kMulti && unique_series.size() > 8 && !view.sstables.empty()) {
        by_shard.resize(impl_->shards.size());
        for (const auto& table : view.sstables)
            by_shard[table->shard_id].push_back(table);
    }
    for (size_t series_index = 0; series_index < unique_series.size(); ++series_index) {
        const uint64_t series_id = unique_series[series_index];
        const size_t shard_id = impl_->ShardFor(series_id);
        if (view.per_series) {
            for (size_t i = view.memtable_offsets[series_index];
                 i < view.memtable_offsets[series_index + 1]; ++i) {
                add_series_source(series_id, view.memtable_buffers[i]);
            }
        } else {
            add_memtable_source(view.shards[shard_id], series_id);
            for (const auto& frozen : view.immutables) {
                add_memtable_source(frozen[shard_id], series_id);
            }
        }
        const int64_t effective_start = std::max(start, view.cutoff);
        const auto& files = (kMulti && !by_shard.empty()) ? by_shard[shard_id] : view.sstables;
        for (const auto& sstable : files) {
            if (effective_start >= end) break;
            if (sstable->shard_id != shard_id) continue;
            const auto entry_it = sstable->series.find(series_id);
            if (entry_it == sstable->series.end()) continue;
            const auto& entry = entry_it->second;
            if (entry.max_timestamp < effective_start ||
                entry.min_timestamp >= end) continue;
            auto source = std::make_shared<Source>();
            source->series_id = series_id;
            source->min_timestamp = std::max(entry.min_timestamp, effective_start);
            source->max_timestamp = std::min(entry.max_timestamp, end - 1);
            uint64_t offset = entry.offset;
            uint64_t limit = entry.offset + entry.byte_length;
            source->remaining = entry.point_count;
            source->raw = sstable->encoding != kEncodedSstableMagic;
            if (!source->raw && (effective_start > entry.min_timestamp ||
                                 end <= entry.max_timestamp)) {
                // A series is contiguous and ordered. Locate the intersecting
                // pages once, then let pread span adjacent pages. Never read
                // past the selected interval or into the following series.
                const bool found = std::visit([&](const auto& pages) {
                    const auto first = std::lower_bound(pages.begin(), pages.end(),
                        effective_start, [&](const auto& page, int64_t t) {
                            return entry.Decode(page).max_timestamp < t;
                        });
                    if (first == pages.end() || entry.Decode(*first).min_timestamp >= end) return false;
                    const auto after = std::lower_bound(first + 1, pages.end(),
                        end, [&](const auto& page, int64_t t) {
                            return entry.Decode(page).min_timestamp < t;
                        });
                    offset = entry.Decode(*first).offset;
                    if (after != pages.end()) limit = entry.Decode(*after).offset;
                    // Both Flush and Open build full pages except for the tail.
                    const auto skipped = static_cast<uint64_t>(first - pages.begin()) * kDiskPageRecords;
                    source->remaining = after == pages.end()
                        ? entry.point_count - skipped
                        : static_cast<uint64_t>(after - first) * kDiskPageRecords;
                    return true;
                }, entry.pages);
                if (!found) continue;
            }
            auto [file, inserted] = query_files.try_emplace(sstable.get());
            if (inserted) file->second = std::make_shared<QueryFile>(sstable->path);
            source->file = std::make_unique<QueryReader>(file->second, offset, limit);
            state->sources.push_back(std::move(source));
        }
    }
    if (unique_series.size() == 1 && start < end) {
        // Disjoint ranges avoid keeping every source active in the k-way merge.
        std::sort(state->sources.begin(), state->sources.end(),
                  [](const auto& left, const auto& right) {
                      return left->min_timestamp < right->min_timestamp;
                  });
        state->single_series_disjoint = true;
        for (size_t i = 1; i < state->sources.size(); ++i) {
            if (state->sources[i - 1]->max_timestamp >=
                state->sources[i]->min_timestamp) {
                state->single_series_disjoint = false;
                break;
            }
        }
    }

    // Select a heap type once per cursor, avoiding per-point dispatch and
    // preserving the original disjoint single-series machine-code path.
    const auto make_cursor = [&](auto& chosen_heap) {
    auto* heap_ptr = &chosen_heap;
    // Decodes the next visible point of one source. The merge paths push it
    // into the heap; the disjoint single-series path consumes it directly,
    // because that heap would never hold more than one element.
    auto fetch = [state](size_t index, Item& item) -> bool {
        auto& source = *state->sources[index];
        const CommitVersion visible = state->visible;
        while (true) {
            item.source = index;
            item.series_id = source.series_id;
            if (source.memtable) {
                while (source.mem_index < source.mem_end &&
                       (*source.memtable)[source.mem_index].version > visible) {
                    ++source.mem_index;
                }
                if (source.mem_index >= source.mem_end) return false;
                const auto& point = (*source.memtable)[source.mem_index++];
                item.timestamp = point.point.timestamp_ms;
                item.value = point.point.value;
                item.version = point.version;
                return true;
            }
            if (source.remaining == 0) return false;
            if (source.raw) {
                constexpr size_t kRecord = sizeof(uint64_t) + sizeof(int64_t) +
                                           sizeof(double) + sizeof(CommitVersion);
                char record[kRecord];
                source.file->ReadBytes(record, kRecord);
                --source.remaining;
                uint64_t sid = 0;
                int64_t timestamp = 0;
                double value = 0.0;
                CommitVersion version = 0;
                std::memcpy(&sid, record, sizeof(uint64_t));
                std::memcpy(&timestamp, record + sizeof(uint64_t),
                            sizeof(int64_t));
                std::memcpy(&value,
                            record + sizeof(uint64_t) + sizeof(int64_t),
                            sizeof(double));
                std::memcpy(&version,
                            record + sizeof(uint64_t) + sizeof(int64_t) +
                                sizeof(double),
                            sizeof(CommitVersion));
                if (timestamp >= state->end) {
                    source.remaining = 0;
                    return false;
                }
                if (timestamp < state->start ||
                    version > visible) {
                    continue;
                }
                item.timestamp = timestamp;
                item.value = value;
                item.version = version;
                return true;
            }
            uint64_t zigzag_timestamp = 0, disk_version = 0;
            double disk_value = 0;
            if (!source.file->DecodeRecord(&zigzag_timestamp, &disk_value, &disk_version)) {
                source.file->ReadUvarint();  // series_id 由已校验的索引确定。
                zigzag_timestamp = source.file->ReadUvarint();
                disk_value = source.file->ReadDouble();
                disk_version = source.file->ReadUvarint();
            }
            --source.remaining;
            const int64_t timestamp = ZigzagDecode(zigzag_timestamp);
            if (timestamp >= state->end) {
                source.remaining = 0;
                return false;
            }
            if (timestamp < state->start ||
                disk_version > visible) {
                continue;
            }
            item.timestamp = timestamp;
            item.value = disk_value;
            item.version = static_cast<CommitVersion>(disk_version);
            return true;
        }
    };
    auto advance = [heap_ptr, fetch](size_t index) {
        Item item;
        if (fetch(index, item)) heap_ptr->push(item);
    };
    auto release = [lease = std::move(lease), state]() mutable {
        // Cursor destroys the generator before releasing the view and gate.
        state.reset();
        lease.reset();
    };
    if (state->single_series_disjoint) {
        // Prime every source as before so the first decode errors surface in
        // Scan. Each source then reuses its own slot for one-point lookahead.
        std::vector<Item> pending;
        pending.reserve(state->sources.size());
        for (size_t i = 0; i < state->sources.size(); ++i) {
            Item item;
            if (fetch(i, item)) pending.push_back(item);
        }
        return std::make_unique<Cursor>(
            [fetch, pending = std::move(pending), next = size_t{0}]() mutable
                -> std::optional<DataPoint> {
                if (next == pending.size()) return std::nullopt;
                auto& item = pending[next];
                const DataPoint point{item.series_id, item.timestamp, item.value};
                if (!fetch(item.source, item)) ++next;
                return point;
            }, std::move(release));
    }
    if (!kMulti || !state->series_major) {
        for (size_t i = 0; i < state->sources.size(); ++i) advance(i);
    }
    return std::make_unique<Cursor>(
        [state, heap_ptr, advance, source_index = size_t{0}]() mutable
            -> std::optional<DataPoint> {
            // Sources were appended in series order. One snapshot and one scan
            // permit suffice; overlapping generations still use normal MVCC merge.
            if constexpr (kMulti) {
                while (state->series_major && heap_ptr->empty() &&
                       source_index < state->sources.size()) {
                    const auto id = state->sources[source_index]->series_id;
                    do { advance(source_index++); } while (source_index < state->sources.size() &&
                        state->sources[source_index]->series_id == id);
                }
            }
            if (heap_ptr->empty()) return std::nullopt;
            Item best = heap_ptr->top();
            heap_ptr->pop();
            advance(best.source);
            // Duplicate timestamps of one series may live in several SSTables;
            // emit a single point, keeping the newest commit version.
            while (!heap_ptr->empty() &&
                   heap_ptr->top().timestamp == best.timestamp &&
                   heap_ptr->top().series_id == best.series_id) {
                const Item duplicate = heap_ptr->top();
                heap_ptr->pop();
                if (duplicate.version > best.version) best = duplicate;
                advance(duplicate.source);
            }
            return DataPoint{best.series_id, best.timestamp, best.value};
        },
        std::move(release));
    };
    *cursor = unique_series.size() > 1
        ? make_cursor(state->merge_heap) : make_cursor(state->heap);
    return Status::Ok();
} catch (const std::system_error& error) {
    return Status::Error(error.what());
} catch (const std::runtime_error& error) {
    return Status::Error(error.what());
}

Status Engine::Aggregate(const std::vector<uint64_t>& series_ids, int64_t start,
                         int64_t end, int64_t window_ms, AggregateOp operation,
                         std::unique_ptr<Cursor>* cursor) const try {
    if (!cursor) return Status::Error("cursor output is null");
    if (operation != AggregateOp::Count && operation != AggregateOp::Sum &&
        operation != AggregateOp::Min && operation != AggregateOp::Max &&
        operation != AggregateOp::Avg) return Status::Error("invalid aggregate operation");
    if (window_ms <= 0) return Status::Error("window_ms must be positive");
    if (start > end) return Status::Error("start must not exceed end");
    // Only reorder results when the worst-case output fits the normal in-memory
    // budget. Divide before comparing to avoid overflow even for extreme ranges.
    constexpr size_t kMemoryRows = 16384;
    const Int128 windows = (static_cast<Int128>(end) - start + window_ms - 1) / window_ms;
    const bool series_major = series_ids.size() > 1 && windows > 0 &&
        windows <= kMemoryRows / series_ids.size();
    std::unique_ptr<Cursor> scan;
    auto status = series_major
        ? ScanImpl<true>(series_ids, start, end, true, &scan)
        : Scan(series_ids, start, end, &scan);
    if (!status.ok) return status;
    struct Bucket {
        uint64_t count{0};
        double sum{0.0};
        double min{std::numeric_limits<double>::infinity()};
        double max{-std::numeric_limits<double>::infinity()};
    };
    // Scan is globally ordered by (timestamp, series). Keep states only for
    // the current time window, emitting ordered materialized output at its end.
    // Output remains eager to preserve Aggregate's error and API semantics.
    std::map<uint64_t, Bucket> buckets;
    std::vector<AggregateResult> results;
    struct Spool {
        FILE* file = nullptr;
        std::array<char, 65536> buffer{};
        ~Spool() { if (file) std::fclose(file); }
    };
    std::shared_ptr<Spool> spool;
    const auto append_result = [&](const AggregateResult& result) {
        if (!spool && results.size() < kMemoryRows) {
            results.push_back(result); return;
        }
        if (!spool) {
            // Same filesystem as the database. Unlink immediately: closing
            // the last cursor or a process crash releases its private output.
            spool = std::make_shared<Spool>();
            std::string pattern = (impl_->root / ".aggregate-spool-XXXXXX").string();
            const int fd = ::mkstemp(pattern.data());
            if (fd < 0) throw std::system_error(errno, std::generic_category(), "create aggregate spool");
            if (::unlink(pattern.c_str()) != 0) {
                const int error = errno; ::close(fd);
                throw std::system_error(error, std::generic_category(), "unlink aggregate spool");
            }
            FILE* file = ::fdopen(fd, "w+b");
            if (!file) { const int error = errno; ::close(fd); throw std::system_error(error, std::generic_category(), "open aggregate spool"); }
            spool->file = file;
            if (std::setvbuf(file, spool->buffer.data(), _IOFBF, spool->buffer.size()) != 0)
                throw std::runtime_error("aggregate spool buffer failed");
            if (std::fwrite(results.data(), sizeof(AggregateResult), results.size(), file) != results.size())
                throw std::runtime_error("aggregate spool write failed");
            std::vector<AggregateResult>().swap(results);
        }
        if (std::fwrite(&result, sizeof(result), 1, spool->file) != 1)
            throw std::runtime_error("aggregate spool write failed");
    };
    int64_t current_start = 0, bucket_end = 0;
    bool have_window = false;
    auto emit = [&]() {
        for (const auto& [id, state] : buckets) {
            double value = 0;
            if (operation == AggregateOp::Count) value = static_cast<double>(state.count);
            else if (operation == AggregateOp::Sum) value = state.sum;
            else if (operation == AggregateOp::Avg) value = state.sum / state.count;
            else if (operation == AggregateOp::Min) value = state.min;
            else value = state.max;
            append_result({id, current_start, bucket_end, value, state.count});
        }
        buckets.clear();
    };
    while (auto point = scan->NextPoint()) {
        const auto ts = point->timestamp_ms;
        if (!have_window || ts < current_start || ts >= bucket_end) {
            if (have_window) emit();
            // Scan already enforces start <= ts < end. Subtract the unsigned
            // distance remainder; the result lies between start and ts.
            const uint64_t distance = uint64_t(ts) - uint64_t(start);
            current_start = ts - static_cast<int64_t>(distance % uint64_t(window_ms));
            bucket_end = static_cast<int64_t>(std::min<Int128>(end,
                static_cast<Int128>(current_start) + window_ms));
            have_window = true;
        }
        auto& state = buckets[point->series_id];
        ++state.count; state.sum += point->value;
        state.min = std::min(state.min, point->value);
        state.max = std::max(state.max, point->value);
    }
    if (have_window) emit();
    if (series_major) {
        std::sort(results.begin(), results.end(), [](const auto& a, const auto& b) {
            return std::tie(a.bucket_start, a.series_id) < std::tie(b.bucket_start, b.series_id);
        });
    }
    if (spool) {
        // Complete all input validation and buffered writes before publishing.
        if (std::fflush(spool->file) != 0 || std::fseek(spool->file, 0, SEEK_SET) != 0)
            return Status::Error("aggregate spool flush/seek failed");
        std::function<std::optional<AggregateResult>()> generator = [spool]() -> std::optional<AggregateResult> {
            AggregateResult result{};
            const size_t bytes = std::fread(&result, 1, sizeof(result), spool->file);
            if (bytes == sizeof(result)) return result;
            if (bytes != 0 || std::ferror(spool->file)) throw std::runtime_error("aggregate spool read failed");
            return std::nullopt;
        };
        *cursor = std::make_unique<Cursor>(std::move(generator));
    } else {
        *cursor = std::make_unique<Cursor>(std::move(results));
    }
    return Status::Ok();
} catch (const std::system_error& error) {
    return Status::Error(error.what());
} catch (const std::runtime_error& error) {
    return Status::Error(error.what());
}

Status Engine::ExpireBefore(int64_t cutoff, CommitVersion* version) {
    std::unique_lock lock(impl_->mutex);
    if (impl_->closed || impl_->closing) return Status::Error("engine is closed");
    if (!impl_->storage_error.ok) return impl_->storage_error;
    if (cutoff < impl_->cutoff) return Status::Error("cutoff must not move backwards");
    if (cutoff == impl_->cutoff) {
        if (version) *version = impl_->next_version - 1;
        return Status::Ok();
    }
    impl_->write_cv.wait(lock, [&] {
        return impl_->write_queue.empty() || impl_->closing || !impl_->storage_error.ok;
    });
    if (impl_->closed || impl_->closing) return Status::Error("engine is closed");
    if (!impl_->storage_error.ok) return impl_->storage_error;
    // Another expiration may have advanced cutoff while this wait released lock.
    if (cutoff < impl_->cutoff) return Status::Error("cutoff must not move backwards");
    if (cutoff == impl_->cutoff) {
        if (version) *version = impl_->visible_version;
        return Status::Ok();
    }
    const CommitVersion commit = impl_->next_version++;
    const int expire_fd =
        impl_->sharded_wal ? impl_->commit_wal_fd : impl_->wal_fd;
    if (!AppendWalRecord(expire_fd, kExpireRecord,
                         WalPayloadExpire(commit, cutoff))) {
        impl_->RecordStorageError(Status::Error("WAL sync failed; reopen required"));
        return impl_->storage_error;
    }
    ++impl_->wal_syncs;
    impl_->cutoff = cutoff;
    bool removed_sstable = false;
    std::vector<std::shared_ptr<SstableMetadata>> retained_sstables;
    for (const auto& sstable : impl_->sstable_metadata) {
        if (sstable->max_timestamp < cutoff) {
            removed_sstable = true;
            impl_->obsolete_sstables.push_back(sstable);
            for (auto it = impl_->current_files.begin();
                 it != impl_->current_files.end();) {
                if (*it == sstable->path) {
                    it = impl_->current_files.erase(it);
                } else {
                    ++it;
                }
            }
        } else {
            retained_sstables.push_back(sstable);
        }
    }
    impl_->sstable_metadata = std::move(retained_sstables);
    if (removed_sstable) {
        // Publish the shrunken file set before GC may unlink those SSTables: a
        // crash that leaves the old Manifest on disk would otherwise point at
        // files that are already gone and the engine could not reopen.
        // The expire itself is already durable in the WAL, so reporting the
        // error is enough - a retry with the same cutoff is a no-op.
        auto publish_status = impl_->PublishManifestLocked(impl_->current_files);
        if (!publish_status.ok) {
            impl_->RecordStorageError(publish_status);
            return publish_status;
        }
    }
    if (impl_->options.enable_background_compaction) {
        impl_->compaction_requested = true;
        impl_->compaction_cv.notify_one();
    }
    constexpr size_t kRecordBytes = sizeof(DataPoint) + sizeof(CommitVersion);
    for (size_t shard_id = 0; shard_id < impl_->shards.size(); ++shard_id) {
        std::lock_guard shard_lock(*impl_->shard_mutex[shard_id]);
        auto& shard = impl_->shards[shard_id];
        // 先只读探测：若没有 series 需要过期，不复制整张 series map，也不
        // 打断与旧快照共享的 shard。一次过期通常只影响少数 shard。
        bool needs_expire = false;
        for (const auto& [_, buffer] : shard->series) {
            if (!buffer->empty() &&
                buffer->front().point.timestamp_ms < cutoff) {
                needs_expire = true;
                break;
            }
        }
        if (!needs_expire) continue;
        // 只有旧 ReadView 仍持有整个 shard 时才复制外层 map；独占时直接
        // 对受影响的 series 做 COW。
        if (shard.use_count() != 1) {
            shard = std::make_shared<ShardData>(*shard);
        }
        auto& points_by_series = shard->series;
        for (auto series_it = points_by_series.begin();
             series_it != points_by_series.end();) {
            // 有序 buffer 只需检查首点；仅复制确实需要删除前缀的 series。
            if (series_it->second->empty() ||
                series_it->second->front().point.timestamp_ms >= cutoff) {
                ++series_it;
                continue;
            }
            if (series_it->second.use_count() != 1) {
                series_it->second =
                    std::make_shared<SeriesPoints>(*series_it->second);
            }
            auto& points = *series_it->second;
            const size_t removed = points.ExpireBefore(cutoff);
            if (removed > 0) {
                impl_->memtable_bytes -= removed * kRecordBytes;
                impl_->hot_series_points[series_it->first] -= removed;
                impl_->points_since_flush -= std::min(impl_->points_since_flush, removed);
            }
            if (points.empty()) {
                series_it = points_by_series.erase(series_it);
            } else {
                ++series_it;
            }
        }
    }
    impl_->PruneWriteTrackingLocked();
    impl_->visible_version = commit;
    impl_->write_cv.notify_all();
    if (version) *version = commit;
    return Status::Ok();
}

Status Engine::FlushLocked(std::unique_lock<std::mutex>& lock, bool incremental) {
    const NsTimer flush_timer(&impl_->flush_ns);
    (void)incremental;
    if (impl_->closed) return Status::Error("engine is closed");
    if (!impl_->storage_error.ok) return impl_->storage_error;
    // Another flush may be building SSTables with the mutex released. Wait for
    // it instead of freezing a second generation: one in-flight flush keeps the
    // manifest order and the memory footprint simple. Close() performs its
    // final flush with `closing` set, so closing is not an error here.
    impl_->flush_done_cv.wait(lock, [&] {
        return !impl_->flushing || impl_->closed || !impl_->storage_error.ok;
    });
    if (impl_->closed) return Status::Error("engine is closed");
    if (!impl_->storage_error.ok) return impl_->storage_error;

    const auto freeze_lock_started = std::chrono::steady_clock::now();
    struct Job {
        size_t shard_id{};
        std::shared_ptr<ShardData> data;
        std::filesystem::path file;
        std::filesystem::path temp;
        bool written{false};
        Status status{Status::Ok()};
        std::shared_ptr<SstableMetadata> metadata;
    };

    std::vector<std::shared_ptr<Job>> jobs;
    for (size_t shard_id = 0; shard_id < impl_->shards.size(); ++shard_id) {
        auto job = std::make_shared<Job>();
        job->shard_id = shard_id;
        {
            std::lock_guard shard_lock(*impl_->shard_mutex[shard_id]);
            job->data = impl_->shards[shard_id];
        }
        std::string filename = "shard-";
        filename += shard_id < 10 ? "0" : "";
        filename += std::to_string(shard_id);
        filename += "-" + std::to_string(impl_->next_file_number) + ".sst";
        ++impl_->next_file_number;
        job->file = impl_->root / "sst" / filename;
        job->temp = job->file.string() + ".tmp";
        jobs.push_back(std::move(job));
    }

    // Locked phase 1 - Freeze: the shard snapshots captured above become
    // immutable, new writes go to a fresh MemTable, and readers keep merging
    // the frozen generation until the manifest below covers it. Writers are
    // woken as soon as the new (empty) MemTable is in place.
    //
    // The WAL of the frozen generation is sealed here, before the lock is
    // released: writes that arrive while the SSTables are built must land in a
    // fresh segment. Rotating only after the publish would delete a segment
    // that also holds those newer (not yet covered) commits.
    const uint64_t sealed_wal = impl_->wal_segment;
    const std::vector<uint64_t> sealed_shard_wal = impl_->shard_wal_segment;
    const uint64_t sealed_commit_wal = impl_->commit_wal_segment;
    const bool sealed = impl_->sharded_wal ? impl_->RotateShardedWalLocked(false)
                                           : impl_->RotateWalLocked(false);
    if (!sealed) {
        auto error = Status::Error("WAL rotation failed; reopen required");
        impl_->RecordStorageError(error);
        return error;
    }
    const CommitVersion freeze_version = impl_->next_version - 1;
    const size_t frozen_index = impl_->immutable_shards.size();
    {
        impl_->immutable_shards.push_back(impl_->shards);
        impl_->ClearMemtableLocked();
        impl_->points_since_flush = 0;
        impl_->hot_series_points.clear();
        impl_->flushing = true;
        impl_->write_cv.notify_all();
    }

    // Phase 2 - Build SSTables, releasing the lock only for the bulk profile.
    // The snapshots in `jobs` own their
    // data, so no other thread can mutate it while the mutex is released.
    impl_->flush_lock_ns += static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now() - freeze_lock_started).count());
    uint64_t local_flush_write_ns = 0;
    const bool unlocked_build = impl_->options.unlocked_flush;
    if (unlocked_build) lock.unlock();
    {
        // Keep timing local while unlocked; GetStats reads shared counters
        // under mutex, so updating them here would be a data race.
        const NsTimer write_timer(&local_flush_write_ns);
        std::vector<std::thread> writers;
        for (const auto& job : jobs) {
            writers.emplace_back([this, job] {
                SstableWriter writer;
                if (!writer.Open(job->temp)) {
                    job->status = Status::Error("cannot create SSTable");
                    return;
                }
                for (const auto& [_, points] : job->data->series) {
                    for (const auto& value : *points) {
                        if (value.version <= impl_->last_flushed_version) continue;
                        writer.Append(value.point.series_id,
                                      value.point.timestamp_ms, value.point.value,
                                      value.version);
                    }
                }
                if (writer.count == 0) {
                    writer.Discard();
                    std::error_code discard_ec;
                    std::filesystem::remove(job->temp, discard_ec);
                    return;
                }
                if (!writer.Finish()) {
                    std::error_code discard_ec;
                    std::filesystem::remove(job->temp, discard_ec);
                    job->status = Status::Error("SSTable write failed");
                    return;
                }
                if (!SyncFile(job->temp)) {
                    job->status = Status::Error("SSTable sync failed");
                    return;
                }
                std::error_code ec;
                FaultPoint("sstable_before_rename");
                std::filesystem::rename(job->temp, job->file, ec);
                if (ec) {
                    job->status = Status::Error("SSTable publish failed");
                    return;
                }
                if (!SyncDirectory(job->file.parent_path())) {
                    job->status = Status::Error("SSTable directory sync failed");
                    return;
                }
                FaultPoint("sstable_after_rename");
                auto metadata =
                    std::make_shared<SstableMetadata>(std::move(writer.metadata));
                metadata->path = job->file;
                metadata->shard_id = job->shard_id;
                metadata->level = 0;
                job->metadata = std::move(metadata);
                job->written = true;
            });
        }
        for (auto& writer : writers) writer.join();
    }
    if (unlocked_build) lock.lock();
    impl_->flush_write_ns += local_flush_write_ns;
    if (!unlocked_build) impl_->flush_lock_ns += local_flush_write_ns;

    const auto release_flush = [&] {
        impl_->flushing = false;
        impl_->flush_done_cv.notify_all();
    };
    if (!impl_->storage_error.ok) {
        release_flush();
        return impl_->storage_error;
    }

    std::vector<std::filesystem::path> new_files;
    std::vector<std::shared_ptr<SstableMetadata>> published_metadata;
    for (const auto& job : jobs) {
        if (!job->status.ok) {
            // The frozen generation stays readable; WAL is not rotated, so a
            // reopen replays the writes that these SSTables would have covered.
            release_flush();
            return job->status;
        }
        if (!job->written) continue;
        new_files.push_back(job->file);
        published_metadata.push_back(job->metadata);
    }

    // Locked phase 3 - Publish. The manifest is the point where the frozen
    // generation becomes durable as SSTables, so everything below runs under
    // the global mutex and the frozen generation is dropped only afterwards.
    Status status = Status::Ok();
    {
        const NsTimer lock_timer(&impl_->flush_lock_ns);
        impl_->current_files.insert(impl_->current_files.end(),
                                    new_files.begin(), new_files.end());
        status = impl_->PublishManifestLocked(impl_->current_files,
                                              published_metadata);
        if (status.ok) {
            // Only advance the WAL coverage after the manifest is durable:
            // on failure the WAL must still be replayed on reopen.
            for (auto& covered : impl_->covered_commit_versions) {
                covered = freeze_version;
            }
            impl_->metadata_covered_commit_version = freeze_version;
            FaultPoint("flush_after_manifest");
            impl_->sstable_metadata.insert(impl_->sstable_metadata.end(),
                                           published_metadata.begin(),
                                           published_metadata.end());
            // Only the version that was frozen is durable in these SSTables;
            // writes that arrived during the flush belong to the next
            // generation.
            impl_->last_flushed_version = freeze_version;
            ++impl_->flush_count;
            // The manifest is durable, so readers may drop the frozen
            // generation.
            impl_->immutable_shards.erase(impl_->immutable_shards.begin() +
                                          frozen_index);
            // The manifest now covers the frozen generation: segments older
            // than the one sealed at freeze are reclaimable. The sealed
            // segment itself stays until a later publish covers the writes
            // that arrived while this flush was building SSTables.
            if (impl_->sharded_wal) {
                for (size_t i = 0; i < sealed_shard_wal.size(); ++i) {
                    impl_->PruneSegmentsBeforeLocked(impl_->ShardWalDir(i),
                                                     sealed_shard_wal[i]);
                }
                impl_->PruneSegmentsBeforeLocked(impl_->commit_wal_dir,
                                                 sealed_commit_wal);
            } else {
                impl_->PruneWalBeforeLocked(sealed_wal);
            }
            release_flush();
            impl_->write_cv.notify_all();
        } else {
            impl_->RecordStorageError(status);
            release_flush();
        }
    }
    if (!status.ok) return status;
    return Status::Ok();
}
Status Engine::CompactRoundLocked(std::unique_lock<std::mutex>& lock,
                                  size_t threshold) {
    const NsTimer compaction_timer(&impl_->compaction_ns);
    if (!impl_->storage_error.ok) return impl_->storage_error;
    impl_->compaction_done_cv.wait(lock, [&] {
        return !impl_->compacting || !impl_->storage_error.ok;
    });
    if (!impl_->storage_error.ok) return impl_->storage_error;
    auto jobs = impl_->PlanCompactionLocked(threshold);
    if (jobs.empty()) return Status::Ok();
    impl_->compacting = true;
    lock.unlock();
    FaultPoint("compaction_merge_begin");
    std::vector<std::shared_ptr<SstableMetadata>> published;
    std::vector<std::filesystem::path> written_files;
    Status merge_status = Status::Ok();
    for (const auto& job : jobs) {
        std::shared_ptr<SstableMetadata> out;
        auto status = impl_->MergeCompactionJob(job, &out);
        if (!status.ok) {
            merge_status = status;
            break;
        }
        if (out) {
            published.push_back(out);
            written_files.push_back(out->path);
        }
    }
    lock.lock();
    impl_->compacting = false;
    impl_->compaction_done_cv.notify_all();
    if (!impl_->storage_error.ok) merge_status = impl_->storage_error;
    if (!merge_status.ok) {
        for (const auto& file : written_files) {
            std::error_code ec;
            std::filesystem::remove(file, ec);
        }
        for (const auto& job : jobs) {
            for (const auto& source : job.sources) {
                if (source->refs > 0) --source->refs;
            }
        }
        return merge_status;
    }
    return impl_->PublishCompactionLocked(jobs, published);
}

Status Engine::Flush() {
    std::unique_lock lock(impl_->mutex);
    const auto status = FlushLocked(lock, true);
    if (!status.ok) impl_->RecordStorageError(status);
    impl_->write_cv.notify_all();
    return status;
}

Status Engine::Compact() {
    std::unique_lock lock(impl_->mutex);
    if (impl_->closed || impl_->closing) return Status::Error("engine is closed");
    if (!impl_->storage_error.ok) return impl_->storage_error;
    // Bounded: with writers flushing continuously a shard can refill its level
    // as fast as it is merged, which would keep this loop spinning forever.
    for (size_t round = 0; round < 64 && impl_->ShouldCompactLocked(2); ++round) {
        auto status = CompactRoundLocked(lock, 2);
        if (!status.ok) {
            impl_->RecordStorageError(status);
            return status;
        }
    }
    return Status::Ok();
}


Status Engine::GarbageCollect() {
    std::lock_guard lock(impl_->mutex);
    if (impl_->closed || impl_->closing) return Status::Error("engine is closed");
    return impl_->GarbageCollectLocked();
}

Status Engine::Close() {
    {
        std::lock_guard lock(impl_->mutex);
        if (impl_->closed) return Status::Ok();
        if (impl_->closing) return Status::Error("close already in progress");
        impl_->closing = true;
        FaultPoint("close_begin");
        impl_->stopping_write = true;
        impl_->write_cv.notify_all();
        impl_->coordinator_cv.notify_all();
        impl_->stopping_flush = true;
        impl_->flush_cv.notify_all();
        impl_->stopping_compaction = true;
        impl_->compaction_cv.notify_all();
        // 唤醒阻塞在查询准入 gate 的 Scan；否则 gate 占满时 Close 会永久等待。
        // 状态变更必须与等待谓词在同一把 scan_mu 下串行化，避免 notify_all
        // 发生在等待者「判定谓词为假」与「真正进入 wait」之间而丢失唤醒。
        {
            std::lock_guard gate(impl_->scan_mu);
            impl_->scan_gate_stopping.store(true);
        }
        impl_->scan_cv.notify_all();
    }
    // The coordinator drains the queue first; only after it is gone may the
    // shard workers be told to stop, otherwise a fragment could be queued for a
    // worker that has already exited.
    if (impl_->write_worker.joinable()) impl_->write_worker.join();
    // 停止标志必须在对应的 shard_mutex 下写入：worker 在该锁下检查谓词后
    // 才进入等待，若不持锁写入，既是数据竞争，也可能丢失唤醒导致 Close 卡住。
    for (size_t i = 0; i < impl_->shard_stopping.size(); ++i) {
        {
            std::lock_guard shard_lock(*impl_->shard_mutex[i]);
            impl_->shard_stopping[i] = 1;
        }
        impl_->shard_cv[i]->notify_all();
    }
    for (auto& worker : impl_->shard_worker) {
        if (worker.joinable()) worker.join();
    }
    if (impl_->flush_worker.joinable()) impl_->flush_worker.join();
    if (impl_->compaction_worker.joinable()) impl_->compaction_worker.join();
    std::unique_lock lock(impl_->mutex);
    auto status = FlushLocked(lock, true);
    // 关闭前回收已无查询引用的过期 / 被合并 SST。后台 GC 只在 Flush 或
    // Compaction 之后运行；若最后一次 Compaction 时恰有查询持有旧文件，它们
    // 会一直留到下次打开。存储错误时 GC 自行跳过；仍被存活游标引用或删除
    // 失败的文件由下次 Open 的孤儿清理回收，所以这里只做尽力而为。
    if (status.ok) (void)impl_->GarbageCollectLocked();
    // Always release descriptors and mark closed, even if the final flush fails.
    // Otherwise destruction leaves a permanently closing, half-stopped engine.
    impl_->closed = true;
    if (impl_->wal_fd >= 0) {
        ::close(impl_->wal_fd);
        impl_->wal_fd = -1;
    }
    for (int& fd : impl_->shard_wal_fd) {
        if (fd >= 0) {
            ::close(fd);
            fd = -1;
        }
    }
    if (impl_->commit_wal_fd >= 0) {
        ::close(impl_->commit_wal_fd);
        impl_->commit_wal_fd = -1;
    }
    impl_->closing = false;
    impl_->close_cv.notify_all();
    return status;
}

Status Engine::GetStats(EngineStats* stats) const {
    if (!stats) return Status::Error("stats output is null");
    // 目录遍历与进程内存采样只读文件系统 / 内核，不读可变引擎状态（目录路径、
    // 分片数与 WAL 模式在 Open 后不变），放在全局锁外，避免高频采样阻塞写入。
    // 遍历期间文件可能被并发 Flush / Compaction / GC 改名或删除：一律使用
    // error_code 版本，失败只让该项统计偏小，不能把文件系统异常抛给调用方。
    uint64_t wal_bytes = 0;
    auto add_dir_bytes = [&wal_bytes](const std::filesystem::path& dir) {
        std::vector<uint64_t> segments;
        try {
            segments = ListSegmentNumbers(dir);
        } catch (const std::filesystem::filesystem_error&) {
            return;
        }
        for (const uint64_t number : segments) {
            std::error_code ec;
            const auto size = std::filesystem::file_size(
                WalSegmentPath(dir, number), ec);
            if (!ec) wal_bytes += static_cast<uint64_t>(size);
        }
    };
    if (impl_->sharded_wal) {
        for (size_t i = 0; i < impl_->shards.size(); ++i) {
            add_dir_bytes(impl_->ShardWalDir(i));
        }
        add_dir_bytes(impl_->commit_wal_dir);
    } else {
        add_dir_bytes(impl_->wal_dir);
    }
    uint64_t sstable_count = 0;
    uint64_t sstable_bytes = 0;
    {
        std::error_code dir_error;
        std::filesystem::directory_iterator it(impl_->root / "sst", dir_error);
        for (; !dir_error && it != std::filesystem::directory_iterator();
             it.increment(dir_error)) {
            std::error_code entry_error;
            if (!it->is_regular_file(entry_error) || entry_error) continue;
            if (it->path().extension() != ".sst") continue;
            ++sstable_count;
            const auto size = std::filesystem::file_size(it->path(), entry_error);
            if (!entry_error) sstable_bytes += static_cast<uint64_t>(size);
        }
    }
    uint64_t peak_rss_bytes = 0;
    struct rusage usage {};
    if (::getrusage(RUSAGE_SELF, &usage) == 0) {
#if defined(__APPLE__)
        peak_rss_bytes = static_cast<uint64_t>(usage.ru_maxrss);
#else
        peak_rss_bytes = static_cast<uint64_t>(usage.ru_maxrss) * 1024ULL;
#endif
    }
    uint64_t rss_bytes = 0;
#if defined(__linux__)
    // statm reports current resident pages, not the lifetime ru_maxrss peak.
    {
        std::ifstream statm("/proc/self/statm");
        uint64_t virtual_pages = 0, resident_pages = 0;
        const long page_size = ::sysconf(_SC_PAGESIZE);
        if (page_size > 0 && (statm >> virtual_pages >> resident_pages)) {
            rss_bytes = resident_pages * static_cast<uint64_t>(page_size);
        }
    }
#elif defined(__APPLE__)
    mach_task_basic_info_data_t info{};
    mach_msg_type_number_t count = MACH_TASK_BASIC_INFO_COUNT;
    if (::task_info(mach_task_self(), MACH_TASK_BASIC_INFO,
                    reinterpret_cast<task_info_t>(&info), &count) == KERN_SUCCESS) {
        rss_bytes = info.resident_size;
    }
#endif

    std::lock_guard lock(impl_->mutex);
    stats->visible_version = impl_->visible_version;
    stats->expiration_cutoff = impl_->cutoff;
    stats->mutable_points = 0;
    for (size_t i = 0; i < impl_->shards.size(); ++i) {
        std::lock_guard shard_lock(*impl_->shard_mutex[i]);
        stats->mutable_points += impl_->shards[i]->point_count();
    }
    stats->immutable_points = 0;
    for (const auto& frozen : impl_->immutable_shards) {
        for (const auto& shard : frozen) {
            stats->immutable_points += shard->point_count();
        }
    }
    stats->wal_bytes = wal_bytes;
    stats->wal_bytes_replayed = impl_->wal_bytes_replayed;
    stats->wal_syncs = impl_->wal_syncs;
    stats->wal_sync_ns = impl_->wal_sync_ns;
    stats->wal_bytes_written = impl_->wal_bytes_written;
    stats->flush_ns = impl_->flush_ns;
    stats->flush_lock_ns = impl_->flush_lock_ns;
    stats->flush_write_ns = impl_->flush_write_ns;
    stats->compaction_ns = impl_->compaction_ns;
    uint64_t series_entries = 0;
    uint64_t page_entries = 0;
    for (const auto& sstable : impl_->sstable_metadata) {
        series_entries += sstable->series.size();
        page_entries += sstable->page_index_entry_count;
    }
    stats->series_index_entries = series_entries;
    stats->page_index_entries = page_entries;
    stats->compaction_count = impl_->compaction_count;
    stats->flush_count = impl_->flush_count;
    stats->pending_batches = impl_->write_queue.size();
    stats->active_read_views = impl_->active_read_views;
    stats->obsolete_sstable_count = impl_->obsolete_sstables.size();
    stats->live_sstable_count = impl_->sstable_metadata.size();
    stats->sstable_count = sstable_count;
    stats->sstable_bytes = sstable_bytes;
    stats->peak_rss_bytes = peak_rss_bytes;
    stats->rss_bytes = rss_bytes;
    stats->engine_threads = 2 +
                            (impl_->options.enable_background_compaction ? 1 : 0) +
                            impl_->shards.size();
    stats->memtable_bytes = impl_->memtable_bytes;
    return Status::Ok();
}

namespace testing {

void SetFaultHook(std::function<void(const char*)> hook) {
    std::lock_guard lock(fault_hook_mutex);
    fault_hook = std::move(hook);
}

SeriesBufferInfo InspectSeriesBuffer(const Engine& engine, uint64_t series_id) {
    const auto& impl = *engine.impl_;
    std::lock_guard lock(impl.mutex);
    const size_t shard_id = impl.ShardFor(series_id);
    std::lock_guard shard_lock(*impl.shard_mutex[shard_id]);
    const auto& series = impl.shards[shard_id]->series;
    const auto it = series.find(series_id);
    if (it == series.end() || !it->second) return {};
    return {it->second->size(), it->second->capacity()};
}

WriteTrackingInfo InspectWriteTracking(const Engine& engine) {
    const auto& impl = *engine.impl_;
    std::lock_guard lock(impl.mutex);
    return {impl.last_timestamps.size(), impl.hot_series_points.size()};
}

}  // namespace testing

}  // namespace tsdb
