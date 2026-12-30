// Crash-consistency test for the lock-free flush path.
//
// The existing tsdb_fault_test crashes during an *explicit* Flush. After the
// flush was split into Freeze (locked) / Build SSTables (unlocked) / Publish
// (locked), a writer keeps committing into the fresh MemTable while the
// background flusher is building SSTables from a frozen generation. This test
// crashes in exactly that window and checks that recovery keeps every
// acknowledged point, never exposes a partially applied batch, and leaves the
// on-disk SST set equal to the Manifest.

#include "tsdb.h"

#include "check.h"

#include <array>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <sys/wait.h>
#include <unistd.h>

namespace {

constexpr int kCrashExit = 86;
constexpr int kChildFailureExit = 87;
constexpr int kHookMissExit = 88;
constexpr uint64_t kSeries = 16;
constexpr uint64_t kTimestampsPerBatch = 16;
constexpr uint64_t kBatchPoints = kSeries * kTimestampsPerBatch;
constexpr uint64_t kMaxBatches = 8000;

struct Stage {
    const char* name;
};

// Background-flush window (between Freeze and Publish) and the neighbouring
// persistence stages that the same protocol must survive.
constexpr std::array<Stage, 6> kStages{{
    {"wal_after_sync"},
    {"sstable_before_rename"},
    {"sstable_after_rename"},
    {"flush_after_manifest"},
    {"compaction_before_manifest"},
    {"compaction_after_manifest"},
}};

struct TempRoot {
    std::filesystem::path path;
    TempRoot() {
        auto name =
            (std::filesystem::temp_directory_path() / "tsdb-flush-crash-XXXXXX").string();
        std::vector<char> buffer(name.begin(), name.end());
        buffer.push_back('\0');
        const char* result = ::mkdtemp(buffer.data());
        CHECK(result != nullptr);
        path = result;
    }
    ~TempRoot() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
    }
};

tsdb::Options TestOptions(bool sharded_wal) {
    tsdb::Options options;
    options.shard_count = 4;
    options.unlocked_flush = true;
    // Small MemTable so the background flusher runs continuously.
    options.memtable_max_points = 4096;
    options.enable_background_compaction = true;
    options.enable_background_gc = true;
    options.compaction_sstable_threshold = 4;
    options.sharded_wal = sharded_wal;
    return options;
}

std::unique_ptr<tsdb::Engine> OpenEngine(const std::filesystem::path& path,
                                        bool sharded_wal) {
    tsdb::Status status;
    auto engine = tsdb::Engine::Open(path, TestOptions(sharded_wal), &status);
    CHECK(status.ok);
    CHECK(engine != nullptr);
    return engine;
}

struct Ack {
    uint64_t batch;
    uint64_t version;
};

double Value(uint64_t batch, uint64_t series, uint64_t offset) {
    return static_cast<double>(batch * 1000 + series * 10 + offset) + 0.5;
}

std::vector<tsdb::DataPoint> Batch(uint64_t index) {
    std::vector<tsdb::DataPoint> points;
    points.reserve(kBatchPoints);
    for (uint64_t series = 0; series < kSeries; ++series) {
        for (uint64_t offset = 0; offset < kTimestampsPerBatch; ++offset) {
            points.push_back(tsdb::DataPoint{
                series, static_cast<int64_t>(index * kTimestampsPerBatch + offset),
                Value(index, series, offset)});
        }
    }
    return points;
}

void WriteAll(int fd, const void* data, size_t size) {
    const char* cursor = static_cast<const char*>(data);
    while (size > 0) {
        const ssize_t written = ::write(fd, cursor, size);
        if (written < 0 && errno == EINTR) continue;
        if (written <= 0) ::_exit(kChildFailureExit);
        cursor += written;
        size -= static_cast<size_t>(written);
    }
}

// Child: keep committing batches; crash on the first hit of the requested
// fault point. Every batch is acknowledged to the parent through the pipe
// only after WriteBatch returned, i.e. after the WAL fsync.
[[noreturn]] void Child(const std::filesystem::path& path, bool sharded_wal,
                        const char* stage, int ack_fd) {
    auto engine = OpenEngine(path, sharded_wal);
    std::atomic<uint64_t> hits{0};
    // Let the store publish its first manifests (and start compaction) before
    // arming the hook, so the crash always happens against an established
    // Manifest rather than during the very first flush.
    constexpr uint64_t kArmAfterBatches = 64;
    bool armed = false;
    for (uint64_t batch = 0; batch < kMaxBatches; ++batch) {
        tsdb::CommitVersion version = 0;
        const auto status = engine->WriteBatch(Batch(batch), &version);
        if (!status.ok) ::_exit(kChildFailureExit);
        const Ack ack{batch, version};
        WriteAll(ack_fd, &ack, sizeof(ack));
        if (!armed && batch + 1 >= kArmAfterBatches) {
            tsdb::testing::SetFaultHook([&hits, stage](const char* seen) {
                if (std::strcmp(seen, stage) == 0) {
                    hits.fetch_add(1, std::memory_order_relaxed);
                    ::_exit(kCrashExit);
                }
            });
            armed = true;
        }
        // Yield so the background flusher/compactor can reach the fault point
        // between two commits.
        std::this_thread::sleep_for(std::chrono::microseconds(100));
    }
    ::_exit(kHookMissExit);
}

std::vector<Ack> ReadAcks(int fd) {
    std::vector<Ack> acks;
    Ack ack{};
    char* cursor = reinterpret_cast<char*>(&ack);
    size_t received = 0;
    while (true) {
        const ssize_t count = ::read(fd, cursor + received, sizeof(ack) - received);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) break;
        received += static_cast<size_t>(count);
        if (received == sizeof(ack)) {
            acks.push_back(ack);
            received = 0;
        }
    }
    return acks;
}

void CheckDiskMatchesManifest(const std::filesystem::path& path) {
    std::set<std::string> on_disk;
    for (const auto& entry : std::filesystem::directory_iterator(path / "sst")) {
        if (entry.is_regular_file() && entry.path().extension() == ".sst") {
            on_disk.insert(entry.path().filename().string());
        }
    }
    std::ifstream in(path / "MANIFEST");
    if (!in.is_open()) {
        // A crash before the first manifest publication leaves a WAL-only
        // store: recovery must not have published any SSTable either.
        CHECK(on_disk.empty());
        return;
    }
    std::set<std::string> listed;
    std::string line;
    std::getline(in, line);
    while (std::getline(in, line)) {
        if (line.rfind("WAL_", 0) == 0 || line.rfind("COVERED ", 0) == 0 ||
            line.rfind("CHECKSUM ", 0) == 0) {
            continue;
        }
        std::istringstream row(line);
        size_t index = 0;
        std::string file;
        CHECK(static_cast<bool>(row >> index >> file));
        listed.insert(std::filesystem::path(file).filename().string());
    }
    CHECK(on_disk == listed);
}

using Key = std::pair<uint64_t, int64_t>;

std::map<Key, double> ReadAll(tsdb::Engine& engine, uint64_t max_batch) {
    std::vector<uint64_t> ids;
    for (uint64_t series = 0; series < kSeries; ++series) ids.push_back(series);
    std::unique_ptr<tsdb::Cursor> cursor;
    const int64_t end = static_cast<int64_t>((max_batch + 2) * kTimestampsPerBatch);
    CHECK(engine.Scan(ids, 0, end, &cursor).ok);
    std::map<Key, double> points;
    Key previous{};
    bool have_previous = false;
    while (const auto point = cursor->NextPoint()) {
        const Key key{point->series_id, point->timestamp_ms};
        // Scan is ordered by (timestamp, series_id); a repeated key would mean
        // the same point was served twice (frozen MemTable and SST overlap).
        if (have_previous) CHECK(key != previous);
        previous = key;
        have_previous = true;
        CHECK(points.emplace(key, point->value).second);
    }
    cursor->Close();
    return points;
}

void Verify(const std::filesystem::path& path, bool sharded_wal,
            const std::vector<Ack>& acks, const char* stage) {
    // A crash at wal_after_sync can land before the first acknowledgement:
    // the batch may be durable but never reported, so no ack is expected.
    uint64_t last_acked = ~uint64_t{0};
    if (!acks.empty()) last_acked = acks.back().batch;
    const uint64_t candidate = last_acked == ~uint64_t{0} ? 0 : last_acked + 1;

    std::map<Key, double> expected;
    for (const auto& ack : acks) {
        for (uint64_t series = 0; series < kSeries; ++series) {
            for (uint64_t offset = 0; offset < kTimestampsPerBatch; ++offset) {
                expected.emplace(Key{series,
                                     static_cast<int64_t>(ack.batch * kTimestampsPerBatch +
                                                          offset)},
                                 Value(ack.batch, series, offset));
            }
        }
    }

    const auto started = std::chrono::steady_clock::now();
    auto engine = OpenEngine(path, sharded_wal);
    const auto recovery_seconds =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count();
    CHECK(recovery_seconds < 60.0);
    CheckDiskMatchesManifest(path);

    const auto recovered = ReadAll(*engine, candidate);
    if (recovered.size() != expected.size() &&
        recovered.size() != expected.size() + kBatchPoints) {
        std::cerr << "stage=" << stage << " acks=" << acks.size()
                  << " last_acked="
                  << (last_acked == ~uint64_t{0} ? -1LL
                                                 : static_cast<long long>(last_acked))
                  << " expected=" << expected.size()
                  << " recovered=" << recovered.size() << "\n";
        for (const auto& [key, value] : expected) {
            if (!recovered.count(key)) {
                std::cerr << "first missing key=" << key.first << "," << key.second
                          << "\n";
                break;
            }
        }
    }
    CHECK(recovered.size() == expected.size() ||
          recovered.size() == expected.size() + kBatchPoints);
    for (const auto& [key, value] : expected) {
        const auto found = recovered.find(key);
        CHECK(found != recovered.end());
        CHECK(found->second == value);
    }
    // Any extra point must belong to the single candidate batch, and the batch
    // is atomic: either all 256 points are there or none.
    uint64_t extra = 0;
    for (const auto& [key, value] : recovered) {
        if (expected.count(key)) continue;
        CHECK(key.second / static_cast<int64_t>(kTimestampsPerBatch) ==
              static_cast<int64_t>(candidate));
        CHECK(value == Value(candidate, key.first,
                             static_cast<uint64_t>(key.second %
                                                   static_cast<int64_t>(kTimestampsPerBatch))));
        ++extra;
    }
    CHECK(extra == 0 || extra == kBatchPoints);

    // The recovered engine must keep working: append one batch, publish it and
    // reopen once more with the full expected set.
    const uint64_t next = candidate + 1;
    tsdb::CommitVersion version = 0;
    CHECK(engine->WriteBatch(Batch(next), &version).ok);
    CHECK(engine->Flush().ok);
    CHECK(engine->Close().ok);

    auto reopened = OpenEngine(path, sharded_wal);
    CheckDiskMatchesManifest(path);
    const auto final_points = ReadAll(*reopened, next);
    const uint64_t candidate_points = extra == 0 ? 0 : kBatchPoints;
    CHECK(final_points.size() ==
          expected.size() + candidate_points + kBatchPoints);
    CHECK(final_points.count(Key{0, static_cast<int64_t>(next * kTimestampsPerBatch)}) == 1);
    CHECK(reopened->Close().ok);
}

}  // namespace

int main() {
    TempRoot root;
    size_t crashes = 0;
    for (int wal = 0; wal < 2; ++wal) {
        const bool sharded_wal = wal == 1;
        for (const auto& stage : kStages) {
            for (int round = 0; round < 3; ++round) {
                const auto path = root.path /
                    (std::string("wal") + std::to_string(wal) + "-" + stage.name +
                     "-" + std::to_string(round));
                int fds[2];
                CHECK(::pipe(fds) == 0);
                const pid_t child = ::fork();
                CHECK(child >= 0);
                if (child == 0) {
                    ::close(fds[0]);
                    Child(path, sharded_wal, stage.name, fds[1]);
                }
                ::close(fds[1]);
                int status = 0;
                pid_t waited = 0;
                do {
                    waited = ::waitpid(child, &status, 0);
                } while (waited < 0 && errno == EINTR);
                CHECK(waited == child);
                CHECK(WIFEXITED(status));
                CHECK(WEXITSTATUS(status) == kCrashExit);
                const auto acks = ReadAcks(fds[0]);
                ::close(fds[0]);
                Verify(path, sharded_wal, acks, stage.name);
                ++crashes;
            }
        }
    }
    CHECK(crashes == kStages.size() * 3 * 2);
    std::cout << "flush_crash_test: " << crashes
              << " background-flush crashes recovered correctly\n";
    return 0;
}
