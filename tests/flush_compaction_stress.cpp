#include <cstdlib>
#include <unistd.h>
// Concurrency stress: writers, readers, background Flush, Compaction and GC
// all run at the same time. The lock-free flush widened the window in which a
// flush and a compaction both build files outside the global mutex and then
// publish a Manifest, so this test exercises exactly that overlap and checks
// that the published file set and the visible data stay consistent.

#include "tsdb.h"

#include "check.h"

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <mutex>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {

constexpr uint64_t kSeriesPerWriter = 100;
constexpr uint64_t kTimestampsPerBatch = 4;
constexpr uint64_t kPointsPerBatch = kSeriesPerWriter * kTimestampsPerBatch;
constexpr int kWriterThreads = 4;
constexpr int kReaderThreads = 4;
constexpr double kSeconds = 45.0;
constexpr uint64_t kMaxPoints = 3'000'000;

struct TempRoot {
    std::filesystem::path path;
    TempRoot() {
        auto name = (std::filesystem::temp_directory_path() /
                     "tsdb-flush-compaction-XXXXXX").string();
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

tsdb::Options TestOptions() {
    tsdb::Options options;
    options.shard_count = 4;
    options.unlocked_flush = true;
    // Small MemTable and a low compaction threshold: both background paths run
    // continuously, so their unlocked phases overlap.
    options.memtable_max_points = 2048;
    options.enable_background_compaction = true;
    options.enable_background_gc = true;
    options.compaction_sstable_threshold = 2;
    return options;
}

double Value(uint64_t series, uint64_t timestamp) {
    return static_cast<double>(series * 100000 + timestamp) + 0.5;
}

uint64_t SeriesOf(int writer, uint64_t index) {
    return 1000 + static_cast<uint64_t>(writer) * kSeriesPerWriter + index;
}

void CheckDiskMatchesManifest(const std::filesystem::path& path) {
    std::set<std::string> on_disk;
    for (const auto& entry : std::filesystem::directory_iterator(path / "sst")) {
        if (entry.is_regular_file() && entry.path().extension() == ".sst") {
            on_disk.insert(entry.path().filename().string());
        }
    }
    std::ifstream in(path / "MANIFEST");
    CHECK(in.is_open());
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

}  // namespace

int main() {
    TempRoot root;
    const auto path = root.path / "db";
    tsdb::Status status;
    auto engine = tsdb::Engine::Open(path, TestOptions(), &status);
    CHECK(status.ok);
    CHECK(engine != nullptr);

    std::atomic<bool> stop{false};
    std::atomic<uint64_t> written{0};
    std::atomic<uint64_t> scans{0};
    std::atomic<uint64_t> scan_errors{0};
    std::atomic<uint64_t> write_errors{0};
    std::vector<std::vector<uint64_t>> expected(kWriterThreads,
                                                std::vector<uint64_t>(kSeriesPerWriter, 0));

    std::vector<std::thread> threads;
    for (int writer = 0; writer < kWriterThreads; ++writer) {
        threads.emplace_back([&, writer] {
            std::vector<tsdb::DataPoint> batch;
            batch.reserve(kPointsPerBatch);
            while (!stop.load()) {
                if (written.load() >= kMaxPoints) break;
                batch.clear();
                for (uint64_t series = 0; series < kSeriesPerWriter; ++series) {
                    const uint64_t id = SeriesOf(writer, series);
                    for (uint64_t offset = 0; offset < kTimestampsPerBatch; ++offset) {
                        const uint64_t timestamp = expected[writer][series]++;
                        batch.push_back(tsdb::DataPoint{
                            id, static_cast<int64_t>(timestamp),
                            Value(id, timestamp)});
                    }
                }
                if (!engine->WriteBatch(batch, nullptr).ok) {
                    ++write_errors;
                    return;
                }
                written += batch.size();
            }
        });
    }
    for (int reader = 0; reader < kReaderThreads; ++reader) {
        threads.emplace_back([&, reader] {
            uint64_t seed = 0x9e3779b97f4a7c15ULL * static_cast<uint64_t>(reader + 1);
            while (!stop.load()) {
                std::vector<uint64_t> ids;
                for (int i = 0; i < 10; ++i) {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    ids.push_back(1000 + seed % (kWriterThreads * kSeriesPerWriter));
                }
                std::unique_ptr<tsdb::Cursor> cursor;
                const auto scan_status = engine->Scan(ids, 0, 1'000'000, &cursor);
                if (!scan_status.ok || !cursor) {
                    ++scan_errors;
                    continue;
                }
                int64_t last_timestamp = -1;
                uint64_t last_series = 0;
                bool first = true;
                while (const auto point = cursor->NextPoint()) {
                    if (!first) {
                        const bool ordered =
                            point->timestamp_ms > last_timestamp ||
                            (point->timestamp_ms == last_timestamp &&
                             point->series_id >= last_series);
                        if (!ordered) ++scan_errors;
                    }
                    last_timestamp = point->timestamp_ms;
                    last_series = point->series_id;
                    first = false;
                }
                cursor->Close();
                ++scans;
            }
        });
    }

    const auto started = std::chrono::steady_clock::now();
    while (std::chrono::duration<double>(std::chrono::steady_clock::now() - started)
               .count() < kSeconds) {
        if (written.load() >= kMaxPoints) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    stop = true;
    for (auto& thread : threads) thread.join();
    CHECK(write_errors.load() == 0);
    CHECK(scan_errors.load() == 0);
    CHECK(written.load() > 0);
    CHECK(scans.load() > 0);

    CHECK(engine->Flush().ok);
    // Obsolete files removed by a compaction are reclaimed by GC, which the
    // background worker runs after a flush; run it explicitly so the disk set
    // matches the Manifest at a quiescent point. The disk check itself runs
    // after reopening, where Open also reclaims orphaned files.
    CHECK(engine->GarbageCollect().ok);
    tsdb::EngineStats stats;
    CHECK(engine->GetStats(&stats).ok);
    CHECK(stats.compaction_count > 0);
    CHECK(engine->Close().ok);

    // Reopen: every series must contain exactly the points that were written,
    // with no duplicates, no gaps and the expected values.
    auto reopened = tsdb::Engine::Open(path, TestOptions(), &status);
    CHECK(status.ok);
    CheckDiskMatchesManifest(path);
    uint64_t verified = 0;
    for (int writer = 0; writer < kWriterThreads; ++writer) {
        for (uint64_t series = 0; series < kSeriesPerWriter; ++series) {
            const uint64_t id = SeriesOf(writer, series);
            const uint64_t count = expected[writer][series];
            std::unique_ptr<tsdb::Cursor> cursor;
            CHECK(reopened->Scan({id}, 0, static_cast<int64_t>(count) + 1, &cursor).ok);
            uint64_t seen = 0;
            while (const auto point = cursor->NextPoint()) {
                CHECK(point->series_id == id);
                CHECK(point->timestamp_ms == static_cast<int64_t>(seen));
                CHECK(point->value == Value(id, seen));
                ++seen;
            }
            cursor->Close();
            CHECK(seen == count);
            verified += seen;
        }
    }
    CHECK(verified == written.load());
    CHECK(reopened->Close().ok);
    std::cout << "flush_compaction_stress: written=" << written.load()
              << " scans=" << scans.load() << " verified=" << verified
              << " sstables=" << stats.sstable_count
              << " flushes=" << stats.flush_count
              << " compactions=" << stats.compaction_count
              << " rss=" << stats.rss_bytes << "\n";
    return 0;
}
