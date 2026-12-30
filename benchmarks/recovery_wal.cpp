#include "tsdb.h"
#include "bench_util.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <vector>

#include <sys/wait.h>
#include <unistd.h>

namespace {

uint64_t Positive(const char* text) {
    const std::string value(text);
    if (value.empty() ||
        value.find_first_not_of("0123456789") != std::string::npos) {
        throw std::invalid_argument("points must be a positive integer");
    }
    const auto parsed = std::stoull(value);
    if (!parsed) throw std::invalid_argument("points must be a positive integer");
    return parsed;
}

void Require(tsdb::Status status) {
    if (!status.ok) throw std::runtime_error(status.message);
}

class TemporaryDatabase {
public:
    TemporaryDatabase() {
        auto pattern = (std::filesystem::temp_directory_path() /
                        "tsdb-wal-recovery-bench-XXXXXX").string();
        std::vector<char> writable(pattern.begin(), pattern.end());
        writable.push_back('\0');
        const char* created = ::mkdtemp(writable.data());
        if (!created) throw std::runtime_error("cannot create temporary database");
        path_ = created;
    }

    ~TemporaryDatabase() {
        std::error_code error;
        std::filesystem::remove_all(path_, error);
    }

    const std::filesystem::path& path() const { return path_; }

private:
    std::filesystem::path path_;
};

uint64_t DirectoryBytes(const std::filesystem::path& path) {
    uint64_t bytes = 0;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(path)) {
        if (!entry.is_regular_file()) continue;
        bytes += std::filesystem::file_size(entry.path());
    }
    return bytes;
}

int CrashWriter(const std::filesystem::path& path, uint64_t point_count) {
    constexpr uint64_t kBatchPoints = 1000;
    tsdb::Options options;
    options.memtable_max_points = static_cast<size_t>(point_count + 1);
    options.max_memtable_bytes = std::max<size_t>(
        options.max_memtable_bytes,
        static_cast<size_t>(point_count) *
            (sizeof(tsdb::DataPoint) + sizeof(tsdb::CommitVersion)) + 4096);
    options.enable_background_compaction = false;
    tsdb::Status status;
    auto engine = tsdb::Engine::Open(path, options, &status);
    if (!status.ok || !engine) return 20;

    std::vector<tsdb::DataPoint> batch;
    batch.reserve(kBatchPoints);
    for (uint64_t first = 0; first < point_count;) {
        batch.clear();
        const uint64_t count =
            std::min(kBatchPoints, point_count - first);
        for (uint64_t i = 0; i < count; ++i) {
            const uint64_t timestamp = first + i;
            batch.push_back({1, static_cast<int64_t>(timestamp),
                             static_cast<double>(timestamp % 97)});
        }
        status = engine->WriteBatch(batch);
        if (!status.ok) return 21;
        first += count;
    }
    _exit(0);
}

int Run(int argc, char** argv) {
    if (argc != 2) {
        throw std::invalid_argument("usage: tsdb_recovery_wal_bench points");
    }
    const uint64_t point_count = Positive(argv[1]);
    if (point_count > static_cast<uint64_t>(
                          std::numeric_limits<int64_t>::max() - 1) ||
        point_count > (std::numeric_limits<size_t>::max() - 4096) /
                          (sizeof(tsdb::DataPoint) +
                           sizeof(tsdb::CommitVersion))) {
        throw std::invalid_argument("point count exceeds supported range");
    }

    TemporaryDatabase database;
    const pid_t child = ::fork();
    if (child < 0) throw std::runtime_error("fork failed");
    if (child == 0) _exit(CrashWriter(database.path(), point_count));
    int child_status = 0;
    while (::waitpid(child, &child_status, 0) < 0) {
        if (errno == EINTR) continue;
        throw std::runtime_error("waitpid failed");
    }
    if (!WIFEXITED(child_status) || WEXITSTATUS(child_status) != 0) {
        throw std::runtime_error("WAL writer child failed");
    }

    const uint64_t wal_bytes = DirectoryBytes(database.path() / "wal");
    const auto recovery_started = bench::Clock::now();
    tsdb::Options options;
    options.memtable_max_points = static_cast<size_t>(point_count + 1);
    options.enable_background_compaction = false;
    tsdb::Status status;
    auto engine = tsdb::Engine::Open(database.path(), options, &status);
    const double open_seconds =
        bench::Seconds(bench::Clock::now() - recovery_started);
    if (!status.ok || !engine) throw std::runtime_error(status.message);
    tsdb::EngineStats stats;
    Require(engine->GetStats(&stats));

    std::unique_ptr<tsdb::Cursor> cursor;
    Require(engine->Scan({1}, 0, static_cast<int64_t>(point_count), &cursor));
    uint64_t recovered = 0;
    while (const auto point = cursor->NextPoint()) {
        if (point->series_id != 1 ||
            point->timestamp_ms != static_cast<int64_t>(recovered) ||
            point->value != static_cast<double>(recovered % 97)) {
            throw std::runtime_error("recovered point mismatch");
        }
        ++recovered;
    }
    if (recovered != point_count) {
        throw std::runtime_error("recovered point count mismatch");
    }
    const double total_recovery_seconds =
        bench::Seconds(bench::Clock::now() - recovery_started);
    const uint64_t disk_bytes = DirectoryBytes(database.path());
    const uint64_t rss_bytes = bench::PeakRssBytes();
    Require(engine->Close());

    std::cout << "points=" << point_count
              << " wal_bytes=" << wal_bytes
              << " wal_bytes_replayed=" << stats.wal_bytes_replayed
              << " recovered_points=" << recovered
              << " open_seconds=" << open_seconds
              << " recovery_seconds=" << total_recovery_seconds
              << " rss_bytes=" << rss_bytes
              << " disk_bytes=" << disk_bytes << '\n';
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    try {
        return Run(argc, argv);
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
