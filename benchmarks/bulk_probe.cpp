// Canonical bulk diagnostic. Timing includes generation, synchronous WriteBatch,
// Flush, settle observation and Close. Sample-file output follows timed work.
#include "tsdb.h"
#include "bench_util.h"
#include <algorithm>
#include <chrono>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <map>
#include <stdexcept>
#include <thread>
#include <vector>

void Good(tsdb::Status status) {
    if (!status.ok) throw std::runtime_error(status.message);
}
uint64_t Number(const char* text) {
    const std::string value(text);
    if (value.empty() || value.find_first_not_of("0123456789") != std::string::npos)
        throw std::runtime_error("expected a nonnegative integer");
    return std::stoull(value);
}
template<class O> void ConfigureBulk(O& options) {
    if constexpr (requires { options.unlocked_flush; }) options.unlocked_flush = true;
}
template<class O> unsigned BulkMode(const O& options) {
    if constexpr (requires { options.unlocked_flush; }) return options.unlocked_flush;
    else return 0;
}
struct Sample {
    uint64_t points;
    int64_t completed_second;
    double write_seconds;
};

int main(int argc, char** argv) try {
    if (argc != 5) throw std::runtime_error("usage: bulk_probe write|verify fresh-path points batch");
    const std::string mode = argv[1];
    const std::filesystem::path path = argv[2];
    const uint64_t count = Number(argv[3]), batch = Number(argv[4]);
    if (!count || count > 1200000000 || !batch || batch > 100000)
        throw std::runtime_error("invalid scope");
    if (mode != "write" && mode != "verify") throw std::runtime_error("invalid mode");
    const std::filesystem::path samples_path = path.string() + ".write-samples.csv";
    if (mode == "write" && (std::filesystem::exists(path) || std::filesystem::exists(samples_path)))
        throw std::runtime_error("fresh database and sample-file paths required");
    if (mode == "verify" && !std::filesystem::is_directory(path))
        throw std::runtime_error("verification database does not exist");
    tsdb::Options options;
    options.shard_count = 4;
    options.memtable_max_points = 200000;
    if (mode == "verify") {
        options.enable_background_compaction = false;
        options.enable_background_gc = false;
    } else ConfigureBulk(options);
    tsdb::Status status;
    const auto opening = bench::Clock::now();
    auto db = tsdb::Engine::Open(path, options, &status);
    Good(status);
    if (!db) throw std::runtime_error("null engine");
    const double open_seconds = bench::Seconds(bench::Clock::now() - opening);
    std::cout << std::setprecision(17);
    if (mode == "verify") {
        const auto start = bench::Clock::now();
        uint64_t total = 0;
        for (uint64_t id = 0; id < 10000; ++id) {
            std::unique_ptr<tsdb::Cursor> cursor;
            Good(db->Scan({id}, std::numeric_limits<int64_t>::min(),
                          std::numeric_limits<int64_t>::max(), &cursor));
            uint64_t ordinal = 0;
            while (auto point = cursor->NextPoint()) {
                if (point->series_id != id || point->timestamp_ms != static_cast<int64_t>(ordinal) ||
                    point->value != static_cast<double>((ordinal * 10000 + id) % 97))
                    throw std::runtime_error("bulk value/order mismatch");
                ++ordinal;
            }
            if (ordinal != count / 10000 + (id < count % 10000))
                throw std::runtime_error("bulk series count mismatch");
            total += ordinal;
        }
        if (total != count) throw std::runtime_error("bulk total mismatch");
        Good(db->Close());
        std::cout << "RESULT verified_points=" << total << " open_seconds=" << open_seconds
                  << " verification_seconds=" << bench::Seconds(bench::Clock::now() - start) << '\n';
        return 0;
    }
    const auto start = bench::Clock::now();
    std::vector<tsdb::DataPoint> points;
    points.reserve(batch);
    std::vector<Sample> samples;
    samples.reserve((count + batch - 1) / batch);
    std::map<int64_t, uint64_t> bins;
    uint64_t written = 0;
    double peak_batch = 0;
    while (written < count) {
        points.clear();
        const uint64_t n = std::min(batch, count - written);
        for (uint64_t i = 0; i < n; ++i) {
            const uint64_t index = written + i;
            points.push_back({index % 10000, static_cast<int64_t>(index / 10000),
                              static_cast<double>(index % 97)});
        }
        const auto begin = bench::Clock::now();
        Good(db->WriteBatch(points));
        const double seconds = bench::Seconds(bench::Clock::now() - begin);
        peak_batch = std::max(peak_batch, n / std::max(seconds, 1e-9));
        written += n;
        const auto second = std::chrono::duration_cast<std::chrono::seconds>(
            bench::Clock::now() - start).count();
        bins[second] += n;
        samples.push_back({n, second, seconds});
    }
    const double loop_seconds = bench::Seconds(bench::Clock::now() - start);
    std::cout << "CHECKPOINT points=" << written << " loop_seconds=" << loop_seconds << std::endl;
    const auto draining = bench::Clock::now();
    Good(db->Flush());
    unsigned stable = 0;
    uint64_t previous_compactions = ~uint64_t(0), previous_files = ~uint64_t(0);
    while (stable < 5) {
        tsdb::EngineStats stats;
        Good(db->GetStats(&stats));
        if (stats.compaction_count == previous_compactions && stats.sstable_count == previous_files) ++stable;
        else {
            stable = 0;
            previous_compactions = stats.compaction_count;
            previous_files = stats.sstable_count;
        }
        if (bench::Seconds(bench::Clock::now() - draining) > 900)
            throw std::runtime_error("bulk drain did not settle");
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    tsdb::EngineStats final_stats;
    Good(db->GetStats(&final_stats));
    Good(db->Close());
    const double drain_seconds = bench::Seconds(bench::Clock::now() - draining);
    const double total_seconds = bench::Seconds(bench::Clock::now() - start);
    uint64_t complete_peak = 0;
    for (auto [second, n] : bins)
        if (second < static_cast<int64_t>(loop_seconds)) complete_peak = std::max(complete_peak, n);
    std::vector<double> latency_us;
    latency_us.reserve(samples.size());
    std::ofstream output(samples_path);
    if (!output) throw std::runtime_error("cannot create batch sample file");
    output << std::setprecision(17) << "batch_points,completion_second,write_seconds\n";
    for (const auto& sample : samples) {
        output << sample.points << ',' << sample.completed_second << ',' << sample.write_seconds << '\n';
        latency_us.push_back(sample.write_seconds * 1e6);
    }
    output.close();
    if (!output) throw std::runtime_error("batch sample file write failed");
    const double p50 = bench::Percentile(&latency_us, .50);
    const double p95 = bench::Percentile(&latency_us, .95);
    const double p99 = bench::Percentile(&latency_us, .99);
    const double maximum = *std::max_element(latency_us.begin(), latency_us.end());
    std::cout << "RESULT points=" << written << " bulk_unlocked_flush=" << BulkMode(options)
              << " batch_points=" << batch << " loop_seconds=" << loop_seconds
              << " drain_seconds=" << drain_seconds << " total_seconds_including_drain=" << total_seconds
              << " points_per_second=" << count / total_seconds
              << " highest_complete_second_points=" << complete_peak
              << " peak_single_batch_points_per_second=" << peak_batch
              << " write_p50_us=" << p50 << " write_p95_us=" << p95 << " write_p99_us=" << p99
              << " write_max_us=" << maximum << " write_samples=" << samples.size()
              << " rss_bytes=" << bench::PeakRssBytes()
              << " preclose_wal_syncs=" << final_stats.wal_syncs
              << " preclose_visible_commits=" << final_stats.visible_version
              << " preclose_wal_bytes_written=" << final_stats.wal_bytes_written
              << " preclose_flush_count=" << final_stats.flush_count
              << " preclose_compaction_count=" << final_stats.compaction_count
              << " preclose_wal_sync_ns=" << final_stats.wal_sync_ns
              << " preclose_flush_ns=" << final_stats.flush_ns
              << " preclose_compaction_ns=" << final_stats.compaction_ns
              << " drain_scope=Flush_settle_observation_Close sample_file_output_after_timing=1\n";
    return 0;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 2;
}
