// Long-running capacity benchmark for the 800M + 400M acceptance workload.
// tsdb_capacity_bench INITIAL_POINTS GROWTH_POINTS DURATION_SECONDS PATH
//   [--series N] [--query-ids N] [--query-range N] [--query-repeats N]
#include "tsdb.h"
#include "bench_util.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <deque>
#include <iostream>
#include <iomanip>
#include <limits>
#include <map>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {
uint64_t Number(const char* text) {
    std::string value(text);
    if (value.empty() || value.find_first_not_of("0123456789") != std::string::npos)
        throw std::invalid_argument("expected a non-negative integer: " + value);
    return std::stoull(value);
}

struct Args {
    uint64_t initial{}, growth{}, seconds{}, series{10000}, query_ids{100};
    uint64_t query_range{100000}, query_repeats{3}, batch_points{16000};
    std::filesystem::path path;
};

Args Parse(int argc, char** argv) {
    if (argc < 5) throw std::invalid_argument(
        "usage: tsdb_capacity_bench INITIAL_POINTS GROWTH_POINTS DURATION_SECONDS PATH [options]");
    Args a{Number(argv[1]), Number(argv[2]), Number(argv[3]), 10000, 100,
           100000, 3, 16000, argv[4]};
    for (int i = 5; i < argc; ++i) {
        if (i + 1 >= argc) throw std::invalid_argument("missing option value");
        const uint64_t v = Number(argv[++i]);
        const std::string flag = argv[i - 1];
        if (flag == "--series") a.series = v;
        else if (flag == "--query-ids") a.query_ids = v;
        else if (flag == "--query-range") a.query_range = v;
        else if (flag == "--query-repeats") a.query_repeats = v;
        else if (flag == "--batch-points") a.batch_points = v;
        else throw std::invalid_argument("unknown option: " + flag);
    }
    if (!a.initial || !a.growth || !a.seconds || !a.series || !a.query_ids ||
        a.query_ids > a.series || !a.query_range || !a.query_repeats ||
        a.query_repeats > 1000 || !a.batch_points ||
        a.initial > UINT64_MAX - a.growth ||
        a.query_range > UINT64_MAX / a.query_ids ||
        (a.initial + a.growth) / a.series +
            ((a.initial + a.growth) % a.series != 0) > static_cast<uint64_t>(INT64_MAX) ||
        a.seconds > static_cast<uint64_t>(INT64_MAX) / 1000000000ULL)
        throw std::invalid_argument("invalid or out-of-range workload size");
    return a;
}

template <class O> void ConfigureBulk(O& options) {
    if constexpr (requires { options.unlocked_flush; }) options.unlocked_flush = true;
}
template <class O> unsigned BulkMode(const O& options) {
    if constexpr (requires { options.unlocked_flush; }) return options.unlocked_flush;
    else return 0;
}
int Run(const Args& a) {
    if (std::filesystem::exists(a.path))
        throw std::runtime_error("database path already exists; refusing to overwrite it");
    tsdb::Status status;
    tsdb::Options options{.shard_count = 4, .memtable_max_points = 200000};
    ConfigureBulk(options);
    auto db = tsdb::Engine::Open(a.path, options, &status);
    if (!status.ok || !db) throw std::runtime_error("open: " + status.message);

    std::vector<int64_t> clocks(a.series, 0);
    std::vector<tsdb::DataPoint> batch;
    batch.reserve(a.batch_points);
    std::vector<double> batch_rates;
    std::map<int64_t, uint64_t> points_by_second;
    uint64_t written = 0;
    const auto import_started = bench::Clock::now();
    while (written < a.initial) {
        batch.clear();
        const size_t n = static_cast<size_t>(std::min<uint64_t>(a.batch_points, a.initial - written));
        for (size_t i = 0; i < n; ++i) {
            const uint64_t id = written % a.series;
            batch.push_back({id, clocks[id]++, static_cast<double>(written % 97)});
            ++written;
        }
        const auto t = bench::Clock::now();
        status = db->WriteBatch(batch);
        const double elapsed = bench::Seconds(bench::Clock::now() - t);
        if (!status.ok) throw std::runtime_error("initial import: " + status.message);
        batch_rates.push_back(n / std::max(elapsed, 1e-9));
        const auto second = std::chrono::duration_cast<std::chrono::seconds>(
            bench::Clock::now() - import_started).count();
        points_by_second[second] += n;
    }
    const double import_seconds = bench::Seconds(bench::Clock::now() - import_started);
    const auto peak_batch = *std::max_element(batch_rates.begin(), batch_rates.end());
    uint64_t peak_one_second = 0;
    const auto complete_seconds = static_cast<int64_t>(import_seconds);
    for (const auto& [second, count] : points_by_second)
        if (second < complete_seconds) peak_one_second = std::max(peak_one_second, count);

    std::cout << std::setprecision(17)
              << "CHECKPOINT stage_initial_points=" << written
              << " stage_initial_seconds=" << import_seconds << std::endl;
    const uint64_t growth_begin = written;
    const auto growth_started = bench::Clock::now();
    const auto deadline = growth_started + std::chrono::seconds(a.seconds);
    uint64_t growth_written = 0;
    while (growth_written < a.growth) {
        batch.clear();
        const size_t n = static_cast<size_t>(std::min<uint64_t>(a.batch_points, a.growth - growth_written));
        for (size_t i = 0; i < n; ++i) {
            const uint64_t id = (growth_begin + growth_written) % a.series;
            batch.push_back({id, clocks[id]++, static_cast<double>((growth_begin + growth_written) % 97)});
            ++growth_written;
        }
        status = db->WriteBatch(batch);
        if (!status.ok) throw std::runtime_error("growth import: " + status.message);
        const auto progress = std::chrono::duration<double>(
            static_cast<double>(a.seconds) * growth_written / a.growth);
        const auto expected = growth_started +
            std::chrono::duration_cast<bench::Clock::duration>(progress);
        std::this_thread::sleep_until(expected);
    }
    std::this_thread::sleep_until(deadline);
    const double growth_seconds = bench::Seconds(bench::Clock::now() - growth_started);
    const bool growth_valid = growth_written == a.growth &&
        growth_seconds + 0.5 >= a.seconds && growth_seconds <= a.seconds + 0.5;
    std::cout << "CHECKPOINT stage_growth_points=" << growth_written
              << " stage_growth_seconds=" << growth_seconds
              << " stage_growth_target_seconds=" << a.seconds
              << " stage_growth_within_tolerance=" << static_cast<int>(growth_valid)
              << std::endl;
    // Preserve the unchanged timing gate, but finish data/query validation so a
    // timing failure does not erase every measurement or mask data integrity.
    if (!growth_valid) std::cerr << "growth timing/count gate failed; continuing diagnostic validation\n";

    status = db->Flush();
    if (!status.ok) throw std::runtime_error("final flush: " + status.message);
    std::vector<double> query_us;
    uint64_t query_points = 0;
    for (uint64_t repeat = 0; repeat < a.query_repeats; ++repeat) {
        std::vector<uint64_t> ids;
        ids.reserve(a.query_ids);
        for (uint64_t id = 0; id < a.query_ids; ++id) ids.push_back(id);
        uint64_t available = std::numeric_limits<uint64_t>::max();
        for (uint64_t id = 0; id < a.query_ids; ++id)
            available = std::min<uint64_t>(available, clocks[id]);
        if (available < a.query_range)
            throw std::runtime_error("selected series do not contain the requested query range");
        const int64_t end = static_cast<int64_t>(available);
        const int64_t start = std::max<int64_t>(0, end - static_cast<int64_t>(a.query_range));
        std::unique_ptr<tsdb::Cursor> cursor;
        const auto t = bench::Clock::now();
        status = db->Scan(ids, start, end, &cursor);
        if (!status.ok || !cursor) throw std::runtime_error("query: " + status.message);
        uint64_t count = 0;
        while (cursor->NextPoint()) ++count;
        query_us.push_back(bench::Seconds(bench::Clock::now() - t) * 1e6);
        if (repeat == 0) query_points = count;
        else if (count != query_points) throw std::runtime_error("query result count changed between repeats");
    }
    if (query_points != a.query_ids * a.query_range)
        throw std::runtime_error("range query did not return the expected number of points");
    const auto p50 = bench::Percentile(&query_us, 0.50);
    const auto p95 = bench::Percentile(&query_us, 0.95);
    const auto p99 = bench::Percentile(&query_us, 0.99);
    const auto disk = bench::DirectoryBytes(a.path);
    const auto rss = bench::PeakRssBytes();
    if (!db->Close().ok) throw std::runtime_error("close failed");
    std::cout << "capacity_driver_version=3 growth_within_requested_duration="
              << static_cast<int>(growth_valid) << " bulk_unlocked_flush=" << BulkMode(options) << " initial_points=" << a.initial << " initial_seconds=" << import_seconds
              << " initial_points_per_second=" << static_cast<double>(a.initial) / import_seconds
              << " peak_batch_points_per_second=" << peak_batch
              << " peak_one_second_points_per_second=" << peak_one_second
              << " growth_points=" << growth_written << " growth_seconds=" << growth_seconds
              << " growth_points_per_second=" << growth_written / growth_seconds
              << " total_points=" << (a.initial + growth_written)
              << " query_ids=" << a.query_ids << " query_range_timestamps=" << a.query_range
              << " query_repeats=" << a.query_repeats << " query_points=" << query_points
              << " query_p50_us=" << p50 << " query_p95_us=" << p95 << " query_p99_us=" << p99
              << " rss_bytes=" << rss << " disk_bytes=" << disk << '\n';
    return growth_valid ? 0 : 2;
}
}  // namespace

int main(int argc, char** argv) {
    try { return Run(Parse(argc, argv)); }
    catch (const std::exception& e) { std::cerr << e.what() << '\n'; return 2; }
}
