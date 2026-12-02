#include "tsdb.h"
#include "bench_util.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <filesystem>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <vector>

#include <unistd.h>

namespace {

uint64_t Positive(const char* text) {
    const std::string value(text);
    if (value.empty() ||
        value.find_first_not_of("0123456789") != std::string::npos) {
        throw std::invalid_argument("arguments must be positive integers");
    }
    const auto parsed = std::stoull(value);
    if (!parsed) throw std::invalid_argument("arguments must be positive integers");
    return parsed;
}

void Require(tsdb::Status status) {
    if (!status.ok) throw std::runtime_error(status.message);
}

class TemporaryDatabase {
public:
    TemporaryDatabase() {
        auto pattern = (std::filesystem::temp_directory_path() /
                        "tsdb-aggregate-bench-XXXXXX").string();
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

struct Operation {
    const char* name;
    tsdb::AggregateOp value;
};

void Validate(const tsdb::AggregateResult& result, uint64_t ordinal,
              uint64_t points_per_series, uint64_t series_count,
              uint64_t window, tsdb::AggregateOp operation) {
    const uint64_t buckets_per_series = 1 + (points_per_series - 1) / window;
    const uint64_t bucket_index = ordinal / series_count;
    const uint64_t series_id = ordinal % series_count;
    const uint64_t bucket_start = bucket_index * window;
    const uint64_t bucket_count =
        std::min(window, points_per_series - bucket_start);
    const uint64_t bucket_last = bucket_start + bucket_count - 1;
    if (bucket_index >= buckets_per_series ||
        result.series_id != series_id ||
        result.bucket_start != static_cast<int64_t>(bucket_start) ||
        result.bucket_end != static_cast<int64_t>(bucket_start + bucket_count) ||
        result.count != bucket_count) {
        throw std::runtime_error("aggregate bucket/order/count mismatch");
    }

    const double first_value = static_cast<double>(series_id + bucket_start);
    const double last_value = static_cast<double>(series_id + bucket_last);
    double expected = 0;
    switch (operation) {
        case tsdb::AggregateOp::Count:
            expected = static_cast<double>(bucket_count);
            break;
        case tsdb::AggregateOp::Sum:
            expected = bucket_count * (first_value + last_value) / 2.0;
            break;
        case tsdb::AggregateOp::Min:
            expected = first_value;
            break;
        case tsdb::AggregateOp::Max:
            expected = last_value;
            break;
        case tsdb::AggregateOp::Avg:
            expected = (first_value + last_value) / 2.0;
            break;
    }
    const double tolerance = 1e-10 * std::max(1.0, std::abs(expected));
    if (std::abs(result.result - expected) > tolerance) {
        throw std::runtime_error("aggregate value mismatch");
    }
}

int Run(int argc, char** argv) {
    if (argc != 5) {
        throw std::invalid_argument(
            "usage: tsdb_aggregate_bench points-per-series series-count window-ms repeats");
    }
    const uint64_t points_per_series = Positive(argv[1]);
    const uint64_t series_count = Positive(argv[2]);
    const uint64_t window = Positive(argv[3]);
    const uint64_t repeats = Positive(argv[4]);
    if (points_per_series > static_cast<uint64_t>(
                                std::numeric_limits<int64_t>::max()) ||
        window > static_cast<uint64_t>(
                     std::numeric_limits<int64_t>::max()) ||
        points_per_series > std::numeric_limits<uint64_t>::max() / series_count) {
        throw std::invalid_argument("dataset exceeds supported range");
    }

    TemporaryDatabase database;
    tsdb::Options options;
    options.memtable_max_points = 100000;
    tsdb::Status status;
    auto engine = tsdb::Engine::Open(database.path(), options, &status);
    if (!status.ok || !engine) throw std::runtime_error(status.message);

    std::vector<tsdb::DataPoint> batch;
    batch.reserve(1000);
    for (uint64_t series = 0; series < series_count; ++series) {
        for (uint64_t first = 0; first < points_per_series;) {
            batch.clear();
            const uint64_t count = std::min<uint64_t>(
                batch.capacity(), points_per_series - first);
            for (uint64_t i = 0; i < count; ++i) {
                const uint64_t timestamp = first + i;
                batch.push_back({series, static_cast<int64_t>(timestamp),
                                 static_cast<double>(series + timestamp)});
            }
            Require(engine->WriteBatch(batch));
            first += count;
        }
    }
    Require(engine->Flush());

    const std::array<Operation, 5> operations{{
        {"count", tsdb::AggregateOp::Count},
        {"sum", tsdb::AggregateOp::Sum},
        {"min", tsdb::AggregateOp::Min},
        {"max", tsdb::AggregateOp::Max},
        {"avg", tsdb::AggregateOp::Avg},
    }};
    std::vector<uint64_t> series_ids;
    series_ids.reserve(static_cast<size_t>(series_count));
    for (uint64_t series = 0; series < series_count; ++series) {
        series_ids.push_back(series);
    }
    const uint64_t expected_results =
        (1 + (points_per_series - 1) / window) * series_count;
    for (const auto& operation : operations) {
        std::vector<double> elapsed;
        elapsed.reserve(static_cast<size_t>(repeats));
        for (uint64_t repeat = 0; repeat < repeats; ++repeat) {
            const auto started = bench::Clock::now();
            std::unique_ptr<tsdb::Cursor> cursor;
            Require(engine->Aggregate(series_ids, 0,
                static_cast<int64_t>(points_per_series),
                static_cast<int64_t>(window), operation.value, &cursor));
            uint64_t count = 0;
            while (const auto result = cursor->NextAggregate()) {
                if (count >= expected_results) {
                    throw std::runtime_error("too many aggregate results");
                }
                Validate(*result, count, points_per_series, series_count,
                         window, operation.value);
                ++count;
            }
            if (count != expected_results) {
                throw std::runtime_error("aggregate result count mismatch");
            }
            elapsed.push_back(bench::Seconds(bench::Clock::now() - started));
        }
        std::sort(elapsed.begin(), elapsed.end());
        std::cout << "operation=" << operation.name
                  << " points=" << points_per_series * series_count
                  << " series=" << series_count
                  << " window_ms=" << window
                  << " repeats=" << repeats
                  << " results_per_run=" << expected_results
                  << " median_seconds=" << bench::Percentile(&elapsed, 0.50)
                  << " min_seconds=" << elapsed.front()
                  << " max_seconds=" << elapsed.back()
                  << " results_per_second="
                  << expected_results / bench::Percentile(&elapsed, 0.50)
                  << " rss_bytes=" << bench::PeakRssBytes()
                  << " disk_bytes=" << bench::DirectoryBytes(database.path())
                  << '\n';
    }
    Require(engine->Close());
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
