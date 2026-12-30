// Post-run audit of capacity.cpp's deterministic data, without new writes.
// Usage: capacity_audit DB [query_repeats=100]
#include "tsdb.h"
#include "bench_util.h"
#include <fstream>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <vector>

int main(int argc, char** argv) {
    try {
        if (argc < 2 || argc > 3) throw std::runtime_error("usage: capacity_audit DB [repeats]");
        const uint64_t repeats = argc == 3 ? std::stoull(argv[2]) : 100;
        if (repeats < 100 || repeats > 10000) throw std::runtime_error("repeats must be 100..10000");
        tsdb::Status status;
        tsdb::Options options;
        options.shard_count = 4;
        options.memtable_max_points = 100000;
        options.enable_background_compaction = false;
        const auto opened = bench::Clock::now();
        auto db = tsdb::Engine::Open(argv[1], options, &status);
        if (!status.ok || !db) throw std::runtime_error("open failed: " + status.message);
        const double open_seconds = bench::Seconds(bench::Clock::now() - opened);
        const auto verify_started = bench::Clock::now();
        uint64_t total = 0;
        for (uint64_t id = 0; id < 10000; ++id) {
            std::unique_ptr<tsdb::Cursor> cursor;
            status = db->Scan({id}, std::numeric_limits<int64_t>::min(),
                              std::numeric_limits<int64_t>::max(), &cursor);
            if (!status.ok || !cursor) throw std::runtime_error("verification scan failed");
            uint64_t count = 0;
            while (const auto point = cursor->NextPoint()) {
                const double expected = static_cast<double>((count * 10000 + id) % 97);
                if (point->series_id != id || point->timestamp_ms != static_cast<int64_t>(count) ||
                    point->value != expected) throw std::runtime_error("capacity data mismatch");
                ++count;
            }
            if (count != 120000) throw std::runtime_error("series count mismatch");
            total += count;
            if ((id + 1) % 1000 == 0) std::cerr << "Verified series " << id + 1 << '\n';
        }
        if (total != 1200000000) throw std::runtime_error("total count mismatch");
        const double verification_seconds = bench::Seconds(bench::Clock::now() - verify_started);
        std::vector<uint64_t> ids;
        for (uint64_t id = 0; id < 100; ++id) ids.push_back(id);
        // Separate checksum workload: original count-only timings are retained.
        uint64_t expected_hash = 1469598103934665603ULL;
        for (uint64_t timestamp = 20000; timestamp < 120000; ++timestamp) {
            for (uint64_t id = 0; id < 100; ++id) {
                const double value = static_cast<double>((timestamp * 10000 + id) % 97);
                uint64_t bits; std::memcpy(&bits, &value, sizeof(bits));
                expected_hash = (expected_hash ^ bits) * 1099511628211ULL;
            }
        }
        std::vector<double> durations;
        std::cout << std::setprecision(17);
        for (uint64_t round = 0; round < repeats; ++round) {
            std::unique_ptr<tsdb::Cursor> cursor;
            const auto start = bench::Clock::now();
            status = db->Scan(ids, 20000, 120000, &cursor);
            if (!status.ok || !cursor) throw std::runtime_error("timed scan failed");
            uint64_t count = 0, hash = 1469598103934665603ULL;
            while (auto point = cursor->NextPoint()) {
                if (point->timestamp_ms != static_cast<int64_t>(20000 + count / 100) || point->series_id != count % 100)
                    throw std::runtime_error("timed query ordering mismatch");
                uint64_t bits; std::memcpy(&bits, &point->value, sizeof(bits));
                hash = (hash ^ bits) * 1099511628211ULL;
                ++count;
            }
            const double us = bench::Seconds(bench::Clock::now() - start) * 1e6;
            if (count != 10000000 || hash != expected_hash) throw std::runtime_error("timed query count/checksum mismatch");
            durations.push_back(us);
            std::cout << "QUERY " << round + 1 << ' ' << us << ' ' << count << ' ' << hash << std::endl;
        }
        const double p50 = bench::Percentile(&durations, .50);
        const double p95 = bench::Percentile(&durations, .95);
        const double p99 = bench::Percentile(&durations, .99);
        const auto rss = bench::PeakRssBytes();
        status = db->Close();
        if (!status.ok) throw std::runtime_error("close failed");
        std::cout << "RESULT verified_points=" << total << " open_seconds=" << open_seconds
                  << " verification_seconds=" << verification_seconds << " query_repeats=" << repeats
                  << " query_points=10000000 query_p50_us=" << p50 << " query_p95_us=" << p95
                  << " query_p99_us=" << p99 << " rss_bytes=" << rss
                  << " checksum=wordwise_xor_multiply_u64_double_bits_and_order_check expected_checksum=" << expected_hash
                  << " cache_state=after_full_verification" << std::endl;
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 2;
    }
}
