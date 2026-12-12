// Single-thread decode throughput of a long SSTable-resident range scan.
// decode_scan DB points repeats : builds DB if absent, then reports ns/point.
#include "tsdb.h"
#include "bench_util.h"
#include <iostream>
#include <stdexcept>
#include <vector>

static void ok(tsdb::Status s) { if (!s.ok) throw std::runtime_error(s.message); }

int main(int argc, char** argv) try {
    if (argc != 4) throw std::runtime_error("usage: decode_scan DB points repeats");
    const std::filesystem::path path = argv[1];
    const uint64_t n = std::stoull(argv[2]); const int reps = std::stoi(argv[3]);
    tsdb::Options o; o.enable_background_compaction = false; o.enable_background_gc = false;
    o.memtable_max_points = 1000000;
    tsdb::Status st;
    if (!std::filesystem::exists(path)) {
        auto db = tsdb::Engine::Open(path, o, &st); ok(st);
        std::vector<tsdb::DataPoint> b; b.reserve(100000);
        for (uint64_t i = 0; i < n;) {
            b.clear();
            for (uint64_t k = 0; k < 100000 && i < n; ++k, ++i)
                for (uint64_t s = 0; s < 8; ++s) b.push_back({s, int64_t(i), double((i * 7 + s) % 1000) * 0.5});
            ok(db->WriteBatch(b));
        }
        ok(db->Flush()); ok(db->Close());
    }
    auto db = tsdb::Engine::Open(path, o, &st); ok(st);
    double checksum = 0; std::vector<double> ns;
    for (int r = -1; r < reps; ++r) {
        const auto t = bench::Clock::now(); uint64_t k = 0;
        for (uint64_t s = 0; s < 8; ++s) {
            std::unique_ptr<tsdb::Cursor> c;
            ok(db->Scan({s}, 0, int64_t(n), &c));
            while (auto p = c->NextPoint()) { checksum += p->value; ++k; }
        }
        const double e = bench::Seconds(bench::Clock::now() - t);
        if (k != n * 8) throw std::runtime_error("count mismatch");
        if (r >= 0) ns.push_back(e * 1e9 / double(k));
    }
    ok(db->Close());
    std::cout << "points=" << n * 8 << " ns_per_point_median=" << bench::Percentile(&ns, 0.5)
              << " ns_per_point_min=" << *std::min_element(ns.begin(), ns.end())
              << " checksum=" << checksum << '\n';
    return 0;
} catch (const std::exception& e) { std::cerr << e.what() << '\n'; return 1; }
