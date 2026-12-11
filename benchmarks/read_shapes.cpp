// Read-only workload for the deterministic tsdb_bulk_bench fixture. Each run
// reopens the same closed database; no assertion about cold OS caches is made.
#include "tsdb.h"
#include "bench_util.h"
#include <iostream>
#include <iomanip>
#include <numeric>
#include <stdexcept>

using namespace tsdb;
using Clock = bench::Clock;
static void require(Status s) { if (!s.ok) throw std::runtime_error(s.message); }
static double us(Clock::time_point t) { return bench::Seconds(Clock::now() - t) * 1e6; }

int main(int argc, char** argv) try {
    if (argc != 4) throw std::runtime_error("usage: read_shapes DB total-points measured-repeats");
    const auto total = std::stoull(argv[2]);
    const int reps = std::stoi(argv[3]);
    if (total < 40000 || total > 1200000000 || reps < 1 || !std::filesystem::is_directory(argv[1]))
        throw std::runtime_error("invalid fixture");
    const int64_t ticks = total / 10000; // only complete timestamps in this query workload
    Options o; o.enable_background_compaction = false; o.enable_background_gc = false;
    Status status; auto db = Engine::Open(argv[1], o, &status); require(status);
    EngineStats stats; require(db->GetStats(&stats));
    std::cout << std::setprecision(12);
    for (const size_t n : {1, 100, 10000}) {
        std::vector<uint64_t> ids(n); std::iota(ids.begin(), ids.end(), 0);
        for (bool wide : {false, true}) for (bool early : {false, true}) {
            const int64_t start = wide ? 0 : ticks - 3;
            const size_t expected = early ? 1 : (ticks-start)*n;
            for (int r = -1; r < reps; ++r) {
                std::unique_ptr<Cursor> c; auto begin = Clock::now();
                require(db->Scan(ids, start, ticks, &c));
                double first = 0; size_t k = 0;
                while (auto p = c->NextPoint()) {
                    if (!k) first = us(begin);
                    const uint64_t id = k % n; const int64_t ts = start + k / n;
                    if (p->series_id != id || p->timestamp_ms != ts || p->value != double((ts*10000+id)%97))
                        throw std::runtime_error("scan value/order mismatch");
                    ++k; if (early) break;
                }
                c->Close(); const double elapsed = us(begin);
                if (k != expected) throw std::runtime_error("scan cardinality mismatch");
                if (r >= 0) std::cout << "shape=scan ids=" << n << " wide=" << wide << " early=" << early
                    << " rep=" << r << " rows=" << k << " first_us=" << first << " total_us=" << elapsed
                    << " live_sst=" << stats.live_sstable_count << " rss_bytes=" << bench::PeakRssBytes() << '\n';
            }
        }
    }
    require(db->Close()); return 0;
} catch (const std::exception& e) { std::cerr << e.what() << '\n'; return 1; }
