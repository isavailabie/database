// Independent post-run oracle for the standard ingest + mixed workload.
// mixed_audit DB HOT(0/1) SEED_POINTS SERIES CUTOFF WRITE_START WRITTEN FINAL
#include "tsdb.h"
#include "bench_util.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <vector>

uint64_t Number(const char* text) {
    const std::string s(text);
    if (s.empty() || s.find_first_not_of("0123456789") != std::string::npos)
        throw std::runtime_error("expected nonnegative integer");
    return std::stoull(s);
}

uint64_t Draw(uint64_t& rng) {
    rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17;
    return rng;
}

int main(int argc, char** argv) {
    try {
        if (argc != 9) throw std::runtime_error("usage: mixed_audit DB HOT SEED SERIES CUTOFF START WRITTEN FINAL");
        const bool hot = Number(argv[2]) != 0;
        const uint64_t seed = Number(argv[3]), series = Number(argv[4]);
        const uint64_t cutoff = Number(argv[5]), write_start = Number(argv[6]);
        const uint64_t written = Number(argv[7]), expected_final = Number(argv[8]);
        if (!seed || series < 400 || series > 100000 || seed > 100000000 || cutoff >= write_start)
            throw std::runtime_error("unsupported oracle parameters");
        const size_t slots = series + (hot ? 8 : 0);
        std::vector<uint64_t> counts(slots), offsets(slots + 1), clocks(slots);
        auto slot_for = [&](uint64_t& rng) {
            const auto decision = Draw(rng);
            const bool is_hot = hot && decision % 10000 < 5000;
            const auto slot_draw = Draw(rng);
            return is_hot ? series + slot_draw % 8 : slot_draw % series;
        };
        uint64_t rng = 0x9e3779b97f4a7c15ULL;
        for (uint64_t i = 0; i < seed; ++i) ++counts[slot_for(rng)];
        for (size_t i = 0; i < slots; ++i) offsets[i + 1] = offsets[i] + counts[i];
        if (offsets.back() != seed || *std::max_element(counts.begin(), counts.end()) != write_start)
            throw std::runtime_error("seed distribution or write start mismatch");
        // Two bytes per original point; this is an offline oracle, outside timed runs.
        std::vector<uint16_t> values(seed);
        rng = 0x9e3779b97f4a7c15ULL;
        for (uint64_t i = 0; i < seed; ++i) {
            const auto slot = slot_for(rng);
            values[offsets[slot] + clocks[slot]++] = static_cast<uint16_t>(i % 1000);
        }
        tsdb::Options options;
        options.shard_count = 4;
        options.memtable_max_points = 100000;
        options.enable_background_compaction = false;
        tsdb::Status status;
        auto db = tsdb::Engine::Open(argv[1], options, &status);
        if (!status.ok || !db) throw std::runtime_error("oracle open failed: " + status.message);
        tsdb::EngineStats stats;
        status = db->GetStats(&stats);
        if (!status.ok || stats.expiration_cutoff != static_cast<int64_t>(cutoff))
            throw std::runtime_error("expiration cutoff mismatch");
        std::array<uint64_t, 4> writer_counts{};
        std::array<bool, 4> writer_seen{};
        const uint64_t stride = hot ? 2 : 100;
        uint64_t total = 0, appends = 0, history = 0;
        for (size_t slot = 0; slot < slots; ++slot) {
            const uint64_t id = slot < series ? 1000 + slot : slot - series;
            const bool writer_series = hot ? slot >= series : slot < 400;
            const uint64_t writer_slot = hot ? id : slot;
            uint64_t expected_history = std::min(cutoff, counts[slot]);
            uint64_t append_count = 0;
            std::unique_ptr<tsdb::Cursor> cursor;
            status = db->Scan({id}, std::numeric_limits<int64_t>::min(),
                              std::numeric_limits<int64_t>::max(), &cursor);
            if (!status.ok || !cursor) throw std::runtime_error("oracle scan failed");
            while (const auto point = cursor->NextPoint()) {
                if (point->series_id != id || point->timestamp_ms < 0)
                    throw std::runtime_error("oracle series or negative timestamp mismatch");
                const auto timestamp = static_cast<uint64_t>(point->timestamp_ms);
                if (timestamp < counts[slot]) {
                    if (timestamp != expected_history || point->value != values[offsets[slot] + timestamp])
                        throw std::runtime_error("historical point value, ordering or expiration mismatch");
                    ++expected_history; ++history;
                } else {
                    if (!writer_series || timestamp != write_start + writer_slot % stride + append_count * stride ||
                        point->value != static_cast<double>((timestamp - write_start) % 100))
                        throw std::runtime_error("appended point value or timestamp mismatch");
                    ++append_count; ++appends;
                }
                ++total;
            }
            if (expected_history != counts[slot]) throw std::runtime_error("missing historical points");
            if (writer_series) {
                const auto writer = writer_slot / stride;
                if (writer >= 4 || append_count % (100 / stride))
                    throw std::runtime_error("partial writer batch");
                if (writer_seen[writer] && writer_counts[writer] != append_count)
                    throw std::runtime_error("writer series disagree on batch count");
                writer_seen[writer] = true;
                writer_counts[writer] = append_count;
            }
        }
        if (total != expected_final || appends != written || total != history + appends)
            throw std::runtime_error("oracle final count mismatch");
        for (const auto count : writer_counts) if (!count) throw std::runtime_error("writer made no progress");
        status = db->Close();
        if (!status.ok) throw std::runtime_error("oracle close failed");
        std::cout << "verified_points=" << total << " verified_historical_points=" << history
                  << " verified_appended_points=" << appends << " cutoff=" << cutoff
                  << " writer0_points=" << writer_counts[0] * stride
                  << " writer1_points=" << writer_counts[1] * stride
                  << " writer2_points=" << writer_counts[2] * stride
                  << " writer3_points=" << writer_counts[3] * stride
                  << " rss_bytes=" << bench::PeakRssBytes() << std::endl;
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << std::endl;
        return 2;
    }
}
