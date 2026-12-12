#pragma once

#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

namespace tsdb {

struct DataPoint {
    uint64_t series_id{};
    int64_t timestamp_ms{};
    double value{};
};

using CommitVersion = uint64_t;

enum class AggregateOp { Count, Sum, Min, Max, Avg };

struct AggregateResult {
    uint64_t series_id{};
    int64_t bucket_start{};
    int64_t bucket_end{};
    // Numeric projection retained for compatibility. For Count, read count:
    // unlike double it remains exact above 2^53. All operations populate count.
    double result{};
    uint64_t count{};
};

struct Status {
    bool ok{true};
    std::string message;

    static Status Ok() { return {}; }
    static Status Error(std::string message) { return {false, std::move(message)}; }
};

class Cursor {
public:
    Cursor() = default;
    explicit Cursor(std::vector<DataPoint> points);
    explicit Cursor(std::function<std::optional<DataPoint>()> generator);
    explicit Cursor(std::function<std::optional<DataPoint>()> generator,
                    std::function<void()> close_callback);
    explicit Cursor(std::vector<AggregateResult> results);
    explicit Cursor(std::function<std::optional<AggregateResult>()> generator);

    std::optional<DataPoint> NextPoint();
    std::optional<AggregateResult> NextAggregate();
    void Close();
    ~Cursor();
    bool closed() const { return closed_; }

private:
    std::vector<DataPoint> points_;
    std::function<std::optional<DataPoint>()> point_generator_;
    std::function<void()> close_callback_;
    std::vector<AggregateResult> aggregates_;
    std::function<std::optional<AggregateResult>()> aggregate_generator_;
    size_t index_{0};
    bool aggregate_{false};
    bool closed_{false};
    bool close_callback_called_{false};
};

struct Options {
    size_t shard_count{4};
    size_t memtable_max_points{100000};
    size_t max_pending_batches{64};
    bool enable_background_compaction{true};
    size_t max_memtable_bytes{160 * 1024 * 1024};
    size_t cpu_budget{4};
    uint64_t hot_series_point_limit{10000000};
    size_t compaction_sstable_threshold{8};
    // Backpressure: pause writers when more than this many SSTables are live,
    // so the per-series index of a burst of flushes cannot blow the RSS budget.
    // Soft when no two same-shard/level files can be merged, to avoid an
    // irreducible file set blocking writes forever. 0 disables the limit.
    size_t max_live_sstables{256};
    bool enable_background_gc{true};
    // Directory for WAL segments; empty means <db>/wal. Pointing it at a
    // separate disk keeps WAL fsyncs from contending with SSTable I/O.
    std::filesystem::path wal_dir;
    // Per-shard WAL + global commit log. Off by default: the single global WAL
    // stays the production path until the sharded protocol has been soaked.
    bool sharded_wal{false};
    // One implementation, two explicit profiles. Service defaults to the
    // conservative locked build; single-writer bulk import opts into overlap.
#if defined(TSDB_DEFAULT_UNLOCKED_FLUSH) && TSDB_DEFAULT_UNLOCKED_FLUSH
    bool unlocked_flush{true};
#else
    bool unlocked_flush{false};
#endif
};

struct EngineStats {
    CommitVersion visible_version{};
    int64_t expiration_cutoff{};
    size_t mutable_points{};
    size_t immutable_points{};
    uint64_t wal_bytes{};
    uint64_t wal_bytes_replayed{};
    uint64_t wal_syncs{};
    // Where the import time went, for the performance report.
    uint64_t wal_sync_ns{};        // time inside the WAL fsync
    uint64_t wal_bytes_written{};  // bytes appended to the WAL since open
    uint64_t flush_ns{};           // time inside FlushLocked (including publish)
    // Flush is split into a short locked phase (freeze + publish) and an
    // unlocked phase that builds the SSTables. These counters make the split
    // observable: flush_lock_ns measures global mutex hold time, not the sum
    // of individual writer waits.
    uint64_t flush_lock_ns{};
    uint64_t flush_write_ns{};
    uint64_t compaction_ns{};      // time inside compaction rounds
    // RSS composition: how many index entries the live SSTables hold. Each
    // series entry carries its own page vector, so this is what makes the
    // resident index grow with the number of live files.
    uint64_t series_index_entries{};
    uint64_t page_index_entries{};
    uint64_t compaction_count{};
    uint64_t flush_count{};
    size_t pending_batches{};
    uint64_t sstable_count{};       // all physical SSTables, including orphans
    uint64_t live_sstable_count{};  // current Manifest file set
    uint64_t sstable_bytes{};
    size_t active_read_views{};
    uint64_t obsolete_sstable_count{};
    uint64_t rss_bytes{};
    uint64_t peak_rss_bytes{};
    size_t engine_threads{};
    size_t memtable_bytes{};
};

class Engine;

namespace testing {

// Test-only introspection: reports the in-memory buffer of one series so the
// suite can prove that a write outgrew (and therefore reallocated) it instead of
// inferring that from a vector growth model. Not part of the storage contract;
// the engine itself never calls it.
struct SeriesBufferInfo {
    size_t point_count{};
    // Present when the memtable keeps the series in a contiguous buffer whose
    // capacity is meaningful (the vector layout); empty for the ordered-map
    // layout, which has no capacity to grow.
    std::optional<size_t> capacity;
};

SeriesBufferInfo InspectSeriesBuffer(const Engine& engine, uint64_t series_id);

// Test-only: sizes of the per-series write-validation tables, so the suite can
// prove that expiration also releases tracking entries, not just data.
struct WriteTrackingInfo {
    size_t last_timestamp_entries{};
    size_t hot_series_entries{};
};

WriteTrackingInfo InspectWriteTracking(const Engine& engine);

// Process-local, test-only stage hook. Empty by default. Install before an
// operation; callbacks may run on worker threads and must not throw or reenter
// the engine. Used to prove a crash occurs inside a persistence operation.
void SetFaultHook(std::function<void(const char*)> hook);

}  // namespace testing

class Engine {
public:
    static std::unique_ptr<Engine> Open(const std::filesystem::path& path,
                                        const Options& options = {},
                                        Status* status = nullptr);
    ~Engine();

    Status Put(const DataPoint& point, CommitVersion* version = nullptr);
    Status WriteBatch(const std::vector<DataPoint>& points,
                      CommitVersion* version = nullptr);
    Status Scan(const std::vector<uint64_t>& series_ids,
                int64_t start, int64_t end,
                std::unique_ptr<Cursor>* cursor) const;
    Status Aggregate(const std::vector<uint64_t>& series_ids,
                     int64_t start, int64_t end, int64_t window_ms,
                     AggregateOp operation,
                     std::unique_ptr<Cursor>* cursor) const;
    Status ExpireBefore(int64_t cutoff, CommitVersion* version = nullptr);
    Status Flush();
    Status Compact();
    Status Close();
    Status GarbageCollect();
    Status GetStats(EngineStats* stats) const;

private:
    // kMulti=false is the original single/few-series scan path, unchanged.
    // kMulti=true adds the file prefilter; only bounded-output Aggregate may
    // request a private series-major stream from it.
    template <bool kMulti>
    Status ScanImpl(const std::vector<uint64_t>& ids, int64_t start, int64_t end,
                    bool series_major, std::unique_ptr<Cursor>* cursor) const;
    struct Impl;
    explicit Engine(std::shared_ptr<Impl> impl);
    Status FlushLocked(std::unique_lock<std::mutex>& lock, bool incremental = true);
    Status CompactRoundLocked(std::unique_lock<std::mutex>& lock,
                              size_t threshold);
    // Shared so that a Cursor created by Scan can keep the engine state alive
    // until the cursor is destroyed, even if the Engine object is gone.
    std::shared_ptr<Impl> impl_;

    // The test hook above needs the impl to reach the memtable buffer.
    friend testing::SeriesBufferInfo testing::InspectSeriesBuffer(
        const Engine& engine, uint64_t series_id);
    friend testing::WriteTrackingInfo testing::InspectWriteTracking(
        const Engine& engine);
};

}  // namespace tsdb
