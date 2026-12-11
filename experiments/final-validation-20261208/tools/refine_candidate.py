from pathlib import Path
import hashlib,json
R=Path(__file__).resolve().parents[1];S=R/'candidate';p=S/'src/tsdb.cpp';s=p.read_text()
start=s.index('Status Engine::Scan(');end=s.index('Status Engine::Aggregate(',start);part=s[start:end]
old='''        ScanHeap heap;
        int64_t start{};''';new='''        std::priority_queue<Item, std::vector<Item>, ItemGreater> heap;
        ScanHeap merge_heap;
        bool multiple_series{false};
        void Push(const Item& item) {
            if (multiple_series) merge_heap.push(item);
            else heap.push(item);
        }
        int64_t start{};''';assert old in part;part=part.replace(old,new)
needle='    std::set<uint64_t> unique_series(series_ids.begin(), series_ids.end());';assert needle in part;part=part.replace(needle,needle+'\n    state->multiple_series = unique_series.size() > 1;')
assert part.count('state->heap.push(item);')==3;part=part.replace('state->heap.push(item);','state->Push(item);')
a=part.index('            if (state->heap.empty()) return std::nullopt;');b=part.index('\n        },\n        [lease',a);body=part[a:b].replace('state->heap','heap');new='''            // The single-series path keeps the original heap: replacement
            // merging helps fan-in, but regressed disjoint single-series scans.
            const auto merged_next = [&](auto& heap) -> std::optional<DataPoint> {
'''+''.join('    '+line+'\n' for line in body.splitlines())+'''            };
            if (state->multiple_series) return merged_next(state->merge_heap);
            return merged_next(state->heap);''';part=part[:a]+new+part[b:];s=s[:start]+part+s[end:]
start=s.index('Status Engine::FlushLocked(');end=s.index('Status Engine::CompactRoundLocked(',start);part=s[start:end]
old='''    lock.unlock();
    {
        // Keep timing local''';new='''    const bool unlocked_build = impl_->options.unlocked_flush;
    if (unlocked_build) lock.unlock();
    {
        // Keep timing local''';assert old in part;part=part.replace(old,new)
old='''    lock.lock();
    impl_->flush_write_ns += local_flush_write_ns;''';new='''    if (unlocked_build) lock.lock();
    impl_->flush_write_ns += local_flush_write_ns;
    if (!unlocked_build) impl_->flush_lock_ns += local_flush_write_ns;''';assert old in part;part=part.replace(old,new);s=s[:start]+part+s[end:];p.write_text(s)
p=S/'include/tsdb.h';h=p.read_text();needle='    bool sharded_wal{false};';assert needle in h;h=h.replace(needle,needle+'''
    // One implementation, two explicit profiles. Service defaults to the
    // conservative locked build; single-writer bulk import opts into overlap.
#if defined(TSDB_DEFAULT_UNLOCKED_FLUSH) && TSDB_DEFAULT_UNLOCKED_FLUSH
    bool unlocked_flush{true};
#else
    bool unlocked_flush{false};
#endif''');p.write_text(h)
p=S/'CMakeLists.txt';c=p.read_text();needle='target_include_directories(tsdb PUBLIC include)';assert needle in c;c=c.replace(needle,needle+'''

option(TSDB_DEFAULT_UNLOCKED_FLUSH "Default to overlapping SST builds (validation profile)" OFF)
if(TSDB_DEFAULT_UNLOCKED_FLUSH)
  target_compile_definitions(tsdb PUBLIC TSDB_DEFAULT_UNLOCKED_FLUSH=1)
endif()''');p.write_text(c)
p=S/'benchmarks/ingest.cpp';s=p.read_text();needle='.wal_dir = args.wal_dir, .sharded_wal = args.sharded_wal}';assert s.count(needle)==2;s=s.replace(needle,'.wal_dir = args.wal_dir, .sharded_wal = args.sharded_wal, .unlocked_flush = true}');needle='<< " batch_points=" << args.batch_points';assert needle in s;s=s.replace(needle,needle+'\n              << " unlocked_flush=1"');p.write_text(s)
p=S/'benchmarks/mixed.cpp';s=p.read_text();needle='tsdb::Options{.shard_count = 4, .memtable_max_points = 100000,';assert needle in s
# Append the explicit service profile at the end of this designated initializer.
a=s.index(needle);b=s.index('}',a);s=s[:b]+', .unlocked_flush = false'+s[b:];p.write_text(s)
for name in ['flush_crash_test.cpp','flush_compaction_stress.cpp']:
 p=S/'tests'/name;s=p.read_text();needle='    options.shard_count = 4;';assert needle in s;s=s.replace(needle,needle+'\n    options.unlocked_flush = true;');p.write_text(s)
(R/'CANDIDATE-SHA256.json').write_text(json.dumps({str(f.relative_to(S)):hashlib.sha256(f.read_bytes()).hexdigest() for f in S.rglob('*') if f.is_file()},indent=2))
print('Refined one isolated candidate; formal code unchanged. Profiles and hybrid path need fresh validation.')
