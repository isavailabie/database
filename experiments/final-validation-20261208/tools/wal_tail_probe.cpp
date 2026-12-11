// Controlled nonempty WAL coverage on a fresh100M SST base. Not a replacement
// for primary/repeated recovery timings: all three observations remain distinct.
#include "tsdb.h"
#include "bench_util.h"
#include <algorithm>
#include <array>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <vector>
#include <unistd.h>
namespace {
constexpr uint64_t Series=10000;
uint64_t Draw(uint64_t& r){r^=r<<13;r^=r>>7;r^=r<<17;return r;}
size_t Slot(uint64_t& r,bool hot){auto choice=Draw(r);auto slot=Draw(r);return hot&&choice%10000<5000?Series+slot%8:slot%Series;}
void Require(tsdb::Status s){if(!s.ok)throw std::runtime_error(s.message);}
uint64_t WalBytes(const std::filesystem::path& path){uint64_t n=0;for(const auto& e:std::filesystem::recursive_directory_iterator(path/"wal"))if(e.is_regular_file())n+=e.file_size();return n;}
tsdb::Options Options(){tsdb::Options o;o.shard_count=4;o.memtable_max_points=200000;o.enable_background_compaction=false;o.enable_background_gc=false;return o;}
}
int main(int argc,char**argv)try{
 if(argc!=5&&argc!=7)throw std::runtime_error("usage: wal_tail_probe crash|verify DB HOT(0|1) TAIL(16000|32000|100000)");
 if(argc==7&&std::string(argv[5])!="--seed-points")throw std::runtime_error("invalid seed argument");
 const uint64_t Seed=argc==7?std::stoull(argv[6]):100000000;
 if(Seed==0||Seed>100000000)throw std::runtime_error("invalid seed points");
 const std::string mode=argv[1];const std::filesystem::path path=argv[2];const std::string hotarg=argv[3];
 if(hotarg!="0"&&hotarg!="1")throw std::runtime_error("invalid hot flag");const bool hot=hotarg=="1";
 const auto tail=std::stoull(argv[4]);if(tail!=16000&&tail!=32000&&tail!=100000)throw std::runtime_error("invalid tail batch");
 const size_t slots=Series+(hot?8:0);std::vector<uint64_t> counts(slots),offsets(slots+1),clocks(slots);
 uint64_t rng=0x9e3779b97f4a7c15ULL;
 for(uint64_t i=0;i<Seed;++i)++counts[Slot(rng,hot)];
 const auto tail_rng=rng;
 tsdb::Status status;
 if(mode=="crash"){
  auto db=tsdb::Engine::Open(path,Options(),&status);Require(status);if(!db)throw std::runtime_error("null engine");
  tsdb::EngineStats stats;Require(db->GetStats(&stats));std::cout<<"SEED_STATE expiration_cutoff="<<stats.expiration_cutoff<<" mutable_points="<<stats.mutable_points<<" immutable_points="<<stats.immutable_points<<std::endl;if(stats.expiration_cutoff!=std::numeric_limits<int64_t>::min()||stats.mutable_points!=0||stats.immutable_points!=0)throw std::runtime_error("seed must be drained to SST before controlled tail");
  clocks=counts;std::vector<tsdb::DataPoint> batch;batch.reserve(tail);rng=tail_rng;
  for(uint64_t i=0;i<tail;++i){auto slot=Slot(rng,hot);auto id=slot<Series?1000+slot:slot-Series;batch.push_back({id,static_cast<int64_t>(clocks[slot]++),static_cast<double>(i%97)});}
  Require(db->WriteBatch(batch));Require(db->GetStats(&stats));if(stats.mutable_points!=tail||stats.immutable_points!=0)throw std::runtime_error("tail is not wholly unflushed: WAL exercise invalid");const auto bytes=WalBytes(path);if(!bytes)throw std::runtime_error("tail flushed unexpectedly: WAL exercise not valid");
  std::cout<<"TAIL_CONFIRMED seed_points="<<Seed<<" tail_points="<<tail<<" tail_in_memtable="<<stats.mutable_points<<" wal_bytes_before_crash="<<bytes<<std::endl;
  _exit(0); // No destructor/Close after acknowledged, fsynced cross-shard batch.
 }
 if(mode!="verify")throw std::runtime_error("invalid mode");
 const auto bytes=WalBytes(path);if(!bytes)throw std::runtime_error("WAL is empty");
 const auto started=bench::Clock::now();auto db=tsdb::Engine::Open(path,Options(),&status);Require(status);if(!db)throw std::runtime_error("null engine");const auto open_seconds=bench::Seconds(bench::Clock::now()-started);
 tsdb::EngineStats stats;Require(db->GetStats(&stats));if(stats.wal_bytes_replayed!=bytes)throw std::runtime_error("WAL replay byte mismatch");
 for(size_t i=0;i<slots;++i)offsets[i+1]=offsets[i]+counts[i];if(offsets.back()!=Seed)throw std::runtime_error("seed model count");
 std::vector<uint16_t> values(Seed);rng=0x9e3779b97f4a7c15ULL;
 for(uint64_t i=0;i<Seed;++i){auto slot=Slot(rng,hot);values[offsets[slot]+clocks[slot]++]=static_cast<uint16_t>(i%1000);}
 std::vector<std::vector<uint16_t>> tails(slots);rng=tail_rng;
 for(uint64_t i=0;i<tail;++i)tails[Slot(rng,hot)].push_back(static_cast<uint16_t>(i%97));
 uint64_t history=0,tail_count=0;
 for(size_t slot=0;slot<slots;++slot){
  const auto id=slot<Series?1000+slot:slot-Series;std::unique_ptr<tsdb::Cursor> c;
  Require(db->Scan({id},std::numeric_limits<int64_t>::min(),std::numeric_limits<int64_t>::max(),&c));uint64_t ordinal=0;
  while(auto point=c->NextPoint()){
   if(point->series_id!=id||point->timestamp_ms!=static_cast<int64_t>(ordinal))throw std::runtime_error("series/timestamp/order mismatch");
   if(ordinal<counts[slot]){if(point->value!=values[offsets[slot]+ordinal])throw std::runtime_error("seed value mismatch");++history;}
   else {auto j=ordinal-counts[slot];if(j>=tails[slot].size()||point->value!=tails[slot][j])throw std::runtime_error("tail value/atomicity mismatch");++tail_count;}
   ++ordinal;
  }
  if(ordinal!=counts[slot]+tails[slot].size())throw std::runtime_error("missing points");
 }
 if(history!=Seed||tail_count!=tail)throw std::runtime_error("final count mismatch");
 const auto verify_seconds=bench::Seconds(bench::Clock::now()-started)-open_seconds;const auto rss=bench::PeakRssBytes();Require(db->Close());
 std::cout<<std::setprecision(17)<<"RESULT seed_points="<<Seed<<" tail_points="<<tail<<" verified_points="<<history+tail_count<<" wal_bytes_before="<<bytes<<" wal_bytes_replayed="<<stats.wal_bytes_replayed<<" open_seconds="<<open_seconds<<" verification_seconds="<<verify_seconds<<" rss_bytes="<<rss<<std::endl;
 return 0;
}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 2;}
