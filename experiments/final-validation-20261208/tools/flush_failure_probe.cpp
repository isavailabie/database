#include "tsdb.h"
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <vector>
static void need(bool v,const char* s){if(!v)throw std::runtime_error(s);}
static void good(tsdb::Status s){if(!s.ok)throw std::runtime_error(s.message);}
int main(int argc,char** argv)try{
 need(argc==2,"usage: flush_failure_probe fresh-root");std::filesystem::path root=argv[1];need(!std::filesystem::exists(root),"fresh root required");
 for(bool unlocked:{false,true})for(bool sharded:{false,true}){
  const auto db=root/(std::string(unlocked?"unlocked":"locked")+(sharded?"-sharded":"-single"));tsdb::Options o;o.sharded_wal=sharded;o.unlocked_flush=unlocked;o.memtable_max_points=1000000;o.enable_background_compaction=false;o.enable_background_gc=false;
  tsdb::Status status;auto e=tsdb::Engine::Open(db,o,&status);good(status);need(bool(e),"open returned null");
  std::vector<tsdb::DataPoint> points;for(int i=0;i<1000;++i)points.push_back({static_cast<uint64_t>(i%4),i/4,i+.25});good(e->WriteBatch(points));
  std::unique_ptr<tsdb::Cursor> old;good(e->Scan({0,1,2,3},0,1000,&old));
  // ENOTDIR in every SST writer, independent of effective UID/permissions.
  std::filesystem::rename(db/"sst",db/"sst.saved");{std::ofstream blocker(db/"sst");need(bool(blocker),"could not create failure fixture");}
  auto failed=e->Flush();need(!failed.ok,"flush unexpectedly succeeded");
  std::filesystem::remove(db/"sst");std::filesystem::rename(db/"sst.saved",db/"sst");
  need(!e->WriteBatch({{0,250,1234}}).ok,"write accepted after storage failure");need(!e->ExpireBefore(100).ok,"expire accepted after storage failure");need(!e->Flush().ok,"retry bypassed poisoned storage state");
  for(const auto& p:points){auto q=old->NextPoint();need(q&&q->series_id==p.series_id&&q->timestamp_ms==p.timestamp_ms&&q->value==p.value,"frozen snapshot changed on failure");}need(!old->NextPoint(),"extra old point");old.reset();need(!e->Close().ok,"close hid storage failure");e.reset();
  e=tsdb::Engine::Open(db,o,&status);good(status);need(bool(e),"reopen returned null");std::unique_ptr<tsdb::Cursor> c;good(e->Scan({0,1,2,3},0,1000,&c));
  for(const auto& p:points){auto q=c->NextPoint();need(q&&q->series_id==p.series_id&&q->timestamp_ms==p.timestamp_ms&&q->value==p.value,"recovery lost/changed acknowledged value");}need(!c->NextPoint(),"rejected write recovered");c.reset();good(e->Close());
  std::cout<<"PASS unlocked="<<unlocked<<" sharded_wal="<<sharded<<" acknowledged_points=1000 failed_flush=1 writes_refused=1 expiration_refused=1 retry_refused=1 close_error_preserved=1 full_recovery_values=1000\n";
 }
 return 0;
}catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
