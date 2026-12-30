// Deterministic Freeze/Publish/Expire WAL-tail survival with acknowledged writes
// while every SST writer is held before rename. Small correctness test only.
#include "tsdb.h"
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <numeric>
#include <thread>
#include <tuple>
#include <vector>
#include <sys/wait.h>
#include <signal.h>
#include <unistd.h>
using namespace std::chrono_literals;
void need(bool ok,const char* text){if(!ok){std::cerr<<text<<std::endl;::_exit(81);}}
void good(tsdb::Status s){need(s.ok,s.message.c_str());}
tsdb::Options options(bool sharded){tsdb::Options o;o.sharded_wal=sharded;o.unlocked_flush=true;o.memtable_max_points=1000000;o.enable_background_compaction=false;o.enable_background_gc=false;return o;}
std::vector<tsdb::DataPoint> points(bool tail){std::vector<tsdb::DataPoint> v;for(int i=0;i<(tail?100:1000);++i)v.push_back({uint64_t(i%16),int64_t((tail?100:0)+i/16),double((tail?1000000:0)+i)});return v;}
void check(tsdb::Cursor* c,bool tail,int cutoff=0){auto expected=points(false);if(tail){auto t=points(true);expected.insert(expected.end(),t.begin(),t.end());}expected.erase(std::remove_if(expected.begin(),expected.end(),[&](auto p){return p.timestamp_ms<cutoff;}),expected.end());std::sort(expected.begin(),expected.end(),[](auto a,auto b){return std::tie(a.timestamp_ms,a.series_id)<std::tie(b.timestamp_ms,b.series_id);});size_t i=0;while(auto p=c->NextPoint()){need(i<expected.size(),"extra point");auto e=expected[i++];need(p->series_id==e.series_id&&p->timestamp_ms==e.timestamp_ms&&p->value==e.value,"wrong point/value/order");}need(i==expected.size(),"missing acknowledged point");}
int main(int argc,char**argv){need(argc==2,"usage: probe fresh-directory");std::filesystem::path root=argv[1];need(!std::filesystem::exists(root),"fresh path required");std::vector<uint64_t> ids(16);std::iota(ids.begin(),ids.end(),0);
for(bool sharded:{false,true})for(int cutoff:{0,30,80}){auto db=root/((sharded?std::string("sharded-"):std::string("single-"))+std::to_string(cutoff));pid_t child=::fork();need(child>=0,"fork");if(child==0){tsdb::Status s;auto e=tsdb::Engine::Open(db,options(sharded),&s);good(s);good(e->WriteBatch(points(false)));std::unique_ptr<tsdb::Cursor> old;good(e->Scan(ids,0,1000,&old));std::mutex mu;std::condition_variable cv;bool reached=false,release=false;tsdb::testing::SetFaultHook([&](const char* stage){if(std::strcmp(stage,"sstable_before_rename"))return;std::unique_lock lock(mu);reached=true;cv.notify_all();cv.wait(lock,[&]{return release;});});tsdb::Status flushed;std::thread flush([&]{flushed=e->Flush();});{std::unique_lock lock(mu);need(cv.wait_for(lock,5s,[&]{return reached;}),"freeze barrier not reached");}if(cutoff)good(e->ExpireBefore(cutoff));good(e->WriteBatch(points(true)));std::unique_ptr<tsdb::Cursor> fresh;good(e->Scan(ids,0,1000,&fresh));check(fresh.get(),true,cutoff);check(old.get(),false);fresh.reset();old.reset();{std::lock_guard lock(mu);release=true;}cv.notify_all();flush.join();good(flushed);tsdb::testing::SetFaultHook({});::_exit(0);}
int status=0;bool done=false;for(int i=0;i<1500;++i){auto got=::waitpid(child,&status,WNOHANG);if(got==child){done=true;break;}std::this_thread::sleep_for(10ms);}if(!done){::kill(child,SIGKILL);::waitpid(child,&status,0);}need(done&&WIFEXITED(status)&&WEXITSTATUS(status)==0,"child failed/hung");tsdb::Status s;auto e=tsdb::Engine::Open(db,options(sharded),&s);good(s);std::unique_ptr<tsdb::Cursor> c;good(e->Scan(ids,0,1000,&c));check(c.get(),true,cutoff);c.reset();good(e->Close());std::cout<<"PASS sharded="<<sharded<<" cutoff="<<cutoff<<" verified_points="<<(cutoff==0?1100:cutoff==30?620:100)<<" acknowledged_tail=100 old_view_points=1000\n";}
return 0;}
