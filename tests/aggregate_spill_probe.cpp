#include "tsdb.h"
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <numeric>
#include <stdexcept>
#include <vector>
void need(bool ok,const char* message){if(!ok)throw std::runtime_error(message);}
void good(tsdb::Status s){if(!s.ok)throw std::runtime_error(s.message);}
size_t fds(){
#ifdef __APPLE__
constexpr const char* directory="/dev/fd";
#else
constexpr const char* directory="/proc/self/fd";
#endif
return std::distance(std::filesystem::directory_iterator(directory),std::filesystem::directory_iterator{});}

void verify(tsdb::Cursor* c,tsdb::AggregateOp op,int width){size_t n=0;for(int t=0;t<10000;t+=width)for(uint64_t id=0;id<10;++id){auto r=c->NextAggregate();need(bool(r),"missing bucket");double first=t*10+id+0.25;double last=(t+width-1)*10+id+0.25;double value=op==tsdb::AggregateOp::Count?width:op==tsdb::AggregateOp::Sum?(first+last)*width/2:op==tsdb::AggregateOp::Avg?(first+last)/2:op==tsdb::AggregateOp::Min?first:last;need(r->series_id==id&&r->bucket_start==t&&r->bucket_end==t+width&&r->count==uint64_t(width)&&r->result==value,"wrong bucket/order/value");++n;}need(!c->NextAggregate(),"extra bucket");need(n==size_t(100000/width),"wrong count");}
int main(int argc,char**argv)try{need(argc==2,"usage: probe fresh-db");std::filesystem::path root=argv[1];need(!std::filesystem::exists(root),"fresh path required");tsdb::Options options;options.shard_count=1;options.memtable_max_points=1000000;options.enable_background_compaction=false;options.enable_background_gc=false;tsdb::Status status;auto e=tsdb::Engine::Open(root,options,&status);good(status);std::vector<tsdb::DataPoint> batch;for(int t=0;t<10000;++t)for(uint64_t id=0;id<10;++id)batch.push_back({id,t,t*10+id+0.25});good(e->WriteBatch(batch));good(e->Flush());std::vector<uint64_t> ids(10);std::iota(ids.begin(),ids.end(),0);const size_t baseline=fds();
for(auto op:{tsdb::AggregateOp::Count,tsdb::AggregateOp::Sum,tsdb::AggregateOp::Min,tsdb::AggregateOp::Max,tsdb::AggregateOp::Avg})for(int width:{1,100}){std::unique_ptr<tsdb::Cursor> c;good(e->Aggregate(ids,0,10000,width,op,&c));verify(c.get(),op,width);c.reset();need(fds()==baseline,"descriptor leak after EOF");}
{std::unique_ptr<tsdb::Cursor> c;good(e->Aggregate(ids,0,10000,1,tsdb::AggregateOp::Count,&c));need(fds()==baseline+1,"large result not spooled or source lease leaked");need(bool(c->NextAggregate()),"first bucket missing");c->Close();need(!c->NextAggregate(),"closed cursor produced data");need(fds()==baseline,"early-close descriptor leak");}
// Force spool creation failure, preserving a previously supplied cursor.
{std::unique_ptr<tsdb::Cursor> c=std::make_unique<tsdb::Cursor>(std::vector<tsdb::AggregateResult>{{999,0,1,42,1}});auto old=c.get();auto permissions=std::filesystem::status(root).permissions();std::filesystem::permissions(root,std::filesystem::perms::owner_read|std::filesystem::perms::owner_exec);auto s=e->Aggregate(ids,0,10000,1,tsdb::AggregateOp::Count,&c);std::filesystem::permissions(root,permissions);need(!s.ok&&c.get()==old,"failed spill replaced output");need(c->NextAggregate()->result==42,"old output changed");need(fds()==baseline,"failed spill descriptor leak");}
// One long series ensures more than16384 output buckets before truncation.
{auto te=tsdb::Engine::Open(root/"truncated",options,&status);good(status);std::vector<tsdb::DataPoint> data;for(int i=0;i<100000;++i)data.push_back({1,i,double(i)});good(te->WriteBatch(data));good(te->Flush());std::filesystem::path sst;for(auto& x:std::filesystem::directory_iterator(root/"truncated/sst"))if(x.path().extension()==".sst")sst=x.path();need(!sst.empty(),"no SST");std::ifstream in(sst,std::ios::binary);std::string bytes((std::istreambuf_iterator<char>(in)),{});in.close();const size_t before=fds();std::filesystem::resize_file(sst,bytes.size()/2);std::unique_ptr<tsdb::Cursor> c;auto failure=te->Aggregate({1},0,100000,1,tsdb::AggregateOp::Count,&c);need(!failure.ok&&!c,"truncated input published result");need(fds()==before,"truncated input leaked spool/source");std::ofstream out(sst,std::ios::binary|std::ios::trunc);out.write(bytes.data(),bytes.size());out.close();good(te->Close());}
std::unique_ptr<tsdb::Cursor> retained;good(e->Aggregate(ids,0,10000,1,tsdb::AggregateOp::Count,&retained));good(e->Close());e.reset();verify(retained.get(),tsdb::AggregateOp::Count,1);retained.reset();for(auto& x:std::filesystem::directory_iterator(root))need(x.path().filename().string().find(".aggregate-spool-")!=0,"named temporary leaked");std::cout<<"PASS verified_operations=5 windows=2 points=100000 early_close=1 eager_failure=1 cursor_outlives_engine=1\n";return 0;}catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
