#include "tsdb.h"
#include <chrono>
#include <iostream>
#include <numeric>
#include <stdexcept>
using namespace tsdb;
using Clock=std::chrono::steady_clock;
void check(Status s){if(!s.ok)throw std::runtime_error(s.message);}
int main(int argc,char** argv){
 Status st; Options o;o.enable_background_compaction=false;
 auto db=Engine::Open(argv[1],o,&st);check(st);
 if(argc==3){for(int t=0;t<128;t++){std::vector<DataPoint> pts;for(int id=0;id<10000;id++)pts.push_back({(uint64_t)id,t,double(id+t)});check(db->WriteBatch(pts));if(t%8==7)check(db->Flush());}}
 for(int n:{1,100,10000})for(bool early:{false,true}){
 std::vector<uint64_t> ids(n);std::iota(ids.begin(),ids.end(),0);double first=0,total=0;
 for(int rep=0;rep<5;rep++){std::unique_ptr<Cursor> c;auto t=Clock::now();check(db->Scan(ids,120,123,&c));size_t count=0;while(auto p=c->NextPoint()){if(count==0)first+=std::chrono::duration<double>(Clock::now()-t).count();if(p->series_id!=count%n||p->timestamp_ms!=120+int(count/n)||p->value!=p->series_id+p->timestamp_ms)return 4;count++;if(early)break;}if(count!=(early?1:3*n))return 5;c->Close();total+=std::chrono::duration<double>(Clock::now()-t).count();}std::cout<<n<<" "<<early<<" "<<first/5<<" "<<total/5<<"\n";
 }check(db->Close());}
