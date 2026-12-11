#include <tsdb/engine.h>
#define tsdb project2_native
#include "tsdb.h"
#undef tsdb
namespace tsdb {
namespace n = project2_native;
namespace {
Status translate(const n::Status& s) {
    if (s.ok) return Status::Ok();
    const auto& m = s.message;
    auto code = ErrorCode::kIoError;
    if (m.find("backwards") != m.npos) code = ErrorCode::kExpireBoundaryRegressed;
    else if (m.find("expiration cutoff") != m.npos) code = ErrorCode::kExpiredTimestamp;
    else if (m.find("timestamp") != m.npos) code = ErrorCode::kOutOfOrderTimestamp;
    else if (m.find("closed") != m.npos) code = ErrorCode::kClosed;
    else if (m.find("invalid") != m.npos || m.find("empty") != m.npos || m.find("start") != m.npos || m.find("window") != m.npos) code = ErrorCode::kInvalidArgument;
    else if (m.find("checksum") != m.npos || m.find("truncated") != m.npos) code = ErrorCode::kCorruption;
    return Status::Error(code,m);
}
template<class T> struct Reader final : Cursor<T> {
    std::unique_ptr<n::Cursor> cursor;
    bool count;
    Reader(std::unique_ptr<n::Cursor> c,bool k):cursor(std::move(c)),count(k){}
    Result<std::optional<T>> Next() override {
        try {
            if constexpr (std::is_same_v<T,DataPoint>) {
                if(auto p=cursor->NextPoint()) return std::optional<T>{{p->series_id,p->timestamp_ms,p->value}};
            } else if(auto p=cursor->NextAggregate()) {
                AggregateResult v{p->series_id,p->bucket_start,p->bucket_end,{}};
                if(count) v.result=p->count; else v.result=p->result;
                return std::optional<T>{v};
            }
            return std::optional<T>{};
        } catch(const std::exception& e) { return Status::Error(ErrorCode::kIoError,e.what()); }
    }
    void Close() override {cursor->Close();}
};
struct Adapter final : Engine {
    std::unique_ptr<n::Engine> db;
    size_t budget;
    Result<CommitVersion> Put(const DataPoint& p) override {return WriteBatch(DataPointSpan(&p,1));}
    Result<CommitVersion> WriteBatch(DataPointSpan points) override {
        if(points.size()>budget/sizeof(n::DataPoint)) return Status::Error(ErrorCode::kResourceExhausted,"batch exceeds memory budget");
        try {
            std::vector<n::DataPoint> batch;
            batch.reserve(points.size());
            for(size_t i=0;i<points.size();++i) batch.push_back({points[i].series_id,points[i].timestamp,points[i].value});
            CommitVersion v{}; auto s=db->WriteBatch(batch,&v);
            if(!s.ok)return translate(s);
            return v;
        } catch(const std::bad_alloc&) {return Status::Error(ErrorCode::kResourceExhausted,"allocation failed");}
    }
    Result<std::unique_ptr<Cursor<DataPoint>>> Scan(const std::set<uint64_t>& ids,int64_t a,int64_t b) override {
        std::unique_ptr<n::Cursor> c;auto s=db->Scan({ids.begin(),ids.end()},a,b,&c);
        if(!s.ok)return translate(s);
        return std::unique_ptr<Cursor<DataPoint>>(new Reader<DataPoint>(std::move(c),false));
    }
    Result<std::unique_ptr<Cursor<AggregateResult>>> Aggregate(const std::set<uint64_t>& ids,int64_t a,int64_t b,int64_t w,AggregateOp op) override {
        std::unique_ptr<n::Cursor> c;auto s=db->Aggregate({ids.begin(),ids.end()},a,b,w,static_cast<n::AggregateOp>(int(op)-1),&c);
        if(!s.ok)return translate(s);
        return std::unique_ptr<Cursor<AggregateResult>>(new Reader<AggregateResult>(std::move(c),op==AggregateOp::kCount));
    }
    Result<CommitVersion> ExpireBefore(int64_t cut) override {
        CommitVersion v{};auto s=db->ExpireBefore(cut,&v);if(!s.ok)return translate(s);return v;
    }
    Status Close() override {return translate(db->Close());}
};
}
Result<std::unique_ptr<Engine>> OpenEngine(const EngineOptions& o) {
    auto a=std::make_unique<Adapter>();a->budget=o.memory_limit_bytes;
    n::Options opts;opts.cpu_budget=o.cpu_limit_cores;
    n::Status s;a->db=n::Engine::Open(o.data_dir,opts,&s);
    if(!s.ok)return translate(s);
    return std::unique_ptr<Engine>(std::move(a));
}
}
