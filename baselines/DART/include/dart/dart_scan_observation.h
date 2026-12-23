#pragma once
#include "dmindex/replay/wall_perf.h"
#include <array>
#include <chrono>
#include <ostream>
#include <utility>
namespace index_bench::dart {
enum class ScanPart : uint8_t {
  Control, StartHint, Navigation, Records, Representative, Output, IoPrepare,
  ReadInternal, ReadRecord, ReadRepresentative, ReadParent, ReadOther, ReadMixed,
  Write, Atomic, NodeCopy, SlotSelect, PathCompare, FrontierInitial, FrontierContinue, FallbackRoute, RecordCopy, RecordCheck, Count
};
inline constexpr std::array<const char*,size_t(ScanPart::Count)> scan_part_names{
 "Control","StartHint","NavigationLocal","RecordLocal","RepresentativeLocal",
 "OutputLocal","IoPrepare","ReadInternal","ReadRecord","ReadRepresentative",
 "ReadParent","ReadOther","ReadMixed","Write","Atomic","NodeCopy","SlotSelect","PathCompare","FrontierInitial","FrontierContinue","FallbackRoute","RecordCopy","RecordCheck"};
struct ScanPartCounts {uint64_t calls=0,samples=0,wall_ns=0,events=0;};
template<class Clock=std::chrono::steady_clock>
class BasicScanTrace {
 public:
  bool enabled=false,active=false,sampled=false;
  unsigned log2=10;
  uint64_t source=0,query_calls=0,sampled_queries=0,api_wall_ns=0;
  std::array<ScanPartCounts,size_t(ScanPart::Count)> parts{};
  void configure(bool on,unsigned l,uint64_t id) {
    enabled=on;log2=l;source=id;query_calls=sampled_queries=api_wall_ns=0;
    parts={};active=sampled=false;mask_=(uint64_t{1}<<l)-1;
    offset_=dmindex::perf::mix(id)&mask_;
  }
  struct Guard {
    BasicScanTrace*owner=nullptr;ScanPart previous{};
    Guard()=default;
    Guard(BasicScanTrace*o,ScanPart p):owner(o),previous(p){}
    Guard(const Guard&)=delete;
    Guard(Guard&&o) noexcept:owner(std::exchange(o.owner,nullptr)),previous(o.previous){}
    ~Guard(){if(owner&&owner->active)owner->switch_to(previous);}
  };
  struct Session {
    BasicScanTrace*owner=nullptr;
    Session()=default;explicit Session(BasicScanTrace*o):owner(o){}
    Session(const Session&)=delete;
    Session(Session&&o) noexcept:owner(std::exchange(o.owner,nullptr)){}
    ~Session(){if(owner)owner->finish();}
  };
  Session begin() {
    if(!enabled)return {};
    if(active)throw std::logic_error("nested Scan observation");
    const auto seq=query_calls++;
    sampled=((seq+offset_)&mask_)==0;active=true;current_=ScanPart::Control;
    ++parts[size_t(current_)].calls;
    if(sampled){++sampled_queries;begin_=last_=Clock::now();}
    return Session(this);
  }
  Guard enter(ScanPart p) {
    if(!active||current_==p)return {};
    const auto old=current_;switch_to(p);return Guard(this,old);
  }
  Guard event(ScanPart p){if(active)++parts[size_t(p)].events;return enter(p);}
  void print(std::ostream&out,const char*phase,uint32_t cn,uint32_t thread,
             uint32_t coro,uint64_t ops) const {
    if(!enabled)return;
    out<<"dart_scan_timing phase="<<phase<<" cn="<<cn<<" thread="<<thread
       <<" coro="<<coro<<" source="<<source<<" ops="<<ops
       <<" query_calls="<<query_calls<<" sampled_queries="<<sampled_queries
       <<" api_wall_ns="<<api_wall_ns<<" sample_log2="<<log2
       <<" scope=inside_index_scan_exclusive_segments\n";
    for(size_t i=0;i<parts.size();++i){
      const auto&c=parts[i];
      out<<"dart_scan_part phase="<<phase<<" cn="<<cn<<" thread="<<thread
         <<" coro="<<coro<<" source="<<source<<" metric="<<scan_part_names[i]
         <<" calls="<<c.calls<<" samples="<<c.samples<<" wall_ns="<<c.wall_ns<<" events="<<c.events
         <<" query_calls="<<query_calls<<" sampled_queries="<<sampled_queries
         <<" sample_log2="<<log2<<" scope=exclusive_whole_scan_sample\n";
    }
  }
 private:
  using Time=typename Clock::time_point;
  Time begin_{},last_{};uint64_t mask_=1023,offset_=0;
  ScanPart current_=ScanPart::Control;
  void switch_to(ScanPart p) {
    if(sampled){
      const auto now=Clock::now();auto &c=parts[size_t(current_)];
      ++c.samples;c.wall_ns+=std::chrono::duration_cast<std::chrono::nanoseconds>(now-last_).count();last_=now;
    }
    current_=p;++parts[size_t(p)].calls;
  }
  void finish(){
    if(!active)return;
    if(sampled){
      const auto now=Clock::now();auto&c=parts[size_t(current_)];
      ++c.samples;c.wall_ns+=std::chrono::duration_cast<std::chrono::nanoseconds>(now-last_).count();
      api_wall_ns+=std::chrono::duration_cast<std::chrono::nanoseconds>(now-begin_).count();
    }
    active=sampled=false;
  }
};
using ScanTrace=BasicScanTrace<>;
} // namespace index_bench::dart
