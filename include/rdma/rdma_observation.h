#pragma once
#include <infiniband/verbs.h>
#include <array>
#include <chrono>
#include <cstdint>
#include <ostream>

namespace dmindex::rdma_observation {
// Source/coroutine-local, non-atomic counters. Bind only around synchronous
// native submission; never leave the thread-local binding across co_await.
inline uint64_t now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
      std::chrono::steady_clock::now().time_since_epoch()).count();
}
struct FutureCounts {
  uint64_t awaits=0,suspends=0,completed=0,samples=0,wait_ns=0;
  FutureCounts& operator+=(const FutureCounts&o) {
    awaits+=o.awaits;suspends+=o.suspends;completed+=o.completed;
    samples+=o.samples;wait_ns+=o.wait_ns;return *this;
  }
};
inline FutureCounts difference(const FutureCounts&a,const FutureCounts&b) {
  return {a.awaits-b.awaits,a.suspends-b.suspends,a.completed-b.completed,
          a.samples-b.samples,a.wait_ns-b.wait_ns};
}
struct Counters {
  uint64_t read_wr=0,write_wr=0,cas_wr=0,faa_wr=0,other_wr=0;
  uint64_t read_payload_bytes=0,write_payload_bytes=0;
  uint64_t posts=0,failed_posts=0,unknown_post_results=0;
  uint64_t dev_posts=0,masked_cas_wr=0,masked_faa_wr=0;
  std::array<FutureCounts,4> futures{}; // READ / WRITE / ATOMIC / OTHER-MIXED
  Counters& operator+=(const Counters&o) {
#define ADD(n) n+=o.n
    ADD(read_wr);ADD(write_wr);ADD(cas_wr);ADD(faa_wr);ADD(other_wr);
    ADD(read_payload_bytes);ADD(write_payload_bytes);ADD(posts);
    ADD(failed_posts);ADD(unknown_post_results);ADD(dev_posts);ADD(masked_cas_wr);ADD(masked_faa_wr);
#undef ADD
    for(size_t i=0;i<futures.size();++i)futures[i]+=o.futures[i];
    return *this;
  }
};
inline unsigned future_class(uint8_t mask) {
  return mask==1?0:mask==2?1:mask==4?2:3;
}
struct Observer {
  Counters counts{};
  uint64_t mask=1023,offset=0;
  void reset(unsigned log2,uint64_t source) {
    counts={};mask=(uint64_t{1}<<log2)-1;
    offset=(source*0x9e3779b97f4a7c15ULL)&mask;
  }
  uint8_t posted(ibv_send_wr*first,int rc,ibv_send_wr*bad) {
    ++counts.posts;if(rc)++counts.failed_posts;
    if(rc&&!bad){++counts.unknown_post_results;return 0;}
    uint8_t types=0;
    for(auto*w=first;w&&(!rc||w!=bad);w=w->next){
      uint64_t bytes=0;
      for(int i=0;i<w->num_sge;++i)bytes+=w->sg_list[i].length;
      switch(w->opcode){
        case IBV_WR_RDMA_READ:++counts.read_wr;counts.read_payload_bytes+=bytes;types|=1;break;
        case IBV_WR_RDMA_WRITE:case IBV_WR_RDMA_WRITE_WITH_IMM:
          ++counts.write_wr;counts.write_payload_bytes+=bytes;types|=2;break;
        case IBV_WR_ATOMIC_CMP_AND_SWP:++counts.cas_wr;types|=4;break;
        case IBV_WR_ATOMIC_FETCH_AND_ADD:++counts.faa_wr;types|=4;break;
        default:++counts.other_wr;types|=8;break;
      }
    }
    return types;
  }
};
struct Binding {Observer* observer=nullptr;uint8_t posted_types=0;};
inline thread_local Binding active{};
struct Scope {
  Binding previous;
  explicit Scope(Observer*o):previous(active){active={o,0};}
  ~Scope(){active=previous;}
  Scope(const Scope&)=delete;
};
inline void direct_masked_atomic_posted(bool faa) {
 if(!active.observer)return;
 auto&c=active.observer->counts;++c.posts;++c.dev_posts;
 if(faa){++c.faa_wr;++c.masked_faa_wr;}else{++c.cas_wr;++c.masked_cas_wr;}
 active.posted_types|=4;
}
inline int post_send(ibv_qp*qp,ibv_send_wr*wr,ibv_send_wr**bad) {
  const int rc=ibv_post_send(qp,wr,bad);
  if(active.observer)
    active.posted_types|=active.observer->posted(wr,rc,rc?*bad:nullptr);
  return rc;
}
inline void print(std::ostream&out,const Counters&c,const char*phase,
                  uint32_t cn,const char*index="dart") {
  FutureCounts all;for(const auto&x:c.futures)all+=x;
  out<<"transport_diag index="<<index<<" phase="<<phase<<" cn="<<cn
     <<" thread=-1 read_wr="<<c.read_wr<<" write_wr="<<c.write_wr
     <<" cas_wr="<<c.cas_wr<<" faa_wr="<<c.faa_wr
     <<" other_wr="<<c.other_wr;
  out<<" masked_cas_wr="<<c.masked_cas_wr<<" masked_faa_wr="<<c.masked_faa_wr<<" dev_posts="<<c.dev_posts<<" verbs_posts="<<c.posts-c.dev_posts;
  out<<" read_payload_bytes="<<c.read_payload_bytes
     <<" write_payload_bytes="<<c.write_payload_bytes
     <<" posts="<<c.posts<<" failed_posts="<<c.failed_posts
     <<" unknown_post_results="<<c.unknown_post_results
     <<" actual_await_calls="<<all.awaits
     <<" actual_rdma_suspensions="<<all.suspends
     <<" completed_awaits="<<all.completed
     <<" pending="<<(all.awaits-all.completed)
     <<" scope=bound_native_context clock=steady\n";
}
} // namespace dmindex::rdma_observation
