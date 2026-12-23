#pragma once
#include "native.h"
#include <chrono>
#include <thread>
#include <type_traits>
#include <cstdint>
#include <stdexcept>
#include <string>

namespace dmindex::runtime::compact {
// Run-owned reserved control words; never part of the index's remote wire.
// Access supplies async load/store/CAS/pause. Payload buffers are Access-owned.
struct Control {
  static constexpr uint64_t kOffset = 4ULL << 20;
  static constexpr uint32_t kPhases = 4096;
  static constexpr uint64_t kBytes = (4 + 2*kPhases)*8;
  static_assert(kOffset+kBytes < (8ULL<<20), "control words overlap arenas");
  uint64_t epoch;
  uint32_t sources;
  uint64_t timeout_ms = 300000;
  void validate() const {
    if (!epoch || !sources || sources > 512 || !timeout_ms || timeout_ms > 3600000)
      throw std::invalid_argument("invalid Compact coordination config");
  }
  uint64_t counter(uint32_t phase) const {
    if (phase >= kPhases) throw std::out_of_range("Compact phase counter limit");
    return kOffset+32+uint64_t(phase)*16;
  }
  template<class Access> task<> prepare(Access &io) const {
    validate();
    // Only the run owner CN0 may do this before publication; fresh MN required.
    co_await io.store(kOffset,0);
    for (uint64_t off=8;off<kBytes;off+=8) co_await io.store(kOffset+off,0);
  }
  template<class Access> task<> publish_root(Access &io,uint64_t root) const {
    validate();
    if (!root) throw std::invalid_argument("null published Compact root");
    co_await io.store(kOffset+8,root);
    co_await io.store(kOffset,epoch); // root publication precedes ready marker
  }
  template<class Access> task<> failed(Access &io,uint32_t cn,uint32_t phase) const {
    validate();
    co_await io.store(kOffset+24,(uint64_t(cn)+1)<<32 | phase);
    co_await io.store(kOffset+16,epoch); // detail before failure release marker
  }
  template<class Access> task<> check_failure(Access &io) const {
    if ((co_await io.load(kOffset+16))==epoch) {
      const auto detail=co_await io.load(kOffset+24);
      throw std::runtime_error("Compact peer failure info="+std::to_string(detail));
    }
  }
  using Clock=std::chrono::steady_clock;
  template<class Access> task<> pending(Access &io,Clock::time_point deadline) const {
    co_await check_failure(io);
    if (Clock::now()>=deadline) throw std::runtime_error("Compact coordination timeout");
    co_await io.pause();
  }
  template<class Access> task<uint64_t> wait_root(Access &io) const {
    validate();
    const auto deadline=Clock::now()+std::chrono::milliseconds(timeout_ms);
    for (;;) {
      co_await check_failure(io);
      if ((co_await io.load(kOffset))==epoch) {
        const auto root=co_await io.load(kOffset+8);
        if (root && (co_await io.load(kOffset))==epoch) co_return root;
      }
      co_await pending(io,deadline);
    }
  }
  template<class Access> task<> start(Access &io,uint32_t id,uint32_t phase) const {
    validate();
    if (id>=sources) throw std::out_of_range("Compact start participant");
    const auto off=counter(phase);
    const auto deadline=Clock::now()+std::chrono::milliseconds(timeout_ms);
    for (;;) {
      co_await check_failure(io);
      if (co_await io.cas(off,id,id+1)) break;
      co_await pending(io,deadline);
    }
    // Ordered ticket arrival is the existing SMART logic. Persist a separate
    // release marker: a zero-work last participant can stop before another
    // starter samples the transient full counter. The marker is never reused.
    if (id+1==sources) co_await io.store(off+8,1);
    for (;;) {
      co_await check_failure(io);
      if ((co_await io.load(off+8))==1) co_return;
      co_await pending(io,deadline);
    }
  }
  template<class Access> task<> stop(Access &io,uint32_t id,uint32_t phase) const {
    validate();
    if (id>=sources) throw std::out_of_range("Compact stop participant");
    const auto off=counter(phase);
    const auto deadline=Clock::now()+std::chrono::milliseconds(timeout_ms);
    for (;;) {
      co_await check_failure(io);
      if (co_await io.cas(off,id+1,id)) break; // reverse ticket departure
      co_await pending(io,deadline);
    }
    for (;;) {
      co_await check_failure(io);
      if ((co_await io.load(off))==0) co_return;
      co_await pending(io,deadline);
    }
  }
  // Call once per CN, after every local timed source has returned.
  // No source-level stop polling can contend with still-running local work.
  template<class Access> task<> stop_cn(Access &io,uint32_t local_sources,uint32_t phase) const {
    static_assert(std::is_same_v<decltype(io.cas(0,0,0)),task<bool>>,"Compact CAS returns success bool");
    validate();
    if(!local_sources||local_sources>sources||sources%local_sources)
      throw std::invalid_argument("Compact stop_cn participant count");
    const auto off=counter(phase);
    const auto deadline=Clock::now()+std::chrono::milliseconds(timeout_ms);
    for(;;){
      co_await check_failure(io);
      if(Clock::now()>=deadline)throw std::runtime_error("Compact stop_cn arrival timeout");
      auto value=co_await io.load(off);
      if(value<local_sources||value>sources||value%local_sources)
        throw std::runtime_error("Compact stop_cn counter invariant");
      if(co_await io.cas(off,value,value-local_sources))break;
      co_await io.pause();
    }
    for(;;){
      co_await check_failure(io);
      if((co_await io.load(off))==0)co_return;
      if(Clock::now()>=deadline)throw std::runtime_error("Compact stop_cn completion timeout");
      // This runs on the quiescent main thread, not an active worker event loop.
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
  }

};
} // namespace dmindex::runtime::compact
