#pragma once
#include "extent/tree_extent_wire.h"
#include <atomic>

namespace index_bench::tree_extent {
// Local hint only. All mutable words are atomic; generation sampling does not
// license racing on plain data. SC word ordering makes the before/after state
// test reject a read crossing ANY writer word store. Lifetime belongs to Value.
struct TerminalRefSlot {
  struct Snapshot { ExtentRef ref; uint64_t version=0, state=0; };
  std::atomic<uint64_t> address{0}, layout{0}, remote_version{0}, state{0};
  static uint64_t pack(ExtentRef ref) {
    return (uint64_t(ref.generation)<<32)|ref.encoded_layout;
  }
  void initialize(ExtentRef ref,uint64_t version) {
    address.store(addr_raw(ref.extent_addr));layout.store(pack(ref));
    remote_version.store(version);state.store(6,std::memory_order_seq_cst);
  }
  bool read(Snapshot &out) const {
    const auto before=state.load(std::memory_order_seq_cst);
    if((before&3)!=2)return false;
    const auto raw=address.load(std::memory_order_seq_cst);
    const auto bits=layout.load(std::memory_order_seq_cst);
    const auto version=remote_version.load(std::memory_order_seq_cst);
    if(state.load(std::memory_order_seq_cst)!=before)return false;
    out={ExtentRef{addr_from_raw(raw),uint32_t(bits>>32),uint32_t(bits)},version,before};
    return true;
  }
  bool update(uint64_t version,ExtentRef expected,ExtentRef desired) {
    auto before=state.load(std::memory_order_seq_cst);
    if((before&1)||before>UINT64_MAX-4 ||
       !state.compare_exchange_strong(before,before|1,std::memory_order_seq_cst))return false;
    const auto prior=remote_version.load(std::memory_order_seq_cst);
    if(prior>version) {state.store(before,std::memory_order_seq_cst);return false;}
    const bool match=(before&2) &&
        ((address.load()==addr_raw(expected.extent_addr) && layout.load()==pack(expected)) ||
         (address.load()==addr_raw(desired.extent_addr) && layout.load()==pack(desired)));
    if(!match) {
      remote_version.store(version,std::memory_order_seq_cst);
      state.store((before+4)&~uint64_t(3),std::memory_order_seq_cst);return false;
    }
    address.store(addr_raw(desired.extent_addr),std::memory_order_seq_cst);
    layout.store(pack(desired),std::memory_order_seq_cst);
    remote_version.store(version,std::memory_order_seq_cst);
    state.store(((before+4)&~uint64_t(3))|2,std::memory_order_seq_cst);return true;
  }
  bool invalidate(const Snapshot &old) {
    auto before=old.state;
    if(before>UINT64_MAX-4 || !state.compare_exchange_strong(before,before|1,std::memory_order_seq_cst))return false;
    state.store((old.state+4)&~uint64_t(3),std::memory_order_seq_cst);return true;
  }
};
static_assert(sizeof(TerminalRefSlot)==32);
} // namespace index_bench::tree_extent
