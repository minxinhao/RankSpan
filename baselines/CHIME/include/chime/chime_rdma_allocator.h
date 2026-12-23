#pragma once

#include "chime/chime_rdma_layout.h"

#include "r_alloc.h"

#include <array>
#include <cassert>
#include <cstdint>
#include <stdexcept>
#include <vector>

namespace chime_index {

inline ChimePackedGAddr chime_pack_r_addr(r_addr addr) {
  return ChimePackedGAddr::pack(addr.mem_id, addr.p_addr);
}

inline r_addr chime_unpack_r_addr(ChimePackedGAddr addr) {
  return r_addr(addr.mem_id(), addr.p_addr());
}

enum class ChimeRemotePageKind : uint8_t {
  Leaf,
  Internal,
};

struct ChimeRemotePageAllocation {
  ChimeRemotePageKind kind = ChimeRemotePageKind::Leaf;
  r_addr addr;
  ChimePackedGAddr packed_addr;
  uint32_t bytes = 0;
  uint64_t lock_offset = 0;

  r_addr lock_addr() const { return addr + lock_offset; }

  bool valid() const { return packed_addr.valid() && addr != r_addr::Null(); }
};

struct ChimeRemotePageInterval {
  ChimeRemotePageKind kind = ChimeRemotePageKind::Leaf;
  r_addr addr;
  uint32_t bytes = 0;
  uint64_t lock_offset = 0;
  uint64_t source_id = 0;
  uint64_t sequence = 0;
};

enum class ChimeRemotePageAddressClass : uint8_t {
  NotPage = 0,
  LeafBody = 1,
  LeafLock = 2,
  InternalBody = 3,
  InternalLock = 4,
};

struct ChimeRemotePageAddressMatch {
  ChimeRemotePageAddressClass address_class =
      ChimeRemotePageAddressClass::NotPage;
  const ChimeRemotePageInterval *interval = nullptr;
};

inline ChimeRemotePageAddressMatch chime_classify_page_interval(
    const ChimeRemotePageInterval &interval, r_addr target) {
  if (interval.addr.mem_id != target.mem_id ||
      target.p_addr < interval.addr.p_addr ||
      target.p_addr >= interval.addr.p_addr + interval.bytes) {
    return {};
  }
  const bool in_lock =
      target.p_addr >= interval.addr.p_addr + interval.lock_offset &&
      target.p_addr <
          interval.addr.p_addr + interval.lock_offset + sizeof(uint64_t);
  if (interval.kind == ChimeRemotePageKind::Leaf) {
    return {in_lock ? ChimeRemotePageAddressClass::LeafLock
                    : ChimeRemotePageAddressClass::LeafBody,
            &interval};
  }
  return {in_lock ? ChimeRemotePageAddressClass::InternalLock
                  : ChimeRemotePageAddressClass::InternalBody,
          &interval};
}

// Quiescent-only merged view. Call merge() only after allocation workers have
// stopped; classify() preserves the first interval in merge order.
class ChimeRemotePageIntervalLedger {
public:
  void merge(const std::vector<ChimeRemotePageInterval> &intervals) {
    intervals_.insert(intervals_.end(), intervals.begin(), intervals.end());
  }

  const std::vector<ChimeRemotePageInterval> &intervals() const {
    return intervals_;
  }

  ChimeRemotePageAddressMatch classify(r_addr target) const {
    for (const ChimeRemotePageInterval &interval : intervals_) {
      ChimeRemotePageAddressMatch match =
          chime_classify_page_interval(interval, target);
      if (match.address_class != ChimeRemotePageAddressClass::NotPage) {
        return match;
      }
    }
    return {};
  }

private:
  std::vector<ChimeRemotePageInterval> intervals_;
};

struct ChimeRemotePageAllocatorStats {
  static constexpr size_t kMaxMemoryNodes = 8;
  uint64_t leaf_pages = 0;
  uint64_t internal_pages = 0;
  uint64_t leaf_bytes = 0;
  uint64_t internal_bytes = 0;
  std::array<uint64_t, kMaxMemoryNodes> leaf_pages_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> internal_pages_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> leaf_bytes_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> internal_bytes_by_mn{};

  void merge(const ChimeRemotePageAllocatorStats &other) {
    leaf_pages += other.leaf_pages;
    internal_pages += other.internal_pages;
    leaf_bytes += other.leaf_bytes;
    internal_bytes += other.internal_bytes;
    for (size_t i = 0; i < kMaxMemoryNodes; ++i) {
      leaf_pages_by_mn[i] += other.leaf_pages_by_mn[i];
      internal_pages_by_mn[i] += other.internal_pages_by_mn[i];
      leaf_bytes_by_mn[i] += other.leaf_bytes_by_mn[i];
      internal_bytes_by_mn[i] += other.internal_bytes_by_mn[i];
    }
  }
};

class ChimeRemotePageAllocator {
public:
  explicit ChimeRemotePageAllocator(RAlloc &allocator, uint64_t source_id = 0,
                                    bool track_allocations = false)
      : allocator_(&allocator), source_id_(source_id),
        track_allocations_(track_allocations) {}

  ChimeRemotePageAllocation allocate_leaf_page() {
    return allocate_round_robin(ChimeRemotePageKind::Leaf);
  }

  ChimeRemotePageAllocation allocate_internal_page() {
    return allocate_round_robin(ChimeRemotePageKind::Internal);
  }

  ChimeRemotePageAllocation allocate_leaf_page_at(uint8_t region_id) {
    return allocate_at(region_id, ChimeRemotePageKind::Leaf);
  }

  ChimeRemotePageAllocation allocate_internal_page_at(uint8_t region_id) {
    return allocate_at(region_id, ChimeRemotePageKind::Internal);
  }

  const ChimeRemotePageAllocatorStats &stats() const { return stats_; }

  const std::vector<ChimeRemotePageInterval> &intervals() const {
    return intervals_;
  }

  ChimeRemotePageAddressMatch classify(r_addr target) const {
    for (const ChimeRemotePageInterval &interval : intervals_) {
      ChimeRemotePageAddressMatch match =
          chime_classify_page_interval(interval, target);
      if (match.address_class != ChimeRemotePageAddressClass::NotPage) {
        return match;
      }
    }
    return {};
  }

private:
  ChimeRemotePageAllocation allocate_round_robin(ChimeRemotePageKind kind) {
    assert(allocator_ != nullptr);
    r_addr addr = allocator_->round_alloc_align(
        allocation_bytes(kind), kChimePackedAddrAlignBits);
    return record_allocation(make_allocation(kind, addr));
  }

  ChimeRemotePageAllocation allocate_at(uint8_t region_id,
                                        ChimeRemotePageKind kind) {
    assert(allocator_ != nullptr);
    r_addr addr = allocator_->alloc_align(region_id, allocation_bytes(kind),
                                          kChimePackedAddrAlignBits);
    return record_allocation(make_allocation(kind, addr));
  }

  static uint32_t allocation_bytes(ChimeRemotePageKind kind) {
    return kind == ChimeRemotePageKind::Leaf
               ? static_cast<uint32_t>(kChimeVersionedLeafAllocBytes)
               : static_cast<uint32_t>(kChimeVersionedInternalAllocBytes);
  }

  static uint64_t lock_offset(ChimeRemotePageKind kind) {
    return kind == ChimeRemotePageKind::Leaf ? kChimeVersionedLeafLockOffset
                                             : kChimeVersionedInternalLockOffset;
  }

  static ChimeRemotePageAllocation make_allocation(ChimeRemotePageKind kind,
                                                   r_addr addr) {
    if (addr == r_addr::Null()) {
      throw std::runtime_error("CHIME remote page allocator exhausted");
    }
    return ChimeRemotePageAllocation{kind, addr, chime_pack_r_addr(addr),
                                     allocation_bytes(kind),
                                     lock_offset(kind)};
  }

  ChimeRemotePageAllocation record_allocation(
      ChimeRemotePageAllocation allocation) {
    if (allocation.addr.mem_id >=
        ChimeRemotePageAllocatorStats::kMaxMemoryNodes) {
      throw std::runtime_error("CHIME page allocation MN id is out of range");
    }
    const size_t mem_id = allocation.addr.mem_id;
    if (allocation.kind == ChimeRemotePageKind::Leaf) {
      ++stats_.leaf_pages;
      stats_.leaf_bytes += allocation.bytes;
      ++stats_.leaf_pages_by_mn[mem_id];
      stats_.leaf_bytes_by_mn[mem_id] += allocation.bytes;
    } else {
      ++stats_.internal_pages;
      stats_.internal_bytes += allocation.bytes;
      ++stats_.internal_pages_by_mn[mem_id];
      stats_.internal_bytes_by_mn[mem_id] += allocation.bytes;
    }
    if (track_allocations_) {
      intervals_.push_back(ChimeRemotePageInterval{
          allocation.kind, allocation.addr, allocation.bytes,
          allocation.lock_offset, source_id_, next_sequence_++});
    }
    return allocation;
  }

  RAlloc *allocator_ = nullptr;
  ChimeRemotePageAllocatorStats stats_;
  uint64_t source_id_ = 0;
  bool track_allocations_ = false;
  uint64_t next_sequence_ = 0;
  std::vector<ChimeRemotePageInterval> intervals_;
};

} // namespace chime_index
