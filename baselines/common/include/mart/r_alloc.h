#pragma once
#include "r_addr.h"
#include "util.h"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <mutex>
#include <stdint.h>
#include <vector>

struct rdma_rmr;














constexpr uint64_t UPPER_REGION_SIZE = (1 << 20) * 200;

struct r_alloc_region {
  r_addr s_addr;
  uint64_t total_len;
  uint64_t offset;

  r_alloc_region() : r_alloc_region(r_addr(0, 0), 0, 0) {}

  r_alloc_region(r_addr s, uint64_t len, uint64_t off)
      : s_addr(s), total_len(len), offset(off) {}
};

// A CN-local pool used only after a thread exhausts its statically assigned
// regions.  Acquiring a coarse chunk is rare (hundreds of MiB per acquisition),
// so the mutex is not part of the per-record allocation hot path.
class RAllocOverflowPool {
public:
  struct Snapshot {
    uint64_t total_bytes = 0;
    uint64_t granted_bytes = 0;

    uint64_t remaining_bytes() const {
      return total_bytes >= granted_bytes ? total_bytes - granted_bytes : 0;
    }
  };

  void AddRRegion(r_addr start, uint64_t len) {
    std::lock_guard<std::mutex> guard(mutex_);
    regions_.emplace_back(start, len, 0);
    total_bytes_ += len;
  }

  r_alloc_region Acquire(uint64_t min_bytes, uint64_t chunk_bytes) {
    std::lock_guard<std::mutex> guard(mutex_);
    if (regions_.empty()) return {};

    const uint64_t align = (1ULL << ALLOC_ALLIGN_BIT) - 1;
    const uint64_t requested = std::max(min_bytes + align, chunk_bytes);
    for (size_t attempt = 0; attempt < regions_.size(); ++attempt) {
      next_region_ = (next_region_ + 1) % regions_.size();
      auto &source = regions_[next_region_];
      const uint64_t aligned_offset = (source.offset + align) & ~align;
      if (aligned_offset >= source.total_len) continue;
      const uint64_t remaining = source.total_len - aligned_offset;
      if (remaining < min_bytes) continue;
      const uint64_t granted = std::min(requested, remaining);
      r_addr start = source.s_addr;
      start.p_addr += aligned_offset;
      source.offset = aligned_offset + granted;
      granted_bytes_ += granted;
      return r_alloc_region(start, granted, 0);
    }
    return {};
  }

  Snapshot snapshot() const {
    std::lock_guard<std::mutex> guard(mutex_);
    return Snapshot{total_bytes_, granted_bytes_};
  }

private:
  mutable std::mutex mutex_;
  std::vector<r_alloc_region> regions_;
  size_t next_region_ = 0;
  uint64_t total_bytes_ = 0;
  uint64_t granted_bytes_ = 0;
};

class RAlloc {
public:
  std::vector<rdma_rmr> *rmrs;
  std::vector<r_alloc_region> regions;
  uint32_t last_region;
  int num_region;
  int cli_id;
  int coro_id;
  RAllocOverflowPool *overflow_pool;
  uint64_t overflow_chunk_bytes;
  bool overflow_active;

public:
  RAlloc(int _cli_id = 0, int _coro_id = 0,
         std::vector<rdma_rmr> *rmrs = nullptr)
      : rmrs(rmrs), regions(0), last_region(0), num_region(0),
        cli_id(_cli_id), coro_id(_coro_id), overflow_pool(nullptr),
        overflow_chunk_bytes(0), overflow_active(false) {}

  void AddRRegion(r_addr s, uint64_t len) {
    regions.emplace_back(s, len, 0);
    num_region++;
  }

  void SetOverflowPool(RAllocOverflowPool *pool, uint64_t chunk_bytes) {
    overflow_pool = pool;
    overflow_chunk_bytes = chunk_bytes;
  }


  r_addr round_alloc(uint64_t size, bool align = false) {
    last_region = (last_region + 1) % num_region;
    return alloc(last_region, size, align);
  }


  r_addr round_alloc_align(uint64_t size) {
    if (overflow_active) {
      r_addr result = alloc_align(last_region, size);
      if (result != r_addr::Null()) return result;
    }
    const uint32_t region_count = static_cast<uint32_t>(num_region);
    if (!overflow_active) {
      for (uint32_t attempt = 0; attempt < region_count; ++attempt) {
        last_region = (last_region + 1) % region_count;
        r_addr result = alloc_align(last_region, size);
        if (result != r_addr::Null()) return result;
      }
    }
    if (overflow_pool != nullptr) {
      r_alloc_region chunk =
          overflow_pool->Acquire(size, overflow_chunk_bytes);
      if (chunk.total_len != 0) {
        AddRRegion(chunk.s_addr, chunk.total_len);
        last_region = static_cast<uint32_t>(num_region - 1);
        overflow_active = true;
        return alloc_align(last_region, size);
      }
    }
    return r_addr::Null();
  }

  r_addr round_alloc_align(uint64_t size, uint32_t align_bits) {
    if (num_region <= 0) return r_addr::Null();
    if (overflow_active) {
      r_addr result = alloc_align(last_region, size, align_bits);
      if (result != r_addr::Null()) return result;
    }
    const uint32_t region_count = static_cast<uint32_t>(num_region);
    if (!overflow_active) {
      for (uint32_t attempt = 0; attempt < region_count; ++attempt) {
        last_region = (last_region + 1) % region_count;
        r_addr result = alloc_align(last_region, size, align_bits);
        if (result != r_addr::Null()) return result;
      }
    }
    if (overflow_pool != nullptr) {
      r_alloc_region chunk =
          overflow_pool->Acquire(size, overflow_chunk_bytes);
      if (chunk.total_len != 0) {
        AddRRegion(chunk.s_addr, chunk.total_len);
        last_region = static_cast<uint32_t>(num_region - 1);
        overflow_active = true;
        return alloc_align(last_region, size, align_bits);
      }
    }
    return r_addr::Null();
  }

  r_addr alloc(uint32_t mem_id, uint64_t size, bool align = false) {
    auto &target_region = regions[mem_id];
    r_addr res(target_region.s_addr);
    res.p_addr += target_region.offset;
    if (align)
      res.p_addr = (res.p_addr + 7) & (~7llu);

    target_region.offset = res.p_addr - target_region.s_addr.p_addr + size;

    if (target_region.offset >= target_region.total_len)
      PRINTLN("no more free space in remote region");

    return res;
  }







  r_addr alloc_align(uint32_t mem_id, uint64_t size) {
    return alloc_align(mem_id, size, ALLOC_ALLIGN_BIT);
  }

  r_addr alloc_align(uint32_t mem_id, uint64_t size, uint32_t align_bits) {
    assert(align_bits < 63);
    auto &target_region = regions[mem_id];
    r_addr res(target_region.s_addr);
    res.p_addr += target_region.offset;
    uint64_t align = (1ULL << align_bits) - 1;
    res.p_addr = (res.p_addr + align) & (~align);

    const uint64_t next_offset =
        res.p_addr - target_region.s_addr.p_addr + size;
    if (next_offset > target_region.total_len) {
      return r_addr::Null();
    }

    target_region.offset = next_offset;

    return res;
  }


  r_addr next_avail_addr(bool align = true) {
    uint32_t mem_id = (last_region + 1) % num_region;
    auto &target_region = regions[mem_id];
    r_addr res(target_region.s_addr);
    res.p_addr += target_region.offset;
    if (align) {
      uint64_t align = (1 << ALLOC_ALLIGN_BIT) - 1;
      res.p_addr = (res.p_addr + align) & (~align);
    }
    return res;
  }



  r_addr next_avail_addr_at(uint8_t mem_id, bool align = true) {
    auto &target_region = regions[mem_id];
    r_addr res(target_region.s_addr);
    res.p_addr += target_region.offset;
    if (align) {
      uint64_t align = (1 << ALLOC_ALLIGN_BIT) - 1;
      res.p_addr = (res.p_addr + align) & (~align);
    }
    return res;
  }
};
