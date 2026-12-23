#include "dmindex/replay/wall_perf.h"
#pragma once

#include "dmindex/rdma/native.h"

#include <array>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace index_bench::deft {

enum class DeftRdmaPurpose : uint8_t {
  Other,
  Metadata,
  Page,
  Record,
  Lock,
  Publish,
};

struct DeftRemoteRead {
  // Encoded Deft address: high bits select the MN, low tag bits must be zero.
  uint64_t offset = 0;
  void* local = nullptr;
  uint32_t len = 0;
  // Other inherits read_batch()'s fallback purpose. An explicit value enables
  // one ordered doorbell to retain per-WQE Record/Page accounting.
  DeftRdmaPurpose purpose = DeftRdmaPurpose::Other;
};

inline constexpr DeftRdmaPurpose deft_effective_read_purpose(
    const DeftRemoteRead& read,
    DeftRdmaPurpose fallback = DeftRdmaPurpose::Other) noexcept {
  return read.purpose == DeftRdmaPurpose::Other ? fallback : read.purpose;
}

struct DeftRdmaStats {
  static constexpr size_t kMaxMemoryNodes = 8;
  // Awaited completion groups, classified by the signaled WQE that completes
  // the group. Unsignaled/pure WQEs are counted only when a later signaled WQE
  // harvests them, so the three counters are mutually exclusive RTT rounds.
  uint64_t read_completion_groups = 0;
  uint64_t write_completion_groups = 0;
  uint64_t atomic_completion_groups = 0;
  // Logical awaited read waves. One read_batch call is one dependency stage
  // even if it is split by MN or doorbell capacity into several completions.
  uint64_t dependent_address_stages = 0;
  uint64_t read_ops = 0;
  uint64_t read_bytes = 0;
  uint64_t read_doorbell_batches = 0;
  uint64_t read_doorbell_wqes = 0;
  uint64_t read_doorbell_bytes = 0;
  // One signaled read harvests the preceding unsignaled masked FAA. Count the
  // completion group separately so WQEs are not mistaken for RTTs.
  uint64_t faa_read_batches = 0;
  uint64_t faa_read_wqes = 0;
  uint64_t write_ops = 0;
  uint64_t write_bytes = 0;
  uint64_t pure_read_ops = 0;
  uint64_t pure_write_ops = 0;
  uint64_t cas_ops = 0;
  uint64_t cas_mask_ops = 0;
  uint64_t faa_ops = 0;
  uint64_t faa_mask_ops = 0;
  uint64_t metadata_read_ops = 0;
  uint64_t metadata_read_bytes = 0;
  uint64_t page_read_ops = 0;
  uint64_t page_read_bytes = 0;
  uint64_t record_read_ops = 0;
  uint64_t record_read_bytes = 0;
  uint64_t metadata_write_ops = 0;
  uint64_t metadata_write_bytes = 0;
  uint64_t page_write_ops = 0;
  uint64_t page_write_bytes = 0;
  uint64_t record_write_ops = 0;
  uint64_t record_write_bytes = 0;
  uint64_t lock_atomic_ops = 0;
  uint64_t publish_atomic_ops = 0;
  uint64_t other_atomic_ops = 0;
  uint64_t remote_alloc_ops = 0;
  uint64_t remote_alloc_bytes = 0;
  uint64_t page_alloc_ops = 0;
  uint64_t page_alloc_bytes = 0;
  std::array<uint64_t, kMaxMemoryNodes> read_ops_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> read_bytes_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> write_ops_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> write_bytes_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> atomic_ops_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> remote_alloc_ops_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> remote_alloc_bytes_by_mn{};
};

inline void deft_record_dependent_address_stage(
    DeftRdmaStats& stats, size_t logical_reads = 1) noexcept {
  if (logical_reads != 0) ++stats.dependent_address_stages;
}

struct DeftRemoteRegion {
  uint64_t base = 0;
  uint64_t len = 0;
};

class DeftRdmaCtx {
 public:
  dmindex::perf::Perf perf; // owned by this source/coroutine; reset at phase boundaries
 public:
  DeftRdmaCtx(rdma_client* client, rdma_ctx* ctx, BufferAlloc* alloc,
              std::vector<DeftRemoteRegion> remote_regions,
              uint8_t preferred_mem_id = 0);

  [[nodiscard]] rdma_client* client() const noexcept { return client_; }
  [[nodiscard]] rdma_ctx* rdma_ctx_ptr() const noexcept { return ctx_; }
  [[nodiscard]] BufferAlloc* buffer_alloc() const noexcept { return alloc_; }
  [[nodiscard]] uint32_t num_memory_nodes() const noexcept {
    return static_cast<uint32_t>(remote_regions_.size());
  }
  [[nodiscard]] uint64_t remote_base(uint8_t mem_id = 0) const noexcept {
    return remote_regions_[mem_id].base;
  }
  [[nodiscard]] uint64_t remote_len(uint8_t mem_id = 0) const noexcept {
    return remote_regions_[mem_id].len;
  }

  // Reserve one private slice per MN for this coroutine. Allocations rotate
  // across those slices, balancing records/pages without a shared allocator.
  void init_remote_page_slices(uint64_t alloc_start_offset,
                               uint64_t page_size,
                               uint32_t global_coro_id,
                               uint32_t total_coros);
  [[nodiscard]] bool allocate_remote_bytes(uint64_t bytes, uint64_t alignment,
                                           uint64_t& out_offset) noexcept;
  [[nodiscard]] bool allocate_remote_page(uint64_t page_size,
                                          uint64_t& out_offset) noexcept;

  [[nodiscard]] r_addr make_raddr(uint64_t offset) const noexcept;

  task<> read(uint64_t offset, void* lbuf, uint32_t len,
              DeftRdmaPurpose purpose = DeftRdmaPurpose::Other);
  task<> read_batch(
      const std::vector<DeftRemoteRead>& reads,
      DeftRdmaPurpose purpose = DeftRdmaPurpose::Other);
  void read_no_wait(uint64_t offset, void* lbuf, uint32_t len,
                    DeftRdmaPurpose purpose = DeftRdmaPurpose::Other);
  task<> write(uint64_t offset, const void* lbuf, uint32_t len,
               DeftRdmaPurpose purpose = DeftRdmaPurpose::Other);
  void write_no_wait(uint64_t offset, const void* lbuf, uint32_t len,
                     DeftRdmaPurpose purpose = DeftRdmaPurpose::Other);
  task<bool> cas(uint64_t offset, uint64_t& cmp, uint64_t swap,
                 DeftRdmaPurpose purpose = DeftRdmaPurpose::Other);
  void cas_mask_no_wait(uint64_t offset, uint64_t* cmp, uint64_t swap,
                        uint64_t mask,
                        DeftRdmaPurpose purpose = DeftRdmaPurpose::Other);
  task<uint64_t> faa(uint64_t offset, uint64_t add,
                     DeftRdmaPurpose purpose = DeftRdmaPurpose::Other);
  task<uint64_t> faa_mask(
      uint64_t offset, uint64_t add, uint64_t mask,
      DeftRdmaPurpose purpose = DeftRdmaPurpose::Other);
  task<uint64_t> faa_mask_then_read(
      uint64_t faa_offset, uint64_t add, uint64_t mask, uint64_t* old,
      uint64_t read_offset, void* read_buf, uint32_t read_len,
      DeftRdmaPurpose faa_purpose = DeftRdmaPurpose::Other,
      DeftRdmaPurpose read_purpose = DeftRdmaPurpose::Other);
  void faa_mask_no_wait(uint64_t offset, uint64_t add, uint64_t mask,
                        uint64_t* old,
                        DeftRdmaPurpose purpose = DeftRdmaPurpose::Other);
  [[nodiscard]] DeftRdmaStats stats() const noexcept { return stats_; }

 private:
  struct RemoteAllocSlice {
    uint64_t start = 0;
    uint64_t end = 0;
    uint64_t now = 0;
  };

  void check_remote_bounds(const char* op, uint64_t offset,
                           uint32_t len) const;
  void check_local_bounds(const char* op, const void* lbuf,
                          uint32_t len) const;
  void record_read_purpose(DeftRdmaPurpose purpose, uint64_t ops,
                           uint64_t bytes) noexcept;
  void record_write_purpose(DeftRdmaPurpose purpose, uint64_t ops,
                            uint64_t bytes) noexcept;
  void record_atomic_purpose(DeftRdmaPurpose purpose) noexcept;

  rdma_client* client_ = nullptr;
  rdma_ctx* ctx_ = nullptr;
  BufferAlloc* alloc_ = nullptr;
  std::vector<DeftRemoteRegion> remote_regions_;
  std::vector<RemoteAllocSlice> alloc_slices_;
  uint8_t next_alloc_mem_id_ = 0;
  DeftRdmaStats stats_;
};

class DeftClient {
 public:
  DeftClient(DeftRdmaCtx* ctx, void* local_buf, uint64_t local_buf_size)
      : ctx_(ctx), local_buf_(local_buf), local_buf_size_(local_buf_size) {}

  [[nodiscard]] DeftRdmaCtx* rdma_ctx() const noexcept { return ctx_; }
  [[nodiscard]] void* local_buf() const noexcept { return local_buf_; }
  [[nodiscard]] uint64_t local_buf_size() const noexcept {
    return local_buf_size_;
  }

 private:
  DeftRdmaCtx* ctx_ = nullptr;
  void* local_buf_ = nullptr;
  uint64_t local_buf_size_ = 0;
};


} // namespace index_bench::deft

#include "dmindex/runtime/adapters/deft/rdma_cluster.h"
