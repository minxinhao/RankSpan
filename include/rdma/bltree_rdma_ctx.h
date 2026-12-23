#pragma once

#include "aiordma.h"
#include "buffer_alloc.h"
#include "rdma_ctx.h"
#include "r_addr.h"

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace index_bench::bltree {

struct BlTreeRemoteSegment {
  uint64_t base = 0;
  uint64_t len = 0;
  uint32_t rkey = 0;
};

struct BlTreeRdmaReadReq {
  uint64_t offset = 0;
  void* local = nullptr;
  uint32_t len = 0;
};

struct BlTreeRdmaWriteReq {
  uint64_t offset = 0;
  const void* local = nullptr;
  uint32_t len = 0;
};

class BlTreeRdmaCtx {
 public:
  // The shared RDMA helper currently creates QPs with max_send_wr=64. Keep one
  // doorbell chain comfortably below that limit so REMIX range scans cannot
  // overfill the send queue when a direct-flush partition has many SSTs.
  static constexpr size_t kMaxDoorbellReadBatch = 32;

  BlTreeRdmaCtx(rdma_client* client, rdma_ctx* ctx, BufferAlloc* alloc,
                std::vector<BlTreeRemoteSegment> remote_segments);

  [[nodiscard]] rdma_client* client() const noexcept { return client_; }
  [[nodiscard]] rdma_ctx* raw_ctx() const noexcept { return ctx_; }
  [[nodiscard]] rdma_conn* conn() const noexcept;
  [[nodiscard]] BufferAlloc* buffer_alloc() const noexcept { return alloc_; }
  [[nodiscard]] uint32_t lkey() const noexcept;
  [[nodiscard]] uint32_t remote_rkey() const noexcept { return remote_rkey_; }
  [[nodiscard]] uint64_t remote_base() const noexcept { return remote_base_; }
  [[nodiscard]] uint64_t remote_len() const noexcept { return remote_len_; }
  [[nodiscard]] const std::vector<BlTreeRemoteSegment>& remote_segments()
      const noexcept {
    return remote_segments_;
  }

  [[nodiscard]] r_addr make_raddr(uint64_t offset) const noexcept;

  task<> read(uint64_t offset, void* lbuf, uint32_t len);
  task<bool> try_doorbell_read_same_mn(
      const std::vector<BlTreeRdmaReadReq>& reads);
  task<> write(uint64_t offset, const void* lbuf, uint32_t len);
  task<bool> try_doorbell_write_same_mn(
      const std::vector<BlTreeRdmaWriteReq>& writes);
  task<uint64_t> faa(uint64_t offset, uint64_t add);
  task<bool> cas_n(uint64_t offset, uint64_t cmp, uint64_t swap);

 private:
  [[nodiscard]] std::pair<r_addr, uint64_t> map_offset(uint64_t offset) const;
  void check_remote_bounds(const char* op, uint64_t offset,
                           uint32_t len) const;
  void check_local_bounds(const char* op, const void* lbuf,
                          uint32_t len) const;

  rdma_client* client_ = nullptr;
  rdma_ctx* ctx_ = nullptr;
  BufferAlloc* alloc_ = nullptr;
  uint32_t remote_rkey_ = 0;
  uint64_t remote_base_ = 0;
  uint64_t remote_len_ = 0;
  std::vector<BlTreeRemoteSegment> remote_segments_;
};


} // namespace index_bench::bltree

#include "rdma_cluster.h"
