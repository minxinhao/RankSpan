#pragma once

#include "dart/dart_rdma_ctx.h"

#include <cstddef>
#include <cstdint>

namespace index_bench {
namespace dart {

// Per-coroutine client state.  Holds the RDMA context, the registered local
// staging buffer used by coroutine RDMA operations, and forwards remote
// allocation requests to the context allocator.
class DartClient {
 public:
  DartClient(DartRdmaCtx* ctx, void* local_buf, uint64_t local_buf_size)
      : ctx_(ctx),
        local_buf_(local_buf),
        local_buf_size_(local_buf_size) {}

  [[nodiscard]] DartRdmaCtx* rdma_ctx() const noexcept { return ctx_; }
  [[nodiscard]] void* local_buf() const noexcept { return local_buf_; }
  [[nodiscard]] uint64_t local_buf_size() const noexcept { return local_buf_size_; }
  void set_max_doorbell_reads(uint32_t reads) noexcept {
    max_doorbell_reads_ = reads == 0 ? 1 : reads;
  }
  [[nodiscard]] uint32_t max_doorbell_reads() const noexcept {
    return max_doorbell_reads_;
  }

  [[nodiscard]] bool malloc_remote(
      uint32_t size, uint64_t& out_fptr,
      DartRemoteAllocKind kind = DartRemoteAllocKind::Other) {
    return ctx_->malloc_remote(size, out_fptr, kind);
  }

 private:
  DartRdmaCtx* ctx_;
  void* local_buf_;
  uint64_t local_buf_size_;
  uint32_t max_doorbell_reads_ = 60;
};

} // namespace dart
} // namespace index_bench
