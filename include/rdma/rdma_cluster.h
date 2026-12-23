#pragma once
#include "aiordma.h"
#include "buffer_alloc.h"
#include "rdma_ctx.h"
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace index_bench::bltree {
class BlTreeRdmaCtx;
class BlTreeRdmaCluster {
 public:
  BlTreeRdmaCluster(const std::string& dev_name, int ib_port, int gid_idx,
                    uint32_t thread_per_compute, uint32_t coro_per_thread,
                    uint32_t num_mem_machine, const std::string& host,
                    int port, uint32_t mr_id, uint64_t tempmp_size,
                    uint64_t buf_per_coro_mb, int max_coro, int cq_size);
  ~BlTreeRdmaCluster();

  BlTreeRdmaCluster(const BlTreeRdmaCluster&) = delete;
  BlTreeRdmaCluster& operator=(const BlTreeRdmaCluster&) = delete;

  [[nodiscard]] BlTreeRdmaCtx* rdma_context(uint32_t thread_id,
                                            uint32_t coro_id = 0) noexcept;
  [[nodiscard]] void* local_buf(uint32_t thread_id,
                                uint32_t coro_id = 0) noexcept;
  [[nodiscard]] uint64_t local_buf_size(uint32_t thread_id,
                                        uint32_t coro_id = 0) const noexcept;

 private:
  static constexpr size_t kBytesPerMB = 1024ULL * 1024ULL;

  std::unique_ptr<rdma_dev> dev_;
  uint32_t thread_per_compute_ = 1;
  uint32_t coro_per_thread_ = 1;

  std::vector<std::unique_ptr<rdma_client>> clients_;
  std::vector<std::vector<rdma_conn*>> thread_conns_;
  std::vector<ibv_mr*> local_mrs_;
  std::vector<std::unique_ptr<rdma_ctx>> ctxs_;
  std::vector<std::unique_ptr<BufferAlloc>> allocs_;
  std::vector<std::unique_ptr<BlTreeRdmaCtx>> bltree_ctxs_;
  std::vector<rdma_rmr> rmrs_;
};
}  // namespace index_bench::bltree
