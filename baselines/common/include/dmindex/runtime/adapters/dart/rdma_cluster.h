#pragma once
#include "aiordma.h"
#include "buffer_alloc.h"
#include "rdma_ctx.h"
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace index_bench::dart {
class DartRdmaCtx;
class DartClient;

class DartRdmaCluster {
 public:
  DartRdmaCluster(const std::string& dev_name, int ib_port, int gid_idx,
                  uint32_t thread_per_compute, uint32_t coro_per_thread,
                  uint32_t num_comp_node, uint32_t machine_id,
                  const std::vector<std::string>& hosts,
                  const std::vector<int>& ports,
                  uint32_t mr_id, uint64_t tempmp_size,
                  uint64_t buf_per_coro_mb, int max_coro, int cq_size);

  ~DartRdmaCluster();

  DartRdmaCluster(const DartRdmaCluster&) = delete;
  DartRdmaCluster& operator=(const DartRdmaCluster&) = delete;

  [[nodiscard]] rdma_dev* device() noexcept { return dev_.get(); }
  [[nodiscard]] uint32_t num_mem_machine() const noexcept {
    return num_mem_machine_;
  }

  [[nodiscard]] DartRdmaCtx* ctx(uint32_t thread_id,
                                 uint32_t coro_id = 0) noexcept;
  [[nodiscard]] rdma_client* client(uint32_t thread_id) noexcept;
  [[nodiscard]] DartClient* dart_client(uint32_t thread_id,
                                        uint32_t coro_id = 0) noexcept;

 private:
  static constexpr size_t kBytesPerMB = 1024ULL * 1024ULL;

  std::unique_ptr<rdma_dev> dev_;
  uint32_t thread_per_compute_ = 1;
  uint32_t coro_per_thread_ = 1;
  uint32_t num_comp_node_ = 1;
  uint32_t machine_id_ = 0;
  uint32_t num_mem_machine_ = 1;

  std::vector<std::unique_ptr<rdma_client>> clients_;
  std::vector<std::vector<rdma_conn*>> thread_conns_;
  std::vector<ibv_mr*> local_mrs_;

  std::vector<std::unique_ptr<rdma_ctx>> ctxs_;
  std::vector<std::unique_ptr<BufferAlloc>> allocs_;
  std::vector<std::unique_ptr<DartRdmaCtx>> dart_ctxs_;
  std::vector<std::unique_ptr<DartClient>> dart_clients_;

  std::vector<rdma_rmr> rmrs_;
};

}  // namespace index_bench::dart
