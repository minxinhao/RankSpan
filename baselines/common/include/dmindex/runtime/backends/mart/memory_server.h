#pragma once
#include "dmindex/runtime/backends/mart/rdma_cluster_config.h"
#include "aiordma.h"
#include "util.h"
#include <iostream>
#include <stdexcept>
#include <utility>
namespace mart_rdma {
class RdmaMemoryServer {
public:
  explicit RdmaMemoryServer(RdmaClusterConfig config)
      : config_(std::move(config)), dev_(dmindex::runtime::replay_device(nullptr), 1, config_.gid_idx),
        server_(dev_) {
    if (config_.server_port <= 0 || config_.server_port > 65535) {
      throw std::invalid_argument("server_port must be in 1..65535");
    }
    if (config_.remote_allocator_overflow_percent >= 100) {
      throw std::invalid_argument(
          "remote allocator overflow percent must be below 100");
    }
    if (config_.remote_allocator_overflow_percent != 0 &&
        config_.remote_allocator_overflow_chunk_bytes == 0) {
      throw std::invalid_argument(
          "remote allocator overflow chunk bytes must be positive");
    }
    remote_mr_ =
        dev_.reg_mr(config_.remote_mr_id, config_.remote_bytes());
    if (remote_mr_ == nullptr) {
      throw std::runtime_error("failed to register remote RDMA memory");
    }
  }

  ~RdmaMemoryServer() {
    stop();
    if (remote_mr_ != nullptr) {
      rdma_free_mr(remote_mr_);
      remote_mr_ = nullptr;
    }
  }

  void start() {
    if (started_) {
      return;
    }
    PRINTLN("memory region: id:{} s_addr:{:x} size:{}GB",
            config_.remote_mr_id, reinterpret_cast<uint64_t>(remote_mr_->addr),
            config_.memory_gb);
    server_.start_serve(nullptr, 1, sr_qp_cap, rdma_default_tempmp_size,
                        rdma_default_max_coros, rdma_default_cq_size,
                        config_.server_port);
    started_ = true;
    PRINTLN("rdma memory server started on port {}", config_.server_port);
  }

  void stop() {
    if (!started_) {
      return;
    }
    server_.stop_serve();
    started_ = false;
  }

  void serve_until_enter(std::istream &input = std::cin) {
    start();
    input.get();
    stop();
  }

private:
  RdmaClusterConfig config_;
  rdma_dev dev_;
  rdma_server server_;
  ibv_mr *remote_mr_ = nullptr;
  bool started_ = false;
};
}  // namespace mart_rdma
