#pragma once
#include "dmindex/runtime/replay_device.h"
#include "aiordma.h"
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <thread>
namespace dmindex::runtime::deft_server {
template <class ServerOptions>
inline void run_server(const ServerOptions& opts) {
  const uint64_t mem_bytes = opts.mem_gb * (1ULL << 30);
  std::cout << "[DeftServer] Allocating " << opts.mem_gb
            << " GB remote memory..." << std::endl;

  void* memory = nullptr;
  if (posix_memalign(&memory, 4096, mem_bytes) != 0) {
    throw std::runtime_error("failed to allocate server memory");
  }
  std::memset(memory, 0, mem_bytes);

  rdma_dev dev(dmindex::runtime::replay_device("mlx5_0"), opts.ib_port, opts.gid_idx);
  auto* mr = dev.reg_mr(opts.mr_id, mem_bytes, memory);
  if (!mr) {
    throw std::runtime_error("failed to register server MR");
  }

  rdma_server server(dev);
  server.start_serve(nullptr, 1, zero_qp_cap, 64 * (1 << 20),
                     opts.max_coro, opts.cq_size, opts.port, nullptr);
  std::cout << "[DeftServer] MN ready, advertised " << opts.host << ":"
            << opts.port
            << " mr_id=" << opts.mr_id << " mem=" << memory << std::endl;

  if (opts.server_seconds > 0) {
    std::this_thread::sleep_for(std::chrono::seconds(opts.server_seconds));
  } else {
    std::this_thread::sleep_for(std::chrono::hours(24));
  }

  server.stop_serve();
  (void)mr;
}
}  // namespace dmindex::runtime::deft_server
