#pragma once
#include "dmindex/runtime/replay_device.h"
#include "aiordma.h"
#include "util.h"
#include <cstdint>
#include <string>
#include <vector>
namespace mart_rdma {
enum class RdmaIndexKind {
  Smart,
  Chime,
  Mart,
  Dart,
};

struct RdmaClusterConfig {
  std::vector<std::string> memory_hosts{"127.0.0.1"};
  std::vector<int> memory_ports{};
  int server_port = rdma_default_port;
  std::string client_device = dmindex::runtime::replay_device("mlx5_0");
  uint64_t num_compute = 1;
  uint64_t machine_id = 0;
  uint64_t threads = 1;
  uint64_t coros_per_thread = 1;
  uint64_t buffer_mb_per_coro = 16;
  uint64_t gid_idx = 1;
  uint64_t max_coro = 256;
  uint64_t cq_size = 64;
  uint64_t memory_gb = 1;
  uint32_t remote_mr_id = 233;
  uint64_t remote_tail_reserved = 1ULL * MB;
  bool use_back_conn = false;
  // Optional isolation mode for indexes that need one QP per coroutine while
  // retaining the same OS-thread/coroutine scheduling contract. Contexts use
  // the owning thread's worker and CQ but have independent connections/SQs.
  bool rdma_context_per_coro = false;
  // Coroutines scheduled by one OS thread never execute allocator code in
  // parallel.  Sharing their disjoint remote regions removes static
  // per-coroutine capacity skew without adding a cross-thread atomic hot spot.
  bool share_remote_allocator_per_thread = false;
  // Percentage of each MN reserved for coarse CN-local overflow chunks.  This
  // is useful for indexes whose structural allocation is skewed by key range.
  uint32_t remote_allocator_overflow_percent = 0;
  uint64_t remote_allocator_overflow_chunk_bytes = 256ULL * MB;

  uint64_t total_coro() const {
    return num_compute * threads * coros_per_thread;
  }

  uint64_t source_count() const { return threads * coros_per_thread; }

  uint64_t compute_start_coro_id() const {
    return machine_id * threads * coros_per_thread;
  }

  uint64_t local_buffer_bytes() const {
    return source_count() * buffer_mb_per_coro * MB;
  }

  uint64_t remote_bytes() const { return memory_gb * (1ULL << 30); }

  int memory_port(uint64_t host_index) const {
    if (memory_ports.empty()) {
      return server_port;
    }
    return memory_ports.at(host_index);
  }
};

struct RdmaCoroId {
  uint64_t machine_id = 0;
  uint64_t thread_id = 0;
  uint64_t coro_id = 0;
  uint64_t global_id = 0;
  uint64_t source_id = 0;
  uint64_t total_coro = 1;
  uint64_t coro_per_thread = 1;
};
}  // namespace mart_rdma
