#pragma once

#include "aiordma.h"

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace index_bench::rdma {

using RdmaTask = std::function<task<>(uint32_t worker_id, rdma_conn* conn)>;

class RdmaTaskPool {
public:
  RdmaTaskPool() = default;
  ~RdmaTaskPool() { shutdown(false); }

  RdmaTaskPool(const RdmaTaskPool&) = delete;
  RdmaTaskPool& operator=(const RdmaTaskPool&) = delete;

  void start(std::vector<rdma_conn*> conns, const char* name = "rdma-task-pool");
  void submit(RdmaTask task);
  void shutdown(bool drain);
  size_t queued() const;

private:
  task<> worker_loop(uint32_t worker_id, rdma_conn* conn);

  mutable std::mutex mu_;
  std::condition_variable cv_;
  std::deque<RdmaTask> tasks_;
  std::vector<rdma_conn*> conns_;
  std::vector<std::thread> threads_;
  const char* name_ = "rdma-task-pool";
  bool stopping_ = false;
  bool drain_on_stop_ = false;
};

}  // namespace index_bench::rdma
