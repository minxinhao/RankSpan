#include "rdma_task_pool.h"

#include <utility>

namespace index_bench::rdma {

void RdmaTaskPool::start(std::vector<rdma_conn*> conns, const char* name) {
  std::lock_guard lock(mu_);
  if (!threads_.empty()) {
    return;
  }
  conns_ = std::move(conns);
  name_ = name;
  stopping_ = false;
  drain_on_stop_ = false;
  threads_.reserve(conns_.size());
  for (uint32_t i = 0; i < conns_.size(); ++i) {
    auto* conn = conns_[i];
    threads_.emplace_back([this, i, conn] {
      conn->get_worker()->run(worker_loop(i, conn));
    });
  }
}

void RdmaTaskPool::submit(RdmaTask task) {
  {
    std::lock_guard lock(mu_);
    if (stopping_) {
      return;
    }
    tasks_.push_back(std::move(task));
  }
  cv_.notify_one();
}

void RdmaTaskPool::shutdown(bool drain) {
  {
    std::lock_guard lock(mu_);
    if (threads_.empty()) {
      return;
    }
    stopping_ = true;
    drain_on_stop_ = drain;
  }
  cv_.notify_all();
  for (auto& thread : threads_) {
    if (thread.joinable()) {
      thread.join();
    }
  }
  threads_.clear();
  conns_.clear();
  {
    std::lock_guard lock(mu_);
    stopping_ = false;
    drain_on_stop_ = false;
    tasks_.clear();
  }
}

size_t RdmaTaskPool::queued() const {
  std::lock_guard lock(mu_);
  return tasks_.size();
}

task<> RdmaTaskPool::worker_loop(uint32_t worker_id, rdma_conn* conn) {
  while (true) {
    RdmaTask task;
    {
      std::unique_lock lock(mu_);
      cv_.wait(lock, [this] { return stopping_ || !tasks_.empty(); });
      if (stopping_ && (!drain_on_stop_ || tasks_.empty())) {
        co_return;
      }
      task = std::move(tasks_.front());
      tasks_.pop_front();
    }
    co_await task(worker_id, conn);
  }
}

}  // namespace index_bench::rdma
