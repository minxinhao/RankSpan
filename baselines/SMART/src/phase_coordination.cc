#include "smart/smart_rdma_client.h"
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>

namespace smart_index {

task<> SmartRdmaClient::start() {
  bool cas_res = false;
  uint64_t retry_count = 0;
  auto *failure_epoch = buffer_alloc_->alloc<uint64_t>(1, true);
  auto *failure_info = buffer_alloc_->alloc<uint64_t>(1, true);
  const auto deadline =
      std::chrono::steady_clock::now() +
      std::chrono::seconds(options_.coordination_timeout_seconds);

  while (!cas_res) {
    uint64_t expected = id_.global_id;
    cas_res = co_await ctx_->cas(options_.start_counter, expected,
                                 id_.global_id + 1);
    if (!cas_res) {
      ++retry_count;
      co_await check_coordination_failure("start barrier arrival",
                                          failure_epoch, failure_info);
      if (std::chrono::steady_clock::now() >= deadline) {
        throw mart_rdma::CoordinationError(
            "SMART start barrier arrival timeout: global_id=" +
            std::to_string(id_.global_id));
      }
      co_await yield_backoff(retry_count);
    }
  }

  co_await wait_barrier_value(id_.total_coro);
}

task<> SmartRdmaClient::stop() {
  bool cas_res = false;
  uint64_t retry_count = 0;
  auto *failure_epoch = buffer_alloc_->alloc<uint64_t>(1, true);
  auto *failure_info = buffer_alloc_->alloc<uint64_t>(1, true);
  const auto deadline =
      std::chrono::steady_clock::now() +
      std::chrono::seconds(options_.coordination_timeout_seconds);

  while (!cas_res) {
    cas_res = co_await ctx_->cas_n(options_.start_counter, id_.global_id + 1,
                                   id_.global_id);
    if (!cas_res) {
      ++retry_count;
      co_await check_coordination_failure("stop barrier arrival",
                                          failure_epoch, failure_info);
      if (std::chrono::steady_clock::now() >= deadline) {
        throw mart_rdma::CoordinationError(
            "SMART stop barrier arrival timeout: global_id=" +
            std::to_string(id_.global_id));
      }
      co_await yield_backoff(retry_count);
    }
  }

  co_await wait_barrier_value(0);
}

task<> SmartRdmaClient::publish_coordination_failure() {
  if (options_.run_epoch == 0) {
    co_return;
  }
  buffer_alloc_->ReSet(0);
  auto *value = buffer_alloc_->alloc<uint64_t>(1, true);
  *value = mart_rdma::pack_coordination_failure(
      static_cast<uint32_t>(id_.machine_id),
      coordination_stage_.load(std::memory_order_acquire));
  // Publish details first. failure_epoch is the release marker observed by
  // peers waiting in init/start/stop.
  co_await (++stats_.coordination_write_wqes, stats_.coordination_write_bytes += sizeof(uint64_t), ctx_->write(options_.failure_info, value, sizeof(uint64_t)));
  *value = options_.run_epoch;
  co_await (++stats_.coordination_write_wqes, stats_.coordination_write_bytes += sizeof(uint64_t), ctx_->write(options_.failure_epoch, value, sizeof(uint64_t)));
}

task<> SmartRdmaClient::wait_barrier_value(uint64_t expected) {
  auto *counter = buffer_alloc_->alloc<uint64_t>(1, true);
  auto *failure_epoch = buffer_alloc_->alloc<uint64_t>(1, true);
  auto *failure_info = buffer_alloc_->alloc<uint64_t>(1, true);
  std::vector<SingleRead> reads;
  reads.emplace_back(options_.start_counter, counter, sizeof(uint64_t));
  reads.emplace_back(options_.failure_epoch, failure_epoch, sizeof(uint64_t));
  const auto deadline =
      std::chrono::steady_clock::now() +
      std::chrono::seconds(options_.coordination_timeout_seconds);
  do {
    // Counter and failure marker share one completion. Check failure even if
    // the counter already reached its target so a late participant cannot
    // enter a phase abandoned by another CN.
    co_await (stats_.account_coordination_reads(reads), ctx_->doorbell_read(reads));
    // Epoch zero is the single-CN compatibility mode: failure publication is
    // disabled, so the zero-initialized marker must not be treated as a peer
    // failure. Multi-CN runners require a non-zero epoch.
    if (options_.run_epoch != 0 &&
        *failure_epoch == options_.run_epoch) {
      co_await (++stats_.coordination_read_wqes, stats_.coordination_read_bytes += sizeof(uint64_t), ctx_->read(options_.failure_info, failure_info,
                          sizeof(uint64_t)));
      throw mart_rdma::CoordinationError(
          "SMART peer failed while waiting for barrier completion: " +
          mart_rdma::describe_coordination_failure(*failure_info));
    }
    if (*counter != expected) {
      if (std::chrono::steady_clock::now() >= deadline) {
        throw mart_rdma::CoordinationError(
            "SMART barrier timeout: expected=" + std::to_string(expected) +
            " observed=" + std::to_string(*counter));
      }
      co_await worker_->yield();
    }
  } while (*counter != expected);
}

task<> SmartRdmaClient::check_coordination_failure(
    const char *waiting_for, uint64_t *failure_epoch,
    uint64_t *failure_info) {
  if (options_.run_epoch == 0) {
    co_return;
  }
  co_await (++stats_.coordination_read_wqes, stats_.coordination_read_bytes += sizeof(uint64_t), ctx_->read(options_.failure_epoch, failure_epoch, sizeof(uint64_t)));
  if (*failure_epoch != options_.run_epoch) {
    co_return;
  }
  co_await (++stats_.coordination_read_wqes, stats_.coordination_read_bytes += sizeof(uint64_t), ctx_->read(options_.failure_info, failure_info, sizeof(uint64_t)));
  throw mart_rdma::CoordinationError(
      std::string("SMART peer failed while waiting for ") + waiting_for +
      ": " + mart_rdma::describe_coordination_failure(*failure_info));
}

}  // namespace smart_index
