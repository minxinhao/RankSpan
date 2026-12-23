#include "chime/chime_rdma_client.h"
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>

namespace chime_index {

task<> ChimeRdmaClient::start() {
  if (options_.phase_barrier_mode ==
      ChimePhaseBarrierMode::CoroutineTicket) {
    co_await enter_ticket_barrier();
    co_return;
  }
  co_await advance_barrier();
}

task<> ChimeRdmaClient::stop() {
  if (options_.phase_barrier_mode ==
      ChimePhaseBarrierMode::CoroutineTicket) {
    co_await leave_ticket_barrier();
    co_return;
  }
  co_await advance_barrier();
}

task<> ChimeRdmaClient::publish_coordination_failure() {
  if (options_.run_epoch == 0) {
    co_return;
  }
  buffer_alloc_->ReSet(0);
  auto *value = buffer_alloc_->alloc<uint64_t>(1, true);
  *value = mart_rdma::pack_coordination_failure(
      static_cast<uint32_t>(id_.machine_id),
      coordination_stage_.load(std::memory_order_acquire));
  co_await rdma_write(options_.failure_info, value, sizeof(uint64_t));
  *value = options_.run_epoch;
  co_await rdma_write(options_.failure_epoch, value, sizeof(uint64_t));
}

task<> ChimeRdmaClient::advance_barrier() {
  buffer_alloc_->ReSet(0);

  const uint64_t participants =
      std::max<uint64_t>(1, options_.barrier_participants == 0
                                ? id_.total_coro
                                : options_.barrier_participants);
  if (participants == 1) {
    ++barrier_epoch_;
    co_return;
  }

  const uint64_t base = barrier_epoch_ * participants;
  const uint64_t target_value = base + participants;

  // Match DART/RACE's arrival-count barrier, while keeping CHIME's epoch
  // counter monotonic so fast stop/start phases cannot make slow CNs miss a
  // transient exact value.
  uint64_t observed = 0;
  co_await rdma_fetch_add(options_.start_counter, observed, 1);
  co_await wait_barrier_at_least(target_value);
  ++barrier_epoch_;
}

task<> ChimeRdmaClient::enter_ticket_barrier() {
  buffer_alloc_->ReSet(0);
  auto *failure_epoch = buffer_alloc_->alloc<uint64_t>(1, true);
  auto *failure_info = buffer_alloc_->alloc<uint64_t>(1, true);
  const auto deadline =
      std::chrono::steady_clock::now() +
      std::chrono::seconds(options_.coordination_timeout_seconds);
  uint64_t retry_count = 0;
  bool arrived = false;
  while (!arrived) {
    uint64_t expected = id_.global_id;
    arrived = co_await rdma_cas(options_.start_counter, expected,
                                id_.global_id + 1);
    if (!arrived) {
      ++retry_count;
      co_await check_coordination_failure("start barrier arrival",
                                          failure_epoch, failure_info);
      if (std::chrono::steady_clock::now() >= deadline) {
        throw mart_rdma::CoordinationError(
            "CHIME coroutine start barrier arrival timeout: global_id=" +
            std::to_string(id_.global_id));
      }
      co_await yield_backoff(retry_count);
    }
  }
  co_await wait_barrier_value(id_.total_coro);
}

task<> ChimeRdmaClient::leave_ticket_barrier() {
  buffer_alloc_->ReSet(0);
  auto *failure_epoch = buffer_alloc_->alloc<uint64_t>(1, true);
  auto *failure_info = buffer_alloc_->alloc<uint64_t>(1, true);
  const auto deadline =
      std::chrono::steady_clock::now() +
      std::chrono::seconds(options_.coordination_timeout_seconds);
  uint64_t retry_count = 0;
  bool departed = false;
  while (!departed) {
    uint64_t expected = id_.global_id + 1;
    departed = co_await rdma_cas(options_.start_counter, expected,
                                 id_.global_id);
    if (!departed) {
      ++retry_count;
      co_await check_coordination_failure("stop barrier arrival",
                                          failure_epoch, failure_info);
      if (std::chrono::steady_clock::now() >= deadline) {
        throw mart_rdma::CoordinationError(
            "CHIME coroutine stop barrier arrival timeout: global_id=" +
            std::to_string(id_.global_id));
      }
      co_await yield_backoff(retry_count);
    }
  }
  co_await wait_barrier_value(0);
}

task<> ChimeRdmaClient::wait_barrier_at_least(uint64_t expected) {
  auto *counter = buffer_alloc_->alloc<uint64_t>(1, true);
  auto *failure_epoch = buffer_alloc_->alloc<uint64_t>(1, true);
  auto *failure_info = buffer_alloc_->alloc<uint64_t>(1, true);
  std::vector<SingleRead> reads;
  reads.emplace_back(options_.start_counter, counter,
                     static_cast<uint32_t>(sizeof(uint64_t)));
  // Observe the failure marker in the same doorbell as the barrier counter.
  // Checking it even when the counter already reached the target prevents a
  // late CN from entering a phase whose peer has already failed.
  reads.emplace_back(options_.failure_epoch, failure_epoch,
                     static_cast<uint32_t>(sizeof(uint64_t)));
  const auto deadline =
      std::chrono::steady_clock::now() +
      std::chrono::seconds(options_.coordination_timeout_seconds);
  do {
    co_await rdma_doorbell_read(reads);
    // Epoch zero is the single-CN compatibility mode: failure publication is
    // disabled, so the zero-initialized marker must not be treated as a peer
    // failure. Multi-CN runners require a non-zero epoch.
    if (options_.run_epoch != 0 &&
        *failure_epoch == options_.run_epoch) {
      co_await rdma_read(options_.failure_info, failure_info,
                         sizeof(uint64_t));
      throw mart_rdma::CoordinationError(
          "CHIME peer failed while waiting for phase barrier: " +
          mart_rdma::describe_coordination_failure(*failure_info));
    }
    if (*counter < expected) {
      if (std::chrono::steady_clock::now() >= deadline) {
        throw mart_rdma::CoordinationError(
            "CHIME barrier timeout: expected_at_least=" +
            std::to_string(expected) +
            " observed=" + std::to_string(*counter));
      }
      co_await worker_->yield();
    }
  } while (*counter < expected);
}

task<> ChimeRdmaClient::wait_barrier_value(uint64_t expected) {
  auto *counter = buffer_alloc_->alloc<uint64_t>(1, true);
  auto *failure_epoch = buffer_alloc_->alloc<uint64_t>(1, true);
  auto *failure_info = buffer_alloc_->alloc<uint64_t>(1, true);
  std::vector<SingleRead> reads;
  reads.emplace_back(options_.start_counter, counter,
                     static_cast<uint32_t>(sizeof(uint64_t)));
  reads.emplace_back(options_.failure_epoch, failure_epoch,
                     static_cast<uint32_t>(sizeof(uint64_t)));
  const auto deadline =
      std::chrono::steady_clock::now() +
      std::chrono::seconds(options_.coordination_timeout_seconds);
  do {
    co_await rdma_doorbell_read(reads);
    if (options_.run_epoch != 0 &&
        *failure_epoch == options_.run_epoch) {
      co_await rdma_read(options_.failure_info, failure_info,
                         sizeof(uint64_t));
      throw mart_rdma::CoordinationError(
          "CHIME peer failed while waiting for coroutine ticket barrier: " +
          mart_rdma::describe_coordination_failure(*failure_info));
    }
    if (*counter != expected) {
      if (std::chrono::steady_clock::now() >= deadline) {
        throw mart_rdma::CoordinationError(
            "CHIME coroutine ticket barrier timeout: expected=" +
            std::to_string(expected) +
            " observed=" + std::to_string(*counter));
      }
      co_await worker_->yield();
    }
  } while (*counter != expected);
}

task<> ChimeRdmaClient::check_coordination_failure(
    const char *waiting_for, uint64_t *failure_epoch,
    uint64_t *failure_info) {
  if (options_.run_epoch == 0) {
    co_return;
  }
  co_await rdma_read(options_.failure_epoch, failure_epoch, sizeof(uint64_t));
  if (*failure_epoch != options_.run_epoch) {
    co_return;
  }
  co_await rdma_read(options_.failure_info, failure_info, sizeof(uint64_t));
  throw mart_rdma::CoordinationError(
      std::string("CHIME peer failed while waiting for ") + waiting_for +
      ": " + mart_rdma::describe_coordination_failure(*failure_info));
}

}  // namespace chime_index
