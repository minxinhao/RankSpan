#pragma once
#include "dart/dart_index.h"
#include "dart/dart_rdma_ctx.h"
#include "dart/dart_client.h"
#include "dart/dart_skip_table.h"
#include <chrono>
#include <cstdint>
#include <cstring>
#include <exception>
#include <memory>
#include <stdexcept>
#include <string>

namespace dmindex::runtime::dart_driver {
using index_bench::dart::DartClient;
using index_bench::dart::DartTree;
using index_bench::dart::DartSkipTable;
using index_bench::dart::DartIndex;

struct DartReplayStream {
  uint32_t thread_id = 0;
  uint32_t coro_id = 0;
  DartClient* client = nullptr;
  std::unique_ptr<DartTree> tree;
  std::unique_ptr<DartSkipTable> skip_table;
  std::unique_ptr<DartIndex> index;
};

struct DartCoordLayout {
  uint64_t ready_epoch_fptr = 0;
  uint64_t failure_epoch_fptr = 0;
  uint64_t failure_info_fptr = 0;
  uint64_t barrier_base_fptr = 0;
  uint64_t alloc_start = 0;
};

enum class DartCoordStage : uint32_t {
  Initialize = 1,
  Smoke = 2,
  Preload = 3,
  Load = 4,
  Verify = 5,
  Run = 6,
  Audit = 7,
};

enum class DartBarrierSlot : uint32_t {
  InitReady = 0,
  PreloadDone = 1,
  PreloadRebuildDone = 2,
  LoadStart = 3,
  LoadDone = 4,
  RunRebuildDone = 5,
  VerifyDone = 6,
  RunBarrierBase = 7,
};

constexpr uint32_t kCoordBarrierSlots = 24;
constexpr uint32_t kCoordHeaderWords = 3;
constexpr uint64_t kCoordRegionBytes =
    (kCoordHeaderWords + kCoordBarrierSlots) * sizeof(uint64_t);

class DartCoordinationError : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

inline uint64_t align_up_64(uint64_t value) {
  return (value + 63ULL) & ~63ULL;
}

inline uint64_t barrier_slot_fptr(const DartCoordLayout& layout, DartBarrierSlot slot) {
  return layout.barrier_base_fptr +
         static_cast<uint64_t>(slot) * sizeof(uint64_t);
}

inline task<uint64_t> read_u64(DartReplayStream& driver_stream, uint64_t fptr) {
  co_await driver_stream.client->rdma_ctx()->read(
      fptr, driver_stream.client->local_buf(), sizeof(uint64_t));
  uint64_t value = 0;
  std::memcpy(&value, driver_stream.client->local_buf(), sizeof(uint64_t));
  co_return value;
}

inline void write_u64(DartReplayStream& driver_stream, uint64_t fptr, uint64_t value) {
  auto task = [&driver_stream, fptr, value]() -> ::task<> {
    std::memcpy(driver_stream.client->local_buf(), &value, sizeof(uint64_t));
    co_await driver_stream.client->rdma_ctx()->write(
        fptr, driver_stream.client->local_buf(), sizeof(uint64_t));
  };
  driver_stream.client->rdma_ctx()->client()->run(task());
}

inline const char* coord_stage_name(DartCoordStage stage) {
  switch (stage) {
    case DartCoordStage::Initialize:
      return "initialize";
    case DartCoordStage::Smoke:
      return "smoke";
    case DartCoordStage::Preload:
      return "preload";
    case DartCoordStage::Load:
      return "load";
    case DartCoordStage::Verify:
      return "verify";
    case DartCoordStage::Run:
      return "run";
    case DartCoordStage::Audit:
      return "audit";
  }
  return "unknown";
}

inline uint64_t pack_failure_info(uint32_t machine_id, DartCoordStage stage) {
  return (static_cast<uint64_t>(machine_id + 1) << 32) |
         static_cast<uint32_t>(stage);
}

inline std::string describe_failure_info(uint64_t info) {
  const uint32_t encoded_machine = static_cast<uint32_t>(info >> 32);
  const auto stage = static_cast<DartCoordStage>(
      static_cast<uint32_t>(info));
  const std::string machine =
      encoded_machine == 0 ? "unknown" : std::to_string(encoded_machine - 1);
  return "machine_id=" + machine + " stage=" + coord_stage_name(stage);
}

inline void publish_coord_failure(DartReplayStream& driver_stream,
                           const DartCoordLayout& layout, uint64_t run_epoch,
                           uint32_t machine_id, DartCoordStage stage) {
  // Publish details before the epoch. Readers use the epoch as the release
  // marker and only consume failure_info after observing their current epoch.
  write_u64(driver_stream, layout.failure_info_fptr,
            pack_failure_info(machine_id, stage));
  write_u64(driver_stream, layout.failure_epoch_fptr, run_epoch);
}

inline void wait_for_epoch(DartReplayStream& driver_stream,
                    const DartCoordLayout& layout, uint64_t run_epoch,
                    uint64_t timeout_seconds) {
  auto task = [&driver_stream, &layout, run_epoch,
               timeout_seconds]() -> ::task<> {
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::seconds(timeout_seconds);
    uint64_t observed = 0;
    while (true) {
      observed =
          co_await read_u64(driver_stream, layout.ready_epoch_fptr);
      if (observed == run_epoch) {
        co_return;
      }
      if (std::chrono::steady_clock::now() >= deadline) {
        throw DartCoordinationError(
            "DART init epoch timeout: expected=" +
            std::to_string(run_epoch) + " observed=" +
            std::to_string(observed));
      }
      co_await driver_stream.client->rdma_ctx()->client()->yield();
    }
  };
  driver_stream.client->rdma_ctx()->client()->run(task());
}

inline void arrive_and_wait(DartReplayStream& driver_stream,
                     const DartCoordLayout& layout, DartBarrierSlot slot,
                     uint32_t participants, uint64_t run_epoch,
                     uint64_t timeout_seconds, DartCoordStage stage) {
  if (participants <= 1) {
    return;
  }
  const uint32_t slot_index = static_cast<uint32_t>(slot);
  if (slot_index >= kCoordBarrierSlots) {
    throw DartCoordinationError("DART barrier slot exceeds coordination region");
  }
  const uint64_t slot_fptr = barrier_slot_fptr(layout, slot);
  auto task = [&driver_stream, &layout, slot_fptr, participants, run_epoch,
               timeout_seconds, slot_index, stage]() -> ::task<> {
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::seconds(timeout_seconds);
    (void)co_await driver_stream.client->rdma_ctx()->faa(slot_fptr, 1);
    while (true) {
      uint64_t arrivals = co_await read_u64(driver_stream, slot_fptr);
      if (arrivals >= participants) {
        co_return;
      }
      const uint64_t failure_epoch =
          co_await read_u64(driver_stream, layout.failure_epoch_fptr);
      if (failure_epoch == run_epoch) {
        const uint64_t failure_info =
            co_await read_u64(driver_stream, layout.failure_info_fptr);
        throw DartCoordinationError(
            "DART peer failed while waiting at barrier=" +
            std::to_string(slot_index) + " local_stage=" +
            coord_stage_name(stage) + " " +
            describe_failure_info(failure_info));
      }
      if (std::chrono::steady_clock::now() >= deadline) {
        throw DartCoordinationError(
            "DART barrier timeout: slot=" + std::to_string(slot_index) +
            " stage=" + coord_stage_name(stage) +
            " arrivals=" + std::to_string(arrivals) +
            " participants=" + std::to_string(participants));
      }
      co_await driver_stream.client->rdma_ctx()->client()->yield();
    }
  };
  driver_stream.client->rdma_ctx()->client()->run(task());
}

class DartFailureGuard {
 public:
  DartFailureGuard(DartReplayStream& driver_stream,
                   const DartCoordLayout& layout, uint64_t run_epoch,
                   uint32_t machine_id)
      : driver_stream_(driver_stream),
        layout_(layout),
        run_epoch_(run_epoch),
        machine_id_(machine_id),
        uncaught_on_entry_(std::uncaught_exceptions()) {}

  void arm() noexcept { armed_ = true; }
  void set_stage(DartCoordStage stage) noexcept { stage_ = stage; }

  ~DartFailureGuard() noexcept {
    if (!armed_ || std::uncaught_exceptions() <= uncaught_on_entry_) {
      return;
    }
    try {
      publish_coord_failure(driver_stream_, layout_, run_epoch_, machine_id_,
                            stage_);
    } catch (...) {
      // Preserve the original exception. The runner timeout remains a backup
      // if the failed client can no longer reach the MN.
    }
  }

 private:
  DartReplayStream& driver_stream_;
  const DartCoordLayout& layout_;
  uint64_t run_epoch_ = 0;
  uint32_t machine_id_ = 0;
  int uncaught_on_entry_ = 0;
  DartCoordStage stage_ = DartCoordStage::Initialize;
  bool armed_ = false;
};

struct DartWorkerFailureContext {
  const DartCoordLayout* layout = nullptr;
  uint64_t run_epoch = 0;
  uint32_t machine_id = 0;
  DartCoordStage stage = DartCoordStage::Initialize;
};

inline void report_worker_failure(
    DartReplayStream& stream,
    const DartWorkerFailureContext* failure_context) noexcept {
  if (!failure_context || !failure_context->layout) {
    return;
  }
  try {
    publish_coord_failure(stream, *failure_context->layout,
                          failure_context->run_epoch,
                          failure_context->machine_id,
                          failure_context->stage);
  } catch (...) {
    // The originating worker exception remains authoritative.
  }
}

}  // namespace dmindex::runtime::dart_driver
