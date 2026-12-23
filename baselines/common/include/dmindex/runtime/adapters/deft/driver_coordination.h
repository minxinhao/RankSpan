#pragma once
#include "deft/deft_index.h"
#include "deft/deft_rdma_ctx.h"
#include <chrono>
#include <cstdint>
#include <cstring>
#include <exception>
#include <memory>
#include <stdexcept>
#include <string>

namespace dmindex::runtime::deft_driver {
using index_bench::deft::DeftClient;
using index_bench::deft::DeftIndex;

struct DeftReplayStream {
  uint32_t thread_id = 0;
  uint32_t coro_id = 0;
  DeftClient* client = nullptr;
  std::unique_ptr<DeftIndex> index;
};

struct DeftCoordLayout {
  uint64_t init_done_fptr = 0;
  uint64_t failure_epoch_fptr = 0;
  uint64_t failure_info_fptr = 0;
  uint64_t barrier_base_fptr = 0;
};

enum class DeftCoordStage : uint32_t {
  Initialize = 1,
  Load = 4,
  Verify = 5,
  Run = 6,
  Audit = 7,
};


enum class DeftBarrierSlot : uint32_t {
  InitReady = 0,
  LoadStart = 1,
  LoadDone = 2,
  RunBarrierBase = 3,
};

constexpr uint32_t kCoordBarrierSlots = 16;
constexpr uint32_t kCoordHeaderWords = 3;
constexpr uint64_t kCoordRegionBytes =
    (kCoordHeaderWords + kCoordBarrierSlots) * sizeof(uint64_t);

inline uint64_t align_up_64(uint64_t value) {
  return (value + 63ULL) & ~63ULL;
}

inline uint64_t barrier_slot_fptr(const DeftCoordLayout& layout,
                           DeftBarrierSlot slot) {
  return layout.barrier_base_fptr +
         static_cast<uint64_t>(slot) * sizeof(uint64_t);
}

inline task<uint64_t> read_u64(DeftReplayStream& driver_stream, uint64_t fptr) {
  co_await driver_stream.client->rdma_ctx()->read(
      fptr, driver_stream.client->local_buf(), sizeof(uint64_t));
  uint64_t value = 0;
  std::memcpy(&value, driver_stream.client->local_buf(), sizeof(uint64_t));
  co_return value;
}

inline void write_u64(DeftReplayStream& driver_stream, uint64_t fptr, uint64_t value) {
  auto task = [&driver_stream, fptr, value]() -> ::task<> {
    std::memcpy(driver_stream.client->local_buf(), &value, sizeof(uint64_t));
    co_await driver_stream.client->rdma_ctx()->write(
        fptr, driver_stream.client->local_buf(), sizeof(uint64_t));
  };
  driver_stream.client->rdma_ctx()->client()->run(task());
}

inline const char* coord_stage_name(DeftCoordStage stage) {
  switch (stage) {
    case DeftCoordStage::Initialize:
      return "initialize";
    case DeftCoordStage::Load:
      return "load";
    case DeftCoordStage::Verify:
      return "verify";
    case DeftCoordStage::Run:
      return "run";
    case DeftCoordStage::Audit:
      return "audit";
  }
  return "unknown";
}

inline uint64_t pack_failure_info(uint32_t machine_id, DeftCoordStage stage) {
  return (static_cast<uint64_t>(machine_id + 1) << 32) |
         static_cast<uint32_t>(stage);
}

inline std::string describe_failure_info(uint64_t info) {
  const uint32_t encoded_machine = static_cast<uint32_t>(info >> 32);
  const auto stage =
      static_cast<DeftCoordStage>(static_cast<uint32_t>(info));
  const std::string machine =
      encoded_machine == 0 ? "unknown" : std::to_string(encoded_machine - 1);
  return "machine_id=" + machine + " stage=" + coord_stage_name(stage);
}

inline void publish_coord_failure(DeftReplayStream& driver_stream,
                           const DeftCoordLayout& layout, uint64_t run_epoch,
                           uint32_t machine_id, DeftCoordStage stage) {
  write_u64(driver_stream, layout.failure_info_fptr,
            pack_failure_info(machine_id, stage));
  write_u64(driver_stream, layout.failure_epoch_fptr, run_epoch);
}

inline void wait_for_flag(DeftReplayStream& driver_stream,
                   const DeftCoordLayout& layout, uint64_t expected_value,
                   uint64_t timeout_seconds) {
  auto task = [&driver_stream, &layout, expected_value,
               timeout_seconds]() -> ::task<> {
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::seconds(timeout_seconds);
    uint64_t observed = 0;
    while (true) {
      observed =
          co_await read_u64(driver_stream, layout.init_done_fptr);
      const uint64_t failure_epoch =
          co_await read_u64(driver_stream, layout.failure_epoch_fptr);
      if (failure_epoch == expected_value) {
        const uint64_t failure_info =
            co_await read_u64(driver_stream, layout.failure_info_fptr);
        throw std::runtime_error(
            "Deft peer failed while waiting for init epoch: " +
            describe_failure_info(failure_info));
      }
      if (observed == expected_value) {
        break;
      }
      if (std::chrono::steady_clock::now() >= deadline) {
        throw std::runtime_error(
            "Deft init epoch timeout: expected=" +
            std::to_string(expected_value) +
            " observed=" + std::to_string(observed));
      }
      co_await driver_stream.client->rdma_ctx()->client()->yield();
    }
  };
  driver_stream.client->rdma_ctx()->client()->run(task());
}

inline void arrive_and_wait(DeftReplayStream& driver_stream,
                     const DeftCoordLayout& layout, DeftBarrierSlot slot,
                     uint32_t participants, uint64_t run_epoch,
                     uint64_t timeout_seconds, DeftCoordStage stage) {
  if (participants <= 1) {
    return;
  }
  const uint64_t slot_fptr = barrier_slot_fptr(layout, slot);
  const uint32_t slot_index = static_cast<uint32_t>(slot);
  if (slot_index >= kCoordBarrierSlots) {
    throw std::runtime_error("Deft barrier slot exceeds coordination region");
  }
  auto task = [&driver_stream, &layout, slot_fptr, participants, run_epoch,
               timeout_seconds, stage, slot_index]() -> ::task<> {
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::seconds(timeout_seconds);
    (void)co_await driver_stream.client->rdma_ctx()->faa(slot_fptr, 1);
    while (true) {
      uint64_t arrivals = co_await read_u64(driver_stream, slot_fptr);
      const uint64_t failure_epoch =
          co_await read_u64(driver_stream, layout.failure_epoch_fptr);
      if (failure_epoch == run_epoch) {
        const uint64_t failure_info =
            co_await read_u64(driver_stream, layout.failure_info_fptr);
        throw std::runtime_error(
            "Deft peer failed while waiting at barrier=" +
            std::to_string(slot_index) + " local_stage=" +
            coord_stage_name(stage) + " " +
            describe_failure_info(failure_info));
      }
      if (arrivals >= participants) {
        break;
      }
      if (std::chrono::steady_clock::now() >= deadline) {
        throw std::runtime_error(
            "Deft barrier timeout: slot=" + std::to_string(slot_index) +
            " stage=" + coord_stage_name(stage) +
            " arrivals=" + std::to_string(arrivals) +
            " participants=" + std::to_string(participants));
      }
      co_await driver_stream.client->rdma_ctx()->client()->yield();
    }
  };
  driver_stream.client->rdma_ctx()->client()->run(task());
}

class DeftFailureGuard {
 public:
  DeftFailureGuard(DeftReplayStream& driver_stream,
                   const DeftCoordLayout& layout, uint64_t run_epoch,
                   uint32_t machine_id)
      : driver_stream_(driver_stream),
        layout_(layout),
        run_epoch_(run_epoch),
        machine_id_(machine_id),
        uncaught_on_entry_(std::uncaught_exceptions()) {}

  void arm() noexcept { armed_ = true; }
  void set_stage(DeftCoordStage stage) noexcept { stage_ = stage; }

  ~DeftFailureGuard() noexcept {
    if (!armed_ || std::uncaught_exceptions() <= uncaught_on_entry_) {
      return;
    }
    try {
      publish_coord_failure(driver_stream_, layout_, run_epoch_, machine_id_,
                            stage_);
    } catch (...) {
    }
  }

 private:
  DeftReplayStream& driver_stream_;
  const DeftCoordLayout& layout_;
  uint64_t run_epoch_ = 0;
  uint32_t machine_id_ = 0;
  int uncaught_on_entry_ = 0;
  DeftCoordStage stage_ = DeftCoordStage::Initialize;
  bool armed_ = false;
};

struct DeftWorkerFailureContext {
  const DeftCoordLayout* layout = nullptr;
  uint64_t run_epoch = 0;
  uint32_t machine_id = 0;
  DeftCoordStage stage = DeftCoordStage::Initialize;
};

inline void report_worker_failure(
    DeftReplayStream& stream,
    const DeftWorkerFailureContext* failure_context) noexcept {
  if (failure_context == nullptr || failure_context->layout == nullptr) {
    return;
  }
  try {
    publish_coord_failure(stream, *failure_context->layout,
                          failure_context->run_epoch,
                          failure_context->machine_id,
                          failure_context->stage);
  } catch (...) {
  }
}

}  // namespace dmindex::runtime::deft_driver
