#pragma once

#include "dmindex/replay/backends/chime/trace_stats.h"

#include "chime/chime_rdma_client.h"
#include "mart_common/ycsb_trace_generator.h"

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <string>

namespace chime_index {

enum class ChimeTraceReplayState : uint64_t {
  Idle = 0,
  StartBarrier = 1,
  Operation = 2,
  StopBarrier = 3,
  Done = 4,
  Error = 5,
};

struct ChimeTraceReplayInFlightSlot {
  ChimeRdmaStageSink rdma_stage;
  ChimeLockOwnershipSink lock_ownership;
  std::atomic<uint64_t> state{
      static_cast<uint64_t>(ChimeTraceReplayState::Idle)};
  std::atomic<uint64_t> state_started_ms{0};
  std::atomic<uint64_t> op_index{0};
  std::atomic<uint64_t> logical_keynum{0};
  std::atomic<uint64_t> physical_keynum{0};
  std::atomic<uint64_t> scan_len{0};
  std::atomic<uint64_t> value_len{0};
  std::atomic<uint64_t> source_id{0};
  std::atomic<uint32_t> cn_id{0};
  std::atomic<uint32_t> thread_id{0};
  std::atomic<uint32_t> coro_id{0};
  std::atomic<uint32_t> op_type{0};
};

struct ChimeTraceReplayOptions {
  std::filesystem::path trace_root;
  uint32_t cn_id = 0;
  uint32_t thread_id = 0;
  uint32_t coro_id = 0;
  uint32_t coro_per_thread = 1;
  ycsb_trace::KeyMode key_mode = ycsb_trace::KeyMode::LogicalU64;
  uint32_t fixed_key_size = 0;
  // 0 keeps TraceRecord::value_len; a non-zero value overrides every phase.
  uint32_t fixed_value_len = 0;
  uint32_t zeropadding = 8;
  std::string key_prefix = "user";
  uint64_t max_ops = 0;
  uint64_t skip_ops = 0;
  uint64_t exact_scan_records = 0;
  // Borrowed per-source generator, opened and positioned by the phase driver.
  ycsb_trace::TraceGenerator *prepared_generator = nullptr;
  uint64_t value_seed = 0;
  uint64_t progress_interval = 0;
  uint64_t slow_op_ms = 0;
  // Keep operation identity/progress in the in-flight slot while leaving the
  // RDMA client's fine-grained stage sink detached. This is a lower-perturbation
  // postmortem mode for rare liveness failures: it performs only the existing
  // operation-boundary publications instead of atomics at every CHIME substage.
  bool inflight_rdma_stages = true;
  std::string progress_label;
  // The driver consumes these in a separate post-timing verification pass.
  bool verify_inserts = false;
  bool verify_updates = false;
  bool check_reads = false;
  bool check_scans = false;
  bool check_range_scans = false;
  // Shared by every replay task in one CN phase. A worker that observes a
  // fatal error asks the remaining coroutines to stop after their current
  // operation instead of leaving the process alive indefinitely.
  std::atomic<bool> *cancel_requested = nullptr;
  ChimeTraceReplayInFlightSlot *inflight_slot = nullptr;
};


bool prepare_replay_trace(const ChimeTraceReplayOptions &options,
                          ycsb_trace::TraceGenerator &generator,
                          std::string *error);

task<ChimeTraceReplayStats>
replay_trace_task(ChimeRdmaClient &client, ChimeTraceReplayOptions options);

// Runs after the timed replay phase and validates writes without issuing any
// additional puts.
task<ChimeTraceReplayStats>
verify_trace_task(ChimeRdmaClient &client, ChimeTraceReplayOptions options);

} // namespace chime_index
