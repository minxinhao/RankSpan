#pragma once

#include "dmindex/replay/backends/smart/trace_stats.h"

#include "mart_common/ycsb_trace_generator.h"
#include "smart/smart_rdma_client.h"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

namespace smart_index {

struct SmartTraceReplayProgress;

struct SmartReadCoverage {
  uint64_t covered_keys = 0;
  std::vector<uint64_t> bits;

  bool add(uint64_t keynum) {
    const uint64_t word = keynum / 64;
    const uint64_t mask = 1ULL << (keynum % 64);
    if (word >= bits.size()) {
      bits.resize(static_cast<size_t>(word + 1), 0);
    }
    const bool was_set = (bits[static_cast<size_t>(word)] & mask) != 0;
    bits[static_cast<size_t>(word)] |= mask;
    if (!was_set) {
      ++covered_keys;
    }
    return !was_set;
  }

  bool contains(uint64_t keynum) const {
    const uint64_t word = keynum / 64;
    if (word >= bits.size()) {
      return false;
    }
    return (bits[static_cast<size_t>(word)] & (1ULL << (keynum % 64))) != 0;
  }

  uint64_t memory_bytes() const {
    return static_cast<uint64_t>(bits.size() * sizeof(uint64_t));
  }
};

struct SmartTraceReplayOptions {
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
  // The driver consumes these in a separate post-timing verification pass.
  bool verify_inserts = false;
  bool verify_updates = false;
  bool check_reads = false;
  bool check_scans = false;
  bool skip_uncovered_reads = false;
  bool filter_uncovered_reads = false;
  const SmartReadCoverage *read_coverage = nullptr;
  // Owned by the phase driver; all coroutine-local TraceGenerators borrow the
  // same immutable dictionary mmap for variable-key traces.
  const ycsb_trace::MappedKeyDictionary *shared_key_dictionary = nullptr;
  SmartTraceReplayProgress *progress = nullptr;
};


struct SmartTraceReplayProgress {
  std::atomic<uint64_t> total_ops{0};
  std::atomic<uint64_t> insert_ops{0};
  std::atomic<uint64_t> read_ops{0};
  std::atomic<uint64_t> update_ops{0};
  std::atomic<uint64_t> delete_ops{0};
  std::atomic<uint64_t> merge_ops{0};
  std::atomic<uint64_t> scan_ops{0};
  std::atomic<uint64_t> verified_inserts{0};
  std::atomic<uint64_t> missing_inserts{0};
  std::atomic<uint64_t> mismatched_inserts{0};
  std::atomic<uint64_t> verified_updates{0};
  std::atomic<uint64_t> missing_updates{0};
  std::atomic<uint64_t> mismatched_updates{0};
  std::atomic<uint64_t> skipped_read_checks{0};
  std::atomic<uint64_t> skipped_read_ops{0};
  std::atomic<uint64_t> missing_reads{0};
  std::atomic<uint64_t> mismatched_reads{0};
  std::atomic<uint64_t> scanned_records{0};
  std::atomic<uint64_t> short_scans{0};
  std::atomic<uint64_t> scan_order_violations{0};
  std::atomic<uint64_t> scan_lower_bound_violations{0};
  std::atomic<uint64_t> scan_key_decode_failures{0};
  std::atomic<uint64_t> scan_value_checks{0};
  std::atomic<uint64_t> scan_value_mismatches{0};
};

bool prepare_replay_trace(const SmartTraceReplayOptions &options,
                          ycsb_trace::TraceGenerator &generator,
                          std::string *error);

task<SmartTraceReplayStats>
replay_trace_task(SmartRdmaClient &client,
                  SmartTraceReplayOptions options);

// Replays no writes. It scans the same trace stream after the timed phase and
// validates the final value of every requested write operation.
task<SmartTraceReplayStats>
verify_trace_task(SmartRdmaClient &client,
                  SmartTraceReplayOptions options);

} // namespace smart_index
