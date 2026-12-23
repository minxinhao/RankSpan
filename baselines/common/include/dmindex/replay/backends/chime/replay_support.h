#pragma once

#include "trace/official_ycsb.h"
#include "chime/chime_rdma_replay.h"
#include "mart_common/trace_scratch.h"
#include <chrono>
#include <cstddef>
#include <cstring>
#include <iostream>
#include <limits>
#include <optional>
#include <sstream>
#include <string_view>
#include <syncstream>
#include <vector>
namespace chime_index {
// Shared implementation support, with the original internal linkage retained.
namespace {
mart::Key make_replay_key(mart::TraceScratch &scratch,
                          const ycsb_trace::TraceGenerator &generator,
                          const ycsb_trace::YCSBOp &op) {
  const ycsb_trace::GeneratorConfig &config = generator.config();
  if (ycsb_trace::is_dictionary_key_mode(config.key_mode)) {
    const std::string_view key = generator.make_dictionary_key(op);
    return mart::Key(key.data(), key.size());
  }
  if (ycsb_trace::is_u64_key_mode(config.key_mode)) {
    const uint64_t key =
        ycsb_trace::make_u64_key(op.logical_keynum, config.key_mode);
    if (ycsb_trace::is_big_endian_u64_tail_key_mode(config.key_mode)) {
      const size_t key_size = config.fixed_key_size == 0
                                  ? sizeof(uint64_t)
                                  : config.fixed_key_size;
      return mart::make_trace_u64_be_tail_key(scratch, key, key_size);
    }
    if (ycsb_trace::is_big_endian_u64_key_mode(config.key_mode)) {
      const size_t key_size = config.fixed_key_size == 0
                                  ? sizeof(uint64_t)
                                  : config.fixed_key_size;
      return mart::make_trace_u64_be_key(scratch, key, key_size);
    }
    if (ycsb_trace::is_binary_u64_le_key_mode(config.key_mode)) {
      const size_t key_size = config.fixed_key_size == 0
                                  ? sizeof(uint64_t)
                                  : config.fixed_key_size;
      return mart::make_trace_u64_le_key(scratch, key, key_size);
    }
    return mart::make_trace_u64_key(scratch, key);
  }

  size_t key_len = generator.make_key_string(
      op, scratch.key_stack.data(), scratch.key_stack.size());
  if (key_len <= scratch.key_stack.size()) {
    return mart::Key(scratch.key_stack.data(), key_len);
  }

  scratch.key_heap.resize(key_len);
  key_len = generator.make_key_string(op, scratch.key_heap.data(),
                                      scratch.key_heap.size());
  return mart::Key(scratch.key_heap.data(), key_len);
}

mart::Key make_replay_key_for_logical(
    mart::TraceScratch &scratch, const ycsb_trace::GeneratorConfig &config,
    uint64_t logical_keynum) {
  if (ycsb_trace::is_dictionary_key_mode(config.key_mode)) {
    throw std::logic_error(
        "dictionary scan probes require a TraceGenerator mapping");
  }
  if (ycsb_trace::is_u64_key_mode(config.key_mode)) {
    const uint64_t key = ycsb_trace::make_u64_key(logical_keynum,
                                                 config.key_mode);
    if (ycsb_trace::is_big_endian_u64_tail_key_mode(config.key_mode)) {
      const size_t key_size = config.fixed_key_size == 0
                                  ? sizeof(uint64_t)
                                  : config.fixed_key_size;
      return mart::make_trace_u64_be_tail_key(scratch, key, key_size);
    }
    if (ycsb_trace::is_big_endian_u64_key_mode(config.key_mode)) {
      const size_t key_size = config.fixed_key_size == 0
                                  ? sizeof(uint64_t)
                                  : config.fixed_key_size;
      return mart::make_trace_u64_be_key(scratch, key, key_size);
    }
    if (ycsb_trace::is_binary_u64_le_key_mode(config.key_mode)) {
      const size_t key_size = config.fixed_key_size == 0
                                  ? sizeof(uint64_t)
                                  : config.fixed_key_size;
      return mart::make_trace_u64_le_key(scratch, key, key_size);
    }
    return mart::make_trace_u64_key(scratch, key);
  }

  const size_t key_len = ycsb_trace::make_ycsb_string_key(
      logical_keynum, config.key_mode, scratch.key_stack.data(),
      scratch.key_stack.size(), config.zeropadding, config.key_prefix);
  if (key_len <= scratch.key_stack.size()) {
    return mart::Key(scratch.key_stack.data(), key_len);
  }

  scratch.key_heap.resize(key_len);
  const size_t heap_key_len = ycsb_trace::make_ycsb_string_key(
      logical_keynum, config.key_mode, scratch.key_heap.data(),
      scratch.key_heap.size(), config.zeropadding, config.key_prefix);
  return mart::Key(scratch.key_heap.data(), heap_key_len);
}

mart::Value make_replay_value(mart::TraceScratch &scratch,
                              const ycsb_trace::YCSBOp &op,
                              uint64_t value_seed, std::string_view key = {}) {
  if (dmindex::replay::official_ycsb::dataintegrity_enabled()) {
    if (key.empty())
      throw std::invalid_argument("dataintegrity-zero requires actual key bytes");
    char* dst=scratch.value_stack.data();
    if (op.value_len>scratch.value_stack.size()) {
      scratch.value_heap.resize(op.value_len);
      dst=scratch.value_heap.data();
    }
    dmindex::replay::official_ycsb::fill_dataintegrity_value(dst,op.value_len,key);
    return mart::Value(dst,op.value_len);
  }
  if (op.value_len == sizeof(uint64_t)) {
    return mart::make_trace_u64_value(scratch, ycsb_trace::make_u64_value(op));
  }

  if (op.value_len <= scratch.value_stack.size()) {
    ycsb_trace::fill_deterministic_value(op, scratch.value_stack.data(),
                                         op.value_len, value_seed);
    return mart::Value(scratch.value_stack.data(), op.value_len);
  }

  scratch.value_heap.resize(op.value_len);
  ycsb_trace::fill_deterministic_value(op, scratch.value_heap.data(),
                                       op.value_len, value_seed);
  return mart::Value(scratch.value_heap.data(), op.value_len);
}

mart::Value make_replay_value_for_observed_len(mart::TraceScratch &scratch,
                                               uint64_t logical_keynum,
                                               uint64_t physical_keynum,
                                               uint32_t value_len,
                                               uint64_t value_seed,
                                               std::string_view key = {}) {
  ycsb_trace::YCSBOp expected_op;
  expected_op.logical_keynum = logical_keynum;
  expected_op.physical_keynum = physical_keynum;
  expected_op.value_len = value_len;
  return make_replay_value(scratch, expected_op, value_seed,key);
}

bool value_equal(const mart::OwnedBytes &bytes, mart::Value expected) {
  mart::Slice got = bytes.slice();
  return got.len == expected.len &&
         (got.len == 0 ||
          std::memcmp(got.data, expected.data,
                      static_cast<size_t>(got.len)) == 0);
}

bool value_equal(mart::Value got, mart::Value expected) {
  return got.len == expected.len &&
         (got.len == 0 ||
          std::memcmp(got.data, expected.data,
                      static_cast<size_t>(got.len)) == 0);
}

std::optional<uint64_t>
decode_replay_logical_key(mart::Key key,
                          const ycsb_trace::GeneratorConfig &config) {
  if (ycsb_trace::is_u64_key_mode(config.key_mode)) {
    const size_t expected_size = config.fixed_key_size == 0
                                     ? sizeof(uint64_t)
                                     : config.fixed_key_size;
    if (key.len != expected_size) {
      return std::nullopt;
    }
    uint64_t logical_keynum = 0;
    if (ycsb_trace::is_big_endian_u64_tail_key_mode(config.key_mode)) {
      const size_t key_offset = expected_size - sizeof(logical_keynum);
      for (size_t idx = 0; idx < key_offset; ++idx) {
        if (key.data[idx] != 0) {
          return std::nullopt;
        }
      }
      for (size_t idx = key_offset; idx < expected_size; ++idx) {
        logical_keynum = (logical_keynum << 8) |
                         static_cast<uint8_t>(key.data[idx]);
      }
    } else if (ycsb_trace::is_big_endian_u64_key_mode(config.key_mode)) {
      for (size_t idx = 0; idx < sizeof(logical_keynum); ++idx) {
        logical_keynum = (logical_keynum << 8) |
                         static_cast<uint8_t>(key.data[idx]);
      }
      for (size_t idx = sizeof(logical_keynum); idx < expected_size; ++idx) {
        if (key.data[idx] != 0) {
          return std::nullopt;
        }
      }
    } else {
      std::memcpy(&logical_keynum, key.data, sizeof(logical_keynum));
      if (ycsb_trace::is_binary_u64_le_key_mode(config.key_mode)) {
        for (size_t idx = sizeof(logical_keynum); idx < expected_size; ++idx) {
          if (key.data[idx] != 0) {
            return std::nullopt;
          }
        }
      }
    }
    return logical_keynum;
  }

  std::string_view view(key.data, static_cast<size_t>(key.len));
  if (view.size() < config.key_prefix.size() ||
      view.substr(0, config.key_prefix.size()) != config.key_prefix) {
    return std::nullopt;
  }

  std::string_view digits = view.substr(config.key_prefix.size());
  if (digits.empty()) {
    return std::nullopt;
  }

  uint64_t logical_keynum = 0;
  for (char ch : digits) {
    if (ch < '0' || ch > '9') {
      return std::nullopt;
    }
    const uint64_t digit = static_cast<uint64_t>(ch - '0');
    if (logical_keynum >
        (std::numeric_limits<uint64_t>::max() - digit) / 10) {
      return std::nullopt;
    }
    logical_keynum = logical_keynum * 10 + digit;
  }
  return logical_keynum;
}

bool open_trace_generator(const ChimeTraceReplayOptions &options,
                          ycsb_trace::TraceGenerator &generator,
                          std::string *error) {
  ycsb_trace::GeneratorConfig generator_config;
  generator_config.trace_root = options.trace_root;
  generator_config.cn_id = options.cn_id;
  generator_config.thread_id = options.thread_id;
  generator_config.coro_id = options.coro_id;
  generator_config.coro_per_thread = options.coro_per_thread;
  generator_config.key_mode = options.key_mode;
  generator_config.fixed_key_size = options.fixed_key_size;
  generator_config.zeropadding = options.zeropadding;
  generator_config.key_prefix = options.key_prefix;
  return generator.open(generator_config, error);
}

bool make_range_scan_probe_keys(
    const ycsb_trace::GeneratorConfig &config, const ycsb_trace::YCSBOp &op,
    mart::OwnedBytes &upper_bound,
    std::vector<mart::OwnedBytes> &probe_keys) {
  if (ycsb_trace::is_dictionary_key_mode(config.key_mode) ||
      op.scan_len == 0 ||
      op.logical_keynum >
          std::numeric_limits<uint64_t>::max() - op.scan_len) {
    return false;
  }

  mart::TraceScratch scratch;
  probe_keys.clear();
  probe_keys.reserve(op.scan_len);
  for (uint32_t i = 0; i < op.scan_len; ++i) {
    mart::Key probe =
        make_replay_key_for_logical(scratch, config, op.logical_keynum + i);
    probe_keys.emplace_back(probe);
  }

  mart::Key upper =
      make_replay_key_for_logical(scratch, config,
                                  op.logical_keynum + op.scan_len);
  upper_bound.assign(upper);
  return true;
}

task<bool> apply_put(ChimeRdmaClient &client, mart::Key key,
                     mart::Value value) {
  ChimeLeafMutationResult result = co_await client.put(key, value);
  co_return result.applied;
}

void print_progress(const ChimeTraceReplayOptions &options,
                    uint64_t total_ops, const ycsb_trace::YCSBOp &op,
                    std::string_view event) {
  if (options.progress_interval == 0 ||
      total_ops % options.progress_interval != 0) {
    return;
  }
  std::ostringstream line;
  if (!options.progress_label.empty()) {
    line << "phase=" << options.progress_label << " ";
  }
  line << "cn=" << options.cn_id << " thread=" << options.thread_id
       << " coro=" << options.coro_id << " event=" << event
       << " op_index=" << total_ops << " op="
       << ycsb_trace::to_string(op.op_type)
       << " key=" << op.logical_keynum << " scan_len=" << op.scan_len
       << " value_len=" << op.value_len << "\n";

  std::osyncstream(std::cout) << line.str() << std::flush;
}

void print_slow_op(const ChimeTraceReplayOptions &options, uint64_t total_ops,
                   const ycsb_trace::YCSBOp &op, uint64_t elapsed_ms,
                   const ChimeRdmaRuntimeStats &rdma) {
  if (options.slow_op_ms == 0 || elapsed_ms < options.slow_op_ms) {
    return;
  }

  std::ostringstream line;
  if (!options.progress_label.empty()) {
    line << "phase=" << options.progress_label << " ";
  }
  line << "cn=" << options.cn_id << " thread=" << options.thread_id
       << " coro=" << options.coro_id << " event=slow_op"
       << " op_index=" << total_ops << " op="
       << ycsb_trace::to_string(op.op_type) << " key=" << op.logical_keynum
       << " elapsed_ms=" << elapsed_ms
       << " read_completion_groups=" << rdma.read_completion_groups
       << " write_completion_groups=" << rdma.write_completion_groups
       << " atomic_completion_groups=" << rdma.atomic_completion_groups
       << " put_attempts=" << rdma.put_attempts
       << " put_retries=" << rdma.put_retries
       << " root_reads=" << rdma.root_entry_reads
       << " leaf_reads=" << rdma.leaf_page_reads
       << " leaf_retries=" << rdma.leaf_page_decode_retries
       << " internal_reads=" << rdma.internal_page_reads
       << " internal_retries=" << rdma.internal_page_decode_retries
       << " record_reads=" << rdma.record_batch_full_reads
       << " record_key_full_reads=" << rdma.record_key_full_records
       << " record_key_prefix_reads=" << rdma.record_key_prefix_reads
       << " record_key_prefix_bytes=" << rdma.record_key_prefix_bytes
       << " record_key_reads=" << rdma.record_key_reads
       << " leaf_segment_prefix_reads=" << rdma.leaf_segment_prefix_reads
       << " leaf_segment_prefix_bytes=" << rdma.leaf_segment_prefix_bytes
       << " doorbell_batches=" << rdma.doorbell_read_batches
       << " doorbell_write_batches=" << rdma.doorbell_write_batches
       << " doorbell_write_ops=" << rdma.doorbell_write_ops
       << " leaf_page_writes=" << rdma.leaf_page_writes
       << " leaf_segment_write_batches=" << rdma.leaf_segment_write_batches
       << " leaf_segment_write_ops=" << rdma.leaf_segment_write_ops
       << " internal_page_writes=" << rdma.internal_page_writes
       << " record_writes=" << rdma.record_writes
       << " unlock_writes=" << rdma.unlock_writes
       << " root_entry_cas_attempts=" << rdma.root_entry_cas_attempts
       << " lock_attempts=" << rdma.lock_attempts
       << " lock_wait_retries=" << rdma.lock_wait_retries
       << " lock_timeouts=" << rdma.lock_timeouts
       << " leaf_sibling_follows=" << rdma.leaf_path_sibling_follows
       << " internal_sibling_follows=" << rdma.internal_path_sibling_follows
       << " leaf_fence_misses=" << rdma.leaf_fence_misses
       << " internal_fence_misses=" << rdma.internal_fence_misses
       << " tree_cache_stale_internal_fences="
       << rdma.tree_cache_stale_internal_fences
       << " tree_cache_leaf_parent_refreshes="
       << rdma.tree_cache_leaf_parent_refreshes
       << " tree_cache_leaf_parent_refresh_routes="
       << rdma.tree_cache_leaf_parent_refresh_routes
       << " tree_cache_leaf_parent_refresh_same_child="
       << rdma.tree_cache_leaf_parent_refresh_same_child
       << " tree_cache_leaf_parent_refresh_failures="
       << rdma.tree_cache_leaf_parent_refresh_failures
       << " tree_cache_hits=" << rdma.tree_cache_hits << "/"
       << rdma.tree_cache_searches
       << " tree_cache_lookup_calls=" << rdma.tree_cache_lookup_calls
       << " tree_cache_lookup_ns=" << rdma.tree_cache_lookup_ns
       << " idx_cache_hits=" << rdma.idx_cache_hits << "/"
       << rdma.idx_cache_searches
       << " idx_cache_lookup_calls=" << rdma.idx_cache_lookup_calls
       << " idx_cache_lookup_ns=" << rdma.idx_cache_lookup_ns << "\n";

  std::osyncstream(std::cout) << line.str() << std::flush;
}

uint64_t steady_clock_ms() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

uint64_t replay_source_id(const ChimeTraceReplayOptions &options) {
  return static_cast<uint64_t>(options.thread_id) * options.coro_per_thread +
         options.coro_id;
}

void publish_replay_state(const ChimeTraceReplayOptions &options,
                          ChimeTraceReplayState state,
                          std::string_view stage, uint64_t op_index) {
  ChimeTraceReplayInFlightSlot *slot = options.inflight_slot;
  if (slot == nullptr) {
    return;
  }

  slot->cn_id.store(options.cn_id, std::memory_order_relaxed);
  slot->thread_id.store(options.thread_id, std::memory_order_relaxed);
  slot->coro_id.store(options.coro_id, std::memory_order_relaxed);
  slot->source_id.store(replay_source_id(options), std::memory_order_relaxed);
  slot->op_index.store(op_index, std::memory_order_relaxed);
  slot->rdma_stage.publish(stage, 0, UINT64_MAX);
  slot->state_started_ms.store(steady_clock_ms(), std::memory_order_relaxed);
  slot->state.store(static_cast<uint64_t>(state), std::memory_order_release);
}

void publish_replay_operation(const ChimeTraceReplayOptions &options,
                              uint64_t op_index,
                              const ycsb_trace::YCSBOp &op,
                              std::string_view stage) {
  ChimeTraceReplayInFlightSlot *slot = options.inflight_slot;
  if (slot == nullptr) {
    return;
  }

  slot->cn_id.store(options.cn_id, std::memory_order_relaxed);
  slot->thread_id.store(options.thread_id, std::memory_order_relaxed);
  slot->coro_id.store(options.coro_id, std::memory_order_relaxed);
  slot->source_id.store(replay_source_id(options), std::memory_order_relaxed);
  slot->op_index.store(op_index, std::memory_order_relaxed);
  slot->logical_keynum.store(op.logical_keynum, std::memory_order_relaxed);
  slot->physical_keynum.store(op.physical_keynum, std::memory_order_relaxed);
  slot->scan_len.store(op.scan_len, std::memory_order_relaxed);
  slot->value_len.store(op.value_len, std::memory_order_relaxed);
  slot->op_type.store(static_cast<uint32_t>(op.op_type),
                      std::memory_order_relaxed);
  slot->rdma_stage.publish(stage, 0, UINT64_MAX);
  slot->state_started_ms.store(steady_clock_ms(), std::memory_order_relaxed);
  slot->state.store(static_cast<uint64_t>(ChimeTraceReplayState::Operation),
                    std::memory_order_release);
}

void publish_replay_stage(const ChimeTraceReplayOptions &options,
                          std::string_view stage) {
  ChimeTraceReplayInFlightSlot *slot = options.inflight_slot;
  if (slot == nullptr) {
    return;
  }
  slot->rdma_stage.publish(stage, 0, UINT64_MAX);
}

} // namespace
} // namespace chime_index
