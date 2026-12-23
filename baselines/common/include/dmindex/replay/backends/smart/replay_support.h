#pragma once

#include "trace/official_ycsb.h"
#include "smart/smart_rdma_replay.h"
#include "mart_common/trace_scratch.h"
#include <atomic>
#include <cstddef>
#include <cstring>
#include <limits>
#include <optional>
#include <sstream>
#include <string_view>
#include <vector>
namespace smart_index {
// Shared implementation support, with the original internal linkage retained.
namespace {
mart::Key make_replay_key(mart::TraceScratch &scratch,
                          const ycsb_trace::TraceGenerator &generator,
                          const ycsb_trace::YCSBOp &op) {
  // replay key/value 只在当前 op 的 co_await 调用期间有效。短 key/value 走
  // TraceScratch 的栈上 buffer；超过栈容量才退到 heap，避免每条 op 都分配。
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
                                               const ycsb_trace::YCSBOp &op,
                                               uint32_t value_len,
                                               uint64_t value_seed,
                                               std::string_view key = {}) {
  ycsb_trace::YCSBOp expected = op;
  expected.value_len = value_len;
  return make_replay_value(scratch, expected, value_seed,key);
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
        if (key.data[idx] != 0) return std::nullopt;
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
        if (key.data[idx] != 0) return std::nullopt;
      }
    } else {
      std::memcpy(&logical_keynum, key.data, sizeof(logical_keynum));
      if (ycsb_trace::is_binary_u64_le_key_mode(config.key_mode)) {
        for (size_t idx = sizeof(logical_keynum); idx < expected_size; ++idx) {
          if (key.data[idx] != 0) return std::nullopt;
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

bool open_trace_generator(const SmartTraceReplayOptions &options,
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
  generator_config.shared_key_dictionary = options.shared_key_dictionary;
  return generator.open(generator_config, error);
}

std::string trace_failure_detail(
    const char *kind, const SmartTraceReplayOptions &options,
    const ycsb_trace::TraceGenerator &generator, const ycsb_trace::YCSBOp &op,
    uint64_t stream_op_index, mart::Key key, mart::Value expected_value,
    std::string_view extra = {}) {
  std::ostringstream out;
  out << "first_error=" << kind
      << " trace=" << options.trace_root.string()
      << " file=" << generator.path().string() << " cn=" << options.cn_id
      << " thread=" << options.thread_id << " coro=" << options.coro_id
      << " stream_op_index=" << stream_op_index
      << " op=" << ycsb_trace::to_string(op.op_type)
      << " logical_keynum=" << op.logical_keynum
      << " physical_keynum=" << op.physical_keynum
      << " scan_len=" << op.scan_len << " value_len=" << op.value_len
      << " key_len=" << key.len
      << " expected_value_len=" << expected_value.len;
  if (!extra.empty()) {
    out << " " << extra;
  }
  return out.str();
}

void record_first_error(SmartTraceReplayStats &stats, const char *kind,
                        const SmartTraceReplayOptions &options,
                        const ycsb_trace::TraceGenerator &generator,
                        const ycsb_trace::YCSBOp &op,
                        uint64_t stream_op_index, mart::Key key,
                        mart::Value expected_value,
                        std::string_view extra = {}) {
  if (!stats.first_error_detail.empty()) {
    return;
  }
  stats.first_error_detail =
      trace_failure_detail(kind, options, generator, op, stream_op_index, key,
                           expected_value, extra);
}

void record_scan_error(SmartTraceReplayStats &stats, const char *kind,
                       const SmartTraceReplayOptions &options,
                       const ycsb_trace::TraceGenerator &generator,
                       const ycsb_trace::YCSBOp &op,
                       uint64_t stream_op_index, mart::Key scan_start,
                       size_t result_index, mart::Key result_key) {
  if (!stats.first_error_detail.empty()) {
    return;
  }
  std::ostringstream extra;
  extra << "scan_result_index=" << result_index
        << " result_key_len=" << result_key.len;
  record_first_error(stats, kind, options, generator, op, stream_op_index,
                     scan_start, mart::Value{}, extra.str());
}

void add_progress(std::atomic<uint64_t> &counter, uint64_t value = 1) {
  counter.fetch_add(value, std::memory_order_relaxed);
}

} // namespace
} // namespace smart_index
