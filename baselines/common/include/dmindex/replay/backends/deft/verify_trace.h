#pragma once
#include "deft/deft_index.h"
#include "dmindex/replay/backends/dwtree/verify_trace_async.h"
#include <cstdio>
#include <cstdlib>
namespace deft_replay_verify {
using index_bench::deft::DeftIndex;
using index_bench::deft::DeftValue;
using index_bench::deft::kDeftValuePayloadMask;
using index_bench::deft::kDeftValueNull;
using index_bench::deft::kDeftValueInstalling;
using index_test::TraceVerifyStats;
enum class VerifyAccess : uint8_t {
  Get,
  Scan,
};

inline uint64_t env_u64_or_zero(const char* name) {
  const char* value = std::getenv(name);
  if (value == nullptr || *value == '\0') return 0;
  return std::strtoull(value, nullptr, 0);
}

inline DeftValue normalize_deft_value_for_verify(DeftValue value) noexcept {
  value &= kDeftValuePayloadMask;
  if (value == kDeftValueNull) return 1;
  if (value == kDeftValueInstalling) return kDeftValueInstalling - 1;
  return value;
}

inline index_bench::Slice make_deft_expected_value_slice(
    index_test::TraceScratch& scratch, const ycsb_trace::YCSBOp& op,
    uint32_t fixed_value_len, bool inline_fixed_kv, index_bench::Slice key) {
  auto expected = index_test::make_trace_value_slice(
      scratch,op,fixed_value_len,{key.data,static_cast<size_t>(key.len)});
  if (!inline_fixed_kv) {
    // Variable values are stored in the remote KV record verbatim.  Only the
    // inline 8-byte path needs Deft's 59-bit sentinel/tag normalization.
    return expected;
  }
  DeftValue value = 0;
  std::memcpy(&value, expected.data, sizeof(value));
  scratch.value_u64 = normalize_deft_value_for_verify(value);
  return index_bench::Slice(
      reinterpret_cast<const char*>(&scratch.value_u64),
      sizeof(scratch.value_u64));
}

inline task<TraceVerifyStats> verify_deft_inserted_keys_task(
    DeftIndex& index, std::filesystem::path trace_root, uint32_t cn_id,
    uint32_t thread_id, uint32_t coro_id, uint32_t coro_per_thread,
    ycsb_trace::KeyMode key_mode, uint32_t fixed_key_size,
    uint32_t fixed_value_len, uint64_t progress_interval,
    uint64_t skip_ops, uint64_t max_ops, VerifyAccess access,
    bool inline_fixed_kv) {
  ycsb_trace::GeneratorConfig config;
  config.trace_root = trace_root;
  config.cn_id = cn_id;
  config.thread_id = thread_id;
  config.coro_id = coro_id;
  config.coro_per_thread = coro_per_thread;
  config.key_mode = key_mode;
  config.fixed_key_size = fixed_key_size;
  if (fixed_key_size != 0) {
    if (ycsb_trace::is_big_endian_u64_key_mode(key_mode) ||
        ycsb_trace::is_big_endian_u64_tail_key_mode(key_mode) ||
        ycsb_trace::is_binary_u64_le_key_mode(key_mode)) {
      if (fixed_key_size < sizeof(uint64_t)) {
        throw std::invalid_argument(
            "fixed_key_size must be at least 8 for binary u64 key modes");
      }
    } else if (key_mode == ycsb_trace::KeyMode::LogicalU64) {
      if (fixed_key_size != sizeof(uint64_t)) {
        throw std::invalid_argument(
            "fixed_key_size must be 8 for logical_u64");
      }
    } else {
      if (fixed_key_size <= config.key_prefix.size()) {
        throw std::invalid_argument(
            "fixed_key_size must be larger than key_prefix for string key modes");
      }
      config.zeropadding =
          fixed_key_size - static_cast<uint32_t>(config.key_prefix.size());
    }
  }

  ycsb_trace::TraceGenerator generator;
  std::string error;
  if (!generator.open(config, &error)) {
    throw std::runtime_error(error);
  }

  TraceVerifyStats stats;
  const uint64_t print_missing_limit =
      env_u64_or_zero("DEFT_VERIFY_PRINT_MISSING_LIMIT");
  uint64_t printed_missing = 0;
  ycsb_trace::YCSBOp op;
  index_test::TraceScratch scratch;
  uint64_t op_count = 0;
  const uint64_t op_limit = index_test::bounded_trace_op_limit(max_ops);
  if (progress_interval != 0) {
    std::fprintf(stderr,
                 "Deft verify thread_id=%u coro_id=%u stage=trace_begin\n",
                 thread_id, coro_id);
  }
  while (generator.next(op)) {
    ++op_count;
    if (op_count <= skip_ops) {
      continue;
    }
    const uint64_t replayed_ops = op_count - skip_ops;
    if (replayed_ops > op_limit) {
      break;
    }
    if (progress_interval != 0 && (op_count % progress_interval) == 0) {
      std::fprintf(stderr,
                   "Deft verify thread_id=%u coro_id=%u progress=%lu checked=%lu "
                   "missing=%lu mismatched=%lu\n",
                   thread_id, coro_id,
                   static_cast<unsigned long>(op_count),
                   static_cast<unsigned long>(stats.checked_keys),
                   static_cast<unsigned long>(stats.missing_keys),
                   static_cast<unsigned long>(stats.value_mismatches));
    }
    if (op.op_type != ycsb_trace::OpType::Insert) {
      continue;
    }
    if (fixed_value_len != 0) {
      op.value_len = fixed_value_len;
    }
    const auto key_slice = index_test::make_trace_key_slice(scratch, generator,
                                                            op);
    if (fixed_key_size != 0 && key_slice.len != fixed_key_size) {
      throw std::invalid_argument("generated key size=" +
                                  std::to_string(key_slice.len) +
                                  " does not match fixed_key_size=" +
                                  std::to_string(fixed_key_size));
    }
    stats.request_bytes += key_slice.len;
    ++stats.checked_keys;
    const auto expected = make_deft_expected_value_slice(
        scratch, op, fixed_value_len, inline_fixed_kv, key_slice);
    if (access == VerifyAccess::Get) {
      auto value = co_await index.get(key_slice);
      if (!value.has_value()) {
        ++stats.missing_keys;
        if (printed_missing < print_missing_limit) {
          std::fprintf(stderr,
                       "Deft verify missing key cn=%u tid=%u coro=%u "
                       "op=%lu keynum=%lu\n",
                       cn_id, thread_id, coro_id,
                       static_cast<unsigned long>(op_count),
                       static_cast<unsigned long>(op.keynum));
          ++printed_missing;
        }
        continue;
      }
      const auto actual = value->value();
      stats.response_bytes += actual.len;
      if (actual.len != expected.len ||
          std::memcmp(actual.data, expected.data,
                      static_cast<size_t>(expected.len)) != 0) {
        ++stats.value_mismatches;
      }
    } else {
      auto rows = co_await index.scan(key_slice, 1);
      if (rows.empty()) {
        ++stats.missing_keys;
        if (printed_missing < print_missing_limit) {
          std::fprintf(stderr,
                       "Deft scan verify missing key cn=%u tid=%u coro=%u "
                       "op=%lu keynum=%lu\n",
                       cn_id, thread_id, coro_id,
                       static_cast<unsigned long>(op_count),
                       static_cast<unsigned long>(op.keynum));
          ++printed_missing;
        }
        continue;
      }
      const auto actual_key = rows.front().key();
      const auto actual_value = rows.front().value();
      stats.response_bytes += actual_key.len + actual_value.len;
      if (actual_key.len != key_slice.len ||
          std::memcmp(actual_key.data, key_slice.data,
                      static_cast<size_t>(key_slice.len)) != 0) {
        ++stats.missing_keys;
        continue;
      }
      if (actual_value.len != expected.len ||
          std::memcmp(actual_value.data, expected.data,
                      static_cast<size_t>(expected.len)) != 0) {
        ++stats.value_mismatches;
      }
    }
  }
  if (progress_interval != 0) {
    std::fprintf(stderr,
                 "Deft verify thread_id=%u coro_id=%u stage=trace_end "
                 "total_ops=%lu checked=%lu missing=%lu mismatched=%lu\n",
                 thread_id, coro_id,
                 static_cast<unsigned long>(op_count),
                 static_cast<unsigned long>(stats.checked_keys),
                 static_cast<unsigned long>(stats.missing_keys),
                 static_cast<unsigned long>(stats.value_mismatches));
  }
  co_return stats;
}

inline task<TraceVerifyStats> verify_deft_read_hits_task(
    DeftIndex& index, std::filesystem::path trace_root, uint32_t cn_id,
    uint32_t thread_id, uint32_t coro_id, uint32_t coro_per_thread,
    ycsb_trace::KeyMode key_mode, uint32_t fixed_key_size,
    uint64_t progress_interval, uint64_t skip_ops, uint64_t max_ops) {
  ycsb_trace::GeneratorConfig config;
  config.trace_root = trace_root;
  config.cn_id = cn_id;
  config.thread_id = thread_id;
  config.coro_id = coro_id;
  config.coro_per_thread = coro_per_thread;
  config.key_mode = key_mode;
  config.fixed_key_size = fixed_key_size;
  if (fixed_key_size != 0) {
    if (ycsb_trace::is_big_endian_u64_key_mode(key_mode) ||
        ycsb_trace::is_big_endian_u64_tail_key_mode(key_mode) ||
        ycsb_trace::is_binary_u64_le_key_mode(key_mode)) {
      if (fixed_key_size < sizeof(uint64_t)) {
        throw std::invalid_argument(
            "fixed_key_size must be at least 8 for binary u64 key modes");
      }
    } else if (key_mode == ycsb_trace::KeyMode::LogicalU64) {
      if (fixed_key_size != sizeof(uint64_t)) {
        throw std::invalid_argument(
            "fixed_key_size must be 8 for logical_u64");
      }
    } else {
      if (fixed_key_size <= config.key_prefix.size()) {
        throw std::invalid_argument(
            "fixed_key_size must be larger than key_prefix for string key modes");
      }
      config.zeropadding =
          fixed_key_size - static_cast<uint32_t>(config.key_prefix.size());
    }
  }

  ycsb_trace::TraceGenerator generator;
  std::string error;
  if (!generator.open(config, &error)) {
    throw std::runtime_error(error);
  }

  TraceVerifyStats stats;
  ycsb_trace::YCSBOp op;
  index_test::TraceScratch scratch;
  uint64_t op_count = 0;
  const uint64_t op_limit = index_test::bounded_trace_op_limit(max_ops);
  if (progress_interval != 0) {
    std::fprintf(stderr,
                 "Deft read-hit verify thread_id=%u coro_id=%u "
                 "stage=trace_begin\n",
                 thread_id, coro_id);
  }
  while (generator.next(op)) {
    ++op_count;
    if (op_count <= skip_ops) {
      continue;
    }
    const uint64_t replayed_ops = op_count - skip_ops;
    if (replayed_ops > op_limit) {
      break;
    }
    if (progress_interval != 0 && (op_count % progress_interval) == 0) {
      std::fprintf(stderr,
                   "Deft read-hit verify thread_id=%u coro_id=%u progress=%lu "
                   "checked=%lu missing=%lu\n",
                   thread_id, coro_id,
                   static_cast<unsigned long>(op_count),
                   static_cast<unsigned long>(stats.checked_keys),
                   static_cast<unsigned long>(stats.missing_keys));
    }
    if (op.op_type != ycsb_trace::OpType::Read) {
      continue;
    }
    const auto key_slice = index_test::make_trace_key_slice(scratch, generator,
                                                            op);
    if (fixed_key_size != 0 && key_slice.len != fixed_key_size) {
      throw std::invalid_argument("generated key size=" +
                                  std::to_string(key_slice.len) +
                                  " does not match fixed_key_size=" +
                                  std::to_string(fixed_key_size));
    }
    stats.request_bytes += key_slice.len;
    ++stats.checked_keys;
    auto value = co_await index.get(key_slice);
    if (!value.has_value()) {
      ++stats.missing_keys;
      continue;
    }
    stats.response_bytes += value->value().len;
  }
  if (progress_interval != 0) {
    std::fprintf(stderr,
                 "Deft read-hit verify thread_id=%u coro_id=%u "
                 "stage=trace_end total_ops=%lu checked=%lu missing=%lu\n",
                 thread_id, coro_id,
                 static_cast<unsigned long>(op_count),
                 static_cast<unsigned long>(stats.checked_keys),
                 static_cast<unsigned long>(stats.missing_keys));
  }
  co_return stats;
}

} // namespace deft_replay_verify
