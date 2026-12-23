#pragma once
#include "dmindex/replay/backends/dwtree/trace_key_value.h"
#include "dmindex/replay/backends/dwtree/trace_stats.h"
namespace index_test {
inline uint64_t bounded_trace_op_limit(uint64_t max_ops) {
  return max_ops == 0 ? std::numeric_limits<uint64_t>::max() : max_ops;
}

template <index_bench::VarLenKVIndex IndexT>
TraceVerifyStats verify_inserted_keys(
    IndexT& index, const std::filesystem::path& trace_root, uint32_t cn_id,
    uint32_t thread_id, uint32_t coro_id, uint32_t coro_per_thread,
    ycsb_trace::KeyMode key_mode = ycsb_trace::KeyMode::LogicalU64,
    uint32_t fixed_key_size = 0, uint32_t fixed_value_len = 0) {
  ycsb_trace::GeneratorConfig config;
  config.trace_root = trace_root;
  config.cn_id = cn_id;
  config.thread_id = thread_id;
  config.coro_id = coro_id;
  config.coro_per_thread = coro_per_thread;
  config.key_mode = key_mode;
  config.fixed_key_size = fixed_key_size;
  if (fixed_key_size != 0) {
    if (ycsb_trace::is_dictionary_key_mode(key_mode)) {
      throw std::invalid_argument(
          "fixed_key_size must be 0 for dictionary-backed variable keys");
    } else if (ycsb_trace::is_big_endian_u64_key_mode(key_mode) ||
               ycsb_trace::is_big_endian_u64_tail_key_mode(key_mode)) {
      if (fixed_key_size < sizeof(uint64_t)) {
        throw std::invalid_argument(
            "fixed_key_size must be at least 8 for big-endian u64 modes");
      }
    } else if (ycsb_trace::is_binary_u64_le_key_mode(key_mode)) {
      if (fixed_key_size < sizeof(uint64_t)) {
        throw std::invalid_argument(
            "fixed_key_size must be at least 8 for binary_u64_le");
      }
    } else if (ycsb_trace::is_u64_key_mode(key_mode)) {
      if (fixed_key_size != sizeof(uint64_t)) {
        throw std::invalid_argument(
            "fixed_key_size must be 8 for u64 key modes");
      }
    } else {
      if (fixed_key_size <= config.key_prefix.size()) {
        throw std::invalid_argument(
            "fixed_key_size must be larger than key_prefix for string key modes");
      }
      config.zeropadding =
          fixed_key_size - static_cast<uint32_t>(config.key_prefix.size());
      // fixed_key_size retained: string key length must match exactly
      // (standard YCSB guarantees fixed length via sufficient zeropadding)
    }
  }

  ycsb_trace::TraceGenerator generator;
  std::string error;
  if (!generator.open(config, &error)) {
    throw std::runtime_error(error);
  }

  TraceVerifyStats stats;
  ycsb_trace::YCSBOp op;
  TraceScratch scratch;
  while (generator.next(op)) {
    if (op.op_type != ycsb_trace::OpType::Insert) {
      continue;
    }
    if (fixed_value_len != 0) {
      op.value_len = fixed_value_len;
    }
    const auto key_slice = make_trace_key_slice(scratch, generator, op);
    if (fixed_key_size != 0 && key_slice.len != fixed_key_size) {
      throw std::invalid_argument("generated key size does not match fixed_key_size");
    }
    stats.request_bytes += key_slice.len;
    ++stats.checked_keys;
    auto value = index.get(key_slice);
    if (!value.has_value()) {
      ++stats.missing_keys;
      continue;
    }
    stats.response_bytes += value->value().len;
    const auto expected = make_trace_value_slice(scratch, op, fixed_value_len, {key_slice.data,static_cast<size_t>(key_slice.len)});
    if (value->value().len != expected.len ||
        std::memcmp(value->value().data, expected.data, expected.len) != 0) {
      ++stats.value_mismatches;
    }
  }
  return stats;
}

} // namespace index_test
