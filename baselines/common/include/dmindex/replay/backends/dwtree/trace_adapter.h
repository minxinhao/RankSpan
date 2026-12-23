#include "dmindex/benchmark/dense_scan_oracle.h"
#include <memory>
#pragma once

#include "dmindex/replay/backends/dwtree/verify_trace_async.h"

#include "dmindex/replay/backends/dwtree/trace_key_value.h"

#include "generator.h"
#include "storage/index_kv.h"
#include "aiordma_common.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace index_test {

enum class TracePhaseStop : uint8_t {
  None = 0,
  Loop,
  Parse,
  Key,
  KV,
  Dispatch,
};



inline void populate_trace_op_from_record(ycsb_trace::YCSBOp& op,
                                          const ycsb_trace::TraceRecord& record,
                                          uint32_t value_len) {
  op.op_type = static_cast<ycsb_trace::OpType>(record.op_type);
  op.keynum = record.keynum;
  op.scan_len = record.scan_len;
  op.value_len = value_len;
}



template <index_bench::VarLenKVIndex IndexT>
TraceReplayStats replay_trace(IndexT& index, const std::filesystem::path& trace_root,
                              uint32_t cn_id, uint32_t thread_id,
                              uint32_t coro_id, uint32_t coro_per_thread,
                              ycsb_trace::KeyMode key_mode =
                                  ycsb_trace::KeyMode::LogicalU64,
                              uint32_t fixed_key_size = 0,
                              uint32_t fixed_value_len = 0,
                              uint64_t progress_interval = 0,
                              bool execute_index_ops = true,
                              TracePhaseStop phase_stop = TracePhaseStop::None,
                              uint64_t skip_ops = 0,
                              uint64_t max_ops = 0) {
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

  TraceReplayStats stats;
  ycsb_trace::YCSBOp op;
  TraceScratch scratch;
  uint64_t op_count = 0;
  const uint64_t total_available = generator.size();
  const uint64_t begin_index = std::min<uint64_t>(skip_ops, total_available);
  const uint64_t replay_limit = std::min<uint64_t>(
      total_available - begin_index, bounded_trace_op_limit(max_ops));
  if (progress_interval != 0) {
    std::fprintf(stderr,
                 "dLSM replay thread_id=%u coro_id=%u stage=trace_begin\n",
                 thread_id, coro_id);
  }
  if (phase_stop == TracePhaseStop::Loop) {
    auto loop_t0 = std::chrono::steady_clock::now();
    for (uint64_t replayed = 0; replayed < replay_limit; ++replayed) {
      op_count = begin_index + replayed + 1;
      if (progress_interval != 0 && (op_count % progress_interval) == 0) {
        std::fprintf(stderr,
                     "dLSM replay thread_id=%u progress=%lu insert=%lu read=%lu "
                     "update=%lu delete=%lu merge=%lu scan=%lu\n",
                     thread_id,
                     static_cast<unsigned long>(op_count),
                     static_cast<unsigned long>(stats.insert_ops),
                     static_cast<unsigned long>(stats.read_ops),
                     static_cast<unsigned long>(stats.update_ops),
                     static_cast<unsigned long>(stats.delete_ops),
                     static_cast<unsigned long>(stats.merge_ops),
                     static_cast<unsigned long>(stats.scan_ops));
      }
      ++stats.insert_ops;
    }
    auto loop_t1 = std::chrono::steady_clock::now();
    stats.loop_ops = stats.total_ops();
    stats.loop_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(loop_t1 - loop_t0)
            .count();
    stats.loop_iops = stats.loop_ns == 0
                          ? 0.0
                          : static_cast<double>(stats.loop_ops) * 1e9 /
                                static_cast<double>(stats.loop_ns);
    if (progress_interval != 0) {
      std::fprintf(stderr,
                   "dLSM replay thread_id=%u coro_id=%u stage=trace_end "
                   "total_ops=%lu insert=%lu read=%lu update=%lu\n",
                   thread_id, coro_id,
                   static_cast<unsigned long>(op_count),
                   static_cast<unsigned long>(stats.insert_ops),
                   static_cast<unsigned long>(stats.read_ops),
                   static_cast<unsigned long>(stats.update_ops));
    }
    return stats;
  }
  auto loop_t0 = std::chrono::steady_clock::now();
  const auto& records = generator.records();
  const uint64_t end_index = begin_index + replay_limit;
  const bool u64_key_fast = use_trace_u64_key_fast_path(config, fixed_key_size);
  for (uint64_t idx = begin_index; idx < end_index; ++idx) {
    const auto& record = records[static_cast<size_t>(idx)];
    const auto op_type = static_cast<ycsb_trace::OpType>(record.op_type);
    const uint32_t value_len =
        fixed_value_len != 0 ? fixed_value_len : record.value_len;
    op_count = idx + 1;
    if (progress_interval != 0 && (op_count % progress_interval) == 0) {
      std::fprintf(stderr,
                   "dLSM replay thread_id=%u progress=%lu insert=%lu read=%lu "
                   "update=%lu delete=%lu merge=%lu scan=%lu\n",
                   thread_id,
                   static_cast<unsigned long>(op_count),
                   static_cast<unsigned long>(stats.insert_ops),
                   static_cast<unsigned long>(stats.read_ops),
                   static_cast<unsigned long>(stats.update_ops),
                   static_cast<unsigned long>(stats.delete_ops),
                   static_cast<unsigned long>(stats.merge_ops),
                   static_cast<unsigned long>(stats.scan_ops));
    }
    if (phase_stop == TracePhaseStop::Parse) {
      account_trace_op(stats, op_type);
      continue;
    }
    index_bench::Slice key_slice;
    if (u64_key_fast) {
      key_slice = make_trace_u64_key_slice(scratch, record.keynum);
    } else {
      populate_trace_op_from_record(op, record, value_len);
      key_slice = make_trace_key_slice(scratch, generator, op);
      if (fixed_key_size != 0 && key_slice.len != fixed_key_size) {
        throw std::invalid_argument("generated key size=" +
                                    std::to_string(key_slice.len) +
                                    " does not match fixed_key_size=" +
                                    std::to_string(fixed_key_size));
      }
    }
    if (phase_stop == TracePhaseStop::Key) {
      account_trace_op(stats, op_type);
      continue;
    }
    if (u64_key_fast) {
      populate_trace_op_from_record(op, record, value_len);
    }
    switch (op_type) {
    case ycsb_trace::OpType::Insert:
      {
        const auto value_slice =
            (value_len == sizeof(uint64_t) &&
             !dmindex::replay::official_ycsb::dataintegrity_enabled())
                ? make_trace_u64_value_slice(scratch, record.keynum)
                : make_trace_value_slice(scratch, op, fixed_value_len, {key_slice.data,static_cast<size_t>(key_slice.len)});
        if (phase_stop == TracePhaseStop::KV) {
          ++stats.insert_ops;
          continue;
        }
        stats.request_bytes += key_slice.len + value_slice.len;
        if (phase_stop != TracePhaseStop::Dispatch && execute_index_ops) {
          index.put(key_slice, value_slice);
        }
      }
      ++stats.insert_ops;
      break;
    case ycsb_trace::OpType::Read:
      if (phase_stop == TracePhaseStop::KV) {
        ++stats.read_ops;
        continue;
      }
      stats.request_bytes += key_slice.len;
      if (phase_stop != TracePhaseStop::Dispatch && execute_index_ops) {
        if (auto value = index.get(key_slice); value.has_value()) {
          stats.response_bytes += value->value().len;
        }
      }
      ++stats.read_ops;
      break;
    case ycsb_trace::OpType::Update:
      {
        const auto value_slice =
            (value_len == sizeof(uint64_t) &&
             !dmindex::replay::official_ycsb::dataintegrity_enabled())
                ? make_trace_u64_value_slice(scratch, record.keynum)
                : make_trace_value_slice(scratch, op, fixed_value_len, {key_slice.data,static_cast<size_t>(key_slice.len)});
        if (phase_stop == TracePhaseStop::KV) {
          ++stats.update_ops;
          continue;
        }
        stats.request_bytes += key_slice.len + value_slice.len;
        if (phase_stop != TracePhaseStop::Dispatch && execute_index_ops) {
          index.put(key_slice, value_slice);
        }
      }
      ++stats.update_ops;
      break;
    case ycsb_trace::OpType::Delete:
      throw std::runtime_error(
          "Delete is outside the public four-index replay contract; trace "
          "preflight must reject it before benchmark execution");
    case ycsb_trace::OpType::Merge: {
      if (phase_stop == TracePhaseStop::KV) {
        build_merge_value_slice(scratch, op, fixed_value_len, nullptr);
        ++stats.merge_ops;
        continue;
      }
      stats.request_bytes += key_slice.len;
      index_bench::Slice merged_value;
      if (phase_stop != TracePhaseStop::Dispatch && execute_index_ops) {
        if (auto current = index.get(key_slice); current.has_value()) {
          index_bench::Slice old_value_slice = current->value();
          stats.response_bytes += old_value_slice.len;
          merged_value = build_merge_value_slice(scratch, op, fixed_value_len,
                                                 &old_value_slice);
        } else {
          merged_value =
              build_merge_value_slice(scratch, op, fixed_value_len, nullptr);
        }
      } else {
        merged_value =
            build_merge_value_slice(scratch, op, fixed_value_len, nullptr);
      }
      stats.request_bytes += key_slice.len + merged_value.len;
      if (phase_stop != TracePhaseStop::Dispatch && execute_index_ops) {
        index.put(key_slice, merged_value);
      }
      ++stats.merge_ops;
      break;
    }
    case ycsb_trace::OpType::Scan:
      if (phase_stop == TracePhaseStop::KV) {
        ++stats.scan_ops;
        continue;
      }
      stats.request_bytes += key_slice.len;
      if (phase_stop != TracePhaseStop::Dispatch && execute_index_ops) {
        if (auto results = index.scan(key_slice, op.scan_len); !results.empty()) {
          for (const auto& kv : results) {
            stats.response_bytes += kv.key().len + kv.value().len;
          }
        }
      }
      ++stats.scan_ops;
      break;
    }
  }
  auto loop_t1 = std::chrono::steady_clock::now();
  stats.loop_ops = stats.total_ops();
  stats.loop_ns =
      std::chrono::duration_cast<std::chrono::nanoseconds>(loop_t1 - loop_t0)
          .count();
  stats.loop_iops = stats.loop_ns == 0
                        ? 0.0
                        : static_cast<double>(stats.loop_ops) * 1e9 /
                              static_cast<double>(stats.loop_ns);
  if (progress_interval != 0) {
    std::fprintf(stderr,
                 "dLSM replay thread_id=%u coro_id=%u stage=trace_end "
                 "total_ops=%lu insert=%lu read=%lu update=%lu\n",
                 thread_id, coro_id,
                 static_cast<unsigned long>(op_count),
                 static_cast<unsigned long>(stats.insert_ops),
                 static_cast<unsigned long>(stats.read_ops),
                 static_cast<unsigned long>(stats.update_ops));
  }
  return stats;
}

inline std::unique_ptr<ycsb_trace::TraceGenerator> prepare_trace_generator(
    const std::filesystem::path &trace_root, uint32_t cn_id, uint32_t thread_id,
    uint32_t coro_id, uint32_t coro_per_thread, ycsb_trace::KeyMode key_mode,
    uint32_t fixed_key_size) {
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
    }
  }

  auto generator = std::make_unique<ycsb_trace::TraceGenerator>();
  std::string error;
  if (!generator->open(config, &error)) {
    throw std::runtime_error(error);
  }
  return generator;
}

template <typename IndexT>
task<TraceReplayStats> replay_trace_task(
    IndexT& index, std::filesystem::path trace_root, uint32_t cn_id,
    uint32_t thread_id, uint32_t coro_id, uint32_t coro_per_thread,
    ycsb_trace::KeyMode key_mode = ycsb_trace::KeyMode::LogicalU64,
    uint32_t fixed_key_size = 0, uint32_t fixed_value_len = 0,
    uint64_t progress_interval = 0, bool execute_index_ops = true,
    TracePhaseStop phase_stop = TracePhaseStop::None, uint64_t skip_ops = 0,
    uint64_t max_ops = 0, bool check_reads = false,
    bool check_scans = false, ycsb_trace::TraceGenerator *prepared_generator = nullptr,
    uint64_t exact_scan_records = 0) {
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
    }
  }

  ycsb_trace::TraceGenerator local_generator;
  auto &generator = prepared_generator ? *prepared_generator : local_generator;
  std::string error;
  if (!prepared_generator && !generator.open(config, &error)) {
    throw std::runtime_error(error);
  }

  TraceReplayStats stats;
  dmindex::replay::OperationLatencySampler sampler(stats.latency_samples, cn_id, thread_id, coro_id);
  ycsb_trace::YCSBOp op;
  TraceScratch scratch;
  uint64_t op_count = 0;
  const uint64_t total_available = generator.size();
  const uint64_t begin_index = std::min<uint64_t>(skip_ops, total_available);
  const uint64_t replay_limit = std::min<uint64_t>(
      total_available - begin_index, bounded_trace_op_limit(max_ops));
  if (progress_interval != 0) {
    std::fprintf(stderr,
                 "DART replay thread_id=%u coro_id=%u stage=trace_begin\n",
                 thread_id, coro_id);
  }
  if (phase_stop == TracePhaseStop::Loop) {
    auto loop_t0 = std::chrono::steady_clock::now();
    for (uint64_t replayed = 0; replayed < replay_limit; ++replayed) {
      op_count = begin_index + replayed + 1;
      if (progress_interval != 0 && (op_count % progress_interval) == 0) {
        std::fprintf(stderr,
                     "DART replay thread_id=%u coro_id=%u progress=%lu insert=%lu read=%lu "
                     "update=%lu delete=%lu merge=%lu scan=%lu\n",
                     thread_id, coro_id,
                     static_cast<unsigned long>(op_count),
                     static_cast<unsigned long>(stats.insert_ops),
                     static_cast<unsigned long>(stats.read_ops),
                     static_cast<unsigned long>(stats.update_ops),
                     static_cast<unsigned long>(stats.delete_ops),
                     static_cast<unsigned long>(stats.merge_ops),
                     static_cast<unsigned long>(stats.scan_ops));
      }
      ++stats.insert_ops;
    }
    auto loop_t1 = std::chrono::steady_clock::now();
    stats.loop_ops = stats.total_ops();
    stats.loop_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(loop_t1 - loop_t0)
            .count();
    stats.loop_iops = stats.loop_ns == 0
                          ? 0.0
                          : static_cast<double>(stats.loop_ops) * 1e9 /
                                static_cast<double>(stats.loop_ns);
    if (progress_interval != 0) {
      std::fprintf(stderr,
                   "DART replay thread_id=%u coro_id=%u stage=trace_end "
                   "total_ops=%lu insert=%lu read=%lu update=%lu\n",
                   thread_id, coro_id,
                   static_cast<unsigned long>(op_count),
                   static_cast<unsigned long>(stats.insert_ops),
                   static_cast<unsigned long>(stats.read_ops),
                   static_cast<unsigned long>(stats.update_ops));
    }
    co_return stats;
  }
  auto loop_t0 = std::chrono::steady_clock::now();
  const auto& records = generator.records();
  const uint64_t end_index = begin_index + replay_limit;
  const bool u64_key_fast = use_trace_u64_key_fast_path(config, fixed_key_size);
  for (uint64_t idx = begin_index; idx < end_index; ++idx) {
    const auto& record = records[static_cast<size_t>(idx)];
    const auto op_type = static_cast<ycsb_trace::OpType>(record.op_type);
    const uint32_t value_len =
        fixed_value_len != 0 ? fixed_value_len : record.value_len;
    op_count = idx + 1;
    if (progress_interval != 0 && (op_count % progress_interval) == 0) {
      std::fprintf(stderr,
                   "DART replay thread_id=%u coro_id=%u progress=%lu insert=%lu read=%lu "
                   "update=%lu delete=%lu merge=%lu scan=%lu\n",
                   thread_id, coro_id,
                   static_cast<unsigned long>(op_count),
                   static_cast<unsigned long>(stats.insert_ops),
                   static_cast<unsigned long>(stats.read_ops),
                   static_cast<unsigned long>(stats.update_ops),
                   static_cast<unsigned long>(stats.delete_ops),
                   static_cast<unsigned long>(stats.merge_ops),
                   static_cast<unsigned long>(stats.scan_ops));
    }
    if (phase_stop == TracePhaseStop::Parse) {
      account_trace_op(stats, op_type);
      continue;
    }
    index_bench::Slice key_slice;
    if (u64_key_fast) {
      key_slice = make_trace_u64_key_slice(scratch, record.keynum);
    } else {
      populate_trace_op_from_record(op, record, value_len);
      key_slice = make_trace_key_slice(scratch, generator, op);
    }
    if (fixed_key_size != 0 && key_slice.len != fixed_key_size) {
      throw std::invalid_argument("generated key size=" +
                                  std::to_string(key_slice.len) +
                                  " does not match fixed_key_size=" +
                                  std::to_string(fixed_key_size));
    }
    if (phase_stop == TracePhaseStop::Key) {
      account_trace_op(stats, op_type);
      continue;
    }
    if (u64_key_fast) {
      populate_trace_op_from_record(op, record, value_len);
    }
    switch (op_type) {
      case ycsb_trace::OpType::Insert: {
        const auto value_slice =
            make_trace_value_slice(scratch, op, fixed_value_len, {key_slice.data,static_cast<size_t>(key_slice.len)});
        if (phase_stop == TracePhaseStop::KV) {
          ++stats.insert_ops;
          continue;
        }
        stats.request_bytes += key_slice.len + value_slice.len;
        if (phase_stop != TracePhaseStop::Dispatch && execute_index_ops) {
          auto token = sampler.begin(stats.total_ops(), 0);
          co_await index.put(key_slice, value_slice);
          sampler.finish(token);
        }
        ++stats.insert_ops;
        break;
      }
      case ycsb_trace::OpType::Read: {
        if (phase_stop == TracePhaseStop::KV) {
          ++stats.read_ops;
          continue;
        }
        stats.request_bytes += key_slice.len;
        if (phase_stop != TracePhaseStop::Dispatch && execute_index_ops) {
          auto token = sampler.begin(stats.total_ops(), 1);
          auto value = co_await index.get(key_slice);
          sampler.finish(token);
          if (value.has_value()) {
            const auto actual = value->value();
            stats.response_bytes += actual.len;
            if (check_reads) {
              const auto expected =
                  make_trace_value_slice(scratch, op, fixed_value_len, {key_slice.data,static_cast<size_t>(key_slice.len)});
              if (actual.len != expected.len ||
                  std::memcmp(actual.data, expected.data,
                              static_cast<size_t>(expected.len)) != 0) {
                ++stats.mismatched_reads;
              }
            }
          } else if (check_reads) {
            ++stats.missing_reads;
          }
        }
        ++stats.read_ops;
        break;
      }
      case ycsb_trace::OpType::Update: {
        const auto value_slice =
            make_trace_value_slice(scratch, op, fixed_value_len, {key_slice.data,static_cast<size_t>(key_slice.len)});
        if (phase_stop == TracePhaseStop::KV) {
          ++stats.update_ops;
          continue;
        }
        stats.request_bytes += key_slice.len + value_slice.len;
        if (phase_stop != TracePhaseStop::Dispatch && execute_index_ops) {
          co_await index.put(key_slice, value_slice);
        }
        ++stats.update_ops;
        break;
      }
      case ycsb_trace::OpType::Delete: {
        throw std::runtime_error(
            "Delete is outside the public four-index replay contract; trace "
            "preflight must reject it before benchmark execution");
      }
      case ycsb_trace::OpType::Merge: {
        if (phase_stop == TracePhaseStop::KV) {
          build_merge_value_slice(scratch, op, fixed_value_len, nullptr);
          ++stats.merge_ops;
          continue;
        }
        stats.request_bytes += key_slice.len;
        index_bench::Slice merged_value;
        if (phase_stop != TracePhaseStop::Dispatch && execute_index_ops) {
          if (auto current = co_await index.get(key_slice); current.has_value()) {
            index_bench::Slice old_value_slice = current->value();
            stats.response_bytes += old_value_slice.len;
            merged_value = build_merge_value_slice(scratch, op, fixed_value_len,
                                                   &old_value_slice);
          } else {
            merged_value =
                build_merge_value_slice(scratch, op, fixed_value_len, nullptr);
          }
        } else {
          merged_value =
              build_merge_value_slice(scratch, op, fixed_value_len, nullptr);
        }
        stats.request_bytes += key_slice.len + merged_value.len;
        if (phase_stop != TracePhaseStop::Dispatch && execute_index_ops) {
          co_await index.put(key_slice, merged_value);
        }
        ++stats.merge_ops;
        break;
      }
      case ycsb_trace::OpType::Scan: {
        if (phase_stop == TracePhaseStop::KV) {
          ++stats.scan_ops;
          continue;
        }
        stats.request_bytes += key_slice.len;
        if (phase_stop != TracePhaseStop::Dispatch && execute_index_ops) {
          auto token = sampler.begin(stats.total_ops(), 2);
          auto results = co_await index.scan(key_slice, op.scan_len);
          sampler.finish(token);
          stats.scanned_records += results.size();
          if (check_scans && exact_scan_records) {
            if (!ycsb_trace::is_dictionary_key_mode(generator.config().key_mode) &&
                !ycsb_trace::is_big_endian_u64_key_mode(generator.config().key_mode))
              throw std::runtime_error("dense Scan oracle requires sorted dictionary or BE8 keys");
            five_index_oracle::check_count(exact_scan_records,op.keynum,op.scan_len,results.size());
          }
          uint64_t exact_offset = 0;
          if (check_scans && results.size() < op.scan_len) {
            ++stats.short_scans;
          }
          index_bench::Slice previous_key;
          bool have_previous = false;
          std::optional<uint64_t> previous_dictionary_id;
          for (const auto& kv : results) {
            const auto result_key = kv.key();
            const auto result_value = kv.value();
            stats.response_bytes += result_key.len + result_value.len;
            if (check_scans) {
              if (result_key < key_slice) {
                ++stats.scan_lower_bound_violations;
              }
              if (have_previous && !(previous_key < result_key)) {
                ++stats.scan_order_violations;
              }
              previous_key = result_key;
              have_previous = true;

              std::optional<uint64_t> result_keynum;
              if (ycsb_trace::is_dictionary_key_mode(
                      generator.config().key_mode)) {
                const std::string_view result_view(
                    result_key.data, static_cast<size_t>(result_key.len));
                std::optional<uint64_t> dictionary_id;
                if (previous_dictionary_id.has_value() &&
                    *previous_dictionary_id + 1 <
                        generator.dictionary_key_count() &&
                    generator.dictionary_key(*previous_dictionary_id + 1) ==
                        result_view) {
                  dictionary_id = *previous_dictionary_id + 1;
                } else {
                  dictionary_id =
                      generator.find_dictionary_key_id(result_view);
                }
                if (!dictionary_id.has_value()) {
                  ++stats.scan_key_decode_failures;
                  previous_dictionary_id.reset();
                  continue;
                }
                result_keynum = *dictionary_id;
                previous_dictionary_id = *dictionary_id;
              } else {
                result_keynum =
                    decode_trace_keynum(result_key, generator.config());
              }

              if (!result_keynum.has_value()) {
                ++stats.scan_key_decode_failures;
                continue;
              }

              if (exact_scan_records)
                five_index_oracle::check_rank(exact_scan_records,op.keynum,op.scan_len,
                                             exact_offset++,*result_keynum);
              ycsb_trace::YCSBOp expected_op = op;
              expected_op.keynum = *result_keynum;
              expected_op.value_len =
                  fixed_value_len != 0
                      ? fixed_value_len
                      : static_cast<uint32_t>(result_value.len);
              const auto expected =
                  make_trace_value_slice(scratch, expected_op, fixed_value_len, {result_key.data,static_cast<size_t>(result_key.len)});
              ++stats.scan_value_checks;
              if (result_value.len != expected.len ||
                  std::memcmp(result_value.data, expected.data,
                              static_cast<size_t>(expected.len)) != 0) {
                ++stats.scan_value_mismatches;
              }
            }
          }
        }
        ++stats.scan_ops;
        break;
      }
    }
  }
  auto loop_t1 = std::chrono::steady_clock::now();
  stats.loop_ops = stats.total_ops();
  stats.loop_ns =
      std::chrono::duration_cast<std::chrono::nanoseconds>(loop_t1 - loop_t0)
          .count();
  stats.loop_iops = stats.loop_ns == 0
                        ? 0.0
                        : static_cast<double>(stats.loop_ops) * 1e9 /
                              static_cast<double>(stats.loop_ns);
  if (progress_interval != 0) {
    std::fprintf(stderr,
                 "DART replay thread_id=%u coro_id=%u stage=trace_end "
                 "total_ops=%lu insert=%lu read=%lu update=%lu\n",
                 thread_id, coro_id,
                 static_cast<unsigned long>(op_count),
                 static_cast<unsigned long>(stats.insert_ops),
                 static_cast<unsigned long>(stats.read_ops),
                 static_cast<unsigned long>(stats.update_ops));
  }
  co_return stats;
}



}  // namespace index_test
