#include "dmindex/benchmark/dense_scan_oracle.h"
#include "chime/chime_rdma_replay.h"

#include "dmindex/replay/backends/chime/replay_support.h"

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

namespace {


} // namespace


bool prepare_replay_trace(const ChimeTraceReplayOptions &options,
                          ycsb_trace::TraceGenerator &generator,
                          std::string *error) {
  if (!open_trace_generator(options, generator, error)) return false;
  ycsb_trace::YCSBOp skipped;
  for (uint64_t i = 0; i < options.skip_ops; ++i) {
    if (!generator.next(skipped)) {
      if (error) *error = "trace window skip exceeds source stream";
      return false;
    }
  }
  return true;
}

task<ChimeTraceReplayStats>
replay_trace_task(ChimeRdmaClient &client, ChimeTraceReplayOptions options) {
  ChimeTraceReplayStats stats;
  const ChimeRdmaRuntimeStats stats_base = client.runtime_stats();
  if (options.inflight_slot != nullptr) {
    client.set_lock_ownership_sink(&options.inflight_slot->lock_ownership);
  }
  if (options.inflight_slot != nullptr && options.inflight_rdma_stages) {
    client.set_stage_sink(&options.inflight_slot->rdma_stage);
  }

  ycsb_trace::TraceGenerator local_generator;
  auto &generator = options.prepared_generator ? *options.prepared_generator
                                               : local_generator;
  std::string error;
  if (!options.prepared_generator &&
      !prepare_replay_trace(options, generator, &error)) {
    stats.error = error;
    publish_replay_state(options, ChimeTraceReplayState::Error,
                         "replay.error", stats.total_ops);
    client.set_stage_sink(nullptr);
    client.set_lock_ownership_sink(nullptr);
    stats.rdma_stats = client.runtime_stats().delta_since(stats_base);
    co_return stats;
  }

  mart::TraceScratch scratch;
  dmindex::replay::OperationLatencySampler sampler(stats.latency_samples,
      options.cn_id, options.thread_id, options.coro_id);
  ycsb_trace::YCSBOp op;

  publish_replay_state(options, ChimeTraceReplayState::Idle,
                       "replay.phase_active", stats.total_ops);
  while (generator.next(op)) {
    if (options.cancel_requested != nullptr &&
        options.cancel_requested->load(std::memory_order_acquire)) {
      break;
    }
    if (options.max_ops != 0 && stats.total_ops >= options.max_ops) {
      break;
    }
    if (options.fixed_value_len != 0) {
      op.value_len = options.fixed_value_len;
    }

    mart::Key key = make_replay_key(scratch, generator, op);
    publish_replay_operation(options, stats.total_ops, op, "replay.op.begin");
    const bool track_slow_op = options.slow_op_ms != 0;
    ChimeRdmaRuntimeStats op_stats_base;
    std::chrono::steady_clock::time_point op_start;
    if (track_slow_op) {
      op_stats_base = client.runtime_stats();
      op_start = std::chrono::steady_clock::now();
    }

    print_progress(options, stats.total_ops, op, "begin");
    switch (op.op_type) {
    case ycsb_trace::OpType::Insert: {
      mart::Value value = make_replay_value(scratch, op, options.value_seed,key.view());
      publish_replay_stage(options, "replay.put");
      auto token = sampler.begin(stats.total_ops, 0);
      const bool applied = co_await apply_put(client, key, value);
      sampler.finish(token);
      print_progress(options, stats.total_ops, op,
                     applied ? "write_ok" : "write_fail");
      if (!applied) {
        ++stats.failed_writes;
      }
      ++stats.insert_ops;
      break;
    }
    case ycsb_trace::OpType::Read: {
      publish_replay_stage(options, "replay.search");
      auto token = sampler.begin(stats.total_ops, 1);
      std::optional<mart::OwnedBytes> got = co_await client.search(key);
      sampler.finish(token);
      if (options.check_reads) {
        if (!got.has_value()) {
          ++stats.missing_reads;
          if (stats.error.empty()) {
            stats.error =
                "missing_read cn=" + std::to_string(options.cn_id) +
                " thread=" + std::to_string(options.thread_id) +
                " coro=" + std::to_string(options.coro_id) +
                " stream_op=" + std::to_string(stats.total_ops) +
                " trace_keynum=" + std::to_string(op.logical_keynum) +
                " physical_keynum=" + std::to_string(op.physical_keynum);
          }
        } else {
          mart::Slice got_slice = got->slice();
          const uint32_t expected_len =
              options.fixed_value_len != 0
                  ? options.fixed_value_len
                  : static_cast<uint32_t>(got_slice.len);
          mart::Value expected = make_replay_value_for_observed_len(
              scratch, op.logical_keynum, op.physical_keynum,
              expected_len, options.value_seed,key.view());
          if (!value_equal(*got, expected)) {
            ++stats.mismatched_reads;
          }
        }
      }
      ++stats.read_ops;
      break;
    }
    case ycsb_trace::OpType::Update: {
      mart::Value value = make_replay_value(scratch, op, options.value_seed,key.view());
      publish_replay_stage(options, "replay.put");
      const bool applied = co_await apply_put(client, key, value);
      print_progress(options, stats.total_ops, op,
                     applied ? "write_ok" : "write_fail");
      if (!applied) {
        ++stats.failed_writes;
      }
      ++stats.update_ops;
      break;
    }
    case ycsb_trace::OpType::Merge: {
      mart::Value value = make_replay_value(scratch, op, options.value_seed,key.view());
      publish_replay_stage(options, "replay.put");
      const bool applied = co_await apply_put(client, key, value);
      print_progress(options, stats.total_ops, op,
                     applied ? "write_ok" : "write_fail");
      if (!applied) {
        ++stats.failed_writes;
      }
      ++stats.merge_ops;
      break;
    }
    case ycsb_trace::OpType::Scan: {
      publish_replay_stage(options, "replay.scan");
      auto token = sampler.begin(stats.total_ops, 2);
      std::vector<mart::KVPair> result =
          co_await client.scan(key, static_cast<size_t>(op.scan_len));
      sampler.finish(token);
      stats.scanned_records += result.size();
      if (options.check_scans) {
        if (options.exact_scan_records) {
          if (!ycsb_trace::is_dictionary_key_mode(generator.config().key_mode) &&
              !ycsb_trace::is_big_endian_u64_key_mode(generator.config().key_mode))
            throw std::runtime_error("dense Scan oracle requires sorted dictionary or BE8 keys");
          five_index_oracle::check_count(options.exact_scan_records,op.logical_keynum,
                                        op.scan_len,result.size());
        }
        if (result.size() < op.scan_len) {
          ++stats.short_scans;
        }

        mart::TraceScratch value_scratch;
        std::optional<uint64_t> previous_dictionary_id;
        for (size_t i = 0; i < result.size(); ++i) {
          mart::Key result_key = result[i].key_slice();
          if (result_key.compare(key) < 0) {
            ++stats.scan_lower_bound_violations;
          }
          if (i > 0 && result[i - 1].key_slice().compare(result_key) >= 0) {
            ++stats.scan_order_violations;
          }

          std::optional<uint64_t> logical_keynum;
          if (ycsb_trace::is_dictionary_key_mode(
                  generator.config().key_mode)) {
            const std::string_view result_view(
                result_key.data, static_cast<size_t>(result_key.len));
            if (previous_dictionary_id.has_value() &&
                *previous_dictionary_id + 1 <
                    generator.dictionary_key_count() &&
                generator.dictionary_key(*previous_dictionary_id + 1) ==
                    result_view) {
              logical_keynum = *previous_dictionary_id + 1;
            } else {
              logical_keynum =
                  generator.find_dictionary_key_id(result_view);
            }
          } else {
            logical_keynum =
                decode_replay_logical_key(result_key, generator.config());
          }
          if (!logical_keynum.has_value()) {
            ++stats.scan_key_decode_failures;
            continue;
          }
          if (ycsb_trace::is_dictionary_key_mode(
                  generator.config().key_mode)) {
            previous_dictionary_id = *logical_keynum;
          }

          if (options.exact_scan_records)
            five_index_oracle::check_rank(options.exact_scan_records,op.logical_keynum,
                                         op.scan_len,i,*logical_keynum);
          const uint64_t physical_keynum =
              ycsb_trace::physical_keynum(*logical_keynum,
                                           generator.config().key_mode);
          const uint32_t expected_len =
              options.fixed_value_len != 0
                  ? options.fixed_value_len
                  : static_cast<uint32_t>(result[i].value_slice().len);
          mart::Value expected = make_replay_value_for_observed_len(
              value_scratch, *logical_keynum, physical_keynum,
              expected_len, options.value_seed,result[i].key_slice().view());
          ++stats.scan_value_checks;
          if (!value_equal(result[i].value_slice(), expected)) {
            ++stats.scan_value_mismatches;
          }
        }
      }
      if (options.check_range_scans) {
        mart::OwnedBytes upper_bound;
        std::vector<mart::OwnedBytes> probe_keys;
        if (!make_range_scan_probe_keys(generator.config(), op, upper_bound,
                                        probe_keys) ||
            upper_bound.slice().compare(key) <= 0) {
          ++stats.range_scan_boundary_skips;
        } else {
          publish_replay_stage(options, "replay.range_scan_exact_probe");
          std::vector<mart::KVPair> range_result =
              co_await client.range_scan_with_exact_probe_keys(
                  key, upper_bound.slice(), static_cast<size_t>(op.scan_len),
                  std::move(probe_keys));
          ++stats.range_scan_ops;
          stats.range_scanned_records += range_result.size();
          if (range_result.size() < op.scan_len) {
            ++stats.range_short_scans;
          }

          mart::TraceScratch value_scratch;
          for (size_t i = 0; i < range_result.size(); ++i) {
            mart::Key result_key = range_result[i].key_slice();
            if (result_key.compare(key) < 0) {
              ++stats.range_lower_bound_violations;
            }
            if (result_key.compare(upper_bound.slice()) >= 0) {
              ++stats.range_upper_bound_violations;
            }
            if (i > 0 &&
                range_result[i - 1].key_slice().compare(result_key) >= 0) {
              ++stats.range_order_violations;
            }

            std::optional<uint64_t> logical_keynum =
                decode_replay_logical_key(result_key, generator.config());
            if (!logical_keynum.has_value()) {
              ++stats.range_key_decode_failures;
              continue;
            }

            const uint64_t physical_keynum =
                ycsb_trace::physical_keynum(*logical_keynum,
                                             generator.config().key_mode);
            const uint32_t expected_len =
                options.fixed_value_len != 0
                    ? options.fixed_value_len
                    : static_cast<uint32_t>(
                          range_result[i].value_slice().len);
            mart::Value expected = make_replay_value_for_observed_len(
                value_scratch, *logical_keynum, physical_keynum,
                expected_len, options.value_seed,range_result[i].key_slice().view());
            ++stats.range_value_checks;
            if (!value_equal(range_result[i].value_slice(), expected)) {
              ++stats.range_value_mismatches;
            }
          }
        }
      }
      ++stats.scan_ops;
      break;
    }
    case ycsb_trace::OpType::Delete:
      throw std::runtime_error(
          "CHIME does not implement Delete; trace preflight must reject it");
    }

    print_progress(options, stats.total_ops, op, "end");
    if (track_slow_op) {
      const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now() - op_start);
      print_slow_op(options, stats.total_ops, op,
                    static_cast<uint64_t>(elapsed.count()),
                    client.runtime_stats().delta_since(op_stats_base));
    }
    publish_replay_state(options, ChimeTraceReplayState::Idle,
                         "replay.op.end", stats.total_ops);
    ++stats.total_ops;
    if (options.cancel_requested != nullptr &&
        options.cancel_requested->load(std::memory_order_acquire)) {
      break;
    }
  }
  publish_replay_state(options, ChimeTraceReplayState::Done, "replay.done",
                       stats.total_ops);
  client.set_stage_sink(nullptr);
  client.set_lock_ownership_sink(nullptr);

  stats.rdma_stats = client.runtime_stats().delta_since(stats_base);
  co_return stats;
}


} // namespace chime_index
