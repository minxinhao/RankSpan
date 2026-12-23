#include "dmindex/benchmark/dense_scan_oracle.h"
#include "smart/smart_rdma_replay.h"

#include "dmindex/replay/backends/smart/replay_support.h"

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

namespace {


} // namespace


bool prepare_replay_trace(const SmartTraceReplayOptions &options,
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

task<SmartTraceReplayStats>
replay_trace_task(SmartRdmaClient &client,
                  SmartTraceReplayOptions options) {
  SmartTraceReplayStats stats;

  // TraceGenerator::open 会加载/准备当前 cn-thread-coro 对应的 stream；
  // while(generator.next(op)) 只是顺序取下一条已解析 op，不在每次 next 时重新
  // 打开 trace 文件。这里保持 DWTree 风格：生成当前 op 的 Slice 后立即
  // co_await SMART insert/search/scan，不把所有 op 再复制到额外 vector。
  ycsb_trace::TraceGenerator local_generator;
  auto &generator = options.prepared_generator ? *options.prepared_generator
                                               : local_generator;
  std::string error;
  if (!options.prepared_generator &&
      !prepare_replay_trace(options, generator, &error)) {
    stats.error = error;
    co_await client.start();
    co_await client.stop();
    co_return stats;
  }

  mart::TraceScratch scratch;
  dmindex::replay::OperationLatencySampler sampler(stats.latency_samples,
      options.cn_id, options.thread_id, options.coro_id);
  ycsb_trace::YCSBOp op;

  co_await client.start();
  while (generator.next(op)) {
    if (options.max_ops != 0 && stats.total_ops >= options.max_ops) {
      break;
    }
    if (options.fixed_value_len != 0) {
      op.value_len = options.fixed_value_len;
    }

    mart::Key key = make_replay_key(scratch, generator, op);
    switch (op.op_type) {
    case ycsb_trace::OpType::Insert: {
      mart::Value value =
          make_replay_value(scratch, op, options.value_seed,key.view());
      auto token = sampler.begin(stats.total_ops, 0);
      co_await client.insert(key, value);
      sampler.finish(token);
      ++stats.insert_ops;
      if (options.progress != nullptr) {
        add_progress(options.progress->insert_ops);
      }
      break;
    }
    case ycsb_trace::OpType::Read: {
      const bool read_covered =
          options.read_coverage == nullptr ||
          options.read_coverage->contains(op.logical_keynum);
      if (options.filter_uncovered_reads && !read_covered) {
        ++stats.skipped_read_ops;
        if (options.progress != nullptr) {
          add_progress(options.progress->skipped_read_ops);
        }
        continue;
      }

      auto token = sampler.begin(stats.total_ops, 1);
      std::optional<mart::OwnedBytes> got = co_await client.search(key);
      sampler.finish(token);
      if (options.check_reads) {
        // partial load 或独立 run trace 可能读到未被 load phase 覆盖的 key。
        // coverage 模式仍执行 search 计入吞吐，只跳过未覆盖 key 的 correctness check。
        if (options.skip_uncovered_reads && !read_covered) {
          ++stats.skipped_read_checks;
          if (options.progress != nullptr) {
            add_progress(options.progress->skipped_read_checks);
          }
          ++stats.read_ops;
          if (options.progress != nullptr) {
            add_progress(options.progress->read_ops);
          }
          break;
        }
        mart::Value expected =
            make_replay_value(scratch, op, options.value_seed,key.view());
        if (!got.has_value()) {
          ++stats.missing_reads;
          if (options.progress != nullptr) {
            add_progress(options.progress->missing_reads);
          }
          record_first_error(stats, "missing_read", options, generator, op,
                             stats.total_ops, key, expected);
        } else {
          if (!value_equal(*got, expected)) {
            ++stats.mismatched_reads;
            if (options.progress != nullptr) {
              add_progress(options.progress->mismatched_reads);
            }
            record_first_error(stats, "mismatched_read", options, generator,
                               op, stats.total_ops, key, expected);
          }
        }
      }
      ++stats.read_ops;
      if (options.progress != nullptr) {
        add_progress(options.progress->read_ops);
      }
      break;
    }
    case ycsb_trace::OpType::Update: {
      mart::Value value =
          make_replay_value(scratch, op, options.value_seed,key.view());
      co_await client.insert(key, value);
      ++stats.update_ops;
      if (options.progress != nullptr) {
        add_progress(options.progress->update_ops);
      }
      break;
    }
    case ycsb_trace::OpType::Merge: {
      mart::Value value =
          make_replay_value(scratch, op, options.value_seed,key.view());
      co_await client.insert(key, value);
      ++stats.merge_ops;
      if (options.progress != nullptr) {
        add_progress(options.progress->merge_ops);
      }
      break;
    }
    case ycsb_trace::OpType::Scan: {
      auto token = sampler.begin(stats.total_ops, 2);
      std::vector<mart::KVPair> result =
          co_await client.scan(key, static_cast<size_t>(op.scan_len));
      sampler.finish(token);
      stats.scanned_records += result.size();
      if (options.progress != nullptr) {
        add_progress(options.progress->scanned_records, result.size());
      }
      if (options.check_scans) {
        if (options.exact_scan_records) {
          if (!ycsb_trace::is_dictionary_key_mode(generator.config().key_mode) &&
              !ycsb_trace::is_big_endian_u64_key_mode(generator.config().key_mode))
            throw std::runtime_error("dense Scan oracle requires sorted dictionary or BE8 keys");
          five_index_oracle::check_count(options.exact_scan_records,op.logical_keynum,
                                        op.scan_len,result.size());
        }
        // 当前 scan 校验只检查 lower-bound、严格递增、可解码 key 和 deterministic
        // value；exact oracle 仍留给后续设计，所以 short_scans 只是统计项。
        if (result.size() < op.scan_len) {
          ++stats.short_scans;
          if (options.progress != nullptr) {
            add_progress(options.progress->short_scans);
          }
        }

        mart::TraceScratch value_scratch;
        std::optional<uint64_t> previous_dictionary_id;
        for (size_t i = 0; i < result.size(); ++i) {
          mart::Key result_key = result[i].key_slice();
          if (result_key.compare(key) < 0) {
            ++stats.scan_lower_bound_violations;
            if (options.progress != nullptr) {
              add_progress(options.progress->scan_lower_bound_violations);
            }
            record_scan_error(stats, "scan_lower_bound", options, generator,
                              op, stats.total_ops, key, i, result_key);
          }
          if (i > 0 && result[i - 1].key_slice().compare(result_key) >= 0) {
            ++stats.scan_order_violations;
            if (options.progress != nullptr) {
              add_progress(options.progress->scan_order_violations);
            }
            record_scan_error(stats, "scan_order", options, generator, op,
                              stats.total_ops, key, i, result_key);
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
            if (options.progress != nullptr) {
              add_progress(options.progress->scan_key_decode_failures);
            }
            record_scan_error(stats, "scan_key_decode", options, generator,
                              op, stats.total_ops, key, i, result_key);
            continue;
          }
          if (ycsb_trace::is_dictionary_key_mode(
                  generator.config().key_mode)) {
            previous_dictionary_id = *logical_keynum;
          }

          if (options.exact_scan_records)
            five_index_oracle::check_rank(options.exact_scan_records,op.logical_keynum,
                                         op.scan_len,i,*logical_keynum);
          ycsb_trace::YCSBOp expected_op = op;
          expected_op.logical_keynum = *logical_keynum;
          expected_op.physical_keynum =
              ycsb_trace::physical_keynum(*logical_keynum,
                                           generator.config().key_mode);
          mart::Value expected =
              make_replay_value(value_scratch, expected_op,
                                options.value_seed,result[i].key_slice().view());
          ++stats.scan_value_checks;
          if (options.progress != nullptr) {
            add_progress(options.progress->scan_value_checks);
          }
          if (!value_equal(result[i].value_slice(), expected)) {
            ++stats.scan_value_mismatches;
            if (options.progress != nullptr) {
              add_progress(options.progress->scan_value_mismatches);
            }
            record_scan_error(stats, "scan_value_mismatch", options,
                              generator, op, stats.total_ops, key, i,
                              result_key);
          }
        }
      }
      ++stats.scan_ops;
      if (options.progress != nullptr) {
        add_progress(options.progress->scan_ops);
      }
      break;
    }
    case ycsb_trace::OpType::Delete:
      throw std::runtime_error(
          "SMART does not implement Delete; trace preflight must reject it");
    }

    ++stats.total_ops;
    if (options.progress != nullptr) {
      add_progress(options.progress->total_ops);
    }
  }
  co_await client.stop();

  co_return stats;
}


} // namespace smart_index
