#include "dmindex/replay/backends/chime/replay_support.h"
namespace chime_index {
task<ChimeTraceReplayStats>
verify_trace_task(ChimeRdmaClient &client, ChimeTraceReplayOptions options) {
  ChimeTraceReplayStats stats;
  const ChimeRdmaRuntimeStats stats_base = client.runtime_stats();
  ycsb_trace::TraceGenerator generator;
  std::string error;
  if (!open_trace_generator(options, generator, &error)) {
    stats.error = error;
    stats.rdma_stats = client.runtime_stats().delta_since(stats_base);
    co_return stats;
  }

  mart::TraceScratch scratch;
  ycsb_trace::YCSBOp op;
  uint64_t trace_ops = 0;
  while (generator.next(op)) {
    if (options.max_ops != 0 && trace_ops >= options.max_ops) {
      break;
    }
    ++trace_ops;
    if (options.fixed_value_len != 0) {
      op.value_len = options.fixed_value_len;
    }

    const bool verify_insert =
        options.verify_inserts &&
        op.op_type == ycsb_trace::OpType::Insert;
    const bool verify_update =
        options.verify_updates &&
        (op.op_type == ycsb_trace::OpType::Update ||
         op.op_type == ycsb_trace::OpType::Merge);
    if (!verify_insert && !verify_update) {
      continue;
    }

    mart::Key key = make_replay_key(scratch, generator, op);
    std::optional<mart::OwnedBytes> got = co_await client.search(key);
    ++stats.total_ops;
    uint64_t &verified =
        verify_insert ? stats.verified_inserts : stats.verified_updates;
    uint64_t &missing =
        verify_insert ? stats.missing_inserts : stats.missing_updates;
    uint64_t &mismatched =
        verify_insert ? stats.mismatched_inserts : stats.mismatched_updates;
    ++verified;
    if (!got.has_value()) {
      ++missing;
      continue;
    }

    const mart::Slice observed = got->slice();
    const uint32_t expected_len =
        options.fixed_value_len != 0
            ? options.fixed_value_len
            : static_cast<uint32_t>(observed.len);
    const mart::Value expected = make_replay_value_for_observed_len(
        scratch, op.logical_keynum, op.physical_keynum, expected_len,
        options.value_seed,key.view());
    if (!value_equal(*got, expected)) {
      ++mismatched;
    }
  }

  stats.rdma_stats = client.runtime_stats().delta_since(stats_base);
  co_return stats;
}

} // namespace chime_index
