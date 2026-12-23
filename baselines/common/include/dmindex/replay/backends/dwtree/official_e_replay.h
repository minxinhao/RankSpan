#pragma once

#include "trace/official_e_state.h"
#include "dmindex/replay/backends/dwtree/trace_adapter.h"

#include <chrono>

namespace dmindex::replay::official_e {

template <class Context>
class DwtreeWords {
 public:
  DwtreeWords(Context &ctx, uint64_t base) : ctx_(ctx), base_(base) {}

  task<uint64_t> load(uint64_t offset) {
    auto *alloc = ctx_.buffer_alloc();
    alloc->ReSet(0);
    auto *data = alloc->template alloc<uint64_t>(1, true);
    co_await ctx_.read(base_ + offset, data, sizeof(*data));
    ++reads;
    co_return *data;
  }

  task<bool> cas(uint64_t offset, uint64_t expected, uint64_t desired) {
    ctx_.buffer_alloc()->ReSet(0);
    const bool ok = co_await ctx_.cas(base_ + offset, expected, desired);
    ++atomics;
    co_return ok;
  }

  uint64_t reads = 0;
  uint64_t atomics = 0;

 private:
  Context &ctx_;
  uint64_t base_;
};

inline std::string_view view(index_bench::Slice slice) {
  return {slice.data, static_cast<size_t>(slice.len)};
}

struct DwtreeRun {
  Spec spec;
  uint64_t base = 0;
  bool final_verify = false;
  Oracle oracle;
};

template <class Index, class Context>
task<index_test::TraceReplayStats> replay_dwtree(
    Index &index, Context &ctx, const DwtreeRun &e,
    const ycsb_trace::TraceGenerator *generator, unsigned cn, unsigned thread,
    unsigned coro, uint64_t source, uint64_t sources) {
  using Clock = std::chrono::steady_clock;
  DwtreeWords words(ctx, e.base);
  const auto &spec = e.spec;
  index_test::TraceReplayStats stats;
  index_test::TraceScratch scratch;
  OperationLatencySampler sampler(stats.latency_samples, cn, thread, coro);
  std::string payload(spec.value_bytes,'\0');
  const bool dataintegrity=official_ycsb::dataintegrity_enabled();
  const auto expected_value = [&](uint64_t id,std::string_view key) {
    if (dataintegrity) {
      official_ycsb::fill_dataintegrity_value(payload.data(),payload.size(),key);
      return index_bench::Slice(payload.data(),payload.size());
    }
    ycsb_trace::YCSBOp value_op{};
    value_op.keynum = id;
    value_op.value_len = 8;
    return index_test::make_trace_value_slice(scratch, value_op, 8);
  };
  const auto started = Clock::now();

  if (e.final_verify) {
    if (!spec.fixed_keys) {
      const auto reserved = co_await words.load(0);
      const auto acknowledged = co_await words.load(8);
      require(reserved == acknowledged && acknowledged == spec.inserts,
              "Official E final acknowledged prefix");
    }
    for (uint64_t id = source; id < spec.records + spec.inserts; id += sources) {
      const auto k = official_ycsb::key(id);
      const auto value = co_await index.get(index_bench::Slice(k.data(), k.size()));
      require(value && view(value->value()) == view(expected_value(id,k)),
              "Official E final readback");
      ++stats.read_ops;
    }
  } else {
    require(generator, "Official E requires existing preloaded trace");
    const auto &h = generator->header();
    require(h.flags & ycsb_trace::kTraceFlagOfficialYcsb, "Official E trace flag missing");
    require(h.phase == static_cast<uint32_t>(ycsb_trace::Phase::Run) &&
                h.record_count == spec.records && h.operation_count == spec.operations &&
                h.global_stream_id == source && h.total_streams == sources &&
                trace_keys_match(h,spec,ycsb_trace::kTraceFlagOfficialEFixedKeys),
            "Official E trace input binding");
    const auto universe = official_ycsb::predicted_items(spec.records, spec.operations);
    using Op = ycsb_trace::OpType;
    for (const auto &r : generator->records()) {
      if (r.op_type == static_cast<uint8_t>(ycsb_trace::OpType::Insert)) {
        auto sample = sampler.begin(stats.total_ops(), 0);
        const auto id = spec.fixed_keys ? r.keynum-spec.records : (co_await reserve(words));
        require(id < spec.inserts, "Official E input exceeds audited insert count");
        const auto key = official_ycsb::key(spec.records + id);
        const auto value = expected_value(spec.records+id,key);
        co_await index.put(index_bench::Slice(key.data(), key.size()), value);
        if (!spec.fixed_keys)
          co_await acknowledge(words,id);
        sampler.finish(sample);
        stats.request_bytes += key.size() + value.len;
        ++stats.insert_ops;
      } else if (spec.point_replay) {
        const auto operation = static_cast<Op>(r.op_type);
        require((operation == Op::Read && r.keynum < spec.records + spec.inserts) ||
                    (operation == Op::Update && r.keynum < spec.records),
                "Point replay operation/domain");
        const auto key = official_ycsb::key(r.keynum);
        const auto key_slice = index_bench::Slice(key.data(), key.size());
        const auto expected = expected_value(r.keynum, key);
        stats.request_bytes += key.size();
        if (operation == Op::Update) {
          auto sample = sampler.begin(stats.total_ops(), 0);
          co_await index.put(key_slice, expected);
          sampler.finish(sample);
          stats.request_bytes += expected.len;
          ++stats.update_ops;
        } else {
          auto sample = sampler.begin(stats.total_ops(), 1);
          const auto got = co_await index.get(key_slice);
          sampler.finish(sample);
          require(got && view(got->value()) == view(expected), "Point replay Get value");
          stats.response_bytes += expected.len;
          ++stats.read_ops;
        }
      } else {
        require(r.op_type == static_cast<uint8_t>(ycsb_trace::OpType::Scan) &&
                    r.scan_len && r.scan_len <= 100, "Official E operation input");
        auto sample = sampler.begin(stats.total_ops(), 2);
        const auto acknowledged = spec.fixed_keys ? 0 : (co_await words.load(8));
        require(acknowledged <= spec.inserts, "Official E Scan visibility bound");
        const auto id = spec.fixed_keys ? r.keynum : start(r.keynum,spec.records+acknowledged,universe);
        require(id<spec.records+acknowledged,"Official E Scan start domain");
        const auto key = official_ycsb::key(id);
        auto rows = co_await index.scan(index_bench::Slice(key.data(), key.size()), r.scan_len);
        sampler.finish(sample);
        uint64_t reserved_end = 0;
        if (!e.oracle.empty())
          reserved_end = spec.records + (spec.fixed_keys ? spec.inserts : (co_await words.load(0)));
        verify_scan(rows, r.scan_len, key, id, spec.records + acknowledged, reserved_end, spec.value_bytes, e.oracle,
                    [](const auto &kv) { return view(kv.key()); },
                    [](const auto &kv) { return view(kv.value()); },
                    [&](auto logical,auto key_bytes) { return view(expected_value(logical,key_bytes)); });
        stats.request_bytes += key.size();
        stats.scanned_records += rows.size();
        stats.short_scans += rows.size() < r.scan_len;
        for (const auto &row : rows)
          stats.response_bytes += row.key().len + row.value().len;
        ++stats.scan_ops;
      }
    }
    require(stats.total_ops() == h.local_op_count, "Official E source op count");
  }
  stats.loop_ops = stats.total_ops();
  stats.loop_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - started).count();
  if (stats.loop_ns)
    stats.loop_iops = double(stats.loop_ops) * 1e9 / stats.loop_ns;
  co_return stats;
}

}  // namespace dmindex::replay::official_e
