#pragma once

#include "rdma_ctx.h"
#include "rdma/buffer_allocator.h"
#include "dmindex/replay/backends/mart/varlen_kv.h"
#include "dmindex/replay/backends/mart/ycsb_trace_generator.h"
#include "trace/official_e_state.h"
#include "dmindex/replay/operation_latency.h"

#include <cstring>

namespace dmindex::replay::official_e {

class MartWords {
 public:
  MartWords(rdma_ctx &ctx, BufferAlloc &buffer, r_addr base)
      : ctx_(ctx), buffer_(buffer), base_(base) {}

  task<uint64_t> load(uint64_t offset) {
    require(!(base_==r_addr::Null()),"Official E load needs coordinated state");
    buffer_.ReSet(0);
    auto *word = buffer_.alloc<uint64_t>(1, true);
    co_await ctx_.read(base_ + offset, word, sizeof(*word));
    co_return *word;
  }

  task<bool> cas(uint64_t offset, uint64_t expected, uint64_t desired) {
    require(!(base_==r_addr::Null()),"Official E CAS needs coordinated state");
    co_return co_await ctx_.cas(base_ + offset, expected, desired);
  }

  task<> initialize() {
    const auto bytes = static_cast<uint32_t>(std::min<uint64_t>(buffer_.capacity(), 4096));
    require(bytes > 0, "Official E local state buffer");
    buffer_.ReSet(0);
    auto *data = buffer_.alloc<char>(bytes, true);
    std::memset(data, 0, bytes);
    for (uint64_t offset = 0; offset < state_bytes;) {
      const auto len = static_cast<uint32_t>(std::min<uint64_t>(bytes, state_bytes - offset));
      co_await ctx_.write(base_ + offset, data, len);
      offset += len;
    }
  }

 private:
  rdma_ctx &ctx_;
  BufferAlloc &buffer_;
  r_addr base_;
};

struct MartRun {
  Spec spec;
  r_addr base = r_addr::Null();
  bool final_verify = false;
  Oracle oracle;
};

template <class Cluster>
void initialize_mart_state(MartRun &run, Cluster &cluster, Spec spec) {
  if (!spec.enabled())
    return;
  run.spec = spec;
  run.oracle = build_oracle(spec);
  if (spec.fixed_keys)
    return;
  const auto &region = cluster.remote_regions().front();
  const auto &cfg = cluster.config();
  require(region.rlen > cfg.remote_tail_reserved && cfg.remote_tail_reserved >= state_bytes,
          "Official E needs a reserved MN state region");
  run.base = r_addr(0, region.raddr + region.rlen - cfg.remote_tail_reserved);
  if (cfg.machine_id == 0) {
    MartWords words(*cluster.context(0, 0), *cluster.buffer_alloc(0), run.base);
    cluster.worker(0)->run(words.initialize());
  }
}

template <class Stats, class Index, class Insert>
task<Stats> replay_mart(Index &index, rdma_ctx &ctx, BufferAlloc &buffer,
                       const MartRun &e, const ycsb_trace::TraceGenerator *generator,
                       unsigned cn, unsigned thread, unsigned coro,
                       uint64_t source, uint64_t sources, Insert insert) {
  MartWords words(ctx, buffer, e.base);
  const auto &spec = e.spec;
  Stats stats;
  OperationLatencySampler sampler(stats.latency_samples, cn, thread, coro);
  uint64_t value_word = 0;
  std::string payload(spec.value_bytes,'\0');
  const bool dataintegrity=official_ycsb::dataintegrity_enabled();
  const auto value_view = [&](uint64_t id,std::string_view key) -> std::string_view {
    if (dataintegrity) {
      official_ycsb::fill_dataintegrity_value(payload.data(),payload.size(),key);
      return payload;
    }
    value_word = id;
    return {reinterpret_cast<const char *>(&value_word), sizeof(value_word)};
  };
  if (e.final_verify) {
    if (!spec.fixed_keys) {
      const auto reserved = co_await words.load(0);
      const auto acknowledged = co_await words.load(8);
      require(reserved == acknowledged && acknowledged == spec.inserts,
              "Official E final acknowledged prefix");
    }
    for (uint64_t id = source; id < spec.records + spec.inserts; id += sources) {
      const auto key = official_ycsb::key(id);
      const auto value = co_await index.search(mart::Key(key));
      require(value && value->slice().view() == value_view(id,key), "Official E final readback");
      ++stats.read_ops;
    }
    stats.total_ops = stats.read_ops;
    co_return stats;
  }

  require(generator, "Official E requires preloaded trace");
  const auto &h = generator->header();
  require((h.flags & ycsb_trace::kTraceFlagOfficialYcsb) &&
              h.phase == static_cast<uint32_t>(ycsb_trace::Phase::Run) &&
              h.record_count == spec.records && h.operation_count == spec.operations &&
              h.global_stream_id == source && h.total_streams == sources &&
                trace_keys_match(h,spec,ycsb_trace::kTraceFlagOfficialEFixedKeys),
          "Official E trace input binding");
  const auto universe = official_ycsb::predicted_items(spec.records, spec.operations);
  using Op = ycsb_trace::OpType;
  for (const auto &r : generator->records()) {
    if (r.op_type == static_cast<uint8_t>(ycsb_trace::OpType::Insert)) {
      auto sample = sampler.begin(stats.total_ops, 0);
      auto id=r.keynum-spec.records;
      if (!spec.fixed_keys)
        id=co_await reserve(words);
      require(id < spec.inserts, "Official E input exceeds audited insert count");
      const auto key = official_ycsb::key(spec.records + id);
      const auto value = value_view(spec.records+id,key);
      co_await insert(index, mart::Key(key), mart::Value(value));
      if (!spec.fixed_keys)
        co_await acknowledge(words,id);
      sampler.finish(sample);
      ++stats.insert_ops;
    } else if (spec.point_replay) {
      const auto operation = static_cast<Op>(r.op_type);
      require((operation == Op::Read && r.keynum < spec.records + spec.inserts) ||
                  (operation == Op::Update && r.keynum < spec.records),
              "Point replay operation/domain");
      const auto key = official_ycsb::key(r.keynum);
      const auto expected = value_view(r.keynum, key);
      if (operation == Op::Update) {
        auto sample = sampler.begin(stats.total_ops, 0);
        co_await insert(index, mart::Key(key), mart::Value(expected));
        sampler.finish(sample);
        ++stats.update_ops;
      } else {
        auto sample = sampler.begin(stats.total_ops, 1);
        const auto got = co_await index.search(mart::Key(key));
        sampler.finish(sample);
        require(got && got->slice().view() == expected, "Point replay Get value");
        ++stats.read_ops;
      }
    } else {
      require(r.op_type == static_cast<uint8_t>(ycsb_trace::OpType::Scan) &&
                  r.scan_len && r.scan_len <= 100, "Official E operation input");
      auto sample = sampler.begin(stats.total_ops, 2);
      uint64_t acknowledged=0;
      if (!spec.fixed_keys)
        acknowledged=co_await words.load(8);
      require(acknowledged <= spec.inserts, "Official E Scan visibility bound");
      const auto id = spec.fixed_keys ? r.keynum : start(r.keynum,spec.records+acknowledged,universe);
      require(id<spec.records+acknowledged,"Official E Scan start domain");
      const auto key = official_ycsb::key(id);
      const auto rows = co_await index.scan(mart::Key(key), r.scan_len);
      sampler.finish(sample);
      auto reserved_end=spec.records+spec.inserts;
      if (!spec.fixed_keys && !e.oracle.empty())
        reserved_end=spec.records+(co_await words.load(0));
      verify_scan(rows, r.scan_len, key, id, spec.records + acknowledged, reserved_end, spec.value_bytes, e.oracle,
                  [](const auto &kv) { return kv.key_slice().view(); },
                  [](const auto &kv) { return kv.value_slice().view(); }, value_view);
      ++stats.scan_ops;
      stats.scanned_records += rows.size();
      stats.short_scans += rows.size() < r.scan_len;
    }
    ++stats.total_ops;
  }
  require(stats.total_ops == h.local_op_count, "Official E source op count");
  co_return stats;
}

} // namespace dmindex::replay::official_e
