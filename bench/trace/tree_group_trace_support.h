#pragma once
// Test-private real-trace preparation and quiescent accounting. No index policy.
#include "storage/tree_group_wire.h"
#include "trace_adapter.h"
#include "source_partition.h"
#include <deque>
#include <filesystem>
#include <iostream>
#include <map>
#include <unordered_set>

namespace index_bench::tree_group::trace_test {
enum class TraceKind { Load, Get, Scan };
inline const char *kind_name(TraceKind k) {
  return k == TraceKind::Load ? "load" : k == TraceKind::Get ? "get" : "scan";
}
inline uint64_t digest_u64(uint64_t digest, uint64_t value) {
  for (unsigned i = 0; i < 8; ++i)
    digest = (digest ^ uint8_t(value >> (8 * i))) * 1099511628211ULL;
  return digest;
}
struct TraceStream {
  ycsb_trace::TraceGenerator generator;
  uint64_t key_digest = 14695981039346656037ULL;
  uint64_t record_digest = 14695981039346656037ULL;
};
struct TracePhase {
  TraceKind kind;
  uint64_t operations = 0;
  std::vector<std::unique_ptr<TraceStream>> streams;
};
inline TracePhase prepare_trace(const std::filesystem::path &root, TraceKind kind,
                                uint64_t records, uint64_t operations,
                                uint32_t threads, uint32_t coros,
                                uint64_t seed, uint32_t cn_count = 1,
                                uint32_t cn_id = 0) {
  require(records && records <= 100000000 && operations &&
              operations <= 100000000 && threads && coros,
          "real trace size/shape bounds");
  TracePhase result{kind, 0, {}};
  const dmindex::replay::compact::SourcePartition partition(cn_count,cn_id,threads,coros);
  const uint64_t sources = partition.local_sources();
  std::vector<uint64_t> unique;
  if (kind == TraceKind::Load) {
    require(operations == records, "unique Load requires N operations");
    unique.resize((records + 63) / 64);
  }
  for (uint32_t source = 0; source < sources; ++source) {
    auto stream = std::make_unique<TraceStream>();
    ycsb_trace::GeneratorConfig cfg;
    cfg.trace_root = root;
    cfg.cn_id = cn_id;
    cfg.thread_id = source / coros;
    cfg.coro_id = source % coros;
    cfg.coro_per_thread = coros;
    cfg.key_mode = ycsb_trace::KeyMode::LogicalU64BE;
    cfg.fixed_key_size = 27;
    std::string error;
    if (!stream->generator.open(cfg, &error))
      throw std::runtime_error(error);
    const auto &g = stream->generator;
    const auto &h = g.header();
    const uint64_t expected = partition.source_prefix(operations,source);
    require(h.num_cn == cn_count && h.cn_id == cn_id && h.threads_per_cn == threads &&
                h.coro_per_thread == coros && h.total_streams == partition.global_sources() &&
                h.local_stream_id == source && h.global_stream_id == partition.global_id(source) &&
                h.record_count == records && h.local_op_count == expected &&
                h.seed == seed && h.keyspace_policy ==
                    uint32_t(ycsb_trace::KeyspacePolicy::Global) &&
                h.default_value_len == 128,
            "real trace header/source/domain mismatch");
    require(std::filesystem::file_size(g.path()) ==
                sizeof(ycsb_trace::TraceFileHeader) + expected * sizeof(ycsb_trace::TraceRecord),
            "real trace file framing mismatch");
    if (kind == TraceKind::Load)
      require(h.phase == uint32_t(ycsb_trace::Phase::Load) &&
                  h.load_pattern == uint32_t(ycsb_trace::LoadPattern::Permuted) &&
                  h.insert_start == 0 && h.insert_count == records &&
                  (h.operation_count == 0 || h.operation_count == records),
              "Load must be unique permuted full domain");
    else
      require(h.phase == uint32_t(ycsb_trace::Phase::Run) &&
                  h.operation_count == operations,
              "run trace operation count/phase mismatch");
    const auto wanted = kind == TraceKind::Load ? ycsb_trace::OpType::Insert :
                        kind == TraceKind::Get ? ycsb_trace::OpType::Read :
                                                ycsb_trace::OpType::Scan;
    for (const auto &record : g.records()) {
      require(record.op_type == uint8_t(wanted) && record.keynum < records &&
                  record.value_len == 128 &&
                  (kind == TraceKind::Scan ? record.scan_len == 50 : record.scan_len == 0),
              "real trace operation/encoding/domain mismatch");
      if (kind == TraceKind::Load) {
        const uint64_t mask = 1ULL << (record.keynum % 64);
        auto &word = unique[record.keynum / 64];
        require(!(word & mask), "duplicate key in unique Load");
        word |= mask;
      }
      stream->key_digest = digest_u64(stream->key_digest, record.keynum);
      stream->record_digest = digest_u64(stream->record_digest, record.keynum);
      stream->record_digest = digest_u64(stream->record_digest, record.op_type);
      stream->record_digest = digest_u64(stream->record_digest, record.scan_len);
      stream->record_digest = digest_u64(stream->record_digest, record.value_len);
    }
    result.operations += g.size();
    result.streams.push_back(std::move(stream));
  }
  require(result.operations == partition.cn_prefix(operations), "trace CN count mismatch");
  // A single CN's N distinct in-domain keys prove exact full domain coverage.
  // Multi-CN callers must separately combine shards to prove global uniqueness;
  // this local checker only proves local framing/count/uniqueness/domain.
  return result;
}
inline index_bench::Slice trace_key(index_test::TraceScratch &scratch,
                                   const TraceStream &stream,
                                   const ycsb_trace::TraceRecord &record) {
  ycsb_trace::YCSBOp op;
  index_test::populate_trace_op_from_record(op, record, 128);
  return index_test::make_trace_key_slice(scratch, stream.generator, op);
}
inline index_bench::Slice trace_value(index_test::TraceScratch &scratch,
                                     uint64_t logical) {
  ycsb_trace::YCSBOp op;
  op.keynum = logical;
  op.value_len = 128;
  return index_test::make_trace_value_slice(scratch, op, 128);
}
inline std::string owned(index_bench::Slice slice) {
  return std::string(slice.data, size_t(slice.len));
}
inline std::string key27(uint64_t logical) {
  std::string key(27, '\0');
  ycsb_trace::make_u64_be_key(logical, key.data(), key.size(), key.size());
  return key;
}
inline void verify_get(const std::optional<std::string> &result,
                        uint64_t keynum, index_test::TraceScratch &scratch) {
  require(bool(result), "trace Get missing");
  const auto expected = trace_value(scratch, keynum);
  require(result->size() == expected.len &&
              std::memcmp(result->data(), expected.data, size_t(expected.len)) == 0,
          "trace Get full-value mismatch");
}
inline void verify_scan(const std::vector<Record> &result, uint64_t first,
                         uint64_t records, size_t limit,
                         index_test::TraceScratch &scratch) {
  const uint64_t available = first < records ? records - first : 0;
  require(result.size() == std::min<uint64_t>(limit, available),
          "trace Scan exact count mismatch");
  for (size_t i = 0; i < result.size(); ++i) {
    require(result[i].key == key27(first + i),
            "trace Scan exact key/order/lower-bound mismatch");
    const auto expected = trace_value(scratch, first + i);
    require(result[i].value.size() == expected.len &&
                std::memcmp(result[i].value.data(), expected.data, size_t(expected.len)) == 0,
            "trace Scan full-value mismatch");
  }
}

struct StructureStats {
  uint64_t upper_pages = 0, upper_internal = 0, upper_terminal = 0,
           upper_empty_terminal = 0, upper_bytes = 0, terminal_descs = 0;
  uint64_t extents = 0, extent_bytes = 0, redirected_references = 0,
           groups = 0, empty_groups = 0, partial_groups = 0,
           directory_bytes = 0, header_bytes = 0, fence_bytes = 0,
           metadata_padding_bytes = 0, base_bytes = 0, base_capacity = 0,
           base_records = 0, delta_bytes = 0, delta_capacity = 0,
           delta_records_derived = 0;
  std::map<uint32_t, uint64_t> upper_by_level, group_records_histogram,
      delta_used_histogram;
};
} // namespace index_bench::tree_group::trace_test
