#pragma once
// Test-private real-trace preparation and quiescent accounting. No index policy.
#include <charconv>
#include <cstdlib>
#include <numeric>
#include <string_view>
#include "storage/tree_group_wire.h"
#include "trace_adapter.h"
#include "source_partition.h"
#include <deque>
#include <filesystem>
#include <iostream>
#include <map>
#include <unordered_set>

namespace index_bench::tree_group::unified_trace_test {
inline uint32_t input_key_bytes = 27, input_value_bytes = 128;
inline std::unique_ptr<ycsb_trace::MappedKeyDictionary> input_dictionary;
inline std::filesystem::path input_dictionary_path;
inline bool input_independent_value_tail = false;
inline void configure_input(uint32_t kb, uint32_t vb, const std::filesystem::path &dict,
                            uint64_t n) {
  input_key_bytes = kb;
  input_value_bytes = vb;
  input_dictionary_path = dict;
  input_dictionary.reset();
  if (!dict.empty()) {
    input_dictionary = std::make_unique<ycsb_trace::MappedKeyDictionary>();
    std::string e;
    require(input_dictionary->open(dict, &e), e.c_str());
    require(input_dictionary->size() >= n, "dictionary domain");
    for (uint64_t i = 0; i < n; ++i) {
      auto k = input_dictionary->key(i);
      require(!k.empty() && k.size() <= 400, "dictionary key bound");
      if (i)
        require(input_dictionary->key(i - 1) < k, "dictionary sorted unique");
    }
  }
}

inline bool input_official_e = false;
inline bool input_e_fixed_keys = false;
inline bool input_point_replay = false;
enum class TraceKind { Load, Get, Scan, A, E };
inline const char *kind_name(TraceKind k) {
  return k == TraceKind::Load  ? "load"
         : k == TraceKind::Get ? "get"
         : k == TraceKind::A   ? "a"
         : k == TraceKind::E   ? "e"
                               : "scan";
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
  // Set only for an audited, prebound, read-only E projection.
  uint64_t projected_operations = 0;
  std::vector<uint64_t> projected_source_counts;
};

inline std::vector<uint64_t> audited_scan_counts(std::string_view text, uint32_t sources,
                                                 uint64_t operations) {
  std::vector<uint64_t> counts;
  uint64_t sum = 0;
  while (true) {
    const auto comma = text.find(',');
    const auto field = text.substr(0, comma);
    uint64_t count = 0;
    const auto parsed = std::from_chars(field.data(), field.data() + field.size(), count);
    require(!field.empty() && parsed.ec == std::errc{} &&
                parsed.ptr == field.data() + field.size() && counts.size() < sources &&
                count <= operations - sum,
            "invalid audited Scan source count");
    counts.push_back(count);
    sum += count;
    if (comma == std::string_view::npos)
      break;
    text.remove_prefix(comma + 1);
  }
  require(counts.size() == sources && sum == operations, "audited Scan source totals differ");
  return counts;
}

// A full read-only run may have unequal lane lengths when Inserts are removed in place.
// Other phases retain the original balanced partition, including LOAD and final verification.
class PhasePartition : public dmindex::replay::compact::SourcePartition {
public:
  using Uniform = dmindex::replay::compact::SourcePartition;
  PhasePartition(const Uniform &uniform, const TracePhase *input)
      : Uniform(uniform),
        input_(input && !input->projected_source_counts.empty() ? input : nullptr) {}
  uint64_t source_prefix(uint64_t endpoint, uint32_t lane) const {
    if (!input_)
      return Uniform::source_prefix(endpoint, lane);
    require(endpoint == 0 || endpoint == input_->projected_operations,
            "audited Scan projection requires a complete window");
    return endpoint ? input_->projected_source_counts.at(lane) : 0;
  }
  uint64_t cn_prefix(uint64_t endpoint) const {
    if (!input_)
      return Uniform::cn_prefix(endpoint);
    require(endpoint == 0 || endpoint == input_->projected_operations,
            "audited Scan projection requires a complete CN window");
    return endpoint ? std::accumulate(input_->projected_source_counts.begin(),
                                      input_->projected_source_counts.end(), uint64_t{0})
                    : 0;
  }

private:
  const TracePhase *input_;
};
inline TracePhase prepare_trace(const std::filesystem::path &root, TraceKind kind, uint64_t records,
                                uint64_t operations, uint32_t threads, uint32_t coros,
                                uint64_t seed, uint32_t cn_count = 1, uint32_t cn_id = 0) {
  const auto operation_limit = kind == TraceKind::E && input_e_fixed_keys
                                   ? dmindex::replay::official_ycsb::max_prebound_e_operations
                                   : 100000000;
  require(records && records <= 100000000 && operations && operations <= operation_limit &&
              threads && coros,
          "real trace size/shape bounds");
  TracePhase result{kind, 0, {}};
  const dmindex::replay::compact::SourcePartition uniform(cn_count, cn_id, threads, coros);
  if (kind == TraceKind::E) {
    if (const char *raw = std::getenv("DMINDEX_ART_RA_PREBOUND_E_SOURCE_COUNTS")) {
      require(input_e_fixed_keys, "audited Scan counts require prebound keys");
      const auto all = audited_scan_counts(raw, uniform.global_sources(), operations);
      const auto first = all.begin() + uniform.global_id(0);
      result.projected_source_counts.assign(first, first + uniform.local_sources());
      result.projected_operations = operations;
    }
  }
  const PhasePartition partition(uniform, &result);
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
    cfg.key_mode =
        input_dictionary ? ycsb_trace::KeyMode::KeyDictionary : ycsb_trace::KeyMode::LogicalU64BE;
    cfg.key_dictionary_path = input_dictionary_path;
    if (input_official_e) {
      cfg.key_mode = ycsb_trace::KeyMode::OfficialYcsbString;
      cfg.zeropadding = 1;
    }
    cfg.fixed_key_size = input_dictionary ? 0 : input_key_bytes;
    std::string error;
    if (!stream->generator.open(cfg, &error))
      throw std::runtime_error(error);
    const auto &g = stream->generator;
    const auto &h = g.header();
    const uint64_t expected = partition.source_prefix(operations, source);
    if (!result.projected_source_counts.empty())
      require(h.operation_count == operations && h.insert_count == 0,
              "audited Scan counts require the declared read-only operation total");
    require(h.num_cn == cn_count && h.cn_id == cn_id && h.threads_per_cn == threads &&
                h.coro_per_thread == coros && h.total_streams == partition.global_sources() &&
                h.local_stream_id == source && h.global_stream_id == partition.global_id(source) &&
                h.record_count == records && h.local_op_count == expected && h.seed == seed &&
                h.keyspace_policy == uint32_t(ycsb_trace::KeyspacePolicy::Global) &&
                h.default_value_len == input_value_bytes,
            "real trace header/source/domain mismatch");
    require(std::filesystem::file_size(g.path()) ==
                sizeof(ycsb_trace::TraceFileHeader) + expected * sizeof(ycsb_trace::TraceRecord),
            "real trace file framing mismatch");
    if (kind == TraceKind::Load)
      require(h.phase == uint32_t(ycsb_trace::Phase::Load) &&
                  h.load_pattern == uint32_t(input_official_e
                                                 ? ycsb_trace::LoadPattern::Sequential
                                                 : ycsb_trace::LoadPattern::Permuted) &&
                  h.insert_start == 0 && h.insert_count == records &&
                  (h.operation_count == 0 || h.operation_count == records),
              "Load pattern and full domain mismatch");
    else
      require(h.phase == uint32_t(ycsb_trace::Phase::Run) && h.operation_count == operations,
              "run trace operation count/phase mismatch");
    if (kind == TraceKind::E) {
      const bool fixed_keys = h.flags & ycsb_trace::kTraceFlagOfficialEFixedKeys;
      require(fixed_keys == input_e_fixed_keys, "official E trace key mode mismatch");
      if (fixed_keys)
        require(h.insert_start == records && h.insert_count <= operations,
                "official E trace insert domain");
    }
    const auto wanted = kind == TraceKind::Load  ? ycsb_trace::OpType::Insert
                        : kind == TraceKind::Get ? ycsb_trace::OpType::Read
                                                 : ycsb_trace::OpType::Scan;
    for (const auto &record : g.records()) {
      if (kind == TraceKind::E && input_point_replay) {
        using Op = ycsb_trace::OpType;
        const auto operation = static_cast<Op>(record.op_type);
        const uint64_t end = records + h.insert_count;
        require(input_official_e && input_e_fixed_keys && record.value_len == 8 &&
                    record.scan_len == 0 &&
                    ((operation == Op::Read && record.keynum < end) ||
                     (operation == Op::Update && record.keynum < records) ||
                     (operation == Op::Insert && record.keynum >= records && record.keynum < end)),
                "Point replay trace token format");
      } else if (kind == TraceKind::E) {
        const bool scan_key = !input_e_fixed_keys || record.keynum < records;
        const bool insert_key = input_e_fixed_keys ? record.keynum >= records &&
                                                         record.keynum - records < h.insert_count
                                                   : record.keynum == 0;
        require(input_official_e && record.value_len == 8 &&
                    ((record.op_type == uint8_t(ycsb_trace::OpType::Scan) && record.scan_len > 0 &&
                      record.scan_len <= 100 && scan_key) ||
                     (record.op_type == uint8_t(ycsb_trace::OpType::Insert) &&
                      record.scan_len == 0 && insert_key)),
                "official E token format");
      } else
        require((kind == TraceKind::A ? (record.op_type == uint8_t(ycsb_trace::OpType::Read) ||
                                         record.op_type == uint8_t(ycsb_trace::OpType::Update))
                                      : record.op_type == uint8_t(wanted)) &&
                    record.keynum < records && record.value_len == input_value_bytes &&
                    (kind == TraceKind::Scan ? (record.scan_len > 0 && record.scan_len <= 50)
                                             : record.scan_len == 0),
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
inline index_bench::Slice trace_key(index_test::TraceScratch &scratch, const TraceStream &stream,
                                    const ycsb_trace::TraceRecord &record) {
  ycsb_trace::YCSBOp op;
  index_test::populate_trace_op_from_record(op, record, input_value_bytes);
  if (input_official_e) {
    if (input_dictionary) {
      const auto key = input_dictionary->key(record.keynum);
      return index_bench::Slice(key.data(), key.size());
    }
    const auto size =
        stream.generator.make_key_string(op, scratch.key_stack.data(), scratch.key_stack.size());
    return index_bench::Slice(scratch.key_stack.data(), size);
  }
  return index_test::make_trace_key_slice(scratch, stream.generator, op);
}
inline index_bench::Slice trace_value(index_test::TraceScratch &scratch, uint64_t logical) {
  ycsb_trace::YCSBOp op;
  op.keynum = logical;
  op.value_len = input_value_bytes;
  if (!input_independent_value_tail)
    return index_test::make_trace_value_slice(scratch, op, input_value_bytes);
  auto &bytes = scratch.value_stack;
  index_test::stamp_trace_value(op, bytes.data(), input_value_bytes);
  const auto seed = ycsb_trace::splitmix64(logical ^ UINT64_C(0x9c81745527a71d89));
  for (unsigned offset = 16; offset < input_value_bytes; offset += sizeof(uint64_t)) {
    const auto word = ycsb_trace::splitmix64(seed + offset);
    std::memcpy(bytes.data() + offset, &word, sizeof(word));
  }
  return {bytes.data(), input_value_bytes};
}
inline std::string owned(index_bench::Slice slice) {
  return std::string(slice.data, size_t(slice.len));
}
inline std::string key27(uint64_t logical) {
  if (input_dictionary)
    return std::string(input_dictionary->key(logical));
  if (input_official_e)
    return dmindex::replay::official_ycsb::key(logical);
  std::string key(input_key_bytes, '\0');
  ycsb_trace::make_u64_be_key(logical, key.data(), key.size(), key.size());
  return key;
}
inline void verify_get(const std::optional<std::string> &result, uint64_t keynum,
                       index_test::TraceScratch &scratch) {
  require(bool(result), "trace Get missing");
  const auto expected = trace_value(scratch, keynum);
  require(result->size() == expected.len &&
              std::memcmp(result->data(), expected.data, size_t(expected.len)) == 0,
          "trace Get full-value mismatch");
}
inline void verify_scan(const std::vector<Record> &result, uint64_t first, uint64_t records,
                        size_t limit, index_test::TraceScratch &scratch,
                        bool dataintegrity = false) {
  const uint64_t available = first < records ? records - first : 0;
  require(result.size() == std::min<uint64_t>(limit, available), "trace Scan exact count mismatch");
  for (size_t i = 0; i < result.size(); ++i) {
    require(result[i].key == key27(first + i), "trace Scan exact key/order/lower-bound mismatch");
    if (dataintegrity) {
      std::string expected(input_value_bytes, '\0');
      dmindex::replay::official_ycsb::fill_dataintegrity_value(expected.data(), expected.size(),
                                                               result[i].key);
      require(result[i].value == expected, "trace Scan full-value mismatch");
    } else {
      const auto expected = trace_value(scratch, first + i);
      require(result[i].value.size() == expected.len &&
                  std::memcmp(result[i].value.data(), expected.data, size_t(expected.len)) == 0,
              "trace Scan full-value mismatch");
    }
  }
}

} // namespace index_bench::tree_group::unified_trace_test
