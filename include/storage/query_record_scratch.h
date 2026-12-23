#pragma once
#include "tree_group_wire.h"
#include <algorithm>
namespace index_bench::tree_extent {
struct QueryRecordSizeError : std::runtime_error {
  size_t offset, remaining;
  tree_group::RecordHeader header;
  bool short_header = false;
  QueryRecordSizeError(size_t p, size_t n, tree_group::RecordHeader h, bool short_h = false)
      : std::runtime_error(short_h ? "range payload header" : "range payload size"), offset(p),
        remaining(n), header(h), short_header(short_h) {}
};
struct QueryRecordView {
  std::string_view key, value;
};
struct QueryDeltaView {
  uint32_t offset;
  QueryRecordView record;
};
// Owned by one EntryClient / source coroutine. Only read_compact uses these
// views; an owning result is assembled before retry or the next Extent read.
struct QueryRecordScratch {
  tree_group::Bytes payload;
  std::vector<QueryRecordView> base, delta_rows;
  std::vector<QueryDeltaView> delta;
  size_t base_capacity = 0, delta_capacity = 0;
  bool busy = false;
  QueryRecordScratch(size_t b, size_t d) : base_capacity(b), delta_capacity(d) {
    tree_group::require(b <= SIZE_MAX - d, "scratch capacity overflow");
    payload.reserve(b + d);
    // Every valid wire record occupies at least 16 bytes, including alignment.
    base.reserve(b / 16);
    delta_rows.reserve(d / 16);
    delta.reserve(d / 16);
  }
  size_t reserved_bytes() const {
    return payload.capacity() + base.capacity() * sizeof(QueryRecordView) +
           delta_rows.capacity() * sizeof(QueryRecordView) +
           delta.capacity() * sizeof(QueryDeltaView);
  }
  struct Lease {
    QueryRecordScratch &s;
    explicit Lease(QueryRecordScratch &v) : s(v) {
      tree_group::require(!s.busy, "scratch reentrant source");
      s.busy = true;
      s.base.clear();
      s.delta_rows.clear();
      s.delta.clear();
    }
    ~Lease() {
      s.base.clear();
      s.delta_rows.clear();
      s.delta.clear();
      s.busy = false;
    }
    Lease(const Lease &) = delete;
  };
  void prepare(size_t b, size_t d) {
    tree_group::require(b <= base_capacity && d <= delta_capacity, "scratch payload capacity");
    payload.resize(b + d);
  }
  template <class CheckCRC, class Visitor>
  static void visit(std::span<const uint8_t> bytes, CheckCRC &&check, Visitor &&emit) {
    for (size_t pos = 0; pos < bytes.size();) {
      tree_group::RecordHeader h{};
      if (bytes.size() - pos < sizeof(h))
        throw QueryRecordSizeError(pos, bytes.size() - pos, h, true);
      std::memcpy(&h, bytes.data() + pos, sizeof(h));
      if (!tree_group::valid_record_size(h, bytes.size() - pos))
        throw QueryRecordSizeError(pos, bytes.size() - pos, h);
      const auto record = bytes.subspan(pos, h.total_bytes);
      if (!check(record, h.crc32c))
        throw std::runtime_error("query record CRC mismatch");
      for (size_t i = 12ULL + h.key_len + h.value_len; i < record.size(); ++i)
        if (record[i])
          throw std::runtime_error("query record padding mismatch");
      const char *p = reinterpret_cast<const char *>(record.data() + 12);
      emit(QueryRecordView{std::string_view(p, h.key_len),
                           std::string_view(p + h.key_len, h.value_len)},
           record, h);
      pos += h.total_bytes;
    }
  }
  template <class CheckCRC>
  static void parse(std::span<const uint8_t> bytes, std::vector<QueryRecordView> &out,
                    CheckCRC &&check, bool append = false) {
    if (!append)
      out.clear();
    for (size_t pos = 0; pos < bytes.size();) {
      tree_group::RecordHeader h{};
      if (bytes.size() - pos < sizeof(h))
        throw QueryRecordSizeError(pos, bytes.size() - pos, h, true);
      std::memcpy(&h, bytes.data() + pos, sizeof(h));
      if (!tree_group::valid_record_size(h, bytes.size() - pos))
        throw QueryRecordSizeError(pos, bytes.size() - pos, h);
      const auto record = bytes.subspan(pos, h.total_bytes);
      if (!check(record, h.crc32c))
        throw std::runtime_error("query record CRC mismatch");
      for (size_t i = 12ULL + h.key_len + h.value_len; i < record.size(); ++i)
        if (record[i])
          throw std::runtime_error("query record padding mismatch");
      tree_group::require(out.size() < out.capacity(), "scratch record capacity");
      const char *p = reinterpret_cast<const char *>(record.data() + 12);
      out.push_back({std::string_view(p, h.key_len), std::string_view(p + h.key_len, h.value_len)});
      pos += h.total_bytes;
    }
  }
};
inline void reduce_scan_delta_views(std::vector<QueryDeltaView> &d) {
  std::sort(d.begin(), d.end(), [](const auto &a, const auto &b) {
    return a.record.key != b.record.key ? a.record.key < b.record.key : a.offset < b.offset;
  });
  size_t write = 0;
  for (size_t i = 0; i < d.size();) {
    size_t end = i + 1;
    while (end < d.size() && d[end].record.key == d[i].record.key)
      ++end;
    d[write++] = d[end - 1];
    i = end;
  }
  d.resize(write);
}
inline std::vector<tree_group::Record> merge_scan_views(const std::vector<QueryRecordView> &b,
                                                        const std::vector<QueryDeltaView> &d,
                                                        std::string_view q, size_t limit,
                                                        bool exact) {
  auto bi =
      std::lower_bound(b.begin(), b.end(), q, [](const auto &r, auto key) { return r.key < key; });
  auto di = std::lower_bound(d.begin(), d.end(), q,
                             [](const auto &r, auto key) { return r.record.key < key; });
  std::vector<tree_group::Record> out;
  out.reserve(std::min(limit, b.size() + d.size()));
  while (out.size() < limit && (bi != b.end() || di != d.end())) {
    const QueryRecordView *r = nullptr;
    if (di == d.end() || (bi != b.end() && bi->key < di->record.key)) {
      r = &*bi;
      ++bi;
    } else {
      r = &di->record;
      if (bi != b.end() && bi->key == di->record.key)
        ++bi;
      ++di;
    }
    if (exact && r->key != q)
      break;
    out.push_back({std::string(r->key), std::string(r->value)});
  }
  return out;
}
} // namespace index_bench::tree_extent
