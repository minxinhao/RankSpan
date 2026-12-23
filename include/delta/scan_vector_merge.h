#pragma once
#include "extent/tree_extent_index.h"
#include <algorithm>
#include <iterator>
namespace index_bench::tree_extent {
struct ScanDeltaRecord {
  uint32_t offset;
  Record record;
};
inline void reduce_scan_delta(std::vector<ScanDeltaRecord> &d) {
  std::sort(d.begin(), d.end(), [](const auto &a, const auto &b) {
    return a.record.key != b.record.key ? a.record.key < b.record.key : a.offset < b.offset;
  });
  size_t write = 0;
  for (size_t i = 0; i < d.size();) {
    size_t end = i + 1;
    while (end < d.size() && d[end].record.key == d[i].record.key)
      ++end;
    if (write != end - 1)
      d[write] = std::move(d[end - 1]);
    ++write;
    i = end;
  }
  d.resize(write);
}
inline std::vector<Record> merge_scan_vectors(const std::vector<Record> &b,
                                              const std::vector<ScanDeltaRecord> &d,
                                              std::string_view q, size_t limit, bool exact) {
  auto bi =
      std::lower_bound(b.begin(), b.end(), q, [](const auto &r, auto q) { return r.key < q; });
  auto di = std::lower_bound(d.begin(), d.end(), q,
                             [](const auto &r, auto q) { return r.record.key < q; });
  std::vector<Record> out;
  out.reserve(std::min(limit, b.size() + d.size()));
  while (out.size() < limit && (bi != b.end() || di != d.end())) {
    const Record *r = nullptr;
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
    out.push_back(*r);
  }
  return out;
}
} // namespace index_bench::tree_extent
