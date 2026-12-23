#pragma once
#include "extent/tree_extent_wire.h"
#include "li_reference_native.h"
#include <bit>
#include <atomic>
#include <chrono>
namespace index_bench::tree_extent::li_native {
inline constexpr uint16_t Flag = 2;
inline bool enabled() {
  static bool v = [] {
    auto *p = std::getenv("DMINDEX_LI_NATIVE");
    return p && std::string_view(p) == "1";
  }();
  return v;
}
inline unsigned epsilon() {
  static const unsigned value = [] {
    const char *p = std::getenv("DMINDEX_LI_EPSILON");
    if (!p)
      return 2u;
    std::string_view v(p);
    require(v == "1" || v == "2" || v == "5", "LI epsilon must be 1,2,5");
    return unsigned(v[0] - '0');
  }();
  return value;
}
inline uint64_t calibration_g5_charge = 0;
// Exact counterfactual Raw/G5 meta size from unchanged Base record headers.
// Used only in the untimed live-object cache audit; never in queries.
inline size_t raw_g5_index_bytes(const ExtentHeader &h, std::span<const uint8_t> base) {
  size_t pos = 0, count = 0, key_bytes = 0;
  while (pos < base.size()) {
    require(base.size() - pos >= sizeof(RecordHeader), "G5 audit record header");
    RecordHeader rh{};
    std::memcpy(&rh, base.data() + pos, sizeof(rh));
    require(valid_record_size(rh, base.size() - pos), "G5 audit record size");
    if (count && count % 5 == 0)
      key_bytes += rh.key_len;
    ++count;
    pos += rh.total_bytes;
  }
  require(pos == base.size(), "G5 audit Base boundary");
  return align_up(64 + std::max<size_t>(1, (count + 4) / 5) * sizeof(GroupDirEntry) +
                      h.low_fence.bytes + h.high_fence.bytes + key_bytes,
                  8);
}
inline uint64_t calibration_raw = 0, calibration_wire = 0, calibration_count = 0,
                calibration_li = 0, calibration_raw_charge = 0, calibration_wire_charge = 0;
inline std::atomic<uint64_t> builds{0}, build_ns{0}, converted{0}, fallbacks{0};
inline uint64_t get(std::span<const uint8_t> b, size_t p, unsigned n) {
  require(p + n <= b.size(), "LI get bounds");
  uint64_t v = 0;
  for (unsigned j = 0; j < n; ++j)
    v |= uint64_t(b[p + j]) << (8 * j);
  return v;
}
inline void set(Bytes &b, size_t p, uint64_t v, unsigned n) {
  require(p + n <= b.size(), "LI set bounds");
  for (unsigned j = 0; j < n; ++j)
    b[p + j] = uint8_t(v >> (8 * j));
}
inline void append(Bytes &b, uint64_t v, unsigned n) {
  auto p = b.size();
  b.resize(p + n);
  set(b, p, v, n);
}
struct View {
  const ExtentHeader &h;
  std::span<const uint8_t> w;
  size_t start, locbytes, cbytes, ep, bitmap, anchors;
  unsigned n, k, over, under, eps;
  uint16_t raw_bytes;
  View(const ExtentHeader &hh, std::span<const uint8_t> ww) : h(hh), w(ww) {
    require(h.reserved == Flag && w.size() >= h.index_bytes, "LI view format");
    auto frame = h.group_dir_offset;
    locbytes = get(w, frame, 4);
    start = frame + 4;
    n = get(w, start, 2);
    k = get(w, start + 2, 2);
    over = get(w, start + 4, 2);
    under = get(w, start + 6, 2);
    cbytes = get(w, start + 8, 2);
    eps = get(w, start + 10, 2);
    raw_bytes = get(w, start + 14, 2);
    require(n && n <= 2048 && k && k <= 2 * n && over <= eps && under <= eps &&
                get(w, start + 12, 1) == 0 && get(w, start + 13, 1) == 1,
            "LI model header");
    require(locbytes == 16 + cbytes + 10 * k && raw_bytes >= h.index_bytes,
            "LI locator length/counterfactual raw");
    ep = start + 16 + cbytes;
    bitmap = start + locbytes;
    anchors = bitmap + (h.base_bytes / 8 + 7) / 8;
    require(anchors + 2 * ((n - 1) / 32) <= h.index_bytes && h.base_bytes % 8 == 0,
            "LI positions bounds");
  }
  uint64_t x(unsigned j) const {
    require(j < k, "LI endpoint");
    return get(w, ep + 10 * j, 8);
  }
  unsigned f(unsigned j) const { return get(w, ep + 10 * j + 8, 2); }
  unsigned predict(uint64_t t) const {
    if (t < x(0))
      return 0;
    if (t > x(k - 1))
      return n;
    unsigned a = 0, b = k;
    while (a < b) {
      auto m = (a + b) / 2;
      if (x(m) <= t)
        a = m + 1;
      else
        b = m;
    }
    auto j = a - 1;
    auto l = x(j);
    auto y = f(j);
    if (j + 1 == k)
      return y;
    auto r = x(j + 1);
    auto yy = f(j + 1);
    require(l < r && y <= yy && yy <= n, "LI endpoint order");
    return y + unsigned(__uint128_t(t - l) * (yy - y) / (r - l));
  }
  std::pair<unsigned, unsigned> query(std::string_view q, std::string_view owner_prefix) const {
    std::string C(owner_prefix);
    C.append(reinterpret_cast<const char *>(w.data() + start + 16), cbytes);
    if (q.size() < C.size() || q.substr(0, C.size()) != C || q == C) {
      unsigned r = q <= C ? 0 : n;
      return {r, r};
    }
    auto t = reference::project(q.substr(C.size()), 0);
    if (t < x(0))
      return {0, 0};
    if (t > x(k - 1))
      return {n, n};
    return {unsigned(std::max<int>(0, int(t ? predict(t - 1) : 0) - int(over))),
            std::min(n, predict(t) + under)};
  }
  unsigned pos(unsigned rank) const {
    require(rank <= n, "LI select rank");
    if (rank == n)
      return h.base_bytes;
    if (!rank)
      return 0;
    unsigned ar = rank / 32 * 32;
    unsigned q = ar ? get(w, anchors + 2 * (ar / 32 - 1), 2) : 0;
    unsigned need = rank - ar;
    for (; q < h.base_bytes / 8; ++q) {
      if ((w[bitmap + q / 8] >> (q % 8)) & 1) {
        if (!need)
          return q * 8;
        --need;
      }
    }
    throw std::runtime_error("LI select exhausted");
  }
  void validate() const {
    require(pos(0) == 0 && pos(n) == h.base_bytes, "LI endpoints");
    for (unsigned j = 0; j < k; ++j)
      require(f(j) <= n && (!j || x(j - 1) < x(j)), "LI knots ordered");
    unsigned seen = 0;
    for (unsigned q = 0; q < h.base_bytes / 8; ++q)
      seen += (w[bitmap + q / 8] >> (q % 8)) & 1;
    require(seen == n, "LI bitmap cardinality");
    for (unsigned r = 0; r < n; ++r)
      require(pos(r) < pos(r + 1), "LI monotone POS");
  }
};
// Preserve the Raw/G5 Base partition policy, change only serialized metadata and allocation offsets.
inline bool compact(ExtentImage &out, std::span<const Record> rows, std::string_view owner_prefix) {
  if (rows.empty() || !out.header.allocation_bytes)
    return false;
  auto begin = std::chrono::steady_clock::now();
  std::vector<std::string> keys;
  keys.reserve(rows.size());
  for (auto &r : rows)
    keys.push_back(r.key);
  auto eps = epsilon();
  reference::Model model(keys, 0, eps);
  auto C = reference::lcp0(keys);
  require(C.starts_with(owner_prefix) && rows.size() <= 2048, "LI prefix/N");
  auto old = out.header;
  require(old.reserved == 0 && old.index_bytes <= 65535, "LI source format");
  auto cref = C.substr(owner_prefix.size());
  Bytes w(64);
  std::memcpy(w.data(), out.bytes.data(), 64);
  auto bound = [&](const Bound &b) {
    KeyRef ref{};
    if (b) {
      require(w.size() + b->size() <= 65535, "LI fence");
      ref = {uint16_t(w.size()), uint16_t(b->size())};
      w.insert(w.end(), b->begin(), b->end());
    }
    return ref;
  };
  auto low = bound(out.index.low), high = bound(out.index.high);
  auto frame = w.size();
  append(w, 0, 4);
  auto start = w.size();
  for (uint64_t v : {uint64_t(rows.size()), uint64_t(model.knots), uint64_t(model.over),
                     uint64_t(model.under), uint64_t(cref.size()), uint64_t(eps)})
    append(w, v, 2);
  append(w, 0, 1);
  append(w, 1, 1);
  append(w, old.index_bytes, 2);
  w.insert(w.end(), cref.begin(), cref.end());
  auto src = model.b.data() + 32 + C.size();
  for (int j = 0; j < model.knots; ++j) {
    append(w, reference::u64(src + 12 * j), 8);
    append(w, reference::u32(src + 12 * j + 8), 2);
  }
  set(w, frame, w.size() - start, 4);
  auto bitmap = w.size();
  w.resize(w.size() + (old.base_bytes / 8 + 7) / 8, 0);
  Bytes anchors;
  uint64_t position = 0;
  for (size_t r = 0; r < rows.size(); ++r) {
    auto q = position / 8;
    require(position % 8 == 0 && q < old.base_bytes / 8, "LI record POS");
    w[bitmap + q / 8] |= uint8_t(1U << (q % 8));
    if (r && r % 32 == 0)
      append(anchors, q, 2);
    position += align_up(sizeof(RecordHeader) + rows[r].key.size() + rows[r].value.size(), 8);
  }
  require(position == old.base_bytes, "LI true record length sum");
  w.insert(w.end(), anchors.begin(), anchors.end());
  w.resize(align_up(w.size(), 8), 0);
  builds.fetch_add(1, std::memory_order_relaxed);
  build_ns.fetch_add(
      std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - begin)
          .count(),
      std::memory_order_relaxed);
  if (w.size() >= old.index_bytes) {
    fallbacks.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  auto h = old;
  h.base_offset = h.index_bytes = w.size();
  h.reserved = Flag;
  h.group_dir_offset = frame;
  h.low_fence = low;
  h.high_fence = high;
  auto allocation =
      h.base_offset + h.base_bytes + (out.bytes.size() - old.base_offset - old.base_bytes);
  h.allocation_bytes = old.allocation_bytes ? allocation : 0;
  w.resize(allocation, 0);
  std::memcpy(w.data() + h.base_offset, out.bytes.data() + old.base_offset, old.base_bytes);
  set(w, 16, h.base_offset, 4);
  set(w, 24, h.allocation_bytes, 4);
  set(w, 40, low.offset, 2);
  set(w, 42, low.bytes, 2);
  set(w, 44, high.offset, 2);
  set(w, 46, high.bytes, 2);
  set(w, 52, h.index_bytes, 4);
  set(w, 58, h.reserved, 2);
  set(w, 60, h.group_dir_offset, 4);
  for (auto &g : out.index.groups)
    g.payload_offset = g.payload_offset - old.base_offset + h.base_offset;
  out.header = h;
  out.bytes = std::move(w);
  out.index.ref = ExtentRef::compact(out.index.ref.extent_addr, out.index.ref.generation,
                                     h.index_bytes, allocation);
  View(h, out.bytes).validate();
  converted.fetch_add(1, std::memory_order_relaxed);
  return true;
}
} // namespace index_bench::tree_extent::li_native
