#pragma once
#include "extent/tree_extent_wire.h"
#include "locator/compact_codec_api.h"
#include <algorithm>
#include <string_view>
#include <chrono>
#include <array>
namespace index_bench::tree_extent::ds12 {
inline constexpr uint32_t Magic = 0x32315344, Magic16 = 0x36315344, Published = 1U << 30;
inline constexpr uint16_t BoundStep = 5;
inline uint32_t slots(uint32_t cap) {
  Control::validate_capacity(cap);
  return cap / Control::kMinRecordBytes;
}
inline uint32_t reserved_bytes(uint32_t cap) { return align_up(uint64_t(slots(cap)) * 4, 64); }
template <class T> inline T get(std::span<const uint8_t> w, size_t at) {
  require(at <= w.size() && sizeof(T) <= w.size() - at, "DS metadata bounds");
  T v;
  std::memcpy(&v, w.data() + at, sizeof(v));
  return v;
}
template <class T> inline void put(std::span<uint8_t> w, size_t at, T v) {
  require(at <= w.size() && sizeof(T) <= w.size() - at, "DS store bounds");
  std::memcpy(w.data() + at, &v, sizeof(v));
}
inline uint64_t coordinate(std::string_view k) {
  uint64_t v = 0;
  for (unsigned i = 0; i < 7; ++i)
    v = (v << 9) | (i < k.size() ? uint16_t(uint8_t(k[i])) + 1 : 0);
  return v;
}
struct Projection {
  std::string prefix;
  uint64_t low = 0, high = (1ULL << 63) - 1;
  unsigned bits = 12;
  unsigned scale() const { return 1U << bits; }
  int code(std::string_view key) const {
    if (!key.starts_with(prefix))
      return key < prefix ? -1 : int(scale());
    auto v = coordinate(key.substr(prefix.size()));
    if (v < low)
      return -1;
    if (v > high)
      return int(scale());
    return int((__uint128_t(v - low) * scale()) / (high - low + 1));
  }
};
inline Projection projection(const Bound &lo, const Bound &hi, unsigned bits = 12) {
  require(bits == 12 || bits == 16, "DS projection code width");
  Projection p;
  p.bits = bits;
  if (lo && hi) {
    size_t n = 0;
    while (n < lo->size() && n < hi->size() && (*lo)[n] == (*hi)[n])
      ++n;
    p.prefix = lo->substr(0, n);
  }
  p.low = lo ? coordinate(std::string_view(*lo).substr(p.prefix.size())) : 0;
  p.high = hi ? coordinate(std::string_view(*hi).substr(p.prefix.size())) : (1ULL << 63) - 1;
  require(p.low <= p.high, "DS Owner projection order");
  return p;
}
inline unsigned packed(std::span<const uint8_t> b, unsigned i, unsigned bits = 12) {
  if (bits == 16)
    return get<uint16_t>(b, 2 * i);
  require(bits == 12, "DS bound width");
  unsigned bit = i * 12, a = bit / 8, s = bit % 8;
  require(a + 2 <= b.size(), "DS bound code");
  return (unsigned(b[a]) | (unsigned(b[a + 1]) << 8)) >> s & 4095;
}
inline void pack(std::span<uint8_t> b, unsigned i, unsigned value, unsigned bits = 12) {
  if (bits == 16) {
    require(value < 65536, "DS16 bound pack");
    put<uint16_t>(b, 2 * i, uint16_t(value));
    return;
  }
  require(bits == 12, "DS bound width");
  unsigned bit = i * 12, a = bit / 8, s = bit % 8;
  require(value < 4096 && a + 2 <= b.size(), "DS bound pack");
  unsigned v = b[a] | unsigned(b[a + 1]) << 8;
  v = (v & ~(4095U << s)) | (value << s);
  b[a] = uint8_t(v);
  b[a + 1] = uint8_t(v >> 8);
}
inline uint32_t bound_bytes(unsigned n, unsigned bits = 12) {
  require(bits == 12 || bits == 16, "DS bound width");
  return (bits * ((n + BoundStep - 1) / BoundStep) + 7) / 8 + 1;
}
inline uint32_t context_bytes(unsigned n, size_t prefix, unsigned bits = 12) {
  return align_up(32 + prefix + bound_bytes(n, bits), 8);
}
inline uint32_t context_offset(const ExtentHeader &h, const IndexLayoutConfig &cfg) {
  if (extent_hot_layout(cfg))
    return std::max<uint32_t>(extent_header_bytes(cfg),
                              std::max<uint32_t>(h.low_fence.offset + h.low_fence.bytes,
                                                 h.high_fence.offset + h.high_fence.bytes));
  auto at = 64 + reserved_bytes(cfg.delta_capacity);
  at = std::max<uint32_t>(at, std::max<uint32_t>(h.low_fence.offset + h.low_fence.bytes,
                                                 h.high_fence.offset + h.high_fence.bytes));
  if (!h.reserved)
    at = std::max<uint32_t>(at, h.group_dir_offset + sizeof(GroupDirEntry) * h.group_count);
  return at;
}
struct Context {
  Projection project;
  uint32_t generation = 0, n = 0;
  std::span<const uint8_t> bounds;
  int upper(unsigned rank_hi, size_t L) const {
    if (!L || rank_hi >= n || L > n - rank_hi)
      return int(project.scale() - 1);
    return packed(bounds, unsigned((rank_hi + L - 1) / BoundStep), project.bits);
  }
};
inline Context context(const ExtentHeader &h, std::span<const uint8_t> w,
                       const IndexLayoutConfig &cfg) {
  require(extent_has_ds12(h), "DS Extent format required");
  auto p = context_offset(h, cfg);
  auto bits = extent_ds_code_bits(h);
  require(bits == cfg.delta_ds_code_bits, "DS configured/wire code width");
  require(get<uint32_t>(w, p) == (bits == 16 ? Magic16 : Magic) &&
              get<uint16_t>(w, p + 14) == BoundStep,
          "DS context version");
  Context c;
  c.project.bits = bits;
  c.generation = get<uint32_t>(w, p + 4);
  c.n = get<uint16_t>(w, p + 8);
  auto groups = get<uint16_t>(w, p + 10), len = get<uint16_t>(w, p + 12);
  require(groups == (c.n + BoundStep - 1) / BoundStep && c.n <= 2048, "DS Base bound geometry");
  c.project.low = get<uint64_t>(w, p + 16);
  c.project.high = get<uint64_t>(w, p + 24);
  require(c.project.low <= c.project.high, "DS code range");
  require(uint64_t(p) + context_bytes(c.n, len, bits) <= h.index_bytes && w.size() >= h.index_bytes,
          "DS context bytes");
  c.project.prefix.assign(reinterpret_cast<const char *>(w.data() + p + 32), len);
  c.bounds = w.subspan(p + 32 + len, bound_bytes(c.n, bits));
  return c;
}
inline uint32_t descriptor(unsigned code, unsigned offset, unsigned bytes, unsigned cap,
                           unsigned bits = 12) {
  require((bits == 12 || bits == 16) && code < (1U << bits) && offset % 8 == 0 && bytes % 8 == 0 &&
              bytes >= Control::kMinRecordBytes && offset <= cap && bytes <= cap - offset &&
              cap <= 4096,
          "DS descriptor fields");
  return bits == 16 ? Published | code | ((offset / 8) << 16)
                    : Published | code | ((offset / 8) << 12) | ((bytes / 8 - 1) << 21);
}
struct RecordPosition {
  unsigned code, offset, bytes;
};
inline RecordPosition position(uint32_t w, unsigned bits = 12) {
  return bits == 16 ? RecordPosition{w & 65535, ((w >> 16) & 511) * 8, 0}
                    : RecordPosition{w & 4095, ((w >> 12) & 511) * 8, (((w >> 21) & 511) + 1) * 8};
}
inline bool prefix_published(std::span<const uint8_t> w, unsigned N, unsigned bits) {
  for (unsigned i = 0; i < N; ++i) {
    auto d = get<uint32_t>(w, 4 * i);
    if (!(d & Published))
      return false;
    require(!(d & (bits == 16 ? 0xbe000000U : 0x80000000U)), "DS published reserved bits");
  }
  return true;
}
inline RecordPosition prefix_position(std::span<const uint8_t> w, unsigned i, unsigned N,
                                      unsigned T, unsigned bits) {
  auto r = position(get<uint32_t>(w, 4 * i), bits);
  if (bits == 16) {
    auto end = i + 1 < N ? position(get<uint32_t>(w, 4 * (i + 1)), bits).offset : T;
    require(end > r.offset, "DS16 offset order");
    r.bytes = end - r.offset;
  }
  return r;
}
enum class Fallback : uint8_t { None, NotReady, Capacity, Generation };
struct Span {
  uint32_t begin = 0, bytes = 0, records = 0;
};
struct Plan {
  uint32_t begin = 0, bytes = 0, candidates = 0, span_records = 0;
  Fallback fallback = Fallback::None;
  std::array<Span, 2> spans{};
  uint8_t span_count = 0;
  uint32_t candidate_bytes = 0, candidate_runs = 0, single_bytes = 0, two_bytes = 0;
};
inline Plan plan(const Context &c, uint64_t word, std::span<const uint8_t> wire, std::string_view q,
                 unsigned rank_hi, size_t L, uint32_t cap, unsigned max_spans = 1,
                 bool shadow12 = false, std::optional<int> upper_override = {}) {
  require(max_spans == 1 || max_spans == 2, "DS maximum spans");
  require(!shadow12 || c.project.bits == 16, "DS12 shadow needs DS16 source");
  const auto T = Control::tail(word), N = Control::count(word);
  Plan p;
  p.bytes = T;
  p.spans[0] = {0, T, 0};
  p.span_count = T ? 1 : 0;
  if (c.generation != tree_group::Control::generation(word)) {
    p.fallback = Fallback::Generation;
    return p;
  }
  if (T > cap || N > slots(cap) || wire.size() < reserved_bytes(cap)) {
    p.fallback = Fallback::Capacity;
    return p;
  }
  if (!prefix_published(wire, N, c.project.bits)) {
    p.fallback = Fallback::NotReady;
    return p;
  }
  int lo = c.project.code(q), hi = upper_override ? *upper_override : c.upper(rank_hi, L);
  if (upper_override)
    require(hi >= 0 && hi < int(c.project.scale()), "DS shadow upper");
  if (shadow12) {
    lo = lo < 0 ? -1 : lo >= 65536 ? 4096 : lo >> 4;
    hi >>= 4;
  }
  unsigned previous = 0, first = N, last = 0, previous_match_end = 0, max_gap = 0, left_end = 0,
           right_begin = 0, left_last = 0, right_first = 0;
  for (unsigned i = 0; i < N; ++i) {
    auto r = prefix_position(wire, i, N, T, c.project.bits);
    require(r.offset == previous && r.bytes >= Control::kMinRecordBytes && r.bytes % 8 == 0 &&
                r.offset < T && r.bytes <= T - r.offset,
            "DS published record geometry");
    previous += r.bytes;
    auto code = shadow12 ? r.code >> 4 : r.code;
    if (int(code) >= lo && int(code) <= hi) {
      if (first == N) {
        first = i;
        p.begin = r.offset;
        ++p.candidate_runs;
      } else {
        auto gap = r.offset - previous_match_end;
        if (i != last + 1)
          ++p.candidate_runs;
        if (gap > max_gap) {
          max_gap = gap;
          left_end = previous_match_end;
          right_begin = r.offset;
          left_last = last;
          right_first = i;
        }
      }
      last = i;
      previous_match_end = r.offset + r.bytes;
      p.candidate_bytes += r.bytes;
      ++p.candidates;
    }
  }
  require(previous == T, "DS count/tail coverage");
  if (!p.candidates) {
    p.begin = p.bytes = p.span_count = 0;
    return p;
  }
  p.single_bytes = previous_match_end - p.begin;
  p.two_bytes = p.single_bytes - max_gap;
  p.spans[0] = {p.begin, p.single_bytes, last - first + 1};
  p.span_count = 1;
  p.bytes = p.single_bytes;
  p.span_records = last - first + 1;
  if (max_spans == 2 && max_gap) {
    p.spans[0] = {p.begin, left_end - p.begin, left_last - first + 1};
    p.spans[1] = {right_begin, previous_match_end - right_begin, last - right_first + 1};
    p.span_count = 2;
    p.bytes = p.two_bytes;
    p.span_records = p.spans[0].records + p.spans[1].records;
  }
  return p;
}
inline unsigned audit(const Context &c, uint64_t word, std::span<const uint8_t> slots_wire,
                      std::span<const uint8_t> data, uint32_t cap) {
  auto n = Control::count(word), tail = Control::tail(word);
  require(c.generation == tree_group::Control::generation(word) && tail == data.size() &&
              n <= slots(cap),
          "DS audit binding");
  require(prefix_published(slots_wire, n, c.project.bits),
          "DS audit unpublished descriptor after join");
  unsigned offset = 0;
  for (unsigned i = 0; i < n; ++i) {
    auto r = prefix_position(slots_wire, i, n, tail, c.project.bits);
    require(r.offset == offset && r.bytes >= Control::kMinRecordBytes &&
                r.bytes <= data.size() - offset,
            "DS audit physical position");
    auto rec = tree_group::decode_record_view(data.subspan(offset, r.bytes), false);
    require(bool(rec) && c.project.code(rec->key) == int(r.code), "DS audit code/key mismatch");
    offset += r.bytes;
  }
  require(offset == tail, "DS audit count/tail mismatch");
  return n;
}
template <class Row>
inline uint64_t extra_bytes(std::span<const Row> rows, const Bound &lo, const Bound &hi,
                            const IndexLayoutConfig &cfg) {
  auto p = projection(lo, hi, cfg.delta_ds_code_bits);
  return reserved_bytes(cfg.delta_capacity) +
         context_bytes(rows.size(), p.prefix.size(), cfg.delta_ds_code_bits);
}
template <class Row>
inline void attach(ExtentImage &image, std::span<const Row> rows, const Bound &lo, const Bound &hi,
                   const IndexLayoutConfig &cfg) {
  if (!cfg.delta_ds12)
    return;
  auto begin = std::chrono::steady_clock::now();
  require(!extent_has_ds12(image.header) && rows.size() <= 2048, "DS new image binding");
  auto p = projection(lo, hi, cfg.delta_ds_code_bits);
  auto h = image.header;
  const bool native = h.reserved != 0;
  require(
      !native || h.reserved == uint16_t(compact_codec::Kind::Direct) ||
          (cfg.delta_ds_code_bits == 16 && h.reserved == uint16_t(compact_codec::Kind::ShortSep)),
      "DS requires Direct-G1 or ShortSep-G1/DS16 wire");
  unsigned insertion =
      std::max<uint32_t>(64, std::max<uint32_t>(h.low_fence.offset + h.low_fence.bytes,
                                                h.high_fence.offset + h.high_fence.bytes));
  if (!native)
    insertion =
        std::max<uint32_t>(insertion, h.group_dir_offset + sizeof(GroupDirEntry) * h.group_count);
  require(insertion <= h.base_offset, "DS insertion point");
  unsigned ds = reserved_bytes(cfg.delta_capacity),
           cx = context_bytes(rows.size(), p.prefix.size(), cfg.delta_ds_code_bits),
           extra = ds + cx;
  require(cfg.fits_capacity(h.index_bytes + extra, h.base_bytes,
                            extent_allocation_bytes(h, cfg) + extra),
          "DS augmented Extent capacity");
  Bytes w(image.bytes.size() + extra, 0);
  std::memcpy(w.data(), image.bytes.data(), 64);
  std::memcpy(w.data() + 64 + ds, image.bytes.data() + 64, insertion - 64);
  std::memcpy(w.data() + insertion + extra, image.bytes.data() + insertion,
              image.bytes.size() - insertion);
  auto cpos = insertion + ds;
  put<uint32_t>(w, cpos, cfg.delta_ds_code_bits == 16 ? Magic16 : Magic);
  put<uint32_t>(w, cpos + 4, tree_group::Control::generation(h.reserve_control));
  put<uint16_t>(w, cpos + 8, rows.size());
  put<uint16_t>(w, cpos + 10, (rows.size() + 4) / 5);
  put<uint16_t>(w, cpos + 12, p.prefix.size());
  put<uint16_t>(w, cpos + 14, BoundStep);
  put<uint64_t>(w, cpos + 16, p.low);
  put<uint64_t>(w, cpos + 24, p.high);
  std::memcpy(w.data() + cpos + 32, p.prefix.data(), p.prefix.size());
  auto codes = std::span(w).subspan(cpos + 32 + p.prefix.size(),
                                    bound_bytes(rows.size(), cfg.delta_ds_code_bits));
  for (unsigned g = 0; g < (rows.size() + 4) / 5; ++g) {
    unsigned i = std::min<size_t>(rows.size(), 5 * (g + 1)) - 1;
    int value = p.code(rows[i].key);
    require(value >= 0 && value < int(p.scale()), "DS Base key outside Owner");
    pack(codes, g, value, cfg.delta_ds_code_bits);
  }
  if (h.low_fence.offset)
    h.low_fence.offset += ds;
  if (h.high_fence.offset)
    h.high_fence.offset += ds;
  h.group_dir_offset += ds + (h.group_dir_offset >= insertion ? cx : 0);
  if (!native)
    for (unsigned g = 0; g < h.group_count; ++g) {
      auto at = h.group_dir_offset + g * sizeof(GroupDirEntry);
      auto d = get<GroupDirEntry>(w, at);
      if (d.pivot.offset)
        d.pivot.offset += ds;
      d.payload_offset += extra;
      put<GroupDirEntry>(w, at, d);
    }
  if (!native)
    for (auto &g : image.index.groups)
      g.payload_offset += extra;
  h.format = cfg.delta_ds_code_bits == 16 ? kDs16WireVersion : kDs12WireVersion;
  h.base_offset += extra;
  h.index_bytes += extra;
  h.allocation_bytes += extra;
  h.reserve_control = Control::make(tree_group::Control::generation(h.reserve_control),
                                    tree_group::Control::state(h.reserve_control));
  std::memcpy(w.data(), &h, 64);
  image.header = h;
  image.bytes = std::move(w);
  image.index.ref = ExtentRef::compact(image.index.ref.extent_addr,
                                       tree_group::Control::generation(h.reserve_control),
                                       h.index_bytes, h.allocation_bytes);
  auto view = context(h, image.bytes, cfg);
  require(view.generation == tree_group::Control::generation(h.reserve_control) &&
              view.n == rows.size(),
          "DS attached context");
  image.ds_build_ns =
      std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - begin)
          .count();
}
inline void reset(ExtentImage &image, uint32_t gen, const IndexLayoutConfig &cfg) {
  if (!cfg.delta_ds12)
    return;
  auto begin = std::chrono::steady_clock::now();
  auto &h = image.header;
  require(extent_has_ds12(h), "DS reused geometry format");
  std::fill_n(image.bytes.data() + extent_ds_offset(cfg), reserved_bytes(cfg.delta_capacity), 0);
  put<uint32_t>(image.bytes, context_offset(h, cfg) + 4, gen);
  h.reserve_control = Control::make(gen, ExtentState::Building);
  store_extent_header(image.bytes, h, cfg);
  image.ds_build_ns =
      std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - begin)
          .count();
}
} // namespace index_bench::tree_extent::ds12
