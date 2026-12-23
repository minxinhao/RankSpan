#pragma once
#include "extent/tree_extent_wire.h"
#include "compact_codec_api.h"
#include "delta/delta_ds12.h"
#include <atomic>
#include <chrono>
#include <cstdlib>
namespace index_bench::tree_extent::compact_native {
using Kind = compact_codec::Kind;
inline Kind kind() {
  static Kind k = [] {
    auto *p = std::getenv("DMINDEX_COMPACT_CODEC");
    if (!p || std::string_view(p) == "off")
      return Kind::None;
    if (std::string_view(p) == "direct")
      return Kind::Direct;
    if (std::string_view(p) == "direct-g5")
      return Kind::DirectGrouped;
    if (std::string_view(p) == "shortsep")
      return Kind::ShortSep;
    if (std::string_view(p) == "fixedrank-shortsep-g5")
      return Kind::FixedRankShortSep5;
    if (std::string_view(p) == "li-e1")
      return Kind::LearnedE1;
    if (std::string_view(p) == "li-e0")
      return Kind::LearnedE0;
    if (std::string_view(p) == "span-g5")
      return Kind::SpanGrouped;
    if (std::string_view(p) == "shared")
      return Kind::Shared;
    if (std::string_view(p) == "b")
      return Kind::Blind;
    if (std::string_view(p) == "span")
      return Kind::Span;
    if (std::string_view(p) == "ac") {
      (void)compact_codec::ac_execution();
      return Kind::ColumnarAC;
    }
    throw std::runtime_error("DMINDEX_COMPACT_CODEC must be direct/shared/b/ac/span/off");
  }();
  return k;
}
inline bool enabled() { return kind() != Kind::None; }
inline bool flagged(const ExtentHeader &h) {
  return h.reserved == uint16_t(Kind::Direct) || h.reserved == uint16_t(Kind::Shared) ||
         h.reserved == uint16_t(Kind::Blind) || h.reserved == uint16_t(Kind::ColumnarAC) ||
         h.reserved == uint16_t(Kind::Span) || h.reserved == uint16_t(Kind::DirectGrouped) ||
         h.reserved == uint16_t(Kind::ShortSep) || h.reserved == uint16_t(Kind::SpanGrouped) ||
         h.reserved == uint16_t(Kind::FixedRankShortSep5);
}
inline const char *name() {
  return kind() == Kind::Direct               ? "Direct"
         : kind() == Kind::Shared             ? "SharedRun"
         : kind() == Kind::Blind              ? "B-PairedByteLCP"
         : kind() == Kind::ColumnarAC         ? "AC-OptionalShare"
         : kind() == Kind::Span               ? "Span-Radix8-P16"
         : kind() == Kind::DirectGrouped      ? "Direct46-G5-adapter"
         : kind() == Kind::ShortSep           ? "ShortSep-G1"
         : kind() == Kind::SpanGrouped        ? "Span37-G5-adapter"
         : kind() == Kind::FixedRankShortSep5 ? "FixedRank-ShortSep-G5"
         : kind() == Kind::LearnedE1          ? "LI-e1"
         : kind() == Kind::LearnedE0          ? "LI-e0"
                                              : "off";
}
inline uint32_t word(std::span<const uint8_t> b, size_t at, unsigned bytes) {
  require(bytes <= 4 && at + bytes <= b.size(), "compact frame field");
  uint32_t x = 0;
  for (unsigned j = 0; j < bytes; j++)
    x |= uint32_t(b[at + j]) << (8 * j);
  return x;
}
inline void field(Bytes &b, size_t at, uint32_t x, unsigned bytes) {
  require(bytes <= 4 && at + bytes <= b.size(), "compact frame write");
  for (unsigned j = 0; j < bytes; j++)
    b[at + j] = uint8_t(x >> (8 * j));
}
inline std::atomic<uint64_t> builds{0}, converted{0}, fallback_small{0}, fallback_size{0},
    build_ns{0};
struct View {
  const ExtentHeader &h;
  std::span<const uint8_t> w, blob;
  size_t frame, bitmap, anchors;
  unsigned n, raw_bytes;
  View(const ExtentHeader &header, std::span<const uint8_t> wire) : h(header), w(wire) {
    require(flagged(h) && w.size() >= h.index_bytes &&
                h.group_dir_offset >= extent_fixed_header_bytes(h),
            "compact native format");
    frame = h.group_dir_offset;
    auto len = word(w, frame, 4);
    raw_bytes = word(w, frame + 4, 2);
    require(word(w, frame + 6, 2) == 0 && frame + 8 + len <= h.index_bytes && raw_bytes >= 64,
            "compact frame length/raw");
    blob = w.subspan(frame + 8, len);
    require(blob.size() >= compact_codec::fixed_envelope_bytes(Kind(h.reserved), blob),
            "compact full header bound");
    n = compact_codec::count(Kind(h.reserved), blob);
    require(n >= 2 && n <= 2048 && h.base_bytes % 8 == 0, "compact record count");
    bitmap = frame + 8 + len;
    anchors = bitmap + (h.base_bytes / 8 + 7) / 8;
    require(anchors + 2 * ((n - 1) / 32) <= h.index_bytes, "compact POS boundary");
  }
  compact_codec::Result query(std::string_view q, std::string_view owner) const {
    return compact_codec::query(Kind(h.reserved), blob, q, owner);
  }
  unsigned refine(std::string_view q, std::string_view owner, const compact_codec::Result &z,
                  std::string_view witness) const {
    return compact_codec::refine_from_witness(Kind(h.reserved), blob, q, owner, z, witness);
  }
  unsigned pos(unsigned rank) const {
    require(rank <= n, "compact POS rank");
    if (rank == n)
      return h.base_bytes;
    unsigned ar = rank / 32 * 32, unit = ar ? word(w, anchors + 2 * (ar / 32 - 1), 2) : 0,
             need = rank - ar;
    for (; unit < h.base_bytes / 8; ++unit)
      if (w[bitmap + unit / 8] >> (unit % 8) & 1) {
        if (!need)
          return unit * 8;
        --need;
      }
    throw std::runtime_error("compact POS select exhausted");
  }
  // Enumerate starts once and prove every rank32 anchor is canonical.
  // This implies the same strictly increasing pos() sequence without invoking
  // select from its anchor again for every rank.
  void validate_linear() const {
    compact_codec::validate(Kind(h.reserved), blob);
    unsigned seen = 0;
    for (unsigned unit = 0; unit < h.base_bytes / 8; ++unit)
      if ((w[bitmap + unit / 8] >> (unit % 8)) & 1) {
        require(seen < n, "compact bitmap cardinality");
        require(seen || unit == 0, "compact first POS");
        if (seen && seen % 32 == 0)
          require(word(w, anchors + 2 * (seen / 32 - 1), 2) == unit, "compact POS anchor rank");
        ++seen;
      }
    require(seen == n, "compact bitmap cardinality");
  }
  void validate() const {
    compact_codec::validate(Kind(h.reserved), blob);
    unsigned seen = 0;
    for (unsigned q = 0; q < h.base_bytes / 8; ++q)
      seen += (w[bitmap + q / 8] >> (q % 8)) & 1;
    require(seen == n, "compact bitmap cardinality");
    unsigned last = 0;
    for (unsigned r = 0; r <= n; ++r) {
      auto p = pos(r);
      require((!r || p > last) && p <= h.base_bytes, "compact POS order");
      last = p;
    }
  }
};
// Optimized benchmark targets do not universally define NDEBUG. Keep this
// post-build self-check explicitly debug-only; constructor bounds always run.
inline bool debug_validate_new_images() { return compact_codec::build_self_check_enabled(); }
inline void validate_built_image(const ExtentHeader &h, std::span<const uint8_t> w,
                                 bool linear = false) {
  View view(h, w);
  if (debug_validate_new_images()) {
    if (linear)
      view.validate_linear();
    else
      view.validate();
  }
}
struct SpaceParts {
  uint64_t outer_header = 64, owner = 0, wrapper = 0, locator = 0, positions = 0, padding = 0,
           locator_fixed = 0, ds_reserved = 0, ds_context = 0, ds_bound_subset = 0;
  uint64_t total() const {
    return outer_header + owner + wrapper + locator + positions + padding + ds_reserved +
           ds_context;
  }
};
inline SpaceParts encoded_space_parts(const ExtentHeader &h, unsigned n, unsigned blob_bytes,
                                      unsigned fixed_envelope) {
  require(n >= 2 && h.group_dir_offset >= extent_fixed_header_bytes(h), "encoded space geometry");
  SpaceParts p;
  p.outer_header = extent_fixed_header_bytes(h);
  p.owner = h.group_dir_offset - p.outer_header;
  p.wrapper = 8;
  p.locator = blob_bytes;
  if (extent_has_ds12(h)) {
    auto cap = h.allocation_bytes - h.base_offset - h.base_bytes;
    p.ds_reserved = ds12::reserved_bytes(cap);
    auto owner_end =
        std::max<uint32_t>(uint32_t(p.outer_header + p.ds_reserved),
                           std::max<uint32_t>(h.low_fence.offset + h.low_fence.bytes,
                                              h.high_fence.offset + h.high_fence.bytes));
    p.ds_context = h.group_dir_offset - owner_end;
    p.ds_bound_subset = ds12::bound_bytes(n, extent_ds_code_bits(h));
    p.owner -= p.ds_reserved + p.ds_context;
  }
  p.locator_fixed = fixed_envelope;
  p.positions = (h.base_bytes / 8 + 7) / 8 + 2 * ((n - 1) / 32);
  require(p.total() <= h.index_bytes, "encoded space sum");
  p.padding = h.index_bytes - p.total();
  require(p.padding < 8 && p.locator >= p.locator_fixed, "encoded space padding");
  return p;
}
inline SpaceParts raw_space_parts(const ExtentHeader &h, std::span<const GroupDirEntry> groups) {
  using Interval = std::pair<uint64_t, uint64_t>;
  std::vector<Interval> owners, all;
  auto add = [&](std::vector<Interval> &out, KeyRef ref) {
    if (ref.bytes) {
      require(ref.offset >= (extent_cold_owner(h) ? 48 : 64 + 10 * groups.size()) &&
                  uint64_t(ref.offset) + ref.bytes <= h.index_bytes,
              "raw space key ref");
      out.emplace_back(ref.offset, uint64_t(ref.offset) + ref.bytes);
    }
  };
  add(owners, h.low_fence);
  add(owners, h.high_fence);
  all = owners;
  for (auto &g : groups)
    add(all, g.pivot);
  auto mass = [](std::vector<Interval> x) {
    std::sort(x.begin(), x.end());
    uint64_t sum = 0, end = 0;
    for (auto [a, b] : x) {
      if (b > end) {
        sum += b - std::max(a, end);
        end = b;
      }
    }
    return sum;
  };
  SpaceParts p;
  p.outer_header = extent_fixed_header_bytes(h);
  p.owner = mass(owners);
  p.locator = 4 * groups.size() + mass(all) - p.owner;
  p.positions = 6 * groups.size();
  if (extent_has_ds12(h)) {
    auto cap = h.allocation_bytes - h.base_offset - h.base_bytes;
    p.ds_reserved = ds12::reserved_bytes(cap);
    require(p.total() <= h.index_bytes, "DS raw space sum");
    p.ds_context = (h.index_bytes - p.total()) / 8 * 8;
    p.ds_bound_subset = ds12::bound_bytes(h.base_bytes ? 1 : 0, extent_ds_code_bits(h));
  }
  require(p.total() <= h.index_bytes, "raw space sum");
  p.padding = h.index_bytes - p.total();
  require(p.padding < 8, "raw space padding");
  return p;
}

inline bool compact(ExtentImage &out, std::span<const Record> rows, std::string_view owner) {
  if (rows.size() < 2 || !out.header.allocation_bytes) {
    ++fallback_small;
    return false;
  }
  auto begin = std::chrono::steady_clock::now();
  require(rows.size() <= 2048, "compact native N");
  std::vector<std::string> keys;
  keys.reserve(rows.size());
  for (auto &r : rows)
    keys.push_back(r.key);
  auto blob = compact_codec::build(kind(), keys, owner);
  auto old = out.header;
  require(old.reserved == 0 && old.index_bytes <= 65535, "compact raw source");
  Bytes w(64);
  std::memcpy(w.data(), out.bytes.data(), 64);
  auto bound = [&](const Bound &b) {
    KeyRef r{};
    if (b) {
      require(w.size() + b->size() <= 65535, "compact owner fence");
      r = {uint16_t(w.size()), uint16_t(b->size())};
      w.insert(w.end(), b->begin(), b->end());
    }
    return r;
  };
  auto low = bound(out.index.low), high = bound(out.index.high);
  auto frame = w.size();
  w.resize(frame + 8, 0);
  field(w, frame, blob.size(), 4);
  field(w, frame + 4, old.index_bytes, 2);
  w.insert(w.end(), blob.begin(), blob.end());
  auto bitmap = w.size();
  w.resize(bitmap + (old.base_bytes / 8 + 7) / 8, 0);
  Bytes anchors;
  uint64_t position = 0;
  for (size_t r = 0; r < rows.size(); r++) {
    auto unit = position / 8;
    require(position % 8 == 0 && unit < old.base_bytes / 8, "compact actual POS");
    w[bitmap + unit / 8] |= uint8_t(1U << (unit % 8));
    if (r && r % 32 == 0) {
      anchors.push_back(unit);
      anchors.push_back(unit >> 8);
    }
    position += align_up(sizeof(RecordHeader) + rows[r].key.size() + rows[r].value.size(), 8);
  }
  require(position == old.base_bytes, "compact record byte sum");
  w.insert(w.end(), anchors.begin(), anchors.end());
  w.resize(align_up(w.size(), 8), 0);
  ++builds;
  build_ns.fetch_add(
      std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - begin)
          .count(),
      std::memory_order_relaxed);
  require(w.size() <= 65535, "native G1 metadata wire bound");
  auto h = old;
  h.base_offset = h.index_bytes = w.size();
  h.reserved = uint16_t(kind());
  h.group_dir_offset = frame;
  h.low_fence = low;
  h.high_fence = high;
  auto allocation =
      h.base_offset + h.base_bytes + (out.bytes.size() - old.base_offset - old.base_bytes);
  h.allocation_bytes = allocation;
  require(allocation <= 65528, "native G1 allocation wire bound");
  w.resize(allocation, 0);
  std::memcpy(w.data() + h.base_offset, out.bytes.data() + old.base_offset, old.base_bytes);
  field(w, 16, h.base_offset, 4);
  field(w, 24, h.allocation_bytes, 4);
  field(w, 40, low.offset, 2);
  field(w, 42, low.bytes, 2);
  field(w, 44, high.offset, 2);
  field(w, 46, high.bytes, 2);
  field(w, 52, h.index_bytes, 4);
  field(w, 58, h.reserved, 2);
  field(w, 60, h.group_dir_offset, 4);
  for (auto &g : out.index.groups)
    g.payload_offset = g.payload_offset - old.base_offset + h.base_offset;
  out.header = h;
  out.bytes = std::move(w);
  out.index.ref = ExtentRef::compact(out.index.ref.extent_addr, out.index.ref.generation,
                                     h.index_bytes, allocation);
  validate_built_image(h, out.bytes);
  ++converted;
  return true;
}
} // namespace index_bench::tree_extent::compact_native
