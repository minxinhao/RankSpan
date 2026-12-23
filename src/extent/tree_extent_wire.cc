#include <cstdlib>
#include <string_view>
#include "extent/tree_extent_wire.h"
#include "locator/compact_native.h"
#include "delta/delta_ds12.h"
#include <algorithm>
#include <nmmintrin.h>

namespace index_bench::tree_extent {
namespace {
template <class T> void put(Bytes &out, size_t off, const T &v) {
  require(off <= out.size() && sizeof(T) <= out.size() - off, "wire write bounds");
  std::memcpy(out.data() + off, &v, sizeof(T));
}
template <class T> T get(std::span<const uint8_t> in, size_t off) {
  require(off <= in.size() && sizeof(T) <= in.size() - off, "wire read bounds");
  T v{};
  std::memcpy(&v, in.data() + off, sizeof(T));
  return v;
}
KeyRef append_key(Bytes &out, size_t &pos, const Bound &key) {
  if (!key)
    return {};
  require(pos && pos <= UINT16_MAX && key->size() <= UINT16_MAX, "key ref overflow");
  require(pos <= out.size() && key->size() <= out.size() - pos, "key blob overflow");
  KeyRef ref{uint16_t(pos), uint16_t(key->size())};
  std::memcpy(out.data() + pos, key->data(), key->size());
  pos += key->size();
  return ref;
}
void put_ref(Bytes &b, size_t off, const ExtentRef &r) {
  put(b, off, addr_raw(r.extent_addr));
  put(b, off + 8, r.generation);
  put(b, off + 12, r.encoded_layout);
}
ExtentRef get_ref(std::span<const uint8_t> b, size_t off) {
  return {addr_from_raw(get<uint64_t>(b, off)), get<uint32_t>(b, off + 8),
          get<uint32_t>(b, off + 12)};
}
bool valid_ref(const ExtentRef &r) {
  return r.extent_addr != r_addr::Null() && r.extent_addr.p_addr % 8 == 0 && r.generation &&
         r.generation <= Control::kMaxGeneration && r.index_bytes() >= 64 &&
         r.index_bytes() <= 32768 && r.index_bytes() % 8 == 0 &&
         (!r.is_compact() ||
          (r.allocation_bytes(0) >= r.index_bytes() && r.allocation_bytes(0) <= 32768));
}
} // namespace
void IndexLayoutConfig::validate() const {
  require(!(upper_range_hot && cold_owner_hot), "select one hot Extent wire");
  require(!extent_hot_layout(*this) || (compact_split_only && group_target_records == 1 &&
                                        (!delta_ds12 || delta_ds_code_bits == 16)),
          "Upper-range hot layout requires compact G1, external Owner and DS-off/DS16");
  require(!base_capacity_bytes || (compact_split_only && base_capacity_bytes <= 32768 &&
                                   base_capacity_bytes >= 256 && base_capacity_bytes % 8 == 0),
          "Base-only capacity requires compact and bounded Base");

  require(format_version == wire_version(), "Tree-Extent layout version");
  if (delta_ds12) {
    require(delta_ds_code_bits == 12 || delta_ds_code_bits == 16, "DS code width");
    require(compact_split_only && group_target_records == 1, "DS requires compact G1");
    ds12::Control::validate_capacity(delta_capacity);
  }
  require(!compact_allow_rebuild || compact_split_only,
          "compact rebuild requires compact v3 layout");
  auto legacy = static_cast<tree_group::IndexLayoutConfig>(*this);
  legacy.format_version = 1;
  legacy.validate();
  require(56ULL + 2ULL * max_key_bytes <= upper_page_bytes, "Upper pivot/high fence capacity");
}
std::optional<Bytes> encode_upper(const UpperImage &p, uint32_t n) {
  require(n <= UINT16_MAX && n >= 32, "upper wire size");
  const size_t stride = p.level ? sizeof(InternalSlot) : sizeof(TerminalSlot);
  size_t pos = 32 + stride * p.entries.size();
  if (p.entries.size() > UINT16_MAX || pos > n)
    return std::nullopt;
  size_t key_bytes = p.high ? p.high->size() : 0;
  for (size_t i = 0; i < p.entries.size(); ++i) {
    if (i)
      require(less(p.entries[i - 1].pivot, p.entries[i].pivot), "unordered upper pivots");
    if (p.entries[i].pivot)
      key_bytes += p.entries[i].pivot->size();
    else
      require(i == 0, "negative infinity must be first");
  }
  if (key_bytes > n - pos)
    return std::nullopt;
  Bytes b(n, 0);
  put(b, 0, p.version_lock);
  put(b, 8, addr_raw(p.right));
  put(b, 20, uint16_t(p.entries.size()));
  put(b, 22, p.level);
  uint8_t bits = (!p.high ? 1 : 0) | (!p.entries.empty() && !p.entries.front().pivot ? 2 : 0);
  put(b, 23, uint8_t(bits | 0x80));
  put(b, 24, kWireMagic);
  const bool compact = !p.entries.empty() && !p.level && p.entries.front().ref.is_compact();
  require(p.level ||
              std::all_of(p.entries.begin(), p.entries.end(),
                          [compact](const auto &e) { return e.ref.is_compact() == compact; }),
          "mixed compact/fixed Upper terminal page");
  put(b, 28, compact ? kCompactWireVersion : kWireVersion);
  for (size_t i = 0; i < p.entries.size(); ++i) {
    const auto &e = p.entries[i];
    auto ref = append_key(b, pos, e.pivot);
    put(b, 32 + i * stride, ref);
    if (p.level) {
      require(e.child != r_addr::Null(), "null upper child");
      put(b, 32 + i * stride + 8, addr_raw(e.child));
    } else {
      require(valid_ref(e.ref), "invalid ExtentRef fields");
      put_ref(b, 32 + i * stride + 8, e.ref);
    }
  }
  put(b, 16, append_key(b, pos, p.high));
  return b;
}
UpperImage decode_upper(std::span<const uint8_t> b, uint32_t n) {
  require(b.size() == n && n >= 32, "upper read size");
  UpperImage p;
  p.version_lock = get<uint64_t>(b, 0);
  p.right = addr_from_raw(get<uint64_t>(b, 8));
  p.level = b[22];
  const uint16_t wire_version = get<uint16_t>(b, 28);
  require((b[23] & 0xfc) == 0x80 && get<uint32_t>(b, 24) == kWireMagic &&
              (wire_version == kWireVersion || wire_version == kCompactWireVersion) &&
              get<uint16_t>(b, 30) == 0,
          "Tree-Extent Upper wire version");
  const auto count = get<uint16_t>(b, 20);
  const size_t stride = p.level ? 16 : 24;
  const size_t blob = 32 + size_t(count) * stride;
  require(blob <= n, "upper count bounds");
  p.high = decode_bound(b, get<KeyRef>(b, 16), blob);
  require(bool(p.high) == !(b[23] & 1), "upper high boundary mismatch");
  require(bool(p.high) == (p.right != r_addr::Null()), "upper high fence/sibling mismatch");
  for (size_t i = 0; i < count; ++i) {
    UpperEntry e;
    e.pivot = decode_bound(b, get<KeyRef>(b, 32 + i * stride), blob);
    require(e.pivot || (i == 0 && (b[23] & 2)), "unmarked infinity pivot");
    if (p.level) {
      e.child = addr_from_raw(get<uint64_t>(b, 32 + i * stride + 8));
      require(e.child != r_addr::Null(), "null child");
    } else {
      e.ref = get_ref(b, 32 + i * stride + 8);
      require(valid_ref(e.ref), "invalid descriptor");
      require(e.ref.is_compact() == (wire_version == kCompactWireVersion),
              "Upper/Extent compact format mismatch");
    }
    if (!p.entries.empty())
      require(less(p.entries.back().pivot, e.pivot), "upper key order");
    require(!p.high || !e.pivot || *e.pivot < *p.high, "pivot exceeds high fence");
    p.entries.push_back(std::move(e));
  }
  require(!p.level || count, "empty internal page");
  return p;
}

size_t ExtentIndex::predecessor(std::string_view key) const {
  require(!groups.empty() && at_or_after(key, low) && below(key, high),
          "local predecessor outside owner");
  auto it = std::upper_bound(
      groups.begin(), groups.end(), key,
      [](std::string_view k, const LocalGroup &g) { return g.pivot && k < *g.pivot; });
  require(it != groups.begin(), "local predecessor missing");
  return size_t(it - groups.begin() - 1);
}
static std::optional<ExtentImage> encode_extent_impl(std::span<const Record> records,
                                                     const Bound &low, const Bound &high,
                                                     r_addr self, r_addr next, uint32_t gen,
                                                     const IndexLayoutConfig &cfg,
                                                     std::string_view inherited_prefix) {
  cfg.validate();
  require(!low || !high || *low < *high, "Extent half-open bounds");
  const size_t n = std::max<size_t>(1, (records.size() + cfg.group_target_records - 1) /
                                           cfg.group_target_records);
  size_t key_bytes = (low ? low->size() : 0) + (high ? high->size() : 0);
  for (size_t g = 1; g < n; ++g)
    key_bytes += records[g * cfg.group_target_records].key.size() - inherited_prefix.size();
  size_t blob = 64 + n * sizeof(GroupDirEntry);
  size_t base = align_up(blob + key_bytes, 8);
  size_t total = 0;
  std::vector<Bytes> encoded;
  for (size_t i = 0; i < records.size(); ++i) {
    require(at_or_after(records[i].key, low) && below(records[i].key, high) &&
                (!i || records[i - 1].key < records[i].key),
            "ordered owner Base");
    encoded.push_back(encode_record(records[i], cfg));
    total += encoded.back().size();
  }
  const uint64_t allocation =
      cfg.compact_split_only ? base + total + cfg.delta_capacity : cfg.extent_bytes;
  if (n > UINT16_MAX || !cfg.fits_capacity(base, total, allocation))
    return std::nullopt;
  ExtentImage out;
  out.bytes.assign(allocation, 0);
  auto &h = out.header;
  h.reserve_control = Control::make(gen, ExtentState::Building);
  h.reserved = cfg.prefix_owned ? 1 : 0;
  h.next_or_redirect = next;
  h.base_offset = base;
  h.base_bytes = total;
  h.allocation_bytes = cfg.compact_split_only ? allocation : 0;
  h.index_bytes = base;
  h.group_dir_offset = 64;
  h.group_count = n;
  size_t pos = blob;
  h.low_fence = append_key(out.bytes, pos, low);
  h.high_fence = append_key(out.bytes, pos, high);
  out.index.ref = cfg.compact_split_only ? ExtentRef::compact(self, gen, base, allocation)
                                         : ExtentRef::fixed(self, gen, base);
  out.index.low = low;
  out.index.high = high;
  size_t payload = base;
  for (size_t g = 0; g < n; ++g) {
    size_t begin = g * cfg.group_target_records,
           end = std::min(records.size(), begin + cfg.group_target_records);
    Bound pivot = g == 0 ? low : Bound(records[begin].key.substr(inherited_prefix.size()));
    KeyRef p = g == 0 ? h.low_fence : append_key(out.bytes, pos, pivot);
    size_t start = payload;
    for (size_t i = begin; i < end; ++i) {
      std::memcpy(out.bytes.data() + payload, encoded[i].data(), encoded[i].size());
      payload += encoded[i].size();
    }
    GroupDirEntry d{p, uint16_t(start), uint16_t(payload - start), uint16_t(end - begin)};
    put(out.bytes, 64 + g * sizeof(d), d);
    out.index.groups.push_back(
        {std::move(pivot), d.payload_offset, d.payload_bytes, d.record_count});
  }
  put(out.bytes, 0, h.reserve_control);
  put(out.bytes, 8, addr_raw(next));
  put(out.bytes, 16, h.base_offset);
  put(out.bytes, 20, h.base_bytes);
  put(out.bytes, 24, h.allocation_bytes); // v2 zero; v3 exact allocation.
  put(out.bytes, 28, h.group_count);
  put(out.bytes, 32, h.sealed_reservation_end);
  put(out.bytes, 40, h.low_fence);
  put(out.bytes, 44, h.high_fence);
  put(out.bytes, 48, kWireMagic);
  put(out.bytes, 52, h.index_bytes);
  put(out.bytes, 56, cfg.wire_version());
  put(out.bytes, 58, h.reserved);
  put(out.bytes, 60, h.group_dir_offset);
  return out;
}
std::optional<ExtentImage> encode_extent(std::span<const Record> records, const Bound &low,
                                         const Bound &high, r_addr self, r_addr next, uint32_t gen,
                                         const IndexLayoutConfig &cfg) {
  require(!cfg.prefix_owned, "prefix leaves require encode_prefix_extent");
  return encode_extent_impl(records, low, high, self, next, gen, cfg, {});
}
std::optional<ExtentImage> encode_prefix_extent(std::span<const Record> records,
                                                std::string_view prefix, bool exact, r_addr self,
                                                uint32_t gen, const IndexLayoutConfig &cfg) {
  require(cfg.prefix_owned && cfg.compact_split_only, "prefix leaf wire mode");
  for (auto &r : records)
    require(exact ? r.key == prefix : std::string_view(r.key).starts_with(prefix),
            "record outside prefix owner");
  return encode_extent_impl(records, std::nullopt, std::nullopt, self, r_addr::Null(), gen, cfg,
                            prefix);
}
void store_extent_header(Bytes &b, const ExtentHeader &h, const IndexLayoutConfig &cfg) {
  if (!extent_hot_layout(cfg)) {
    require(b.size() >= 64, "legacy header store");
    std::memcpy(b.data(), &h, 64);
    return;
  }
  const auto c = extent_cold_offset(cfg);
  require(b.size() >= extent_header_bytes(cfg) && extent_hot_layout(h) &&
              extent_cold_owner(h) == cfg.cold_owner_hot && h.index_bytes == h.base_offset &&
              h.index_bytes <= 65528 && h.base_bytes <= 65528 && h.allocation_bytes <= 65528 &&
              h.group_count <= UINT16_MAX && h.group_dir_offset <= 65528,
          "hot store geometry");
  require(cfg.cold_owner_hot || (!h.low_fence.offset && !h.high_fence.offset),
          "Owner-free header refs");
  require(h.reserved == 0 || h.reserved == uint16_t(compact_codec::Kind::ShortSep),
          "hot ShortSep/tiny codec");
  put(b, 0, h.reserve_control);
  put(b, c, addr_raw(h.next_or_redirect));
  put(b, c + 8, h.sealed_reservation_end);
  put<uint16_t>(b, c + 16, 0xa831);
  put<uint8_t>(b, c + 18, cfg.cold_owner_hot ? 2 : 1);
  put<uint8_t>(b, c + 19, uint8_t((h.reserved ? 1 : 0) | (cfg.delta_ds12 ? 0x80 : 0)));
  put<uint16_t>(b, c + 20, h.base_offset);
  put<uint16_t>(b, c + 22, h.base_bytes);
  put<uint16_t>(b, c + 24, h.allocation_bytes);
  put<uint16_t>(b, c + 26, h.group_count);
  put<uint16_t>(b, c + 28, h.group_dir_offset);
  put<uint16_t>(b, c + 30, 0);
  if (cfg.cold_owner_hot) {
    put(b, c + 32, h.low_fence);
    put(b, c + 36, h.high_fence);
  }
}
ExtentHeader decode_extent_header(std::span<const uint8_t> b, const IndexLayoutConfig &cfg) {
  if (extent_hot_layout(cfg)) {
    const auto c = extent_cold_offset(cfg);
    require(b.size() >= extent_header_bytes(cfg), "short hot cold header");
    require(get<uint16_t>(b, c + 16) == 0xa831 &&
                get<uint8_t>(b, c + 18) == (cfg.cold_owner_hot ? 2 : 1),
            "hot header magic/version/mode");
    const auto code = get<uint8_t>(b, c + 19);
    require((code & 0x7e) == 0 && bool(code & 0x80) == cfg.delta_ds12 &&
                (!cfg.delta_ds12 || cfg.delta_ds_code_bits == 16),
            "hot header codec/DS");
    ExtentHeader h;
    h.reserve_control = get<uint64_t>(b, 0);
    h.next_or_redirect = addr_from_raw(get<uint64_t>(b, c));
    h.sealed_reservation_end = get<uint64_t>(b, c + 8);
    h.base_offset = h.index_bytes = get<uint16_t>(b, c + 20);
    h.base_bytes = get<uint16_t>(b, c + 22);
    h.allocation_bytes = get<uint16_t>(b, c + 24);
    h.group_count = get<uint16_t>(b, c + 26);
    h.group_dir_offset = get<uint16_t>(b, c + 28);
    h.format = cfg.cold_owner_hot
                   ? (cfg.delta_ds12 ? kColdOwnerDs16WireVersion : kColdOwnerWireVersion)
                   : (cfg.delta_ds12 ? kUpperRangeDs16WireVersion : kUpperRangeWireVersion);
    h.reserved = (code & 1) ? uint16_t(compact_codec::Kind::ShortSep) : 0;
    if (cfg.cold_owner_hot) {
      h.low_fence = get<KeyRef>(b, c + 32);
      h.high_fence = get<KeyRef>(b, c + 36);
      for (auto ref : {h.low_fence, h.high_fence})
        require(ref.offset ? (ref.offset >= extent_header_bytes(cfg) &&
                              uint64_t(ref.offset) + ref.bytes <= h.group_dir_offset)
                           : !ref.bytes,
                "cold Owner ref bounds");
      require(h.low_fence.offset, "cold Owner lower exists");
    }
    require(get<uint16_t>(b, c + 30) == 0 && cfg.compact_split_only && !cfg.prefix_owned &&
                Control::generation(h.reserve_control) > 0,
            "hot flags/generation");
    require(h.index_bytes >= extent_header_bytes(cfg) && h.group_count &&
                h.group_dir_offset >= extent_header_bytes(cfg) &&
                h.group_dir_offset +
                        (h.reserved ? 20 : uint64_t(sizeof(GroupDirEntry)) * h.group_count) <=
                    h.index_bytes &&
                h.base_offset % 8 == 0 && h.allocation_bytes <= 65528 &&
                cfg.fits_capacity(h.index_bytes, h.base_bytes, h.allocation_bytes),
            "hot geometry");
    return h;
  }
  require(b.size() >= 64, "short Tree-Extent header");
  ExtentHeader h;
  h.reserve_control = get<uint64_t>(b, 0);
  h.next_or_redirect = addr_from_raw(get<uint64_t>(b, 8));
  h.base_offset = get<uint32_t>(b, 16);
  h.base_bytes = get<uint32_t>(b, 20);
  h.allocation_bytes = get<uint32_t>(b, 24);
  h.group_count = get<uint32_t>(b, 28);
  h.sealed_reservation_end = get<uint64_t>(b, 32);
  h.low_fence = get<KeyRef>(b, 40);
  h.high_fence = get<KeyRef>(b, 44);
  h.magic = get<uint32_t>(b, 48);
  h.index_bytes = get<uint32_t>(b, 52);
  h.format = get<uint16_t>(b, 56);
  h.reserved = get<uint16_t>(b, 58);
  h.group_dir_offset = get<uint32_t>(b, 60);
  require(h.magic == kWireMagic &&
              h.format == (cfg.delta_ds12 ? (cfg.delta_ds_code_bits == 16 ? kDs16WireVersion
                                                                          : kDs12WireVersion)
                                          : cfg.wire_version()) &&
              (h.reserved == (cfg.prefix_owned ? 1 : 0) ||
               (!cfg.prefix_owned && h.reserved == 2 && std::getenv("DMINDEX_LI_NATIVE") &&
                std::string_view(std::getenv("DMINDEX_LI_NATIVE")) == "1") ||
               (!cfg.prefix_owned && compact_native::flagged(h) && compact_native::enabled())) &&
              (cfg.compact_split_only ? h.allocation_bytes != 0 : h.allocation_bytes == 0),
          "Tree-Extent wire version");
  require(Control::generation(h.reserve_control) > 0, "generation");
  require(
      h.group_count &&
          ((h.reserved == 2 || compact_native::flagged(h))
               ? (h.group_dir_offset >= 64 && uint64_t(h.group_dir_offset) + 20 <= h.index_bytes)
               : (h.group_dir_offset ==
                      (cfg.delta_ds12 ? 64 + ds12::reserved_bytes(cfg.delta_capacity) : 64) &&
                  uint64_t(h.group_dir_offset) + sizeof(GroupDirEntry) * uint64_t(h.group_count) <=
                      h.index_bytes)) &&
          h.index_bytes == h.base_offset && h.base_offset % 8 == 0 &&
          cfg.fits_capacity(h.index_bytes, h.base_bytes, extent_allocation_bytes(h, cfg)) &&
          extent_allocation_bytes(h, cfg) >= cfg.delta_capacity &&
          uint64_t(h.base_offset) + h.base_bytes <= extent_delta_offset(h, cfg) &&
          (!cfg.compact_split_only ||
           uint64_t(h.base_offset) + h.base_bytes == extent_delta_offset(h, cfg)),
      "Tree-Extent index/Base geometry");
  return h;
}
ExtentIndex decode_extent_index(std::span<const uint8_t> bytes, r_addr a,
                                const IndexLayoutConfig &cfg,
                                const std::optional<std::pair<Bound, Bound>> &upper_owner) {
  auto h = decode_extent_header(bytes, cfg);
  require(h.reserved != 2 && !compact_native::flagged(h),
          "encoded wire requires native locator reader");
  require(bytes.size() >= h.index_bytes, "short local index");
  auto b = bytes.first(h.index_bytes); // Pivots may never alias mutable Delta/Base.
  const size_t blob = cfg.cold_owner_hot
                          ? extent_header_bytes(cfg)
                          : h.group_dir_offset + sizeof(GroupDirEntry) * h.group_count;
  ExtentIndex out{cfg.compact_split_only
                      ? ExtentRef::compact(a, Control::generation(h.reserve_control), h.index_bytes,
                                           h.allocation_bytes)
                      : ExtentRef::fixed(a, Control::generation(h.reserve_control), h.index_bytes),
                  decode_bound(b, h.low_fence, blob),
                  decode_bound(b, h.high_fence, blob),
                  {}};
  if (cfg.upper_range_hot) {
    require(upper_owner.has_value(),
            "Owner-free raw decode requires independently verified Upper range");
    out.low = upper_owner->first;
    out.high = upper_owner->second;
  }
  require(!out.low || !out.high || *out.low < *out.high, "local owner bounds");
  out.groups.reserve(h.group_count);
  uint64_t cursor = h.base_offset;
  for (size_t g = 0; g < h.group_count; ++g) {
    auto d = get<GroupDirEntry>(b, h.group_dir_offset + g * sizeof(GroupDirEntry));
    auto pivot = cfg.upper_range_hot ? out.low : decode_bound(b, d.pivot, blob);
    require(g ? pivot && less(out.groups.back().pivot, pivot) : pivot == out.low,
            "local pivot order/owner low");
    require(!pivot || below(*pivot, out.high), "local pivot exceeds owner");
    require(d.payload_offset == cursor && cursor % 8 == 0 && d.payload_bytes % 8 == 0 &&
                bool(d.record_count) == bool(d.payload_bytes) &&
                uint64_t(d.record_count) * 16 <= d.payload_bytes &&
                (d.record_count || (h.group_count == 1 && !h.base_bytes)),
            "local descriptor geometry");
    cursor += d.payload_bytes;
    require(cursor <= uint64_t(h.base_offset) + h.base_bytes, "local descriptor bounds");
    out.groups.push_back({std::move(pivot), d.payload_offset, d.payload_bytes, d.record_count});
  }
  require(cursor == uint64_t(h.base_offset) + h.base_bytes, "local Base coverage");
  return out;
}
} // namespace index_bench::tree_extent
