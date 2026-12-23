#pragma once
#include "routing/range_entry_client.h"
#include <set>
namespace index_bench::tree_extent::full_meta {
struct MnPopulation {
  uint64_t nodes = 0, extents = 0, records = 0, Base_bytes = 0, Delta_bytes = 0,
           extent_allocation_bytes = 0;
};
struct Summary {
  std::array<MnPopulation, 8> mn{};
  uint64_t nodes = 0, extents = 0, records = 0, wire_bytes = 0, source_base_bytes = 0,
           physical_digest = 14695981039346656037ULL, codec_bases = 0, codec_records = 0,
           locator_header = 0, locator_prefix = 0, locator_chars = 0, locator_nav = 0,
           locator_bytes = 0, common_pos = 0, groups = 0, full_groups = 0, partial_tail_groups = 0,
           tail_records = 0, small_meta_bytes = 0, small_bases = 0;
  std::array<uint64_t, 6> group_hist{};
};
inline std::shared_ptr<const TightMetaBlob> reencode(r_addr address, const ExtentHeader &remote,
                                                     const Bytes &source,
                                                     std::span<const uint8_t> base,
                                                     compact_codec::Kind kind) {
  compact_native::View original(remote, source);
  original.validate();
  std::vector<Record> rows;
  for (size_t p = 0; p < base.size();) {
    RecordHeader h{};
    require(base.size() - p >= sizeof(h), "full meta Base record header");
    std::memcpy(&h, base.data() + p, sizeof(h));
    require(valid_record_size(h, base.size() - p), "full meta Base record size");
    auto r = decode_record(base.subspan(p, h.total_bytes));
    require(bool(r), "full meta Base CRC");
    rows.push_back(std::move(*r));
    p += h.total_bytes;
  }
  require(rows.size() == original.n, "full meta record count");
  auto bound = [&](KeyRef k) -> Bound {
    if (!k.offset) {
      require(!k.bytes, "null owner");
      return {};
    }
    require(k.offset >= 64 && size_t(k.offset) + k.bytes <= source.size(), "owner bounds");
    return std::string((const char *)source.data() + k.offset, k.bytes);
  };
  auto low = bound(remote.low_fence), high = bound(remote.high_fence);
  auto owner = sibling_range::canonical_owner(low, high);
  std::vector<std::string> keys;
  for (auto &r : rows)
    keys.push_back(r.key);
  auto blob = compact_codec::build(kind, keys, owner.prefix);
  compact_codec::validate(kind, blob);
  Bytes wire(64, 0);
  auto append = [&](const Bound &b) {
    KeyRef k{};
    if (b) {
      require(wire.size() + b->size() <= 65535, "full meta local owner");
      k = {uint16_t(wire.size()), uint16_t(b->size())};
      wire.insert(wire.end(), b->begin(), b->end());
    }
    return k;
  };
  auto lo = append(low), hi = append(high);
  auto frame = wire.size();
  wire.resize(frame + 8, 0);
  compact_native::field(wire, frame, blob.size(), 4);
  compact_native::field(wire, frame + 4, original.raw_bytes, 2);
  wire.insert(wire.end(), blob.begin(), blob.end());
  const size_t positions = (remote.base_bytes / 8 + 7) / 8 + 2 * ((original.n - 1) / 32);
  require(original.bitmap + positions <= source.size(), "full meta common POS");
  wire.insert(wire.end(), source.begin() + original.bitmap,
              source.begin() + original.bitmap + positions);
  wire.resize(align_up(wire.size(), 8), 0);
  require(wire.size() <= 65535, "full meta local format");
  auto local = remote;
  local.index_bytes = wire.size();
  local.group_dir_offset = frame;
  local.low_fence = lo;
  local.high_fence = hi;
  local.reserved = uint16_t(kind);
  // CN representation geometry only. Physical payload addresses always come
  // from the current remote Extent Header in EntryClient::context/read.
  std::memcpy(wire.data(), &local, 64);
  auto result = std::make_shared<TightMetaBlob>(address, local, std::move(wire));
  result->validate();
  compact_native::View converted(result->geometry, result->wire);
  for (unsigned r = 0; r <= original.n; ++r)
    require(converted.pos(r) == original.pos(r), "full meta unchanged POS");
  for (auto &key : keys) {
    auto q = converted.query(key, owner.prefix);
    auto r = std::lower_bound(keys.begin(), keys.end(), key) - keys.begin();
    require(q.lo <= r && r <= q.hi, "full meta converted member bounds");
  }
  return result;
}
inline task<Summary> populate(Io &io, r_addr root, const IndexLayoutConfig &cfg,
                              DirectMetaCache &cache,
                              std::optional<compact_codec::Kind> representation = {}) {
  require(range_node::enabled(), "full cache range entry only");
  auto physical_cfg = cfg;
  physical_cfg.prefix_owned = false;
  physical_cfg.art_upper = false;
  physical_cfg.art8_mode = 0;
  cache.begin_full_quiescent(200000);
  Summary s;
  uint64_t root_words[2]{};
  co_await io.read(root, root_words, 16, Purpose::Upper);
  require(root_words[0] == 1, "full meta live root");
  using namespace index_bench::range_entry;
  std::vector<RangeWalkEntry> pending{{art8::ChildSlot{root_words[1]}, "", "", {}}};
  std::set<uint64_t> seen;
  while (!pending.empty()) {
    auto frame = std::move(pending.back());
    auto token = frame.token;
    pending.pop_back();
    require(!token.empty() && !token.frozen(), "full meta live token");
    auto address = art8::remote(token.address());
    if (!seen.insert(addr_raw(address)).second)
      continue;
    if (!token.is_leaf()) {
      auto node = co_await index_bench::range_entry::read_node(io, token);
      ++s.nodes;
      ++s.mn.at(address.mem_id).nodes;
      for (auto &e : range_walk_children(frame, node))
        pending.push_back(std::move(e));
      co_await validate_live_node(io, token, node.h);
      continue;
    }
    Bytes wire(token.read_bytes());
    co_await io.read(address, wire.data(), wire.size(), Purpose::Directory);
    auto h = decode_extent_header(wire, physical_cfg);
    for (uint64_t v : {addr_raw(address), uint64_t(h.base_offset), uint64_t(h.base_bytes),
                       uint64_t(h.allocation_bytes), h.reserve_control})
      s.physical_digest = (s.physical_digest ^ v) * 1099511628211ULL;
    require(Control::state(h.reserve_control) == ExtentState::Open, "full meta Open Extent");
    require(h.index_bytes <= wire.size(), "full meta read length");
    wire.resize(h.index_bytes);
    require(!extent_hot_layout(cfg) || !representation ||
                *representation == compact_codec::Kind::ShortSep,
            "Owner-free full cache does not support alternate local representations");
    auto authority = cfg.upper_range_hot
                         ? std::optional<sibling_range::Owner>(
                               sibling_range::canonical_owner(Bound(frame.lower), frame.upper))
                         : std::nullopt;
    std::shared_ptr<const TightMetaBlob> meta = TightMetaBlob::create(
        address, h, std::move(wire), authority, cache.table_epoch(), authority ? 1 : 0);
    meta->validate();
    if (meta->is_compact_native()) {
      compact_native::View v(h, meta->wire);
      s.records += v.n;
      s.mn.at(address.mem_id).records += v.n;
      if (representation && *representation != compact_codec::Kind(h.reserved)) {
        Bytes base(h.base_bytes);
        co_await io.read(address + h.base_offset, base.data(), base.size(), Purpose::Base);
        s.source_base_bytes += base.size();
        meta = reencode(address, h, meta->wire, base, *representation);
      }
    } else
      for (unsigned i = 0; i < h.group_count; ++i) {
        s.records += meta->group(i).record_count;
        s.mn.at(address.mem_id).records += meta->group(i).record_count;
      }
    auto now = co_await tree_group::read_word(io, address);
    require(Control::state(now) == ExtentState::Open &&
                Control::generation(now) == Control::generation(h.reserve_control),
            "full meta stable source generation");
    if (meta->is_compact_native() &&
        (meta->geometry.reserved == uint16_t(compact_codec::Kind::ShortSep) ||
         meta->geometry.reserved == uint16_t(compact_codec::Kind::FixedRankShortSep5))) {
      compact_native::View v(meta->geometry, meta->wire);
      unsigned G = meta->geometry.reserved == uint16_t(compact_codec::Kind::ShortSep) ? 1 : 5,
               M = compact_native::word(v.blob, 4, 2), C = compact_native::word(v.blob, 6, 2),
               nav = (G == 5 && M == 1) ? 0 : 2 * M;
      require(M == (v.n + G - 1) / G && v.blob.size() >= 12 + C + nav, "fixed pair space geometry");
      ++s.codec_bases;
      s.codec_records += v.n;
      s.locator_header += 12;
      s.locator_prefix += C;
      s.locator_nav += nav;
      s.locator_chars += v.blob.size() - 12 - C - nav;
      s.locator_bytes += v.blob.size();
      s.common_pos += (meta->geometry.base_bytes / 8 + 7) / 8 + 2 * ((v.n - 1) / 32);
      s.groups += M;
      s.full_groups += v.n / G;
      s.partial_tail_groups += bool(v.n % G);
      s.tail_records += (v.n - 1) % G + 1;
      s.group_hist[G] += v.n / G;
      if (v.n % G)
        ++s.group_hist[v.n % G];
    } else if (!meta->is_compact_native()) {
      ++s.small_bases;
      s.small_meta_bytes += meta->wire.size();
    }
    auto &mn = s.mn.at(address.mem_id);
    ++mn.extents;
    mn.Base_bytes += h.base_bytes;
    mn.Delta_bytes += extent_tail(h);
    mn.extent_allocation_bytes += h.allocation_bytes;
    s.wire_bytes += meta->wire.size();
    ++s.extents;
    cache.publish(std::move(meta));
  }
  uint64_t end[2]{};
  co_await io.read(root, end, 16, Purpose::Upper);
  require(end[0] == root_words[0] && end[1] == root_words[1], "full meta root unchanged");
  cache.seal_full_quiescent();
  require(cache.full_size() == s.extents, "full cache all Extents admitted");
  co_return s;
}
} // namespace index_bench::tree_extent::full_meta
