#pragma once
#include "locator/compact_native.h"
namespace index_bench::tree_extent {
// Convert a freshly built legacy image only. Query buffers never contain this
// temporary image; the final MN layout has no low/high Owner strings or KeyRefs.
inline bool pack_upper_range_image(ExtentImage &image, const IndexLayoutConfig &cfg) {
  require(extent_hot_layout(cfg) && cfg.compact_split_only && !cfg.prefix_owned,
          "Upper-range image mode");
  auto legacy = cfg;
  legacy.upper_range_hot = false;
  legacy.cold_owner_hot = false;
  const auto old = image.header;
  require(old.reserved == 0 || old.reserved == uint16_t(compact_codec::Kind::ShortSep),
          "Upper-range ShortSep/tiny image");
  require(!cfg.delta_ds12 || cfg.delta_ds_code_bits == 16, "Upper-range DS16 only");
  Bytes context;
  const auto prefix = extent_header_bytes(cfg);
  if (cfg.delta_ds12) {
    auto c = ds12::context(old, image.bytes, legacy);
    auto at = ds12::context_offset(old, legacy);
    auto n = ds12::context_bytes(c.n, c.project.prefix.size(), 16);
    context.assign(image.bytes.begin() + at, image.bytes.begin() + at + n);
  }
  Bytes owner;
  KeyRef low{}, high{};
  if (cfg.cold_owner_hot) {
    for (auto pair : {std::pair{old.low_fence, &low}, std::pair{old.high_fence, &high}}) {
      auto ref = pair.first;
      if (ref.offset) {
        require(uint64_t(ref.offset) + ref.bytes <= image.bytes.size() &&
                    prefix + owner.size() + ref.bytes <= 65528,
                "cold Owner copy bounds");
        *pair.second = {uint16_t(prefix + owner.size()), ref.bytes};
        owner.insert(owner.end(), image.bytes.begin() + ref.offset,
                     image.bytes.begin() + ref.offset + ref.bytes);
      }
    }
  }
  const auto directory = prefix + owner.size() + context.size();
  const bool native = compact_native::flagged(old);
  size_t body = sizeof(GroupDirEntry);
  if (native) {
    compact_native::View view(old, image.bytes);
    body = view.anchors + 2 * ((view.n - 1) / 32) - view.frame;
  } // do not copy legacy tail padding and align it twice
  const auto meta = align_up(directory + body, 8),
             allocation = meta + old.base_bytes + cfg.delta_capacity;
  if (!cfg.fits_capacity(meta, old.base_bytes, allocation) || allocation > 65528)
    return false;
  Bytes w(allocation, 0);
  if (cfg.delta_ds12)
    std::copy_n(image.bytes.begin() + 64, extent_ds_reserved_bytes(cfg), w.begin() + 8);
  std::copy(owner.begin(), owner.end(), w.begin() + prefix);
  std::copy(context.begin(), context.end(), w.begin() + prefix + owner.size());
  if (native)
    std::copy_n(image.bytes.begin() + old.group_dir_offset, body, w.begin() + directory);
  else {
    require(old.group_count == 1, "Upper-range only tiny raw fallback");
    auto d = ds12::get<GroupDirEntry>(image.bytes, old.group_dir_offset);
    d.pivot = cfg.cold_owner_hot ? low : KeyRef{};
    d.payload_offset = uint16_t(meta);
    ds12::put(w, directory, d);
  }
  std::copy_n(image.bytes.begin() + old.base_offset, old.base_bytes, w.begin() + meta);
  auto h = old;
  h.low_fence = low;
  h.high_fence = high;
  h.base_offset = h.index_bytes = meta;
  h.group_dir_offset = directory;
  h.allocation_bytes = allocation;
  h.format = cfg.cold_owner_hot
                 ? (cfg.delta_ds12 ? kColdOwnerDs16WireVersion : kColdOwnerWireVersion)
                 : (cfg.delta_ds12 ? kUpperRangeDs16WireVersion : kUpperRangeWireVersion);
  store_extent_header(w, h, cfg);
  image.header = h;
  image.bytes = std::move(w);
  image.index.ref = ExtentRef::compact(image.index.ref.extent_addr,
                                       Control::generation(h.reserve_control), meta, allocation);
  if (!native) {
    require(image.index.groups.size() == 1, "Upper-range tiny expanded directory");
    image.index.groups[0].payload_offset = meta;
  }
  (void)decode_extent_header(image.bytes, cfg);
  return true;
}
} // namespace index_bench::tree_extent
