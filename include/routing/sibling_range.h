#pragma once
#include "extent/tree_extent_wire.h"
#include "owner_range.h"
#include "locator/li_native.h"
#include "locator/compact_native.h"
#include "delta/delta_ds12.h"
#include "upper_range_layout.h"
#include <functional>
#include "art8_build.h"
#include "art8_route.h"
#include <algorithm>
namespace index_bench::tree_extent::sibling_range {
inline bool enabled() {
  static const bool value = [] {
    const char *p = std::getenv("DMINDEX_SIBLING_RANGE");
    return p && std::string_view(p) == "1";
  }();
  return value;
}
// Version-0 prototype: actual existing low/high-fence wire, full Group pivots.
// Compact prefix/range compression is deliberately not mixed into this gate.
inline std::optional<ExtentImage> encode(std::span<const Record> rows, const Owner &o, r_addr a,
                                         uint32_t gen, IndexLayoutConfig cfg) {
  o.validate();
  for (auto &r : rows)
    require(o.contains(r.key), "record outside sibling owner");
  cfg.prefix_owned = false;
  cfg.art_upper = false;
  cfg.art8_mode = 0;
  const bool hot = extent_hot_layout(cfg), cold = cfg.cold_owner_hot;
  cfg.upper_range_hot = false;
  cfg.cold_owner_hot = false;
  auto plain = cfg;
  plain.delta_ds12 = false;
  auto image = encode_extent(rows, o.lower(), o.upper(), a, {}, gen, plain);
  if (image && cfg.compact_split_only) {
    auto canonical = canonical_owner(o);
    if (compact_native::enabled())
      compact_native::compact(*image, rows, canonical.prefix);
    else if (li_native::enabled())
      li_native::compact(*image, rows, canonical.prefix);
  }
  if (image && cfg.delta_ds12)
    ds12::attach(*image, rows, o.lower(), o.upper(), cfg);
  if (image && hot) {
    cfg.upper_range_hot = !cold;
    cfg.cold_owner_hot = cold;
    if (!pack_upper_range_image(*image, cfg))
      return {};
  }
  return image;
}
inline std::vector<art8::BuildLeaf> aliases(const Owner &o, art8::ChildSlot leaf) {
  o.validate();
  std::vector<art8::BuildLeaf> out;
  auto path = [&](std::string_view key, bool exact) {
    auto s = art8::encode_key(key);
    if (!exact)
      s.pop_back();
    return s;
  };
  if (o.whole || o.exact)
    out.push_back({path(o.prefix, o.exact), leaf});
  else
    for (unsigned c = o.lo; c < o.hi; ++c)
      out.push_back({path(o.prefix + char(c), false), leaf});
  return out;
}
// Exact size of the existing full-key wire, without serialization/CRC.
// plan() already validates ownership and ordering; final encode still validates.
template <class Row>
inline bool fits_wire_rows(std::span<const Row> rows, const Owner &o,
                           const IndexLayoutConfig &cfg) {
  const size_t groups =
      std::max<size_t>(1, (rows.size() + cfg.group_target_records - 1) / cfg.group_target_records);
  auto lo = o.lower(), hi = o.upper();
  uint64_t key_bytes = (lo ? lo->size() : 0) + (hi ? hi->size() : 0);
  for (size_t g = 1; g < groups; ++g)
    key_bytes += rows[g * cfg.group_target_records].key.size();
  uint64_t base = align_up(64 + groups * sizeof(GroupDirEntry) + key_bytes, 8), payload = 0;
  for (auto &r : rows)
    payload += align_up(sizeof(RecordHeader) + r.key.size() + r.value.size(), 8);
  if (cfg.delta_ds12)
    base += ds12::extra_bytes(rows, lo, hi, cfg);
  uint64_t allocation =
      cfg.compact_split_only ? base + payload + cfg.delta_capacity : cfg.extent_bytes;
  return groups <= UINT16_MAX && cfg.fits_capacity(base, payload, allocation);
}
inline bool fits_wire(std::span<const Record> rows, const Owner &o, const IndexLayoutConfig &cfg) {
  return fits_wire_rows(rows, o, cfg);
}
struct Part {
  Owner owner;
  size_t begin, end;
};
// Only materialized after the first failed fit (a split). Ordinary rebuilds
// keep the original single linear fit. All later G1 subrange fits are O(1).
struct WirePlanSums {
  std::vector<uint64_t> payload, keys;
  template <class Row> explicit WirePlanSums(std::span<const Row> rows) {
    payload.reserve(rows.size() + 1);
    keys.reserve(rows.size() + 1);
    payload.push_back(0);
    keys.push_back(0);
    for (auto &r : rows) {
      payload.push_back(payload.back() +
                        align_up(sizeof(RecordHeader) + r.key.size() + r.value.size(), 8));
      keys.push_back(keys.back() + r.key.size());
    }
  }
  bool fits(size_t b, size_t e, const Owner &o, const IndexLayoutConfig &cfg) const {
    require(cfg.group_target_records == 1 && b < e && e < payload.size(), "G1 planning sums range");
    auto lo = o.lower(), hi = o.upper();
    uint64_t key_bytes = (lo ? lo->size() : 0) + (hi ? hi->size() : 0) + keys[e] - keys[b + 1];
    uint64_t groups = e - b, base = align_up(64 + groups * sizeof(GroupDirEntry) + key_bytes, 8),
             bytes = payload[e] - payload[b];
    if (cfg.delta_ds12) {
      auto c = ds12::projection(lo, hi, cfg.delta_ds_code_bits);
      base += ds12::reserved_bytes(cfg.delta_capacity) +
              ds12::context_bytes(groups, c.prefix.size(), cfg.delta_ds_code_bits);
    }
    uint64_t allocation =
        cfg.compact_split_only ? base + bytes + cfg.delta_capacity : cfg.extent_bytes;
    return groups <= UINT16_MAX && cfg.fits_capacity(base, bytes, allocation);
  }
};
template <class Row>
inline std::vector<Part> plan_rows(std::span<const Row> rows, const Owner &root, r_addr address,
                                   uint32_t gen, const IndexLayoutConfig &cfg) {
  require(!rows.empty(), "empty partition input");
  auto root_low = root.lower(), root_high = root.upper();
  require((!root_low || rows.front().key >= *root_low) &&
              (!root_high || rows.back().key < *root_high),
          "ordered owner endpoints");
  for (size_t i = 1; i < rows.size(); ++i)
    require(rows[i - 1].key < rows[i].key, "ordered owner records");
  std::vector<Part> out;
  if (fits_wire_rows(rows, root, cfg)) {
    out.push_back({root, 0, rows.size()});
    return out;
  }
  std::optional<WirePlanSums> sums;
  if (cfg.group_target_records == 1)
    sums.emplace(rows);
  auto fits = [&](size_t b, size_t e, const Owner &o) {
    return sums ? sums->fits(b, e, o, cfg) : fits_wire_rows(rows.subspan(b, e - b), o, cfg);
  };
  std::function<void(size_t, size_t, Owner)> split = [&](size_t b, size_t e, Owner owner) {
    if (fits(b, e, owner)) {
      out.push_back({std::move(owner), b, e});
      return;
    }
    require(!owner.exact && e - b > 1, "single record cannot fit");
    size_t depth = owner.prefix.size();
    if (rows[b].key == owner.prefix) {
      Owner exact{owner.prefix, 0, 256, true, false};
      require(fits(b, b + 1, exact), "EOS fit");
      out.push_back({exact, b, b + 1});
      ++b;
    }
    size_t start = b, stop = b;
    int first = -1, last = -1;
    auto flush = [&] {
      if (first >= 0) {
        out.push_back(
            {Owner{owner.prefix, uint16_t(first), uint16_t(last + 1), false, false}, start, stop});
        first = last = -1;
      }
    };
    while (b < e) {
      require(rows[b].key.size() > depth, "short range key");
      int label = uint8_t(rows[b].key[depth]);
      size_t j = b + 1;
      while (j < e && rows[j].key.size() > depth && uint8_t(rows[j].key[depth]) == label)
        ++j;
      Owner child{owner.prefix + char(label), 0, 256, false, true};
      if (!fits(b, j, child)) {
        flush();
        split(b, j, child);
      } else {
        Owner candidate{owner.prefix, uint16_t(first < 0 ? label : first), uint16_t(label + 1),
                        false, false};
        if (first >= 0 && !fits(start, j, candidate))
          flush();
        if (first < 0) {
          start = b;
          first = label;
        }
        stop = j;
        last = label;
        Owner singleton{owner.prefix, uint16_t(first), uint16_t(last + 1), false, false};
        require(fits(start, stop, singleton), "packed range overflow");
      }
      b = j;
    }
    flush();
  };
  split(0, rows.size(), root);
  return out;
}
inline std::vector<Part> plan(std::span<const Record> rows, const Owner &o, r_addr a, uint32_t g,
                              const IndexLayoutConfig &cfg) {
  return plan_rows(rows, o, a, g, cfg);
}

} // namespace index_bench::tree_extent::sibling_range
