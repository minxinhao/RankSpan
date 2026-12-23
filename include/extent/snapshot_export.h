#pragma once
#include "routing/sibling_range.h"
#include "extent/direct_meta_cache.h"
#include <filesystem>
#include <fstream>
#include <iostream>
#include <set>

namespace index_bench::tree_extent {
// Untimed, post-join snapshot. AXE1/AXW1 retain the existing reader contract;
// APO1 adds actual record boundaries and authoritative owner/range metadata.
class SnapshotExport {
  std::string path_;
  std::ofstream keys_, wire_, pos_;
  uint64_t extents_ = 0, records_ = 0, nodes_ = 0, bytes_ = 0, delta_records_ = 0;
  std::set<uint64_t> addresses_, upper_;
  static void u(std::ostream &s, uint64_t x, unsigned n) {
    for (unsigned i = 0; i < n; ++i)
      s.put(char(x >> (8 * i)));
  }
  static void str(std::ostream &s, std::string_view x) {
    require(x.size() <= UINT32_MAX, "snapshot string bound");
    u(s, x.size(), 4);
    s.write(x.data(), x.size());
  }
  static Bound bound(std::span<const uint8_t> b, KeyRef x, uint32_t end, uint32_t begin = 64) {
    if (!x.offset) {
      require(!x.bytes, "snapshot null bound");
      return {};
    }
    require(x.offset >= begin && uint64_t(x.offset) + x.bytes <= end, "snapshot owner bound");
    return std::string(reinterpret_cast<const char *>(b.data() + x.offset), x.bytes);
  }

public:
  explicit SnapshotExport(std::string path, std::span<const uint64_t, 2> root)
      : path_(std::move(path)) {
    if (path_.empty())
      return;
    for (auto suffix : {"", ".wire", ".pos"})
      require(!std::filesystem::exists(path_ + suffix), "snapshot destination already exists");
    keys_.open(path_ + ".partial", std::ios::binary);
    wire_.open(path_ + ".wire.partial", std::ios::binary);
    pos_.open(path_ + ".pos.partial", std::ios::binary);
    require(bool(keys_) && bool(wire_) && bool(pos_), "snapshot open");
    keys_.write("AXE1", 4);
    wire_.write("AXW1", 4);
    pos_.write("APO1", 4);
    wire_.write(reinterpret_cast<const char *>(root.data()), 16);
  }
  bool enabled() const { return !path_.empty(); }
  void node(r_addr address, std::span<const uint8_t> bytes) {
    if (!enabled())
      return;
    require(upper_.insert(addr_raw(address)).second, "snapshot repeated Upper node");
    u(wire_, 2, 1);
    u(wire_, addr_raw(address), 8);
    u(wire_, bytes.size(), 4);
    wire_.write(reinterpret_cast<const char *>(bytes.data()), bytes.size());
    ++nodes_;
    bytes_ += bytes.size();
    require(bool(wire_), "snapshot Upper write");
  }
  void extent(r_addr address, uint64_t token, const ExtentHeader &h, std::span<const uint8_t> bytes,
              const IndexLayoutConfig &cfg,
              const std::optional<std::pair<Bound, Bound>> &upper_owner = {}) {
    if (!enabled())
      return;
    require(addresses_.insert(addr_raw(address)).second, "snapshot repeated Extent");
    require(bytes.size() == extent_allocation_bytes(h, cfg) &&
                Control::state(h.reserve_control) == ExtentState::Open,
            "snapshot stable OPEN allocation");
    const auto h2 = decode_extent_header(bytes, cfg);
    require(h2.reserve_control == h.reserve_control && h2.base_bytes == h.base_bytes &&
                h2.index_bytes == h.index_bytes,
            "snapshot stable Header");
    const uint32_t owner_end =
        compact_native::flagged(h) || h.reserved == 2 ? h.group_dir_offset : h.index_bytes;
    auto low = bound(bytes, h.low_fence, owner_end, extent_cold_owner(h) ? 48 : 64),
         high = bound(bytes, h.high_fence, owner_end, extent_cold_owner(h) ? 48 : 64);
    if (cfg.upper_range_hot) {
      require(upper_owner.has_value(), "Owner-free snapshot requires complete Upper range");
      low = upper_owner->first;
      high = upper_owner->second;
    }
    auto owner = sibling_range::canonical_owner(low, high);
    owner.validate();
    std::vector<std::string> keys;
    std::vector<uint32_t> offsets{0};
    auto parse = [&](uint32_t begin, uint32_t size, bool base) {
      require(uint64_t(begin) + size <= bytes.size(), "snapshot payload bound");
      unsigned count = 0;
      for (uint32_t p = 0; p < size;) {
        require(size - p >= sizeof(RecordHeader), "snapshot record Header");
        RecordHeader rh{};
        std::memcpy(&rh, bytes.data() + begin + p, sizeof(rh));
        require(valid_record_size(rh, size - p), "snapshot record size");
        auto record = decode_record(bytes.subspan(begin + p, rh.total_bytes));
        require(bool(record) && owner.contains(record->key), "snapshot record CRC/owner");
        if (base) {
          require(std::string_view(record->key).starts_with(owner.prefix),
                  "snapshot canonical prefix");
          require(keys.empty() || keys.back() < record->key, "snapshot Base order");
          keys.push_back(record->key);
          offsets.push_back(p + rh.total_bytes);
        }
        p += rh.total_bytes;
        ++count;
      }
      return count;
    };
    auto n = parse(h.base_offset, h.base_bytes, true);
    auto tail = extent_tail(h);
    require(tail <= cfg.delta_capacity, "snapshot Delta capacity");
    auto dn = parse(extent_delta_offset(h, cfg), tail, false);
    if (compact_native::flagged(h)) {
      compact_native::View v(h, bytes);
      v.validate();
      require(v.n == n, "snapshot compact N");
      for (unsigned i = 0; i <= n; ++i)
        require(v.pos(i) == offsets[i], "snapshot compact POS");
    } else if (h.reserved == 2) {
      li_native::View v(h, bytes);
      v.validate();
      require(v.n == n, "snapshot LI N");
      for (unsigned i = 0; i <= n; ++i)
        require(v.pos(i) == offsets[i], "snapshot LI POS");
    } else {
      auto idx = decode_extent_index(bytes, address, cfg);
      unsigned total = 0;
      for (auto &g : idx.groups)
        total += g.record_count;
      require(total == n, "snapshot Raw N");
    }
    u(keys_, 1, 1);
    u(keys_, addr_raw(address), 8);
    u(keys_, h.index_bytes, 4);
    u(keys_, h.base_bytes, 4);
    u(keys_, h.group_count, 4);
    str(keys_, owner.prefix);
    u(keys_, bool(low), 1);
    if (low)
      str(keys_, *low);
    u(keys_, bool(high), 1);
    if (high)
      str(keys_, *high);
    u(keys_, n, 4);
    for (auto &key : keys)
      str(keys_, key);
    u(wire_, 1, 1);
    u(wire_, addr_raw(address), 8);
    u(wire_, bytes.size(), 4);
    wire_.write(reinterpret_cast<const char *>(bytes.data()), bytes.size());
    // APO1 per-Extent fields; all integers are little-endian.
    u(pos_, 1, 1);
    u(pos_, addr_raw(address), 8);
    u(pos_, token, 8);
    u(pos_, address.mem_id, 1);
    u(pos_, address.p_addr, 8);
    u(pos_, h.reserve_control, 8);
    for (auto v : {h.base_offset, h.base_bytes, cfg.base_capacity_bytes, h.index_bytes,
                   uint32_t(bytes.size()), uint32_t(tail), uint32_t(dn)})
      u(pos_, v, 4);
    u(pos_, owner.lo, 2);
    u(pos_, owner.hi, 2);
    u(pos_, owner.exact, 1);
    u(pos_, owner.whole, 1);
    u(pos_, n, 4);
    for (auto p : offsets)
      u(pos_, p, 4);
    ++extents_;
    records_ += n;
    delta_records_ += dn;
    bytes_ += bytes.size();
    require(bool(keys_) && bool(wire_) && bool(pos_), "snapshot Extent write");
  }
  void finish(uint64_t expected_extents) {
    if (!enabled())
      return;
    require(extents_ == expected_extents, "snapshot global coverage");
    u(keys_, 0, 1);
    u(keys_, extents_, 8);
    u(keys_, records_, 8);
    u(wire_, 0, 1);
    u(wire_, extents_, 8);
    u(wire_, nodes_, 8);
    u(wire_, bytes_, 8);
    u(pos_, 0, 1);
    u(pos_, extents_, 8);
    u(pos_, records_, 8);
    u(pos_, delta_records_, 8);
    keys_.flush();
    wire_.flush();
    pos_.flush();
    require(bool(keys_) && bool(wire_) && bool(pos_), "snapshot flush");
    keys_.close();
    wire_.close();
    pos_.close();
    for (auto suffix : {"", ".wire", ".pos"})
      std::filesystem::rename(path_ + suffix + ".partial", path_ + suffix);
    std::cout << "ac_export_complete status=PASS extents=" << extents_
              << " base_records=" << records_ << " delta_records=" << delta_records_
              << " all_unique_extents=1 real_POS=1 canonical_owner=1 timed=0\n";
    std::cout << "wire_snapshot_complete status=PASS extents=" << extents_
              << " upper_nodes=" << nodes_ << " bytes=" << bytes_ << "\n";
  }
};
} // namespace index_bench::tree_extent
