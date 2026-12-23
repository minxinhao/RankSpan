#pragma once
#include "delta/delta_ds12_control.h"
#include "storage/tree_group_io.h"

// Separate layout; the original Tree-Group code and binaries remain valid.
namespace index_bench::tree_extent {
using tree_group::add;
using tree_group::addr_from_raw;
using tree_group::addr_raw;
using tree_group::address;
using tree_group::align_up;
using tree_group::AllocationKind;
using tree_group::AllocationRecord;
using tree_group::ArenaRegion;
using tree_group::at_or_after;
using tree_group::below;
using tree_group::Bound;
using tree_group::Bytes;
using tree_group::Control;
using tree_group::decode_bound;
using tree_group::decode_record;
using tree_group::encode_record;
using tree_group::ExtentState;
using tree_group::Io;
using tree_group::IoCounters;
using tree_group::IoStats;
using tree_group::KeyRef;
using tree_group::less;
using tree_group::NativeIo;
using tree_group::next_upper_version;
using tree_group::Purpose;
using tree_group::read_word;
using tree_group::ReadRequest;
using tree_group::Record;
using tree_group::RecordHeader;
using tree_group::require;
using tree_group::SourceArena;
using tree_group::valid_record_size;
using tree_group::write_word;

inline constexpr uint32_t kWireMagic = 0x32584554; // "TEX2", little endian
inline constexpr uint16_t kWireVersion = 2;
inline constexpr uint16_t kCompactWireVersion = 3;
inline constexpr uint16_t kDs12WireVersion = 4;
inline constexpr uint16_t kDs16WireVersion = 5;
inline constexpr uint16_t kUpperRangeWireVersion = 6, kUpperRangeDs16WireVersion = 7;
inline constexpr uint16_t kColdOwnerWireVersion = 8, kColdOwnerDs16WireVersion = 9;
struct IndexLayoutConfig : tree_group::IndexLayoutConfig {
  IndexLayoutConfig() { format_version = kWireVersion; }
  uint32_t base_capacity_bytes = 0; // 0 keeps legacy total-Extent capacity semantics.
  bool fits_capacity(uint64_t meta, uint64_t payload, uint64_t allocation) const {
    if (base_capacity_bytes)
      return payload <= base_capacity_bytes && meta <= 32760 && allocation <= 65528 &&
             allocation == meta + payload + delta_capacity;
    return meta + payload <= extent_bytes - delta_capacity && allocation <= extent_bytes &&
           allocation <= UINT16_MAX * 8ULL;
  }
  bool prefix_direct_open = false;
  uint8_t art8_mode = 0;     // 0 legacy, 1 Locked, 2 EntryFreeze
  bool prefix_owned = false; // wire reserved flag 1: owner prefix comes from Upper
  bool art_prefix_cache = true;
  bool art_upper = false; // ART owner-route backend; Extent wire unchanged.
  bool compact_split_only = false;
  bool cold_owner_hot = false;  // explicit cold-owner-hot-v1, independent of Owner-free wire
  bool upper_range_hot = false; // explicit Owner-free control8/DS/cold32 wire; legacy stays default
  bool delta_ds12 = false;      // explicit remote DS Extent format; legacy unchanged
  uint8_t delta_ds_code_bits = 12;
  // Controlled policy ablation: keep the compact v3 wire/allocation geometry,
  // but replace one Extent while the exact rebuilt image remains <= Emax.
  // Only split when the merged image no longer fits.
  bool compact_allow_rebuild = false;
  uint16_t wire_version() const { return compact_split_only ? kCompactWireVersion : kWireVersion; }
  void validate() const;
};
struct ExtentRef {
  r_addr extent_addr{};
  uint32_t generation = 0, encoded_layout = 0;
  static constexpr uint32_t kCompactMask = 0x80000000U;
  static constexpr uint32_t kIndexMask = 0x00007fffU;
  static constexpr uint32_t kAllocationShift = 15;
  static constexpr uint32_t kAllocationUnit = 8;
  static ExtentRef fixed(r_addr addr, uint32_t gen, uint32_t index_bytes) {
    require(index_bytes && index_bytes <= kIndexMask, "fixed ExtentRef index bytes");
    return {addr, gen, index_bytes};
  }
  static ExtentRef compact(r_addr addr, uint32_t gen, uint32_t index_bytes,
                           uint32_t allocation_bytes) {
    require(index_bytes && index_bytes <= kIndexMask && index_bytes % 8 == 0 &&
                allocation_bytes >= index_bytes && allocation_bytes % 8 == 0 &&
                allocation_bytes / kAllocationUnit <= UINT16_MAX,
            "compact ExtentRef geometry");
    return {addr, gen,
            kCompactMask | (allocation_bytes / kAllocationUnit << kAllocationShift) | index_bytes};
  }
  bool is_compact() const { return encoded_layout & kCompactMask; }
  uint32_t index_bytes() const {
    return is_compact() ? encoded_layout & kIndexMask : encoded_layout;
  }
  uint32_t allocation_bytes(uint32_t fixed_bytes) const {
    return is_compact() ? ((encoded_layout >> kAllocationShift) & UINT16_MAX) * kAllocationUnit
                        : fixed_bytes;
  }
  bool operator==(const ExtentRef &) const = default;
};
struct UpperPageHeader {
  uint64_t version_lock = 0;
  r_addr right_sibling{};
  KeyRef high_fence{};
  uint16_t entry_count = 0;
  uint8_t level = 0, boundary_bits = 0;
  uint32_t magic = kWireMagic;
  uint16_t format = kWireVersion, reserved = 0;
};
struct TerminalSlot {
  KeyRef pivot{};
  ExtentRef ref{};
};
struct InternalSlot {
  KeyRef pivot{};
  r_addr child{};
};
struct ExtentHeader {
  uint64_t reserve_control = 0;
  r_addr next_or_redirect{};
  uint32_t base_offset = 0, base_bytes = 0;
  // v2 requires zero. v3 stores this compact object's exact allocation bytes.
  uint32_t allocation_bytes = 0, group_count = 0;
  uint64_t sealed_reservation_end = UINT64_MAX;
  KeyRef low_fence{}, high_fence{};
  uint32_t magic = kWireMagic, index_bytes = 0;
  uint16_t format = kWireVersion, reserved = 0;
  uint32_t group_dir_offset = 0;
};
struct GroupDirEntry {
  KeyRef pivot{};
  uint16_t payload_offset = 0, payload_bytes = 0, record_count = 0;
};
struct LocalGroup {
  Bound pivot;
  uint16_t payload_offset = 0, payload_bytes = 0, record_count = 0;
};
struct UpperEntry {
  Bound pivot;
  ExtentRef ref;
  r_addr child{};
};
struct UpperImage {
  uint64_t version_lock = 0;
  uint8_t level = 0;
  Bound high;
  r_addr right{};
  std::vector<UpperEntry> entries;
};
// Immutable data only: never retain the live reservation tail/state or next.
struct ExtentIndex {
  ExtentRef ref;
  Bound low, high;
  std::vector<LocalGroup> groups;
  size_t predecessor(std::string_view key) const;
};
struct ExtentImage {
  Bytes bytes;
  ExtentHeader header;
  ExtentIndex index;
  uint64_t ds_build_ns = 0; // construction/reset wall; never serialized
};
static_assert(sizeof(ExtentRef) == 16 && offsetof(ExtentRef, generation) == 8);
static_assert(sizeof(UpperPageHeader) == 32 && sizeof(TerminalSlot) == 24);
static_assert(sizeof(InternalSlot) == 16);
static_assert(sizeof(ExtentHeader) == 64 && offsetof(ExtentHeader, sealed_reservation_end) == 32 &&
              offsetof(ExtentHeader, allocation_bytes) == 24);
static_assert(sizeof(GroupDirEntry) == 10 && alignof(GroupDirEntry) == 2);
std::optional<Bytes> encode_upper(const UpperImage &, uint32_t page_bytes);
UpperImage decode_upper(std::span<const uint8_t>, uint32_t page_bytes);
std::optional<ExtentImage> encode_extent(std::span<const Record>, const Bound &, const Bound &,
                                         r_addr self, r_addr next, uint32_t generation,
                                         const IndexLayoutConfig &);
std::optional<ExtentImage> encode_prefix_extent(std::span<const Record>,
                                                std::string_view owner_prefix, bool exact_owner,
                                                r_addr self, uint32_t generation,
                                                const IndexLayoutConfig &);
ExtentHeader decode_extent_header(std::span<const uint8_t>, const IndexLayoutConfig &);
ExtentIndex decode_extent_index(std::span<const uint8_t>, r_addr, const IndexLayoutConfig &,
                                const std::optional<std::pair<Bound, Bound>> &upper_owner = {});
inline bool extent_upper_range_hot(const ExtentHeader &h) {
  return h.format == kUpperRangeWireVersion || h.format == kUpperRangeDs16WireVersion;
}
inline bool extent_cold_owner(const ExtentHeader &h) {
  return h.format == kColdOwnerWireVersion || h.format == kColdOwnerDs16WireVersion;
}
inline bool extent_hot_layout(const ExtentHeader &h) {
  return extent_upper_range_hot(h) || extent_cold_owner(h);
}
inline bool extent_hot_layout(const IndexLayoutConfig &cfg) {
  return cfg.upper_range_hot || cfg.cold_owner_hot;
}
inline uint32_t extent_fixed_header_bytes(const ExtentHeader &h) {
  return extent_cold_owner(h) ? 48 : extent_upper_range_hot(h) ? 40 : 64;
}
inline uint32_t extent_ds_reserved_bytes(const IndexLayoutConfig &cfg) {
  return cfg.delta_ds12
             ? uint32_t(
                   align_up(uint64_t(cfg.delta_capacity / ds12::Control::kMinRecordBytes) * 4, 64))
             : 0;
}
inline uint32_t extent_ds_offset(const IndexLayoutConfig &cfg) {
  return extent_hot_layout(cfg) ? 8 : 64;
}
inline uint32_t extent_header_bytes(const IndexLayoutConfig &cfg) {
  return extent_hot_layout(cfg) ? (cfg.cold_owner_hot ? 48 : 40) + extent_ds_reserved_bytes(cfg)
                                : 64;
}
inline uint32_t extent_cold_offset(const IndexLayoutConfig &cfg) {
  require(extent_hot_layout(cfg), "cold header mode");
  return 8 + extent_ds_reserved_bytes(cfg);
}
inline uint32_t extent_redirect_offset(const IndexLayoutConfig &cfg) {
  return extent_hot_layout(cfg) ? extent_cold_offset(cfg) : 8;
}
inline uint32_t extent_sealed_end_offset(const IndexLayoutConfig &cfg) {
  return extent_hot_layout(cfg) ? extent_cold_offset(cfg) + 8 : 32;
}
void store_extent_header(Bytes &, const ExtentHeader &, const IndexLayoutConfig &);
inline bool extent_has_ds12(const ExtentHeader &h) {
  return h.format == kDs12WireVersion || h.format == kDs16WireVersion ||
         h.format == kUpperRangeDs16WireVersion || h.format == kColdOwnerDs16WireVersion;
}
inline unsigned extent_ds_code_bits(const ExtentHeader &h) {
  require(extent_has_ds12(h), "DS wire format");
  return h.format == kDs16WireVersion || h.format == kUpperRangeDs16WireVersion ||
                 h.format == kColdOwnerDs16WireVersion
             ? 16
             : 12;
}
inline uint32_t extent_tail(const ExtentHeader &h) {
  return extent_has_ds12(h) ? ds12::Control::tail(h.reserve_control)
                            : Control::tail(h.reserve_control);
}
inline uint32_t extent_control_tail(const IndexLayoutConfig &cfg, uint64_t w) {
  return cfg.delta_ds12 ? ds12::Control::tail(w) : Control::tail(w);
}
inline uint64_t extent_control_make(const IndexLayoutConfig &cfg, uint32_t gen, ExtentState state,
                                    uint32_t tail = 0, uint32_t count = 0) {
  return cfg.delta_ds12 ? ds12::Control::make(gen, state, tail, count)
                        : Control::make(gen, state, tail);
}
inline bool extent_accepts(const IndexLayoutConfig &cfg, uint64_t w, uint32_t gen, uint32_t bytes) {
  return cfg.delta_ds12 ? ds12::Control::accepts(w, gen, bytes, cfg.delta_capacity)
                        : Control::accepts(w, gen, bytes, cfg.delta_capacity);
}
inline bool extent_first_overflow(const IndexLayoutConfig &cfg, uint64_t w, uint32_t gen,
                                  uint32_t bytes) {
  return cfg.delta_ds12 ? ds12::Control::first_overflow(w, gen, bytes, cfg.delta_capacity)
                        : Control::first_overflow(w, gen, bytes, cfg.delta_capacity);
}
inline uint32_t extent_allocation_bytes(const ExtentHeader &h, const IndexLayoutConfig &cfg) {
  return cfg.compact_split_only ? h.allocation_bytes : cfg.extent_bytes;
}
inline uint32_t extent_delta_offset(const ExtentHeader &h, const IndexLayoutConfig &cfg) {
  return extent_allocation_bytes(h, cfg) - cfg.delta_capacity;
}
} // namespace index_bench::tree_extent
