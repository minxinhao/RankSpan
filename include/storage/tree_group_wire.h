#pragma once
#include "rdma/r_addr.h"
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace index_bench::tree_group {
using Bytes = std::vector<uint8_t>;
using Bound =
    std::optional<std::string>; // null = -infinity for low, +infinity for high
inline void require(bool v, const char *why) {
  if (!v)
    throw std::runtime_error(why);
}
inline uint64_t align_up(uint64_t n, uint64_t a) {
  require(a && std::has_single_bit(a) && n <= UINT64_MAX - (a - 1),
          "alignment overflow");
  return (n + a - 1) & ~(a - 1);
}
inline uint64_t addr_raw(r_addr a) {
  return (uint64_t(a.p_addr) << 8) | a.mem_id;
}
inline r_addr addr_from_raw(uint64_t v) { return r_addr(v & 255, v >> 8); }
inline r_addr address(uint64_t mn, uint64_t p) {
  require(mn <= 255 && p < (1ULL << 56), "remote address overflow");
  return r_addr(mn, p);
}
inline r_addr add(r_addr a, uint64_t n) {
  require(n <= (1ULL << 56) - 1 - a.p_addr, "remote address addition overflow");
  return address(a.mem_id, a.p_addr + n);
}
inline bool less(const Bound &a, const Bound &b) {
  return !a ? bool(b) : (b && *a < *b);
}
inline bool at_or_after(std::string_view key, const Bound &low) {
  return !low || key >= *low;
}
inline bool below(std::string_view key, const Bound &high) {
  return !high || key < *high;
}

struct IndexLayoutConfig {
  uint32_t extent_bytes = 16384, delta_capacity = 4096, upper_page_bytes = 4096;
  uint32_t group_target_records = 5, record_alignment = 8, format_version = 1;
  uint32_t max_key_bytes = 400;
  void validate() const;
};
struct GroupDesc {
  r_addr group_addr{};
  uint32_t generation = 0;
  uint16_t payload_bytes = 0, record_count = 0;
  bool operator==(const GroupDesc &b) const {
    return group_addr == b.group_addr && generation == b.generation &&
           payload_bytes == b.payload_bytes && record_count == b.record_count;
  }
};
struct KeyRef {
  uint16_t offset = 0, bytes = 0;
};
struct UpperPageHeader {
  uint64_t version_lock = 0;
  r_addr right_sibling{};
  KeyRef high_fence{};
  uint16_t entry_count = 0;
  uint8_t level = 0, boundary_bits = 0;
};
struct TerminalSlot {
  KeyRef pivot{};
  GroupDesc desc{};
};
struct InternalSlot {
  KeyRef pivot{};
  r_addr child{};
};
struct ExtentHeader {
  uint64_t reserve_control = 0;
  r_addr next_or_redirect{};
  uint32_t base_offset = 0, base_bytes = 0, group_dir_offset = 0,
           group_count = 0;
  uint64_t sealed_reservation_end =
      UINT64_MAX; // T, NOT a completed-tail counter
  KeyRef low_fence{}, high_fence{};
};
struct GroupDirEntry {
  uint16_t payload_offset = 0, payload_bytes = 0, record_count = 0;
};
struct RecordHeader {
  uint32_t total_bytes = 0;
  uint16_t key_len = 0, value_len = 0;
  uint32_t crc32c = 0;
};
static_assert(sizeof(r_addr) == 8 && alignof(r_addr) == 8);
static_assert(sizeof(GroupDesc) == 16 && offsetof(GroupDesc, generation) == 8);
static_assert(sizeof(KeyRef) == 4 && sizeof(UpperPageHeader) == 24);
static_assert(sizeof(TerminalSlot) == 24 && offsetof(TerminalSlot, desc) == 8);
static_assert(sizeof(InternalSlot) == 16 && offsetof(InternalSlot, child) == 8);
static_assert(sizeof(ExtentHeader) == 48 &&
              offsetof(ExtentHeader, sealed_reservation_end) == 32);
static_assert(sizeof(GroupDirEntry) == 6 && alignof(GroupDirEntry) == 2);
static_assert(sizeof(RecordHeader) == 12 && alignof(RecordHeader) == 4);
static_assert(std::endian::native == std::endian::little, "v1 wire is LE");

enum class ExtentState : uint8_t {
  Building = 0,
  Open = 1,
  Sealed = 2,
  Redirect = 3
};
struct Control {
  static constexpr uint64_t kTailMask = 0xffffffffULL;
  // mlx5 field-boundary mask: independent 32-bit additions, not an OPEN
  // predicate.
  static constexpr uint64_t kFaaBoundaryMask = 0x8000000080000000ULL;
  static constexpr uint32_t kMaxGeneration = (1U << 30) - 1;
  static uint64_t make(uint32_t gen, ExtentState state, uint32_t tail = 0) {
    require(gen && gen <= kMaxGeneration, "generation overflow");
    return (uint64_t(state) << 62) | (uint64_t(gen) << 32) | tail;
  }
  static uint32_t generation(uint64_t c) { return (c >> 32) & kMaxGeneration; }
  static ExtentState state(uint64_t c) { return ExtentState(c >> 62); }
  static uint32_t tail(uint64_t c) { return uint32_t(c); }
  static bool accepts(uint64_t old, uint32_t gen, uint32_t bytes,
                      uint32_t capacity) {
    return generation(old) == gen && state(old) == ExtentState::Open && bytes &&
           tail(old) <= capacity && bytes <= capacity - tail(old);
  }
  static bool first_overflow(uint64_t old, uint32_t gen, uint32_t bytes,
                             uint32_t capacity) {
    return generation(old) == gen && state(old) == ExtentState::Open &&
           tail(old) <= capacity && bytes > capacity - tail(old);
  }
};
struct Record {
  std::string key, value;
  bool operator==(const Record &) const = default;
};
struct UpperEntry {
  Bound pivot;
  GroupDesc desc;
  r_addr child{};
};
struct UpperImage {
  uint64_t version_lock = 0;
  uint8_t level = 0;
  Bound high;
  r_addr right{};
  std::vector<UpperEntry> entries;
};
struct ExtentImage {
  Bytes bytes;
  ExtentHeader header;
  std::vector<GroupDirEntry> directory;
  std::vector<UpperEntry> pivots;
};
uint32_t crc32c(std::span<const uint8_t> bytes, size_t zero_offset = SIZE_MAX);
Bytes encode_record(const Record &, const IndexLayoutConfig &);
struct WireRecordView {std::string_view key,value;std::span<const uint8_t> wire;};
std::optional<WireRecordView> decode_record_view(std::span<const uint8_t> bytes, bool verify_crc = true);
std::optional<Record> decode_record(std::span<const uint8_t> bytes, bool verify_crc = true);
bool valid_record_size(const RecordHeader &, uint64_t available);
std::optional<Bytes> encode_upper(const UpperImage &, uint32_t page_bytes);
UpperImage decode_upper(std::span<const uint8_t>, uint32_t page_bytes);
std::optional<ExtentImage> encode_extent(std::span<const Record>,
                                         const Bound &low, const Bound &high,
                                         r_addr self, r_addr next,
                                         uint32_t generation,
                                         const IndexLayoutConfig &);
ExtentHeader decode_extent_header(std::span<const uint8_t>,
                                  const IndexLayoutConfig &);
Bound decode_bound(std::span<const uint8_t>, KeyRef, uint32_t min_offset);
inline uint64_t next_upper_version(uint64_t old) {
  require(old <= UINT64_MAX - 3, "upper version exhausted");
  return (old & ~1ULL) + 2;
}
} // namespace index_bench::tree_group
