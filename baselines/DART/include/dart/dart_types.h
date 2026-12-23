#pragma once

#include <cstdint>
#include <cstring>
#include <string>

namespace index_bench {
namespace dart {

// Matches original PrheartNodeType.
enum class DartNodeType : uint32_t {
  None = 0,
  Leaf = 1,
  Node8,
  Node16,
  Node32,
  Node64,
  Node128,
  Node256,
  // Node4 is a DWTree ablation used to expose the initial-space/grow
  // trade-off.  The 3-bit remote slot type field is already full, so Node4
  // has a distinct in-process enum value and reuses wire code 0.  A cleared
  // slot is the all-zero word; a non-zero slot with wire code 0 is Node4.
  Node4,
};

[[nodiscard]] constexpr uint8_t dart_node_type_wire_code(
    DartNodeType type) noexcept {
  return type == DartNodeType::Node4
             ? 0
             : static_cast<uint8_t>(static_cast<uint32_t>(type) & 0x7U);
}

[[nodiscard]] constexpr DartNodeType dart_node_type_from_wire(
    uint8_t code, uint64_t raw) noexcept {
  if (raw == 0) return DartNodeType::None;
  return code == 0 ? DartNodeType::Node4
                   : static_cast<DartNodeType>(code);
}

// Bit layout of a compound child pointer (64-bit slot).
// [0..2]   node_type
// [3..6]   version
// [7]      frozen
// [8..15]  key_byte
// [16..57] fptr (42 bits, stores [4-bit mem_id | 44-bit offset] >> 6)
// [58..63] length/code
//
// The low six bits have type-dependent semantics:
//   * internal child: compressed routing-edge length in bytes (1..63)
//   * leaf child:     rounded record probe length in 32-byte units
//                    (code 0 means 32B, code 63 means 2048B)
// Keeping the probe length in the parent slot lets a cached leaf slot issue
// one precisely sized RDMA read for ordinary records.  Records larger than
// 2KiB use the 2KiB code and finish with a tail read after decoding the header.
class DartSlotData final {
 public:
  static constexpr uint64_t kFrozenMask = uint64_t{1} << 60;
  static constexpr uint64_t kVersionMask = uint64_t{0xf} << 56;

  DartSlotData() : data_(0) {}
  explicit DartSlotData(uint64_t data) : data_(data) {}

  [[nodiscard]] uint64_t raw() const noexcept { return data_; }
  void set_raw(uint64_t data) noexcept { data_ = data; }

  [[nodiscard]] DartNodeType node_type() const noexcept {
    // Entry-freeze grow must also close empty slots: a writer that observed an
    // empty slot before the grow started must not be able to publish into it
    // after the old node snapshot is taken.  Frozen-empty is represented by
    // the frozen bit alone.  Keep treating that sentinel as None even though
    // non-zero wire type 0 otherwise denotes the Node4 ablation.
    if ((data_ & ~kFrozenMask) == 0) return DartNodeType::None;
    return dart_node_type_from_wire(
        static_cast<uint8_t>((data_ >> 61) & 0x7), data_);
  }
  [[nodiscard]] uint8_t version() const noexcept {
    return static_cast<uint8_t>((data_ >> 56) & 0x0F);
  }
  [[nodiscard]] bool is_frozen() const noexcept {
    return (data_ & kFrozenMask) != 0;
  }
  [[nodiscard]] uint8_t key_byte() const noexcept {
    return static_cast<uint8_t>((data_ >> 48) & 0xFF);
  }
  [[nodiscard]] uint64_t fptr() const noexcept {
    return ((data_ >> 6) & 0x3FFFFFFFFFFULL) << 6;
  }
  [[nodiscard]] uint64_t length() const noexcept {
    return data_ & 0x3FULL;
  }

  void set_node_type(DartNodeType type) noexcept {
    uint64_t t = dart_node_type_wire_code(type);
    data_ = (data_ & ~(0x7ULL << 61)) | (t << 61);
  }
  void set_version(uint8_t v) noexcept {
    uint64_t vv = static_cast<uint64_t>(v) & 0x0F;
    data_ = (data_ & ~kVersionMask) | (vv << 56);
  }
  void set_frozen(bool frozen) noexcept {
    if (frozen) {
      data_ |= kFrozenMask;
    } else {
      data_ &= ~kFrozenMask;
    }
  }
  void set_key_byte(uint8_t kb) noexcept {
    uint64_t k = static_cast<uint64_t>(kb);
    data_ = (data_ & ~(0xFFULL << 48)) | (k << 48);
  }
  void set_fptr(uint64_t fp) noexcept {
    // Remote allocations are 64-byte aligned. Compressing away those six
    // zero bits is what leaves enough room for the encoded 4-bit MN id.
    uint64_t f = (fp >> 6) & 0x3FFFFFFFFFFULL;
    data_ = (data_ & ~(0x3FFFFFFFFFFULL << 6)) | (f << 6);
  }
  void set_length(uint64_t len) noexcept {
    uint64_t l = len & 0x3FULL;
    data_ = (data_ & ~0x3FULL) | l;
  }

  void clear() noexcept { data_ = 0; }

  [[nodiscard]] bool cas_local(uint64_t old_data, uint64_t new_data) noexcept {
    return __sync_bool_compare_and_swap(&data_, old_data, new_data);
  }

 private:
  uint64_t data_;
};

constexpr uint32_t kDartLeafLengthUnit = 32;
constexpr uint32_t kDartLeafMaxProbeBytes = 64 * kDartLeafLengthUnit;

[[nodiscard]] constexpr uint8_t dart_leaf_length_code(
    uint64_t record_bytes) noexcept {
  const uint64_t units =
      (record_bytes + kDartLeafLengthUnit - 1) / kDartLeafLengthUnit;
  const uint64_t clamped_units = units == 0 ? 1 : (units > 64 ? 64 : units);
  return static_cast<uint8_t>(clamped_units - 1);
}

[[nodiscard]] inline uint32_t dart_leaf_probe_bytes(
    DartSlotData slot) noexcept {
  return slot.node_type() == DartNodeType::Leaf
             ? (static_cast<uint32_t>(slot.length()) + 1U) *
                   kDartLeafLengthUnit
             : 0U;
}

// Leaf layout: an ownership/header word followed by the variable-length key
// and value. `reverse_pointer` records the ART slot that first published this
// immutable record. Cached access does not trust the backlink by itself: DART
// can move a slot during out-of-place grow, so the read path validates the
// cached slot and its owner node after reading the leaf.
class DartLeafData final {
 public:
  static constexpr uint64_t kInvalid = 0;

  uint64_t reverse_pointer = kInvalid;
  uint32_t key_len = 0;
  uint32_t value_len = 0;

  [[nodiscard]] bool is_readable() const noexcept {
    return reverse_pointer != kInvalid;
  }
  [[nodiscard]] bool is_owned_by(uint64_t owner_slot_fptr) const noexcept {
    return reverse_pointer == owner_slot_fptr && owner_slot_fptr != kInvalid;
  }
  [[nodiscard]] uint64_t owner_slot_fptr() const noexcept {
    return reverse_pointer;
  }
  void set_owner(uint64_t owner_slot_fptr) noexcept {
    reverse_pointer = owner_slot_fptr;
  }
  void set_invalid() noexcept { reverse_pointer = kInvalid; }

  [[nodiscard]] const char* key_data() const {
    return reinterpret_cast<const char*>(this) + sizeof(DartLeafData);
  }
  [[nodiscard]] char* key_data() {
    return reinterpret_cast<char*>(this) + sizeof(DartLeafData);
  }
  [[nodiscard]] const char* value_data() const {
    return key_data() + key_len;
  }
  [[nodiscard]] char* value_data() {
    return key_data() + key_len;
  }

  void set_key(const char* src, uint32_t len) {
    key_len = len;
    if (len) std::memcpy(key_data(), src, len);
  }
  void set_value(const char* src, uint32_t len) {
    value_len = len;
    if (len) std::memcpy(value_data(), src, len);
  }
};

// Every remote internal node starts with one independently atomic state word.
// DART grows nodes out of place, so a parent-slot reverse pointer would become
// stale whenever the parent itself moves.  A node-local liveness state is
// stable across ancestor growth and doubles as the mutation lock:
//
//   Live    -> readable and available for mutation
//   Locked  -> a writer owns this node; readers may still use its old snapshot
//   Invalid -> this node has been replaced by an out-of-place grow
//
// The publishing writer changes Locked -> Invalid before releasing the parent
// lock.  A cached writer can therefore safely traverse several internal hops
// and validate only the node it eventually mutates.
class DartInternalHeader final {
 public:
  static constexpr uint64_t kLive = 1;
  static constexpr uint64_t kLocked = 2;
  static constexpr uint64_t kInvalid = 3;

  uint64_t state = kInvalid;

  [[nodiscard]] bool is_readable() const noexcept {
    return state == kLive || state == kLocked;
  }
  [[nodiscard]] bool is_live() const noexcept { return state == kLive; }
  [[nodiscard]] bool is_locked() const noexcept { return state == kLocked; }
  [[nodiscard]] bool is_invalid() const noexcept { return state == kInvalid; }
  void set_live() noexcept { state = kLive; }
};
static_assert(sizeof(DartInternalHeader) == sizeof(uint64_t));

constexpr uint32_t kDartNodeSlotsOffset = sizeof(DartInternalHeader);

[[nodiscard]] constexpr uint32_t type_to_slot_count(
    DartNodeType type) noexcept {
  switch (type) {
    case DartNodeType::None:   return 0;
    case DartNodeType::Leaf:   return 1;
    case DartNodeType::Node4:  return 4;
    case DartNodeType::Node8:  return 8;
    case DartNodeType::Node16: return 16;
    case DartNodeType::Node32: return 32;
    case DartNodeType::Node64: return 64;
    case DartNodeType::Node128:return 128;
    case DartNodeType::Node256:return 256;
  }
  return 0;
}

[[nodiscard]] constexpr DartNodeType dart_node_type_for_slot_count(
    uint32_t slot_count) noexcept {
  switch (slot_count) {
    case 4: return DartNodeType::Node4;
    case 8: return DartNodeType::Node8;
    case 16: return DartNodeType::Node16;
    case 32: return DartNodeType::Node32;
    case 64: return DartNodeType::Node64;
    case 128: return DartNodeType::Node128;
    case 256: return DartNodeType::Node256;
    default: return DartNodeType::None;
  }
}

[[nodiscard]] constexpr uint32_t type_to_slot_bytes(
    DartNodeType type) noexcept {
  return type_to_slot_count(type) * sizeof(DartSlotData);
}

[[nodiscard]] constexpr uint32_t type_to_size(DartNodeType type) noexcept {
  switch (type) {
    case DartNodeType::None:   return 0;
    case DartNodeType::Leaf:   return sizeof(DartSlotData);
    case DartNodeType::Node4:
    case DartNodeType::Node8:
    case DartNodeType::Node16:
    case DartNodeType::Node32:
    case DartNodeType::Node64:
    case DartNodeType::Node128:
    case DartNodeType::Node256:
      return kDartNodeSlotsOffset + type_to_slot_bytes(type);
  }
  return 0;
}

// DartRdmaCtx::malloc_remote() rounds every remote allocation to 64 bytes.
// Keep the physical node footprint explicit so structure audits do not report
// only the smaller encoded byte length passed to the RDMA write.
[[nodiscard]] constexpr uint32_t dart_allocated_node_size(
    DartNodeType type) noexcept {
  const uint32_t bytes = type_to_size(type);
  return (bytes + 63U) & ~63U;
}

// Helpers for fptr <-> remote address encoding.
// fptr layout: high 4 bits = mem_id, low 44 bits = offset (assumes 48-bit address).
// In slot we store (full_addr >> 6), so reconstruct: full_addr = fptr << 6.
[[nodiscard]] inline uint64_t encode_fptr(uint32_t mem_id, uint64_t offset) noexcept {
  return (static_cast<uint64_t>(mem_id & 0xF) << 44) | (offset & 0xFFFFFFFFFFFULL);
}
[[nodiscard]] inline uint32_t fptr_mem_id(uint64_t fptr) noexcept {
  return static_cast<uint32_t>((fptr >> 44) & 0xF);
}
[[nodiscard]] inline uint64_t fptr_offset(uint64_t fptr) noexcept {
  return fptr & 0xFFFFFFFFFFFULL;
}

} // namespace dart
} // namespace index_bench
