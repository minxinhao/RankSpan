#pragma once

#include "mart_common/routing_key.h"
#include "mart_common/varlen_kv.h"

#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <stdexcept>

namespace smart_index {

class SmartRemoteAddress {
public:
  SmartRemoteAddress() = default;

  static SmartRemoteAddress pack(uint8_t mem_id, uint64_t p_addr) {
    assert(mem_id <= kMemIdMask);
    assert(p_addr <= kPAddrMask);
    return SmartRemoteAddress((p_addr << kMemIdBits) | mem_id);
  }

  static SmartRemoteAddress from_raw(uint64_t raw) {
    return SmartRemoteAddress(raw);
  }

  uint64_t raw() const { return raw_; }

  uint8_t mem_id() const { return static_cast<uint8_t>(raw_ & kMemIdMask); }

  uint64_t p_addr() const { return (raw_ >> kMemIdBits) & kPAddrMask; }

  bool valid() const { return raw_ != 0; }

  friend bool operator==(SmartRemoteAddress lhs, SmartRemoteAddress rhs) {
    return lhs.raw_ == rhs.raw_;
  }

  friend bool operator!=(SmartRemoteAddress lhs, SmartRemoteAddress rhs) {
    return !(lhs == rhs);
  }

  static constexpr uint64_t kMemIdBits = 8;
  static constexpr uint64_t kMemIdMask = (1ULL << kMemIdBits) - 1;
  static constexpr uint64_t kPAddrBits = 64 - kMemIdBits;
  static constexpr uint64_t kPAddrMask = (1ULL << kPAddrBits) - 1;

private:
  explicit SmartRemoteAddress(uint64_t raw) : raw_(raw) {}

  uint64_t raw_ = 0;
};

class SmartPackedGAddr {
public:
  SmartPackedGAddr() = default;

  static SmartPackedGAddr pack(uint8_t mem_id, uint64_t p_addr) {
    assert(mem_id <= kMemIdMask);
    assert(p_addr % kAddressAlign == 0);
    const uint64_t offset_units = p_addr >> kAddressAlignBits;
    assert(offset_units <= kOffsetUnitsMask);
    return SmartPackedGAddr((offset_units << kMemIdBits) | mem_id);
  }

  static SmartPackedGAddr from_raw(uint64_t raw) {
    assert((raw & ~kRawMask) == 0);
    return SmartPackedGAddr(raw);
  }

  uint64_t raw() const { return raw_; }

  uint8_t mem_id() const {
    return static_cast<uint8_t>(raw_ & kMemIdMask);
  }

  uint64_t p_addr() const {
    return ((raw_ >> kMemIdBits) & kOffsetUnitsMask) << kAddressAlignBits;
  }

  bool valid() const { return raw_ != 0; }

  static constexpr uint64_t kAddressAlignBits = 3;
  static constexpr uint64_t kAddressAlign = 1ULL << kAddressAlignBits;
  static constexpr uint64_t kMemIdBits = 3;
  static constexpr uint64_t kMemIdMask = (1ULL << kMemIdBits) - 1;
  static constexpr uint64_t kOffsetUnitsBits = 48 - kMemIdBits;
  static constexpr uint64_t kOffsetUnitsMask =
      (1ULL << kOffsetUnitsBits) - 1;
  static constexpr uint64_t kRawMask = (1ULL << 48) - 1;

private:
  explicit SmartPackedGAddr(uint64_t raw) : raw_(raw) {}

  uint64_t raw_ = 0;
};

// SMART leaf record 是远端实际保存变长 key/value bytes 的对象。
// InternalEntry 只保存 partial、短 record 长度提示和 PackedGAddr；完整
// key_len/value_len 必须从这里的 header 读取。reverse_pointer 指回 parent
// entry，用于判断 cache 命中的 entry 是否仍然指向当前 leaf。
struct SmartLeafRecordHeader {
  uint64_t reverse_pointer = 0;
  uint32_t key_len = 0;
  uint32_t value_len = 0;
  // The following eight bytes form the independently CAS-able leaf control
  // word. Lengths are immutable after publication, so an in-place value update
  // only needs to validate and lock this control word.
  uint8_t valid = 1;
  uint8_t lock = 0;
  uint16_t reserved = 0;
  uint32_t control_reserved = 0;
  uint64_t checksum = 0;
};

static_assert(offsetof(SmartLeafRecordHeader, valid) == 16);
static_assert(offsetof(SmartLeafRecordHeader, checksum) == 24);
static_assert(sizeof(SmartLeafRecordHeader) == 32);

inline constexpr uint64_t smart_align_record_size(uint64_t size) {
  return (size + SmartPackedGAddr::kAddressAlign - 1) &
         ~(SmartPackedGAddr::kAddressAlign - 1);
}

inline constexpr uint64_t smart_leaf_record_size(uint64_t key_len,
                                                 uint64_t value_len) {
  return smart_align_record_size(sizeof(SmartLeafRecordHeader) + key_len +
                                 value_len);
}

inline constexpr uint8_t smart_leaf_length_units(uint64_t record_len) {
  return record_len <= 0x7FULL * SmartPackedGAddr::kAddressAlign &&
                 record_len % SmartPackedGAddr::kAddressAlign == 0
             ? static_cast<uint8_t>(record_len /
                                    SmartPackedGAddr::kAddressAlign)
             : 0;
}

inline uint64_t smart_encoded_key_len(mart::Key key) {
  return mart::escaped_routing_key_len(key);
}

inline uint8_t smart_key_partial(mart::Key key, uint32_t depth) {
  return mart::escaped_routing_key_partial(key, depth);
}

inline uint32_t smart_longest_common_prefix(mart::Key lhs, mart::Key rhs,
                                            uint32_t depth) {
  return mart::escaped_routing_key_lcp(lhs, rhs, depth);
}

// Node type 与原版 SMART/Old fine-grain node grow 路线保持一致：
// parent entry 和 node header 都携带 type，grow 时需要用 CAS 分别推进。
enum class SmartNodeType : uint8_t {
  Deleted = 0,
  Node4 = 1,
  Node8 = 2,
  Node16 = 3,
  Node32 = 4,
  Node64 = 5,
  Node128 = 6,
  Node256 = 7,
};

inline constexpr bool smart_node_type_is_live(SmartNodeType type) {
  return type >= SmartNodeType::Node4 && type <= SmartNodeType::Node256;
}

inline constexpr uint16_t smart_node_slot_count(SmartNodeType type) {
  switch (type) {
  case SmartNodeType::Deleted:
    return 0;
  case SmartNodeType::Node4:
    return 4;
  case SmartNodeType::Node8:
    return 8;
  case SmartNodeType::Node16:
    return 16;
  case SmartNodeType::Node32:
    return 32;
  case SmartNodeType::Node64:
    return 64;
  case SmartNodeType::Node128:
    return 128;
  case SmartNodeType::Node256:
    return 256;
  }
  return 0;
}

inline constexpr SmartNodeType smart_slot_count_to_type(uint16_t slot_count) {
  if (slot_count == 0) {
    return SmartNodeType::Deleted;
  }
  if (slot_count < 4) {
    return SmartNodeType::Node4;
  }
  if (slot_count < 8) {
    return SmartNodeType::Node8;
  }
  if (slot_count < 16) {
    return SmartNodeType::Node16;
  }
  if (slot_count < 32) {
    return SmartNodeType::Node32;
  }
  if (slot_count < 64) {
    return SmartNodeType::Node64;
  }
  if (slot_count < 128) {
    return SmartNodeType::Node128;
  }
  return SmartNodeType::Node256;
}

class SmartHeader {
public:
  static constexpr uint8_t kPartialLenMax = 6;

  SmartHeader() = default;

  static SmartHeader make(uint8_t depth, SmartNodeType type,
                          mart::Key prefix_key, uint8_t partial_len) {
    if (partial_len > kPartialLenMax) {
      throw std::invalid_argument("SMART header partial length exceeds wire");
    }
    std::array<uint8_t, kPartialLenMax> partial{};
    for (uint8_t i = 0; i < partial_len; ++i) {
      partial[i] = smart_key_partial(prefix_key, depth + i);
    }
    return make_from_partial(depth, type, partial.data(), partial_len);
  }

  static SmartHeader make_from_partial(uint8_t depth, SmartNodeType type,
                                       const uint8_t *partial,
                                       uint8_t partial_len) {
    if (partial_len > kPartialLenMax) {
      throw std::invalid_argument("SMART header partial length exceeds wire");
    }
    if (!smart_node_type_is_live(type)) {
      throw std::invalid_argument("SMART header node type is not live");
    }
    SmartHeader header;
    header.raw_ = static_cast<uint64_t>(depth);
    header.raw_ |= (static_cast<uint64_t>(type) & kNodeTypeMask)
                   << kNodeTypeShift;
    header.raw_ |= (static_cast<uint64_t>(partial_len) & kPartialLenMask)
                   << kPartialLenShift;
    for (uint8_t i = 0; i < partial_len; ++i) {
      header.raw_ |= static_cast<uint64_t>(partial[i])
                     << (kPartialBytesShift + i * 8);
    }
    return header;
  }

  static SmartHeader from_raw(uint64_t raw) {
    SmartHeader header;
    header.raw_ = raw;
    return header;
  }

  uint64_t raw() const { return raw_; }

  uint8_t depth() const { return static_cast<uint8_t>(raw_ & 0xFFULL); }

  SmartNodeType node_type() const {
    return static_cast<SmartNodeType>((raw_ >> kNodeTypeShift) &
                                      kNodeTypeMask);
  }

  uint8_t partial_len() const {
    return static_cast<uint8_t>((raw_ >> kPartialLenShift) & kPartialLenMask);
  }

  uint8_t partial(uint8_t index) const {
    if (index >= partial_len() || index >= kPartialLenMax) {
      throw std::out_of_range("SMART header partial index out of range");
    }
    return static_cast<uint8_t>((raw_ >> (kPartialBytesShift + index * 8)) &
                                0xFFULL);
  }

  SmartHeader narrow_after_mismatch(uint8_t diff_index) const {
    if (!routing_fields_valid() || diff_index >= partial_len()) {
      throw std::out_of_range("SMART header narrow index out of range");
    }
    std::array<uint8_t, kPartialLenMax> partial{};
    for (uint8_t i = diff_index + 1; i < partial_len(); ++i) {
      partial[i - diff_index - 1] = this->partial(i);
    }
    const uint8_t next_partial_len = partial_len() - diff_index - 1;
    return make_from_partial(depth() + diff_index + 1, node_type(),
                             partial.data(), next_partial_len);
  }

  SmartHeader replace_node_type(SmartNodeType type) const {
    SmartHeader header = *this;
    header.raw_ &= ~(kNodeTypeMask << kNodeTypeShift);
    header.raw_ |= (static_cast<uint64_t>(type) & kNodeTypeMask)
                   << kNodeTypeShift;
    return header;
  }

  bool same_routing_prefix(const SmartHeader &other) const {
    if (depth() != other.depth() || partial_len() != other.partial_len()) {
      return false;
    }
    for (uint8_t i = 0; i < partial_len(); ++i) {
      if (partial(i) != other.partial(i)) return false;
    }
    return true;
  }

  bool routing_fields_valid() const {
    return smart_node_type_is_live(node_type()) &&
           partial_len() <= kPartialLenMax;
  }

  bool matches(mart::Key key) const {
    for (uint8_t i = 0; i < partial_len(); ++i) {
      if (smart_key_partial(key, depth() + i) != partial(i)) {
        return false;
      }
    }
    return true;
  }

private:
  // Header 仍然压成 8 字节：depth + node type + partial_len + 最多 6 个
  // compressed partial。depth 是 1-based routing depth，partial 字节已经过
  // routing-only escape，leaf record 中保存的仍是原始 key bytes。
  static constexpr uint64_t kNodeTypeShift = 8;
  static constexpr uint64_t kPartialLenShift = 13;
  static constexpr uint64_t kPartialBytesShift = 16;
  static constexpr uint64_t kNodeTypeMask = 0x1FULL;
  static constexpr uint64_t kPartialLenMask = 0x7ULL;

  uint64_t raw_ = 0;
};

static_assert(sizeof(SmartHeader) == 8);

class SmartInternalEntry {
public:
  SmartInternalEntry() = default;

  static SmartInternalEntry null() { return SmartInternalEntry(); }

  static SmartInternalEntry from_raw(uint64_t raw) {
    SmartInternalEntry entry;
    entry.raw_ = raw;
    return entry;
  }

  static SmartInternalEntry leaf(uint8_t partial, uint64_t record_len,
                                 uint8_t mem_id, uint64_t leaf_p_addr) {
    const SmartPackedGAddr packed_addr =
        SmartPackedGAddr::pack(mem_id, leaf_p_addr);
    assert(packed_addr.raw() <= kAddressMask);
    SmartInternalEntry entry;
    const uint64_t length_units = smart_leaf_length_units(record_len);
    assert(length_units <= kLeafLengthUnitsMask);
    entry.raw_ = static_cast<uint64_t>(partial);
    entry.raw_ |= length_units << kLeafLengthUnitsShift;
    entry.raw_ |= 1ULL << kIsLeafShift;
    entry.raw_ |= packed_addr.raw() << kAddressShift;
    return entry;
  }

  static SmartInternalEntry node(uint8_t partial, SmartNodeType node_type,
                                 uint8_t mem_id, uint64_t node_p_addr) {
    assert(node_type != SmartNodeType::Deleted);
    const SmartPackedGAddr packed_addr =
        SmartPackedGAddr::pack(mem_id, node_p_addr);
    assert(packed_addr.raw() <= kAddressMask);
    SmartInternalEntry entry;
    entry.raw_ = static_cast<uint64_t>(partial);
    entry.raw_ |= (static_cast<uint64_t>(node_type) & kNodeTypeMask)
                  << kNodeTypeShift;
    entry.raw_ |= packed_addr.raw() << kAddressShift;
    return entry;
  }

  static SmartInternalEntry node(uint8_t partial, SmartNodeType node_type,
                                 uint64_t node_p_addr) {
    return node(partial, node_type, 0, node_p_addr);
  }

  uint64_t raw() const { return raw_; }

  bool is_null() const { return raw_ == 0; }

  bool is_leaf() const { return ((raw_ >> kIsLeafShift) & 0x1ULL) != 0; }

  uint8_t partial() const { return static_cast<uint8_t>(raw_ & 0xFFULL); }

  SmartInternalEntry replace_partial(uint8_t partial) const {
    SmartInternalEntry entry = *this;
    entry.raw_ = (entry.raw_ & ~0xFFULL) | static_cast<uint64_t>(partial);
    return entry;
  }

  SmartNodeType node_type() const {
    assert(!is_leaf());
    return static_cast<SmartNodeType>((raw_ >> kNodeTypeShift) &
                                      kNodeTypeMask);
  }

  uint8_t leaf_length_units() const {
    assert(is_leaf());
    return static_cast<uint8_t>((raw_ >> kLeafLengthUnitsShift) &
                                kLeafLengthUnitsMask);
  }

  uint64_t packed_addr_raw() const {
    return (raw_ >> kAddressShift) & kAddressMask;
  }

  SmartPackedGAddr packed_addr() const {
    return SmartPackedGAddr::from_raw(packed_addr_raw());
  }

  uint8_t mem_id() const { return packed_addr().mem_id(); }

  uint64_t p_addr() const { return packed_addr().p_addr(); }

  SmartInternalEntry replace_node_type(SmartNodeType node_type) const {
    assert(!is_leaf());
    assert(node_type != SmartNodeType::Deleted);
    SmartInternalEntry entry = *this;
    entry.raw_ &= ~(kNodeTypeMask << kNodeTypeShift);
    entry.raw_ |= (static_cast<uint64_t>(node_type) & kNodeTypeMask)
                  << kNodeTypeShift;
    return entry;
  }

private:
  // 64-bit entry 布局对齐 SMART 原版方向：
  // [partial:8][leaf_len/8:7 or node_type][is_leaf:1][PackedGAddr:48]。
  // leaf_len 放不下时写 0，读路径会先读 header 再按 key_len/value_len
  // 补读完整 record；node entry 的 type 是读 node 时的期望大小提示。
  static constexpr uint64_t kLeafLengthUnitsShift = 8;
  static constexpr uint64_t kIsLeafShift = 15;
  static constexpr uint64_t kNodeTypeShift = 10;
  static constexpr uint64_t kAddressShift = 16;
  static constexpr uint64_t kLeafLengthUnitsMask = 0x7FULL;
  static constexpr uint64_t kNodeTypeMask = 0x1FULL;
  static constexpr uint64_t kAddressMask = (1ULL << 48) - 1;

  uint64_t raw_ = 0;
};

static_assert(sizeof(SmartInternalEntry) == 8);

inline constexpr uint64_t kSmartPageReversePointerOffset = 0;
inline constexpr uint64_t kSmartPageReversePointerSize = sizeof(uint64_t);
inline constexpr uint64_t kSmartPageHeaderOffset =
    kSmartPageReversePointerOffset + kSmartPageReversePointerSize;
inline constexpr uint64_t kSmartPageHeaderSize = sizeof(SmartHeader);
inline constexpr uint64_t kSmartPageRecordsOffset =
    kSmartPageHeaderOffset + kSmartPageHeaderSize;

inline constexpr uint64_t smart_internal_entry_offset(uint16_t slot) {
  return kSmartPageRecordsOffset +
         static_cast<uint64_t>(slot) * sizeof(SmartInternalEntry);
}

inline constexpr uint64_t smart_internal_page_read_size(SmartNodeType type) {
  return kSmartPageRecordsOffset +
         static_cast<uint64_t>(smart_node_slot_count(type)) *
             sizeof(SmartInternalEntry);
}

inline constexpr uint64_t smart_internal_page_full_size() {
  return smart_internal_page_read_size(SmartNodeType::Node256);
}

struct SmartEntryLocation {
  uint8_t mem_id = 0;
  uint64_t page_p_addr = 0;
  uint16_t slot = 0;

  bool valid() const { return page_p_addr != 0; }

  uint64_t entry_p_addr() const {
    return page_p_addr + smart_internal_entry_offset(slot);
  }

  SmartPackedGAddr page_addr() const {
    return SmartPackedGAddr::pack(mem_id, page_p_addr);
  }

  SmartPackedGAddr entry_addr() const {
    return SmartPackedGAddr::pack(mem_id, entry_p_addr());
  }
};

struct SmartInternalPage {
  // Internal page 固定按 Node256 最大尺寸分配，当前 type 只决定有效 slot
  // 数和远端 read 的初始长度。grow 后 header type 可能大于 parent entry
  // type，读路径需要补读新增 slots 并把 entry_to_node 的 type 修正到最新。
  uint64_t reverse_pointer = 0;
  SmartHeader header;
  std::array<SmartInternalEntry, 256> records{};

  SmartInternalPage() = default;

  SmartInternalPage(uint64_t reverse_pointer_, SmartHeader header_)
      : reverse_pointer(reverse_pointer_), header(header_) {
    std::fill(records.begin(), records.end(), SmartInternalEntry::null());
  }
};

static_assert(offsetof(SmartInternalPage, reverse_pointer) ==
              kSmartPageReversePointerOffset);
static_assert(offsetof(SmartInternalPage, header) == kSmartPageHeaderOffset);
static_assert(offsetof(SmartInternalPage, records) == kSmartPageRecordsOffset);
static_assert(sizeof(SmartInternalPage) == smart_internal_page_full_size());

inline bool smart_internal_page_is_valid(const SmartInternalPage &page,
                                         SmartRemoteAddress ptr_to_entry,
                                         uint32_t depth, bool from_cache) {
  return page.header.routing_fields_valid() &&
         page.header.depth() == depth &&
         (!from_cache ||
          SmartRemoteAddress::from_raw(page.reverse_pointer) == ptr_to_entry);
}

} // namespace smart_index
