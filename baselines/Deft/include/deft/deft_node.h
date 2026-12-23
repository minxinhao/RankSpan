#pragma once

#include "deft/deft_types.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <optional>
#include <stdexcept>
#include <vector>

namespace index_bench::deft {

using DeftKey = uint64_t;
using DeftValue = uint64_t;

constexpr DeftKey kDeftMinKey = std::numeric_limits<DeftKey>::min();
constexpr DeftKey kDeftMaxKey = std::numeric_limits<DeftKey>::max();
constexpr DeftValue kDeftValueNull = 0;
constexpr DeftValue kDeftValuePayloadMask = (1ULL << 60) - 1ULL;
constexpr DeftValue kDeftValueInstalling = kDeftValuePayloadMask;
// Keep Deft's original 16-byte leaf entry while making variable-KV records
// self-describing. LeafValue has four cache-line version bits plus a 60-bit
// payload; remote records pack that payload as:
//
//   [remote:1][length/8:13][MN id:3][offset/8:43]
//
// A zero length denotes an oversized record that requires a header probe.
constexpr uint64_t kDeftRemoteOffsetUnit = 8;
constexpr uint64_t kDeftRemoteOffsetBits = 43;
constexpr uint64_t kDeftRemoteMemIdBits = 3;
constexpr uint64_t kDeftRemoteLengthBits = 13;
constexpr uint64_t kDeftRemoteOffsetUnitsMask =
    (1ULL << kDeftRemoteOffsetBits) - 1ULL;
constexpr uint64_t kDeftRemoteMemIdMask =
    (1ULL << kDeftRemoteMemIdBits) - 1ULL;
constexpr uint64_t kDeftRemoteLengthUnitsMask =
    (1ULL << kDeftRemoteLengthBits) - 1ULL;
constexpr uint64_t kDeftRemoteMemIdShift = kDeftRemoteOffsetBits;
constexpr uint64_t kDeftRemoteLengthShift =
    kDeftRemoteMemIdShift + kDeftRemoteMemIdBits;
constexpr DeftValue kDeftRemoteKvRecordTag = 1ULL << 59;
constexpr DeftValue kDeftInlineValueMask = kDeftRemoteKvRecordTag - 1ULL;

inline DeftValue deft_pack_remote_record(uint64_t offset,
                                         uint64_t aligned_record_len,
                                         uint8_t mem_id = 0) {
  if (offset % kDeftRemoteOffsetUnit != 0) {
    throw std::invalid_argument("Deft remote KV offset is not 8B aligned");
  }
  const uint64_t offset_units = offset / kDeftRemoteOffsetUnit;
  if (offset_units > kDeftRemoteOffsetUnitsMask) {
    throw std::overflow_error("Deft remote KV offset exceeds packed pointer");
  }
  if (mem_id > kDeftRemoteMemIdMask) {
    throw std::overflow_error("Deft remote KV MN id exceeds packed pointer");
  }

  uint64_t length_units = 0;
  if (aligned_record_len != 0 &&
      aligned_record_len % kDeftRemoteOffsetUnit == 0) {
    const uint64_t candidate = aligned_record_len / kDeftRemoteOffsetUnit;
    if (candidate <= kDeftRemoteLengthUnitsMask) {
      length_units = candidate;
    }
  }

  return kDeftRemoteKvRecordTag |
         (length_units << kDeftRemoteLengthShift) |
         (static_cast<uint64_t>(mem_id) << kDeftRemoteMemIdShift) |
         offset_units;
}

inline bool deft_value_is_remote_record(DeftValue value) noexcept {
  return value != kDeftValueInstalling &&
         (value & kDeftRemoteKvRecordTag) != 0;
}

inline DeftValue deft_remote_record_offset(DeftValue value) noexcept {
  return (value & kDeftRemoteOffsetUnitsMask) * kDeftRemoteOffsetUnit;
}

inline uint8_t deft_remote_record_mem_id(DeftValue value) noexcept {
  return static_cast<uint8_t>((value >> kDeftRemoteMemIdShift) &
                              kDeftRemoteMemIdMask);
}

inline uint64_t deft_remote_record_length(DeftValue value) noexcept {
  const uint64_t units =
      (value >> kDeftRemoteLengthShift) & kDeftRemoteLengthUnitsMask;
  return units * kDeftRemoteOffsetUnit;
}

inline bool deft_remote_record_has_length(DeftValue value) noexcept {
  return deft_remote_record_length(value) != 0;
}

constexpr uint8_t kDeftReadGranQuarter = 1;
constexpr uint8_t kDeftReadGranHalf = 2;
constexpr uint8_t kDeftReadGranFull = 4;

constexpr uint64_t kRemoteLockSlotBytes = 16;
constexpr uint64_t kRemoteLockCount = 16 * 1024;
constexpr uint64_t kRemoteLockRegionBytes =
    kRemoteLockSlotBytes * kRemoteLockCount;
constexpr uint64_t kDeftSxAddSLock = 1ULL;
constexpr uint64_t kDeftSxAddSUnlock = 1ULL << 16;
constexpr uint64_t kDeftSxAddXLock = 1ULL << 32;
constexpr uint64_t kDeftSxAddXUnlock = 1ULL << 48;
constexpr uint64_t kDeftSxFaaMask = 0x8000800080008000ULL;

constexpr uint64_t align_up_64(uint64_t value) noexcept {
  return (value + 63ULL) & ~63ULL;
}

constexpr uint64_t align_up_page(uint64_t value) noexcept {
  return (value + kPageSize - 1ULL) & ~(static_cast<uint64_t>(kPageSize) - 1ULL);
}

inline uint8_t deft_read_gran_to_tag(uint8_t read_gran) noexcept {
  if (read_gran == kDeftReadGranQuarter) return 1;
  if (read_gran == kDeftReadGranHalf) return 2;
  return 0;
}

inline uint8_t deft_read_gran_from_tag(uint8_t tag) noexcept {
  if (tag == 1) return kDeftReadGranQuarter;
  if (tag == 2) return kDeftReadGranHalf;
  return kDeftReadGranFull;
}

inline uint8_t deft_addr_child_read_gran(DeftAddr addr) noexcept {
  return deft_read_gran_from_tag(deft_addr_read_gran_tag(addr));
}

inline DeftAddr deft_addr_with_child_meta(DeftAddr addr,
                                          uint8_t node_version,
                                          uint8_t read_gran) noexcept {
  return deft_addr_with_child_tags(addr, node_version,
                                   deft_read_gran_to_tag(read_gran));
}

struct DeftRemoteLayout {
  uint64_t tree_offset = 4096;
  uint64_t page_pool_reserved_bytes = 0;

  [[nodiscard]] uint64_t root_ptr_offset() const noexcept {
    return tree_offset;
  }
  [[nodiscard]] uint64_t page_alloc_cursor_offset() const noexcept {
    return tree_offset + 8;
  }
  [[nodiscard]] uint64_t smo_lock_offset() const noexcept {
    return tree_offset + 16;
  }
  [[nodiscard]] uint64_t init_state_offset() const noexcept {
    return tree_offset + 24;
  }
  [[nodiscard]] uint64_t lock_region_offset() const noexcept {
    return align_up_64(tree_offset + 64);
  }
  [[nodiscard]] uint64_t page_pool_offset() const noexcept {
    return align_up_page(lock_region_offset() + kRemoteLockRegionBytes + page_pool_reserved_bytes);
  }
};

inline uint16_t deft_sx_field(uint64_t word, int shift) noexcept {
  return static_cast<uint16_t>((word >> shift) & 0xffffULL);
}

inline uint64_t deft_mix_lock_addr(uint64_t value) noexcept {
  value += 0x9e3779b97f4a7c15ULL;
  value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9ULL;
  value = (value ^ (value >> 27)) * 0x94d049bb133111ebULL;
  return value ^ (value >> 31);
}

inline uint64_t deft_lock_slot_index(DeftAddr page_addr) noexcept {
  return deft_mix_lock_addr(deft_addr_offset(page_addr)) % kRemoteLockCount;
}

inline uint64_t deft_page_lock_offset(const DeftRemoteLayout& layout,
                                      DeftAddr page_addr) noexcept {
  const uint64_t local_offset =
      layout.lock_region_offset() +
      deft_lock_slot_index(page_addr) * kRemoteLockSlotBytes;
  return deft_addr_make(deft_addr_mem_id(page_addr), local_offset);
}

struct alignas(64) Header {
  uint32_t crc = 0;
  uint8_t version = 0;
  uint8_t read_gran = kDeftReadGranFull;
  uint8_t level = 0;
  uint8_t is_root = 0;
  uint8_t cache_read_gran[kMaxInternalGroup] = {};
  uint8_t grp_in_cache[kMaxInternalGroup] = {};
  uint64_t index_cache_freq = 0;
  DeftAddr my_addr = kNullAddr;
  DeftAddr sibling_ptr = kNullAddr;
  DeftKey highest = kDeftMaxKey;
  DeftAddr leftmost_ptr = kNullAddr;
  DeftKey lowest = kDeftMinKey;
};

static_assert(sizeof(Header) == kHeaderSize, "Deft Header must be 64 bytes");

inline DeftAddr child_addr_from_header(DeftAddr addr,
                                       const Header& hdr) noexcept {
  return deft_addr_with_child_meta(addr, hdr.version, hdr.read_gran);
}

inline bool key_in_page_range(const Header& hdr, DeftKey key) noexcept {
  return key >= hdr.lowest && key < hdr.highest;
}

inline bool key_moved_to_right_sibling(const Header& hdr,
                                       DeftKey key) noexcept {
  return key >= hdr.highest && !deft_addr_is_null(hdr.sibling_ptr);
}

struct InternalEntry {
  DeftAddr ptr = kNullAddr;
  DeftKey key = kDeftMinKey;
};

static_assert(sizeof(InternalEntry) == 16,
              "Deft internal entry must be 16 bytes");

constexpr int kInternalEntryPerCacheLine =
    sizeof(InternalEntry) <= 64 ? 64 / sizeof(InternalEntry) : 1;

struct LeafValue {
  union {
    struct {
      uint64_t cl_ver : 4;
      uint64_t val : 60;
    };
    uint64_t raw;
  };

  LeafValue() : raw(0) {}
  LeafValue(uint8_t ver, uint64_t value)
      : cl_ver(static_cast<uint64_t>(ver) & 0xf), val(value) {}
};

static_assert(sizeof(LeafValue) == 8, "Deft leaf value must be 8 bytes");

struct LeafEntry {
  LeafValue lv;
  DeftKey key = kDeftMinKey;

  [[nodiscard]] bool empty() const noexcept { return lv.val == kDeftValueNull; }
  [[nodiscard]] bool installing() const noexcept {
    return lv.val == kDeftValueInstalling;
  }
  [[nodiscard]] bool valid() const noexcept {
    return lv.val != kDeftValueNull && lv.val != kDeftValueInstalling;
  }
  void clear() noexcept {
    lv.raw = 0;
    key = kDeftMinKey;
  }
};

static_assert(sizeof(LeafEntry) == 16, "Deft leaf entry must be 16 bytes");

inline LeafEntry make_leaf_entry(DeftKey key, DeftValue value,
                                 uint8_t version = 0) noexcept {
  LeafEntry entry;
  entry.key = key;
  entry.lv = LeafValue(version, value);
  return entry;
}

inline DeftValue normalize_leaf_value(DeftValue value) noexcept {
  value &= kDeftValuePayloadMask;
  if (value == kDeftValueNull) return 1;
  if (value == kDeftValueInstalling) return kDeftValueInstalling - 1;
  return value;
}

constexpr uint32_t kReadBucketSize =
    sizeof(LeafEntry) * kAssociativity * 2;

struct LeafEntryGroup {
  LeafEntry front[kAssociativity];
  LeafEntry overflow[kAssociativity];
  LeafEntry back[kAssociativity];
};

static_assert(sizeof(LeafEntryGroup) == 192,
              "Deft leaf entry group must be 192 bytes");

constexpr size_t kFrontOffset = 0;
constexpr size_t kBackOffset = offsetof(LeafEntryGroup, overflow);

struct LeafPage {
  Header hdr;
  LeafEntryGroup groups[kNumGroup];
};

static_assert(sizeof(LeafPage) == kPageSize, "Deft leaf page must be 1 KiB");

struct InternalPage {
  Header hdr;
  InternalEntry records[kInternalCardinality];
};

static_assert(sizeof(InternalPage) == kPageSize,
              "Deft internal page must be 1 KiB");

struct LeafSlotLookup {
  LeafEntry* match = nullptr;
  LeafEntry* empty = nullptr;
  bool busy = false;
};

struct InternalReadSpan {
  int first_record = 0;
  int record_count = static_cast<int>(kInternalCardinality);
  bool include_leftmost_guard = true;
  uint8_t read_gran = kDeftReadGranFull;
};

struct InternalChildSearch {
  DeftAddr addr = kNullAddr;
  DeftKey lower = kDeftMinKey;
  DeftKey upper = kDeftMaxKey;
  bool upper_known = false;
};

struct InternalSplitPlan {
  size_t split_pos = 0;
  InternalEntry promote;
  std::vector<InternalEntry> left_entries;
  std::vector<InternalEntry> right_entries;
};

struct InternalInsertWindow {
  uint8_t read_gran = kDeftReadGranFull;
  int begin = 0;
  int count = static_cast<int>(kInternalCardinality);
  int empty_idx = -1;
};

enum class InternalParentRoute : uint8_t {
  Current,
  FollowSiblingWithLeftChild,
  FollowSiblingAfterLeftUpdate,
  BelowRange,
};

inline bool internal_ptr_cas_published(bool cas_ok, DeftAddr observed,
                                       DeftAddr desired) noexcept {
  return cas_ok || observed == desired;
}

inline bool internal_record_has_version_slot(int idx) noexcept {
  return idx >= 0 && idx % kInternalEntryPerCacheLine == 0;
}

inline DeftAddr internal_null_ptr_for_slot(const Header& hdr,
                                           int idx) noexcept {
  if (internal_record_has_version_slot(idx)) {
    return deft_addr_with_cl_ver(kNullAddr, hdr.version);
  }
  return kNullAddr;
}

inline DeftAddr internal_child_ptr_for_slot(const Header& hdr, int idx,
                                            DeftAddr child_addr) noexcept {
  const DeftAddr clean = deft_addr_child_ptr(child_addr);
  if (internal_record_has_version_slot(idx)) {
    return deft_addr_with_cl_ver(clean, hdr.version);
  }
  return clean;
}

inline DeftAddr* find_internal_child_ptr(InternalPage& page,
                                         DeftKey child_key) noexcept {
  if (child_key == page.hdr.lowest) return &page.hdr.leftmost_ptr;
  for (auto& entry : page.records) {
    if (!deft_addr_is_null(entry.ptr) && entry.key == child_key) {
      return &entry.ptr;
    }
  }
  return nullptr;
}

inline DeftAddr* find_internal_child_ptr_by_addr(InternalPage& page,
                                                 DeftAddr child_addr) noexcept {
  const DeftAddr child_offset = deft_addr_offset(child_addr);
  if (child_offset == kNullAddr) return nullptr;
  if (deft_addr_offset(page.hdr.leftmost_ptr) == child_offset) {
    return &page.hdr.leftmost_ptr;
  }
  for (auto& entry : page.records) {
    if (!deft_addr_is_null(entry.ptr) &&
        deft_addr_offset(entry.ptr) == child_offset) {
      return &entry.ptr;
    }
  }
  return nullptr;
}

inline bool internal_page_has_child_addr(const InternalPage& page,
                                         DeftAddr child_addr) noexcept {
  const DeftAddr child_offset = deft_addr_offset(child_addr);
  if (child_offset == kNullAddr) return false;
  if (deft_addr_offset(page.hdr.leftmost_ptr) == child_offset) return true;
  for (const auto& entry : page.records) {
    if (!deft_addr_is_null(entry.ptr) &&
        deft_addr_offset(entry.ptr) == child_offset) {
      return true;
    }
  }
  return false;
}

inline DeftAddr* find_internal_child_ptr(InternalPage& page,
                                         DeftKey child_key,
                                         DeftAddr child_addr) noexcept {
  if (DeftAddr* slot = find_internal_child_ptr(page, child_key)) {
    return slot;
  }
  return find_internal_child_ptr_by_addr(page, child_addr);
}

inline bool update_internal_child_ptr(InternalPage& page, DeftKey child_key,
                                      DeftAddr child_addr) noexcept {
  if (deft_addr_is_null(child_addr)) return true;
  DeftAddr* slot = find_internal_child_ptr(page, child_key, child_addr);
  if (slot == nullptr) return false;
  const DeftAddr clean = deft_addr_child_ptr(child_addr);
  if (slot == &page.hdr.leftmost_ptr) {
    *slot = clean;
  } else {
    *slot = deft_addr_replace_child_ptr(*slot, clean);
  }
  return true;
}

inline size_t internal_record_count(const InternalPage& page) noexcept {
  size_t count = 0;
  for (const auto& entry : page.records) {
    if (!deft_addr_is_null(entry.ptr)) ++count;
  }
  return count;
}

inline InternalParentRoute classify_internal_parent_route(
    const Header& hdr, DeftKey split_key, DeftKey left_child_key,
    DeftAddr left_child_addr) noexcept {
  if (!deft_addr_is_null(left_child_addr) && left_child_key >= hdr.highest) {
    return InternalParentRoute::FollowSiblingWithLeftChild;
  }
  if (split_key >= hdr.highest) {
    return InternalParentRoute::FollowSiblingAfterLeftUpdate;
  }
  if (split_key < hdr.lowest) {
    return InternalParentRoute::BelowRange;
  }
  return InternalParentRoute::Current;
}

inline int key_hash_bucket(DeftKey key) noexcept {
  return static_cast<int>(key % kNumBucket);
}

inline int bucket_group_id(int bucket) noexcept { return bucket / 2; }

inline bool bucket_is_front(int bucket) noexcept {
  return (bucket % 2) == 0;
}

inline LeafEntry* leaf_main_bucket(LeafPage& page, int bucket) noexcept {
  LeafEntryGroup& group = page.groups[bucket_group_id(bucket)];
  return bucket_is_front(bucket) ? group.front : group.back;
}

inline const LeafEntry* leaf_main_bucket(const LeafPage& page,
                                         int bucket) noexcept {
  const LeafEntryGroup& group = page.groups[bucket_group_id(bucket)];
  return bucket_is_front(bucket) ? group.front : group.back;
}

inline LeafEntry* leaf_overflow_bucket(LeafPage& page, int bucket) noexcept {
  return page.groups[bucket_group_id(bucket)].overflow;
}

inline const LeafEntry* leaf_overflow_bucket(const LeafPage& page,
                                             int bucket) noexcept {
  return page.groups[bucket_group_id(bucket)].overflow;
}

inline bool leaf_bucket_pair_consistent(const LeafPage& page, int bucket,
                                        uint8_t version,
                                        uint8_t* actual_version =
                                            nullptr) noexcept {
  const LeafEntry* main = leaf_main_bucket(page, bucket);
  if (main[0].lv.cl_ver != version) {
    if (actual_version != nullptr) *actual_version = main[0].lv.cl_ver;
    return false;
  }
  const LeafEntry* overflow = leaf_overflow_bucket(page, bucket);
  if (overflow[0].lv.cl_ver != version) {
    if (actual_version != nullptr) *actual_version = overflow[0].lv.cl_ver;
    return false;
  }
  return true;
}

inline bool leaf_bucket_pair_consistent(const LeafPage& page, DeftKey key,
                                        uint8_t version,
                                        uint8_t* actual_version =
                                            nullptr) noexcept {
  return leaf_bucket_pair_consistent(page, key_hash_bucket(key), version,
                                     actual_version);
}

inline size_t leaf_group_offset(int bucket) noexcept {
  return offsetof(LeafPage, groups) +
         static_cast<size_t>(bucket_group_id(bucket)) *
             sizeof(LeafEntryGroup);
}

inline size_t leaf_bucket_pair_offset(int bucket) noexcept {
  return leaf_group_offset(bucket) +
         (bucket_is_front(bucket) ? kFrontOffset : kBackOffset);
}

inline LeafEntry* find_leaf_entry(LeafPage& page, DeftKey key) noexcept {
  const int bucket = key_hash_bucket(key);
  LeafEntry* main = leaf_main_bucket(page, bucket);
  for (uint32_t i = 0; i < kAssociativity; ++i) {
    if (main[i].valid() && main[i].key == key) return &main[i];
  }
  LeafEntry* overflow = leaf_overflow_bucket(page, bucket);
  for (uint32_t i = 0; i < kAssociativity; ++i) {
    if (overflow[i].valid() && overflow[i].key == key) return &overflow[i];
  }
  return nullptr;
}

inline const LeafEntry* find_leaf_entry(const LeafPage& page,
                                        DeftKey key) noexcept {
  return find_leaf_entry(const_cast<LeafPage&>(page), key);
}

inline std::optional<DeftValue> find_leaf_value(const LeafPage& page,
                                                DeftKey key) noexcept {
  const LeafEntry* entry = find_leaf_entry(page, key);
  if (entry == nullptr || !entry->valid()) return std::nullopt;
  return entry->lv.val;
}

inline LeafSlotLookup find_leaf_slot_for_write(LeafPage& page,
                                               DeftKey key) noexcept {
  LeafSlotLookup lookup;
  const int bucket = key_hash_bucket(key);
  LeafEntry* main = leaf_main_bucket(page, bucket);
  for (uint32_t i = 0; i < kAssociativity; ++i) {
    if (main[i].valid() && main[i].key == key) {
      lookup.match = &main[i];
      return lookup;
    }
    if (main[i].installing()) lookup.busy = true;
    if (main[i].empty() && lookup.empty == nullptr) lookup.empty = &main[i];
  }
  LeafEntry* overflow = leaf_overflow_bucket(page, bucket);
  for (uint32_t i = 0; i < kAssociativity; ++i) {
    if (overflow[i].valid() && overflow[i].key == key) {
      lookup.match = &overflow[i];
      return lookup;
    }
    if (overflow[i].installing()) lookup.busy = true;
    if (overflow[i].empty() && lookup.empty == nullptr) {
      lookup.empty = &overflow[i];
    }
  }
  return lookup;
}

inline LeafEntry* find_leaf_empty(LeafPage& page, DeftKey key) noexcept {
  const int bucket = key_hash_bucket(key);
  LeafEntry* main = leaf_main_bucket(page, bucket);
  for (uint32_t i = 0; i < kAssociativity; ++i) {
    if (main[i].empty()) return &main[i];
  }
  LeafEntry* overflow = leaf_overflow_bucket(page, bucket);
  for (uint32_t i = 0; i < kAssociativity; ++i) {
    if (overflow[i].empty()) return &overflow[i];
  }
  return nullptr;
}

inline void clear_leaf_entries(LeafPage& page) noexcept {
  for (auto& group : page.groups) {
    for (auto& entry : group.front) entry.clear();
    for (auto& entry : group.overflow) entry.clear();
    for (auto& entry : group.back) entry.clear();
  }
}

inline void set_leaf_page_version(LeafPage& page, uint8_t version) noexcept {
  version &= static_cast<uint8_t>(kDeftAddrClVerMask);
  page.hdr.version = version;
  for (auto& group : page.groups) {
    group.front[0].lv.cl_ver = version;
    group.overflow[0].lv.cl_ver = version;
    group.back[0].lv.cl_ver = version;
  }
}

inline std::vector<LeafEntry> collect_leaf_entries(const LeafPage& page) {
  std::vector<LeafEntry> entries;
  entries.reserve(kLeafCardinality);
  for (const auto& group : page.groups) {
    for (const auto& entry : group.front) {
      if (entry.valid()) entries.push_back(entry);
    }
    for (const auto& entry : group.overflow) {
      if (entry.valid()) entries.push_back(entry);
    }
    for (const auto& entry : group.back) {
      if (entry.valid()) entries.push_back(entry);
    }
  }
  return entries;
}

inline std::vector<LeafEntry> build_leaf_split_entries(
    const LeafPage& page, DeftKey key, DeftValue value) {
  const DeftValue normalized = normalize_leaf_value(value);
  std::vector<LeafEntry> entries;
  entries.reserve(kLeafCardinality + 1);
  uint8_t version = 0;
  bool found = false;

  for (const LeafEntry& entry : collect_leaf_entries(page)) {
    if (entry.key == key) {
      if (!found) {
        version = static_cast<uint8_t>(entry.lv.cl_ver);
        found = true;
      }
    } else {
      entries.push_back(entry);
    }
  }

  entries.push_back(make_leaf_entry(key, normalized, version));
  std::sort(entries.begin(), entries.end(),
            [](const LeafEntry& a, const LeafEntry& b) {
              return a.key < b.key;
            });
  return entries;
}

inline bool place_leaf_entry(LeafPage& page, const LeafEntry& entry) noexcept {
  LeafEntry* slot = find_leaf_empty(page, entry.key);
  if (slot == nullptr) return false;
  *slot = entry;
  return true;
}

inline void init_leaf_page(LeafPage& page, DeftAddr addr, DeftKey lowest,
                           DeftKey highest, uint8_t is_root) noexcept {
  std::memset(&page, 0, sizeof(page));
  page.hdr.level = 0;
  page.hdr.read_gran = kDeftReadGranFull;
  page.hdr.is_root = is_root;
  page.hdr.my_addr = deft_addr_offset(addr);
  page.hdr.lowest = lowest;
  page.hdr.highest = highest;
}

inline bool fill_leaf_entries(LeafPage& page,
                              const std::vector<LeafEntry>& entries,
                              size_t begin, size_t end) noexcept {
  for (size_t i = begin; i < end; ++i) {
    if (!place_leaf_entry(page, entries[i])) return false;
  }
  return true;
}

inline std::optional<size_t> find_leaf_split_pos(
    const std::vector<LeafEntry>& entries, DeftKey old_lowest,
    DeftKey old_highest) {
  const size_t n = entries.size();
  if (n < 2) {
    throw std::runtime_error("Deft leaf split needs at least two entries");
  }

  const size_t median = n / 2;
  for (size_t delta = 0; delta < n; ++delta) {
    const size_t candidates[2] = {
        median >= delta ? median - delta : n,
        median + delta < n ? median + delta : n,
    };
    for (size_t pos : candidates) {
      if (pos == 0 || pos >= n) continue;
      const DeftKey split_key = entries[pos].key;
      if (entries[pos - 1].key >= split_key) continue;

      LeafPage left;
      LeafPage right;
      init_leaf_page(left, 0, old_lowest, split_key, 0);
      init_leaf_page(right, 0, split_key, old_highest, 0);
      if (fill_leaf_entries(left, entries, 0, pos) &&
          fill_leaf_entries(right, entries, pos, n)) {
        return pos;
      }
    }
  }

  return std::nullopt;
}

inline size_t choose_leaf_split_pos(const std::vector<LeafEntry>& entries,
                                    DeftKey old_lowest,
                                    DeftKey old_highest) {
  if (std::optional<size_t> pos =
          find_leaf_split_pos(entries, old_lowest, old_highest)) {
    return *pos;
  }
  throw std::runtime_error("Deft leaf split has no hash-feasible split point");
}

inline void init_internal_page(InternalPage& page, DeftAddr addr, uint8_t level,
                               DeftKey lowest, DeftKey highest,
                               uint8_t is_root) noexcept {
  std::memset(&page, 0, sizeof(page));
  page.hdr.level = level;
  page.hdr.read_gran = kDeftReadGranQuarter;
  page.hdr.is_root = is_root;
  page.hdr.my_addr = deft_addr_offset(addr);
  page.hdr.lowest = lowest;
  page.hdr.highest = highest;
}

inline void init_internal_root_page(InternalPage& page, DeftAddr addr,
                                    uint8_t level, DeftAddr left,
                                    DeftKey key, DeftAddr right) noexcept {
  init_internal_page(page, addr, level, kDeftMinKey, kDeftMaxKey, 1);
  page.hdr.leftmost_ptr = deft_addr_child_ptr(left);
  page.records[kInternalCardinality - 1] =
      InternalEntry{deft_addr_child_ptr(right), key};
  page.hdr.read_gran = kDeftReadGranFull;
}

inline int group_start(int group) noexcept {
  return group * static_cast<int>(kGroupCardinality);
}

inline int group_largest_idx(int group) noexcept {
  return group_start(group) + static_cast<int>(kGroupCardinality) - 1;
}

inline int internal_key_group(DeftKey key, DeftKey min,
                              DeftKey max) noexcept {
  const long double span =
      static_cast<long double>(max) - static_cast<long double>(min);
  if (span <= 0.0L) return 0;
  const long double pos =
      (static_cast<long double>(key) - static_cast<long double>(min)) /
      (span / static_cast<long double>(kMaxInternalGroup));
  int group = static_cast<int>(pos);
  if (group < 0) return 0;
  if (group >= static_cast<int>(kMaxInternalGroup)) {
    return static_cast<int>(kMaxInternalGroup) - 1;
  }
  return group;
}

inline InternalInsertWindow internal_window_for_gran(uint8_t read_gran,
                                                     int group) noexcept {
  InternalInsertWindow window;
  window.read_gran = read_gran;
  if (read_gran == kDeftReadGranQuarter) {
    window.begin = group_start(group);
    window.count = static_cast<int>(kGroupCardinality);
  } else if (read_gran == kDeftReadGranHalf) {
    window.begin = group < 2 ? 0 : static_cast<int>(kGroupCardinality) * 2;
    window.count = static_cast<int>(kGroupCardinality) * 2;
  } else {
    window.read_gran = kDeftReadGranFull;
    window.begin = 0;
    window.count = static_cast<int>(kInternalCardinality);
  }
  return window;
}

inline int find_internal_empty_idx(const InternalPage& page, int begin,
                                   int count) noexcept {
  const int end =
      std::min(begin + count, static_cast<int>(kInternalCardinality));
  for (int i = begin; i < end; ++i) {
    if (deft_addr_is_null(page.records[i].ptr)) return i;
  }
  return -1;
}

inline bool find_internal_insert_window(const InternalPage& page, DeftKey key,
                                        InternalInsertWindow& out) noexcept {
  const int group = internal_key_group(key, page.hdr.lowest, page.hdr.highest);
  uint8_t candidates[3] = {};
  int candidate_count = 0;
  if (page.hdr.read_gran == kDeftReadGranQuarter) {
    candidates[candidate_count++] = kDeftReadGranQuarter;
    candidates[candidate_count++] = kDeftReadGranHalf;
    candidates[candidate_count++] = kDeftReadGranFull;
  } else if (page.hdr.read_gran == kDeftReadGranHalf) {
    candidates[candidate_count++] = kDeftReadGranHalf;
    candidates[candidate_count++] = kDeftReadGranFull;
  } else {
    candidates[candidate_count++] = kDeftReadGranFull;
  }

  for (int i = 0; i < candidate_count; ++i) {
    InternalInsertWindow window =
        internal_window_for_gran(candidates[i], group);
    window.empty_idx =
        find_internal_empty_idx(page, window.begin, window.count);
    if (window.empty_idx >= 0) {
      out = window;
      return true;
    }
  }
  return false;
}

inline InternalReadSpan internal_read_span(const Header& hdr,
                                           DeftKey key) noexcept {
  InternalReadSpan span;
  span.read_gran = hdr.read_gran;
  if (span.read_gran == kDeftReadGranQuarter) {
    const int group = internal_key_group(key, hdr.lowest, hdr.highest);
    if (group == 0) {
      span.include_leftmost_guard = true;
      span.first_record = -1;
      span.record_count = static_cast<int>(kGroupCardinality) + 1;
    } else {
      span.include_leftmost_guard = false;
      span.first_record = group_start(group) - 1;
      span.record_count = static_cast<int>(kGroupCardinality) + 1;
    }
  } else if (span.read_gran == kDeftReadGranHalf) {
    const int group = internal_key_group(key, hdr.lowest, hdr.highest);
    const int begin = group < 2 ? 0 : static_cast<int>(kGroupCardinality) * 2;
    if (begin == 0) {
      span.include_leftmost_guard = true;
      span.first_record = -1;
      span.record_count = static_cast<int>(kGroupCardinality) * 2 + 1;
    } else {
      span.include_leftmost_guard = false;
      span.first_record = begin - 1;
      span.record_count = static_cast<int>(kGroupCardinality) * 2 + 1;
    }
  } else {
    span.read_gran = kDeftReadGranFull;
    span.include_leftmost_guard = true;
    span.first_record = 0;
    span.record_count = static_cast<int>(kInternalCardinality);
  }
  return span;
}

inline size_t internal_read_span_offset(InternalReadSpan span) noexcept {
  if (span.first_record < 0) {
    return offsetof(InternalPage, records) - sizeof(InternalEntry);
  }
  return offsetof(InternalPage, records) +
         static_cast<size_t>(span.first_record) * sizeof(InternalEntry);
}

inline uint32_t internal_read_span_bytes(InternalReadSpan span) noexcept {
  return static_cast<uint32_t>(
      static_cast<size_t>(span.record_count) * sizeof(InternalEntry));
}

inline std::vector<InternalEntry> collect_internal_entries(
    const InternalPage& page) {
  std::vector<InternalEntry> entries;
  entries.reserve(kInternalCardinality);
  for (const auto& entry : page.records) {
    if (!deft_addr_is_null(entry.ptr)) {
      InternalEntry clean = entry;
      clean.ptr = deft_addr_child_ptr(clean.ptr);
      entries.push_back(clean);
    }
  }
  std::sort(entries.begin(), entries.end(),
            [](const InternalEntry& a, const InternalEntry& b) {
              return a.key < b.key;
            });
  return entries;
}

inline InternalSplitPlan plan_internal_split(
    const std::vector<InternalEntry>& sorted_entries) {
  if (sorted_entries.size() != kInternalCardinality + 1) {
    throw std::runtime_error("Deft internal split expects one overflow entry");
  }

  InternalSplitPlan plan;
  plan.split_pos = kInternalCardinality / 2;
  plan.promote = sorted_entries[plan.split_pos];
  plan.left_entries.assign(sorted_entries.begin(),
                           sorted_entries.begin() + plan.split_pos);
  plan.right_entries.assign(sorted_entries.begin() + plan.split_pos + 1,
                            sorted_entries.end());
  return plan;
}

inline void rebuild_internal_records_segmented(
    InternalPage& page, const std::vector<InternalEntry>& sorted_entries) {
  std::memset(page.records, 0, sizeof(page.records));
  if (sorted_entries.empty()) {
    page.hdr.read_gran = kDeftReadGranQuarter;
    return;
  }

  std::array<std::vector<InternalEntry>, kMaxInternalGroup> groups;
  for (const auto& entry : sorted_entries) {
    groups[static_cast<size_t>(
        internal_key_group(entry.key, page.hdr.lowest, page.hdr.highest))]
        .push_back(entry);
  }

  std::array<int, kMaxInternalGroup> quarter_counts = {};
  for (size_t i = 0; i < groups.size(); ++i) {
    quarter_counts[i] = static_cast<int>(groups[i].size());
  }

  bool use_quarter = true;
  for (int count : quarter_counts) {
    if (count > static_cast<int>(kGroupCardinality)) {
      use_quarter = false;
      break;
    }
  }
  bool seen_prior_entries = quarter_counts[0] > 0;
  for (size_t g = 1; use_quarter && g < groups.size(); ++g) {
    if (quarter_counts[g - 1] == 0 && seen_prior_entries) {
      use_quarter = false;
      break;
    }
    if (quarter_counts[g] > 0) seen_prior_entries = true;
  }

  if (use_quarter) {
    for (int g = 0; g < static_cast<int>(kMaxInternalGroup); ++g) {
      const int group_size = quarter_counts[static_cast<size_t>(g)];
      if (group_size == 0) continue;
      const int start = group_start(g);
      const int largest = group_largest_idx(g);
      for (int i = 0; i < group_size - 1; ++i) {
        page.records[start + i] =
            groups[static_cast<size_t>(g)][static_cast<size_t>(i)];
      }
      page.records[largest] =
          groups[static_cast<size_t>(g)][static_cast<size_t>(group_size - 1)];
    }
    page.hdr.read_gran = kDeftReadGranQuarter;
    return;
  }

  std::array<int, 2> half_counts = {
      quarter_counts[0] + quarter_counts[1],
      quarter_counts[2] + quarter_counts[3],
  };
  if (half_counts[0] <= static_cast<int>(kGroupCardinality * 2) &&
      half_counts[1] <= static_cast<int>(kGroupCardinality * 2)) {
    for (int h = 0; h < 2; ++h) {
      const int group_size = half_counts[static_cast<size_t>(h)];
      if (group_size == 0) continue;
      const int start = h * static_cast<int>(kGroupCardinality) * 2;
      const int largest =
          start + static_cast<int>(kGroupCardinality) * 2 - 1;
      int dst = start;
      int remaining = group_size;
      const int first_group = h * 2;
      for (int g = first_group; g < first_group + 2; ++g) {
        const auto& group = groups[static_cast<size_t>(g)];
        for (const auto& entry : group) {
          if (--remaining == 0) {
            page.records[largest] = entry;
          } else {
            page.records[dst++] = entry;
          }
        }
      }
    }
    page.hdr.read_gran = kDeftReadGranHalf;
    return;
  }

  for (size_t i = 0; i < sorted_entries.size(); ++i) {
    page.records[i] = sorted_entries[i];
  }
  page.hdr.read_gran = kDeftReadGranFull;
}

inline uint8_t rearrange_internal_split_records(
    InternalPage& page, const std::vector<InternalEntry>& sorted_entries,
    DeftKey lowest, DeftKey highest) {
  if (sorted_entries.size() != kInternalCardinality / 2) {
    throw std::runtime_error(
        "Deft internal split rearrange expects half-page entries");
  }
  page.hdr.lowest = lowest;
  page.hdr.highest = highest;
  rebuild_internal_records_segmented(page, sorted_entries);
  return page.hdr.read_gran;
}

inline void set_internal_page_version(InternalPage& page,
                                      uint8_t version) noexcept {
  version &= static_cast<uint8_t>(kDeftAddrClVerMask);
  page.hdr.version = version;
  for (int i = 0; i < static_cast<int>(kInternalCardinality);
       i += kInternalEntryPerCacheLine) {
    page.records[i].ptr = deft_addr_with_cl_ver(page.records[i].ptr, version);
  }
}

inline bool internal_span_consistent(const InternalPage& page,
                                     InternalReadSpan span, uint8_t version,
                                     uint8_t* actual_version =
                                         nullptr) noexcept {
  int start = span.first_record;
  const int end = span.first_record + span.record_count;
  if (start < 0) start = 0;
  const int first_cache =
      ((start + kInternalEntryPerCacheLine - 1) /
       kInternalEntryPerCacheLine) *
      kInternalEntryPerCacheLine;
  for (int i = first_cache;
       i < end && i < static_cast<int>(kInternalCardinality);
       i += kInternalEntryPerCacheLine) {
    const uint8_t observed = deft_addr_cl_ver(page.records[i].ptr);
    if (observed != (version & kDeftAddrClVerMask)) {
      if (actual_version != nullptr) *actual_version = observed;
      return false;
    }
  }
  return true;
}

inline DeftAddr find_child_addr(const InternalPage& page,
                                DeftKey key) noexcept {
  DeftAddr best = deft_addr_child_ptr(page.hdr.leftmost_ptr);
  DeftKey best_key = kDeftMinKey;
  bool have_best_key = false;
  for (const auto& entry : page.records) {
    if (deft_addr_is_null(entry.ptr)) continue;
    if (entry.key <= key && (!have_best_key || entry.key >= best_key)) {
      best = deft_addr_child_ptr(entry.ptr);
      best_key = entry.key;
      have_best_key = true;
    }
  }
  return best;
}

inline DeftAddr find_child_addr(const InternalPage& page, DeftKey key,
                                InternalReadSpan span) noexcept {
  DeftAddr best = kNullAddr;
  DeftKey best_key = kDeftMinKey;
  bool have_best_key = false;
  const auto consider = [&](DeftAddr ptr, DeftKey entry_key) {
    if (deft_addr_is_null(ptr)) return;
    if (entry_key <= key && (!have_best_key || entry_key >= best_key)) {
      best = deft_addr_child_ptr(ptr);
      best_key = entry_key;
      have_best_key = true;
    }
  };

  if (span.include_leftmost_guard) {
    consider(page.hdr.leftmost_ptr, page.hdr.lowest);
  }
  const int end = span.first_record + span.record_count;
  for (int idx = span.first_record; idx < end; ++idx) {
    if (idx < 0 || idx >= static_cast<int>(kInternalCardinality)) continue;
    const InternalEntry& entry = page.records[idx];
    consider(entry.ptr, entry.key);
  }
  return best == kNullAddr ? deft_addr_child_ptr(page.hdr.leftmost_ptr) : best;
}

inline DeftAddr find_child_addr_by_read_gran(const InternalPage& page,
                                             DeftKey key) noexcept {
  return find_child_addr(page, key, internal_read_span(page.hdr, key));
}

inline InternalChildSearch find_child_with_bounds(const InternalPage& page,
                                                  DeftKey key,
                                                  InternalReadSpan span) noexcept {
  InternalChildSearch result;
  DeftKey best_key = kDeftMinKey;
  bool have_best_key = false;

  const auto consider_lower = [&](DeftAddr ptr, DeftKey entry_key) {
    if (deft_addr_is_null(ptr)) return;
    if (entry_key <= key && (!have_best_key || entry_key >= best_key)) {
      result.addr = deft_addr_child_ptr(ptr);
      result.lower = entry_key;
      best_key = entry_key;
      have_best_key = true;
    }
  };
  const auto consider_upper = [&](DeftAddr ptr, DeftKey entry_key) {
    if (deft_addr_is_null(ptr)) return;
    if (entry_key > key && (!result.upper_known || entry_key < result.upper)) {
      result.upper = entry_key;
      result.upper_known = true;
    }
  };

  if (span.include_leftmost_guard) {
    consider_lower(page.hdr.leftmost_ptr, page.hdr.lowest);
    consider_upper(page.hdr.leftmost_ptr, page.hdr.lowest);
  }
  const int end = span.first_record + span.record_count;
  for (int idx = span.first_record; idx < end; ++idx) {
    if (idx < 0 || idx >= static_cast<int>(kInternalCardinality)) continue;
    const InternalEntry& entry = page.records[idx];
    consider_lower(entry.ptr, entry.key);
    consider_upper(entry.ptr, entry.key);
  }

  if (!have_best_key) {
    result.addr = deft_addr_child_ptr(page.hdr.leftmost_ptr);
    result.lower = page.hdr.lowest;
  }
  return result;
}

} // namespace index_bench::deft
