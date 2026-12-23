#pragma once

#include "deft/deft_node.h"
#include "storage/index_kv.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <vector>

namespace index_bench::deft {

using DeftRecordPtr = DeftValue;
constexpr DeftRecordPtr kDeftNullRecordPtr = 0;

inline int compare_deft_keys(Slice lhs, Slice rhs) noexcept {
  const size_t common =
      std::min(static_cast<size_t>(lhs.len), static_cast<size_t>(rhs.len));
  const int cmp = common == 0 ? 0 : std::memcmp(lhs.data, rhs.data, common);
  if (cmp != 0) return cmp;
  if (lhs.len < rhs.len) return -1;
  if (lhs.len > rhs.len) return 1;
  return 0;
}

inline uint64_t hash_deft_key(Slice key) noexcept {
  uint64_t hash = 14695981039346656037ULL;
  for (uint64_t i = 0; i < key.len; ++i) {
    hash ^= static_cast<uint8_t>(key.data[i]);
    hash *= 1099511628211ULL;
  }
  return hash;
}

// Order-preserving prefix used only to choose a segmented internal-node read
// window. Equal normalized values must still be disambiguated by reading and
// comparing the complete separator record.
inline uint64_t normalize_deft_key(Slice key) noexcept {
  uint64_t normalized = 0;
  const uint64_t bytes = std::min<uint64_t>(key.len, sizeof(normalized));
  for (uint64_t i = 0; i < bytes; ++i) {
    normalized = (normalized << 8) |
                 static_cast<uint8_t>(key.data[i]);
  }
  normalized <<= (sizeof(normalized) - bytes) * 8;
  return normalized;
}

// Variable-key counterpart of Header. lowest_key/highest_key point to
// immutable key records; null means -infinity for lowest and +infinity for
// highest. The normalized prefixes are hints, never correctness metadata.
struct alignas(64) DeftByteHeader {
  uint32_t crc = 0;
  uint32_t lowest_norm = 0;
  DeftAddr sibling_ptr = kNullAddr;
  DeftAddr leftmost_ptr = kNullAddr;
  DeftAddr my_addr = kNullAddr;
  DeftRecordPtr lowest_key = kDeftNullRecordPtr;
  DeftRecordPtr highest_key = kDeftNullRecordPtr;
  uint32_t highest_norm = 0;
  uint8_t version = 0;
  uint8_t read_gran = kDeftReadGranFull;
  uint8_t level = 0;
  uint8_t is_root = 0;
  uint8_t cache_read_gran[kMaxInternalGroup] = {};
  uint8_t grp_in_cache[kMaxInternalGroup] = {};
};

static_assert(sizeof(DeftByteHeader) == kHeaderSize);

struct DeftByteInternalEntry {
  DeftAddr ptr = kNullAddr;
  DeftRecordPtr separator = kDeftNullRecordPtr;

  [[nodiscard]] bool empty() const noexcept {
    return deft_addr_is_null(ptr);
  }
};

static_assert(sizeof(DeftByteInternalEntry) == 16);

struct DeftByteLeafEntry {
  LeafValue record;
  uint64_t hash = 0;

  [[nodiscard]] bool empty() const noexcept { return record.val == 0; }
  [[nodiscard]] bool installing() const noexcept {
    return record.val == kDeftValueInstalling;
  }
  [[nodiscard]] bool valid() const noexcept {
    return deft_value_is_remote_record(record.val);
  }
  [[nodiscard]] bool valid(bool inline_fixed_kv) const noexcept {
    return inline_fixed_kv
               ? record.val != kDeftValueNull &&
                     record.val != kDeftValueInstalling
               : valid();
  }
  void clear() noexcept {
    record.raw = 0;
    hash = 0;
  }
};

static_assert(sizeof(DeftByteLeafEntry) == 16);

struct DeftByteLeafEntryGroup {
  DeftByteLeafEntry front[kAssociativity];
  DeftByteLeafEntry overflow[kAssociativity];
  DeftByteLeafEntry back[kAssociativity];
};

static_assert(sizeof(DeftByteLeafEntryGroup) == 192);

struct DeftByteLeafPage {
  DeftByteHeader hdr;
  DeftByteLeafEntryGroup groups[kNumGroup];
};

static_assert(sizeof(DeftByteLeafPage) == kPageSize);

struct DeftByteInternalPage {
  DeftByteHeader hdr;
  DeftByteInternalEntry records[kInternalCardinality];
};

static_assert(sizeof(DeftByteInternalPage) == kPageSize);

inline DeftAddr deft_byte_child_addr_from_header(
    DeftAddr addr, const DeftByteHeader& hdr) noexcept {
  return deft_addr_with_child_meta(addr, hdr.version, hdr.read_gran);
}

inline void set_deft_byte_leaf_page_version(DeftByteLeafPage& page,
                                            uint8_t version) noexcept {
  version &= static_cast<uint8_t>(kDeftAddrClVerMask);
  page.hdr.version = version;
  for (auto& group : page.groups) {
    group.front[0].record.cl_ver = version;
    group.overflow[0].record.cl_ver = version;
    group.back[0].record.cl_ver = version;
  }
}

inline bool deft_byte_leaf_bucket_pair_consistent(
    const DeftByteLeafPage& page, uint64_t hash, uint8_t version) noexcept {
  const int bucket = static_cast<int>(hash % kNumBucket);
  const DeftByteLeafEntryGroup& group = page.groups[bucket_group_id(bucket)];
  const DeftByteLeafEntry* main =
      bucket_is_front(bucket) ? group.front : group.back;
  const uint8_t expected = version & kDeftAddrClVerMask;
  return main[0].record.cl_ver == expected &&
         group.overflow[0].record.cl_ver == expected;
}

inline void set_deft_byte_internal_page_version(DeftByteInternalPage& page,
                                                uint8_t version) noexcept {
  version &= static_cast<uint8_t>(kDeftAddrClVerMask);
  page.hdr.version = version;
  for (int i = 0; i < static_cast<int>(kInternalCardinality);
       i += kInternalEntryPerCacheLine) {
    page.records[i].ptr = deft_addr_with_cl_ver(page.records[i].ptr, version);
  }
}

inline bool deft_byte_internal_page_consistent(
    const DeftByteInternalPage& page, uint8_t version) noexcept {
  const uint8_t expected = version & kDeftAddrClVerMask;
  if ((page.hdr.version & kDeftAddrClVerMask) != expected) return false;
  for (int i = 0; i < static_cast<int>(kInternalCardinality);
       i += kInternalEntryPerCacheLine) {
    if (deft_addr_cl_ver(page.records[i].ptr) != expected) return false;
  }
  return true;
}

inline int deft_byte_hash_bucket(uint64_t hash) noexcept {
  return static_cast<int>(hash % kNumBucket);
}

inline size_t deft_byte_leaf_group_index(uint64_t hash) noexcept {
  return static_cast<size_t>(
      bucket_group_id(deft_byte_hash_bucket(hash)));
}

inline size_t deft_byte_leaf_group_offset(uint64_t hash) noexcept {
  return offsetof(DeftByteLeafPage, groups) +
         deft_byte_leaf_group_index(hash) *
             sizeof(DeftByteLeafEntryGroup);
}

inline DeftByteLeafEntry* deft_byte_main_bucket(DeftByteLeafPage& page,
                                                int bucket) noexcept {
  DeftByteLeafEntryGroup& group = page.groups[bucket_group_id(bucket)];
  return bucket_is_front(bucket) ? group.front : group.back;
}

inline DeftByteLeafEntry* deft_byte_overflow_bucket(
    DeftByteLeafPage& page, int bucket) noexcept {
  return page.groups[bucket_group_id(bucket)].overflow;
}

inline std::array<DeftByteLeafEntry*, kAssociativity * 2>
deft_byte_leaf_candidates(DeftByteLeafPage& page, uint64_t hash,
                          bool inline_fixed_kv = false,
                          bool leaf_hash_filter = true,
                          uint64_t* hash_checks = nullptr,
                          uint64_t* hash_rejects = nullptr) noexcept {
  std::array<DeftByteLeafEntry*, kAssociativity * 2> candidates{};
  const int bucket = deft_byte_hash_bucket(hash);
  DeftByteLeafEntry* main = deft_byte_main_bucket(page, bucket);
  DeftByteLeafEntry* overflow = deft_byte_overflow_bucket(page, bucket);
  const auto select = [&](DeftByteLeafEntry& entry) noexcept {
    if (!entry.valid(inline_fixed_kv)) return false;
    if (inline_fixed_kv || !leaf_hash_filter) return true;
    if (hash_checks != nullptr) ++*hash_checks;
    if (entry.hash == hash) return true;
    if (hash_rejects != nullptr) ++*hash_rejects;
    return false;
  };
  for (uint32_t i = 0; i < kAssociativity; ++i) {
    candidates[i] = select(main[i]) ? &main[i] : nullptr;
    candidates[kAssociativity + i] =
        select(overflow[i]) ? &overflow[i] : nullptr;
  }
  return candidates;
}

inline DeftByteLeafEntry* find_deft_byte_leaf_empty(
    DeftByteLeafPage& page, uint64_t hash) noexcept {
  const int bucket = deft_byte_hash_bucket(hash);
  DeftByteLeafEntry* main = deft_byte_main_bucket(page, bucket);
  for (uint32_t i = 0; i < kAssociativity; ++i) {
    if (main[i].empty()) return &main[i];
  }
  DeftByteLeafEntry* overflow = deft_byte_overflow_bucket(page, bucket);
  for (uint32_t i = 0; i < kAssociativity; ++i) {
    if (overflow[i].empty()) return &overflow[i];
  }
  return nullptr;
}

inline std::vector<DeftByteLeafEntry> collect_deft_byte_leaf_entries(
    const DeftByteLeafPage& page, bool inline_fixed_kv = false) {
  std::vector<DeftByteLeafEntry> entries;
  entries.reserve(kLeafCardinality);
  for (const auto& group : page.groups) {
    for (const auto& entry : group.front) {
      if (entry.valid(inline_fixed_kv)) entries.push_back(entry);
    }
    for (const auto& entry : group.overflow) {
      if (entry.valid(inline_fixed_kv)) entries.push_back(entry);
    }
    for (const auto& entry : group.back) {
      if (entry.valid(inline_fixed_kv)) entries.push_back(entry);
    }
  }
  return entries;
}

}  // namespace index_bench::deft
