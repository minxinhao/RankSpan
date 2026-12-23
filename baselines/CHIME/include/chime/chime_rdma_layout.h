#pragma once

#include "mart_common/record_store.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <utility>
#include <vector>

namespace chime_index {

inline constexpr uint32_t kChimeLeafSpanSize = 64;
inline constexpr uint32_t kChimeInternalSpanSize = 64;
inline constexpr uint32_t kChimeNeighborSize = 8;
inline constexpr uint32_t kChimeInvalidNodeId =
    std::numeric_limits<uint32_t>::max();
inline constexpr uint32_t kChimePackedAddrAlignBits = 8;

constexpr uint64_t chime_align_up(uint64_t value, uint64_t alignment) {
  return (value + alignment - 1) & ~(alignment - 1);
}

inline bool chime_packed_record_header_fits(
    uint64_t embedded_bytes, const mart::PackedKVHeader &header) {
  if (embedded_bytes < sizeof(mart::PackedKVHeader)) return false;
  const uint64_t payload_bytes =
      embedded_bytes - sizeof(mart::PackedKVHeader);
  if (header.key_len > payload_bytes) return false;
  return header.value_len <= payload_bytes - header.key_len;
}

class ChimePackedGAddr {
public:
  static constexpr uint32_t kMemIdBits = 8;
  static constexpr uint32_t kOffsetBits = 48 - kChimePackedAddrAlignBits;
  static constexpr uint64_t kMemIdMask = (1ULL << kMemIdBits) - 1;
  static constexpr uint64_t kOffsetMask = (1ULL << kOffsetBits) - 1;
  static constexpr uint64_t kRawMask = (1ULL << (kMemIdBits + kOffsetBits)) - 1;

  ChimePackedGAddr() = default;

  static ChimePackedGAddr pack(uint8_t mem_id, uint64_t p_addr) {
    assert((p_addr & ((1ULL << kChimePackedAddrAlignBits) - 1)) == 0);
    const uint64_t offset_units = p_addr >> kChimePackedAddrAlignBits;
    assert(offset_units <= kOffsetMask);
    ChimePackedGAddr addr;
    addr.raw_ = (offset_units << kMemIdBits) | mem_id;
    return addr;
  }

  static ChimePackedGAddr from_raw(uint64_t raw) {
    assert((raw & ~kRawMask) == 0);
    ChimePackedGAddr addr;
    addr.raw_ = raw;
    return addr;
  }

  bool valid() const { return raw_ != 0; }

  uint8_t mem_id() const { return static_cast<uint8_t>(raw_ & kMemIdMask); }

  uint64_t p_addr() const {
    return ((raw_ >> kMemIdBits) & kOffsetMask)
           << kChimePackedAddrAlignBits;
  }

  uint64_t raw() const { return raw_; }

  friend bool operator==(ChimePackedGAddr lhs, ChimePackedGAddr rhs) {
    return lhs.raw_ == rhs.raw_;
  }

private:
  uint64_t raw_ = 0;
};

class ChimePackedVersion {
public:
  ChimePackedVersion() = default;
  ChimePackedVersion(uint8_t node_version, uint8_t entry_version)
      : raw_(static_cast<uint8_t>(((entry_version & 0x0f) << 4) |
                                  (node_version & 0x0f))) {}

  static ChimePackedVersion from_raw(uint8_t raw) {
    ChimePackedVersion version;
    version.raw_ = raw;
    return version;
  }

  uint8_t node_version() const { return raw_ & 0x0f; }

  uint8_t entry_version() const { return (raw_ >> 4) & 0x0f; }

  uint8_t raw() const { return raw_; }

  friend bool operator==(ChimePackedVersion lhs, ChimePackedVersion rhs) {
    return lhs.raw_ == rhs.raw_;
  }

  friend bool operator!=(ChimePackedVersion lhs, ChimePackedVersion rhs) {
    return !(lhs == rhs);
  }

  void bump_node_version() {
    *this = ChimePackedVersion(static_cast<uint8_t>(node_version() + 1),
                               entry_version());
  }

  void bump_entry_version() {
    *this = ChimePackedVersion(node_version(),
                               static_cast<uint8_t>(entry_version() + 1));
  }

private:
  uint8_t raw_ = 0;
};

class ChimeValock {
public:
  static constexpr uint32_t kLeafSpanSize = kChimeLeafSpanSize;
  static constexpr uint32_t kInternalSpanSize = kChimeInternalSpanSize;
  static constexpr uint32_t kMaxKeyIdxBits = 6;
  static constexpr uint32_t kVacancyBits = 63 - kMaxKeyIdxBits;
  static constexpr uint64_t kVacancyMask = (1ULL << kVacancyBits) - 1;
  static constexpr uint64_t kMaxKeyIdxMask = (1ULL << kMaxKeyIdxBits) - 1;
  static constexpr uint64_t kLockMask = 1ULL << 63;

  ChimeValock() = default;

  ChimeValock(uint64_t vacancy_bitmap, uint64_t max_key_idx)
      : raw_((vacancy_bitmap & kVacancyMask) |
             ((max_key_idx & kMaxKeyIdxMask) << kVacancyBits)) {}

  static ChimeValock from_raw(uint64_t raw) {
    ChimeValock lock;
    lock.raw_ = raw;
    return lock;
  }

  static ChimeValock unlocked(uint64_t max_key_idx) {
    return ChimeValock(0, max_key_idx);
  }

  uint64_t raw() const { return raw_; }

  bool locked() const { return (raw_ & kLockMask) != 0; }

  void set_locked() { raw_ |= kLockMask; }

  void clear_locked() { raw_ &= ~kLockMask; }

  uint64_t vacancy_bitmap() const { return raw_ & kVacancyMask; }

  uint32_t max_key_idx() const {
    return static_cast<uint32_t>((raw_ >> kVacancyBits) & kMaxKeyIdxMask);
  }

  void update_max_key_idx(uint64_t idx) {
    assert(idx <= kMaxKeyIdxMask);
    raw_ = (raw_ & ~(kMaxKeyIdxMask << kVacancyBits)) |
           ((idx & kMaxKeyIdxMask) << kVacancyBits);
  }

  uint32_t read_entry_num(uint32_t start_idx, bool is_leaf) const {
    const uint32_t span_size = is_leaf ? kLeafSpanSize : kInternalSpanSize;
    assert(start_idx < span_size);
    const uint32_t start_bucket = find_bucket(start_idx, span_size);

    for (uint32_t i = 0; i < kVacancyBits; ++i) {
      const uint32_t bucket = (start_bucket + i) % kVacancyBits;
      if (bucket_is_set(bucket)) {
        continue;
      }
      const auto [l_idx, r_idx] = bucket_range(bucket, span_size);
      if (start_idx > l_idx) {
        continue;
      }
      const uint32_t entry_num = (r_idx + span_size - start_idx + 1) % span_size;
      return entry_num == 0 ? span_size : entry_num;
    }
    return span_size;
  }

  void update_vacancy(uint32_t l_idx, uint32_t r_idx,
                      const std::vector<uint32_t> &empty_idxes,
                      bool is_leaf = true) {
    const uint32_t span_size = is_leaf ? kLeafSpanSize : kInternalSpanSize;
    assert(l_idx < span_size);
    assert(r_idx < span_size);
    const uint32_t l_bucket = find_bucket(l_idx, span_size);
    const uint32_t r_bucket = find_bucket(r_idx, span_size);

    if (l_bucket <= r_bucket) {
      for (uint32_t bucket = l_bucket; bucket <= r_bucket; ++bucket) {
        set_bucket(bucket);
      }
    } else {
      for (uint32_t bucket = 0; bucket <= r_bucket; ++bucket) {
        set_bucket(bucket);
      }
      for (uint32_t bucket = l_bucket; bucket < kVacancyBits; ++bucket) {
        set_bucket(bucket);
      }
    }

    for (uint32_t empty_idx : empty_idxes) {
      assert(empty_idx < span_size);
      clear_bucket(find_bucket(empty_idx, span_size));
    }
  }

private:
  static uint32_t find_bucket(uint32_t entry_idx, uint32_t span_size) {
    assert(entry_idx < span_size);
    const uint32_t avg_per_bucket = span_size / kVacancyBits;
    const uint32_t rich_bucket_num = span_size % kVacancyBits;
    const uint32_t rich_entry_end = rich_bucket_num * (avg_per_bucket + 1);
    if (entry_idx >= rich_entry_end) {
      return entry_idx - rich_entry_end + rich_bucket_num;
    }
    return entry_idx / (avg_per_bucket + 1);
  }

  static std::pair<uint32_t, uint32_t> bucket_range(uint32_t bucket,
                                                    uint32_t span_size) {
    assert(bucket < kVacancyBits);
    const uint32_t rich_bucket_num = span_size % kVacancyBits;
    const uint32_t avg_per_bucket = span_size / kVacancyBits;
    const auto first = [&](uint32_t bucket_id) {
      if (bucket_id < rich_bucket_num) {
        return bucket_id * (avg_per_bucket + 1);
      }
      return bucket_id * avg_per_bucket + rich_bucket_num;
    };
    const uint32_t l_idx = first(bucket);
    const uint32_t r_idx = std::min(first(bucket + 1) - 1, span_size - 1);
    return {l_idx, r_idx};
  }

  bool bucket_is_set(uint32_t bucket) const {
    return (raw_ & (1ULL << bucket)) != 0;
  }

  void set_bucket(uint32_t bucket) {
    assert(bucket < kVacancyBits);
    raw_ |= 1ULL << bucket;
  }

  void clear_bucket(uint32_t bucket) {
    assert(bucket < kVacancyBits);
    raw_ &= ~(1ULL << bucket);
  }

  uint64_t raw_ = 0;
};

inline uint64_t chime_pack_record_pointer(mart::KVRecordPointer pointer) {
  return pointer.packed();
}

inline mart::KVRecordPointer chime_unpack_record_pointer(uint64_t raw) {
  return mart::KVRecordPointer::from_packed(raw);
}

#pragma pack(push, 1)
inline constexpr uint8_t kChimePayloadEmpty = 0;
inline constexpr uint8_t kChimePayloadRecord = 1;
inline constexpr uint8_t kChimePayloadInline8 = 2;

struct ChimeRemoteKeyRef {
  uint8_t kind = kChimePayloadEmpty;
  // A key is represented either by an out-of-place record pointer or by an
  // inline 8-byte key.  These states are mutually exclusive, so sharing their
  // storage avoids carrying eight dead bytes in every fence and separator.
  union {
    uint64_t record = 0;
    uint64_t inline_key;
  };
};

struct ChimeRemoteLeafHeader {
  uint8_t version = 0;
  uint8_t level = 0;
  uint8_t valid = 1;
  uint64_t sibling = 0;
  ChimeRemoteKeyRef low_fence;
  ChimeRemoteKeyRef high_fence;
};

struct ChimeRemoteLeafEntry {
  struct RecordPayload {
    uint64_t record = 0;
    uint64_t key_hash = 0;
  };

  struct InlinePayload {
    uint64_t key = 0;
    uint64_t value = 0;
  };

  uint8_t version = 0;
  uint16_t hop_bitmap = 0;
  uint8_t payload_kind = kChimePayloadEmpty;
  // Variable records and inline-8 KV pairs never coexist.  Keep the wire entry
  // compact while preserving both fast paths.
  union {
    // Keep record as an alias for the first eight bytes so existing page
    // encoding helpers and diagnostics remain source-compatible.
    uint64_t record = 0;
    RecordPayload record_payload;
    InlinePayload inline_payload;
  };
};

struct ChimeRemoteLeafPage {
  ChimeRemoteLeafHeader header;
  ChimeRemoteLeafEntry records[kChimeLeafSpanSize];
};

struct ChimeRemoteInternalHeader {
  uint8_t version = 0;
  uint8_t level = 1;
  uint8_t valid = 1;
  uint64_t sibling = 0;
  uint64_t leftmost_child = 0;
  uint64_t sibling_leftmost_child = 0;
  ChimeRemoteKeyRef low_fence;
  ChimeRemoteKeyRef high_fence;
};

struct ChimeRemoteInternalEntry {
  uint8_t version = 0;
  ChimeRemoteKeyRef separator;
  uint64_t child = 0;
};

struct ChimeRemoteInternalPage {
  ChimeRemoteInternalHeader header;
  ChimeRemoteInternalEntry records[kChimeInternalSpanSize];
};
#pragma pack(pop)

static_assert(sizeof(ChimePackedVersion) == 1);
static_assert(sizeof(ChimeRemoteKeyRef) == 9);
static_assert(sizeof(ChimeRemoteLeafHeader) == 29);
static_assert(sizeof(ChimeRemoteLeafEntry) == 20);
static_assert(sizeof(ChimeRemoteInternalHeader) == 45);
static_assert(sizeof(ChimeRemoteInternalEntry) == 18);

inline constexpr uint64_t kChimeCachelineBytes = 64;
inline constexpr uint64_t kChimeCachelineVersionBytes =
    sizeof(ChimePackedVersion);
inline constexpr uint64_t kChimeCachelineDataBytes =
    kChimeCachelineBytes - kChimeCachelineVersionBytes;

constexpr uint64_t chime_cacheline_versioned_size(uint64_t decoded_bytes) {
  if (decoded_bytes <= kChimeCachelineBytes) {
    return decoded_bytes;
  }

  const uint64_t tail_bytes = decoded_bytes - kChimeCachelineBytes;
  const uint64_t tail_cachelines =
      (tail_bytes + kChimeCachelineDataBytes - 1) /
      kChimeCachelineDataBytes;
  return chime_align_up(
      decoded_bytes + tail_cachelines * kChimeCachelineVersionBytes,
      sizeof(uint64_t));
}

constexpr uint64_t chime_cacheline_encoded_offset(uint64_t decoded_offset,
                                                  uint64_t decoded_bytes) {
  const uint64_t first_offset =
      std::min(kChimeCachelineBytes, decoded_bytes);
  if (decoded_offset < first_offset) {
    return decoded_offset;
  }

  const uint64_t tail_offset = decoded_offset - first_offset;
  const uint64_t version_count =
      (tail_offset + kChimeCachelineDataBytes - 1) /
      kChimeCachelineDataBytes;
  return decoded_offset + version_count * kChimeCachelineVersionBytes;
}

struct ChimeVersionedRange {
  uint64_t encoded_offset = 0;
  uint32_t encoded_bytes = 0;
  uint32_t first_decoded_bytes = 0;
};

struct ChimeVersionedSegment {
  uint64_t encoded_offset = 0;
  uint32_t encoded_bytes = 0;
  uint64_t decoded_offset = 0;
  uint32_t decoded_bytes = 0;
  uint32_t first_decoded_bytes = 0;
  uint32_t start_idx = 0;
  uint32_t entry_count = 0;
};

struct ChimeVersionedSegmentPlan {
  std::array<ChimeVersionedSegment, 2> segments{};
  uint32_t segment_count = 0;
};

inline ChimeVersionedRange
chime_cacheline_versioned_range(uint64_t decoded_offset,
                                uint64_t decoded_bytes,
                                uint64_t decoded_total_bytes) {
  assert(decoded_offset <= decoded_total_bytes);
  assert(decoded_bytes <= decoded_total_bytes - decoded_offset);

  ChimeVersionedRange range;
  range.encoded_offset =
      chime_cacheline_encoded_offset(decoded_offset, decoded_total_bytes);
  range.encoded_bytes = static_cast<uint32_t>(
      chime_cacheline_encoded_offset(decoded_offset + decoded_bytes,
                                     decoded_total_bytes) -
      range.encoded_offset);

  const uint64_t first_offset =
      std::min(kChimeCachelineBytes, decoded_total_bytes);
  if (decoded_offset < first_offset) {
    range.first_decoded_bytes = static_cast<uint32_t>(
        std::min(first_offset - decoded_offset, decoded_bytes));
  } else {
    const uint64_t offset_in_block =
        (decoded_offset - first_offset) % kChimeCachelineDataBytes;
    if (offset_in_block == 0) {
      range.first_decoded_bytes = 0;
    } else {
      range.first_decoded_bytes = static_cast<uint32_t>(
          std::min(kChimeCachelineDataBytes - offset_in_block,
                   decoded_bytes));
    }
  }
  return range;
}

inline constexpr uint64_t kChimeRemoteLeafBytes =
    sizeof(ChimeRemoteLeafPage);
inline constexpr uint64_t kChimeVersionedLeafBytes =
    chime_cacheline_versioned_size(kChimeRemoteLeafBytes);
inline constexpr uint64_t kChimeRemoteLeafLockOffset =
    chime_align_up(kChimeRemoteLeafBytes, sizeof(uint64_t));
inline constexpr uint64_t kChimeVersionedLeafLockOffset =
    chime_align_up(kChimeVersionedLeafBytes, sizeof(uint64_t));
inline constexpr uint64_t kChimeRemoteLeafAllocBytes =
    kChimeRemoteLeafLockOffset + sizeof(uint64_t);
inline constexpr uint64_t kChimeVersionedLeafAllocBytes =
    kChimeVersionedLeafLockOffset + sizeof(uint64_t);
inline constexpr uint64_t kChimeRemoteInternalBytes =
    sizeof(ChimeRemoteInternalPage);
inline constexpr uint64_t kChimeVersionedInternalBytes =
    chime_cacheline_versioned_size(kChimeRemoteInternalBytes);
inline constexpr uint64_t kChimeRemoteInternalLockOffset =
    chime_align_up(kChimeRemoteInternalBytes, sizeof(uint64_t));
inline constexpr uint64_t kChimeVersionedInternalLockOffset =
    chime_align_up(kChimeVersionedInternalBytes, sizeof(uint64_t));
inline constexpr uint64_t kChimeRemoteInternalAllocBytes =
    kChimeRemoteInternalLockOffset + sizeof(uint64_t);
inline constexpr uint64_t kChimeVersionedInternalAllocBytes =
    kChimeVersionedInternalLockOffset + sizeof(uint64_t);

static_assert(kChimeRemoteLeafLockOffset % sizeof(uint64_t) == 0);
static_assert(kChimeRemoteInternalLockOffset % sizeof(uint64_t) == 0);
static_assert(kChimeVersionedLeafLockOffset % sizeof(uint64_t) == 0);
static_assert(kChimeVersionedInternalLockOffset % sizeof(uint64_t) == 0);

struct ChimeRemoteSegment {
  uint64_t offset = 0;
  uint32_t bytes = 0;
  uint32_t start_idx = 0;
  uint32_t entry_count = 0;
};

struct ChimeRemoteSegmentPlan {
  std::array<ChimeRemoteSegment, 2> segments{};
  uint32_t segment_count = 0;
};

struct ChimeLeafEntryRange {
  uint32_t start_idx = 0;
  uint32_t entry_count = 0;
};

constexpr uint64_t chime_leaf_entry_offset(uint32_t idx) {
  return sizeof(ChimeRemoteLeafHeader) +
         static_cast<uint64_t>(idx) * sizeof(ChimeRemoteLeafEntry);
}

constexpr uint64_t chime_internal_entry_offset(uint32_t idx) {
  return sizeof(ChimeRemoteInternalHeader) +
         static_cast<uint64_t>(idx) * sizeof(ChimeRemoteInternalEntry);
}

inline ChimeRemoteSegmentPlan chime_leaf_entry_segment_plan(uint32_t start_idx,
                                                            uint32_t count) {
  assert(start_idx < kChimeLeafSpanSize);
  assert(count > 0 && count <= kChimeLeafSpanSize);

  ChimeRemoteSegmentPlan plan;
  const uint32_t right_count =
      std::min(count, kChimeLeafSpanSize - start_idx);
  plan.segments[0] = ChimeRemoteSegment{
      chime_leaf_entry_offset(start_idx),
      right_count * static_cast<uint32_t>(sizeof(ChimeRemoteLeafEntry)),
      start_idx,
      right_count};
  plan.segment_count = 1;

  const uint32_t left_count = count - right_count;
  if (left_count != 0) {
    plan.segments[1] =
        ChimeRemoteSegment{chime_leaf_entry_offset(0),
                           left_count *
                               static_cast<uint32_t>(sizeof(ChimeRemoteLeafEntry)),
                           0,
                           left_count};
    plan.segment_count = 2;
  }
  return plan;
}

inline ChimeVersionedSegmentPlan
chime_leaf_entry_versioned_segment_plan(uint32_t start_idx, uint32_t count) {
  const ChimeRemoteSegmentPlan decoded_plan =
      chime_leaf_entry_segment_plan(start_idx, count);

  ChimeVersionedSegmentPlan plan;
  plan.segment_count = decoded_plan.segment_count;
  for (uint32_t i = 0; i < decoded_plan.segment_count; ++i) {
    const ChimeRemoteSegment &decoded = decoded_plan.segments[i];
    const ChimeVersionedRange range = chime_cacheline_versioned_range(
        decoded.offset, decoded.bytes, kChimeRemoteLeafBytes);
    plan.segments[i] = ChimeVersionedSegment{
        range.encoded_offset,
        range.encoded_bytes,
        decoded.offset,
        decoded.bytes,
        range.first_decoded_bytes,
        decoded.start_idx,
        decoded.entry_count};
  }
  return plan;
}

inline std::vector<ChimeLeafEntryRange> chime_merge_leaf_entry_ranges(
    const std::vector<ChimeLeafEntryRange> &ranges) {
  std::array<bool, kChimeLeafSpanSize> selected{};
  for (const ChimeLeafEntryRange &range : ranges) {
    assert(range.start_idx < kChimeLeafSpanSize);
    assert(range.entry_count > 0 &&
           range.entry_count <= kChimeLeafSpanSize);
    for (uint32_t i = 0; i < range.entry_count; ++i) {
      selected[(range.start_idx + i) % kChimeLeafSpanSize] = true;
    }
  }

  std::vector<ChimeLeafEntryRange> merged;
  for (uint32_t idx = 0; idx < kChimeLeafSpanSize;) {
    if (!selected[idx]) {
      ++idx;
      continue;
    }
    const uint32_t start = idx;
    while (idx < kChimeLeafSpanSize && selected[idx]) {
      ++idx;
    }
    merged.push_back(ChimeLeafEntryRange{start, idx - start});
  }
  return merged;
}

inline std::vector<ChimeVersionedSegment>
chime_leaf_entry_versioned_segments_from_ranges(
    const std::vector<ChimeLeafEntryRange> &ranges) {
  std::vector<ChimeVersionedSegment> segments;
  const std::vector<ChimeLeafEntryRange> merged =
      chime_merge_leaf_entry_ranges(ranges);
  segments.reserve(merged.size());
  for (const ChimeLeafEntryRange &range : merged) {
    const ChimeVersionedSegmentPlan plan =
        chime_leaf_entry_versioned_segment_plan(range.start_idx,
                                                range.entry_count);
    for (uint32_t i = 0; i < plan.segment_count; ++i) {
      segments.push_back(plan.segments[i]);
    }
  }
  return segments;
}

inline ChimeRemoteSegment chime_leaf_lock_segment() {
  return ChimeRemoteSegment{kChimeRemoteLeafLockOffset, sizeof(uint64_t), 0, 0};
}

inline ChimeRemoteSegment chime_internal_lock_segment() {
  return ChimeRemoteSegment{kChimeRemoteInternalLockOffset, sizeof(uint64_t), 0,
                            0};
}

inline ChimeRemoteSegment chime_versioned_leaf_lock_segment() {
  return ChimeRemoteSegment{kChimeVersionedLeafLockOffset, sizeof(uint64_t), 0,
                            0};
}

inline ChimeRemoteSegment chime_versioned_internal_lock_segment() {
  return ChimeRemoteSegment{kChimeVersionedInternalLockOffset,
                            sizeof(uint64_t), 0, 0};
}

inline ChimePackedVersion chime_leaf_version_at(
    const ChimeRemoteLeafPage &page, uint64_t decoded_offset) {
  if (decoded_offset < sizeof(ChimeRemoteLeafHeader)) {
    return ChimePackedVersion::from_raw(page.header.version);
  }

  const uint64_t entry_offset =
      decoded_offset - sizeof(ChimeRemoteLeafHeader);
  const uint64_t entry_idx = entry_offset / sizeof(ChimeRemoteLeafEntry);
  assert(entry_idx < kChimeLeafSpanSize);
  return ChimePackedVersion::from_raw(
      page.records[static_cast<size_t>(entry_idx)].version);
}

inline ChimePackedVersion chime_internal_version_at(
    const ChimeRemoteInternalPage &page, uint64_t decoded_offset) {
  if (decoded_offset < sizeof(ChimeRemoteInternalHeader)) {
    return ChimePackedVersion::from_raw(page.header.version);
  }

  const uint64_t entry_offset =
      decoded_offset - sizeof(ChimeRemoteInternalHeader);
  const uint64_t entry_idx = entry_offset / sizeof(ChimeRemoteInternalEntry);
  assert(entry_idx < kChimeInternalSpanSize);
  return ChimePackedVersion::from_raw(
      page.records[static_cast<size_t>(entry_idx)].version);
}

inline void chime_bump_leaf_node_version(ChimeRemoteLeafPage &page) {
  ChimePackedVersion header =
      ChimePackedVersion::from_raw(page.header.version);
  header.bump_node_version();
  const uint8_t node_version = header.node_version();
  page.header.version =
      ChimePackedVersion(node_version, header.entry_version()).raw();
  for (ChimeRemoteLeafEntry &entry : page.records) {
    ChimePackedVersion entry_version =
        ChimePackedVersion::from_raw(entry.version);
    entry.version =
        ChimePackedVersion(node_version, entry_version.entry_version()).raw();
  }
}

inline void chime_bump_internal_node_version(ChimeRemoteInternalPage &page) {
  ChimePackedVersion header =
      ChimePackedVersion::from_raw(page.header.version);
  header.bump_node_version();
  const uint8_t node_version = header.node_version();
  page.header.version =
      ChimePackedVersion(node_version, header.entry_version()).raw();
  for (ChimeRemoteInternalEntry &entry : page.records) {
    ChimePackedVersion entry_version =
        ChimePackedVersion::from_raw(entry.version);
    entry.version =
        ChimePackedVersion(node_version, entry_version.entry_version()).raw();
  }
}

inline bool chime_leaf_node_versions_match(
    const ChimeRemoteLeafPage &page) {
  const uint8_t node_version =
      ChimePackedVersion::from_raw(page.header.version).node_version();
  for (const ChimeRemoteLeafEntry &entry : page.records) {
    if (ChimePackedVersion::from_raw(entry.version).node_version() !=
        node_version) {
      return false;
    }
  }
  return true;
}

// A point/range lookup normally reads the 64-byte leaf header and only the
// hopscotch entries it needs.  Cacheline-local versions prove that each entry
// segment is internally consistent, but they do not by themselves prove that
// the independently read header and entries belong to the same whole-page
// image.  A split bumps the node-version nibble in the header and every entry;
// compare those nibbles so a mixed pre/post-split snapshot is retried.
inline bool chime_leaf_segment_node_versions_match(
    const ChimeRemoteLeafPage &page,
    const ChimeVersionedSegment &segment) {
  const uint8_t node_version =
      ChimePackedVersion::from_raw(page.header.version).node_version();
  for (uint32_t i = 0; i < segment.entry_count; ++i) {
    const uint32_t idx = (segment.start_idx + i) % kChimeLeafSpanSize;
    if (ChimePackedVersion::from_raw(page.records[idx].version).node_version() !=
        node_version) {
      return false;
    }
  }
  return true;
}

inline bool chime_internal_node_versions_match(
    const ChimeRemoteInternalPage &page) {
  const uint8_t node_version =
      ChimePackedVersion::from_raw(page.header.version).node_version();
  for (const ChimeRemoteInternalEntry &entry : page.records) {
    if (ChimePackedVersion::from_raw(entry.version).node_version() !=
        node_version) {
      return false;
    }
  }
  return true;
}

template <typename Page, typename VersionAt>
inline void chime_encode_page_with_cacheline_versions(Page &page,
                                                      void *encoded_buffer,
                                                      uint64_t encoded_bytes,
                                                      VersionAt version_at) {
  const uint64_t decoded_bytes = sizeof(Page);
  assert(encoded_bytes >= chime_cacheline_versioned_size(decoded_bytes));

  auto *encoded = static_cast<uint8_t *>(encoded_buffer);
  const auto *decoded = reinterpret_cast<const uint8_t *>(&page);
  std::memset(encoded, 0, static_cast<size_t>(encoded_bytes));

  const uint64_t first_offset =
      std::min(kChimeCachelineBytes, decoded_bytes);
  std::memcpy(encoded, decoded, static_cast<size_t>(first_offset));

  uint64_t decoded_offset = first_offset;
  uint64_t encoded_offset = first_offset;
  while (decoded_offset < decoded_bytes) {
    const ChimePackedVersion version = version_at(page, decoded_offset);
    encoded[encoded_offset] = version.raw();
    ++encoded_offset;

    const uint64_t bytes =
        std::min(kChimeCachelineDataBytes, decoded_bytes - decoded_offset);
    std::memcpy(encoded + encoded_offset, decoded + decoded_offset,
                static_cast<size_t>(bytes));
    encoded_offset += bytes;
    decoded_offset += bytes;
  }
}

template <typename Page, typename VersionAt, typename NodeVersionsMatch>
inline bool chime_decode_page_with_cacheline_versions(
    const void *encoded_buffer, Page &page, VersionAt version_at,
    NodeVersionsMatch node_versions_match) {
  const uint64_t decoded_bytes = sizeof(Page);
  const auto *encoded = static_cast<const uint8_t *>(encoded_buffer);
  auto *decoded = reinterpret_cast<uint8_t *>(&page);

  const uint64_t first_offset =
      std::min(kChimeCachelineBytes, decoded_bytes);
  std::memcpy(decoded, encoded, static_cast<size_t>(first_offset));

  uint64_t decoded_offset = first_offset;
  uint64_t encoded_offset = first_offset;
  while (decoded_offset < decoded_bytes) {
    const ChimePackedVersion cacheline_version =
        ChimePackedVersion::from_raw(encoded[encoded_offset]);
    ++encoded_offset;

    const uint64_t bytes =
        std::min(kChimeCachelineDataBytes, decoded_bytes - decoded_offset);
    std::memcpy(decoded + decoded_offset, encoded + encoded_offset,
                static_cast<size_t>(bytes));

    if (version_at(page, decoded_offset) != cacheline_version) {
      return false;
    }
    encoded_offset += bytes;
    decoded_offset += bytes;
  }

  return node_versions_match(page);
}

inline void chime_encode_leaf_page_with_cacheline_versions(
    ChimeRemoteLeafPage &page, void *encoded_buffer,
    uint64_t encoded_bytes = kChimeVersionedLeafBytes) {
  chime_bump_leaf_node_version(page);
  chime_encode_page_with_cacheline_versions(
      page, encoded_buffer, encoded_bytes, chime_leaf_version_at);
}

inline bool chime_decode_leaf_page_with_cacheline_versions(
    const void *encoded_buffer, ChimeRemoteLeafPage &page) {
  return chime_decode_page_with_cacheline_versions(
      encoded_buffer, page, chime_leaf_version_at,
      chime_leaf_node_versions_match);
}

inline void chime_encode_leaf_segment_with_cacheline_versions(
    const ChimeRemoteLeafPage &page, const ChimeVersionedSegment &segment,
    void *encoded_buffer, uint64_t encoded_bytes) {
  assert(encoded_bytes >= segment.encoded_bytes);
  auto *encoded = static_cast<uint8_t *>(encoded_buffer);
  const auto *decoded = reinterpret_cast<const uint8_t *>(&page);
  std::memset(encoded, 0, static_cast<size_t>(encoded_bytes));

  uint64_t decoded_offset = segment.decoded_offset;
  uint64_t encoded_offset = 0;
  uint64_t decoded_remaining = segment.decoded_bytes;

  const uint64_t first_decoded =
      std::min<uint64_t>(segment.first_decoded_bytes, decoded_remaining);
  if (first_decoded != 0) {
    std::memcpy(encoded, decoded + decoded_offset,
                static_cast<size_t>(first_decoded));
    decoded_offset += first_decoded;
    encoded_offset += first_decoded;
    decoded_remaining -= first_decoded;
  }

  while (decoded_remaining != 0) {
    const ChimePackedVersion version =
        chime_leaf_version_at(page, decoded_offset);
    encoded[encoded_offset] = version.raw();
    ++encoded_offset;

    const uint64_t bytes =
        std::min(kChimeCachelineDataBytes, decoded_remaining);
    std::memcpy(encoded + encoded_offset, decoded + decoded_offset,
                static_cast<size_t>(bytes));
    encoded_offset += bytes;
    decoded_offset += bytes;
    decoded_remaining -= bytes;
  }

  assert(encoded_offset == segment.encoded_bytes);
}

inline bool chime_decode_leaf_segment_with_cacheline_versions(
    const void *encoded_buffer, const ChimeVersionedSegment &segment,
    ChimeRemoteLeafPage &page) {
  const auto *encoded = static_cast<const uint8_t *>(encoded_buffer);
  auto *decoded = reinterpret_cast<uint8_t *>(&page);

  uint64_t decoded_offset = segment.decoded_offset;
  uint64_t encoded_offset = 0;
  uint64_t decoded_remaining = segment.decoded_bytes;

  const uint64_t first_decoded =
      std::min<uint64_t>(segment.first_decoded_bytes, decoded_remaining);
  if (first_decoded != 0) {
    std::memcpy(decoded + decoded_offset, encoded,
                static_cast<size_t>(first_decoded));
    decoded_offset += first_decoded;
    encoded_offset += first_decoded;
    decoded_remaining -= first_decoded;
  }

  while (decoded_remaining != 0) {
    const ChimePackedVersion cacheline_version =
        ChimePackedVersion::from_raw(encoded[encoded_offset]);
    ++encoded_offset;

    const uint64_t bytes =
        std::min(kChimeCachelineDataBytes, decoded_remaining);
    std::memcpy(decoded + decoded_offset, encoded + encoded_offset,
                static_cast<size_t>(bytes));

    if (chime_leaf_version_at(page, decoded_offset) != cacheline_version) {
      return false;
    }
    encoded_offset += bytes;
    decoded_offset += bytes;
    decoded_remaining -= bytes;
  }

  assert(encoded_offset == segment.encoded_bytes);
  return chime_leaf_segment_node_versions_match(page, segment);
}

inline void chime_encode_internal_page_with_cacheline_versions(
    ChimeRemoteInternalPage &page, void *encoded_buffer,
    uint64_t encoded_bytes = kChimeVersionedInternalBytes) {
  chime_bump_internal_node_version(page);
  chime_encode_page_with_cacheline_versions(
      page, encoded_buffer, encoded_bytes, chime_internal_version_at);
}

inline bool chime_decode_internal_page_with_cacheline_versions(
    const void *encoded_buffer, ChimeRemoteInternalPage &page) {
  return chime_decode_page_with_cacheline_versions(
      encoded_buffer, page, chime_internal_version_at,
      chime_internal_node_versions_match);
}

class ChimeRemoteLeafImage {
public:
  ChimeRemoteLeafImage() { clear(); }

  void clear() { bytes_.fill(std::byte{0}); }

  ChimeRemoteLeafPage &page() {
    return *reinterpret_cast<ChimeRemoteLeafPage *>(bytes_.data());
  }

  const ChimeRemoteLeafPage &page() const {
    return *reinterpret_cast<const ChimeRemoteLeafPage *>(bytes_.data());
  }

  ChimeValock lock() const {
    uint64_t raw = 0;
    std::memcpy(&raw, bytes_.data() + kChimeRemoteLeafLockOffset,
                sizeof(raw));
    return ChimeValock::from_raw(raw);
  }

  void set_lock(ChimeValock lock) {
    const uint64_t raw = lock.raw();
    std::memcpy(bytes_.data() + kChimeRemoteLeafLockOffset, &raw, sizeof(raw));
  }

  void *data() { return bytes_.data(); }

  const void *data() const { return bytes_.data(); }

  uint32_t size() const { return static_cast<uint32_t>(bytes_.size()); }

private:
  std::array<std::byte, kChimeRemoteLeafAllocBytes> bytes_{};
};

class ChimeRemoteInternalImage {
public:
  ChimeRemoteInternalImage() { clear(); }

  void clear() { bytes_.fill(std::byte{0}); }

  ChimeRemoteInternalPage &page() {
    return *reinterpret_cast<ChimeRemoteInternalPage *>(bytes_.data());
  }

  const ChimeRemoteInternalPage &page() const {
    return *reinterpret_cast<const ChimeRemoteInternalPage *>(bytes_.data());
  }

  ChimeValock lock() const {
    uint64_t raw = 0;
    std::memcpy(&raw, bytes_.data() + kChimeRemoteInternalLockOffset,
                sizeof(raw));
    return ChimeValock::from_raw(raw);
  }

  void set_lock(ChimeValock lock) {
    const uint64_t raw = lock.raw();
    std::memcpy(bytes_.data() + kChimeRemoteInternalLockOffset, &raw,
                sizeof(raw));
  }

  void *data() { return bytes_.data(); }

  const void *data() const { return bytes_.data(); }

  uint32_t size() const { return static_cast<uint32_t>(bytes_.size()); }

private:
  std::array<std::byte, kChimeRemoteInternalAllocBytes> bytes_{};
};

} // namespace chime_index
