#include "chime/chime_rdma_client.h"

#include "mart_common/packed_kv_record.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstring>
#include <iostream>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <syncstream>
#include <unordered_set>
#include <utility>
#include <vector>

namespace chime_index {

namespace {

class PreparedPublishGuard {
public:
  explicit PreparedPublishGuard(ChimePreparedTerminalReplacement &prepared)
      : prepared_(&prepared),
        acquired_(chime_try_acquire_prepared_publisher(prepared)) {}
  PreparedPublishGuard(const PreparedPublishGuard &) = delete;
  PreparedPublishGuard &operator=(const PreparedPublishGuard &) = delete;
  ~PreparedPublishGuard() {
    if (acquired_) chime_release_prepared_publisher(*prepared_);
  }
  bool acquired() const { return acquired_; }

private:
  ChimePreparedTerminalReplacement *prepared_ = nullptr;
  bool acquired_ = false;
};

uint64_t fnv1a(mart::Key key) {
  constexpr uint64_t kOffset = 14695981039346656037ULL;
  constexpr uint64_t kPrime = 1099511628211ULL;
  uint64_t hash = kOffset;
  for (uint64_t i = 0; i < key.len; ++i) {
    hash ^= static_cast<unsigned char>(key.data[i]);
    hash *= kPrime;
  }
  return hash;
}

uint32_t leaf_home(mart::Key key) {
  return static_cast<uint32_t>(fnv1a(key) % kChimeLeafSpanSize);
}

uint64_t cache_now_ns() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

bool key_in_half_open_range(mart::Key key, mart::Key from, mart::Key to) {
  return key.compare(from) >= 0 && key.compare(to) < 0;
}

bool key_in_hint_range(const ChimeRdmaRangeLeafHint &hint, mart::Key key,
                       mart::Key from, mart::Key to) {
  if (!key_in_half_open_range(key, from, to)) {
    return false;
  }
  if (hint.low_fence.has_value() &&
      key.compare(hint.low_fence->slice()) < 0) {
    return false;
  }
  if (hint.high_fence.has_value() &&
      key.compare(hint.high_fence->slice()) >= 0) {
    return false;
  }
  return true;
}

bool range_hints_cover(const std::vector<ChimeRdmaRangeLeafHint> &hints,
                       mart::Key from, mart::Key to) {
  if (hints.empty() || to.compare(from) <= 0) {
    return false;
  }

  mart::OwnedBytes covered_until(from);
  for (const ChimeRdmaRangeLeafHint &hint : hints) {
    if (hint.low_fence.has_value() &&
        hint.low_fence->slice().compare(covered_until.slice()) > 0) {
      return false;
    }
    if (!hint.high_fence.has_value()) {
      return true;
    }
    if (hint.high_fence->slice().compare(covered_until.slice()) > 0) {
      covered_until = hint.high_fence.value();
      if (covered_until.slice().compare(to) >= 0) {
        return true;
      }
    }
  }
  return covered_until.slice().compare(to) >= 0;
}

std::optional<r_addr>
route_cached_internal_child(const ChimeRdmaCachedInternalNode &node,
                            mart::Key key) {
  r_addr child = node.leftmost_child;
  for (const ChimeRdmaCachedInternalRecord &record : node.records) {
    if (key.compare(record.separator.slice()) < 0) {
      break;
    }
    child = record.child;
  }
  if (child == r_addr::Null()) {
    return std::nullopt;
  }
  return child;
}

std::vector<ChimeVersionedSegment>
segments_from_plan(const ChimeVersionedSegmentPlan &plan) {
  std::vector<ChimeVersionedSegment> segments;
  segments.reserve(plan.segment_count);
  for (uint32_t i = 0; i < plan.segment_count; ++i) {
    segments.push_back(plan.segments[i]);
  }
  return segments;
}

uint64_t remote_record_size(const mart::PackedKVHeader &header) {
  return mart::PackedKVRecord::align_record_size(
      sizeof(mart::PackedKVHeader) + header.key_len + header.value_len);
}

mart::Key record_key(char *record, const mart::PackedKVHeader &header) {
  return mart::Key(record + sizeof(mart::PackedKVHeader), header.key_len);
}

mart::Value record_value(char *record, const mart::PackedKVHeader &header) {
  return mart::Value(record + sizeof(mart::PackedKVHeader) + header.key_len,
                     header.value_len);
}

uint64_t old_chime_doorbell_read_batch_max(uint64_t coro_per_thread) {
  // Old CHIME 的 range_read_leaf_entry/add_re_read/
  // simple_doorbell_leaf_entry 都按 64 / clust_id.coro_per_thread
  // 切分 doorbell READ。固定 99 不是 CHIME 原版或 Old 常量，
  // 只是本次移植早期留下的错误上限。
  constexpr uint64_t kOldChimeMaxSendWr = 64;
  const uint64_t coros = std::max<uint64_t>(1, coro_per_thread);
  return std::max<uint64_t>(1, kOldChimeMaxSendWr / coros);
}

constexpr uint64_t kChimeRecordKeyPrefixBytes = 64;
constexpr uint64_t kChimeLeafSegmentPrefixReadMaxBytes = 512;

r_addr record_addr(mart::KVRecordPointer pointer) {
  return r_addr(pointer.mem_id(), pointer.p_addr());
}

void build_record(char *record, mart::Key key, mart::Value value) {
  if (key.len > std::numeric_limits<uint32_t>::max() ||
      value.len > std::numeric_limits<uint32_t>::max()) {
    throw std::length_error("CHIME record key/value exceeds uint32 length");
  }
  const mart::PackedKVRecord packed(key, value);
  std::memcpy(record, packed.raw().data,
              static_cast<size_t>(packed.raw().len));
}

bool packed_addr_is_valid(uint64_t raw) {
  return raw != 0 && (raw & ~ChimePackedGAddr::kRawMask) == 0;
}

r_addr packed_raw_to_r_addr(uint64_t raw) {
  return chime_unpack_r_addr(ChimePackedGAddr::from_raw(raw));
}

bool chime_can_inline8(mart::Key key, mart::Value value) {
  return key.len == sizeof(uint64_t) && value.len == sizeof(uint64_t);
}

uint64_t chime_inline8_raw(mart::Slice slice) {
  if (slice.len != sizeof(uint64_t)) {
    throw std::invalid_argument("CHIME Inline8 payload has invalid length");
  }
  uint64_t raw = 0;
  std::memcpy(&raw, slice.data, sizeof(raw));
  return raw;
}

mart::OwnedBytes chime_inline8_owned(uint64_t raw) {
  std::array<char, sizeof(uint64_t)> bytes{};
  std::memcpy(bytes.data(), &raw, sizeof(raw));
  return mart::OwnedBytes(mart::Slice(bytes.data(), bytes.size()));
}

bool chime_key_ref_occupied(const ChimeRemoteKeyRef &ref) {
  if (ref.kind == kChimePayloadRecord) {
    return ref.record != 0;
  }
  return ref.kind == kChimePayloadInline8;
}

ChimeRemoteKeyRef chime_empty_key_ref() { return ChimeRemoteKeyRef{}; }

mart::KVRecordPointer chime_key_ref_record_pointer(
    const ChimeRemoteKeyRef &ref) {
  if (ref.kind != kChimePayloadRecord || ref.record == 0) {
    return mart::KVRecordPointer{};
  }
  return chime_unpack_record_pointer(ref.record);
}

ChimeRemoteLeafEntry chime_record_leaf_payload(
    mart::KVRecordPointer pointer, mart::Key key) {
  ChimeRemoteLeafEntry entry{};
  entry.payload_kind = kChimePayloadRecord;
  entry.record_payload.record = chime_pack_record_pointer(pointer);
  entry.record_payload.key_hash = fnv1a(key);
  return entry;
}

ChimeRemoteLeafEntry chime_inline8_leaf_payload(mart::Key key,
                                                mart::Value value) {
  ChimeRemoteLeafEntry entry{};
  entry.payload_kind = kChimePayloadInline8;
  entry.inline_payload.key = chime_inline8_raw(key);
  entry.inline_payload.value = chime_inline8_raw(value);
  return entry;
}

ChimeRemoteKeyRef chime_leaf_entry_key_ref(
    const ChimeRemoteLeafEntry &entry) {
  if (entry.payload_kind == kChimePayloadInline8) {
    ChimeRemoteKeyRef ref;
    ref.kind = kChimePayloadInline8;
    ref.inline_key = entry.inline_payload.key;
    return ref;
  }
  if (entry.payload_kind == kChimePayloadRecord && entry.record != 0) {
    ChimeRemoteKeyRef ref;
    ref.kind = kChimePayloadRecord;
    ref.record = entry.record;
    return ref;
  }
  return chime_empty_key_ref();
}

void chime_copy_leaf_payload(ChimeRemoteLeafEntry &dst,
                             const ChimeRemoteLeafEntry &src) {
  dst.payload_kind = src.payload_kind;
  if (src.payload_kind == kChimePayloadInline8) {
    dst.inline_payload = src.inline_payload;
  } else {
    dst.record_payload = src.record_payload;
  }
}

void chime_clear_leaf_payload(ChimeRemoteLeafEntry &entry) {
  entry.payload_kind = kChimePayloadEmpty;
  entry.record_payload = {};
}

bool chime_leaf_payload_matches(const ChimeRemoteLeafEntry &entry,
                                const ChimeRemoteLeafEntry &needle) {
  if (entry.payload_kind != needle.payload_kind) {
    return false;
  }
  if (entry.payload_kind == kChimePayloadRecord) {
    return entry.record == needle.record;
  }
  if (entry.payload_kind == kChimePayloadInline8) {
    return entry.inline_payload.key == needle.inline_payload.key &&
           entry.inline_payload.value == needle.inline_payload.value;
  }
  return false;
}

bool leaf_entry_occupied(const ChimeRemoteLeafEntry &entry) {
  if (entry.payload_kind == kChimePayloadRecord) {
    return entry.record != 0;
  }
  return entry.payload_kind == kChimePayloadInline8;
}

uint32_t leaf_slot(int64_t logical_idx) {
  int64_t slot = logical_idx % static_cast<int64_t>(kChimeLeafSpanSize);
  if (slot < 0) {
    slot += kChimeLeafSpanSize;
  }
  return static_cast<uint32_t>(slot);
}

ChimeRemoteLeafEntry &leaf_entry_at(ChimeRemoteLeafPage &page,
                                    int64_t logical_idx) {
  return page.records[leaf_slot(logical_idx)];
}

bool leaf_entry_has_hop(const ChimeRemoteLeafEntry &entry, uint32_t offset) {
  assert(offset < kChimeNeighborSize);
  return (entry.hop_bitmap & (1U << (kChimeNeighborSize - offset - 1))) != 0;
}

void leaf_entry_set_hop(ChimeRemoteLeafEntry &entry, uint32_t offset) {
  assert(offset < kChimeNeighborSize);
  entry.hop_bitmap |=
      static_cast<uint16_t>(1U << (kChimeNeighborSize - offset - 1));
}

void leaf_entry_unset_hop(ChimeRemoteLeafEntry &entry, uint32_t offset) {
  assert(offset < kChimeNeighborSize);
  entry.hop_bitmap &=
      static_cast<uint16_t>(~(1U << (kChimeNeighborSize - offset - 1)));
}

uint32_t leaf_circular_count(uint32_t start_idx, uint32_t end_idx) {
  return ((end_idx + kChimeLeafSpanSize - start_idx) % kChimeLeafSpanSize) + 1;
}

std::vector<uint32_t> leaf_empty_slots(const ChimeRemoteLeafPage &page,
                                       uint32_t start_idx,
                                       uint32_t entry_count) {
  std::vector<uint32_t> empty_idxes;
  empty_idxes.reserve(entry_count);
  for (uint32_t i = 0; i < entry_count; ++i) {
    const uint32_t idx = (start_idx + i) % kChimeLeafSpanSize;
    if (!leaf_entry_occupied(page.records[idx])) {
      empty_idxes.push_back(idx);
    }
  }
  return empty_idxes;
}

struct ChimeLeafInsertPlan {
  bool inserted = false;
  uint32_t start_idx = 0;
  uint32_t end_idx = 0;
  uint32_t entry_count = 0;
  uint32_t inserted_idx = 0;
  std::vector<uint32_t> touched_idxes;
};

struct ChimeRecordKeyRef {
  ChimeRemoteLeafEntry entry;
  mart::OwnedBytes key;
};

struct ChimeLeafSplitBuild {
  bool built = false;
  ChimeRemoteLeafPage old_page{};
  ChimeRemoteLeafPage sibling_page{};
  std::vector<ChimeRecordKeyRef> old_records;
  std::vector<ChimeRecordKeyRef> sibling_records;
};

struct ChimeInternalEntryKeyRef {
  ChimeRemoteKeyRef separator;
  mart::OwnedBytes key;
  uint64_t child = 0;
  uint8_t version = 0;
};

void sort_internal_entry_refs(
    std::vector<ChimeInternalEntryKeyRef> &records) {
  std::sort(records.begin(), records.end(),
            [](const ChimeInternalEntryKeyRef &lhs,
               const ChimeInternalEntryKeyRef &rhs) {
              return lhs.key.slice().compare(rhs.key.slice()) < 0;
            });
}

ChimeLeafInsertPlan plan_hopscotch_insert(ChimeRemoteLeafPage &page,
                                          mart::Key key,
                                          const ChimeRemoteLeafEntry &payload,
                                          uint32_t search_entry_count =
                                              kChimeLeafSpanSize) {
  ChimeLeafInsertPlan plan;
  assert(search_entry_count > 0 && search_entry_count <= kChimeLeafSpanSize);
  const int64_t home = leaf_home(key);
  plan.start_idx = static_cast<uint32_t>(home);

  int64_t first_empty = -1;
  for (int64_t idx = home; idx < home + search_entry_count; ++idx) {
    if (!leaf_entry_occupied(leaf_entry_at(page, idx))) {
      first_empty = idx;
      break;
    }
  }
  if (first_empty < 0) {
    return plan;
  }

  int64_t cur_empty = first_empty;
  while (true) {
    const uint32_t cur_slot = leaf_slot(cur_empty);
    plan.touched_idxes.push_back(cur_slot);

    if (cur_empty < home + kChimeNeighborSize) {
      chime_copy_leaf_payload(leaf_entry_at(page, cur_empty), payload);
      leaf_entry_set_hop(leaf_entry_at(page, home),
                         static_cast<uint32_t>(cur_empty - home));
      plan.inserted = true;
      plan.end_idx = leaf_slot(first_empty);
      plan.entry_count = leaf_circular_count(plan.start_idx, plan.end_idx);
      plan.inserted_idx = cur_slot;
      return plan;
    }

    bool moved = false;
    for (int64_t offset = kChimeNeighborSize - 1; offset > 0; --offset) {
      const int64_t try_hop_idx = cur_empty - offset;
      int64_t target_home = -1;

      for (int64_t hop_off = kChimeNeighborSize - 1; hop_off >= 0;
           --hop_off) {
        const int64_t candidate_home = try_hop_idx - hop_off;
        if (candidate_home + kChimeNeighborSize <= cur_empty) {
          continue;
        }
        if (leaf_entry_has_hop(
                leaf_entry_at(page, candidate_home),
                static_cast<uint32_t>(try_hop_idx - candidate_home))) {
          target_home = candidate_home;
          break;
        }
      }

      if (target_home < 0) {
        continue;
      }

      chime_copy_leaf_payload(leaf_entry_at(page, cur_empty),
                              leaf_entry_at(page, try_hop_idx));
      leaf_entry_unset_hop(
          leaf_entry_at(page, target_home),
          static_cast<uint32_t>(try_hop_idx - target_home));
      leaf_entry_set_hop(leaf_entry_at(page, target_home),
                         static_cast<uint32_t>(cur_empty - target_home));
      chime_clear_leaf_payload(leaf_entry_at(page, try_hop_idx));
      cur_empty = try_hop_idx;
      moved = true;
      break;
    }

    if (!moved) {
      return ChimeLeafInsertPlan{};
    }
  }
}

uint32_t chime_locked_leaf_read_count(const ChimeValock &lock,
                                      uint32_t start_idx) {
  uint32_t read_count = lock.read_entry_num(start_idx, true);
  read_count = std::min<uint32_t>(read_count, kChimeLeafSpanSize);
  if (read_count == 0 || read_count == kChimeLeafSpanSize) {
    return kChimeLeafSpanSize;
  }

  uint32_t end_idx = start_idx + read_count;
  if (read_count < kChimeNeighborSize) {
    const bool not_first_entry = (start_idx % kChimeNeighborSize) != 0;
    const bool same_neighbor =
        start_idx / kChimeNeighborSize ==
        (end_idx - 1) / kChimeNeighborSize;
    if (not_first_entry && same_neighbor) {
      end_idx = ((end_idx - 1 + kChimeNeighborSize) / kChimeNeighborSize) *
                    kChimeNeighborSize +
                1;
      read_count = std::min<uint32_t>(end_idx - start_idx,
                                      kChimeLeafSpanSize);
    }
  }
  return std::max<uint32_t>(1, read_count);
}

void clear_leaf_entries(ChimeRemoteLeafPage &page) {
  for (ChimeRemoteLeafEntry &entry : page.records) {
    entry = ChimeRemoteLeafEntry{};
  }
}

void bump_entry_version(uint8_t &raw_version) {
  ChimePackedVersion version = ChimePackedVersion::from_raw(raw_version);
  version.bump_entry_version();
  raw_version = version.raw();
}

bool build_leaf_page(ChimeRemoteLeafPage &page,
                     const std::vector<ChimeRecordKeyRef> &records) {
  clear_leaf_entries(page);
  for (const ChimeRecordKeyRef &record : records) {
    ChimeLeafInsertPlan plan = plan_hopscotch_insert(
        page, record.key.slice(), record.entry);
    if (!plan.inserted) {
      return false;
    }
    for (uint32_t idx : plan.touched_idxes) {
      bump_entry_version(page.records[idx].version);
    }
  }
  return true;
}

uint32_t max_key_idx_for_entry(const ChimeRemoteLeafPage &page,
                               const ChimeRemoteLeafEntry &needle) {
  for (uint32_t idx = 0; idx < kChimeLeafSpanSize; ++idx) {
    if (chime_leaf_payload_matches(page.records[idx], needle)) {
      return idx;
    }
  }
  return 0;
}

ChimeValock full_leaf_lock(const ChimeRemoteLeafPage &page,
                           uint32_t max_key_idx) {
  ChimeValock lock = ChimeValock::unlocked(max_key_idx);
  lock.update_vacancy(0, kChimeLeafSpanSize - 1,
                      leaf_empty_slots(page, 0, kChimeLeafSpanSize), true);
  return lock;
}

std::vector<size_t> leaf_split_candidates(size_t record_count) {
  const size_t median = record_count / 2;
  std::vector<size_t> candidates;
  candidates.reserve(record_count);
  for (size_t dist = 0; dist < record_count; ++dist) {
    if (median >= dist && median - dist > 0 &&
        median - dist < record_count) {
      candidates.push_back(median - dist);
    }
    if (median + dist > 0 && median + dist < record_count) {
      candidates.push_back(median + dist);
    }
  }
  return candidates;
}

ChimeLeafSplitBuild
build_leaf_split_pages(const ChimeRemoteLeafPage &source_page,
                       const std::vector<ChimeRecordKeyRef> &records) {
  ChimeLeafSplitBuild split;
  if (records.size() <= 1) {
    return split;
  }

  for (size_t split_pos : leaf_split_candidates(records.size())) {
    split.old_records.assign(records.begin(),
                             records.begin() +
                                 static_cast<std::ptrdiff_t>(split_pos));
    split.sibling_records.assign(
        records.begin() + static_cast<std::ptrdiff_t>(split_pos),
        records.end());
    split.old_page = source_page;
    split.sibling_page = ChimeRemoteLeafPage{};
    if (build_leaf_page(split.old_page, split.old_records) &&
        build_leaf_page(split.sibling_page, split.sibling_records)) {
      split.built = true;
      return split;
    }
  }

  split = ChimeLeafSplitBuild{};
  return split;
}

bool packed_raw_matches_r_addr(uint64_t raw, r_addr addr) {
  return packed_addr_is_valid(raw) && packed_raw_to_r_addr(raw) == addr;
}

bool internal_page_points_to_child(const ChimeRemoteInternalPage &page,
                                   r_addr child_addr) {
  if (packed_raw_matches_r_addr(page.header.leftmost_child, child_addr)) {
    return true;
  }
  for (const ChimeRemoteInternalEntry &entry : page.records) {
    if (chime_key_ref_occupied(entry.separator) &&
        packed_raw_matches_r_addr(entry.child, child_addr)) {
      return true;
    }
  }
  return false;
}

bool internal_entry_occupied(const ChimeRemoteInternalEntry &entry) {
  return chime_key_ref_occupied(entry.separator);
}

void clear_internal_entries(ChimeRemoteInternalPage &page) {
  for (ChimeRemoteInternalEntry &entry : page.records) {
    entry = ChimeRemoteInternalEntry{};
  }
}

void build_internal_page_records(
    ChimeRemoteInternalPage &page,
    const std::vector<ChimeInternalEntryKeyRef> &records) {
  if (records.size() > kChimeInternalSpanSize) {
    throw std::length_error("CHIME internal page record count exceeds span");
  }
  clear_internal_entries(page);
  for (uint32_t idx = 0; idx < records.size(); ++idx) {
    page.records[idx].separator = records[idx].separator;
    page.records[idx].child = records[idx].child;
    page.records[idx].version =
        static_cast<uint8_t>(records[idx].version + 1);
  }
}

std::vector<uint32_t> internal_empty_slots(
    const ChimeRemoteInternalPage &page) {
  std::vector<uint32_t> empty_idxes;
  empty_idxes.reserve(kChimeInternalSpanSize);
  for (uint32_t idx = 0; idx < kChimeInternalSpanSize; ++idx) {
    if (!internal_entry_occupied(page.records[idx])) {
      empty_idxes.push_back(idx);
    }
  }
  return empty_idxes;
}

uint32_t internal_last_key_idx(const ChimeRemoteInternalPage &page) {
  for (uint32_t idx = kChimeInternalSpanSize; idx > 0; --idx) {
    if (internal_entry_occupied(page.records[idx - 1])) {
      return idx - 1;
    }
  }
  return 0;
}

ChimeValock internal_page_lock(const ChimeRemoteInternalPage &page) {
  ChimeValock lock = ChimeValock::unlocked(internal_last_key_idx(page));
  lock.update_vacancy(0, kChimeInternalSpanSize - 1,
                      internal_empty_slots(page), false);
  return lock;
}

} // namespace

ChimeHopVersionCoverageAudit chime_audit_hop_version_coverage() {
  ChimeHopVersionCoverageAudit audit;
  ChimeRemoteLeafPage page{};
  page.header.valid = 1;

  // Occupy slots [0, 7], leave slot 8 empty, and make slot 7 belong to home
  // slot 1. Inserting a key whose home is 0 must move slot 7 to slot 8 before
  // placing the new payload in slot 7. The hop-bitmap owner (slot 1) is not a
  // payload source/destination.
  for (uint32_t idx = 0; idx < kChimeNeighborSize; ++idx) {
    page.records[idx].payload_kind = kChimePayloadRecord;
    page.records[idx].record_payload.record =
        mart::KVRecordPointer::pack(0, 0x100000 + idx * 0x100, 168).packed();
    page.records[idx].record_payload.key_hash = 0xabc00000ULL + idx;
  }
  leaf_entry_set_hop(page.records[1], 6);

  std::array<char, sizeof(uint64_t)> key_bytes{};
  mart::Key key;
  uint64_t key_number = 0;
  for (uint64_t candidate = 1; candidate <= 100000; ++candidate) {
    std::memcpy(key_bytes.data(), &candidate, sizeof(candidate));
    mart::Key candidate_key(key_bytes.data(), key_bytes.size());
    if (leaf_home(candidate_key) == 0) {
      key = candidate_key;
      key_number = candidate;
      break;
    }
  }
  if (key_number == 0) {
    return audit;
  }

  const ChimeRemoteLeafEntry payload = chime_record_leaf_payload(
      mart::KVRecordPointer::pack(0, 0x200000, 168), key);
  const ChimeRemoteLeafPage before = page;
  ChimeLeafInsertPlan plan = plan_hopscotch_insert(page, key, payload);
  if (!plan.inserted) {
    return audit;
  }
  audit.inserted_keys = 1;
  audit.relocation_observed = plan.touched_idxes.size() > 1;
  audit.home_slot = leaf_home(key);
  audit.payload_slot = plan.inserted_idx;

  std::array<bool, kChimeLeafSpanSize> touched{};
  for (uint32_t idx : plan.touched_idxes) {
    touched[idx] = true;
  }
  for (uint32_t idx = 0; idx < kChimeLeafSpanSize; ++idx) {
    if (before.records[idx].hop_bitmap != page.records[idx].hop_bitmap &&
        !touched[idx]) {
      audit.uncovered_hop_owner = true;
      audit.first_uncovered_slot = idx;
      break;
    }
  }
  return audit;
}

ChimeRdmaRuntimeStats ChimeRdmaRuntimeStats::delta_since(
    const ChimeRdmaRuntimeStats &base) const {
  auto delta = [](uint64_t current, uint64_t old) {
    return current >= old ? current - old : 0;
  };
  ChimeRdmaRuntimeStats result;
  result.read_completion_groups =
      delta(read_completion_groups, base.read_completion_groups);
  result.write_completion_groups =
      delta(write_completion_groups, base.write_completion_groups);
  result.atomic_completion_groups =
      delta(atomic_completion_groups, base.atomic_completion_groups);
  result.dependent_address_stages =
      delta(dependent_address_stages, base.dependent_address_stages);
  result.root_entry_reads =
      delta(root_entry_reads, base.root_entry_reads);
  for (size_t i=0;i<purpose_read_bytes.size();++i)
    result.purpose_read_bytes[i]=delta(purpose_read_bytes[i],base.purpose_read_bytes[i]);
  result.leaf_page_reads = delta(leaf_page_reads, base.leaf_page_reads);
  result.leaf_page_decode_retries =
      delta(leaf_page_decode_retries, base.leaf_page_decode_retries);
  result.leaf_page_decode_failures =
      delta(leaf_page_decode_failures, base.leaf_page_decode_failures);
  result.internal_page_reads =
      delta(internal_page_reads, base.internal_page_reads);
  result.internal_page_decode_retries =
      delta(internal_page_decode_retries, base.internal_page_decode_retries);
  result.internal_page_decode_failures =
      delta(internal_page_decode_failures, base.internal_page_decode_failures);
  result.leaf_segment_reads =
      delta(leaf_segment_reads, base.leaf_segment_reads);
  result.leaf_segment_read_segments =
      delta(leaf_segment_read_segments, base.leaf_segment_read_segments);
  result.leaf_segment_prefix_reads =
      delta(leaf_segment_prefix_reads, base.leaf_segment_prefix_reads);
  result.leaf_segment_prefix_bytes =
      delta(leaf_segment_prefix_bytes, base.leaf_segment_prefix_bytes);
  result.leaf_segment_decode_failures =
      delta(leaf_segment_decode_failures, base.leaf_segment_decode_failures);
  result.doorbell_read_batches =
      delta(doorbell_read_batches, base.doorbell_read_batches);
  result.doorbell_read_ops =
      delta(doorbell_read_ops, base.doorbell_read_ops);
  result.doorbell_read_bytes =
      delta(doorbell_read_bytes, base.doorbell_read_bytes);
  result.doorbell_write_batches =
      delta(doorbell_write_batches, base.doorbell_write_batches);
  result.doorbell_write_ops =
      delta(doorbell_write_ops, base.doorbell_write_ops);
  result.doorbell_write_bytes =
      delta(doorbell_write_bytes, base.doorbell_write_bytes);
  result.leaf_page_writes =
      delta(leaf_page_writes, base.leaf_page_writes);
  result.leaf_segment_write_batches =
      delta(leaf_segment_write_batches, base.leaf_segment_write_batches);
  result.leaf_segment_write_ops =
      delta(leaf_segment_write_ops, base.leaf_segment_write_ops);
  result.internal_page_writes =
      delta(internal_page_writes, base.internal_page_writes);
  result.record_writes = delta(record_writes, base.record_writes);
  result.record_write_bytes =
      delta(record_write_bytes, base.record_write_bytes);
  result.terminal_key_record_writes = delta(
      terminal_key_record_writes, base.terminal_key_record_writes);
  result.terminal_key_record_bytes = delta(
      terminal_key_record_bytes, base.terminal_key_record_bytes);
  result.bounded_cursor_calls =
      delta(bounded_cursor_calls, base.bounded_cursor_calls);
  result.bounded_cursor_hits =
      delta(bounded_cursor_hits, base.bounded_cursor_hits);
  result.bounded_cursor_misses =
      delta(bounded_cursor_misses, base.bounded_cursor_misses);
  result.bounded_cursor_rebuilds =
      delta(bounded_cursor_rebuilds, base.bounded_cursor_rebuilds);
  result.bounded_cursor_same_parent =
      delta(bounded_cursor_same_parent, base.bounded_cursor_same_parent);
  result.bounded_cursor_cross_sibling = delta(
      bounded_cursor_cross_sibling, base.bounded_cursor_cross_sibling);
  result.bounded_cursor_cross_ancestor = delta(
      bounded_cursor_cross_ancestor, base.bounded_cursor_cross_ancestor);
  result.bounded_cursor_ancestor_ascents = delta(
      bounded_cursor_ancestor_ascents, base.bounded_cursor_ancestor_ascents);
  result.bounded_cursor_ancestor_descents = delta(
      bounded_cursor_ancestor_descents, base.bounded_cursor_ancestor_descents);
  result.bounded_cursor_root_changed = delta(
      bounded_cursor_root_changed, base.bounded_cursor_root_changed);
  result.bounded_cursor_page_changed = delta(
      bounded_cursor_page_changed, base.bounded_cursor_page_changed);
  result.bounded_cursor_true_eos =
      delta(bounded_cursor_true_eos, base.bounded_cursor_true_eos);
  result.bounded_cursor_hard_conflicts = delta(
      bounded_cursor_hard_conflicts, base.bounded_cursor_hard_conflicts);
  result.bounded_cursor_root_reads =
      delta(bounded_cursor_root_reads, base.bounded_cursor_root_reads);
  result.bounded_cursor_internal_page_reads = delta(
      bounded_cursor_internal_page_reads,
      base.bounded_cursor_internal_page_reads);
  result.bounded_cursor_separator_refs = delta(
      bounded_cursor_separator_refs, base.bounded_cursor_separator_refs);
  result.bounded_cursor_read_wqes =
      delta(bounded_cursor_read_wqes, base.bounded_cursor_read_wqes);
  result.bounded_cursor_read_bytes =
      delta(bounded_cursor_read_bytes, base.bounded_cursor_read_bytes);
  result.bounded_cursor_read_completion_groups = delta(
      bounded_cursor_read_completion_groups,
      base.bounded_cursor_read_completion_groups);
  result.bounded_cursor_dependent_stages = delta(
      bounded_cursor_dependent_stages, base.bounded_cursor_dependent_stages);
  result.full_root_oracle_calls =
      delta(full_root_oracle_calls, base.full_root_oracle_calls);
  result.full_root_oracle_read_wqes = delta(
      full_root_oracle_read_wqes, base.full_root_oracle_read_wqes);
  result.full_root_oracle_read_bytes = delta(
      full_root_oracle_read_bytes, base.full_root_oracle_read_bytes);
  result.full_root_oracle_dependent_stages = delta(
      full_root_oracle_dependent_stages,
      base.full_root_oracle_dependent_stages);
  for (size_t i = 0; i < kMaxMemoryNodes; ++i) {
    result.read_ops_by_mn[i] =
        delta(read_ops_by_mn[i], base.read_ops_by_mn[i]);
    result.read_bytes_by_mn[i] =
        delta(read_bytes_by_mn[i], base.read_bytes_by_mn[i]);
    result.write_ops_by_mn[i] =
        delta(write_ops_by_mn[i], base.write_ops_by_mn[i]);
    result.write_bytes_by_mn[i] =
        delta(write_bytes_by_mn[i], base.write_bytes_by_mn[i]);
    result.atomic_ops_by_mn[i] =
        delta(atomic_ops_by_mn[i], base.atomic_ops_by_mn[i]);
    result.record_writes_by_mn[i] =
        delta(record_writes_by_mn[i], base.record_writes_by_mn[i]);
    result.record_write_bytes_by_mn[i] = delta(
        record_write_bytes_by_mn[i], base.record_write_bytes_by_mn[i]);
  }
  result.unlock_writes = delta(unlock_writes, base.unlock_writes);
  result.root_entry_cas_attempts =
      delta(root_entry_cas_attempts, base.root_entry_cas_attempts);
  result.root_entry_cas_successes =
      delta(root_entry_cas_successes, base.root_entry_cas_successes);
  result.record_batch_calls =
      delta(record_batch_calls, base.record_batch_calls);
  result.record_batch_records =
      delta(record_batch_records, base.record_batch_records);
  result.record_batch_header_reads =
      delta(record_batch_header_reads, base.record_batch_header_reads);
  result.record_batch_full_reads =
      delta(record_batch_full_reads, base.record_batch_full_reads);
  result.candidate_record_reads =
      delta(candidate_record_reads, base.candidate_record_reads);
  result.leaf_fence_record_reads =
      delta(leaf_fence_record_reads, base.leaf_fence_record_reads);
  result.max_key_record_reads =
      delta(max_key_record_reads, base.max_key_record_reads);
  result.batched_key_record_reads =
      delta(batched_key_record_reads, base.batched_key_record_reads);
  result.leaf_value_record_reads =
      delta(leaf_value_record_reads, base.leaf_value_record_reads);
  result.other_record_reads =
      delta(other_record_reads, base.other_record_reads);
  result.leaf_hash_checks =
      delta(leaf_hash_checks, base.leaf_hash_checks);
  result.leaf_hash_rejects =
      delta(leaf_hash_rejects, base.leaf_hash_rejects);
  result.record_batch_rereads =
      delta(record_batch_rereads, base.record_batch_rereads);
  result.record_key_batch_calls =
      delta(record_key_batch_calls, base.record_key_batch_calls);
  result.record_key_batch_records =
      delta(record_key_batch_records, base.record_key_batch_records);
  result.record_key_prefix_reads =
      delta(record_key_prefix_reads, base.record_key_prefix_reads);
  result.record_key_prefix_bytes =
      delta(record_key_prefix_bytes, base.record_key_prefix_bytes);
  result.record_key_full_records =
      delta(record_key_full_records, base.record_key_full_records);
  result.record_key_reads = delta(record_key_reads, base.record_key_reads);
  result.record_key_bytes = delta(record_key_bytes, base.record_key_bytes);
  result.tree_cache_searches =
      delta(tree_cache_searches, base.tree_cache_searches);
  result.tree_cache_hits = delta(tree_cache_hits, base.tree_cache_hits);
  result.tree_cache_lookup_calls =
      delta(tree_cache_lookup_calls, base.tree_cache_lookup_calls);
  result.tree_cache_lookup_ns =
      delta(tree_cache_lookup_ns, base.tree_cache_lookup_ns);
  result.tree_cache_fills = delta(tree_cache_fills, base.tree_cache_fills);
  result.tree_cache_invalidations =
      delta(tree_cache_invalidations, base.tree_cache_invalidations);
  result.tree_cache_stale_internal_fences =
      delta(tree_cache_stale_internal_fences,
            base.tree_cache_stale_internal_fences);
  result.tree_cache_leaf_parent_refreshes =
      delta(tree_cache_leaf_parent_refreshes,
            base.tree_cache_leaf_parent_refreshes);
  result.tree_cache_leaf_parent_refresh_routes =
      delta(tree_cache_leaf_parent_refresh_routes,
            base.tree_cache_leaf_parent_refresh_routes);
  result.tree_cache_leaf_parent_refresh_same_child =
      delta(tree_cache_leaf_parent_refresh_same_child,
            base.tree_cache_leaf_parent_refresh_same_child);
  result.tree_cache_leaf_parent_refresh_failures =
      delta(tree_cache_leaf_parent_refresh_failures,
            base.tree_cache_leaf_parent_refresh_failures);
  result.tree_cache_range_searches =
      delta(tree_cache_range_searches, base.tree_cache_range_searches);
  result.tree_cache_range_hits =
      delta(tree_cache_range_hits, base.tree_cache_range_hits);
  result.tree_cache_range_misses =
      delta(tree_cache_range_misses, base.tree_cache_range_misses);
  result.idx_cache_searches =
      delta(idx_cache_searches, base.idx_cache_searches);
  result.idx_cache_hits = delta(idx_cache_hits, base.idx_cache_hits);
  result.idx_cache_lookup_calls =
      delta(idx_cache_lookup_calls, base.idx_cache_lookup_calls);
  result.idx_cache_lookup_ns =
      delta(idx_cache_lookup_ns, base.idx_cache_lookup_ns);
  result.idx_cache_misses = delta(idx_cache_misses, base.idx_cache_misses);
  result.idx_cache_stale_hits =
      delta(idx_cache_stale_hits, base.idx_cache_stale_hits);
  result.idx_cache_fills = delta(idx_cache_fills, base.idx_cache_fills);
  result.idx_cache_invalidations =
      delta(idx_cache_invalidations, base.idx_cache_invalidations);
  result.direct_leaf_slot_searches = delta(
      direct_leaf_slot_searches, base.direct_leaf_slot_searches);
  result.direct_leaf_slot_hits =
      delta(direct_leaf_slot_hits, base.direct_leaf_slot_hits);
  result.direct_leaf_slot_misses =
      delta(direct_leaf_slot_misses, base.direct_leaf_slot_misses);
  result.direct_leaf_slot_stale =
      delta(direct_leaf_slot_stale, base.direct_leaf_slot_stale);
  result.direct_leaf_slot_fills =
      delta(direct_leaf_slot_fills, base.direct_leaf_slot_fills);
  result.direct_leaf_slot_invalidations = delta(
      direct_leaf_slot_invalidations, base.direct_leaf_slot_invalidations);
  result.common_slot_searches =
      delta(common_slot_searches, base.common_slot_searches);
  result.common_slot_hits = delta(common_slot_hits, base.common_slot_hits);
  result.common_slot_misses =
      delta(common_slot_misses, base.common_slot_misses);
  result.common_slot_stale = delta(common_slot_stale, base.common_slot_stale);
  result.common_slot_fills = delta(common_slot_fills, base.common_slot_fills);
  result.common_slot_invalidations =
      delta(common_slot_invalidations, base.common_slot_invalidations);
  result.common_slot_speculative_record_reads = delta(
      common_slot_speculative_record_reads,
      base.common_slot_speculative_record_reads);
  result.common_slot_same_mn_validations = delta(
      common_slot_same_mn_validations, base.common_slot_same_mn_validations);
  result.common_slot_cross_mn_validations = delta(
      common_slot_cross_mn_validations, base.common_slot_cross_mn_validations);
  result.common_slot_same_mn_combined_attempts = delta(
      common_slot_same_mn_combined_attempts,
      base.common_slot_same_mn_combined_attempts);
  result.common_slot_same_mn_combined_hits = delta(
      common_slot_same_mn_combined_hits,
      base.common_slot_same_mn_combined_hits);
  result.common_slot_same_mn_combined_fallbacks = delta(
      common_slot_same_mn_combined_fallbacks,
      base.common_slot_same_mn_combined_fallbacks);
  result.common_slot_same_mn_combined_wqes = delta(
      common_slot_same_mn_combined_wqes,
      base.common_slot_same_mn_combined_wqes);
  result.common_slot_same_mn_combined_bytes = delta(
      common_slot_same_mn_combined_bytes,
      base.common_slot_same_mn_combined_bytes);
  result.range_hint_leaf_reads =
      delta(range_hint_leaf_reads, base.range_hint_leaf_reads);
  result.range_hint_leaf_segments =
      delta(range_hint_leaf_segments, base.range_hint_leaf_segments);
  result.range_exact_probe_keys =
      delta(range_exact_probe_keys, base.range_exact_probe_keys);
  result.range_exact_probe_retries =
      delta(range_exact_probe_retries, base.range_exact_probe_retries);
  result.range_fallbacks = delta(range_fallbacks, base.range_fallbacks);
  result.range_stale_fallbacks =
      delta(range_stale_fallbacks, base.range_stale_fallbacks);
  result.put_attempts = delta(put_attempts, base.put_attempts);
  result.put_retries = delta(put_retries, base.put_retries);
  result.leaf_path_sibling_follows =
      delta(leaf_path_sibling_follows, base.leaf_path_sibling_follows);
  result.internal_path_sibling_follows =
      delta(internal_path_sibling_follows, base.internal_path_sibling_follows);
  result.leaf_fence_misses = delta(leaf_fence_misses, base.leaf_fence_misses);
  result.internal_fence_misses =
      delta(internal_fence_misses, base.internal_fence_misses);
  result.lock_attempts = delta(lock_attempts, base.lock_attempts);
  result.lock_successes = delta(lock_successes, base.lock_successes);
  result.lock_wait_retries =
      delta(lock_wait_retries, base.lock_wait_retries);
  result.lock_timeouts = delta(lock_timeouts, base.lock_timeouts);
  result.leaf_lock_timeouts =
      delta(leaf_lock_timeouts, base.leaf_lock_timeouts);
  result.internal_lock_timeouts =
      delta(internal_lock_timeouts, base.internal_lock_timeouts);
  result.local_key_lock_acquires =
      delta(local_key_lock_acquires, base.local_key_lock_acquires);
  result.local_key_lock_waits =
      delta(local_key_lock_waits, base.local_key_lock_waits);
  result.local_key_lock_wait_yields =
      delta(local_key_lock_wait_yields, base.local_key_lock_wait_yields);
  result.local_key_lock_publishers =
      delta(local_key_lock_publishers, base.local_key_lock_publishers);
  result.local_key_lock_combined =
      delta(local_key_lock_combined, base.local_key_lock_combined);
  result.local_key_lock_hash_conflicts =
      delta(local_key_lock_hash_conflicts,
            base.local_key_lock_hash_conflicts);
  return result;
}

ChimeRdmaClient::ChimeRdmaClient(ChimeRdmaClientId id, rdma_client *worker,
                                 rdma_ctx *ctx, BufferAlloc *buffer_alloc,
                                 RAlloc *remote_alloc,
                                 ChimeRdmaOptions options,
                                 ChimeRdmaTreeCache *tree_cache,
                                 ChimeRdmaIdxCache *idx_cache,
                                 ChimeRdmaDirectLeafSlotCache *direct_leaf_slot_cache,
                                 ChimeLocalKeyLockTable *local_key_locks,
                                 RAlloc *record_alloc,
                                 dmindex::cache::LastLevelSlotSnapshotCache
                                     *common_slot_cache)
    : id_(id), worker_(worker), ctx_(ctx), buffer_alloc_(buffer_alloc),
      remote_alloc_(remote_alloc),
      record_alloc_(record_alloc == nullptr ? remote_alloc : record_alloc),
      page_allocator_(*remote_alloc, id.source_id,
                      options.track_page_allocations),
      options_(options),
      owned_tree_cache_(tree_cache == nullptr
                            ? std::make_unique<ChimeRdmaTreeCache>(
                                  options.tree_cache_capacity)
                            : nullptr),
      owned_idx_cache_(idx_cache == nullptr
                           ? std::make_unique<ChimeRdmaIdxCache>(
                                 options.idx_cache_capacity)
                           : nullptr),
      tree_cache_(tree_cache == nullptr ? *owned_tree_cache_ : *tree_cache),
      idx_cache_(idx_cache == nullptr ? *owned_idx_cache_ : *idx_cache),
      direct_leaf_slot_cache_(direct_leaf_slot_cache),
      common_slot_cache_(common_slot_cache),
      local_key_locks_(local_key_locks) {
  if (worker_ == nullptr || ctx_ == nullptr || buffer_alloc_ == nullptr ||
      remote_alloc_ == nullptr || record_alloc_ == nullptr) {
    throw std::invalid_argument(
        "CHIME RDMA client requires non-null runtime dependencies");
  }
}

task<> ChimeRdmaClient::rdma_read(r_addr addr, void *buffer, uint32_t bytes,
                                  bool use_back, ChimeReadBytesPurpose purpose) {
  const size_t mem_id = ChimeRdmaRuntimeStats::checked_memory_node(addr);
  ++runtime_stats_.read_completion_groups;
  runtime_stats_.record_dependent_address_stage();
  ++runtime_stats_.read_ops_by_mn[mem_id];
  runtime_stats_.read_bytes_by_mn[mem_id] += bytes;
  runtime_stats_.purpose_read_bytes[static_cast<size_t>(purpose)] += bytes;
  auto rdma_perf_0 = perf.Start(dmindex::perf::Metric::Read);
  co_await dmindex::rdma::Transport(*ctx_).read(addr, buffer, bytes, use_back);
  perf.Stop(rdma_perf_0);
}

task<> ChimeRdmaClient::rdma_write(r_addr addr, void *buffer, uint32_t bytes,
                                   bool use_back) {
  const size_t mem_id = ChimeRdmaRuntimeStats::checked_memory_node(addr);
  ++runtime_stats_.write_completion_groups;
  ++runtime_stats_.write_ops_by_mn[mem_id];
  runtime_stats_.write_bytes_by_mn[mem_id] += bytes;
  auto rdma_perf_1 = perf.Start(dmindex::perf::Metric::Write);
  co_await ctx_->write(addr, buffer, bytes, use_back);
  perf.Stop(rdma_perf_1);
}

task<bool> ChimeRdmaClient::rdma_cas(r_addr addr, uint64_t &expected,
                                     uint64_t desired, bool use_back) {
  const size_t mem_id = ChimeRdmaRuntimeStats::checked_memory_node(addr);
  ++runtime_stats_.atomic_completion_groups;
  ++runtime_stats_.atomic_ops_by_mn[mem_id];
  auto rdma_perf_2 = perf.Start(dmindex::perf::Metric::Atomic);
  auto rdma_result = co_await ctx_->cas(addr, expected, desired, use_back);
  perf.Stop(rdma_perf_2);
  co_return rdma_result;
}

task<bool> ChimeRdmaClient::rdma_masked_cas(
    r_addr addr, uint64_t &expected, uint64_t desired, uint64_t mask,
    bool use_back) {
  const size_t mem_id = ChimeRdmaRuntimeStats::checked_memory_node(addr);
  ++runtime_stats_.atomic_completion_groups;
  ++runtime_stats_.atomic_ops_by_mn[mem_id];
  auto rdma_perf_3 = perf.Start(dmindex::perf::Metric::Atomic);
  auto rdma_result = co_await ctx_->dev_cas_mask(addr, expected, desired, mask,
                                        use_back);
  perf.Stop(rdma_perf_3);
  co_return rdma_result;
}

task<> ChimeRdmaClient::rdma_fetch_add(r_addr addr, uint64_t &observed,
                                       uint64_t add, bool use_back) {
  const size_t mem_id = ChimeRdmaRuntimeStats::checked_memory_node(addr);
  ++runtime_stats_.atomic_completion_groups;
  ++runtime_stats_.atomic_ops_by_mn[mem_id];
  auto rdma_perf_4 = perf.Start(dmindex::perf::Metric::Atomic);
  co_await ctx_->fetch_add(addr, observed, add, use_back);
  perf.Stop(rdma_perf_4);
}

task<> ChimeRdmaClient::rdma_doorbell_read(
    std::vector<SingleRead> &reads, bool count_dependent_stage,
    ChimeReadBytesPurpose purpose) {
  ++runtime_stats_.read_completion_groups;
  if (count_dependent_stage)
    runtime_stats_.record_dependent_address_stage(reads.size());
  for (const auto &read : reads) {
    const r_addr addr = std::get<0>(read);
    const size_t mem_id = ChimeRdmaRuntimeStats::checked_memory_node(addr);
    ++runtime_stats_.read_ops_by_mn[mem_id];
    runtime_stats_.read_bytes_by_mn[mem_id] += std::get<2>(read);
    runtime_stats_.purpose_read_bytes[static_cast<size_t>(purpose)] += std::get<2>(read);
  }
  auto rdma_perf_5 = perf.Start(dmindex::perf::Metric::ReadBatch);
  co_await dmindex::rdma::Transport(*ctx_).read_batch(reads);
  perf.Stop(rdma_perf_5);
}

task<> ChimeRdmaClient::rdma_doorbell_write(
    std::vector<SingleWrite> &writes) {
  ++runtime_stats_.write_completion_groups;
  for (const auto &write : writes) {
    const r_addr addr = std::get<0>(write);
    const size_t mem_id = ChimeRdmaRuntimeStats::checked_memory_node(addr);
    ++runtime_stats_.write_ops_by_mn[mem_id];
    runtime_stats_.write_bytes_by_mn[mem_id] += std::get<2>(write);
  }
  auto rdma_perf_6 = perf.Start(dmindex::perf::Metric::WriteBatch);
  co_await ctx_->doorbell_write(writes);
  perf.Stop(rdma_perf_6);
}

void ChimeRdmaClient::debug_put_stage(std::string_view stage, mart::Key key,
                                      uint64_t retry) {
  const uint64_t key_hash = fnv1a(key);
  if (lock_ownership_sink_ != nullptr) {
    lock_ownership_sink_->publish_critical_stage(stage);
  }
  if (stage_sink_ != nullptr) {
    stage_sink_->publish(stage, key_hash, retry);
  }
  if (!options_.debug_put_stages) {
    return;
  }
  std::ostringstream line;
  line << "chime_put_stage"
       << " machine=" << id_.machine_id << " thread=" << id_.thread_id
       << " coro=" << id_.coro_id << " source=" << id_.source_id
       << " global=" << id_.global_id << " stage=" << stage;
  if (retry != UINT64_MAX) {
    line << " retry=" << retry;
  }
  line << " key_len=" << key.len << " key_hash=" << key_hash << "\n";
  std::osyncstream(std::cout) << line.str() << std::flush;
}

task<> ChimeRdmaClient::init() {
  buffer_alloc_->ReSet(0);

  if (!options_.initialize_root) {
    if (id_.global_id == 0) {
      auto *start_value = buffer_alloc_->alloc<uint64_t>(1, true);
      *start_value = 0;
      co_await rdma_write(options_.start_counter, start_value,
                          sizeof(uint64_t));
    }
    co_return;
  }

  if (id_.global_id != 0) {
    if (options_.run_epoch == 0) {
      throw std::runtime_error(
          "multi-CN CHIME root initialization requires a non-zero run epoch");
    }
    auto *observed_epoch = buffer_alloc_->alloc<uint64_t>(1, true);
    auto *failure_epoch = buffer_alloc_->alloc<uint64_t>(1, true);
    auto *failure_info = buffer_alloc_->alloc<uint64_t>(1, true);
    uint64_t retry_count = 0;
    const auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::seconds(options_.coordination_timeout_seconds);
    do {
      co_await rdma_read(options_.ready_epoch, observed_epoch,
                         sizeof(uint64_t));
      if (*observed_epoch != options_.run_epoch) {
        ++retry_count;
        co_await check_coordination_failure("ready epoch", failure_epoch,
                                            failure_info);
        if (std::chrono::steady_clock::now() >= deadline) {
          throw mart_rdma::CoordinationError(
              "CHIME ready epoch timeout: expected=" +
              std::to_string(options_.run_epoch) + " observed=" +
              std::to_string(*observed_epoch));
        }
        co_await yield_backoff(retry_count);
      }
    } while (*observed_epoch != options_.run_epoch);
    co_return;
  }

  auto *ready_value = buffer_alloc_->alloc<uint64_t>(1, true);
  *ready_value = 0;
  co_await rdma_write(options_.ready_epoch, ready_value, sizeof(uint64_t));

  auto *failure_value = buffer_alloc_->alloc<uint64_t>(1, true);
  *failure_value = 0;
  co_await rdma_write(options_.failure_info, failure_value, sizeof(uint64_t));
  co_await rdma_write(options_.failure_epoch, failure_value, sizeof(uint64_t));

  // A new compute process recreates its local RAlloc from the beginning of
  // the same remote region. Clear the old root before reusing those addresses.
  auto *root_value = buffer_alloc_->alloc<uint64_t>(1, true);
  *root_value = 0;
  co_await rdma_write(options_.root_entry, root_value, sizeof(uint64_t));

  auto *start_value = buffer_alloc_->alloc<uint64_t>(1, true);
  *start_value = 0;
  co_await rdma_write(options_.start_counter, start_value, sizeof(uint64_t));

  const ChimeRemotePageAllocation root_leaf =
      page_allocator_.allocate_leaf_page();
  ChimeRemoteLeafPage root_page{};
  root_page.header.level = 0;
  root_page.header.valid = 1;
  co_await write_leaf_page_and_unlock(root_leaf.addr, root_page,
                                      ChimeValock::unlocked(0));

  const ChimeRootEntry root_entry = ChimeRootEntry::make(1, root_leaf.addr);
  bool installed = false;
  uint64_t retry_count = 0;
  while (!installed) {
    uint64_t expected = 0;
    ++runtime_stats_.root_entry_cas_attempts;
    installed =
        co_await rdma_cas(options_.root_entry, expected, root_entry.raw());
    if (installed) {
      ++runtime_stats_.root_entry_cas_successes;
    }
    if (!installed) {
      ChimeRootEntry observed = ChimeRootEntry::from_raw(expected);
      if (observed.valid()) {
        break;
      }
      ++retry_count;
      co_await yield_backoff(retry_count);
    }
  }

  if (!installed) {
    throw std::runtime_error("failed to install a fresh CHIME root");
  }
  *ready_value = options_.run_epoch;
  co_await rdma_write(options_.ready_epoch, ready_value, sizeof(uint64_t));
}







task<ChimeLeafMutationResult> ChimeRdmaClient::put(mart::Key key,
                                                   mart::Value value) {
  if (local_key_locks_ == nullptr) {
    co_return co_await put_uncombined(key, value);
  }

  ChimeLocalKeyLockTicket ticket =
      co_await local_key_locks_->acquire(key, value, worker_);
  ++runtime_stats_.local_key_lock_acquires;
  runtime_stats_.local_key_lock_wait_yields += ticket.wait_yields;
  runtime_stats_.local_key_lock_hash_conflicts += ticket.conflict;
  if (ticket.waited) {
    ++runtime_stats_.local_key_lock_waits;
  }
  if (!ticket.should_publish) {
    ++runtime_stats_.local_key_lock_combined;
    local_key_locks_->release(ticket, true);
    ChimeLeafMutationResult combined;
    combined.applied = true;
    combined.updated = true;
    co_return combined;
  }

  ++runtime_stats_.local_key_lock_publishers;
  ChimeLeafMutationResult result;
  try {
    result = co_await put_uncombined(key, ticket.publish_value.slice());
  } catch (...) {
    local_key_locks_->release(ticket, false);
    throw;
  }
  local_key_locks_->release(ticket, result.applied);
  co_return result;
}

task<ChimeLeafMutationResult>
ChimeRdmaClient::put_uncombined(mart::Key key, mart::Value value) {
  // Persist one immutable variable-length record before entering any leaf
  // critical section. All route retries and split paths below reuse this
  // payload; do not append another record inside those paths.
  buffer_alloc_->ReSet(0);
  ChimePreparedLeafPayload prepared;
  if (options_.allow_inline_payload && chime_can_inline8(key, value)) {
    prepared.payload = chime_inline8_leaf_payload(key, value);
  } else {
    debug_put_stage("put.prepare_record.begin", key);
    prepared.record = co_await append_record(key, value);
    prepared.payload = chime_record_leaf_payload(prepared.record, key);
    debug_put_stage("put.prepare_record.ok", key);
  }

  ChimeLeafMutationResult result;
  for (uint64_t retry = 0; retry <= options_.max_operation_retry; ++retry) {
    buffer_alloc_->ReSet(0);
    ++runtime_stats_.put_attempts;

    debug_put_stage("put.retry.begin", key, retry);
    result = co_await try_put_with_leaf_split(key, prepared);
    debug_put_stage(result.applied ? "put.retry.applied"
                                   : (result.split_required
                                          ? "put.retry.split_required"
                                          : "put.retry.retry_required"),
                    key, retry);
    if (result.applied) {
      co_return result;
    }
    if (!result.retry_required && !result.split_required) {
      co_return result;
    }
    ++runtime_stats_.put_retries;
    co_await yield_backoff(retry + 1);
  }

  result.retry_required = true;
  co_return result;
}

task<ChimeLeafMutationResult>
ChimeRdmaClient::try_put_without_split(
    mart::Key key, const ChimePreparedLeafPayload &prepared) {
  ChimeLeafMutationResult result;
  // Old CHIME's leaf_node_insert returns the current right sibling when a
  // split has advanced the key beyond the locked leaf. Preserve that B-link
  // correction locally; restarting from an as-yet-unpublished parent can
  // route back to the same old leaf forever.
  r_addr retry_leaf_addr = r_addr::Null();

  for (uint64_t retry = 0; retry <= options_.max_operation_retry; ++retry) {
    buffer_alloc_->ReSet(0);

    ChimeLeafPathResult path;
    if (retry_leaf_addr != r_addr::Null()) {
      path.is_valid = true;
      path.leaf_addr = retry_leaf_addr;
      retry_leaf_addr = r_addr::Null();
      debug_put_stage("nosplit.find_path.sibling_hint", key, retry);
    } else {
      debug_put_stage("nosplit.find_path.begin", key, retry);
      path = co_await find_leaf_path(key, false, false);
      debug_put_stage(path.is_valid ? "nosplit.find_path.ok"
                                    : "nosplit.find_path.invalid",
                      key, retry);
    }
    if (!path.is_valid) {
      result.retry_required = true;
      co_return result;
    }

    debug_put_stage("nosplit.lock_leaf.begin", key, retry);
    ChimeNodeLock leaf_lock = co_await lock_leaf(path.leaf_addr);
    debug_put_stage(leaf_lock.locked ? "nosplit.lock_leaf.ok"
                                     : "nosplit.lock_leaf.timeout",
                    key, retry);
    if (!leaf_lock.locked) {
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }
    debug_put_stage("nosplit.read_leaf.begin", key, retry);
    const uint32_t home_idx = leaf_home(key);
    const uint32_t locked_read_count =
        chime_locked_leaf_read_count(leaf_lock.old_lock, home_idx);
    std::optional<ChimeRemoteLeafPage> locked_leaf =
        co_await read_leaf_entry_segments(
            path.leaf_addr,
            chime_leaf_entry_versioned_segment_plan(home_idx,
                                                    locked_read_count));
    debug_put_stage(locked_leaf.has_value() ? "nosplit.read_leaf.ok"
                                            : "nosplit.read_leaf.invalid",
                    key, retry);
    if (!locked_leaf.has_value()) {
      co_await unlock_node(leaf_lock);
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }

    debug_put_stage("nosplit.probe_leaf.begin", key, retry);
    ChimeLeafProbeResult probe = co_await probe_leaf_fence_and_candidates(
        path.leaf_addr, *locked_leaf, key);
    if (!probe.in_fence) {
      if (path.from_tree_cache && perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return tree_cache_.invalidate(path.tree_cache_index); })) {
        ++runtime_stats_.tree_cache_invalidations;
      }
      bool follow_right = probe.right_of_fence;
      if (!follow_right && probe.invalid_reference &&
          packed_addr_is_valid(locked_leaf->header.sibling)) {
        // A fence record can be transiently unreadable while the leaf's
        // valock/max-key entry is still authoritative. This is the same
        // should_turn_right fallback used by the original CHIME writer.
        std::optional<bool> exceeds_max = co_await key_exceeds_locked_leaf_max(
            path.leaf_addr, *locked_leaf, leaf_lock.old_lock, key);
        follow_right = exceeds_max.value_or(false);
      }
      if (follow_right &&
          packed_addr_is_valid(locked_leaf->header.sibling)) {
        retry_leaf_addr =
            packed_raw_to_r_addr(locked_leaf->header.sibling);
        ++runtime_stats_.leaf_path_sibling_follows;
        debug_put_stage("nosplit.fence.follow_sibling", key, retry);
      }
      co_await unlock_node(leaf_lock);
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }

    result.leaf_addr = path.leaf_addr;
    result.old_lock = leaf_lock.old_lock;

    std::optional<uint32_t> existing_slot = probe.slot;
    debug_put_stage(existing_slot.has_value() ? "nosplit.find_slot.hit"
                                              : "nosplit.find_slot.miss",
                    key, retry);
    if (existing_slot.has_value()) {
      ChimeRemoteLeafEntry entry = locked_leaf->records[*existing_slot];
      chime_copy_leaf_payload(entry, prepared.payload);
      bump_entry_version(entry.version);

      ChimeValock new_lock = leaf_lock.old_lock;
      debug_put_stage("nosplit.update.write.begin", key, retry);
      co_await write_leaf_entry_and_unlock(path.leaf_addr, *existing_slot,
                                           entry, new_lock);
      if (perf.Measure(dmindex::perf::Metric::IdxFill, [&]() -> decltype(auto) { return idx_cache_.add_or_update(path.leaf_addr, *existing_slot, key); })) {
        ++runtime_stats_.idx_cache_fills;
      }
      debug_put_stage("nosplit.update.write.ok", key, retry);

      result.applied = true;
      result.updated = true;
      result.start_idx = *existing_slot;
      result.entry_count = 1;
      result.record = prepared.record;
      result.new_lock = new_lock;
      co_return result;
    }

    ChimeRemoteLeafPage page_copy = *locked_leaf;
    const ChimeRemoteLeafEntry planned_payload = prepared.payload;
    ChimeLeafInsertPlan plan =
        plan_hopscotch_insert(page_copy, key, planned_payload,
                              locked_read_count);
    if (!plan.inserted && locked_read_count < kChimeLeafSpanSize) {
      debug_put_stage("nosplit.plan.partial_full_read.begin", key, retry);
      ChimeLeafReadResult full_leaf =
          co_await read_leaf_page(path.leaf_addr, false);
      debug_put_stage(full_leaf.is_valid
                          ? "nosplit.plan.partial_full_read.ok"
                          : "nosplit.plan.partial_full_read.invalid",
                      key, retry);
      if (!full_leaf.is_valid) {
        co_await unlock_node(leaf_lock);
        result.retry_required = true;
        co_await yield_backoff(retry + 1);
        continue;
      }
      page_copy = *full_leaf.page;
      plan = plan_hopscotch_insert(page_copy, key, planned_payload);
    }
    if (!plan.inserted) {
      debug_put_stage("nosplit.plan.full", key, retry);
      co_await unlock_node(leaf_lock);
      result.split_required = true;
      co_return result;
    }

    chime_copy_leaf_payload(page_copy.records[plan.inserted_idx],
                            prepared.payload);

    for (uint32_t idx : plan.touched_idxes) {
      bump_entry_version(page_copy.records[idx].version);
    }

    ChimeValock new_lock = leaf_lock.old_lock;
    const std::vector<uint32_t> empty_idxes =
        leaf_empty_slots(page_copy, plan.start_idx, plan.entry_count);
    new_lock.update_vacancy(plan.start_idx, plan.end_idx, empty_idxes, true);
    if (locked_read_count == kChimeLeafSpanSize) {
      new_lock.update_max_key_idx(co_await leaf_max_key_idx(page_copy));
    }

    debug_put_stage("nosplit.insert.write.begin", key, retry);
    co_await write_leaf_segment_and_unlock(path.leaf_addr, page_copy,
                                           plan.start_idx, plan.entry_count,
                                           new_lock);
    if (perf.Measure(dmindex::perf::Metric::IdxFill, [&]() -> decltype(auto) { return idx_cache_.add_or_update(path.leaf_addr, plan.inserted_idx, key); })) {
      ++runtime_stats_.idx_cache_fills;
    }
    debug_put_stage("nosplit.insert.write.ok", key, retry);

    result.applied = true;
    result.inserted = true;
    result.start_idx = plan.start_idx;
    result.entry_count = plan.entry_count;
    result.record = prepared.record;
    result.new_lock = new_lock;
    co_return result;
  }

  result.retry_required = true;
  co_return result;
}

task<ChimeLeafMutationResult>
ChimeRdmaClient::try_put_with_root_split(
    mart::Key key, const ChimePreparedLeafPayload &prepared) {
  ChimeLeafMutationResult result =
      co_await try_put_without_split(key, prepared);
  if (!result.split_required) {
    co_return result;
  }

  co_return co_await split_root_leaf_and_insert(key, prepared);
}

task<ChimeLeafMutationResult>
ChimeRdmaClient::try_put_with_leaf_split(
    mart::Key key, const ChimePreparedLeafPayload &prepared) {
  ChimeLeafMutationResult result =
      co_await try_put_without_split(key, prepared);
  if (!result.split_required) {
    co_return result;
  }

  debug_put_stage("leafsplit.root_read.begin", key);
  ChimeRootEntry root = co_await read_root_entry();
  debug_put_stage(root.valid() ? "leafsplit.root_read.ok"
                               : "leafsplit.root_read.invalid",
                  key);
  if (root.valid() && root.level() == 1) {
    debug_put_stage("leafsplit.route.root_split", key);
    co_return co_await split_root_leaf_and_insert(key, prepared);
  }

  debug_put_stage("leafsplit.route.parent_split", key);
  co_return co_await split_leaf_and_insert_parent_without_internal_split(
      key, prepared);
}

task<ChimeLeafMutationResult>
ChimeRdmaClient::split_root_leaf_and_insert(
    mart::Key key, const ChimePreparedLeafPayload &prepared) {
  ChimeLeafMutationResult result;

  debug_put_stage("root_split.root_read.begin", key);
  ChimeRootEntry root = co_await read_root_entry();
  debug_put_stage(root.valid() ? "root_split.root_read.ok"
                               : "root_split.root_read.invalid",
                  key);
  if (!root.valid() || root.level() != 1) {
    result.retry_required = true;
    result.split_required = true;
    co_return result;
  }

  debug_put_stage("root_split.lock_leaf.begin", key);
  ChimeNodeLock leaf_lock = co_await lock_leaf(root.addr());
  debug_put_stage(leaf_lock.locked ? "root_split.lock_leaf.ok"
                                   : "root_split.lock_leaf.timeout",
                  key);
  if (!leaf_lock.locked) {
    result.retry_required = true;
    result.split_required = true;
    co_return result;
  }
  debug_put_stage("root_split.root_recheck.begin", key);
  ChimeRootEntry locked_root = co_await read_root_entry();
  if (locked_root.raw() != root.raw() || locked_root.level() != 1) {
    debug_put_stage("root_split.root_recheck.changed", key);
    co_await unlock_node(leaf_lock);
    result.retry_required = true;
    result.split_required = true;
    co_return result;
  }
  debug_put_stage("root_split.root_recheck.ok", key);

  debug_put_stage("root_split.read_leaf.begin", key);
  ChimeLeafReadResult leaf = co_await read_leaf_page(root.addr(), false);
  debug_put_stage(leaf.is_valid ? "root_split.read_leaf.ok"
                                : "root_split.read_leaf.invalid",
                  key);
  if (!leaf.is_valid) {
    co_await unlock_node(leaf_lock);
    result.retry_required = true;
    result.split_required = true;
    co_return result;
  }

  debug_put_stage("root_split.probe_leaf.begin", key);
  ChimeLeafProbeResult probe =
      co_await probe_leaf_fence_and_candidates(root.addr(), *leaf.page, key);
  if (!probe.in_fence) {
    debug_put_stage("root_split.fence.miss", key);
    co_await unlock_node(leaf_lock);
    result.retry_required = true;
    result.split_required = true;
    co_return result;
  }
  debug_put_stage("root_split.fence.ok", key);

  std::optional<uint32_t> existing_slot = probe.slot;
  debug_put_stage(existing_slot.has_value() ? "root_split.find_slot.hit"
                                            : "root_split.find_slot.miss",
                  key);
  if (existing_slot.has_value()) {
    ChimeRemoteLeafEntry entry = leaf.page->records[*existing_slot];
    chime_copy_leaf_payload(entry, prepared.payload);
    bump_entry_version(entry.version);

    ChimeValock new_lock = leaf_lock.old_lock;
    debug_put_stage("root_split.update.write.begin", key);
    co_await write_leaf_entry_and_unlock(root.addr(), *existing_slot, entry,
                                         new_lock);
    if (perf.Measure(dmindex::perf::Metric::IdxFill, [&]() -> decltype(auto) { return idx_cache_.add_or_update(root.addr(), *existing_slot, key); })) {
      ++runtime_stats_.idx_cache_fills;
    }
    debug_put_stage("root_split.update.write.ok", key);

    result.applied = true;
    result.updated = true;
    result.leaf_addr = root.addr();
    result.start_idx = *existing_slot;
    result.entry_count = 1;
    result.record = prepared.record;
    result.old_lock = leaf_lock.old_lock;
    result.new_lock = new_lock;
    co_return result;
  }

  debug_put_stage("root_split.collect_records.begin", key);
  std::vector<ChimeRecordKeyRef> records;
  records.reserve(kChimeLeafSpanSize + 1);
  std::vector<ChimeRemoteLeafEntry> occupied_entries;
  std::vector<ChimeRemoteKeyRef> occupied_refs;
  occupied_entries.reserve(kChimeLeafSpanSize);
  occupied_refs.reserve(kChimeLeafSpanSize);
  auto local_perf_0 = perf.Start(dmindex::perf::Metric::CandidateSelect);
  for (const ChimeRemoteLeafEntry &entry : leaf.page->records) {
    if (!leaf_entry_occupied(entry)) {
      continue;
    }
    occupied_entries.push_back(entry);
    occupied_refs.push_back(chime_leaf_entry_key_ref(entry));
  }
  perf.Stop(local_perf_0);
  debug_put_stage("root_split.collect_records.read_batch", key);
  ChimeBorrowedKeyBatch occupied_batch = co_await read_key_ref_views_batch(
      std::move(occupied_refs), ChimeRecordReadPurpose::BatchedKey);
  for (size_t i = 0; i < occupied_entries.size(); ++i) {
    if (!occupied_batch.keys[i].has_value()) {
      debug_put_stage("root_split.collect_records.invalid", key);
      co_await unlock_node(leaf_lock);
      result.retry_required = true;
      result.split_required = true;
      co_return result;
    }
    records.push_back(ChimeRecordKeyRef{
        occupied_entries[i], mart::OwnedBytes(*occupied_batch.keys[i])});
  }
  occupied_batch.release();
  debug_put_stage("root_split.collect_records.ok", key);

  records.push_back(
      ChimeRecordKeyRef{prepared.payload, mart::OwnedBytes(key)});
  auto local_perf_1 = perf.Start(dmindex::perf::Metric::SortMerge);
  std::sort(records.begin(), records.end(),
            [](const ChimeRecordKeyRef &lhs, const ChimeRecordKeyRef &rhs) {
              return lhs.key.slice().compare(rhs.key.slice()) < 0;
            });
  perf.Stop(local_perf_1);

  debug_put_stage("root_split.build.begin", key);
  ChimeLeafSplitBuild split = build_leaf_split_pages(*leaf.page, records);
  if (!split.built) {
    debug_put_stage("root_split.build.fail", key);
    co_await unlock_node(leaf_lock);
    result.split_required = true;
    co_return result;
  }
  debug_put_stage("root_split.build.ok", key);

  ChimeRemotePageAllocation sibling_alloc =
      page_allocator_.allocate_leaf_page();
  ChimeRemotePageAllocation root_alloc =
      page_allocator_.allocate_internal_page();

  const ChimeRemoteKeyRef split_key_ref =
      chime_leaf_entry_key_ref(split.sibling_records.front().entry);
  split.old_page.header.valid = 1;
  split.old_page.header.level = 0;
  split.old_page.header.sibling = sibling_alloc.packed_addr.raw();
  split.old_page.header.high_fence = split_key_ref;
  ++split.old_page.header.version;

  split.sibling_page.header.valid = 1;
  split.sibling_page.header.level = 0;
  split.sibling_page.header.sibling = leaf.page->header.sibling;
  split.sibling_page.header.low_fence = split_key_ref;
  split.sibling_page.header.high_fence = leaf.page->header.high_fence;
  ++split.sibling_page.header.version;

  const uint32_t old_max_idx =
      max_key_idx_for_entry(split.old_page, split.old_records.back().entry);
  const uint32_t sibling_max_idx =
      max_key_idx_for_entry(split.sibling_page,
                            split.sibling_records.back().entry);

  debug_put_stage("root_split.write_sibling.begin", key);
  co_await write_leaf_page_and_unlock(
      sibling_alloc.addr, split.sibling_page,
      full_leaf_lock(split.sibling_page, sibling_max_idx));
  debug_put_stage("root_split.write_sibling.ok", key);

  ChimeValock old_new_lock = full_leaf_lock(split.old_page, old_max_idx);
  ChimeValock old_locked_image = old_new_lock;
  old_locked_image.set_locked();
  debug_put_stage("root_split.write_old.begin", key);
  // The old root leaf is the only serialization point for a root split.
  // Keep it locked until the new internal root has been published; unlocking
  // here lets a second splitter rewrite the same old root before this CAS.
  co_await write_leaf_page_while_locked(root.addr(), split.old_page,
                                        old_locked_image);
  debug_put_stage("root_split.write_old.ok", key);

  ChimeRemoteInternalPage root_page{};
  root_page.header.valid = 1;
  root_page.header.level = 1;
  root_page.header.leftmost_child = root.packed_addr().raw();
  root_page.records[0].separator = split_key_ref;
  root_page.records[0].child = sibling_alloc.packed_addr.raw();
  debug_put_stage("root_split.write_root_internal.begin", key);
  co_await write_internal_page_and_unlock(root_alloc.addr, root_page,
                                          ChimeValock::unlocked(0));
  debug_put_stage("root_split.write_root_internal.ok", key);

  uint64_t expected_root = root.raw();
  const ChimeRootEntry new_root_entry =
      ChimeRootEntry::make(2, root_alloc.addr);
  debug_put_stage("root_split.cas_root.begin", key);
  ++runtime_stats_.root_entry_cas_attempts;
  const bool root_swapped =
      co_await rdma_cas(options_.root_entry, expected_root,
                        new_root_entry.raw());
  if (root_swapped) {
    ++runtime_stats_.root_entry_cas_successes;
  }
  debug_put_stage(root_swapped ? "root_split.cas_root.ok"
                               : "root_split.cas_root.fail",
                  key);
  if (!root_swapped) {
    co_await unlock_node(ChimeNodeLock{true, root.addr(), leaf_lock.lock_addr,
                                      old_new_lock, 0});
    result.retry_required = true;
    result.split_required = true;
    co_return result;
  }
  co_await unlock_node(ChimeNodeLock{true, root.addr(), leaf_lock.lock_addr,
                                    old_new_lock, 0});

  result.applied = true;
  result.inserted = true;
  result.root_split = true;
  result.leaf_addr = root.addr();
  result.sibling_leaf_addr = sibling_alloc.addr;
  result.new_root_addr = root_alloc.addr;
  result.record = prepared.record;
  result.old_lock = leaf_lock.old_lock;
  result.new_lock = old_new_lock;
  co_return result;
}

task<ChimeLeafMutationResult>
ChimeRdmaClient::split_leaf_and_insert_parent_without_internal_split(
    mart::Key key, const ChimePreparedLeafPayload &prepared) {
  ChimeLeafMutationResult result;

  for (uint64_t retry = 0; retry <= options_.max_operation_retry; ++retry) {
    buffer_alloc_->ReSet(0);

    debug_put_stage("parent_split.retry.begin", key, retry);
    debug_put_stage("parent_split.find_path.begin", key, retry);
    ChimeLeafPathResult path = co_await find_leaf_path(key, false, false);
    debug_put_stage(path.is_valid ? "parent_split.find_path.ok"
                                  : "parent_split.find_path.invalid",
                    key, retry);
    if (!path.is_valid) {
      result.retry_required = true;
      co_return result;
    }

    if (path.root_level == 1) {
      debug_put_stage("parent_split.route.root_split", key, retry);
      co_return co_await split_root_leaf_and_insert(key, prepared);
    }

    if (path.parent_internal_addr == r_addr::Null()) {
      debug_put_stage("parent_split.parent.null", key, retry);
      result.retry_required = true;
      result.split_required = true;
      co_return result;
    }

    debug_put_stage("parent_split.lock_leaf.begin", key, retry);
    ChimeNodeLock leaf_lock = co_await lock_leaf(path.leaf_addr);
    debug_put_stage(leaf_lock.locked ? "parent_split.lock_leaf.ok"
                                     : "parent_split.lock_leaf.timeout",
                    key, retry);
    if (!leaf_lock.locked) {
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }
    debug_put_stage("parent_split.read_leaf.begin", key, retry);
    ChimeLeafReadResult leaf = co_await read_leaf_page(path.leaf_addr, false);
    debug_put_stage(leaf.is_valid ? "parent_split.read_leaf.ok"
                                  : "parent_split.read_leaf.invalid",
                    key, retry);
    if (!leaf.is_valid) {
      co_await unlock_node(leaf_lock);
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }

    debug_put_stage("parent_split.probe_leaf.begin", key, retry);
    ChimeLeafProbeResult probe = co_await probe_leaf_fence_and_candidates(
        path.leaf_addr, *leaf.page, key);
    if (!probe.in_fence) {
      debug_put_stage("parent_split.fence.miss", key, retry);
      if (path.from_tree_cache && perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return tree_cache_.invalidate(path.tree_cache_index); })) {
        ++runtime_stats_.tree_cache_invalidations;
      }
      co_await unlock_node(leaf_lock);
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }
    debug_put_stage("parent_split.fence.ok", key, retry);

    std::optional<uint32_t> existing_slot = probe.slot;
    debug_put_stage(existing_slot.has_value() ? "parent_split.find_slot.hit"
                                              : "parent_split.find_slot.miss",
                    key, retry);
    if (existing_slot.has_value()) {
      ChimeRemoteLeafEntry entry = leaf.page->records[*existing_slot];
      chime_copy_leaf_payload(entry, prepared.payload);
      bump_entry_version(entry.version);

      ChimeValock new_lock = leaf_lock.old_lock;
      debug_put_stage("parent_split.update.write.begin", key, retry);
      co_await write_leaf_entry_and_unlock(path.leaf_addr, *existing_slot,
                                           entry, new_lock);
      if (perf.Measure(dmindex::perf::Metric::IdxFill, [&]() -> decltype(auto) { return idx_cache_.add_or_update(path.leaf_addr, *existing_slot, key); })) {
        ++runtime_stats_.idx_cache_fills;
      }
      debug_put_stage("parent_split.update.write.ok", key, retry);

      result.applied = true;
      result.updated = true;
      result.leaf_addr = path.leaf_addr;
      result.parent_internal_addr = path.parent_internal_addr;
      result.start_idx = *existing_slot;
      result.entry_count = 1;
      result.record = prepared.record;
      result.old_lock = leaf_lock.old_lock;
      result.new_lock = new_lock;
      co_return result;
    }

    ChimeRemoteLeafPage no_split_page = *leaf.page;
    const ChimeRemoteLeafEntry planned_payload = prepared.payload;
    ChimeLeafInsertPlan no_split_plan =
        plan_hopscotch_insert(no_split_page, key, planned_payload);
    if (no_split_plan.inserted) {
      chime_copy_leaf_payload(
          no_split_page.records[no_split_plan.inserted_idx], prepared.payload);

      for (uint32_t idx : no_split_plan.touched_idxes) {
        bump_entry_version(no_split_page.records[idx].version);
      }

      ChimeValock new_lock = leaf_lock.old_lock;
      const std::vector<uint32_t> empty_idxes = leaf_empty_slots(
          no_split_page, no_split_plan.start_idx, no_split_plan.entry_count);
      new_lock.update_vacancy(no_split_plan.start_idx, no_split_plan.end_idx,
                              empty_idxes, true);
      new_lock.update_max_key_idx(co_await leaf_max_key_idx(no_split_page));

      debug_put_stage("parent_split.local_insert.write.begin", key, retry);
      co_await write_leaf_segment_and_unlock(
          path.leaf_addr, no_split_page, no_split_plan.start_idx,
          no_split_plan.entry_count, new_lock);
      debug_put_stage("parent_split.local_insert.write.ok", key, retry);

      result.applied = true;
      result.inserted = true;
      result.leaf_addr = path.leaf_addr;
      result.parent_internal_addr = path.parent_internal_addr;
      result.start_idx = no_split_plan.start_idx;
      result.entry_count = no_split_plan.entry_count;
      result.record = prepared.record;
      result.old_lock = leaf_lock.old_lock;
      result.new_lock = new_lock;
      co_return result;
    }

    debug_put_stage("parent_split.lock_parent.begin", key, retry);
    ChimeNodeLock parent_lock =
        co_await lock_internal(path.parent_internal_addr);
    debug_put_stage(parent_lock.locked ? "parent_split.lock_parent.ok"
                                       : "parent_split.lock_parent.timeout",
                    key, retry);
    if (!parent_lock.locked) {
      co_await unlock_node(leaf_lock);
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }
    bool direct_parent_insert = true;
    debug_put_stage("parent_split.read_parent.begin", key, retry);
    ChimeInternalReadResult parent =
        co_await read_internal_page(path.parent_internal_addr, false);
    debug_put_stage(parent.is_valid ? "parent_split.read_parent.ok"
                                    : "parent_split.read_parent.invalid",
                    key, retry);
    if (!parent.is_valid ||
        !internal_page_points_to_child(*parent.page, path.leaf_addr)) {
      debug_put_stage(parent.is_valid ? "parent_split.parent_child.invalid"
                                      : "parent_split.parent.invalid",
                      key, retry);
      co_await unlock_node(parent_lock);
      direct_parent_insert = false;
    }

    int32_t first_empty = -1;
    if (direct_parent_insert) {
      for (uint32_t idx = 0; idx < kChimeInternalSpanSize; ++idx) {
        if (!internal_entry_occupied(parent.page->records[idx])) {
          first_empty = static_cast<int32_t>(idx);
          break;
        }
      }
    }
    if (direct_parent_insert && first_empty < 0) {
      debug_put_stage("parent_split.parent_full", key, retry);
      co_await unlock_node(parent_lock);
      co_await unlock_node(leaf_lock);
      debug_put_stage("parent_split.internal_split.begin", key, retry);
      ChimeInternalMutationResult parent_split =
          co_await split_internal_without_insert(path.parent_internal_addr);
      debug_put_stage(parent_split.applied
                          ? "parent_split.internal_split.ok"
                          : "parent_split.internal_split.retry",
                      key, retry);
      if (!parent_split.applied) {
        result.retry_required = parent_split.retry_required;
        result.split_required = true;
        result.leaf_addr = path.leaf_addr;
        result.parent_internal_addr = path.parent_internal_addr;
        result.old_lock = leaf_lock.old_lock;
        co_return result;
      }
      co_await yield_backoff(retry + 1);
      continue;
    }

    debug_put_stage("parent_split.collect_records.begin", key, retry);
    std::vector<ChimeRecordKeyRef> records;
    records.reserve(kChimeLeafSpanSize + 1);
    std::vector<ChimeRemoteLeafEntry> occupied_entries;
    std::vector<ChimeRemoteKeyRef> occupied_refs;
    occupied_entries.reserve(kChimeLeafSpanSize);
    occupied_refs.reserve(kChimeLeafSpanSize);
    auto local_perf_2 = perf.Start(dmindex::perf::Metric::CandidateSelect);
    for (const ChimeRemoteLeafEntry &entry : leaf.page->records) {
      if (!leaf_entry_occupied(entry)) {
        continue;
      }
      occupied_entries.push_back(entry);
      occupied_refs.push_back(chime_leaf_entry_key_ref(entry));
    }
    perf.Stop(local_perf_2);
    debug_put_stage("parent_split.collect_records.read_batch", key, retry);
    ChimeBorrowedKeyBatch occupied_batch = co_await read_key_ref_views_batch(
        std::move(occupied_refs), ChimeRecordReadPurpose::BatchedKey);
    for (size_t i = 0; i < occupied_entries.size(); ++i) {
      if (!occupied_batch.keys[i].has_value()) {
        debug_put_stage("parent_split.collect_records.invalid", key, retry);
        if (direct_parent_insert) {
          co_await unlock_node(parent_lock);
        }
        co_await unlock_node(leaf_lock);
        result.retry_required = true;
        result.split_required = true;
        co_return result;
      }
      records.push_back(ChimeRecordKeyRef{
          occupied_entries[i], mart::OwnedBytes(*occupied_batch.keys[i])});
    }
    occupied_batch.release();
    debug_put_stage("parent_split.collect_records.ok", key, retry);

    records.push_back(
        ChimeRecordKeyRef{prepared.payload, mart::OwnedBytes(key)});
    auto local_perf_3 = perf.Start(dmindex::perf::Metric::SortMerge);
    std::sort(records.begin(), records.end(),
              [](const ChimeRecordKeyRef &lhs, const ChimeRecordKeyRef &rhs) {
                return lhs.key.slice().compare(rhs.key.slice()) < 0;
              });
    perf.Stop(local_perf_3);

    debug_put_stage("parent_split.build.begin", key, retry);
    ChimeLeafSplitBuild split = build_leaf_split_pages(*leaf.page, records);
    if (!split.built) {
      debug_put_stage("parent_split.build.fail", key, retry);
      if (direct_parent_insert) {
        co_await unlock_node(parent_lock);
      }
      co_await unlock_node(leaf_lock);
      result.split_required = true;
      co_return result;
    }
    debug_put_stage("parent_split.build.ok", key, retry);

    const ChimeRecordKeyRef &separator = split.sibling_records.front();
    if (direct_parent_insert &&
        chime_key_ref_occupied(parent.page->header.low_fence)) {
      debug_put_stage("parent_split.low_fence.begin", key, retry);
      std::optional<mart::OwnedBytes> low =
          co_await read_key_ref(parent.page->header.low_fence);
      if (!low.has_value() || separator.key.slice().compare(low->slice()) < 0) {
        debug_put_stage("parent_split.low_fence.invalid", key, retry);
        if (direct_parent_insert) {
          co_await unlock_node(parent_lock);
        }
        co_await unlock_node(leaf_lock);
        result.retry_required = true;
        result.split_required = true;
        co_return result;
      }
      debug_put_stage("parent_split.low_fence.ok", key, retry);
    }

    if (direct_parent_insert &&
        chime_key_ref_occupied(parent.page->header.high_fence)) {
      debug_put_stage("parent_split.high_fence.begin", key, retry);
      std::optional<mart::OwnedBytes> high =
          co_await read_key_ref(parent.page->header.high_fence);
      if (!high.has_value() ||
          separator.key.slice().compare(high->slice()) >= 0) {
        debug_put_stage("parent_split.high_fence.invalid", key, retry);
        if (direct_parent_insert) {
          co_await unlock_node(parent_lock);
        }
        co_await unlock_node(leaf_lock);
        result.retry_required = true;
        result.split_required = true;
        co_return result;
      }
      debug_put_stage("parent_split.high_fence.ok", key, retry);
    }

    if (direct_parent_insert) {
      debug_put_stage("parent_split.parent_insert_scan.begin", key, retry);
    } else {
      debug_put_stage("parent_split.parent_insert_from_root", key, retry);
    }
    ChimeRemoteInternalPage parent_page{};
    if (direct_parent_insert) {
      parent_page = *parent.page;
    }
    int32_t insert_idx = -1;
    bool duplicate_separator = false;
    if (direct_parent_insert) {
      for (uint32_t idx = 0; idx < kChimeInternalSpanSize; ++idx) {
        ChimeRemoteInternalEntry &entry = parent_page.records[idx];
        if (!internal_entry_occupied(entry)) {
          first_empty = static_cast<int32_t>(idx);
          break;
        }

        std::optional<mart::OwnedBytes> entry_record =
            co_await read_key_ref(entry.separator);
        if (!entry_record.has_value()) {
          debug_put_stage("parent_split.parent_insert_scan.invalid", key,
                          retry);
          co_await unlock_node(parent_lock);
          co_await unlock_node(leaf_lock);
          result.retry_required = true;
          result.split_required = true;
          co_return result;
        }
        const int cmp = separator.key.slice().compare(entry_record->slice());
        if (cmp == 0) {
          bump_entry_version(entry.version);
          insert_idx = static_cast<int32_t>(idx);
          duplicate_separator = true;
          break;
        }
        if (cmp < 0 && insert_idx < 0) {
          insert_idx = static_cast<int32_t>(idx);
        }
      }
      debug_put_stage(duplicate_separator
                          ? "parent_split.parent_insert_scan.duplicate"
                          : "parent_split.parent_insert_scan.ok",
                      key, retry);
    }

    ChimeRemotePageAllocation sibling_alloc =
        page_allocator_.allocate_leaf_page();
    if (direct_parent_insert && duplicate_separator) {
      parent_page.records[static_cast<uint32_t>(insert_idx)].child =
          sibling_alloc.packed_addr.raw();
    } else if (direct_parent_insert) {
      if (insert_idx < 0) {
        insert_idx = first_empty;
      }
      if (insert_idx < 0 || first_empty < 0 || insert_idx > first_empty) {
        throw std::runtime_error(
            "CHIME parent split selected an invalid insertion slot");
      }
      for (int32_t idx = first_empty; idx > insert_idx; --idx) {
        parent_page.records[idx] = parent_page.records[idx - 1];
        bump_entry_version(parent_page.records[idx].version);
      }

      ChimeRemoteInternalEntry &insert_entry =
          parent_page.records[static_cast<uint32_t>(insert_idx)];
      insert_entry.separator = chime_leaf_entry_key_ref(separator.entry);
      insert_entry.child = sibling_alloc.packed_addr.raw();
      bump_entry_version(insert_entry.version);
    }
    if (direct_parent_insert) {
      ++parent_page.header.version;
    }

    const ChimeRemoteKeyRef split_key_ref =
        chime_leaf_entry_key_ref(separator.entry);
    split.old_page.header.valid = 1;
    split.old_page.header.level = leaf.page->header.level;
    split.old_page.header.sibling = sibling_alloc.packed_addr.raw();
    split.old_page.header.high_fence = split_key_ref;
    ++split.old_page.header.version;

    split.sibling_page.header.valid = 1;
    split.sibling_page.header.level = leaf.page->header.level;
    split.sibling_page.header.sibling = leaf.page->header.sibling;
    split.sibling_page.header.low_fence = split_key_ref;
    split.sibling_page.header.high_fence = leaf.page->header.high_fence;
    ++split.sibling_page.header.version;

    const uint32_t old_max_idx = max_key_idx_for_entry(
        split.old_page, split.old_records.back().entry);
    const uint32_t sibling_max_idx = max_key_idx_for_entry(
        split.sibling_page, split.sibling_records.back().entry);

    debug_put_stage("parent_split.write_sibling.begin", key, retry);
    co_await write_leaf_page_and_unlock(
        sibling_alloc.addr, split.sibling_page,
        full_leaf_lock(split.sibling_page, sibling_max_idx));
    debug_put_stage("parent_split.write_sibling.ok", key, retry);

    ChimeValock leaf_new_lock = full_leaf_lock(split.old_page, old_max_idx);
    ChimeValock leaf_locked_image = leaf_new_lock;
    leaf_locked_image.set_locked();
    debug_put_stage("parent_split.write_old.begin", key, retry);
    // Keep the old leaf locked until its separator is visible from the
    // parent. A cache-routed writer can otherwise reacquire and split the old
    // leaf in the interval between publishing its sibling link and publishing
    // the parent entry, corrupting the two concurrent split images.
    co_await write_leaf_page_while_locked(path.leaf_addr, split.old_page,
                                          leaf_locked_image);
    debug_put_stage("parent_split.write_old.ok", key, retry);

    if (direct_parent_insert) {
      ChimeValock parent_new_lock = parent_lock.old_lock;
      debug_put_stage("parent_split.write_parent.begin", key, retry);
      co_await write_internal_page_and_unlock(path.parent_internal_addr,
                                              parent_page, parent_new_lock);
      debug_put_stage("parent_split.write_parent.ok", key, retry);
    } else {
      debug_put_stage("parent_split.insert_parent_from_root.begin", key,
                      retry);
      ChimeInternalMutationResult parent_result =
          co_await insert_internal_from_root(split_key_ref, sibling_alloc.addr,
                                            1);
      debug_put_stage(parent_result.applied
                          ? "parent_split.insert_parent_from_root.ok"
                          : "parent_split.insert_parent_from_root.retry",
                      key, retry);
      if (!parent_result.applied) {
        co_await unlock_node(ChimeNodeLock{
            true, path.leaf_addr, leaf_lock.lock_addr, leaf_new_lock, 0});
        result.retry_required = parent_result.retry_required;
        result.split_required = parent_result.split_required;
        result.leaf_addr = path.leaf_addr;
        result.parent_internal_addr = parent_result.internal_addr;
        result.sibling_leaf_addr = sibling_alloc.addr;
        result.record = prepared.record;
        result.old_lock = leaf_lock.old_lock;
        result.new_lock = leaf_new_lock;
        co_return result;
      }
    }
    co_await unlock_node(ChimeNodeLock{
        true, path.leaf_addr, leaf_lock.lock_addr, leaf_new_lock, 0});

    result.applied = true;
    result.inserted = true;
    result.leaf_addr = path.leaf_addr;
    result.parent_internal_addr = path.parent_internal_addr;
    result.sibling_leaf_addr = sibling_alloc.addr;
    result.record = prepared.record;
    result.old_lock = leaf_lock.old_lock;
    result.new_lock = leaf_new_lock;
    co_return result;
  }

  result.retry_required = true;
  result.split_required = true;
  co_return result;
}

task<ChimeInternalMutationResult>
ChimeRdmaClient::replace_terminal_child(
    mart::Key route_key, r_addr expected_old_terminal,
    r_addr replacement_terminal) {
  ChimeInternalMutationResult result;

  for (uint64_t retry = 0; retry <= options_.max_operation_retry; ++retry) {
    const uint64_t retry_scratch_base = buffer_alloc_->cur_off();
    ChimeLeafPathResult path = co_await find_leaf_path(route_key, false, false);
    if (!path.is_valid) {
      buffer_alloc_->ReSet(retry_scratch_base);
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }
    if (path.leaf_addr == replacement_terminal) {
      result.applied = true;
      result.idempotent = true;
      result.internal_addr = path.parent_internal_addr;
      co_return result;
    }
    if (path.leaf_addr != expected_old_terminal ||
        path.parent_internal_addr == r_addr::Null()) {
      if (path.from_tree_cache &&
          perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return tree_cache_.invalidate(path.tree_cache_index); })) {
        ++runtime_stats_.tree_cache_invalidations;
      }
      buffer_alloc_->ReSet(retry_scratch_base);
      if (!path.from_tree_cache &&
          path.leaf_addr != expected_old_terminal &&
          path.leaf_addr != replacement_terminal) {
        result.hard_conflict = true;
        co_return result;
      }
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }

    ChimeNodeLock parent_lock =
        co_await lock_internal(path.parent_internal_addr);
    if (!parent_lock.locked) {
      buffer_alloc_->ReSet(retry_scratch_base);
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }
    ChimeInternalReadResult parent =
        co_await read_internal_page(path.parent_internal_addr, false);
    if (!parent.is_valid) {
      co_await unlock_node(parent_lock);
      buffer_alloc_->ReSet(retry_scratch_base);
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }

    ChimeRemoteInternalPage page_copy = *parent.page;
    const uint64_t old_raw = chime_pack_r_addr(expected_old_terminal).raw();
    const uint64_t replacement_raw =
        chime_pack_r_addr(replacement_terminal).raw();
    bool found_old = false;
    bool found_replacement = false;
    if (page_copy.header.leftmost_child == old_raw) {
      page_copy.header.leftmost_child = replacement_raw;
      found_old = true;
    } else if (page_copy.header.leftmost_child == replacement_raw) {
      found_replacement = true;
    }
    for (ChimeRemoteInternalEntry &entry : page_copy.records) {
      if (!internal_entry_occupied(entry)) {
        continue;
      }
      if (entry.child == old_raw) {
        entry.child = replacement_raw;
        bump_entry_version(entry.version);
        found_old = true;
      } else if (entry.child == replacement_raw) {
        found_replacement = true;
      }
    }

    if (!found_old) {
      co_await unlock_node(parent_lock);
      if (found_replacement) {
        result.applied = true;
        result.idempotent = true;
        result.internal_addr = path.parent_internal_addr;
        co_return result;
      }
      if (perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return tree_cache_.invalidate(path.parent_internal_addr); })) {
        ++runtime_stats_.tree_cache_invalidations;
      }
      buffer_alloc_->ReSet(retry_scratch_base);
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }

    ++page_copy.header.version;
    ChimeValock new_lock = parent_lock.old_lock;
    co_await write_internal_page_and_unlock(path.parent_internal_addr,
                                            page_copy, new_lock);
    if (perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return tree_cache_.invalidate(path.parent_internal_addr); })) {
      ++runtime_stats_.tree_cache_invalidations;
    }
    result.applied = true;
    result.internal_addr = path.parent_internal_addr;
    result.old_lock = parent_lock.old_lock;
    result.new_lock = new_lock;
    co_return result;
  }

  result.retry_required = true;
  co_return result;
}
task<ChimeInternalMutationResult>
ChimeRdmaClient::insert_internal_without_split(
    r_addr internal_addr, ChimeRemoteKeyRef separator, r_addr child_addr,
    ChimeInternalSameKeyPolicy same_key_policy) {
  ChimeInternalMutationResult result;
  result.internal_addr = internal_addr;
  result.separator = separator;

  std::optional<mart::OwnedBytes> separator_key =
      co_await read_key_ref(separator);
  if (!separator_key.has_value()) {
    result.retry_required = true;
    co_return result;
  }

  r_addr target_addr = internal_addr;
  for (uint64_t retry = 0; retry <= options_.max_operation_retry; ++retry) {
    const uint64_t retry_scratch_base = buffer_alloc_->cur_off();
    ChimeNodeLock internal_lock = co_await lock_internal(target_addr);
    if (!internal_lock.locked) {
      buffer_alloc_->ReSet(retry_scratch_base);
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }
    ChimeInternalReadResult internal =
        co_await read_internal_page(target_addr, false);
    if (!internal.is_valid) {
      co_await unlock_node(internal_lock);
      buffer_alloc_->ReSet(retry_scratch_base);
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }

    if (chime_key_ref_occupied(internal.page->header.low_fence)) {
      std::optional<mart::OwnedBytes> low =
          co_await read_key_ref(internal.page->header.low_fence);
      if (low.has_value() && separator_key->slice().compare(low->slice()) < 0) {
        ++runtime_stats_.internal_fence_misses;
        co_await unlock_node(internal_lock);
        buffer_alloc_->ReSet(retry_scratch_base);
        result.retry_required = true;
        co_return result;
      }
    }

    if (chime_key_ref_occupied(internal.page->header.high_fence)) {
      std::optional<mart::OwnedBytes> high =
          co_await read_key_ref(internal.page->header.high_fence);
      if (high.has_value() &&
          separator_key->slice().compare(high->slice()) >= 0) {
        co_await unlock_node(internal_lock);
        if (!packed_addr_is_valid(internal.page->header.sibling)) {
          buffer_alloc_->ReSet(retry_scratch_base);
          result.retry_required = true;
          co_return result;
        }
        ++runtime_stats_.internal_path_sibling_follows;
        target_addr = packed_raw_to_r_addr(internal.page->header.sibling);
        result.sibling_addr = target_addr;
        buffer_alloc_->ReSet(retry_scratch_base);
        co_await yield_backoff(retry + 1);
        continue;
      }
    }

    int32_t first_empty = -1;
    int32_t insert_idx = -1;
    ChimeRemoteInternalPage page_copy = *internal.page;
    for (uint32_t idx = 0; idx < kChimeInternalSpanSize; ++idx) {
      ChimeRemoteInternalEntry &entry = page_copy.records[idx];
      if (!internal_entry_occupied(entry)) {
        first_empty = static_cast<int32_t>(idx);
        break;
      }

      std::optional<mart::OwnedBytes> entry_record =
          co_await read_key_ref(entry.separator);
      if (!entry_record.has_value()) {
        co_await unlock_node(internal_lock);
        buffer_alloc_->ReSet(retry_scratch_base);
        result.retry_required = true;
        co_return result;
      }
      const int cmp = separator_key->slice().compare(entry_record->slice());
      if (cmp == 0) {
        const uint64_t requested_child = chime_pack_r_addr(child_addr).raw();
        const ChimeSameKeyDecision decision = chime_same_key_decision(
            same_key_policy, entry.child, requested_child);
        result.internal_addr = target_addr;
        result.insert_idx = idx;
        if (decision.overwrite) {
          entry.child = requested_child;
          bump_entry_version(entry.version);
          ++page_copy.header.version;
          ChimeValock new_lock = internal_lock.old_lock;
          co_await write_internal_page_and_unlock(target_addr, page_copy,
                                                  new_lock);
          result.applied = true;
          result.old_lock = internal_lock.old_lock;
          result.new_lock = new_lock;
        } else {
          co_await unlock_node(internal_lock);
        }
        if (decision.idempotent) {
          result.applied = true;
          result.idempotent = true;
        }
        if (decision.hard_conflict) {
          result.hard_conflict = true;
        }
        co_return result;
      }
      if (cmp < 0 && insert_idx < 0) {
        insert_idx = static_cast<int32_t>(idx);
      }
    }

    if (first_empty < 0) {
      co_await unlock_node(internal_lock);
      buffer_alloc_->ReSet(retry_scratch_base);
      result.split_required = true;
      result.internal_addr = target_addr;
      co_return result;
    }

    if (insert_idx < 0) {
      insert_idx = first_empty;
    }

    if (insert_idx < 0 || insert_idx > first_empty) {
      throw std::runtime_error(
          "CHIME internal insertion selected an invalid slot");
    }
    for (int32_t idx = first_empty; idx > insert_idx; --idx) {
      page_copy.records[idx] = page_copy.records[idx - 1];
      bump_entry_version(page_copy.records[idx].version);
    }

    ChimeRemoteInternalEntry &insert_entry =
        page_copy.records[static_cast<uint32_t>(insert_idx)];
    insert_entry.separator = separator;
    insert_entry.child = chime_pack_r_addr(child_addr).raw();
    bump_entry_version(insert_entry.version);
    ++page_copy.header.version;

    ChimeValock new_lock = internal_lock.old_lock;
    co_await write_internal_page_and_unlock(target_addr, page_copy, new_lock);

    result.applied = true;
    result.internal_addr = target_addr;
    result.insert_idx = static_cast<uint32_t>(insert_idx);
    result.old_lock = internal_lock.old_lock;
    result.new_lock = new_lock;
    co_return result;
  }

  result.retry_required = true;
  co_return result;
}

task<ChimeInternalMutationResult>
ChimeRdmaClient::insert_internal_with_split(
    r_addr internal_addr, ChimeRemoteKeyRef separator, r_addr child_addr,
    ChimeInternalSameKeyPolicy same_key_policy) {
  ChimeInternalMutationResult result =
      co_await insert_internal_without_split(internal_addr, separator,
                                             child_addr, same_key_policy);
  if (!result.split_required) {
    co_return result;
  }

  co_return co_await split_internal_and_insert(
      result.internal_addr, separator, child_addr, same_key_policy);
}

task<ChimeInternalMutationResult>
ChimeRdmaClient::split_internal_and_insert(
    r_addr internal_addr, ChimeRemoteKeyRef separator, r_addr child_addr,
    ChimeInternalSameKeyPolicy same_key_policy) {
  ChimeInternalMutationResult result;
  result.internal_addr = internal_addr;
  result.separator = separator;

  std::optional<mart::OwnedBytes> separator_key =
      co_await read_key_ref(separator);
  if (!separator_key.has_value()) {
    result.retry_required = true;
    co_return result;
  }

  r_addr target_addr = internal_addr;
  for (uint64_t retry = 0; retry <= options_.max_operation_retry; ++retry) {
    const uint64_t retry_scratch_base = buffer_alloc_->cur_off();
    ChimeNodeLock internal_lock = co_await lock_internal(target_addr);
    if (!internal_lock.locked) {
      buffer_alloc_->ReSet(retry_scratch_base);
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }
    ChimeInternalReadResult internal =
        co_await read_internal_page(target_addr, false);
    if (!internal.is_valid) {
      co_await unlock_node(internal_lock);
      buffer_alloc_->ReSet(retry_scratch_base);
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }

    if (chime_key_ref_occupied(internal.page->header.low_fence)) {
      std::optional<mart::OwnedBytes> low =
          co_await read_key_ref(internal.page->header.low_fence);
      if (!low.has_value() || separator_key->slice().compare(low->slice()) < 0) {
        ++runtime_stats_.internal_fence_misses;
        co_await unlock_node(internal_lock);
        buffer_alloc_->ReSet(retry_scratch_base);
        result.retry_required = true;
        co_return result;
      }
    }

    if (chime_key_ref_occupied(internal.page->header.high_fence)) {
      std::optional<mart::OwnedBytes> high =
          co_await read_key_ref(internal.page->header.high_fence);
      if (!high.has_value()) {
        co_await unlock_node(internal_lock);
        buffer_alloc_->ReSet(retry_scratch_base);
        result.retry_required = true;
        co_return result;
      }
      if (separator_key->slice().compare(high->slice()) >= 0) {
        co_await unlock_node(internal_lock);
        if (!packed_addr_is_valid(internal.page->header.sibling)) {
          buffer_alloc_->ReSet(retry_scratch_base);
          result.retry_required = true;
          co_return result;
        }
        ++runtime_stats_.internal_path_sibling_follows;
        target_addr = packed_raw_to_r_addr(internal.page->header.sibling);
        result.sibling_addr = target_addr;
        buffer_alloc_->ReSet(retry_scratch_base);
        co_await yield_backoff(retry + 1);
        continue;
      }
    }

    int32_t first_empty = -1;
    std::vector<ChimeInternalEntryKeyRef> existing;
    existing.reserve(kChimeInternalSpanSize);
    for (uint32_t idx = 0; idx < kChimeInternalSpanSize; ++idx) {
      const ChimeRemoteInternalEntry &entry = internal.page->records[idx];
      if (!internal_entry_occupied(entry)) {
        if (first_empty < 0) {
          first_empty = static_cast<int32_t>(idx);
        }
        continue;
      }

      std::optional<mart::OwnedBytes> entry_record =
          co_await read_key_ref(entry.separator);
      if (!entry_record.has_value()) {
        co_await unlock_node(internal_lock);
        buffer_alloc_->ReSet(retry_scratch_base);
        result.retry_required = true;
        co_return result;
      }

      const int cmp = separator_key->slice().compare(entry_record->slice());
      if (cmp == 0) {
        const uint64_t requested_child = chime_pack_r_addr(child_addr).raw();
        const ChimeSameKeyDecision decision = chime_same_key_decision(
            same_key_policy, entry.child, requested_child);
        result.internal_addr = target_addr;
        result.insert_idx = idx;
        if (decision.overwrite) {
          ChimeRemoteInternalPage duplicate_page = *internal.page;
          duplicate_page.records[idx].child = requested_child;
          bump_entry_version(duplicate_page.records[idx].version);
          ++duplicate_page.header.version;
          ChimeValock new_lock = internal_lock.old_lock;
          co_await write_internal_page_and_unlock(target_addr, duplicate_page,
                                                  new_lock);
          result.applied = true;
          result.old_lock = internal_lock.old_lock;
          result.new_lock = new_lock;
        } else {
          co_await unlock_node(internal_lock);
        }
        if (decision.idempotent) {
          result.applied = true;
          result.idempotent = true;
        }
        if (decision.hard_conflict) {
          result.hard_conflict = true;
        }
        co_return result;
      }

      existing.push_back(ChimeInternalEntryKeyRef{
          entry.separator, std::move(*entry_record), entry.child, entry.version});
    }

    if (first_empty >= 0) {
      co_await unlock_node(internal_lock);
      co_return co_await insert_internal_without_split(target_addr, separator,
                                                       child_addr,
                                                       same_key_policy);
    }

    sort_internal_entry_refs(existing);
    if (existing.size() != kChimeInternalSpanSize) {
      throw std::runtime_error(
          "CHIME full internal page has an inconsistent entry count");
    }
    const size_t median = existing.size() / 2;
    const ChimeInternalEntryKeyRef promoted = existing[median];

    std::vector<ChimeInternalEntryKeyRef> old_entries(
        existing.begin(), existing.begin() +
                              static_cast<std::ptrdiff_t>(median));
    std::vector<ChimeInternalEntryKeyRef> sibling_entries(
        existing.begin() + static_cast<std::ptrdiff_t>(median + 1),
        existing.end());
    ChimeInternalEntryKeyRef inserted{
        separator, mart::OwnedBytes(separator_key->slice()),
        chime_pack_r_addr(child_addr).raw(), 0};
    if (inserted.key.slice().compare(promoted.key.slice()) < 0) {
      old_entries.push_back(inserted);
      sort_internal_entry_refs(old_entries);
    } else {
      sibling_entries.push_back(inserted);
      sort_internal_entry_refs(sibling_entries);
    }

    ChimeRemotePageAllocation sibling_alloc =
        page_allocator_.allocate_internal_page();

    ChimeRemoteInternalPage old_page = *internal.page;
    build_internal_page_records(old_page, old_entries);
    old_page.header.valid = 1;
    old_page.header.level = internal.page->header.level;
    old_page.header.high_fence = promoted.separator;
    old_page.header.sibling = sibling_alloc.packed_addr.raw();
    old_page.header.sibling_leftmost_child = promoted.child;
    ++old_page.header.version;

    ChimeRemoteInternalPage sibling_page{};
    sibling_page.header.valid = 1;
    sibling_page.header.level = internal.page->header.level;
    sibling_page.header.leftmost_child = promoted.child;
    sibling_page.header.sibling_leftmost_child =
        internal.page->header.sibling_leftmost_child;
    sibling_page.header.sibling = internal.page->header.sibling;
    sibling_page.header.low_fence = promoted.separator;
    sibling_page.header.high_fence = internal.page->header.high_fence;
    ++sibling_page.header.version;
    build_internal_page_records(sibling_page, sibling_entries);

    co_await write_internal_page_and_unlock(sibling_alloc.addr, sibling_page,
                                            internal_page_lock(sibling_page));

    ChimeValock old_new_lock = internal_page_lock(old_page);
    co_await write_internal_page_and_unlock(target_addr, old_page,
                                            old_new_lock);

    ChimeRootEntry root = co_await read_root_entry();
    const bool splitting_root =
        root.valid() && root.addr() == target_addr &&
        root.level() == static_cast<uint16_t>(internal.page->header.level + 1);
    if (splitting_root) {
      ChimeRemotePageAllocation root_alloc =
          page_allocator_.allocate_internal_page();
      ChimeRemoteInternalPage root_page{};
      root_page.header.valid = 1;
      root_page.header.level =
          static_cast<uint8_t>(internal.page->header.level + 1);
      root_page.header.leftmost_child = chime_pack_r_addr(target_addr).raw();
      root_page.records[0].separator = promoted.separator;
      root_page.records[0].child = sibling_alloc.packed_addr.raw();
      root_page.records[0].version = 1;
      co_await write_internal_page_and_unlock(root_alloc.addr, root_page,
                                              internal_page_lock(root_page));

      uint64_t expected_root = root.raw();
      const ChimeRootEntry new_root_entry =
          ChimeRootEntry::make(static_cast<uint16_t>(root.level() + 1),
                               root_alloc.addr);
      ++runtime_stats_.root_entry_cas_attempts;
      const bool root_swapped =
          co_await rdma_cas(options_.root_entry, expected_root,
                            new_root_entry.raw());
      if (root_swapped) {
        ++runtime_stats_.root_entry_cas_successes;
      }
      if (!root_swapped) {
        ChimeInternalMutationResult parent_result =
            co_await insert_internal_from_root(
                promoted.separator, sibling_alloc.addr,
                static_cast<uint16_t>(internal.page->header.level + 1));
        if (!parent_result.applied) {
          parent_result.internal_addr = target_addr;
          parent_result.sibling_addr = sibling_alloc.addr;
          co_return parent_result;
        }
      }
    } else {
      ChimeInternalMutationResult parent_result =
          co_await insert_internal_from_root(
              promoted.separator, sibling_alloc.addr,
              static_cast<uint16_t>(internal.page->header.level + 1));
      if (!parent_result.applied) {
        parent_result.internal_addr = target_addr;
        parent_result.sibling_addr = sibling_alloc.addr;
        co_return parent_result;
      }
    }

    result.applied = true;
    result.internal_addr = target_addr;
    result.sibling_addr = sibling_alloc.addr;
    result.separator = promoted.separator;
    result.old_lock = internal_lock.old_lock;
    result.new_lock = old_new_lock;
    co_return result;
  }

  result.retry_required = true;
  co_return result;
}

task<ChimeInternalMutationResult>
ChimeRdmaClient::split_internal_without_insert(r_addr internal_addr) {
  ChimeInternalMutationResult result;
  result.internal_addr = internal_addr;

  for (uint64_t retry = 0; retry <= options_.max_operation_retry; ++retry) {
    ChimeNodeLock internal_lock = co_await lock_internal(internal_addr);
    if (!internal_lock.locked) {
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }
    ChimeInternalReadResult internal =
        co_await read_internal_page(internal_addr, false);
    if (!internal.is_valid) {
      co_await unlock_node(internal_lock);
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }

    std::vector<ChimeInternalEntryKeyRef> existing;
    existing.reserve(kChimeInternalSpanSize);
    bool has_empty = false;
    for (const ChimeRemoteInternalEntry &entry : internal.page->records) {
      if (!internal_entry_occupied(entry)) {
        has_empty = true;
        continue;
      }

      std::optional<mart::OwnedBytes> entry_record =
          co_await read_key_ref(entry.separator);
      if (!entry_record.has_value()) {
        co_await unlock_node(internal_lock);
        result.retry_required = true;
        co_return result;
      }
      existing.push_back(ChimeInternalEntryKeyRef{
          entry.separator, std::move(*entry_record), entry.child, entry.version});
    }

    if (has_empty || existing.size() < 2) {
      co_await unlock_node(internal_lock);
      result.applied = true;
      co_return result;
    }

    sort_internal_entry_refs(existing);
    const size_t median = existing.size() / 2;
    const ChimeInternalEntryKeyRef promoted = existing[median];

    std::vector<ChimeInternalEntryKeyRef> old_entries(
        existing.begin(), existing.begin() +
                              static_cast<std::ptrdiff_t>(median));
    std::vector<ChimeInternalEntryKeyRef> sibling_entries(
        existing.begin() + static_cast<std::ptrdiff_t>(median + 1),
        existing.end());

    ChimeRemotePageAllocation sibling_alloc =
        page_allocator_.allocate_internal_page();

    ChimeRemoteInternalPage old_page = *internal.page;
    build_internal_page_records(old_page, old_entries);
    old_page.header.valid = 1;
    old_page.header.level = internal.page->header.level;
    old_page.header.high_fence = promoted.separator;
    old_page.header.sibling = sibling_alloc.packed_addr.raw();
    old_page.header.sibling_leftmost_child = promoted.child;
    ++old_page.header.version;

    ChimeRemoteInternalPage sibling_page{};
    sibling_page.header.valid = 1;
    sibling_page.header.level = internal.page->header.level;
    sibling_page.header.leftmost_child = promoted.child;
    sibling_page.header.sibling_leftmost_child =
        internal.page->header.sibling_leftmost_child;
    sibling_page.header.sibling = internal.page->header.sibling;
    sibling_page.header.low_fence = promoted.separator;
    sibling_page.header.high_fence = internal.page->header.high_fence;
    ++sibling_page.header.version;
    build_internal_page_records(sibling_page, sibling_entries);

    co_await write_internal_page_and_unlock(sibling_alloc.addr, sibling_page,
                                            internal_page_lock(sibling_page));

    ChimeValock old_new_lock = internal_page_lock(old_page);
    co_await write_internal_page_and_unlock(internal_addr, old_page,
                                            old_new_lock);

    ChimeRootEntry root = co_await read_root_entry();
    const bool splitting_root =
        root.valid() && root.addr() == internal_addr &&
        root.level() == static_cast<uint16_t>(internal.page->header.level + 1);
    if (splitting_root) {
      ChimeRemotePageAllocation root_alloc =
          page_allocator_.allocate_internal_page();
      ChimeRemoteInternalPage root_page{};
      root_page.header.valid = 1;
      root_page.header.level =
          static_cast<uint8_t>(internal.page->header.level + 1);
      root_page.header.leftmost_child =
          chime_pack_r_addr(internal_addr).raw();
      root_page.records[0].separator = promoted.separator;
      root_page.records[0].child = sibling_alloc.packed_addr.raw();
      root_page.records[0].version = 1;
      co_await write_internal_page_and_unlock(root_alloc.addr, root_page,
                                              internal_page_lock(root_page));

      uint64_t expected_root = root.raw();
      const ChimeRootEntry new_root_entry =
          ChimeRootEntry::make(static_cast<uint16_t>(root.level() + 1),
                               root_alloc.addr);
      ++runtime_stats_.root_entry_cas_attempts;
      const bool root_swapped =
          co_await rdma_cas(options_.root_entry, expected_root,
                            new_root_entry.raw());
      if (root_swapped) {
        ++runtime_stats_.root_entry_cas_successes;
      }
      if (!root_swapped) {
        ChimeInternalMutationResult parent_result =
            co_await insert_internal_from_root(
                promoted.separator, sibling_alloc.addr,
                static_cast<uint16_t>(internal.page->header.level + 1));
        if (!parent_result.applied) {
          parent_result.internal_addr = internal_addr;
          parent_result.sibling_addr = sibling_alloc.addr;
          co_return parent_result;
        }
      }
    } else {
      ChimeInternalMutationResult parent_result =
          co_await insert_internal_from_root(
              promoted.separator, sibling_alloc.addr,
              static_cast<uint16_t>(internal.page->header.level + 1));
      if (!parent_result.applied) {
        parent_result.internal_addr = internal_addr;
        parent_result.sibling_addr = sibling_alloc.addr;
        co_return parent_result;
      }
    }

    result.applied = true;
    result.internal_addr = internal_addr;
    result.sibling_addr = sibling_alloc.addr;
    result.separator = promoted.separator;
    result.old_lock = internal_lock.old_lock;
    result.new_lock = old_new_lock;
    co_return result;
  }

  result.retry_required = true;
  co_return result;
}

task<ChimeInternalMutationResult>
ChimeRdmaClient::insert_internal_from_root(ChimeRemoteKeyRef separator,
                                           r_addr child_addr,
                                           uint16_t target_level,
                                           ChimeInternalSameKeyPolicy
                                               same_key_policy) {
  ChimeInternalMutationResult result;
  result.separator = separator;

  std::optional<mart::OwnedBytes> separator_key =
      co_await read_key_ref(separator);
  if (!separator_key.has_value() || target_level == 0) {
    result.retry_required = true;
    co_return result;
  }

  for (uint64_t retry = 0; retry <= options_.max_operation_retry; ++retry) {
    ChimeRootEntry root = co_await read_root_entry();
    if (!root.valid() || root.level() <= target_level) {
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }

    r_addr node_addr = root.addr();
    uint16_t current_level = static_cast<uint16_t>(root.level() - 1);
    while (current_level > target_level) {
      const uint64_t level_scratch_base = buffer_alloc_->cur_off();
      ChimeInternalReadResult internal =
          co_await read_internal_page(node_addr, false);
      if (!internal.is_valid ||
          !packed_addr_is_valid(internal.page->header.leftmost_child)) {
        buffer_alloc_->ReSet(level_scratch_base);
        result.retry_required = true;
        co_return result;
      }

      if (chime_key_ref_occupied(internal.page->header.low_fence)) {
        std::optional<mart::OwnedBytes> low =
            co_await read_key_ref(internal.page->header.low_fence);
        if (!low.has_value() ||
            separator_key->slice().compare(low->slice()) < 0) {
          ++runtime_stats_.internal_fence_misses;
          buffer_alloc_->ReSet(level_scratch_base);
          result.retry_required = true;
          co_return result;
        }
      }

      if (chime_key_ref_occupied(internal.page->header.high_fence)) {
        std::optional<mart::OwnedBytes> high =
            co_await read_key_ref(internal.page->header.high_fence);
        if (!high.has_value()) {
          buffer_alloc_->ReSet(level_scratch_base);
          result.retry_required = true;
          co_return result;
        }
        if (separator_key->slice().compare(high->slice()) >= 0) {
          if (!packed_addr_is_valid(internal.page->header.sibling)) {
            buffer_alloc_->ReSet(level_scratch_base);
            result.retry_required = true;
            co_return result;
          }
          ++runtime_stats_.internal_path_sibling_follows;
          node_addr = packed_raw_to_r_addr(internal.page->header.sibling);
          buffer_alloc_->ReSet(level_scratch_base);
          continue;
        }
      }

      r_addr child =
          packed_raw_to_r_addr(internal.page->header.leftmost_child);
      for (const ChimeRemoteInternalEntry &entry : internal.page->records) {
        if (!internal_entry_occupied(entry)) {
          continue;
        }
        std::optional<mart::OwnedBytes> entry_record =
            co_await read_key_ref(entry.separator);
        if (!entry_record.has_value()) {
          buffer_alloc_->ReSet(level_scratch_base);
          result.retry_required = true;
          co_return result;
        }
        if (separator_key->slice().compare(entry_record->slice()) < 0) {
          break;
        }
        if (!packed_addr_is_valid(entry.child)) {
          buffer_alloc_->ReSet(level_scratch_base);
          result.retry_required = true;
          co_return result;
        }
        child = packed_raw_to_r_addr(entry.child);
      }

      node_addr = child;
      --current_level;
      buffer_alloc_->ReSet(level_scratch_base);
    }

    co_return co_await insert_internal_with_split(
        node_addr, separator, child_addr, same_key_policy);
  }

  result.retry_required = true;
  co_return result;
}

task<ChimeRootEntry> ChimeRdmaClient::read_root_entry() {
  auto *raw = buffer_alloc_->alloc<uint64_t>(1, true);
  co_await rdma_read(options_.root_entry, raw, sizeof(uint64_t), false, ChimeReadBytesPurpose::Root);
  ++runtime_stats_.root_entry_reads;
  co_return ChimeRootEntry::from_raw(*raw);
}

task<ChimeRdmaStructureStats> ChimeRdmaClient::audit_structure() {
  struct PendingPage {
    r_addr addr;
    uint16_t level = 0;
  };

  ChimeRdmaStructureStats audit;
  const ChimeRootEntry root = co_await read_root_entry();
  if (!root.valid()) co_return audit;
  audit.root_level = root.level();

  std::vector<PendingPage> pending;
  pending.push_back({root.addr(), static_cast<uint16_t>(root.level() - 1)});
  std::unordered_set<uint64_t> visited_pages;
  std::unordered_set<uint64_t> visited_records;

  auto record_pointer = [&](mart::KVRecordPointer pointer) {
    if (!pointer.valid() || !visited_records.insert(pointer.packed()).second)
      return;
    ++audit.reachable_record_count;
    if (pointer.has_embedded_length())
      audit.reachable_record_bytes += pointer.embedded_length();
    else
      ++audit.unknown_record_lengths;
  };
  auto record_key_ref = [&](const ChimeRemoteKeyRef &ref) {
    if (ref.kind == kChimePayloadRecord)
      record_pointer(chime_unpack_record_pointer(ref.record));
  };
  auto validate_fences = [&](r_addr page_addr, bool leaf,
                             const ChimeRemoteKeyRef &low,
                             const ChimeRemoteKeyRef &high) -> task<> {
    std::vector<ChimeRemoteKeyRef> refs;
    std::vector<ChimeFenceAuditKind> kinds;
    refs.reserve(2);
    kinds.reserve(2);
    if (chime_key_ref_occupied(low)) {
      refs.push_back(low);
      kinds.push_back(leaf ? ChimeFenceAuditKind::LeafLow
                           : ChimeFenceAuditKind::InternalLow);
    }
    if (chime_key_ref_occupied(high)) {
      refs.push_back(high);
      kinds.push_back(leaf ? ChimeFenceAuditKind::LeafHigh
                           : ChimeFenceAuditKind::InternalHigh);
    }
    if (refs.empty()) co_return;

    std::vector<std::optional<mart::OwnedBytes>> keys =
        co_await read_key_refs_batch(refs, ChimeRecordReadPurpose::LeafFence);
    const uint64_t page_raw = chime_pack_r_addr(page_addr).raw();
    for (size_t index = 0; index < refs.size(); ++index) {
      chime_record_fence_audit(audit, page_raw, kinds[index], refs[index],
                               index < keys.size() && keys[index].has_value());
    }
  };

  while (!pending.empty()) {
    const PendingPage current = pending.back();
    pending.pop_back();
    const uint64_t packed_page = chime_pack_r_addr(current.addr).raw();
    if (!visited_pages.insert(packed_page).second) continue;

    buffer_alloc_->ReSet(0);
    if (current.level == 0) {
      ChimeLeafReadResult read = co_await read_leaf_page(current.addr, false);
      if (!read.is_valid || read.page == nullptr ||
          read.page->header.valid == 0) {
        ++audit.invalid_pages;
        continue;
      }
      const ChimeRemoteLeafPage page = *read.page;
      uint64_t occupied = 0;
      record_key_ref(page.header.low_fence);
      record_key_ref(page.header.high_fence);
      co_await validate_fences(current.addr, true, page.header.low_fence,
                               page.header.high_fence);
      for (const ChimeRemoteLeafEntry &entry : page.records) {
        if (entry.payload_kind == kChimePayloadEmpty) continue;
        ++occupied;
        if (entry.payload_kind == kChimePayloadRecord)
          record_pointer(chime_unpack_record_pointer(entry.record));
      }
      ++audit.leaf_pages;
      audit.leaf_capacity_entries += kChimeLeafSpanSize;
      audit.leaf_occupied_entries += occupied;
      ++audit.leaf_occupancy_hist[std::min<uint64_t>(
          occupied, audit.leaf_occupancy_hist.size() - 1)];
      audit.reachable_page_bytes += kChimeVersionedLeafAllocBytes;
      continue;
    }

    ChimeInternalReadResult read =
        co_await read_internal_page(current.addr, false);
    if (!read.is_valid || read.page == nullptr ||
        read.page->header.valid == 0) {
      ++audit.invalid_pages;
      continue;
    }
    const ChimeRemoteInternalPage page = *read.page;
    uint64_t occupied = 0;
    record_key_ref(page.header.low_fence);
    record_key_ref(page.header.high_fence);
    co_await validate_fences(current.addr, false, page.header.low_fence,
                             page.header.high_fence);
    if (page.header.leftmost_child != 0) {
      pending.push_back(
          {chime_unpack_r_addr(ChimePackedGAddr::from_raw(
               page.header.leftmost_child)),
           static_cast<uint16_t>(current.level - 1)});
    }
    for (const ChimeRemoteInternalEntry &entry : page.records) {
      if (entry.child == 0) continue;
      ++occupied;
      record_key_ref(entry.separator);
      pending.push_back(
          {chime_unpack_r_addr(ChimePackedGAddr::from_raw(entry.child)),
           static_cast<uint16_t>(current.level - 1)});
    }
    ++audit.internal_pages;
    audit.internal_capacity_entries += kChimeInternalSpanSize;
    audit.internal_occupied_entries += occupied;
    ++audit.internal_occupancy_hist[std::min<uint64_t>(
        occupied, audit.internal_occupancy_hist.size() - 1)];
    audit.reachable_page_bytes += kChimeVersionedInternalAllocBytes;
  }

  co_return audit;
}

task<mart::KVRecordPointer> ChimeRdmaClient::append_record(mart::Key key,
                                                           mart::Value value) {
  const uint64_t record_size = mart::PackedKVRecord::required_size(key, value);
  char *record = buffer_alloc_->alloc<char>(record_size, true);
  build_record(record, key, value);

  const r_addr addr = record_alloc_->round_alloc_align(record_size);
  if (addr == r_addr::Null()) {
    throw std::runtime_error("CHIME remote record allocator exhausted");
  }
  const size_t mem_id = ChimeRdmaRuntimeStats::checked_memory_node(addr);
  ++runtime_stats_.record_writes;
  runtime_stats_.record_write_bytes += record_size;
  ++runtime_stats_.record_writes_by_mn[mem_id];
  runtime_stats_.record_write_bytes_by_mn[mem_id] += record_size;
  co_await rdma_write(addr, record, static_cast<uint32_t>(record_size));
  co_return mart::KVRecordPointer::pack(addr.mem_id, addr.p_addr,
                                        record_size);
}

task<ChimeRemoteRecordView>
ChimeRdmaClient::read_record(mart::KVRecordPointer pointer,
                             ChimeRecordReadPurpose purpose) {
  ChimeRemoteRecordView view;
  view.pointer = pointer;
  if (!pointer.valid()) {
    co_return view;
  }

  uint64_t record_size = pointer.embedded_length();
  if (record_size == 0) {
    auto *header = buffer_alloc_->alloc<mart::PackedKVHeader>(1, true);
    ++runtime_stats_.record_batch_header_reads;
    co_await rdma_read(record_addr(pointer), header,
                       sizeof(mart::PackedKVHeader), false, ChimeReadBytesPurpose::Record);
    record_size = remote_record_size(*header);
  }

  char *record = buffer_alloc_->alloc<char>(record_size, true);
  ++runtime_stats_.record_batch_full_reads;
  record_full_record_reads(purpose);
  co_await rdma_read(record_addr(pointer), record,
                     static_cast<uint32_t>(record_size), false, ChimeReadBytesPurpose::Record);

  auto *header = reinterpret_cast<mart::PackedKVHeader *>(record);
  const uint64_t actual_size = remote_record_size(*header);
  if (actual_size > record_size) {
    record_size = actual_size;
    record = buffer_alloc_->alloc<char>(record_size, true);
    ++runtime_stats_.record_batch_rereads;
    co_await rdma_read(record_addr(pointer), record,
                       static_cast<uint32_t>(record_size), false, ChimeReadBytesPurpose::Record);
    header = reinterpret_cast<mart::PackedKVHeader *>(record);
  }

  view.record = record;
  view.record_size = record_size;
  view.key = record_key(record, *header);
  view.value = record_value(record, *header);
  view.is_valid = record_size >= remote_record_size(*header);
  co_return view;
}

task<std::optional<mart::OwnedBytes>>
ChimeRdmaClient::read_record_key(mart::KVRecordPointer pointer,
                                 ChimeRecordReadPurpose purpose) {
  if (!pointer.valid()) {
    co_return std::nullopt;
  }

  std::vector<mart::KVRecordPointer> pointers;
  pointers.push_back(pointer);
  std::vector<std::optional<mart::OwnedBytes>> keys =
      co_await read_record_keys_batch(std::move(pointers), purpose);
  if (keys.empty()) {
    co_return std::nullopt;
  }
  co_return std::move(keys.front());
}

task<> ChimeRdmaClient::doorbell_read_by_mem_id(
    std::vector<SingleRead> reads) {
  if (reads.empty()) {
    co_return;
  }
  runtime_stats_.record_dependent_address_stage(reads.size());

  const size_t max_doorbell_reads =
      static_cast<size_t>(old_chime_doorbell_read_batch_max(
          id_.coro_per_thread));
  std::array<std::vector<SingleRead>, 256> grouped_reads;
  for (const SingleRead &read : reads) {
    const r_addr remote_addr = std::get<0>(read);
    (void)ChimeRdmaRuntimeStats::checked_memory_node(remote_addr);
    grouped_reads[remote_addr.mem_id].push_back(read);
  }

  for (std::vector<SingleRead> &group : grouped_reads) {
    for (size_t offset = 0; offset < group.size();
         offset += max_doorbell_reads) {
      const size_t end =
          std::min(group.size(), offset + max_doorbell_reads);
      std::vector<SingleRead> chunk(group.begin() + offset,
                                    group.begin() + end);
      ++runtime_stats_.doorbell_read_batches;
      runtime_stats_.doorbell_read_ops += chunk.size();
      for (const SingleRead &read : chunk)
        runtime_stats_.doorbell_read_bytes += std::get<2>(read);
      co_await rdma_doorbell_read(chunk, false, ChimeReadBytesPurpose::Record);
    }
  }
}

task<std::vector<ChimeRemoteRecordView>>
ChimeRdmaClient::read_records_batch(
    std::vector<mart::KVRecordPointer> pointers,
    ChimeRecordReadPurpose purpose) {
  co_return co_await read_records_batch_impl(std::move(pointers), purpose, {});
}

task<std::vector<ChimeRemoteRecordView>>
ChimeRdmaClient::read_records_batch_mixed(
    std::vector<mart::KVRecordPointer> pointers,
    std::vector<ChimeRecordReadPurpose> purposes) {
  co_return co_await read_records_batch_impl(
      std::move(pointers), ChimeRecordReadPurpose::Other,
      std::move(purposes));
}

task<std::vector<ChimeRemoteRecordView>>
ChimeRdmaClient::read_records_batch_impl(
    std::vector<mart::KVRecordPointer> pointers,
    ChimeRecordReadPurpose uniform_purpose,
    std::vector<ChimeRecordReadPurpose> purposes) {
  if (pointers.size() != purposes.size()) {
    if (!purposes.empty()) {
      throw std::invalid_argument(
          "CHIME record batch pointer/purpose size mismatch");
    }
  }

  struct PendingRecord {
    size_t index = 0;
    mart::KVRecordPointer pointer;
    uint64_t record_size = 0;
    char *record = nullptr;
    mart::PackedKVHeader *header = nullptr;
  };

  ++runtime_stats_.record_batch_calls;
  runtime_stats_.record_batch_records += pointers.size();

  std::vector<ChimeRemoteRecordView> views(pointers.size());
  std::vector<PendingRecord> pending;
  pending.reserve(pointers.size());

  std::vector<SingleRead> header_reads;
  header_reads.reserve(pointers.size());
  for (size_t i = 0; i < pointers.size(); ++i) {
    views[i].pointer = pointers[i];
    if (!pointers[i].valid()) {
      continue;
    }

    PendingRecord record;
    record.index = i;
    record.pointer = pointers[i];
    record.record_size = pointers[i].embedded_length();
    if (record.record_size == 0) {
      record.header =
          buffer_alloc_->alloc<mart::PackedKVHeader>(1, true);
      header_reads.emplace_back(record_addr(pointers[i]), record.header,
                                sizeof(mart::PackedKVHeader));
    }
    pending.push_back(record);
  }

  runtime_stats_.record_batch_header_reads += header_reads.size();
  co_await doorbell_read_by_mem_id(std::move(header_reads));

  std::vector<SingleRead> record_reads;
  record_reads.reserve(pending.size());
  auto local_perf_4 = perf.Start(dmindex::perf::Metric::RecordParse);
  for (PendingRecord &record : pending) {
    if (record.record_size == 0) {
      record.record_size = remote_record_size(*record.header);
    }
    record.record = buffer_alloc_->alloc<char>(record.record_size, true);
    record_reads.emplace_back(record_addr(record.pointer), record.record,
                              static_cast<uint32_t>(record.record_size));
  }
  perf.Stop(local_perf_4);

  runtime_stats_.record_batch_full_reads += record_reads.size();
  if (purposes.empty()) {
    record_full_record_reads(uniform_purpose, record_reads.size());
  } else {
    for (const PendingRecord &record : pending) {
      record_full_record_reads(purposes[record.index]);
    }
  }
  co_await doorbell_read_by_mem_id(std::move(record_reads));

  std::vector<SingleRead> rereads;
  rereads.reserve(pending.size());
  auto local_perf_5 = perf.Start(dmindex::perf::Metric::RecordParse);
  for (PendingRecord &record : pending) {
    auto *header = reinterpret_cast<mart::PackedKVHeader *>(record.record);
    const uint64_t actual_size = remote_record_size(*header);
    if (actual_size <= record.record_size) {
      continue;
    }
    record.record_size = actual_size;
    record.record = buffer_alloc_->alloc<char>(record.record_size, true);
    rereads.emplace_back(record_addr(record.pointer), record.record,
                         static_cast<uint32_t>(record.record_size));
  }
  perf.Stop(local_perf_5);

  runtime_stats_.record_batch_rereads += rereads.size();
  co_await doorbell_read_by_mem_id(std::move(rereads));

  auto local_perf_6 = perf.Start(dmindex::perf::Metric::RecordParse);
  for (PendingRecord &record : pending) {
    auto *header = reinterpret_cast<mart::PackedKVHeader *>(record.record);
    ChimeRemoteRecordView &view = views[record.index];
    view.pointer = record.pointer;
    view.record = record.record;
    view.record_size = record.record_size;
    view.key = record_key(record.record, *header);
    view.value = record_value(record.record, *header);
    view.is_valid = record.record_size >= remote_record_size(*header);
  }
  perf.Stop(local_perf_6);

  co_return views;
}

task<std::vector<std::optional<mart::OwnedBytes>>>
ChimeRdmaClient::read_record_keys_batch(
    std::vector<mart::KVRecordPointer> pointers,
    ChimeRecordReadPurpose purpose) {
  co_return co_await read_record_keys_batch_impl(std::move(pointers), purpose,
                                                  {});
}

task<std::vector<std::optional<mart::OwnedBytes>>>
ChimeRdmaClient::read_record_keys_batch_mixed(
    std::vector<mart::KVRecordPointer> pointers,
    std::vector<ChimeRecordReadPurpose> purposes) {
  co_return co_await read_record_keys_batch_impl(
      std::move(pointers), ChimeRecordReadPurpose::Other,
      std::move(purposes));
}

task<std::vector<std::optional<mart::OwnedBytes>>>
ChimeRdmaClient::read_record_keys_batch_impl(
    std::vector<mart::KVRecordPointer> pointers,
    ChimeRecordReadPurpose uniform_purpose,
    std::vector<ChimeRecordReadPurpose> purposes) {
  ChimeBorrowedKeyBatch views = co_await read_record_key_views_batch_impl(
      std::move(pointers), uniform_purpose, std::move(purposes));
  std::vector<std::optional<mart::OwnedBytes>> keys(views.keys.size());
  for (size_t i = 0; i < views.keys.size(); ++i) {
    if (views.keys[i].has_value()) {
      keys[i].emplace(*views.keys[i]);
    }
  }
  co_return keys;
}

task<ChimeBorrowedKeyBatch>
ChimeRdmaClient::read_record_key_views_batch_impl(
    std::vector<mart::KVRecordPointer> pointers,
    ChimeRecordReadPurpose uniform_purpose,
    std::vector<ChimeRecordReadPurpose> purposes) {
  if (pointers.size() != purposes.size()) {
    if (!purposes.empty()) {
      throw std::invalid_argument(
          "CHIME record-key batch pointer/purpose size mismatch");
    }
  }

  struct PendingKey {
    size_t index = 0;
    mart::KVRecordPointer pointer;
    uint64_t record_size = 0;
    uint32_t prefix_size = 0;
    char *prefix = nullptr;
    char *key = nullptr;
    bool malformed = false;
  };

  (void)uniform_purpose;
  ChimeBorrowedKeyBatch result(buffer_alloc_, buffer_alloc_->cur_off());

  ++runtime_stats_.record_key_batch_calls;
  runtime_stats_.record_key_batch_records += pointers.size();

  result.keys.resize(pointers.size());
  std::vector<PendingKey> pending;
  pending.reserve(pointers.size());
  std::vector<SingleRead> prefix_reads;
  prefix_reads.reserve(pointers.size());

  for (size_t i = 0; i < pointers.size(); ++i) {
    if (!pointers[i].valid()) {
      continue;
    }

    PendingKey pending_key;
    pending_key.index = i;
    pending_key.pointer = pointers[i];
    pending_key.record_size = pointers[i].embedded_length();
    pending_key.prefix_size = static_cast<uint32_t>(
        pending_key.record_size == 0
            ? sizeof(mart::PackedKVHeader)
            : std::min<uint64_t>(pending_key.record_size,
                                 kChimeRecordKeyPrefixBytes));
    if (pending_key.prefix_size < sizeof(mart::PackedKVHeader)) {
      throw std::runtime_error("CHIME record pointer is shorter than header");
    }
    pending_key.prefix =
        buffer_alloc_->alloc<char>(pending_key.prefix_size, true);
    prefix_reads.emplace_back(record_addr(pointers[i]), pending_key.prefix,
                              pending_key.prefix_size);
    pending.push_back(pending_key);
  }

  runtime_stats_.record_key_prefix_reads += prefix_reads.size();
  for (const SingleRead &read : prefix_reads) {
    runtime_stats_.record_key_prefix_bytes += std::get<2>(read);
  }
  co_await doorbell_read_by_mem_id(std::move(prefix_reads));

  std::vector<SingleRead> key_reads;
  key_reads.reserve(pending.size());
  for (PendingKey &record : pending) {
    auto *header =
        reinterpret_cast<const mart::PackedKVHeader *>(record.prefix);
    uint32_t key_len = header->key_len;
    uint64_t key_end = sizeof(*header) + key_len;
    if (record.record_size != 0 &&
        !chime_packed_record_header_fits(record.record_size, *header)) {
      // A malformed batched prefix can be caused either by a corrupt remote
      // pointer or by the batched read/completion path returning the wrong
      // local buffer. Re-read the same prefix with one ordinary signaled READ
      // to distinguish the two without penalizing the normal path.
      ++runtime_stats_.record_batch_rereads;
      co_await rdma_read(record_addr(record.pointer), record.prefix,
                         record.prefix_size, false, ChimeReadBytesPurpose::Record);
      header =
          reinterpret_cast<const mart::PackedKVHeader *>(record.prefix);
      key_len = header->key_len;
      key_end = sizeof(*header) + key_len;
    }
    if (record.record_size != 0 &&
        !chime_packed_record_header_fits(record.record_size, *header)) {
      // A page snapshot may race a hopscotch/internal-entry rewrite and
      // transiently produce a mixed record pointer.  The ordinary reread
      // above proves that the decoded pointer itself is stale; surface a
      // missing key to the page-level caller so it can discard the snapshot
      // and retry, rather than terminating every replay worker.
      record.malformed = true;
      continue;
    }
    runtime_stats_.record_key_bytes += key_len;
    if (key_len == 0) {
      result.keys[record.index].emplace(mart::Key{});
      continue;
    }
    if (key_end <= record.prefix_size) {
      result.keys[record.index].emplace(
          mart::Key(record.prefix + sizeof(*header), key_len));
      continue;
    }
    record.key = buffer_alloc_->alloc<char>(key_len, true);
    const uint32_t copied = record.prefix_size - sizeof(*header);
    std::memcpy(record.key, record.prefix + sizeof(*header), copied);
    key_reads.emplace_back(record_addr(record.pointer) +
                               record.prefix_size,
                           record.key + copied, key_len - copied);
  }

  runtime_stats_.record_key_reads += key_reads.size();
  co_await doorbell_read_by_mem_id(std::move(key_reads));

  for (const PendingKey &record : pending) {
    if (record.malformed) continue;
    if (result.keys[record.index].has_value()) continue;
    const auto *header =
        reinterpret_cast<const mart::PackedKVHeader *>(record.prefix);
    result.keys[record.index].emplace(mart::Key(record.key, header->key_len));
  }

  co_return result;
}

task<std::optional<mart::OwnedBytes>>
ChimeRdmaClient::read_key_ref(const ChimeRemoteKeyRef &ref,
                              ChimeRecordReadPurpose purpose) {
  if (ref.kind == kChimePayloadInline8) {
    co_return chime_inline8_owned(ref.inline_key);
  }
  if (ref.kind == kChimePayloadRecord) {
    co_return co_await read_record_key(chime_key_ref_record_pointer(ref),
                                       purpose);
  }
  co_return std::nullopt;
}

task<std::vector<std::optional<mart::OwnedBytes>>>
ChimeRdmaClient::read_key_refs_batch(std::vector<ChimeRemoteKeyRef> refs,
                                     ChimeRecordReadPurpose purpose) {
  co_return co_await read_key_refs_batch_impl(std::move(refs), purpose, {});
}

task<std::vector<std::optional<mart::OwnedBytes>>>
ChimeRdmaClient::read_key_refs_batch_mixed(
    std::vector<ChimeRemoteKeyRef> refs,
    std::vector<ChimeRecordReadPurpose> purposes) {
  co_return co_await read_key_refs_batch_impl(
      std::move(refs), ChimeRecordReadPurpose::Other, std::move(purposes));
}

task<std::vector<std::optional<mart::OwnedBytes>>>
ChimeRdmaClient::read_key_refs_batch_impl(
    std::vector<ChimeRemoteKeyRef> refs,
    ChimeRecordReadPurpose uniform_purpose,
    std::vector<ChimeRecordReadPurpose> purposes) {
  if (refs.size() != purposes.size()) {
    if (!purposes.empty()) {
      throw std::invalid_argument(
          "CHIME key-ref batch ref/purpose size mismatch");
    }
  }

  std::vector<std::optional<mart::OwnedBytes>> keys(refs.size());
  std::vector<size_t> record_indices;
  std::vector<mart::KVRecordPointer> record_pointers;
  std::vector<ChimeRecordReadPurpose> record_purposes;
  record_indices.reserve(refs.size());
  record_pointers.reserve(refs.size());
  if (!purposes.empty()) {
    record_purposes.reserve(refs.size());
  }

  for (size_t i = 0; i < refs.size(); ++i) {
    const ChimeRemoteKeyRef &ref = refs[i];
    if (ref.kind == kChimePayloadInline8) {
      keys[i].emplace(chime_inline8_owned(ref.inline_key));
      continue;
    }
    if (ref.kind == kChimePayloadRecord) {
      mart::KVRecordPointer pointer = chime_key_ref_record_pointer(ref);
      if (pointer.valid()) {
        record_indices.push_back(i);
        record_pointers.push_back(pointer);
        if (!purposes.empty()) {
          record_purposes.push_back(purposes[i]);
        }
      }
    }
  }

  if (!record_pointers.empty()) {
    std::vector<std::optional<mart::OwnedBytes>> record_keys;
    if (purposes.empty()) {
      record_keys = co_await read_record_keys_batch(
          std::move(record_pointers), uniform_purpose);
    } else {
      record_keys = co_await read_record_keys_batch_mixed(
          std::move(record_pointers), std::move(record_purposes));
    }
    for (size_t i = 0; i < record_keys.size(); ++i) {
      if (record_keys[i].has_value()) {
        keys[record_indices[i]] = std::move(record_keys[i]);
      }
    }
  }

  co_return keys;
}

task<ChimeBorrowedKeyBatch>
ChimeRdmaClient::read_key_ref_views_batch(
    std::vector<ChimeRemoteKeyRef> refs, ChimeRecordReadPurpose purpose) {
  co_return co_await read_key_ref_views_batch_impl(std::move(refs), purpose,
                                                    {});
}

task<ChimeBorrowedKeyBatch>
ChimeRdmaClient::read_key_ref_views_batch_mixed(
    std::vector<ChimeRemoteKeyRef> refs,
    std::vector<ChimeRecordReadPurpose> purposes) {
  co_return co_await read_key_ref_views_batch_impl(
      std::move(refs), ChimeRecordReadPurpose::Other, std::move(purposes));
}

task<ChimeBorrowedKeyBatch>
ChimeRdmaClient::read_key_ref_views_batch_impl(
    std::vector<ChimeRemoteKeyRef> refs,
    ChimeRecordReadPurpose uniform_purpose,
    std::vector<ChimeRecordReadPurpose> purposes) {
  if (refs.size() != purposes.size() && !purposes.empty()) {
    throw std::invalid_argument(
        "CHIME key-ref view batch ref/purpose size mismatch");
  }

  std::vector<size_t> record_indices;
  std::vector<mart::KVRecordPointer> record_pointers;
  std::vector<ChimeRecordReadPurpose> record_purposes;
  record_indices.reserve(refs.size());
  record_pointers.reserve(refs.size());
  if (!purposes.empty()) record_purposes.reserve(refs.size());

  for (size_t i = 0; i < refs.size(); ++i) {
    if (refs[i].kind != kChimePayloadRecord) continue;
    const mart::KVRecordPointer pointer =
        chime_key_ref_record_pointer(refs[i]);
    if (!pointer.valid()) continue;
    record_indices.push_back(i);
    record_pointers.push_back(pointer);
    if (!purposes.empty()) record_purposes.push_back(purposes[i]);
  }

  ChimeBorrowedKeyBatch result;
  if (purposes.empty()) {
    result = co_await read_record_key_views_batch_impl(
        std::move(record_pointers), uniform_purpose, {});
  } else {
    result = co_await read_record_key_views_batch_impl(
        std::move(record_pointers), ChimeRecordReadPurpose::Other,
        std::move(record_purposes));
  }

  std::vector<std::optional<mart::Slice>> record_keys =
      std::move(result.keys);
  result.keys.resize(refs.size());
  result.inline_keys.resize(refs.size());
  for (size_t i = 0; i < refs.size(); ++i) {
    if (refs[i].kind == kChimePayloadInline8) {
      result.inline_keys[i] = refs[i].inline_key;
      result.keys[i].emplace(
          reinterpret_cast<const char *>(&result.inline_keys[i]),
          sizeof(result.inline_keys[i]));
    }
  }
  for (size_t i = 0; i < record_indices.size(); ++i) {
    result.keys[record_indices[i]] = record_keys[i];
  }
  co_return result;
}

task<std::optional<mart::OwnedBytes>>
ChimeRdmaClient::read_leaf_entry_key(const ChimeRemoteLeafEntry &entry,
                                     ChimeRecordReadPurpose purpose) {
  co_return co_await read_key_ref(chime_leaf_entry_key_ref(entry), purpose);
}

task<std::optional<mart::KVPair>>
ChimeRdmaClient::read_leaf_entry_kv(const ChimeRemoteLeafEntry &entry) {
  if (entry.payload_kind == kChimePayloadInline8) {
    co_return mart::KVPair{chime_inline8_owned(entry.inline_payload.key),
                           chime_inline8_owned(entry.inline_payload.value)};
  }
  if (entry.payload_kind == kChimePayloadRecord && entry.record != 0) {
    // KVRecordPointer already carries the aligned record length.  Reading key
    // and value through separate helpers would fetch the same remote record
    // twice; materialize both owning slices from one full-record read instead.
    ChimeRemoteRecordView record =
        co_await read_record(chime_unpack_record_pointer(entry.record),
                             ChimeRecordReadPurpose::LeafValue);
    if (record.is_valid) {
      co_return mart::KVPair{mart::OwnedBytes(record.key),
                             mart::OwnedBytes(record.value)};
    }
  }
  co_return std::nullopt;
}

bool ChimeRdmaClient::leaf_hash_may_match(
    const ChimeRemoteLeafEntry &entry, uint64_t key_hash) noexcept {
  if (!options_.enable_leaf_hash_filter ||
      entry.payload_kind != kChimePayloadRecord) {
    return true;
  }
  ++runtime_stats_.leaf_hash_checks;
  if (entry.record_payload.key_hash == key_hash) {
    return true;
  }
  ++runtime_stats_.leaf_hash_rejects;
  return false;
}

void ChimeRdmaClient::record_full_record_reads(
    ChimeRecordReadPurpose purpose, uint64_t count) noexcept {
  switch (purpose) {
    case ChimeRecordReadPurpose::Candidate:
      runtime_stats_.candidate_record_reads += count;
      break;
    case ChimeRecordReadPurpose::LeafFence:
      runtime_stats_.leaf_fence_record_reads += count;
      break;
    case ChimeRecordReadPurpose::MaxKey:
      runtime_stats_.max_key_record_reads += count;
      break;
    case ChimeRecordReadPurpose::BatchedKey:
      runtime_stats_.batched_key_record_reads += count;
      break;
    case ChimeRecordReadPurpose::LeafValue:
      runtime_stats_.leaf_value_record_reads += count;
      break;
    case ChimeRecordReadPurpose::Other:
      runtime_stats_.other_record_reads += count;
      break;
  }
}

task<ChimeLeafReadResult>
ChimeRdmaClient::read_leaf_page(r_addr leaf_addr, bool include_lock) {
  ChimeLeafReadResult result;
  result.leaf_addr = leaf_addr;
  const uint32_t read_size =
      include_lock ? static_cast<uint32_t>(kChimeVersionedLeafAllocBytes)
                   : static_cast<uint32_t>(kChimeVersionedLeafBytes);
  for (uint64_t retry = 0; retry <= options_.max_read_retry; ++retry) {
    char *encoded = buffer_alloc_->alloc<char>(read_size, true);
    ++runtime_stats_.leaf_page_reads;
    co_await rdma_read(leaf_addr, encoded, read_size, false, ChimeReadBytesPurpose::Leaf);

    result.image =
        buffer_alloc_->alloc<char>(kChimeRemoteLeafBytes, true);
    result.page = reinterpret_cast<ChimeRemoteLeafPage *>(result.image);
    if (!chime_decode_leaf_page_with_cacheline_versions(encoded,
                                                        *result.page)) {
      ++runtime_stats_.leaf_page_decode_retries;
      result.image = nullptr;
      result.page = nullptr;
      co_await yield_backoff(retry + 1);
      continue;
    }

    if (include_lock) {
      uint64_t raw = 0;
      std::memcpy(&raw, encoded + kChimeVersionedLeafLockOffset,
                  sizeof(raw));
      result.lock = ChimeValock::from_raw(raw);
    }

    result.is_valid = result.page->header.valid != 0;
    co_return result;
  }

  ++runtime_stats_.leaf_page_decode_failures;
  co_return result;
}

task<std::optional<ChimeRemoteLeafPage>>
ChimeRdmaClient::read_leaf_entry_segments(
    r_addr leaf_addr, const ChimeVersionedSegmentPlan &plan) {
  if (leaf_addr == r_addr::Null()) {
    co_return std::nullopt;
  }

  uint64_t read_bytes = sizeof(ChimeRemoteLeafHeader);
  for (uint32_t i = 0; i < plan.segment_count; ++i) {
    const ChimeVersionedSegment &segment = plan.segments[i];
    const uint64_t segment_end =
        segment.encoded_offset + segment.encoded_bytes;
    if (segment_end > kChimeVersionedLeafBytes) {
      co_return std::nullopt;
    }
    read_bytes = std::max(read_bytes, segment_end);
  }

  if (read_bytes > kChimeLeafSegmentPrefixReadMaxBytes) {
    co_return co_await read_leaf_entry_segments(leaf_addr,
                                                segments_from_plan(plan));
  }

  ++runtime_stats_.leaf_segment_reads;
  runtime_stats_.leaf_segment_read_segments += plan.segment_count;

  ChimeRemoteLeafPage page{};
  auto *buffer = buffer_alloc_->alloc<char>(read_bytes, true);
  ++runtime_stats_.leaf_segment_prefix_reads;
  runtime_stats_.leaf_segment_prefix_bytes += read_bytes;
  std::vector<SingleRead> reads;
  reads.emplace_back(leaf_addr, buffer, static_cast<uint32_t>(read_bytes));
  ++runtime_stats_.doorbell_read_batches;
  ++runtime_stats_.doorbell_read_ops;
  runtime_stats_.doorbell_read_bytes += read_bytes;
  co_await rdma_doorbell_read(reads, true, ChimeReadBytesPurpose::Leaf);

  std::memcpy(&page.header, buffer, sizeof(page.header));
  for (uint32_t i = 0; i < plan.segment_count; ++i) {
    const ChimeVersionedSegment &segment = plan.segments[i];
    if (!chime_decode_leaf_segment_with_cacheline_versions(
            buffer + segment.encoded_offset, segment, page)) {
      ++runtime_stats_.leaf_segment_decode_failures;
      co_return std::nullopt;
    }
  }

  if (page.header.valid == 0) {
    co_return std::nullopt;
  }
  co_return page;
}

task<std::optional<ChimeRemoteLeafPage>>
ChimeRdmaClient::read_leaf_entry_segments(
    r_addr leaf_addr, std::vector<ChimeVersionedSegment> segments) {
  if (leaf_addr == r_addr::Null()) {
    co_return std::nullopt;
  }
  ++runtime_stats_.leaf_segment_reads;
  runtime_stats_.leaf_segment_read_segments += segments.size();

  ChimeRemoteLeafPage page{};
  auto *header_buffer =
      buffer_alloc_->alloc<char>(sizeof(ChimeRemoteLeafHeader), true);

  struct SegmentBuffer {
    ChimeVersionedSegment segment;
    char *buffer = nullptr;
  };
  std::vector<SegmentBuffer> segment_buffers;
  segment_buffers.reserve(segments.size());

  std::vector<SingleRead> reads;
  reads.reserve(segments.size() + 1);
  reads.emplace_back(leaf_addr, header_buffer,
                     static_cast<uint32_t>(sizeof(ChimeRemoteLeafHeader)));

  for (const ChimeVersionedSegment &segment : segments) {
    char *segment_buffer =
        buffer_alloc_->alloc<char>(segment.encoded_bytes, true);
    segment_buffers.push_back(SegmentBuffer{segment, segment_buffer});
    reads.emplace_back(leaf_addr + segment.encoded_offset, segment_buffer,
                       segment.encoded_bytes);
  }

  ++runtime_stats_.doorbell_read_batches;
  runtime_stats_.doorbell_read_ops += reads.size();
  for (const SingleRead &read : reads)
    runtime_stats_.doorbell_read_bytes += std::get<2>(read);
  co_await rdma_doorbell_read(reads, true, ChimeReadBytesPurpose::Leaf);
  std::memcpy(&page.header, header_buffer, sizeof(page.header));

  for (const SegmentBuffer &segment_buffer : segment_buffers) {
    if (!chime_decode_leaf_segment_with_cacheline_versions(
            segment_buffer.buffer, segment_buffer.segment, page)) {
      ++runtime_stats_.leaf_segment_decode_failures;
      co_return std::nullopt;
    }
  }

  if (page.header.valid == 0) {
    co_return std::nullopt;
  }
  co_return page;
}

task<ChimeInternalReadResult>
ChimeRdmaClient::read_internal_page(r_addr internal_addr, bool include_lock) {
  ChimeInternalReadResult result;
  result.internal_addr = internal_addr;
  const uint32_t read_size =
      include_lock ? static_cast<uint32_t>(kChimeVersionedInternalAllocBytes)
                   : static_cast<uint32_t>(kChimeVersionedInternalBytes);
  for (uint64_t retry = 0; retry <= options_.max_read_retry; ++retry) {
    char *encoded = buffer_alloc_->alloc<char>(read_size, true);
    ++runtime_stats_.internal_page_reads;
    co_await rdma_read(internal_addr, encoded, read_size, false, ChimeReadBytesPurpose::Internal);

    result.image =
        buffer_alloc_->alloc<char>(kChimeRemoteInternalBytes, true);
    result.page = reinterpret_cast<ChimeRemoteInternalPage *>(result.image);
    if (!chime_decode_internal_page_with_cacheline_versions(encoded,
                                                            *result.page)) {
      ++runtime_stats_.internal_page_decode_retries;
      result.image = nullptr;
      result.page = nullptr;
      co_await yield_backoff(retry + 1);
      continue;
    }

    if (include_lock) {
      uint64_t raw = 0;
      std::memcpy(&raw, encoded + kChimeVersionedInternalLockOffset,
                  sizeof(raw));
      result.lock = ChimeValock::from_raw(raw);
    }

    result.is_valid = result.page->header.valid != 0;
    co_return result;
  }

  ++runtime_stats_.internal_page_decode_failures;
  co_return result;
}

task<ChimeNodeLock> ChimeRdmaClient::lock_leaf(r_addr leaf_addr) {
  co_return co_await lock_node(leaf_addr, true);
}

task<ChimeNodeLock> ChimeRdmaClient::lock_internal(r_addr internal_addr) {
  co_return co_await lock_node(internal_addr, false);
}

task<> ChimeRdmaClient::unlock_node(const ChimeNodeLock &lock) {
  if (!lock.locked) {
    co_return;
  }
  if (lock.old_lock.locked()) {
    throw std::runtime_error("CHIME unlock would republish a locked valock");
  }

  auto *raw = buffer_alloc_->alloc<uint64_t>(1, true);
  *raw = lock.old_lock.raw();
  ++runtime_stats_.unlock_writes;
  co_await rdma_write(lock.lock_addr, raw, sizeof(uint64_t));
  if (lock_ownership_sink_ != nullptr) {
    lock_ownership_sink_->released(lock.node_addr);
  }
}

task<> ChimeRdmaClient::write_leaf_entry_and_unlock(
    r_addr leaf_addr, uint32_t idx, const ChimeRemoteLeafEntry &entry,
    ChimeValock old_lock) {
  if (idx >= kChimeLeafSpanSize || old_lock.locked()) {
    throw std::runtime_error("CHIME leaf unlock arguments are invalid");
  }
  if (perf.Measure(dmindex::perf::Metric::IdxInvalidate, [&]() -> decltype(auto) { return idx_cache_.invalidate(leaf_addr, idx); })) {
    ++runtime_stats_.idx_cache_invalidations;
  }

  ChimeRemoteLeafPage page{};
  page.records[idx] = entry;
  ChimeVersionedSegmentPlan plan =
      chime_leaf_entry_versioned_segment_plan(idx, 1);
  if (plan.segment_count != 1) {
    throw std::runtime_error(
        "CHIME single-entry update crossed versioned segments");
  }
  const ChimeVersionedSegment &segment = plan.segments[0];
  auto *entry_buffer = buffer_alloc_->alloc<char>(segment.encoded_bytes, true);
  chime_encode_leaf_segment_with_cacheline_versions(
      page, segment, entry_buffer, segment.encoded_bytes);

  auto *lock_buffer = buffer_alloc_->alloc<uint64_t>(1, true);
  *lock_buffer = old_lock.raw();

  std::vector<SingleWrite> writes;
  writes.emplace_back(leaf_addr + segment.encoded_offset, entry_buffer,
                      segment.encoded_bytes);
  writes.emplace_back(leaf_addr + kChimeVersionedLeafLockOffset, lock_buffer,
                      static_cast<uint32_t>(sizeof(uint64_t)));
  ++runtime_stats_.doorbell_write_batches;
  runtime_stats_.doorbell_write_ops += writes.size();
  for (const SingleWrite &write : writes)
    runtime_stats_.doorbell_write_bytes += std::get<2>(write);
  ++runtime_stats_.leaf_segment_write_batches;
  runtime_stats_.leaf_segment_write_ops += writes.size();
  co_await rdma_doorbell_write(writes);
  if (lock_ownership_sink_ != nullptr) {
    lock_ownership_sink_->released(leaf_addr);
  }
}

task<ChimeLeafPathResult>
ChimeRdmaClient::find_leaf_path(mart::Key key, bool include_lock,
                                bool read_leaf, bool capture_cursor,
                                bool allow_tree_cache_start) {
  ChimeLeafPathResult path;
  auto fail_path = [&]() {
    if (path.from_tree_cache) {
      if (perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return tree_cache_.invalidate(path.tree_cache_index); })) {
        ++runtime_stats_.tree_cache_invalidations;
      }
    }
    return ChimeLeafPathResult{};
  };

  r_addr node_addr = r_addr::Null();
  uint16_t level = 0;

  ChimeRdmaTreeCacheHit cache_hit;
  if (allow_tree_cache_start) {
    ++runtime_stats_.tree_cache_searches;
    const uint64_t tree_lookup_start =
        false /* legacy timer replaced by perf */ ? cache_now_ns() : 0;
    cache_hit = perf.Measure(dmindex::perf::Metric::CacheLookup, [&]() -> decltype(auto) { return tree_cache_.search(key); });
    const uint64_t tree_lookup_end = false /* legacy timer replaced by perf */ ? cache_now_ns() : 0;
    if (false /* legacy timer replaced by perf */) {
      ++runtime_stats_.tree_cache_lookup_calls;
      runtime_stats_.tree_cache_lookup_ns +=
          tree_lookup_end - tree_lookup_start;
    }
  }
  if (allow_tree_cache_start && cache_hit.valid && cache_hit.root_level > 1 &&
      cache_hit.child_addr != r_addr::Null()) {
    debug_put_stage("path.tree_cache.hit", key);
    ++runtime_stats_.tree_cache_hits;
    path.from_tree_cache = true;
    path.tree_cache_index = cache_hit.entry_index;
    path.parent_internal_addr = cache_hit.internal_addr;
    path.parent_root_level = cache_hit.root_level;
    path.root_level = cache_hit.root_level;
    node_addr = cache_hit.child_addr;
    level = static_cast<uint16_t>(cache_hit.root_level - 1);
  } else {
    debug_put_stage("path.tree_cache.miss", key);
    debug_put_stage("path.root_read.begin", key);
    path.root = co_await read_root_entry();
    if (!path.root.valid()) {
      debug_put_stage("path.root_read.invalid", key);
      co_return path;
    }
    debug_put_stage("path.root_read.ok", key);
    path.root_level = path.root.level();
    node_addr = path.root.addr();
    level = path.root.level();
    if (capture_cursor) {
      path.weak_cursor = ChimeWeakCursor{};
      path.weak_cursor->run_epoch = options_.run_epoch;
      path.weak_cursor->root_raw = path.root.raw();
      path.weak_cursor->current_lower = mart::OwnedBytes(key);
    }
  }

  while (level > 1) {
    const bool validating_cached_internal = path.from_tree_cache;
    path.parent_internal_addr = node_addr;
    path.parent_root_level = level;

    const uint64_t internal_scratch_base = buffer_alloc_->cur_off();
    debug_put_stage("path.internal.read.begin", key, level);
    ChimeInternalReadResult internal =
        co_await read_internal_page(node_addr, false);
    if (!internal.is_valid ||
        !packed_addr_is_valid(internal.page->header.leftmost_child)) {
      debug_put_stage("path.internal.read.invalid", key, level);
      buffer_alloc_->ReSet(internal_scratch_base);
      co_return fail_path();
    }
    const uint64_t internal_page_scratch_end = buffer_alloc_->cur_off();
    debug_put_stage("path.internal.read.ok", key, level);

    if (chime_key_ref_occupied(internal.page->header.low_fence)) {
      debug_put_stage("path.internal.low_fence.begin", key, level);
      std::optional<mart::OwnedBytes> low =
          co_await read_key_ref(internal.page->header.low_fence);
      if (!low.has_value() || key.compare(low->slice()) < 0) {
        ++runtime_stats_.internal_fence_misses;
        if (validating_cached_internal) {
          ++runtime_stats_.tree_cache_stale_internal_fences;
        }
        debug_put_stage("path.internal.low_fence.fail", key, level);
        buffer_alloc_->ReSet(internal_scratch_base);
        co_return fail_path();
      }
      buffer_alloc_->ReSet(internal_page_scratch_end);
      debug_put_stage("path.internal.low_fence.ok", key, level);
    }

    if (chime_key_ref_occupied(internal.page->header.high_fence)) {
      debug_put_stage("path.internal.high_fence.begin", key, level);
      std::optional<mart::OwnedBytes> high =
          co_await read_key_ref(internal.page->header.high_fence);
      if (!high.has_value()) {
        debug_put_stage("path.internal.high_fence.invalid", key, level);
        buffer_alloc_->ReSet(internal_scratch_base);
        co_return fail_path();
      }
      if (key.compare(high->slice()) >= 0) {
        if (validating_cached_internal) {
          ++runtime_stats_.internal_fence_misses;
          ++runtime_stats_.tree_cache_stale_internal_fences;
          debug_put_stage("path.internal.cache_fence.stale", key, level);
          buffer_alloc_->ReSet(internal_scratch_base);
          co_return fail_path();
        }
        if (!packed_addr_is_valid(internal.page->header.sibling)) {
          debug_put_stage("path.internal.sibling.invalid", key, level);
          buffer_alloc_->ReSet(internal_scratch_base);
          co_return fail_path();
        }
        ++runtime_stats_.internal_path_sibling_follows;
        debug_put_stage("path.internal.sibling.follow", key, level);
        node_addr = packed_raw_to_r_addr(internal.page->header.sibling);
        buffer_alloc_->ReSet(internal_scratch_base);
        continue;
      }
      buffer_alloc_->ReSet(internal_page_scratch_end);
      debug_put_stage("path.internal.high_fence.ok", key, level);
    }

    std::vector<r_addr> ordered_children;
    ordered_children.reserve(kChimeInternalSpanSize + 1);
    r_addr child = packed_raw_to_r_addr(internal.page->header.leftmost_child);
    ordered_children.push_back(child);
    for (const ChimeRemoteInternalEntry &entry : internal.page->records) {
      if (!internal_entry_occupied(entry)) {
        continue;
      }
      if (!packed_addr_is_valid(entry.child)) {
        debug_put_stage("path.internal.scan.invalid_child", key, level);
        buffer_alloc_->ReSet(internal_scratch_base);
        co_return fail_path();
      }
      ordered_children.push_back(packed_raw_to_r_addr(entry.child));
    }
    int32_t selected_slot = -1;
    debug_put_stage("path.internal.cache.begin", key, level);
    std::optional<r_addr> cached_child =
        co_await cache_internal_page(node_addr, *internal.page, level, key);
    buffer_alloc_->ReSet(internal_page_scratch_end);
    debug_put_stage("path.internal.cache.ok", key, level);

    if (cached_child.has_value()) {
      child = *cached_child;
      auto found = std::find(ordered_children.begin(), ordered_children.end(), child);
      if (found == ordered_children.end()) {
        buffer_alloc_->ReSet(internal_scratch_base);
        co_return fail_path();
      }
      selected_slot = static_cast<int32_t>(
          std::distance(ordered_children.begin(), found)) - 1;
      debug_put_stage("path.internal.scan.cached", key, level);
    } else {
      debug_put_stage("path.internal.scan.begin", key, level);
      int32_t candidate_slot = -1;
      for (const ChimeRemoteInternalEntry &entry : internal.page->records) {
        if (!internal_entry_occupied(entry)) {
          continue;
        }
        std::optional<mart::OwnedBytes> separator =
            co_await read_key_ref(entry.separator);
        if (!separator.has_value()) {
          continue;
        }
        if (key.compare(separator->slice()) < 0) {
          break;
        }
        child = packed_raw_to_r_addr(entry.child);
        ++candidate_slot;
        selected_slot = candidate_slot;
        buffer_alloc_->ReSet(internal_page_scratch_end);
      }
      debug_put_stage("path.internal.scan.ok", key, level);
    }

    if (capture_cursor && path.weak_cursor.has_value()) {
      ChimeWeakCursorFrame frame;
      frame.internal_addr = node_addr;
      frame.route_level = level;
      frame.node_level = internal.page->header.level;
      frame.page_version = internal.page->header.version;
      frame.slot = selected_slot;
      frame.child = child;
      frame.ordered_children = std::move(ordered_children);
      if (packed_addr_is_valid(internal.page->header.sibling)) {
        frame.sibling_addr =
            packed_raw_to_r_addr(internal.page->header.sibling);
      }
      path.weak_cursor->frames.push_back(std::move(frame));
    }

    node_addr = child;
    --level;
    if (validating_cached_internal) {
      path.from_tree_cache = false;
    }
    buffer_alloc_->ReSet(internal_scratch_base);
  }

  if (!read_leaf) {
    path.is_valid = (node_addr != r_addr::Null());
    path.leaf_addr = node_addr;
    if (capture_cursor && path.weak_cursor.has_value())
      path.weak_cursor->current_terminal = node_addr;
    co_return path;
  }

  bool leaf_parent_refresh_attempted = false;
  for (uint64_t retry = 0; retry <= options_.max_read_retry; ++retry) {
    const uint64_t leaf_scratch_base = buffer_alloc_->cur_off();
    debug_put_stage("path.leaf.read.begin", key, retry);
    ChimeLeafReadResult leaf = co_await read_leaf_page(node_addr, include_lock);
    if (!leaf.is_valid) {
      debug_put_stage("path.leaf.read.invalid", key, retry);
      if (path.from_tree_cache) {
        if (perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return tree_cache_.invalidate(path.tree_cache_index); })) {
          ++runtime_stats_.tree_cache_invalidations;
        }
      }
      path.leaf = leaf;
      path.leaf_addr = node_addr;
      co_return path;
    }
    const uint64_t leaf_page_scratch_end = buffer_alloc_->cur_off();
    debug_put_stage("path.leaf.read.ok", key, retry);

    if (chime_key_ref_occupied(leaf.page->header.low_fence)) {
      debug_put_stage("path.leaf.low_fence.begin", key, retry);
      std::optional<mart::OwnedBytes> low =
          co_await read_key_ref(leaf.page->header.low_fence);
      if (low.has_value() && key.compare(low->slice()) < 0) {
        ++runtime_stats_.leaf_fence_misses;
        debug_put_stage("path.leaf.low_fence.fail", key, retry);
        buffer_alloc_->ReSet(leaf_scratch_base);
        co_return fail_path();
      }
      buffer_alloc_->ReSet(leaf_page_scratch_end);
      debug_put_stage("path.leaf.low_fence.ok", key, retry);
    }

    if (!chime_key_ref_occupied(leaf.page->header.high_fence)) {
      debug_put_stage("path.leaf.high_fence.none", key, retry);
      path.is_valid = true;
      path.leaf_addr = node_addr;
      path.leaf = leaf;
      if (capture_cursor && path.weak_cursor.has_value())
        path.weak_cursor->current_terminal = node_addr;
      co_return path;
    }

    debug_put_stage("path.leaf.high_fence.begin", key, retry);
    std::optional<mart::OwnedBytes> high =
        co_await read_key_ref(leaf.page->header.high_fence);
    if (!high.has_value() || key.compare(high->slice()) < 0) {
      buffer_alloc_->ReSet(leaf_page_scratch_end);
      debug_put_stage(high.has_value() ? "path.leaf.high_fence.target"
                                    : "path.leaf.high_fence.invalid",
                      key, retry);
      path.is_valid = true;
      path.leaf_addr = node_addr;
      path.leaf = leaf;
      if (capture_cursor && path.weak_cursor.has_value())
        path.weak_cursor->current_terminal = node_addr;
      co_return path;
    }

    if (!packed_addr_is_valid(leaf.page->header.sibling)) {
      debug_put_stage("path.leaf.sibling.invalid", key, retry);
      if (path.from_tree_cache) {
        if (perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return tree_cache_.invalidate(path.tree_cache_index); })) {
          ++runtime_stats_.tree_cache_invalidations;
        }
        buffer_alloc_->ReSet(leaf_scratch_base);
        co_return ChimeLeafPathResult{};
      }
      buffer_alloc_->ReSet(leaf_page_scratch_end);
      path.is_valid = true;
      path.leaf_addr = node_addr;
      path.leaf = leaf;
      co_return path;
    }
    const r_addr leaf_sibling_addr =
        packed_raw_to_r_addr(leaf.page->header.sibling);
    if (options_.tree_cache_leaf_parent_refresh && path.from_tree_cache &&
        !leaf_parent_refresh_attempted) {
      leaf_parent_refresh_attempted = true;
      buffer_alloc_->ReSet(leaf_scratch_base);
      std::optional<r_addr> refreshed_child =
          co_await refresh_cached_leaf_parent(key, path, node_addr);
      if (refreshed_child.has_value()) {
        node_addr = *refreshed_child;
        continue;
      }
    }
    ++runtime_stats_.leaf_path_sibling_follows;
    debug_put_stage("path.leaf.sibling.follow", key, retry);
    node_addr = leaf_sibling_addr;
    buffer_alloc_->ReSet(leaf_scratch_base);
  }

  debug_put_stage("path.leaf.read.exhausted", key);
  co_return fail_path();
}


task<bool> ChimeRdmaClient::install_terminal_snapshot(
    const std::vector<ChimeTerminalRouteEntry> &entries) {
  buffer_alloc_->ReSet(0);
  if (entries.empty() || entries.size() > kChimeInternalSpanSize + 1) {
    co_return false;
  }
  for (size_t index = 0; index < entries.size(); ++index) {
    const bool valid_key = options_.terminal_force_remote_keys
                               ? entries[index].lower_key.size() > 0
                               : entries[index].lower_key.size() ==
                                     sizeof(uint64_t);
    if (!valid_key ||
        entries[index].terminal_addr == r_addr::Null() ||
        (entries[index].terminal_addr.p_addr &
         ((1ULL << kChimePackedAddrAlignBits) - 1)) != 0 ||
        (index != 0 &&
         entries[index - 1].lower_key.slice().compare(
             entries[index].lower_key.slice()) >= 0)) {
      co_return false;
    }
  }

  ChimeRootEntry root;
  if (entries.size() == 1) {
    root = ChimeRootEntry::make(1, entries.front().terminal_addr);
  } else {
    std::vector<ChimeRemoteKeyRef> separators(entries.size() - 1);
    for (size_t index = 1; index < entries.size(); ++index) {
      ChimeRemoteKeyRef &separator = separators[index - 1];
      if (options_.terminal_force_remote_keys) {
        const mart::KVRecordPointer pointer = co_await append_record(
            entries[index].lower_key.slice(), mart::Value{});
        if (!pointer.valid()) co_return false;
        separator.kind = kChimePayloadRecord;
        separator.record = chime_pack_record_pointer(pointer);
        ++runtime_stats_.terminal_key_record_writes;
        runtime_stats_.terminal_key_record_bytes += pointer.embedded_length();
      } else {
        separator.kind = kChimePayloadInline8;
        separator.inline_key =
            chime_inline8_raw(entries[index].lower_key.slice());
      }
    }
    ChimeRemotePageAllocation root_alloc =
        page_allocator_.allocate_internal_page();
    ChimeRemoteInternalPage root_page{};
    root_page.header.valid = 1;
    root_page.header.level = 1;
    root_page.header.leftmost_child =
        chime_pack_r_addr(entries.front().terminal_addr).raw();
    for (size_t index = 1; index < entries.size(); ++index) {
      ChimeRemoteInternalEntry &entry = root_page.records[index - 1];
      entry.separator = separators[index - 1];
      entry.child = chime_pack_r_addr(entries[index].terminal_addr).raw();
      entry.version = 1;
    }
    co_await write_internal_page_and_unlock(
        root_alloc.addr, root_page, internal_page_lock(root_page));
    root = ChimeRootEntry::make(2, root_alloc.addr);
  }

  uint64_t expected = 0;
  ++runtime_stats_.root_entry_cas_attempts;
  const bool installed =
      co_await rdma_cas(options_.root_entry, expected, root.raw());
  if (installed) {
    ++runtime_stats_.root_entry_cas_successes;
  }
  co_return installed;
}
task<ChimeTerminalPathResult>
ChimeRdmaClient::find_terminal_path(mart::Key key) {
  buffer_alloc_->ReSet(0);
  ChimeLeafPathResult leaf_path =
      co_await find_leaf_path(key, false, false);

  ChimeTerminalPathResult path;
  path.is_valid = leaf_path.is_valid;
  path.root = leaf_path.root;
  path.root_level = leaf_path.root_level;
  path.terminal_addr = leaf_path.leaf_addr;
  path.parent_internal_addr = leaf_path.parent_internal_addr;
  path.parent_root_level = leaf_path.parent_root_level;
  path.from_tree_cache = leaf_path.from_tree_cache;
  path.tree_cache_index = leaf_path.tree_cache_index;
  path.weak_cursor = std::move(leaf_path.weak_cursor);
  co_return path;
}

task<ChimeTerminalPathResult>
ChimeRdmaClient::find_terminal_path_with_cursor(mart::Key key) {
  buffer_alloc_->ReSet(0);
  ChimeLeafPathResult leaf_path =
      co_await find_leaf_path(key, false, false, true, false);

  ChimeTerminalPathResult path;
  path.is_valid = leaf_path.is_valid;
  path.root = leaf_path.root;
  path.root_level = leaf_path.root_level;
  path.terminal_addr = leaf_path.leaf_addr;
  path.parent_internal_addr = leaf_path.parent_internal_addr;
  path.parent_root_level = leaf_path.parent_root_level;
  path.from_tree_cache = leaf_path.from_tree_cache;
  path.tree_cache_index = leaf_path.tree_cache_index;
  path.weak_cursor = std::move(leaf_path.weak_cursor);
  if (path.weak_cursor.has_value()) {
    weak_terminal_cursor_ = path.weak_cursor;
  }
  co_return path;
}


task<std::optional<r_addr>> ChimeRdmaClient::peek_next_terminal_hint(
    mart::Key current_lower_key, r_addr current_terminal) {
  ++runtime_stats_.tree_cache_searches;
  const uint64_t lookup_begin =
      false /* legacy timer replaced by perf */ ? cache_now_ns() : 0;
  ChimeRdmaTreeCacheHit hit = perf.Measure(dmindex::perf::Metric::CacheLookup, [&]() -> decltype(auto) { return tree_cache_.search(current_lower_key); });
  if (false /* legacy timer replaced by perf */) {
    ++runtime_stats_.tree_cache_lookup_calls;
    runtime_stats_.tree_cache_lookup_ns += cache_now_ns() - lookup_begin;
  }
  if (!hit.valid) {
    co_return std::nullopt;
  }
  ++runtime_stats_.tree_cache_hits;
  co_return tree_cache_.next_terminal_child(hit.entry_index, current_terminal);
}

task<std::optional<r_addr>> ChimeRdmaClient::find_next_terminal(
    mart::Key current_lower_key, r_addr current_terminal) {
  auto cache_search = [&]() {
    ++runtime_stats_.tree_cache_searches;
    const uint64_t lookup_begin =
        false /* legacy timer replaced by perf */ ? cache_now_ns() : 0;
    ChimeRdmaTreeCacheHit hit = perf.Measure(dmindex::perf::Metric::CacheLookup, [&]() -> decltype(auto) { return tree_cache_.search(current_lower_key); });
    if (false /* legacy timer replaced by perf */) {
      ++runtime_stats_.tree_cache_lookup_calls;
      runtime_stats_.tree_cache_lookup_ns += cache_now_ns() - lookup_begin;
    }
    if (hit.valid) ++runtime_stats_.tree_cache_hits;
    return hit;
  };

  ChimeRdmaTreeCacheHit hit = cache_search();
  if (hit.valid) {
    co_return tree_cache_.next_terminal_child(hit.entry_index,
                                               current_terminal);
  }
  ChimeLeafPathResult path =
      co_await find_leaf_path(current_lower_key, false, false);
  if (!path.is_valid) co_return std::nullopt;
  hit = cache_search();
  if (!hit.valid) co_return std::nullopt;
  co_return tree_cache_.next_terminal_child(hit.entry_index,
                                             current_terminal);
}

task<ChimeBoundedSuccessorResult>
ChimeRdmaClient::find_weak_successor_terminal(
    mart::Key current_lower_key, r_addr current_terminal) {
  struct CursorPage {
    r_addr addr = r_addr::Null();
    uint8_t version = 0;
    uint8_t level = 0;
    std::vector<r_addr> ordered_children;
    r_addr sibling_addr = r_addr::Null();
  };

  auto read_ops = [&](const ChimeRdmaRuntimeStats &stats) {
    uint64_t total = 0;
    for (uint64_t value : stats.read_ops_by_mn) total += value;
    return total;
  };
  auto read_bytes = [&](const ChimeRdmaRuntimeStats &stats) {
    uint64_t total = 0;
    for (uint64_t value : stats.read_bytes_by_mn) total += value;
    return total;
  };
  auto read_cursor_page = [&](r_addr addr, uint8_t expected_level,
                              CursorPage &out) -> task<bool> {
    buffer_alloc_->ReSet(0);
    ChimeInternalReadResult read = co_await read_internal_page(addr, true);
    if (!read.is_valid || read.page == nullptr || read.lock.locked() ||
        read.page->header.level != expected_level ||
        !packed_addr_is_valid(read.page->header.leftmost_child)) {
      co_return false;
    }
    out = CursorPage{};
    out.addr = addr;
    out.version = read.page->header.version;
    out.level = read.page->header.level;
    out.ordered_children.push_back(
        packed_raw_to_r_addr(read.page->header.leftmost_child));
    for (uint32_t slot = 0; slot < kChimeInternalSpanSize; ++slot) {
      const ChimeRemoteInternalEntry &entry = read.page->records[slot];
      if (!internal_entry_occupied(entry)) continue;
      if (!packed_addr_is_valid(entry.child)) co_return false;
      out.ordered_children.push_back(packed_raw_to_r_addr(entry.child));
    }
    if (packed_addr_is_valid(read.page->header.sibling)) {
      out.sibling_addr = packed_raw_to_r_addr(read.page->header.sibling);
    }
    co_return true;
  };
  auto make_frame = [](const CursorPage &page, int32_t slot, r_addr child) {
    ChimeWeakCursorFrame frame;
    frame.internal_addr = page.addr;
    frame.route_level = static_cast<uint16_t>(page.level + 1);
    frame.node_level = page.level;
    frame.page_version = page.version;
    frame.slot = slot;
    frame.child = child;
    frame.ordered_children = page.ordered_children;
    frame.sibling_addr = page.sibling_addr;
    return frame;
  };

  ChimeBoundedSuccessorResult result;
  const uint64_t reads_before = read_ops(runtime_stats_);
  const uint64_t bytes_before = read_bytes(runtime_stats_);
  const uint64_t completions_before = runtime_stats_.read_completion_groups;
  const uint64_t root_reads_before = runtime_stats_.root_entry_reads;
  const uint64_t internal_before = runtime_stats_.internal_page_reads;

  auto install_cursor = [&]() -> task<bool> {
    ChimeTerminalPathResult path =
        co_await find_terminal_path_with_cursor(current_lower_key);
    if (!path.is_valid || path.terminal_addr == r_addr::Null() ||
        !path.weak_cursor.has_value()) {
      co_return false;
    }
    weak_terminal_cursor_ = std::move(path.weak_cursor);
    result.cursor_rebuilt = true;
    result.cursor_miss = true;
    result.current_relocated =
        !chime_same_physical_terminal(path.terminal_addr, current_terminal);
    result.root_before = path.root.raw();
    result.root_after = path.root.raw();
    co_return true;
  };
  auto descend_leftmost = [&](size_t depth, r_addr subtree,
                              uint8_t child_level) -> task<r_addr> {
    r_addr current = subtree;
    while (child_level > 0) {
      CursorPage page;
      if (!co_await read_cursor_page(current, child_level, page)) {
        co_return r_addr::Null();
      }
      current = page.ordered_children.front();
      if (weak_terminal_cursor_->frames.size() > depth) {
        weak_terminal_cursor_->frames.resize(depth);
      }
      weak_terminal_cursor_->frames.push_back(make_frame(page, -1, current));
      ++depth;
      --child_level;
    }
    co_return current;
  };

  if (!weak_terminal_cursor_.has_value() ||
      weak_terminal_cursor_->run_epoch != options_.run_epoch ||
      !chime_same_physical_terminal(
          weak_terminal_cursor_->current_terminal, current_terminal)) {
    if (!co_await install_cursor()) {
      result.kind = ChimeBoundedSuccessorKind::HardConflict;
      goto finalize;
    }
  } else {
    result.cursor_hit = true;
    result.root_before = weak_terminal_cursor_->root_raw;
    result.root_after = weak_terminal_cursor_->root_raw;
  }

  while (true) {
    if (!weak_terminal_cursor_.has_value()) {
      result.kind = ChimeBoundedSuccessorKind::HardConflict;
      goto finalize;
    }
    ChimeWeakCursor &cursor = *weak_terminal_cursor_;
    ChimeWeakCursorAdvance advance = chime_plan_weak_cursor_advance(cursor);
    switch (advance.kind) {
      case ChimeWeakCursorAdvanceKind::SameParent: {
        result.same_parent = true;
        result.candidate = advance.target;
        result.kind = ChimeBoundedSuccessorKind::Found;
        goto finalize;
      }
      case ChimeWeakCursorAdvanceKind::AncestorNext: {
        result.cross_ancestor = true;
        result.ancestor_ascents = advance.ancestor_ascents;
        r_addr candidate = advance.target;
        if (advance.descend_level > 0) {
          candidate = co_await descend_leftmost(advance.source_frame + 1,
                                                advance.target,
                                                advance.descend_level);
          if (candidate == r_addr::Null()) {
            weak_terminal_cursor_.reset();
            if (!co_await install_cursor()) {
              result.kind = ChimeBoundedSuccessorKind::HardConflict;
              goto finalize;
            }
            continue;
          }
          result.ancestor_descents = advance.descend_level;
        }
        cursor.current_terminal = candidate;
        result.candidate = candidate;
        result.kind = ChimeBoundedSuccessorKind::Found;
        goto finalize;
      }
      case ChimeWeakCursorAdvanceKind::SiblingFallback: {
        CursorPage sibling;
        if (!co_await read_cursor_page(advance.target, advance.descend_level,
                                       sibling)) {
          weak_terminal_cursor_.reset();
          if (!co_await install_cursor()) {
            result.kind = ChimeBoundedSuccessorKind::HardConflict;
            goto finalize;
          }
          continue;
        }
        const r_addr next_subtree = sibling.ordered_children.front();
        cursor.frames.push_back(make_frame(sibling, -1, next_subtree));
        r_addr candidate = next_subtree;
        if (sibling.level > 1) {
          candidate = co_await descend_leftmost(advance.source_frame + 1,
                                                next_subtree,
                                                static_cast<uint8_t>(sibling.level - 1));
          if (candidate == r_addr::Null()) {
            weak_terminal_cursor_.reset();
            if (!co_await install_cursor()) {
              result.kind = ChimeBoundedSuccessorKind::HardConflict;
              goto finalize;
            }
            continue;
          }
          result.ancestor_descents = sibling.level - 1;
        }
        result.cross_sibling = true;
        result.cross_ancestor = advance.ancestor_ascents > 0;
        result.ancestor_ascents = advance.ancestor_ascents;
        cursor.current_terminal = candidate;
        result.candidate = candidate;
        result.kind = ChimeBoundedSuccessorKind::Found;
        goto finalize;
      }
      case ChimeWeakCursorAdvanceKind::Rightmost:
        result.kind = ChimeBoundedSuccessorKind::Rightmost;
        goto finalize;
    }
  }

finalize:
  result.root_reads = runtime_stats_.root_entry_reads - root_reads_before;
  result.internal_pages_read = runtime_stats_.internal_page_reads - internal_before;
  result.read_wqes = read_ops(runtime_stats_) - reads_before;
  result.read_bytes = read_bytes(runtime_stats_) - bytes_before;
  result.read_completion_groups =
      runtime_stats_.read_completion_groups - completions_before;
  co_return result;
}

task<ChimeStrictSuccessorResult>
ChimeRdmaClient::find_strict_successor_terminal(
    mart::Key current_lower_key, r_addr current_terminal) {
  ++runtime_stats_.full_root_oracle_calls;
  auto read_ops = [&](const ChimeRdmaRuntimeStats &stats) {
    uint64_t total = 0;
    for (uint64_t value : stats.read_ops_by_mn) total += value;
    return total;
  };
  auto read_bytes = [&](const ChimeRdmaRuntimeStats &stats) {
    uint64_t total = 0;
    for (uint64_t value : stats.read_bytes_by_mn) total += value;
    return total;
  };
  const uint64_t reads_before = read_ops(runtime_stats_);
  const uint64_t bytes_before = read_bytes(runtime_stats_);
  const uint64_t completions_before = runtime_stats_.read_completion_groups;
  ChimeStrictSuccessorResult result;
  result.input_current = current_terminal;

  buffer_alloc_->ReSet(0);
  const ChimeRootEntry root_before = co_await read_root_entry();
  ++result.dependent_stages;
  result.root_before = root_before.raw();
  bool hard_conflict = !root_before.valid() || current_lower_key.len == 0 ||
                       current_terminal == r_addr::Null();
  r_addr direct_current = r_addr::Null();
  std::vector<ChimeStrictSuccessorObservation> observations;

  if (!hard_conflict) {
    ChimeTerminalPathResult current_path =
        co_await find_terminal_path(current_lower_key);
    ++result.dependent_stages;
    if (!current_path.is_valid ||
        current_path.terminal_addr == r_addr::Null()) {
      hard_conflict = true;
    } else {
      direct_current = current_path.terminal_addr;
      result.normalized_current = direct_current;
      result.current_relocated =
          !chime_same_physical_terminal(current_terminal, direct_current);
    }
  }

  if (!hard_conflict && root_before.level() == 1) {
    observations.push_back(ChimeStrictSuccessorObservation{
        mart::OwnedBytes(current_lower_key), root_before.addr()});
  } else if (!hard_conflict) {
    struct PendingInternal {
      r_addr addr = r_addr::Null();
      uint16_t level = 0;
    };
    std::vector<PendingInternal> pending{{
        root_before.addr(), static_cast<uint16_t>(root_before.level() - 1)}};
    std::set<uint64_t> visited;
    constexpr uint64_t kStrictPageBound = 1ULL << 20;
    while (!pending.empty() && !hard_conflict) {
      const PendingInternal current = pending.back();
      pending.pop_back();
      const uint64_t identity = chime_pack_r_addr(current.addr).raw();
      if (!visited.insert(identity).second ||
          visited.size() > kStrictPageBound) {
        hard_conflict = true;
        break;
      }
      buffer_alloc_->ReSet(0);
      ChimeInternalReadResult read =
          co_await read_internal_page(current.addr, false);
      ++result.dependent_stages;
      ++result.internal_pages_read;
      if (!read.is_valid || read.page == nullptr ||
          read.page->header.level != current.level ||
          !packed_addr_is_valid(read.page->header.leftmost_child)) {
        hard_conflict = true;
        break;
      }
      std::vector<r_addr> children{
          packed_raw_to_r_addr(read.page->header.leftmost_child)};
      std::vector<ChimeRemoteKeyRef> lower_refs;
      std::vector<r_addr> lower_children;
      if (current.level == 1 &&
          chime_key_ref_occupied(read.page->header.low_fence)) {
        lower_refs.push_back(read.page->header.low_fence);
        lower_children.push_back(children.front());
      } else if (current.level == 1) {
        observations.push_back(
            ChimeStrictSuccessorObservation{std::nullopt, children.front()});
      }
      for (const ChimeRemoteInternalEntry &entry : read.page->records) {
        if (!internal_entry_occupied(entry)) continue;
        if (!packed_addr_is_valid(entry.child)) {
          hard_conflict = true;
          break;
        }
        const r_addr child = packed_raw_to_r_addr(entry.child);
        children.push_back(child);
        if (current.level == 1) {
          lower_refs.push_back(entry.separator);
          lower_children.push_back(child);
        }
      }
      if (hard_conflict) break;
      if (current.level == 1) {
        result.terminal_children += children.size();
        if (!lower_refs.empty()) {
          std::vector<std::optional<mart::OwnedBytes>> lowers =
              co_await read_key_refs_batch(std::move(lower_refs));
          ++result.dependent_stages;
          if (lowers.size() != lower_children.size()) {
            hard_conflict = true;
            break;
          }
          for (size_t index = 0; index < lowers.size(); ++index) {
            if (!lowers[index].has_value()) {
              hard_conflict = true;
              break;
            }
            observations.push_back(ChimeStrictSuccessorObservation{
                std::move(*lowers[index]), lower_children[index]});
          }
        }
      } else {
        for (r_addr child : children)
          pending.push_back(PendingInternal{
              child, static_cast<uint16_t>(current.level - 1)});
      }
    }
  }

  ChimeStrictSuccessorResult decision;
  if (!hard_conflict) {
    decision = chime_strict_successor_decide(
        current_lower_key, current_terminal, direct_current, observations,
        std::nullopt, false, true);
    if (decision.kind == ChimeStrictSuccessorKind::Found) {
      ChimeTerminalPathResult candidate_path = co_await find_terminal_path(
          decision.candidate_lower->slice());
      ++result.dependent_stages;
      const std::optional<r_addr> direct_candidate =
          candidate_path.is_valid
              ? std::optional<r_addr>(candidate_path.terminal_addr)
              : std::nullopt;
      decision = chime_strict_successor_decide(
          current_lower_key, current_terminal, direct_current, observations,
          direct_candidate, true, true);
    }
  }

  buffer_alloc_->ReSet(0);
  const ChimeRootEntry root_after = co_await read_root_entry();
  ++result.dependent_stages;
  result.root_after = root_after.raw();
  if (hard_conflict || decision.kind == ChimeStrictSuccessorKind::HardConflict) {
    result.kind = ChimeStrictSuccessorKind::HardConflict;
  } else if (result.root_before != result.root_after) {
    result.kind = ChimeStrictSuccessorKind::RetryRootAdvanced;
  } else {
    result.kind = decision.kind;
    result.normalized_current = decision.normalized_current;
    result.current_relocated = decision.current_relocated;
    result.candidate = decision.candidate;
    result.candidate_lower = std::move(decision.candidate_lower);
  }
  result.read_wqes = read_ops(runtime_stats_) - reads_before;
  result.read_bytes = read_bytes(runtime_stats_) - bytes_before;
  result.read_completion_groups =
      runtime_stats_.read_completion_groups - completions_before;
  runtime_stats_.full_root_oracle_read_wqes += result.read_wqes;
  runtime_stats_.full_root_oracle_read_bytes += result.read_bytes;
  runtime_stats_.full_root_oracle_dependent_stages += result.dependent_stages;
  co_return result;
}

task<ChimeBoundedSuccessorResult>
ChimeRdmaClient::find_bounded_successor_terminal(
    mart::Key current_lower_key, r_addr current_terminal) {
  struct CursorPageEntry {
    ChimeRemoteKeyRef separator;
    std::optional<mart::OwnedBytes> lower;
    r_addr child = r_addr::Null();
    uint32_t slot = 0;
  };
  struct CursorPage {
    r_addr addr = r_addr::Null();
    uint8_t version = 0;
    uint8_t level = 0;
    r_addr leftmost = r_addr::Null();
    r_addr sibling = r_addr::Null();
    std::optional<ChimeRemoteKeyRef> low_ref;
    std::optional<ChimeRemoteKeyRef> high_ref;
    std::optional<mart::OwnedBytes> low;
    std::optional<mart::OwnedBytes> high;
    std::vector<CursorPageEntry> entries;
  };

  auto read_ops = [&](const ChimeRdmaRuntimeStats &stats) {
    uint64_t total = 0;
    for (uint64_t value : stats.read_ops_by_mn) total += value;
    return total;
  };
  auto read_bytes = [&](const ChimeRdmaRuntimeStats &stats) {
    uint64_t total = 0;
    for (uint64_t value : stats.read_bytes_by_mn) total += value;
    return total;
  };

  ChimeBoundedSuccessorResult result;
  const uint64_t reads_before = read_ops(runtime_stats_);
  const uint64_t bytes_before = read_bytes(runtime_stats_);
  const uint64_t completions_before = runtime_stats_.read_completion_groups;
  auto read_root = [&]() -> task<ChimeRootEntry> {
    ChimeRootEntry root = co_await read_root_entry();
    ++result.root_reads;
    ++result.dependent_stages;
    co_return root;
  };

  auto read_cursor_page = [&](r_addr addr, uint8_t expected_level,
                              bool materialize_keys,
                              CursorPage &out) -> task<bool> {
    buffer_alloc_->ReSet(0);
    ChimeInternalReadResult read = co_await read_internal_page(addr, true);
    ++result.internal_pages_read;
    ++result.dependent_stages;
    if (!read.is_valid || read.page == nullptr || read.lock.locked() ||
        read.page->header.level != expected_level ||
        !packed_addr_is_valid(read.page->header.leftmost_child))
      co_return false;

    out = CursorPage{};
    out.addr = addr;
    out.version = read.page->header.version;
    out.level = read.page->header.level;
    out.leftmost =
        packed_raw_to_r_addr(read.page->header.leftmost_child);
    if (packed_addr_is_valid(read.page->header.sibling))
      out.sibling = packed_raw_to_r_addr(read.page->header.sibling);

    std::vector<ChimeRemoteKeyRef> refs;
    std::optional<size_t> low_index, high_index;
    if (chime_key_ref_occupied(read.page->header.low_fence)) {
      out.low_ref = read.page->header.low_fence;
      low_index = refs.size();
      refs.push_back(read.page->header.low_fence);
    }
    if (chime_key_ref_occupied(read.page->header.high_fence)) {
      out.high_ref = read.page->header.high_fence;
      high_index = refs.size();
      refs.push_back(read.page->header.high_fence);
    }
    struct Pending {
      size_t key_index = 0;
      ChimeRemoteKeyRef separator;
      r_addr child = r_addr::Null();
      uint32_t slot = 0;
    };
    std::vector<Pending> pending;
    for (uint32_t slot = 0; slot < kChimeInternalSpanSize; ++slot) {
      const ChimeRemoteInternalEntry &entry = read.page->records[slot];
      if (!internal_entry_occupied(entry)) continue;
      if (!packed_addr_is_valid(entry.child)) co_return false;
      pending.push_back(Pending{
          refs.size(), entry.separator, packed_raw_to_r_addr(entry.child), slot});
      refs.push_back(entry.separator);
    }
    if (!materialize_keys) {
      for (const Pending &item : pending) {
        out.entries.push_back(CursorPageEntry{
            item.separator, std::nullopt, item.child, item.slot});
      }
      co_return true;
    }
    result.separator_refs_read += refs.size();
    std::vector<std::optional<mart::OwnedBytes>> keys =
        co_await read_key_refs_batch(std::move(refs));
    ++result.dependent_stages;
    if (low_index.has_value()) {
      if (!keys[*low_index].has_value()) co_return false;
      out.low = std::move(*keys[*low_index]);
    }
    if (high_index.has_value()) {
      if (!keys[*high_index].has_value()) co_return false;
      out.high = std::move(*keys[*high_index]);
    }
    for (const Pending &item : pending) {
      if (!keys[item.key_index].has_value()) co_return false;
      out.entries.push_back(CursorPageEntry{
          item.separator, std::move(*keys[item.key_index]),
          item.child, item.slot});
    }
    for (size_t index = 1; index < out.entries.size(); ++index) {
      if (!out.entries[index - 1].lower.has_value() ||
          !out.entries[index].lower.has_value() ||
          out.entries[index - 1].lower->slice().compare(
              out.entries[index].lower->slice()) >= 0)
        co_return false;
    }
    co_return true;
  };

  auto read_cursor_key = [&](const ChimeRemoteKeyRef &ref)
      -> task<std::optional<mart::OwnedBytes>> {
    ++result.separator_refs_read;
    std::optional<mart::OwnedBytes> key = co_await read_key_ref(ref);
    ++result.dependent_stages;
    co_return key;
  };

  auto build_cursor = [&]() -> task<bool> {
    ChimeRootEntry root_before = co_await read_root();
    result.root_before = root_before.raw();
    if (!root_before.valid() || current_lower_key.len == 0 ||
        current_terminal == r_addr::Null())
      co_return false;
    ChimeTerminalCursor cursor;
    cursor.run_epoch = options_.run_epoch;
    cursor.root_raw = root_before.raw();
    cursor.current_lower = mart::OwnedBytes(current_lower_key);
    cursor.current_terminal = current_terminal;
    r_addr node = root_before.addr();
    uint16_t route_level = root_before.level();
    while (route_level > 1) {
      CursorPage page;
      if (!co_await read_cursor_page(
              node, static_cast<uint8_t>(route_level - 1), true, page))
        co_return false;
      if (page.low.has_value() &&
          current_lower_key.compare(page.low->slice()) < 0)
        co_return false;
      if (page.high.has_value() &&
          current_lower_key.compare(page.high->slice()) >= 0) {
        if (page.sibling == r_addr::Null()) co_return false;
        node = page.sibling;
        continue;
      }
      r_addr child = page.leftmost;
      int32_t selected = -1;
      std::optional<mart::OwnedBytes> selected_lower;
      if (page.low.has_value())
        selected_lower = mart::OwnedBytes(page.low->slice());
      for (size_t index = 0; index < page.entries.size(); ++index) {
        if (!page.entries[index].lower.has_value()) co_return false;
        if (current_lower_key.compare(
                page.entries[index].lower->slice()) < 0)
          break;
        child = page.entries[index].child;
        selected = static_cast<int32_t>(index);
        selected_lower =
            mart::OwnedBytes(page.entries[index].lower->slice());
      }
      std::optional<r_addr> next_child;
      if (selected < 0 && !page.entries.empty()) {
        next_child = page.entries.front().child;
      } else if (selected >= 0 &&
                 static_cast<size_t>(selected + 1) < page.entries.size()) {
        next_child = page.entries[static_cast<size_t>(selected + 1)].child;
      }
      cursor.frames.push_back(ChimeTerminalCursorFrame{
          page.addr, route_level, page.level, page.version, selected,
          child, std::move(selected_lower), next_child});
      node = child;
      --route_level;
    }
    if (!chime_same_physical_terminal(node, current_terminal))
      co_return false;
    if (!cursor.frames.empty()) {
      const ChimeTerminalCursorFrame &last = cursor.frames.back();
      if (last.node_level != 1 ||
          (last.selected_lower.has_value() &&
           last.selected_lower->slice().compare(current_lower_key) != 0))
        co_return false;
    }
    ChimeRootEntry root_after = co_await read_root();
    result.root_after = root_after.raw();
    if (root_after.raw() != root_before.raw()) {
      result.root_changed = true;
      co_return false;
    }
    terminal_cursor_ = std::move(cursor);
    co_return true;
  };

  for (uint32_t attempt = 0; attempt < 2; ++attempt) {
    const bool cursor_matches = terminal_cursor_.has_value() &&
        terminal_cursor_->run_epoch == options_.run_epoch &&
        terminal_cursor_->current_lower.slice().compare(current_lower_key) == 0 &&
        chime_same_physical_terminal(
            terminal_cursor_->current_terminal, current_terminal);
    if (!cursor_matches) {
      result.cursor_miss = true;
      terminal_cursor_.reset();
      if (!co_await build_cursor()) {
        if (attempt == 0) {
          result.cursor_rebuilt = true;
          continue;
        }
        break;
      }
    } else {
      result.cursor_hit = true;
    }

    ChimeRootEntry root_before = co_await read_root();
    result.root_before = root_before.raw();
    if (!root_before.valid() ||
        root_before.raw() != terminal_cursor_->root_raw) {
      result.root_changed = true;
      terminal_cursor_.reset();
      result.cursor_rebuilt = true;
      continue;
    }
    if (terminal_cursor_->frames.empty()) {
      ChimeRootEntry root_after = co_await read_root();
      result.root_after = root_after.raw();
      if (root_after.raw() == root_before.raw() &&
          root_before.level() == 1 &&
          chime_same_physical_terminal(root_before.addr(), current_terminal)) {
        result.kind = ChimeBoundedSuccessorKind::Rightmost;
        break;
      }
      result.root_changed = root_after.raw() != root_before.raw();
      terminal_cursor_.reset();
      result.cursor_rebuilt = true;
      continue;
    }

    CursorPage source;
    if (!co_await read_cursor_page(
            terminal_cursor_->frames.back().internal_addr, 1, false, source)) {
      result.page_changed = true;
      terminal_cursor_.reset();
      result.cursor_rebuilt = true;
      continue;
    }
    int64_t current_position = -2;
    uint64_t owners = 0;
    if (source.low_ref.has_value()) {
      source.low = co_await read_cursor_key(*source.low_ref);
      if (!source.low.has_value()) {
        result.page_changed = true;
        terminal_cursor_.reset();
        result.cursor_rebuilt = true;
        continue;
      }
    }
    const bool leftmost_lower_matches =
        !source.low.has_value() ||
        source.low->slice().compare(current_lower_key) == 0;
    if (leftmost_lower_matches &&
        chime_same_physical_terminal(source.leftmost, current_terminal)) {
      current_position = -1;
      ++owners;
    }
    for (size_t index = 0; index < source.entries.size(); ++index) {
      if (!chime_same_physical_terminal(
              source.entries[index].child, current_terminal))
        continue;
      source.entries[index].lower =
          co_await read_cursor_key(source.entries[index].separator);
      if (!source.entries[index].lower.has_value()) {
        result.page_changed = true;
        break;
      }
      if (source.entries[index].lower->slice().compare(current_lower_key) == 0) {
        current_position = static_cast<int64_t>(index);
        ++owners;
      }
    }
    if (result.page_changed || owners != 1) {
      result.page_changed = true;
      terminal_cursor_.reset();
      result.cursor_rebuilt = true;
      continue;
    }

    std::optional<mart::OwnedBytes> candidate_lower;
    r_addr candidate = r_addr::Null();
    CursorPage target;
    if (current_position + 1 <
        static_cast<int64_t>(source.entries.size())) {
      const CursorPageEntry &next =
          source.entries[static_cast<size_t>(current_position + 1)];
      candidate_lower = co_await read_cursor_key(next.separator);
      if (!candidate_lower.has_value()) {
        result.page_changed = true;
        terminal_cursor_.reset();
        result.cursor_rebuilt = true;
        continue;
      }
      candidate = next.child;
      result.same_parent = true;
    } else if (source.sibling != r_addr::Null()) {
      if (source.high_ref.has_value())
        source.high = co_await read_cursor_key(*source.high_ref);
      if (!source.high.has_value() ||
          !co_await read_cursor_page(source.sibling, 1, false, target)) {
        result.page_changed = true;
        terminal_cursor_.reset();
        result.cursor_rebuilt = true;
        continue;
      }
      if (target.low_ref.has_value())
        target.low = co_await read_cursor_key(*target.low_ref);
      if (!target.low.has_value() ||
          source.high->slice().compare(target.low->slice()) != 0 ||
          target.leftmost == r_addr::Null() ||
          chime_same_physical_terminal(target.leftmost, current_terminal)) {
        result.page_changed = true;
        terminal_cursor_.reset();
        result.cursor_rebuilt = true;
        continue;
      }
      candidate_lower = mart::OwnedBytes(target.low->slice());
      candidate = target.leftmost;
      result.cross_sibling = true;
      if (terminal_cursor_->frames.size() > 1) {
        bool found_ancestor_hint = false;
        for (size_t depth = terminal_cursor_->frames.size() - 1;
             depth > 0; --depth) {
          const auto &frame = terminal_cursor_->frames[depth - 1];
          ++result.ancestor_ascents;
          if (frame.next_child_hint.has_value() &&
              chime_same_physical_terminal(
                  *frame.next_child_hint, source.sibling)) {
            found_ancestor_hint = true;
            break;
          }
        }
        result.ancestor_descents = result.ancestor_ascents;
        result.cross_ancestor = result.ancestor_ascents > 1 ||
                                !found_ancestor_hint;
      }
    } else {
      if (source.high_ref.has_value())
        source.high = co_await read_cursor_key(*source.high_ref);
      if (source.high.has_value() ||
          (attempt == 0 && !result.cursor_rebuilt)) {
        result.page_changed = source.high.has_value();
        terminal_cursor_.reset();
        result.cursor_rebuilt = true;
        continue;
      }
      ChimeRootEntry root_after = co_await read_root();
      result.root_after = root_after.raw();
      if (root_after.raw() != root_before.raw()) {
        result.root_changed = true;
        terminal_cursor_.reset();
        result.cursor_rebuilt = true;
        continue;
      }
      result.kind = ChimeBoundedSuccessorKind::Rightmost;
      break;
    }

    ChimeRootEntry root_after = co_await read_root();
    result.root_after = root_after.raw();
    if (root_after.raw() != root_before.raw()) {
      result.root_changed = true;
      terminal_cursor_.reset();
      result.cursor_rebuilt = true;
      continue;
    }
    if (!candidate_lower.has_value() || candidate == r_addr::Null() ||
        candidate_lower->slice().compare(current_lower_key) <= 0) {
      terminal_cursor_.reset();
      break;
    }
    result.kind = ChimeBoundedSuccessorKind::Found;
    result.candidate = candidate;
    result.candidate_lower = mart::OwnedBytes(candidate_lower->slice());
    terminal_cursor_->current_lower =
        mart::OwnedBytes(candidate_lower->slice());
    terminal_cursor_->current_terminal = candidate;
    ChimeTerminalCursorFrame &last = terminal_cursor_->frames.back();
    if (result.same_parent) {
      last.internal_addr = source.addr;
      last.page_version = source.version;
      last.slot = static_cast<int32_t>(current_position + 1);
      last.child = candidate;
      last.selected_lower = mart::OwnedBytes(candidate_lower->slice());
    } else {
      last.internal_addr = target.addr;
      last.page_version = target.version;
      last.slot = -1;
      last.child = candidate;
      last.selected_lower = mart::OwnedBytes(candidate_lower->slice());
    }
    break;
  }

  result.read_wqes = read_ops(runtime_stats_) - reads_before;
  result.read_bytes = read_bytes(runtime_stats_) - bytes_before;
  result.read_completion_groups =
      runtime_stats_.read_completion_groups - completions_before;
  ++runtime_stats_.bounded_cursor_calls;
  runtime_stats_.bounded_cursor_hits += result.cursor_hit;
  runtime_stats_.bounded_cursor_misses += result.cursor_miss;
  runtime_stats_.bounded_cursor_rebuilds += result.cursor_rebuilt;
  runtime_stats_.bounded_cursor_same_parent += result.same_parent;
  runtime_stats_.bounded_cursor_cross_sibling += result.cross_sibling;
  runtime_stats_.bounded_cursor_cross_ancestor += result.cross_ancestor;
  runtime_stats_.bounded_cursor_ancestor_ascents += result.ancestor_ascents;
  runtime_stats_.bounded_cursor_ancestor_descents += result.ancestor_descents;
  runtime_stats_.bounded_cursor_root_changed += result.root_changed;
  runtime_stats_.bounded_cursor_page_changed += result.page_changed;
  runtime_stats_.bounded_cursor_true_eos +=
      result.kind == ChimeBoundedSuccessorKind::Rightmost;
  runtime_stats_.bounded_cursor_hard_conflicts +=
      result.kind == ChimeBoundedSuccessorKind::HardConflict;
  runtime_stats_.bounded_cursor_root_reads += result.root_reads;
  runtime_stats_.bounded_cursor_internal_page_reads +=
      result.internal_pages_read;
  runtime_stats_.bounded_cursor_separator_refs += result.separator_refs_read;
  runtime_stats_.bounded_cursor_read_wqes += result.read_wqes;
  runtime_stats_.bounded_cursor_read_bytes += result.read_bytes;
  runtime_stats_.bounded_cursor_read_completion_groups +=
      result.read_completion_groups;
  runtime_stats_.bounded_cursor_dependent_stages += result.dependent_stages;
  co_return result;
}

bool ChimeRdmaClient::invalidate_terminal_hint(
    const ChimeTerminalPathResult &path) {
  bool invalidated = false;
  if (path.from_tree_cache) {
    invalidated = perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return tree_cache_.invalidate(path.tree_cache_index); });
  } else if (path.parent_internal_addr != r_addr::Null()) {
    invalidated = perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return tree_cache_.invalidate(path.parent_internal_addr); });
  }
  if (invalidated) {
    ++runtime_stats_.tree_cache_invalidations;
  }
  return invalidated;
}

task<std::optional<ChimePreparedTerminalReplacement>>
ChimeRdmaClient::prepare_terminal_replacement(
    mart::Key old_lower_key, r_addr expected_old_terminal,
    std::vector<ChimeTerminalRouteEntry> fresh,
    ChimeTerminalPayloadProof payload_proof) {
  if (!options_.terminal_force_remote_keys ||
      !chime_terminal_replacement_shape_valid(
          old_lower_key, expected_old_terminal, fresh, payload_proof))
    co_return std::nullopt;

  ChimePreparedTerminalReplacement prepared;
  prepared.old_lower_key = mart::OwnedBytes(old_lower_key);
  prepared.expected_old_terminal = expected_old_terminal;
  prepared.payload_proof = payload_proof;
  prepared.fresh = std::move(fresh);
  prepared.separators.reserve(prepared.fresh.size() - 1);
  for (size_t index = 1; index < prepared.fresh.size(); ++index) {
    const mart::KVRecordPointer pointer = co_await append_record(
        prepared.fresh[index].lower_key.slice(), mart::Value{});
    if (!pointer.valid()) co_return std::nullopt;
    ChimeRemoteKeyRef separator;
    separator.kind = kChimePayloadRecord;
    separator.record = chime_pack_record_pointer(pointer);
    prepared.separators.push_back(separator);
    ++runtime_stats_.terminal_key_record_writes;
    runtime_stats_.terminal_key_record_bytes += pointer.embedded_length();
  }
  co_return prepared;
}

bool ChimeRdmaClient::attach_terminal_obsolete_proof(
    ChimePreparedTerminalReplacement &prepared,
    ChimeTerminalObsoleteProof obsolete_proof) {
  if (!obsolete_proof.valid_for(prepared.expected_old_terminal)) return false;
  prepared.obsolete_proof = obsolete_proof;
  return true;
}

task<ChimeTerminalOwnershipAudit>
ChimeRdmaClient::audit_prepared_terminal_ownership(
    const ChimePreparedTerminalReplacement &prepared) {
  struct PendingInternal {
    r_addr addr = r_addr::Null();
    uint16_t level = 0;
  };
  ChimeTerminalOwnershipAudit audit;
  buffer_alloc_->ReSet(0);
  const ChimeRootEntry root_before = co_await read_root_entry();
  audit.root_before = root_before.raw();
  if (!root_before.valid() || root_before.level() <= 1) {
    audit.hard_conflict = true;
    co_return audit;
  }

  std::vector<PendingInternal> pending{{
      root_before.addr(), static_cast<uint16_t>(root_before.level() - 1)}};
  std::unordered_set<uint64_t> visited;
  std::vector<ChimeTerminalOwnershipObservation> observed;
  constexpr uint64_t kOwnershipPageBound = 1ULL << 20;
  while (!pending.empty()) {
    const PendingInternal current = pending.back();
    pending.pop_back();
    const uint64_t identity = chime_pack_r_addr(current.addr).raw();
    if (!visited.insert(identity).second) {
      audit.hard_conflict = true;
      co_return audit;
    }
    if (visited.size() > kOwnershipPageBound) {
      audit.hard_conflict = true;
      co_return audit;
    }

    buffer_alloc_->ReSet(0);
    ChimeInternalReadResult read =
        co_await read_internal_page(current.addr, false);
    ++audit.internal_pages_read;
    if (!read.is_valid || read.page == nullptr ||
        read.page->header.level != current.level ||
        !packed_addr_is_valid(read.page->header.leftmost_child)) {
      audit.hard_conflict = true;
      co_return audit;
    }

    std::vector<r_addr> children;
    children.push_back(
        packed_raw_to_r_addr(read.page->header.leftmost_child));
    if (current.level == 1) {
      observed.push_back(ChimeTerminalOwnershipObservation{
          std::nullopt, children.front()});
    }
    for (const ChimeRemoteInternalEntry &entry : read.page->records) {
      if (!internal_entry_occupied(entry)) continue;
      if (!packed_addr_is_valid(entry.child)) {
        audit.hard_conflict = true;
        co_return audit;
      }
      const r_addr child = packed_raw_to_r_addr(entry.child);
      children.push_back(child);
      if (current.level == 1) {
        std::optional<mart::OwnedBytes> lower =
            co_await read_key_ref(entry.separator);
        if (!lower.has_value()) {
          audit.hard_conflict = true;
          co_return audit;
        }
        observed.push_back(ChimeTerminalOwnershipObservation{
            std::move(*lower), child});
      }
    }

    if (current.level == 1) {
      audit.terminal_children += children.size();
    } else {
      for (r_addr child : children)
        pending.push_back(
            PendingInternal{child,
                            static_cast<uint16_t>(current.level - 1)});
    }
  }

  std::vector<r_addr> routed;
  routed.reserve(prepared.fresh.size());
  for (size_t index = 0; index < prepared.fresh.size(); ++index) {
    const ChimeTerminalRouteEntry &expected = prepared.fresh[index];
    ChimeTerminalPathResult path =
        co_await find_terminal_path(expected.lower_key.slice());
    if (!path.is_valid) {
      audit.hard_conflict = true;
      co_return audit;
    }
    routed.push_back(path.terminal_addr);
  }

  if (!chime_terminal_ownership_matches(prepared.fresh, observed, routed)) {
    audit.hard_conflict = true;
    co_return audit;
  }

  buffer_alloc_->ReSet(0);
  const ChimeRootEntry root_after = co_await read_root_entry();
  audit.root_after = root_after.raw();
  if (audit.root_before != audit.root_after) {
    audit.retry_required = true;
    co_return audit;
  }
  audit.complete = true;
  co_return audit;
}

task<ChimeTerminalPublishResult>
ChimeRdmaClient::publish_prepared_terminal_replacement(
    ChimePreparedTerminalReplacement &prepared) {
  ChimeTerminalPublishResult result;
  result.old_terminal_addr = prepared.expected_old_terminal;
  result.fresh_terminal_count = static_cast<uint32_t>(prepared.fresh.size());
  if (!prepared.fresh.empty()) {
    result.left_terminal_addr = prepared.fresh.front().terminal_addr;
    result.right_terminal_addr = prepared.fresh.back().terminal_addr;
  }
  if (!prepared.payload_proof.valid_for(prepared.fresh.size()) ||
      !prepared.obsolete_proof.valid_for(prepared.expected_old_terminal) ||
      prepared.fresh.empty() ||
      prepared.separators.size() + 1 != prepared.fresh.size()) {
    result.hard_conflict = true;
    co_return result;
  }
  PreparedPublishGuard publish_guard(prepared);
  if (!publish_guard.acquired()) {
    result.retry_required = true;
    co_return result;
  }

  // A root that is itself the old terminal has no partially visible route
  // entries.  One-to-one uses one root CAS; k-way writes one complete level-1
  // internal root and exposes it with one CAS.  The prepared root allocation
  // is retained in the volatile split context and reused after CAS retries.
  for (uint64_t retry = 0; retry <= options_.max_operation_retry; ++retry) {
    buffer_alloc_->ReSet(0);
    ChimeRootEntry root = co_await read_root_entry();
    if (!root.valid()) {
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }
    const ChimePreparedRootRetryAction retry_action =
        chime_prepared_root_retry_action(root, prepared);
    if (retry_action ==
        ChimePreparedRootRetryAction::CompletePreparedRoot) {
      result.applied = true;
      result.idempotent = true;
      result.root_created = prepared.fresh.size() > 1;
      result.separator_inserted = !prepared.separators.empty();
      result.separators_inserted = prepared.separators.size();
      result.left_replaced = true;
      result.new_root_addr = prepared.prepared_root_addr;
      co_return result;
    }
    if (retry_action ==
        ChimePreparedRootRetryAction::VerifyElevatedOwnership) {
      ChimeTerminalOwnershipAudit ownership =
          co_await audit_prepared_terminal_ownership(prepared);
      if (ownership.retry_required) {
        result.retry_required = true;
        co_return result;
      }
      if (!ownership.complete || ownership.hard_conflict) {
        result.hard_conflict = true;
        co_return result;
      }
      result.applied = true;
      result.idempotent = true;
      result.root_created = true;
      result.separator_inserted = !prepared.separators.empty();
      result.separators_inserted = prepared.separators.size();
      result.left_replaced = true;
      co_return result;
    }
    if (retry_action == ChimePreparedRootRetryAction::HardConflict) {
      result.hard_conflict = true;
      co_return result;
    }
    if (root.level() != 1) break;
    if (root.addr() == prepared.fresh.front().terminal_addr &&
        prepared.fresh.size() == 1) {
      result.applied = true;
      result.idempotent = true;
      result.left_replaced = true;
      co_return result;
    }
    if (root.addr() != prepared.expected_old_terminal) {
      result.hard_conflict = true;
      co_return result;
    }

    ChimeRootEntry replacement_root;
    if (prepared.fresh.size() == 1) {
      replacement_root =
          ChimeRootEntry::make(1, prepared.fresh.front().terminal_addr);
    } else {
      if (!prepared.prepared_root_written) {
        ChimeRemotePageAllocation root_alloc =
            page_allocator_.allocate_internal_page();
        ChimeRemoteInternalPage root_page{};
        root_page.header.valid = 1;
        root_page.header.level = 1;
        root_page.header.leftmost_child =
            chime_pack_r_addr(prepared.fresh.front().terminal_addr).raw();
        for (size_t index = 1; index < prepared.fresh.size(); ++index) {
          root_page.records[index - 1].separator =
              prepared.separators[index - 1];
          root_page.records[index - 1].child =
              chime_pack_r_addr(prepared.fresh[index].terminal_addr).raw();
          root_page.records[index - 1].version = 1;
        }
        co_await write_internal_page_and_unlock(
            root_alloc.addr, root_page, internal_page_lock(root_page));
        prepared.prepared_root_addr = root_alloc.addr;
        prepared.prepared_root_written = true;
      }
      replacement_root = ChimeRootEntry::make(2, prepared.prepared_root_addr);
    }

    uint64_t expected_root = root.raw();
    ++runtime_stats_.root_entry_cas_attempts;
    const bool swapped = co_await rdma_cas(
        options_.root_entry, expected_root, replacement_root.raw());
    if (!swapped) {
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }
    ++runtime_stats_.root_entry_cas_successes;
    result.applied = true;
    result.root_created = prepared.fresh.size() > 1;
    result.separator_inserted = !prepared.separators.empty();
    result.separators_inserted = prepared.separators.size();
    result.left_replaced = true;
    result.new_root_addr = prepared.prepared_root_addr;
    co_return result;
  }

  // Non-root k-way publication is deliberately right-to-left.  Every newly
  // exposed fresh child already has its right boundary installed; ranges to
  // the left continue to route to the locked/OBSOLETE old Page and retry.
  for (size_t index = prepared.fresh.size(); index > 1; --index) {
    const size_t fresh_index = index - 1;
    ChimeInternalMutationResult inserted = co_await insert_internal_from_root(
        prepared.separators[fresh_index - 1],
        prepared.fresh[fresh_index].terminal_addr, 1,
        ChimeInternalSameKeyPolicy::TerminalRequireSameChild);
    if (inserted.hard_conflict) {
      result.hard_conflict = true;
      co_return result;
    }
    if (!inserted.applied) {
      result.retry_required = true;
      co_return result;
    }
    ++result.separators_inserted;
  }
  result.separator_inserted = result.separators_inserted != 0;

  ChimeInternalMutationResult replaced = co_await replace_terminal_child(
      prepared.old_lower_key.slice(), prepared.expected_old_terminal,
      prepared.fresh.front().terminal_addr);
  if (replaced.hard_conflict) {
    result.hard_conflict = true;
    co_return result;
  }
  if (!replaced.applied) {
    result.retry_required = true;
    co_return result;
  }
  result.applied = true;
  result.idempotent = replaced.idempotent;
  result.left_replaced = true;
  co_return result;
}

task<ChimeTerminalPublishResult>
ChimeRdmaClient::publish_terminal_split(
    mart::Key old_lower_key, mart::Key separator_key,
    r_addr expected_old_terminal, r_addr fresh_left_terminal,
    r_addr fresh_right_terminal) {
  ChimeTerminalPublishResult result;
  result.old_terminal_addr = expected_old_terminal;
  result.left_terminal_addr = fresh_left_terminal;
  result.right_terminal_addr = fresh_right_terminal;

  const bool valid_old_lower = options_.terminal_force_remote_keys
                                   ? old_lower_key.len > 0
                                   : old_lower_key.len == sizeof(uint64_t);
  const bool valid_separator = options_.terminal_force_remote_keys
                                   ? separator_key.len > 0
                                   : separator_key.len == sizeof(uint64_t);
  if (!valid_old_lower || !valid_separator ||
      expected_old_terminal == r_addr::Null() ||
      fresh_left_terminal == r_addr::Null() ||
      fresh_right_terminal == r_addr::Null() ||
      expected_old_terminal == fresh_left_terminal ||
      expected_old_terminal == fresh_right_terminal ||
      fresh_left_terminal == fresh_right_terminal ||
      (expected_old_terminal.p_addr &
       ((1ULL << kChimePackedAddrAlignBits) - 1)) != 0 ||
      (fresh_left_terminal.p_addr &
       ((1ULL << kChimePackedAddrAlignBits) - 1)) != 0 ||
      (fresh_right_terminal.p_addr &
       ((1ULL << kChimePackedAddrAlignBits) - 1)) != 0) {
    result.retry_required = true;
    co_return result;
  }

  ChimeRemoteKeyRef separator;
  if (options_.terminal_force_remote_keys) {
    const mart::KVRecordPointer pointer =
        co_await append_record(separator_key, mart::Value{});
    if (!pointer.valid()) {
      result.retry_required = true;
      co_return result;
    }
    separator.kind = kChimePayloadRecord;
    separator.record = chime_pack_record_pointer(pointer);
    ++runtime_stats_.terminal_key_record_writes;
    runtime_stats_.terminal_key_record_bytes += pointer.embedded_length();
  } else {
    separator.kind = kChimePayloadInline8;
    separator.inline_key = chime_inline8_raw(separator_key);
  }

  for (uint64_t retry = 0; retry <= options_.max_operation_retry; ++retry) {
    buffer_alloc_->ReSet(0);
    ChimeRootEntry root = co_await read_root_entry();
    if (!root.valid()) {
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }

    if (root.level() == 1 && root.addr() == expected_old_terminal) {
      ChimeRemotePageAllocation root_alloc =
          page_allocator_.allocate_internal_page();
      ChimeRemoteInternalPage root_page{};
      root_page.header.valid = 1;
      root_page.header.level = 1;
      root_page.header.leftmost_child =
          chime_pack_r_addr(fresh_left_terminal).raw();
      root_page.records[0].separator = separator;
      root_page.records[0].child =
          chime_pack_r_addr(fresh_right_terminal).raw();
      root_page.records[0].version = 1;
      co_await write_internal_page_and_unlock(
          root_alloc.addr, root_page, internal_page_lock(root_page));

      uint64_t expected_root = root.raw();
      const ChimeRootEntry new_root = ChimeRootEntry::make(2, root_alloc.addr);
      ++runtime_stats_.root_entry_cas_attempts;
      const bool root_swapped = co_await rdma_cas(
          options_.root_entry, expected_root, new_root.raw());
      if (root_swapped) {
        ++runtime_stats_.root_entry_cas_successes;
        result.applied = true;
        result.root_created = true;
        result.separator_inserted = true;
        result.left_replaced = true;
        result.new_root_addr = root_alloc.addr;
        co_return result;
      }

      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }

    if (root.level() <= 1) {
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }

    ChimeInternalMutationResult inserted = co_await insert_internal_from_root(
        separator, fresh_right_terminal, 1);
    if (inserted.hard_conflict) {
      result.hard_conflict = true;
      co_return result;
    }
    if (!inserted.applied) {
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }
    result.separator_inserted = true;

    ChimeInternalMutationResult replaced = co_await replace_terminal_child(
        old_lower_key, expected_old_terminal, fresh_left_terminal);
    if (replaced.hard_conflict) {
      result.hard_conflict = true;
      co_return result;
    }
    if (!replaced.applied) {
      result.retry_required = true;
      co_await yield_backoff(retry + 1);
      continue;
    }

    result.applied = true;
    result.left_replaced = true;
    co_return result;
  }

  result.retry_required = true;
  co_return result;
}
task<std::optional<r_addr>> ChimeRdmaClient::refresh_cached_leaf_parent(
    mart::Key key, const ChimeLeafPathResult &path, r_addr current_leaf_addr) {
  const uint64_t scratch_base = buffer_alloc_->cur_off();
  ++runtime_stats_.tree_cache_leaf_parent_refreshes;

  auto fail_refresh = [&]() -> std::optional<r_addr> {
    ++runtime_stats_.tree_cache_leaf_parent_refresh_failures;
    if (perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return tree_cache_.invalidate(path.tree_cache_index); })) {
      ++runtime_stats_.tree_cache_invalidations;
    }
    buffer_alloc_->ReSet(scratch_base);
    return std::nullopt;
  };

  if (!path.from_tree_cache || path.parent_root_level != 2 ||
      path.parent_internal_addr == r_addr::Null()) {
    co_return fail_refresh();
  }

  debug_put_stage("path.leaf_parent_refresh.read.begin", key);
  ChimeInternalReadResult internal =
      co_await read_internal_page(path.parent_internal_addr, false);
  if (!internal.is_valid ||
      !packed_addr_is_valid(internal.page->header.leftmost_child)) {
    debug_put_stage("path.leaf_parent_refresh.read.invalid", key);
    co_return fail_refresh();
  }
  const uint64_t internal_page_scratch_end = buffer_alloc_->cur_off();
  debug_put_stage("path.leaf_parent_refresh.read.ok", key);

  if (chime_key_ref_occupied(internal.page->header.low_fence)) {
    std::optional<mart::OwnedBytes> low =
        co_await read_key_ref(internal.page->header.low_fence);
    if (!low.has_value() || key.compare(low->slice()) < 0) {
      ++runtime_stats_.internal_fence_misses;
      ++runtime_stats_.tree_cache_stale_internal_fences;
      debug_put_stage("path.leaf_parent_refresh.low_fence.stale", key);
      co_return fail_refresh();
    }
    buffer_alloc_->ReSet(internal_page_scratch_end);
  }

  if (chime_key_ref_occupied(internal.page->header.high_fence)) {
    std::optional<mart::OwnedBytes> high =
        co_await read_key_ref(internal.page->header.high_fence);
    if (!high.has_value()) {
      debug_put_stage("path.leaf_parent_refresh.high_fence.invalid", key);
      co_return fail_refresh();
    }
    if (key.compare(high->slice()) >= 0) {
      ++runtime_stats_.internal_fence_misses;
      ++runtime_stats_.tree_cache_stale_internal_fences;
      debug_put_stage("path.leaf_parent_refresh.high_fence.stale", key);
      co_return fail_refresh();
    }
    buffer_alloc_->ReSet(internal_page_scratch_end);
  }

  std::optional<r_addr> refreshed_child = co_await cache_internal_page(
      path.parent_internal_addr, *internal.page, path.parent_root_level, key);
  if (!refreshed_child.has_value()) {
    debug_put_stage("path.leaf_parent_refresh.route.invalid", key);
    co_return fail_refresh();
  }

  buffer_alloc_->ReSet(scratch_base);
  if (*refreshed_child == current_leaf_addr) {
    ++runtime_stats_.tree_cache_leaf_parent_refresh_same_child;
    debug_put_stage("path.leaf_parent_refresh.route.same_child", key);
    co_return std::nullopt;
  }

  ++runtime_stats_.tree_cache_leaf_parent_refresh_routes;
  debug_put_stage("path.leaf_parent_refresh.route.changed", key);
  co_return refreshed_child;
}

task<ChimeLeafReadResult> ChimeRdmaClient::find_leaf(mart::Key key,
                                                     bool include_lock) {
  ChimeLeafPathResult path = co_await find_leaf_path(key, include_lock);
  co_return path.leaf;
}

task<std::optional<mart::OwnedBytes>>
ChimeRdmaClient::search_leaf_entry_from_cache(
    mart::Key key, ChimeRdmaTreeCacheHit *leaf_hint) {
  if (leaf_hint != nullptr) {
    *leaf_hint = ChimeRdmaTreeCacheHit{};
  }
  if (!tree_cache_.enabled() || !idx_cache_.enabled()) {
    co_return std::nullopt;
  }

  ++runtime_stats_.tree_cache_searches;
  const uint64_t tree_lookup_start =
      false /* legacy timer replaced by perf */ ? cache_now_ns() : 0;
  ChimeRdmaTreeCacheHit cache_hit = perf.Measure(dmindex::perf::Metric::CacheLookup, [&]() -> decltype(auto) { return tree_cache_.search(key); });
  if (false /* legacy timer replaced by perf */) {
    ++runtime_stats_.tree_cache_lookup_calls;
    runtime_stats_.tree_cache_lookup_ns +=
        cache_now_ns() - tree_lookup_start;
  }
  if (!cache_hit.valid || cache_hit.root_level != 2 ||
      cache_hit.child_addr == r_addr::Null()) {
    co_return std::nullopt;
  }
  ++runtime_stats_.tree_cache_hits;
  if (leaf_hint != nullptr) {
    *leaf_hint = cache_hit;
  }

  const uint64_t key_hash = fnv1a(key);
  const uint32_t home =
      static_cast<uint32_t>(key_hash % kChimeLeafSpanSize);
  ++runtime_stats_.idx_cache_searches;
  const uint64_t idx_lookup_start =
      false /* legacy timer replaced by perf */ ? cache_now_ns() : 0;
  std::optional<uint32_t> cached_slot =
      perf.Measure(dmindex::perf::Metric::IdxLookup, [&]() -> decltype(auto) { return idx_cache_.search_idx_from_cache(cache_hit.child_addr, home,
                                       kChimeNeighborSize, key); });
  if (false /* legacy timer replaced by perf */) {
    ++runtime_stats_.idx_cache_lookup_calls;
    runtime_stats_.idx_cache_lookup_ns += cache_now_ns() - idx_lookup_start;
  }
  if (!cached_slot.has_value()) {
    ++runtime_stats_.idx_cache_misses;
    co_return std::nullopt;
  }

  ChimeVersionedSegmentPlan plan =
      chime_leaf_entry_versioned_segment_plan(*cached_slot, 1);
  std::optional<ChimeRemoteLeafPage> page =
      co_await read_leaf_entry_segments(cache_hit.child_addr, plan);
  if (!page.has_value()) {
    if (perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return tree_cache_.invalidate(cache_hit.entry_index); })) {
      ++runtime_stats_.tree_cache_invalidations;
    }
    if (leaf_hint != nullptr) {
      *leaf_hint = ChimeRdmaTreeCacheHit{};
    }
    co_return std::nullopt;
  }

  const ChimeRemoteLeafEntry &entry = page->records[*cached_slot];
  if (!leaf_entry_occupied(entry)) {
    ++runtime_stats_.idx_cache_stale_hits;
    if (perf.Measure(dmindex::perf::Metric::IdxInvalidate, [&]() -> decltype(auto) { return idx_cache_.invalidate(cache_hit.child_addr, *cached_slot); })) {
      ++runtime_stats_.idx_cache_invalidations;
    }
    co_return std::nullopt;
  }
  if (!leaf_hash_may_match(entry, key_hash)) {
    ++runtime_stats_.idx_cache_stale_hits;
    if (perf.Measure(dmindex::perf::Metric::IdxInvalidate, [&]() -> decltype(auto) { return idx_cache_.invalidate(cache_hit.child_addr, *cached_slot); })) {
      ++runtime_stats_.idx_cache_invalidations;
    }
    co_return std::nullopt;
  }

  std::optional<mart::KVPair> record = co_await read_leaf_entry_kv(entry);
  if (record.has_value() && record->key.slice().compare(key) == 0) {
    ++runtime_stats_.idx_cache_hits;
    if (perf.Measure(dmindex::perf::Metric::IdxFill, [&]() -> decltype(auto) { return idx_cache_.add_or_update(cache_hit.child_addr, *cached_slot, key); })) {
      ++runtime_stats_.idx_cache_fills;
    }
    if (common_slot_cache_ != nullptr && common_slot_cache_->enabled()) {
      ChimeLastLevelSlotSnapshotAdapter adapter(common_slot_cache_);
      if (adapter.record(key, cache_hit.child_addr.to_u64(),
                         page->header.version,
                         static_cast<uint8_t>(*cached_slot), entry)) {
        ++runtime_stats_.common_slot_fills;
      }
    }
    co_return std::move(record->value);
  }

  ++runtime_stats_.idx_cache_stale_hits;
  if (perf.Measure(dmindex::perf::Metric::IdxInvalidate, [&]() -> decltype(auto) { return idx_cache_.invalidate(cache_hit.child_addr, *cached_slot); })) {
    ++runtime_stats_.idx_cache_invalidations;
  }
  co_return std::nullopt;
}

task<std::optional<mart::OwnedBytes>>
ChimeRdmaClient::search_common_slot_snapshot_same_mn(
    mart::Key key, const ChimeLastLevelSlotSnapshotAdapter::Hit& hit,
    const ChimeLastLevelSlotSnapshotAdapter::Decoded& decoded,
    const ChimeVersionedSegmentPlan& segment_plan) {
  const uint64_t record_size = decoded.record.embedded_length();
  const auto combined_plan = chime_same_mn_combined_read_plan(
      decoded.record.mem_id(), r_addr(hit.owner_raw).mem_id, record_size,
      segment_plan.segment_count);
  if (!combined_plan.eligible) co_return std::nullopt;

  char* record_buffer = buffer_alloc_->alloc<char>(record_size, true);
  auto* header_buffer =
      buffer_alloc_->alloc<ChimeRemoteLeafHeader>(1, true);
  const ChimeVersionedSegment& segment = segment_plan.segments[0];
  char* segment_buffer =
      buffer_alloc_->alloc<char>(segment.encoded_bytes, true);
  const r_addr leaf_addr(hit.owner_raw);

  std::vector<SingleRead> reads;
  reads.reserve(3);
  reads.emplace_back(record_addr(decoded.record), record_buffer,
                     static_cast<uint32_t>(record_size));
  reads.emplace_back(leaf_addr, header_buffer,
                     static_cast<uint32_t>(sizeof(*header_buffer)));
  reads.emplace_back(leaf_addr + segment.encoded_offset, segment_buffer,
                     segment.encoded_bytes);

  ++runtime_stats_.record_batch_full_reads;
  record_full_record_reads(ChimeRecordReadPurpose::LeafValue);
  ++runtime_stats_.leaf_segment_reads;
  ++runtime_stats_.leaf_segment_read_segments;
  ++runtime_stats_.doorbell_read_batches;
  runtime_stats_.doorbell_read_ops += reads.size();
  for (const SingleRead& read : reads) {
    runtime_stats_.doorbell_read_bytes += std::get<2>(read);
  }
  runtime_stats_.common_slot_same_mn_combined_wqes += reads.size();
  runtime_stats_.common_slot_same_mn_combined_bytes +=
      record_size + sizeof(*header_buffer) + segment.encoded_bytes;
  co_await rdma_doorbell_read(reads);

  auto* record_header =
      reinterpret_cast<mart::PackedKVHeader*>(record_buffer);
  const uint64_t actual_size = remote_record_size(*record_header);
  const bool record_valid = actual_size <= record_size;
  const mart::Key record_key_view =
      record_valid ? record_key(record_buffer, *record_header) : mart::Key{};
  const mart::Value record_value_view =
      record_valid ? record_value(record_buffer, *record_header)
                   : mart::Value{};

  ChimeRemoteLeafPage page{};
  page.header = *header_buffer;
  const bool segment_decoded =
      chime_decode_leaf_segment_with_cacheline_versions(
          segment_buffer, segment, page);
  if (!segment_decoded) {
    ++runtime_stats_.leaf_segment_decode_failures;
  }
  const bool full_key_matches =
      record_valid && record_key_view.compare(key) == 0;
  const bool valid =
      segment_decoded &&
      ChimeLastLevelSlotSnapshotAdapter::trailing_valid(
          hit, page.records[hit.slot_index], segment_decoded,
          page.header.valid != 0, page.header.version, full_key_matches);
  if (!valid) co_return std::nullopt;

  ++runtime_stats_.common_slot_same_mn_combined_hits;
  co_return mart::OwnedBytes(record_value_view);
}

task<std::optional<mart::OwnedBytes>>
ChimeRdmaClient::search_common_slot_snapshot_cache(mart::Key key) {
  if (common_slot_cache_ == nullptr || !common_slot_cache_->enabled()) {
    co_return std::nullopt;
  }
  ++runtime_stats_.common_slot_searches;
  ChimeLastLevelSlotSnapshotAdapter adapter(common_slot_cache_);
  const std::optional<ChimeLastLevelSlotSnapshotAdapter::Hit> hit =
      adapter.find(key);
  if (!hit.has_value()) {
    ++runtime_stats_.common_slot_misses;
    co_return std::nullopt;
  }
  const std::optional<ChimeLastLevelSlotSnapshotAdapter::Decoded> decoded =
      ChimeLastLevelSlotSnapshotAdapter::decode(*hit);
  if (!decoded.has_value() || hit->slot_index >= kChimeLeafSpanSize) {
    ++runtime_stats_.common_slot_stale;
    if (adapter.invalidate(*hit)) {
      ++runtime_stats_.common_slot_invalidations;
    }
    co_return std::nullopt;
  }

  const r_addr leaf_addr(hit->owner_raw);
  const uint32_t stages =
      ChimeLastLevelSlotSnapshotAdapter::validation_stages(
          decoded->record.mem_id(), leaf_addr.mem_id);
  if (stages == 1) {
    ++runtime_stats_.common_slot_same_mn_validations;
  } else {
    ++runtime_stats_.common_slot_cross_mn_validations;
  }

  const ChimeVersionedSegmentPlan plan =
      chime_leaf_entry_versioned_segment_plan(hit->slot_index, 1);

  const auto combined_plan = chime_same_mn_combined_read_plan(
      decoded->record.mem_id(), leaf_addr.mem_id,
      decoded->record.embedded_length(), plan.segment_count);
  if (combined_plan.eligible) {
    ++runtime_stats_.common_slot_same_mn_combined_attempts;
    ++runtime_stats_.common_slot_speculative_record_reads;
    std::optional<mart::OwnedBytes> combined =
        co_await search_common_slot_snapshot_same_mn(key, *hit, *decoded,
                                                     plan);
    if (combined.has_value()) {
      ++runtime_stats_.common_slot_hits;
      co_return combined;
    }
    ++runtime_stats_.common_slot_stale;
    ChimeLastLevelSlotSnapshotAdapter adapter(common_slot_cache_);
    if (adapter.invalidate(*hit)) {
      ++runtime_stats_.common_slot_invalidations;
    }
    co_return std::nullopt;
  }
  ++runtime_stats_.common_slot_same_mn_combined_fallbacks;

  ++runtime_stats_.common_slot_speculative_record_reads;
  std::optional<mart::KVPair> record =
      co_await read_leaf_entry_kv(decoded->entry);
  std::optional<ChimeRemoteLeafPage> page =
      co_await read_leaf_entry_segments(leaf_addr, plan);
  const bool full_key_matches =
      record.has_value() && record->key.slice().compare(key) == 0;
  const bool valid =
      page.has_value() &&
      ChimeLastLevelSlotSnapshotAdapter::trailing_valid(
          *hit, page->records[hit->slot_index],
          /*segment_decoded=*/true, /*header_valid=*/page->header.valid != 0,
          page->header.version, full_key_matches);
  if (valid) {
    ++runtime_stats_.common_slot_hits;
    co_return std::move(record->value);
  }

  ++runtime_stats_.common_slot_stale;
  if (adapter.invalidate(*hit)) {
    ++runtime_stats_.common_slot_invalidations;
  }
  co_return std::nullopt;
}

task<std::optional<mart::OwnedBytes>>
ChimeRdmaClient::search_direct_leaf_slot_cache(mart::Key key) {
  if (direct_leaf_slot_cache_ == nullptr ||
      !direct_leaf_slot_cache_->enabled()) {
    co_return std::nullopt;
  }
  ++runtime_stats_.direct_leaf_slot_searches;
  const std::optional<ChimeRdmaDirectLeafSlotCache::Hit> hit =
      perf.Measure(dmindex::perf::Metric::CacheLookup, [&]() -> decltype(auto) { return direct_leaf_slot_cache_->search(key); });
  if (!hit.has_value()) {
    ++runtime_stats_.direct_leaf_slot_misses;
    co_return std::nullopt;
  }

  const ChimeVersionedSegmentPlan plan =
      chime_leaf_entry_versioned_segment_plan(hit->slot, 1);
  std::optional<ChimeRemoteLeafPage> page =
      co_await read_leaf_entry_segments(hit->leaf_addr, plan);
  if (page.has_value()) {
    const ChimeRemoteLeafEntry &entry = page->records[hit->slot];
    if (leaf_entry_occupied(entry) &&
        leaf_hash_may_match(entry, fnv1a(key))) {
      std::optional<mart::KVPair> record = co_await read_leaf_entry_kv(entry);
      if (record.has_value() && record->key.slice().compare(key) == 0) {
        ++runtime_stats_.direct_leaf_slot_hits;
        co_return std::move(record->value);
      }
    }
  }

  ++runtime_stats_.direct_leaf_slot_stale;
  if (perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return direct_leaf_slot_cache_->invalidate(key); })) {
    ++runtime_stats_.direct_leaf_slot_invalidations;
  }
  co_return std::nullopt;
}

task<std::optional<mart::OwnedBytes>> ChimeRdmaClient::search(mart::Key key) {
  for (uint64_t retry = 0; retry <= options_.max_operation_retry; ++retry) {
    buffer_alloc_->ReSet(0);

    if (common_slot_cache_ != nullptr && common_slot_cache_->enabled()) {
      std::optional<mart::OwnedBytes> common =
          co_await search_common_slot_snapshot_cache(key);
      if (common.has_value()) {
        co_return common;
      }
    }

    if (direct_leaf_slot_cache_ != nullptr &&
        direct_leaf_slot_cache_->enabled()) {
      std::optional<mart::OwnedBytes> direct =
          co_await search_direct_leaf_slot_cache(key);
      if (direct.has_value()) {
        co_return direct;
      }
    }

    ChimeRdmaTreeCacheHit cached_leaf_hint;
    std::optional<mart::OwnedBytes> cached =
        co_await search_leaf_entry_from_cache(key, &cached_leaf_hint);
    if (cached.has_value()) {
      co_return cached;
    }

    ChimeLeafPathResult path;
    if (cached_leaf_hint.valid && cached_leaf_hint.root_level == 2 &&
        cached_leaf_hint.child_addr != r_addr::Null()) {
      path.is_valid = true;
      path.from_tree_cache = true;
      path.tree_cache_index = cached_leaf_hint.entry_index;
      path.parent_internal_addr = cached_leaf_hint.internal_addr;
      path.parent_root_level = cached_leaf_hint.root_level;
      path.root_level = cached_leaf_hint.root_level;
      path.leaf_addr = cached_leaf_hint.child_addr;
    } else {
      path = co_await find_leaf_path(key, false, false);
      if (!path.is_valid || path.leaf_addr == r_addr::Null()) {
        co_await yield_backoff(retry + 1);
        continue;
      }
    }

    r_addr leaf_addr = path.leaf_addr;
    std::optional<ChimeRemoteLeafPage> leaf_page;
    bool restart = false;
    for (uint64_t leaf_retry = 0; leaf_retry <= options_.max_read_retry;
         ++leaf_retry) {
      const uint64_t leaf_scratch_base = buffer_alloc_->cur_off();
      leaf_page = co_await read_leaf_entry_segments(
          leaf_addr,
          chime_leaf_entry_versioned_segment_plan(leaf_home(key),
                                                  kChimeNeighborSize));
      if (!leaf_page.has_value()) {
        if (path.from_tree_cache &&
            perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return tree_cache_.invalidate(path.tree_cache_index); })) {
          ++runtime_stats_.tree_cache_invalidations;
        }
        restart = true;
        break;
      }

      if (chime_key_ref_occupied(leaf_page->header.low_fence)) {
        std::optional<mart::OwnedBytes> low =
            co_await read_key_ref(leaf_page->header.low_fence);
        if (!low.has_value() || key.compare(low->slice()) < 0) {
          ++runtime_stats_.leaf_fence_misses;
          if (path.from_tree_cache &&
              perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return tree_cache_.invalidate(path.tree_cache_index); })) {
            ++runtime_stats_.tree_cache_invalidations;
          }
          restart = true;
          break;
        }
      }

      if (!chime_key_ref_occupied(leaf_page->header.high_fence)) {
        break;
      }
      std::optional<mart::OwnedBytes> high =
          co_await read_key_ref(leaf_page->header.high_fence);
      if (!high.has_value()) {
        restart = true;
        break;
      }
      if (key.compare(high->slice()) < 0) {
        break;
      }
      if (!packed_addr_is_valid(leaf_page->header.sibling)) {
        co_return std::nullopt;
      }

      ++runtime_stats_.leaf_path_sibling_follows;
      leaf_addr = packed_raw_to_r_addr(leaf_page->header.sibling);
      buffer_alloc_->ReSet(leaf_scratch_base);
      leaf_page.reset();
    }
    if (restart || !leaf_page.has_value()) {
      co_await yield_backoff(retry + 1);
      continue;
    }

    std::optional<uint32_t> slot =
        co_await find_leaf_slot(leaf_addr, *leaf_page, key, false);
    if (!slot.has_value()) {
      // A cached leaf address is only a routing hint.  During a concurrent
      // split it can still decode as a valid page while no longer owning this
      // key.  Treating that local absence as authoritative creates a false
      // negative.  Drop the hint and retry once through the root path; a miss
      // reached without a cache-derived path remains a definitive miss.
      if (path.from_tree_cache) {
        if (perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return tree_cache_.invalidate(path.tree_cache_index); })) {
          ++runtime_stats_.tree_cache_invalidations;
        }
        co_await yield_backoff(retry + 1);
        continue;
      }
      co_return std::nullopt;
    }

    const ChimeRemoteLeafEntry &entry = leaf_page->records[*slot];
    std::optional<mart::KVPair> record = co_await read_leaf_entry_kv(entry);
    if (record.has_value() && record->key.slice().compare(key) == 0) {
      if (direct_leaf_slot_cache_ != nullptr &&
          perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return direct_leaf_slot_cache_->add_or_update(key, leaf_addr, *slot); })) {
        ++runtime_stats_.direct_leaf_slot_fills;
      }
      if (common_slot_cache_ != nullptr && common_slot_cache_->enabled()) {
        ChimeLastLevelSlotSnapshotAdapter adapter(common_slot_cache_);
        if (adapter.record(key, leaf_addr.to_u64(), leaf_page->header.version,
                           static_cast<uint8_t>(*slot), entry)) {
          ++runtime_stats_.common_slot_fills;
        }
      }
      co_return std::move(record->value);
    }
    if (perf.Measure(dmindex::perf::Metric::IdxInvalidate, [&]() -> decltype(auto) { return idx_cache_.invalidate(leaf_addr, *slot); })) {
      ++runtime_stats_.idx_cache_invalidations;
    }
    co_await yield_backoff(retry + 1);
  }
  co_return std::nullopt;
}

task<std::vector<mart::KVPair>> ChimeRdmaClient::scan(mart::Key start,
                                                      size_t count) {
  buffer_alloc_->ReSet(0);

  std::vector<mart::KVPair> result;
  result.reserve(count);
  if (count == 0) {
    co_return result;
  }

  auto route = [&](bool allow_tree_cache) -> task<ChimeLeafPathResult> {
    co_return co_await find_leaf_path(start, false, true, false,
                                     allow_tree_cache);
  };
  auto before_retry = [&](uint64_t retry) -> task<> {
    buffer_alloc_->ReSet(0);
    co_await yield_backoff(retry);
  };
  ChimeLeafPathResult path = co_await chime_scan_path_with_root_retry(
      options_.max_operation_retry, route, before_retry);
  if (!path.is_valid) {
    co_return result;
  }

  r_addr leaf_addr = path.leaf_addr;
  ChimeLeafReadResult leaf = path.leaf;
  const uint64_t max_leaf_reads =
      std::max<uint64_t>(options_.max_read_retry, count + 1);

  for (uint64_t leaf_reads = 0;
       leaf.is_valid && leaf_reads < max_leaf_reads && result.size() < count;
       ++leaf_reads) {
    std::vector<mart::KVPair> page_records;
    page_records.reserve(kChimeLeafSpanSize);
    std::vector<mart::KVRecordPointer> record_pointers;
    record_pointers.reserve(kChimeLeafSpanSize);
    auto local_perf_7 = perf.Start(dmindex::perf::Metric::CandidateSelect);
    for (const ChimeRemoteLeafEntry &entry : leaf.page->records) {
      if (!leaf_entry_occupied(entry)) {
        continue;
      }

      if (entry.payload_kind == kChimePayloadInline8) {
        mart::KVPair record{chime_inline8_owned(entry.inline_payload.key),
                            chime_inline8_owned(entry.inline_payload.value)};
        if (record.key.slice().compare(start) >= 0) {
          page_records.push_back(std::move(record));
        }
        continue;
      }
      if (entry.payload_kind == kChimePayloadRecord && entry.record != 0) {
        const mart::KVRecordPointer pointer =
            chime_unpack_record_pointer(entry.record);
        if (pointer.valid()) {
          record_pointers.push_back(pointer);
        }
      }
    }
    perf.Stop(local_perf_7);

    // A scan has already collected every occupied record pointer in this leaf.
    // Issue them as one logical batch (internally capped and grouped per MN)
    // instead of awaiting one RDMA read per slot. The returned views point into
    // coroutine-local scratch, so convert them to owning KV pairs immediately.
    if (!record_pointers.empty()) {
      std::vector<ChimeRemoteRecordView> records =
          co_await read_records_batch(std::move(record_pointers));
      auto local_perf_8 = perf.Start(dmindex::perf::Metric::CandidateSelect);
      for (const ChimeRemoteRecordView &record : records) {
        if (!record.is_valid || record.key.compare(start) < 0) {
          continue;
        }
        page_records.push_back(mart::KVPair{mart::OwnedBytes(record.key),
                                            mart::OwnedBytes(record.value)});
      }
      perf.Stop(local_perf_8);
    }

    auto local_perf_9 = perf.Start(dmindex::perf::Metric::SortMerge);
    std::sort(page_records.begin(), page_records.end(),
              [](const mart::KVPair &lhs, const mart::KVPair &rhs) {
                return lhs.key.slice().compare(rhs.key.slice()) < 0;
              });
    perf.Stop(local_perf_9);
    auto local_perf_10 = perf.Start(dmindex::perf::Metric::CandidateSelect);
    for (mart::KVPair &kv : page_records) {
      if (result.size() == count) {
        break;
      }
      result.push_back(std::move(kv));
    }
    perf.Stop(local_perf_10);

    if (result.size() == count ||
        !packed_addr_is_valid(leaf.page->header.sibling)) {
      break;
    }
    leaf_addr = packed_raw_to_r_addr(leaf.page->header.sibling);
    leaf = co_await read_leaf_page(leaf_addr, false);
  }

  co_return result;
}

task<std::vector<mart::KVPair>>
ChimeRdmaClient::range_scan(mart::Key from, mart::Key to, size_t limit) {
  buffer_alloc_->ReSet(0);

  co_return co_await range_scan_impl(from, to, limit, {}, false);
}

task<std::vector<mart::KVPair>>
ChimeRdmaClient::range_scan_with_exact_probe_keys(
    mart::Key from, mart::Key to, size_t limit,
    std::vector<mart::OwnedBytes> probe_keys) {
  buffer_alloc_->ReSet(0);

  co_return co_await range_scan_impl(from, to, limit, std::move(probe_keys),
                                     true);
}

task<std::vector<mart::KVPair>>
ChimeRdmaClient::range_scan_impl(
    mart::Key from, mart::Key to, size_t limit,
    std::vector<mart::OwnedBytes> exact_probe_keys,
    bool probes_cover_range) {
  std::vector<mart::KVPair> result;
  if (limit == 0 || to.compare(from) <= 0) {
    co_return result;
  }

  ++runtime_stats_.tree_cache_range_searches;
  const uint64_t range_lookup_start =
      false /* legacy timer replaced by perf */ ? cache_now_ns() : 0;
  std::vector<ChimeRdmaRangeLeafHint> hints =
      perf.Measure(dmindex::perf::Metric::CacheRangeLookup, [&]() -> decltype(auto) { return tree_cache_.search_range_from_cache(from, to); });
  if (false /* legacy timer replaced by perf */) {
    ++runtime_stats_.tree_cache_lookup_calls;
    runtime_stats_.tree_cache_lookup_ns +=
        cache_now_ns() - range_lookup_start;
  }
  if (!range_hints_cover(hints, from, to)) {
    ++runtime_stats_.tree_cache_range_misses;
    ++runtime_stats_.range_fallbacks;
    co_return co_await range_scan_from_leaf_chain(from, to, limit);
  }
  ++runtime_stats_.tree_cache_range_hits;
  runtime_stats_.range_hint_leaf_reads += hints.size();

  const ChimeVersionedSegmentPlan full_entries =
      chime_leaf_entry_versioned_segment_plan(0, kChimeLeafSpanSize);
  bool stale_hint = false;
  for (const ChimeRdmaRangeLeafHint &hint : hints) {
    if (result.size() >= limit) {
      break;
    }

    std::vector<size_t> leaf_probe_indexes;
    if (probes_cover_range) {
      leaf_probe_indexes.reserve(exact_probe_keys.size());
      for (size_t i = 0; i < exact_probe_keys.size(); ++i) {
        if (key_in_hint_range(hint, exact_probe_keys[i].slice(), from, to)) {
          leaf_probe_indexes.push_back(i);
        }
      }
      runtime_stats_.range_exact_probe_keys += leaf_probe_indexes.size();
    }

    std::vector<ChimeVersionedSegment> read_segments;
    if (probes_cover_range) {
      std::vector<ChimeLeafEntryRange> ranges;
      ranges.reserve(leaf_probe_indexes.size());
      for (size_t probe_index : leaf_probe_indexes) {
        mart::Key probe_key = exact_probe_keys[probe_index].slice();
        const uint32_t home = leaf_home(probe_key);
        ++runtime_stats_.idx_cache_searches;
        const uint64_t idx_lookup_start =
            false /* legacy timer replaced by perf */ ? cache_now_ns() : 0;
        std::optional<uint32_t> slot = perf.Measure(dmindex::perf::Metric::IdxLookup, [&]() -> decltype(auto) { return idx_cache_.search_idx_from_cache(
            hint.leaf_addr, home, kChimeNeighborSize, probe_key); });
        if (false /* legacy timer replaced by perf */) {
          ++runtime_stats_.idx_cache_lookup_calls;
          runtime_stats_.idx_cache_lookup_ns +=
              cache_now_ns() - idx_lookup_start;
        }
        if (slot.has_value()) {
          ++runtime_stats_.idx_cache_hits;
          ranges.push_back(ChimeLeafEntryRange{*slot, 1});
          continue;
        }
        ++runtime_stats_.idx_cache_misses;
        ranges.push_back(ChimeLeafEntryRange{home, kChimeNeighborSize});
      }
      read_segments = chime_leaf_entry_versioned_segments_from_ranges(ranges);
    } else {
      read_segments = segments_from_plan(full_entries);
    }
    runtime_stats_.range_hint_leaf_segments += read_segments.size();

    std::optional<ChimeRemoteLeafPage> page;
    for (uint64_t retry = 0; retry <= options_.max_read_retry; ++retry) {
      page = co_await read_leaf_entry_segments(hint.leaf_addr, read_segments);
      if (page.has_value()) {
        break;
      }
      co_await yield_backoff(retry + 1);
    }
    if (!page.has_value()) {
      stale_hint = true;
      break;
    }

    if (hint.sibling_addr != r_addr::Null() &&
        packed_addr_is_valid(page->header.sibling) &&
        packed_raw_to_r_addr(page->header.sibling) != hint.sibling_addr) {
      stale_hint = true;
      break;
    }

    if (chime_key_ref_occupied(page->header.low_fence)) {
      std::optional<mart::OwnedBytes> low =
          co_await read_key_ref(page->header.low_fence);
      if (!low.has_value()) {
        stale_hint = true;
        break;
      }
      if (to.compare(low->slice()) <= 0) {
        continue;
      }
    }
    if (chime_key_ref_occupied(page->header.high_fence)) {
      std::optional<mart::OwnedBytes> high =
          co_await read_key_ref(page->header.high_fence);
      if (!high.has_value()) {
        stale_hint = true;
        break;
      }
      if (from.compare(high->slice()) >= 0) {
        continue;
      }
    }

    std::vector<bool> leaf_probe_found(leaf_probe_indexes.size(), false);
    for (uint32_t idx = 0; idx < kChimeLeafSpanSize; ++idx) {
      const ChimeRemoteLeafEntry &entry = page->records[idx];
      if (!leaf_entry_occupied(entry)) {
        continue;
      }
      std::optional<mart::KVPair> record = co_await read_leaf_entry_kv(entry);
      if (!record.has_value() ||
          !key_in_half_open_range(record->key.slice(), from, to)) {
        continue;
      }
      if (perf.Measure(dmindex::perf::Metric::IdxFill, [&]() -> decltype(auto) { return idx_cache_.add_or_update(hint.leaf_addr, idx, record->key.slice()); })) {
        ++runtime_stats_.idx_cache_fills;
      }
      for (size_t probe_pos = 0; probe_pos < leaf_probe_indexes.size();
           ++probe_pos) {
        const size_t probe_index = leaf_probe_indexes[probe_pos];
        if (!leaf_probe_found[probe_pos] &&
            record->key.slice().compare(exact_probe_keys[probe_index].slice()) ==
                0) {
          leaf_probe_found[probe_pos] = true;
        }
      }
      result.push_back(std::move(*record));
    }

    if (probes_cover_range && !leaf_probe_indexes.empty()) {
      std::vector<ChimeLeafEntryRange> retry_ranges;
      retry_ranges.reserve(leaf_probe_indexes.size());
      for (size_t probe_pos = 0; probe_pos < leaf_probe_indexes.size();
           ++probe_pos) {
        if (leaf_probe_found[probe_pos]) {
          continue;
        }
        mart::Key probe_key =
            exact_probe_keys[leaf_probe_indexes[probe_pos]].slice();
        retry_ranges.push_back(
            ChimeLeafEntryRange{leaf_home(probe_key), kChimeNeighborSize});
      }

      if (!retry_ranges.empty()) {
        ++runtime_stats_.range_exact_probe_retries;
        std::vector<ChimeVersionedSegment> retry_segments =
            chime_leaf_entry_versioned_segments_from_ranges(retry_ranges);
        std::optional<ChimeRemoteLeafPage> retry_page;
        for (uint64_t retry = 0; retry <= options_.max_read_retry; ++retry) {
          retry_page =
              co_await read_leaf_entry_segments(hint.leaf_addr,
                                                std::move(retry_segments));
          if (retry_page.has_value()) {
            break;
          }
          retry_segments =
              chime_leaf_entry_versioned_segments_from_ranges(retry_ranges);
          co_await yield_backoff(retry + 1);
        }
        if (!retry_page.has_value()) {
          stale_hint = true;
          break;
        }

        for (uint32_t idx = 0; idx < kChimeLeafSpanSize; ++idx) {
          const ChimeRemoteLeafEntry &entry = retry_page->records[idx];
          if (!leaf_entry_occupied(entry)) {
            continue;
          }
          std::optional<mart::KVPair> record =
              co_await read_leaf_entry_kv(entry);
          if (!record.has_value() ||
              !key_in_half_open_range(record->key.slice(), from, to)) {
            continue;
          }
          if (perf.Measure(dmindex::perf::Metric::IdxFill, [&]() -> decltype(auto) { return idx_cache_.add_or_update(hint.leaf_addr, idx,
                                       record->key.slice()); })) {
            ++runtime_stats_.idx_cache_fills;
          }
          for (size_t probe_pos = 0; probe_pos < leaf_probe_indexes.size();
               ++probe_pos) {
            const size_t probe_index = leaf_probe_indexes[probe_pos];
            if (!leaf_probe_found[probe_pos] &&
                record->key.slice().compare(
                    exact_probe_keys[probe_index].slice()) == 0) {
              leaf_probe_found[probe_pos] = true;
            }
          }
          result.push_back(std::move(*record));
        }

        for (bool found : leaf_probe_found) {
          if (!found) {
            stale_hint = true;
            break;
          }
        }
        if (stale_hint) {
          break;
        }
      }
    }
  }

  if (stale_hint) {
    ++runtime_stats_.range_stale_fallbacks;
    ++runtime_stats_.range_fallbacks;
    co_return co_await range_scan_from_leaf_chain(from, to, limit);
  }

  auto local_perf_11 = perf.Start(dmindex::perf::Metric::SortMerge);
  std::sort(result.begin(), result.end(),
            [](const mart::KVPair &lhs, const mart::KVPair &rhs) {
              return lhs.key.slice().compare(rhs.key.slice()) < 0;
            });
  perf.Stop(local_perf_11);
  result.erase(std::unique(result.begin(), result.end(),
                           [](const mart::KVPair &lhs,
                              const mart::KVPair &rhs) {
                             return lhs.key.slice().compare(rhs.key.slice()) ==
                                    0;
                           }),
               result.end());
  if (result.size() > limit) {
    result.resize(limit);
  }
  co_return result;
}

task<std::vector<mart::KVPair>>
ChimeRdmaClient::range_scan_from_leaf_chain(mart::Key from, mart::Key to,
                                            size_t limit) {
  std::vector<mart::KVPair> result;
  if (limit == 0 || to.compare(from) <= 0) {
    co_return result;
  }

  ChimeLeafPathResult path = co_await find_leaf_path(from, false);
  if (!path.is_valid) {
    co_return result;
  }

  r_addr leaf_addr = path.leaf_addr;
  ChimeLeafReadResult leaf = path.leaf;
  const uint64_t max_leaf_reads = std::max<uint64_t>(
      options_.max_read_retry, (limit + kChimeLeafSpanSize - 1) /
                                   kChimeLeafSpanSize + 2);

  for (uint64_t leaf_reads = 0;
       leaf.is_valid && leaf_reads < max_leaf_reads && result.size() < limit;
       ++leaf_reads) {
    bool stop_after_leaf = false;
    if (chime_key_ref_occupied(leaf.page->header.high_fence)) {
      std::optional<mart::OwnedBytes> high =
          co_await read_key_ref(leaf.page->header.high_fence);
      if (high.has_value() && to.compare(high->slice()) <= 0) {
        stop_after_leaf = true;
      }
    }

    for (uint32_t idx = 0; idx < kChimeLeafSpanSize; ++idx) {
      const ChimeRemoteLeafEntry &entry = leaf.page->records[idx];
      if (!leaf_entry_occupied(entry)) {
        continue;
      }
      std::optional<mart::KVPair> record = co_await read_leaf_entry_kv(entry);
      if (!record.has_value() || record->key.slice().compare(from) < 0 ||
          record->key.slice().compare(to) >= 0) {
        continue;
      }
      if (perf.Measure(dmindex::perf::Metric::IdxFill, [&]() -> decltype(auto) { return idx_cache_.add_or_update(leaf_addr, idx, record->key.slice()); })) {
        ++runtime_stats_.idx_cache_fills;
      }
      result.push_back(std::move(*record));
    }

    if (result.size() >= limit || stop_after_leaf ||
        !packed_addr_is_valid(leaf.page->header.sibling)) {
      break;
    }
    leaf_addr = packed_raw_to_r_addr(leaf.page->header.sibling);
    leaf = co_await read_leaf_page(leaf_addr, false);
  }

  auto local_perf_12 = perf.Start(dmindex::perf::Metric::SortMerge);
  std::sort(result.begin(), result.end(),
            [](const mart::KVPair &lhs, const mart::KVPair &rhs) {
              return lhs.key.slice().compare(rhs.key.slice()) < 0;
            });
  perf.Stop(local_perf_12);
  if (result.size() > limit) {
    result.resize(limit);
  }
  co_return result;
}

task<ChimeNodeLock> ChimeRdmaClient::lock_node(r_addr node_addr, bool is_leaf) {
  const r_addr lock_addr =
      node_addr + (is_leaf ? kChimeVersionedLeafLockOffset
                           : kChimeVersionedInternalLockOffset);
  if (lock_ownership_sink_ != nullptr) {
    lock_ownership_sink_->begin_wait(node_addr, lock_addr, is_leaf);
  }
  uint64_t observed = 0;
  uint64_t retry_count = 0;
  ++runtime_stats_.lock_attempts;

  while (true) {
    bool locked = false;
    if (options_.use_masked_lock_cas) {
      observed = 0;
      if (stage_sink_ != nullptr) {
        stage_sink_->publish(is_leaf ? "rdma.lock_leaf.masked_cas.begin"
                                     : "rdma.lock_internal.masked_cas.begin",
                             node_addr.to_u64(), retry_count);
      }
      locked = co_await rdma_masked_cas(
          lock_addr, observed, ~0ULL, ChimeValock::kLockMask,
          options_.lock_use_back_conn);
      if (stage_sink_ != nullptr) {
        stage_sink_->publish(
            locked ? (is_leaf ? "rdma.lock_leaf.masked_cas.ok"
                              : "rdma.lock_internal.masked_cas.ok")
                   : (is_leaf ? "rdma.lock_leaf.masked_cas.fail"
                              : "rdma.lock_internal.masked_cas.fail"),
            observed, retry_count);
      }
    } else {
      ChimeValock expected_lock = ChimeValock::from_raw(observed);
      expected_lock.clear_locked();
      observed = expected_lock.raw();
      ChimeValock swap_lock = expected_lock;
      swap_lock.set_locked();
      if (stage_sink_ != nullptr) {
        stage_sink_->publish(is_leaf ? "rdma.lock_leaf.verbs_cas.begin"
                                     : "rdma.lock_internal.verbs_cas.begin",
                             node_addr.to_u64(), retry_count);
      }
      locked = co_await rdma_cas(lock_addr, observed, swap_lock.raw(),
                                 options_.lock_use_back_conn);
      if (stage_sink_ != nullptr) {
        stage_sink_->publish(
            locked ? (is_leaf ? "rdma.lock_leaf.verbs_cas.ok"
                              : "rdma.lock_internal.verbs_cas.ok")
                   : (is_leaf ? "rdma.lock_leaf.verbs_cas.fail"
                              : "rdma.lock_internal.verbs_cas.fail"),
            observed, retry_count);
      }
    }
    if (locked) {
      ChimeValock old_lock = ChimeValock::from_raw(observed);
      old_lock.clear_locked();
      ++runtime_stats_.lock_successes;
      runtime_stats_.lock_wait_retries += retry_count;
      if (lock_ownership_sink_ != nullptr) {
        lock_ownership_sink_->acquired(node_addr, is_leaf);
      }
      co_return ChimeNodeLock{true, node_addr, lock_addr, old_lock,
                              retry_count};
    }

    ++retry_count;
    if (lock_ownership_sink_ != nullptr) {
      lock_ownership_sink_->note_retry(retry_count);
    }
    if (retry_count > options_.max_lock_retry) {
      break;
    }
    co_await yield_lock_retry(retry_count);
  }

  ++runtime_stats_.lock_timeouts;
  runtime_stats_.lock_wait_retries += retry_count;
  if (is_leaf) {
    ++runtime_stats_.leaf_lock_timeouts;
  } else {
    ++runtime_stats_.internal_lock_timeouts;
  }
  if (lock_ownership_sink_ != nullptr) {
    lock_ownership_sink_->cancel_wait();
  }
  ChimeValock last_observed = ChimeValock::from_raw(observed);
  last_observed.clear_locked();
  co_return ChimeNodeLock{false, node_addr, lock_addr, last_observed,
                          retry_count};
}

task<> ChimeRdmaClient::write_leaf_page_and_unlock(
    r_addr leaf_addr, const ChimeRemoteLeafPage &page, ChimeValock new_lock) {
  assert(!new_lock.locked());
  if (perf.Measure(dmindex::perf::Metric::IdxInvalidate, [&]() -> decltype(auto) { return idx_cache_.invalidate(leaf_addr); })) {
    ++runtime_stats_.idx_cache_invalidations;
  }

  char *image =
      buffer_alloc_->alloc<char>(kChimeVersionedLeafAllocBytes, true);
  std::memset(image, 0, kChimeVersionedLeafAllocBytes);
  ChimeRemoteLeafPage page_copy = page;
  chime_encode_leaf_page_with_cacheline_versions(
      page_copy, image, kChimeVersionedLeafBytes);

  const uint64_t lock_raw = new_lock.raw();
  std::memcpy(image + kChimeVersionedLeafLockOffset, &lock_raw,
              sizeof(lock_raw));
  ++runtime_stats_.leaf_page_writes;
  co_await rdma_write(leaf_addr, image,
                      static_cast<uint32_t>(kChimeVersionedLeafAllocBytes));
  if (lock_ownership_sink_ != nullptr) {
    lock_ownership_sink_->released(leaf_addr);
  }
}

task<> ChimeRdmaClient::write_leaf_page_while_locked(
    r_addr leaf_addr, const ChimeRemoteLeafPage &page, ChimeValock new_lock) {
  assert(new_lock.locked());
  if (perf.Measure(dmindex::perf::Metric::IdxInvalidate, [&]() -> decltype(auto) { return idx_cache_.invalidate(leaf_addr); })) {
    ++runtime_stats_.idx_cache_invalidations;
  }

  char *image =
      buffer_alloc_->alloc<char>(kChimeVersionedLeafAllocBytes, true);
  std::memset(image, 0, kChimeVersionedLeafAllocBytes);
  ChimeRemoteLeafPage page_copy = page;
  chime_encode_leaf_page_with_cacheline_versions(
      page_copy, image, kChimeVersionedLeafBytes);

  const uint64_t lock_raw = new_lock.raw();
  std::memcpy(image + kChimeVersionedLeafLockOffset, &lock_raw,
              sizeof(lock_raw));
  ++runtime_stats_.leaf_page_writes;
  co_await rdma_write(leaf_addr, image,
                      static_cast<uint32_t>(kChimeVersionedLeafAllocBytes));
}

task<> ChimeRdmaClient::write_internal_page_and_unlock(
    r_addr internal_addr, const ChimeRemoteInternalPage &page,
    ChimeValock new_lock) {
  assert(!new_lock.locked());
  if (perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return tree_cache_.invalidate(internal_addr); })) {
    ++runtime_stats_.tree_cache_invalidations;
  }

  char *image =
      buffer_alloc_->alloc<char>(kChimeVersionedInternalAllocBytes, true);
  std::memset(image, 0, kChimeVersionedInternalAllocBytes);
  ChimeRemoteInternalPage page_copy = page;
  chime_encode_internal_page_with_cacheline_versions(
      page_copy, image, kChimeVersionedInternalBytes);

  const uint64_t lock_raw = new_lock.raw();
  std::memcpy(image + kChimeVersionedInternalLockOffset, &lock_raw,
              sizeof(lock_raw));
  ++runtime_stats_.internal_page_writes;
  co_await rdma_write(
      internal_addr, image,
      static_cast<uint32_t>(kChimeVersionedInternalAllocBytes));
  if (lock_ownership_sink_ != nullptr) {
    lock_ownership_sink_->released(internal_addr);
  }
}

task<std::optional<r_addr>> ChimeRdmaClient::cache_internal_page(
    r_addr internal_addr, const ChimeRemoteInternalPage &page,
    uint16_t root_level, mart::Key route_key) {
  if (!packed_addr_is_valid(page.header.leftmost_child)) {
    co_return std::nullopt;
  }

  ChimeRdmaCachedInternalNode cached;
  cached.internal_addr = internal_addr;
  cached.root_level = root_level;
  cached.node_level = page.header.level;
  cached.leftmost_child = packed_raw_to_r_addr(page.header.leftmost_child);
  if (packed_addr_is_valid(page.header.sibling)) {
    cached.sibling = packed_raw_to_r_addr(page.header.sibling);
  }
  if (packed_addr_is_valid(page.header.sibling_leftmost_child)) {
    cached.sibling_leftmost_child =
        packed_raw_to_r_addr(page.header.sibling_leftmost_child);
  }

  struct PendingSeparator {
    size_t key_index = 0;
    r_addr child = r_addr::Null();
  };

  std::vector<ChimeRemoteKeyRef> refs;
  refs.reserve(kChimeInternalSpanSize + 2);
  std::optional<size_t> low_fence_index;
  std::optional<size_t> high_fence_index;
  if (chime_key_ref_occupied(page.header.low_fence)) {
    low_fence_index = refs.size();
    refs.push_back(page.header.low_fence);
  }
  if (chime_key_ref_occupied(page.header.high_fence)) {
    high_fence_index = refs.size();
    refs.push_back(page.header.high_fence);
  }

  cached.records.reserve(kChimeInternalSpanSize);
  std::vector<PendingSeparator> separators;
  separators.reserve(kChimeInternalSpanSize);
  for (const ChimeRemoteInternalEntry &entry : page.records) {
    if (!internal_entry_occupied(entry)) {
      continue;
    }
    if (!packed_addr_is_valid(entry.child)) {
      co_return std::nullopt;
    }
    separators.push_back(
        PendingSeparator{refs.size(), packed_raw_to_r_addr(entry.child)});
    refs.push_back(entry.separator);
  }

  std::vector<std::optional<mart::OwnedBytes>> keys =
      co_await read_key_refs_batch(std::move(refs));
  if (low_fence_index.has_value()) {
    if (!keys[*low_fence_index].has_value()) {
      co_return std::nullopt;
    }
    cached.low_fence = std::move(*keys[*low_fence_index]);
  }
  if (high_fence_index.has_value()) {
    if (!keys[*high_fence_index].has_value()) {
      co_return std::nullopt;
    }
    cached.high_fence = std::move(*keys[*high_fence_index]);
  }
  for (const PendingSeparator &separator : separators) {
    if (!keys[separator.key_index].has_value()) {
      co_return std::nullopt;
    }
    cached.records.push_back(ChimeRdmaCachedInternalRecord{
        std::move(*keys[separator.key_index]), separator.child});
  }

  std::optional<r_addr> child = route_cached_internal_child(cached, route_key);
  const bool admit_to_tree_cache =
      tree_cache_.enabled() &&
      (!options_.tree_cache_level1_only || cached.node_level == 1);
  if (admit_to_tree_cache && perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return tree_cache_.add_or_update(std::move(cached)); })) {
    ++runtime_stats_.tree_cache_fills;
  }
  co_return child;
}

task<bool> ChimeRdmaClient::key_in_leaf_fence(
    const ChimeRemoteLeafPage &page, mart::Key key) {
  std::vector<ChimeRemoteKeyRef> refs;
  refs.reserve(2);
  const bool has_low = chime_key_ref_occupied(page.header.low_fence);
  const bool has_high = chime_key_ref_occupied(page.header.high_fence);
  if (has_low) {
    refs.push_back(page.header.low_fence);
  }
  if (has_high) {
    refs.push_back(page.header.high_fence);
  }

  // The two fence records are independent after the leaf snapshot. Submit
  // them as one doorbell batch instead of paying one completion per fence.
  ChimeBorrowedKeyBatch batch = co_await read_key_ref_views_batch(
      std::move(refs), ChimeRecordReadPurpose::LeafFence);
  const auto &keys = batch.keys;
  size_t key_idx = 0;
  if (has_low) {
    if (!keys[key_idx].has_value()) co_return false;
    if (key.compare(*keys[key_idx]) < 0) {
      ++runtime_stats_.leaf_fence_misses;
      co_return false;
    }
  }
  key_idx += has_low ? 1 : 0;
  if (has_high) {
    if (!keys[key_idx].has_value()) co_return false;
    if (key.compare(*keys[key_idx]) >= 0) {
      ++runtime_stats_.leaf_fence_misses;
      co_return false;
    }
  }

  co_return true;
}

task<std::optional<bool>> ChimeRdmaClient::key_exceeds_locked_leaf_max(
    r_addr leaf_addr, const ChimeRemoteLeafPage &partial_page,
    ChimeValock lock, mart::Key key) {
  const uint32_t max_idx = lock.max_key_idx();
  if (max_idx >= kChimeLeafSpanSize) {
    co_return std::nullopt;
  }

  ChimeRemoteLeafEntry max_entry = partial_page.records[max_idx];
  if (!leaf_entry_occupied(max_entry)) {
    std::optional<ChimeRemoteLeafPage> max_segment =
        co_await read_leaf_entry_segments(
            leaf_addr,
            chime_leaf_entry_versioned_segment_plan(max_idx, 1));
    if (!max_segment.has_value() ||
        !leaf_entry_occupied(max_segment->records[max_idx])) {
      co_return std::nullopt;
    }
    max_entry = max_segment->records[max_idx];
  }

  std::optional<mart::OwnedBytes> max_key =
      co_await read_leaf_entry_key(max_entry, ChimeRecordReadPurpose::MaxKey);
  if (!max_key.has_value()) {
    co_return std::nullopt;
  }
  co_return key.compare(max_key->slice()) > 0;
}

task<ChimeLeafProbeResult>
ChimeRdmaClient::probe_leaf_fence_and_candidates(
    r_addr leaf_addr, const ChimeRemoteLeafPage &page, mart::Key key) {
  ChimeLeafProbeResult result;
  const uint64_t key_hash = fnv1a(key);
  const uint32_t home =
      static_cast<uint32_t>(key_hash % kChimeLeafSpanSize);
  const ChimeRemoteLeafEntry &home_entry = page.records[home];

  std::vector<ChimeRemoteKeyRef> refs;
  std::vector<ChimeRecordReadPurpose> purposes;
  refs.reserve(kChimeNeighborSize + 2);
  purposes.reserve(kChimeNeighborSize + 2);

  std::optional<size_t> low_fence_pos;
  std::optional<size_t> high_fence_pos;
  if (chime_key_ref_occupied(page.header.low_fence)) {
    low_fence_pos = refs.size();
    refs.push_back(page.header.low_fence);
    purposes.push_back(ChimeRecordReadPurpose::LeafFence);
  }
  if (chime_key_ref_occupied(page.header.high_fence)) {
    high_fence_pos = refs.size();
    refs.push_back(page.header.high_fence);
    purposes.push_back(ChimeRecordReadPurpose::LeafFence);
  }

  struct Candidate {
    uint32_t slot = 0;
    size_t key_pos = 0;
  };
  std::vector<Candidate> candidates;
  candidates.reserve(kChimeNeighborSize);
  for (uint32_t offset = 0; offset < kChimeNeighborSize; ++offset) {
    if (!leaf_entry_has_hop(home_entry, offset)) {
      continue;
    }
    const uint32_t slot = (home + offset) % kChimeLeafSpanSize;
    if (!leaf_entry_occupied(page.records[slot])) {
      continue;
    }
    if (!leaf_hash_may_match(page.records[slot], key_hash)) {
      continue;
    }
    candidates.push_back(Candidate{slot, refs.size()});
    refs.push_back(chime_leaf_entry_key_ref(page.records[slot]));
    purposes.push_back(ChimeRecordReadPurpose::Candidate);
  }

  // The leaf snapshot reveals both its fence pointers and hop-neighborhood
  // record pointers. They are independent after that snapshot, so fetch all
  // keys in one doorbell instead of awaiting fence and candidate batches in
  // sequence. A rare fence miss may over-read candidate keys, which is much
  // cheaper than adding one completion to every successful put.
  ChimeBorrowedKeyBatch batch = co_await read_key_ref_views_batch_mixed(
      std::move(refs), std::move(purposes));
  const auto &keys = batch.keys;

  if (low_fence_pos.has_value()) {
    if (!keys[*low_fence_pos].has_value()) {
      invalid_reference_recorder_.record_first(
          options_.track_invalid_references,
          ChimeInvalidReferencePurpose::LeafLowFence, id_.source_id,
          leaf_addr, page.header.low_fence);
      result.in_fence = false;
      result.invalid_reference = true;
      co_return result;
    }
    if (key.compare(*keys[*low_fence_pos]) < 0) {
      ++runtime_stats_.leaf_fence_misses;
      result.in_fence = false;
      co_return result;
    }
  }
  if (high_fence_pos.has_value()) {
    if (!keys[*high_fence_pos].has_value()) {
      invalid_reference_recorder_.record_first(
          options_.track_invalid_references,
          ChimeInvalidReferencePurpose::LeafHighFence, id_.source_id,
          leaf_addr, page.header.high_fence);
      result.in_fence = false;
      result.invalid_reference = true;
      co_return result;
    }
    if (key.compare(*keys[*high_fence_pos]) >= 0) {
      ++runtime_stats_.leaf_fence_misses;
      result.in_fence = false;
      result.right_of_fence = true;
      co_return result;
    }
  }

  for (const Candidate &candidate : candidates) {
    if (!keys[candidate.key_pos].has_value()) {
      invalid_reference_recorder_.record_first(
          options_.track_invalid_references,
          ChimeInvalidReferencePurpose::LeafCandidate, id_.source_id,
          leaf_addr, chime_leaf_entry_key_ref(page.records[candidate.slot]),
          candidate.slot);
      result.in_fence = false;
      result.invalid_reference = true;
      co_return result;
    }
    if (keys[candidate.key_pos]->compare(key) != 0) {
      continue;
    }
    result.slot = candidate.slot;
    if (perf.Measure(dmindex::perf::Metric::IdxFill, [&]() -> decltype(auto) { return idx_cache_.add_or_update(leaf_addr, candidate.slot, key); })) {
      ++runtime_stats_.idx_cache_fills;
    }
    break;
  }
  co_return result;
}

task<std::optional<uint32_t>>
ChimeRdmaClient::find_leaf_slot(r_addr leaf_addr,
                                const ChimeRemoteLeafPage &page,
                                mart::Key key, bool consult_idx_cache) {
  const uint64_t key_hash = fnv1a(key);
  const uint32_t home =
      static_cast<uint32_t>(key_hash % kChimeLeafSpanSize);
  const ChimeRemoteLeafEntry &home_entry = page.records[home];
  auto validate_slot = [&](uint32_t idx) -> task<bool> {
    const uint32_t distance =
        (idx + kChimeLeafSpanSize - home) % kChimeLeafSpanSize;
    if (distance >= kChimeNeighborSize ||
        !leaf_entry_has_hop(home_entry, distance) ||
        !leaf_entry_occupied(page.records[idx])) {
      co_return false;
    }
    if (!leaf_hash_may_match(page.records[idx], key_hash)) {
      co_return false;
    }
    std::vector<ChimeRemoteKeyRef> refs{
        chime_leaf_entry_key_ref(page.records[idx])};
    ChimeBorrowedKeyBatch batch = co_await read_key_ref_views_batch(
        std::move(refs), ChimeRecordReadPurpose::Candidate);
    co_return batch.keys[0].has_value() &&
              batch.keys[0]->compare(key) == 0;
  };

  if (consult_idx_cache) {
    ++runtime_stats_.idx_cache_searches;
    const uint64_t idx_lookup_start =
        false /* legacy timer replaced by perf */ ? cache_now_ns() : 0;
    std::optional<uint32_t> cached = perf.Measure(dmindex::perf::Metric::IdxLookup, [&]() -> decltype(auto) { return idx_cache_.search_idx_from_cache(
        leaf_addr, home, kChimeNeighborSize, key); });
    if (false /* legacy timer replaced by perf */) {
      ++runtime_stats_.idx_cache_lookup_calls;
      runtime_stats_.idx_cache_lookup_ns += cache_now_ns() - idx_lookup_start;
    }
    if (cached.has_value()) {
      if (co_await validate_slot(*cached)) {
        ++runtime_stats_.idx_cache_hits;
        if (perf.Measure(dmindex::perf::Metric::IdxFill, [&]() -> decltype(auto) { return idx_cache_.add_or_update(leaf_addr, *cached, key); })) {
          ++runtime_stats_.idx_cache_fills;
        }
        co_return cached;
      }
      ++runtime_stats_.idx_cache_stale_hits;
      if (perf.Measure(dmindex::perf::Metric::IdxInvalidate, [&]() -> decltype(auto) { return idx_cache_.invalidate(leaf_addr, *cached); })) {
        ++runtime_stats_.idx_cache_invalidations;
      }
    } else {
      ++runtime_stats_.idx_cache_misses;
    }
  }

  std::vector<uint32_t> candidate_indices;
  std::vector<ChimeRemoteKeyRef> candidate_refs;
  candidate_indices.reserve(kChimeNeighborSize);
  candidate_refs.reserve(kChimeNeighborSize);
  for (uint32_t offset = 0; offset < kChimeNeighborSize; ++offset) {
    if (!leaf_entry_has_hop(home_entry, offset)) {
      continue;
    }
    const uint32_t idx = (home + offset) % kChimeLeafSpanSize;
    if (!leaf_entry_occupied(page.records[idx])) {
      continue;
    }
    if (!leaf_hash_may_match(page.records[idx], key_hash)) {
      continue;
    }
    candidate_indices.push_back(idx);
    candidate_refs.push_back(chime_leaf_entry_key_ref(page.records[idx]));
  }

  // Hop candidates do not depend on one another. Read every candidate key in
  // one batch, then preserve the original neighborhood-order comparison.
  ChimeBorrowedKeyBatch candidate_batch =
      co_await read_key_ref_views_batch(
          std::move(candidate_refs), ChimeRecordReadPurpose::Candidate);
  const auto &candidate_keys = candidate_batch.keys;
  for (size_t i = 0; i < candidate_keys.size(); ++i) {
    if (candidate_keys[i].has_value() &&
        candidate_keys[i]->compare(key) == 0) {
      const uint32_t idx = candidate_indices[i];
      if (perf.Measure(dmindex::perf::Metric::IdxFill, [&]() -> decltype(auto) { return idx_cache_.add_or_update(leaf_addr, idx, key); })) {
        ++runtime_stats_.idx_cache_fills;
      }
      co_return idx;
    }
  }
  co_return std::nullopt;
}

task<uint32_t>
ChimeRdmaClient::leaf_max_key_idx(const ChimeRemoteLeafPage &page) {
  bool has_max = false;
  uint32_t max_idx = 0;
  mart::Slice max_key;

  std::vector<uint32_t> occupied_indices;
  std::vector<ChimeRemoteKeyRef> occupied_refs;
  occupied_indices.reserve(kChimeLeafSpanSize);
  occupied_refs.reserve(kChimeLeafSpanSize);
  for (uint32_t idx = 0; idx < kChimeLeafSpanSize; ++idx) {
    if (!leaf_entry_occupied(page.records[idx])) {
      continue;
    }
    occupied_indices.push_back(idx);
    occupied_refs.push_back(chime_leaf_entry_key_ref(page.records[idx]));
  }

  ChimeBorrowedKeyBatch occupied_batch = co_await read_key_ref_views_batch(
      std::move(occupied_refs), ChimeRecordReadPurpose::MaxKey);
  auto &occupied_keys = occupied_batch.keys;
  for (size_t i = 0; i < occupied_keys.size(); ++i) {
    std::optional<mart::Slice> &record_key = occupied_keys[i];
    if (!record_key.has_value()) {
      continue;
    }
    if (!has_max || max_key.compare(*record_key) < 0) {
      has_max = true;
      max_idx = occupied_indices[i];
      max_key = *record_key;
    }
  }

  co_return max_idx;
}

task<> ChimeRdmaClient::write_leaf_segment_and_unlock(
    r_addr leaf_addr, const ChimeRemoteLeafPage &page, uint32_t start_idx,
    uint32_t entry_count, ChimeValock new_lock) {
  assert(entry_count > 0 && entry_count <= kChimeLeafSpanSize);
  assert(!new_lock.locked());
  if (perf.Measure(dmindex::perf::Metric::IdxInvalidate, [&]() -> decltype(auto) { return idx_cache_.invalidate(leaf_addr, start_idx, entry_count); })) {
    ++runtime_stats_.idx_cache_invalidations;
  }

  auto *lock_buffer = buffer_alloc_->alloc<uint64_t>(1, true);
  *lock_buffer = new_lock.raw();

  std::vector<SingleWrite> writes;
  ChimeVersionedSegmentPlan plan =
      chime_leaf_entry_versioned_segment_plan(start_idx, entry_count);
  writes.reserve(plan.segment_count + 1);
  for (uint32_t i = 0; i < plan.segment_count; ++i) {
    const ChimeVersionedSegment &segment = plan.segments[i];
    auto *segment_buffer =
        buffer_alloc_->alloc<char>(segment.encoded_bytes, true);
    chime_encode_leaf_segment_with_cacheline_versions(
        page, segment, segment_buffer, segment.encoded_bytes);
    writes.emplace_back(leaf_addr + segment.encoded_offset, segment_buffer,
                        segment.encoded_bytes);
  }
  writes.emplace_back(leaf_addr + kChimeVersionedLeafLockOffset, lock_buffer,
                      static_cast<uint32_t>(sizeof(uint64_t)));

  ++runtime_stats_.doorbell_write_batches;
  runtime_stats_.doorbell_write_ops += writes.size();
  for (const SingleWrite &write : writes)
    runtime_stats_.doorbell_write_bytes += std::get<2>(write);
  ++runtime_stats_.leaf_segment_write_batches;
  runtime_stats_.leaf_segment_write_ops += writes.size();
  co_await rdma_doorbell_write(writes);
  if (lock_ownership_sink_ != nullptr) {
    lock_ownership_sink_->released(leaf_addr);
  }
}




task<> ChimeRdmaClient::yield_backoff(uint64_t retry_count) {
  const auto start = std::chrono::high_resolution_clock::now();
  while (true) {
    co_await worker_->yield();
    const auto end = std::chrono::high_resolution_clock::now();
    const auto duration =
        std::chrono::duration_cast<std::chrono::microseconds>(end - start);
    if (duration.count() >=
        static_cast<int64_t>(retry_count * options_.barrier_yield_us)) {
      break;
    }
  }
}

task<> ChimeRdmaClient::yield_lock_retry(uint64_t retry_count) {
  const auto start = std::chrono::high_resolution_clock::now();
  while (true) {
    co_await worker_->yield();
    if (options_.lock_retry_yield_us == 0) {
      co_return;
    }
    const auto end = std::chrono::high_resolution_clock::now();
    const auto duration =
        std::chrono::duration_cast<std::chrono::microseconds>(end - start);
    if (duration.count() >= static_cast<int64_t>(
                                retry_count * options_.lock_retry_yield_us)) {
      co_return;
    }
  }
}

} // namespace chime_index
