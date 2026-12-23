#include "deft/deft_byte_page_ops.h"

#include <algorithm>
#include <cstring>
#include <stdexcept>

namespace index_bench::deft {

namespace {

size_t append_unique_record(std::vector<DeftValue>& pointers,
                            DeftValue pointer) {
  const auto it = std::find(pointers.begin(), pointers.end(), pointer);
  if (it != pointers.end()) {
    return static_cast<size_t>(std::distance(pointers.begin(), it));
  }
  pointers.push_back(pointer);
  return pointers.size() - 1;
}

}  // namespace

std::string DeftBytePageOps::inline_key(
    const DeftByteLeafEntry& entry) {
  std::string key(sizeof(entry.hash), '\0');
  std::memcpy(key.data(), &entry.hash, sizeof(entry.hash));
  return key;
}

uint64_t DeftBytePageOps::inline_value(
    const DeftByteLeafEntry& entry) noexcept {
  return entry.record.val;
}

task<DeftByteLeafProbe> DeftBytePageOps::probe_leaf(
    DeftByteLeafPage& page, Slice key, bool check_range,
    bool materialize_value) {
  if (records_ == nullptr) {
    throw std::runtime_error("DeftBytePageOps: null record store");
  }

  std::vector<DeftValue> pointers;
  pointers.reserve(kAssociativity * 2 + 2);
  std::optional<size_t> lowest_index;
  std::optional<size_t> highest_index;
  if (check_range && page.hdr.lowest_key != kDeftNullRecordPtr) {
    lowest_index = append_unique_record(pointers, page.hdr.lowest_key);
  }
  if (check_range && page.hdr.highest_key != kDeftNullRecordPtr) {
    highest_index = append_unique_record(pointers, page.hdr.highest_key);
  }

  struct Candidate {
    DeftByteLeafEntry* entry = nullptr;
    std::optional<size_t> record_index;
  };
  std::vector<Candidate> candidates;
  candidates.reserve(kAssociativity * 2);
  const uint64_t hash = hash_deft_key(key);
  for (DeftByteLeafEntry* candidate :
       deft_byte_leaf_candidates(page, hash, inline_fixed_kv_,
                                 leaf_hash_filter_, &leaf_hash_checks_,
                                 &leaf_hash_rejects_)) {
    if (candidate == nullptr) continue;
    Candidate pending;
    pending.entry = candidate;
    if (!inline_fixed_kv_) {
      pending.record_index =
          append_unique_record(pointers, candidate->record.val);
    }
    candidates.push_back(pending);
  }

  // Fence and candidate equality checks need key bytes only.  Pulling complete
  // out-of-place records here used to read every candidate's value as well;
  // that inflated both load traffic and read amplification.  The matched
  // value is materialized once, below, only for callers such as get().
  std::vector<std::string> keys =
      co_await records_->read_keys_batch(pointers);
  DeftByteLeafProbe result;
  if (lowest_index.has_value() &&
      compare_deft_keys(Slice(keys[*lowest_index]), key) > 0) {
    result.in_range = false;
    co_return result;
  }
  if (highest_index.has_value() &&
      compare_deft_keys(Slice(keys[*highest_index]), key) <= 0) {
    result.in_range = false;
    co_return result;
  }
  for (const Candidate& candidate : candidates) {
    const std::string candidate_key =
        inline_fixed_kv_ ? inline_key(*candidate.entry)
                         : keys[*candidate.record_index];
    if (compare_deft_keys(Slice(candidate_key), key) == 0) {
      result.entry = candidate.entry;
      const size_t byte_offset = static_cast<size_t>(
          reinterpret_cast<const char*>(candidate.entry) -
          reinterpret_cast<const char*>(&page));
      if (byte_offset < kHeaderSize ||
          (byte_offset - kHeaderSize) % sizeof(DeftByteLeafEntry) != 0) {
        throw std::runtime_error(
            "DeftBytePageOps: matched Leaf entry is not slot-aligned");
      }
      const size_t physical_slot =
          (byte_offset - kHeaderSize) / sizeof(DeftByteLeafEntry);
      if (physical_slot >= kLeafCardinality) {
        throw std::runtime_error(
            "DeftBytePageOps: matched Leaf slot exceeds page cardinality");
      }
      result.slot_index = static_cast<uint8_t>(physical_slot);
      if (materialize_value) {
        if (inline_fixed_kv_) {
          const uint64_t value = inline_value(*candidate.entry);
          result.record =
              KVSlice(Slice(candidate_key),
                      Slice(reinterpret_cast<const char*>(&value),
                            sizeof(value)));
        } else {
          result.record = co_await records_->read(candidate.entry->record.val);
        }
      }
      break;
    }
  }
  co_return result;
}

task<std::vector<DeftMaterializedLeafEntry>>
DeftBytePageOps::materialize_leaf(const DeftByteLeafPage& page) {
  if (records_ == nullptr) {
    throw std::runtime_error("DeftBytePageOps: null record store");
  }
  std::vector<DeftMaterializedLeafEntry> out;
  const auto entries =
      collect_deft_byte_leaf_entries(page, inline_fixed_kv_);
  out.reserve(entries.size());
  if (inline_fixed_kv_) {
    for (const auto& entry : entries) {
      out.push_back(DeftMaterializedLeafEntry{entry, inline_key(entry)});
    }
    std::sort(out.begin(), out.end(), [](const auto& lhs, const auto& rhs) {
      return compare_deft_keys(Slice(lhs.key), Slice(rhs.key)) < 0;
    });
    co_return out;
  }

  std::vector<DeftValue> pointers;
  pointers.reserve(entries.size());
  for (const auto& entry : entries)
    pointers.push_back(entry.record.val);
  auto keys = co_await records_->read_keys_batch(pointers);
  for (size_t i = 0; i < entries.size(); ++i) {
    out.push_back(DeftMaterializedLeafEntry{entries[i], std::move(keys[i])});
  }
  std::sort(out.begin(), out.end(), [](const auto& lhs, const auto& rhs) {
    return compare_deft_keys(Slice(lhs.key), Slice(rhs.key)) < 0;
  });
  co_return out;
}

task<std::vector<DeftMaterializedInternalEntry>>
DeftBytePageOps::materialize_internal(const DeftByteInternalPage& page) {
  if (records_ == nullptr) {
    throw std::runtime_error("DeftBytePageOps: null record store");
  }
  std::vector<DeftMaterializedInternalEntry> out;
  out.reserve(kInternalCardinality);
  std::vector<DeftByteInternalEntry> entries;
  std::vector<DeftValue> pointers;
  for (const DeftByteInternalEntry& entry : page.records) {
    if (entry.empty() || entry.separator == kDeftNullRecordPtr) continue;
    entries.push_back(entry);
    pointers.push_back(entry.separator);
  }
  auto keys = co_await records_->read_keys_batch(pointers);
  for (size_t i = 0; i < entries.size(); ++i) {
    out.push_back(
        DeftMaterializedInternalEntry{entries[i], std::move(keys[i])});
  }
  co_return out;
}

task<DeftMaterializedInternalPage>
DeftBytePageOps::materialize_internal_with_bounds(
    const DeftByteInternalPage& page, bool include_bounds) {
  if (records_ == nullptr) {
    throw std::runtime_error("DeftBytePageOps: null record store");
  }

  DeftMaterializedInternalPage result;
  result.lowest_unbounded = page.hdr.lowest_key == kDeftNullRecordPtr;
  result.highest_unbounded = page.hdr.highest_key == kDeftNullRecordPtr;
  std::vector<DeftValue> pointers;
  pointers.reserve(kInternalCardinality + 2);
  std::optional<size_t> lowest_index;
  std::optional<size_t> highest_index;
  if (include_bounds && !result.lowest_unbounded) {
    lowest_index = pointers.size();
    pointers.push_back(page.hdr.lowest_key);
  }
  if (include_bounds && !result.highest_unbounded) {
    highest_index = pointers.size();
    pointers.push_back(page.hdr.highest_key);
  }

  struct PendingEntry {
    DeftByteInternalEntry entry;
    size_t record_index = 0;
  };
  std::vector<PendingEntry> pending;
  pending.reserve(kInternalCardinality);
  for (const DeftByteInternalEntry& entry : page.records) {
    if (entry.empty() || entry.separator == kDeftNullRecordPtr) continue;
    pending.push_back(PendingEntry{entry, pointers.size()});
    pointers.push_back(entry.separator);
  }

  // All separator pointers and optional cache bounds come from the same
  // validated internal-page snapshot. Resolve them as one batched submission
  // for child routing and, when enabled, the full-key cache snapshot.
  std::vector<KVSlice> records = co_await records_->read_batch(pointers);
  if (lowest_index.has_value()) {
    result.lowest = records[*lowest_index].key().to_string();
  }
  if (highest_index.has_value()) {
    result.highest = records[*highest_index].key().to_string();
  }
  result.entries.reserve(pending.size());
  for (const PendingEntry& entry : pending) {
    result.entries.push_back(DeftMaterializedInternalEntry{
        entry.entry, records[entry.record_index].key().to_string()});
  }
  co_return result;
}

DeftByteChildSearch DeftBytePageOps::find_child_materialized(
    const DeftByteInternalPage& page,
    const std::vector<DeftMaterializedInternalEntry>& entries, Slice key) {
  DeftByteChildSearch result;
  result.addr = page.hdr.leftmost_ptr;
  result.lower = page.hdr.lowest_key;

  const DeftMaterializedInternalEntry* best = nullptr;
  const DeftMaterializedInternalEntry* successor = nullptr;
  for (const auto& materialized : entries) {
    const int cmp = compare_deft_keys(Slice(materialized.separator), key);
    if (cmp <= 0) {
      if (best == nullptr ||
          compare_deft_keys(Slice(best->separator),
                            Slice(materialized.separator)) < 0) {
        best = &materialized;
      }
    } else if (successor == nullptr ||
               compare_deft_keys(Slice(materialized.separator),
                                 Slice(successor->separator)) < 0) {
      successor = &materialized;
    }
  }

  if (best != nullptr) {
    result.addr = best->entry.ptr;
    result.lower = best->entry.separator;
  }
  if (successor != nullptr) {
    result.upper = successor->entry.separator;
    result.upper_known = true;
  } else if (page.hdr.highest_key != kDeftNullRecordPtr) {
    result.upper = page.hdr.highest_key;
    result.upper_known = true;
  }
  return result;
}

task<DeftByteChildSearch> DeftBytePageOps::find_child(
    const DeftByteInternalPage& page, Slice key) {
  const auto entries = co_await materialize_internal(page);
  co_return find_child_materialized(page, entries, key);
}

}  // namespace index_bench::deft
