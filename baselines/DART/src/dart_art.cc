#include "dart/dart_art.h"

#include "routing/dart_routing_key.h"
#include "storage/index_kv.h"

#include "cdrc/atomic_rc_ptr.h"

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include <tbb/concurrent_queue.h>
#include <tbb/concurrent_unordered_map.h>

namespace index_bench {
namespace dart {

namespace {

size_t dart_node_type_index(DartNodeType type) {
  return static_cast<size_t>(type);
}

// Cache owner metadata has three bits but never stores Leaf. Re-number the
// seven internal types densely so Node4 does not consume another cache word.
uint64_t dart_cache_owner_type_code(DartNodeType type) {
  switch (type) {
    case DartNodeType::Node4: return 1;
    case DartNodeType::Node8: return 2;
    case DartNodeType::Node16: return 3;
    case DartNodeType::Node32: return 4;
    case DartNodeType::Node64: return 5;
    case DartNodeType::Node128: return 6;
    case DartNodeType::Node256: return 7;
    default: return 0;
  }
}

DartNodeType dart_cache_owner_type_from_code(uint64_t code) {
  switch (code) {
    case 1: return DartNodeType::Node4;
    case 2: return DartNodeType::Node8;
    case 3: return DartNodeType::Node16;
    case 4: return DartNodeType::Node32;
    case 5: return DartNodeType::Node64;
    case 6: return DartNodeType::Node128;
    case 7: return DartNodeType::Node256;
    default: return DartNodeType::None;
  }
}

} // namespace

void DartStructureBucketStats::record_node(
    DartNodeType type, uint16_t capacity, uint16_t occupied,
    uint16_t leaves, uint16_t internals, uint64_t compressed_bytes) {
  const size_t type_index = dart_node_type_index(type);
  if (type_index < nodes_by_type.size()) ++nodes_by_type[type_index];
  ++internal_nodes;
  capacity_entries += capacity;
  occupied_entries += occupied;
  leaf_entries += leaves;
  internal_entries += internals;
  compressed_edge_bytes += compressed_bytes;
  logical_node_bytes += type_to_size(type);
  allocated_node_bytes += dart_allocated_node_size(type);
  ++occupancy_hist[std::min<size_t>(occupied, occupancy_hist.size() - 1)];
}

namespace {

thread_local std::string g_dart_insert_fail_reason = "none";
enum class DartInsertRetryScope : uint8_t {
  Root,
  CachedStart,
  CachedAncestor,
};
thread_local DartInsertRetryScope g_dart_insert_retry_scope =
    DartInsertRetryScope::Root;
constexpr uint64_t kNoParentSlotFptr = std::numeric_limits<uint64_t>::max();
constexpr uint32_t kDartLeafProbePayloadBytes = 128;

inline int compare_scan_keys(ByteSpan a, ByteSpan b) {
  const size_t common = std::min(a.size(), b.size());
  const int cmp = std::memcmp(a.data(), b.data(), common);
  if (cmp != 0) return cmp;
  if (a.size() < b.size()) return -1;
  if (a.size() > b.size()) return 1;
  return 0;
}

bool debug_mutation_locks() {
  static const bool enabled = std::getenv("DART_DEBUG_MUTATION_LOCKS") != nullptr;
  return enabled;
}

struct NodeMutationGuard {
  uint64_t parent_slot_fptr = kNoParentSlotFptr;
  uint64_t node_fptr = 0;
  DartSlotData original;
  bool owns_remote_lock = false;
};

class DartLocalKeyLockGuard {
 public:
  DartLocalKeyLockGuard(DartLocalKeyLockTable* table,
                        DartLocalKeyLockTicket* ticket) noexcept
      : table_(table), ticket_(ticket) {}
  ~DartLocalKeyLockGuard() {
    if (table_ != nullptr && ticket_ != nullptr) {
      table_->release(*ticket_, published_, published_slot_raw_);
    }
  }

  DartLocalKeyLockGuard(const DartLocalKeyLockGuard&) = delete;
  DartLocalKeyLockGuard& operator=(const DartLocalKeyLockGuard&) = delete;

  void mark_published(DartSlotData slot) noexcept {
    published_ = true;
    published_slot_raw_ = slot.raw();
  }

 private:
  DartLocalKeyLockTable* table_;
  DartLocalKeyLockTicket* ticket_;
  bool published_ = false;
  uint64_t published_slot_raw_ = 0;
};

enum class NodeAndParentLockResult : uint8_t {
  Acquired,
  Contended,
  StaleParent,
  StaleChild,
};

class DartGrowAttemptScope {
 public:
  DartGrowAttemptScope(DartTree& tree, DartNodeType from,
                       DartRdmaStats before) noexcept
      : tree_(&tree), from_(from), before_(before), timed_(
            tree.grow_latency_stats_enabled()) {
    if (timed_) start_ = std::chrono::steady_clock::now();
  }

  DartGrowAttemptScope(const DartGrowAttemptScope&) = delete;
  DartGrowAttemptScope& operator=(const DartGrowAttemptScope&) = delete;

  ~DartGrowAttemptScope() {
    if (!finished_) finish(false);
  }

  void finish(bool success) noexcept {
    if (finished_) return;
    uint64_t latency_ns = 0;
    if (timed_) {
      latency_ns = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - start_)
              .count());
    }
    tree_->record_grow_attempt_result(from_, before_, success, latency_ns);
    finished_ = true;
  }

 private:
  DartTree* tree_ = nullptr;
  DartNodeType from_ = DartNodeType::None;
  DartRdmaStats before_{};
  std::chrono::steady_clock::time_point start_{};
  bool timed_ = false;
  bool finished_ = false;
};

bool leaf_is_visible(const DartLeafData& leaf,
                     uint64_t expected_owner_slot_fptr,
                     bool strict_owner) noexcept {
  return strict_owner ? leaf.is_owned_by(expected_owner_slot_fptr)
                      : leaf.is_readable();
}

enum class CachedLeafSnapshotStatus : uint8_t {
  Stable,
  SlotChanged,
  OwnerInvalid,
  Oversized,
};

struct CachedLeafSnapshot {
  DartLeafData* leaf = nullptr;
  DartSlotData observed_slot;
  CachedLeafSnapshotStatus status = CachedLeafSnapshotStatus::OwnerInvalid;
};

// Read the immutable leaf first, then validate the cached slot and its owner.
// On one MN all three reads form one ordered doorbell. Across MNs the leaf read
// completes first, followed by a slot+owner doorbell on the owner's QP; this
// preserves trailing-validation order across independent QPs.
task<CachedLeafSnapshot> read_cached_leaf_snapshot(
    DartClient& client, uint64_t leaf_fptr, uint32_t probe_bytes,
    uint64_t child_slot_fptr, uint64_t expected_slot_raw,
    DartNodeType owner_node_type, uint64_t owner_node_fptr) {
  if (probe_bytes < sizeof(DartLeafData) ||
      owner_node_type == DartNodeType::None ||
      owner_node_type == DartNodeType::Leaf) {
    co_return CachedLeafSnapshot{};
  }

  const uint32_t metadata_offset = (probe_bytes + 7U) & ~7U;
  if (static_cast<uint64_t>(metadata_offset) +
          2 * sizeof(uint64_t) >
      client.local_buf_size()) {
    throw std::runtime_error(
        "DART cached leaf validation exceeds local buffer");
  }
  if (fptr_mem_id(child_slot_fptr) != fptr_mem_id(owner_node_fptr)) {
    throw std::runtime_error("DART cached slot and owner reside on different MNs");
  }

  auto* local = static_cast<char*>(client.local_buf());
  auto* observed_slot_raw =
      reinterpret_cast<uint64_t*>(local + metadata_offset);
  auto* observed_owner_state = observed_slot_raw + 1;

  const DartRemoteRead leaf_read{
      leaf_fptr, local, probe_bytes, DartRdmaPurpose::LeafRecord};
  const DartRemoteRead slot_read{
      child_slot_fptr, observed_slot_raw, sizeof(uint64_t),
      DartRdmaPurpose::ParentSlot};
  const DartRemoteRead owner_read{
      owner_node_fptr, observed_owner_state, sizeof(uint64_t),
      DartRdmaPurpose::InternalNode};
  const std::array<DartRemoteRead, 3> same_mn_reads{
      leaf_read, slot_read, owner_read};
  if (fptr_mem_id(leaf_fptr) == fptr_mem_id(child_slot_fptr)) {
    co_await client.rdma_ctx()->read_batch(same_mn_reads);
  } else {
    co_await client.rdma_ctx()->read(leaf_fptr, local, probe_bytes,
                                     DartRdmaPurpose::LeafRecord);
    const std::array<DartRemoteRead, 2> trailing_reads{slot_read, owner_read};
    co_await client.rdma_ctx()->read_batch(trailing_reads);
  }

  CachedLeafSnapshot snapshot;
  snapshot.leaf = reinterpret_cast<DartLeafData*>(local);
  snapshot.observed_slot.set_raw(*observed_slot_raw);

  const auto* owner =
      reinterpret_cast<const DartInternalHeader*>(observed_owner_state);
  if (!owner->is_readable()) {
    snapshot.status = CachedLeafSnapshotStatus::OwnerInvalid;
    co_return snapshot;
  }
  if (snapshot.observed_slot.raw() != expected_slot_raw) {
    snapshot.status = CachedLeafSnapshotStatus::SlotChanged;
    co_return snapshot;
  }

  const uint64_t full_size = sizeof(DartLeafData) +
                             static_cast<uint64_t>(snapshot.leaf->key_len) +
                             static_cast<uint64_t>(snapshot.leaf->value_len);
  if (full_size > probe_bytes) {
    // The parent slot encodes probes up to 2 KiB. Oversized records fall back
    // to ordinary traversal, which can allocate tail-read scratch safely.
    snapshot.status = CachedLeafSnapshotStatus::Oversized;
    co_return snapshot;
  }
  snapshot.status = CachedLeafSnapshotStatus::Stable;
  co_return snapshot;
}

// A leaf slot now carries a 32-byte-unit probe length.  Cache and tree lookups
// pass that value here and ordinary records complete in one RDMA read.  The
// default keeps the source-style 128-byte payload probe for callers (notably
// scans) that only have a leaf pointer.  Oversized records fetch only the tail.
task<DartLeafData*> read_leaf_record_at(DartClient& client,
                                        uint64_t leaf_fptr,
                                        uint32_t slot_probe_bytes = 0) {
  constexpr uint32_t kDefaultProbeBytes =
      sizeof(DartLeafData) + kDartLeafProbePayloadBytes;
  const uint32_t probe_bytes = std::max<uint32_t>(
      sizeof(DartLeafData),
      slot_probe_bytes == 0 ? kDefaultProbeBytes : slot_probe_bytes);
  if (probe_bytes > client.local_buf_size()) {
    throw std::runtime_error("DART leaf probe exceeds local buffer");
  }

  auto* local = static_cast<char*>(client.local_buf());
  co_await client.rdma_ctx()->read(leaf_fptr, local, probe_bytes,
                                    DartRdmaPurpose::LeafRecord);
  auto* leaf = reinterpret_cast<DartLeafData*>(local);
  const uint64_t full_size = sizeof(DartLeafData) +
                             static_cast<uint64_t>(leaf->key_len) +
                             static_cast<uint64_t>(leaf->value_len);
  if (full_size > client.local_buf_size() ||
      full_size > std::numeric_limits<uint32_t>::max()) {
    char reason[256];
    std::snprintf(reason, sizeof(reason),
                  "DART read leaf exceeds local buffer fptr=%llu "
                  "probe=%u key_len=%u value_len=%u local=%llu",
                  static_cast<unsigned long long>(leaf_fptr), probe_bytes,
                  leaf->key_len, leaf->value_len,
                  static_cast<unsigned long long>(client.local_buf_size()));
    throw std::runtime_error(reason);
  }
  if (full_size > probe_bytes) {
    co_await client.rdma_ctx()->read(
        leaf_fptr + probe_bytes, local + probe_bytes,
        static_cast<uint32_t>(full_size - probe_bytes),
        DartRdmaPurpose::LeafRecord);
  }
  co_return reinterpret_cast<DartLeafData*>(local);
}

struct DartScanLeafRef {
  uint64_t fptr = 0;
  uint32_t probe_bytes = 0;
};

uint32_t dart_scan_probe_bytes(const DartScanLeafRef& leaf) {
  constexpr uint32_t kDefaultProbeBytes =
      sizeof(DartLeafData) + kDartLeafProbePayloadBytes;
  return std::max<uint32_t>(
      sizeof(DartLeafData),
      leaf.probe_bytes == 0 ? kDefaultProbeBytes : leaf.probe_bytes);
}

task<std::vector<KVSlice>> read_leaf_records_batch(
    DartTree* tree, DartClient& client,
    const std::vector<DartScanLeafRef>& leaves) {
  auto record_observation=client.rdma_ctx()->scan_trace.enter(ScanPart::Records);
  const size_t max_doorbell_reads = client.max_doorbell_reads();
  std::vector<KVSlice> result;
  result.reserve(leaves.size());
  if (leaves.empty()) co_return result;

  char* local = static_cast<char*>(client.local_buf());
  const uint64_t capacity = client.local_buf_size();

  size_t input_begin = 0;
  while (input_begin < leaves.size()) {
    std::vector<uint64_t> probe_offsets;
    std::vector<uint32_t> probe_sizes;
    std::vector<DartRemoteRead> probe_reads;
    probe_offsets.reserve(max_doorbell_reads);
    probe_sizes.reserve(max_doorbell_reads);
    probe_reads.reserve(max_doorbell_reads);
    uint64_t probe_cursor = 0;
    size_t input_end = input_begin;
    while (input_end < leaves.size() &&
           probe_reads.size() < max_doorbell_reads) {
      probe_cursor = (probe_cursor + 7) & ~uint64_t{7};
      const uint32_t probe_bytes = dart_scan_probe_bytes(leaves[input_end]);
      if (probe_cursor + probe_bytes > capacity) {
        if (input_end == input_begin) {
          throw std::runtime_error("DART leaf probe cannot fit batch scratch");
        }
        break;
      }
      probe_offsets.push_back(probe_cursor);
      probe_sizes.push_back(probe_bytes);
      probe_reads.push_back(DartRemoteRead{
          leaves[input_end].fptr, local + probe_cursor, probe_bytes});
      probe_cursor += probe_bytes;
      ++input_end;
    }
    co_await client.rdma_ctx()->read_batch(probe_reads,
                                            DartRdmaPurpose::LeafRecord);
    const size_t count = input_end - input_begin;

    // Tail reads may reuse the registered local buffer. Preserve every probe
    // in ordinary CN memory first so a large record cannot overwrite a later
    // record's header before its length has been decoded.
    std::vector<char> probes(probe_cursor);
    {auto copy_observation=client.rdma_ctx()->scan_trace.event(ScanPart::RecordCopy);
     std::memcpy(probes.data(), local, probe_cursor);}
    std::vector<uint32_t> full_sizes(count);
    for (size_t i = 0; i < count; ++i) {
      const auto* leaf = reinterpret_cast<const DartLeafData*>(
          probes.data() + probe_offsets[i]);
      const uint64_t full_size = sizeof(DartLeafData) +
                                 static_cast<uint64_t>(leaf->key_len) +
                                 static_cast<uint64_t>(leaf->value_len);
      if (full_size > capacity ||
          full_size > std::numeric_limits<uint32_t>::max()) {
        throw std::runtime_error("DART batched leaf exceeds local buffer");
      }
      full_sizes[i] = static_cast<uint32_t>(full_size);
    }

    size_t record_begin = 0;
    while (record_begin < count) {
      std::vector<DartRemoteRead> tail_reads;
      std::vector<uint64_t> local_offsets;
      uint64_t cursor = 0;
      size_t record_end = record_begin;
      while (record_end < count &&
             local_offsets.size() < max_doorbell_reads) {
        cursor = (cursor + 7) & ~uint64_t{7};
        const uint32_t full_size = full_sizes[record_end];
        if (cursor + full_size > capacity) {
          if (record_end == record_begin)
            throw std::runtime_error("DART leaf cannot fit batch scratch");
          break;
        }
        local_offsets.push_back(cursor);
        const uint32_t probe_bytes = probe_sizes[record_end];
        const uint32_t copied = std::min(full_size, probe_bytes);
        {auto copy_observation=client.rdma_ctx()->scan_trace.event(ScanPart::RecordCopy);
         std::memcpy(local + cursor,
                    probes.data() + probe_offsets[record_end], copied);}
        if (full_size > probe_bytes) {
          tail_reads.push_back(DartRemoteRead{
              leaves[input_begin + record_end].fptr + probe_bytes,
              local + cursor + probe_bytes, full_size - probe_bytes});
        }
        cursor += full_size;
        ++record_end;
      }
      tree->record_scan_leaf_batch(record_end - record_begin,
                                   record_end - record_begin,
                                   tail_reads.size());
      if (!tail_reads.empty())
        co_await client.rdma_ctx()->read_batch(tail_reads,
                                               DartRdmaPurpose::LeafRecord);
      auto check_observation=client.rdma_ctx()->scan_trace.event(ScanPart::RecordCheck);
      auto local_perf_0 = client.rdma_ctx()->perf.Start(dmindex::perf::Metric::RecordParse);
      for (size_t i = record_begin; i < record_end; ++i) {
        const char* bytes = local + local_offsets[i - record_begin];
        const auto* leaf = reinterpret_cast<const DartLeafData*>(bytes);
        if (leaf->is_readable()) {
          result.emplace_back(
              Slice(leaf->key_data(), leaf->key_len),
              Slice(leaf->value_data(), leaf->value_len));
        }
      }
      client.rdma_ctx()->perf.Stop(local_perf_0);
      record_begin = record_end;
    }
    input_begin = input_end;
  }
  co_return result;
}

task<> append_leaf_batch(DartTree* tree, DartClient& client,
                         ByteSpan start_key,
                         std::vector<KVPair>& result, size_t limit,
                         std::vector<DartScanLeafRef>& leaves) {
  auto record_observation=client.rdma_ctx()->scan_trace.enter(ScanPart::Records);
  if (leaves.empty() || result.size() >= limit) {
    leaves.clear();
    co_return;
  }

  // leaves follows the sorted radix-slot order of its parent. Read only
  // as many records as the caller can still return.  If the lower-bound
  // candidate is before start_key (or is stale), advance to the next small
  // chunk.  Previously every call materialized the whole pending frontier
  // (up to 99 records), so scan(start, 1) performed about 157 remote leaf
  // reads on average despite returning one record.
  size_t begin = 0;
  while (begin < leaves.size() && result.size() < limit) {
    const size_t remaining = limit - result.size();
    const size_t end = std::min(leaves.size(), begin + remaining);
    std::vector<DartScanLeafRef> chunk(leaves.begin() + begin,
                                       leaves.begin() + end);
    auto records = co_await read_leaf_records_batch(tree, client, chunk);
    auto local_perf_1 = client.rdma_ctx()->perf.Start(dmindex::perf::Metric::SortMerge);
    std::sort(records.begin(), records.end(), [](const KVSlice& lhs,
                                                  const KVSlice& rhs) {
      const ByteSpan left(reinterpret_cast<const uint8_t*>(lhs.key().data),
                          lhs.key().len);
      const ByteSpan right(reinterpret_cast<const uint8_t*>(rhs.key().data),
                           rhs.key().len);
      return compare_scan_keys(left, right) < 0;
    });
    client.rdma_ctx()->perf.Stop(local_perf_1);
    auto check_observation=client.rdma_ctx()->scan_trace.event(ScanPart::RecordCheck);
    auto local_perf_2 = client.rdma_ctx()->perf.Start(dmindex::perf::Metric::CandidateSelect);
    for (auto& record : records) {
      const Slice key = record.key();
      if (key.data == nullptr) continue;
      const ByteSpan key_bytes(reinterpret_cast<const uint8_t*>(key.data),
                               key.len);
      if (compare_scan_keys(key_bytes, start_key) < 0) continue;
      { auto output_observation=client.rdma_ctx()->scan_trace.enter(ScanPart::Output); result.push_back(KVPair{std::move(record)}); }
      if (result.size() >= limit) break;
    }
    client.rdma_ctx()->perf.Stop(local_perf_2);
    begin = end;
  }
  leaves.clear();
}

task<bool> allocate_and_write_leaf_record(DartClient& client, ByteSpan key,
                                          ByteSpan value,
                                          uint64_t owner_slot_fptr,
                                          uint64_t& leaf_fptr) {
  const uint64_t record_size = sizeof(DartLeafData) + key.size() + value.size();
  if (record_size > client.local_buf_size() ||
      record_size > std::numeric_limits<uint32_t>::max()) {
    char reason[192];
    std::snprintf(reason, sizeof(reason),
                  "DART write leaf exceeds local buffer key_len=%zu "
                  "value_len=%zu local=%llu",
                  key.size(), value.size(),
                  static_cast<unsigned long long>(client.local_buf_size()));
    throw std::runtime_error(reason);
  }
  if (!client.malloc_remote(static_cast<uint32_t>(record_size), leaf_fptr,
                            DartRemoteAllocKind::LeafRecord)) {
    co_return false;
  }

  auto* leaf = reinterpret_cast<DartLeafData*>(client.local_buf());
  leaf->set_owner(owner_slot_fptr);
  leaf->set_key(reinterpret_cast<const char*>(key.data()),
                static_cast<uint32_t>(key.size()));
  leaf->set_value(reinterpret_cast<const char*>(value.data()),
                  static_cast<uint32_t>(value.size()));
  co_await client.rdma_ctx()->write(
      leaf_fptr, client.local_buf(), static_cast<uint32_t>(record_size),
      DartRdmaPurpose::RecordPublish);
  co_return true;
}

// The record is not reachable while this helper runs.  Rebinding therefore
// needs only one 8-byte RDMA write, not a CAS.  Split paths know their final
// branch slot before the initial record write; this helper is only needed when
// an empty-slot insert finds a different free slot after taking the node lock.
task<> bind_unpublished_leaf(DartClient& client, uint64_t leaf_fptr,
                             uint64_t owner_slot_fptr) {
  *reinterpret_cast<uint64_t*>(client.local_buf()) = owner_slot_fptr;
  co_await client.rdma_ctx()->write(
      leaf_fptr, client.local_buf(), sizeof(uint64_t),
      DartRdmaPurpose::RecordPublish);
}

DartSlotData make_leaf_replacement(DartSlotData expected_slot,
                                   uint64_t new_leaf_fptr,
                                   uint64_t record_size) {
  DartSlotData replacement = expected_slot;
  replacement.set_frozen(false);
  replacement.set_fptr(new_leaf_fptr);
  replacement.set_length(dart_leaf_length_code(record_size));
  replacement.set_version(
      static_cast<uint8_t>((expected_slot.version() + 1U) & 0x0fU));
  return replacement;
}

// Publish a leaf record that is already fully written and still unreachable.
// Keeping allocation separate from this CAS lets an exact-key update reuse the
// same immutable record when another writer wins the slot first.
task<bool> publish_prepared_leaf_record(
    DartClient& client, uint64_t slot_fptr, DartSlotData expected_slot,
    uint64_t new_leaf_fptr, uint64_t record_size,
    DartSlotData* published_slot = nullptr,
    DartSlotData* observed_slot = nullptr) {
  if (expected_slot.node_type() != DartNodeType::Leaf ||
      expected_slot.is_frozen()) {
    if (observed_slot != nullptr) *observed_slot = expected_slot;
    co_return false;
  }

  const DartSlotData replacement =
      make_leaf_replacement(expected_slot, new_leaf_fptr, record_size);
  uint64_t compare = expected_slot.raw();
  const bool published = co_await client.rdma_ctx()->cas(
      slot_fptr, compare, replacement.raw(), DartRdmaPurpose::RecordPublish);
  if (!published && observed_slot != nullptr) {
    observed_slot->set_raw(compare);
  }
  if (published && published_slot != nullptr) {
    *published_slot = replacement;
  }
  co_return published;
}

enum class RebasedLeafPublishStatus : uint8_t {
  Updated,
  AllocationFailed,
  StructuralRace,
  OwnerChanged,
  RetryExhausted,
};

struct RebasedLeafPublishResult {
  RebasedLeafPublishStatus status =
      RebasedLeafPublishStatus::AllocationFailed;
  DartSlotData published_slot;
  uint64_t observed_owner_state = DartInternalHeader::kLive;
};

// Exact updates use this protocol from both cache-hit and ordinary traversal
// paths. The replacement record is allocated and written once. Every lost CAS
// either observes another Leaf (the same logical key by ART slot invariants)
// and rebases, or observes an internal node and returns to routing because a
// structural split moved the key below this slot.
task<RebasedLeafPublishResult> replace_leaf_record_rebased(
    DartClient& client, DartTree& tree, uint64_t slot_fptr,
    DartSlotData expected_slot, ByteSpan key, ByteSpan value,
    DartNodeType owner_node_type = DartNodeType::None,
    uint64_t owner_node_fptr = 0) {
  RebasedLeafPublishResult result;
  if (expected_slot.node_type() != DartNodeType::Leaf) {
    result.status = RebasedLeafPublishStatus::StructuralRace;
    co_return result;
  }

  // The caller has already established that this slot contains the same key.
  // Concurrent exact updates join one CN-local group. The elected publisher
  // writes the group's newest value; operations covered by that publication
  // return without allocating or publishing another remote leaf. Unique
  // inserts and unrelated structural work never enter this path.
  DartLocalKeyLockTable* local_key_locks = tree.local_key_locks();
  DartLocalKeyLockTicket local_ticket;
  std::optional<DartLocalKeyLockGuard> local_guard;
  ByteSpan publish_value = value;
  if (local_key_locks != nullptr) {
    local_ticket = co_await local_key_locks->acquire(
        key, value, client.rdma_ctx()->client());
    local_guard.emplace(local_key_locks, &local_ticket);
    tree.record_local_key_lock(local_ticket.waited,
                               local_ticket.wait_yields,
                               local_ticket.should_publish,
                               local_ticket.conflict);
    if (!local_ticket.should_publish) {
      result.published_slot.set_raw(local_ticket.published_slot_raw);
      result.status = RebasedLeafPublishStatus::Updated;
      co_return result;
    }
    publish_value = ByteSpan(local_ticket.publish_value.data(),
                             local_ticket.publish_value.size());
    if (local_ticket.waited) {
      co_await client.rdma_ctx()->read(
          slot_fptr, client.local_buf(), sizeof(uint64_t),
          DartRdmaPurpose::ParentSlot);
      expected_slot.set_raw(
          *reinterpret_cast<const uint64_t*>(client.local_buf()));
      if (expected_slot.node_type() != DartNodeType::Leaf ||
          expected_slot.fptr() == 0) {
        result.status = RebasedLeafPublishStatus::StructuralRace;
        co_return result;
      }
    }
  }

  uint64_t new_leaf_fptr = 0;
  if (!(co_await allocate_and_write_leaf_record(
          client, key, publish_value, slot_fptr, new_leaf_fptr))) {
    co_return result;
  }

  constexpr uint32_t kMaxExactUpdateRebases = 65536;
  const uint64_t record_size =
      sizeof(DartLeafData) + key.size() + publish_value.size();
  bool rebased = false;
  for (uint32_t attempt = 0; attempt <= kMaxExactUpdateRebases; ++attempt) {
    DartSlotData observed_slot;
    if (co_await publish_prepared_leaf_record(
            client, slot_fptr, expected_slot, new_leaf_fptr, record_size,
            &result.published_slot, &observed_slot)) {
      // Entry-freeze grow competes with this update on the same 8-byte slot.
      // If the update CAS wins, the freezer must observe and copy the new leaf;
      // if freezing wins, the update CAS cannot succeed. The CAS is therefore
      // an unambiguous linearization point and needs no trailing owner read.
      if (tree.grow_entry_freeze_enabled()) {
        if (rebased) tree.record_exact_update_rebase_success();
        if (local_guard) local_guard->mark_published(result.published_slot);
        result.status = RebasedLeafPublishStatus::Updated;
        co_return result;
      }
      if (owner_node_type != DartNodeType::None &&
          owner_node_type != DartNodeType::Leaf && owner_node_fptr != 0) {
        constexpr uint32_t kMaxOwnerResolutionReads = 65536;
        bool owner_live = false;
        for (uint32_t owner_attempt = 0;
             owner_attempt <= kMaxOwnerResolutionReads; ++owner_attempt) {
          co_await client.rdma_ctx()->read(
              owner_node_fptr, client.local_buf(),
              sizeof(DartInternalHeader), DartRdmaPurpose::InternalNode);
          const auto* owner_after =
              reinterpret_cast<const DartInternalHeader*>(client.local_buf());
          result.observed_owner_state = owner_after->state;
          if (owner_after->is_live()) {
            owner_live = true;
            break;
          }
          if (owner_after->is_invalid()) break;
          // Locked is transient. Wait for the structural writer to either
          // retain this node (Live) or publish a replacement (Invalid).
          co_await client.rdma_ctx()->client()->yield();
        }
        if (!owner_live) {
          tree.record_exact_update_rebase_abort();
          result.status = RebasedLeafPublishStatus::OwnerChanged;
          co_return result;
        }
      }
      if (rebased) tree.record_exact_update_rebase_success();
      if (local_guard) local_guard->mark_published(result.published_slot);
      result.status = RebasedLeafPublishStatus::Updated;
      co_return result;
    }

    tree.record_exact_update_publish_race();
    if (observed_slot.is_frozen() ||
        observed_slot.node_type() != DartNodeType::Leaf ||
        observed_slot.fptr() == 0) {
      tree.record_exact_update_rebase_abort();
      result.status = RebasedLeafPublishStatus::StructuralRace;
      co_return result;
    }

    // At one ART child slot, Leaf -> Leaf is legal only for an exact-key
    // immutable-record replacement. A different key publishes a Node8 branch.
    tree.record_exact_update_rebase_attempt();
    rebased = true;
    expected_slot = observed_slot;
    // CAS already completed and returned the current slot value. Retry that
    // exact slot immediately: yielding here lets every other runnable
    // coroutine replace it again, turning one overwrite race into a long
    // sequence of predictably stale compare values.
  }

  tree.record_exact_update_rebase_abort();
  result.status = RebasedLeafPublishStatus::RetryExhausted;
  co_return result;
}

// A non-root internal node owns an 8-byte Live/Locked/Invalid header.  Acquiring
// the node lock is also the liveness check: an out-of-place grow leaves the old
// page Invalid, so a cached writer can never mutate that orphan.  Parent-slot
// validation is retained only for grow publish; ordinary slot mutations rely
// on node liveness because an ancestor grow can move a still-live child's
// parent slot without making that child stale.
task<bool> lock_node_for_mutation(DartClient& client, DartTree& tree,
                                  uint64_t parent_slot_fptr,
                                  DartNodeType expected_type,
                                  uint64_t expected_fptr,
                                  NodeMutationGuard& guard,
                                  bool validate_parent_slot = true,
                                  uint64_t* observed_state = nullptr) {
  guard = NodeMutationGuard{};
  guard.parent_slot_fptr = parent_slot_fptr;
  guard.node_fptr = expected_fptr;
  // The fixed root has no replaceable parent and publishes each child slot by
  // CAS, so serializing all 256 root slots through one header would only create
  // a global bottleneck.
  if (parent_slot_fptr == kNoParentSlotFptr &&
      tree.is_root_node(expected_type, expected_fptr)) {
    if (observed_state != nullptr) {
      *observed_state = DartInternalHeader::kLive;
    }
    co_return true;
  }

  uint64_t live = DartInternalHeader::kLive;
  if (!(co_await client.rdma_ctx()->cas(expected_fptr, live,
                                        DartInternalHeader::kLocked,
                                        DartRdmaPurpose::MutationLock))) {
    if (observed_state != nullptr) *observed_state = live;
    co_return false;
  }
  if (observed_state != nullptr) *observed_state = DartInternalHeader::kLive;
  guard.owns_remote_lock = true;

  if (!validate_parent_slot) {
    co_return true;
  }
  if (parent_slot_fptr == kNoParentSlotFptr) {
    uint64_t locked = DartInternalHeader::kLocked;
    (void)co_await client.rdma_ctx()->cas(
        expected_fptr, locked, DartInternalHeader::kLive,
        DartRdmaPurpose::MutationLock);
    guard.owns_remote_lock = false;
    co_return false;
  }

  co_await client.rdma_ctx()->read(parent_slot_fptr, client.local_buf(), 8,
                                    DartRdmaPurpose::ParentSlot);
  guard.original.set_raw(
      *reinterpret_cast<const uint64_t*>(client.local_buf()));
  if (guard.original.node_type() != expected_type ||
      guard.original.fptr() != expected_fptr) {
    uint64_t compare = DartInternalHeader::kLocked;
    (void)co_await client.rdma_ctx()->cas(
        expected_fptr, compare, DartInternalHeader::kLive,
        DartRdmaPurpose::MutationLock);
    guard.owns_remote_lock = false;
    co_return false;
  }
  if (debug_mutation_locks()) {
    std::fprintf(stderr,
                 "[DART mutation lock] action=acquire node=0x%llx "
                 "lock=0x%llx parent_slot=0x%llx\n",
                 static_cast<unsigned long long>(expected_fptr),
                 static_cast<unsigned long long>(expected_fptr),
                 static_cast<unsigned long long>(parent_slot_fptr));
  }
  co_return true;
}

task<bool> unlock_node_after_mutation(DartClient& client,
                                      NodeMutationGuard& guard) {
  if (!guard.owns_remote_lock) co_return true;
  uint64_t compare = DartInternalHeader::kLocked;
  const bool ok = co_await client.rdma_ctx()->cas(
      guard.node_fptr, compare, DartInternalHeader::kLive,
      DartRdmaPurpose::MutationLock);
  if (ok && debug_mutation_locks()) {
    std::fprintf(stderr,
                 "[DART mutation lock] action=release lock=0x%llx "
                 "state=%llu\n",
                 static_cast<unsigned long long>(guard.node_fptr),
                 static_cast<unsigned long long>(DartInternalHeader::kLive));
  }
  if (!ok) {
    std::fprintf(stderr,
                 "[DART mutation unlock] node=0x%llx expected=0x%llx "
                 "observed=0x%llx\n",
                 static_cast<unsigned long long>(guard.node_fptr),
                 static_cast<unsigned long long>(DartInternalHeader::kLocked),
                 static_cast<unsigned long long>(compare));
  }
  if (ok) guard.owns_remote_lock = false;
  co_return ok;
}

task<> release_grow_guards(DartClient& client, NodeMutationGuard& current,
                           NodeMutationGuard& parent) {
  if (!(co_await unlock_node_after_mutation(client, current))) {
    throw std::runtime_error("DART failed to unlock grown node");
  }
  if (!(co_await unlock_node_after_mutation(client, parent))) {
    throw std::runtime_error("DART failed to unlock grow parent node");
  }
}

task<NodeAndParentLockResult> lock_node_and_parent_for_mutation(
    DartClient& client, DartTree& tree, uint64_t current_parent_slot_fptr,
    DartNodeType current_type, uint64_t current_fptr,
    DartNodeType parent_type, uint64_t parent_fptr,
    uint64_t parent_parent_slot_fptr, NodeMutationGuard& current,
    NodeMutationGuard& parent) {
  current = NodeMutationGuard{};
  parent = NodeMutationGuard{};
  if (current_parent_slot_fptr == kNoParentSlotFptr) {
    // Fixed Node256 root: no grow, and each direct child slot publishes by CAS.
    co_return NodeAndParentLockResult::Acquired;
  }
  if (parent_type == DartNodeType::None) {
    // Cache/express starts do not carry enough ancestry for lock coupling.
    co_return NodeAndParentLockResult::StaleParent;
  }
  // The parent's Live header is the authoritative reachability check. An
  // ancestor grow may move the slot that points to this still-live parent, so
  // validating parent_parent_slot_fptr would reject a valid cached ancestry.
  // If the parent itself was replaced, its old page is Invalid and this lock
  // fails. The child lock below still validates the exact parent->child slot
  // used to publish the grow.
  uint64_t observed_parent_state = DartInternalHeader::kLive;
  if (!(co_await lock_node_for_mutation(
          client, tree, parent_parent_slot_fptr, parent_type, parent_fptr,
          parent, /*validate_parent_slot=*/false,
          &observed_parent_state))) {
    co_return observed_parent_state == DartInternalHeader::kInvalid
                  ? NodeAndParentLockResult::StaleParent
                  : NodeAndParentLockResult::Contended;
  }
  uint64_t observed_child_state = DartInternalHeader::kLive;
  if (!(co_await lock_node_for_mutation(client, tree,
                                         current_parent_slot_fptr,
                                         current_type, current_fptr,
                                         current, /*validate_parent_slot=*/true,
                                         &observed_child_state))) {
    co_await release_grow_guards(client, current, parent);
    // A Live result means the child lock was acquired but its publishing slot
    // no longer matched. Both that relation and an Invalid child require a
    // fresh ancestor lookup; Locked is ordinary contention.
    co_return observed_child_state == DartInternalHeader::kLocked
                  ? NodeAndParentLockResult::Contended
                  : NodeAndParentLockResult::StaleChild;
  }
  co_return NodeAndParentLockResult::Acquired;
}

task<bool> lock_current_node_for_mutation(
    DartClient& client, DartTree& tree, uint64_t current_parent_slot_fptr,
    DartNodeType current_type, uint64_t current_fptr,
    NodeMutationGuard& current, bool validate_parent_slot = true,
    uint64_t* observed_state = nullptr) {
  if (validate_parent_slot &&
      current_parent_slot_fptr == kNoParentSlotFptr &&
      current_type != DartNodeType::Node256) {
    // Express/skip starts do not identify the publishing parent slot.  The
    // caller returns false and DartTree retries the write from the real root.
    co_return false;
  }
  co_return co_await lock_node_for_mutation(
      client, tree, current_parent_slot_fptr, current_type, current_fptr,
      current, validate_parent_slot, observed_state);
}

DartInsertRetryScope mutation_lock_retry_scope(uint64_t observed_state) {
  return observed_state == DartInternalHeader::kInvalid
             ? DartInsertRetryScope::CachedAncestor
             : DartInsertRetryScope::CachedStart;
}

task<bool> publish_grown_node(DartClient& client, NodeMutationGuard& guard,
                              DartSlotData replacement) {
  if (!guard.owns_remote_lock) co_return false;
  replacement.set_version(0);
  uint64_t compare = guard.original.raw();
  const bool ok = co_await client.rdma_ctx()->cas(
      guard.parent_slot_fptr, compare, replacement.raw(),
      DartRdmaPurpose::RecordPublish);
  if (!ok) {
    std::fprintf(stderr,
                 "[DART grow publish] slot=0x%llx expected=0x%llx "
                 "observed=0x%llx replacement=0x%llx\n",
                 static_cast<unsigned long long>(guard.parent_slot_fptr),
                 static_cast<unsigned long long>(guard.original.raw()),
                 static_cast<unsigned long long>(compare),
                 static_cast<unsigned long long>(replacement.raw()));
  }
  co_return ok;
}

task<bool> retire_grown_node(DartClient& client, NodeMutationGuard& guard) {
  if (!guard.owns_remote_lock) co_return false;
  uint64_t locked = DartInternalHeader::kLocked;
  const bool ok = co_await client.rdma_ctx()->cas(
      guard.node_fptr, locked, DartInternalHeader::kInvalid,
      DartRdmaPurpose::MutationLock);
  if (ok) guard.owns_remote_lock = false;
  co_return ok;
}

inline void set_insert_fail_reason(
    const char* reason,
    DartInsertRetryScope retry_scope = DartInsertRetryScope::Root) {
  g_dart_insert_fail_reason = reason;
  g_dart_insert_retry_scope = retry_scope;
}

inline void set_insert_fail_reason(
    std::string reason,
    DartInsertRetryScope retry_scope = DartInsertRetryScope::Root) {
  g_dart_insert_fail_reason = std::move(reason);
  g_dart_insert_retry_scope = retry_scope;
}

bool can_retry_from_cached_start() noexcept {
  return g_dart_insert_retry_scope == DartInsertRetryScope::CachedStart;
}

bool should_retry_from_cached_ancestor() noexcept {
  return g_dart_insert_retry_scope == DartInsertRetryScope::CachedAncestor;
}

inline bool uses_direct_slots(DartNodeType type) noexcept {
  return type == DartNodeType::Node256;
}

inline uint32_t hashed_bucket_read_size(DartNodeType type,
                                        uint32_t hash_bucket_size) noexcept {
  return std::min(hash_bucket_size, type_to_slot_bytes(type));
}

inline uint32_t bucket_count(DartNodeType type,
                             uint32_t hash_bucket_size) noexcept {
  if (uses_direct_slots(type)) return 1;
  const uint32_t slot_bytes = type_to_slot_bytes(type);
  return std::max(1U, slot_bytes / hash_bucket_size);
}

// Place an entry using the same bucket/direct-slot rule as read_bucket().
// This matters when a leaf collision creates a new branch directly at a
// configured Node32+ size: writing entries to slots 0/1 would make them
// unreachable whenever their routing bytes select another hash bucket.
bool place_branch_slot(DartNodeType type, uint32_t hash_bucket_size,
                       DartSlotData* slots, DartSlotData slot,
                       uint32_t& placed_index) noexcept {
  const uint32_t slot_count = type_to_slot_count(type);
  if (slot_count == 0 || slot.node_type() == DartNodeType::None) return false;

  if (uses_direct_slots(type)) {
    placed_index = static_cast<uint32_t>(slot.key_byte());
    if (placed_index >= slot_count ||
        slots[placed_index].node_type() != DartNodeType::None) {
      return false;
    }
    slots[placed_index] = slot;
    return true;
  }

  const uint32_t slots_per_bucket =
      std::max(1U, hash_bucket_size /
                       static_cast<uint32_t>(sizeof(DartSlotData)));
  const uint32_t bucket =
      static_cast<uint32_t>(slot.key_byte()) %
      bucket_count(type, hash_bucket_size);
  const uint32_t begin = bucket * slots_per_bucket;
  const uint32_t end = std::min(slot_count, begin + slots_per_bucket);
  for (uint32_t i = begin; i < end; ++i) {
    if (slots[i].node_type() != DartNodeType::None) continue;
    slots[i] = slot;
    placed_index = i;
    return true;
  }
  return false;
}

// A new collision branch contains exactly two entries. Compute their final
// positions before writing the new leaf, whose reverse pointer needs the exact
// owner-slot address. The branch itself can then be built in client.local_buf()
// after that leaf write, without a 2KiB Node256 array in every coroutine frame.
bool branch_pair_slot_indices(DartNodeType type, uint32_t hash_bucket_size,
                              uint8_t first_key_byte,
                              uint8_t second_key_byte,
                              uint32_t& first_index,
                              uint32_t& second_index) noexcept {
  const uint32_t slot_count = type_to_slot_count(type);
  if (slot_count < 2 || first_key_byte == second_key_byte) return false;

  if (uses_direct_slots(type)) {
    first_index = static_cast<uint32_t>(first_key_byte);
    second_index = static_cast<uint32_t>(second_key_byte);
    return first_index < slot_count && second_index < slot_count;
  }

  const uint32_t slots_per_bucket =
      std::max(1U, hash_bucket_size /
                       static_cast<uint32_t>(sizeof(DartSlotData)));
  const uint32_t buckets = bucket_count(type, hash_bucket_size);
  const uint32_t first_bucket =
      static_cast<uint32_t>(first_key_byte) % buckets;
  const uint32_t second_bucket =
      static_cast<uint32_t>(second_key_byte) % buckets;
  first_index = first_bucket * slots_per_bucket;
  second_index = second_bucket * slots_per_bucket;
  if (first_bucket == second_bucket) ++second_index;
  return first_index < slot_count && second_index < slot_count;
}

inline uint64_t dart_node_slots_fptr(uint64_t node_fptr) noexcept {
  return node_fptr + kDartNodeSlotsOffset;
}

inline uint64_t dart_node_slot_fptr(uint64_t node_fptr,
                                    uint32_t slot_index) noexcept {
  return dart_node_slots_fptr(node_fptr) +
         static_cast<uint64_t>(slot_index) * sizeof(DartSlotData);
}

// Freeze or thaw every physical slot in a compact node. Empty slots are part
// of the protocol: a writer may have observed raw zero before grow acquired
// the node lock, so leaving an empty slot unfrozen would allow a late CAS to
// install a child after the replacement snapshot was collected.
//
// Each slot transition is an independent 8-byte remote CAS. A failed CAS
// returns the current remote word; retrying that word makes a concurrent
// exact-leaf update either visible in the final frozen image or fail against
// the frozen bit. This is the deliberately expensive mechanism measured by
// the DART-EntryFreeze baseline.
task<bool> set_node_slots_frozen(DartClient& client, DartTree& tree,
                                 DartNodeType type, uint64_t node_fptr,
                                 bool frozen) {
  const uint32_t slot_count = type_to_slot_count(type);
  const uint32_t slot_bytes = type_to_slot_bytes(type);
  if (slot_count == 0 || slot_count > 256 ||
      slot_bytes > client.local_buf_size()) {
    co_return false;
  }

  co_await client.rdma_ctx()->read(
      dart_node_slots_fptr(node_fptr), client.local_buf(), slot_bytes,
      DartRdmaPurpose::InternalNode);
  std::array<DartSlotData, 256> observed{};
  std::memcpy(observed.data(), client.local_buf(), slot_bytes);

  constexpr uint32_t kMaxFreezeRetries = 65536;
  for (uint32_t i = 0; i < slot_count; ++i) {
    DartSlotData current = observed[i];
    for (uint32_t attempt = 0; attempt <= kMaxFreezeRetries; ++attempt) {
      if (current.is_frozen() == frozen) break;
      DartSlotData replacement = current;
      replacement.set_frozen(frozen);
      uint64_t compare = current.raw();
      const bool ok = co_await client.rdma_ctx()->cas(
          dart_node_slot_fptr(node_fptr, i), compare, replacement.raw(),
          DartRdmaPurpose::MutationLock);
      tree.record_grow_entry_freeze_cas(ok, /*thaw=*/!frozen);
      if (ok) break;
      current.set_raw(compare);
      if (attempt == kMaxFreezeRetries) co_return false;
    }
  }
  co_return true;
}

inline uint32_t capped_routing_len(ByteSpan key) noexcept {
  return static_cast<uint32_t>(
      std::min<uint64_t>(dart_routing_key_len(key),
                         std::numeric_limits<uint32_t>::max()));
}

inline uint64_t leaf_record_size(ByteSpan key, ByteSpan value) noexcept {
  return sizeof(DartLeafData) + key.size() + value.size();
}

inline uint64_t leaf_slot_length(ByteSpan key, ByteSpan value) noexcept {
  return dart_leaf_length_code(leaf_record_size(key, value));
}

inline uint32_t child_depth(uint32_t parent_depth,
                            DartSlotData child) noexcept {
  // A leaf slot's low bits encode record bytes, not a routing edge.  Leaf
  // traversal never consumes another routing byte, so retaining parent_depth
  // is sufficient for diagnostics and stale-cache fallback.
  return child.node_type() == DartNodeType::Leaf
             ? parent_depth
             : parent_depth + static_cast<uint32_t>(child.length());
}

uint64_t routing_prefix_hash(ByteSpan key, uint32_t depth) noexcept {
  const uint32_t prefix_len = static_cast<uint32_t>(
      std::min<uint64_t>(
          std::min<uint64_t>(depth, dart_routing_key_len(key)), 255));
  std::array<uint8_t, 256> stack_buf{};
  for (uint32_t i = 0; i < prefix_len; ++i) {
    stack_buf[i] = dart_routing_key_byte(key, i);
  }
  return dart_hash_bytes(ByteSpan(stack_buf.data(), prefix_len));
}

inline uint32_t source_style_express_prefix(uint32_t node_depth) noexcept {
  if (node_depth == 0) return 0;
  uint32_t prefix_depth = 1;
  while (prefix_depth <= (std::numeric_limits<uint32_t>::max() - 1) / 2) {
    const uint32_t next = prefix_depth * 2 + 1;
    if (next > node_depth) break;
    prefix_depth = next;
  }
  return prefix_depth;
}

} // namespace

const char* dart_last_insert_fail_reason() {
  return g_dart_insert_fail_reason.c_str();
}

inline uint8_t get_byte(ByteSpan key, uint32_t pos) {
  return dart_routing_key_byte(key, pos);
}

inline bool key_equal(ByteSpan a, ByteSpan b) {
  if (a.size() != b.size()) return false;
  return std::memcmp(a.data(), b.data(), a.size()) == 0;
}

inline int key_compare(ByteSpan a, ByteSpan b) {
  size_t n = a.size() < b.size() ? a.size() : b.size();
  int cmp = std::memcmp(a.data(), b.data(), n);
  if (cmp != 0) return cmp;
  if (a.size() < b.size()) return -1;
  if (a.size() > b.size()) return 1;
  return 0;
}

// ---------------------------------------------------------------------------
// DartIndexCache
// ---------------------------------------------------------------------------

// SMART-style compressed local radix directory for DART internal-slot hints.
// The cached payload is deliberately identical to the direct-map prefix cache:
// one remote child-slot address, its 8-byte DartSlotData value, and the owner
// node needed by DART's stale/grow validation.  Only the local lookup directory
// changes, so this mode isolates radix traversal cost from cache semantics.
struct DartIndexCache::RadixImpl {
  struct Entry {
    uint64_t prefix_tag = 0;
    uint64_t child_slot_fptr = 0;
    uint64_t child_slot_raw = 0;
    uint64_t owner_node_raw = 0;
    uint64_t generation = 0;
    uint8_t depth = 0;
  };

  using EntryPtr = cdrc::rc_ptr<Entry>;
  using AtomicEntryPtr = cdrc::atomic_rc_ptr<Entry>;

  struct Header {
    uint32_t depth = 0;
    std::vector<uint8_t> partial;

    Header() = default;
    Header(const std::vector<uint8_t>& key, size_t start, size_t end)
        : depth(static_cast<uint32_t>(start)) {
      partial.reserve(end > start ? end - start : 0);
      partial.insert(partial.end(), key.begin() + static_cast<ptrdiff_t>(start),
                     key.begin() + static_cast<ptrdiff_t>(end));
    }
    Header(uint32_t depth_value, std::vector<uint8_t> partial_value)
        : depth(depth_value), partial(std::move(partial_value)) {}

    cdrc::rc_ptr<Header> split_after(size_t diff_index) const {
      std::vector<uint8_t> next_partial;
      next_partial.reserve(partial.size() - diff_index - 1);
      next_partial.insert(
          next_partial.end(),
          partial.begin() + static_cast<ptrdiff_t>(diff_index + 1),
          partial.end());
      return cdrc::make_rc<Header>(
          depth + static_cast<uint32_t>(diff_index) + 1,
          std::move(next_partial));
    }
  };

  using HeaderPtr = cdrc::rc_ptr<Header>;
  using AtomicHeaderPtr = cdrc::atomic_rc_ptr<Header>;

  struct Node;
  struct RadixSlot {
    std::mutex entry_mutex;
    AtomicEntryPtr entry{nullptr};
    std::atomic<Node*> next{nullptr};
    std::atomic<bool> eviction_queued{false};
    uint64_t generation = 0;
  };

  using Records =
      tbb::concurrent_unordered_map<uint8_t, RadixSlot*>;

  struct Node {
    Node() : header(cdrc::make_rc<Header>()) {}
    explicit Node(HeaderPtr initial_header)
        : header(std::move(initial_header)) {}

    AtomicHeaderPtr header;
    Records records;
  };

  struct PendingObjects {
    std::unique_ptr<Node> node;
    std::unique_ptr<Node> sibling;
    std::vector<std::unique_ptr<RadixSlot>> slots;
    RadixSlot* entry_slot = nullptr;
  };

  struct AddResult {
    bool inserted = false;
    bool redundant = false;
  };

  explicit RadixImpl(uint64_t max_bytes) : max_bytes_(max_bytes) {}

  static uint32_t fill_routing_key(ByteSpan key,
                                   std::array<uint8_t, 255>& out) {
    const uint32_t length = static_cast<uint32_t>(
        std::min<uint64_t>(dart_routing_key_len(key), out.size()));
    for (uint32_t i = 0; i < length; ++i) {
      out[i] = dart_routing_key_byte(key, i);
    }
    return length;
  }

  static std::vector<uint8_t> routing_prefix(ByteSpan key, uint32_t depth) {
    const uint32_t capped = static_cast<uint32_t>(std::min<uint64_t>(
        std::min<uint64_t>(depth, dart_routing_key_len(key)), 255));
    std::vector<uint8_t> result;
    result.reserve(capped);
    for (uint32_t i = 0; i < capped; ++i) {
      result.push_back(dart_routing_key_byte(key, i));
    }
    return result;
  }

  void record(ByteSpan key, uint32_t depth, uint64_t child_slot_fptr,
              DartSlotData child_slot, DartSlotData owner_node) {
    if (child_slot.node_type() == DartNodeType::None ||
        child_slot.node_type() == DartNodeType::Leaf ||
        child_slot_fptr == 0 || child_slot.fptr() == 0) {
      return;
    }
    std::vector<uint8_t> cache_key = routing_prefix(key, depth);
    if (cache_key.empty()) return;

    EntryPtr entry = cdrc::make_rc<Entry>();
    entry->prefix_tag = DartIndexCache::prefix_tag(
        key, static_cast<uint32_t>(cache_key.size()));
    entry->child_slot_fptr = child_slot_fptr;
    entry->child_slot_raw = child_slot.raw();
    entry->owner_node_raw = owner_node.raw();
    entry->depth = static_cast<uint8_t>(cache_key.size());
    insert_cache_entry(cache_key, entry);
  }

  bool find(ByteSpan key, DartIndexCacheRecord& out,
            DartIndexCacheLookupMetrics* metrics) {
    std::array<uint8_t, 255> cache_key{};
    const uint32_t cache_key_size = fill_routing_key(key, cache_key);
    if (cache_key_size == 0) return false;

    Node* node = &root_;
    RadixSlot* best_slot = nullptr;
    EntryPtr best_entry;
    while (node != nullptr) {
      if (metrics != nullptr) ++metrics->radix_nodes;
      HeaderPtr header = node->header.load();
      if (!header) break;

      bool mismatch = false;
      for (size_t i = 0; i < header->partial.size(); ++i) {
        if (metrics != nullptr) ++metrics->radix_partial_bytes;
        const size_t key_index = header->depth + i;
        if (key_index >= cache_key_size ||
            cache_key[key_index] != header->partial[i]) {
          mismatch = true;
          break;
        }
      }
      if (mismatch) break;

      const size_t record_index =
          header->depth + header->partial.size();
      if (record_index >= cache_key_size) break;
      if (metrics != nullptr) ++metrics->radix_edges;
      RadixSlot* slot = find_slot(*node, cache_key[record_index]);
      if (slot == nullptr) break;

      EntryPtr entry = slot->entry.load();
      if (entry) {
        const DartSlotData child(entry->child_slot_raw);
        if (child.node_type() != DartNodeType::None &&
            child.node_type() != DartNodeType::Leaf && child.fptr() != 0 &&
            entry->child_slot_fptr != 0) {
          best_slot = slot;
          best_entry = std::move(entry);
        }
      }
      node = slot->next.load(std::memory_order_acquire);
    }

    if (!best_entry || best_slot == nullptr) return false;
    out.prefix_tag = best_entry->prefix_tag;
    out.child_slot_fptr = best_entry->child_slot_fptr;
    out.child_slot_raw = best_entry->child_slot_raw;
    out.owner_node_raw = best_entry->owner_node_raw;
    out.cache_state = best_entry->generation;
    out.cache_handle = reinterpret_cast<uintptr_t>(best_slot);
    out.depth = best_entry->depth;
    return true;
  }

  void invalidate(const DartIndexCacheRecord& record) {
    auto* slot = reinterpret_cast<RadixSlot*>(record.cache_handle);
    if (slot == nullptr || record.cache_state == 0) return;
    std::lock_guard<std::mutex> guard(slot->entry_mutex);
    EntryPtr current = slot->entry.load();
    if (!current || current->generation != record.cache_state ||
        current->child_slot_fptr != record.child_slot_fptr ||
        current->child_slot_raw != record.child_slot_raw) {
      return;
    }
    slot->entry.store(nullptr);
    used_bytes_.fetch_sub(kEntryContentBytes, std::memory_order_relaxed);
    entry_count_.fetch_sub(1, std::memory_order_relaxed);
  }

  uint64_t used_bytes() const {
    return used_bytes_.load(std::memory_order_relaxed);
  }

  uint64_t valid_entries() const {
    return entry_count_.load(std::memory_order_relaxed);
  }

  uint64_t allocated_bytes() const {
    std::lock_guard<std::mutex> guard(owner_mutex_);
    return static_cast<uint64_t>(1 + node_owner_.size()) * sizeof(Node) +
           static_cast<uint64_t>(slot_owner_.size()) * sizeof(RadixSlot) +
           used_bytes();
  }

 private:
  AddResult insert_cache_entry(const std::vector<uint8_t>& cache_key,
                               const EntryPtr& entry) {
    Node* node = &root_;
    RadixSlot* parent_slot = nullptr;
    while (node != nullptr) {
      HeaderPtr header = node->header.load();
      if (!header) return {};

      bool retry = false;
      for (size_t i = 0; i < header->partial.size(); ++i) {
        const size_t key_index = header->depth + i;
        if (key_index >= cache_key.size()) return {};
        if (key_index == cache_key.size() - 1 ||
            cache_key[key_index] != header->partial[i]) {
          if (parent_slot == nullptr) return {};
          PendingObjects pending = make_split_parent(
              cache_key, header->depth, key_index, header->partial[i], node);
          Node* new_parent = pending.node.get();
          Node* expected = node;
          if (parent_slot->next.compare_exchange_strong(
                  expected, new_parent, std::memory_order_release,
                  std::memory_order_acquire)) {
            HeaderPtr narrowed = header->split_after(i);
            node->header.compare_and_swap(header, std::move(narrowed));
            RadixSlot* entry_slot = pending.entry_slot;
            adopt_pending(std::move(pending));
            AddResult result = replace_entry_or_skip(*entry_slot, entry);
            if (result.inserted && !result.redundant) {
              enqueue_and_evict(*entry_slot);
            }
            return result;
          }
          if (expected == nullptr) return {};
          node = expected;
          retry = true;
          break;
        }
      }
      if (retry) continue;

      const size_t record_index =
          header->depth + header->partial.size();
      if (record_index >= cache_key.size()) return {};
      RadixSlot* slot = get_or_create_slot(*node, cache_key[record_index]);
      if (record_index == cache_key.size() - 1) {
        AddResult result = replace_entry_or_skip(*slot, entry);
        if (result.inserted && !result.redundant) enqueue_and_evict(*slot);
        return result;
      }

      Node* child = slot->next.load(std::memory_order_acquire);
      if (child == nullptr) {
        PendingObjects pending = make_suffix_node(cache_key, record_index + 1);
        Node* new_child = pending.node.get();
        Node* expected = nullptr;
        if (slot->next.compare_exchange_strong(
                expected, new_child, std::memory_order_release,
                std::memory_order_acquire)) {
          RadixSlot* entry_slot = pending.entry_slot;
          adopt_pending(std::move(pending));
          AddResult result = replace_entry_or_skip(*entry_slot, entry);
          if (result.inserted && !result.redundant) {
            enqueue_and_evict(*entry_slot);
          }
          return result;
        }
        child = expected;
      }
      parent_slot = slot;
      node = child;
    }
    return {};
  }

  PendingObjects make_suffix_node(const std::vector<uint8_t>& cache_key,
                                  size_t start) {
    PendingObjects pending;
    const size_t terminal_index = cache_key.size() - 1;
    pending.node = std::make_unique<Node>(cdrc::make_rc<Header>(
        cache_key, start, terminal_index));
    RadixSlot* terminal_slot = add_pending_slot(pending);
    insert_published_slot(*pending.node, cache_key[terminal_index],
                          terminal_slot);
    pending.entry_slot = terminal_slot;
    return pending;
  }

  PendingObjects make_split_parent(const std::vector<uint8_t>& cache_key,
                                   size_t start, size_t diff_index,
                                   uint8_t old_partial, Node* old_node) {
    PendingObjects pending;
    pending.node = std::make_unique<Node>(
        cdrc::make_rc<Header>(cache_key, start, diff_index));
    const uint8_t new_partial = cache_key[diff_index];
    RadixSlot* old_slot = add_pending_slot(pending);
    old_slot->next.store(old_node, std::memory_order_relaxed);
    insert_published_slot(*pending.node, old_partial, old_slot);

    if (old_partial == new_partial) {
      pending.entry_slot = old_slot;
      return pending;
    }
    RadixSlot* new_slot = add_pending_slot(pending);
    insert_published_slot(*pending.node, new_partial, new_slot);
    if (diff_index == cache_key.size() - 1) {
      pending.entry_slot = new_slot;
      return pending;
    }

    PendingObjects sibling = make_suffix_node(cache_key, diff_index + 1);
    new_slot->next.store(sibling.node.get(), std::memory_order_relaxed);
    pending.entry_slot = sibling.entry_slot;
    pending.sibling = std::move(sibling.node);
    for (auto& slot : sibling.slots) {
      pending.slots.push_back(std::move(slot));
    }
    return pending;
  }

  static RadixSlot* add_pending_slot(PendingObjects& pending) {
    pending.slots.push_back(std::make_unique<RadixSlot>());
    return pending.slots.back().get();
  }

  void adopt_pending(PendingObjects pending) {
    std::lock_guard<std::mutex> guard(owner_mutex_);
    if (pending.node) node_owner_.push_back(std::move(pending.node));
    if (pending.sibling) node_owner_.push_back(std::move(pending.sibling));
    for (auto& slot : pending.slots) {
      slot_owner_.push_back(std::move(slot));
    }
  }

  RadixSlot* get_or_create_slot(Node& node, uint8_t partial) {
    auto existing = node.records.find(partial);
    if (existing != node.records.end()) return existing->second;

    auto owned = std::make_unique<RadixSlot>();
    RadixSlot* raw = owned.get();
    auto inserted = node.records.insert({partial, raw});
    if (inserted.second) {
      std::lock_guard<std::mutex> guard(owner_mutex_);
      slot_owner_.push_back(std::move(owned));
      return raw;
    }
    return inserted.first->second;
  }

  static RadixSlot* find_slot(Node& node, uint8_t partial) {
    auto found = node.records.find(partial);
    return found == node.records.end() ? nullptr : found->second;
  }

  static void insert_published_slot(Node& node, uint8_t partial,
                                    RadixSlot* slot) {
    const auto inserted = node.records.insert({partial, slot});
    (void)inserted;
  }

  AddResult replace_entry_or_skip(RadixSlot& slot, EntryPtr new_entry) {
    std::lock_guard<std::mutex> guard(slot.entry_mutex);
    EntryPtr old = slot.entry.load();
    if (old && old->prefix_tag == new_entry->prefix_tag &&
        old->child_slot_fptr == new_entry->child_slot_fptr &&
        old->child_slot_raw == new_entry->child_slot_raw &&
        old->owner_node_raw == new_entry->owner_node_raw &&
        old->depth == new_entry->depth) {
      return {true, true};
    }
    new_entry->generation = ++slot.generation;
    if (!old) {
      entry_count_.fetch_add(1, std::memory_order_relaxed);
      used_bytes_.fetch_add(kEntryContentBytes, std::memory_order_relaxed);
    }
    slot.entry.store(new_entry);
    return {true, false};
  }

  bool remove_if_current(RadixSlot& slot, const EntryPtr& expected) {
    if (!expected) return false;
    std::lock_guard<std::mutex> guard(slot.entry_mutex);
    EntryPtr current = slot.entry.load();
    if (!current || current->generation != expected->generation) return false;
    slot.entry.store(nullptr);
    entry_count_.fetch_sub(1, std::memory_order_relaxed);
    used_bytes_.fetch_sub(kEntryContentBytes, std::memory_order_relaxed);
    return true;
  }

  void enqueue_and_evict(RadixSlot& slot) {
    if (max_bytes_ == 0) return;
    bool expected = false;
    if (slot.eviction_queued.compare_exchange_strong(
            expected, true, std::memory_order_acq_rel,
            std::memory_order_relaxed)) {
      eviction_queue_.push(&slot);
    }
    while (used_bytes_.load(std::memory_order_relaxed) > max_bytes_) {
      RadixSlot* victim = nullptr;
      if (!eviction_queue_.try_pop(victim) || victim == nullptr) break;
      victim->eviction_queued.store(false, std::memory_order_release);
      EntryPtr current = victim->entry.load();
      remove_if_current(*victim, current);
    }
  }

  static constexpr uint64_t kEntryContentBytes = sizeof(uint64_t) * 2;
  uint64_t max_bytes_ = 0;
  Node root_;
  mutable std::mutex owner_mutex_;
  std::vector<std::unique_ptr<Node>> node_owner_;
  std::vector<std::unique_ptr<RadixSlot>> slot_owner_;
  tbb::concurrent_queue<RadixSlot*> eviction_queue_;
  std::atomic<uint64_t> used_bytes_{0};
  std::atomic<uint64_t> entry_count_{0};
};

DartIndexCache::DartIndexCache(uint64_t capacity_bytes, bool exact_only,
                               bool prefix_only, bool radix) {
  reset(capacity_bytes, exact_only, prefix_only, radix);
}

DartIndexCache::~DartIndexCache() = default;

void DartIndexCache::reset(uint64_t capacity_bytes, bool exact_only,
                           bool prefix_only, bool radix) {
  radix_mode_ = radix;
  radix_capacity_bytes_ = radix ? capacity_bytes : 0;
  if (radix) {
    std::vector<Slot>().swap(leaf_slots_);
    std::vector<Slot>().swap(internal_slots_);
    radix_ = std::make_unique<RadixImpl>(capacity_bytes);
    valid_entries_.store(0, std::memory_order_relaxed);
    return;
  }
  radix_.reset();
  const uint64_t slot_count = capacity_bytes / kEntryContentBytes;
  const size_t leaf_count =
      exact_only ? static_cast<size_t>(slot_count)
                 : (prefix_only ? 0 : static_cast<size_t>(slot_count / 2));
  const size_t internal_count = static_cast<size_t>(slot_count) - leaf_count;
  std::vector<Slot>(leaf_count).swap(leaf_slots_);
  std::vector<Slot>(internal_count).swap(internal_slots_);
  valid_entries_.store(0, std::memory_order_relaxed);
}

void DartIndexCache::clear() {
  if (radix_mode_) {
    radix_ = std::make_unique<RadixImpl>(radix_capacity_bytes_);
    return;
  }
  auto clear_slots = [](std::vector<Slot>& slots) {
    for (auto& slot : slots) {
      slot.child_slot_fptr.store(0, std::memory_order_relaxed);
      slot.child_slot_raw.store(0, std::memory_order_relaxed);
      slot.tag.store(kEmptyTag, std::memory_order_release);
      slot.state.store(0, std::memory_order_release);
    }
  };
  clear_slots(leaf_slots_);
  clear_slots(internal_slots_);
  valid_entries_.store(0, std::memory_order_relaxed);
}

bool DartIndexCache::enabled() const noexcept {
  if (radix_mode_) return radix_ != nullptr && radix_capacity_bytes_ != 0;
  return !leaf_slots_.empty() || !internal_slots_.empty();
}

bool DartIndexCache::accepts(DartNodeType type) const noexcept {
  if (radix_mode_) {
    return type != DartNodeType::None && type != DartNodeType::Leaf &&
           radix_capacity_bytes_ != 0;
  }
  if (type == DartNodeType::Leaf) return !leaf_slots_.empty();
  return type != DartNodeType::None && !internal_slots_.empty();
}

uint64_t DartIndexCache::capacity_bytes() const noexcept {
  if (radix_mode_) return radix_capacity_bytes_;
  return static_cast<uint64_t>(leaf_slots_.size() + internal_slots_.size()) *
         kEntryContentBytes;
}

uint64_t DartIndexCache::used_bytes() const noexcept {
  if (radix_mode_) return radix_ ? radix_->used_bytes() : 0;
  return valid_entries_.load(std::memory_order_relaxed) * kEntryContentBytes;
}

uint64_t DartIndexCache::allocated_bytes() const noexcept {
  if (radix_mode_) return radix_ ? radix_->allocated_bytes() : 0;
  return static_cast<uint64_t>(leaf_slots_.size() + internal_slots_.size()) *
         sizeof(Slot);
}

uint64_t DartIndexCache::exact_capacity_bytes() const noexcept {
  if (radix_mode_) return 0;
  return static_cast<uint64_t>(leaf_slots_.size()) * kEntryContentBytes;
}

uint64_t DartIndexCache::internal_capacity_bytes() const noexcept {
  if (radix_mode_) return radix_capacity_bytes_;
  return static_cast<uint64_t>(internal_slots_.size()) * kEntryContentBytes;
}

uint64_t DartIndexCache::valid_entries() const noexcept {
  if (radix_mode_) return radix_ ? radix_->valid_entries() : 0;
  return valid_entries_.load(std::memory_order_relaxed);
}

uint64_t DartIndexCache::prefix_tag(ByteSpan key, uint32_t depth) noexcept {
  constexpr uint64_t kFnvOffset = 0xcbf29ce484222325ULL;
  constexpr uint64_t kFnvPrime = 0x100000001b3ULL;
  auto finish = [](uint64_t hash) {
    hash ^= hash >> 33;
    hash *= 0xff51afd7ed558ccdULL;
    hash ^= hash >> 33;
    hash *= 0xc4ceb9fe1a85ec53ULL;
    hash ^= hash >> 33;
    return hash;
  };

  uint64_t hash = kFnvOffset;
  uint32_t emitted = 0;
  auto emit = [&](uint8_t byte) {
    if (emitted >= depth) return;
    hash ^= static_cast<uint64_t>(byte);
    hash *= kFnvPrime;
    ++emitted;
  };
  for (uint8_t byte : key) {
    if (byte <= 1) {
      emit(1);
      emit(static_cast<uint8_t>(byte + 1));
    } else {
      emit(byte);
    }
    if (emitted >= depth) break;
  }

  uint64_t tag = finish(hash);
  if (tag == kEmptyTag) tag = 1;
  return tag;
}

uint32_t DartIndexCache::build_prefix_tags(
    ByteSpan key, std::array<uint64_t, 256>& tags) noexcept {
  constexpr uint64_t kFnvOffset = 0xcbf29ce484222325ULL;
  constexpr uint64_t kFnvPrime = 0x100000001b3ULL;
  auto finish = [](uint64_t hash) {
    hash ^= hash >> 33;
    hash *= 0xff51afd7ed558ccdULL;
    hash ^= hash >> 33;
    hash *= 0xc4ceb9fe1a85ec53ULL;
    hash ^= hash >> 33;
    if (hash == kEmptyTag) return uint64_t{1};
    return hash;
  };

  uint64_t hash = kFnvOffset;
  uint32_t depth = 0;
  auto emit = [&](uint8_t byte) {
    if (depth == std::numeric_limits<uint8_t>::max()) return;
    hash ^= static_cast<uint64_t>(byte);
    hash *= kFnvPrime;
    tags[++depth] = finish(hash);
  };
  for (uint8_t byte : key) {
    if (byte <= 1) {
      emit(1);
      emit(static_cast<uint8_t>(byte + 1));
    } else {
      emit(byte);
    }
    if (depth == std::numeric_limits<uint8_t>::max()) break;
  }
  return depth;
}

size_t DartIndexCache::slot_index(uint64_t tag, uint8_t depth,
                                  size_t slot_count) noexcept {
  const uint64_t mixed =
      tag ^ (static_cast<uint64_t>(depth) * 0x9e3779b97f4a7c15ULL);
  return static_cast<size_t>(mixed % slot_count);
}

std::vector<DartIndexCache::Slot>& DartIndexCache::slots_for(
    DartNodeType type) noexcept {
  return type == DartNodeType::Leaf ? leaf_slots_ : internal_slots_;
}

const std::vector<DartIndexCache::Slot>& DartIndexCache::slots_for(
    DartNodeType type) const noexcept {
  return type == DartNodeType::Leaf ? leaf_slots_ : internal_slots_;
}

void DartIndexCache::record(ByteSpan key, uint32_t depth,
                            uint64_t child_slot_fptr,
                            DartSlotData child_slot,
                            DartSlotData owner_node) noexcept {
  if (child_slot.node_type() == DartNodeType::None ||
      child_slot_fptr == 0 || child_slot.fptr() == 0) return;
  if (radix_mode_) {
    if (radix_) {
      radix_->record(key, depth, child_slot_fptr, child_slot, owner_node);
    }
    return;
  }
  auto& slots = slots_for(child_slot.node_type());
  if (slots.empty()) return;

  const uint32_t capped_depth =
      static_cast<uint32_t>(
          std::min<uint64_t>(depth, dart_routing_key_len(key)));
  if (capped_depth == 0 || capped_depth > std::numeric_limits<uint8_t>::max()) {
    return;
  }

  const uint8_t d = static_cast<uint8_t>(capped_depth);
  const uint64_t tag = prefix_tag(key, capped_depth);
  uint64_t owner_metadata = 0;
  if (owner_node.node_type() != DartNodeType::None &&
      owner_node.node_type() != DartNodeType::Leaf) {
    const uint64_t slots_fptr = dart_node_slots_fptr(owner_node.fptr());
    if (child_slot_fptr < slots_fptr) return;
    const uint64_t slot_delta = child_slot_fptr - slots_fptr;
    const uint64_t owner_slot_index = slot_delta / sizeof(DartSlotData);
    if (slot_delta % sizeof(DartSlotData) != 0 || owner_slot_index > 0xff ||
        owner_slot_index >= type_to_slot_count(owner_node.node_type())) {
      return;
    }
    owner_metadata =
        (owner_slot_index << kOwnerSlotShift) |
        (dart_cache_owner_type_code(owner_node.node_type()) <<
         kOwnerTypeShift);
  }
  const uint64_t metadata = static_cast<uint64_t>(d) | owner_metadata;
  const size_t idx = slot_index(tag, d, slots.size());
  auto& slot = slots[idx];
  uint64_t observed = slot.state.load(std::memory_order_acquire);
  if ((observed & kBusyState) != 0) return;
  if ((observed & kDepthMask) == d &&
      slot.tag.load(std::memory_order_relaxed) == tag &&
      slot.child_slot_fptr.load(std::memory_order_relaxed) == child_slot_fptr &&
      slot.child_slot_raw.load(std::memory_order_relaxed) == child_slot.raw() &&
      (observed & kMetadataMask) == metadata &&
      slot.state.load(std::memory_order_acquire) == observed) {
    return;
  }
  if (!slot.state.compare_exchange_strong(observed, observed | kBusyState,
                                          std::memory_order_acq_rel,
                                          std::memory_order_acquire)) {
    return;
  }
  const bool replaced_valid = (observed & kDepthMask) != 0;
  slot.tag.store(tag, std::memory_order_relaxed);
  slot.child_slot_fptr.store(child_slot_fptr, std::memory_order_relaxed);
  slot.child_slot_raw.store(child_slot.raw(), std::memory_order_relaxed);
  const uint64_t next_version =
      ((observed & kVersionMask) + kVersionIncrement) & kVersionMask;
  slot.state.store(next_version | metadata, std::memory_order_release);
  if (!replaced_valid) {
    valid_entries_.fetch_add(1, std::memory_order_relaxed);
  }
}

bool DartIndexCache::find_in(ByteSpan key, DartNodeType type,
                             DartIndexCacheRecord& out,
                             DartIndexCacheLookupMetrics* metrics,
                             uint32_t depth_limit) const
    noexcept {
  const auto& slots = slots_for(type);
  if (slots.empty()) return false;
  std::array<uint64_t, 256> prefix_tags{};
  const uint32_t routing_depth = build_prefix_tags(key, prefix_tags);
  if (metrics != nullptr) metrics->prefix_hashes += routing_depth;
  const uint32_t max_depth = std::min(routing_depth, depth_limit);
  const uint32_t min_depth = type == DartNodeType::Leaf ? routing_depth : 1;
  if (max_depth < min_depth) return false;
  uint64_t checks = 0;
  for (uint32_t depth = max_depth; depth >= min_depth && depth > 0; --depth) {
    ++checks;
    if (metrics != nullptr) ++metrics->direct_slot_checks;
    const auto d = static_cast<uint8_t>(depth);
    const uint64_t tag = prefix_tags[depth];
    const auto& slot = slots[slot_index(tag, d, slots.size())];
    const uint64_t before = slot.state.load(std::memory_order_acquire);
    if ((before & kBusyState) != 0 || (before & kDepthMask) != depth) {
      if (type == DartNodeType::Leaf) break;
      continue;
    }
    const uint64_t cached_tag = slot.tag.load(std::memory_order_relaxed);
    const uint64_t child_slot_fptr =
        slot.child_slot_fptr.load(std::memory_order_relaxed);
    const uint64_t child_slot_raw =
        slot.child_slot_raw.load(std::memory_order_relaxed);
    if (slot.state.load(std::memory_order_acquire) != before ||
        cached_tag != tag) {
      if (type == DartNodeType::Leaf) break;
      continue;
    }
    const DartSlotData child(child_slot_raw);
    if (child.node_type() == DartNodeType::None || child.fptr() == 0 ||
        child_slot_fptr == 0 ||
        (type == DartNodeType::Leaf) !=
            (child.node_type() == DartNodeType::Leaf)) {
      if (type == DartNodeType::Leaf) break;
      continue;
    }
    out.prefix_tag = tag;
    out.child_slot_fptr = child_slot_fptr;
    out.child_slot_raw = child_slot_raw;
    out.owner_node_raw = 0;
    const auto owner_type = dart_cache_owner_type_from_code(
        (before & kOwnerTypeMask) >> kOwnerTypeShift);
    const uint64_t owner_slot_index =
        (before & kOwnerSlotMask) >> kOwnerSlotShift;
    const uint64_t owner_slot_offset =
        kDartNodeSlotsOffset + owner_slot_index * sizeof(DartSlotData);
    if (owner_type != DartNodeType::None &&
        owner_type != DartNodeType::Leaf &&
        child_slot_fptr >= owner_slot_offset) {
      DartSlotData owner;
      owner.set_node_type(owner_type);
      owner.set_fptr(child_slot_fptr - owner_slot_offset);
      out.owner_node_raw = owner.raw();
    }
    out.cache_state = before;
    out.cache_handle = 0;
    out.depth = d;
    if (metrics != nullptr) metrics->direct_fallback_steps += checks - 1;
    return true;
  }
  if (metrics != nullptr) metrics->direct_fallback_steps += checks;
  return false;
}

bool DartIndexCache::find(ByteSpan key, DartIndexCacheRecord& out,
                          bool internal_only,
                          DartIndexCacheLookupMetrics* metrics,
                          uint32_t max_depth) const noexcept {
  if (radix_mode_) {
    return radix_ && radix_->find(key, out, metrics);
  }
  if (!internal_only &&
      find_in(key, DartNodeType::Leaf, out, metrics, max_depth)) {
    return true;
  }
  return find_in(key, DartNodeType::Node8, out, metrics, max_depth);
}

bool DartIndexCache::find_exact_slot(
    ByteSpan key, DartIndexCacheRecord& out,
    DartIndexCacheLookupMetrics* metrics) const noexcept {
  if (radix_mode_ ||
      !find_in(key, DartNodeType::Leaf, out, metrics,
               std::numeric_limits<uint32_t>::max())) {
    return false;
  }
  const DartSlotData owner = out.owner_node();
  return owner.node_type() != DartNodeType::None &&
         owner.node_type() != DartNodeType::Leaf;
}

bool DartIndexCache::find_scan_frontier(
    ByteSpan key, uint32_t max_depth, size_t max_candidates,
    std::vector<DartIndexCacheRecord>& out,
    DartIndexCacheLookupMetrics* metrics) const noexcept {
  out.clear();
  if (radix_mode_ || max_candidates == 0 || internal_slots_.empty()) {
    return false;
  }
  uint32_t depth_limit = max_depth;
  while (out.size() < max_candidates && depth_limit > 0) {
    DartIndexCacheRecord candidate;
    if (!find_in(key, DartNodeType::Node8, candidate, metrics, depth_limit)) {
      break;
    }
    if (!out.empty() &&
        (candidate.depth >= out.back().depth ||
         candidate.child_slot_fptr == out.back().child_slot_fptr)) {
      break;
    }
    out.push_back(candidate);
    if (candidate.depth <= 1) break;
    depth_limit = static_cast<uint32_t>(candidate.depth - 1);
  }
  return !out.empty();
}

void DartIndexCache::invalidate(uint64_t prefix_tag, uint8_t depth,
                                DartNodeType type) noexcept {
  // A compressed radix node is identified by the exact handle returned from
  // find(), not by a flat hash/depth address.
  if (radix_mode_) return;
  auto& slots = slots_for(type);
  if (slots.empty() || prefix_tag == kEmptyTag) return;
  auto& slot = slots[slot_index(prefix_tag, depth, slots.size())];
  uint64_t observed = slot.state.load(std::memory_order_acquire);
  if ((observed & kBusyState) != 0 ||
      (observed & kDepthMask) != depth ||
      slot.tag.load(std::memory_order_relaxed) != prefix_tag ||
      !slot.state.compare_exchange_strong(observed, observed | kBusyState,
                                          std::memory_order_acq_rel,
                                          std::memory_order_acquire)) {
    return;
  }
  slot.child_slot_fptr.store(0, std::memory_order_relaxed);
  slot.child_slot_raw.store(0, std::memory_order_relaxed);
  slot.tag.store(kEmptyTag, std::memory_order_relaxed);
  const uint64_t next_version =
      ((observed & kVersionMask) + kVersionIncrement) & kVersionMask;
  slot.state.store(next_version, std::memory_order_release);
  if ((observed & kDepthMask) != 0) {
    valid_entries_.fetch_sub(1, std::memory_order_relaxed);
  }
}

void DartIndexCache::invalidate(
    const DartIndexCacheRecord& record) noexcept {
  if (radix_mode_) {
    if (radix_) radix_->invalidate(record);
    return;
  }
  const DartNodeType type = record.child_slot().node_type();
  auto& slots = slots_for(type);
  if (slots.empty() || record.prefix_tag == kEmptyTag ||
      record.cache_state == 0) {
    return;
  }
  auto& slot =
      slots[slot_index(record.prefix_tag, record.depth, slots.size())];
  uint64_t observed = record.cache_state;
  if ((observed & kBusyState) != 0 ||
      !slot.state.compare_exchange_strong(observed, observed | kBusyState,
                                          std::memory_order_acq_rel,
                                          std::memory_order_acquire)) {
    return;
  }
  if (slot.tag.load(std::memory_order_relaxed) != record.prefix_tag ||
      slot.child_slot_fptr.load(std::memory_order_relaxed) !=
          record.child_slot_fptr ||
      slot.child_slot_raw.load(std::memory_order_relaxed) !=
          record.child_slot_raw) {
    slot.state.store(record.cache_state, std::memory_order_release);
    return;
  }

  slot.child_slot_fptr.store(0, std::memory_order_relaxed);
  slot.child_slot_raw.store(0, std::memory_order_relaxed);
  slot.tag.store(kEmptyTag, std::memory_order_relaxed);
  const uint64_t next_version =
      ((record.cache_state & kVersionMask) + kVersionIncrement) & kVersionMask;
  slot.state.store(next_version, std::memory_order_release);
  valid_entries_.fetch_sub(1, std::memory_order_relaxed);
}

// ---------------------------------------------------------------------------
// DartNode helpers
// ---------------------------------------------------------------------------

task<> DartNode::read_bucket(DartClient& client, uint8_t key_byte,
                             uint32_t& bucket_index) {
  if (uses_direct_slots(type_)) {
    // Node256 is a direct-slot node: key_byte selects the exact 8B child slot.
    // Place the RDMA result at the same offset in local_buf so search_local()
    // and the later CAS path can keep using bucket[slot_num].
    bucket_index = 0;
    const uint64_t slot_offset =
        static_cast<uint64_t>(key_byte) * sizeof(DartSlotData);
    auto* slot_buf = static_cast<char*>(client.local_buf()) + slot_offset;
    co_await client.rdma_ctx()->read(
        dart_node_slots_fptr(fptr_) + slot_offset, slot_buf,
        sizeof(DartSlotData),
                                     DartRdmaPurpose::InternalNode);
    co_return;
  }

  uint32_t bucket_num = bucket_count(type_, tree_->hash_bucket_size());
  bucket_index = static_cast<uint32_t>(key_byte) % bucket_num;
  uint64_t bucket_offset =
      dart_node_slots_fptr(fptr_) +
      static_cast<uint64_t>(bucket_index) * tree_->hash_bucket_size();
  co_await client.rdma_ctx()->read(
      bucket_offset, client.local_buf(),
      hashed_bucket_read_size(type_, tree_->hash_bucket_size()),
      DartRdmaPurpose::InternalNode);
}

task<bool> DartNode::read_cached_bucket(DartClient& client, uint8_t key_byte,
                                        uint32_t& bucket_index) {
  auto* base = static_cast<char*>(client.local_buf());
  const uint32_t header_local_offset = type_to_slot_bytes(type_);
  auto* header_local = base + header_local_offset;
  uint64_t bucket_fptr = 0;
  void* bucket_local = base;
  uint32_t bucket_bytes = 0;

  if (uses_direct_slots(type_)) {
    bucket_index = 0;
    const uint64_t slot_offset =
        static_cast<uint64_t>(key_byte) * sizeof(DartSlotData);
    bucket_fptr = dart_node_slots_fptr(fptr_) + slot_offset;
    bucket_local = base + slot_offset;
    bucket_bytes = sizeof(DartSlotData);
  } else {
    const uint32_t bucket_num =
        bucket_count(type_, tree_->hash_bucket_size());
    bucket_index = static_cast<uint32_t>(key_byte) % bucket_num;
    bucket_fptr = dart_node_slots_fptr(fptr_) +
                  static_cast<uint64_t>(bucket_index) *
                      tree_->hash_bucket_size();
    bucket_bytes =
        hashed_bucket_read_size(type_, tree_->hash_bucket_size());
  }

  // Read the data first and the liveness word second in one doorbell chain.
  // If grow publishes while the bucket is in flight, the trailing header read
  // observes Invalid and the caller discards the stale bucket snapshot.
  const std::array<DartRemoteRead, 2> reads{
      DartRemoteRead{bucket_fptr, bucket_local, bucket_bytes},
      DartRemoteRead{fptr_, header_local, sizeof(DartInternalHeader)}};
  co_await client.rdma_ctx()->read_batch(reads,
                                         DartRdmaPurpose::InternalNode);
  const auto* header =
      reinterpret_cast<const DartInternalHeader*>(header_local);
  co_return header->is_readable();
}

void DartTree::record_scan_slot_read(DartNodeType type, bool cached_start) noexcept {
  if (!scan_sample_widths_) return;
  unsigned width = type_to_slot_count(type);
  unsigned bucket = 0;
  while (width > 4) { width /= 2; ++bucket; }
  ++scan_slot_widths_[cached_start][bucket];
}

task<> DartNode::read_node_full(DartClient& client) {
  tree_->record_scan_slot_read(type_, false);
  co_await client.rdma_ctx()->read(
      dart_node_slots_fptr(fptr_), client.local_buf(),
      type_to_slot_bytes(type_), DartRdmaPurpose::InternalNode);
}

task<bool> DartNode::read_cached_node_full(DartClient& client) {
  tree_->record_scan_slot_read(type_, true);
  auto* base = static_cast<char*>(client.local_buf());
  const uint32_t slot_bytes = type_to_slot_bytes(type_);
  auto* trailing_header = base + slot_bytes;
  // A cached scan start has no live parent traversal to validate it. Read the
  // node payload first and its liveness header last in one doorbell chain. If
  // grow retires this node before or while the slots are read, the trailing
  // header exposes Invalid and the caller restarts the scan from root.
  const std::array<DartRemoteRead, 2> reads{
      DartRemoteRead{dart_node_slots_fptr(fptr_), base, slot_bytes},
      DartRemoteRead{fptr_, trailing_header, sizeof(DartInternalHeader)}};
  co_await client.rdma_ctx()->read_batch(reads,
                                         DartRdmaPurpose::InternalNode);
  const auto* header =
      reinterpret_cast<const DartInternalHeader*>(trailing_header);
  co_return header->is_readable();
}

task<bool> DartNode::is_internal_node_readable(DartClient& client) const {
  if (type_ == DartNodeType::None || type_ == DartNodeType::Leaf) {
    co_return false;
  }
  co_await client.rdma_ctx()->read(fptr_, client.local_buf(),
                                   sizeof(DartInternalHeader),
                                   DartRdmaPurpose::InternalNode);
  const auto* header =
      reinterpret_cast<const DartInternalHeader*>(client.local_buf());
  co_return header->is_readable();
}

task<> DartNode::write_internal_node(DartClient& client, uint64_t fptr,
                                     DartNodeType type,
                                     const DartSlotData* slots) {
  const uint32_t slot_bytes = type_to_slot_bytes(type);
  auto* local = static_cast<char*>(client.local_buf());
  const auto* source = reinterpret_cast<const char*>(slots);
  if (source == local) {
    std::memmove(local + kDartNodeSlotsOffset, local, slot_bytes);
  } else {
    std::memcpy(local + kDartNodeSlotsOffset, source, slot_bytes);
  }
  auto* header = reinterpret_cast<DartInternalHeader*>(local);
  header->set_live();
  co_await client.rdma_ctx()->write(
      fptr, local, type_to_size(type), DartRdmaPurpose::InternalNode);
}

task<> DartNode::write_at_fptr(DartClient& client, uint64_t fptr,
                               uint32_t size, DartRdmaPurpose purpose) {
  co_await client.rdma_ctx()->write(fptr, client.local_buf(), size, purpose);
}

task<bool> DartNode::cas_slot(DartClient& client, uint64_t slot_fptr,
                              DartSlotData old_slot, DartSlotData new_slot) {
  // Frozen slots belong to an old-node replacement snapshot. No ordinary
  // mutation may clear the bit or publish a new child through that location.
  if (old_slot.is_frozen() || new_slot.is_frozen()) co_return false;
  uint64_t cmp = old_slot.raw();
  uint64_t swap = new_slot.raw();
  bool ok = co_await client.rdma_ctx()->cas(
      slot_fptr, cmp, swap, DartRdmaPurpose::RecordPublish);
  co_return ok;
}

SearchLocalResult DartNode::search_local(DartClient& client, ByteSpan key,
                                         DartSlotData& out_slot,
                                         uint32_t& out_slot_num,
                                         uint32_t& out_none_index) {
  uint8_t target = get_byte(key, now_pos_);
  const DartSlotData* bucket =
      reinterpret_cast<const DartSlotData*>(client.local_buf());

  if (uses_direct_slots(type_)) {
    const uint32_t direct_index = static_cast<uint32_t>(target);
    const DartSlotData& direct_slot = bucket[direct_index];
    if (direct_slot.node_type() == DartNodeType::None) {
      out_none_index = direct_index;
      out_slot_num = direct_index;
      return SearchLocalResult::NotFoundWithNone;
    }
    if (direct_slot.key_byte() == target) {
      out_slot = direct_slot;
      out_slot_num = direct_index;
      return SearchLocalResult::Found;
    }
    return SearchLocalResult::NotFoundWithFull;
  }

  uint32_t slots_in_bucket = tree_->hash_bucket_size() / sizeof(DartSlotData);
  uint32_t max_slots = std::min(slots_in_bucket, type_to_slot_count(type_));

  bool has_none = false;
  out_none_index = 0;

  for (uint32_t i = 0; i < max_slots; ++i) {
    if (bucket[i].node_type() == DartNodeType::None) {
      if (!has_none) {
        has_none = true;
        out_none_index = i;
      }
      continue;
    }
    if (bucket[i].key_byte() == target) {
      out_slot = bucket[i];
      out_slot_num = i;
      return SearchLocalResult::Found;
    }
  }

  if (has_none) {
    return SearchLocalResult::NotFoundWithNone;
  }
  return SearchLocalResult::NotFoundWithFull;
}

UncompactResult DartNode::uncompact_till_leaf(
    ByteSpan try_key,
    std::vector<DartSlotData>& slot_status,
    std::vector<uint32_t>& total_pos_status,
    std::vector<uint64_t>& parent_slot_fptr_status,
    std::vector<uint8_t>& real_key) {
  (void)try_key;
  (void)slot_status;
  (void)total_pos_status;
  (void)parent_slot_fptr_status;
  (void)real_key;
  return UncompactResult::Error;
}

DiffResult DartNode::get_diff_node(
    ByteSpan try_key,
    const std::vector<DartSlotData>& slot_status,
    const std::vector<uint32_t>& total_pos_status,
    ByteSpan real_key,
    uint32_t& get_index, uint32_t& get_same_len, uint32_t& not_same_pos) {
  (void)try_key;
  (void)slot_status;
  (void)total_pos_status;
  (void)real_key;
  get_index = get_same_len = not_same_pos = 0;
  return DiffResult::Error;
}

task<> DartNode::rebuild_express_entries(DartClient& client,
                                         std::vector<uint8_t>& routing_prefix,
                                         uint64_t& visited_inner,
                                         uint64_t& inserted_entries,
                                         uint32_t parent_depth) {
  if (type_ == DartNodeType::None || type_ == DartNodeType::Leaf) {
    co_return;
  }

  ++visited_inner;
  if ((visited_inner % 1000000ULL) == 0) {
    std::fprintf(stderr,
                 "DART rebuild skip table progress visited_inner=%llu "
                 "inserted=%llu\n",
                 static_cast<unsigned long long>(visited_inner),
                 static_cast<unsigned long long>(inserted_entries));
  }

  if (now_pos_ > 0 && now_pos_ <= std::numeric_limits<uint8_t>::max() &&
      routing_prefix.size() >= now_pos_ && tree_->skip_table() &&
      source_style_express_prefix(now_pos_) >
          source_style_express_prefix(parent_depth)) {
    const uint32_t prefix_depth = source_style_express_prefix(now_pos_);
    const uint64_t kh = dart_hash_bytes(
        ByteSpan(routing_prefix.data(), static_cast<size_t>(prefix_depth)));
    bool ok = co_await tree_->skip_table()->insert(
        kh, type_, fptr_, static_cast<uint8_t>(prefix_depth),
        static_cast<uint8_t>(now_pos_), client.local_buf());
    if (ok) ++inserted_entries;
  }

  co_await read_node_full(client);
  const uint32_t total_slots = type_to_slot_count(type_);
  alignas(64) char node_copy[2048];
  std::memcpy(node_copy, client.local_buf(), type_to_slot_bytes(type_));
  const DartSlotData* node =
      reinterpret_cast<const DartSlotData*>(node_copy);

  for (uint32_t i = 0; i < total_slots; ++i) {
    auto nt = node[i].node_type();
    if (nt == DartNodeType::None || nt == DartNodeType::Leaf) continue;

    const uint32_t old_prefix_size =
        static_cast<uint32_t>(routing_prefix.size());
    const uint8_t child_byte =
        uses_direct_slots(type_) ? static_cast<uint8_t>(i)
                                 : node[i].key_byte();
    const uint32_t edge_len = static_cast<uint32_t>(node[i].length());
    const uint32_t child_depth = now_pos_ + edge_len;
    if (edge_len == 0 || edge_len > 1) {
      // This port keeps ART edges uncompressed.  If an old experimental tree
      // contains a compressed edge, skip exact skip-table rebuilding for that
      // branch rather than publishing a prefix that cannot be reconstructed.
      routing_prefix.resize(old_prefix_size);
      continue;
    }
    routing_prefix.push_back(child_byte);

    DartNode next(tree_, nt, node[i].fptr(), child_depth);
    co_await next.rebuild_express_entries(client, routing_prefix,
                                          visited_inner, inserted_entries,
                                          now_pos_);
    routing_prefix.resize(old_prefix_size);
  }
  co_return;
}

// ---------------------------------------------------------------------------
// DartNode operations
// ---------------------------------------------------------------------------

task<DartSearchResult> DartNode::search(DartClient& client, ByteSpan key) {
  // An Express hint may match fewer bytes than the node consumes. Do not
  // turn a failed speculative walk into exact local-prefix cache bindings.
  struct PendingCacheFill {
    DartNodeType type;
    uint64_t fptr;
    uint32_t depth;
    uint64_t slot_fptr;
    DartSlotData slot;
    DartNodeType owner_type;
    uint64_t owner_fptr;
  };
  std::vector<PendingCacheFill> pending;
  auto remember = [&](DartNodeType type, uint64_t fptr, uint32_t depth,
                      uint64_t slot_fptr, DartSlotData slot,
                      DartNodeType owner_type, uint64_t owner_fptr) {
    if (tree_->accepts_index_cache(type))
      pending.push_back({type,fptr,depth,slot_fptr,slot,owner_type,owner_fptr});
  };
  DartNode current = *this;
  while (true) {
    switch (current.type_) {
      case DartNodeType::None:
        co_return DartSearchResult::NotFound;
      case DartNodeType::Leaf: {
        const DartLeafData* leaf = nullptr;
        if (current.strict_leaf_owner_) {
          CachedLeafSnapshot snapshot = co_await read_cached_leaf_snapshot(
              client, current.fptr_, current.leaf_probe_bytes_,
              current.expected_leaf_owner_slot_fptr_,
              current.expected_leaf_slot_raw_,
              current.expected_leaf_owner_node_type_,
              current.expected_leaf_owner_node_fptr_);
          const bool slot_changed =
              snapshot.status == CachedLeafSnapshotStatus::SlotChanged;
          const bool owner_invalid =
              snapshot.status == CachedLeafSnapshotStatus::OwnerInvalid;
          const bool oversized =
              snapshot.status == CachedLeafSnapshotStatus::Oversized;
          current.tree_->record_cached_leaf_validation(
              slot_changed, owner_invalid, oversized);

          if (slot_changed &&
              snapshot.observed_slot.node_type() == DartNodeType::Leaf &&
              snapshot.observed_slot.fptr() != 0) {
            remember(
                DartNodeType::Leaf, snapshot.observed_slot.fptr(),
                capped_routing_len(key),
                current.expected_leaf_owner_slot_fptr_,
                snapshot.observed_slot,
                current.expected_leaf_owner_node_type_,
                current.expected_leaf_owner_node_fptr_);
            current = DartNode(
                current.tree_, DartNodeType::Leaf,
                snapshot.observed_slot.fptr(), current.now_pos_,
                dart_leaf_probe_bytes(snapshot.observed_slot));
            continue;
          }
          if (snapshot.status != CachedLeafSnapshotStatus::Stable) {
            co_return owner_invalid ? DartSearchResult::StaleNode
                                    : DartSearchResult::StaleLeaf;
          }
          leaf = snapshot.leaf;
        } else {
          leaf = co_await read_leaf_record_at(client, current.fptr_,
                                              current.leaf_probe_bytes_);
        }
        if (!leaf_is_visible(*leaf,
                             current.expected_leaf_owner_slot_fptr_,
                             /*strict_owner=*/false)) {
          co_return DartSearchResult::StaleLeaf;
        }
        if (leaf->key_len != key.size()) co_return DartSearchResult::NotFound;
        if (std::memcmp(leaf->key_data(), key.data(), key.size()) != 0) {
          co_return DartSearchResult::NotFound;
        }
        for (const auto& fill : pending)
          tree_->record_index_cache(key,fill.type,fill.fptr,fill.depth,
              fill.slot_fptr,fill.slot,fill.owner_type,fill.owner_fptr);
        co_return DartSearchResult::Found;
      }
      default: {
        uint32_t bucket_ind = 0;
        if (current.validate_internal_liveness_) {
          if (!(co_await current.read_cached_bucket(
                  client, get_byte(key, current.now_pos_), bucket_ind))) {
            co_return DartSearchResult::StaleNode;
          }
          current.validate_internal_liveness_ = false;
        } else {
          co_await current.read_bucket(client,
                                       get_byte(key, current.now_pos_),
                                       bucket_ind);
        }
        DartSlotData slot;
        uint32_t slot_num = 0, none_idx = 0;
        auto r = current.search_local(client, key, slot, slot_num, none_idx);
        if (r != SearchLocalResult::Found) {
          co_return DartSearchResult::NotFound;
        }
        uint64_t child_slot_fptr =
            dart_node_slots_fptr(current.fptr_) +
            static_cast<uint64_t>(bucket_ind) *
                current.tree_->hash_bucket_size() +
            static_cast<uint32_t>(slot_num) * sizeof(DartSlotData);
        const uint32_t next_depth = child_depth(current.now_pos_, slot);
        const uint32_t cache_depth =
            slot.node_type() == DartNodeType::Leaf
                ? capped_routing_len(key)
                : next_depth;
        remember(slot.node_type(), slot.fptr(),
                                          cache_depth, child_slot_fptr, slot,
                                          current.type_, current.fptr_);
        current = DartNode(current.tree_, slot.node_type(), slot.fptr(),
                           next_depth, dart_leaf_probe_bytes(slot),
                           child_slot_fptr, false);
        continue;
      }
    }
  }
}

task<bool> DartNode::find_leftmost_leaf(DartClient& client,
                                        uint64_t& out_leaf_fptr,
                                        uint32_t* out_probe_bytes) {
  switch (type_) {
    case DartNodeType::None:
      co_return false;
    case DartNodeType::Leaf:
      out_leaf_fptr = fptr_;
      if (out_probe_bytes != nullptr) *out_probe_bytes = leaf_probe_bytes_;
      co_return true;
    default: {
      co_await read_node_full(client);
      uint32_t total_slots = type_to_slot_count(type_);
      const DartSlotData* node =
          reinterpret_cast<const DartSlotData*>(client.local_buf());
      DartSlotData slots[256];
      for (uint32_t i = 0; i < total_slots; ++i) slots[i] = node[i];
      int32_t best_idx = -1;
      uint8_t best_byte = 255;
      for (uint32_t i = 0; i < total_slots; ++i) {
        if (slots[i].node_type() == DartNodeType::None) continue;
        uint8_t kb = slots[i].key_byte();
        if (kb < best_byte) {
          best_byte = kb;
          best_idx = static_cast<int32_t>(i);
        }
      }
      if (best_idx < 0) co_return false;
      const DartSlotData child = slots[best_idx];
      DartNode next(tree_, child.node_type(), child.fptr(),
                    child_depth(now_pos_, child),
                    dart_leaf_probe_bytes(child));
      co_return co_await next.find_leftmost_leaf(client, out_leaf_fptr,
                                                 out_probe_bytes);
    }
  }
}

task<bool> DartNode::find_rightmost_leaf(DartClient& client,
                                         uint64_t& out_leaf_fptr) {
  switch (type_) {
    case DartNodeType::None:
      co_return false;
    case DartNodeType::Leaf:
      out_leaf_fptr = fptr_;
      co_return true;
    default: {
      co_await read_node_full(client);
      uint32_t total_slots = type_to_slot_count(type_);
      const DartSlotData* node =
          reinterpret_cast<const DartSlotData*>(client.local_buf());
      DartSlotData slots[256];
      for (uint32_t i = 0; i < total_slots; ++i) slots[i] = node[i];
      int32_t best_idx = -1;
      uint8_t best_byte = 0;
      for (uint32_t i = 0; i < total_slots; ++i) {
        if (slots[i].node_type() == DartNodeType::None) continue;
        uint8_t kb = slots[i].key_byte();
        if (best_idx < 0 || kb > best_byte) {
          best_byte = kb;
          best_idx = static_cast<int32_t>(i);
        }
      }
      if (best_idx < 0) co_return false;
      const DartSlotData child = slots[best_idx];
      DartNode next(tree_, child.node_type(), child.fptr(),
                    child_depth(now_pos_, child),
                    dart_leaf_probe_bytes(child));
      co_return co_await next.find_rightmost_leaf(client, out_leaf_fptr);
    }
  }
}

// ---------------------------------------------------------------------------
// search_leaf
// ---------------------------------------------------------------------------

task<bool> DartNode::search_leaf(DartClient& client, ByteSpan key,
                                 uint64_t& out_leaf_fptr) {
  DartNode current = *this;
  while (true) {
    switch (current.type_) {
      case DartNodeType::None:
        co_return false;
      case DartNodeType::Leaf: {
        const DartLeafData* leaf =
            co_await read_leaf_record_at(client, current.fptr_,
                                         current.leaf_probe_bytes_);
        if (!leaf->is_readable()) co_return false;
        if (leaf->key_len != key.size()) co_return false;
        if (std::memcmp(leaf->key_data(), key.data(), key.size()) != 0) {
          co_return false;
        }
        out_leaf_fptr = current.fptr_;
        co_return true;
      }
      default: {
        uint32_t bucket_ind = 0;
        co_await current.read_bucket(client, get_byte(key, current.now_pos_),
                                     bucket_ind);
        DartSlotData slot;
        uint32_t slot_num = 0, none_idx = 0;
        auto r = current.search_local(client, key, slot, slot_num, none_idx);
        if (r != SearchLocalResult::Found) co_return false;
        current = DartNode(current.tree_, slot.node_type(), slot.fptr(),
                           child_depth(current.now_pos_, slot),
                           dart_leaf_probe_bytes(slot));
        continue;
      }
    }
  }
}

// ---------------------------------------------------------------------------
// scan_find_first  – DFS for the first leaf with key >= start_key
// ---------------------------------------------------------------------------

task<bool> DartNode::scan_find_first(DartClient& client, ByteSpan start_key,
                                     uint64_t& out_leaf_fptr) {
  switch (type_) {
    case DartNodeType::None:
      co_return false;
    case DartNodeType::Leaf: {
      const DartLeafData* leaf =
          co_await read_leaf_record_at(client, fptr_, leaf_probe_bytes_);
      if (!leaf->is_readable()) co_return false;
      ByteSpan leaf_key(reinterpret_cast<const uint8_t*>(leaf->key_data()),
                        leaf->key_len);
      if (key_compare(leaf_key, start_key) >= 0) {
        out_leaf_fptr = fptr_;
        co_return true;
      }
      co_return false;
    }
    default: {
      co_await read_node_full(client);
      uint32_t total_slots = type_to_slot_count(type_);
      const DartSlotData* node =
          reinterpret_cast<const DartSlotData*>(client.local_buf());
      DartSlotData slots[256];
      for (uint32_t i = 0; i < total_slots; ++i) slots[i] = node[i];

      // Collect non-empty slots and sort by key_byte.
      int32_t order[256];
      int32_t n = 0;
      for (uint32_t i = 0; i < total_slots; ++i) {
        if (slots[i].node_type() != DartNodeType::None) {
          order[n++] = static_cast<int32_t>(i);
        }
      }
      for (int32_t i = 0; i < n - 1; ++i) {
        for (int32_t j = i + 1; j < n; ++j) {
          if (slots[order[j]].key_byte() < slots[order[i]].key_byte()) {
            int32_t tmp = order[i];
            order[i] = order[j];
            order[j] = tmp;
          }
        }
      }

      uint8_t start_key_byte = get_byte(start_key, now_pos_);
      for (int32_t i = 0; i < n; ++i) {
        int32_t idx = order[i];
        uint8_t kb = slots[idx].key_byte();
        if (kb < start_key_byte) continue;

        const DartSlotData child = slots[idx];
        DartNode next(tree_, child.node_type(), child.fptr(),
                      child_depth(now_pos_, child),
                      dart_leaf_probe_bytes(child));
        if (kb == start_key_byte) {
          bool ok = co_await next.scan_find_first(client, start_key, out_leaf_fptr);
          if (ok) co_return true;
        } else {
          // kb > start_key_byte: every key in this subtree is > start_key.
          bool ok = co_await next.find_leftmost_leaf(client, out_leaf_fptr);
          if (ok) co_return true;
        }
      }
      co_return false;
    }
  }
}

task<> DartNode::scan_collect(DartClient& client, ByteSpan start_key,
                              std::vector<KVPair>& result, size_t limit,
                              bool check_lower, bool validate_current,
                              bool* cached_start_stale) {
  auto navigation_observation=client.rdma_ctx()->scan_trace.enter(ScanPart::Navigation);
  if (limit == 0 || result.size() >= limit) co_return;

  switch (type_) {
    case DartNodeType::None:
      co_return;
    case DartNodeType::Leaf: {
      auto record_observation=client.rdma_ctx()->scan_trace.enter(ScanPart::Records);
      const DartLeafData* leaf =
          co_await read_leaf_record_at(client, fptr_, leaf_probe_bytes_);
      if (!leaf->is_readable()) co_return;
      ByteSpan leaf_key(reinterpret_cast<const uint8_t*>(leaf->key_data()),
                        leaf->key_len);
      if (key_compare(leaf_key, start_key) >= 0) {
        { auto output_observation=client.rdma_ctx()->scan_trace.enter(ScanPart::Output); result.emplace_back(KVSlice(
            Slice(leaf->key_data(), leaf->key_len),
            Slice(leaf->value_data(), leaf->value_len))); }
      }
      co_return;
    }
    default: {
      if (validate_current) {
        if (!(co_await read_cached_node_full(client))) {
          if (cached_start_stale != nullptr) *cached_start_stale = true;
          co_return;
        }
      } else {
        co_await read_node_full(client);
      }
      uint32_t total_slots = type_to_slot_count(type_);
      // Snapshot the node into a stack buffer: recursive scan_collect will
      // overwrite client.local_buf() when it reads child leaves/nodes, so we
      // must not hold a pointer into the staging buffer across co_await.
      alignas(64) char node_copy[2048];
      {auto copy_observation=client.rdma_ctx()->scan_trace.event(ScanPart::NodeCopy);
       std::memcpy(node_copy, client.local_buf(), type_to_slot_bytes(type_));}
      const DartSlotData* node =
          reinterpret_cast<const DartSlotData*>(node_copy);

      auto slots_observation=client.rdma_ctx()->scan_trace.event(ScanPart::SlotSelect);
      std::array<uint32_t, 256> order{};
      uint32_t used_slots = 0;
      for (uint32_t i = 0; i < total_slots; ++i) {
        if (node[i].node_type() != DartNodeType::None) {
          order[used_slots++] = i;
        }
      }
      std::sort(order.begin(), order.begin() + used_slots,
                [&](uint32_t lhs, uint32_t rhs) {
                  uint8_t l = node[lhs].key_byte();
                  uint8_t r = node[rhs].key_byte();
                  if (l != r) return l < r;
                  return lhs < rhs;
                });

      const uint8_t start_key_byte =
          check_lower ? get_byte(start_key, now_pos_) : 0;
      std::vector<DartScanLeafRef> pending_leaves;
      pending_leaves.reserve(std::min<uint32_t>(used_slots, 99));
      for (uint32_t order_idx = 0; order_idx < used_slots; ++order_idx) {
        const uint32_t i = order[order_idx];
        const auto nt = node[i].node_type();
        if (nt == DartNodeType::None) continue;
        if (result.size() >= limit) co_return;

        const uint8_t kb = node[i].key_byte();
        if (check_lower && kb < start_key_byte) continue;

        bool child_check_lower = check_lower && kb == start_key_byte;
        if (nt == DartNodeType::Leaf) {
          if (child_check_lower) {
            const uint64_t child_slot_fptr =
                dart_node_slots_fptr(fptr_) +
                static_cast<uint64_t>(i) * sizeof(DartSlotData);
            tree_->record_index_cache(
                start_key, nt, node[i].fptr(), capped_routing_len(start_key),
                child_slot_fptr, node[i], type_, fptr_);
          }
          pending_leaves.push_back(
              DartScanLeafRef{node[i].fptr(), dart_leaf_probe_bytes(node[i])});
          if (pending_leaves.size() == 99) {
            co_await append_leaf_batch(tree_, client, start_key, result, limit,
                                       pending_leaves);
          }
          continue;
        }
        co_await append_leaf_batch(tree_, client, start_key, result, limit,
                                   pending_leaves);
        if (result.size() >= limit) co_return;
        DartNode next(tree_, nt, node[i].fptr(),
                      child_depth(now_pos_, node[i]),
                      dart_leaf_probe_bytes(node[i]));
        if (child_check_lower && node[i].length() > 1) {
          auto representative_observation=client.rdma_ctx()->representative_scope();
          // A DART slot stores only the first routing byte plus the compressed
          // edge length.  Comparing the first byte and then jumping directly
          // to the child depth is sufficient for point lookup (the final leaf
          // verifies the full key), but not for a lower-bound scan: the hidden
          // bytes may place the entire subtree before or after start_key.
          // Recover those immutable edge bytes from one representative leaf.
          uint64_t representative_fptr = 0;
          uint32_t representative_probe_bytes = 0;
          if (co_await next.find_leftmost_leaf(
                  client, representative_fptr,
                  &representative_probe_bytes)) {
            tree_->record_scan_representative_leaf();
            const DartLeafData* representative =
                co_await read_leaf_record_at(client, representative_fptr,
                                             representative_probe_bytes);
            if (representative->is_readable()) {
              const ByteSpan representative_key(
                  reinterpret_cast<const uint8_t*>(
                      representative->key_data()),
                  representative->key_len);
              auto path_observation=client.rdma_ctx()->scan_trace.event(ScanPart::PathCompare);
              int edge_relation = 0;
              for (uint32_t depth = now_pos_ + 1;
                   depth < next.now_pos(); ++depth) {
                const uint8_t edge_byte = get_byte(representative_key, depth);
                const uint8_t lower_byte = get_byte(start_key, depth);
                if (edge_byte == lower_byte) continue;
                edge_relation = edge_byte < lower_byte ? -1 : 1;
                break;
              }
              if (edge_relation < 0) continue;
              if (edge_relation > 0) child_check_lower = false;
            }
          }
        }
        if (child_check_lower) {
          const uint64_t child_slot_fptr =
              dart_node_slots_fptr(fptr_) +
              static_cast<uint64_t>(i) * sizeof(DartSlotData);
          tree_->record_index_cache(start_key, nt, node[i].fptr(),
                                    next.now_pos(), child_slot_fptr, node[i],
                                    type_, fptr_);
        }
        co_await next.scan_collect(client, start_key, result, limit,
                                   child_check_lower);
      }
      co_await append_leaf_batch(tree_, client, start_key, result, limit,
                                 pending_leaves);
      co_return;
    }
  }
}

task<bool> DartNode::matches_scan_prefix(DartClient& client, ByteSpan key) {
  auto representative_observation=client.rdma_ctx()->representative_scope();
  if (type_ == DartNodeType::None || type_ == DartNodeType::Leaf)
    co_return false;
  if (!(co_await is_internal_node_readable(client))) co_return false;
  if (now_pos_ == 0) co_return true;
  uint64_t representative_fptr=0;
  uint32_t probe_bytes=0;
  if (!(co_await find_leftmost_leaf(client,representative_fptr,&probe_bytes)))
    co_return false;
  const auto* leaf=co_await read_leaf_record_at(client,representative_fptr,probe_bytes);
  if (!leaf->is_readable()) co_return false;
  const ByteSpan representative(
      reinterpret_cast<const uint8_t*>(leaf->key_data()),leaf->key_len);
  auto path_observation=client.rdma_ctx()->scan_trace.event(ScanPart::PathCompare);
  co_return dart_routing_prefix_equal(key,representative,now_pos_);
}

task<bool> DartNode::insert(DartClient& client, ByteSpan key, ByteSpan value,
                            uint64_t parent_slot_fptr) {
  co_return co_await insert_impl(client, key, value, parent_slot_fptr,
                                 false, DartNodeType::None, 0);
}

task<bool> DartNode::insert_impl(DartClient& client, ByteSpan key,
                                 ByteSpan value, uint64_t parent_slot_fptr,
                                 bool from_cached_path,
                                 DartNodeType parent_node_type,
                                 uint64_t parent_node_fptr) {
  DartNode current = *this;
  uint64_t current_parent_slot_fptr = parent_slot_fptr;
  DartNodeType current_parent_node_type = parent_node_type;
  uint64_t current_parent_node_fptr = parent_node_fptr;
  uint64_t current_parent_node_parent_slot_fptr = kNoParentSlotFptr;
  uint32_t current_parent_node_depth = 0;
  set_insert_fail_reason("retry_exhausted");

  while (true) {
    switch (current.type_) {
      case DartNodeType::None:
        set_insert_fail_reason("current_none");
        co_return false;
      case DartNodeType::Leaf: {
      // This path is only valid when the leaf already holds the same key
      // (e.g. a single-leaf tree or an express node pointing to a leaf).
      // Read the old leaf, verify the key, and publish an out-of-place value.
      DartLeafData* leaf =
          co_await read_leaf_record_at(client, current.fptr_,
                                       current.leaf_probe_bytes_);
      if (!leaf->is_readable()) {
        set_insert_fail_reason("direct_leaf_stale");
        co_return false;
      }
      ByteSpan leaf_key(reinterpret_cast<const uint8_t*>(leaf->key_data()),
                        leaf->key_len);
      if (!key_equal(key, leaf_key)) {
        // Mismatched key on a direct leaf insert: this is not a normal ART
        // growth case.  Let the caller retry from the root.
        set_insert_fail_reason("leaf_mismatch");
        co_return false;
      }
      if (current_parent_slot_fptr == kNoParentSlotFptr) {
        set_insert_fail_reason("leaf_without_parent");
        co_return false;
      }
      co_await client.rdma_ctx()->read(current_parent_slot_fptr,
                                       client.local_buf(), 8,
                                       DartRdmaPurpose::ParentSlot);
      DartSlotData expected_slot;
      expected_slot.set_raw(
          *reinterpret_cast<const uint64_t*>(client.local_buf()));
      if (expected_slot.node_type() != DartNodeType::Leaf ||
          expected_slot.fptr() != current.fptr_) {
        set_insert_fail_reason("leaf_parent_raced");
        co_return false;
      }
      const RebasedLeafPublishResult publish =
          co_await replace_leaf_record_rebased(
              client, *current.tree_, current_parent_slot_fptr,
              expected_slot, key, value, current_parent_node_type,
              current_parent_node_fptr);
      const bool replaced =
          publish.status == RebasedLeafPublishStatus::Updated;
      if (replaced) {
        current.tree_->record_index_cache(
            key, DartNodeType::Leaf, publish.published_slot.fptr(),
            capped_routing_len(key), current_parent_slot_fptr,
            publish.published_slot, current_parent_node_type,
            current_parent_node_fptr);
      }
      if (!replaced) {
        set_insert_fail_reason("rebase_replace_direct_leaf",
                               DartInsertRetryScope::CachedAncestor);
      }
      co_return replaced;
      }
      default: {
      uint32_t bucket_ind = 0;
      co_await current.read_bucket(client, get_byte(key, current.now_pos_),
                                   bucket_ind);
      DartSlotData slot;
      uint32_t slot_num = 0, none_idx = 0;
      auto r = current.search_local(client, key, slot, slot_num, none_idx);
      if (r == SearchLocalResult::NotFoundWithNone) {
        const auto* initial_bucket =
            reinterpret_cast<const DartSlotData*>(client.local_buf());
        const DartSlotData initial_old_slot = initial_bucket[none_idx];
        if (initial_old_slot.is_frozen()) {
          set_insert_fail_reason("none_slot_frozen",
                                 DartInsertRetryScope::CachedAncestor);
          co_return false;
        }
        uint64_t leaf_fptr = 0;
        if (!client.malloc_remote(
                static_cast<uint32_t>(sizeof(DartLeafData) + key.size() +
                                      value.size()),
                leaf_fptr, DartRemoteAllocKind::LeafRecord)) {
          set_insert_fail_reason("alloc_leaf_none_slot");
          co_return false;
        }
        const uint64_t initial_slot_fptr =
            dart_node_slots_fptr(current.fptr_) +
            static_cast<uint64_t>(bucket_ind) *
                current.tree_->hash_bucket_size() +
            static_cast<uint64_t>(none_idx) * sizeof(DartSlotData);
        DartLeafData* leaf =
            reinterpret_cast<DartLeafData*>(client.local_buf());
        leaf->set_owner(initial_slot_fptr);
        leaf->set_key(reinterpret_cast<const char*>(key.data()),
                      static_cast<uint32_t>(key.size()));
        leaf->set_value(reinterpret_cast<const char*>(value.data()),
                        static_cast<uint32_t>(value.size()));
        co_await write_at_fptr(
            client, leaf_fptr,
            static_cast<uint32_t>(sizeof(DartLeafData) + key.size() +
                                  value.size()),
            DartRdmaPurpose::RecordPublish);

        // Entry-freeze closes every old-node slot before grow takes its
        // replacement snapshot. An ordinary insert can therefore publish
        // directly through this slot: if its CAS wins, grow later freezes and
        // copies the new leaf; if freeze wins, cas_slot() rejects the frozen
        // compare value and the caller retries from a live ancestor.
        if (current.tree_->slot_mutation_cas_enabled()) {
          DartSlotData new_slot = initial_old_slot;
          new_slot.set_node_type(DartNodeType::Leaf);
          new_slot.set_fptr(leaf_fptr);
          new_slot.set_key_byte(get_byte(key, current.now_pos_));
          new_slot.set_length(leaf_slot_length(key, value));
          new_slot.set_version(0);

          const bool ok = co_await current.cas_slot(
              client, initial_slot_fptr, initial_old_slot, new_slot);
          if (!ok) {
            set_insert_fail_reason("cas_none_slot_lock_free",
                                   DartInsertRetryScope::CachedAncestor);
            co_return false;
          }
          current.tree_->record_index_cache(
              key, DartNodeType::Leaf, leaf_fptr, capped_routing_len(key),
              initial_slot_fptr, new_slot, current.type_, current.fptr_);
          co_return true;
        }

        // The compatibility slot-mutation baseline keeps its node liveness
        // lock and post-lock bucket revalidation, independently of which grow
        // protocol is selected.
        NodeMutationGuard parent_mutation;
        NodeMutationGuard mutation;
        uint64_t observed_state = DartInternalHeader::kLive;
        if (!(co_await lock_current_node_for_mutation(
                client, *current.tree_, current_parent_slot_fptr,
                current.type_, current.fptr_, mutation,
                /*validate_parent_slot=*/false, &observed_state))) {
          set_insert_fail_reason("lock_none_slot_parent",
                                 mutation_lock_retry_scope(observed_state));
          co_return false;
        }

        co_await current.read_bucket(client, get_byte(key, current.now_pos_),
                                     bucket_ind);
        DartSlotData* bucket =
            reinterpret_cast<DartSlotData*>(client.local_buf());
        DartSlotData post_lock_slot;
        uint32_t post_lock_slot_num = 0;
        uint32_t post_lock_none_idx = 0;
        const auto post_lock_result = current.search_local(
            client, key, post_lock_slot, post_lock_slot_num,
            post_lock_none_idx);
        if (post_lock_result != SearchLocalResult::NotFoundWithNone) {
          co_await release_grow_guards(client, mutation, parent_mutation);
          set_insert_fail_reason("none_slot_raced",
                                 DartInsertRetryScope::CachedAncestor);
          co_return false;
        }
        none_idx = post_lock_none_idx;
        DartSlotData old_slot = bucket[none_idx];

        uint64_t slot_fptr =
            dart_node_slots_fptr(current.fptr_) +
            static_cast<uint64_t>(bucket_ind) *
                current.tree_->hash_bucket_size() +
            static_cast<uint64_t>(none_idx) * sizeof(DartSlotData);

        if (slot_fptr != initial_slot_fptr) {
          co_await bind_unpublished_leaf(client, leaf_fptr, slot_fptr);
        }

        DartSlotData new_slot;
        new_slot.set_raw(old_slot.raw());
        new_slot.set_node_type(DartNodeType::Leaf);
        new_slot.set_fptr(leaf_fptr);
        new_slot.set_key_byte(get_byte(key, current.now_pos_));
        new_slot.set_length(leaf_slot_length(key, value));
        new_slot.set_version(0);

        bool ok =
            co_await current.cas_slot(client, slot_fptr, old_slot, new_slot);
        co_await release_grow_guards(client, mutation, parent_mutation);
        if (!ok) {
          set_insert_fail_reason("cas_none_slot",
                                 DartInsertRetryScope::CachedAncestor);
          co_return false;
        }

        current.tree_->record_index_cache(
            key, DartNodeType::Leaf, leaf_fptr, capped_routing_len(key),
            slot_fptr, new_slot, current.type_, current.fptr_);

        co_return true;
      }
      if (r == SearchLocalResult::NotFoundWithFull) {
        if (current_parent_node_type == DartNodeType::None) {
          set_insert_fail_reason("cached_start_grow_requires_ancestor",
                                 DartInsertRetryScope::CachedAncestor);
          co_return false;
        }
        if (current_parent_slot_fptr == kNoParentSlotFptr) {
          set_insert_fail_reason("full_without_parent");
          co_return false;
        }
        DartNodeType next_type;
        switch (current.type_) {
          case DartNodeType::Node4:  next_type = DartNodeType::Node8; break;
          case DartNodeType::Node8:  next_type = DartNodeType::Node16; break;
          case DartNodeType::Node16: next_type = DartNodeType::Node32; break;
          case DartNodeType::Node32: next_type = DartNodeType::Node64; break;
          case DartNodeType::Node64: next_type = DartNodeType::Node128; break;
          case DartNodeType::Node128:next_type = DartNodeType::Node256; break;
          default:
            set_insert_fail_reason("full_invalid_next_type");
            co_return false;
        }
        if (from_cached_path) {
          current.tree_->record_cached_start_grow_attempt();
        }
        current.tree_->record_grow_attempt(current.type_);
        const DartRdmaStats grow_rdma_before = client.rdma_ctx()->stats();
        DartGrowAttemptScope grow_scope(*current.tree_, current.type_,
                                        grow_rdma_before);

        NodeMutationGuard parent_mutation;
        NodeMutationGuard mutation;
        const NodeAndParentLockResult lock_result =
            co_await lock_node_and_parent_for_mutation(
                client, *current.tree_, current_parent_slot_fptr,
                current.type_, current.fptr_, current_parent_node_type,
                current_parent_node_fptr,
                current_parent_node_parent_slot_fptr, mutation,
                parent_mutation);
        if (lock_result != NodeAndParentLockResult::Acquired) {
          const bool stale_relation =
              lock_result == NodeAndParentLockResult::StaleParent ||
              lock_result == NodeAndParentLockResult::StaleChild;
          current.tree_->record_grow_failure(
              current.type_, stale_relation ? DartGrowFailureReason::Stale
                                             : DartGrowFailureReason::Contention);
          set_insert_fail_reason(
              stale_relation ? "stale_grow_ancestry" : "lock_grow_parent",
              stale_relation ? DartInsertRetryScope::CachedAncestor
                             : DartInsertRetryScope::CachedStart);
          co_return false;
        }
        bool entry_slots_frozen = false;
        if (current.tree_->grow_entry_freeze_enabled()) {
          if (!(co_await set_node_slots_frozen(
                  client, *current.tree_, current.type_, current.fptr_,
                  /*frozen=*/true))) {
            // Best-effort rollback keeps a partially frozen but still
            // reachable old node from becoming permanently unwritable.
            (void)co_await set_node_slots_frozen(
                client, *current.tree_, current.type_, current.fptr_,
                /*frozen=*/false);
            current.tree_->record_grow_failure(
                current.type_, DartGrowFailureReason::Contention);
            co_await release_grow_guards(client, mutation, parent_mutation);
            set_insert_fail_reason("freeze_grow_node",
                                   DartInsertRetryScope::CachedStart);
            co_return false;
          }
          entry_slots_frozen = true;
        }
        // The pre-freeze image is not a stable replacement source. Read all
        // slots only after every old-node CAS location is frozen.
        co_await current.read_node_full(client);
        uint32_t old_slot_bytes = type_to_slot_bytes(current.type_);
        uint32_t new_size = type_to_size(next_type);
        uint32_t new_slot_count = type_to_slot_count(next_type);
        uint32_t new_bucket_num =
            bucket_count(next_type, current.tree_->hash_bucket_size());
        uint32_t slots_per_bucket =
            current.tree_->hash_bucket_size() / sizeof(DartSlotData);
        alignas(64) char old_slots[2048];
        std::memcpy(old_slots, client.local_buf(), old_slot_bytes);
        DartSlotData redistributed[256];
        uint32_t bucket_fill[256];
        for (uint32_t i = 0; i < new_slot_count; ++i) redistributed[i].clear();
        for (uint32_t i = 0; i < new_bucket_num; ++i) bucket_fill[i] = 0;
        const auto* old_node =
            reinterpret_cast<const DartSlotData*>(old_slots);
        uint32_t old_slot_count = type_to_slot_count(current.type_);
        for (uint32_t i = 0; i < old_slot_count; ++i) {
          if (old_node[i].node_type() == DartNodeType::None) continue;
          uint32_t dst = 0;
          if (uses_direct_slots(next_type)) {
            dst = static_cast<uint32_t>(old_node[i].key_byte());
            if (redistributed[dst].node_type() != DartNodeType::None) {
              current.tree_->record_grow_failure(
                  current.type_, DartGrowFailureReason::Redistribution);
              if (entry_slots_frozen) {
                (void)co_await set_node_slots_frozen(
                    client, *current.tree_, current.type_, current.fptr_,
                    /*frozen=*/false);
              }
              co_await release_grow_guards(client, mutation, parent_mutation);
              set_insert_fail_reason("grow_direct_slot_collision");
              co_return false;
            }
          } else {
            uint32_t bucket =
                static_cast<uint32_t>(old_node[i].key_byte()) % new_bucket_num;
            if (bucket_fill[bucket] >= slots_per_bucket) {
              current.tree_->record_grow_failure(
                  current.type_, DartGrowFailureReason::Redistribution);
              if (entry_slots_frozen) {
                (void)co_await set_node_slots_frozen(
                    client, *current.tree_, current.type_, current.fptr_,
                    /*frozen=*/false);
              }
              co_await release_grow_guards(client, mutation, parent_mutation);
              set_insert_fail_reason("grow_redistribute_overflow");
              co_return false;
            }
            dst = bucket * slots_per_bucket + bucket_fill[bucket]++;
          }
          redistributed[dst] = old_node[i];
          redistributed[dst].set_frozen(false);
        }
        uint64_t new_fptr = 0;
        if (!client.malloc_remote(new_size, new_fptr,
                                  DartRemoteAllocKind::InternalNode)) {
          current.tree_->record_grow_failure(
              current.type_, DartGrowFailureReason::Allocation);
          if (entry_slots_frozen) {
            (void)co_await set_node_slots_frozen(
                client, *current.tree_, current.type_, current.fptr_,
                /*frozen=*/false);
          }
          co_await release_grow_guards(client, mutation, parent_mutation);
          set_insert_fail_reason("alloc_grow_node");
          co_return false;
        }
        co_await write_internal_node(client, new_fptr, next_type,
                                     redistributed);

        DartSlotData new_parent_slot;
        new_parent_slot.set_raw(mutation.original.raw());
        new_parent_slot.set_node_type(next_type);
        new_parent_slot.set_fptr(new_fptr);
        new_parent_slot.set_version(0);
        bool upgraded =
            co_await publish_grown_node(client, mutation, new_parent_slot);
        if (!upgraded) {
          current.tree_->record_grow_failure(
              current.type_, DartGrowFailureReason::Publish);
          if (entry_slots_frozen) {
            (void)co_await set_node_slots_frozen(
                client, *current.tree_, current.type_, current.fptr_,
                /*frozen=*/false);
          }
          co_await release_grow_guards(client, mutation, parent_mutation);
          set_insert_fail_reason("cas_grow_parent",
                                 DartInsertRetryScope::CachedAncestor);
          co_return false;
        }
        if (!(co_await retire_grown_node(client, mutation))) {
          throw std::runtime_error(
              "DART failed to retire the replaced internal node");
        }
        const bool maintain_express =
            current.tree_->skip_table() &&
            current.tree_->skip_table_maintenance_enabled() &&
            source_style_express_prefix(current.now_pos_) >
                source_style_express_prefix(current_parent_node_depth);
        // The parent-slot publish and old-node retirement are complete. EST is
        // only a routing hint, so maintaining it while the parent remains
        // locked needlessly blocks independent splits below that parent.
        co_await release_grow_guards(client, mutation, parent_mutation);
        current.tree_->record_grow_success(current.type_, grow_rdma_before);
        grow_scope.finish(true);
        if (maintain_express) {
          // One express prefix identifies this node.  Replace that exact EST
          // entry instead of scanning and rewriting the whole table.
          co_await current.tree_->record_express(
              key, next_type, new_fptr, current.now_pos_, client);
        }
        current.tree_->record_index_cache(key, next_type, new_fptr,
                                          current.now_pos_,
                                          current_parent_slot_fptr,
                                          new_parent_slot,
                                          current_parent_node_type,
                                          current_parent_node_fptr);
        current = DartNode(current.tree_, next_type, new_fptr, current.now_pos_);
        continue;
      }
      if (r == SearchLocalResult::Found) {
        uint64_t child_slot_fptr =
            dart_node_slots_fptr(current.fptr_) +
            static_cast<uint64_t>(bucket_ind) *
                current.tree_->hash_bucket_size() +
            static_cast<uint32_t>(slot_num) * sizeof(DartSlotData);

        if (slot.node_type() == DartNodeType::Leaf) {
          const DartLeafData* leaf =
              co_await read_leaf_record_at(client, slot.fptr(),
                                           dart_leaf_probe_bytes(slot));
          if (!leaf->is_readable()) {
            set_insert_fail_reason("found_leaf_stale");
            co_return false;
          }
          ByteSpan real_key(
              reinterpret_cast<const uint8_t*>(leaf->key_data()),
              leaf->key_len);
          // Save real_key into a standalone buffer before read_bucket overwrites local_buf.
          std::vector<uint8_t> saved_real_key_vec(real_key.data(), real_key.data() + real_key.size());
          ByteSpan saved_real_key(saved_real_key_vec.data(), saved_real_key_vec.size());
          if (key_equal(key, saved_real_key)) {
            const RebasedLeafPublishResult publish =
                co_await replace_leaf_record_rebased(
                    client, *current.tree_, child_slot_fptr, slot, key, value,
                    current.type_, current.fptr_);
            const bool replaced =
                publish.status == RebasedLeafPublishStatus::Updated;
            if (replaced) {
              current.tree_->record_index_cache(
                  key, DartNodeType::Leaf, publish.published_slot.fptr(),
                  capped_routing_len(key), child_slot_fptr,
                  publish.published_slot, current.type_, current.fptr_);
            }
            if (!replaced) {
              set_insert_fail_reason("rebase_replace_leaf",
                                     DartInsertRetryScope::CachedAncestor);
            }
            co_return replaced;
          }

          // A cached internal-node hint can outlive the compressed edge that
          // originally led to that node.  In that case the full key may differ
          // before current.now_pos_: there is no valid split point below the
          // cached node.  Do not manufacture a branch from the equal suffix
          // (or from the shared terminal byte).  Invalidate the cached route
          // and let the retry descend through the live ancestor, where the
          // compressed edge can be split at the real first differing byte.
          const uint32_t full_shared =
              dart_routing_key_lcp(key, saved_real_key, 0);
          if (full_shared < current.now_pos_) {
            set_insert_fail_reason(
                "leaf_path_prefix_mismatch",
                from_cached_path ? DartInsertRetryScope::CachedAncestor
                                 : DartInsertRetryScope::Root);
            co_return false;
          }

          uint32_t shared =
              dart_routing_key_lcp(key, saved_real_key, current.now_pos_);
          uint32_t same_pos = current.now_pos_ + shared;
          uint32_t diff_pos = same_pos;

          if (shared == 0) {
            set_insert_fail_reason("split_shared_zero");
            co_return false;
          }

          uint8_t real_byte = get_byte(saved_real_key, diff_pos);
          uint8_t try_byte = get_byte(key, diff_pos);
          // Leaf-slot length is a record probe code, so the complete keys read
          // from the two records are the sole source of truth for the split.
          if (real_byte == try_byte) {
            char reason[768];
            std::snprintf(
                reason, sizeof(reason),
                "split_same_diff_byte depth=%u shared=%u diff=%u "
                "slot_len=%llu slot_key_byte=%u real_byte=%u try_byte=%u "
                "real_key='%.*s' try_key='%.*s'",
                current.now_pos_, shared, diff_pos,
                static_cast<unsigned long long>(slot.length()),
                static_cast<unsigned>(slot.key_byte()),
                static_cast<unsigned>(real_byte), static_cast<unsigned>(try_byte),
                static_cast<int>(saved_real_key.size()),
                reinterpret_cast<const char*>(saved_real_key.data()),
                static_cast<int>(key.size()),
                reinterpret_cast<const char*>(key.data()));
            set_insert_fail_reason(std::string(reason));
            co_return false;
          }
          const DartNodeType branch_type =
              current.tree_->initial_node_type();
          const uint32_t branch_size = type_to_size(branch_type);
          const uint32_t compressed_nodes = (shared + 0x3f - 1) / 0x3f;
          std::vector<uint64_t> branch_fptrs(compressed_nodes, 0);
          for (uint32_t i = 0; i < compressed_nodes; ++i) {
            if (!client.malloc_remote(branch_size, branch_fptrs[i],
                                      DartRemoteAllocKind::InternalNode)) {
              set_insert_fail_reason("alloc_split_node_chain");
              co_return false;
            }
          }

          uint32_t old_branch_slot_index = 0;
          uint32_t new_branch_slot_index = 0;
          if (!branch_pair_slot_indices(
                  branch_type, current.tree_->hash_bucket_size(), real_byte,
                  try_byte, old_branch_slot_index,
                  new_branch_slot_index)) {
            set_insert_fail_reason("place_split_leaf_pair");
            co_return false;
          }

          const uint64_t new_leaf_owner = dart_node_slot_fptr(
              branch_fptrs.back(), new_branch_slot_index);
          uint64_t new_leaf_fptr = 0;
          if (!(co_await allocate_and_write_leaf_record(
                  client, key, value, new_leaf_owner, new_leaf_fptr))) {
            set_insert_fail_reason("alloc_split_new_leaf");
            co_return false;
          }

          // The leaf write above reuses client.local_buf(). Build the branch
          // only after it completes, then publish the complete node in one RDMA
          // write without retaining a maximum-size coroutine-local array.
          std::memset(client.local_buf(), 0, branch_size);
          auto* branch_node =
              reinterpret_cast<DartSlotData*>(client.local_buf());
          DartSlotData old_branch_slot;
          old_branch_slot.set_node_type(DartNodeType::Leaf);
          old_branch_slot.set_key_byte(real_byte);
          old_branch_slot.set_fptr(slot.fptr());
          old_branch_slot.set_length(slot.length());
          old_branch_slot.set_version(0);
          branch_node[old_branch_slot_index] = old_branch_slot;

          DartSlotData new_branch_slot;
          new_branch_slot.set_node_type(DartNodeType::Leaf);
          new_branch_slot.set_key_byte(try_byte);
          new_branch_slot.set_fptr(new_leaf_fptr);
          new_branch_slot.set_length(leaf_slot_length(key, value));
          new_branch_slot.set_version(0);
          branch_node[new_branch_slot_index] = new_branch_slot;

          // The final node branches at the first differing routing byte.  One
          // parent edge can encode at most 63 bytes, so only very long common
          // prefixes need sparse one-child continuation nodes.
          co_await write_internal_node(client, branch_fptrs.back(),
                                       branch_type, branch_node);

          for (uint32_t rev = compressed_nodes - 1; rev > 0; --rev) {
            std::memset(client.local_buf(), 0, branch_size);
            DartSlotData* chain_node =
                reinterpret_cast<DartSlotData*>(client.local_buf());
            const uint32_t key_pos = current.now_pos_ + rev * 0x3f;
            const uint32_t edge_len =
                std::min<uint32_t>(0x3f, shared - rev * 0x3f);
            DartSlotData chain_slot;
            chain_slot.set_node_type(branch_type);
            chain_slot.set_key_byte(get_byte(key, key_pos));
            chain_slot.set_fptr(branch_fptrs[rev]);
            chain_slot.set_length(edge_len);
            chain_slot.set_version(0);
            uint32_t chain_slot_index = 0;
            if (!place_branch_slot(branch_type,
                                   current.tree_->hash_bucket_size(),
                                   chain_node, chain_slot,
                                   chain_slot_index)) {
              set_insert_fail_reason("place_split_chain_node");
              co_return false;
            }
            co_await write_internal_node(client, branch_fptrs[rev - 1],
                                         branch_type, chain_node);
          }

          const bool slot_cas_only =
              current.tree_->slot_mutation_cas_enabled();
          NodeMutationGuard parent_mutation;
          NodeMutationGuard mutation;
          DartSlotData old_slot = slot;
          if (!slot_cas_only) {
            uint64_t observed_state = DartInternalHeader::kLive;
            if (!(co_await lock_current_node_for_mutation(
                    client, *current.tree_, current_parent_slot_fptr,
                    current.type_, current.fptr_, mutation,
                    /*validate_parent_slot=*/false, &observed_state))) {
              set_insert_fail_reason(
                  "lock_split_parent",
                  mutation_lock_retry_scope(observed_state));
              co_return false;
            }
            co_await current.read_bucket(
                client, get_byte(key, current.now_pos_), bucket_ind);
            DartSlotData* bucket =
                reinterpret_cast<DartSlotData*>(client.local_buf());
            old_slot = bucket[slot_num];
          }
          bool rebased = false;
          bool rebase_aborted = false;
          bool ok = false;
          DartSlotData published_parent_slot;

          // A same-key cached overwrite may have replaced `slot` while this
          // split was building its private minimum-size branch chain. Both
          // operations publish through child_slot_fptr, so the split can
          // preserve the newer value by changing its unpublished old-key
          // branch to the newly observed leaf and retrying the parent-slot
          // CAS. This is a rebase, not a tree restart: all newly allocated
          // split nodes and the incoming key's leaf remain reusable.
          //
          // In entry-freeze mode this CAS is the only arbitration point with
          // grow and another split. Frozen slots cannot be replaced: a CAS
          // before freeze is included in the grow snapshot, while a CAS after
          // freeze fails. The legacy mode still holds the owner-node lock.
          // Exact overwrites remain optimistic in both modes, so bound the
          // rebase loop to avoid starving under a continuously updated key.
          constexpr uint32_t kMaxLeafSplitRebases = 16;
          for (uint32_t attempt = 0; attempt <= kMaxLeafSplitRebases;
               ++attempt) {
            if (old_slot.is_frozen() ||
                old_slot.node_type() != DartNodeType::Leaf ||
                old_slot.fptr() == 0) {
              rebase_aborted = true;
              break;
            }

            if (old_slot.raw() != slot.raw()) {
              current.tree_->record_leaf_split_rebase_attempt();
              const DartLeafData* latest_leaf = co_await read_leaf_record_at(
                  client, old_slot.fptr(), dart_leaf_probe_bytes(old_slot));
              const bool same_old_key =
                  latest_leaf->is_readable() &&
                  latest_leaf->key_len == saved_real_key.size() &&
                  std::memcmp(latest_leaf->key_data(), saved_real_key.data(),
                              saved_real_key.size()) == 0;
              if (!same_old_key) {
                rebase_aborted = true;
                break;
              }

              DartSlotData rebased_child = old_slot;
              rebased_child.set_key_byte(real_byte);
              rebased_child.set_version(0);
              *reinterpret_cast<DartSlotData*>(client.local_buf()) =
                  rebased_child;
              co_await client.rdma_ctx()->write(
                  dart_node_slot_fptr(branch_fptrs.back(),
                                      old_branch_slot_index),
                  client.local_buf(), sizeof(DartSlotData),
                  DartRdmaPurpose::InternalNode);
              rebased = true;
            }

            DartSlotData new_slot = old_slot;
            new_slot.set_node_type(branch_type);
            new_slot.set_fptr(branch_fptrs.front());
            new_slot.set_length(std::min<uint32_t>(0x3f, shared));
            new_slot.set_version(0);
            published_parent_slot = new_slot;

            uint64_t observed_raw = old_slot.raw();
            ok = co_await client.rdma_ctx()->cas(
                child_slot_fptr, observed_raw, new_slot.raw(),
                DartRdmaPurpose::RecordPublish);
            if (ok) break;
            old_slot.set_raw(observed_raw);
          }

          if (!ok && rebased) {
            rebase_aborted = true;
          }
          if (ok && rebased) {
            current.tree_->record_leaf_split_rebase_success();
          } else if (rebase_aborted) {
            current.tree_->record_leaf_split_rebase_abort();
          }
          co_await release_grow_guards(client, mutation, parent_mutation);
          if (!ok) {
            set_insert_fail_reason(rebase_aborted
                                       ? "split_rebase_aborted"
                                       : "cas_split_parent",
                                   DartInsertRetryScope::CachedAncestor);
          }
          if (ok) {
            current.tree_->record_leaf_collision_split();
            uint32_t new_depth =
                current.now_pos_ + std::min<uint32_t>(0x3f, shared);
            current.tree_->record_index_cache(
                key, branch_type, branch_fptrs.front(), new_depth,
                child_slot_fptr, published_parent_slot, current.type_,
                current.fptr_);
            if (new_depth >= DartTree::kSkipMinDepth) {
              if (source_style_express_prefix(new_depth) >
                  source_style_express_prefix(current.now_pos_)) {
                co_await current.tree_->record_express(
                    key, branch_type, branch_fptrs.front(), new_depth,
                    client);
              }
            }
          }
          co_return ok;
        }

        if (slot.length() > 1) {
          const uint32_t old_child_depth =
              current.now_pos_ + static_cast<uint32_t>(slot.length());
          DartNode old_child(current.tree_, slot.node_type(), slot.fptr(),
                             old_child_depth);
          uint64_t representative_leaf_fptr = 0;
          if (!(co_await old_child.find_leftmost_leaf(
                  client, representative_leaf_fptr))) {
            set_insert_fail_reason("compressed_edge_no_leaf");
            co_return false;
          }
          const DartLeafData* representative =
              co_await read_leaf_record_at(client, representative_leaf_fptr);
          std::vector<uint8_t> representative_key(
              reinterpret_cast<const uint8_t*>(representative->key_data()),
              reinterpret_cast<const uint8_t*>(representative->key_data()) +
                  representative->key_len);
          const ByteSpan representative_span(representative_key.data(),
                                             representative_key.size());
          const uint32_t shared = dart_routing_key_lcp(
              key, representative_span, current.now_pos_);

          if (shared < slot.length()) {
            if (shared == 0) {
              set_insert_fail_reason("compressed_edge_split_shared_zero");
              co_return false;
            }
            const uint32_t diff_pos = current.now_pos_ + shared;
            const uint8_t old_byte = get_byte(representative_span, diff_pos);
            const uint8_t new_byte = get_byte(key, diff_pos);
            if (old_byte == new_byte) {
              set_insert_fail_reason("compressed_edge_split_same_byte");
              co_return false;
            }

            const DartNodeType branch_type =
                current.tree_->initial_node_type();
            const uint32_t branch_size = type_to_size(branch_type);
            uint64_t branch_fptr = 0;
            if (!client.malloc_remote(branch_size, branch_fptr,
                                      DartRemoteAllocKind::InternalNode)) {
              set_insert_fail_reason("alloc_compressed_split_node");
              co_return false;
            }

            uint32_t old_branch_slot_index = 0;
            uint32_t new_branch_slot_index = 0;
            if (!branch_pair_slot_indices(
                    branch_type, current.tree_->hash_bucket_size(), old_byte,
                    new_byte, old_branch_slot_index,
                    new_branch_slot_index)) {
              set_insert_fail_reason("place_compressed_split_pair");
              co_return false;
            }

            uint64_t new_leaf_fptr = 0;
            if (!(co_await allocate_and_write_leaf_record(
                    client, key, value,
                    dart_node_slot_fptr(branch_fptr,
                                        new_branch_slot_index),
                    new_leaf_fptr))) {
              set_insert_fail_reason("alloc_compressed_split_leaf");
              co_return false;
            }

            std::memset(client.local_buf(), 0, branch_size);
            auto* branch =
                reinterpret_cast<DartSlotData*>(client.local_buf());
            DartSlotData old_branch_slot = slot;
            old_branch_slot.set_key_byte(old_byte);
            old_branch_slot.set_length(slot.length() - shared);
            old_branch_slot.set_version(0);
            branch[old_branch_slot_index] = old_branch_slot;
            DartSlotData new_branch_slot;
            new_branch_slot.set_node_type(DartNodeType::Leaf);
            new_branch_slot.set_key_byte(new_byte);
            new_branch_slot.set_fptr(new_leaf_fptr);
            new_branch_slot.set_length(leaf_slot_length(key, value));
            new_branch_slot.set_version(0);
            branch[new_branch_slot_index] = new_branch_slot;
            co_await write_internal_node(client, branch_fptr,
                                         branch_type, branch);

            const bool slot_cas_only =
                current.tree_->slot_mutation_cas_enabled();
            NodeMutationGuard parent_mutation;
            NodeMutationGuard mutation;
            DartSlotData old_slot = slot;
            if (!slot_cas_only) {
              uint64_t observed_state = DartInternalHeader::kLive;
              if (!(co_await lock_current_node_for_mutation(
                      client, *current.tree_, current_parent_slot_fptr,
                      current.type_, current.fptr_, mutation,
                      /*validate_parent_slot=*/false, &observed_state))) {
                set_insert_fail_reason(
                    "lock_compressed_split_parent",
                    mutation_lock_retry_scope(observed_state));
                co_return false;
              }
              co_await current.read_bucket(
                  client, get_byte(key, current.now_pos_), bucket_ind);
              auto* bucket =
                  reinterpret_cast<DartSlotData*>(client.local_buf());
              old_slot = bucket[slot_num];
              if (old_slot.raw() != slot.raw()) {
                co_await release_grow_guards(client, mutation,
                                             parent_mutation);
                set_insert_fail_reason(
                    "compressed_split_slot_raced",
                    DartInsertRetryScope::CachedAncestor);
                co_return false;
              }
            }

            DartSlotData replacement = slot;
            replacement.set_node_type(branch_type);
            replacement.set_fptr(branch_fptr);
            replacement.set_length(shared);
            replacement.set_version(0);
            const bool ok = co_await cas_slot(client, child_slot_fptr,
                                              old_slot, replacement);
            co_await release_grow_guards(client, mutation, parent_mutation);
            if (!ok) {
              set_insert_fail_reason("cas_compressed_split_parent",
                                     DartInsertRetryScope::CachedAncestor);
            } else {
              current.tree_->record_compressed_prefix_split();
              const uint32_t new_depth = current.now_pos_ + shared;
              if (source_style_express_prefix(new_depth) >
                  source_style_express_prefix(current.now_pos_)) {
                co_await current.tree_->record_express(
                    key, branch_type, branch_fptr, new_depth, client);
              }
            }
            co_return ok;
          }
        }

        const uint32_t next_depth = child_depth(current.now_pos_, slot);
        const uint32_t cache_depth =
            slot.node_type() == DartNodeType::Leaf
                ? capped_routing_len(key)
                : next_depth;
        current.tree_->record_index_cache(key, slot.node_type(), slot.fptr(),
                                          cache_depth, child_slot_fptr, slot,
                                          current.type_, current.fptr_);
        current_parent_node_type = current.type_;
        current_parent_node_fptr = current.fptr_;
        current_parent_node_parent_slot_fptr = current_parent_slot_fptr;
        current_parent_node_depth = current.now_pos_;
        current = DartNode(current.tree_, slot.node_type(), slot.fptr(),
                           next_depth, dart_leaf_probe_bytes(slot));
        current_parent_slot_fptr = child_slot_fptr;
        continue;
      }
      set_insert_fail_reason("search_local_unexpected");
      co_return false;
      }
    }
  }
}

task<bool> DartNode::update(DartClient& client, ByteSpan key, ByteSpan value,
                            uint64_t parent_slot_fptr) {
  DartNode current = *this;
  uint64_t current_parent_slot_fptr = parent_slot_fptr;
  DartNodeType current_parent_node_type = DartNodeType::None;
  uint64_t current_parent_node_fptr = 0;
  while (true) {
    switch (current.type_) {
      case DartNodeType::None:
        co_return false;
      case DartNodeType::Leaf: {
      DartLeafData* leaf =
          co_await read_leaf_record_at(client, current.fptr_,
                                       current.leaf_probe_bytes_);
      if (!leaf->is_readable() || leaf->key_len != key.size() ||
          std::memcmp(leaf->key_data(), key.data(), key.size()) != 0) {
        co_return false;
      }
      if (current_parent_slot_fptr == kNoParentSlotFptr) co_return false;
      co_await client.rdma_ctx()->read(current_parent_slot_fptr,
                                       client.local_buf(), 8,
                                       DartRdmaPurpose::ParentSlot);
      DartSlotData expected_slot;
      expected_slot.set_raw(
          *reinterpret_cast<const uint64_t*>(client.local_buf()));
      if (expected_slot.node_type() != DartNodeType::Leaf ||
          expected_slot.fptr() != current.fptr_) {
        co_return false;
      }
      const RebasedLeafPublishResult publish =
          co_await replace_leaf_record_rebased(
              client, *current.tree_, current_parent_slot_fptr,
              expected_slot, key, value, current_parent_node_type,
              current_parent_node_fptr);
      const bool replaced =
          publish.status == RebasedLeafPublishStatus::Updated;
      if (replaced) {
        current.tree_->record_index_cache(
            key, DartNodeType::Leaf, publish.published_slot.fptr(),
            capped_routing_len(key), current_parent_slot_fptr,
            publish.published_slot, current_parent_node_type,
            current_parent_node_fptr);
      }
      co_return replaced;
      }
      default: {
      uint32_t bucket_ind = 0;
      co_await current.read_bucket(client, get_byte(key, current.now_pos_),
                                   bucket_ind);
      DartSlotData slot;
      uint32_t slot_num = 0, none_idx = 0;
      auto r = current.search_local(client, key, slot, slot_num, none_idx);
      if (r != SearchLocalResult::Found) co_return false;

      uint64_t child_slot_fptr =
          dart_node_slots_fptr(current.fptr_) +
          static_cast<uint64_t>(bucket_ind) *
              current.tree_->hash_bucket_size() +
          static_cast<uint32_t>(slot_num) * sizeof(DartSlotData);
      (void)child_slot_fptr;

      if (slot.node_type() == DartNodeType::Leaf) {
        const DartLeafData* leaf =
            co_await read_leaf_record_at(client, slot.fptr(),
                                         dart_leaf_probe_bytes(slot));
        if (!leaf->is_readable() || leaf->key_len != key.size() ||
            std::memcmp(leaf->key_data(), key.data(), key.size()) != 0) {
          co_return false;
        }
        const RebasedLeafPublishResult publish =
            co_await replace_leaf_record_rebased(
                client, *current.tree_, child_slot_fptr, slot, key, value,
                current.type_, current.fptr_);
        const bool replaced =
            publish.status == RebasedLeafPublishStatus::Updated;
        if (replaced) {
          current.tree_->record_index_cache(
              key, DartNodeType::Leaf, publish.published_slot.fptr(),
              capped_routing_len(key), child_slot_fptr,
              publish.published_slot, current.type_, current.fptr_);
        }
        co_return replaced;
      }

      const uint32_t next_depth = child_depth(current.now_pos_, slot);
      const uint32_t cache_depth =
          slot.node_type() == DartNodeType::Leaf
              ? capped_routing_len(key)
              : next_depth;
      current.tree_->record_index_cache(key, slot.node_type(), slot.fptr(),
                                        cache_depth, child_slot_fptr, slot,
                                        current.type_, current.fptr_);
      current_parent_node_type = current.type_;
      current_parent_node_fptr = current.fptr_;
      current = DartNode(current.tree_, slot.node_type(), slot.fptr(),
                         next_depth, dart_leaf_probe_bytes(slot));
      current_parent_slot_fptr = child_slot_fptr;
      continue;
      }
    }
  }
}

// ---------------------------------------------------------------------------
// DartTree
// ---------------------------------------------------------------------------

DartTree::DartTree(DartRdmaCtx* rdma_ctx, uint64_t root_fptr,
                   uint64_t alloc_start_fptr, uint64_t alloc_end_fptr,
                   uint32_t hash_bucket_size,
                   DartNodeType initial_node_type)
    : rdma_ctx_(rdma_ctx),
      root_fptr_(root_fptr),
      alloc_start_fptr_(alloc_start_fptr),
      hash_bucket_size_(hash_bucket_size),
      initial_node_type_(initial_node_type) {
  (void)alloc_end_fptr;
  if (initial_node_type_ != DartNodeType::Node4 &&
      initial_node_type_ != DartNodeType::Node8 &&
      initial_node_type_ != DartNodeType::Node16 &&
      initial_node_type_ != DartNodeType::Node32 &&
      initial_node_type_ != DartNodeType::Node64 &&
      initial_node_type_ != DartNodeType::Node128 &&
      initial_node_type_ != DartNodeType::Node256) {
    throw std::invalid_argument("invalid DART initial internal-node type");
  }
  if (rdma_ctx_) {
    rdma_ctx_->set_alloc_start_offset(alloc_start_fptr_);
  }
}

namespace {
size_t dart_grow_transition_index(DartNodeType from) {
  switch (from) {
    case DartNodeType::Node4: return 0;
    case DartNodeType::Node8: return 1;
    case DartNodeType::Node16: return 2;
    case DartNodeType::Node32: return 3;
    case DartNodeType::Node64: return 4;
    case DartNodeType::Node128: return 5;
    default: return 6;
  }
}

size_t dart_grow_latency_bucket(uint64_t latency_ns) noexcept {
  if (latency_ns < 64) return static_cast<size_t>(latency_ns);
  const unsigned octave = std::bit_width(latency_ns) - 1;
  const uint64_t base = uint64_t{1} << octave;
  const uint64_t sub = ((latency_ns - base) * 8) / base;
  return std::min<size_t>(64 + static_cast<size_t>(octave - 6) * 8 +
                             static_cast<size_t>(std::min<uint64_t>(sub, 7)),
                         kDartGrowLatencyBucketCount - 1);
}
}  // namespace

void DartTree::record_grow_attempt(DartNodeType from) noexcept {
  const size_t index = dart_grow_transition_index(from);
  if (index < stats_.grow_attempts.size()) ++stats_.grow_attempts[index];
}

void DartTree::record_grow_success(DartNodeType from,
                                   const DartRdmaStats& before) noexcept {
  const size_t index = dart_grow_transition_index(from);
  if (index < stats_.grow_successes.size()) ++stats_.grow_successes[index];
  const DartRdmaStats after = rdma_ctx_->stats();
  stats_.grow_rdma_reads += after.read_ops - before.read_ops;
  stats_.grow_rdma_read_bytes += after.read_bytes - before.read_bytes;
  stats_.grow_rdma_writes += after.write_ops - before.write_ops;
  stats_.grow_rdma_write_bytes += after.write_bytes - before.write_bytes;
  stats_.grow_rdma_cas += after.cas_ops - before.cas_ops;
}

void DartTree::record_grow_attempt_result(
    DartNodeType from, const DartRdmaStats& before, bool success,
    uint64_t latency_ns) noexcept {
  const size_t index = dart_grow_transition_index(from);
  if (index >= kDartGrowTransitionCount) return;
  const DartRdmaStats after = rdma_ctx_->stats();
  stats_.grow_attempt_rdma_reads[index] += after.read_ops - before.read_ops;
  stats_.grow_attempt_rdma_read_bytes[index] +=
      after.read_bytes - before.read_bytes;
  stats_.grow_attempt_rdma_writes[index] += after.write_ops - before.write_ops;
  stats_.grow_attempt_rdma_write_bytes[index] +=
      after.write_bytes - before.write_bytes;
  stats_.grow_attempt_rdma_cas[index] += after.cas_ops - before.cas_ops;
  stats_.grow_attempt_rdma_cas_fail[index] +=
      after.cas_fail - before.cas_fail;
  if (grow_latency_stats_ && latency_ns != 0) {
    const size_t bucket = dart_grow_latency_bucket(latency_ns);
    auto& histogram = success ? stats_.grow_success_latency_hist[index]
                              : stats_.grow_failure_latency_hist[index];
    ++histogram[bucket];
  }
}

void DartTree::record_grow_failure(DartNodeType from,
                                   DartGrowFailureReason reason) noexcept {
  const size_t index = dart_grow_transition_index(from);
  if (index >= kDartGrowTransitionCount) return;
  switch (reason) {
    case DartGrowFailureReason::Contention:
      ++stats_.grow_lock_contentions[index];
      break;
    case DartGrowFailureReason::Stale:
      ++stats_.grow_stale_retries[index];
      break;
    case DartGrowFailureReason::Publish:
      ++stats_.grow_publish_failures[index];
      break;
    case DartGrowFailureReason::Allocation:
      ++stats_.grow_allocation_failures[index];
      break;
    case DartGrowFailureReason::Redistribution:
      ++stats_.grow_redistribution_failures[index];
      break;
  }
}

void DartTree::clear_index_cache() noexcept {
  if (index_cache_) index_cache_->clear();
}

void DartTree::record_index_cache(ByteSpan key, DartNodeType type, uint64_t fptr,
                                  uint32_t depth, uint64_t parent_slot_fptr,
                                  DartSlotData parent_slot,
                                  DartNodeType owner_node_type,
                                  uint64_t owner_node_fptr) noexcept {
  if (!index_cache_ || !index_cache_->enabled()) return;
  if (type == DartNodeType::None) return;
  if (!index_cache_->accepts(type)) return;
  if (parent_slot_fptr == kNoParentSlotFptr) return;
  if (parent_slot.node_type() != type || parent_slot.fptr() != fptr) return;
  const uint64_t prefix_len =
      std::min<uint64_t>(static_cast<uint64_t>(depth),
                         dart_routing_key_len(key));
  if (prefix_len < kIndexCacheMinDepth ||
      prefix_len > std::numeric_limits<uint8_t>::max()) {
    return;
  }
  DartSlotData owner_node;
  if (owner_node_type != DartNodeType::None &&
      owner_node_type != DartNodeType::Leaf &&
      (owner_node_fptr != 0 ||
       is_root_node(owner_node_type, owner_node_fptr))) {
    owner_node.set_node_type(owner_node_type);
    owner_node.set_fptr(owner_node_fptr);
  }
  rdma_ctx_->perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return index_cache_->record(key, static_cast<uint32_t>(prefix_len), parent_slot_fptr,
                       parent_slot, owner_node); });
  ++stats_.index_cache_records;
}

task<DartExactSlotUpdateResult> DartTree::try_update_cached_slot(
    DartClient& client, ByteSpan key, ByteSpan value) {
  if (!index_cache_ || !index_cache_->enabled() ||
      index_cache_->exact_capacity_bytes() == 0) {
    co_return DartExactSlotUpdateResult::Miss;
  }

  ++stats_.exact_slot_probes;
  DartIndexCacheRecord record;
  DartIndexCacheLookupMetrics lookup_metrics;
  const auto cache_begin = false /* legacy timer replaced by perf */
                               ? std::chrono::steady_clock::now()
                               : std::chrono::steady_clock::time_point{};
  const bool cache_found =
      rdma_ctx_->perf.Measure(dmindex::perf::Metric::CacheExactLookup, [&]() -> decltype(auto) { return index_cache_->find_exact_slot(key, record, &lookup_metrics); });
  const auto cache_end = false /* legacy timer replaced by perf */ ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
  stats_.exact_slot_cache_prefix_hashes += lookup_metrics.prefix_hashes;
  stats_.exact_slot_cache_direct_slot_checks +=
      lookup_metrics.direct_slot_checks;
  if (false /* legacy timer replaced by perf */) {
    const uint64_t elapsed_ns = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            cache_end - cache_begin)
            .count());
    ++stats_.exact_slot_lookup_calls;
    stats_.exact_slot_lookup_ns += elapsed_ns;
    if (cache_found)
      stats_.exact_slot_hit_lookup_ns += elapsed_ns;
    else
      stats_.exact_slot_miss_lookup_ns += elapsed_ns;
  }
  if (!cache_found) {
    ++stats_.exact_slot_misses;
    co_return DartExactSlotUpdateResult::Miss;
  }
  ++stats_.exact_slot_hits;

  const DartSlotData owner_node = record.owner_node();
  const DartSlotData cached_slot = record.child_slot();

  // Exact-key overwrite is optimistic and slot-local. The initial ordered
  // read validates the immutable leaf against both its parent slot and owner
  // state. We then publish through that one 8-byte slot. Entry-freeze makes
  // this CAS the final linearization point; only the historical locked-grow
  // path performs the trailing owner-state re-read in
  // replace_leaf_record_rebased(). Different keys in one ART node therefore
  // no longer serialize through its coarse mutation lock.
  CachedLeafSnapshot snapshot = co_await read_cached_leaf_snapshot(
      client, cached_slot.fptr(), dart_leaf_probe_bytes(cached_slot),
      record.child_slot_fptr, cached_slot.raw(), owner_node.node_type(),
      owner_node.fptr());
  const bool slot_changed =
      snapshot.status == CachedLeafSnapshotStatus::SlotChanged;
  const bool owner_invalid =
      snapshot.status == CachedLeafSnapshotStatus::OwnerInvalid;
  const bool oversized =
      snapshot.status == CachedLeafSnapshotStatus::Oversized;
  record_cached_leaf_validation(slot_changed, owner_invalid, oversized);

  if (slot_changed &&
      snapshot.observed_slot.node_type() == DartNodeType::Leaf &&
      snapshot.observed_slot.fptr() != 0) {
    record_index_cache(key, DartNodeType::Leaf,
                       snapshot.observed_slot.fptr(), capped_routing_len(key),
                       record.child_slot_fptr, snapshot.observed_slot,
                       owner_node.node_type(), owner_node.fptr());
    set_insert_fail_reason("exact_slot_observed_new_leaf");
    co_return DartExactSlotUpdateResult::Retry;
  }
  if (snapshot.status != CachedLeafSnapshotStatus::Stable) {
    ++stats_.exact_slot_stale;
    ++stats_.index_cache_stale;
    ++stats_.index_cache_invalidations;
    rdma_ctx_->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(record); });
    co_return DartExactSlotUpdateResult::Miss;
  }

  const DartLeafData* leaf = snapshot.leaf;
  const bool key_matches =
      leaf->key_len == key.size() &&
      std::memcmp(leaf->key_data(), key.data(), key.size()) == 0;
  if (!leaf->is_readable() || !key_matches) {
    ++stats_.exact_slot_stale;
    ++stats_.index_cache_stale;
    ++stats_.index_cache_invalidations;
    rdma_ctx_->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(record); });
    co_return DartExactSlotUpdateResult::Miss;
  }

  const RebasedLeafPublishResult publish =
      co_await replace_leaf_record_rebased(
          client, *this, record.child_slot_fptr, cached_slot, key, value,
          owner_node.node_type(), owner_node.fptr());
  if (publish.status != RebasedLeafPublishStatus::Updated) {
    if (publish.status == RebasedLeafPublishStatus::OwnerChanged) {
      ++stats_.cached_leaf_owner_invalid;
    }
    if (publish.status == RebasedLeafPublishStatus::OwnerChanged &&
        publish.observed_owner_state == DartInternalHeader::kInvalid) {
      ++stats_.exact_slot_stale;
      ++stats_.index_cache_stale;
    }
    if (publish.status == RebasedLeafPublishStatus::StructuralRace ||
        (publish.status == RebasedLeafPublishStatus::OwnerChanged &&
         publish.observed_owner_state == DartInternalHeader::kInvalid)) {
      ++stats_.index_cache_invalidations;
      rdma_ctx_->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(record); });
    }
    if (publish.status == RebasedLeafPublishStatus::AllocationFailed) {
      set_insert_fail_reason("exact_slot_alloc_leaf");
    } else if (publish.status == RebasedLeafPublishStatus::StructuralRace) {
      set_insert_fail_reason("exact_update_rebase_structural_race");
    } else if (publish.status == RebasedLeafPublishStatus::OwnerChanged) {
      set_insert_fail_reason("exact_slot_owner_changed");
    } else {
      set_insert_fail_reason("exact_update_rebase_exhausted");
    }
    co_return DartExactSlotUpdateResult::Retry;
  }

  const DartSlotData published_slot = publish.published_slot;
  record_index_cache(key, DartNodeType::Leaf, published_slot.fptr(),
                     capped_routing_len(key), record.child_slot_fptr,
                     published_slot, owner_node.node_type(),
                     owner_node.fptr());
  ++stats_.exact_slot_updates;
  co_return DartExactSlotUpdateResult::Updated;
}

DartNode DartTree::get_root() {
  return DartNode(this, DartNodeType::Node256, root_fptr_, 0);
}

task<DartNode> DartTree::get_root(ByteSpan key, DartClient& client) {
  auto start = co_await get_start(key, client);
  co_return start.node;
}

task<DartStartPoint> DartTree::get_start(ByteSpan key, DartClient& client,
                                        bool internal_cache_only,
                                        bool allow_skip_table,
                                        uint32_t max_cache_depth) {
  // Exact-only mode gives the entire cache budget to leaf-bearing slots.
  // Writers call get_start() with internal_cache_only=true after the exact
  // update fast path misses.  Do not probe the intentionally empty internal
  // table in that case: it cannot produce a candidate and used to add one
  // hash/timing/statistics pass to every fallback insert.
  const bool cache_can_answer =
      index_cache_ && index_cache_->enabled() &&
      (!internal_cache_only || index_cache_->internal_capacity_bytes() != 0);
  if (cache_can_answer) {
    ++stats_.index_cache_probes;
    DartIndexCacheRecord record;
    DartIndexCacheLookupMetrics lookup_metrics;
    const auto cache_begin = false /* legacy timer replaced by perf */
                                 ? std::chrono::steady_clock::now()
                                 : std::chrono::steady_clock::time_point{};
    const bool cache_found =
        rdma_ctx_->cache_perf.Measure(dmindex::perf::Metric::CacheLookup, [&]() -> decltype(auto) { return index_cache_->find(key, record, internal_cache_only, &lookup_metrics,
                           max_cache_depth); });
    const auto cache_end = false /* legacy timer replaced by perf */ ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
    stats_.index_cache_prefix_hashes += lookup_metrics.prefix_hashes;
    stats_.index_cache_direct_slot_checks +=
        lookup_metrics.direct_slot_checks;
    stats_.index_cache_direct_fallback_steps +=
        lookup_metrics.direct_fallback_steps;
    stats_.index_cache_radix_nodes += lookup_metrics.radix_nodes;
    stats_.index_cache_radix_edges += lookup_metrics.radix_edges;
    stats_.index_cache_radix_partial_bytes +=
        lookup_metrics.radix_partial_bytes;
    uint64_t cache_elapsed_ns = 0;
    if (false /* legacy timer replaced by perf */) {
      cache_elapsed_ns = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              cache_end - cache_begin)
              .count());
      ++stats_.index_cache_lookup_calls;
      stats_.index_cache_lookup_ns += cache_elapsed_ns;
      if (cache_found)
        stats_.index_cache_hit_lookup_ns += cache_elapsed_ns;
      else
        stats_.index_cache_miss_lookup_ns += cache_elapsed_ns;
    }
    if (cache_found) {
      ++stats_.index_cache_candidates;
      const DartSlotData child = record.child_slot();
      const DartSlotData owner = record.owner_node();
      if (child.node_type() != DartNodeType::None && child.fptr() != 0) {
        ++stats_.index_cache_hits;
        if (child.node_type() == DartNodeType::Leaf) {
          ++stats_.index_cache_leaf_hits;
        } else {
          ++stats_.index_cache_internal_hits;
        }
        ++stats_.index_cache_hit_depth_hist[record.depth];
        ++stats_.start_from_index_cache;
        DartStartPoint start{
            DartNode(this, child.node_type(), child.fptr(), record.depth,
                     dart_leaf_probe_bytes(child), record.child_slot_fptr,
                     child.node_type() == DartNodeType::Leaf,
                     child.node_type() != DartNodeType::Leaf,
                     record.child_slot_raw, owner.node_type(), owner.fptr()),
            record.child_slot_fptr,
            true,
            false,
            record.prefix_tag,
            record.depth,
            child.node_type(),
            owner.node_type(),
            owner.fptr(),
        };
        start.cache_record = record;
        co_return start;
      }
      ++stats_.index_cache_stale;
      ++stats_.index_cache_invalidations;
      rdma_ctx_->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(record); });
    }
    ++stats_.index_cache_misses;
  }
  if (allow_skip_table && skip_table_ && skip_table_lookup_enabled_) {
    ++stats_.skip_table_probes;
    DartSkipTable::Entry entry;
    bool ok = co_await skip_table_->lookup_best_prefix(
        key, entry, client.local_buf());
    if (ok && entry.node_type != DartNodeType::None) {
      ++stats_.skip_table_hits;
      ++stats_.start_from_skip_table;
      co_return DartStartPoint{
          DartNode(this, entry.node_type, entry.node_fptr, entry.depth),
          kNoParentSlotFptr,
          false,
          true,
          0,
          0,
          DartNodeType::None,
          DartNodeType::None,
          0,
      };
    }
    ++stats_.skip_table_misses;
  }
  ++stats_.start_from_root;
  co_return DartStartPoint{
      DartNode(this, DartNodeType::Node256, root_fptr_, 0),
      kNoParentSlotFptr,
      false,
      false,
      0,
      0,
      DartNodeType::None,
      DartNodeType::None,
      0,
  };
}

task<> DartTree::record_express(ByteSpan key, DartNodeType type, uint64_t fptr,
                                uint32_t depth, DartClient& client) {
  ++stats_.express_record_calls;
  if (!skip_table_ || !skip_table_maintenance_enabled_) co_return;
  if (type == DartNodeType::None || type == DartNodeType::Leaf) co_return;
  if (depth < kSkipMinDepth) co_return;
  const uint32_t selected_prefix = source_style_express_prefix(depth);
  uint64_t prefix_len =
      std::min<uint64_t>(static_cast<uint64_t>(selected_prefix),
                         dart_routing_key_len(key));
  if (prefix_len == 0 ||
      prefix_len > std::numeric_limits<uint8_t>::max()) {
    co_return;
  }
  uint64_t kh = routing_prefix_hash(key, static_cast<uint32_t>(prefix_len));
  ++stats_.express_record_attempts;
  const bool inserted = co_await skip_table_->insert(
      kh, type, fptr, static_cast<uint8_t>(prefix_len),
      static_cast<uint8_t>(depth), client.local_buf());
  if (inserted) {
    ++stats_.express_record_successes;
  } else {
    ++stats_.express_record_failures;
  }
}

task<bool> DartTree::search(DartClient& client, ByteSpan key) {
  auto start = co_await get_start(key, client);
  DartSearchResult result = co_await start.node.search(client, key);
  if (result == DartSearchResult::Found) co_return true;
  if (start.node.type() != DartNodeType::Node256 || start.node.now_pos() != 0) {
    ++stats_.fallback_to_root;
    const DartSearchResult cached_result = result;
    auto real_root = get_root();
    result = co_await real_root.search(client, key);
    if (result == DartSearchResult::Found) {
      if (start.from_index_cache && index_cache_) {
        ++stats_.index_cache_stale;
        ++stats_.index_cache_invalidations;
        rdma_ctx_->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(start.cache_record); });
      }
      co_return true;
    }
    // A failed trailing validation makes the exact cache entry stale. A
    // genuine negative lookup from an internal prefix is not evidence that the
    // prefix hint itself is stale.
    if ((cached_result == DartSearchResult::StaleLeaf ||
         cached_result == DartSearchResult::StaleNode) &&
        start.from_index_cache && index_cache_) {
      ++stats_.index_cache_stale;
      ++stats_.index_cache_invalidations;
      rdma_ctx_->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(start.cache_record); });
    }
  }
  co_return false;
}

task<bool> DartTree::insert(DartClient& client, ByteSpan key, ByteSpan value) {
  const DartExactSlotUpdateResult exact =
      co_await try_update_cached_slot(client, key, value);
  if (exact == DartExactSlotUpdateResult::Updated) co_return true;
  if (exact == DartExactSlotUpdateResult::Retry) co_return false;

  // Writers consume only internal prefix hints. The cache also reconstructs the
  // owner node of the cached slot, so grow can lock the cached node and its
  // current parent without recovering ancestry from the root. EST remains
  // read-only; it has no bounded, coherently invalidated cache slot.
  DartStartPoint start =
      co_await get_start(key, client, /*internal_cache_only=*/true,
                         /*allow_skip_table=*/false);
  constexpr uint32_t kCachedAncestorRetryLimit = 1;
  uint32_t ancestor_retries = 0;
  while (true) {
    const bool ok = start.from_index_cache
                        ? co_await start.node.insert_impl(
                              client, key, value, start.parent_slot_fptr, true,
                              start.parent_node_type, start.parent_node_fptr)
                        : co_await start.node.insert(
                              client, key, value, start.parent_slot_fptr);
    if (ok) co_return true;
    if (!start.from_index_cache) break;

    const char* fail_reason = dart_last_insert_fail_reason();
    if (std::strncmp(fail_reason, "lock_", 5) == 0) {
      ++stats_.cached_retry_lock_contention;
    } else if (std::strcmp(fail_reason, "none_slot_raced") == 0 ||
               std::strcmp(fail_reason, "cas_none_slot") == 0) {
      ++stats_.cached_retry_empty_slot_races;
    } else if (std::strcmp(fail_reason, "found_leaf_stale") == 0 ||
               std::strcmp(fail_reason, "cas_replace_leaf") == 0) {
      ++stats_.cached_retry_leaf_races;
      if (std::strcmp(fail_reason, "found_leaf_stale") == 0) {
        ++stats_.cached_retry_found_leaf_stale;
      } else {
        ++stats_.cached_retry_cas_replace_leaf;
      }
    } else {
      ++stats_.cached_retry_structural_races;
    }

    if (should_retry_from_cached_ancestor()) {
      ++stats_.index_cache_stale;
      ++stats_.index_cache_invalidations;
      rdma_ctx_->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(start.cache_record); });
      if (ancestor_retries == kCachedAncestorRetryLimit) break;
      ++ancestor_retries;
      ++stats_.cached_ancestor_retries;
      co_await client.rdma_ctx()->client()->yield();
      start = co_await get_start(key, client, /*internal_cache_only=*/true,
                                 /*allow_skip_table=*/false);
      if (!start.from_index_cache) ++stats_.fallback_to_root;
      continue;
    }

    if (!can_retry_from_cached_start()) break;

    // A locked owner is still a valid routing start. Yield through DartIndex's
    // outer loop; an immediate local retry only increases CAS pressure on the
    // same hot node.
    ++stats_.cached_start_retries;
    co_return false;
  }

  // Root fallback is reserved for a retired cache node or a structural mismatch
  // that cannot be repaired with the cached owner relationship.
  if (start.from_index_cache) {
    const bool start_readable =
        co_await start.node.is_internal_node_readable(client);
    if (!start_readable) {
      ++stats_.index_cache_stale;
      ++stats_.index_cache_invalidations;
      rdma_ctx_->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(start.cache_record); });
    }
    ++stats_.fallback_to_root;
    auto real_root = get_root();
    co_return co_await real_root.insert(client, key, value,
                                        kNoParentSlotFptr);
  }
  if (std::strcmp(dart_last_insert_fail_reason(), "retry_exhausted") == 0) {
    set_insert_fail_reason("root_insert_failed");
  }
  co_return false;
}

task<bool> DartTree::update(DartClient& client, ByteSpan key, ByteSpan value) {
  const DartExactSlotUpdateResult exact =
      co_await try_update_cached_slot(client, key, value);
  if (exact == DartExactSlotUpdateResult::Updated) co_return true;
  if (exact == DartExactSlotUpdateResult::Retry) co_return false;

  DartStartPoint start =
      co_await get_start(key, client, /*internal_cache_only=*/true,
                         /*allow_skip_table=*/false);
  const bool ok = co_await start.node.update(
      client, key, value, start.parent_slot_fptr);
  if (ok) co_return true;
  if (start.from_index_cache) {
    if (!(co_await start.node.is_internal_node_readable(client))) {
      ++stats_.index_cache_stale;
      ++stats_.index_cache_invalidations;
      rdma_ctx_->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(start.cache_record); });
      ++stats_.fallback_to_root;
      auto root = get_root();
      co_return co_await root.update(client, key, value, kNoParentSlotFptr);
    }
    co_return false;
  }
  co_return false;
}


namespace {
bool scan_work_diagnostic_enabled() {
  static const bool enabled = [] {
    const char* p = std::getenv("DMINDEX_DART_SCAN_WORK_DIAGNOSTIC");
    return p && std::string_view(p) == "1";
  }();
  return enabled;
}
struct ScanWorkSnapshot { uint64_t reads = 0, leaves = 0; };
ScanWorkSnapshot scan_work_snapshot(DartClient& client) {
  if (!scan_work_diagnostic_enabled()) return {};
  return {client.rdma_ctx()->read_request_count(),
          client.rdma_ctx()->leaf_read_count()};
}
std::string scan_key_hex(ByteSpan key) {
  static constexpr char digits[] = "0123456789abcdef";
  std::string out; out.reserve(key.size()*2);
  for (uint8_t b : key) { out.push_back(digits[b>>4]);out.push_back(digits[b&15]); }
  return out;
}
task<> report_large_scan_work(DartNode& node, DartClient& client,
                              ByteSpan key, ScanWorkSnapshot before,
                              const char* origin, size_t results) {
  if (!scan_work_diagnostic_enabled()) co_return;
  const uint64_t reads=client.rdma_ctx()->read_request_count()-before.reads;
  const uint64_t leaves=client.rdma_ctx()->leaf_read_count()-before.leaves;
  if (leaves < 4096) co_return;
  // Diagnostic-only witness reads occur after the measured traversal above.
  uint64_t fptr=0;uint32_t probe=0;int prefix_match=-1;
  std::string representative_hex;
  if (co_await node.find_leftmost_leaf(client,fptr,&probe)) {
    const auto* leaf=co_await read_leaf_record_at(client,fptr,probe);
    if (leaf->is_readable()) {
      ByteSpan representative(reinterpret_cast<const uint8_t*>(leaf->key_data()),leaf->key_len);
      prefix_match=1;
      for(uint32_t d=0;d<node.now_pos();++d)
        if(get_byte(key,d)!=get_byte(representative,d)){prefix_match=0;break;}
      representative_hex=scan_key_hex(representative);
    }
  }
  const auto key_hex=scan_key_hex(key);
  std::fprintf(stderr,"dart_scan_large_work origin=%s node_type=%u node_fptr=%llu depth=%u reads=%llu leaf_reads=%llu results=%zu prefix_match=%d query_hex=%s representative_hex=%s diagnostic_witness_probe=1\n",
      origin,unsigned(node.type()),static_cast<unsigned long long>(node.fptr()),node.now_pos(),
      static_cast<unsigned long long>(reads),static_cast<unsigned long long>(leaves),results,prefix_match,key_hex.c_str(),representative_hex.c_str());
}
} // namespace

task<bool> DartTree::scan(DartClient& client, ByteSpan start_key,
                          std::vector<KVPair>& result_vec, size_t limit) {
  auto hint_observation=client.rdma_ctx()->scan_trace.enter(ScanPart::StartHint);
  // Ordered range traversal over the ART.  It intentionally does not rely on
  // the leaf sibling chain, which can have gaps under random inserts.
  if (limit == 1 && result_vec.empty() && index_cache_ &&
      index_cache_->exact_capacity_bytes() != 0) {
    ++stats_.scan_exact_leaf_probes;
    DartIndexCacheRecord hit;
    const bool found = rdma_ctx_->cache_perf.Measure(
        dmindex::perf::Metric::CacheExactLookup, [&] {
          return index_cache_->find_exact_slot(start_key, hit);
        });
    if (found) {
      ++stats_.scan_exact_leaf_hits;
      const DartSlotData leaf_slot = hit.child_slot();
      const DartSlotData owner = hit.owner_node();
      auto record_observation =
          client.rdma_ctx()->scan_trace.enter(ScanPart::Records);
      const CachedLeafSnapshot snapshot = co_await read_cached_leaf_snapshot(
          client, leaf_slot.fptr(), dart_leaf_probe_bytes(leaf_slot),
          hit.child_slot_fptr, leaf_slot.raw(), owner.node_type(), owner.fptr());
      if (snapshot.status == CachedLeafSnapshotStatus::Stable &&
          snapshot.leaf->is_readable()) {
        const DartLeafData* leaf = snapshot.leaf;
        const ByteSpan leaf_key(reinterpret_cast<const uint8_t*>(leaf->key_data()),
                                leaf->key_len);
        if (key_compare(leaf_key, start_key) == 0) {
          auto output_observation =
              client.rdma_ctx()->scan_trace.enter(ScanPart::Output);
          result_vec.emplace_back(KVSlice(
              Slice(leaf->key_data(), leaf->key_len),
              Slice(leaf->value_data(), leaf->value_len)));
          ++stats_.scan_exact_leaf_used;
          co_return true;
        }
      } else if (snapshot.status != CachedLeafSnapshotStatus::Oversized) {
        ++stats_.index_cache_stale;
        ++stats_.index_cache_invalidations;
        rdma_ctx_->cache_perf.Measure(dmindex::perf::Metric::CacheInvalidate,
                                      [&] { return index_cache_->invalidate(hit); });
      }
    }
  }

  // An exact leaf hint cannot locate the next greater key on a miss or
  // provide the sibling subtrees for a multi-record scan.
  const uint32_t routing_depth = capped_routing_len(start_key);
  // Start with the deepest available internal hint. The diagnostic trial
  // may reserve suffix bytes to compare starting from a wider subtree.
  const uint32_t scan_cache_depth =
      routing_depth > scan_suffix_bytes_ ? routing_depth - scan_suffix_bytes_ : routing_depth;

  // The Direct cache can hold several nested internal hints on the start-key
  // path. Try them from deepest to shallowest. Each attempt is independent:
  // partial results are discarded before widening, so overlapping ancestor
  // subtrees cannot duplicate or reorder output. Scan-1 deliberately uses the
  // same interface with a one-entry frontier.
  if (index_cache_ && index_cache_->enabled() &&
      index_cache_->internal_capacity_bytes() != 0 &&
      !index_cache_->radix_mode()) {
    ++stats_.index_cache_probes;
    ++stats_.scan_frontier_lookups;
    std::vector<DartIndexCacheRecord> frontier;
    DartIndexCacheLookupMetrics lookup_metrics;
    const std::size_t max_frontier_candidates = limit <= 1 ? 1 : 4;
    const bool frontier_found = rdma_ctx_->cache_perf.Measure(dmindex::perf::Metric::CacheFrontierLookup, [&]() -> decltype(auto) { return index_cache_->find_scan_frontier(
        start_key, scan_cache_depth, max_frontier_candidates, frontier,
        &lookup_metrics); });
    if (frontier_found) ++stats_.scan_frontier_nonempty;
    stats_.index_cache_prefix_hashes += lookup_metrics.prefix_hashes;
    stats_.index_cache_direct_slot_checks +=
        lookup_metrics.direct_slot_checks;
    stats_.index_cache_direct_fallback_steps +=
        lookup_metrics.direct_fallback_steps;
    size_t frontier_index=0;
    for (const DartIndexCacheRecord& record : frontier) {
      auto frontier_observation=client.rdma_ctx()->scan_trace.event(frontier_index++==0?ScanPart::FrontierInitial:ScanPart::FrontierContinue);
      ++stats_.index_cache_candidates;
      const DartSlotData child = record.child_slot();
      const DartSlotData owner = record.owner_node();
      if (child.node_type() == DartNodeType::None ||
          child.node_type() == DartNodeType::Leaf || child.fptr() == 0) {
        continue;
      }
      ++stats_.index_cache_hits;
      ++stats_.index_cache_internal_hits;
      ++stats_.index_cache_hit_depth_hist[record.depth];
      ++stats_.start_from_index_cache;
      std::vector<KVPair> candidate_results;
      bool cached_start_stale = false;
      DartNode candidate(this, child.node_type(), child.fptr(), record.depth,
                         dart_leaf_probe_bytes(child),
                         record.child_slot_fptr,
                         /*cached_leaf_origin=*/false,
                         /*cached_internal_origin=*/true,
                         record.child_slot_raw, owner.node_type(),
                         owner.fptr());
      const auto candidate_work_before=scan_work_snapshot(client);
      co_await candidate.scan_collect(
          client, start_key, candidate_results, limit, true,
          /*validate_current=*/true, &cached_start_stale);
      co_await report_large_scan_work(candidate,client,start_key,candidate_work_before,"local_cache_candidate",candidate_results.size());
      if (cached_start_stale) {
        ++stats_.index_cache_stale;
        ++stats_.index_cache_invalidations;
        rdma_ctx_->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(record); });
        continue;
      }
      if (candidate_results.size() >= limit) {
        ++stats_.scan_frontier_full_successes;
        result_vec = std::move(candidate_results);
        co_return true;
      }
      ++stats_.fallback_to_root;
    }
    ++stats_.scan_frontier_exhausted;
  }

  auto root_fallback_observation=client.rdma_ctx()->scan_trace.event(ScanPart::FallbackRoute);
  DartStartPoint start = co_await get_start(
      start_key, client, /*internal_cache_only=*/true,
      /*allow_skip_table=*/true,
      /*max_cache_depth=*/index_cache_ && !index_cache_->radix_mode()
          ? 0
          : scan_cache_depth);
  // EST is an approximate point-lookup hint: its hashed prefix can be
  // shorter than node.depth. Validate the omitted prefix before ordered DFS.
  if (start.from_skip_table &&
      !(co_await start.node.matches_scan_prefix(client,start_key))) {
    if (scan_work_diagnostic_enabled())
      std::fprintf(stderr,"dart_scan_hint_reject origin=express depth=%u query_hex=%s\n",
          start.node.now_pos(),scan_key_hex(start_key).c_str());
    ++stats_.fallback_to_root;
    start.node=get_root();
    start.from_skip_table=false;
  }
  const bool used_hint = start.from_index_cache || start.from_skip_table;
  bool cached_start_stale = false;
  const auto start_work_before=scan_work_snapshot(client);
  co_await start.node.scan_collect(
      client, start_key, result_vec, limit, true,
      /*validate_current=*/used_hint, &cached_start_stale);
  co_await report_large_scan_work(start.node,client,start_key,start_work_before,start.from_skip_table ? "express_start" : (start.from_index_cache ? "cache_start" : "root_start"),result_vec.size());
  if (cached_start_stale && start.from_index_cache && index_cache_) {
    ++stats_.index_cache_stale;
    ++stats_.index_cache_invalidations;
    rdma_ctx_->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(start.cache_record); });
  }
  // A cached prefix covers the subtree containing start, but not necessarily
  // all greater siblings needed by a long scan. Keep it only when it produced
  // the full result; otherwise restart from root for a complete ordered range.
  if (used_hint && (cached_start_stale || result_vec.size() < limit)) {
    ++stats_.fallback_to_root;
    result_vec.clear();
    auto root = get_root();
    const auto retry_work_before=scan_work_snapshot(client);
    co_await root.scan_collect(client, start_key, result_vec, limit, true);
    co_await report_large_scan_work(root,client,start_key,retry_work_before,"root_retry",result_vec.size());
  }
  co_return true;
}

task<> DartTree::rebuild_skip_table(DartClient& client) {
  clear_index_cache();
  if (!skip_table_) co_return;
  auto t0 = std::chrono::steady_clock::now();
  co_await skip_table_->update_node_fptr(0, 0, DartNodeType::None,
                                         client.local_buf());
  auto root = get_root();
  std::vector<uint8_t> routing_prefix;
  uint64_t visited_inner = 0;
  uint64_t inserted_entries = 0;
  co_await root.rebuild_express_entries(client, routing_prefix, visited_inner,
                                        inserted_entries, 0);
  auto t1 = std::chrono::steady_clock::now();
  const double wall_s =
      std::chrono::duration<double>(t1 - t0).count();
  std::fprintf(stderr,
               "DART rebuild skip table done visited_inner=%llu "
               "inserted=%llu wall_s=%.6f\n",
               static_cast<unsigned long long>(visited_inner),
               static_cast<unsigned long long>(inserted_entries), wall_s);
}

task<DartStructureStats> DartTree::audit_structure(DartClient& client) {
  struct PendingNode {
    DartNodeType type = DartNodeType::None;
    uint64_t fptr = 0;
    uint32_t depth = 0;
  };

  DartStructureStats audit;
  std::vector<PendingNode> pending;
  pending.push_back({DartNodeType::Node256, root_fptr_, 0});

  while (!pending.empty()) {
    const PendingNode current = pending.back();
    pending.pop_back();
    if (current.type == DartNodeType::None ||
        current.type == DartNodeType::Leaf) {
      continue;
    }

    co_await client.rdma_ctx()->read(
        current.fptr, client.local_buf(), type_to_size(current.type),
        DartRdmaPurpose::InternalNode);
    const auto* header =
        reinterpret_cast<const DartInternalHeader*>(client.local_buf());
    if (!header->is_live()) ++audit.invalid_nodes;
    const uint16_t capacity =
        static_cast<uint16_t>(type_to_slot_count(current.type));
    alignas(64) std::array<DartSlotData, 256> slots{};
    std::memcpy(slots.data(),
                static_cast<const char*>(client.local_buf()) +
                    kDartNodeSlotsOffset,
                type_to_slot_bytes(current.type));

    uint16_t occupied = 0;
    uint16_t leaves = 0;
    uint16_t internals = 0;
    uint64_t compressed_bytes = 0;
    for (uint16_t slot_index = 0; slot_index < capacity; ++slot_index) {
      const DartSlotData child = slots[slot_index];
      if (child.node_type() == DartNodeType::None) continue;
      ++occupied;
      if (child.node_type() == DartNodeType::Leaf) {
        ++leaves;
        audit.reachable_leaf_record_bytes +=
            (static_cast<uint64_t>(dart_leaf_probe_bytes(child)) + 63) &
            ~uint64_t{63};
        continue;
      }
      ++internals;
      compressed_bytes += child.length() > 0 ? child.length() - 1 : 0;
      pending.push_back(
          {child.node_type(), child.fptr(),
           current.depth + static_cast<uint32_t>(child.length())});
    }

    const uint8_t depth_index = static_cast<uint8_t>(
        std::min<uint32_t>(current.depth, audit.depth.size() - 1));
    audit.max_depth = std::max(audit.max_depth, current.depth);
    audit.depth[depth_index].record_node(
        current.type, capacity, occupied, leaves, internals,
        compressed_bytes);
    const size_t type_index = dart_node_type_index(current.type);
    if (type_index < audit.type.size()) {
      audit.type[type_index].record_node(
          current.type, capacity, occupied, leaves, internals,
          compressed_bytes);
    }
    audit.total.record_node(current.type, capacity, occupied, leaves,
                            internals, compressed_bytes);
  }

  co_return audit;
}

} // namespace dart
} // namespace index_bench
