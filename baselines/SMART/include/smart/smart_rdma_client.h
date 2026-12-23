#include "dmindex/replay/wall_perf.h"
#pragma once

#include "smart/smart_fixed_entry_cache.h"
#include "smart/smart_radix_cache.h"
#include "mart_common/varlen_kv.h"
#include "smart/smart_types.h"

#include "dmindex/rdma/native.h"
#include "dmindex/runtime/backends/mart/rdma_coordination.h"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace smart_index {

class SmartLocalLockTable;
enum class SmartInternalMutationKind : uint8_t;

struct SmartRdmaClientId {
  uint64_t machine_id = 0;
  uint64_t thread_id = 0;
  uint64_t coro_id = 0;
  uint64_t global_id = 0;
  uint64_t source_id = 0;
  uint64_t total_coro = 1;
  uint64_t coro_per_thread = 1;
};

struct SmartRemoteAllocationAuditRecord {
  SmartRdmaClientId allocator;
  uint64_t allocation_sequence = 0;
  uint64_t batch_start_raw = 0;
  uint64_t page_addr_raw = 0;
  uint32_t page_index = 0;
  uint32_t page_count = 0;
};

struct SmartInternalProvenanceRecord {
  SmartRdmaClientId allocator;
  uint64_t source_sequence = 0;
  uint64_t batch_start_raw = 0;
  uint64_t page_addr_raw = 0;
  uint32_t page_index = 0;
  uint32_t page_count = 0;
  uint64_t initial_reverse_pointer = 0;
  uint64_t initial_header_raw = 0;
  uint64_t initial_record0_raw = 0;
  uint64_t initial_record1_raw = 0;
};

struct SmartLeafWriteProvenanceRecord {
  uint64_t source_sequence = 0;
  uint64_t addr_raw = 0;
  uint64_t bytes = 0;
  uint64_t reverse_pointer = 0;
  uint64_t lengths_raw = 0;
  uint64_t control_raw = 0;
  uint64_t checksum = 0;
  uint32_t source_id = 0;
  uint16_t thread_id = 0;
  uint8_t machine_id = 0;
  uint8_t coro_id = 0;
};

// Low-perturbation diagnostic for early construction failures. Each source
// coroutine is the sole writer of one fixed log, so the hot path needs no
// shared mutex or global sequence. A release-published count lets a failing
// reader safely inspect completed records from every source.
class SmartInternalProvenance {
public:
  static constexpr uint32_t kRecordsPerSource = 4096;
  static constexpr uint32_t kLeafWritesPerSource = 32768;

  explicit SmartInternalProvenance(uint64_t source_count);
  void record_initial_page(r_addr batch_start, r_addr page_addr,
                           uint32_t page_index, uint32_t page_count,
                           uint64_t reverse_pointer, uint64_t header_raw,
                           uint64_t record0_raw, uint64_t record1_raw,
                           const SmartRdmaClientId &allocator);
  std::optional<SmartInternalProvenanceRecord>
  find_page(r_addr page_addr) const;
  std::optional<SmartInternalProvenanceRecord>
  find_initial_image(uint64_t reverse_pointer, uint64_t header_raw,
                     uint64_t record0_raw, uint64_t record1_raw) const;
  void record_leaf_write(r_addr leaf_addr, uint64_t bytes,
                         uint64_t reverse_pointer, uint64_t lengths_raw,
                         uint64_t control_raw, uint64_t checksum,
                         const SmartRdmaClientId &writer);
  std::optional<SmartLeafWriteProvenanceRecord>
  find_leaf_overlap(r_addr target, uint64_t bytes) const;
  uint64_t record_count() const;
  uint64_t dropped_count() const;
  uint64_t leaf_write_count() const;
  uint64_t leaf_write_truncated_sources() const;
  bool claim_invalid_confirmation() {
    return invalid_confirmations_.fetch_add(1, std::memory_order_relaxed) <
           8;
  }

private:
  struct SourceLog {
    std::unique_ptr<SmartInternalProvenanceRecord[]> records =
        std::make_unique<SmartInternalProvenanceRecord[]>(
            kRecordsPerSource);
    std::atomic<uint32_t> published{0};
    std::atomic<uint64_t> dropped{0};
    std::unique_ptr<SmartLeafWriteProvenanceRecord[]> leaf_writes =
        std::make_unique<SmartLeafWriteProvenanceRecord[]>(
            kLeafWritesPerSource);
    std::atomic<uint32_t> leaf_writes_published{0};
    std::atomic<bool> leaf_writes_truncated{false};
  };

  std::vector<std::unique_ptr<SourceLog>> sources_;
  std::atomic<uint64_t> invalid_confirmations_{0};
};

struct SmartRemoteAllocationCoverageRecord {
  bool is_internal = false;
  SmartRemoteAllocationAuditRecord internal;
  SmartRdmaClientId allocator;
  uint64_t allocation_sequence = 0;
  uint64_t addr_raw = 0;
  uint64_t bytes = 0;
};

// Optional 100M-scale diagnostic. Production replay leaves this null. When
// enabled it records all internal-page and leaf-allocation intervals, then
// rejects any overlap in either allocation order. Full 100M retention is
// intentionally diagnostic-only and does not change the remote wire layout.
class SmartRemoteAllocationAudit {
public:
  explicit SmartRemoteAllocationAudit(
      bool retain_all_leaf_allocations = true)
      : retain_all_leaf_allocations_(retain_all_leaf_allocations) {}
  void record_internal_batch(r_addr batch_start, uint32_t page_count,
                             const SmartRdmaClientId &allocator);
  void record_leaf_allocation(r_addr leaf_addr, uint64_t bytes,
                              const char *purpose,
                              const SmartRdmaClientId &allocator);
  std::optional<SmartRemoteAllocationAuditRecord>
  find_internal_page(r_addr page_addr) const;
  std::optional<SmartRemoteAllocationAuditRecord>
  find_internal_overlap(r_addr target, uint64_t write_bytes) const;
  void reject_leaf_write_to_internal(r_addr leaf_addr, uint64_t write_bytes,
                                     const char *purpose,
                                     const SmartRdmaClientId &writer) const;
  void require_internal_mutation(r_addr target, uint64_t write_bytes,
                                 SmartInternalMutationKind kind,
                                 const char *purpose,
                                 const SmartRdmaClientId &writer) const;
  uint64_t internal_page_count() const {
    return internal_page_count_.load(std::memory_order_relaxed);
  }
  bool claim_invalid_confirmation() {
    return invalid_confirmations_.fetch_add(1, std::memory_order_relaxed) <
           64;
  }

private:
  static constexpr size_t kShardCount = 64;
  struct Shard {
    mutable std::mutex mutex;
    std::unordered_map<uint64_t, SmartRemoteAllocationAuditRecord> pages;
  };
  struct CoverageShard {
    mutable std::mutex mutex;
    std::unordered_map<
        uint64_t, std::vector<SmartRemoteAllocationCoverageRecord>> buckets;
  };

  static size_t shard_index(uint64_t raw);

  std::array<Shard, kShardCount> shards_;
  std::array<CoverageShard, kShardCount> coverage_shards_;
  std::atomic<uint64_t> allocation_sequence_{0};
  std::atomic<uint64_t> internal_page_count_{0};
  std::atomic<uint64_t> leaf_allocation_sequence_{0};
  std::atomic<uint64_t> invalid_confirmations_{0};
  bool retain_all_leaf_allocations_ = true;
};

inline SmartInternalProvenance::SmartInternalProvenance(
    uint64_t source_count) {
  if (source_count == 0) {
    throw std::invalid_argument("SMART provenance source count is zero");
  }
  sources_.reserve(source_count);
  for (uint64_t source = 0; source < source_count; ++source) {
    sources_.emplace_back(std::make_unique<SourceLog>());
  }
}

inline void SmartInternalProvenance::record_initial_page(
    r_addr batch_start, r_addr page_addr, uint32_t page_index,
    uint32_t page_count, uint64_t reverse_pointer, uint64_t header_raw,
    uint64_t record0_raw, uint64_t record1_raw,
    const SmartRdmaClientId &allocator) {
  if (allocator.source_id >= sources_.size()) {
    throw std::out_of_range("SMART provenance source id out of range");
  }
  SourceLog &source = *sources_[allocator.source_id];
  const uint32_t index = source.published.load(std::memory_order_relaxed);
  if (index >= kRecordsPerSource) {
    source.dropped.fetch_add(1, std::memory_order_relaxed);
    return;
  }
  SmartInternalProvenanceRecord record;
  record.allocator = allocator;
  record.source_sequence = static_cast<uint64_t>(index) + 1;
  record.batch_start_raw = batch_start.to_u64();
  record.page_addr_raw = page_addr.to_u64();
  record.page_index = page_index;
  record.page_count = page_count;
  record.initial_reverse_pointer = reverse_pointer;
  record.initial_header_raw = header_raw;
  record.initial_record0_raw = record0_raw;
  record.initial_record1_raw = record1_raw;
  source.records[index] = record;
  source.published.store(index + 1, std::memory_order_release);
}

inline std::optional<SmartInternalProvenanceRecord>
SmartInternalProvenance::find_page(r_addr page_addr) const {
  const uint64_t raw = page_addr.to_u64();
  for (const auto &source_ptr : sources_) {
    const SourceLog &source = *source_ptr;
    const uint32_t count =
        source.published.load(std::memory_order_acquire);
    for (uint32_t index = count; index > 0; --index) {
      const auto &record = source.records[index - 1];
      if (record.page_addr_raw == raw) return record;
    }
  }
  return std::nullopt;
}

inline std::optional<SmartInternalProvenanceRecord>
SmartInternalProvenance::find_initial_image(
    uint64_t reverse_pointer, uint64_t header_raw, uint64_t record0_raw,
    uint64_t record1_raw) const {
  for (const auto &source_ptr : sources_) {
    const SourceLog &source = *source_ptr;
    const uint32_t count =
        source.published.load(std::memory_order_acquire);
    for (uint32_t index = count; index > 0; --index) {
      const auto &record = source.records[index - 1];
      if (record.initial_reverse_pointer == reverse_pointer &&
          record.initial_header_raw == header_raw &&
          record.initial_record0_raw == record0_raw &&
          record.initial_record1_raw == record1_raw) {
        return record;
      }
    }
  }
  return std::nullopt;
}

inline void SmartInternalProvenance::record_leaf_write(
    r_addr leaf_addr, uint64_t bytes, uint64_t reverse_pointer,
    uint64_t lengths_raw, uint64_t control_raw, uint64_t checksum,
    const SmartRdmaClientId &writer) {
  if (writer.source_id >= sources_.size()) {
    throw std::out_of_range("SMART leaf provenance source id out of range");
  }
  SourceLog &source = *sources_[writer.source_id];
  const uint32_t index =
      source.leaf_writes_published.load(std::memory_order_relaxed);
  if (index >= kLeafWritesPerSource) {
    source.leaf_writes_truncated.store(true, std::memory_order_relaxed);
    return;
  }
  SmartLeafWriteProvenanceRecord record;
  record.source_sequence = static_cast<uint64_t>(index) + 1;
  record.addr_raw = leaf_addr.to_u64();
  record.bytes = bytes;
  record.reverse_pointer = reverse_pointer;
  record.lengths_raw = lengths_raw;
  record.control_raw = control_raw;
  record.checksum = checksum;
  record.source_id = static_cast<uint32_t>(writer.source_id);
  record.thread_id = static_cast<uint16_t>(writer.thread_id);
  record.machine_id = static_cast<uint8_t>(writer.machine_id);
  record.coro_id = static_cast<uint8_t>(writer.coro_id);
  source.leaf_writes[index] = record;
  source.leaf_writes_published.store(index + 1,
                                     std::memory_order_release);
}

inline std::optional<SmartLeafWriteProvenanceRecord>
SmartInternalProvenance::find_leaf_overlap(r_addr target,
                                           uint64_t bytes) const {
  if (bytes == 0 ||
      bytes > std::numeric_limits<uint64_t>::max() - target.p_addr) {
    return std::nullopt;
  }
  const uint64_t target_end = target.p_addr + bytes;
  for (const auto &source_ptr : sources_) {
    const SourceLog &source = *source_ptr;
    const uint32_t count =
        source.leaf_writes_published.load(std::memory_order_acquire);
    for (uint32_t index = count; index > 0; --index) {
      const auto &record = source.leaf_writes[index - 1];
      const r_addr leaf_addr(record.addr_raw);
      if (record.bytes == 0 ||
          record.bytes >
              std::numeric_limits<uint64_t>::max() - leaf_addr.p_addr) {
        continue;
      }
      const uint64_t leaf_end = leaf_addr.p_addr + record.bytes;
      if (leaf_addr.mem_id == target.mem_id &&
          leaf_addr.p_addr < target_end && target.p_addr < leaf_end) {
        return record;
      }
    }
  }
  return std::nullopt;
}

inline uint64_t SmartInternalProvenance::record_count() const {
  uint64_t total = 0;
  for (const auto &source : sources_) {
    total += source->published.load(std::memory_order_acquire);
  }
  return total;
}

inline uint64_t SmartInternalProvenance::dropped_count() const {
  uint64_t total = 0;
  for (const auto &source : sources_) {
    total += source->dropped.load(std::memory_order_relaxed);
  }
  return total;
}

inline uint64_t SmartInternalProvenance::leaf_write_count() const {
  uint64_t total = 0;
  for (const auto &source : sources_) {
    total += source->leaf_writes_published.load(std::memory_order_acquire);
  }
  return total;
}

inline uint64_t
SmartInternalProvenance::leaf_write_truncated_sources() const {
  uint64_t total = 0;
  for (const auto &source : sources_) {
    total += source->leaf_writes_truncated.load(
                 std::memory_order_relaxed)
                 ? 1
                 : 0;
  }
  return total;
}

inline size_t SmartRemoteAllocationAudit::shard_index(uint64_t raw) {
  raw ^= raw >> 33;
  raw *= 0xff51afd7ed558ccdULL;
  raw ^= raw >> 33;
  return static_cast<size_t>(raw & (kShardCount - 1));
}

inline void SmartRemoteAllocationAudit::record_internal_batch(
    r_addr batch_start, uint32_t page_count,
    const SmartRdmaClientId &allocator) {
  if (page_count == 0) {
    throw std::invalid_argument("SMART allocation audit empty internal batch");
  }
  const uint64_t sequence =
      allocation_sequence_.fetch_add(1, std::memory_order_relaxed) + 1;
  for (uint32_t page_index = 0; page_index < page_count; ++page_index) {
    const r_addr page_addr =
        batch_start + smart_internal_page_full_size() * page_index;
    const uint64_t raw = page_addr.to_u64();
    SmartRemoteAllocationAuditRecord record;
    record.allocator = allocator;
    record.allocation_sequence = sequence;
    record.batch_start_raw = batch_start.to_u64();
    record.page_addr_raw = raw;
    record.page_index = page_index;
    record.page_count = page_count;
    {
      Shard &shard = shards_[shard_index(raw)];
      std::lock_guard<std::mutex> guard(shard.mutex);
      const auto [it, inserted] = shard.pages.emplace(raw, record);
      if (!inserted) {
        const auto &previous = it->second;
        PRINTLN(
            "SMART allocation audit duplicate internal page addr:{:x} "
            "new_machine:{} new_thread:{} new_coro:{} new_source:{} "
            "old_machine:{} old_thread:{} old_coro:{} old_source:{} "
            "old_sequence:{} new_sequence:{}",
            raw, allocator.machine_id, allocator.thread_id,
            allocator.coro_id, allocator.source_id,
            previous.allocator.machine_id, previous.allocator.thread_id,
            previous.allocator.coro_id, previous.allocator.source_id,
            previous.allocation_sequence, sequence);
        throw std::runtime_error(
            "SMART duplicate remote internal-page allocation");
      }
    }
    const uint64_t page_end =
        page_addr.p_addr + smart_internal_page_full_size() - 1;
    for (uint64_t bucket = page_addr.p_addr >> 12;
         bucket <= page_end >> 12; ++bucket) {
      const uint64_t token = (bucket << 8) | page_addr.mem_id;
      CoverageShard &coverage = coverage_shards_[shard_index(token)];
      std::lock_guard<std::mutex> guard(coverage.mutex);
      auto &entries = coverage.buckets[token];
      for (const auto &entry : entries) {
        if (entry.is_internal) {
          const r_addr previous_addr(entry.internal.page_addr_raw);
          const uint64_t previous_end =
              previous_addr.p_addr + smart_internal_page_full_size();
          const uint64_t internal_end =
              page_addr.p_addr + smart_internal_page_full_size();
          if (previous_addr.mem_id == page_addr.mem_id &&
              previous_addr.p_addr < internal_end &&
              page_addr.p_addr < previous_end) {
            PRINTLN(
                "SMART allocation audit internal/internal collision "
                "new_page:{:x} old_page:{:x} offset:{} "
                "new_machine:{} new_thread:{} new_coro:{} new_source:{} "
                "new_sequence:{} old_machine:{} old_thread:{} "
                "old_coro:{} old_source:{} old_sequence:{}",
                raw, entry.internal.page_addr_raw,
                static_cast<int64_t>(page_addr.p_addr) -
                    static_cast<int64_t>(previous_addr.p_addr),
                allocator.machine_id, allocator.thread_id,
                allocator.coro_id, allocator.source_id, sequence,
                entry.internal.allocator.machine_id,
                entry.internal.allocator.thread_id,
                entry.internal.allocator.coro_id,
                entry.internal.allocator.source_id,
                entry.internal.allocation_sequence);
            throw std::runtime_error(
                "SMART internal page overlaps prior internal page");
          }
          continue;
        }
        const r_addr leaf_addr(entry.addr_raw);
        const uint64_t leaf_end = leaf_addr.p_addr + entry.bytes;
        const uint64_t internal_end =
            page_addr.p_addr + smart_internal_page_full_size();
        if (leaf_addr.mem_id == page_addr.mem_id &&
            leaf_addr.p_addr < internal_end &&
            page_addr.p_addr < leaf_end) {
          PRINTLN(
              "SMART allocation audit prior leaf/internal collision "
              "leaf_addr:{:x} leaf_bytes:{} page_addr:{:x} "
              "leaf_offset:{} leaf_machine:{} leaf_thread:{} leaf_coro:{} "
              "leaf_source:{} leaf_sequence:{} page_machine:{} "
              "page_thread:{} page_coro:{} page_source:{} page_sequence:{}",
              entry.addr_raw, entry.bytes, raw,
              static_cast<int64_t>(leaf_addr.p_addr) -
                  static_cast<int64_t>(page_addr.p_addr),
              entry.allocator.machine_id, entry.allocator.thread_id,
              entry.allocator.coro_id, entry.allocator.source_id,
              entry.allocation_sequence, allocator.machine_id,
              allocator.thread_id, allocator.coro_id, allocator.source_id,
              sequence);
          throw std::runtime_error(
              "SMART internal page overlaps prior leaf allocation");
        }
      }
      SmartRemoteAllocationCoverageRecord coverage_record;
      coverage_record.is_internal = true;
      coverage_record.internal = record;
      coverage_record.allocator = allocator;
      coverage_record.allocation_sequence = sequence;
      coverage_record.addr_raw = raw;
      coverage_record.bytes = smart_internal_page_full_size();
      entries.push_back(coverage_record);
    }
    internal_page_count_.fetch_add(1, std::memory_order_relaxed);
  }
}

inline void SmartRemoteAllocationAudit::record_leaf_allocation(
    r_addr leaf_addr, uint64_t bytes, const char *purpose,
    const SmartRdmaClientId &allocator) {
  if (bytes == 0 ||
      bytes > std::numeric_limits<uint64_t>::max() - leaf_addr.p_addr) {
    throw std::invalid_argument("SMART allocation audit invalid leaf range");
  }
  const uint64_t sequence =
      leaf_allocation_sequence_.fetch_add(1, std::memory_order_relaxed) + 1;
  const uint64_t leaf_end = leaf_addr.p_addr + bytes;
  for (uint64_t bucket = leaf_addr.p_addr >> 12;
       bucket <= (leaf_end - 1) >> 12; ++bucket) {
    const uint64_t token = (bucket << 8) | leaf_addr.mem_id;
    CoverageShard &coverage = coverage_shards_[shard_index(token)];
    std::lock_guard<std::mutex> guard(coverage.mutex);
    auto &entries = coverage.buckets[token];
    for (const auto &entry : entries) {
      if (!entry.is_internal) continue;
      const r_addr page_addr(entry.internal.page_addr_raw);
      const uint64_t page_end =
          page_addr.p_addr + smart_internal_page_full_size();
      if (leaf_addr.mem_id == page_addr.mem_id &&
          leaf_addr.p_addr < page_end && page_addr.p_addr < leaf_end) {
        PRINTLN(
            "SMART allocation audit new leaf/internal collision "
            "leaf_addr:{:x} leaf_bytes:{} page_addr:{:x} leaf_offset:{} "
            "purpose:{} leaf_machine:{} leaf_thread:{} leaf_coro:{} "
            "leaf_source:{} leaf_sequence:{} page_machine:{} "
            "page_thread:{} page_coro:{} page_source:{} page_sequence:{}",
            leaf_addr.to_u64(), bytes, entry.internal.page_addr_raw,
            static_cast<int64_t>(leaf_addr.p_addr) -
                static_cast<int64_t>(page_addr.p_addr),
            purpose, allocator.machine_id, allocator.thread_id,
            allocator.coro_id, allocator.source_id, sequence,
            entry.internal.allocator.machine_id,
            entry.internal.allocator.thread_id,
            entry.internal.allocator.coro_id,
            entry.internal.allocator.source_id,
            entry.internal.allocation_sequence);
        throw std::runtime_error(
            "SMART leaf allocation overlaps internal page");
      }
    }
    constexpr uint64_t kLightRetainedLeafAllocations = 2'000'000;
    if (retain_all_leaf_allocations_ ||
        sequence <= kLightRetainedLeafAllocations) {
      SmartRemoteAllocationCoverageRecord leaf_record;
      leaf_record.allocator = allocator;
      leaf_record.allocation_sequence = sequence;
      leaf_record.addr_raw = leaf_addr.to_u64();
      leaf_record.bytes = bytes;
      entries.push_back(leaf_record);
    }
  }
}

inline std::optional<SmartRemoteAllocationAuditRecord>
SmartRemoteAllocationAudit::find_internal_page(r_addr page_addr) const {
  const uint64_t raw = page_addr.to_u64();
  const Shard &shard = shards_[shard_index(raw)];
  std::lock_guard<std::mutex> guard(shard.mutex);
  const auto it = shard.pages.find(raw);
  if (it == shard.pages.end()) return std::nullopt;
  return it->second;
}

inline std::optional<SmartRemoteAllocationAuditRecord>
SmartRemoteAllocationAudit::find_internal_overlap(
    r_addr target, uint64_t write_bytes) const {
  if (write_bytes == 0 ||
      write_bytes > std::numeric_limits<uint64_t>::max() - target.p_addr) {
    return std::nullopt;
  }
  const uint64_t target_end = target.p_addr + write_bytes;
  for (uint64_t bucket = target.p_addr >> 12;
       bucket <= (target_end - 1) >> 12; ++bucket) {
    const uint64_t token = (bucket << 8) | target.mem_id;
    const CoverageShard &coverage =
        coverage_shards_[shard_index(token)];
    std::lock_guard<std::mutex> guard(coverage.mutex);
    const auto bucket_it = coverage.buckets.find(token);
    if (bucket_it == coverage.buckets.end()) continue;
    for (const auto &coverage_record : bucket_it->second) {
      if (!coverage_record.is_internal) continue;
      const auto &record = coverage_record.internal;
      const r_addr page_addr(record.page_addr_raw);
      const uint64_t page_end =
          page_addr.p_addr + smart_internal_page_full_size();
      if (target.mem_id == page_addr.mem_id &&
          target.p_addr < page_end && page_addr.p_addr < target_end) {
        return record;
      }
    }
  }
  return std::nullopt;
}

inline void SmartRemoteAllocationAudit::reject_leaf_write_to_internal(
    r_addr leaf_addr, uint64_t write_bytes, const char *purpose,
    const SmartRdmaClientId &writer) const {
  const auto internal = find_internal_overlap(leaf_addr, write_bytes);
  if (!internal.has_value()) return;
  PRINTLN(
      "SMART allocation audit leaf/internal collision addr:{:x} bytes:{} "
      "page_addr:{:x} target_offset:{} "
      "purpose:{} writer_machine:{} writer_thread:{} writer_coro:{} "
      "writer_source:{} allocator_machine:{} allocator_thread:{} "
      "allocator_coro:{} allocator_source:{} allocation_sequence:{} "
      "batch_start:{:x} page_index:{} page_count:{}",
      leaf_addr.to_u64(), write_bytes, internal->page_addr_raw,
      static_cast<int64_t>(leaf_addr.p_addr) -
          static_cast<int64_t>(r_addr(internal->page_addr_raw).p_addr),
      purpose, writer.machine_id,
      writer.thread_id, writer.coro_id, writer.source_id,
      internal->allocator.machine_id, internal->allocator.thread_id,
      internal->allocator.coro_id, internal->allocator.source_id,
      internal->allocation_sequence, internal->batch_start_raw,
      internal->page_index, internal->page_count);
  throw std::runtime_error("SMART leaf write targets internal page");
}

// SMART and DART share an aiordma QP with max_send_wr=64 among all
// coroutines of one worker thread. Keep the read-side aggregate budget at
// 60 WQEs, matching DART, while retaining the older half-queue budget for
// structural write doorbells. The latter can overlap with publication CAS
// and other write-side work and is benchmarked separately from Scan reads.
inline uint64_t smart_effective_read_doorbell_batch(
    uint64_t requested, uint64_t coro_per_thread) {
  constexpr uint64_t kReadWqesPerThread = 60;
  const uint64_t coros = coro_per_thread == 0 ? 1 : coro_per_thread;
  const uint64_t quotient = kReadWqesPerThread / coros;
  const uint64_t per_coro = quotient == 0 ? 1 : quotient;
  const uint64_t normalized = requested == 0 ? 1 : requested;
  return normalized < per_coro ? normalized : per_coro;
}

inline uint64_t smart_effective_write_doorbell_batch(
    uint64_t requested, uint64_t coro_per_thread) {
  constexpr uint64_t kWriteWqesPerThread = 32;
  const uint64_t coros = coro_per_thread == 0 ? 1 : coro_per_thread;
  const uint64_t quotient = kWriteWqesPerThread / coros;
  const uint64_t per_coro = quotient == 0 ? 1 : quotient;
  const uint64_t normalized = requested == 0 ? 1 : requested;
  return normalized < per_coro ? normalized : per_coro;
}

enum class SmartRemoteAllocKind : uint8_t {
  InternalPage,
  LeafRecord,
};

enum class SmartInternalMutationKind : uint8_t {
  FullPage,
  ReversePointer,
  Header,
  RecordEntry,
};

inline void SmartRemoteAllocationAudit::require_internal_mutation(
    r_addr target, uint64_t write_bytes, SmartInternalMutationKind kind,
    const char *purpose, const SmartRdmaClientId &writer) const {
  const auto internal = find_internal_overlap(target, write_bytes);
  bool valid = internal.has_value();
  int64_t offset = 0;
  if (internal.has_value()) {
    const r_addr page_addr(internal->page_addr_raw);
    offset = static_cast<int64_t>(target.p_addr) -
             static_cast<int64_t>(page_addr.p_addr);
    switch (kind) {
    case SmartInternalMutationKind::FullPage:
      valid = offset == 0 &&
              write_bytes == smart_internal_page_full_size() &&
              internal->allocator.machine_id == writer.machine_id &&
              internal->allocator.source_id == writer.source_id;
      break;
    case SmartInternalMutationKind::ReversePointer:
      valid = offset == static_cast<int64_t>(kSmartPageReversePointerOffset) &&
              write_bytes == sizeof(uint64_t);
      break;
    case SmartInternalMutationKind::Header:
      valid = offset == static_cast<int64_t>(kSmartPageHeaderOffset) &&
              write_bytes == sizeof(uint64_t);
      break;
    case SmartInternalMutationKind::RecordEntry:
      valid = offset >= static_cast<int64_t>(kSmartPageRecordsOffset) &&
              (offset - static_cast<int64_t>(kSmartPageRecordsOffset)) %
                      static_cast<int64_t>(sizeof(SmartInternalEntry)) ==
                  0 &&
              static_cast<uint64_t>(offset) + write_bytes <=
                  smart_internal_page_full_size() &&
              write_bytes == sizeof(SmartInternalEntry);
      break;
    }
  }
  if (valid) return;
  PRINTLN(
      "SMART internal mutation contract violation target:{:x} bytes:{} "
      "kind:{} purpose:{} offset:{} writer_machine:{} writer_thread:{} "
      "writer_coro:{} writer_source:{} owner_present:{} owner_machine:{} "
      "owner_thread:{} owner_coro:{} owner_source:{} owner_sequence:{}",
      target.to_u64(), write_bytes, static_cast<uint32_t>(kind), purpose,
      offset, writer.machine_id, writer.thread_id, writer.coro_id,
      writer.source_id, internal.has_value(),
      internal.has_value() ? internal->allocator.machine_id : 0,
      internal.has_value() ? internal->allocator.thread_id : 0,
      internal.has_value() ? internal->allocator.coro_id : 0,
      internal.has_value() ? internal->allocator.source_id : 0,
      internal.has_value() ? internal->allocation_sequence : 0);
  throw std::runtime_error("SMART internal mutation contract violation");
}

struct SmartRdmaOptions {
  r_addr root_entry = SMART_ROOT_PTR;
  r_addr start_counter = START_PTR;
  r_addr ready_epoch = START_PTR + sizeof(uint64_t);
  r_addr failure_epoch = START_PTR + 2 * sizeof(uint64_t);
  r_addr failure_info = START_PTR + 3 * sizeof(uint64_t);
  uint64_t run_epoch = 0;
  uint64_t coordination_timeout_seconds = 300;
  bool initialize_root = true;
  // Zero keeps the retry path work-conserving. Non-zero values retain the
  // legacy linear coroutine backoff for explicit ablation runs.
  uint64_t barrier_yield_us = 0;
  uint64_t max_read_retry = 100;
  uint64_t max_operation_retry = 100;
  // The effective read batch is additionally capped at 60/coro_per_thread,
  // matching DART's shared-QP budget.
  uint64_t scan_leaf_batch_max = 60;
  // Internal frames are dependency-ordered. Batching siblings speculatively
  // expands subtrees that a short scan may never reach, so keep this at one.
  uint64_t scan_node_batch_max = 1;
  bool scan_point_cache_start = true;
  bool scan_range_cache_survivors = true;
  // Internal fixed-cache records remain read-side hints. Concurrent inserts
  // can instead require an authoritative root-to-parent chain before any
  // structural CAS; exact leaf hits are still allowed for same-key updates.
  bool insert_internal_cache_starts = true;
  // Diagnostic/workaround for single-CN construction: serialize complete
  // insert operations with a coroutine-friendly process-local lock. Run-side
  // Get/Scan paths never acquire it.
  bool serialize_all_inserts = false;
  // Single-CN candidate fix: serialize split/grow operations only when they
  // hash to the same remote structural target. Ordinary empty-slot leaf CAS
  // and mutations of unrelated nodes remain concurrent. A contender restarts
  // from root after acquiring its striped lock so stale paths are not
  // published under protection.
  bool serialize_structural_mutations = false;
  // Keep the original shared-QP topology but await every structural WRITE
  // separately. This avoids interleaving multi-WQE write chains from sibling
  // coroutines; point/scan read batching is unchanged.
  bool serialize_structural_writes = false;
  // Diagnostic only. On a persistently invalid internal image, reread the
  // same authoritative remote address through the primary and independently
  // connected back QP. This distinguishes a remote-memory image from a
  // primary-QP completion/staging artifact without changing normal traffic.
  bool invalid_node_cross_qp_confirm = false;
  // Diagnostic only. Before publishing a newly written internal chain, read
  // every complete page back through the independent back QP and compare all
  // bytes. This separates incomplete initial writes from later overwrites.
  bool verify_unpublished_internal_pages = false;
  // Lower-cost candidate fence: only when a child page and its publishing
  // parent entry are on different MNs, confirm the 16-byte page identity
  // through the independent back QP before the parent CAS.
  bool verify_cross_mn_internal_prefix = false;
  // Candidate correctness guard: apply the same cross-MN publication check
  // to the entire 2064-byte page, including all unpublished child records.
  bool verify_cross_mn_internal_page = false;
};

struct SmartRdmaStats {
  static constexpr size_t kMaxMemoryNodes = 16;
  uint64_t root_entry_reads = 0;
  uint64_t root_entry_read_bytes = 0;
  uint64_t entry_reads = 0;
  uint64_t entry_read_bytes = 0;
  uint64_t node_reads = 0;
  uint64_t node_read_bytes = 0;
  uint64_t node_remain_reads = 0;
  uint64_t node_remain_read_bytes = 0;
  uint64_t leaf_record_reads = 0;
  uint64_t leaf_record_read_bytes = 0;
  uint64_t leaf_full_record_reads = 0;
  uint64_t leaf_full_record_read_bytes = 0;
  uint64_t leaf_record_size_race_retries = 0;
  uint64_t leaf_record_writes = 0;
  uint64_t leaf_record_write_bytes = 0;
  uint64_t leaf_record_single_write_completions = 0;
  uint64_t leaf_record_batched_write_wqes = 0;
  uint64_t leaf_reverse_pointer_writes = 0;
  uint64_t leaf_publish_cas = 0;
  uint64_t leaf_publish_cas_failures = 0;
  uint64_t leaf_in_place_meta_reads = 0;
  uint64_t leaf_in_place_lock_cas = 0;
  uint64_t leaf_in_place_value_writes = 0;
  uint64_t leaf_in_place_value_write_bytes = 0;
  uint64_t leaf_in_place_checksum_writes = 0;
  uint64_t leaf_in_place_unlock_writes = 0;
  uint64_t leaf_in_place_write_doorbells = 0;
  uint64_t leaf_invalidate_writes = 0;
  uint64_t internal_write_batches = 0;
  uint64_t internal_write_wqes = 0;
  uint64_t internal_write_bytes = 0;
  uint64_t internal_publish_cas = 0;
  uint64_t internal_publish_type_rebase_attempts = 0;
  uint64_t internal_publish_type_rebase_successes = 0;
  uint64_t reverse_pointer_cas = 0;
  uint64_t point_insert_cache_starts = 0;
  uint64_t point_insert_root_starts = 0;
  uint64_t point_search_cache_starts = 0;
  uint64_t point_search_root_starts = 0;
  uint64_t point_leaf_in_place_updates = 0;
  uint64_t point_leaf_copy_on_write_updates = 0;
  uint64_t point_leaf_in_place_update_retries = 0;
  uint64_t local_write_group_acquires = 0;
  uint64_t local_write_group_waits = 0;
  uint64_t local_write_group_wait_yields = 0;
  uint64_t local_write_group_publishers = 0;
  uint64_t local_write_group_combined = 0;
  uint64_t local_write_group_hash_conflicts = 0;
  uint64_t structural_lock_acquires = 0;
  uint64_t structural_lock_waits = 0;
  uint64_t structural_lock_wait_yields = 0;
  uint64_t scan_leaf_batch_requests = 0;
  uint64_t scan_leaf_batch_reads = 0;
  uint64_t scan_leaf_batch_read_bytes = 0;
  uint64_t scan_leaf_batch_records = 0;
  uint64_t scan_leaf_full_batch_reads = 0;
  uint64_t scan_leaf_full_batch_read_bytes = 0;
  uint64_t scan_node_batch_requests = 0;
  uint64_t scan_node_batch_reads = 0;
  uint64_t scan_node_batch_read_bytes = 0;
  uint64_t scan_node_batch_pages = 0;
  uint64_t scan_exact_leaf_probes = 0;
  uint64_t scan_exact_leaf_hits = 0;
  uint64_t scan_exact_leaf_used = 0;
  std::array<uint64_t, 7> scan_node_slot_widths{};
  uint64_t scan_node_remain_batch_reads = 0;
  uint64_t scan_node_remain_batch_read_bytes = 0;
  uint64_t scan_point_cache_leaf_starts = 0;
  uint64_t scan_point_cache_internal_starts = 0;
  uint64_t scan_point_cache_completed = 0;
  uint64_t scan_point_cache_exhausted = 0;
  uint64_t scan_cache_restarts = 0;
  uint64_t scan_cache_leaf_invalidations = 0;
  uint64_t scan_cache_leaf_inconsistent_restarts = 0;
  uint64_t scan_cache_node_invalidations = 0;
  uint64_t scan_cache_node_type_mismatches = 0;
  uint64_t scan_cache_boundary_mismatches = 0;
  uint64_t scan_cache_leaf_full_read_skips = 0;
  uint64_t scan_duplicate_frame_skips = 0;
  uint64_t scan_leaf_invalid_retries = 0;
  uint64_t scan_leaf_inconsistent_retries = 0;
  uint64_t scan_node_invalid_retries = 0;
  uint64_t point_leaf_invalid_retries = 0;
  uint64_t point_leaf_inconsistent_retries = 0;
  uint64_t point_node_invalid_retries = 0;
  uint64_t point_cache_leaf_invalidations = 0;
  uint64_t point_cache_node_invalidations = 0;
  uint64_t point_cache_node_type_mismatches = 0;
  uint64_t point_cache_header_mismatches = 0;
  uint64_t point_cache_write_invalidations = 0;
  uint64_t point_cache_leaf_full_read_skips = 0;
  uint64_t fixed_cache_probes = 0;
  uint64_t fixed_cache_hits = 0;
  uint64_t fixed_cache_misses = 0;
  uint64_t fixed_cache_records = 0;
  uint64_t fixed_cache_invalidations = 0;
  uint64_t fixed_cache_lookup_calls = 0;
  uint64_t fixed_cache_lookup_ns = 0;
  uint64_t fixed_cache_hit_lookup_ns = 0;
  uint64_t fixed_cache_miss_lookup_ns = 0;
  uint64_t fixed_cache_routing_bytes = 0;
  uint64_t fixed_cache_exact_slot_checks = 0;
  uint64_t fixed_cache_internal_slot_checks = 0;
  uint64_t fixed_cache_internal_fallback_steps = 0;
  std::array<uint64_t, 256> fixed_cache_hit_depth_hist{};
  uint64_t radix_cache_lookup_calls = 0;
  uint64_t radix_cache_lookup_ns = 0;
  uint64_t radix_cache_hit_lookup_ns = 0;
  uint64_t radix_cache_miss_lookup_ns = 0;
  uint64_t radix_cache_range_lookup_calls = 0;
  uint64_t radix_cache_range_lookup_ns = 0;
  uint64_t grow_node4_to8 = 0;
  uint64_t grow_node8_to16 = 0;
  uint64_t grow_node16_to32 = 0;
  uint64_t grow_node32_to64 = 0;
  uint64_t grow_node64_to128 = 0;
  uint64_t grow_node128_to256 = 0;
  uint64_t grow_insert_behind_probes = 0;
  uint64_t grow_insert_behind_successes = 0;
  uint64_t grow_type_cas_batches = 0;
  uint64_t grow_type_cas_wqes = 0;
  uint64_t grow_type_cas_retries = 0;
  uint64_t leaf_collision_splits = 0;
  uint64_t compressed_prefix_splits = 0;
  uint64_t remote_alloc_ops = 0;
  uint64_t remote_alloc_requested_bytes = 0;
  uint64_t remote_alloc_aligned_bytes = 0;
  uint64_t internal_alloc_ops = 0;
  uint64_t internal_alloc_pages = 0;
  uint64_t internal_alloc_requested_bytes = 0;
  uint64_t internal_alloc_aligned_bytes = 0;
  uint64_t leaf_alloc_ops = 0;
  uint64_t leaf_alloc_requested_bytes = 0;
  uint64_t leaf_alloc_aligned_bytes = 0;
  std::array<uint64_t, kMaxMemoryNodes> read_ops_by_mn{};
  // Physical data-path waits; coordination methods live in runtime/ and do
  // not increment these counters. Lifetime init calls are removed by deltas.
  uint64_t rdma_await_stages = 0;
  uint64_t rdma_atomic_wqes = 0;
  uint64_t coordination_read_wqes = 0, coordination_write_wqes = 0;
  uint64_t coordination_read_bytes = 0, coordination_write_bytes = 0;

  void account_coordination_reads(const std::vector<SingleRead>& reads) {
    coordination_read_wqes += reads.size();
    for (const auto& read : reads) coordination_read_bytes += std::get<2>(read);
  }
  std::array<uint64_t, kMaxMemoryNodes> read_bytes_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> write_ops_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> write_bytes_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> remote_alloc_ops_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> remote_alloc_aligned_bytes_by_mn{};

  void merge(const SmartRdmaStats &other) {
    rdma_await_stages += other.rdma_await_stages;
    rdma_atomic_wqes += other.rdma_atomic_wqes;
    coordination_read_wqes += other.coordination_read_wqes;
    coordination_write_wqes += other.coordination_write_wqes;
    coordination_read_bytes += other.coordination_read_bytes;
    coordination_write_bytes += other.coordination_write_bytes;
    root_entry_reads += other.root_entry_reads;
    root_entry_read_bytes += other.root_entry_read_bytes;
    entry_reads += other.entry_reads;
    entry_read_bytes += other.entry_read_bytes;
    node_reads += other.node_reads;
    node_read_bytes += other.node_read_bytes;
    node_remain_reads += other.node_remain_reads;
    node_remain_read_bytes += other.node_remain_read_bytes;
    leaf_record_reads += other.leaf_record_reads;
    leaf_record_read_bytes += other.leaf_record_read_bytes;
    leaf_full_record_reads += other.leaf_full_record_reads;
    leaf_full_record_read_bytes += other.leaf_full_record_read_bytes;
    leaf_record_size_race_retries += other.leaf_record_size_race_retries;
    leaf_record_writes += other.leaf_record_writes;
    leaf_record_write_bytes += other.leaf_record_write_bytes;
    leaf_record_single_write_completions +=
        other.leaf_record_single_write_completions;
    leaf_record_batched_write_wqes +=
        other.leaf_record_batched_write_wqes;
    leaf_reverse_pointer_writes += other.leaf_reverse_pointer_writes;
    leaf_publish_cas += other.leaf_publish_cas;
    leaf_publish_cas_failures += other.leaf_publish_cas_failures;
    leaf_in_place_meta_reads += other.leaf_in_place_meta_reads;
    leaf_in_place_lock_cas += other.leaf_in_place_lock_cas;
    leaf_in_place_value_writes += other.leaf_in_place_value_writes;
    leaf_in_place_value_write_bytes +=
        other.leaf_in_place_value_write_bytes;
    leaf_in_place_checksum_writes += other.leaf_in_place_checksum_writes;
    leaf_in_place_unlock_writes += other.leaf_in_place_unlock_writes;
    leaf_in_place_write_doorbells += other.leaf_in_place_write_doorbells;
    leaf_invalidate_writes += other.leaf_invalidate_writes;
    internal_write_batches += other.internal_write_batches;
    internal_write_wqes += other.internal_write_wqes;
    internal_write_bytes += other.internal_write_bytes;
    internal_publish_cas += other.internal_publish_cas;
    internal_publish_type_rebase_attempts +=
        other.internal_publish_type_rebase_attempts;
    internal_publish_type_rebase_successes +=
        other.internal_publish_type_rebase_successes;
    reverse_pointer_cas += other.reverse_pointer_cas;
    point_insert_cache_starts += other.point_insert_cache_starts;
    point_insert_root_starts += other.point_insert_root_starts;
    point_search_cache_starts += other.point_search_cache_starts;
    point_search_root_starts += other.point_search_root_starts;
    point_leaf_in_place_updates += other.point_leaf_in_place_updates;
    point_leaf_copy_on_write_updates +=
        other.point_leaf_copy_on_write_updates;
    point_leaf_in_place_update_retries +=
        other.point_leaf_in_place_update_retries;
    local_write_group_acquires += other.local_write_group_acquires;
    local_write_group_waits += other.local_write_group_waits;
    local_write_group_wait_yields += other.local_write_group_wait_yields;
    local_write_group_publishers += other.local_write_group_publishers;
    local_write_group_combined += other.local_write_group_combined;
    local_write_group_hash_conflicts +=
        other.local_write_group_hash_conflicts;
    structural_lock_acquires += other.structural_lock_acquires;
    structural_lock_waits += other.structural_lock_waits;
    structural_lock_wait_yields += other.structural_lock_wait_yields;
    scan_leaf_batch_requests += other.scan_leaf_batch_requests;
    scan_leaf_batch_reads += other.scan_leaf_batch_reads;
    scan_leaf_batch_read_bytes += other.scan_leaf_batch_read_bytes;
    scan_leaf_batch_records += other.scan_leaf_batch_records;
    scan_leaf_full_batch_reads += other.scan_leaf_full_batch_reads;
    scan_leaf_full_batch_read_bytes +=
        other.scan_leaf_full_batch_read_bytes;
    scan_node_batch_requests += other.scan_node_batch_requests;
    scan_node_batch_reads += other.scan_node_batch_reads;
    scan_node_batch_read_bytes += other.scan_node_batch_read_bytes;
    scan_node_batch_pages += other.scan_node_batch_pages;
    scan_exact_leaf_probes += other.scan_exact_leaf_probes;
    scan_exact_leaf_hits += other.scan_exact_leaf_hits;
    scan_exact_leaf_used += other.scan_exact_leaf_used;
    for (size_t i = 0; i < scan_node_slot_widths.size(); ++i)
      scan_node_slot_widths[i] += other.scan_node_slot_widths[i];
    scan_node_remain_batch_reads += other.scan_node_remain_batch_reads;
    scan_node_remain_batch_read_bytes +=
        other.scan_node_remain_batch_read_bytes;
    scan_point_cache_leaf_starts += other.scan_point_cache_leaf_starts;
    scan_point_cache_internal_starts += other.scan_point_cache_internal_starts;
    scan_point_cache_completed += other.scan_point_cache_completed;
    scan_point_cache_exhausted += other.scan_point_cache_exhausted;
    scan_cache_restarts += other.scan_cache_restarts;
    scan_cache_leaf_invalidations +=
        other.scan_cache_leaf_invalidations;
    scan_cache_leaf_inconsistent_restarts +=
        other.scan_cache_leaf_inconsistent_restarts;
    scan_cache_node_invalidations +=
        other.scan_cache_node_invalidations;
    scan_cache_node_type_mismatches +=
        other.scan_cache_node_type_mismatches;
    scan_cache_boundary_mismatches +=
        other.scan_cache_boundary_mismatches;
    scan_cache_leaf_full_read_skips +=
        other.scan_cache_leaf_full_read_skips;
    scan_duplicate_frame_skips += other.scan_duplicate_frame_skips;
    scan_leaf_invalid_retries += other.scan_leaf_invalid_retries;
    scan_leaf_inconsistent_retries +=
        other.scan_leaf_inconsistent_retries;
    scan_node_invalid_retries += other.scan_node_invalid_retries;
    point_leaf_invalid_retries += other.point_leaf_invalid_retries;
    point_leaf_inconsistent_retries +=
        other.point_leaf_inconsistent_retries;
    point_node_invalid_retries += other.point_node_invalid_retries;
    point_cache_leaf_invalidations +=
        other.point_cache_leaf_invalidations;
    point_cache_node_invalidations +=
        other.point_cache_node_invalidations;
    point_cache_node_type_mismatches +=
        other.point_cache_node_type_mismatches;
    point_cache_header_mismatches +=
        other.point_cache_header_mismatches;
    point_cache_write_invalidations +=
        other.point_cache_write_invalidations;
    point_cache_leaf_full_read_skips +=
        other.point_cache_leaf_full_read_skips;
    fixed_cache_probes += other.fixed_cache_probes;
    fixed_cache_hits += other.fixed_cache_hits;
    fixed_cache_misses += other.fixed_cache_misses;
    fixed_cache_records += other.fixed_cache_records;
    fixed_cache_invalidations += other.fixed_cache_invalidations;
    fixed_cache_lookup_calls += other.fixed_cache_lookup_calls;
    fixed_cache_lookup_ns += other.fixed_cache_lookup_ns;
    fixed_cache_hit_lookup_ns += other.fixed_cache_hit_lookup_ns;
    fixed_cache_miss_lookup_ns += other.fixed_cache_miss_lookup_ns;
    fixed_cache_routing_bytes += other.fixed_cache_routing_bytes;
    fixed_cache_exact_slot_checks += other.fixed_cache_exact_slot_checks;
    fixed_cache_internal_slot_checks +=
        other.fixed_cache_internal_slot_checks;
    fixed_cache_internal_fallback_steps +=
        other.fixed_cache_internal_fallback_steps;
    for (size_t depth = 0; depth < fixed_cache_hit_depth_hist.size();
         ++depth) {
      fixed_cache_hit_depth_hist[depth] +=
          other.fixed_cache_hit_depth_hist[depth];
    }
    radix_cache_lookup_calls += other.radix_cache_lookup_calls;
    radix_cache_lookup_ns += other.radix_cache_lookup_ns;
    radix_cache_hit_lookup_ns += other.radix_cache_hit_lookup_ns;
    radix_cache_miss_lookup_ns += other.radix_cache_miss_lookup_ns;
    radix_cache_range_lookup_calls += other.radix_cache_range_lookup_calls;
    radix_cache_range_lookup_ns += other.radix_cache_range_lookup_ns;
    grow_node4_to8 += other.grow_node4_to8;
    grow_node8_to16 += other.grow_node8_to16;
    grow_node16_to32 += other.grow_node16_to32;
    grow_node32_to64 += other.grow_node32_to64;
    grow_node64_to128 += other.grow_node64_to128;
    grow_node128_to256 += other.grow_node128_to256;
    grow_insert_behind_probes += other.grow_insert_behind_probes;
    grow_insert_behind_successes += other.grow_insert_behind_successes;
    grow_type_cas_batches += other.grow_type_cas_batches;
    grow_type_cas_wqes += other.grow_type_cas_wqes;
    grow_type_cas_retries += other.grow_type_cas_retries;
    leaf_collision_splits += other.leaf_collision_splits;
    compressed_prefix_splits += other.compressed_prefix_splits;
    remote_alloc_ops += other.remote_alloc_ops;
    remote_alloc_requested_bytes += other.remote_alloc_requested_bytes;
    remote_alloc_aligned_bytes += other.remote_alloc_aligned_bytes;
    internal_alloc_ops += other.internal_alloc_ops;
    internal_alloc_pages += other.internal_alloc_pages;
    internal_alloc_requested_bytes += other.internal_alloc_requested_bytes;
    internal_alloc_aligned_bytes += other.internal_alloc_aligned_bytes;
    leaf_alloc_ops += other.leaf_alloc_ops;
    leaf_alloc_requested_bytes += other.leaf_alloc_requested_bytes;
    leaf_alloc_aligned_bytes += other.leaf_alloc_aligned_bytes;
    for (size_t mem_id = 0; mem_id < kMaxMemoryNodes; ++mem_id) {
      read_ops_by_mn[mem_id] += other.read_ops_by_mn[mem_id];
      read_bytes_by_mn[mem_id] += other.read_bytes_by_mn[mem_id];
      write_ops_by_mn[mem_id] += other.write_ops_by_mn[mem_id];
      write_bytes_by_mn[mem_id] += other.write_bytes_by_mn[mem_id];
      remote_alloc_ops_by_mn[mem_id] += other.remote_alloc_ops_by_mn[mem_id];
      remote_alloc_aligned_bytes_by_mn[mem_id] +=
          other.remote_alloc_aligned_bytes_by_mn[mem_id];
    }
  }
};

inline bool smart_merge_unique_per_mn_io(
    SmartRdmaStats &result, const void *context_identity,
    const rdma_ctx_per_mn_stats &io,
    std::unordered_set<const void *> &seen_contexts) {
  if (!seen_contexts.insert(context_identity).second) return false;
  for (size_t mem_id = 0; mem_id < SmartRdmaStats::kMaxMemoryNodes;
       ++mem_id) {
    result.read_ops_by_mn[mem_id] += io.read_ops[mem_id];
    result.read_bytes_by_mn[mem_id] += io.read_bytes[mem_id];
    result.write_ops_by_mn[mem_id] += io.write_ops[mem_id];
    result.write_bytes_by_mn[mem_id] += io.write_bytes[mem_id];
  }
  return true;
}

struct SmartReadNodeResult {
  bool is_valid = false;
  bool type_correct = true;
  SmartInternalPage *page = nullptr;
};

struct SmartLeafRecordView {
  bool is_valid = false;
  r_addr leaf_addr = r_addr::Null();
  uint64_t record_size = 0;
  SmartLeafRecordHeader *header = nullptr;
  mart::Key key;
  mart::Value value;
};

struct SmartInsertLeafResult {
  bool inserted = false;
  r_addr leaf_addr = r_addr::Null();
  SmartInternalEntry observed;
};

struct SmartInsertInternResult {
  bool inserted = false;
  SmartInternalEntry observed;
};

struct SmartInsertBehindResult {
  bool inserted = false;
  uint16_t slot = 0;
  SmartInternalEntry observed;
};

struct SmartStructureBucketStats {
  std::array<uint64_t, 8> nodes_by_type{};
  std::array<uint64_t, 257> occupancy_hist{};
  uint64_t internal_nodes = 0;
  uint64_t capacity_entries = 0;
  uint64_t occupied_entries = 0;
  uint64_t leaf_entries = 0;
  uint64_t internal_entries = 0;
  uint64_t compressed_partial_bytes = 0;

  void record_node(SmartNodeType type, uint16_t capacity, uint16_t occupied,
                   uint16_t leaves, uint16_t internals,
                   uint8_t partial_len);
};

struct SmartStructureStats {
  std::array<SmartStructureBucketStats, 256> depth{};
  std::array<SmartStructureBucketStats, 8> type{};
  SmartStructureBucketStats total;
  uint64_t root_leaf_entries = 0;
  uint64_t invalid_nodes = 0;
  uint64_t reachable_internal_bytes = 0;
  uint64_t reachable_leaf_record_bytes = 0;
  uint64_t unknown_leaf_record_lengths = 0;
  uint32_t max_depth = 0;
};

r_addr smart_to_r_addr(SmartRemoteAddress addr);
r_addr smart_to_r_addr(SmartInternalEntry entry);
SmartRemoteAddress smart_from_r_addr(r_addr addr);

uint64_t smart_leaf_checksum(const char *payload, uint64_t payload_len);
void smart_build_leaf_record(char *record, mart::Key key, mart::Value value,
                             r_addr ptr_to_entry);
bool smart_leaf_record_is_consistent(const char *record,
                                     uint64_t record_size);

// 每个 OS thread / coroutine 持有一个 SmartRdmaClient。它封装当前
// coroutine 使用的 rdma_ctx、临时 buffer allocator、远端 allocator、可选
// local lock table 和可选 search-path cache。所有外部操作都返回 task<>，
// 调用方传入的 Slice 只需要在本次 co_await 操作期间保持有效；跨本地锁等待
// 时 client 会主动拷贝 key/value 到 OwnedBytes。
class SmartRdmaClient {
 public:
  dmindex::perf::Perf perf; // owned by this source/coroutine; reset at phase boundaries
public:
  SmartRdmaClient(SmartRdmaClientId id, rdma_client *worker, rdma_ctx *ctx,
                  BufferAlloc *buffer_alloc, RAlloc *remote_alloc,
                  SmartRdmaOptions options = {},
                  SmartLocalLockTable *local_lock_table = nullptr,
                  SmartRadixCache *radix_cache = nullptr,
                  SmartFixedEntryCache *fixed_entry_cache = nullptr,
                  SmartRemoteAllocationAudit *remote_allocation_audit =
                      nullptr,
                  SmartInternalProvenance *internal_provenance = nullptr);

  const SmartRdmaClientId &id() const { return id_; }
  SmartRdmaStats stats() const { return stats_; }
  const rdma_ctx *rdma_context() const { return ctx_; }
  const rdma_ctx_per_mn_stats &per_mn_io_stats() const {
    return ctx_->per_mn_stats();
  }
  SmartRadixCacheStats radix_cache_stats() const {
    return radix_cache_stats_;
  }
  void reset_radix_cache_stats() {
    radix_cache_stats_ = SmartRadixCacheStats{};
  }
  void set_radix_cache_enabled(bool enabled) {
    radix_cache_enabled_.store(enabled, std::memory_order_release);
  }
  void set_radix_cache_stats_enabled(bool enabled) {
    radix_cache_stats_enabled_ = enabled;
  }
  void set_radix_cache_latency_stats_enabled(bool enabled) {
    radix_cache_latency_stats_enabled_ = enabled;
  }
  void set_fixed_cache_latency_stats_enabled(bool enabled) {
    fixed_cache_latency_stats_enabled_ = enabled;
  }
  void set_scan_point_cache_start(bool point) {
    options_.scan_point_cache_start = point;
  }
  void set_coordination_stage(mart_rdma::CoordinationStage stage) {
    coordination_stage_.store(stage, std::memory_order_release);
  }

  task<> init();
  task<> start();
  task<> stop();
  task<> publish_coordination_failure();

  // 对外的 SMART 操作入口。insert 语义包含 update/overwrite；search 返回
  // value 的 OwnedBytes 拷贝；scan 返回从 start 开始、按原始 key 字典序递增
  // 的最多 count 条 KVPair。
  task<> insert(mart::Key key, mart::Value value);
  task<std::optional<mart::OwnedBytes>> search(mart::Key key);
  task<std::vector<mart::KVPair>> scan(mart::Key start, size_t count);
  // Quiescent, post-phase audit. It traverses only reachable internal pages;
  // leaf entries are counted from parent slots, so no KV record reads are
  // needed. The caller must run it outside the benchmark timing interval.
  task<SmartStructureStats> audit_structure();

  // 下列 helper 暴露给测试和迁移审计使用。真实业务路径应从
  // insert/search/scan 进入；上层状态机会根据 helper 返回的 stale/invalid
  // 结果决定重读 parent entry、失效 cache 或继续向下。
  task<SmartInternalEntry> read_root_entry();
  task<SmartReadNodeResult> read_node(SmartInternalEntry &entry_to_node,
                                      r_addr ptr_to_entry, uint32_t depth,
                                      bool from_cache);
  task<SmartLeafRecordView> read_leaf_record(SmartInternalEntry entry_to_leaf,
                                             r_addr ptr_to_entry,
                                             bool from_cache);
  task<SmartInsertLeafResult>
  insert_leaf(mart::Key key, mart::Value value, r_addr &leaf_addr,
              uint8_t partial_key, r_addr ptr_to_entry,
              SmartInternalEntry old_entry);

private:
  // unlocked 版本是原版/Old SMART 风格的 coroutine 状态机：一次远端
  // read/write/CAS 后根据 observed value 决定继续向下、重试当前 entry 或从 root
  // 重新校验。外层 insert/search 只负责 local lock table 的 delegation/combining。
  task<> insert_unlocked(mart::Key key, mart::Value value);
  task<std::optional<mart::OwnedBytes>> search_unlocked(mart::Key key);
  task<SmartInternalEntry> read_entry(r_addr ptr_to_entry);
  task<SmartInsertLeafResult>
  replace_leaf_record(mart::Key key, mart::Value value, uint8_t partial_key,
                      r_addr ptr_to_entry, SmartInternalEntry old_entry);
  task<bool> update_leaf_record_in_place(const SmartLeafRecordView &leaf,
                                         mart::Value value);
  task<SmartInsertInternResult>
  insert_intern_node(mart::Key key, mart::Value value, uint32_t depth,
                     r_addr &leaf_addr, uint32_t partial_len,
                     uint8_t diff_partial, r_addr ptr_to_entry,
                     SmartInternalEntry old_entry);
  task<SmartInsertBehindResult>
  insert_behind(mart::Key key, mart::Value value, r_addr &leaf_addr,
                uint8_t partial_key, SmartNodeType node_type,
                r_addr node_records_addr);
  task<> cas_node_type(SmartNodeType next_type, r_addr ptr_to_entry,
                       SmartInternalEntry entry_to_node, SmartHeader header);
  task<> cas_header(r_addr header_addr, SmartHeader old_header,
                    SmartHeader new_header);
  task<> invalidate_leaf(r_addr leaf_addr);
  r_addr allocate_remote_or_abort(uint64_t size, const char *purpose,
                                  SmartRemoteAllocKind kind);
  void audit_internal_mutation(r_addr target, uint64_t write_bytes,
                               SmartInternalMutationKind kind,
                               const char *purpose,
                               bool allow_root_entry = false) const;
  task<> wait_barrier_value(uint64_t expected);
  task<> check_coordination_failure(const char *waiting_for,
                                    uint64_t *failure_epoch,
                                    uint64_t *failure_info);
  task<> yield_backoff(uint64_t retry_count);
  SmartRadixCache *active_radix_cache() const {
    if (!radix_cache_enabled_.load(std::memory_order_acquire)) {
      return nullptr;
    }
    return radix_cache_;
  }
  SmartRadixCacheStats *active_radix_cache_stats() {
    // cache 诊断统计是每个 client/coroutine 的普通 u64，只能在 worker 停止
    // 后汇总；不要在 cache 热路径恢复共享 atomic 计数。
    return radix_cache_stats_enabled_ ? &radix_cache_stats_ : nullptr;
  }

  SmartRdmaClientId id_;
  rdma_client *worker_ = nullptr;
  rdma_ctx *ctx_ = nullptr;
  BufferAlloc *buffer_alloc_ = nullptr;
  RAlloc *remote_alloc_ = nullptr;
  SmartRdmaOptions options_;
  std::atomic<mart_rdma::CoordinationStage> coordination_stage_{
      mart_rdma::CoordinationStage::Initialize};
  SmartLocalLockTable *local_lock_table_ = nullptr;
  SmartRadixCache *radix_cache_ = nullptr;
  SmartFixedEntryCache *fixed_entry_cache_ = nullptr;
  SmartRemoteAllocationAudit *remote_allocation_audit_ = nullptr;
  SmartInternalProvenance *internal_provenance_ = nullptr;
  uint64_t invalid_node_cross_qp_confirmations_ = 0;
  std::atomic<bool> radix_cache_enabled_{true};
  bool radix_cache_stats_enabled_ = false;
  bool radix_cache_latency_stats_enabled_ = false;
  bool fixed_cache_latency_stats_enabled_ = false;
  SmartRadixCacheStats radix_cache_stats_;
  SmartRdmaStats stats_;
};

} // namespace smart_index
