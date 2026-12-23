#include "smart/smart_rdma_client.h"

#include "smart/smart_local_lock_table.h"
#include "smart/smart_radix_cache.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <map>
#include <string>
#include <unordered_set>
#include <vector>

namespace smart_index {

namespace {

std::atomic<bool> g_smart_global_insert_lock{false};
constexpr size_t kSmartStructuralLockSlots = 1U << 16;
std::array<std::atomic<bool>, kSmartStructuralLockSlots>
    g_smart_structural_mutation_locks{};

size_t smart_structural_lock_slot(r_addr target) {
  uint64_t value = target.to_u64();
  value ^= value >> 33;
  value *= 0xff51afd7ed558ccdULL;
  value ^= value >> 33;
  return static_cast<size_t>(value) & (kSmartStructuralLockSlots - 1);
}

struct SmartGlobalInsertGuard {
  std::atomic<bool> *lock = nullptr;
  void release() {
    if (lock != nullptr) {
      lock->store(false, std::memory_order_release);
      lock = nullptr;
    }
  }
  ~SmartGlobalInsertGuard() { release(); }
};

size_t smart_node_type_index(SmartNodeType type) {
  return static_cast<size_t>(type);
}

std::string smart_debug_key_hex(mart::Key key) {
  constexpr size_t kMaxBytes = 64;
  constexpr char kHex[] = "0123456789abcdef";
  const size_t bytes =
      static_cast<size_t>(std::min<uint64_t>(key.len, kMaxBytes));
  std::string encoded;
  encoded.reserve(bytes * 2 + (key.len > kMaxBytes ? 3 : 0));
  for (size_t i = 0; i < bytes; ++i) {
    const uint8_t byte = static_cast<uint8_t>(key.data[i]);
    encoded.push_back(kHex[byte >> 4]);
    encoded.push_back(kHex[byte & 0x0f]);
  }
  if (key.len > kMaxBytes) encoded.append("...");
  return encoded;
}

} // namespace

void SmartStructureBucketStats::record_node(
    SmartNodeType type, uint16_t capacity, uint16_t occupied,
    uint16_t leaves, uint16_t internals, uint8_t partial_len) {
  const size_t type_index = smart_node_type_index(type);
  if (type_index < nodes_by_type.size()) ++nodes_by_type[type_index];
  ++internal_nodes;
  capacity_entries += capacity;
  occupied_entries += occupied;
  leaf_entries += leaves;
  internal_entries += internals;
  compressed_partial_bytes += partial_len;
  ++occupancy_hist[std::min<size_t>(occupied, occupancy_hist.size() - 1)];
}

namespace {

uint64_t leaf_payload_size(const SmartLeafRecordHeader &header) {
  return static_cast<uint64_t>(header.key_len) + header.value_len;
}

mart::Key leaf_key(char *record, const SmartLeafRecordHeader &header) {
  return mart::Key(record + sizeof(SmartLeafRecordHeader), header.key_len);
}

mart::Value leaf_value(char *record, const SmartLeafRecordHeader &header) {
  return mart::Value(record + sizeof(SmartLeafRecordHeader) + header.key_len,
                     header.value_len);
}

bool leaf_header_is_valid(const SmartLeafRecordHeader &header,
                          r_addr ptr_to_entry, bool from_cache) {
  return header.valid != 0 &&
         (!from_cache || header.reverse_pointer == ptr_to_entry.to_u64());
}

void record_smart_grow_transition(SmartRdmaStats &stats,
                                  SmartNodeType from,
                                  SmartNodeType to) {
  if (from == SmartNodeType::Node4 && to == SmartNodeType::Node8)
    ++stats.grow_node4_to8;
  else if (from == SmartNodeType::Node8 && to == SmartNodeType::Node16)
    ++stats.grow_node8_to16;
  else if (from == SmartNodeType::Node16 && to == SmartNodeType::Node32)
    ++stats.grow_node16_to32;
  else if (from == SmartNodeType::Node32 && to == SmartNodeType::Node64)
    ++stats.grow_node32_to64;
  else if (from == SmartNodeType::Node64 && to == SmartNodeType::Node128)
    ++stats.grow_node64_to128;
  else if (from == SmartNodeType::Node128 && to == SmartNodeType::Node256)
    ++stats.grow_node128_to256;
}

struct SmartLeafMetaWord {
  uint8_t valid = 0;
  uint8_t lock = 0;
  uint16_t reserved = 0;
  uint32_t control_reserved = 0;
};

uint64_t smart_leaf_meta_word(uint8_t valid, uint8_t lock, uint16_t reserved,
                              uint32_t control_reserved) {
  return static_cast<uint64_t>(valid) |
         (static_cast<uint64_t>(lock) << 8) |
         (static_cast<uint64_t>(reserved) << 16) |
         (static_cast<uint64_t>(control_reserved) << 32);
}

uint64_t smart_leaf_meta_word(const SmartLeafRecordHeader &header) {
  return smart_leaf_meta_word(header.valid, header.lock, header.reserved,
                              header.control_reserved);
}

SmartLeafMetaWord smart_leaf_meta_word_decode(uint64_t word) {
  SmartLeafMetaWord meta;
  meta.valid = static_cast<uint8_t>(word & 0xFFULL);
  meta.lock = static_cast<uint8_t>((word >> 8) & 0xFFULL);
  meta.reserved = static_cast<uint16_t>((word >> 16) & 0xFFFFULL);
  meta.control_reserved = static_cast<uint32_t>(word >> 32);
  return meta;
}

bool smart_leaf_meta_matches_update(SmartLeafMetaWord meta) {
  return meta.valid != 0;
}

bool key_equal(mart::Key lhs, mart::Key rhs) {
  return lhs.len == rhs.len &&
         (lhs.len == 0 ||
          std::memcmp(lhs.data, rhs.data, static_cast<size_t>(lhs.len)) == 0);
}

bool node_type_at_least(SmartNodeType lhs, SmartNodeType rhs) {
  return smart_node_slot_count(lhs) >= smart_node_slot_count(rhs);
}

// scan 使用显式栈而不是递归：每个 frame 表示一个 parent entry 指向的 child
// leaf/internal node。lower_bound_border 表示当前 subtree 仍贴着 scan(start) 的
// 左边界，必须继续比较 header/child partial 来剪掉 `< start` 的分支。
// from_cache/cache_handle 只在 cache phase 使用，后续 root fallback 会重新从
// root 读远端树补齐或校验。
struct SmartScanFrame {
  SmartScanFrame(SmartInternalEntry entry_, r_addr ptr_to_entry_,
                 uint32_t depth_, bool lower_bound_border_,
                 uint64_t retry_count_, bool from_cache_ = false,
                 SmartRadixCacheHandle cache_handle_ = {},
                 bool from_fixed_cache_ = false,
                 SmartFixedEntryCacheRecord fixed_cache_record_ = {})
      : entry(entry_), ptr_to_entry(ptr_to_entry_), depth(depth_),
        lower_bound_border(lower_bound_border_),
        retry_count(retry_count_), from_cache(from_cache_),
        cache_handle(cache_handle_), from_fixed_cache(from_fixed_cache_),
        fixed_cache_record(fixed_cache_record_) {}

  SmartInternalEntry entry;
  r_addr ptr_to_entry = r_addr::Null();
  uint32_t depth = 1;
  bool lower_bound_border = true;
  uint64_t retry_count = 0;
  bool from_cache = false;
  SmartRadixCacheHandle cache_handle;
  bool from_fixed_cache = false;
  SmartFixedEntryCacheRecord fixed_cache_record;
};

struct SmartScanChild {
  SmartScanChild(SmartInternalEntry entry_, r_addr ptr_to_entry_,
                 bool lower_bound_border_)
      : entry(entry_), ptr_to_entry(ptr_to_entry_),
        lower_bound_border(lower_bound_border_) {}

  SmartInternalEntry entry;
  r_addr ptr_to_entry = r_addr::Null();
  bool lower_bound_border = true;
};

} // namespace

r_addr smart_to_r_addr(SmartRemoteAddress addr) {
  return r_addr(addr.mem_id(), addr.p_addr());
}

r_addr smart_to_r_addr(SmartInternalEntry entry) {
  return r_addr(entry.mem_id(), entry.p_addr());
}

SmartRemoteAddress smart_from_r_addr(r_addr addr) {
  return SmartRemoteAddress::pack(addr.mem_id, addr.p_addr);
}

uint64_t smart_leaf_checksum(const char *payload, uint64_t payload_len) {
  return crc64(payload, static_cast<size_t>(payload_len));
}

void smart_build_leaf_record(char *record, mart::Key key, mart::Value value,
                             r_addr ptr_to_entry) {
  // leaf record 中保存原始 key/value bytes；routing escape 只用于
  // SmartHeader/SmartInternalEntry partial，不写入 leaf。
  assert(key.len <= std::numeric_limits<uint32_t>::max());
  assert(value.len <= std::numeric_limits<uint32_t>::max());

  const uint64_t record_size = smart_leaf_record_size(key.len, value.len);
  std::memset(record, 0, static_cast<size_t>(record_size));

  auto *header = reinterpret_cast<SmartLeafRecordHeader *>(record);
  header->reverse_pointer = ptr_to_entry.to_u64();
  header->key_len = static_cast<uint32_t>(key.len);
  header->value_len = static_cast<uint32_t>(value.len);
  header->valid = 1;
  header->lock = 0;

  char *payload = record + sizeof(SmartLeafRecordHeader);
  if (key.len > 0) {
    std::memcpy(payload, key.data, static_cast<size_t>(key.len));
  }
  if (value.len > 0) {
    std::memcpy(payload + key.len, value.data,
                static_cast<size_t>(value.len));
  }
  header->checksum = smart_leaf_checksum(payload, key.len + value.len);
}

bool smart_leaf_record_is_consistent(const char *record, uint64_t record_size) {
  if (record_size < sizeof(SmartLeafRecordHeader)) {
    return false;
  }
  const auto *header =
      reinterpret_cast<const SmartLeafRecordHeader *>(record);
  const uint64_t expected_size =
      smart_leaf_record_size(header->key_len, header->value_len);
  if (record_size < expected_size) {
    return false;
  }
  const char *payload = record + sizeof(SmartLeafRecordHeader);
  return header->checksum ==
         smart_leaf_checksum(payload, leaf_payload_size(*header));
}

SmartRdmaClient::SmartRdmaClient(SmartRdmaClientId id, rdma_client *worker,
                                 rdma_ctx *ctx, BufferAlloc *buffer_alloc,
                                 RAlloc *remote_alloc,
                                 SmartRdmaOptions options,
                                 SmartLocalLockTable *local_lock_table,
                                 SmartRadixCache *radix_cache,
                                 SmartFixedEntryCache *fixed_entry_cache,
                                 SmartRemoteAllocationAudit *
                                     remote_allocation_audit,
                                 SmartInternalProvenance *
                                     internal_provenance)
    : id_(id), worker_(worker), ctx_(ctx), buffer_alloc_(buffer_alloc),
      remote_alloc_(remote_alloc), options_(options),
      local_lock_table_(local_lock_table), radix_cache_(radix_cache),
      fixed_entry_cache_(fixed_entry_cache),
      remote_allocation_audit_(remote_allocation_audit),
      internal_provenance_(internal_provenance) {
  assert(worker_ != nullptr);
  assert(ctx_ != nullptr);
  assert(buffer_alloc_ != nullptr);
  assert(remote_alloc_ != nullptr);
}

void SmartRdmaClient::audit_internal_mutation(
    r_addr target, uint64_t write_bytes, SmartInternalMutationKind kind,
    const char *purpose, bool allow_root_entry) const {
  if (remote_allocation_audit_ == nullptr) return;
  if (allow_root_entry && target == options_.root_entry) return;
  remote_allocation_audit_->require_internal_mutation(
      target, write_bytes, kind, purpose, id_);
}

task<> SmartRdmaClient::init() {
  if (id_.global_id != 0) {
    if (options_.run_epoch == 0) {
      co_return;
    }
    auto *observed_epoch = buffer_alloc_->alloc<uint64_t>(1, true);
    auto *failure_epoch = buffer_alloc_->alloc<uint64_t>(1, true);
    auto *failure_info = buffer_alloc_->alloc<uint64_t>(1, true);
    const auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::seconds(options_.coordination_timeout_seconds);
    do {
      ++stats_.rdma_await_stages;
      auto rdma_read_perf_0 = perf.Start(dmindex::perf::Metric::Read);
      co_await dmindex::rdma::Transport(*ctx_).read(options_.ready_epoch, observed_epoch,
                          sizeof(uint64_t));
      perf.Stop(rdma_read_perf_0);
      if (*observed_epoch != options_.run_epoch) {
        co_await check_coordination_failure("ready epoch", failure_epoch,
                                            failure_info);
        if (std::chrono::steady_clock::now() >= deadline) {
          throw mart_rdma::CoordinationError(
              "SMART ready epoch timeout: expected=" +
              std::to_string(options_.run_epoch) + " observed=" +
              std::to_string(*observed_epoch));
        }
        co_await worker_->yield();
      }
    } while (*observed_epoch != options_.run_epoch);
    co_return;
  }

  auto *ready_value = buffer_alloc_->alloc<uint64_t>(1, true);
  *ready_value = 0;
  ++stats_.rdma_await_stages;
  auto rdma_perf_0 = perf.Start(dmindex::perf::Metric::Write);
  co_await ctx_->write(options_.ready_epoch, ready_value, sizeof(uint64_t));
  perf.Stop(rdma_perf_0);

  auto *failure_value = buffer_alloc_->alloc<uint64_t>(1, true);
  *failure_value = 0;
  ++stats_.rdma_await_stages;
  auto rdma_perf_1 = perf.Start(dmindex::perf::Metric::Write);
  co_await ctx_->write(options_.failure_info, failure_value,
                       sizeof(uint64_t));
  perf.Stop(rdma_perf_1);
  ++stats_.rdma_await_stages;
  auto rdma_perf_2 = perf.Start(dmindex::perf::Metric::Write);
  co_await ctx_->write(options_.failure_epoch, failure_value,
                       sizeof(uint64_t));
  perf.Stop(rdma_perf_2);

  auto *start_value = buffer_alloc_->alloc<uint64_t>(1, true);
  *start_value = 0;
  ++stats_.rdma_await_stages;
  auto rdma_perf_3 = perf.Start(dmindex::perf::Metric::Write);
  co_await ctx_->write(options_.start_counter, start_value, sizeof(uint64_t));
  perf.Stop(rdma_perf_3);

  if (options_.initialize_root) {
    auto *root_entry = buffer_alloc_->alloc<SmartInternalEntry>(1, true);
    *root_entry = SmartInternalEntry::null();
    ++stats_.rdma_await_stages;
    auto rdma_perf_4 = perf.Start(dmindex::perf::Metric::Write);
    co_await ctx_->write(options_.root_entry, root_entry,
                         sizeof(SmartInternalEntry));
    perf.Stop(rdma_perf_4);
  }

  if (options_.run_epoch != 0) {
    *ready_value = options_.run_epoch;
    ++stats_.rdma_await_stages;
    auto rdma_perf_5 = perf.Start(dmindex::perf::Metric::Write);
    co_await ctx_->write(options_.ready_epoch, ready_value, sizeof(uint64_t));
    perf.Stop(rdma_perf_5);
  }
}




task<SmartInternalEntry> SmartRdmaClient::read_root_entry() {
  auto *entry = buffer_alloc_->alloc<SmartInternalEntry>(1, true);
  ++stats_.root_entry_reads;
  stats_.root_entry_read_bytes += sizeof(SmartInternalEntry);
  ++stats_.rdma_await_stages;
  auto rdma_read_perf_1 = perf.Start(dmindex::perf::Metric::Read);
  co_await dmindex::rdma::Transport(*ctx_).read(options_.root_entry, entry, sizeof(SmartInternalEntry));
  perf.Stop(rdma_read_perf_1);
  co_return *entry;
}

task<> SmartRdmaClient::insert(mart::Key key, mart::Value value) {
  SmartGlobalInsertGuard global_guard;
  if (options_.serialize_all_inserts) {
    bool expected = false;
    while (!g_smart_global_insert_lock.compare_exchange_weak(
        expected, true, std::memory_order_acq_rel,
        std::memory_order_acquire)) {
      expected = false;
      co_await worker_->yield();
    }
    global_guard.lock = &g_smart_global_insert_lock;
  }
  if (local_lock_table_ == nullptr) {
    co_await insert_unlocked(key, value);
    co_return;
  }

  CallerID caller_id{id_.global_id, id_.coro_id};
  SmartLocalWriteTicket ticket =
      co_await local_lock_table_->acquire_local_write_lock(
          key, value, worker_, caller_id);
  ++stats_.local_write_group_acquires;
  stats_.local_write_group_wait_yields += ticket.wait_yields;
  if (ticket.waited) ++stats_.local_write_group_waits;
  if (ticket.conflict) ++stats_.local_write_group_hash_conflicts;

  if (!ticket.should_publish) {
    ++stats_.local_write_group_combined;
    local_lock_table_->release_local_write_lock(ticket, true);
    co_return;
  }

  ++stats_.local_write_group_publishers;
  const mart::Value publish_value = ticket.publish_value.slice();
  try {
    co_await insert_unlocked(key, publish_value);
  } catch (...) {
    local_lock_table_->release_local_write_lock(ticket, false);
    throw;
  }
  local_lock_table_->release_local_write_lock(ticket, true);
}

task<SmartStructureStats> SmartRdmaClient::audit_structure() {
  struct PendingNode {
    SmartInternalEntry entry;
    r_addr parent_entry_addr;
    uint32_t expected_depth = 1;
  };

  SmartStructureStats audit;
  std::vector<PendingNode> pending;
  buffer_alloc_->ReSet(0);
  SmartInternalEntry root = co_await read_root_entry();
  if (root.is_null()) co_return audit;
  if (root.is_leaf()) {
    audit.root_leaf_entries = 1;
    audit.total.leaf_entries = 1;
    const uint8_t length_units = root.leaf_length_units();
    if (length_units == 0)
      ++audit.unknown_leaf_record_lengths;
    else
      audit.reachable_leaf_record_bytes +=
          static_cast<uint64_t>(length_units) *
          SmartPackedGAddr::kAddressAlign;
    co_return audit;
  }
  pending.push_back({root, options_.root_entry, 1});

  while (!pending.empty()) {
    PendingNode current = pending.back();
    pending.pop_back();

    buffer_alloc_->ReSet(0);
    SmartInternalEntry entry = current.entry;
    SmartReadNodeResult read = co_await read_node(
        entry, current.parent_entry_addr, current.expected_depth, false);
    if (!read.is_valid || read.page == nullptr) {
      ++audit.invalid_nodes;
      continue;
    }

    // Child reads reuse the coroutine staging buffer, so copy the complete
    // fixed-size SMART page before pushing descendants.
    const SmartInternalPage page = *read.page;
    const SmartNodeType type = page.header.node_type();
    const uint16_t capacity = smart_node_slot_count(type);
    uint16_t occupied = 0;
    uint16_t leaves = 0;
    uint16_t internals = 0;
    const uint32_t node_depth = page.header.depth();
    const uint32_t child_depth =
        node_depth + page.header.partial_len() + 1;

    for (uint16_t slot = 0; slot < capacity; ++slot) {
      const SmartInternalEntry child = page.records[slot];
      if (child.is_null()) continue;
      ++occupied;
      if (child.is_leaf()) {
        ++leaves;
        const uint8_t length_units = child.leaf_length_units();
        if (length_units == 0)
          ++audit.unknown_leaf_record_lengths;
        else
          audit.reachable_leaf_record_bytes +=
              static_cast<uint64_t>(length_units) *
              SmartPackedGAddr::kAddressAlign;
        continue;
      }
      ++internals;
      pending.push_back(
          {child, smart_to_r_addr(entry) + smart_internal_entry_offset(slot),
           child_depth});
    }

    const uint8_t depth_index = static_cast<uint8_t>(
        std::min<uint32_t>(node_depth, audit.depth.size() - 1));
    audit.max_depth = std::max(audit.max_depth, node_depth);
    audit.depth[depth_index].record_node(
        type, capacity, occupied, leaves, internals,
        page.header.partial_len());
    const size_t type_index = smart_node_type_index(type);
    if (type_index < audit.type.size()) {
      audit.type[type_index].record_node(
          type, capacity, occupied, leaves, internals,
          page.header.partial_len());
    }
    audit.total.record_node(type, capacity, occupied, leaves, internals,
                            page.header.partial_len());
    audit.reachable_internal_bytes += smart_internal_page_full_size();
  }

  audit.total.leaf_entries += audit.root_leaf_entries;
  co_return audit;
}

task<> SmartRdmaClient::insert_unlocked(mart::Key key, mart::Value value) {
  // Fixed-entry cache is the SMART/DART cache ablation. Exact-only mode maps a
  // full key to its leaf-bearing parent slot. Hybrid mode gives half of the
  // same byte budget to internal-prefix slots, so a miss in the exact half can
  // still begin below root. Neither mode bypasses remote liveness/full-key
  // validation.
  SmartFixedEntryCacheRecord fixed_cache_hit;
  bool fixed_cache_found = false;
  if (fixed_entry_cache_ != nullptr && fixed_entry_cache_->enabled()) {
    ++stats_.fixed_cache_probes;
    SmartFixedEntryCacheLookupMetrics fixed_lookup_metrics;
    const auto cache_begin = false /* legacy timer replaced by perf */
                                 ? std::chrono::steady_clock::now()
                                 : std::chrono::steady_clock::time_point{};
    fixed_cache_found = perf.Measure(dmindex::perf::Metric::CacheLookup, [&]() -> decltype(auto) { return fixed_entry_cache_->find(
        key, fixed_cache_hit,
        false /* legacy timer replaced by perf */ ? &fixed_lookup_metrics : nullptr); });
    const auto cache_end = false /* legacy timer replaced by perf */ ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
    const bool fixed_lookup_found = fixed_cache_found;
    if (fixed_cache_found && !fixed_cache_hit.entry.is_leaf() &&
        !options_.insert_internal_cache_starts) {
      fixed_cache_found = false;
    }
    if (false /* legacy timer replaced by perf */) {
      stats_.fixed_cache_routing_bytes += fixed_lookup_metrics.routing_bytes;
      stats_.fixed_cache_exact_slot_checks +=
          fixed_lookup_metrics.exact_slot_checks;
      stats_.fixed_cache_internal_slot_checks +=
          fixed_lookup_metrics.internal_slot_checks;
      stats_.fixed_cache_internal_fallback_steps +=
          fixed_lookup_metrics.internal_fallback_steps;
    }
    if (false /* legacy timer replaced by perf */) {
      const uint64_t elapsed_ns = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              cache_end - cache_begin)
              .count());
      ++stats_.fixed_cache_lookup_calls;
      stats_.fixed_cache_lookup_ns += elapsed_ns;
      if (fixed_lookup_found)
        stats_.fixed_cache_hit_lookup_ns += elapsed_ns;
      else
        stats_.fixed_cache_miss_lookup_ns += elapsed_ns;
    }
    if (fixed_cache_found) {
      ++stats_.fixed_cache_hits;
      ++stats_.fixed_cache_hit_depth_hist[fixed_cache_hit.start_depth()];
      ++stats_.point_insert_cache_starts;
      if (fixed_cache_hit.entry.is_leaf()) {
        buffer_alloc_->ReSet(0);
        const SmartLeafRecordView leaf = co_await read_leaf_record(
            fixed_cache_hit.entry, fixed_cache_hit.ptr_to_entry, true);
        if (leaf.is_valid && key_equal(leaf.key, key)) {
          if (leaf.value.len == value.len) {
            if (co_await update_leaf_record_in_place(leaf, value)) {
              co_return;
            }
          } else {
            ++stats_.point_leaf_copy_on_write_updates;
            const auto replaced = co_await replace_leaf_record(
                key, value, fixed_cache_hit.entry.partial(),
                fixed_cache_hit.ptr_to_entry, fixed_cache_hit.entry);
            if (replaced.inserted) {
              const SmartInternalEntry new_entry = SmartInternalEntry::leaf(
                  fixed_cache_hit.entry.partial(),
                  smart_leaf_record_size(key.len, value.len),
                  replaced.leaf_addr.mem_id, replaced.leaf_addr.p_addr);
              perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return fixed_entry_cache_->record(
                  key, fixed_cache_hit.ptr_to_entry, new_entry); });
              ++stats_.fixed_cache_records;
              co_return;
            }
          }
        }
        stats_.fixed_cache_invalidations +=
            perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return fixed_entry_cache_->invalidate(fixed_cache_hit); }) ? 1 : 0;
        fixed_cache_found = false;
      }
    } else {
      ++stats_.fixed_cache_misses;
    }
  }

  // insert 状态机从 root 或 cache hint 起步。cache 命中只提供“从哪个
  // parent entry 继续读”的 hint，不跳过 leaf full-key 校验、internal header
  // 校验或 CAS 失败后的 observed-value 重试。
  SmartRadixCache *radix_cache = active_radix_cache();
  SmartRadixCacheStats *cache_stats = active_radix_cache_stats();
  SmartRadixCacheHit cache_hit;
  bool from_cache = false;
  bool from_fixed_cache = false;
  SmartInternalEntry entry_to_cur_node;
  r_addr ptr_to_entry = options_.root_entry;
  uint32_t depth = 1;
  bool radix_cache_found = false;
  if (!fixed_cache_found && radix_cache != nullptr) {
    const auto begin = false /* legacy timer replaced by perf */
                           ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
    radix_cache_found =
        perf.Measure(dmindex::perf::Metric::CacheLookup, [&]() -> decltype(auto) { return radix_cache->search_from_cache(key, cache_hit, cache_stats); });
    if (false /* legacy timer replaced by perf */) {
      const uint64_t elapsed = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - begin)
              .count());
      ++stats_.radix_cache_lookup_calls;
      stats_.radix_cache_lookup_ns += elapsed;
      if (radix_cache_found)
        stats_.radix_cache_hit_lookup_ns += elapsed;
      else
        stats_.radix_cache_miss_lookup_ns += elapsed;
    }
  }
  if (fixed_cache_found) {
    entry_to_cur_node = fixed_cache_hit.entry;
    ptr_to_entry = fixed_cache_hit.ptr_to_entry;
    depth = fixed_cache_hit.start_depth();
    from_cache = true;
    from_fixed_cache = true;
  } else if (radix_cache_found) {
    ++stats_.point_insert_cache_starts;
    entry_to_cur_node = cache_hit.entry;
    ptr_to_entry = cache_hit.ptr_to_entry;
    depth = cache_hit.depth + 1;
    from_cache = true;
  } else {
    ++stats_.point_insert_root_starts;
    entry_to_cur_node = co_await read_root_entry();
  }
  r_addr leaf_addr = r_addr::Null();
  uint64_t retry_count = 0;
  uint64_t invalid_node_root_restarts = 0;
  uint64_t last_invalid_node_addr = 0;
  uint64_t last_invalid_reverse_pointer = 0;
  uint32_t last_invalid_expected_depth = 0;
  uint32_t last_invalid_observed_depth = 0;
  uint32_t last_invalid_observed_type = 0;

  // from_cache 路径一旦被远端 reverse pointer、node type 或 header 证明 stale，
  // 只失效当前命中的 cache entry。写成功后不再整条 path/整页 records 广泛
  // invalidate，因为那会让 load/overwrite 阶段把 cache 持续打空。
  auto invalidate_cache_hit = [&](uint64_t SmartRdmaStats::*counter =
                                      nullptr) {
    if (from_cache) {
      if (counter != nullptr) {
        ++(stats_.*counter);
      }
      if (from_fixed_cache && fixed_entry_cache_ != nullptr) {
        stats_.fixed_cache_invalidations +=
            perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return fixed_entry_cache_->invalidate(fixed_cache_hit); }) ? 1 : 0;
      } else if (radix_cache != nullptr) {
        perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return radix_cache->invalidate(cache_hit.handle, cache_stats); });
      }
    }
    from_cache = false;
    from_fixed_cache = false;
  };
  auto invalidate_write_cache_hit = [&]() {
    if (from_cache) {
      bool invalidated = false;
      if (from_fixed_cache && fixed_entry_cache_ != nullptr) {
        invalidated = perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return fixed_entry_cache_->invalidate(fixed_cache_hit); });
        stats_.fixed_cache_invalidations += invalidated ? 1 : 0;
      } else if (radix_cache != nullptr) {
        invalidated = perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return radix_cache->invalidate(cache_hit.handle, cache_stats); });
      }
      stats_.point_cache_write_invalidations += invalidated ? 1 : 0;
    }
    from_cache = false;
    from_fixed_cache = false;
  };
  auto finish_write_without_cache_invalidation = [&]() {
    from_cache = false;
    from_fixed_cache = false;
  };

  SmartGlobalInsertGuard structural_guard;
  auto acquire_structural_lock = [&](r_addr target) -> task<> {
    auto *lock = &g_smart_structural_mutation_locks[
        smart_structural_lock_slot(target)];
    bool waited = false;
    bool expected = false;
    while (!lock->compare_exchange_weak(
        expected, true, std::memory_order_acq_rel,
        std::memory_order_acquire)) {
      expected = false;
      waited = true;
      ++stats_.structural_lock_wait_yields;
      co_await worker_->yield();
    }
    structural_guard.lock = lock;
    ++stats_.structural_lock_acquires;
    if (waited) ++stats_.structural_lock_waits;
  };
  auto restart_structural_path_from_root = [&]() -> task<> {
    invalidate_cache_hit();
    ptr_to_entry = options_.root_entry;
    depth = 1;
    entry_to_cur_node = co_await read_root_entry();
    from_cache = false;
  };
  auto ensure_structural_lock = [&](r_addr target) -> task<bool> {
    auto *wanted = &g_smart_structural_mutation_locks[
        smart_structural_lock_slot(target)];
    if (structural_guard.lock == wanted) {
      co_return true;
    }
    structural_guard.release();
    co_await acquire_structural_lock(target);
    co_await restart_structural_path_from_root();
    co_return false;
  };

  while (true) {
    ++retry_count;
    if (retry_count > options_.max_operation_retry) {
      PRINTLN(
          "SMART insert retry limit exceeded machine:{} thread:{} coro:{} "
          "retry:{} key_len:{} key_hex:{} depth:{} ptr_to_entry:{:x} "
          "entry_raw:{:x} leaf_addr:{:x} leaf_collision_splits:{} "
          "compressed_prefix_splits:{} internal_publish_cas:{} "
          "internal_type_rebase_attempts:{} invalid_node_root_restarts:{} "
          "last_invalid_node_addr:{:x} last_invalid_reverse_pointer:{:x} "
          "last_invalid_expected_depth:{} last_invalid_observed_depth:{} "
          "last_invalid_observed_type:{}",
          id_.machine_id, id_.thread_id, id_.coro_id, retry_count, key.len,
          smart_debug_key_hex(key), depth, ptr_to_entry.to_u64(),
          entry_to_cur_node.raw(), leaf_addr.to_u64(),
          stats_.leaf_collision_splits, stats_.compressed_prefix_splits,
          stats_.internal_publish_cas,
          stats_.internal_publish_type_rebase_attempts,
          invalid_node_root_restarts, last_invalid_node_addr,
          last_invalid_reverse_pointer, last_invalid_expected_depth,
          last_invalid_observed_depth, last_invalid_observed_type);
      std::abort();
    }
    buffer_alloc_->ReSet(0);

    if (entry_to_cur_node.is_null()) {
      // 当前 parent entry 为空：先写好 leaf record，再 CAS parent entry。
      // CAS 失败时 observed 会带回竞争者写入的 entry，状态机继续沿 observed
      // 值向下走。
      auto res = co_await insert_leaf(
          key, value, leaf_addr, smart_key_partial(key, depth - 1),
          ptr_to_entry, entry_to_cur_node);
      if (!res.inserted) {
        entry_to_cur_node = res.observed;
        continue;
      }
      if (fixed_entry_cache_ != nullptr) {
        const SmartInternalEntry new_entry = SmartInternalEntry::leaf(
            smart_key_partial(key, depth - 1),
            smart_leaf_record_size(key.len, value.len),
            res.leaf_addr.mem_id, res.leaf_addr.p_addr);
        perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return fixed_entry_cache_->record(key, ptr_to_entry, new_entry); });
        ++stats_.fixed_cache_records;
      }
      finish_write_without_cache_invalidation();
      co_return;
    }

    if (entry_to_cur_node.is_leaf()) {
      // leaf entry 只携带短 record 长度提示和地址。read_leaf_record 会按提示
      // 先读短 record/header，必要时再补读完整变长 key/value。
      auto leaf =
          co_await read_leaf_record(entry_to_cur_node, ptr_to_entry,
                                    from_cache);
      if (!leaf.is_valid) {
        ++stats_.point_leaf_invalid_retries;
        invalidate_cache_hit(
            &SmartRdmaStats::point_cache_leaf_invalidations);
        entry_to_cur_node = co_await read_entry(ptr_to_entry);
        from_cache = false;
        continue;
      }

      if (key_equal(leaf.key, key)) {
        if (fixed_entry_cache_ != nullptr) {
          perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return fixed_entry_cache_->record(key, ptr_to_entry, entry_to_cur_node); });
          ++stats_.fixed_cache_records;
        }
        if (leaf.value.len == value.len) {
          const bool updated =
              co_await update_leaf_record_in_place(leaf, value);
          if (updated) {
            finish_write_without_cache_invalidation();
            co_return;
          }
          entry_to_cur_node = co_await read_entry(ptr_to_entry);
          from_cache = false;
          continue;
        }

        // 长度变化的同 key update 使用 copy-on-write leaf：写新 record，CAS
        // parent entry 到新 leaf，CAS 成功后把旧 leaf 标 invalid。
        ++stats_.point_leaf_copy_on_write_updates;
        auto res = co_await replace_leaf_record(
            key, value, entry_to_cur_node.partial(), ptr_to_entry,
            entry_to_cur_node);
        if (!res.inserted) {
          entry_to_cur_node = res.observed;
          invalidate_write_cache_hit();
          from_cache = false;
          continue;
        }
        if (fixed_entry_cache_ != nullptr) {
          const SmartInternalEntry new_entry = SmartInternalEntry::leaf(
              entry_to_cur_node.partial(),
              smart_leaf_record_size(key.len, value.len),
              res.leaf_addr.mem_id, res.leaf_addr.p_addr);
          perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return fixed_entry_cache_->record(key, ptr_to_entry, new_entry); });
          ++stats_.fixed_cache_records;
        }
        invalidate_write_cache_hit();
        co_return;
      }

      const uint32_t partial_len =
          smart_longest_common_prefix(leaf.key, key, depth);
      const uint8_t diff_partial =
          smart_key_partial(leaf.key, depth + partial_len);
      // 与已有 leaf full key 分叉：构造一条 out-of-place internal node 链，
      // 新 leaf 和旧 entry 分别挂到分叉点的两个 slot，然后 CAS parent entry。
      if (options_.serialize_structural_mutations) {
        const bool locked_target =
            co_await ensure_structural_lock(ptr_to_entry);
        if (!locked_target) continue;
      }
      auto res = co_await insert_intern_node(
          key, value, depth, leaf_addr, partial_len, diff_partial,
          ptr_to_entry, entry_to_cur_node);
      if (!res.inserted) {
        entry_to_cur_node = res.observed;
        from_cache = false;
        continue;
      }
      ++stats_.leaf_collision_splits;
      finish_write_without_cache_invalidation();
      co_return;
    }

    auto node_res =
        co_await read_node(entry_to_cur_node, ptr_to_entry, depth,
                           from_cache);
    if (!node_res.is_valid) {
      ++stats_.point_node_invalid_retries;
      ++invalid_node_root_restarts;
      const r_addr invalid_node_addr = smart_to_r_addr(entry_to_cur_node);
      last_invalid_node_addr = invalid_node_addr.to_u64();
      last_invalid_reverse_pointer = node_res.page->reverse_pointer;
      last_invalid_expected_depth = depth;
      last_invalid_observed_depth = node_res.page->header.depth();
      last_invalid_observed_type =
          static_cast<uint32_t>(node_res.page->header.node_type());
      bool provenance_corruption_candidate = false;
      if (invalid_node_root_restarts == 1 &&
          internal_provenance_ != nullptr) {
        const auto provenance =
            internal_provenance_->find_page(invalid_node_addr);
        if (provenance.has_value()) {
          provenance_corruption_candidate =
              !node_res.page->header.routing_fields_valid();
          PRINTLN(
              "SMART invalid node provenance found addr:{:x} "
              "allocator_machine:{} allocator_thread:{} allocator_coro:{} "
              "allocator_source:{} source_sequence:{} batch_start:{:x} "
              "page_index:{} page_count:{} expected_depth:{} "
              "reverse_raw:{:x} header_raw:{:x} record0_raw:{:x} "
              "record1_raw:{:x} initial_reverse:{:x} initial_header:{:x} "
              "initial_record0:{:x} initial_record1:{:x}",
              invalid_node_addr.to_u64(),
              provenance->allocator.machine_id,
              provenance->allocator.thread_id,
              provenance->allocator.coro_id,
              provenance->allocator.source_id,
              provenance->source_sequence,
              provenance->batch_start_raw, provenance->page_index,
              provenance->page_count, depth,
              node_res.page->reverse_pointer,
              node_res.page->header.raw(),
              node_res.page->records[0].raw(),
              node_res.page->records[1].raw(),
              provenance->initial_reverse_pointer,
              provenance->initial_header_raw,
              provenance->initial_record0_raw,
              provenance->initial_record1_raw);
          if (provenance_corruption_candidate) {
            const auto leaf_overlap =
                internal_provenance_->find_leaf_overlap(
                    invalid_node_addr, smart_internal_page_full_size());
            if (leaf_overlap.has_value()) {
              const r_addr leaf_addr(leaf_overlap->addr_raw);
              PRINTLN(
                  "SMART invalid node overlaps recorded leaf write "
                  "page_addr:{:x} leaf_addr:{:x} leaf_bytes:{} offset:{} "
                  "writer_machine:{} writer_thread:{} writer_coro:{} "
                  "writer_source:{} source_sequence:{} "
                  "leaf_reverse:{:x} leaf_lengths:{:x} "
                  "leaf_control:{:x} leaf_checksum:{:x}",
                  invalid_node_addr.to_u64(), leaf_overlap->addr_raw,
                  leaf_overlap->bytes,
                  static_cast<int64_t>(leaf_addr.p_addr) -
                      static_cast<int64_t>(invalid_node_addr.p_addr),
                  leaf_overlap->machine_id, leaf_overlap->thread_id,
                  leaf_overlap->coro_id, leaf_overlap->source_id,
                  leaf_overlap->source_sequence,
                  leaf_overlap->reverse_pointer,
                  leaf_overlap->lengths_raw,
                  leaf_overlap->control_raw,
                  leaf_overlap->checksum);
            }
          }
          const auto image_match =
              internal_provenance_->find_initial_image(
                  node_res.page->reverse_pointer,
                  node_res.page->header.raw(),
                  node_res.page->records[0].raw(),
                  node_res.page->records[1].raw());
          if (image_match.has_value()) {
            PRINTLN(
                "SMART invalid node image matches provenance page "
                "observed_addr:{:x} matched_addr:{:x} "
                "matched_machine:{} matched_thread:{} matched_coro:{} "
                "matched_source:{} matched_source_sequence:{}",
                invalid_node_addr.to_u64(), image_match->page_addr_raw,
                image_match->allocator.machine_id,
                image_match->allocator.thread_id,
                image_match->allocator.coro_id,
                image_match->allocator.source_id,
                image_match->source_sequence);
          }
        } else {
          PRINTLN(
              "SMART invalid node provenance missing addr:{:x} "
              "expected_depth:{} reverse_raw:{:x} header_raw:{:x} "
              "record0_raw:{:x} record1_raw:{:x} recorded:{} dropped:{}",
              invalid_node_addr.to_u64(), depth,
              node_res.page->reverse_pointer,
              node_res.page->header.raw(),
              node_res.page->records[0].raw(),
              node_res.page->records[1].raw(),
              internal_provenance_->record_count(),
              internal_provenance_->dropped_count());
        }
      }
      if (invalid_node_root_restarts == 1 &&
          remote_allocation_audit_ != nullptr) {
        const auto allocation =
            remote_allocation_audit_->find_internal_page(invalid_node_addr);
        if (allocation.has_value()) {
          PRINTLN(
              "SMART invalid node allocation found addr:{:x} "
              "allocator_machine:{} allocator_thread:{} allocator_coro:{} "
              "allocator_source:{} sequence:{} batch_start:{:x} "
              "page_index:{} page_count:{} expected_depth:{} "
              "reverse_raw:{:x} header_raw:{:x} record0_raw:{:x} "
              "record1_raw:{:x}",
              invalid_node_addr.to_u64(),
              allocation->allocator.machine_id,
              allocation->allocator.thread_id,
              allocation->allocator.coro_id,
              allocation->allocator.source_id,
              allocation->allocation_sequence,
              allocation->batch_start_raw, allocation->page_index,
              allocation->page_count, depth,
              node_res.page->reverse_pointer,
              node_res.page->header.raw(),
              node_res.page->records[0].raw(),
              node_res.page->records[1].raw());
        } else {
          PRINTLN(
              "SMART invalid node allocation missing addr:{:x} "
              "expected_depth:{} reverse_raw:{:x} header_raw:{:x} "
              "record0_raw:{:x} record1_raw:{:x} registered_pages:{}",
              invalid_node_addr.to_u64(), depth,
              node_res.page->reverse_pointer,
              node_res.page->header.raw(),
              node_res.page->records[0].raw(),
              node_res.page->records[1].raw(),
              remote_allocation_audit_->internal_page_count());
        }
      }
      const bool allocation_audit_confirmation =
          (remote_allocation_audit_ != nullptr &&
           remote_allocation_audit_->claim_invalid_confirmation()) ||
          (internal_provenance_ != nullptr &&
           provenance_corruption_candidate &&
           internal_provenance_->claim_invalid_confirmation());
      // A persistent invalid path is the signal of interest. Confirm only at
      // power-of-two restart counts so ordinary transient retries are not
      // perturbed and a long failure still yields several spaced samples.
      const bool cross_qp_confirmation =
          options_.invalid_node_cross_qp_confirm &&
          invalid_node_root_restarts >= 64 &&
          (invalid_node_root_restarts & (invalid_node_root_restarts - 1)) ==
              0 &&
          invalid_node_cross_qp_confirmations_ < 16;
      if (allocation_audit_confirmation || cross_qp_confirmation) {
        if (cross_qp_confirmation) {
          ++invalid_node_cross_qp_confirmations_;
        }
        const uint64_t confirm_size = smart_internal_page_read_size(
            entry_to_cur_node.node_type());
        auto *confirm_a =
            buffer_alloc_->alloc<SmartInternalPage>(1, true);
        auto *confirm_b =
            buffer_alloc_->alloc<SmartInternalPage>(1, true);
        *confirm_a = SmartInternalPage{};
        *confirm_b = SmartInternalPage{};
        const char *confirm_mode = "same_qp_doorbell";
        if (cross_qp_confirmation) {
          confirm_mode = "front_back_qp";
          ++stats_.rdma_await_stages;
          auto rdma_read_perf_2 = perf.Start(dmindex::perf::Metric::Read);
          co_await dmindex::rdma::Transport(*ctx_).read(invalid_node_addr, confirm_a,
                              static_cast<uint32_t>(confirm_size), false);
          perf.Stop(rdma_read_perf_2);
          ++stats_.rdma_await_stages;
          auto rdma_read_perf_3 = perf.Start(dmindex::perf::Metric::Read);
          co_await dmindex::rdma::Transport(*ctx_).read(invalid_node_addr, confirm_b,
                              static_cast<uint32_t>(confirm_size), true);
          perf.Stop(rdma_read_perf_3);
        } else {
          std::vector<SingleRead> confirms;
          confirms.emplace_back(invalid_node_addr, confirm_a,
                                static_cast<uint32_t>(confirm_size));
          confirms.emplace_back(invalid_node_addr, confirm_b,
                                static_cast<uint32_t>(confirm_size));
          ++stats_.rdma_await_stages;
          auto rdma_read_perf_4 = perf.Start(dmindex::perf::Metric::ReadBatch);
          co_await dmindex::rdma::Transport(*ctx_).read_batch(confirms);
          perf.Stop(rdma_read_perf_4);
        }
        const bool confirms_equal =
            std::memcmp(confirm_a, confirm_b, confirm_size) == 0;
        const bool initial_equals_a =
            std::memcmp(node_res.page, confirm_a, confirm_size) == 0;
        const bool confirm_a_valid = smart_internal_page_is_valid(
            *confirm_a, smart_from_r_addr(ptr_to_entry), depth, from_cache);
        const bool confirm_b_valid = smart_internal_page_is_valid(
            *confirm_b, smart_from_r_addr(ptr_to_entry), depth, from_cache);
        PRINTLN(
            "SMART invalid node confirm mode:{} restart:{} addr:{:x} "
            "bytes:{} "
            "initial_equals_a:{} confirms_equal:{} a_valid:{} b_valid:{} "
            "initial_reverse:{:x} initial_header:{:x} "
            "a_reverse:{:x} a_header:{:x} a_record0:{:x} a_record1:{:x} "
            "b_reverse:{:x} b_header:{:x} b_record0:{:x} b_record1:{:x}",
            confirm_mode, invalid_node_root_restarts,
            invalid_node_addr.to_u64(), confirm_size, initial_equals_a,
            confirms_equal, confirm_a_valid, confirm_b_valid,
            node_res.page->reverse_pointer, node_res.page->header.raw(),
            confirm_a->reverse_pointer, confirm_a->header.raw(),
            confirm_a->records[0].raw(), confirm_a->records[1].raw(),
            confirm_b->reverse_pointer, confirm_b->header.raw(),
            confirm_b->records[0].raw(), confirm_b->records[1].raw());
      }
      invalidate_cache_hit(
          &SmartRdmaStats::point_cache_node_invalidations);
      // An invalid internal image means the current path is no longer an
      // authoritative parent chain (deleted node, depth mismatch, or stale
      // cached start). Re-reading the same parent slot can return the same
      // permanently stale entry forever; the 100M concurrent-load gate
      // observed exactly that no-progress loop until max_operation_retry.
      // Discard the path and re-resolve from the current root. The existing
      // hard retry bound remains authoritative if root resolution itself
      // cannot make progress.
      ptr_to_entry = options_.root_entry;
      depth = 1;
      entry_to_cur_node = co_await read_root_entry();
      continue;
    }
    if (from_cache && !node_res.type_correct) {
      invalidate_cache_hit(
          &SmartRdmaStats::point_cache_node_type_mismatches);
    }

    SmartInternalPage *cur_node = node_res.page;
    if (from_cache && !cur_node->header.matches(key)) {
      // A fixed/radix cache tag identifies a candidate routing prefix, not a
      // proof that the key matches every compressed byte in this node. Search
      // already falls back on this mismatch. Insert must do the same: treating
      // a false cache hit as a live compressed-prefix mismatch would build a
      // split below the cached slot, repeatedly lose publication against the
      // live path, and leak every unpublished split page.
      invalidate_cache_hit(
          &SmartRdmaStats::point_cache_header_mismatches);
      ptr_to_entry = options_.root_entry;
      depth = 1;
      entry_to_cur_node = co_await read_root_entry();
      continue;
    }
    const r_addr node_records_addr =
        smart_to_r_addr(entry_to_cur_node) + kSmartPageRecordsOffset;
    bool restart = false;

    // 先校验 compressed partial。若 key 与当前 internal header 在中间分叉，
    // 需要在当前 entry 前插入新的 internal node，并把旧 node 的 header 缩窄。
    for (uint8_t i = 0; i < cur_node->header.partial_len(); ++i) {
      if (smart_key_partial(key, cur_node->header.depth() + i) ==
          cur_node->header.partial(i)) {
        continue;
      }

      const uint32_t partial_len = cur_node->header.depth() + i - depth;
      const uint8_t diff_partial = cur_node->header.partial(i);
      const SmartHeader old_header = cur_node->header;
      if (options_.serialize_structural_mutations) {
        const bool locked_target =
            co_await ensure_structural_lock(ptr_to_entry);
        if (!locked_target) {
          restart = true;
          break;
        }
      }
      auto res = co_await insert_intern_node(
          key, value, depth, leaf_addr, partial_len, diff_partial,
          ptr_to_entry, entry_to_cur_node);
      if (!res.inserted) {
        entry_to_cur_node = res.observed;
        from_cache = false;
        restart = true;
        break;
      }

      ++stats_.compressed_prefix_splits;

      const r_addr header_addr =
          smart_to_r_addr(entry_to_cur_node) + kSmartPageHeaderOffset;
      co_await cas_header(header_addr, old_header,
                          old_header.narrow_after_mismatch(i));
      invalidate_write_cache_hit();
      co_return;
    }
    if (restart) {
      continue;
    }

    if (radix_cache != nullptr && depth == cur_node->header.depth()) {
      // 只有真实读到的 internal page 才填 cache；cache entry 保存 records_addr
      // 和非空 slots，后续 point/search-range 可从该 page 的 child entry 起步。
      perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return radix_cache->add_to_cache(key, *cur_node, node_records_addr,
                                cache_stats); });
    }
    if (fixed_entry_cache_ != nullptr && fixed_entry_cache_->internal_enabled() &&
        depth == cur_node->header.depth()) {
      perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return fixed_entry_cache_->record(key, ptr_to_entry, entry_to_cur_node, depth); });
      ++stats_.fixed_cache_records;
    }

    depth = cur_node->header.depth() + cur_node->header.partial_len();
    const uint16_t max_slots =
        smart_node_slot_count(entry_to_cur_node.node_type());
    const uint8_t target_partial = smart_key_partial(key, depth);

    bool found_next = false;
    for (uint16_t i = 0; i < max_slots; ++i) {
      const auto cur_entry = cur_node->records[i];
      if (!cur_entry.is_null() && cur_entry.partial() == target_partial) {
        ptr_to_entry =
            node_records_addr + static_cast<uint64_t>(i) *
                                    sizeof(SmartInternalEntry);
        entry_to_cur_node = cur_entry;
        ++depth;
        from_cache = false;
        found_next = true;
        break;
      }
    }
    if (found_next) {
      continue;
    }

    for (uint16_t i = 0; i < max_slots; ++i) {
      auto old_entry = cur_node->records[i];
      if (!old_entry.is_null()) {
        continue;
      }

      // 当前 node 类型容量内仍有空 slot：直接 CAS 空 slot 到新 leaf。若 CAS
      // 失败且竞争者写入相同 partial，则沿竞争者 entry 继续向下。
      const r_addr slot_addr =
          node_records_addr + static_cast<uint64_t>(i) *
                                  sizeof(SmartInternalEntry);
      auto res = co_await insert_leaf(key, value, leaf_addr, target_partial,
                                      slot_addr, old_entry);
      if (res.inserted) {
        finish_write_without_cache_invalidation();
        co_return;
      }
      if (!res.observed.is_null() &&
          res.observed.partial() == target_partial) {
        ptr_to_entry = slot_addr;
        entry_to_cur_node = res.observed;
        ++depth;
        from_cache = false;
        found_next = true;
        break;
      }
    }
    if (found_next) {
      continue;
    }

    if (options_.serialize_structural_mutations) {
      const bool locked_target = co_await ensure_structural_lock(
          smart_to_r_addr(entry_to_cur_node));
      if (!locked_target) continue;
    }

    auto behind = co_await insert_behind(
        key, value, leaf_addr, target_partial, entry_to_cur_node.node_type(),
        node_records_addr);
    if (behind.inserted) {
      // node grow 的写入分两步：先在当前 type 之后的物理 slot 放入新 entry，
      // 再把 parent entry 和 node header 的 type 推进到能覆盖该 slot 的类型。
      const SmartNodeType next_type =
          smart_slot_count_to_type(behind.slot);
      record_smart_grow_transition(stats_, entry_to_cur_node.node_type(),
                                   next_type);
      co_await cas_node_type(next_type, ptr_to_entry, entry_to_cur_node,
                             cur_node->header);
      invalidate_write_cache_hit();
      co_return;
    }

    ptr_to_entry = node_records_addr +
                   static_cast<uint64_t>(behind.slot) *
                       sizeof(SmartInternalEntry);
    entry_to_cur_node = behind.observed;
    ++depth;
    from_cache = false;
  }
}

task<std::optional<mart::OwnedBytes>>
SmartRdmaClient::search(mart::Key key) {
  if (local_lock_table_ == nullptr) {
    std::optional<mart::OwnedBytes> result = co_await search_unlocked(key);
    co_return result;
  }

  mart::OwnedBytes owned_key(key);
  CallerID caller_id{id_.global_id, id_.coro_id};
  SmartLocalLockResult lock_res =
      co_await local_lock_table_->acquire_local_read_lock(
          owned_key.slice(), worker_, caller_id);
  auto [is_delegated, is_conflict] = lock_res;

  // read delegation 与 write combining 共享同一个 local lock table。若读被
  // 其他 coroutine 无冲突接管，这里只负责释放锁并返回接管者填充的 result。
  std::optional<mart::OwnedBytes> result;
  if (!(is_delegated && !is_conflict)) {
    result = co_await search_unlocked(owned_key.slice());
  }

  local_lock_table_->release_local_read_lock(owned_key.slice(), lock_res,
                                             result, caller_id);
  co_return result;
}

task<std::optional<mart::OwnedBytes>>
SmartRdmaClient::search_unlocked(mart::Key key) {
  // As in repaired DART, publish speculative prefix bindings only after
  // verifying the complete leaf key. A failed cached walk discards its fills.
  struct PendingFixedFill {
    r_addr slot;
    SmartInternalEntry entry;
    uint32_t depth;
  };
  std::vector<PendingFixedFill> pending_fixed;
  SmartFixedEntryCacheRecord fixed_cache_hit;
  bool fixed_cache_found = false;
  if (fixed_entry_cache_ != nullptr && fixed_entry_cache_->enabled()) {
    ++stats_.fixed_cache_probes;
    SmartFixedEntryCacheLookupMetrics fixed_lookup_metrics;
    const auto cache_begin = false /* legacy timer replaced by perf */
                                 ? std::chrono::steady_clock::now()
                                 : std::chrono::steady_clock::time_point{};
    fixed_cache_found = perf.Measure(dmindex::perf::Metric::CacheLookup, [&]() -> decltype(auto) { return fixed_entry_cache_->find(
        key, fixed_cache_hit,
        false /* legacy timer replaced by perf */ ? &fixed_lookup_metrics : nullptr); });
    const auto cache_end = false /* legacy timer replaced by perf */ ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
    const bool fixed_lookup_found = fixed_cache_found;
    if (false /* legacy timer replaced by perf */) {
      stats_.fixed_cache_routing_bytes += fixed_lookup_metrics.routing_bytes;
      stats_.fixed_cache_exact_slot_checks +=
          fixed_lookup_metrics.exact_slot_checks;
      stats_.fixed_cache_internal_slot_checks +=
          fixed_lookup_metrics.internal_slot_checks;
      stats_.fixed_cache_internal_fallback_steps +=
          fixed_lookup_metrics.internal_fallback_steps;
    }
    if (false /* legacy timer replaced by perf */) {
      const uint64_t elapsed_ns = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              cache_end - cache_begin)
              .count());
      ++stats_.fixed_cache_lookup_calls;
      stats_.fixed_cache_lookup_ns += elapsed_ns;
      if (fixed_lookup_found)
        stats_.fixed_cache_hit_lookup_ns += elapsed_ns;
      else
        stats_.fixed_cache_miss_lookup_ns += elapsed_ns;
    }
    if (fixed_cache_found) {
      ++stats_.fixed_cache_hits;
      ++stats_.fixed_cache_hit_depth_hist[fixed_cache_hit.start_depth()];
      ++stats_.point_search_cache_starts;
      if (fixed_cache_hit.entry.is_leaf()) {
        buffer_alloc_->ReSet(0);
        const SmartLeafRecordView leaf = co_await read_leaf_record(
            fixed_cache_hit.entry, fixed_cache_hit.ptr_to_entry, true);
        if (leaf.is_valid && key_equal(leaf.key, key)) {
          co_return mart::OwnedBytes(leaf.value);
        }
        stats_.fixed_cache_invalidations +=
            perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return fixed_entry_cache_->invalidate(fixed_cache_hit); }) ? 1 : 0;
        fixed_cache_found = false;
      }
    } else {
      ++stats_.fixed_cache_misses;
    }
  }

  // search 和 insert 使用同一套 cache hint 起步逻辑；命中后仍要从远端读
  // leaf/internal node 做 reverse pointer、header partial 和 full-key 校验。
  SmartRadixCache *radix_cache = active_radix_cache();
  SmartRadixCacheStats *cache_stats = active_radix_cache_stats();
  SmartRadixCacheHit cache_hit;
  bool from_cache = false;
  bool from_fixed_cache = false;
  SmartInternalEntry entry_to_cur_node;
  r_addr ptr_to_entry = options_.root_entry;
  uint32_t depth = 1;
  bool radix_cache_found = false;
  if (!fixed_cache_found && radix_cache != nullptr) {
    const auto begin = false /* legacy timer replaced by perf */
                           ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
    radix_cache_found =
        perf.Measure(dmindex::perf::Metric::CacheLookup, [&]() -> decltype(auto) { return radix_cache->search_from_cache(key, cache_hit, cache_stats); });
    if (false /* legacy timer replaced by perf */) {
      const uint64_t elapsed = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - begin)
              .count());
      ++stats_.radix_cache_lookup_calls;
      stats_.radix_cache_lookup_ns += elapsed;
      if (radix_cache_found)
        stats_.radix_cache_hit_lookup_ns += elapsed;
      else
        stats_.radix_cache_miss_lookup_ns += elapsed;
    }
  }
  if (fixed_cache_found) {
    entry_to_cur_node = fixed_cache_hit.entry;
    ptr_to_entry = fixed_cache_hit.ptr_to_entry;
    depth = fixed_cache_hit.start_depth();
    from_cache = true;
    from_fixed_cache = true;
  } else if (radix_cache_found) {
    ++stats_.point_search_cache_starts;
    entry_to_cur_node = cache_hit.entry;
    ptr_to_entry = cache_hit.ptr_to_entry;
    depth = cache_hit.depth + 1;
    from_cache = true;
  } else {
    ++stats_.point_search_root_starts;
    entry_to_cur_node = co_await read_root_entry();
  }
  uint64_t retry_count = 0;
  SmartRadixCacheHandle deferred_invalidation;
  SmartFixedEntryCacheRecord deferred_fixed_invalidation;
  bool has_deferred_fixed_invalidation = false;
  uint64_t SmartRdmaStats::*deferred_counter = nullptr;
  // 负查找可能合法地走到“同 partial 但 full key 不同”的 leaf，不能立即把
  // cache hit 当 stale。这里先从 root 重试确认；只有 root 重试最终找到了该 key，
  // 才说明 cache hint 把 search 导错了，需要失效原 hit。
  auto invalidate_cache_hit = [&](uint64_t SmartRdmaStats::*counter) {
    if (from_cache) {
      ++(stats_.*counter);
      if (from_fixed_cache && fixed_entry_cache_ != nullptr) {
        stats_.fixed_cache_invalidations +=
            perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return fixed_entry_cache_->invalidate(fixed_cache_hit); }) ? 1 : 0;
      } else if (radix_cache != nullptr) {
        perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return radix_cache->invalidate(cache_hit.handle, cache_stats); });
      }
    }
  };
  auto defer_cache_hit_invalidation =
      [&](uint64_t SmartRdmaStats::*counter) {
        if (!from_cache) return;
        if (from_fixed_cache && fixed_entry_cache_ != nullptr &&
            !has_deferred_fixed_invalidation) {
          deferred_fixed_invalidation = fixed_cache_hit;
          has_deferred_fixed_invalidation = true;
          deferred_counter = counter;
        } else if (radix_cache != nullptr &&
                   !deferred_invalidation.valid()) {
          deferred_invalidation = cache_hit.handle;
          deferred_counter = counter;
        }
      };
  auto invalidate_deferred_cache_hit = [&]() {
    if (has_deferred_fixed_invalidation && fixed_entry_cache_ != nullptr) {
      if (deferred_counter != nullptr) {
        ++(stats_.*deferred_counter);
      }
      stats_.fixed_cache_invalidations +=
          perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return fixed_entry_cache_->invalidate(deferred_fixed_invalidation); }) ? 1 : 0;
      has_deferred_fixed_invalidation = false;
      deferred_counter = nullptr;
    } else if (deferred_invalidation.valid() && radix_cache != nullptr) {
      if (deferred_counter != nullptr) ++(stats_.*deferred_counter);
      perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return radix_cache->invalidate(deferred_invalidation, cache_stats); });
      deferred_invalidation = SmartRadixCacheHandle{};
      deferred_counter = nullptr;
    }
  };

  while (true) {
    ++retry_count;
    if (retry_count > options_.max_operation_retry) {
      PRINTLN(
          "SMART search retry limit exceeded machine:{} thread:{} coro:{} "
          "retry:{} key_len:{} key_hex:{} depth:{} ptr_to_entry:{:x} "
          "entry_raw:{:x}",
          id_.machine_id, id_.thread_id, id_.coro_id, retry_count, key.len,
          smart_debug_key_hex(key), depth, ptr_to_entry.to_u64(),
          entry_to_cur_node.raw());
      std::abort();
    }
    buffer_alloc_->ReSet(0);

    if (entry_to_cur_node.is_null()) {
      if (from_cache) {
        // cache hint 落到空 entry 时，从 root 重新验证。若 root 也找不到，
        // 说明这只是负查找，不清 cache；若后续找到 key，则 deferred 失效。
        defer_cache_hit_invalidation(
            &SmartRdmaStats::point_cache_header_mismatches);
        entry_to_cur_node = co_await read_root_entry();
        ptr_to_entry = options_.root_entry;
        depth = 1;
        from_cache = false;
        from_fixed_cache = false;
        pending_fixed.clear();
        continue;
      }
      co_return std::nullopt;
    }

    if (entry_to_cur_node.is_leaf()) {
      auto leaf =
          co_await read_leaf_record(entry_to_cur_node, ptr_to_entry,
                                    from_cache);
      if (!leaf.is_valid) {
        ++stats_.point_leaf_invalid_retries;
        invalidate_cache_hit(
            &SmartRdmaStats::point_cache_leaf_invalidations);
        entry_to_cur_node = co_await read_entry(ptr_to_entry);
        from_cache = false;
        pending_fixed.clear();
        continue;
      }

      if (key_equal(leaf.key, key)) {
        if (fixed_entry_cache_ != nullptr) {
          for (const auto &fill : pending_fixed) {
            perf.Measure(dmindex::perf::Metric::CacheFill, [&] {
              fixed_entry_cache_->record(key, fill.slot, fill.entry, fill.depth);
            });
            ++stats_.fixed_cache_records;
          }
          perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return fixed_entry_cache_->record(key, ptr_to_entry, entry_to_cur_node); });
          ++stats_.fixed_cache_records;
        }
        // 找到 key 后才兑现 deferred invalidation，避免 read-only negative
        // lookup 把有效 cache entry 清掉。
        invalidate_deferred_cache_hit();
        co_return mart::OwnedBytes(leaf.value);
      }
      if (from_cache) {
        // full-key mismatch 可能是合法负查找，也可能是 stale cache hint。
        // 先回 root 走一遍真实路径，延迟判断。
        defer_cache_hit_invalidation(
            &SmartRdmaStats::point_cache_leaf_invalidations);
        entry_to_cur_node = co_await read_root_entry();
        ptr_to_entry = options_.root_entry;
        depth = 1;
        from_cache = false;
        from_fixed_cache = false;
        pending_fixed.clear();
        continue;
      }
      co_return std::nullopt;
    }

    auto node_res =
        co_await read_node(entry_to_cur_node, ptr_to_entry, depth,
                           from_cache);
    if (!node_res.is_valid) {
      ++stats_.point_node_invalid_retries;
      invalidate_cache_hit(
          &SmartRdmaStats::point_cache_node_invalidations);
      entry_to_cur_node = co_await read_entry(ptr_to_entry);
      from_cache = false;
      pending_fixed.clear();
        continue;
    }
    if (from_cache && !node_res.type_correct && radix_cache != nullptr) {
      invalidate_cache_hit(
          &SmartRdmaStats::point_cache_node_type_mismatches);
    }

    SmartInternalPage *cur_node = node_res.page;
    if (!cur_node->header.matches(key)) {
      if (from_cache) {
        // internal header 与 key prefix 不匹配时同样先回 root。这样不会把
        // read-only 阶段的大量负查找误记为 cache invalidation。
        defer_cache_hit_invalidation(
            &SmartRdmaStats::point_cache_header_mismatches);
        entry_to_cur_node = co_await read_root_entry();
        ptr_to_entry = options_.root_entry;
        depth = 1;
        from_cache = false;
        from_fixed_cache = false;
        pending_fixed.clear();
        continue;
      }
      co_return std::nullopt;
    }

    if (radix_cache != nullptr && depth == cur_node->header.depth()) {
      const r_addr node_records_addr =
          smart_to_r_addr(entry_to_cur_node) + kSmartPageRecordsOffset;
      perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return radix_cache->add_to_cache(key, *cur_node, node_records_addr,
                                cache_stats); });
    }
    if (fixed_entry_cache_ != nullptr && fixed_entry_cache_->internal_enabled() &&
        depth == cur_node->header.depth()) {
      pending_fixed.push_back({ptr_to_entry, entry_to_cur_node, depth});
    }
    from_cache = false;
    from_fixed_cache = false;

    depth = cur_node->header.depth() + cur_node->header.partial_len();
    const uint8_t target_partial = smart_key_partial(key, depth);
    const uint16_t max_slots =
        smart_node_slot_count(entry_to_cur_node.node_type());
    const r_addr node_records_addr =
        smart_to_r_addr(entry_to_cur_node) + kSmartPageRecordsOffset;

    bool found_next = false;
    for (uint16_t i = 0; i < max_slots; ++i) {
      const SmartInternalEntry cur_entry = cur_node->records[i];
      if (!cur_entry.is_null() && cur_entry.partial() == target_partial) {
        ptr_to_entry =
            node_records_addr + static_cast<uint64_t>(i) *
                                    sizeof(SmartInternalEntry);
        entry_to_cur_node = cur_entry;
        ++depth;
        found_next = true;
        break;
      }
    }

    if (!found_next) {
      co_return std::nullopt;
    }
  }
}

task<std::vector<mart::KVPair>> SmartRdmaClient::scan(mart::Key start,
                                                      size_t count) {
  // scan 是 correctness-first 的 ordered traversal。若 cache 能给出 range
  // survivor candidates，先进入 cache phase；cache phase 结果不完整时再从 root
  // fallback 补齐。任何 cached frame 被远端校验证明不可信，都会丢弃本 phase
  // 临时结果并从 root 重新扫描原始 start。
  SmartRadixCache *radix_cache = active_radix_cache();
  SmartRadixCacheStats *cache_stats = active_radix_cache_stats();
  static const bool sample_node_widths = [] {
    const char* value = std::getenv("DMINDEX_SMART_SCAN_NODE_WIDTHS");
    return value && std::string_view(value) == "1";
  }();
  std::vector<mart::KVPair> result;
  if (count == 0) {
    co_return result;
  }

  if (count == 1 && fixed_entry_cache_ && fixed_entry_cache_->hybrid()) {
    ++stats_.scan_exact_leaf_probes;
    SmartFixedEntryCacheRecord hit;
    const bool found = perf.Measure(dmindex::perf::Metric::CacheExactLookup, [&] {
      return fixed_entry_cache_->find_exact(start, hit);
    });
    if (found) {
      ++stats_.scan_exact_leaf_hits;
      buffer_alloc_->ReSet(0);
      const SmartLeafRecordView leaf =
          co_await read_leaf_record(hit.entry, hit.ptr_to_entry, true);
      if (leaf.is_valid && key_equal(leaf.key, start)) {
        ++stats_.scan_exact_leaf_used;
        result.push_back(
            mart::KVPair{mart::OwnedBytes(leaf.key), mart::OwnedBytes(leaf.value)});
        co_return result;
      }
      if (!leaf.is_valid) {
        stats_.fixed_cache_invalidations +=
            perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&] {
              return fixed_entry_cache_->invalidate(hit);
            }) ? 1 : 0;
      }
    }
  }

  std::vector<SmartScanFrame> stack;
  bool cache_phase = false;
  bool point_cache_phase = false;
  SmartRadixCacheHit start_hit;
  bool has_point_hit = false;
  std::vector<SmartRadixCacheHit> cache_hits;
  bool has_cache_hits = false;
  if (radix_cache != nullptr && options_.scan_point_cache_start) {
    has_point_hit = perf.Measure(dmindex::perf::Metric::CacheLookup, [&] {
      return radix_cache->search_from_cache(start, start_hit, cache_stats);
    });
  } else if (radix_cache != nullptr) {
    const auto begin = false /* legacy timer replaced by perf */
                           ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
    has_cache_hits =
        options_.scan_range_cache_survivors
            ? perf.Measure(dmindex::perf::Metric::CacheRangeLookup, [&]() -> decltype(auto) { return radix_cache->search_range_survivors_from_cache(start,
                                                             cache_hits,
                                                             cache_stats); })
            : perf.Measure(dmindex::perf::Metric::CacheRangeLookup, [&]() -> decltype(auto) { return radix_cache->search_range_from_cache(start, cache_hits,
                                                   cache_stats); });
    if (false /* legacy timer replaced by perf */) {
      ++stats_.radix_cache_range_lookup_calls;
      stats_.radix_cache_range_lookup_ns += static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - begin)
              .count());
    }
  }
  SmartFixedEntryCacheRecord fixed_scan_hit;
  bool has_fixed_scan_hit = false;
  size_t fixed_ancestor_scopes = 0;
  if (!has_point_hit && !has_cache_hits && fixed_entry_cache_ != nullptr &&
      fixed_entry_cache_->internal_enabled()) {
    ++stats_.fixed_cache_probes;
    const auto begin = false /* legacy timer replaced by perf */
                           ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
    if (!options_.scan_point_cache_start && count > 1) {
      fixed_ancestor_scopes = perf.Measure(dmindex::perf::Metric::CacheRangeLookup, [&] {
        return fixed_entry_cache_->visit_internal_ancestors(
            start, [&](const SmartFixedEntryCacheRecord &hit) {
              stack.emplace_back(hit.entry, hit.ptr_to_entry, hit.start_depth(),
                                 true, 0, true, SmartRadixCacheHandle{}, true, hit);
            });
      });
      has_fixed_scan_hit = fixed_ancestor_scopes != 0;
    } else {
      has_fixed_scan_hit =
          perf.Measure(dmindex::perf::Metric::CacheExactLookup, [&]() -> decltype(auto) { return fixed_entry_cache_->find_internal(start, fixed_scan_hit); });
    }
    if (false /* legacy timer replaced by perf */) {
      const uint64_t elapsed_ns = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - begin)
              .count());
      ++stats_.fixed_cache_lookup_calls;
      stats_.fixed_cache_lookup_ns += elapsed_ns;
      if (has_fixed_scan_hit)
        stats_.fixed_cache_hit_lookup_ns += elapsed_ns;
      else
        stats_.fixed_cache_miss_lookup_ns += elapsed_ns;
    }
    if (has_fixed_scan_hit)
      ++stats_.fixed_cache_hits;
    else
      ++stats_.fixed_cache_misses;
  }
  if (has_point_hit) {
    // Same candidate as Get, not an existence proof. Keep BORDER and remote
    // validation; an exhausted subtree resumes through the existing root path.
    stack.emplace_back(start_hit.entry, start_hit.ptr_to_entry,
                       start_hit.depth + 1, true, 0, true, start_hit.handle);
    cache_phase = true;
    point_cache_phase = true;
    if (start_hit.entry.is_leaf()) ++stats_.scan_point_cache_leaf_starts;
    else ++stats_.scan_point_cache_internal_starts;
  } else if (has_cache_hits) {
    // cache hits 按 partial 升序生成；栈是后进先出，所以反向压栈以保持 scan
    // 读取顺序递增。range_lower_bound_border 表示该 child 是否仍在 start 左边界上。
    for (auto it = cache_hits.rbegin(); it != cache_hits.rend(); ++it) {
      const bool lower_bound_border =
          options_.scan_range_cache_survivors
              ? it->range_lower_bound_border
              : it->entry.partial() == smart_key_partial(start, it->depth);
      stack.emplace_back(it->entry, it->ptr_to_entry, it->depth + 1,
                         lower_bound_border, 0, true, it->handle);
    }
    cache_phase = true;
  } else if (has_fixed_scan_hit) {
    // A fixed-cache internal entry covers only the subtree containing start.
    // Scan it first, then let the existing root fallback append keys from
    // larger sibling subtrees after exclusive_after.
    if (fixed_ancestor_scopes == 0) {
      stack.emplace_back(fixed_scan_hit.entry, fixed_scan_hit.ptr_to_entry,
                         fixed_scan_hit.start_depth(), true, 0, true,
                         SmartRadixCacheHandle{}, true, fixed_scan_hit);
    }
    cache_phase = true;
  } else {
    SmartInternalEntry root = co_await read_root_entry();
    stack.emplace_back(root, options_.root_entry, 1, true, 0);
  }

  mart::OwnedBytes exclusive_after;
  bool has_exclusive_after = false;
  bool cache_phase_restart_needed = false;
  std::unordered_set<uint64_t> seen_child_tokens;
  // 对齐 Old range_query 的 token 思路：同一个远端 child pointer 在 cache phase
  // 和 root fallback 中只消费一次，避免 duplicate leaf/node；retry frame 例外，
  // 因为它代表同一远端地址的重新校验。
  auto claim_scan_frame = [&](const SmartScanFrame &frame) {
    if (frame.entry.is_null()) {
      return false;
    }
    const uint64_t child_token = smart_to_r_addr(frame.entry).to_u64();
    if (frame.retry_count > 0) {
      seen_child_tokens.insert(child_token);
      return true;
    }
    if (!seen_child_tokens.insert(child_token).second) {
      ++stats_.scan_duplicate_frame_skips;
      return false;
    }
    return true;
  };
  auto mark_cache_phase_incomplete = [&]() {
    // cached survivor 一旦出现 stale/inconsistent/type/boundary 问题，当前 phase
    // 的结果可能缺一段 key range，必须整体放弃并回到 root。
    if (!cache_phase) {
      return;
    }
    cache_phase_restart_needed = true;
    result.clear();
    has_exclusive_after = false;
    exclusive_after = mart::OwnedBytes{};
    seen_child_tokens.clear();
    stack.clear();
  };
  while (result.size() < count) {
    if (stack.empty()) {
      if (cache_phase) {
        if (point_cache_phase && !cache_phase_restart_needed)
          ++stats_.scan_point_cache_exhausted;
        point_cache_phase = false;
        cache_phase = false;
        if (cache_phase_restart_needed) {
          cache_phase_restart_needed = false;
          ++stats_.scan_cache_restarts;
        } else if (!result.empty()) {
          exclusive_after = result.back().key;
          has_exclusive_after = true;
        }
        SmartInternalEntry root = co_await read_root_entry();
        stack.emplace_back(root, options_.root_entry, 1, true, 0);
        continue;
      }
      break;
    }

    SmartScanFrame frame = stack.back();
    stack.pop_back();
    if (!claim_scan_frame(frame)) {
      continue;
    }

    buffer_alloc_->ReSet(0);
    if (frame.entry.is_leaf()) {
      // Never materialize more leaf records than this scan can still return.
      // Stack order is already key order, so a short scan can consume one
      // candidate at a time and continue only when that candidate is stale or
      // falls below the lower bound.  The old fixed-size batch read up to eight
      // records even for scan(start, 1), which was pure implementation
      // overfetch rather than an ART requirement.
      const size_t leaf_batch_max = std::min(
          static_cast<size_t>(
              smart_effective_read_doorbell_batch(
                  options_.scan_leaf_batch_max, id_.coro_per_thread)),
          count - result.size());
      // 连续 leaf frame 合并成 doorbell_read 批量读取。短 record 可一次读完；
      // entry 中 kv_len=0 或 header 显示更长时，第二轮批量补读完整 record。
      std::vector<SmartScanFrame> leaf_frames;
      leaf_frames.reserve(leaf_batch_max);
      leaf_frames.push_back(frame);
      while (leaf_frames.size() < leaf_batch_max &&
             !stack.empty() && stack.back().entry.is_leaf()) {
        SmartScanFrame next_frame = stack.back();
        stack.pop_back();
        if (!claim_scan_frame(next_frame)) {
          continue;
        }
        leaf_frames.push_back(next_frame);
      }
      ++stats_.scan_leaf_batch_requests;
      stats_.scan_leaf_batch_records += leaf_frames.size();

      std::vector<char *> records(leaf_frames.size(), nullptr);
      std::vector<uint64_t> hinted_sizes(leaf_frames.size(), 0);
      std::map<uint64_t, std::vector<SingleRead>> reads_by_mem;
      auto local_perf_0 = perf.Start(dmindex::perf::Metric::RecordParse);
      for (size_t i = 0; i < leaf_frames.size(); ++i) {
        const SmartScanFrame &leaf_frame = leaf_frames[i];
        hinted_sizes[i] =
            static_cast<uint64_t>(
                leaf_frame.entry.leaf_length_units()) *
            SmartPackedGAddr::kAddressAlign;
        if (hinted_sizes[i] == 0) {
          // leaf length hint 放不下时为 0：先读 header，随后按 key_len/value_len
          // 计算完整 record_size 再补读。
          hinted_sizes[i] = sizeof(SmartLeafRecordHeader);
        }
        records[i] = buffer_alloc_->alloc<char>(hinted_sizes[i], true);
        const r_addr leaf_addr = smart_to_r_addr(leaf_frame.entry);
        reads_by_mem[leaf_addr.mem_id].emplace_back(
            leaf_addr, records[i], static_cast<uint32_t>(hinted_sizes[i]));
      }
      perf.Stop(local_perf_0);

      for (auto &[_, reads] : reads_by_mem) {
        ++stats_.scan_leaf_batch_reads;
        for (const SingleRead &read : reads)
          stats_.scan_leaf_batch_read_bytes += std::get<2>(read);
        ++stats_.rdma_await_stages;
        auto rdma_read_perf_5 = perf.Start(dmindex::perf::Metric::ReadBatch);
        co_await dmindex::rdma::Transport(*ctx_).read_batch(reads);
        perf.Stop(rdma_read_perf_5);
      }

      std::vector<uint64_t> record_sizes(leaf_frames.size(), 0);
      std::map<uint64_t, std::vector<SingleRead>> full_reads_by_mem;
      auto local_perf_1 = perf.Start(dmindex::perf::Metric::RecordParse);
      for (size_t i = 0; i < leaf_frames.size(); ++i) {
        const SmartScanFrame &leaf_frame = leaf_frames[i];
        auto *header =
            reinterpret_cast<SmartLeafRecordHeader *>(records[i]);
        record_sizes[i] =
            smart_leaf_record_size(header->key_len, header->value_len);
        if (record_sizes[i] <= hinted_sizes[i]) {
          continue;
        }
        if (leaf_frame.from_cache &&
            !leaf_header_is_valid(*header, leaf_frame.ptr_to_entry,
                                  true)) {
          ++stats_.scan_cache_leaf_full_read_skips;
          continue;
        }
        records[i] = buffer_alloc_->alloc<char>(record_sizes[i], true);
        const r_addr leaf_addr = smart_to_r_addr(leaf_frame.entry);
        full_reads_by_mem[leaf_addr.mem_id].emplace_back(
            leaf_addr, records[i], static_cast<uint32_t>(record_sizes[i]));
      }
      perf.Stop(local_perf_1);

      for (auto &[_, reads] : full_reads_by_mem) {
        ++stats_.scan_leaf_full_batch_reads;
        for (const SingleRead &read : reads)
          stats_.scan_leaf_full_batch_read_bytes += std::get<2>(read);
        ++stats_.rdma_await_stages;
        auto rdma_read_perf_6 = perf.Start(dmindex::perf::Metric::ReadBatch);
        co_await dmindex::rdma::Transport(*ctx_).read_batch(reads);
        perf.Stop(rdma_read_perf_6);
      }

      for (size_t i = 0; i < leaf_frames.size() && result.size() < count;
           ++i) {
        if (cache_phase_restart_needed) {
          break;
        }
        SmartScanFrame &leaf_frame = leaf_frames[i];
        const r_addr leaf_addr = smart_to_r_addr(leaf_frame.entry);
        auto *header =
            reinterpret_cast<SmartLeafRecordHeader *>(records[i]);
        record_sizes[i] =
            smart_leaf_record_size(header->key_len, header->value_len);

        if (!leaf_frame.from_cache &&
            header->reverse_pointer != leaf_frame.ptr_to_entry.to_u64()) {
          // 非 cache 路径读到旧 reverse pointer 时，用 CAS_N 做 best-effort 修正。
          // cache 路径不能修正，因为 stale cache 必须靠 reverse pointer 暴露出来。
          ++stats_.rdma_await_stages;
          stats_.rdma_atomic_wqes += 1;
          auto rdma_perf_6 = perf.Start(dmindex::perf::Metric::Atomic);
          co_await ctx_->cas_n(leaf_addr, header->reverse_pointer,
                               leaf_frame.ptr_to_entry.to_u64());
          perf.Stop(rdma_perf_6);
          ++stats_.reverse_pointer_cas;
        }

        const bool is_valid =
            leaf_header_is_valid(*header, leaf_frame.ptr_to_entry,
                                 leaf_frame.from_cache);
        if (!is_valid) {
          if (leaf_frame.from_cache && radix_cache != nullptr) {
            ++stats_.scan_cache_leaf_invalidations;
            perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return radix_cache->invalidate(leaf_frame.cache_handle, cache_stats); });
            mark_cache_phase_incomplete();
            continue;
          }
          if (leaf_frame.retry_count < options_.max_read_retry) {
            ++stats_.scan_leaf_invalid_retries;
            SmartInternalEntry observed =
                co_await read_entry(leaf_frame.ptr_to_entry);
            stack.emplace_back(observed, leaf_frame.ptr_to_entry,
                               leaf_frame.depth,
                               leaf_frame.lower_bound_border,
                               leaf_frame.retry_count + 1);
          }
          continue;
        }

        if (!smart_leaf_record_is_consistent(records[i], record_sizes[i])) {
          if (leaf_frame.retry_count < options_.max_read_retry) {
            ++stats_.scan_leaf_inconsistent_retries;
            stack.emplace_back(leaf_frame.entry, leaf_frame.ptr_to_entry,
                               leaf_frame.depth,
                               leaf_frame.lower_bound_border,
                               leaf_frame.retry_count + 1,
                               leaf_frame.from_cache,
                               leaf_frame.cache_handle);
          } else if (leaf_frame.from_cache) {
            ++stats_.scan_cache_leaf_inconsistent_restarts;
            if (radix_cache != nullptr) {
              perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return radix_cache->invalidate(leaf_frame.cache_handle,
                                      cache_stats); });
            }
            mark_cache_phase_incomplete();
          }
          continue;
        }

        const mart::Key key = leaf_key(records[i], *header);
        const int start_compare = key.compare(start);
        const bool after_start = start_compare >= 0;
        const bool after_exclusive =
            !has_exclusive_after ||
            key.compare(exclusive_after.slice()) > 0;
        // exclusive_after 只在 cache phase 成功产出部分结果后启用，用来让 root
        // fallback 补齐剩余范围时不重复返回已经交付的最大 key。
        if (after_start && after_exclusive) {
          if (count == 1 && start_compare == 0 && fixed_entry_cache_ &&
              fixed_entry_cache_->hybrid() &&
              header->reverse_pointer == leaf_frame.ptr_to_entry.to_u64()) {
            perf.Measure(dmindex::perf::Metric::CacheFill, [&] {
              return fixed_entry_cache_->record(start, leaf_frame.ptr_to_entry,
                                                leaf_frame.entry);
            });
          }
          result.push_back(
              mart::KVPair{mart::OwnedBytes(key),
                           mart::OwnedBytes(leaf_value(records[i],
                                                       *header))});
        }
      }
      continue;
    }

    const size_t node_batch_max = static_cast<size_t>(
        smart_effective_read_doorbell_batch(options_.scan_node_batch_max,
                                            id_.coro_per_thread));
    // 连续 internal frame 同样按 mem_id 分组 doorbell_read。与 leaf batch
    // 不同，这些 frame 可能属于不同 sibling subtree；batch > 1 会在短 scan
    // 中 speculative 地展开本来不需要访问的范围，因此默认只按需读取一个。
    // 初始 read size 根据 parent entry 里的 expected type 决定；若远端 header
    // 已 grow 到更大 type，再批量补读新增 slots。
    std::vector<SmartScanFrame> node_frames;
    node_frames.reserve(node_batch_max);
    node_frames.push_back(frame);
    while (node_frames.size() < node_batch_max &&
           !stack.empty() && !stack.back().entry.is_leaf()) {
      SmartScanFrame next_frame = stack.back();
      stack.pop_back();
      if (!claim_scan_frame(next_frame)) {
        continue;
      }
      node_frames.push_back(next_frame);
    }
    ++stats_.scan_node_batch_requests;
    stats_.scan_node_batch_pages += node_frames.size();

    std::vector<SmartInternalEntry> node_entries(node_frames.size());
    std::vector<SmartInternalPage *> pages(node_frames.size(), nullptr);
    std::vector<uint16_t> expected_slots(node_frames.size(), 0);
    std::vector<uint64_t> read_sizes(node_frames.size(), 0);
    std::vector<bool> type_correct(node_frames.size(), true);
    std::map<uint64_t, std::vector<SingleRead>> reads_by_mem;

    for (size_t i = 0; i < node_frames.size(); ++i) {
      SmartScanFrame &node_frame = node_frames[i];
      node_entries[i] = node_frame.entry;
      pages[i] = buffer_alloc_->alloc<SmartInternalPage>(1, true);
      const SmartNodeType expected_type = node_entries[i].node_type();
      expected_slots[i] = smart_node_slot_count(expected_type);
      if (sample_node_widths) {
        unsigned slots = expected_slots[i];
        unsigned bucket = 0;
        while (slots > 4) { slots /= 2; ++bucket; }
        ++stats_.scan_node_slot_widths[bucket];
      }
      read_sizes[i] = smart_internal_page_read_size(expected_type);
      const r_addr node_addr = smart_to_r_addr(node_entries[i]);
      reads_by_mem[node_addr.mem_id].emplace_back(
          node_addr, pages[i], static_cast<uint32_t>(read_sizes[i]));
    }

    for (auto &[_, reads] : reads_by_mem) {
      ++stats_.scan_node_batch_reads;
      for (const SingleRead &read : reads)
        stats_.scan_node_batch_read_bytes += std::get<2>(read);
      ++stats_.rdma_await_stages;
      auto rdma_read_perf_7 = perf.Start(dmindex::perf::Metric::ReadBatch);
      co_await dmindex::rdma::Transport(*ctx_).read_batch(reads);
      perf.Stop(rdma_read_perf_7);
    }

    std::map<uint64_t, std::vector<SingleRead>> remain_reads_by_mem;
    for (size_t i = 0; i < node_frames.size(); ++i) {
      SmartInternalEntry &node_entry = node_entries[i];
      SmartInternalPage *node = pages[i];
      const SmartNodeType actual_type = node->header.node_type();
      const SmartNodeType expected_type = node_entry.node_type();
      type_correct[i] = actual_type == expected_type;
      if (type_correct[i]) {
        continue;
      }

      if (smart_node_type_is_live(actual_type)) {
        const uint16_t actual_slots = smart_node_slot_count(actual_type);
        if (actual_slots > expected_slots[i]) {
          const r_addr node_addr = smart_to_r_addr(node_entry);
          const uint64_t remain_size =
              static_cast<uint64_t>(actual_slots - expected_slots[i]) *
              sizeof(SmartInternalEntry);
          remain_reads_by_mem[node_addr.mem_id].emplace_back(
              node_addr + read_sizes[i], &node->records[expected_slots[i]],
              static_cast<uint32_t>(remain_size));
        }
        node_entry = SmartInternalEntry::node(
            node_entry.partial(), actual_type, node_entry.mem_id(),
            node_entry.p_addr());
      }
    }

    for (auto &[_, reads] : remain_reads_by_mem) {
      ++stats_.scan_node_remain_batch_reads;
      for (const SingleRead &read : reads)
        stats_.scan_node_remain_batch_read_bytes += std::get<2>(read);
      ++stats_.rdma_await_stages;
      auto rdma_read_perf_8 = perf.Start(dmindex::perf::Metric::ReadBatch);
      co_await dmindex::rdma::Transport(*ctx_).read_batch(reads);
      perf.Stop(rdma_read_perf_8);
    }

    for (size_t ri = node_frames.size(); ri > 0; --ri) {
      if (cache_phase_restart_needed) {
        break;
      }
      const size_t i = ri - 1;
      SmartScanFrame node_frame = node_frames[i];
      SmartInternalEntry node_entry = node_entries[i];
      SmartInternalPage *node = pages[i];
      const r_addr node_addr = smart_to_r_addr(node_entry);

      const bool is_valid = smart_internal_page_is_valid(
          *node, smart_from_r_addr(node_frame.ptr_to_entry),
          node_frame.depth, node_frame.from_cache);
      if (!is_valid) {
        if (node_frame.from_cache) {
          ++stats_.scan_cache_node_invalidations;
          if (node_frame.from_fixed_cache && fixed_entry_cache_ != nullptr) {
            stats_.fixed_cache_invalidations +=
                perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return fixed_entry_cache_->invalidate(
                    node_frame.fixed_cache_record); })
                    ? 1
                    : 0;
          } else if (radix_cache != nullptr) {
            perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return radix_cache->invalidate(node_frame.cache_handle, cache_stats); });
          }
          mark_cache_phase_incomplete();
          continue;
        }
        if (node_frame.retry_count < options_.max_read_retry) {
          ++stats_.scan_node_invalid_retries;
          SmartInternalEntry observed =
              co_await read_entry(node_frame.ptr_to_entry);
          stack.emplace_back(observed, node_frame.ptr_to_entry,
                             node_frame.depth,
                             node_frame.lower_bound_border,
                             node_frame.retry_count + 1);
        }
        continue;
      }

      if (!node_frame.from_cache &&
          node->reverse_pointer != node_frame.ptr_to_entry.to_u64()) {
        // Only a page at the expected routing depth is allowed to repair its
        // reverse pointer. A shallower/deeper page belongs to a split
        // transition or stale traversal and was rejected above.
        audit_internal_mutation(
            node_addr, sizeof(uint64_t),
            SmartInternalMutationKind::ReversePointer,
            "scan_reverse_pointer_repair");
        ++stats_.rdma_await_stages;
        stats_.rdma_atomic_wqes += 1;
        auto rdma_perf_7 = perf.Start(dmindex::perf::Metric::Atomic);
        co_await ctx_->cas_n(node_addr, node->reverse_pointer,
                             node_frame.ptr_to_entry.to_u64());
        perf.Stop(rdma_perf_7);
        ++stats_.reverse_pointer_cas;
      }

      if (node_frame.from_cache && !type_correct[i]) {
        ++stats_.scan_cache_node_type_mismatches;
        if (node_frame.from_fixed_cache && fixed_entry_cache_ != nullptr) {
          stats_.fixed_cache_invalidations +=
              perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return fixed_entry_cache_->invalidate(node_frame.fixed_cache_record); })
                  ? 1
                  : 0;
        } else if (radix_cache != nullptr) {
          perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return radix_cache->invalidate(node_frame.cache_handle, cache_stats); });
        }
        mark_cache_phase_incomplete();
        continue;
      }

      bool node_lower_bound_border = node_frame.lower_bound_border;
      bool skip_node = false;
      if (node_lower_bound_border) {
        // BORDER 状态下比较 compressed header partial：
        // node partial < start partial 说明整棵子树在左侧，跳过；
        // node partial > start partial 则进入 INSIDE，后续 child 不再受 start 边界约束。
        for (uint8_t partial_idx = 0;
             partial_idx < node->header.partial_len(); ++partial_idx) {
          const uint8_t node_partial = node->header.partial(partial_idx);
          const uint8_t start_partial =
              smart_key_partial(start,
                                node->header.depth() + partial_idx);
          if (node_partial < start_partial) {
            skip_node = true;
            break;
          }
          if (node_partial > start_partial) {
            node_lower_bound_border = false;
            break;
          }
        }
      }
      if (skip_node) {
        if (node_frame.from_cache && node_frame.lower_bound_border) {
          ++stats_.scan_cache_boundary_mismatches;
          if (node_frame.from_fixed_cache && fixed_entry_cache_ != nullptr) {
            stats_.fixed_cache_invalidations +=
                perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return fixed_entry_cache_->invalidate(
                    node_frame.fixed_cache_record); })
                    ? 1
                    : 0;
          } else if (radix_cache != nullptr) {
            perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return radix_cache->invalidate(node_frame.cache_handle, cache_stats); });
          }
          mark_cache_phase_incomplete();
        }
        continue;
      }

      const uint16_t max_slots =
          smart_node_slot_count(node_entry.node_type());
      const r_addr records_addr =
          smart_to_r_addr(node_entry) + kSmartPageRecordsOffset;
      if (radix_cache != nullptr && node_frame.lower_bound_border &&
          node_lower_bound_border) {
        perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return radix_cache->add_to_cache(start, *node, records_addr,
                                  cache_stats); });
      }
      if (fixed_entry_cache_ != nullptr && fixed_entry_cache_->internal_enabled() &&
          node_frame.lower_bound_border && node_lower_bound_border &&
          node_frame.depth == node->header.depth()) {
        perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return fixed_entry_cache_->record(start, node_frame.ptr_to_entry,
                                   node_entry, node_frame.depth); });
        ++stats_.fixed_cache_records;
      }
      const uint32_t child_partial_depth =
          node->header.depth() + node->header.partial_len();
      const uint32_t next_depth = child_partial_depth + 1;

      std::vector<SmartScanChild> children;
      children.reserve(max_slots);
      const uint8_t start_child_partial =
          smart_key_partial(start, child_partial_depth);
      auto local_perf_2 = perf.Start(dmindex::perf::Metric::CandidateSelect);
      for (uint16_t slot = 0; slot < max_slots; ++slot) {
        const SmartInternalEntry child = node->records[slot];
        if (child.is_null()) {
          continue;
        }
        bool child_lower_bound_border = false;
        if (node_lower_bound_border) {
          // 仍在左边界上时，只保留 partial >= start_child_partial 的 child；
          // partial 相等的 child 继续携带 BORDER，partial 更大的 child 进入 INSIDE。
          if (child.partial() < start_child_partial) {
            continue;
          }
          child_lower_bound_border = child.partial() == start_child_partial;
        }
        const r_addr child_ptr =
            records_addr +
            static_cast<uint64_t>(slot) * sizeof(SmartInternalEntry);
        children.emplace_back(child, child_ptr, child_lower_bound_border);
      }
      perf.Stop(local_perf_2);

      auto local_perf_3 = perf.Start(dmindex::perf::Metric::SortMerge);
      std::sort(children.begin(), children.end(),
                [](const SmartScanChild &lhs,
                   const SmartScanChild &rhs) {
                  if (lhs.entry.partial() != rhs.entry.partial()) {
                    return lhs.entry.partial() < rhs.entry.partial();
                  }
                  return lhs.ptr_to_entry.to_u64() <
                         rhs.ptr_to_entry.to_u64();
                });
      perf.Stop(local_perf_3);

      for (auto it = children.rbegin(); it != children.rend(); ++it) {
        stack.emplace_back(it->entry, it->ptr_to_entry, next_depth,
                           it->lower_bound_border, 0);
      }
    }
  }

  if (point_cache_phase && result.size() == count)
    ++stats_.scan_point_cache_completed;
  co_return result;
}

task<SmartReadNodeResult>
SmartRdmaClient::read_node(SmartInternalEntry &entry_to_node,
                           r_addr ptr_to_entry, uint32_t depth,
                           bool from_cache) {
  assert(!entry_to_node.is_leaf());

  // parent entry 中的 node_type 是期望读长。若远端 node 已经 grow，header 会暴露
  // 更大的 actual_type；此时补读新增 slots，并把 entry_to_node 的 type 更新为
  // actual_type，避免上层继续用旧容量解释 records。
  SmartReadNodeResult result;
  result.page = buffer_alloc_->alloc<SmartInternalPage>(1, true);

  const r_addr node_addr = smart_to_r_addr(entry_to_node);
  const SmartNodeType expected_type = entry_to_node.node_type();
  const uint16_t expected_slots = smart_node_slot_count(expected_type);
  const uint64_t read_size = smart_internal_page_read_size(expected_type);

  ++stats_.node_reads;
  stats_.node_read_bytes += read_size;
  ++stats_.rdma_await_stages;
  auto rdma_read_perf_9 = perf.Start(dmindex::perf::Metric::Read);
  co_await dmindex::rdma::Transport(*ctx_).read(node_addr, result.page, static_cast<uint32_t>(read_size));
  perf.Stop(rdma_read_perf_9);

  const SmartNodeType actual_type = result.page->header.node_type();
  result.type_correct = actual_type == expected_type;

  if (!result.type_correct) {
    if (smart_node_type_is_live(actual_type)) {
      const uint16_t actual_slots = smart_node_slot_count(actual_type);
      if (actual_slots > expected_slots) {
        const uint64_t remain_size =
            static_cast<uint64_t>(actual_slots - expected_slots) *
            sizeof(SmartInternalEntry);
        const r_addr remain_ptr = node_addr + read_size;
        SmartInternalEntry *remain_entry =
            &result.page->records[expected_slots];
        ++stats_.node_remain_reads;
        stats_.node_remain_read_bytes += remain_size;
        ++stats_.rdma_await_stages;
        auto rdma_read_perf_10 = perf.Start(dmindex::perf::Metric::Read);
        co_await dmindex::rdma::Transport(*ctx_).read(remain_ptr, remain_entry,
                            static_cast<uint32_t>(remain_size));
        perf.Stop(rdma_read_perf_10);
      }
      entry_to_node = SmartInternalEntry::node(
          entry_to_node.partial(), actual_type, entry_to_node.mem_id(),
          entry_to_node.p_addr());
    }
  }

  const bool depth_matches = result.page->header.depth() == depth;
  if (!from_cache && depth_matches &&
      result.page->header.node_type() != SmartNodeType::Deleted &&
      result.page->reverse_pointer != ptr_to_entry.to_u64()) {
    // 非 cache 路径允许 best-effort 修正 reverse pointer；cache 路径必须保留
    // reverse pointer 校验来识别 stale cached entry。depth 不匹配说明当前
    // reader 撞上 compressed-prefix split 的发布中间态或旧路径，不能把
    // reverse pointer 反向修回已经失效的 parent slot。
    audit_internal_mutation(
        node_addr, sizeof(uint64_t),
        SmartInternalMutationKind::ReversePointer,
        "point_reverse_pointer_repair");
    ++stats_.rdma_await_stages;
    stats_.rdma_atomic_wqes += 1;
    auto rdma_perf_8 = perf.Start(dmindex::perf::Metric::Atomic);
    co_await ctx_->cas_n(node_addr, result.page->reverse_pointer,
                         ptr_to_entry.to_u64());
    perf.Stop(rdma_perf_8);
    ++stats_.reverse_pointer_cas;
  }

  result.is_valid = smart_internal_page_is_valid(
      *result.page, smart_from_r_addr(ptr_to_entry), depth, from_cache);
  co_return result;
}

task<SmartInternalEntry> SmartRdmaClient::read_entry(r_addr ptr_to_entry) {
  auto *entry = buffer_alloc_->alloc<SmartInternalEntry>(1, true);
  ++stats_.entry_reads;
  stats_.entry_read_bytes += sizeof(SmartInternalEntry);
  ++stats_.rdma_await_stages;
  auto rdma_read_perf_11 = perf.Start(dmindex::perf::Metric::Read);
  co_await dmindex::rdma::Transport(*ctx_).read(ptr_to_entry, entry, sizeof(SmartInternalEntry));
  perf.Stop(rdma_read_perf_11);
  co_return *entry;
}

task<SmartLeafRecordView>
SmartRdmaClient::read_leaf_record(SmartInternalEntry entry_to_leaf,
                                  r_addr ptr_to_entry, bool from_cache) {
  assert(entry_to_leaf.is_leaf());

  // leaf entry 的 length units 是一次 RDMA read 的 hint：短 record 直接读完整；
  // 长 record 写 0，只先读 header，再用 key_len/value_len 计算完整长度补读。
  // 读完后必须校验 reverse_pointer 和 checksum，避免读到并发替换中的旧 leaf。
  const r_addr leaf_addr = smart_to_r_addr(entry_to_leaf);
  uint64_t hinted_size =
      static_cast<uint64_t>(entry_to_leaf.leaf_length_units()) *
      SmartPackedGAddr::kAddressAlign;
  if (hinted_size == 0) {
    hinted_size = sizeof(SmartLeafRecordHeader);
  }

  for (uint64_t retry = 0; retry <= options_.max_read_retry; ++retry) {
    uint64_t buffer_size = hinted_size;
    char *record = buffer_alloc_->alloc<char>(buffer_size, true);
    ++stats_.leaf_record_reads;
    stats_.leaf_record_read_bytes += buffer_size;
    ++stats_.rdma_await_stages;
    auto rdma_read_perf_12 = perf.Start(dmindex::perf::Metric::Read);
    co_await dmindex::rdma::Transport(*ctx_).read(leaf_addr, record, static_cast<uint32_t>(buffer_size));
    perf.Stop(rdma_read_perf_12);

    auto *header = reinterpret_cast<SmartLeafRecordHeader *>(record);
    uint64_t record_size =
        smart_leaf_record_size(header->key_len, header->value_len);
    const bool cached_header_is_stale =
        from_cache &&
        !leaf_header_is_valid(*header, ptr_to_entry, true);
    if (record_size > buffer_size && !cached_header_is_stale) {
      buffer_size = record_size;
      record = buffer_alloc_->alloc<char>(buffer_size, true);
      ++stats_.leaf_full_record_reads;
      stats_.leaf_full_record_read_bytes += buffer_size;
      ++stats_.rdma_await_stages;
      auto rdma_read_perf_13 = perf.Start(dmindex::perf::Metric::Read);
      co_await dmindex::rdma::Transport(*ctx_).read(leaf_addr, record,
                          static_cast<uint32_t>(buffer_size));
      perf.Stop(rdma_read_perf_13);
      header = reinterpret_cast<SmartLeafRecordHeader *>(record);
      record_size = smart_leaf_record_size(header->key_len, header->value_len);
      if (record_size > buffer_size) {
        // The leaf was updated between the header probe and full read.  Never
        // checksum bytes beyond the buffer actually fetched from the MN.
        ++stats_.leaf_record_size_race_retries;
        ++stats_.point_leaf_inconsistent_retries;
        hinted_size = record_size;
        continue;
      }
    } else if (record_size > buffer_size && cached_header_is_stale) {
      ++stats_.point_cache_leaf_full_read_skips;
    }

    if (!from_cache && header->reverse_pointer != ptr_to_entry.to_u64()) {
      ++stats_.rdma_await_stages;
      stats_.rdma_atomic_wqes += 1;
      auto rdma_perf_9 = perf.Start(dmindex::perf::Metric::Atomic);
      co_await ctx_->cas_n(leaf_addr, header->reverse_pointer,
                           ptr_to_entry.to_u64());
      perf.Stop(rdma_perf_9);
      ++stats_.reverse_pointer_cas;
    }

    SmartLeafRecordView view;
    view.leaf_addr = leaf_addr;
    view.record_size = record_size;
    view.header = header;
    view.is_valid = leaf_header_is_valid(*header, ptr_to_entry, from_cache);

    if (!view.is_valid) {
      co_return view;
    }

    if (!smart_leaf_record_is_consistent(record, buffer_size)) {
      if (retry < options_.max_read_retry) {
        ++stats_.point_leaf_inconsistent_retries;
      }
      hinted_size = record_size;
      continue;
    }

    view.key = leaf_key(record, *header);
    view.value = leaf_value(record, *header);
    co_return view;
  }

  SmartLeafRecordView view;
  view.leaf_addr = leaf_addr;
  co_return view;
}

task<SmartInsertLeafResult>
SmartRdmaClient::insert_leaf(mart::Key key, mart::Value value,
                             r_addr &leaf_addr, uint8_t partial_key,
                             r_addr ptr_to_entry,
                             SmartInternalEntry old_entry) {
  const uint64_t record_size = smart_leaf_record_size(key.len, value.len);

  // leaf_addr 在一次 insert 状态机中可复用：leaf split 失败后重试时不需要重复
  // 分配/写同一个新 leaf，只修正 reverse pointer 到新的 parent entry。
  if (leaf_addr == r_addr::Null()) {
    char *record = buffer_alloc_->alloc<char>(record_size, true);
    smart_build_leaf_record(record, key, value, ptr_to_entry);

    leaf_addr = allocate_remote_or_abort(
        record_size, "insert_leaf_record", SmartRemoteAllocKind::LeafRecord);
    if (remote_allocation_audit_ != nullptr) {
      remote_allocation_audit_->reject_leaf_write_to_internal(
          leaf_addr, record_size, "insert_leaf_record", id_);
    }
    if (internal_provenance_ != nullptr) {
      const auto *header =
          reinterpret_cast<const SmartLeafRecordHeader *>(record);
      const uint64_t lengths_raw =
          static_cast<uint64_t>(header->key_len) |
          (static_cast<uint64_t>(header->value_len) << 32);
      internal_provenance_->record_leaf_write(
          leaf_addr, record_size, header->reverse_pointer, lengths_raw,
          smart_leaf_meta_word(*header), header->checksum, id_);
    }
    ++stats_.leaf_record_writes;
    stats_.leaf_record_write_bytes += record_size;
    ++stats_.leaf_record_single_write_completions;
    ++stats_.rdma_await_stages;
    auto rdma_perf_10 = perf.Start(dmindex::perf::Metric::Write);
    co_await ctx_->write(leaf_addr, record, static_cast<uint32_t>(record_size));
    perf.Stop(rdma_perf_10);
  } else {
    if (remote_allocation_audit_ != nullptr) {
      remote_allocation_audit_->reject_leaf_write_to_internal(
          leaf_addr, sizeof(uint64_t), "insert_leaf_reverse_pointer", id_);
    }
    auto *rev_ptr = buffer_alloc_->alloc<uint64_t>(1, true);
    *rev_ptr = ptr_to_entry.to_u64();
    ++stats_.leaf_reverse_pointer_writes;
    ++stats_.rdma_await_stages;
    auto rdma_perf_11 = perf.Start(dmindex::perf::Metric::Write);
    co_await ctx_->write(leaf_addr, rev_ptr, sizeof(uint64_t));
    perf.Stop(rdma_perf_11);
  }

  const SmartInternalEntry new_entry = SmartInternalEntry::leaf(
      partial_key, record_size, leaf_addr.mem_id, leaf_addr.p_addr);

  // parent entry 是唯一发布点。record 已经先写入远端，CAS 成功后读者即可通过
  // entry 找到完整 leaf；CAS 失败则 observed 指向竞争者写入的 entry。
  uint64_t observed = old_entry.raw();
  audit_internal_mutation(ptr_to_entry, sizeof(SmartInternalEntry),
                          SmartInternalMutationKind::RecordEntry,
                          "insert_leaf_parent_publish", true);
  ++stats_.rdma_await_stages;
  stats_.rdma_atomic_wqes += 1;
  auto rdma_perf_12 = perf.Start(dmindex::perf::Metric::Atomic);
  const bool inserted =
      co_await ctx_->cas(ptr_to_entry, observed, new_entry.raw());
  perf.Stop(rdma_perf_12);
  ++stats_.leaf_publish_cas;
  stats_.leaf_publish_cas_failures += !inserted;

  SmartInsertLeafResult result;
  result.inserted = inserted;
  result.leaf_addr = leaf_addr;
  result.observed = SmartInternalEntry::from_raw(observed);
  co_return result;
}

task<SmartInsertLeafResult>
SmartRdmaClient::replace_leaf_record(mart::Key key, mart::Value value,
                                     uint8_t partial_key, r_addr ptr_to_entry,
                                     SmartInternalEntry old_entry) {
  // update/overwrite 不原地改 value，而是写新 leaf record 后 CAS parent entry。
  // CAS 成功再把旧 leaf valid 标 0，让并发读通过 valid/checksum/reverse pointer
  // 路径重试或发现新 entry。
  const uint64_t record_size = smart_leaf_record_size(key.len, value.len);
  char *record = buffer_alloc_->alloc<char>(record_size, true);
  smart_build_leaf_record(record, key, value, ptr_to_entry);

  const r_addr new_leaf_addr = allocate_remote_or_abort(
      record_size, "replace_leaf_record", SmartRemoteAllocKind::LeafRecord);
  if (remote_allocation_audit_ != nullptr) {
    remote_allocation_audit_->reject_leaf_write_to_internal(
        new_leaf_addr, record_size, "replace_leaf_record", id_);
  }
  if (internal_provenance_ != nullptr) {
    const auto *header =
        reinterpret_cast<const SmartLeafRecordHeader *>(record);
    const uint64_t lengths_raw =
        static_cast<uint64_t>(header->key_len) |
        (static_cast<uint64_t>(header->value_len) << 32);
    internal_provenance_->record_leaf_write(
        new_leaf_addr, record_size, header->reverse_pointer, lengths_raw,
        smart_leaf_meta_word(*header), header->checksum, id_);
  }
  ++stats_.leaf_record_writes;
  stats_.leaf_record_write_bytes += record_size;
  ++stats_.leaf_record_single_write_completions;
  ++stats_.rdma_await_stages;
  auto rdma_perf_13 = perf.Start(dmindex::perf::Metric::Write);
  co_await ctx_->write(new_leaf_addr, record,
                       static_cast<uint32_t>(record_size));
  perf.Stop(rdma_perf_13);

  const SmartInternalEntry new_entry = SmartInternalEntry::leaf(
      partial_key, record_size, new_leaf_addr.mem_id, new_leaf_addr.p_addr);

  uint64_t observed = old_entry.raw();
  audit_internal_mutation(ptr_to_entry, sizeof(SmartInternalEntry),
                          SmartInternalMutationKind::RecordEntry,
                          "replace_leaf_parent_publish", true);
  ++stats_.rdma_await_stages;
  stats_.rdma_atomic_wqes += 1;
  auto rdma_perf_14 = perf.Start(dmindex::perf::Metric::Atomic);
  const bool inserted =
      co_await ctx_->cas(ptr_to_entry, observed, new_entry.raw());
  perf.Stop(rdma_perf_14);
  ++stats_.leaf_publish_cas;
  stats_.leaf_publish_cas_failures += !inserted;
  if (inserted) {
    co_await invalidate_leaf(smart_to_r_addr(old_entry));
  }

  SmartInsertLeafResult result;
  result.inserted = inserted;
  result.leaf_addr = new_leaf_addr;
  result.observed = SmartInternalEntry::from_raw(observed);
  co_return result;
}

task<bool>
SmartRdmaClient::update_leaf_record_in_place(const SmartLeafRecordView &leaf,
                                             mart::Value value) {
  assert(leaf.is_valid);
  assert(leaf.header != nullptr);
  assert(leaf.value.len == value.len);

  // Old SMART 的同 key overwrite 是 in-place update。变长 KV 下只有 record
  // 长度不变时才能复用该路径；长度变化仍走 copy-on-write leaf 替换。
  const r_addr meta_addr =
      leaf.leaf_addr + offsetof(SmartLeafRecordHeader, valid);
  const r_addr lock_addr =
      leaf.leaf_addr + offsetof(SmartLeafRecordHeader, lock);
  const r_addr value_addr =
      leaf.leaf_addr + sizeof(SmartLeafRecordHeader) + leaf.key.len;
  const r_addr checksum_addr =
      leaf.leaf_addr + offsetof(SmartLeafRecordHeader, checksum);

  uint64_t observed_meta = smart_leaf_meta_word(*leaf.header);
  if (leaf.header->key_len != leaf.key.len ||
      leaf.header->value_len != value.len) {
    co_return false;
  }
  for (uint64_t retry = 0; retry <= options_.max_read_retry; ++retry) {
    const SmartLeafMetaWord meta =
        smart_leaf_meta_word_decode(observed_meta);
    if (!smart_leaf_meta_matches_update(meta)) {
      co_return false;
    }
    // Retry the leaf lock with masked metadata validation directly. Even when
    // the last observed word was locked, compare against the same metadata
    // with lock=0; a successful CAS is the lock acquisition, while a failed
    // CAS returns the current metadata for the next retry.
    const uint64_t unlocked_meta =
        smart_leaf_meta_word(meta.valid, 0, meta.reserved,
                             meta.control_reserved);
    const uint64_t locked_meta =
        smart_leaf_meta_word(meta.valid, 1, meta.reserved,
                             meta.control_reserved);
    uint64_t expected_meta = unlocked_meta;
    ++stats_.rdma_await_stages;
    stats_.rdma_atomic_wqes += 1;
    auto rdma_perf_15 = perf.Start(dmindex::perf::Metric::Atomic);
    const bool locked =
        co_await ctx_->cas(meta_addr, expected_meta, locked_meta);
    perf.Stop(rdma_perf_15);
    ++stats_.leaf_in_place_lock_cas;
    if (!locked) {
      ++stats_.point_leaf_in_place_update_retries;
      observed_meta = expected_meta;
      co_await yield_backoff(retry + 1);
      continue;
    }

    char *payload =
        buffer_alloc_->alloc<char>(leaf.key.len + value.len, true);
    if (leaf.key.len != 0) {
      std::memcpy(payload, leaf.key.data, static_cast<size_t>(leaf.key.len));
    }
    if (value.len != 0) {
      std::memcpy(payload + leaf.key.len, value.data,
                  static_cast<size_t>(value.len));
    }

    auto *checksum = buffer_alloc_->alloc<uint64_t>(1, true);
    *checksum = smart_leaf_checksum(payload, leaf.key.len + value.len);
    auto *unlock = buffer_alloc_->alloc<uint8_t>(1, true);
    *unlock = 0;

    // The lock CAS must complete before any payload write because a failed CAS
    // must not modify the record.  Once the lock is held, all three writes are
    // on the same RC QP and can be posted as one ordered doorbell:
    //
    //   value -> checksum -> unlock (the only signaled WQE)
    //
    // A reader cannot accept the new value before the final unlock becomes
    // visible.  Awaiting the last WQE also keeps every registered local buffer
    // alive until the value and checksum writes have completed.
    std::vector<SingleWrite> writes;
    writes.reserve(value.len == 0 ? 2 : 3);
    if (value.len != 0) {
      writes.emplace_back(value_addr, payload + leaf.key.len,
                          static_cast<uint32_t>(value.len));
      ++stats_.leaf_in_place_value_writes;
      stats_.leaf_in_place_value_write_bytes += value.len;
    }
    writes.emplace_back(checksum_addr, checksum, sizeof(uint64_t));
    writes.emplace_back(lock_addr, unlock, sizeof(uint8_t));
    ++stats_.leaf_in_place_checksum_writes;
    ++stats_.leaf_in_place_unlock_writes;
    ++stats_.leaf_in_place_write_doorbells;
    ++stats_.rdma_await_stages;
    auto rdma_perf_16 = perf.Start(dmindex::perf::Metric::WriteBatch);
    co_await ctx_->doorbell_write(writes);
    perf.Stop(rdma_perf_16);
    ++stats_.point_leaf_in_place_updates;
    co_return true;
  }

  co_return false;
}

task<SmartInsertInternResult>
SmartRdmaClient::insert_intern_node(mart::Key key, mart::Value value,
                                    uint32_t depth, r_addr &leaf_addr,
                                    uint32_t partial_len,
                                    uint8_t diff_partial,
                                    r_addr ptr_to_entry,
                                    SmartInternalEntry old_entry) {
  // leaf/header 分裂都走 out-of-place internal node 链。先批量写新 node 和新 leaf，
  // 再用一个 parent-entry CAS 发布整条链；发布成功后修正旧 leaf/node 的
  // reverse pointer，使后续 cache/读路径能校验到新的 parent entry。
  constexpr uint32_t kCompressedStep = SmartHeader::kPartialLenMax + 1;
  const uint32_t node_count =
      partial_len / kCompressedStep + 1;
  const SmartNodeType node_type = smart_slot_count_to_type(2);

  r_addr batch_start = allocate_remote_or_abort(
      smart_internal_page_full_size() * node_count, "internal_split_pages",
      SmartRemoteAllocKind::InternalPage);

  auto *node_addrs = buffer_alloc_->alloc<r_addr>(node_count, true);
  for (uint32_t i = 0; i < node_count; ++i) {
    node_addrs[i] = batch_start + smart_internal_page_full_size() * i;
  }

  const r_addr leaf_entry_addr =
      node_addrs[node_count - 1] + kSmartPageRecordsOffset +
      sizeof(SmartInternalEntry);
  const bool allocate_new_leaf = leaf_addr == r_addr::Null();
  char *new_leaf = nullptr;
  uint64_t leaf_record_size = smart_leaf_record_size(key.len, value.len);
  if (allocate_new_leaf) {
    new_leaf = buffer_alloc_->alloc<char>(leaf_record_size, true);
    smart_build_leaf_record(new_leaf, key, value, leaf_entry_addr);
    leaf_addr = allocate_remote_or_abort(
        leaf_record_size, "internal_split_leaf",
        SmartRemoteAllocKind::LeafRecord);
    if (remote_allocation_audit_ != nullptr) {
      remote_allocation_audit_->reject_leaf_write_to_internal(
          leaf_addr, leaf_record_size, "internal_split_leaf", id_);
    }
    if (internal_provenance_ != nullptr) {
      const auto *header =
          reinterpret_cast<const SmartLeafRecordHeader *>(new_leaf);
      const uint64_t lengths_raw =
          static_cast<uint64_t>(header->key_len) |
          (static_cast<uint64_t>(header->value_len) << 32);
      internal_provenance_->record_leaf_write(
          leaf_addr, leaf_record_size, header->reverse_pointer, lengths_raw,
          smart_leaf_meta_word(*header), header->checksum, id_);
    }
  }

  SmartInternalPage *pages =
      buffer_alloc_->alloc<SmartInternalPage>(node_count, true);
  r_addr reverse_pointer = ptr_to_entry;
  uint32_t cur_depth = depth;
  uint32_t remaining_partial_len = partial_len;

  for (uint32_t i = 0; i + 1 < node_count; ++i) {
    pages[i] = SmartInternalPage(
        reverse_pointer.to_u64(),
        SmartHeader::make(static_cast<uint8_t>(cur_depth), node_type, key,
                          SmartHeader::kPartialLenMax));
    pages[i].records[0] = SmartInternalEntry::node(
        smart_key_partial(key, cur_depth + SmartHeader::kPartialLenMax),
        node_type, node_addrs[i + 1].mem_id, node_addrs[i + 1].p_addr);
    reverse_pointer = node_addrs[i] + kSmartPageRecordsOffset;
    remaining_partial_len -= kCompressedStep;
    cur_depth += kCompressedStep;
  }

  pages[node_count - 1] = SmartInternalPage(
      reverse_pointer.to_u64(),
      SmartHeader::make(static_cast<uint8_t>(cur_depth), node_type, key,
                        static_cast<uint8_t>(remaining_partial_len)));
  pages[node_count - 1].records[0] =
      old_entry.replace_partial(diff_partial);
  pages[node_count - 1].records[1] = SmartInternalEntry::leaf(
      smart_key_partial(key, cur_depth + remaining_partial_len),
      leaf_record_size, leaf_addr.mem_id, leaf_addr.p_addr);

  std::vector<SingleWrite> writes;
  writes.reserve(node_count + (allocate_new_leaf ? 1 : 0));
  for (uint32_t i = 0; i < node_count; ++i) {
    audit_internal_mutation(
        node_addrs[i], smart_internal_page_full_size(),
        SmartInternalMutationKind::FullPage, "internal_split_page_write");
    if (internal_provenance_ != nullptr) {
      internal_provenance_->record_initial_page(
          batch_start, node_addrs[i], i, node_count,
          pages[i].reverse_pointer, pages[i].header.raw(),
          pages[i].records[0].raw(), pages[i].records[1].raw(), id_);
    }
    writes.emplace_back(node_addrs[i], &pages[i],
                        static_cast<uint32_t>(smart_internal_page_full_size()));
  }
  if (allocate_new_leaf) {
    ++stats_.leaf_record_writes;
    stats_.leaf_record_write_bytes += leaf_record_size;
    if (leaf_addr.mem_id == node_addrs[0].mem_id) {
      writes.emplace_back(leaf_addr, new_leaf,
                          static_cast<uint32_t>(leaf_record_size));
      ++stats_.leaf_record_batched_write_wqes;
    } else {
      ++stats_.leaf_record_single_write_completions;
      ++stats_.rdma_await_stages;
      auto rdma_perf_17 = perf.Start(dmindex::perf::Metric::Write);
      co_await ctx_->write(leaf_addr, new_leaf,
                           static_cast<uint32_t>(leaf_record_size));
      perf.Stop(rdma_perf_17);
    }
  }
  if (!writes.empty()) {
    stats_.internal_write_wqes += node_count;
    stats_.internal_write_bytes +=
        smart_internal_page_full_size() * node_count;
    const size_t batch_max =
        options_.serialize_structural_writes
            ? 1
            : static_cast<size_t>(smart_effective_write_doorbell_batch(
                  writes.size(), id_.coro_per_thread));
    for (size_t begin = 0; begin < writes.size(); begin += batch_max) {
      const size_t end = std::min(writes.size(), begin + batch_max);
      std::vector<SingleWrite> batch(writes.begin() + begin,
                                     writes.begin() + end);
      ++stats_.internal_write_batches;
      ++stats_.rdma_await_stages;
      auto rdma_perf_18 = perf.Start(dmindex::perf::Metric::WriteBatch);
      co_await ctx_->doorbell_write(batch);
      perf.Stop(rdma_perf_18);
    }
  }

  const uint64_t unpublished_readback_bytes =
      (options_.verify_unpublished_internal_pages ||
       options_.verify_cross_mn_internal_page)
          ? smart_internal_page_full_size()
          : (options_.verify_cross_mn_internal_prefix
                 ? kSmartPageRecordsOffset
                 : 0);
  if (unpublished_readback_bytes != 0) {
    auto *observed_pages =
        buffer_alloc_->alloc<SmartInternalPage>(node_count, true);
    for (uint32_t i = 0; i < node_count; ++i) {
      if (!options_.verify_unpublished_internal_pages &&
          node_addrs[i].mem_id == ptr_to_entry.mem_id) {
        continue;
      }
      observed_pages[i] = SmartInternalPage{};
      ++stats_.rdma_await_stages;
      auto rdma_read_perf_14 = perf.Start(dmindex::perf::Metric::Read);
      co_await dmindex::rdma::Transport(*ctx_).read(
          node_addrs[i], &observed_pages[i],
          static_cast<uint32_t>(unpublished_readback_bytes), true);
      perf.Stop(rdma_read_perf_14);
      if (std::memcmp(&pages[i], &observed_pages[i],
                      unpublished_readback_bytes) == 0) {
        continue;
      }
      const auto *expected_bytes =
          reinterpret_cast<const uint8_t *>(&pages[i]);
      const auto *observed_bytes =
          reinterpret_cast<const uint8_t *>(&observed_pages[i]);
      uint64_t first_difference = 0;
      while (first_difference < unpublished_readback_bytes &&
             expected_bytes[first_difference] ==
                 observed_bytes[first_difference]) {
        ++first_difference;
      }
      PRINTLN(
          "SMART unpublished readback mismatch machine:{} thread:{} "
          "coro:{} page_index:{} page_count:{} node_addr:{:x} "
          "parent_entry_addr:{:x} readback_bytes:{} node_mn:{} parent_mn:{} "
          "first_difference:{} expected_reverse:{:x} "
          "observed_reverse:{:x} expected_header:{:x} "
          "observed_header:{:x} expected_record0:{:x} "
          "observed_record0:{:x} expected_record1:{:x} "
          "observed_record1:{:x}",
          id_.machine_id, id_.thread_id, id_.coro_id, i, node_count,
          node_addrs[i].to_u64(), ptr_to_entry.to_u64(),
          unpublished_readback_bytes,
          static_cast<uint32_t>(node_addrs[i].mem_id),
          static_cast<uint32_t>(ptr_to_entry.mem_id), first_difference,
          pages[i].reverse_pointer, observed_pages[i].reverse_pointer,
          pages[i].header.raw(), observed_pages[i].header.raw(),
          pages[i].records[0].raw(), observed_pages[i].records[0].raw(),
          pages[i].records[1].raw(), observed_pages[i].records[1].raw());
      std::abort();
    }
  }

  const SmartInternalEntry new_entry = SmartInternalEntry::node(
      old_entry.partial(), node_type, node_addrs[0].mem_id,
      node_addrs[0].p_addr);
  SmartInternalEntry expected_parent = old_entry;
  SmartInternalEntry observed_parent = old_entry;
  SmartInternalEntry wrapped_child = pages[node_count - 1].records[0];
  bool inserted = false;
  bool rebased_parent_type = false;

  // read_node() trusts the internal header as the latest visible capacity.
  // During an in-place grow, however, the header CAS and parent-entry type CAS
  // are two distinct remote atomics. A split can therefore prepare its child
  // from a newer header while the publishing parent still carries an older
  // type for the same node address. Treat that as a type-only rebase, not as a
  // structural conflict: the already-written split chain remains reusable.
  //
  // There are at most six SMART type transitions. The extra iterations cover
  // a concurrent grow that advances again while this split is rebasing.
  constexpr uint32_t kMaxTypeRebases = 8;
  audit_internal_mutation(ptr_to_entry, sizeof(SmartInternalEntry),
                          SmartInternalMutationKind::RecordEntry,
                          "internal_split_parent_publish", true);
  for (uint32_t attempt = 0; attempt <= kMaxTypeRebases; ++attempt) {
    uint64_t observed_raw = expected_parent.raw();
    ++stats_.rdma_await_stages;
    stats_.rdma_atomic_wqes += 1;
    auto rdma_perf_19 = perf.Start(dmindex::perf::Metric::Atomic);
    inserted =
        co_await ctx_->cas(ptr_to_entry, observed_raw, new_entry.raw());
    perf.Stop(rdma_perf_19);
    ++stats_.internal_publish_cas;
    observed_parent = SmartInternalEntry::from_raw(observed_raw);
    if (inserted) break;

    const bool same_internal_node =
        !expected_parent.is_leaf() && !observed_parent.is_null() &&
        !observed_parent.is_leaf() &&
        observed_parent.partial() == expected_parent.partial() &&
        observed_parent.mem_id() == expected_parent.mem_id() &&
        observed_parent.p_addr() == expected_parent.p_addr();
    if (!same_internal_node || attempt == kMaxTypeRebases) break;

    ++stats_.internal_publish_type_rebase_attempts;
    rebased_parent_type = true;

    // If the parent raced ahead of the header image used to construct the
    // split chain, preserve the larger capacity in the unpublished child
    // entry before publication. A lagging parent (the common case) needs no
    // rewrite because wrapped_child already reflects the newer header.
    if (node_type_at_least(observed_parent.node_type(),
                           wrapped_child.node_type()) &&
        observed_parent.node_type() != wrapped_child.node_type()) {
      wrapped_child =
          observed_parent.replace_partial(wrapped_child.partial());
      auto *wrapped_child_write =
          buffer_alloc_->alloc<SmartInternalEntry>(1, true);
      *wrapped_child_write = wrapped_child;
      ++stats_.internal_write_wqes;
      stats_.internal_write_bytes += sizeof(SmartInternalEntry);
      audit_internal_mutation(
          node_addrs[node_count - 1] + kSmartPageRecordsOffset,
          sizeof(SmartInternalEntry), SmartInternalMutationKind::RecordEntry,
          "internal_split_wrapped_child_rebase");
      ++stats_.rdma_await_stages;
      auto rdma_perf_20 = perf.Start(dmindex::perf::Metric::Write);
      co_await ctx_->write(
          node_addrs[node_count - 1] + kSmartPageRecordsOffset,
          wrapped_child_write, sizeof(SmartInternalEntry));
      perf.Stop(rdma_perf_20);
    }
    expected_parent = observed_parent;
  }

  if (inserted) {
    stats_.internal_publish_type_rebase_successes += rebased_parent_type ? 1 : 0;
    const r_addr new_reverse_pointer =
        node_addrs[node_count - 1] + kSmartPageRecordsOffset;
    if (old_entry.is_leaf()) {
      auto *rev_ptr = buffer_alloc_->alloc<uint64_t>(1, true);
      *rev_ptr = new_reverse_pointer.to_u64();
      ++stats_.leaf_reverse_pointer_writes;
      ++stats_.rdma_await_stages;
      auto rdma_perf_21 = perf.Start(dmindex::perf::Metric::Write);
      co_await ctx_->write(smart_to_r_addr(old_entry), rev_ptr,
                           sizeof(uint64_t));
      perf.Stop(rdma_perf_21);
    } else {
      audit_internal_mutation(
          smart_to_r_addr(old_entry), sizeof(uint64_t),
          SmartInternalMutationKind::ReversePointer,
          "internal_split_old_node_reverse");
      ++stats_.rdma_await_stages;
      stats_.rdma_atomic_wqes += 1;
      auto rdma_perf_22 = perf.Start(dmindex::perf::Metric::Atomic);
      co_await ctx_->cas_n(smart_to_r_addr(old_entry), ptr_to_entry.to_u64(),
                           new_reverse_pointer.to_u64());
      perf.Stop(rdma_perf_22);
      ++stats_.reverse_pointer_cas;
    }
  }

  SmartInsertInternResult result;
  result.inserted = inserted;
  result.observed = observed_parent;
  co_return result;
}

task<SmartInsertBehindResult>
SmartRdmaClient::insert_behind(mart::Key key, mart::Value value,
                               r_addr &leaf_addr, uint8_t partial_key,
                               SmartNodeType node_type,
                               r_addr node_records_addr) {
  // node grow 不移动已有 records。它先在当前 node type 之外、Node256 物理页内
  // 找空 slot 写入新 leaf，随后 cas_node_type 推进可见容量。
  assert(node_type != SmartNodeType::Node256);
  const uint16_t max_slots = smart_node_slot_count(node_type);

  for (uint16_t slot = max_slots; slot < 256; ++slot) {
    ++stats_.grow_insert_behind_probes;
    const r_addr ptr_to_entry =
        node_records_addr +
        static_cast<uint64_t>(slot) * sizeof(SmartInternalEntry);
    auto old_entry = SmartInternalEntry::null();
    auto res = co_await insert_leaf(key, value, leaf_addr, partial_key,
                                    ptr_to_entry, old_entry);
    if (res.inserted) {
      ++stats_.grow_insert_behind_successes;
      SmartInsertBehindResult result;
      result.inserted = true;
      result.slot = slot;
      co_return result;
    }
    if (!res.observed.is_null() && res.observed.partial() == partial_key) {
      SmartInsertBehindResult result;
      result.inserted = false;
      result.slot = slot;
      result.observed = res.observed;
      co_return result;
    }
  }

  assert(false);
  co_return SmartInsertBehindResult{};
}

task<> SmartRdmaClient::cas_node_type(SmartNodeType next_type,
                                      r_addr ptr_to_entry,
                                      SmartInternalEntry entry_to_node,
                                      SmartHeader header) {
  // grow 需要让 parent entry 的 expected type 和 node header type 都达到
  // next_type。同一 mem_id 时优先用 old 风格 cas_2 一次提交两处 CAS；若其中
  // 一边已被其他 coroutine 推进到同等或更大 type，则把该边视为完成。
  const r_addr node_addr = smart_to_r_addr(entry_to_node);
  const r_addr header_addr = node_addr + kSmartPageHeaderOffset;
  audit_internal_mutation(ptr_to_entry, sizeof(SmartInternalEntry),
                          SmartInternalMutationKind::RecordEntry,
                          "grow_parent_type", true);
  audit_internal_mutation(header_addr, sizeof(SmartHeader),
                          SmartInternalMutationKind::Header,
                          "grow_node_header_type");
  bool entry_done = false;
  bool header_done = false;
  uint64_t retry_count = 0;

  while (!entry_done || !header_done) {
    ++retry_count;
    if (retry_count > options_.max_operation_retry) {
      PRINTLN(
          "SMART grow type CAS retry limit exceeded machine:{} thread:{} "
          "coro:{} retry:{} ptr_to_entry:{:x} node_addr:{:x} "
          "current_entry_raw:{:x} current_header_raw:{:x} next_type:{} "
          "entry_done:{} header_done:{}",
          id_.machine_id, id_.thread_id, id_.coro_id, retry_count,
          ptr_to_entry.to_u64(), node_addr.to_u64(), entry_to_node.raw(),
          header.raw(), static_cast<uint32_t>(next_type), entry_done,
          header_done);
      std::abort();
    }
    if (retry_count > 1) ++stats_.grow_type_cas_retries;

    if (!entry_done && !header_done &&
        ptr_to_entry.mem_id == header_addr.mem_id) {
      const SmartInternalEntry new_entry =
          entry_to_node.replace_node_type(next_type);
      uint64_t observed_entry = entry_to_node.raw();
      SingleCAS entry_cas(ptr_to_entry, observed_entry, new_entry.raw());

      const SmartHeader new_header = header.replace_node_type(next_type);
      uint64_t observed_header = header.raw();
      SingleCAS header_cas(header_addr, observed_header, new_header.raw());

      ++stats_.rdma_await_stages;
      stats_.rdma_atomic_wqes += 2;
      auto rdma_perf_23 = perf.Start(dmindex::perf::Metric::AtomicBatch);
      const int result = co_await ctx_->cas_2(entry_cas, header_cas);
      perf.Stop(rdma_perf_23);
      ++stats_.grow_type_cas_batches;
      stats_.grow_type_cas_wqes += 2;
      entry_done = (result & 1) != 0;
      header_done = (result & 2) != 0;

      if (!entry_done) {
        const auto current = SmartInternalEntry::from_raw(observed_entry);
        if (current.is_null() || current.is_leaf() ||
            current.p_addr() != node_addr.p_addr ||
            current.mem_id() != node_addr.mem_id ||
            node_type_at_least(current.node_type(), next_type)) {
          entry_done = true;
        } else {
          entry_to_node = current;
        }
      }

      if (!header_done) {
        const auto current = SmartHeader::from_raw(observed_header);
        if (!current.routing_fields_valid()) {
          throw std::runtime_error(
              "SMART grow observed invalid remote header");
        }
        if (node_type_at_least(current.node_type(), next_type)) {
          header_done = true;
        } else {
          header = current;
        }
      }

      continue;
    }

    if (!entry_done) {
      const SmartInternalEntry new_entry =
          entry_to_node.replace_node_type(next_type);
      uint64_t observed = entry_to_node.raw();
      ++stats_.rdma_await_stages;
      stats_.rdma_atomic_wqes += 1;
      auto rdma_perf_24 = perf.Start(dmindex::perf::Metric::Atomic);
      entry_done = co_await ctx_->cas(ptr_to_entry, observed, new_entry.raw());
      perf.Stop(rdma_perf_24);
      ++stats_.grow_type_cas_batches;
      ++stats_.grow_type_cas_wqes;
      if (!entry_done) {
        const auto current = SmartInternalEntry::from_raw(observed);
        if (current.is_null() || current.is_leaf() ||
            current.p_addr() != node_addr.p_addr ||
            current.mem_id() != node_addr.mem_id ||
            node_type_at_least(current.node_type(), next_type)) {
          entry_done = true;
        } else {
          entry_to_node = current;
        }
      }
    }

    if (!header_done) {
      const SmartHeader new_header = header.replace_node_type(next_type);
      uint64_t observed = header.raw();
      ++stats_.rdma_await_stages;
      stats_.rdma_atomic_wqes += 1;
      auto rdma_perf_25 = perf.Start(dmindex::perf::Metric::Atomic);
      header_done = co_await ctx_->cas(header_addr, observed,
                                       new_header.raw());
      perf.Stop(rdma_perf_25);
      ++stats_.grow_type_cas_batches;
      ++stats_.grow_type_cas_wqes;
      if (!header_done) {
        const auto current = SmartHeader::from_raw(observed);
        if (!current.routing_fields_valid()) {
          throw std::runtime_error(
              "SMART grow observed invalid remote header");
        }
        if (node_type_at_least(current.node_type(), next_type)) {
          header_done = true;
        } else {
          header = current;
        }
      }
    }
  }
}

task<> SmartRdmaClient::cas_header(r_addr header_addr, SmartHeader old_header,
                                   SmartHeader new_header) {
  audit_internal_mutation(header_addr, sizeof(SmartHeader),
                          SmartInternalMutationKind::Header,
                          "compressed_prefix_header_narrow");
  // The wrapper is already visible when this helper runs. A concurrent grow
  // may change only node_type between our original read and this CAS. Preserve
  // that newer type and keep retrying the routing-prefix transition; otherwise
  // readers can remain forever at "new parent depth + old child header".
  SmartHeader expected = old_header;
  for (uint64_t retry = 0; retry <= options_.max_operation_retry; ++retry) {
    const SmartHeader desired =
        new_header.replace_node_type(expected.node_type());
    uint64_t observed_raw = expected.raw();
    ++stats_.rdma_await_stages;
    stats_.rdma_atomic_wqes += 1;
    auto rdma_perf_26 = perf.Start(dmindex::perf::Metric::Atomic);
    const bool updated =
        co_await ctx_->cas(header_addr, observed_raw, desired.raw());
    perf.Stop(rdma_perf_26);
    ++stats_.internal_publish_cas;
    if (updated) co_return;

    const SmartHeader observed = SmartHeader::from_raw(observed_raw);
    if (!observed.routing_fields_valid()) {
      throw std::runtime_error(
          "SMART header narrow observed invalid remote header");
    }
    if (observed.same_routing_prefix(new_header)) {
      // A helper/competing publisher has already completed the same narrow.
      co_return;
    }
    if (!observed.same_routing_prefix(old_header) ||
        observed.node_type() == SmartNodeType::Deleted) {
      PRINTLN(
          "SMART header narrow conflict machine:{} thread:{} coro:{} "
          "header_addr:{:x} old:{:x} target:{:x} observed:{:x}",
          id_.machine_id, id_.thread_id, id_.coro_id, header_addr.to_u64(),
          old_header.raw(), new_header.raw(), observed.raw());
      std::abort();
    }
    expected = observed;
  }

  PRINTLN(
      "SMART header narrow retry limit exceeded machine:{} thread:{} coro:{} "
      "header_addr:{:x} old:{:x} target:{:x}",
      id_.machine_id, id_.thread_id, id_.coro_id, header_addr.to_u64(),
      old_header.raw(), new_header.raw());
  std::abort();
}

task<> SmartRdmaClient::invalidate_leaf(r_addr leaf_addr) {
  if (remote_allocation_audit_ != nullptr) {
    remote_allocation_audit_->reject_leaf_write_to_internal(
        leaf_addr, sizeof(SmartLeafRecordHeader), "invalidate_leaf", id_);
  }
  const r_addr valid_addr =
      leaf_addr + offsetof(SmartLeafRecordHeader, valid);
  auto *zero = buffer_alloc_->alloc<uint8_t>(1, true);
  *zero = 0;
  ++stats_.leaf_invalidate_writes;
  ++stats_.rdma_await_stages;
  auto rdma_perf_27 = perf.Start(dmindex::perf::Metric::Write);
  co_await ctx_->write(valid_addr, zero, sizeof(uint8_t));
  perf.Stop(rdma_perf_27);
}

r_addr SmartRdmaClient::allocate_remote_or_abort(
    uint64_t size, const char *purpose, SmartRemoteAllocKind kind) {
  r_addr addr = remote_alloc_->round_alloc_align(size);
  if (addr != r_addr::Null()) {
    if (remote_allocation_audit_ != nullptr) {
      if (kind == SmartRemoteAllocKind::InternalPage) {
        if (size % smart_internal_page_full_size() != 0) {
          throw std::logic_error(
              "SMART internal allocation is not a whole-page batch");
        }
        remote_allocation_audit_->record_internal_batch(
            addr, static_cast<uint32_t>(
                      size / smart_internal_page_full_size()),
            id_);
      } else {
        remote_allocation_audit_->record_leaf_allocation(
            addr, size, purpose, id_);
      }
    }
    const uint64_t aligned = smart_align_record_size(size);
    if (addr.mem_id >= SmartRdmaStats::kMaxMemoryNodes) {
      throw std::runtime_error("SMART allocation MN id exceeds stats array");
    }
    ++stats_.remote_alloc_ops;
    stats_.remote_alloc_requested_bytes += size;
    stats_.remote_alloc_aligned_bytes += aligned;
    ++stats_.remote_alloc_ops_by_mn[addr.mem_id];
    stats_.remote_alloc_aligned_bytes_by_mn[addr.mem_id] += aligned;
    if (kind == SmartRemoteAllocKind::InternalPage) {
      ++stats_.internal_alloc_ops;
      stats_.internal_alloc_pages += size / smart_internal_page_full_size();
      stats_.internal_alloc_requested_bytes += size;
      stats_.internal_alloc_aligned_bytes += aligned;
    } else {
      ++stats_.leaf_alloc_ops;
      stats_.leaf_alloc_requested_bytes += size;
      stats_.leaf_alloc_aligned_bytes += aligned;
    }
    return addr;
  }

  PRINTLN("SMART remote allocation failed purpose:{} request_bytes:{} "
          "machine:{} thread:{} coro:{} global:{} source:{} allocator_cli:{} "
          "allocator_coro:{} last_region:{} region_count:{}",
          purpose, size, id_.machine_id, id_.thread_id, id_.coro_id,
          id_.global_id, id_.source_id, remote_alloc_->cli_id,
          remote_alloc_->coro_id,
          static_cast<uint32_t>(remote_alloc_->last_region),
          remote_alloc_->num_region);
  if (remote_alloc_->overflow_pool != nullptr) {
    const RAllocOverflowPool::Snapshot pool =
        remote_alloc_->overflow_pool->snapshot();
    PRINTLN("SMART remote overflow pool total_bytes:{} granted_bytes:{} "
            "remaining_bytes:{} chunk_bytes:{}",
            pool.total_bytes, pool.granted_bytes, pool.remaining_bytes(),
            remote_alloc_->overflow_chunk_bytes);
  }
  for (size_t i = 0; i < remote_alloc_->regions.size(); ++i) {
    const r_alloc_region &region = remote_alloc_->regions[i];
    const uint64_t used = region.offset;
    const uint64_t remaining =
        used < region.total_len ? region.total_len - used : 0;
    PRINTLN("SMART remote allocator region index:{} mem_id:{} start:{:x} "
            "total_bytes:{} used_bytes:{} remaining_bytes:{} next_p_addr:{:x}",
            i, static_cast<uint32_t>(region.s_addr.mem_id),
            region.s_addr.p_addr, region.total_len, used, remaining,
            region.s_addr.p_addr + used);
  }

  std::abort();
}



task<> SmartRdmaClient::yield_backoff(uint64_t retry_count) {
  if (options_.barrier_yield_us == 0) {
    co_return;
  }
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

} // namespace smart_index
