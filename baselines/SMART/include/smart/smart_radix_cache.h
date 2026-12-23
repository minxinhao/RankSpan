#pragma once

#include "mart_common/varlen_kv.h"
#include "smart/smart_types.h"

#include "cdrc/atomic_rc_ptr.h"
#include "r_addr.h"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <mutex>
#include <optional>
#include <vector>

#include <tbb/concurrent_unordered_map.h>
#include <tbb/concurrent_queue.h>

namespace smart_index {

// 当前 cache 是 SMART 迁移中的 search-path radix cache：按 escaped partial
// 在本地保存“某个 internal page 的 records_addr + 非空 slot entry”。它服务于
// RDMA 状态机从较深 internal entry 起步，以及 scan 的 range survivor 候选。
//
// 节点结构已经对齐 Old/原版 smart_cache 的 compressed CacheHeader +
// CacheRecords 方向：每个 cache node 保存一段压缩 partial header，records
// 使用 TBB concurrent map 按 partial 懒发布 slot，slot 内同时保存 cache_entry
// 和 next 指针。add 时遇到 header mismatch 会按 Old 的 create parent /
// split old header 路径用 CAS 发布新 parent，再把旧节点 header 缩窄。
struct SmartRadixCacheNode;
struct SmartRadixCacheSlot;

struct SmartRadixCacheRecord {
  uint16_t slot = 0;
  SmartInternalEntry entry;
};

enum class SmartRadixRangeHitKind : uint8_t {
  Deepest,
  AncestorRight,
  AncestorCovering,
};

inline bool smart_radix_cache_record_less(
    const SmartRadixCacheRecord &lhs,
    const SmartRadixCacheRecord &rhs) {
  if (lhs.entry.partial() != rhs.entry.partial()) {
    return lhs.entry.partial() < rhs.entry.partial();
  }
  return lhs.slot < rhs.slot;
}

// 一个 cache entry 对应远端一个 internal page 的 records 区域快照。
// records_addr 用于把 cached slot 还原为远端 parent entry 地址；records 只保存
// 非空 slot，并按 partial/slot 排序，point lookup 和 range lower_bound 都依赖
// 这个顺序。
struct SmartRadixCacheEntry {
  uint32_t depth = 1;
  r_addr records_addr = r_addr::Null();
  std::vector<SmartRadixCacheRecord> records;

  size_t content_size() const {
    return sizeof(depth) + sizeof(records_addr) +
           records.size() * sizeof(SmartRadixCacheRecord);
  }

  std::optional<SmartRadixCacheRecord> find_record(uint8_t partial) const {
    const auto it = std::lower_bound(
        records.begin(), records.end(), partial,
        [](const SmartRadixCacheRecord &record, uint8_t target) {
          return record.entry.partial() < target;
        });
    if (it != records.end() && !it->entry.is_null() &&
        it->entry.partial() == partial) {
      return *it;
    }
    return std::nullopt;
  }
};

using SmartRadixCacheEntryPtr = cdrc::rc_ptr<SmartRadixCacheEntry>;
using SmartRadixCacheAtomicEntryPtr =
    cdrc::atomic_rc_ptr<SmartRadixCacheEntry>;

struct SmartRadixCacheHandle {
  SmartRadixCacheSlot *slot = nullptr;
  SmartRadixCacheEntryPtr entry;

  bool valid() const { return slot != nullptr && static_cast<bool>(entry); }
};

struct SmartRadixCacheHit {
  SmartRadixCacheHandle handle;
  uint16_t slot = 0;
  uint32_t depth = 1;
  r_addr ptr_to_entry = r_addr::Null();
  SmartInternalEntry entry;
  bool range_lower_bound_border = false;
  SmartRadixRangeHitKind range_kind = SmartRadixRangeHitKind::Deepest;

  bool valid() const { return handle.valid() && !entry.is_null(); }
};

struct SmartRadixCacheHeader {
  uint32_t depth = 0;
  std::vector<uint8_t> partial;

  SmartRadixCacheHeader() = default;

  SmartRadixCacheHeader(const std::vector<uint8_t> &cache_key,
                        size_t start, size_t end) {
    depth = static_cast<uint32_t>(start);
    partial.reserve(end > start ? end - start : 0);
    for (size_t i = start; i < end; ++i) {
      partial.push_back(cache_key[i]);
    }
  }

  SmartRadixCacheHeader(uint32_t depth_,
                        std::vector<uint8_t> partial_)
      : depth(depth_), partial(std::move(partial_)) {}

  cdrc::rc_ptr<SmartRadixCacheHeader> split_after(size_t diff_index) const {
    assert(diff_index < partial.size());
    std::vector<uint8_t> next_partial;
    next_partial.reserve(partial.size() - diff_index - 1);
    for (size_t i = diff_index + 1; i < partial.size(); ++i) {
      next_partial.push_back(partial[i]);
    }
    return cdrc::make_rc<SmartRadixCacheHeader>(
        depth + static_cast<uint32_t>(diff_index) + 1,
        std::move(next_partial));
  }

  size_t content_size() const {
    return sizeof(depth) + partial.size() * sizeof(uint8_t);
  }
};

using SmartRadixCacheHeaderPtr = cdrc::rc_ptr<SmartRadixCacheHeader>;
using SmartRadixCacheAtomicHeaderPtr =
    cdrc::atomic_rc_ptr<SmartRadixCacheHeader>;

struct SmartRadixCacheSlot {
  SmartRadixCacheSlot() = default;
  SmartRadixCacheSlot(const SmartRadixCacheSlot &) = delete;
  SmartRadixCacheSlot &operator=(const SmartRadixCacheSlot &) = delete;

  mutable std::mutex entry_mutex;
  SmartRadixCacheAtomicEntryPtr entry{nullptr};
  std::atomic<SmartRadixCacheNode *> next{nullptr};
  std::atomic<bool> eviction_queued{false};
};

struct SmartRadixCachePartialHash {
  size_t operator()(uint8_t partial) const noexcept { return partial; }
};

using SmartRadixCacheRecords =
    tbb::concurrent_unordered_map<uint8_t, SmartRadixCacheSlot *,
                                  SmartRadixCachePartialHash>;

struct SmartRadixCacheNode {
  SmartRadixCacheNode() : header(cdrc::make_rc<SmartRadixCacheHeader>()) {}

  explicit SmartRadixCacheNode(SmartRadixCacheHeaderPtr header_)
      : header(std::move(header_)) {}

  SmartRadixCacheAtomicHeaderPtr header;
  SmartRadixCacheRecords records;
};

// 每个 SmartRdmaClient/coroutine 单独维护的诊断统计。cache 热路径不再持有
// 共享 atomic 统计；runner 只有显式传 --radix-cache-stats 时才汇总这些字段。
struct SmartRadixCacheStats {
  uint64_t add_requests = 0;
  uint64_t entries_added = 0;
  uint64_t add_redundant_skips = 0;
  uint64_t search_requests = 0;
  uint64_t hits = 0;
  uint64_t misses = 0;
  // Physical work performed by one logical radix-cache lookup.  These are
  // deliberately separate from search_requests: a lookup can walk several
  // local radix nodes, compare a compressed partial, and probe several child
  // edges before returning its deepest usable remote-page hint.
  uint64_t search_nodes = 0;
  uint64_t search_edges = 0;
  uint64_t search_partial_bytes = 0;
  uint64_t hit_depth_sum = 0;
  std::array<uint64_t, 256> hit_depth_hist{};
  uint64_t range_requests = 0;
  uint64_t range_hits = 0;
  uint64_t range_misses = 0;
  uint64_t range_candidates = 0;
  uint64_t range_prefix_entries = 0;
  uint64_t range_right_sibling_candidates = 0;
  uint64_t range_survivor_requests = 0;
  uint64_t range_survivor_hits = 0;
  uint64_t range_survivor_misses = 0;
  uint64_t range_survivor_candidates = 0;
  uint64_t range_survivor_deepest_candidates = 0;
  uint64_t range_survivor_ancestor_candidates = 0;
  uint64_t range_survivor_border_candidates = 0;
  uint64_t invalidations = 0;
  uint64_t invalidation_misses = 0;
  uint64_t evictions = 0;

  void merge(const SmartRadixCacheStats &other) {
    add_requests += other.add_requests;
    entries_added += other.entries_added;
    add_redundant_skips += other.add_redundant_skips;
    search_requests += other.search_requests;
    hits += other.hits;
    misses += other.misses;
    search_nodes += other.search_nodes;
    search_edges += other.search_edges;
    search_partial_bytes += other.search_partial_bytes;
    hit_depth_sum += other.hit_depth_sum;
    for (size_t depth = 0; depth < hit_depth_hist.size(); ++depth) {
      hit_depth_hist[depth] += other.hit_depth_hist[depth];
    }
    range_requests += other.range_requests;
    range_hits += other.range_hits;
    range_misses += other.range_misses;
    range_candidates += other.range_candidates;
    range_prefix_entries += other.range_prefix_entries;
    range_right_sibling_candidates +=
        other.range_right_sibling_candidates;
    range_survivor_requests += other.range_survivor_requests;
    range_survivor_hits += other.range_survivor_hits;
    range_survivor_misses += other.range_survivor_misses;
    range_survivor_candidates += other.range_survivor_candidates;
    range_survivor_deepest_candidates +=
        other.range_survivor_deepest_candidates;
    range_survivor_ancestor_candidates +=
        other.range_survivor_ancestor_candidates;
    range_survivor_border_candidates +=
        other.range_survivor_border_candidates;
    invalidations += other.invalidations;
    invalidation_misses += other.invalidation_misses;
    evictions += other.evictions;
  }
};

struct SmartRadixCacheSnapshot {
  size_t allocated_nodes = 0;
  size_t allocated_slots = 0;
  size_t reachable_nodes = 0;
  size_t reachable_slots = 0;
  size_t child_edges = 0;
  size_t live_entries = 0;
  size_t cached_records = 0;
  size_t entry_content_bytes = 0;
  size_t node_header_bytes = 0;
  size_t node_record_bytes = 0;
  size_t slot_bytes = 0;
  size_t structural_bytes = 0;
  size_t total_bytes = 0;
  uint32_t max_route_depth = 0;
  uint32_t max_entry_depth = 0;
};

class SmartRadixCache {
public:
  explicit SmartRadixCache(size_t max_bytes) : max_bytes_(max_bytes) {}

  // 从一次真实 RDMA read_node 得到的 internal page 填充 cache。key 用于决定
  // 这个 page 挂到本地 radix 的哪条 search path；entry 自身保存 page 的
  // records_addr，因此命中后可以直接构造远端 ptr_to_entry。
  bool add_to_cache(mart::Key key, const SmartInternalPage &page,
                    r_addr records_addr,
                    SmartRadixCacheStats *stats = nullptr) {
    if (page.header.depth() == 0) {
      return false;
    }
    std::vector<uint8_t> cache_key = make_page_cache_key(key, page);
    if (cache_key.empty()) {
      return false;
    }

    const uint32_t entry_depth =
        page.header.depth() + page.header.partial_len();
    const uint16_t slot_count = smart_node_slot_count(page.header.node_type());
    size_t non_empty_slots = 0;
    for (uint16_t slot = 0; slot < slot_count; ++slot) {
      if (!page.records[slot].is_null()) {
        ++non_empty_slots;
      }
    }
    if (stats != nullptr) {
      ++stats->add_requests;
    }
    if (non_empty_slots == 0) {
      return false;
    }

    auto entry = cdrc::make_rc<SmartRadixCacheEntry>();
    entry->depth = entry_depth;
    entry->records_addr = records_addr;
    entry->records.reserve(non_empty_slots);
    for (uint16_t slot = 0; slot < slot_count; ++slot) {
      const SmartInternalEntry record = page.records[slot];
      if (!record.is_null()) {
        entry->records.push_back(SmartRadixCacheRecord{slot, record});
      }
    }
    std::sort(entry->records.begin(), entry->records.end(),
              smart_radix_cache_record_less);

    const AddResult add_result =
        insert_cache_entry(cache_key, entry, page, non_empty_slots, stats);
    if (!add_result.inserted) {
      return false;
    }
    if (stats != nullptr) {
      if (add_result.redundant) {
        ++stats->add_redundant_skips;
      } else {
        ++stats->entries_added;
      }
    }
    return true;
  }

  // point 查询只返回当前 key 路径上最深的可用 hint。命中并不代表目标 key
  // 一定存在；SmartRdmaClient 仍会读 leaf/full key 或 internal header 校验，
  // stale hint 由 client 决定失效或从 root 重试。
  bool search_from_cache(mart::Key key, SmartRadixCacheHit &hit,
                         SmartRadixCacheStats *stats = nullptr) {
    if (stats != nullptr) {
      ++stats->search_requests;
    }
    hit = SmartRadixCacheHit{};

    SmartRadixCacheNode *node = &root_;
    while (node != nullptr) {
      if (stats != nullptr) {
        ++stats->search_nodes;
      }
      SmartRadixCacheHeaderPtr header = node->header.load();
      if (!header) {
        break;
      }

      for (size_t i = 0; i < header->partial.size(); ++i) {
        if (stats != nullptr) {
          ++stats->search_partial_bytes;
        }
        const uint32_t depth =
            header->depth + static_cast<uint32_t>(i) + 1;
        if (smart_key_partial(key, depth) != header->partial[i]) {
          node = nullptr;
          break;
        }
      }
      if (node == nullptr) {
        break;
      }

      const uint32_t slot_depth =
          header->depth +
          static_cast<uint32_t>(header->partial.size()) + 1;
      SmartRadixCacheSlot *slot =
          find_slot(*node, smart_key_partial(key, slot_depth));
      if (stats != nullptr) {
        ++stats->search_edges;
      }
      if (slot == nullptr) {
        break;
      }

      SmartRadixCacheEntryPtr entry = load_entry(*slot);
      if (entry) {
        const uint8_t next_partial = smart_key_partial(key, entry->depth);
        std::optional<SmartRadixCacheRecord> record =
            entry->find_record(next_partial);
        if (record.has_value()) {
          hit.handle.slot = slot;
          hit.handle.entry = entry;
          hit.slot = record->slot;
          hit.depth = entry->depth;
          hit.ptr_to_entry =
              entry->records_addr +
              static_cast<uint64_t>(record->slot) *
                  sizeof(SmartInternalEntry);
          hit.entry = record->entry;
        }
      }

      node = slot->next.load(std::memory_order_acquire);
    }

    if (hit.valid()) {
      if (stats != nullptr) {
        ++stats->hits;
        stats->hit_depth_sum += hit.depth;
        ++stats->hit_depth_hist[std::min<size_t>(
            hit.depth, stats->hit_depth_hist.size() - 1)];
      }
      return true;
    }
    if (stats != nullptr) {
      ++stats->misses;
    }
    return false;
  }

  // deepest-only range hint：只消费 start 路径最深 cached page 中 >= lower
  // partial 的 entries。主要保留给 A/B 和回归对比，默认 scan 使用 survivor
  // 版本。
  bool search_range_from_cache(mart::Key start,
                               std::vector<SmartRadixCacheHit> &hits,
                               SmartRadixCacheStats *stats = nullptr) {
    if (stats != nullptr) {
      ++stats->range_requests;
    }
    hits.clear();

    std::vector<CachePathEntry> path_entries;
    collect_path_entries(start, path_entries);

    if (path_entries.empty()) {
      if (stats != nullptr) {
        ++stats->range_misses;
      }
      return false;
    }
    if (stats != nullptr) {
      stats->range_prefix_entries += path_entries.size();
    }

    for (auto path_it = std::next(path_entries.rbegin());
         path_it != path_entries.rend(); ++path_it) {
      const SmartRadixCacheEntry &entry = *path_it->entry;
      const auto first = std::lower_bound(
          entry.records.begin(), entry.records.end(),
          path_it->lower_partial,
          [](const SmartRadixCacheRecord &record, uint8_t partial) {
            return record.entry.partial() < partial;
          });
      for (auto record_it = first; record_it != entry.records.end();
           ++record_it) {
        const SmartRadixCacheRecord &record = *record_it;
        if (record.entry.is_null() ||
            record.entry.partial() == path_it->lower_partial) {
          continue;
        }
        if (stats != nullptr) {
          ++stats->range_right_sibling_candidates;
        }
      }
    }

    const CachePathEntry &best = path_entries.back();
    const SmartRadixCacheEntry &best_entry = *best.entry;
    const uint8_t lower_partial = best.lower_partial;
    const auto first = std::lower_bound(
        best_entry.records.begin(), best_entry.records.end(),
        lower_partial,
        [](const SmartRadixCacheRecord &record, uint8_t partial) {
          return record.entry.partial() < partial;
        });
    for (auto it = first; it != best_entry.records.end(); ++it) {
      const SmartRadixCacheRecord &record = *it;
      if (record.entry.is_null()) {
        continue;
      }

      SmartRadixCacheHit hit;
      hit.handle.slot = best.slot;
      hit.handle.entry = best.entry;
      hit.slot = record.slot;
      hit.depth = best_entry.depth;
      hit.ptr_to_entry =
          best_entry.records_addr +
          static_cast<uint64_t>(record.slot) * sizeof(SmartInternalEntry);
      hit.entry = record.entry;
      hit.range_lower_bound_border = record.entry.partial() == lower_partial;
      hit.range_kind = SmartRadixRangeHitKind::Deepest;
      hits.push_back(hit);
    }

    if (hits.empty()) {
      if (stats != nullptr) {
        ++stats->range_misses;
      }
      return false;
    }
    if (stats != nullptr) {
      ++stats->range_hits;
      stats->range_candidates += hits.size();
    }
    return true;
  }

  // range survivor hint：除最深 page 外，还从深到浅返回祖先右侧 sibling
  // candidates。scan 端用 range_kind/lower_bound_border 决定边界校验和 root
  // fallback；这里仍是 correctness-first 的候选生成，不是最终 compressed
  // range cache pruning。
  bool search_range_survivors_from_cache(
      mart::Key start, std::vector<SmartRadixCacheHit> &hits,
      SmartRadixCacheStats *stats = nullptr) {
    if (stats != nullptr) {
      ++stats->range_requests;
      ++stats->range_survivor_requests;
    }
    hits.clear();

    std::vector<CachePathEntry> path_entries;
    collect_path_entries(start, path_entries);

    if (path_entries.empty()) {
      if (stats != nullptr) {
        ++stats->range_misses;
        ++stats->range_survivor_misses;
      }
      return false;
    }
    if (stats != nullptr) {
      stats->range_prefix_entries += path_entries.size();
    }

    auto append_hit = [&](const CachePathEntry &path_entry,
                          const SmartRadixCacheRecord &record,
                          bool lower_bound_border,
                          SmartRadixRangeHitKind kind) {
      SmartRadixCacheHit hit;
      hit.handle.slot = path_entry.slot;
      hit.handle.entry = path_entry.entry;
      hit.slot = record.slot;
      hit.depth = path_entry.entry->depth;
      hit.ptr_to_entry =
          path_entry.entry->records_addr +
          static_cast<uint64_t>(record.slot) * sizeof(SmartInternalEntry);
      hit.entry = record.entry;
      hit.range_lower_bound_border = lower_bound_border;
      hit.range_kind = kind;
      hits.push_back(hit);
      if (stats != nullptr) {
        ++stats->range_survivor_candidates;
        if (lower_bound_border) {
          ++stats->range_survivor_border_candidates;
        }
        if (kind == SmartRadixRangeHitKind::Deepest) {
          ++stats->range_survivor_deepest_candidates;
        } else {
          ++stats->range_survivor_ancestor_candidates;
        }
      }
    };

    for (auto path_it = path_entries.rbegin();
         path_it != path_entries.rend(); ++path_it) {
      const SmartRadixCacheEntry &entry = *path_it->entry;
      const uint8_t lower_partial = path_it->lower_partial;
      const auto first = std::lower_bound(
          entry.records.begin(), entry.records.end(), lower_partial,
          [](const SmartRadixCacheRecord &record, uint8_t partial) {
            return record.entry.partial() < partial;
          });
      for (auto record_it = first; record_it != entry.records.end();
           ++record_it) {
        const SmartRadixCacheRecord &record = *record_it;
        if (record.entry.is_null()) {
          continue;
        }
        // A missing cached intermediate page may still contain unvisited
        // branches on the equality path. Keep this covering subtree before
        // its right siblings; Scan's token set skips already consumed parts.
        const bool border = record.entry.partial() == lower_partial;
        append_hit(*path_it, record, border,
                   path_it == path_entries.rbegin()
                       ? SmartRadixRangeHitKind::Deepest
                       : (border ? SmartRadixRangeHitKind::AncestorCovering
                                 : SmartRadixRangeHitKind::AncestorRight));
        if (path_it != path_entries.rbegin() && !border) {
          if (stats != nullptr) {
            ++stats->range_right_sibling_candidates;
          }
        }
      }
    }

    if (hits.empty()) {
      if (stats != nullptr) {
        ++stats->range_misses;
        ++stats->range_survivor_misses;
      }
      return false;
    }
    if (stats != nullptr) {
      ++stats->range_hits;
      ++stats->range_survivor_hits;
      stats->range_candidates += hits.size();
    }
    return true;
  }

  // handle invalidation 用于“本次 cache hit 已被远端校验证明 stale”的场景。
  // path/records/entry 地址失效接口用于后续对齐 Old cache invalidation 语义和
  // 定位包含某个远端 page/slot 的本地 cache entry。
  bool invalidate(const SmartRadixCacheHandle &handle,
                  SmartRadixCacheStats *stats = nullptr) {
    if (!handle.valid()) {
      return false;
    }

    if (!remove_entry_if_current(*handle.slot, handle.entry)) {
      if (stats != nullptr) {
        ++stats->invalidation_misses;
      }
      return false;
    }
    if (stats != nullptr) {
      ++stats->invalidations;
    }
    return true;
  }

  size_t invalidate_path(mart::Key key,
                         SmartRadixCacheStats *stats = nullptr) {
    size_t invalidated = 0;
    std::vector<CachePathEntry> path_entries;
    collect_path_entries(key, path_entries);
    for (const CachePathEntry &path_entry : path_entries) {
      if (remove_entry_if_current(*path_entry.slot, path_entry.entry)) {
        if (stats != nullptr) {
          ++stats->invalidations;
        }
        ++invalidated;
      }
    }
    return invalidated;
  }

  size_t invalidate_records_addr(r_addr records_addr,
                                 SmartRadixCacheStats *stats = nullptr) {
    if (records_addr == r_addr::Null()) {
      return 0;
    }

    // This address-based API is only used by diagnostics/tests.  Keeping a
    // reverse map current on every cache admission and eviction placed a
    // global mutex in the normal insert path.  Snapshot the stable slot owner
    // list here instead; slots are never reclaimed while the cache is live.
    const std::vector<SmartRadixCacheSlot *> candidates = allocated_slots();
    size_t invalidated = 0;
    for (SmartRadixCacheSlot *slot : candidates) {
      SmartRadixCacheEntryPtr entry =
          slot == nullptr ? nullptr : load_entry(*slot);
      if (entry && entry->records_addr == records_addr &&
          remove_entry_if_current(*slot, entry)) {
        if (stats != nullptr) {
          ++stats->invalidations;
        }
        ++invalidated;
      }
    }
    return invalidated;
  }

  size_t invalidate_entry_addr(r_addr entry_addr,
                               SmartRadixCacheStats *stats = nullptr) {
    if (entry_addr == r_addr::Null()) {
      return 0;
    }

    const std::vector<SmartRadixCacheSlot *> candidates = allocated_slots();
    if (entry_addr.p_addr % sizeof(SmartInternalEntry) != 0) {
      return 0;
    }

    size_t invalidated = 0;
    for (SmartRadixCacheSlot *slot : candidates) {
      SmartRadixCacheEntryPtr entry =
          slot == nullptr ? nullptr : load_entry(*slot);
      if (entry &&
          entry_addr_in_records_range(entry_addr, entry->records_addr) &&
          remove_entry_if_current(*slot, entry)) {
        if (stats != nullptr) {
          ++stats->invalidations;
        }
        ++invalidated;
      }
    }
    return invalidated;
  }

  // Benchmark lifecycle only: all cache users must have joined. Retains the
  // radix directory and invalidates content using the existing removal path.
  // Retired reference-counted snapshots are not a promise of immediate RSS release.
  size_t clear_contents_quiescent() {
    size_t removed = 0;
    for (auto *slot : allocated_slots()) {
      auto entry = load_entry(*slot);
      if (entry && remove_entry_if_current(*slot, entry)) ++removed;
    }
    SmartRadixCacheSlot *slot = nullptr;
    while (eviction_queue_.try_pop(slot)) {
      if (slot) slot->eviction_queued.store(false, std::memory_order_release);
    }
    return removed;
  }

  size_t entry_count() const {
    return entry_count_.load(std::memory_order_relaxed);
  }

  size_t used_bytes() const {
    return used_bytes_.load(std::memory_order_relaxed);
  }

  size_t capacity_bytes() const { return max_bytes_; }

  // 结构快照只在 phase 结束后用于诊断当前 compressed radix cache。不参与 hot
  // path。节点和 slot 发布后不会释放；若调用方在并发 phase 中采样，TBB
  // records 遍历结果只作为近似诊断值。
  SmartRadixCacheSnapshot snapshot() const {
    SmartRadixCacheSnapshot result;
    {
      std::lock_guard<std::mutex> guard(node_owner_mutex_);
      result.allocated_nodes = 1 + node_owner_.size();
      result.allocated_slots = slot_owner_.size();
    }

    std::vector<std::pair<const SmartRadixCacheNode *, uint32_t>> stack;
    stack.emplace_back(&root_, 0);
    while (!stack.empty()) {
      const auto [node, route_depth] = stack.back();
      stack.pop_back();
      if (node == nullptr) {
        continue;
      }
      ++result.reachable_nodes;
      result.node_record_bytes +=
          sizeof(node->records) +
          node->records.size() * sizeof(SmartRadixCacheRecords::value_type);
      SmartRadixCacheHeaderPtr header = node->header.load();
      if (header) {
        result.node_header_bytes += header->content_size();
        result.max_route_depth =
            std::max(result.max_route_depth,
                     header->depth +
                         static_cast<uint32_t>(header->partial.size()));
      } else {
        result.max_route_depth =
            std::max(result.max_route_depth, route_depth);
      }

      const uint32_t record_depth =
          !header
              ? route_depth + 1
              : header->depth +
                    static_cast<uint32_t>(header->partial.size()) + 1;
      for (const auto &record_slot : node->records) {
        SmartRadixCacheSlot *slot = record_slot.second;
        if (slot == nullptr) {
          continue;
        }
        ++result.reachable_slots;
        result.slot_bytes += sizeof(SmartRadixCacheSlot);

        result.max_route_depth =
            std::max(result.max_route_depth, record_depth);
        SmartRadixCacheEntryPtr entry = slot->entry.load();
        if (entry) {
          ++result.live_entries;
          result.cached_records += entry->records.size();
          result.entry_content_bytes += entry->content_size();
          result.max_entry_depth =
              std::max(result.max_entry_depth, entry->depth);
        }

        const SmartRadixCacheNode *child =
            slot->next.load(std::memory_order_acquire);
        if (child != nullptr) {
          ++result.child_edges;
          stack.emplace_back(child, record_depth);
        }
      }
    }
    result.structural_bytes = result.node_header_bytes +
                              result.node_record_bytes +
                              result.slot_bytes;
    result.total_bytes =
        result.structural_bytes + result.entry_content_bytes;
    return result;
  }

private:
  struct CachePathEntry {
    SmartRadixCacheSlot *slot = nullptr;
    SmartRadixCacheEntryPtr entry;
    uint8_t lower_partial = 0;
  };

  struct AddResult {
    bool inserted = false;
    bool redundant = false;
  };

  struct PendingObjects {
    std::unique_ptr<SmartRadixCacheNode> node;
    std::unique_ptr<SmartRadixCacheNode> sibling;
    std::vector<std::unique_ptr<SmartRadixCacheSlot>> slots;
    SmartRadixCacheSlot *entry_slot = nullptr;
  };

  static std::vector<uint8_t> make_search_cache_key(mart::Key key) {
    std::vector<uint8_t> cache_key;
    const uint64_t max_depth = smart_encoded_key_len(key) + 1;
    cache_key.reserve(max_depth);
    for (uint32_t depth = 1; depth <= max_depth; ++depth) {
      cache_key.push_back(smart_key_partial(key, depth));
    }
    return cache_key;
  }

  static std::vector<uint8_t>
  make_page_cache_key(mart::Key key, const SmartInternalPage &page) {
    std::vector<uint8_t> cache_key;
    if (page.header.depth() == 0) {
      return cache_key;
    }
    const uint32_t prefix_len =
        page.header.depth() + page.header.partial_len() - 1;
    cache_key.reserve(prefix_len);
    for (uint32_t depth = 1; depth < page.header.depth(); ++depth) {
      cache_key.push_back(smart_key_partial(key, depth));
    }
    for (uint8_t i = 0; i < page.header.partial_len(); ++i) {
      cache_key.push_back(page.header.partial(i));
    }
    return cache_key;
  }

  void collect_path_entries(mart::Key key,
                            std::vector<CachePathEntry> &path_entries) const {
    path_entries.clear();
    std::vector<uint8_t> cache_key = make_search_cache_key(key);
    if (cache_key.empty()) {
      return;
    }

    SmartRadixCacheNode *node =
        const_cast<SmartRadixCacheNode *>(&root_);
    while (node != nullptr) {
      SmartRadixCacheHeaderPtr header = node->header.load();
      if (!header) {
        return;
      }

      for (size_t i = 0; i < header->partial.size(); ++i) {
        const size_t cmp_idx = header->depth + i;
        if (cmp_idx >= cache_key.size() - 1 ||
            cache_key[cmp_idx] != header->partial[i]) {
          return;
        }
      }

      const size_t record_idx = header->depth + header->partial.size();
      if (record_idx >= cache_key.size()) {
        return;
      }
      SmartRadixCacheSlot *slot =
          find_slot(*node, cache_key[record_idx]);
      if (slot == nullptr) {
        return;
      }
      SmartRadixCacheEntryPtr entry = load_entry(*slot);
      if (entry) {
        path_entries.push_back(CachePathEntry{
            slot, entry, smart_key_partial(key, entry->depth)});
      }
      node = slot->next.load(std::memory_order_acquire);
    }
  }

  AddResult insert_cache_entry(
      const std::vector<uint8_t> &cache_key,
      const SmartRadixCacheEntryPtr &entry,
      const SmartInternalPage &page, size_t non_empty_slots,
      SmartRadixCacheStats *stats) {
    assert(entry);
    if (cache_key.empty()) {
      return AddResult{};
    }

    SmartRadixCacheNode *node = &root_;
    SmartRadixCacheSlot *parent_slot = nullptr;
    while (node != nullptr) {
      SmartRadixCacheHeaderPtr header = node->header.load();
      if (!header) {
        return AddResult{};
      }

      bool retry_with_new_node = false;
      for (size_t i = 0; i < header->partial.size(); ++i) {
        const size_t cmp_idx = header->depth + i;
        if (cmp_idx >= cache_key.size()) {
          return AddResult{};
        }
        if (cmp_idx == cache_key.size() - 1 ||
            cache_key[cmp_idx] != header->partial[i]) {
          if (parent_slot == nullptr) {
            return AddResult{};
          }
          PendingObjects pending = make_split_parent(
              cache_key, header->depth, cmp_idx, header->partial[i], node);
          SmartRadixCacheNode *new_parent = pending.node.get();
          SmartRadixCacheNode *expected = node;
          if (parent_slot->next.compare_exchange_strong(
                  expected, new_parent, std::memory_order_release,
                  std::memory_order_acquire)) {
            SmartRadixCacheHeaderPtr narrowed = header->split_after(i);
            node->header.compare_and_swap(header, std::move(narrowed));
            SmartRadixCacheSlot *entry_slot = pending.entry_slot;
            adopt_pending(std::move(pending));
            AddResult result = replace_entry_or_skip(
                *entry_slot, entry, page, non_empty_slots);
            if (result.inserted && !result.redundant) {
              enqueue_and_evict(*entry_slot, stats);
            }
            return result;
          }
          if (expected == nullptr) {
            return AddResult{};
          }
          node = expected;
          retry_with_new_node = true;
          break;
        }
      }
      if (retry_with_new_node) {
        continue;
      }

      const size_t record_idx = header->depth + header->partial.size();
      if (record_idx >= cache_key.size()) {
        return AddResult{};
      }
      SmartRadixCacheSlot *slot =
          get_or_create_slot(*node, cache_key[record_idx]);
      if (record_idx == cache_key.size() - 1) {
        AddResult result =
            replace_entry_or_skip(*slot, entry, page, non_empty_slots);
        if (result.inserted && !result.redundant) {
          enqueue_and_evict(*slot, stats);
        }
        return result;
      }

      SmartRadixCacheNode *child =
          slot->next.load(std::memory_order_acquire);
      if (child == nullptr) {
        PendingObjects pending =
            make_suffix_node(cache_key, record_idx + 1);
        SmartRadixCacheNode *new_child = pending.node.get();
        SmartRadixCacheNode *expected = nullptr;
        if (slot->next.compare_exchange_strong(
                expected, new_child, std::memory_order_release,
                std::memory_order_acquire)) {
          SmartRadixCacheSlot *entry_slot = pending.entry_slot;
          adopt_pending(std::move(pending));
          AddResult result = replace_entry_or_skip(
              *entry_slot, entry, page, non_empty_slots);
          if (result.inserted && !result.redundant) {
            enqueue_and_evict(*entry_slot, stats);
          }
          return result;
        }
        child = expected;
      }

      parent_slot = slot;
      node = child;
    }
    return AddResult{};
  }

  PendingObjects make_suffix_node(const std::vector<uint8_t> &cache_key,
                                  size_t start) {
    assert(start < cache_key.size());
    PendingObjects pending;
    const size_t terminal_idx = cache_key.size() - 1;
    pending.node = std::make_unique<SmartRadixCacheNode>(
        cdrc::make_rc<SmartRadixCacheHeader>(cache_key, start,
                                             terminal_idx));
    SmartRadixCacheSlot *terminal_slot = add_pending_slot(pending);
    insert_published_slot(*pending.node, cache_key[terminal_idx],
                          terminal_slot);
    pending.entry_slot = terminal_slot;
    return pending;
  }

  PendingObjects make_split_parent(
      const std::vector<uint8_t> &cache_key, size_t start, size_t diff_idx,
      uint8_t old_partial, SmartRadixCacheNode *old_node) {
    assert(diff_idx < cache_key.size());
    PendingObjects pending;
    pending.node = std::make_unique<SmartRadixCacheNode>(
        cdrc::make_rc<SmartRadixCacheHeader>(cache_key, start, diff_idx));

    const uint8_t new_partial = cache_key[diff_idx];
    SmartRadixCacheSlot *old_slot = add_pending_slot(pending);
    old_slot->next.store(old_node, std::memory_order_relaxed);
    insert_published_slot(*pending.node, old_partial, old_slot);

    if (old_partial == new_partial) {
      pending.entry_slot = old_slot;
      return pending;
    }

    SmartRadixCacheSlot *new_slot = add_pending_slot(pending);
    insert_published_slot(*pending.node, new_partial, new_slot);
    if (diff_idx == cache_key.size() - 1) {
      pending.entry_slot = new_slot;
      return pending;
    }

    PendingObjects sibling = make_suffix_node(cache_key, diff_idx + 1);
    SmartRadixCacheNode *sibling_node = sibling.node.get();
    new_slot->next.store(sibling_node, std::memory_order_relaxed);
    pending.entry_slot = sibling.entry_slot;
    pending.sibling = std::move(sibling.node);
    for (auto &slot : sibling.slots) {
      pending.slots.push_back(std::move(slot));
    }
    return pending;
  }

  static SmartRadixCacheSlot *add_pending_slot(PendingObjects &pending) {
    pending.slots.push_back(std::make_unique<SmartRadixCacheSlot>());
    return pending.slots.back().get();
  }

  void adopt_pending(PendingObjects pending) {
    std::lock_guard<std::mutex> guard(node_owner_mutex_);
    if (pending.node != nullptr) {
      node_owner_.push_back(std::move(pending.node));
    }
    if (pending.sibling != nullptr) {
      node_owner_.push_back(std::move(pending.sibling));
    }
    for (auto &slot : pending.slots) {
      slot_owner_.push_back(std::move(slot));
    }
  }

  void enqueue_and_evict(SmartRadixCacheSlot &slot,
                         SmartRadixCacheStats *stats) {
    if (max_bytes_ == 0) {
      return;
    }
    bool expected = false;
    const bool newly_queued = slot.eviction_queued.compare_exchange_strong(
        expected, true, std::memory_order_acq_rel,
        std::memory_order_relaxed);
    if (!newly_queued &&
        (max_bytes_ == 0 ||
         used_bytes_.load(std::memory_order_relaxed) <= max_bytes_)) {
      return;
    }

    if (newly_queued) {
      eviction_queue_.push(&slot);
    }
    while (max_bytes_ != 0 &&
           used_bytes_.load(std::memory_order_relaxed) > max_bytes_) {
      SmartRadixCacheSlot *victim = nullptr;
      if (!eviction_queue_.try_pop(victim) || victim == nullptr) {
        break;
      }
      victim->eviction_queued.store(false, std::memory_order_release);
      SmartRadixCacheEntryPtr entry = load_entry(*victim);
      if (entry && remove_entry_if_current(*victim, entry) && stats != nullptr) {
        ++stats->evictions;
      }
    }
  }

  SmartRadixCacheSlot *get_or_create_slot(SmartRadixCacheNode &node,
                                          uint8_t partial) {
    auto existing = node.records.find(partial);
    if (existing != node.records.end()) {
      return existing->second;
    }

    auto new_slot = std::make_unique<SmartRadixCacheSlot>();
    SmartRadixCacheSlot *new_slot_ptr = new_slot.get();
    auto insert_result = node.records.insert({partial, new_slot_ptr});
    if (insert_result.second) {
      std::lock_guard<std::mutex> guard(node_owner_mutex_);
      slot_owner_.push_back(std::move(new_slot));
      return new_slot_ptr;
    }

    return insert_result.first->second;
  }

  static SmartRadixCacheSlot *find_slot(SmartRadixCacheNode &node,
                                        uint8_t partial) {
    auto it = node.records.find(partial);
    if (it == node.records.end()) {
      return nullptr;
    }
    return it->second;
  }

  static void insert_published_slot(SmartRadixCacheNode &node,
                                    uint8_t partial,
                                    SmartRadixCacheSlot *slot) {
    const auto insert_result = node.records.insert({partial, slot});
    assert(insert_result.second || insert_result.first->second == slot);
    (void)insert_result;
  }

  static SmartRadixCacheEntryPtr load_entry(SmartRadixCacheSlot &slot) {
    return slot.entry.load();
  }

  AddResult replace_entry_or_skip(
      SmartRadixCacheSlot &slot,
      const SmartRadixCacheEntryPtr &entry,
      const SmartInternalPage &page, size_t non_empty_slots) {
    assert(entry);

    std::lock_guard<std::mutex> entry_guard(slot.entry_mutex);
    SmartRadixCacheEntryPtr old_entry = slot.entry.load();
    if (old_entry &&
        entry_matches_page(*old_entry, entry->depth, entry->records_addr,
                           page, non_empty_slots)) {
      return AddResult{true, true};
    }

    if (old_entry) {
      used_bytes_.fetch_sub(old_entry->content_size(),
                            std::memory_order_relaxed);
    } else {
      entry_count_.fetch_add(1, std::memory_order_relaxed);
    }

    slot.entry.store(entry);
    used_bytes_.fetch_add(entry->content_size(),
                          std::memory_order_relaxed);
    return AddResult{true, false};
  }

  bool remove_entry_if_current(
      SmartRadixCacheSlot &slot,
      const SmartRadixCacheEntryPtr &expected) {
    if (!expected) {
      return false;
    }

    std::lock_guard<std::mutex> entry_guard(slot.entry_mutex);
    SmartRadixCacheEntryPtr current = slot.entry.load();
    if (current != expected) {
      return false;
    }

    slot.entry.store(nullptr);
    used_bytes_.fetch_sub(current->content_size(),
                          std::memory_order_relaxed);
    entry_count_.fetch_sub(1, std::memory_order_relaxed);
    return true;
  }

  std::vector<SmartRadixCacheSlot *> allocated_slots() const {
    std::vector<SmartRadixCacheSlot *> result;
    std::lock_guard<std::mutex> guard(node_owner_mutex_);
    result.reserve(slot_owner_.size());
    for (const auto &slot : slot_owner_) {
      result.push_back(slot.get());
    }
    return result;
  }

  static bool entry_addr_in_records_range(r_addr entry_addr,
                                          r_addr records_addr) {
    if (entry_addr.mem_id != records_addr.mem_id ||
        entry_addr.p_addr < records_addr.p_addr) {
      return false;
    }
    const uint64_t offset = entry_addr.p_addr - records_addr.p_addr;
    return offset < 256ULL * sizeof(SmartInternalEntry) &&
           offset % sizeof(SmartInternalEntry) == 0;
  }

  static bool entry_matches_page(const SmartRadixCacheEntry &entry,
                                 uint32_t entry_depth, r_addr records_addr,
                                 const SmartInternalPage &page,
                                 size_t non_empty_slots) {
    if (entry.depth != entry_depth ||
        entry.records_addr.to_u64() != records_addr.to_u64() ||
        entry.records.size() != non_empty_slots) {
      return false;
    }

    const uint16_t slot_count = smart_node_slot_count(page.header.node_type());
    for (const SmartRadixCacheRecord &record : entry.records) {
      if (record.slot >= slot_count) {
        return false;
      }
      const SmartInternalEntry page_record = page.records[record.slot];
      if (page_record.is_null() || page_record.raw() != record.entry.raw()) {
        return false;
      }
    }
    return true;
  }

  size_t max_bytes_ = 0;
  SmartRadixCacheNode root_;
  mutable std::mutex node_owner_mutex_;
  std::vector<std::unique_ptr<SmartRadixCacheNode>> node_owner_;
  std::vector<std::unique_ptr<SmartRadixCacheSlot>> slot_owner_;
  tbb::concurrent_queue<SmartRadixCacheSlot *> eviction_queue_;
  std::atomic<size_t> used_bytes_{0};
  std::atomic<size_t> entry_count_{0};
};

} // namespace smart_index
