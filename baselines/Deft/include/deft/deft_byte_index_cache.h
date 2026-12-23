#pragma once

#include "deft/deft_byte_page_ops.h"
#include "deft/deft_index_cache.h"

#include <array>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace index_bench::deft {

struct DeftFullKeyLeafCacheStats {
  uint64_t searches = 0;
  uint64_t hits = 0;
  uint64_t misses = 0;
  uint64_t fills = 0;
  uint64_t invalidations = 0;
  uint64_t stale = 0;
};

class DeftFullKeyLeafCache {
 public:
  static constexpr size_t kMaxKeyBytes = 32;

  explicit DeftFullKeyLeafCache(size_t requested_bytes = 0) {
    slot_count_ = requested_bytes / sizeof(Slot);
    if (slot_count_ != 0) slots_ = std::make_unique<Slot[]>(slot_count_);
  }

  bool enabled() const noexcept { return slot_count_ != 0; }
  size_t capacity() const noexcept { return slot_count_; }
  size_t allocated_bytes() const noexcept { return slot_count_ * sizeof(Slot); }
  size_t valid_size() const noexcept {
    return valid_size_.load(std::memory_order_relaxed);
  }
  size_t used_bytes() const noexcept { return valid_size() * sizeof(Slot); }

  std::optional<DeftAddr> search(Slice key) {
    add_stat(&AtomicStats::searches);
    if (!cacheable(key)) {
      add_stat(&AtomicStats::misses);
      return std::nullopt;
    }
    const uint64_t tag = full_key_tag(key);
    const size_t index = static_cast<size_t>(tag % slot_count_);
    std::lock_guard<std::mutex> guard(mutexes_[index % mutexes_.size()]);
    const Slot& slot = slots_[index];
    if (!slot.valid || slot.tag != tag || slot.key_len != key.len ||
        std::memcmp(slot.key.data(), key.data, static_cast<size_t>(key.len)) !=
            0) {
      add_stat(&AtomicStats::misses);
      return std::nullopt;
    }
    add_stat(&AtomicStats::hits);
    return slot.leaf_addr;
  }

  bool add_or_update(Slice key, DeftAddr leaf_addr) {
    if (!cacheable(key) || deft_addr_is_null(leaf_addr)) return false;
    const uint64_t tag = full_key_tag(key);
    const size_t index = static_cast<size_t>(tag % slot_count_);
    std::lock_guard<std::mutex> guard(mutexes_[index % mutexes_.size()]);
    Slot& slot = slots_[index];
    if (!slot.valid) valid_size_.fetch_add(1, std::memory_order_relaxed);
    slot.valid = false;
    slot.tag = tag;
    slot.leaf_addr = leaf_addr;
    slot.key_len = static_cast<uint8_t>(key.len);
    std::memset(slot.key.data(), 0, slot.key.size());
    std::memcpy(slot.key.data(), key.data, static_cast<size_t>(key.len));
    slot.valid = true;
    add_stat(&AtomicStats::fills);
    return true;
  }

  bool invalidate(Slice key) {
    if (!cacheable(key)) return false;
    const uint64_t tag = full_key_tag(key);
    const size_t index = static_cast<size_t>(tag % slot_count_);
    std::lock_guard<std::mutex> guard(mutexes_[index % mutexes_.size()]);
    Slot& slot = slots_[index];
    if (!slot.valid || slot.tag != tag || slot.key_len != key.len ||
        std::memcmp(slot.key.data(), key.data, static_cast<size_t>(key.len)) !=
            0) {
      return false;
    }
    slot.valid = false;
    valid_size_.fetch_sub(1, std::memory_order_relaxed);
    add_stat(&AtomicStats::invalidations);
    return true;
  }

  void note_stale() noexcept { add_stat(&AtomicStats::stale); }

  void clear_quiescent() noexcept {
    for (size_t i = 0; i < slot_count_; ++i) slots_[i].valid = false;
    valid_size_.store(0, std::memory_order_relaxed);
  }

  DeftFullKeyLeafCacheStats stats() const noexcept {
    DeftFullKeyLeafCacheStats out;
    out.searches = stats_.searches.load(std::memory_order_relaxed);
    out.hits = stats_.hits.load(std::memory_order_relaxed);
    out.misses = stats_.misses.load(std::memory_order_relaxed);
    out.fills = stats_.fills.load(std::memory_order_relaxed);
    out.invalidations = stats_.invalidations.load(std::memory_order_relaxed);
    out.stale = stats_.stale.load(std::memory_order_relaxed);
    return out;
  }

  void reset_stats_quiescent() noexcept {
    stats_.searches.store(0, std::memory_order_relaxed);
    stats_.hits.store(0, std::memory_order_relaxed);
    stats_.misses.store(0, std::memory_order_relaxed);
    stats_.fills.store(0, std::memory_order_relaxed);
    stats_.invalidations.store(0, std::memory_order_relaxed);
    stats_.stale.store(0, std::memory_order_relaxed);
  }

 private:
  struct alignas(64) Slot {
    uint64_t tag = 0;
    DeftAddr leaf_addr = kNullAddr;
    std::array<char, kMaxKeyBytes> key{};
    uint8_t key_len = 0;
    bool valid = false;
  };
  static_assert(sizeof(Slot) == 64);

  struct AtomicStats {
    std::atomic<uint64_t> searches{0};
    std::atomic<uint64_t> hits{0};
    std::atomic<uint64_t> misses{0};
    std::atomic<uint64_t> fills{0};
    std::atomic<uint64_t> invalidations{0};
    std::atomic<uint64_t> stale{0};
  };

  bool cacheable(Slice key) const noexcept {
    return enabled() && key.len != 0 && key.len <= kMaxKeyBytes;
  }
  static uint64_t full_key_tag(Slice key) noexcept {
    uint64_t hash = 14695981039346656037ULL;
    for (uint64_t i = 0; i < key.len; ++i) {
      hash ^= static_cast<unsigned char>(key.data[i]);
      hash *= 1099511628211ULL;
    }
    return hash;
  }
  void add_stat(std::atomic<uint64_t> AtomicStats::*field) noexcept {
    (stats_.*field).fetch_add(1, std::memory_order_relaxed);
  }

  size_t slot_count_ = 0;
  std::unique_ptr<Slot[]> slots_;
  std::atomic<size_t> valid_size_{0};
  mutable std::array<std::mutex, 256> mutexes_;
  AtomicStats stats_;
};

// A byte-key internal page needs both the fixed-size remote page and the full
// separator bytes referenced by that page.  Keeping them in one immutable
// cache object prevents every tree traversal from rereading all separator
// records.  The remote header version is checked before this object is used.
struct DeftCachedByteInternalPage {
  DeftByteInternalPage page;
  std::vector<DeftMaterializedInternalEntry> entries;
  std::string lowest;
  std::string highest;
  bool lowest_unbounded = true;
  bool highest_unbounded = true;
};

struct DeftByteRangeCacheHit {
  bool hit = false;
  DeftAddr parent_addr = kNullAddr;
  DeftAddr leaf_addr = kNullAddr;
};

class DeftByteIndexCache {
  struct ByteKeyLess {
    using is_transparent = void;
    bool operator()(const std::string& lhs,
                    const std::string& rhs) const noexcept {
      return compare_deft_keys(Slice(lhs), Slice(rhs)) < 0;
    }
    bool operator()(const std::string& lhs, Slice rhs) const noexcept {
      return compare_deft_keys(Slice(lhs), rhs) < 0;
    }
    bool operator()(Slice lhs, const std::string& rhs) const noexcept {
      return compare_deft_keys(lhs, Slice(rhs)) < 0;
    }
  };

  struct RangeNode {
    std::atomic<DeftAddr> page_addr{kNullAddr};
    // The ordered directory is only a routing index.  A weak reference keeps
    // cache eviction authoritative: an evicted page immediately becomes a
    // range miss instead of being pinned outside the configured byte budget.
    std::atomic<std::weak_ptr<const DeftCachedByteInternalPage>> page;
  };

  struct Node {
    std::shared_ptr<const DeftCachedByteInternalPage> page;
    size_t charge = 0;
    size_t allocation_charge = 0;
    std::list<DeftAddr>::iterator fifo_pos;
  };

  struct Shard {
    mutable std::shared_mutex mutex;
    std::unordered_map<DeftAddr, Node> pages;
    std::list<DeftAddr> fifo;
    size_t bytes = 0;
  };

 public:
  explicit DeftByteIndexCache(uint32_t cache_size_mb)
      : capacity_bytes_(
            std::max<size_t>(1, static_cast<size_t>(cache_size_mb) << 20)),
        shard_capacity_bytes_(
            std::max<size_t>(1, capacity_bytes_ / kShardCount)) {}

  void set_latency_stats_enabled(bool enabled) noexcept {
    (void)enabled; // timed by source-local Perf at the call site
    if (enabled) stats_enabled_ = true;
  }

  void set_stats_enabled(bool enabled) noexcept {
    stats_enabled_ = enabled || latency_stats_enabled_;
  }

  void clear_quiescent() {
    for (Shard &shard : shards_) {
      std::unique_lock<std::shared_mutex> guard(shard.mutex);
      shard.pages.clear();
      shard.fifo.clear();
      shard.bytes = 0;
    }
    {
      std::unique_lock<std::shared_mutex> guard(range_mutex_);
      range_routes_.clear();
    }
    entry_count_.store(0, std::memory_order_relaxed);
    used_bytes_.store(0, std::memory_order_relaxed);
    allocated_bytes_.store(0, std::memory_order_relaxed);
  }

  [[nodiscard]] std::shared_ptr<const DeftCachedByteInternalPage> lookup(
      DeftAddr page_addr, uint8_t version) {
    const auto begin = latency_stats_enabled_
                           ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
    const DeftAddr canonical = deft_addr_offset(page_addr);
    Shard& shard = shards_[shard_index(canonical)];
    std::shared_ptr<const DeftCachedByteInternalPage> result;
    bool version_mismatch = false;
    {
      std::shared_lock<std::shared_mutex> guard(shard.mutex);
      const auto it = shard.pages.find(canonical);
      if (it != shard.pages.end()) {
        if (it->second.page->page.hdr.version == version) {
          result = it->second.page;
        } else {
          version_mismatch = true;
        }
      }
    }

    const auto elapsed = latency_stats_enabled_
                             ? static_cast<uint64_t>(
                                   std::chrono::duration_cast<
                                       std::chrono::nanoseconds>(
                                       std::chrono::steady_clock::now() - begin)
                                       .count())
                             : 0;
    add_stat(&DeftIndexCacheStats::lookups);
    add_stat(&DeftIndexCacheStats::address_lookup_calls);
    if (latency_stats_enabled_) add_stat(&DeftIndexCacheStats::address_lookup_wall_ns, elapsed);
    if (latency_stats_enabled_)
      add_stat(&DeftIndexCacheStats::lookup_ns, elapsed);
    if (result) {
      add_stat(&DeftIndexCacheStats::hits);
      if (latency_stats_enabled_)
        add_stat(&DeftIndexCacheStats::hit_lookup_ns, elapsed);
    } else {
      add_stat(&DeftIndexCacheStats::misses);
      add_stat(version_mismatch ? &DeftIndexCacheStats::miss_range
                                : &DeftIndexCacheStats::miss_empty);
      if (latency_stats_enabled_)
        add_stat(&DeftIndexCacheStats::miss_lookup_ns, elapsed);
    }
    return result;
  }

  // Original Deft admits level-1 internal nodes so a lookup can start at the
  // leaf parent instead of probing the address cache once per tree level.
  // This ordered byte-key front-end restores that behavior for variable keys;
  // the address map remains the owner and invalidation authority.
  [[nodiscard]] DeftByteRangeCacheHit search(Slice key) {
    const auto begin = latency_stats_enabled_
                           ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
    DeftByteRangeCacheHit hit;
    {
      std::shared_lock<std::shared_mutex> guard(range_mutex_);
      auto it = range_routes_.upper_bound(key);
      if (it != range_routes_.begin()) {
        --it;
        const auto route = it->second;
        const auto cached =
            route->page.load(std::memory_order_acquire).lock();
        if (cached) {
          const bool above_low =
              cached->lowest_unbounded ||
              compare_deft_keys(Slice(cached->lowest), key) <= 0;
          const bool below_high =
              cached->highest_unbounded ||
              compare_deft_keys(key, Slice(cached->highest)) < 0;
          if (above_low && below_high && cached->page.hdr.level == 1) {
            const DeftByteChildSearch child =
                DeftBytePageOps::find_child_materialized(
                    cached->page, cached->entries, key);
            if (!deft_addr_is_null(child.addr)) {
              hit.hit = true;
              hit.parent_addr = deft_byte_child_addr_from_header(
                  route->page_addr.load(std::memory_order_relaxed),
                  cached->page.hdr);
              hit.leaf_addr = child.addr;
            }
          }
        }
      }
    }
    const uint64_t elapsed =
        latency_stats_enabled_
            ? static_cast<uint64_t>(
                  std::chrono::duration_cast<std::chrono::nanoseconds>(
                      std::chrono::steady_clock::now() - begin)
                      .count())
            : 0;
    add_stat(&DeftIndexCacheStats::lookups);
    add_stat(&DeftIndexCacheStats::range_lookup_calls);
    if (latency_stats_enabled_) add_stat(&DeftIndexCacheStats::range_lookup_wall_ns, elapsed);
    if (latency_stats_enabled_)
      add_stat(&DeftIndexCacheStats::lookup_ns, elapsed);
    if (hit.hit) {
      add_stat(&DeftIndexCacheStats::hits);
      if (latency_stats_enabled_)
        add_stat(&DeftIndexCacheStats::hit_lookup_ns, elapsed);
    } else {
      add_stat(&DeftIndexCacheStats::misses);
      add_stat(&DeftIndexCacheStats::miss_range);
      if (latency_stats_enabled_)
        add_stat(&DeftIndexCacheStats::miss_lookup_ns, elapsed);
    }
    return hit;
  }

  void insert(DeftAddr page_addr, const DeftByteInternalPage& page,
              std::vector<DeftMaterializedInternalEntry> entries,
              std::string lowest, std::string highest,
              bool lowest_unbounded, bool highest_unbounded) {
    if (page.hdr.level == 0 || deft_addr_is_null(page_addr)) {
      add_stat(&DeftIndexCacheStats::fill_rejects);
      return;
    }

    auto cached = std::make_shared<DeftCachedByteInternalPage>();
    cached->page = page;
    cached->entries = std::move(entries);
    cached->lowest = std::move(lowest);
    cached->highest = std::move(highest);
    cached->lowest_unbounded = lowest_unbounded;
    cached->highest_unbounded = highest_unbounded;
    const size_t charge = cache_content_charge(*cached);
    const size_t allocation_charge = cache_allocation_charge(*cached);
    if (charge > shard_capacity_bytes_) {
      add_stat(&DeftIndexCacheStats::fill_rejects);
      return;
    }

    const DeftAddr canonical = deft_addr_offset(page_addr);
    Shard& shard = shards_[shard_index(canonical)];
    std::unique_lock<std::shared_mutex> guard(shard.mutex);
    erase_locked(shard, canonical, false);
    while (shard.bytes + charge > shard_capacity_bytes_ &&
           !shard.fifo.empty()) {
      const DeftAddr victim = shard.fifo.front();
      erase_locked(shard, victim, true);
    }

    shard.fifo.push_back(canonical);
    auto fifo_pos = std::prev(shard.fifo.end());
    shard.pages.emplace(canonical,
                        Node{cached, charge, allocation_charge, fifo_pos});
    shard.bytes += charge;
    used_bytes_.fetch_add(charge, std::memory_order_relaxed);
    allocated_bytes_.fetch_add(allocation_charge, std::memory_order_relaxed);
    entry_count_.fetch_add(1, std::memory_order_relaxed);
    if (page.hdr.level == 1) {
      const std::string route_key = cached->lowest_unbounded
                                        ? std::string()
                                        : cached->lowest;
      update_range_route(route_key, canonical, cached);
    }
    add_stat(&DeftIndexCacheStats::full_fills);
  }

  bool invalidate(DeftAddr page_addr) {
    const DeftAddr canonical = deft_addr_offset(page_addr);
    Shard& shard = shards_[shard_index(canonical)];
    std::unique_lock<std::shared_mutex> guard(shard.mutex);
    if (!erase_locked(shard, canonical, false)) return false;
    add_stat(&DeftIndexCacheStats::invalidations);
    return true;
  }

  [[nodiscard]] DeftIndexCacheStats stats() const noexcept {
    DeftIndexCacheStats out;
    out.lookups = load_stat(stats_.lookups);
    out.hits = load_stat(stats_.hits);
    out.misses = load_stat(stats_.misses);
    out.miss_empty = load_stat(stats_.miss_empty);
    out.miss_range = load_stat(stats_.miss_range);
    out.full_fills = load_stat(stats_.full_fills);
    out.fill_rejects = load_stat(stats_.fill_rejects);
    out.invalidations = load_stat(stats_.invalidations);
    out.evictions = load_stat(stats_.evictions);
    out.lookup_ns = load_stat(stats_.lookup_ns);
    out.address_lookup_calls = load_stat(stats_.address_lookup_calls);
    out.address_lookup_wall_ns = load_stat(stats_.address_lookup_wall_ns);
    out.range_lookup_calls = load_stat(stats_.range_lookup_calls);
    out.range_lookup_wall_ns = load_stat(stats_.range_lookup_wall_ns);
    out.hit_lookup_ns = load_stat(stats_.hit_lookup_ns);
    out.miss_lookup_ns = load_stat(stats_.miss_lookup_ns);
    out.entries = entry_count_.load(std::memory_order_relaxed);
    out.bytes = used_bytes_.load(std::memory_order_relaxed);
    out.allocated_bytes =
        allocated_bytes_.load(std::memory_order_relaxed);
    return out;
  }

 private:
  // Benchmark capacity follows SMART's entry-content convention: charge the
  // cached remote page image and the external separator/fence bytes needed to
  // make that image locally searchable. Hash nodes, FIFO nodes, shared_ptr,
  // vector/string objects and allocator metadata are local cache-index costs.
  static size_t cache_content_charge(
      const DeftCachedByteInternalPage& page) {
    size_t bytes = sizeof(DeftByteInternalPage) + page.lowest.size() +
                   page.highest.size();
    for (const auto& entry : page.entries) bytes += entry.separator.size();
    return bytes;
  }

  static size_t cache_allocation_charge(
      const DeftCachedByteInternalPage& page) {
    size_t bytes = sizeof(DeftCachedByteInternalPage) +
                   page.entries.size() *
                       sizeof(DeftMaterializedInternalEntry) +
                   page.lowest.size() + page.highest.size();
    for (const auto& entry : page.entries) bytes += entry.separator.size();
    return bytes + sizeof(Node) + sizeof(DeftAddr) + 64;
  }

  static size_t shard_index(DeftAddr addr) noexcept {
    return static_cast<size_t>((addr / kPageSize) % kShardCount);
  }

  bool erase_locked(Shard& shard, DeftAddr addr, bool eviction) {
    const auto it = shard.pages.find(addr);
    if (it == shard.pages.end()) return false;
    const size_t charge = it->second.charge;
    const size_t allocation_charge = it->second.allocation_charge;
    shard.fifo.erase(it->second.fifo_pos);
    shard.pages.erase(it);
    shard.bytes -= charge;
    used_bytes_.fetch_sub(charge, std::memory_order_relaxed);
    allocated_bytes_.fetch_sub(allocation_charge,
                               std::memory_order_relaxed);
    entry_count_.fetch_sub(1, std::memory_order_relaxed);
    if (eviction) add_stat(&DeftIndexCacheStats::evictions);
    return true;
  }

  void update_range_route(
      const std::string& route_key, DeftAddr page_addr,
      const std::shared_ptr<const DeftCachedByteInternalPage>& page) {
    std::shared_ptr<RangeNode> route;
    {
      std::shared_lock<std::shared_mutex> guard(range_mutex_);
      const auto it = range_routes_.find(route_key);
      if (it != range_routes_.end()) route = it->second;
    }
    if (!route) {
      std::unique_lock<std::shared_mutex> guard(range_mutex_);
      auto [it, inserted] = range_routes_.try_emplace(
          route_key, std::make_shared<RangeNode>());
      (void)inserted;
      route = it->second;
    }
    route->page_addr.store(page_addr, std::memory_order_relaxed);
    route->page.store(std::weak_ptr<const DeftCachedByteInternalPage>(page),
                      std::memory_order_release);
  }

  void add_stat(uint64_t DeftIndexCacheStats::*field,
                uint64_t value = 1) const noexcept {
    if (!stats_enabled_) return;
    uint64_t& target = stats_.*field;
    std::atomic_ref<uint64_t>(target).fetch_add(value,
                                                 std::memory_order_relaxed);
  }

  static uint64_t load_stat(const uint64_t& field) noexcept {
    uint64_t& mutable_field = const_cast<uint64_t&>(field);
    return std::atomic_ref<uint64_t>(mutable_field)
        .load(std::memory_order_relaxed);
  }

  static constexpr size_t kShardCount = 64;
  std::array<Shard, kShardCount> shards_;
  mutable std::shared_mutex range_mutex_;
  // Range keys are stable directory nodes.  Eviction expires the weak page
  // reference naturally, avoiding a global ordered-map write on every FIFO
  // replacement while keeping the cached page under the normal byte budget.
  std::map<std::string, std::shared_ptr<RangeNode>, ByteKeyLess>
      range_routes_;
  const size_t capacity_bytes_;
  const size_t shard_capacity_bytes_;
  std::atomic<size_t> used_bytes_{0};
  std::atomic<size_t> allocated_bytes_{0};
  std::atomic<size_t> entry_count_{0};
  mutable DeftIndexCacheStats stats_;
  static constexpr bool latency_stats_enabled_ = false;
  bool stats_enabled_ = false;
};

}  // namespace index_bench::deft
