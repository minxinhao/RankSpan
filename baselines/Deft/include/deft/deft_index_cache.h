#pragma once

#include "deft/deft_node.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <map>
#include <mutex>

namespace index_bench::deft {

struct DeftIndexCacheHit {
  bool hit = false;
  DeftAddr leaf_addr = kNullAddr;
  DeftAddr parent_addr = kNullAddr;
  DeftKey from = kDeftMinKey;
  DeftKey to = kDeftMaxKey;
  size_t shard_index = 0;
};

struct DeftIndexCacheStats {
  uint64_t lookups = 0;
  uint64_t hits = 0;
  uint64_t misses = 0;
  uint64_t miss_empty = 0;
  uint64_t miss_range = 0;
  uint64_t miss_group = 0;
  uint64_t miss_null_child = 0;
  uint64_t full_fills = 0;
  uint64_t subnode_fills = 0;
  uint64_t fill_rejects = 0;
  uint64_t redirected_hits = 0;
  uint64_t redirected_invalidations = 0;
  uint64_t stale_hits = 0;
  uint64_t stale_invalidations = 0;
  uint64_t invalidations = 0;
  uint64_t evictions = 0;
  uint64_t entries = 0;
  // Logical cached remote-entry content used for benchmark capacity control.
  uint64_t bytes = 0;
  // Diagnostic estimate of the concrete C++ allocations, excluded from the
  // benchmark cache budget so the accounting matches SMART.
  uint64_t allocated_bytes = 0;
  uint64_t lookup_ns = 0;
  uint64_t address_lookup_calls = 0, address_lookup_wall_ns = 0;
  uint64_t range_lookup_calls = 0, range_lookup_wall_ns = 0;
  uint64_t hit_lookup_ns = 0;
  uint64_t miss_lookup_ns = 0;
};

class DeftIndexCache {
  struct Entry {
    DeftKey low = kDeftMinKey;
    DeftKey high = kDeftMaxKey;
    InternalPage page;
    uint8_t group_units = 0;
  };

  using EntryMap = std::map<DeftKey, Entry>;

  struct Shard {
    mutable std::mutex mutex;
    EntryMap entries_by_high;
    size_t used_group_units = 0;
  };

 public:
  explicit DeftIndexCache(uint32_t cache_size_mb)
      : capacity_units_(std::max<size_t>(
            1, ((static_cast<size_t>(cache_size_mb) << 20) /
                kCacheGroupBytes))) {}

  void set_latency_stats_enabled(bool enabled) noexcept {
    (void)enabled; // timed by source-local Perf at the call site
    if (enabled) stats_enabled_ = true;
  }

  void set_stats_enabled(bool enabled) noexcept {
    stats_enabled_ = enabled || latency_stats_enabled_;
  }

  void clear_quiescent() {
    for (Shard &shard : shards_) {
      std::lock_guard<std::mutex> guard(shard.mutex);
      shard.entries_by_high.clear();
      shard.used_group_units = 0;
    }
    valid_count_.store(0, std::memory_order_relaxed);
    used_group_units_.store(0, std::memory_order_relaxed);
  }

  [[nodiscard]] DeftIndexCacheHit search(DeftKey key) {
    const auto start = latency_stats_enabled_
                           ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
    DeftIndexCacheHit hit;
    const auto elapsed_ns = [&]() {
      if (!latency_stats_enabled_) return uint64_t{0};
      const auto end = std::chrono::steady_clock::now();
      return static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(end - start)
              .count());
    };
    const auto finish_miss = [&](uint64_t DeftIndexCacheStats::*specific) {
      record_lookup(false, specific, elapsed_ns(), latency_stats_enabled_);
      return hit;
    };
    const auto finish_hit = [&]() {
      record_lookup(true, nullptr, elapsed_ns(), latency_stats_enabled_);
      return hit;
    };

    const size_t shard_idx = shard_index_for_key(key);
    Shard& shard = shards_[shard_idx];
    std::lock_guard<std::mutex> guard(shard.mutex);
    auto it = shard.entries_by_high.upper_bound(key);
    if (it == shard.entries_by_high.end()) {
      return finish_miss(&DeftIndexCacheStats::miss_empty);
    }

    Entry& entry = it->second;
    InternalPage& page = entry.page;
    if (key < entry.low || key >= entry.high ||
        key < page.hdr.lowest || key >= page.hdr.highest) {
      return finish_miss(&DeftIndexCacheStats::miss_range);
    }
    const int group = internal_key_group(key, page.hdr.lowest,
                                         page.hdr.highest);
    if (!page.hdr.grp_in_cache[group]) {
      return finish_miss(&DeftIndexCacheStats::miss_group);
    }

    Header cache_hdr = page.hdr;
    cache_hdr.read_gran = page.hdr.cache_read_gran[group];
    const InternalReadSpan span = internal_read_span(cache_hdr, key);
    const InternalChildSearch child = find_child_with_bounds(page, key, span);
    if (deft_addr_is_null(child.addr)) {
      return finish_miss(&DeftIndexCacheStats::miss_null_child);
    }

    hit.hit = true;
    hit.leaf_addr = child.addr;
    hit.parent_addr = deft_addr_offset(page.hdr.my_addr);
    hit.from = page.hdr.lowest;
    hit.to = page.hdr.highest;
    hit.shard_index = shard_idx;
    return finish_hit();
  }

  bool add_to_cache(const InternalPage& page, DeftKey key) {
    if (page.hdr.level != 1 || deft_addr_is_null(page.hdr.my_addr)) {
      add_stat(&DeftIndexCacheStats::fill_rejects);
      return false;
    }
    InternalPage entry = page;
    entry.hdr.index_cache_freq = 0;
    for (int i = 0; i < static_cast<int>(kMaxInternalGroup); ++i) {
      entry.hdr.grp_in_cache[i] = 1;
      entry.hdr.cache_read_gran[i] = page.hdr.read_gran;
    }
    install_entry(entry, kMaxInternalGroup, key);
    add_stat(&DeftIndexCacheStats::full_fills);
    return true;
  }

  bool add_sub_node(DeftAddr page_addr, const Header& page_hdr, DeftKey key,
                    int group, InternalReadSpan span,
                    const InternalPage& partial) {
    if (page_hdr.level != 1 || span.read_gran == kDeftReadGranFull) {
      add_stat(&DeftIndexCacheStats::fill_rejects);
      return false;
    }

    InternalPage entry{};
    if (!load_existing_entry(page_hdr.lowest, page_hdr.highest, key, entry)) {
      std::memset(&entry, 0, sizeof(entry));
      entry.hdr.lowest = page_hdr.lowest;
      entry.hdr.highest = page_hdr.highest;
      entry.hdr.level = page_hdr.level;
      entry.hdr.my_addr = deft_addr_offset(page_addr);
      entry.hdr.index_cache_freq = 0;
    }

    const size_t offset = internal_read_span_offset(span);
    const size_t bytes = internal_read_span_bytes(span);
    std::memcpy(reinterpret_cast<char*>(&entry) + offset,
                reinterpret_cast<const char*>(&partial) + offset, bytes);

    mark_cached_groups(entry, span, group);
    install_entry(entry, cached_group_units(entry), key);
    add_stat(&DeftIndexCacheStats::subnode_fills);
    return true;
  }

  bool invalidate(const DeftIndexCacheHit& hit) {
    if (!hit.hit || hit.shard_index >= shards_.size()) return false;
    Shard& shard = shards_[hit.shard_index];
    std::lock_guard<std::mutex> guard(shard.mutex);
    auto it = find_exact_locked(shard, hit.from, hit.to);
    if (it == shard.entries_by_high.end()) return false;
    erase_locked(shard, it);
    add_stat(&DeftIndexCacheStats::invalidations);
    return true;
  }

  bool invalidate(DeftKey from, DeftKey to) {
    if (valid_count_.load(std::memory_order_relaxed) == 0) return false;
    bool invalidated = false;
    for_each_range_shard(from, to, from, [&](size_t shard_idx) {
      Shard& shard = shards_[shard_idx];
      std::lock_guard<std::mutex> guard(shard.mutex);
      auto it = find_exact_locked(shard, from, to);
      if (it == shard.entries_by_high.end()) return;
      erase_locked(shard, it);
      invalidated = true;
    });
    if (invalidated) add_stat(&DeftIndexCacheStats::invalidations);
    return invalidated;
  }

  void record_stale_hit(bool invalidated) noexcept {
    atomic_add(stats_.stale_hits);
    if (invalidated) atomic_add(stats_.stale_invalidations);
  }

  void record_redirected_hit(bool invalidated) noexcept {
    atomic_add(stats_.redirected_hits);
    if (invalidated) atomic_add(stats_.redirected_invalidations);
  }

  [[nodiscard]] DeftIndexCacheStats stats() const noexcept {
    DeftIndexCacheStats out;
    out.lookups = atomic_load(stats_.lookups);
    out.hits = atomic_load(stats_.hits);
    out.misses = atomic_load(stats_.misses);
    out.miss_empty = atomic_load(stats_.miss_empty);
    out.miss_range = atomic_load(stats_.miss_range);
    out.miss_group = atomic_load(stats_.miss_group);
    out.miss_null_child = atomic_load(stats_.miss_null_child);
    out.full_fills = atomic_load(stats_.full_fills);
    out.subnode_fills = atomic_load(stats_.subnode_fills);
    out.fill_rejects = atomic_load(stats_.fill_rejects);
    out.redirected_hits = atomic_load(stats_.redirected_hits);
    out.redirected_invalidations =
        atomic_load(stats_.redirected_invalidations);
    out.stale_hits = atomic_load(stats_.stale_hits);
    out.stale_invalidations = atomic_load(stats_.stale_invalidations);
    out.invalidations = atomic_load(stats_.invalidations);
    out.evictions = atomic_load(stats_.evictions);
    out.lookup_ns = atomic_load(stats_.lookup_ns);
    out.hit_lookup_ns = atomic_load(stats_.hit_lookup_ns);
    out.miss_lookup_ns = atomic_load(stats_.miss_lookup_ns);
    out.entries = valid_count_.load(std::memory_order_relaxed);
    out.bytes =
        used_group_units_.load(std::memory_order_relaxed) * kCacheGroupBytes;
    return out;
  }

 private:
  static void atomic_add(uint64_t& field, uint64_t value = 1) noexcept {
    std::atomic_ref<uint64_t>(field).fetch_add(value,
                                               std::memory_order_relaxed);
  }

  static uint64_t atomic_load(const uint64_t& field) noexcept {
    uint64_t& mutable_field = const_cast<uint64_t&>(field);
    return std::atomic_ref<uint64_t>(mutable_field)
        .load(std::memory_order_relaxed);
  }

  void record_lookup(bool hit, uint64_t DeftIndexCacheStats::*miss_field,
                     uint64_t ns, bool record_latency) noexcept {
    if (!stats_enabled_) return;
    atomic_add(stats_.lookups);
    if (record_latency) atomic_add(stats_.lookup_ns, ns);
    if (hit) {
      atomic_add(stats_.hits);
      if (record_latency) atomic_add(stats_.hit_lookup_ns, ns);
      return;
    }
    atomic_add(stats_.misses);
    if (miss_field != nullptr) atomic_add(stats_.*miss_field);
    if (record_latency) atomic_add(stats_.miss_lookup_ns, ns);
  }

  void add_stat(uint64_t DeftIndexCacheStats::*field,
                uint64_t value = 1) noexcept {
    if (!stats_enabled_) return;
    atomic_add(stats_.*field, value);
  }

  static void mark_cached_groups(InternalPage& page, InternalReadSpan span,
                                 int group) noexcept {
    if (span.read_gran == kDeftReadGranQuarter) {
      page.hdr.grp_in_cache[group] = 1;
      page.hdr.cache_read_gran[group] = kDeftReadGranQuarter;
      return;
    }
    if (span.read_gran == kDeftReadGranHalf) {
      const int begin = group < 2 ? 0 : 2;
      page.hdr.grp_in_cache[begin] = 1;
      page.hdr.grp_in_cache[begin + 1] = 1;
      page.hdr.cache_read_gran[begin] = kDeftReadGranHalf;
      page.hdr.cache_read_gran[begin + 1] = kDeftReadGranHalf;
    }
  }

  static uint8_t cached_group_units(const InternalPage& page) noexcept {
    uint8_t count = 0;
    for (uint8_t cached : page.hdr.grp_in_cache) {
      count = static_cast<uint8_t>(count + (cached ? 1 : 0));
    }
    return count;
  }

  static uint64_t shard_ordinal(DeftKey key) noexcept {
    return key / kShardSpan;
  }

  static size_t shard_index_from_ordinal(uint64_t ordinal) noexcept {
    return static_cast<size_t>(ordinal % kShardCount);
  }

  static size_t shard_index_for_key(DeftKey key) noexcept {
    return shard_index_from_ordinal(shard_ordinal(key));
  }

  template <class Fn>
  void for_each_range_shard(DeftKey low, DeftKey high, DeftKey sample_key,
                            Fn&& fn) {
    if (high <= low) {
      fn(shard_index_for_key(sample_key));
      return;
    }
    const uint64_t first = shard_ordinal(low);
    const uint64_t last = shard_ordinal(high - 1);
    const uint64_t count = last >= first ? last - first + 1 : 1;
    if (count > kMaxInstallShards) {
      fn(shard_index_for_key(sample_key));
      return;
    }
    for (uint64_t ord = first; ord <= last; ++ord) {
      fn(shard_index_from_ordinal(ord));
    }
  }

  [[nodiscard]] EntryMap::iterator find_exact_locked(Shard& shard,
                                                     DeftKey from,
                                                     DeftKey to) {
    auto it = shard.entries_by_high.find(to);
    if (it == shard.entries_by_high.end() || it->second.low != from) {
      return shard.entries_by_high.end();
    }
    return it;
  }

  bool load_existing_entry(DeftKey from, DeftKey to, DeftKey sample_key,
                           InternalPage& out) {
    Shard& shard = shards_[shard_index_for_key(sample_key)];
    std::lock_guard<std::mutex> guard(shard.mutex);
    auto it = find_exact_locked(shard, from, to);
    if (it == shard.entries_by_high.end()) return false;
    out = it->second.page;
    return true;
  }

  void erase_locked(Shard& shard, EntryMap::iterator it) {
    shard.used_group_units -= it->second.group_units;
    used_group_units_.fetch_sub(it->second.group_units,
                                std::memory_order_relaxed);
    valid_count_.fetch_sub(1, std::memory_order_relaxed);
    shard.entries_by_high.erase(it);
  }

  void insert_one_shard(size_t shard_idx, const Entry& entry) {
    Shard& shard = shards_[shard_idx];
    std::lock_guard<std::mutex> guard(shard.mutex);
    auto old = find_exact_locked(shard, entry.low, entry.high);
    if (old != shard.entries_by_high.end()) {
      shard.used_group_units -= old->second.group_units;
      used_group_units_.fetch_sub(old->second.group_units,
                                  std::memory_order_relaxed);
      old->second = entry;
      shard.used_group_units += entry.group_units;
      used_group_units_.fetch_add(entry.group_units,
                                  std::memory_order_relaxed);
      return;
    }

    auto same_high = shard.entries_by_high.find(entry.high);
    if (same_high != shard.entries_by_high.end()) {
      erase_locked(shard, same_high);
      add_stat(&DeftIndexCacheStats::evictions);
    }

    if (used_group_units_.load(std::memory_order_relaxed) +
            entry.group_units >
        capacity_units_) {
      add_stat(&DeftIndexCacheStats::fill_rejects);
      return;
    }

    shard.entries_by_high.emplace(entry.high, entry);
    shard.used_group_units += entry.group_units;
    used_group_units_.fetch_add(entry.group_units, std::memory_order_relaxed);
    valid_count_.fetch_add(1, std::memory_order_relaxed);
  }

  void install_entry(const InternalPage& page, uint8_t group_units,
                     DeftKey key) {
    if (page.hdr.lowest >= page.hdr.highest || group_units == 0) {
      add_stat(&DeftIndexCacheStats::fill_rejects);
      return;
    }

    Entry entry;
    entry.low = page.hdr.lowest;
    entry.high = page.hdr.highest;
    entry.page = page;
    entry.group_units = group_units;

    for_each_range_shard(entry.low, entry.high, key, [&](size_t shard_idx) {
      insert_one_shard(shard_idx, entry);
    });
  }

  static constexpr size_t kCacheGroupBytes = kPageSize / kMaxInternalGroup;
  static constexpr size_t kShardCount = 4096;
  static constexpr uint64_t kShardSpan = 16 * 1024;
  static constexpr uint64_t kMaxInstallShards = 4;

  std::array<Shard, kShardCount> shards_;
  const size_t capacity_units_ = 1;
  std::atomic<size_t> valid_count_{0};
  std::atomic<size_t> used_group_units_{0};
  mutable DeftIndexCacheStats stats_;
  static constexpr bool latency_stats_enabled_ = false;
  bool stats_enabled_ = false;
};

} // namespace index_bench::deft
