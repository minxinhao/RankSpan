#pragma once
#include "range_entry_route.h"
#include <atomic>
#include <array>
#include <memory>
#include <mutex>
#include <ostream>
#include <limits>
#include <fstream>
#include <iostream>
#include <cstdlib>
namespace index_bench::range_entry {
inline uint64_t node_prefix_hash(std::string_view p) {
  uint64_t h = 14695981039346656037ULL;
  for (uint8_t x : p)
    h = (h ^ x) * 1099511628211ULL;
  return h;
}
// One cache is selected by the owning PrefixUpper. This cache accounts actual
// variable snapshot storage, never the old 16B logical charge per route hint.
class SlotArrayCache {
  struct Slot {
    std::atomic<SnapshotPtr> value{};
  };
#if defined(DMINDEX_RETAIN_ARRAY_SNAPSHOTS) && DMINDEX_RETAIN_ARRAY_SNAPSHOTS
  static_assert(std::atomic<SnapshotPtr>::is_always_lock_free);
  std::unique_ptr<RetainedSnapshotStore> retained_;
#endif
  using Hash = uint64_t (*)(std::string_view);
  size_t assigned_, count_ = 0, static_ = 0;
  std::unique_ptr<Slot[]> directory_;
  Hash hash_;
  mutable std::mutex writer_;
  uint64_t resident_ = 0, evict_ = 0;
  std::atomic<bool> readonly_{false};
  bool cursor_diagnostics_ = false;
  std::atomic<uint64_t> epoch_{1};
  std::atomic<uint64_t> lookups_{0}, hits_{0}, collisions_{0}, replacements_{0}, evictions_{0},
      rejects_{0}, duplicates_{0}, invalidations_{0}, mutation_fallbacks_{0},
      ancestor_context_hits_{0};
  std::atomic<uint64_t> cursor_frames_peak_{0}, cursor_handles_peak_{0}, cursor_snapshot_upper_{0};
  bool query_counters_ = true; // diagnostic state; mutate ONLY with all readers joined
  static size_t fee(size_t n) { return n ? ((n + 15) & ~size_t(15)) + 16 : 0; }
  // new[] of atomic<shared_ptr> has a non-trivial destructor and an ABI
  // array cookie. Keep that explicit rather than hiding it as slot payload.
  static size_t directory_cookie() {
#if defined(DMINDEX_RETAIN_ARRAY_SNAPSHOTS) && DMINDEX_RETAIN_ARRAY_SNAPSHOTS
    return 0;
#else
    return std::max(sizeof(size_t), alignof(Slot));
#endif
  }
  // Keep the hash mapping/bucket count fixed while billing its actual representation.
  // The original bucket-count unit is not a claim about raw-pointer allocation.
  static size_t directory_bucket_unit_bytes() {
    return sizeof(std::shared_ptr<const NodeSnapshot>);
  }
  static size_t directory_charge_slot_bytes() { return sizeof(Slot); }
  static size_t snapshot_control_allowance() {
#if defined(DMINDEX_RETAIN_ARRAY_SNAPSHOTS) && DMINDEX_RETAIN_ARRAY_SNAPSHOTS
    return 0;
#else
    return 32;
#endif
  }
  static size_t directory_shared_handle_bytes() {
#if defined(DMINDEX_RETAIN_ARRAY_SNAPSHOTS) && DMINDEX_RETAIN_ARRAY_SNAPSHOTS
    return 0;
#else
    return sizeof(SnapshotPtr);
#endif
  }
  static size_t directory_fee(size_t n) {
    return n ? fee(n * directory_charge_slot_bytes() + directory_cookie()) : 0;
  }
  static size_t string_heap(const std::string &s) {
    auto p = reinterpret_cast<uintptr_t>(s.data()), b = reinterpret_cast<uintptr_t>(&s);
    return p >= b && p < b + sizeof(s) ? 0 : s.capacity() + 1;
  }
  static void maximum(std::atomic<uint64_t> &a, uint64_t n) {
    auto old = a.load(std::memory_order_relaxed);
    while (old < n && !a.compare_exchange_weak(old, n, std::memory_order_relaxed)) {
    };
  }
  void clear_locked() {
    for (size_t i = 0; i < count_; ++i)
      directory_[i].value.store({}, std::memory_order_release);
    resident_ = 0;
  }
  SnapshotPtr probe(uint64_t tag, std::string_view prefix, r_addr root) const {
    auto p = directory_[tag % count_].value.load(std::memory_order_acquire);
    if (!p || p->epoch != epoch_.load(std::memory_order_acquire) || p->root_address != root ||
        p->prefix != prefix)
      return {};
    return p;
  }
  static bool valid_source(const NodeSnapshot &p) {
    if (p.node.empty() || p.node.is_leaf() || p.node.frozen() || p.root_entry.empty() ||
        p.root_entry.is_leaf() || p.root_entry.frozen() || p.prefix.size() > 65535)
      return false;
    if (!range_kind(p.header.kind) || (p.header.flags != 1 && p.header.flags != (1 | HasEOS)) ||
        p.header.count != p.slots.size() || p.header.capacity != token_capacity(p.node))
      return false;
    if (p.prefix.size() < p.header.prefix_length)
      return false;
    const size_t incoming = p.prefix.size() - p.header.prefix_length;
    if (p.node.raw == p.root_entry.raw) {
      if (incoming)
        return false;
    } else if (!incoming || uint8_t(p.prefix[incoming - 1]) != p.node.label())
      return false;
    std::array<bool, 512> ordinals{};
    for (size_t i = 0; i < p.slots.size(); ++i) {
      auto &e = p.slots[i];
      if (e.ordinal >= p.header.count || ordinals[e.ordinal] || e.token.empty() ||
          e.token.frozen() || e.bounds.low > e.bounds.high || e.bounds.high > 256)
        return false;
      ordinals[e.ordinal] = true;
      if (i && p.slots[i - 1].bounds.high >= e.bounds.low)
        return false;
      if (e.bounds.low == 0) {
        if (e.bounds.high || !e.token.is_leaf() || e.token.label() || i)
          return false;
      } else if (e.token.label() != e.bounds.low - 1 ||
                 (!e.token.is_leaf() && e.bounds.low != e.bounds.high))
        return false;
    }
    return true;
  }

public:
  // Hash injection exists for deterministic collision models; no extra CLI mode.
  explicit SlotArrayCache(size_t budget, Hash hash = node_prefix_hash,
                          bool cursor_diagnostics = false)
      : assigned_(budget), hash_(hash), cursor_diagnostics_(cursor_diagnostics) {

#if defined(DMINDEX_RETAIN_ARRAY_SNAPSHOTS) && DMINDEX_RETAIN_ARRAY_SNAPSHOTS
    uint64_t limit = 16ULL << 30;
    if (const char *s = std::getenv("DMINDEX_ARRAY_RETAIN_LIMIT_MIB")) {
      char *end = nullptr;
      auto n = std::strtoull(s, &end, 10);
      art8::check(end && !*end && n && n <= (1ULL << 20), "retained snapshot limit");
      limit = n << 20;
    }
    retained_ = std::make_unique<RetainedSnapshotStore>(limit);
#endif
    art8::check(hash && budget <= (8ULL << 30), "array-cache budget/hash");
    if (budget > fee(sizeof(*this)) + directory_fee(4)) {
      count_ = std::max<size_t>(4, budget / 8 / directory_bucket_unit_bytes());
      while (count_ && fee(sizeof(*this)) + directory_fee(count_) >= budget)
        --count_;
    }
    static_ = fee(sizeof(*this)) + directory_fee(count_);
    directory_ = count_ ? std::make_unique<Slot[]>(count_) : nullptr;
  }
#if defined(DMINDEX_RETAIN_ARRAY_SNAPSHOTS) && DMINDEX_RETAIN_ARRAY_SNAPSHOTS
  ~SlotArrayCache() {
    if (retained_)
      print(std::cerr, "lifetime", "final");
  }
  RetainedSnapshotStore *retention_store() { return retained_.get(); }
#endif
  SnapshotPtr adopt_snapshot_for_model(std::unique_ptr<NodeSnapshot> p) {
#if defined(DMINDEX_RETAIN_ARRAY_SNAPSHOTS) && DMINDEX_RETAIN_ARRAY_SNAPSHOTS
    return retained_->keep(std::move(p));
#else
    return std::shared_ptr<const NodeSnapshot>(std::move(p));
#endif
  }
  static size_t snapshot_charge(const NodeSnapshot &p) {
    return fee(sizeof(p) + snapshot_control_allowance()) +
           fee(p.slots.capacity() * sizeof(SnapshotSlot)) + fee(string_heap(p.prefix));
  }
  size_t assigned_budget() const { return assigned_; }
  size_t directory_slots() const { return count_; }
  // Test/diagnostic control only: no concurrent readers may exist at this call.
  void query_counters_quiescent(bool enabled) {
    std::lock_guard lock(writer_);
    art8::check(active(), "query-counter control requires joined read phase");
    query_counters_ = enabled;
  }
  bool query_counters_enabled() const { return query_counters_; }
  uint64_t epoch() const { return epoch_.load(std::memory_order_acquire); }
  bool active() const { return readonly_.load(std::memory_order_acquire); }
  bool usable(uint64_t e) const { return active() && epoch() == e; }
  void enable_after_join() {
    std::lock_guard lock(writer_);
    readonly_.store(false, std::memory_order_release);
    clear_locked();
    epoch_.fetch_add(1, std::memory_order_acq_rel);
    readonly_.store(true, std::memory_order_release);
  }
  void clear_quiescent() {
    std::lock_guard lock(writer_);
    epoch_.fetch_add(1, std::memory_order_acq_rel);
    clear_locked();
  }
  void disable_for_mutation() {
    if (readonly_.exchange(false, std::memory_order_acq_rel)) {
      ++mutation_fallbacks_;
      clear_quiescent();
    }
  }
  SnapshotPtr longest(std::string_view query, r_addr root) {
    const bool count_query = query_counters_;
    if (count_query)
      ++lookups_;
    if (!active() || !count_)
      return {};
    const size_t n = std::min<size_t>(query.size(), 65535);
    std::array<uint64_t, 256> small;
    std::vector<uint64_t> big;
    if (n + 1 > small.size())
      big.resize(n + 1);
    auto *t = big.empty() ? small.data() : big.data();
    t[0] = 14695981039346656037ULL;
    if (hash_ == node_prefix_hash)
      for (size_t i = 0; i < n; ++i)
        t[i + 1] = (t[i] ^ uint8_t(query[i])) * 1099511628211ULL;
    for (size_t depth = n + 1; depth-- > 0;) {
      auto prefix = query.substr(0, depth);
      auto tag = hash_ == node_prefix_hash ? t[depth] : hash_(prefix);
      auto raw = directory_[tag % count_].value.load(std::memory_order_acquire);
      if (!raw)
        continue;
      if (raw->epoch == epoch() && raw->root_address == root && raw->prefix == prefix) {
        if (count_query)
          ++hits_;
        return raw;
      }
      if (count_query)
        ++collisions_;
    }
    return {};
  }
  bool publish(const SnapshotPtr &p) {
    if (!p || !count_ || !usable(p->epoch) || !valid_source(*p)) {
      ++rejects_;
      return false;
    }
    auto charge = snapshot_charge(*p);
    if (static_ > assigned_ || charge > assigned_ - static_) {
      ++rejects_;
      return false;
    }
    std::lock_guard lock(writer_);
    if (!usable(p->epoch)) {
      ++rejects_;
      return false;
    }
    auto index = hash_(p->prefix) % count_;
    auto old = directory_[index].value.load(std::memory_order_relaxed);
    if (old && old->node.raw == p->node.raw && old->epoch == p->epoch &&
        old->root_address == p->root_address && old->prefix == p->prefix &&
        old->root_entry.raw == p->root_entry.raw &&
        std::bit_cast<uint64_t>(old->header) == std::bit_cast<uint64_t>(p->header)) {
      bool same = old->slots.size() == p->slots.size();
      for (size_t i = 0; same && i < p->slots.size(); ++i)
        same = old->slots[i].token.raw == p->slots[i].token.raw &&
               old->slots[i].bounds.low == p->slots[i].bounds.low &&
               old->slots[i].bounds.high == p->slots[i].bounds.high;
      if (same) {
        ++duplicates_;
        return true;
      }
    }
    size_t old_charge = old ? snapshot_charge(*old) : 0;
    for (size_t attempts = 0;
         static_ + resident_ - old_charge + charge > assigned_ && attempts < count_; ++attempts) {
      auto at = evict_++ % count_;
      if (at == index)
        continue;
      auto gone = directory_[at].value.exchange({}, std::memory_order_acq_rel);
      if (gone) {
        resident_ -= snapshot_charge(*gone);
        ++evictions_;
      }
    }
    if (static_ + resident_ - old_charge + charge > assigned_) {
      ++rejects_;
      return false;
    }
    directory_[index].value.store(p, std::memory_order_release);
    resident_ = resident_ - old_charge + charge;
    if (old)
      ++replacements_;
    return true;
  }
  void invalidate(const SnapshotPtr &p) {
    if (!p || !count_)
      return;
    std::lock_guard lock(writer_);
    auto &s = directory_[hash_(p->prefix) % count_];
    auto old = s.value.load(std::memory_order_acquire);
    if (old == p) {
      s.value.store({}, std::memory_order_release);
      resident_ -= snapshot_charge(*old);
      ++invalidations_;
    }
  }
  // Recover only a contiguous suffix of RESIDENT ancestors. Prefix length
  // strictly decreases at each step, so no pointer into retired storage or
  // full-chain directory is needed. A missing parent leaves owner-upper fallback.
  void append_ancestor_frames(const SnapshotPtr &p, Cursor &c) {
    const size_t base = c.arrays.size();
    auto child = p;
    while (child->node.raw != child->root_entry.raw) {
      if (!usable(child->epoch) || child->prefix.size() <= child->header.prefix_length)
        throw RetryNode{};
      const size_t incoming = child->prefix.size() - child->header.prefix_length;
      auto parent_prefix = std::string_view(child->prefix).substr(0, incoming - 1);
      auto parent =
          count_ ? probe(hash_(parent_prefix), parent_prefix, p->root_address) : SnapshotPtr{};
      if (!parent || parent->epoch != p->epoch || parent->root_entry.raw != p->root_entry.raw)
        break;
      const uint16_t symbol = uint16_t(uint8_t(child->prefix[incoming - 1])) + 1;
      bool linked = false;
      for (size_t j = 0; j < parent->slots.size(); ++j) {
        const auto &e = parent->slots[j];
        if (e.token.raw == child->node.raw && e.bounds.low == symbol && e.bounds.high == symbol) {
          linked = true;
          if (j + 1 < parent->slots.size())
            c.arrays.push_back({parent, j + 1});
          break;
        }
      }
      if (!linked)
        break;
      child = parent;
    }
    // Nearest was discovered first; the cursor consumes the back first.
    std::reverse(c.arrays.begin() + base, c.arrays.end());
    ancestor_context_hits_.fetch_add(c.arrays.size() - base, std::memory_order_relaxed);
  }
  void observe_cursor(const Cursor &c) {
    if (!cursor_diagnostics_)
      return;
    uint64_t upper = 0;
    for (auto &f : c.arrays)
      upper += snapshot_charge(*f.snapshot);
    maximum(cursor_frames_peak_, c.arrays.size());
    maximum(cursor_handles_peak_, c.arrays.capacity() * sizeof(ArrayFrame));
    maximum(cursor_snapshot_upper_, upper);
  }
  void print(std::ostream &o, const char *phase, const char *point) const {
    std::lock_guard lock(writer_);
    uint64_t nodes = 0, slots = 0, internal = 0, object = 0, control = 0, arrays = 0, lineage = 0,
             strings = 0;
    for (size_t i = 0; i < count_; ++i)
      if (auto p = directory_[i].value.load()) {
        ++nodes;
        slots += p->slots.size();
        for (auto &e : p->slots)
          internal += !e.token.is_leaf();
        object += sizeof(*p);
        control += snapshot_control_allowance();
        arrays += p->slots.capacity() * sizeof(SnapshotSlot);
        strings += string_heap(p->prefix);
      }
    art8::check(!count_ || static_ + resident_ <= assigned_, "array resident budget");
    o << "prefix_slot_array_cache phase=" << phase << " point=" << point
      << " mode=prefix-slot-array assigned_budget=" << assigned_ << " readonly=" << active()
      << " epoch=" << epoch() << " directory_slots=" << count_
      << " directory_payload_bytes=" << count_ * sizeof(Slot)
      << " directory_array_cookie_allowance=" << (count_ ? directory_cookie() : 0)
      << " directory_request_bytes=" << (count_ ? count_ * sizeof(Slot) + directory_cookie() : 0)
      << " cache_object_bytes=" << sizeof(*this) << " static_accounted_bytes=" << static_
      << " nodes=" << nodes << " effective_slots=" << slots << " internal_slots=" << internal
      << " extent_slots=" << slots - internal
      << " node_snapshot_object_bytes=" << sizeof(NodeSnapshot)
      << " snapshot_object_bytes=" << object << " shared_control_allowance_bytes=" << control
      << " slot_array_request_bytes=" << arrays << " lineage_request_bytes=" << lineage
      << " prefix_heap_request_bytes=" << strings << " snapshot_padding_allocator_allowance="
      << resident_ - object - control - arrays - lineage - strings
      << " resident_accounted_bytes=" << static_ + resident_
      << " query_counters_enabled=" << query_counters_ << " state_epoch_offset_bytes="
      << (reinterpret_cast<uintptr_t>(&epoch_) - reinterpret_cast<uintptr_t>(this))
      << " query_lookups_offset_bytes="
      << (reinterpret_cast<uintptr_t>(&lookups_) - reinterpret_cast<uintptr_t>(this))
      << " epoch_lookup_same_cacheline64="
      << (reinterpret_cast<uintptr_t>(&epoch_) / 64 == reinterpret_cast<uintptr_t>(&lookups_) / 64)
      << " lookups=" << lookups_.load() << " hits=" << hits_.load()
      << " bucket_mismatch_probes=" << collisions_.load()
      << " replacements=" << replacements_.load() << " budget_evictions=" << evictions_.load()
      << " rejected=" << rejects_.load() << " duplicate_fills=" << duplicates_.load()
      << " invalidations=" << invalidations_.load()
      << " mutation_fallbacks=" << mutation_fallbacks_.load()
      << " ancestor_context_hits=" << ancestor_context_hits_.load()
      << " cursor_diagnostics_enabled=" << cursor_diagnostics_
      << " cursor_frames_peak_per_query=" << cursor_frames_peak_.load()
      << " cursor_handle_bytes_peak_per_query=" << cursor_handles_peak_.load()
      << " cursor_snapshot_bytes_upper_per_query=" << cursor_snapshot_upper_.load()
      << " directory_sharedptr_bytes=" << directory_shared_handle_bytes()
      << " directory_charge_slot_bytes=" << directory_charge_slot_bytes()
      << " directory_bucket_unit_bytes=" << directory_bucket_unit_bytes()
      << " charge_version=representation_v2 context_version=resident_parent_prefix_v1 "
         "leaf_hit_execution=sync deferred_current=inline cursor_frame_bytes="
      << sizeof(ArrayFrame) << " snapshot_slot_bytes=" << sizeof(SnapshotSlot)
      << " resident_accounting_enforced=" << bool(count_)
      << " disabled_control_object_extra=" << (!count_ ? static_ : 0)
      << " old_prefix_slot_cache_allocated=0 retired_handle_bytes_tracked=0 "
         "retired_and_construction_extra=1 strict_RSS_limit=0 "
         "accounting=resident_conservative_allocation_requests";
#if defined(DMINDEX_RETAIN_ARRAY_SNAPSHOTS) && DMINDEX_RETAIN_ARRAY_SNAPSHOTS
    auto retained = retained_->stats();
    auto resident_request = object + arrays + lineage + strings;
    uint64_t rss = 0, hwm = 0;
    std::ifstream proc("/proc/self/status");
    std::string line;
    while (std::getline(proc, line)) {
      if (line.starts_with("VmRSS:"))
        rss = std::strtoull(line.c_str() + 6, nullptr, 10);
      else if (line.starts_with("VmHWM:"))
        hwm = std::strtoull(line.c_str() + 6, nullptr, 10);
    }
    o << " snapshot_lifetime=retain_until_cache_destroy directory_pointer_bytes="
      << sizeof(SnapshotPtr)
      << " snapshot_control_allocated_bytes=0 shared_control_is_logical_allowance=0 "
         "retained_objects="
      << retained.objects << " retained_snapshot_request_bytes=" << retained.request_bytes
      << " resident_snapshot_request_bytes=" << resident_request
      << " nonresident_retained_request_bytes=" << retained.request_bytes - resident_request
      << " retention_index_capacity_bytes=" << retained.index_capacity_bytes
      << " retention_store_object_bytes=" << sizeof(RetainedSnapshotStore)
      << " retention_limit_bytes=" << retained.limit_bytes << " process_rss_kib=" << rss
      << " process_hwm_kib=" << hwm << " retention_released_only_after_join=1";
#else
    o << " snapshot_lifetime=shared_ptr";
#endif
    o << "\n";
  }
};

inline task<> validate_cached_snapshot(Io &io, SlotArrayCache &cache, const SnapshotPtr &p,
                                       bool immutable_nodes = false) {
  if (!p || !cache.usable(p->epoch))
    throw RetryNode{};
  if (!immutable_nodes)
    co_await validate_live_node(io, p->node, p->header);
  if (!cache.usable(p->epoch))
    throw RetryNode{};
}

// ordinal is the original physical MN index, not a guessed CN array offset.
inline task<> validate_cached_snapshot_edge(Io &io, SlotArrayCache &cache, const SnapshotPtr &p,
                                            size_t ordinal, ChildSlot token,
                                            bool immutable_nodes = false) {
  if (!p || !cache.usable(p->epoch) || ordinal >= p->header.count)
    throw RetryNode{};
  if (!immutable_nodes)
    co_await validate_cached_edge(io, p->node, ordinal, token, p->header);
  if (!cache.usable(p->epoch))
    throw RetryNode{};
}

inline Trace array_trace(SlotArrayCache &cache, r_addr root, ChildSlot entry = {}) {
  Trace t;
  t.slot_hints = false;
  t.capture = std::make_shared<NodeCapture>();
  t.capture->epoch = cache.epoch();
  t.capture->root_address = root;
  t.capture->root_entry = entry;
#if defined(DMINDEX_RETAIN_ARRAY_SNAPSHOTS) && DMINDEX_RETAIN_ARRAY_SNAPSHOTS
  t.capture->retained = cache.retention_store();
#endif
  return t;
}
inline void publish_array_trace(SlotArrayCache &cache, const Trace &t) {
  if (!t.capture)
    return;
  if (!cache.usable(t.capture->epoch))
    throw RetryNode{};
  for (auto &p : t.capture->observed)
    cache.publish(p);
}
inline SnapshotPtr array_source(const Route &r, const Trace &t, SnapshotPtr fallback = {}) {
  if (t.capture)
    for (auto i = t.capture->observed.rbegin(); i != t.capture->observed.rend(); ++i)
      if ((*i)->node.raw == r.node.raw)
        return *i;
  return fallback;
}
inline Entry snapshot_entry(const SnapshotSlot &s) { return {s.bounds, s.token}; }
// Cache epoch/root/prefix checks are local admission checks, not remote proofs.
// Normal mode verifies selected slot + owner Header; negative/exhausted paths
// retain source Header checks and reliable fallback.
// Newly read descendant snapshots still run validate_trace() before publish;
// normal Extent Header/meta, owner and generation checks remain mandatory.
inline void validate_array_hit_local(SlotArrayCache &cache, const SnapshotPtr &p, size_t ordinal) {
  if (!p || !cache.usable(p->epoch) || ordinal >= p->slots.size())
    throw RetryNode{};
}
struct ArrayRoute {
  std::optional<Route> route;
  SnapshotPtr source{};
  bool internal_start = false;
};
// A cached leaf needs no I/O coroutine. Keep the same bounds/frozen checks as visit().
inline std::optional<Route> snapshot_leaf_route(const SnapshotPtr &p, const SnapshotSlot &item,
                                                std::string_view query, bool scan) {
  if (!item.token.is_leaf() || item.token.frozen())
    throw RetryNode{};
  auto [lo, hi] = bounds(p->prefix, item.bounds);
  if ((hi && query >= *hi) || (!scan && query < lo))
    return std::nullopt;
  return Route{p->node, item.ordinal, item.token, std::move(lo), std::move(hi)};
}
inline void prepare_array_cursor(SlotArrayCache &cache, const SnapshotPtr &p, size_t i,
                                 Cursor *cursor) {
  if (!cursor)
    return;
  cursor->clear();
  cursor->array_mode = true;
  cursor->arrays_validated = true;
  if (cursor->defer_ancestors) {
    cursor->deferred_ancestors = p;
    // For Scan1 this usually dies unused. Store the next ordinal inline, not in
    // an allocated vector; materialize only after the first owner is exhausted.
    cursor->deferred_next = i + 1 < p->slots.size() ? uint16_t(i + 1) : 0;
  } else {
    cache.append_ancestor_frames(p, *cursor);
    if (i + 1 < p->slots.size())
      cursor->arrays.push_back({p, i + 1});
  }
}
inline std::optional<ArrayRoute> cached_array_leaf(SlotArrayCache &cache, const SnapshotPtr &p,
                                                   std::string_view query, bool scan,
                                                   Cursor *cursor, Io *timing_io = nullptr) {
  auto token = timing_io && timing_io->detailed_perf
                   ? timing_io->perf.Start(dmindex::perf::Metric::DRouteHitLocal)
                   : dmindex::perf::Perf::Token{};
  try {
    auto compute = [&]() -> std::optional<ArrayRoute> {
      if (!p || !query.starts_with(p->prefix))
        throw RetryNode{};
      const uint16_t symbol =
          query.size() == p->prefix.size() ? 0 : uint16_t(uint8_t(query[p->prefix.size()])) + 1;
      auto it = std::lower_bound(p->slots.begin(), p->slots.end(), symbol,
                                 [](auto &e, uint16_t x) { return e.bounds.high < x; });
      if (it == p->slots.end() || (!scan && it->bounds.low > symbol) || !it->token.is_leaf())
        return std::nullopt;
      const size_t i = size_t(it - p->slots.begin());
      validate_array_hit_local(cache, p, i);
      auto route = [&] {
        auto token = timing_io && timing_io->detailed_perf
                         ? timing_io->perf.Start(dmindex::perf::Metric::DRouteBoundsLocal)
                         : dmindex::perf::Perf::Token{};
        try {
          auto out = snapshot_leaf_route(p, *it, query, scan);
          if (timing_io)
            timing_io->perf.Stop(token);
          return out;
        } catch (...) {
          if (token) {
            token.Failed();
            timing_io->perf.Stop(token);
          }
          throw;
        }
      }();
      if (!route)
        return std::nullopt;
      auto cursor_token = timing_io && timing_io->detailed_perf
                              ? timing_io->perf.Start(dmindex::perf::Metric::DScanCursorLocal)
                              : dmindex::perf::Perf::Token{};
      try {
        prepare_array_cursor(cache, p, i, cursor);
        if (cursor)
          cache.observe_cursor(*cursor);
      } catch (...) {
        if (cursor_token) {
          cursor_token.Failed();
          timing_io->perf.Stop(cursor_token);
        }
        throw;
      }
      if (timing_io)
        timing_io->perf.Stop(cursor_token);
      return ArrayRoute{std::move(route), p, false};
    };
    auto out = compute();
    if (timing_io)
      timing_io->perf.Stop(token);
    return out;
  } catch (...) {
    if (token) {
      token.Failed();
      timing_io->perf.Stop(token);
    }
    throw;
  }
}
inline task<ArrayRoute> next_array(Io &io, SlotArrayCache &cache, Cursor &cursor, std::string query,
                                   bool immutable_nodes = false) {
  auto local_scope = io.detailed_perf ? io.perf.Start(dmindex::perf::Metric::DScanCursorInclusive)
                                      : dmindex::perf::Perf::Token{};
  try {
    if (!cursor.array_mode || !cursor.arrays_validated)
      throw RetryNode{};
    while (!cursor.arrays.empty() || cursor.deferred_ancestors) {
      if (cursor.arrays.empty()) {
        auto source = std::exchange(cursor.deferred_ancestors, SnapshotPtr{});
        if (!cache.usable(source->epoch))
          throw RetryNode{};
        const auto next = std::exchange(cursor.deferred_next, uint16_t(0));
        cache.append_ancestor_frames(source, cursor);
        co_await validate_cached_snapshot(io, cache, source, immutable_nodes);
        if (next && next < source->slots.size())
          cursor.arrays.push_back({source, next});
        if (cursor.arrays.empty())
          break;
      }
      auto f = std::move(cursor.arrays.back());
      cursor.arrays.pop_back();
      auto p = f.snapshot;
      if (!cache.usable(p->epoch))
        throw RetryNode{};
      if (f.next >= p->slots.size()) {
        co_await validate_cached_snapshot(io, cache, p, immutable_nodes);
        continue;
      }
      auto item = p->slots[f.next++];
      if (f.next < p->slots.size())
        cursor.arrays.push_back(std::move(f));
      // Cached leaves reuse content; normal mode still verifies the slot and owner.
      if (item.token.is_leaf()) {
        auto r = snapshot_leaf_route(p, item, query, true);
        co_await validate_cached_snapshot_edge(io, cache, p, item.ordinal, item.token,
                                               immutable_nodes);
        cache.observe_cursor(cursor);
        if (r) {
          io.perf.Stop(local_scope);
          co_return ArrayRoute{r, std::move(p), false};
        }
        continue;
      }
      auto trace = array_trace(cache, p->root_address, p->root_entry);
      auto r = co_await visit(io, Pending{p->node, item.ordinal, snapshot_entry(item), p->prefix},
                              query, true, &cursor, &trace);
      co_await validate_trace(io, trace, {}, immutable_nodes);
      co_await validate_cached_snapshot_edge(io, cache, p, item.ordinal, item.token,
                                             immutable_nodes);
      publish_array_trace(cache, trace);
      cursor.arrays_validated = true;
      cache.observe_cursor(cursor);
      if (r) {
        io.perf.Stop(local_scope);
        co_return ArrayRoute{r, array_source(*r, trace, p), !item.token.is_leaf()};
      }
    }
    io.perf.Stop(local_scope);
    co_return ArrayRoute{};

  } catch (...) {
    if (local_scope) {
      local_scope.Failed();
      io.perf.Stop(local_scope);
    }
    throw;
  }
}
inline task<ArrayRoute> route_array_hit(Io &io, SlotArrayCache &cache, const SnapshotPtr &p,
                                        std::string query, bool scan, Cursor *cursor,
                                        bool immutable_nodes = false) {
  auto local_scope = io.detailed_perf
                         ? io.perf.Start(dmindex::perf::Metric::DPostCacheRouteInclusive)
                         : dmindex::perf::Perf::Token{};
  try {
    if (auto ready = cached_array_leaf(cache, p, query, scan, cursor, &io)) {
      co_await validate_cached_snapshot_edge(io, cache, p, ready->route->index, ready->route->leaf,
                                             immutable_nodes);
      io.perf.Stop(local_scope);
      co_return std::move(*ready);
    }
    if (!query.starts_with(p->prefix))
      throw RetryNode{};
    uint16_t symbol =
        query.size() == p->prefix.size() ? 0 : uint16_t(uint8_t(query[p->prefix.size()])) + 1;
    auto it = std::lower_bound(p->slots.begin(), p->slots.end(), symbol,
                               [](auto &e, uint16_t x) { return e.bounds.high < x; });
    if (it == p->slots.end() || (!scan && it->bounds.low > symbol)) {
      co_await validate_cached_snapshot(io, cache, p, immutable_nodes);
      io.perf.Stop(local_scope);
      co_return ArrayRoute{};
    }
    size_t i = size_t(it - p->slots.begin());
    validate_array_hit_local(cache, p, i);
    prepare_array_cursor(cache, p, i, cursor);
    if (it->token.is_leaf()) {
      auto r = snapshot_leaf_route(p, *it, query, scan);
      co_await validate_cached_snapshot_edge(io, cache, p, it->ordinal, it->token, immutable_nodes);
      if (cursor)
        cache.observe_cursor(*cursor);
      if (r) {
        io.perf.Stop(local_scope);
        co_return ArrayRoute{r, p, false};
      }
      if (scan && cursor) {
        auto tail = co_await next_array(io, cache, *cursor, std::move(query), immutable_nodes);
        io.perf.Stop(local_scope);
        co_return tail;
      }
      io.perf.Stop(local_scope);
      co_return ArrayRoute{};
    }
    auto trace = array_trace(cache, p->root_address, p->root_entry);
    auto r = co_await visit(io, Pending{p->node, it->ordinal, snapshot_entry(*it), p->prefix},
                            query, scan, cursor, &trace);
    co_await validate_trace(io, trace, {}, immutable_nodes);
    co_await validate_cached_snapshot_edge(io, cache, p, it->ordinal, it->token, immutable_nodes);
    publish_array_trace(cache, trace);
    if (cursor) {
      cursor->arrays_validated = true;
      cache.observe_cursor(*cursor);
    }
    if (r) {
      io.perf.Stop(local_scope);
      co_return ArrayRoute{r, array_source(*r, trace, p), !it->token.is_leaf()};
    }
    if (scan && cursor) {
      auto tail = co_await next_array(io, cache, *cursor, std::move(query), immutable_nodes);
      io.perf.Stop(local_scope);
      co_return tail;
    }
    io.perf.Stop(local_scope);
    co_return ArrayRoute{};

  } catch (...) {
    if (local_scope) {
      local_scope.Failed();
      io.perf.Stop(local_scope);
    }
    throw;
  }
}
} // namespace index_bench::range_entry
