#include "storage/wall_perf.h"
#pragma once
#include "routing/terminal_ref_slot.h"
#include "cdrc/atomic_rc_ptr.h"
#include "cdrc/internal/utils.h"
#include "chime/skiplist/inlineskiplist.h"
#include "tree_extent_wire.h"
#include <array>
#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <algorithm>
#include <unordered_map>

namespace index_bench::tree_extent {
enum class RangeMissReason : uint8_t {
  None = 0,
  CandidateLimit = 1,
  NoEntry = 2,
  RejectedCandidate = 3
};
inline const char *range_miss_reason_name(RangeMissReason reason) {
  switch (reason) {
  case RangeMissReason::None:
    return "none";
  case RangeMissReason::CandidateLimit:
    return "candidate_limit";
  case RangeMissReason::NoEntry:
    return "no_entry";
  case RangeMissReason::RejectedCandidate:
    return "rejected_candidate";
  }
  return "unknown";
}
enum class UpperAdmissionPolicy { All };
inline const char *upper_admission_name(UpperAdmissionPolicy) { return "all"; }
enum class DirectoryUse : size_t { Rebuild, Get, ScanStart, ScanContinuation, Count };
inline bool demand(DirectoryUse u) {
  return u == DirectoryUse::Get || u == DirectoryUse::ScanStart;
}
struct CacheEffects {
  uint64_t attempts = 0, admitted = 0, rejected = 0, deduplicated = 0, guard_reuses = 0,
           demand_heats = 0, directory_victims = 0, terminal_victims = 0, internal_victims = 0;
  CacheEffects &operator+=(const CacheEffects &b) {
    attempts += b.attempts;
    admitted += b.admitted;
    rejected += b.rejected;
    deduplicated += b.deduplicated;
    guard_reuses += b.guard_reuses;
    demand_heats += b.demand_heats;
    directory_victims += b.directory_victims;
    terminal_victims += b.terminal_victims;
    internal_victims += b.internal_victims;
    return *this;
  }
};
// Exact diagnostic totals, sharded by worker; not used for capacity arbitration.
inline size_t cache_worker_slot() {
  static std::atomic<size_t> next{0};
  static thread_local const size_t slot = next.fetch_add(1, std::memory_order_relaxed) % 64;
  return slot;
}
class CacheDiagnosticCounter {
  struct alignas(64) Slot {
    std::atomic<uint64_t> value{0};
  };
  std::array<Slot, 64> slots_{};

public:
  CacheDiagnosticCounter(uint64_t = 0) {}
  uint64_t load(std::memory_order = std::memory_order_relaxed) const {
    uint64_t n = 0;
    for (auto &s : slots_)
      n += s.value.load(std::memory_order_relaxed);
    return n;
  }
  operator uint64_t() const { return load(); }
  void operator++() { slots_[cache_worker_slot()].value.fetch_add(1, std::memory_order_relaxed); }
  void store(uint64_t n, std::memory_order = std::memory_order_relaxed) {
    for (auto &s : slots_)
      s.value.store(0, std::memory_order_relaxed);
    slots_[0].value.store(n, std::memory_order_relaxed);
  }
  CacheDiagnosticCounter &operator=(uint64_t n) {
    store(n);
    return *this;
  }
};
class SharedCache {
  struct Entry;

public:
  enum class Kind : uint8_t { Directory = 0, UpperTerminal = 1, UpperInternal = 2 };
  struct Memory {
    struct alignas(64) Slot {
      std::atomic<uint64_t> allocated{0}, objects{0}, peak{0};
      std::array<std::atomic<uint64_t>, 3> by_kind{}, peak_by_kind{};
    };
    std::array<Slot, 64> slots;
    struct TotalView {
      const Memory *owner;
      uint64_t load() const { return owner->allocated_total(); }
      operator uint64_t() const { return load(); }
    };
    TotalView allocated{this};
    std::atomic<uint64_t> entry_objects{0}, entry_peak{0};
    uint64_t allocated_total() const {
      uint64_t n = 0;
      for (auto &s : slots)
        n += s.allocated.load(std::memory_order_relaxed);
      return n;
    }
    uint64_t peak_sum_bound() const {
      uint64_t n = 0;
      for (auto &s : slots)
        n += s.peak.load(std::memory_order_relaxed);
      return n;
    }
    uint64_t kind_total(size_t k) const {
      uint64_t n = 0;
      for (auto &s : slots)
        n += s.by_kind[k].load(std::memory_order_relaxed);
      return n;
    }
  };
  struct Value {
    r_addr address{};
    uint64_t version = 0, charge = 0, allocation_estimate = 0;
    Kind kind = Kind::Directory;
    UpperImage page;
    ExtentIndex extent;
    std::unique_ptr<TerminalRefSlot[]> refs;
    std::atomic<uint64_t> max_ref_version{0};
    uint64_t cache_version() const { return std::max(version, max_ref_version.load()); }
    bool refs_valid() const {
      if (refs)
        for (size_t i = 0; i < page.entries.size(); ++i)
          if ((refs[i].state.load(std::memory_order_acquire) & 3) != 2)
            return false;
      return true;
    }
    std::shared_ptr<Memory> memory;
    size_t memory_slot = 0;
    Value(r_addr, uint64_t, uint64_t, UpperImage, ExtentIndex, Kind, std::shared_ptr<Memory>);
    ~Value();
    bool directory() const { return kind == Kind::Directory; }
  };
  using Ptr = cdrc::rc_ptr<Value>;
  struct Handle {
    Entry *entry = nullptr;
    std::shared_ptr<Entry> entry_guard;
    Ptr value;
    uint64_t observed_version = 0;
    size_t ref_index = SIZE_MAX;
    TerminalRefSlot::Snapshot ref_snapshot;
    Handle() = default;
    Handle(Entry *e, Ptr v, std::shared_ptr<Entry> guard = {})
        : entry(e), entry_guard(std::move(guard)), value(std::move(v)),
          observed_version(value ? value->cache_version() : 0) {}
    void release_read_reference() { value.clear(); }
    explicit operator bool() const { return bool(value); }
  };
  struct Counters {
    uint64_t bounded_entry_alive = 0, bounded_entry_peak = 0, bounded_entry_retired = 0;
    uint64_t directory_entry_object_bytes = 0, directory_registry_bytes = 0,
             directory_bucket_bytes = 0, directory_pool_bytes = 0,
             directory_live_payload_requested = 0;
    uint64_t terminal_ref_updates = 0, terminal_ref_skipped = 0;
    uint64_t upper_lookups = 0, upper_hits = 0, upper_internal_hits = 0, upper_terminal_hits = 0,
             dir_lookups = 0, dir_hits = 0, fills = 0, evictions = 0, stale_rejects = 0,
             invalidations = 0, bypass = 0, internal_fills = 0, terminal_fills = 0,
             directory_fills = 0, internal_evictions = 0, terminal_evictions = 0,
             directory_evictions = 0, upper_live_bytes = 0, directory_live_bytes = 0,
             live_bytes = 0, snapshot_allocation_estimate = 0, snapshot_peak_estimate = 0,
             internal_snapshot_allocation_estimate = 0, terminal_snapshot_allocation_estimate = 0,
             directory_snapshot_allocation_estimate = 0, live_snapshot_allocation_estimate = 0,
             retired_or_unpublished_estimate = 0, structure_bytes_estimate = 0,
             upper_structure_bytes_estimate = 0, directory_structure_bytes_estimate = 0,
             range_nodes = 0, hash_nodes = 0;
  };
  struct Composition {
    struct Layer {
      uint64_t pages = 0, charge = 0, entries = 0, eligible_pages = 0;
    };
    std::array<Layer, 256> upper{};
    uint64_t directory_pages = 0, directory_entries = 0, directory_charge = 0, total_charge = 0;
  };
  struct ShardCounts {
    uint64_t upper_observations = 0, directory_identities = 0;
  };
  using ShardDistribution = std::array<ShardCounts, 64>;
  static constexpr uint32_t kUpperCandidateBudget = 64;
  struct UpperProbe {
    bool measure_time = false;
    uint64_t calls = 0, candidates = 0, cap_fallbacks = 0, seek_comparisons = 0,
             invalid_candidates = 0, range_rejected_candidates = 0, lookup_ns = 0;
    RangeMissReason miss_reason = RangeMissReason::None;
  };
  struct LookupProbe {
    bool measure_time = false;
    uint64_t lookup_ns = 0;
  };
  struct TestHooks {
    std::function<bool(r_addr, uint64_t)> reject_upper_admission;
    std::function<void(r_addr, uint64_t)> before_upper_old_cleanup;
  };
  SharedCache(uint64_t upper_budget, uint64_t directory_budget, uint32_t upper_bytes,
              bool upper_enabled = true, bool dir_enabled = true, const TestHooks *hooks = nullptr,
              UpperAdmissionPolicy = UpperAdmissionPolicy::All, bool bounded_directory = false);
  ~SharedCache();
  Handle upper(std::string_view, UpperProbe *probe = nullptr);
  Handle page_by_address(r_addr, std::string_view, int expected_level = -1,
                         bool *rejected = nullptr, LookupProbe *probe = nullptr);
  void fill_upper(r_addr, const UpperImage &, CacheEffects *effects = nullptr);
  Handle directory(r_addr, uint32_t generation = 0, LookupProbe *probe = nullptr);
  Handle make_directory_view(ExtentIndex);
  Handle use_directory(Handle, DirectoryUse, CacheEffects *effects = nullptr);
  Handle fill_directory(ExtentIndex, DirectoryUse = DirectoryUse::Get,
                        CacheEffects *effects = nullptr);
  bool invalidate(const Handle &);
  void clear_quiescent();
  void set_directory_mode_quiescent(bool enabled, uint64_t budget);
  Counters counters() const;
  // Atomic-only, noncoherent live telemetry; no node scan or cache mutex.
  Counters live_counters() const;
  static std::optional<ExtentRef> terminal_ref(Handle &, size_t);
  bool update_terminal_ref(r_addr, uint64_t, const Bound &, ExtentRef, ExtentRef);
  Composition snapshot_composition_quiescent() const;
  ShardDistribution snapshot_shard_distribution_quiescent() const;
  struct PoolAudit {
    uint64_t directory = 0, terminal = 0, internal = 0, directory_charge = 0, upper_charge = 0;
  };
  PoolAudit audit_pools_quiescent() const;
  uint64_t heat_quiescent(const Handle &) const;
  std::unique_lock<std::mutex> lock_entry_for_test(const Handle &h) {
    require(test_hooks_ && h.entry, "test-only lock requires hooks");
    return std::unique_lock<std::mutex>(h.entry->mutation);
  }

private:
  const bool perf_time_enabled_ = dmindex::perf::Config::FromEnvironment().enabled;

  struct Range {
    Bound low, high;
    uint8_t level = 0;
    uint64_t address = 0;
  };
  struct RangeView {
    std::optional<std::string_view> low, high;
    uint8_t level = 0;
    uint64_t address = 0;
    bool after_equal_high = false;
  };
  struct Compare {
    inline static thread_local uint64_t *seek_counter = nullptr;
    using DecodedType = RangeView;
    static RangeView view(const Range &);
    static RangeView decode_key(const char *p) { return view(*reinterpret_cast<const Range *>(p)); }
    static int cmp(const RangeView &, const RangeView &);
    int operator()(const char *a, const char *b) const { return cmp(decode_key(a), decode_key(b)); }
    int operator()(const char *a, const RangeView &b) const {
      if (seek_counter)
        ++*seek_counter;
      return cmp(decode_key(a), b);
    }
  };
  struct Entry {
    Range range;
    Kind kind;
    std::mutex mutation;
    cdrc::atomic_rc_ptr<Value> payload{nullptr};
    std::atomic<uint64_t> hits{0}, highest_version{0};
    size_t pool_slot = SIZE_MAX;
    Entry(Range r, Kind k) : range(std::move(r)), kind(k) {}
  };
  struct OwnedDirectoryEntry : Entry {
    std::shared_ptr<Memory> owner;
    OwnedDirectoryEntry(Range r, std::shared_ptr<Memory> m)
        : Entry(std::move(r), Kind::Directory), owner(std::move(m)) {
      auto n = owner->entry_objects.fetch_add(1) + 1;
      auto peak = owner->entry_peak.load();
      while (peak < n && !owner->entry_peak.compare_exchange_weak(peak, n)) {
      }
    }
    ~OwnedDirectoryEntry() { owner->entry_objects.fetch_sub(1); }
  };
  struct Key {
    uint64_t addr = 0;
    bool operator==(const Key &) const = default;
  };
  struct KeyHash {
    size_t operator()(const Key &k) const { return cdrc::utils::hash64_2(k.addr); }
  };
  struct UpperObservation {
    uint64_t version = 0;
    bool known = false, empty = false;
    Entry *entry = nullptr;
  };
  struct DirectoryShard {
    mutable std::shared_mutex mutex;
    std::unordered_map<Key, Entry *, KeyHash> directories;
    std::vector<std::shared_ptr<Entry>> owned;
    uint64_t used = 0;
  };
  struct UpperShard {
    mutable std::shared_mutex mutex;
    std::unordered_map<uint64_t, UpperObservation> upper_observations;
  };
  using List = SkipList::InlineSkipList<Compare>;
  enum class Admission { UpperInternal, UpperTerminal, DirectoryDemand, DirectoryOpportunistic };
  struct BudgetHold {
    SharedCache *cache;
    uint64_t bytes;
    bool upper;
    BudgetHold(SharedCache *c, uint64_t n, bool u) : cache(c), bytes(n), upper(u) {}
    BudgetHold(const BudgetHold &) = delete;
    ~BudgetHold() {
      if (bytes)
        (upper ? cache->upper_live_ : cache->dir_live_).fetch_sub(bytes);
    }
    void commit() { bytes = 0; }
  };
  Handle bounded_lookup(r_addr, uint32_t);
  Handle bounded_use(Handle, DirectoryUse, CacheEffects *);
  bool bounded_invalidate(const Handle &);
  void bounded_drop(DirectoryShard &, Entry *, bool, CacheEffects * = nullptr);
  Entry *range_entry(const Range &, Kind);
  bool reserve_charge(uint64_t, Admission, Entry *, CacheEffects *);
  bool publish(Entry *, Ptr, bool *installed, Admission, CacheEffects *,
               BudgetHold *prepaid = nullptr);
  bool evict(Entry *, Admission, CacheEffects *);
  bool drop_locked(Entry &, const Ptr &, bool);
  void cleanup_superseded(const Handle &);
  void heat_if_current(const Handle &, CacheEffects *);
  void pool_add(Entry *);
  void pool_remove(Entry *);
  static size_t pool_kind(Kind k) { return size_t(k); }
  uint64_t upper_budget_, dir_budget_;
  uint32_t upper_bytes_;
  bool upper_on_, dir_on_, bounded_dir_;
  const TestHooks *test_hooks_;
  std::shared_ptr<Memory> memory_;
  SkipList::Allocator allocator_;
  List ranges_;
  std::array<UpperShard, 64> upper_shards_;
  std::array<DirectoryShard, 64> directory_shards_;
  mutable std::mutex range_insert_, nodes_mutex_, pool_mutex_;
  std::vector<Entry *> nodes_;
  std::vector<std::unique_ptr<Entry>> dir_nodes_;
  std::array<std::vector<Entry *>, 3> pools_;
  std::atomic<uint64_t> upper_live_{0}, dir_live_{0}, live_allocation_{0};
  CacheDiagnosticCounter upper_lookups_{0}, upper_hits_{0}, internal_hits_{0}, terminal_hits_{0},
      dir_lookups_{0}, dir_hits_{0}, fills_{0}, evictions_{0}, stale_{0}, invalidations_{0},
      bypass_{0}, internal_fills_{0}, terminal_fills_{0}, directory_fills_{0},
      internal_evictions_{0}, terminal_evictions_{0}, directory_evictions_{0};
  std::atomic<uint64_t> terminal_ref_updates_{0}, terminal_ref_skipped_{0};
};
} // namespace index_bench::tree_extent
