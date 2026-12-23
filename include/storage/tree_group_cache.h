#pragma once
#include "cdrc/atomic_rc_ptr.h"
#include "cdrc/internal/utils.h"
#include "chime/skiplist/inlineskiplist.h"
#include "tree_group_wire.h"
#include <array>
#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>

namespace index_bench::tree_group {
enum class UpperAdmissionPolicy { All, InternalOnly };
inline const char *upper_admission_name(UpperAdmissionPolicy policy) {
  return policy == UpperAdmissionPolicy::InternalOnly ? "internal-only" : "all";
}
class SharedCache {
  struct Entry;

public:
  struct Memory {
    std::atomic<uint64_t> allocated{0}, objects{0}, peak{0};
  };
  struct Value {
    r_addr address{};
    uint64_t version = 0, charge = 0, allocation_estimate = 0;
    bool directory = false;
    UpperImage page;
    std::vector<GroupDirEntry> dir;
    // Statistics only: avoid a cross-CDRC-manager static destruction dependency.
    // Cache payloads and entry publication remain on the original CDRC.
    std::shared_ptr<Memory> memory;
    Value(r_addr a, uint64_t v, uint64_t n, UpperImage p,
          std::vector<GroupDirEntry> d, bool is_dir, std::shared_ptr<Memory> m);
    ~Value();
  };
  using Ptr = cdrc::rc_ptr<Value>;
  struct Handle {
    Entry *entry = nullptr;
    Ptr value;
    uint64_t observed_version = 0;
    Handle() = default;
    Handle(Entry *e, Ptr v)
        : entry(e), value(std::move(v)),
          observed_version(value ? value->version : 0) {}
    void release_read_reference() { value.clear(); }
    explicit operator bool() const { return bool(value); }
  };
  struct Counters {
    uint64_t upper_lookups = 0, upper_hits = 0, dir_lookups = 0, dir_hits = 0,
             fills = 0, evictions = 0, stale_rejects = 0, invalidations = 0,
             bypass = 0;
    uint64_t live_bytes = 0, snapshot_allocation_estimate = 0,
             snapshot_peak_estimate = 0, live_snapshot_allocation_estimate = 0,
             retired_or_unpublished_estimate = 0, structure_bytes_estimate = 0,
             range_nodes = 0, hash_nodes = 0;
  };
  struct Composition {
    struct Layer {
      uint64_t pages = 0, charge = 0, entries = 0, eligible_pages = 0;
    };
    std::array<Layer, 256> upper{};
    uint64_t directory_pages = 0, directory_entries = 0,
             directory_charge = 0, total_charge = 0;
  };
  struct ShardCounts {
    uint64_t upper_observations = 0, directory_identities = 0;
  };
  using ShardDistribution = std::array<ShardCounts, 64>;
  static constexpr uint32_t kUpperCandidateBudget = 64;
  struct UpperProbe {
    // Per-call observation. The caller accumulates into source-private stats.
    uint64_t calls = 0, candidates = 0, cap_fallbacks = 0;
  };
  // Explicitly supplied only by directed tests. Native Index construction
  // leaves this null; no hook is added to the cache-hit path or CLI.
  struct TestHooks {
    std::function<bool(r_addr, uint64_t)> reject_upper_admission;
    std::function<void(r_addr, uint64_t)> before_upper_old_cleanup;
  };
  SharedCache(uint64_t content_budget, uint32_t upper_bytes,
              bool upper_enabled = true, bool dir_enabled = true,
              const TestHooks *test_hooks = nullptr,
              UpperAdmissionPolicy policy = UpperAdmissionPolicy::All);
  ~SharedCache();
  Handle upper(std::string_view key, UpperProbe *probe = nullptr);
  Handle directory(r_addr extent, uint32_t generation);
  void fill_upper(r_addr, const UpperImage &);
  bool fill_directory(r_addr, uint32_t, const std::vector<GroupDirEntry> &);
  bool invalidate(const Handle &); // exact observed payload identity
  void clear_quiescent();
  Counters counters() const;
  // Caller must have joined ALL index workers. Installed payloads only;
  // retained nodes and retired CDRC snapshots are not live cache content.
  Composition snapshot_composition_quiescent() const;
  // Retained address identities, not live payload sizes. Join all workers first.
  ShardDistribution snapshot_shard_distribution_quiescent() const;

private:
  struct Range {
    Bound low, high;
    uint8_t level = 0;
    uint64_t address = 0;
  };
  struct RangeView {
    std::optional<std::string_view> low, high;
    uint8_t level = 0;
    uint64_t address = 0;
  };
  struct Compare {
    using DecodedType = RangeView;
    static RangeView view(const Range &r);
    static RangeView decode_key(const char *p) {
      return view(*reinterpret_cast<const Range *>(p));
    }
    static int cmp(const RangeView &, const RangeView &);
    int operator()(const char *a, const char *b) const {
      return cmp(decode_key(a), decode_key(b));
    }
    int operator()(const char *a, const RangeView &b) const {
      return cmp(decode_key(a), b);
    }
  };
  struct Entry {
    Range range;
    std::mutex mutation;
    cdrc::atomic_rc_ptr<Value> payload{nullptr};
    std::atomic<uint64_t> hits{0}, highest_version{0};
    size_t pool_slot = SIZE_MAX;
    explicit Entry(Range r) : range(std::move(r)) {}
  };
  struct Key {
    uint64_t addr = 0, version = 0;
    bool dir = false;
    bool operator==(const Key &) const = default;
  };
  struct KeyHash {
    size_t operator()(const Key &k) const {
      // Packed address stores the MN in its low byte. Mix high address bits
      // down before %64; otherwise Upper's version=0/dir=false uses 2 shards.
      return cdrc::utils::hash64_2(
          k.addr ^ (k.version * 0x9e3779b97f4a7c15ULL) ^ k.dir);
    }
  };
  struct UpperObservation {
    uint64_t version = 0;
    bool known = false, empty = false;
    Entry *entry = nullptr;
  };
  struct Shard {
    mutable std::mutex mutex;
    std::unordered_map<Key, Entry *, KeyHash> entries; // Directory identities
    // Observation is retained even when payload admission fails or the page
    // is empty. It is not a second payload cache.
    std::unordered_map<uint64_t, UpperObservation> upper_observations;
  };
  using List = SkipList::InlineSkipList<Compare>;
  Entry *range_entry(const Range &);
  bool publish(Entry *, Ptr, bool *installed = nullptr);
  bool evict(Entry *exclude);
  bool drop_locked(Entry &, const Ptr &expected, bool eviction);
  void pool_add(Entry *);
  void pool_remove(Entry *);
  uint64_t budget_;
  uint32_t upper_bytes_;
  bool upper_on_, dir_on_;
  const UpperAdmissionPolicy upper_admission_policy_;
  const TestHooks *test_hooks_;
  std::shared_ptr<Memory> memory_;
  SkipList::Allocator allocator_;
  List ranges_;
  std::array<Shard, 64> shards_;
  mutable std::mutex range_insert_, nodes_mutex_, pool_mutex_;
  std::vector<Entry *> nodes_, pool_;
  std::vector<size_t> free_slots_;
  std::vector<std::unique_ptr<Entry>> dir_nodes_;
  std::atomic<uint64_t> live_{0}, live_allocation_{0}, upper_lookups_{0},
      upper_hits_{0}, dir_lookups_{0}, dir_hits_{0}, fills_{0}, evictions_{0},
      stale_{0}, invalidations_{0}, bypass_{0};
};
} // namespace index_bench::tree_group
