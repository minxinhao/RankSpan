#pragma once
#include "extent/tree_extent_cache.h"
#include "route_cache_mode.h"
#include <atomic>

namespace index_bench::tree_extent {
// Isolated adaptation of RemoteBLink's stable-page/CAS/right-sibling/split
// protocol. Old SortedDelta wire, cache and default targets are not changed.
struct LookupMetrics {
  uint64_t range_caps = 0, range_internal_hits = 0, range_terminal_hits = 0,
           address_probes = 0, address_hits = 0, address_internal_hits = 0,
           address_terminal_hits = 0, address_assisted_lookups = 0,
           cap_recovered_lookups = 0, root_remote_lookups = 0,
           root_remote_pages = 0, upper_remote_pages = 0,
           authoritative_restarts = 0, address_hop_exhaustions = 0,
           rejected_address_hints = 0, range_miss_candidate_limit = 0,
           range_miss_no_entry = 0, range_miss_rejected_candidate = 0,
           range_invalid_candidates = 0, range_rejected_candidates = 0,
           range_lookup_ns = 0, address_lookup_ns = 0,
           address_lookup_calls = 0;
  CacheEffects upper_admission;
  LookupMetrics &operator+=(const LookupMetrics &b) {
    range_caps += b.range_caps;
    range_internal_hits += b.range_internal_hits;
    range_terminal_hits += b.range_terminal_hits;
    address_probes += b.address_probes;
    address_hits += b.address_hits;
    address_internal_hits += b.address_internal_hits;
    address_terminal_hits += b.address_terminal_hits;
    address_assisted_lookups += b.address_assisted_lookups;
    cap_recovered_lookups += b.cap_recovered_lookups;
    root_remote_lookups += b.root_remote_lookups;
    root_remote_pages += b.root_remote_pages;
    upper_remote_pages += b.upper_remote_pages;
    authoritative_restarts += b.authoritative_restarts;
    address_hop_exhaustions += b.address_hop_exhaustions;
    rejected_address_hints += b.rejected_address_hints;
    range_miss_candidate_limit += b.range_miss_candidate_limit;
    range_miss_no_entry += b.range_miss_no_entry;
    range_miss_rejected_candidate += b.range_miss_rejected_candidate;
    range_invalid_candidates += b.range_invalid_candidates;
    range_rejected_candidates += b.range_rejected_candidates;
    range_lookup_ns += b.range_lookup_ns;
    address_lookup_ns += b.address_lookup_ns;
    address_lookup_calls += b.address_lookup_calls;
    upper_admission += b.upper_admission;
    return *this;
  }
};
class ArtUpper;
class PrefixUpper;
class Upper {
public:
  struct Lookup {
    Bound pivot;
    ExtentRef ref;
    SharedCache::Handle cached;
    uint64_t seek_comparisons = 0;
    LookupMetrics metrics;
  };
  struct Stats {
    std::atomic<uint64_t> splits{0}, root_splits{0}, cas_retries{0},
        empty_fallbacks{0}, upserts{0}, erases{0}, structural_waits{0};
  };
  Upper(IndexLayoutConfig config, SharedCache &cache, uint64_t budget = 100ULL<<20, RouteCacheMode route_mode=RouteCacheMode::PrefixSlot);
  ~Upper();
  PrefixUpper &prefix_backend();
  void begin_read_phase();
  void clear_backend_cache();
  void print_backend_stats() const;
  void print_backend_phase(const char*,const char*) const;
  task<> initialize(Io &, SourceArena &, ExtentRef);
  // Cold local attach only. Caller validates the published epoch/MR/header.
  // Does not allocate or write; root splits retain this authoritative address.
  void attach_existing_root(r_addr);
  task<> validate_attached_root(Io&);
  task<Lookup> lookup(Io &, std::string_view key, bool allow_cache = true,
                      bool measure_cache_time = false);
  // expected=null: insert-if-absent; existing==desired is an idempotent replay.
  task<bool> upsert(Io &, SourceArena &, Bound pivot, ExtentRef desired,
                    std::optional<ExtentRef> expected, bool ref_only=false);
  task<bool> erase(Io &, const Bound &pivot, ExtentRef expected);
  r_addr root() const { return root_; }
  Stats stats;

private:
  struct Path {
    r_addr leaf;
    UpperImage image;
  };
  task<UpperImage> read_page(Io &, r_addr, bool cache,
                             LookupMetrics * = nullptr);
  task<Path> path(Io &, const Bound &key);
  task<std::optional<Lookup>> predecessor(Io &, r_addr, const Bound &,
                                          uint32_t depth,
                                          LookupMetrics * = nullptr);
  task<bool> lock(Io &, r_addr, uint64_t);
  struct RefUpdate { Bound pivot; ExtentRef expected,desired; };
  task<> publish(Io &, r_addr, UpperImage, uint64_t old,
                  std::optional<RefUpdate> = std::nullopt);
  task<> write_new(Io &, r_addr, const UpperImage &);
  task<std::pair<Bound, r_addr>> split_page(Io &, SourceArena &, r_addr,
                                            UpperImage, uint64_t);
  // Re-find the current parent by separator and child level, following B-links.
  task<std::pair<r_addr, UpperImage>> parent_for(Io &, const Bound &, uint8_t);
  task<> propagate(Io &, SourceArena &, Bound, r_addr, uint8_t);
  static size_t predecessor_index(const UpperImage &, const Bound &);
  std::unique_ptr<ArtUpper> art_;
  std::unique_ptr<PrefixUpper> prefix_;
  IndexLayoutConfig cfg_;
  SharedCache &cache_;
  r_addr root_{};
};
} // namespace index_bench::tree_extent
