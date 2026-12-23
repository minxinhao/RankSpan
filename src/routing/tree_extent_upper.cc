#include "routing/tree_extent_upper.h"
#include <algorithm>
#include <iostream>
#include "routing/tree_extent_art_upper.h"
#include "routing/tree_extent_prefix_upper.h"

namespace index_bench::tree_extent {
Upper::Upper(IndexLayoutConfig cfg, SharedCache &cache, uint64_t budget, RouteCacheMode route_mode)
    : cfg_(cfg), cache_(cache) {
  if (cfg.prefix_owned) {
    require(cfg.art_upper, "prefix mode needs ART");
    prefix_ = std::make_unique<PrefixUpper>(budget, stats, cfg.art_prefix_cache,
                                            cfg.prefix_direct_open, &cfg, route_mode);
  } else if (cfg.art_upper)
    art_ = std::make_unique<ArtUpper>(budget, stats, cfg.art_prefix_cache);
}
Upper::~Upper() = default;
PrefixUpper &Upper::prefix_backend() {
  require(bool(prefix_), "prefix backend disabled");
  return *prefix_;
}
void Upper::begin_read_phase() {
  if (prefix_)
    prefix_->freeze();
  if (art_)
    art_->freeze();
}
void Upper::clear_backend_cache() {
  if (prefix_)
    prefix_->clear();
  if (art_)
    art_->clear();
}
void Upper::print_backend_phase(const char *phase, const char *point) const {
  if (prefix_)
    prefix_->print_direct_stats(phase, point);
  if (art_ || prefix_) {
    auto s = prefix_ ? prefix_->phase_stats() : art_->phase_stats();
    std::cout << "art_cache_phase phase=" << phase << " point=" << point << " node_hits=" << s.hits
              << " node_misses=" << s.misses << " prefix_calls=" << s.prefix_calls
              << " prefix_hits=" << s.prefix_hits << " prefix_probes=" << s.prefix_probes
              << " prefix_fallbacks=" << s.prefix_fallbacks << "\n";
  }
}
void Upper::print_backend_stats() const {
  if (prefix_)
    prefix_->print_direct_stats();
  if (art_ || prefix_) {
    auto s = prefix_ ? prefix_->cache_stats() : art_->cache_stats();
    std::cout << "art_upper_cache content_bytes=" << s.bytes << " entries=" << s.entries
              << " used_shards=" << s.used_shards
              << " decoded_objects_estimate=" << s.objects_estimate
              << " hash_fifo_structure_estimate=" << s.structure_estimate
              << " prefix_calls=" << s.prefix_calls << " prefix_hits=" << s.prefix_hits
              << " prefix_probes=" << s.prefix_probes << " prefix_fallbacks=" << s.prefix_fallbacks
              << " prefix_entries=" << s.prefix_entries
              << " prefix_index_bytes_estimate=" << s.prefix_bytes << " node_hits=" << s.hits
              << " node_misses=" << s.misses << " budget_excludes_hash_fifo_sharedptr=1\n";
  }
}
size_t Upper::predecessor_index(const UpperImage &p, const Bound &key) {
  auto it = std::upper_bound(p.entries.begin(), p.entries.end(), key,
                             [](const Bound &k, const UpperEntry &e) { return less(k, e.pivot); });
  return it == p.entries.begin() ? SIZE_MAX : size_t(it - p.entries.begin() - 1);
}
task<> Upper::initialize(Io &io, SourceArena &arena, ExtentRef seed) {
  if (prefix_) {
    co_await prefix_->initialize(io, arena, seed);
    root_ = prefix_->root();
    co_return;
  }
  if (art_) {
    co_await art_->initialize(io, arena, seed);
    root_ = art_->root();
    co_return;
  }
  require(root_ == r_addr::Null(), "Upper already initialized");
  root_ = arena.allocate(cfg_.upper_page_bytes, cfg_.upper_page_bytes, AllocationKind::UpperPage);
  UpperImage p;
  p.entries.push_back({std::nullopt, seed, {}});
  co_await write_new(io, root_, p);
}
void Upper::attach_existing_root(r_addr root) {
  if (prefix_) {
    prefix_->attach(root);
    root_ = root;
    return;
  }
  if (art_) {
    art_->attach(root);
    root_ = root;
    return;
  }
  require(root_ == r_addr::Null(), "Upper already initialized/attached");
  require(root != r_addr::Null() && root.p_addr % cfg_.upper_page_bytes == 0,
          "invalid published Upper root alignment");
  root_ = root;
}
task<> Upper::validate_attached_root(Io &io) {
  if (prefix_) {
    co_await prefix_->validate_root(io);
    co_return;
  }
  if (art_) {
    co_await art_->validate_root(io);
    co_return;
  }
  auto p = co_await read_page(io, root_, false);
  require(!p.entries.empty(), "published Upper header invalid");
}
task<UpperImage> Upper::read_page(Io &io, r_addr a, bool admit, LookupMetrics *metrics) {
  for (size_t tries = 0; tries < 100000; ++tries) {
    if (metrics) {
      ++metrics->upper_remote_pages;
      if (a == root_)
        ++metrics->root_remote_pages;
    }
    Bytes b(cfg_.upper_page_bytes);
    uint64_t after = 0;
    co_await io.read_batch({{a, b.data(), cfg_.upper_page_bytes, Purpose::Upper},
                            {a, &after, 8, Purpose::Upper, true}});
    uint64_t before = 0;
    std::memcpy(&before, b.data(), 8);
    if (before == after && !(before & 1)) {
      auto p = decode_upper(b, cfg_.upper_page_bytes);
      if (admit)
        cache_.fill_upper(a, p, metrics ? &metrics->upper_admission : nullptr);
      co_return p;
    }
    co_await io.pause();
  }
  throw std::runtime_error("Upper stable read exceeded retry bound");
}
task<Upper::Path> Upper::path(Io &io, const Bound &key) {
  r_addr a = root_;
  Path out;
  for (size_t depth = 0; depth < 128; ++depth) {
    auto p = co_await read_page(io, a, false);
    if (key && p.high && *key >= *p.high) {
      require(p.right != r_addr::Null(), "Upper missing sibling");
      a = p.right;
      continue;
    }
    if (!p.level) {
      out.leaf = a;
      out.image = std::move(p);
      co_return out;
    }
    auto i = predecessor_index(p, key);
    require(i != SIZE_MAX, "Upper internal predecessor missing");
    a = p.entries[i].child;
  }
  throw std::runtime_error("Upper path depth/right-link bound");
}
task<std::optional<Upper::Lookup>> Upper::predecessor(Io &io, r_addr a, const Bound &key,
                                                      uint32_t depth, LookupMetrics *metrics) {
  (void)a;
  (void)depth;
  Bound limit = key;
  bool strict = false;
  // Empty leaves retain their parent routing anchors. Seek strictly before
  // that anchor through the real tree until a live predecessor is reached.
  // This does not collect pivots locally or invent alias descriptors.
  for (size_t restart = 0; restart < 100000; ++restart) {
    r_addr node = root_;
    Bound floor;
    for (size_t hops = 0; hops < 128; ++hops) {
      auto p = co_await read_page(io, node, true, metrics);
      if (limit && p.high && (*limit > *p.high || (!strict && *limit == *p.high))) {
        // Parent propagation may lag this B-link split. The sibling's actual
        // lower boundary is this page's high fence, not the stale parent
        // anchor.
        if (!floor || *floor < *p.high)
          floor = p.high;
        node = p.right;
        require(node != r_addr::Null(), "fallback sibling missing");
        continue;
      }
      size_t i = SIZE_MAX;
      for (size_t j = 0; j < p.entries.size(); ++j)
        if (less(p.entries[j].pivot, limit) || (!strict && p.entries[j].pivot == limit))
          i = j;
        else
          break;
      if (!p.level) {
        if (i != SIZE_MAX)
          co_return Lookup{p.entries[i].pivot, p.entries[i].ref, {}};
        require(bool(floor), "global initial owner missing");
        limit = floor;
        strict = true;
        break;
      }
      require(i != SIZE_MAX, "internal predecessor anchor missing");
      // A descent must not discard a stronger lower bound established by a
      // right-link hop at this or a higher level.
      if (p.entries[i].pivot && (!floor || *floor < *p.entries[i].pivot))
        floor = p.entries[i].pivot;
      node = p.entries[i].child;
      require(hops + 1 < 128, "fallback height bound");
    }
  }
  throw std::runtime_error("empty-leaf predecessor bound");
}
task<Upper::Lookup> Upper::lookup(Io &io, std::string_view key, bool allow_cache,
                                  bool measure_cache_time) {
  require(!prefix_, "use prefix locate/successor instead of boundary lookup");
  if (art_)
    co_return co_await art_->lookup(io, key, allow_cache);
  ++io.stats.upper_lookup_attempts;
  Bound k{std::string(key)};
  r_addr start = root_;
  int start_level = -1;
  uint64_t seek = 0;
  LookupMetrics metrics;
  std::vector<SharedCache::Handle> hints;
  bool range_internal = false;
  auto finish = [&](Lookup out, bool assisted) {
    out.seek_comparisons = seek;
    metrics.address_assisted_lookups = assisted;
    metrics.cap_recovered_lookups = assisted && metrics.range_caps;
    metrics.root_remote_lookups = metrics.root_remote_pages != 0;
    out.metrics = metrics;
    return out;
  };
  if (allow_cache) {
    SharedCache::UpperProbe probe;
    probe.measure_time = measure_cache_time;
    auto hit = cache_.upper(key, &probe);
    seek = probe.seek_comparisons;
    metrics.range_caps = probe.cap_fallbacks;
    metrics.range_invalid_candidates = probe.invalid_candidates;
    metrics.range_rejected_candidates = probe.range_rejected_candidates;
    metrics.range_lookup_ns = probe.lookup_ns;
    metrics.range_miss_candidate_limit = probe.miss_reason == RangeMissReason::CandidateLimit;
    metrics.range_miss_no_entry = probe.miss_reason == RangeMissReason::NoEntry;
    metrics.range_miss_rejected_candidate = probe.miss_reason == RangeMissReason::RejectedCandidate;
    io.stats.upper_probe_calls += probe.calls;
    io.stats.upper_candidates_visited += probe.candidates;
    io.stats.upper_cap_fallbacks += probe.cap_fallbacks;
    if (hit) {
      auto i = predecessor_index(hit.value->page, k);
      if (i != SIZE_MAX) {
        if (!hit.value->page.level) {
          auto ref = SharedCache::terminal_ref(hit, i);
          if (ref) {
            ++io.stats.upper_terminal_hits;
            ++metrics.range_terminal_hits;
            co_return finish({hit.value->page.entries[i].pivot, *ref, std::move(hit)}, false);
          }
        } else {
          ++io.stats.upper_internal_hits;
          ++metrics.range_internal_hits;
          range_internal = true;
          start = hit.value->page.entries[i].child;
          start_level = int(hit.value->page.level) - 1;
          hints.push_back(std::move(hit));
        }
      }
    }
  }
  if (!allow_cache)
    ++io.stats.upper_bypasses;
  else if (!range_internal)
    ++io.stats.upper_misses;
  bool address_enabled = allow_cache;
  for (unsigned pass = 0; pass < 2; ++pass) {
    r_addr a = pass ? root_ : start;
    int expected_level = pass ? -1 : start_level;
    bool assisted = false, restart = false;
    for (size_t hops = 0; hops < 128; ++hops) {
      SharedCache::Handle hit;
      if (address_enabled) {
        ++metrics.address_probes;
        bool rejected = false;
        SharedCache::LookupProbe probe;
        probe.measure_time = measure_cache_time;
        hit = cache_.page_by_address(a, key, expected_level, &rejected, &probe);
        metrics.address_lookup_ns += probe.lookup_ns;
        ++metrics.address_lookup_calls;
        if (rejected)
          ++metrics.rejected_address_hints;
      }
      std::optional<UpperImage> loaded;
      const UpperImage *p = nullptr;
      if (hit) {
        ++metrics.address_hits;
        assisted = true;
        if (hit.value->page.level)
          ++metrics.address_internal_hits;
        else
          ++metrics.address_terminal_hits;
        hints.push_back(hit);
        p = &hit.value->page;
      } else {
        loaded = co_await read_page(io, a, true, &metrics);
        p = &*loaded;
        if (expected_level >= 0 && p->level != expected_level && !hints.empty()) {
          restart = true;
          break;
        }
      }
      if (p->high && key >= *p->high) {
        require(p->right != r_addr::Null(), "Upper missing right link");
        a = p->right;
        expected_level = p->level;
        continue;
      }
      auto i = predecessor_index(*p, k);
      if (i == SIZE_MAX) {
        if (!hints.empty()) {
          restart = true;
          break;
        }
        ++stats.empty_fallbacks;
        auto found = co_await predecessor(io, root_, k, 0, &metrics);
        require(bool(found), "Upper lost initial owner");
        co_return finish(std::move(*found), false);
      }
      if (!p->level) {
        if (!hit)
          co_return finish({p->entries[i].pivot, p->entries[i].ref, {}}, assisted);
        auto ref = SharedCache::terminal_ref(hit, i);
        if (ref)
          co_return finish({p->entries[i].pivot, *ref, hit}, assisted);
        // Busy/invalid slot is not an authoritative negative. Fetch current
        // node once; do not discard the other valid slots in this skeleton.
        auto current = co_await read_page(io, a, true, &metrics);
        if (current.level) {
          restart = true;
          break;
        }
        if (current.high && key >= *current.high) {
          a = current.right;
          expected_level = 0;
          continue;
        }
        auto j = predecessor_index(current, k);
        if (j == SIZE_MAX) {
          restart = true;
          break;
        }
        co_return finish({current.entries[j].pivot, current.entries[j].ref, {}}, assisted);
      }
      a = p->entries[i].child;
      expected_level = int(p->level) - 1;
      require(a != r_addr::Null(), "Upper null child");
    }
    if (!restart)
      ++metrics.address_hop_exhaustions;
    if (pass || hints.empty())
      break;
    for (const auto &hint : hints)
      cache_.invalidate(hint);
    hints.clear();
    address_enabled = false;
    ++metrics.authoritative_restarts;
  }
  throw std::runtime_error("Upper lookup cached/authoritative 128-hop bound");
}
task<bool> Upper::lock(Io &io, r_addr a, uint64_t old) {
  require(!(old & 1), "locking already locked Upper page");
  auto observed = co_await io.cas(a, old, old | 1, Purpose::Upper);
  if (observed != old) {
    ++stats.cas_retries;
    co_return false;
  }
  co_return true;
}
task<> Upper::publish(Io &io, r_addr a, UpperImage p, uint64_t old,
                      std::optional<RefUpdate> update) {
  p.version_lock = old | 1;
  auto wire = encode_upper(p, cfg_.upper_page_bytes);
  require(bool(wire), "Upper publish does not fit");
  co_await io.write(add(a, 8), wire->data() + 8, wire->size() - 8, Purpose::Upper);
  p.version_lock = next_upper_version(old);
  co_await write_word(io, a, p.version_lock, Purpose::Upper);
  if (update) {
    // Cache hint is optional. Never allocate/fill a whole terminal snapshot
    // merely because an ordinary same-range Extent replacement changed Ref.
    (void)cache_.update_terminal_ref(a, p.version_lock, update->pivot, update->expected,
                                     update->desired);
  } else
    cache_.fill_upper(a, p);
}
task<> Upper::write_new(Io &io, r_addr a, const UpperImage &p) {
  auto b = encode_upper(p, cfg_.upper_page_bytes);
  require(bool(b), "new Upper page does not fit");
  co_await io.write(a, b->data(), b->size(), Purpose::Upper);
}
task<std::pair<Bound, r_addr>> Upper::split_page(Io &io, SourceArena &arena, r_addr addr,
                                                 UpperImage p, uint64_t old) {
  require(p.entries.size() > 1, "single Upper entry cannot fit");
  size_t cut = p.entries.size() / 2;
  std::optional<Bytes> lwire, rwire;
  UpperImage left, right;
  // Try all cut positions if byte-skew makes a count midpoint impossible.
  for (size_t delta = 0; delta < p.entries.size(); ++delta) {
    size_t candidate = (cut + delta) % (p.entries.size() - 1) + 1;
    left = p;
    right = p;
    left.entries.assign(p.entries.begin(), p.entries.begin() + candidate);
    right.entries.assign(p.entries.begin() + candidate, p.entries.end());
    left.high = right.entries.front().pivot;
    require(bool(left.high), "invalid infinite split separator");
    // Nonzero placeholder permits the wire's high-fence/right-link invariant.
    left.right = addr;
    left.version_lock = old | 1;
    right.version_lock = 0;
    lwire = encode_upper(left, cfg_.upper_page_bytes);
    rwire = encode_upper(right, cfg_.upper_page_bytes);
    if (lwire && rwire)
      break;
  }
  require(bool(lwire) && bool(rwire), "no byte-valid Upper split");
  auto right_addr =
      arena.allocate(cfg_.upper_page_bytes, cfg_.upper_page_bytes, AllocationKind::UpperPage);
  co_await write_new(io, right_addr, right);
  left.right = right_addr;
  ++stats.splits;
  if (addr == root_) {
    auto left_addr =
        arena.allocate(cfg_.upper_page_bytes, cfg_.upper_page_bytes, AllocationKind::UpperPage);
    left.version_lock = 0;
    co_await write_new(io, left_addr, left);
    UpperImage new_root;
    require(p.level < 254, "Upper height overflow");
    new_root.level = p.level + 1;
    new_root.entries = {{left.entries.front().pivot, {}, left_addr},
                        {right.entries.front().pivot, {}, right_addr}};
    co_await publish(io, root_, std::move(new_root), old);
    ++stats.root_splits;
    co_return std::pair<Bound, r_addr>{std::nullopt, {}};
  }
  co_await publish(io, addr, left, old);
  co_return std::pair<Bound, r_addr>{right.entries.front().pivot, right_addr};
}
task<std::pair<r_addr, UpperImage>> Upper::parent_for(Io &io, const Bound &separator,
                                                      uint8_t level) {
  r_addr node = root_;
  for (size_t hops = 0; hops < 128; ++hops) {
    auto p = co_await read_page(io, node, false);
    if (p.high && !less(separator, p.high)) {
      require(p.right != r_addr::Null(), "Upper parent missing sibling");
      node = p.right;
      continue;
    }
    require(p.level >= level, "Upper parent level below pending split");
    if (p.level == level)
      co_return std::pair<r_addr, UpperImage>{node, std::move(p)};
    auto i = predecessor_index(p, separator);
    require(i != SIZE_MAX, "Upper parent predecessor missing");
    node = p.entries[i].child;
  }
  throw std::runtime_error("Upper parent search hop bound");
}
task<> Upper::propagate(Io &io, SourceArena &arena, Bound separator, r_addr right,
                        uint8_t child_level) {
  // The child split is already visible through its high fence/right link.
  // Retain this pending tuple across CAS conflicts: restarting the original
  // upsert would silently discard unfinished parent propagation.
  for (size_t retry = 0; retry < 100000; ++retry) {
    if (right == r_addr::Null())
      co_return;
    require(child_level < 254 && bool(separator), "invalid pending Upper split");
    auto [parent, p] = co_await parent_for(io, separator, child_level + 1);
    auto existing = std::find_if(p.entries.begin(), p.entries.end(),
                                 [&](const UpperEntry &e) { return e.pivot == separator; });
    if (existing != p.entries.end()) {
      require(existing->child == right, "Upper separator publication conflict");
      co_return; // Idempotent replay, also when left moved to a sibling parent.
    }
    const auto i = predecessor_index(p, separator);
    require(i != SIZE_MAX, "Upper pending split predecessor missing");
    // The old left may have split again before its first propagation. Rebase
    // on the CURRENT parent anchor; validate the pending edge through B-links
    // rather than insisting that the original left is still in this parent.
    auto child = p.entries[i].child;
    bool reachable = false;
    for (size_t hops = 0; hops < 128; ++hops) {
      auto image = co_await read_page(io, child, false);
      if (image.level != child_level)
        break;
      if (image.high == separator) {
        reachable = image.right == right;
        break;
      }
      if (!image.high || !less(image.high, separator) || image.right == r_addr::Null())
        break;
      child = image.right;
    }
    if (!reachable) {
      ++stats.structural_waits; // Historical counter: now recovery yields only.
      co_await io.pause();
      continue;
    }
    auto position =
        std::lower_bound(p.entries.begin(), p.entries.end(), separator,
                         [](const UpperEntry &e, const Bound &key) { return less(e.pivot, key); });
    p.entries.insert(position, UpperEntry{separator, {}, right});
    uint64_t old = p.version_lock;
    if (!(co_await lock(io, parent, old))) {
      ++stats.structural_waits;
      co_await io.pause();
      continue;
    }
    if (encode_upper(p, cfg_.upper_page_bytes)) {
      co_await publish(io, parent, std::move(p), old);
      co_return;
    }
    const auto parent_level = p.level;
    auto result = co_await split_page(io, arena, parent, std::move(p), old);
    separator = result.first;
    right = result.second;
    child_level = parent_level;
  }
  throw std::runtime_error("Upper parent propagation retry bound");
}
task<bool> Upper::upsert(Io &io, SourceArena &arena, Bound pivot, ExtentRef desired,
                         std::optional<ExtentRef> expected, bool ref_only) {
  if (art_)
    co_return co_await art_->upsert(io, arena, pivot, desired, expected);
  require(!ref_only || bool(expected), "Ref-only cache update needs expected Ref");
  ++stats.upserts;
  for (size_t retry = 0; retry < 100000; ++retry) {
    auto current = co_await path(io, pivot);
    auto modify = [&](UpperImage &p) -> bool {
      auto it =
          std::lower_bound(p.entries.begin(), p.entries.end(), pivot,
                           [](const UpperEntry &e, const Bound &k) { return less(e.pivot, k); });
      if (it != p.entries.end() && it->pivot == pivot) {
        if (it->ref == desired)
          return true;
        if (!expected || !(it->ref == *expected))
          return false;
        it->ref = desired;
      } else {
        if (expected)
          return false;
        p.entries.insert(it, UpperEntry{pivot, desired, {}});
      }
      return true;
    };
    if (!modify(current.image))
      co_return false;
    uint64_t old = current.image.version_lock;
    if (!(co_await lock(io, current.leaf, old))) {
      co_await io.pause();
      continue;
    }
    if (encode_upper(current.image, cfg_.upper_page_bytes)) {
      std::optional<RefUpdate> update;
      if (ref_only)
        update = RefUpdate{pivot, *expected, desired};
      co_await publish(io, current.leaf, std::move(current.image), old, std::move(update));
      co_return true;
    }
    const auto child_level = current.image.level;
    auto result = co_await split_page(io, arena, current.leaf, std::move(current.image), old);
    if (result.second != r_addr::Null())
      co_await propagate(io, arena, result.first, result.second, child_level);
    co_return true;
  }
  throw std::runtime_error("Upper upsert retry bound");
}
task<bool> Upper::erase(Io &io, const Bound &pivot, ExtentRef expected) {
  if (art_)
    co_return co_await art_->erase(io, pivot, expected);
  require(bool(pivot), "cannot erase global minus-infinity owner");
  ++stats.erases;
  for (size_t retry = 0; retry < 100000; ++retry) {
    auto p = co_await path(io, pivot);
    auto it = std::find_if(p.image.entries.begin(), p.image.entries.end(),
                           [&](auto &e) { return e.pivot == pivot; });
    if (it == p.image.entries.end())
      co_return true;
    if (!(it->ref == expected))
      co_return false;
    auto old = p.image.version_lock;
    p.image.entries.erase(it);
    if (!(co_await lock(io, p.leaf, old))) {
      co_await io.pause();
      continue;
    }
    co_await publish(io, p.leaf, std::move(p.image), old);
    co_return true;
  }
  throw std::runtime_error("Upper erase retry bound");
}
} // namespace index_bench::tree_extent
