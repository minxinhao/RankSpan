#include "storage/tree_group_cache.h"
#include <algorithm>

namespace index_bench::tree_group {
SharedCache::Value::Value(r_addr a, uint64_t v, uint64_t n, UpperImage p,
                          std::vector<GroupDirEntry> d, bool is_dir,
                          std::shared_ptr<Memory> m)
    : address(a), version(v), charge(n), directory(is_dir), page(std::move(p)),
      dir(std::move(d)), memory(std::move(m)) {
  allocation_estimate = sizeof(Value) +
                        page.entries.capacity() * sizeof(UpperEntry) +
                        dir.capacity() * sizeof(GroupDirEntry);
  if (page.high)
    allocation_estimate += page.high->capacity() + 1;
  for (auto &e : page.entries)
    if (e.pivot)
      allocation_estimate += e.pivot->capacity() + 1;
  uint64_t current =
      memory->allocated.fetch_add(allocation_estimate) + allocation_estimate;
  auto peak = memory->peak.load();
  while (peak < current && !memory->peak.compare_exchange_weak(peak, current)) {
  }
  memory->objects.fetch_add(1);
}
SharedCache::Value::~Value() {
  memory->allocated.fetch_sub(allocation_estimate);
  memory->objects.fetch_sub(1);
}
SharedCache::SharedCache(uint64_t b, uint32_t p, bool u, bool d,
                         const TestHooks *hooks, UpperAdmissionPolicy policy)
    : budget_(b), upper_bytes_(p), upper_on_(u && b), dir_on_(d && b),
      upper_admission_policy_(policy), test_hooks_(hooks), memory_(std::make_shared<Memory>()),
      ranges_(Compare{}, &allocator_, 21) {}
SharedCache::~SharedCache() {
  clear_quiescent();
  for (auto *n : nodes_)
    n->~Entry();
}
SharedCache::RangeView SharedCache::Compare::view(const Range &r) {
  return {r.low ? std::optional<std::string_view>(*r.low) : std::nullopt,
          r.high ? std::optional<std::string_view>(*r.high) : std::nullopt,
          r.level, r.address};
}
int SharedCache::Compare::cmp(const RangeView &a, const RangeView &b) {
  auto compare = [](auto x, auto y, bool high) {
    if (!x && !y)
      return 0;
    if (!x)
      return high ? 1 : -1;
    if (!y)
      return high ? -1 : 1;
    return x->compare(*y);
  };
  int c = compare(a.high, b.high, true);
  if (c)
    return c;
  c = compare(a.low, b.low, false);
  if (c)
    return -c;
  if (a.level != b.level)
    return a.level < b.level ? -1 : 1;
  return a.address == b.address ? 0 : (a.address < b.address ? -1 : 1);
}
SharedCache::Entry *SharedCache::range_entry(const Range &r) {
  std::lock_guard lock(range_insert_);
  List::Iterator it(&ranges_);
  it.SeekDecoded(Compare::view(r));
  if (it.Valid() &&
      Compare::cmp(Compare::decode_key(it.key()), Compare::view(r)) == 0)
    return reinterpret_cast<Entry *>(const_cast<char *>(it.key()));
  char *p = ranges_.AllocateKey(sizeof(Entry));
  require(p, "range allocation failed");
  auto *e = new (p) Entry(r);
  require(ranges_.InsertConcurrently(p), "range insertion race");
  {
    std::lock_guard g(nodes_mutex_);
    nodes_.push_back(e);
  }
  return e;
}
SharedCache::Handle SharedCache::upper(std::string_view key, UpperProbe *probe) {
  if (probe)
    *probe = {1, 0, 0};
  ++upper_lookups_;
  if (!upper_on_)
    return {};
  List::Iterator it(&ranges_);
  it.SeekDecoded(RangeView{key, key, 0, 0});
  uint32_t visited = 0;
  while (it.Valid()) {
    // A cache hint is optional. Bound forward candidate inspection only;
    // Seek retains its normal skip-list lookup. Exhaustion returns a miss,
    // never a nearby owner, and leaves all snapshots/history unchanged.
    if (visited == kUpperCandidateBudget) {
      if (probe) {
        probe->candidates = visited;
        probe->cap_fallbacks = 1;
      }
      return {};
    }
    ++visited;
    auto *e = reinterpret_cast<Entry *>(const_cast<char *>(it.key()));
    auto v = e->payload.load();
    if (v && v->version == e->highest_version.load() && !v->directory &&
        !v->page.entries.empty() &&
        at_or_after(key, v->page.entries.front().pivot) &&
        below(key, v->page.high)) {
      ++e->hits;
      ++upper_hits_;
      if (probe)
        probe->candidates = visited;
      return {e, std::move(v)};
    }
    it.Next();
  }
  if (probe)
    probe->candidates = visited;
  return {};
}
SharedCache::Handle SharedCache::directory(r_addr a, uint32_t gen) {
  ++dir_lookups_;
  if (!dir_on_)
    return {};
  Key k{addr_raw(a), gen, true};
  auto &s = shards_[KeyHash{}(k) % shards_.size()];
  Entry *e = nullptr;
  {
    std::lock_guard l(s.mutex);
    auto it = s.entries.find(k);
    if (it != s.entries.end())
      e = it->second;
  }
  if (e) {
    auto v = e->payload.load();
    if (v) {
      ++e->hits;
      ++dir_hits_;
      return {e, std::move(v)};
    }
  }
  return {};
}
SharedCache::Composition SharedCache::snapshot_composition_quiescent() const {
  Composition out;
  std::lock_guard lock(nodes_mutex_);
  for (auto *entry : nodes_) {
    auto value = entry->payload.load();
    if (!value)
      continue;
    require(!value->directory, "Upper node contains Directory payload");
    auto &level = out.upper[value->page.level];
    ++level.pages;
    level.charge += value->charge;
    level.entries += value->page.entries.size();
    level.eligible_pages += !value->page.entries.empty() &&
                            value->version == entry->highest_version.load();
    out.total_charge += value->charge;
  }
  for (const auto &entry : dir_nodes_) {
    auto value = entry->payload.load();
    if (!value)
      continue;
    require(value->directory, "Directory node contains Upper payload");
    ++out.directory_pages;
    out.directory_entries += value->dir.size();
    out.directory_charge += value->charge;
    out.total_charge += value->charge;
  }
  require(out.total_charge == live_.load(), "quiescent cache charge mismatch");
  return out;
}
SharedCache::ShardDistribution
SharedCache::snapshot_shard_distribution_quiescent() const {
  ShardDistribution result{};
  for (size_t shard = 0; shard < shards_.size(); ++shard) {
    const auto &source = shards_[shard];
    std::lock_guard lock(source.mutex);
    result[shard].upper_observations = source.upper_observations.size();
    result[shard].directory_identities = source.entries.size();
  }
  return result;
}
void SharedCache::pool_add(Entry *e) {
  std::lock_guard l(pool_mutex_);
  if (e->pool_slot != SIZE_MAX)
    return;
  size_t s;
  if (free_slots_.empty()) {
    s = pool_.size();
    pool_.push_back(e);
  } else {
    s = free_slots_.back();
    free_slots_.pop_back();
    pool_[s] = e;
  }
  e->pool_slot = s;
}
void SharedCache::pool_remove(Entry *e) {
  std::lock_guard l(pool_mutex_);
  if (e->pool_slot == SIZE_MAX)
    return;
  size_t s = e->pool_slot;
  require(s < pool_.size() && pool_[s] == e, "candidate membership");
  pool_[s] = nullptr;
  free_slots_.push_back(s);
  e->pool_slot = SIZE_MAX;
}
bool SharedCache::drop_locked(Entry &e, const Ptr &expected, bool eviction) {
  auto v = e.payload.load();
  if (!v || (expected && v.get() != expected.get()))
    return false;
  e.payload.store(nullptr);
  live_.fetch_sub(v->charge);
  live_allocation_.fetch_sub(v->allocation_estimate);
  pool_remove(&e);
  if (eviction)
    ++evictions_;
  else
    ++invalidations_;
  return true;
}
bool SharedCache::evict(Entry *exclude) {
  static thread_local uint64_t rng = 0x124ace789eadbeefULL;
  Entry *first = nullptr;
  Entry *second = nullptr;
  {
    std::lock_guard l(pool_mutex_);
    if (pool_.empty())
      return false;
    for (size_t i = 0; i < 64 && !second; ++i) {
      rng ^= rng << 13;
      rng ^= rng >> 7;
      rng ^= rng << 17;
      auto *e = pool_[rng % pool_.size()];
      if (!e || e == exclude)
        continue;
      if (!first)
        first = e;
      else if (e != first)
        second = e;
    }
  }
  if (!first)
    return false;
  auto *victim =
      second && second->hits.load() < first->hits.load() ? second : first;
  std::unique_lock l(victim->mutation, std::try_to_lock);
  if (!l.owns_lock())
    return false;
  return drop_locked(*victim, {}, true);
}
bool SharedCache::publish(Entry *e, Ptr v, bool *installed) {
  if (installed)
    *installed = false;
  std::unique_lock l(e->mutation, std::try_to_lock);
  if (!l.owns_lock()) {
    ++bypass_;
    return false;
  }
  if (e->highest_version.load() > v->version) {
    ++stale_;
    return false;
  }
  auto old = e->payload.load();
  if (old && old->version >= v->version) {
    if (old->version > v->version)
      ++stale_;
    return old->version == v->version;
  }
  if (v->charge > budget_) {
    ++bypass_;
    return false;
  }
  uint64_t prior = old ? old->charge : 0,
           extra = v->charge > prior ? v->charge - prior : 0;
  if (extra) {
    bool reserved = false;
    for (size_t tries = 0; tries < 128; ++tries) {
      uint64_t used = live_.load();
      if (used <= budget_ - extra &&
          live_.compare_exchange_weak(used, used + extra)) {
        reserved = true;
        break;
      }
      if (used > budget_ - extra && !evict(e))
        break;
    }
    if (!reserved) {
      ++bypass_;
      return false;
    }
  }
  live_allocation_.fetch_add(v->allocation_estimate);
  if (old)
    live_allocation_.fetch_sub(old->allocation_estimate);
  e->payload.store(v);
  e->highest_version.store(v->version);
  if (prior > v->charge)
    live_.fetch_sub(prior - v->charge);
  if (!old)
    e->hits.store(0);
  pool_add(e);
  ++fills_;
  if (installed)
    *installed = true;
  return true;
}
void SharedCache::fill_upper(r_addr a, const UpperImage &page) {
  // Immutable per fresh cache instance. A filtered terminal never creates an
  // observation/range/snapshot. A root promoted to level>0 can then be admitted
  // normally; lookup and authoritative page validation are unchanged.
  if (!upper_on_ || (upper_admission_policy_ == UpperAdmissionPolicy::InternalOnly &&
                     page.level == 0))
    return;
  Key k{addr_raw(a), 0, false};
  auto &shard = shards_[KeyHash{}(k) % shards_.size()];
  Handle superseded;
  {
    std::lock_guard l(shard.mutex);
    auto &observation = shard.upper_observations[k.addr];
    if (observation.known && observation.version > page.version_lock) {
      ++stale_;
      return;
    }
    if (observation.known && observation.version == page.version_lock)
      require(observation.empty == page.entries.empty(),
              "same Upper version has conflicting empty state");
    observation.known = true;
    observation.version = page.version_lock;
    observation.empty = page.entries.empty();
    if (observation.entry) {
      auto previous = observation.entry->payload.load();
      if (previous && previous->version == page.version_lock &&
          !observation.empty)
        return; // identical remote version already resident
      if (previous && previous->version < page.version_lock) {
        // Capture the OLD identity now, while the address observation is
        // serialized. Never reload previous->payload after releasing this lock.
        superseded = Handle(observation.entry, previous);
      }
      // Make an older searchable range ineligible immediately, even if the
      // new payload cannot be admitted or physical cleanup is delayed.
      auto highest = observation.entry->highest_version.load();
      while (highest < page.version_lock &&
             !observation.entry->highest_version.compare_exchange_weak(
                 highest, page.version_lock)) {
      }
    }
  }
  bool rejected = test_hooks_ && test_hooks_->reject_upper_admission &&
                  test_hooks_->reject_upper_admission(a, page.version_lock);
  if (rejected)
    ++bypass_;
  if (!page.entries.empty() && !rejected) {
    Range range{page.entries.front().pivot, page.high, page.level, k.addr};
    Entry *entry = range_entry(range);
    Ptr value =
        cdrc::make_rc<Value>(a, page.version_lock, upper_bytes_, page,
                             std::vector<GroupDirEntry>{}, false, memory_);
    std::lock_guard l(shard.mutex);
    auto &observation = shard.upper_observations.at(k.addr);
    if (observation.version != page.version_lock || observation.empty) {
      ++stale_; // a later observation won while allocation was in flight
    } else if (publish(entry, std::move(value))) {
      observation.entry = entry;
    }
  }
  if (test_hooks_ && test_hooks_->before_upper_old_cleanup)
    test_hooks_->before_upper_old_cleanup(a, page.version_lock);
  if (superseded.entry) {
    // A -> B -> A may have published a newer payload into the same Entry.
    // Exact captured identity/version prevents this cleanup from deleting it.
    invalidate(superseded);
  }
}
bool SharedCache::fill_directory(r_addr a, uint32_t gen,
                                 const std::vector<GroupDirEntry> &dir) {
  if (!dir_on_)
    return false;
  Key k{addr_raw(a), gen, true};
  auto &shard = shards_[KeyHash{}(k) % shards_.size()];
  Entry *e;
  {
    std::lock_guard l(shard.mutex);
    auto &slot = shard.entries[k];
    if (!slot) {
      auto entry = std::make_unique<Entry>(Range{});
      slot = entry.get();
      std::lock_guard n(nodes_mutex_);
      dir_nodes_.push_back(std::move(entry));
    }
    e = slot;
  }
  Ptr v = cdrc::make_rc<Value>(a, gen, dir.size() * 6, UpperImage{}, dir, true,
                               memory_);
  bool installed = false;
  (void)publish(e, std::move(v), &installed);
  return installed;
}
bool SharedCache::invalidate(const Handle &h) {
  if (!h.entry)
    return false;
  std::lock_guard l(h.entry->mutation);
  auto current = h.entry->payload.load();
  if (!current || current->version != h.observed_version)
    return false;
  if (h.value && current.get() != h.value.get())
    return false;
  return drop_locked(*h.entry, current, false);
}
void SharedCache::clear_quiescent() {
  std::lock_guard n(nodes_mutex_);
  for (auto *e : nodes_) {
    std::lock_guard l(e->mutation);
    drop_locked(*e, {}, false);
  }
  for (auto &e : dir_nodes_) {
    std::lock_guard l(e->mutation);
    drop_locked(*e, {}, false);
  }
}
SharedCache::Counters SharedCache::counters() const {
  Counters c;
  c.upper_lookups = upper_lookups_;
  c.upper_hits = upper_hits_;
  c.dir_lookups = dir_lookups_;
  c.dir_hits = dir_hits_;
  c.fills = fills_;
  c.evictions = evictions_;
  c.stale_rejects = stale_;
  c.invalidations = invalidations_;
  c.bypass = bypass_;
  c.live_bytes = live_;
  c.snapshot_allocation_estimate = memory_->allocated;
  c.snapshot_peak_estimate = memory_->peak;
  c.live_snapshot_allocation_estimate = live_allocation_;
  c.retired_or_unpublished_estimate =
      c.snapshot_allocation_estimate > c.live_snapshot_allocation_estimate
          ? c.snapshot_allocation_estimate - c.live_snapshot_allocation_estimate
          : 0;
  {
    std::lock_guard n(nodes_mutex_);
    c.range_nodes = nodes_.size();
    c.hash_nodes = dir_nodes_.size();
    c.structure_bytes_estimate =
        allocator_.allocated_bytes() + dir_nodes_.size() * sizeof(Entry) +
        (nodes_.capacity() + dir_nodes_.capacity()) * sizeof(void *);
    for (auto *e : nodes_) {
      if (e->range.low)
        c.structure_bytes_estimate += e->range.low->capacity() + 1;
      if (e->range.high)
        c.structure_bytes_estimate += e->range.high->capacity() + 1;
    }
  }
  // Count buckets and estimate node/control overhead separately from payload.
  // Do not claim that the standard allocator or CDRC control-block overhead is
  // exact.
  for (auto &s : shards_) {
    std::lock_guard l(s.mutex);
    c.structure_bytes_estimate +=
        s.entries.bucket_count() * sizeof(void *) +
        s.entries.size() *
            (sizeof(std::pair<const Key, Entry *>) + 3 * sizeof(void *));
    c.hash_nodes += s.upper_observations.size();
    c.structure_bytes_estimate +=
        s.upper_observations.bucket_count() * sizeof(void *) +
        s.upper_observations.size() *
            (sizeof(std::pair<const uint64_t, UpperObservation>) +
             3 * sizeof(void *));
  }
  {
    std::lock_guard p(pool_mutex_);
    c.structure_bytes_estimate += pool_.capacity() * sizeof(void *) +
                                  free_slots_.capacity() * sizeof(size_t);
  }
  return c;
}
} // namespace index_bench::tree_group
