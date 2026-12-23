#include "extent/tree_extent_cache.h"
#include <algorithm>
#include <chrono>

namespace index_bench::tree_extent {
namespace {
using DiagnosticClock = std::chrono::steady_clock;
uint64_t elapsed_ns(DiagnosticClock::time_point begin) {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(DiagnosticClock::now() - begin)
      .count();
}
} // namespace
SharedCache::Value::Value(r_addr a, uint64_t v, uint64_t n, UpperImage p, ExtentIndex d, Kind k,
                          std::shared_ptr<Memory> m)
    : address(a), version(v), charge(n), kind(k), page(std::move(p)), extent(std::move(d)),
      memory(std::move(m)) {
  max_ref_version.store(version);
  if (kind == Kind::UpperTerminal) {
    refs = std::make_unique<TerminalRefSlot[]>(page.entries.size());
    for (size_t i = 0; i < page.entries.size(); ++i)
      refs[i].initialize(page.entries[i].ref, version);
  }
  allocation_estimate = sizeof(Value) + (refs ? page.entries.size() * sizeof(TerminalRefSlot) : 0) +
                        page.entries.capacity() * sizeof(UpperEntry) +
                        extent.groups.capacity() * sizeof(LocalGroup);
  if (page.high)
    allocation_estimate += page.high->capacity() + 1;
  for (auto &e : page.entries)
    if (e.pivot)
      allocation_estimate += e.pivot->capacity() + 1;
  if (extent.low)
    allocation_estimate += extent.low->capacity() + 1;
  if (extent.high)
    allocation_estimate += extent.high->capacity() + 1;
  for (auto &g : extent.groups)
    if (g.pivot)
      allocation_estimate += g.pivot->capacity() + 1;
  memory_slot = cache_worker_slot();
  auto &account = memory->slots[memory_slot];
  auto idx = size_t(kind);
  auto current = account.allocated.fetch_add(allocation_estimate, std::memory_order_relaxed) +
                 allocation_estimate;
  auto peak = account.peak.load(std::memory_order_relaxed);
  while (peak < current &&
         !account.peak.compare_exchange_weak(peak, current, std::memory_order_relaxed)) {
  }
  account.by_kind[idx].fetch_add(allocation_estimate, std::memory_order_relaxed);
  account.objects.fetch_add(1, std::memory_order_relaxed);
}
SharedCache::Value::~Value() {
  auto &account = memory->slots[memory_slot];
  account.allocated.fetch_sub(allocation_estimate, std::memory_order_relaxed);
  account.by_kind[size_t(kind)].fetch_sub(allocation_estimate, std::memory_order_relaxed);
  account.objects.fetch_sub(1, std::memory_order_relaxed);
}
SharedCache::SharedCache(uint64_t ub, uint64_t db, uint32_t page, bool u, bool d,
                         const TestHooks *hooks, UpperAdmissionPolicy, bool bounded_directory)
    : upper_budget_(ub), dir_budget_(db), upper_bytes_(page), upper_on_(u && ub), dir_on_(d && db),
      bounded_dir_(bounded_directory), test_hooks_(hooks), memory_(std::make_shared<Memory>()),
      ranges_(Compare{}, &allocator_, 21) {}
SharedCache::~SharedCache() {
  clear_quiescent();
  for (auto *n : nodes_)
    n->~Entry();
}
SharedCache::RangeView SharedCache::Compare::view(const Range &r) {
  return {r.low ? std::optional<std::string_view>(*r.low) : std::nullopt,
          r.high ? std::optional<std::string_view>(*r.high) : std::nullopt, r.level, r.address,
          false};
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
  if (a.after_equal_high != b.after_equal_high)
    return a.after_equal_high ? 1 : -1;
  c = compare(a.low, b.low, false);
  if (c)
    return -c;
  if (a.level != b.level)
    return a.level < b.level ? -1 : 1; // terminal before internal
  return a.address == b.address ? 0 : (a.address < b.address ? -1 : 1);
}
SharedCache::Entry *SharedCache::range_entry(const Range &r, Kind kind) {
  require(kind != Kind::Directory, "Directory cannot create a range node");
  std::lock_guard lock(range_insert_);
  List::Iterator it(&ranges_);
  it.SeekDecoded(Compare::view(r));
  if (it.Valid() && Compare::cmp(Compare::decode_key(it.key()), Compare::view(r)) == 0)
    return reinterpret_cast<Entry *>(const_cast<char *>(it.key()));
  char *p = ranges_.AllocateKey(sizeof(Entry));
  require(p, "range allocation");
  auto *e = new (p) Entry(r, kind);
  require(ranges_.InsertConcurrently(p), "range insertion race");
  {
    std::lock_guard n(nodes_mutex_);
    nodes_.push_back(e);
  }
  return e;
}
SharedCache::Handle SharedCache::upper(std::string_view key, UpperProbe *probe) {
  const bool measure =
      dmindex::perf::EnablePerf && perf_time_enabled_ && probe && probe->measure_time;
  const auto begin = measure ? DiagnosticClock::now() : DiagnosticClock::time_point{};
  if (probe) {
    *probe = {};
    probe->measure_time = measure;
    probe->calls = 1;
  }
  auto finish = [&](Handle result, RangeMissReason reason) {
    if (probe) {
      probe->miss_reason = reason;
      if (measure)
        probe->lookup_ns = elapsed_ns(begin);
    }
    return result;
  };
  ++upper_lookups_;
  if (!upper_on_)
    return finish({}, RangeMissReason::NoEntry);
  List::Iterator it(&ranges_);
  Compare::seek_counter = probe ? &probe->seek_comparisons : nullptr;
  it.SeekDecoded(RangeView{std::nullopt, key, 0, 0, true});
  Compare::seek_counter = nullptr;
  uint32_t visited = 0;
  while (it.Valid()) {
    if (visited == kUpperCandidateBudget) {
      if (probe) {
        probe->candidates = visited;
        probe->cap_fallbacks = 1;
      }
      return finish({}, RangeMissReason::CandidateLimit);
    }
    ++visited;
    auto *e = reinterpret_cast<Entry *>(const_cast<char *>(it.key()));
    auto v = e->payload.load();
    const bool valid = v && !v->directory() && v->cache_version() == e->highest_version.load() &&
                       !v->page.entries.empty();
    const bool in_range =
        valid && at_or_after(key, v->page.entries.front().pivot) && below(key, v->page.high);
    if (in_range) {
      ++e->hits;
      ++upper_hits_;
      if (v->kind == Kind::UpperInternal)
        ++internal_hits_;
      else
        ++terminal_hits_;
      if (probe)
        probe->candidates = visited;
      return finish({e, std::move(v)}, RangeMissReason::None);
    }
    if (probe)
      valid ? ++probe->range_rejected_candidates : ++probe->invalid_candidates;
    it.Next();
  }
  if (probe)
    probe->candidates = visited;
  return finish({}, visited ? RangeMissReason::RejectedCandidate : RangeMissReason::NoEntry);
}
SharedCache::Handle SharedCache::page_by_address(r_addr a, std::string_view key, int expected_level,
                                                 bool *rejected, LookupProbe *probe) {
  const bool measure =
      dmindex::perf::EnablePerf && perf_time_enabled_ && probe && probe->measure_time;
  const auto begin = measure ? DiagnosticClock::now() : DiagnosticClock::time_point{};
  auto finish = [&](Handle result) {
    if (probe && measure)
      probe->lookup_ns = elapsed_ns(begin);
    return result;
  };
  if (rejected)
    *rejected = false;
  if (!upper_on_)
    return finish({});
  auto &s = upper_shards_[KeyHash{}({addr_raw(a)}) % upper_shards_.size()];
  Entry *e = nullptr;
  uint64_t observed = 0;
  {
    std::shared_lock lock(s.mutex);
    auto it = s.upper_observations.find(addr_raw(a));
    if (it == s.upper_observations.end() || !it->second.known || it->second.empty ||
        !it->second.entry)
      return finish({});
    e = it->second.entry;
    observed = it->second.version;
  }
  auto v = e->payload.load();
  if (!v)
    return finish({});
  if (v->directory() || v->address != a || v->cache_version() != observed ||
      v->cache_version() != e->highest_version.load() || v->page.entries.empty() ||
      (expected_level >= 0 && v->page.level != expected_level) ||
      !at_or_after(key, v->page.entries.front().pivot) || !below(key, v->page.high)) {
    if (rejected)
      *rejected = true;
    return finish({});
  }
  ++e->hits;
  return finish({e, std::move(v)});
}
SharedCache::Handle SharedCache::directory(r_addr a, uint32_t gen, LookupProbe *probe) {
  const bool measure =
      dmindex::perf::EnablePerf && perf_time_enabled_ && probe && probe->measure_time;
  const auto begin = measure ? DiagnosticClock::now() : DiagnosticClock::time_point{};
  auto finish = [&](Handle result) {
    if (probe && measure)
      probe->lookup_ns = elapsed_ns(begin);
    return result;
  };
  ++dir_lookups_;
  if (!dir_on_)
    return finish({});
  if (bounded_dir_)
    return finish(bounded_lookup(a, gen));
  auto &s = directory_shards_[KeyHash{}({addr_raw(a)}) % directory_shards_.size()];
  Entry *e = nullptr;
  {
    std::shared_lock lock(s.mutex);
    auto it = s.directories.find({addr_raw(a)});
    if (it != s.directories.end())
      e = it->second;
  }
  if (!e)
    return finish({});
  auto v = e->payload.load();
  if (v && v->directory() && (!gen || v->version == gen)) {
    ++dir_hits_;
    return finish({e, std::move(v)});
  }
  return finish({});
}
void SharedCache::pool_add(Entry *e) {
  std::lock_guard lock(pool_mutex_);
  if (e->pool_slot != SIZE_MAX)
    return;
  auto &p = pools_[pool_kind(e->kind)];
  e->pool_slot = p.size();
  try {
    p.push_back(e);
  } catch (...) {
    e->pool_slot = SIZE_MAX;
    throw;
  }
}
void SharedCache::pool_remove(Entry *e) {
  std::lock_guard lock(pool_mutex_);
  if (e->pool_slot == SIZE_MAX)
    return;
  auto &p = pools_[pool_kind(e->kind)];
  auto s = e->pool_slot;
  require(s < p.size() && p[s] == e, "pool membership");
  auto *last = p.back();
  p[s] = last;
  last->pool_slot = s;
  p.pop_back();
  e->pool_slot = SIZE_MAX;
}
bool SharedCache::drop_locked(Entry &e, const Ptr &expected, bool eviction) {
  auto v = e.payload.load();
  if (!v || (expected && v.get() != expected.get()))
    return false;
  e.payload.store(nullptr);
  (v->directory() ? dir_live_ : upper_live_).fetch_sub(v->charge);
  live_allocation_.fetch_sub(v->allocation_estimate);
  pool_remove(&e);
  if (eviction) {
    ++evictions_;
    if (v->kind == Kind::Directory)
      ++directory_evictions_;
    else if (v->kind == Kind::UpperTerminal)
      ++terminal_evictions_;
    else
      ++internal_evictions_;
  } else
    ++invalidations_;
  return true;
}
void SharedCache::cleanup_superseded(const Handle &h) {
  if (!h.entry)
    return;
  std::unique_lock lock(h.entry->mutation, std::try_to_lock);
  if (!lock.owns_lock())
    return; // highest_version already makes it unsearchable
  auto cur = h.entry->payload.load();
  if (!cur || cur->cache_version() != h.observed_version || (h.value && cur.get() != h.value.get()))
    return;
  (void)drop_locked(*h.entry, cur, false);
}
bool SharedCache::evict(Entry *exclude, Admission a, CacheEffects *effects) {
  size_t kind;
  if (a == Admission::DirectoryOpportunistic)
    return false;
  if (a == Admission::DirectoryDemand)
    kind = size_t(Kind::Directory);
  else if (a == Admission::UpperTerminal)
    kind = size_t(Kind::UpperTerminal);
  else {
    std::lock_guard lock(pool_mutex_);
    kind = !pools_[size_t(Kind::UpperTerminal)].empty() ? size_t(Kind::UpperTerminal)
                                                        : size_t(Kind::UpperInternal);
  }
  static thread_local uint64_t rng = 0x124ace789eadbeefULL;
  Entry *first = nullptr, *second = nullptr;
  {
    std::lock_guard lock(pool_mutex_);
    auto &p = pools_[kind];
    if (p.empty())
      return false;
    for (size_t i = 0; i < 64 && !second; ++i) {
      rng ^= rng << 13;
      rng ^= rng >> 7;
      rng ^= rng << 17;
      auto *e = p[rng % p.size()];
      if (e == exclude)
        continue;
      if (!first)
        first = e;
      else if (e != first)
        second = e;
    }
  }
  if (!first)
    return false;
  auto *victim = second && second->hits.load() < first->hits.load() ? second : first;
  std::unique_lock lock(victim->mutation, std::try_to_lock);
  if (!lock.owns_lock())
    return false;
  if (!drop_locked(*victim, {}, true))
    return false;
  if (effects) {
    if (kind == size_t(Kind::Directory))
      ++effects->directory_victims;
    else if (kind == size_t(Kind::UpperTerminal))
      ++effects->terminal_victims;
    else
      ++effects->internal_victims;
  }
  return true;
}
bool SharedCache::reserve_charge(uint64_t n, Admission a, Entry *exclude, CacheEffects *effects) {
  bool upper = a == Admission::UpperInternal || a == Admission::UpperTerminal;
  auto &live = upper ? upper_live_ : dir_live_;
  uint64_t budget = upper ? upper_budget_ : dir_budget_;
  if (n > budget)
    return false;
  for (size_t tries = 0; tries < 128; ++tries) {
    uint64_t used = live.load();
    if (used <= budget - n) {
      if (live.compare_exchange_weak(used, used + n))
        return true;
      continue;
    }
    if (!evict(exclude, a, effects))
      return false;
  }
  return false;
}
bool SharedCache::publish(Entry *e, Ptr v, bool *installed, Admission a, CacheEffects *effects,
                          BudgetHold *prepaid) {
  if (installed)
    *installed = false;
  require(e->kind == v->kind, "kind crossing");
  std::unique_lock lock(e->mutation, std::try_to_lock);
  if (!lock.owns_lock()) {
    ++bypass_;
    return false;
  }
  if (e->highest_version.load() > v->version) {
    ++stale_;
    return false;
  }
  auto old = e->payload.load();
  if (old && old->cache_version() > v->version)
    return false;
  if (old && old->version > v->version)
    return false;
  if (old && old->version == v->version && old->refs_valid())
    return true;
  uint64_t prior = old ? old->charge : 0,
           extra = prepaid ? 0 : (v->charge > prior ? v->charge - prior : 0);
  if (prepaid)
    require(prepaid->bytes == v->charge, "prepaid charge");
  if (!prepaid && !reserve_charge(extra, a, e, effects)) {
    ++bypass_;
    return false;
  }
  BudgetHold hold(this, extra, v->kind != Kind::Directory);
  pool_add(e);
  e->payload.store(v);
  auto high = e->highest_version.load();
  while (high < v->version && !e->highest_version.compare_exchange_weak(high, v->version)) {
  }
  live_allocation_.fetch_add(v->allocation_estimate);
  if (old)
    live_allocation_.fetch_sub(old->allocation_estimate);
  auto &live = v->directory() ? dir_live_ : upper_live_;
  if (prepaid) {
    prepaid->commit();
    if (prior)
      live.fetch_sub(prior);
  } else {
    hold.commit();
    if (prior > v->charge)
      live.fetch_sub(prior - v->charge);
  }
  if (!old)
    e->hits.store((a == Admission::DirectoryDemand) ? 1 : 0);
  ++fills_;
  if (v->kind == Kind::Directory)
    ++directory_fills_;
  else if (v->kind == Kind::UpperTerminal)
    ++terminal_fills_;
  else
    ++internal_fills_;
  if (installed)
    *installed = true;
  return true;
}
void SharedCache::fill_upper(r_addr a, const UpperImage &page, CacheEffects *effects) {
  if (!upper_on_)
    return;
  if (effects)
    ++effects->attempts;
  const auto kind = page.level ? Kind::UpperInternal : Kind::UpperTerminal;
  const auto admission = page.level ? Admission::UpperInternal : Admission::UpperTerminal;
  auto &shard = upper_shards_[KeyHash{}({addr_raw(a)}) % upper_shards_.size()];
  Entry *observed = nullptr;
  const bool rejected = test_hooks_ && test_hooks_->reject_upper_admission &&
                        test_hooks_->reject_upper_admission(a, page.version_lock);
  {
    std::unique_lock lock(shard.mutex);
    auto &o = shard.upper_observations[addr_raw(a)];
    if (o.known && o.version > page.version_lock) {
      ++stale_;
      if (effects)
        ++effects->rejected;
      return;
    }
    if (o.known && o.version == page.version_lock)
      require(o.empty == page.entries.empty(), "same version empty mismatch");
    observed = o.entry;
    o.known = true;
    o.version = page.version_lock;
    o.empty = page.entries.empty();
    if (observed) {
      auto high = observed->highest_version.load();
      while (high < page.version_lock &&
             !observed->highest_version.compare_exchange_weak(high, page.version_lock)) {
      }
    }
  }
  // No payload loads, allocation, range insertion, pool work or reclamation
  // while holding the address-index lock.
  Handle superseded;
  auto previous = observed ? observed->payload.load() : Ptr{};
  if (previous && previous->cache_version() > page.version_lock) {
    ++stale_;
    if (effects)
      ++effects->rejected;
    return;
  }
  if (previous && previous->version == page.version_lock && previous->refs_valid() &&
      !page.entries.empty() && !rejected) {
    if (effects)
      ++effects->deduplicated;
    return;
  }
  if (previous)
    superseded = {observed, previous};
  bool installed = false, ok = false;
  Entry *entry = nullptr;
  if (!page.entries.empty() && !rejected) {
    Ptr value = cdrc::make_rc<Value>(a, page.version_lock, upper_bytes_, page, ExtentIndex{}, kind,
                                     memory_);
    Range range{page.entries.front().pivot, page.high, page.level, addr_raw(a)};
    const bool same = observed && observed->kind == kind &&
                      Compare::cmp(Compare::view(observed->range), Compare::view(range)) == 0;
    std::optional<BudgetHold> prepaid;
    if (same || reserve_charge(value->charge, admission, nullptr, effects)) {
      if (!same)
        prepaid.emplace(this, value->charge, true);
      entry = same ? observed : range_entry(range, kind);
      ok = publish(entry, value, &installed, admission, effects, prepaid ? &*prepaid : nullptr);
      {
        std::unique_lock lock(shard.mutex);
        auto &o = shard.upper_observations[addr_raw(a)];
        if (o.version == page.version_lock && !o.empty) {
          if (ok)
            o.entry = entry;
        } else {
          const auto newer = o.version;
          auto high = entry->highest_version.load();
          while (high < newer && !entry->highest_version.compare_exchange_weak(high, newer)) {
          }
          ok = false;
        }
      }
      if (!ok)
        cleanup_superseded({entry, value}); // compare pointer/version, outside index
    }
  } else if (rejected)
    ++bypass_;
  if (effects) {
    if (ok) {
      if (installed)
        ++effects->admitted;
      else
        ++effects->deduplicated;
    } else
      ++effects->rejected;
  }
  if (test_hooks_ && test_hooks_->before_upper_old_cleanup)
    test_hooks_->before_upper_old_cleanup(a, page.version_lock);
  if (superseded.entry)
    cleanup_superseded(superseded);
}
std::optional<ExtentRef> SharedCache::terminal_ref(Handle &h, size_t index) {
  if (!h.value || !h.value->refs || index >= h.value->page.entries.size())
    return std::nullopt;
  TerminalRefSlot::Snapshot snapshot;
  if (!h.value->refs[index].read(snapshot))
    return std::nullopt;
  h.ref_index = index;
  h.ref_snapshot = snapshot;
  return snapshot.ref;
}
bool SharedCache::update_terminal_ref(r_addr a, uint64_t version, const Bound &pivot,
                                      ExtentRef expected, ExtentRef desired) {
  struct Outcome {
    std::atomic<uint64_t> &miss;
    bool counted = false;
    ~Outcome() {
      if (!counted)
        ++miss;
    }
  } outcome{terminal_ref_skipped_};
  if (!upper_on_)
    return false;
  auto &shard = upper_shards_[KeyHash{}({addr_raw(a)}) % upper_shards_.size()];
  Entry *entry = nullptr;
  {
    std::shared_lock lock(shard.mutex);
    auto it = shard.upper_observations.find(addr_raw(a));
    if (it == shard.upper_observations.end() || it->second.empty || it->second.version > version)
      return false;
    entry = it->second.entry;
  }
  if (!entry)
    return false;
  auto value = entry->payload.load();
  if (!value || !value->refs)
    return false;
  bool ok = false;
  {
    std::unique_lock lock(entry->mutation, std::try_to_lock);
    if (!lock.owns_lock() || entry->highest_version.load() > version)
      return false;
    auto current = entry->payload.load();
    if (current.get() != value.get())
      return false;
    auto it =
        std::lower_bound(value->page.entries.begin(), value->page.entries.end(), pivot,
                         [](const UpperEntry &e, const Bound &p) { return less(e.pivot, p); });
    if (it == value->page.entries.end() || it->pivot != pivot)
      return false;
    ok = value->refs[it - value->page.entries.begin()].update(version, expected, desired);
    auto max = value->max_ref_version.load();
    while (max < version && !value->max_ref_version.compare_exchange_weak(max, version)) {
    }
    auto high = entry->highest_version.load();
    while (high < version && !entry->highest_version.compare_exchange_weak(high, version)) {
    }
  }
  {
    std::unique_lock lock(shard.mutex);
    auto &o = shard.upper_observations[addr_raw(a)];
    if (o.entry == entry && o.version <= version) {
      o.version = version;
      o.empty = false;
    } else {
      auto high = entry->highest_version.load();
      while (high < o.version && !entry->highest_version.compare_exchange_weak(high, o.version)) {
      }
      ok = false;
    }
  }
  if (ok) {
    ++terminal_ref_updates_;
    outcome.counted = true;
  }
  return ok;
}
SharedCache::Handle SharedCache::make_directory_view(ExtentIndex index) {
  require(!index.groups.empty() && index.ref.generation, "Directory view");
  auto n = sizeof(ExtentRef) + index.ref.index_bytes();
  return {nullptr, cdrc::make_rc<Value>(index.ref.extent_addr, index.ref.generation, n,
                                        UpperImage{}, std::move(index), Kind::Directory, memory_)};
}
void SharedCache::heat_if_current(const Handle &h, CacheEffects *effects) {
  if (!h.entry || !h.value)
    return;
  std::unique_lock lock(h.entry->mutation, std::try_to_lock);
  if (!lock.owns_lock())
    return;
  auto cur = h.entry->payload.load();
  if (!cur || cur.get() != h.value.get() || cur->version != h.observed_version ||
      cur->version != h.entry->highest_version.load())
    return;
  ++h.entry->hits;
  if (effects)
    ++effects->demand_heats;
}
SharedCache::Handle SharedCache::use_directory(Handle view, DirectoryUse use,
                                               CacheEffects *effects) {
  require(view && view.value->directory(), "use Directory view");
  if (bounded_dir_)
    return bounded_use(std::move(view), use, effects);
  if (view.entry) {
    if (effects)
      ++effects->guard_reuses;
    if (demand(use))
      heat_if_current(view, effects);
    return view;
  }
  if (effects)
    ++effects->attempts;
  auto reject = [&]() {
    if (effects)
      ++effects->rejected;
    ++bypass_;
    return view;
  };
  if (!dir_on_)
    return reject();
  auto key = Key{addr_raw(view.value->address)};
  auto &s = directory_shards_[KeyHash{}(key) % directory_shards_.size()];
  Entry *existing = nullptr;
  {
    std::shared_lock lock(s.mutex);
    auto it = s.directories.find(key);
    if (it != s.directories.end())
      existing = it->second;
  }
  if (existing) {
    auto v = existing->payload.load();
    if (v && v->version == view.value->version) {
      Handle reuse(existing, std::move(v));
      if (effects) {
        ++effects->guard_reuses;
        ++effects->deduplicated;
      }
      if (demand(use))
        heat_if_current(reuse, effects);
      return reuse;
    }
    if (existing->highest_version.load() > view.value->version)
      return reject();
  }
  auto admission = demand(use) ? Admission::DirectoryDemand : Admission::DirectoryOpportunistic;
  if (!reserve_charge(view.value->charge, admission, nullptr, effects))
    return reject();
  BudgetHold hold(this, view.value->charge, false);
  Entry *e = existing;
  if (!e) {
    auto owned = std::make_unique<Entry>(Range{}, Kind::Directory);
    e = owned.get();
    // Own candidate before exposing it; vector growth and duplicate cleanup
    // occur outside the directory index lock. Only emplace remains inside.
    std::lock_guard n(nodes_mutex_);
    dir_nodes_.push_back(std::move(owned));
    bool inserted = false;
    try {
      std::unique_lock lock(s.mutex);
      auto result = s.directories.emplace(key, e);
      inserted = result.second;
      if (!inserted)
        e = result.first->second;
    } catch (...) {
      dir_nodes_.pop_back();
      throw;
    }
    if (!inserted)
      dir_nodes_.pop_back();
  }
  bool installed = false;
  (void)publish(e, view.value, &installed, admission, effects, &hold);
  if (installed) {
    if (effects) {
      ++effects->admitted;
      if (demand(use))
        ++effects->demand_heats;
    }
    return {e, std::move(view.value)};
  }
  auto v = e->payload.load();
  if (v && v->version == view.value->version) {
    Handle reuse(e, std::move(v));
    if (effects) {
      ++effects->guard_reuses;
      ++effects->deduplicated;
    }
    if (demand(use))
      heat_if_current(reuse, effects);
    return reuse;
  }
  return reject();
}
SharedCache::Handle SharedCache::fill_directory(ExtentIndex index, DirectoryUse use,
                                                CacheEffects *effects) {
  return use_directory(make_directory_view(std::move(index)), use, effects);
}
bool SharedCache::invalidate(const Handle &h) {
  if (h.entry_guard)
    return bounded_invalidate(h);
  if (!h.entry)
    return false;
  if (h.ref_index != SIZE_MAX && h.value && h.value->refs &&
      h.ref_index < h.value->page.entries.size()) {
    auto current = h.entry->payload.load();
    return current.get() == h.value.get() && h.value->refs[h.ref_index].invalidate(h.ref_snapshot);
  }
  std::unique_lock lock(h.entry->mutation, std::try_to_lock);
  if (!lock.owns_lock())
    return false;
  auto cur = h.entry->payload.load();
  if (!cur || cur->cache_version() != h.observed_version)
    return false;
  if (h.value && cur.get() != h.value.get())
    return false;
  return drop_locked(*h.entry, cur, false);
}
void SharedCache::clear_quiescent() {
  if (bounded_dir_)
    for (auto &s : directory_shards_) {
      std::unique_lock lock(s.mutex);
      while (!s.owned.empty())
        bounded_drop(s, s.owned.back().get(), false);
      s.directories.rehash(0);
      s.owned.shrink_to_fit();
    }
  std::lock_guard n(nodes_mutex_);
  for (auto *e : nodes_) {
    std::lock_guard lock(e->mutation);
    drop_locked(*e, {}, false);
  }
  for (auto &e : dir_nodes_) {
    std::lock_guard lock(e->mutation);
    drop_locked(*e, {}, false);
  }
}
SharedCache::Composition SharedCache::snapshot_composition_quiescent() const {
  Composition out;
  std::lock_guard n(nodes_mutex_);
  for (auto *e : nodes_) {
    auto v = e->payload.load();
    if (!v)
      continue;
    auto &x = out.upper[v->page.level];
    ++x.pages;
    x.charge += v->charge;
    x.entries += v->page.entries.size();
    x.eligible_pages += v->cache_version() == e->highest_version.load();
    out.total_charge += v->charge;
  }
  for (auto &e : dir_nodes_) {
    auto v = e->payload.load();
    if (!v)
      continue;
    ++out.directory_pages;
    out.directory_entries += v->extent.groups.size();
    out.directory_charge += v->charge;
    out.total_charge += v->charge;
  }
  if (bounded_dir_)
    for (auto &s : directory_shards_) {
      std::shared_lock lock(s.mutex);
      for (auto &e : s.owned) {
        auto v = e->payload.load();
        require(bool(v), "bounded resident payload missing");
        ++out.directory_pages;
        out.directory_entries += v->extent.groups.size();
        out.directory_charge += v->charge;
        out.total_charge += v->charge;
      }
    }
  require(out.total_charge == upper_live_.load() + dir_live_.load(), "composition charge");
  return out;
}
SharedCache::ShardDistribution SharedCache::snapshot_shard_distribution_quiescent() const {
  ShardDistribution out;
  for (size_t i = 0; i < upper_shards_.size(); ++i) {
    {
      std::shared_lock lock(upper_shards_[i].mutex);
      out[i].upper_observations = upper_shards_[i].upper_observations.size();
    }
    {
      std::shared_lock lock(directory_shards_[i].mutex);
      out[i].directory_identities = directory_shards_[i].directories.size();
    }
  }
  return out;
}
SharedCache::PoolAudit SharedCache::audit_pools_quiescent() const {
  PoolAudit out;
  std::lock_guard n(nodes_mutex_);
  std::lock_guard p(pool_mutex_);
  for (size_t k = 0; k < 3; ++k)
    for (size_t i = 0; i < pools_[k].size(); ++i) {
      auto *e = pools_[k][i];
      auto v = e->payload.load();
      require(e->pool_slot == i && size_t(e->kind) == k && v && v->kind == e->kind,
              "pool kind/slot");
      if (k == 0) {
        ++out.directory;
        out.directory_charge += v->charge;
      } else {
        k == 1 ? ++out.terminal : ++out.internal;
        out.upper_charge += v->charge;
      }
    }
  for (auto *e : nodes_)
    require(bool(e->payload.load()) == (e->pool_slot != SIZE_MAX), "Upper pool membership");
  for (auto &e : dir_nodes_)
    require(bool(e->payload.load()) == (e->pool_slot != SIZE_MAX), "Dir pool membership");
  if (bounded_dir_)
    for (auto &s : directory_shards_) {
      std::shared_lock lock(s.mutex);
      uint64_t used = 0;
      require(s.owned.size() == s.directories.size(), "bounded map/pool size");
      for (size_t i = 0; i < s.owned.size(); ++i) {
        auto &e = s.owned[i];
        auto v = e->payload.load();
        require(v && e->pool_slot == i && s.directories.at({addr_raw(v->address)}) == e.get(),
                "bounded pool identity");
        ++out.directory;
        out.directory_charge += v->charge;
        used += v->charge;
      }
      require(used == s.used, "bounded shard charge");
    }
  require(out.upper_charge == upper_live_.load() && out.directory_charge == dir_live_.load() &&
              out.upper_charge <= upper_budget_ && out.directory_charge <= dir_budget_,
          "split budgets");
  return out;
}
uint64_t SharedCache::heat_quiescent(const Handle &h) const {
  return h.entry ? h.entry->hits.load() : 0;
}
SharedCache::Counters SharedCache::live_counters() const {
  Counters c;
  c.terminal_ref_updates = terminal_ref_updates_;
  c.terminal_ref_skipped = terminal_ref_skipped_;
  c.upper_lookups = upper_lookups_;
  c.upper_hits = upper_hits_;
  c.upper_internal_hits = internal_hits_;
  c.upper_terminal_hits = terminal_hits_;
  c.dir_lookups = dir_lookups_;
  c.dir_hits = dir_hits_;
  c.fills = fills_;
  c.evictions = evictions_;
  c.stale_rejects = stale_;
  c.invalidations = invalidations_;
  c.bypass = bypass_;
  c.internal_fills = internal_fills_;
  c.terminal_fills = terminal_fills_;
  c.directory_fills = directory_fills_;
  c.internal_evictions = internal_evictions_;
  c.terminal_evictions = terminal_evictions_;
  c.directory_evictions = directory_evictions_;
  c.upper_live_bytes = upper_live_;
  c.directory_live_bytes = dir_live_;
  c.live_bytes = c.upper_live_bytes + c.directory_live_bytes;
  c.snapshot_allocation_estimate = memory_->allocated_total();
  c.snapshot_peak_estimate = memory_->peak_sum_bound();
  c.internal_snapshot_allocation_estimate = memory_->kind_total(2);
  c.terminal_snapshot_allocation_estimate = memory_->kind_total(1);
  c.directory_snapshot_allocation_estimate = memory_->kind_total(0);
  c.live_snapshot_allocation_estimate = live_allocation_;
  c.retired_or_unpublished_estimate =
      c.snapshot_allocation_estimate > c.live_snapshot_allocation_estimate
          ? c.snapshot_allocation_estimate - c.live_snapshot_allocation_estimate
          : 0;
  return c;
}
SharedCache::Counters SharedCache::counters() const {
  Counters c = live_counters();
  {
    std::lock_guard n(nodes_mutex_);
    c.range_nodes = nodes_.size();
    c.hash_nodes = dir_nodes_.size();
    c.directory_entry_object_bytes = dir_nodes_.size() * sizeof(Entry);
    c.directory_registry_bytes = dir_nodes_.capacity() * sizeof(void *);
    c.upper_structure_bytes_estimate =
        allocator_.allocated_bytes() + nodes_.capacity() * sizeof(void *);
    for (auto *e : nodes_) {
      if (e->range.low)
        c.upper_structure_bytes_estimate += e->range.low->capacity() + 1;
      if (e->range.high)
        c.upper_structure_bytes_estimate += e->range.high->capacity() + 1;
    }
    c.directory_structure_bytes_estimate =
        dir_nodes_.size() * sizeof(Entry) + dir_nodes_.capacity() * sizeof(void *);
  }
  auto heap_string = [](const std::string &str) {
    auto p = reinterpret_cast<uintptr_t>(str.data()), b = reinterpret_cast<uintptr_t>(&str);
    return p >= b && p < b + sizeof(str) ? size_t(0) : str.capacity() + 1;
  };
  for (auto &s : directory_shards_) {
    std::shared_lock lock(s.mutex);
    if (bounded_dir_) {
      c.hash_nodes += s.owned.size();
      c.directory_entry_object_bytes += s.owned.size() * sizeof(OwnedDirectoryEntry);
      c.directory_pool_bytes += s.owned.capacity() * sizeof(std::shared_ptr<Entry>);
      c.directory_structure_bytes_estimate += s.owned.size() * sizeof(OwnedDirectoryEntry) +
                                              s.owned.capacity() * sizeof(std::shared_ptr<Entry>);
    }
    c.directory_bucket_bytes += s.directories.bucket_count() * sizeof(void *);
    for (auto &[key, e] : s.directories) {
      (void)key;
      auto v = e->payload.load();
      if (!v)
        continue;
      uint64_t bytes = sizeof(Value) + v->extent.groups.capacity() * sizeof(LocalGroup);
      if (v->extent.low)
        bytes += heap_string(*v->extent.low);
      if (v->extent.high)
        bytes += heap_string(*v->extent.high);
      for (auto &g : v->extent.groups)
        if (g.pivot)
          bytes += heap_string(*g.pivot);
      c.directory_live_payload_requested += bytes;
    }
    c.directory_structure_bytes_estimate +=
        s.directories.bucket_count() * sizeof(void *) +
        s.directories.size() * (sizeof(std::pair<const Key, Entry *>) + 3 * sizeof(void *));
  }
  for (auto &s : upper_shards_) {
    std::shared_lock lock(s.mutex);
    c.upper_structure_bytes_estimate +=
        s.upper_observations.bucket_count() * sizeof(void *) +
        s.upper_observations.size() *
            (sizeof(std::pair<const uint64_t, UpperObservation>) + 3 * sizeof(void *));
    c.hash_nodes += s.upper_observations.size();
  }
  {
    std::lock_guard p(pool_mutex_);
    for (size_t k = 0; k < 3; ++k) {
      auto bytes = pools_[k].capacity() * sizeof(void *);
      if (k == 0) {
        c.directory_structure_bytes_estimate += bytes;
        c.directory_pool_bytes += bytes;
      } else
        c.upper_structure_bytes_estimate += bytes;
    }
  }
  if (bounded_dir_) {
    c.bounded_entry_alive = memory_->entry_objects.load();
    c.bounded_entry_peak = memory_->entry_peak.load();
    c.bounded_entry_retired =
        c.bounded_entry_alive > c.hash_nodes ? c.bounded_entry_alive - c.hash_nodes : 0;
  }
  c.structure_bytes_estimate =
      c.upper_structure_bytes_estimate + c.directory_structure_bytes_estimate;
  return c;
}
} // namespace index_bench::tree_extent
