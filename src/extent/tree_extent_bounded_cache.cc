#include "extent/tree_extent_cache.h"
namespace index_bench::tree_extent {
SharedCache::Handle SharedCache::bounded_lookup(r_addr a, uint32_t gen) {
  auto &s = directory_shards_[KeyHash{}({addr_raw(a)}) % directory_shards_.size()];
  std::shared_lock lock(s.mutex);
  auto it = s.directories.find({addr_raw(a)});
  if (it == s.directories.end())
    return {};
  auto e = s.owned.at(it->second->pool_slot);
  require(e.get() == it->second, "bounded ownership lookup");
  auto v = e->payload.load();
  if (!v || (gen && v->version != gen))
    return {};
  ++dir_hits_;
  return {e.get(), std::move(v), std::move(e)};
}
void SharedCache::bounded_drop(DirectoryShard &s, Entry *e, bool eviction, CacheEffects *effects) {
  auto value = e->payload.load();
  require(bool(value), "bounded eviction payload");
  auto i = e->pool_slot;
  require(i < s.owned.size() && s.owned[i].get() == e, "bounded eviction slot");
  auto keep = s.owned[i];
  s.directories.erase({addr_raw(value->address)});
  s.owned[i] = std::move(s.owned.back());
  s.owned.pop_back();
  if (i < s.owned.size())
    s.owned[i]->pool_slot = i;
  e->pool_slot = SIZE_MAX;
  s.used -= value->charge;
  dir_live_.fetch_sub(value->charge);
  live_allocation_.fetch_sub(value->allocation_estimate);
  if (eviction) {
    ++evictions_;
    ++directory_evictions_;
    if (effects)
      ++effects->directory_victims;
  } else
    ++invalidations_;
  // A retired Entry is immutable and owned by any outstanding lookup Handle.
  // Its payload remains readable until those references are released.
}
SharedCache::Handle SharedCache::bounded_use(Handle view, DirectoryUse use, CacheEffects *effects) {
  if (view.entry_guard) {
    if (effects)
      ++effects->guard_reuses;
    if (demand(use)) {
      ++view.entry->hits;
      if (effects)
        ++effects->demand_heats;
    }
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
  auto shard = KeyHash{}(key) % directory_shards_.size();
  auto &s = directory_shards_[shard];
  // These objects precede the lock in lifetime: destruction happens after unlock.
  std::array<std::shared_ptr<Entry>, 8> retired{};
  size_t retired_count = 0;
  std::vector<std::shared_ptr<Entry>> extra_retired;
  auto defer_release = [&](const std::shared_ptr<Entry> &e) {
    if (retired_count < retired.size())
      retired[retired_count++] = e;
    else
      extra_retired.push_back(e);
  };
  auto owned = std::make_shared<OwnedDirectoryEntry>(Range{}, memory_);
  owned->payload.store(view.value);
  owned->highest_version = view.value->version;
  if (demand(use))
    owned->hits = 1;
  std::unique_lock lock(s.mutex);
  auto existing = s.directories.find(key);
  if (existing != s.directories.end()) {
    auto e = s.owned.at(existing->second->pool_slot);
    auto v = e->payload.load();
    if (v->version == view.value->version) {
      if (effects) {
        ++effects->deduplicated;
        ++effects->guard_reuses;
      }
      if (demand(use)) {
        ++e->hits;
        if (effects)
          ++effects->demand_heats;
      }
      return {e.get(), std::move(v), std::move(e)};
    }
    if (v->version > view.value->version)
      return reject();
    bounded_drop(s, e.get(), false);
  }
  const uint64_t budget =
      dir_budget_ / directory_shards_.size() + (shard < dir_budget_ % directory_shards_.size());
  const auto charge = view.value->charge;
  if (charge > budget)
    return reject();
  static thread_local uint64_t rng = 0x45eb98acf210ULL;
  while (s.used > budget - charge) {
    if (!demand(use) || s.owned.empty())
      return reject();
    rng ^= rng << 13;
    rng ^= rng >> 7;
    rng ^= rng << 17;
    auto a = rng % s.owned.size();
    auto b = (rng >> 17) % s.owned.size();
    auto victim = s.owned[a]->hits.load() <= s.owned[b]->hits.load() ? a : b;
    defer_release(s.owned[victim]);
    bounded_drop(s, s.owned[victim].get(), true, effects);
  }
  owned->pool_slot = s.owned.size();
  // No publication until both owning pool and address map are established.
  s.owned.push_back(owned);
  try {
    s.directories.emplace(key, owned.get());
  } catch (...) {
    s.owned.pop_back();
    throw;
  }
  s.used += charge;
  dir_live_.fetch_add(charge);
  live_allocation_.fetch_add(view.value->allocation_estimate);
  ++fills_;
  ++directory_fills_;
  if (effects) {
    ++effects->admitted;
    if (demand(use))
      ++effects->demand_heats;
  }
  return {owned.get(), std::move(view.value), std::move(owned)};
}
bool SharedCache::bounded_invalidate(const Handle &h) {
  if (!h.entry_guard)
    return false;
  auto value = h.value ? h.value : h.entry_guard->payload.load();
  if (!value)
    return false;
  auto key = Key{addr_raw(value->address)};
  auto &s = directory_shards_[KeyHash{}(key) % directory_shards_.size()];
  std::unique_lock lock(s.mutex);
  auto it = s.directories.find(key);
  if (it == s.directories.end() || it->second != h.entry)
    return false;
  auto current = it->second->payload.load();
  if (!current || current->version != h.observed_version ||
      (h.value && current.get() != h.value.get()))
    return false;
  bounded_drop(s, it->second, false);
  return true;
}
void SharedCache::set_directory_mode_quiescent(bool enabled, uint64_t budget) {
  require(bounded_dir_, "runtime meta mode requires bounded backend");
  clear_quiescent();
  dir_budget_ = budget;
  dir_on_ = enabled && budget;
}
} // namespace index_bench::tree_extent
