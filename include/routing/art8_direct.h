#pragma once
#include "art8_wire.h"
#include <atomic>
#include <memory>
#include <cstdlib>
#include <mutex>
#include <unordered_map>
#include <array>
#include <ostream>
#include <optional>
#include <string>
namespace index_bench::art8 {
struct NavigationEntry {
  uint64_t remote_slot_addr;
  ChildSlot slot;
  std::string prefix;
  bool bound;
  NavigationEntry(uint64_t a, ChildSlot v, std::optional<std::string_view> p)
      : remote_slot_addr(a), slot(v), prefix(p ? *p : std::string_view{}), bound(bool(p)) {}
  size_t heap_bytes() const noexcept {
    auto p = reinterpret_cast<uintptr_t>(prefix.data()), b = reinterpret_cast<uintptr_t>(&prefix);
    return p >= b && p < b + sizeof(prefix) ? 0 : prefix.capacity() + 1;
  }
  size_t charge() const noexcept {
    return sizeof(*this) + heap_bytes() + 64;
  } // custom shared_ptr control allowance
};
struct NavigationCacheSlot {
  std::atomic<uint64_t> prefix_tag{0};
  std::atomic<std::shared_ptr<const NavigationEntry>> entry;
  std::atomic<uint64_t> state{0};
};
static_assert(sizeof(NavigationCacheSlot) == 32);
// A cache hit is deliberately an untrusted hint. Only an authoritative ART
// path can establish ownership; no hash/tag or target-valid shortcut is used.
struct NavigationHint {
  uint64_t remote_slot_addr = 0;
  ChildSlot slot{};
  uint16_t depth = 0;
  NodeType owner_type = NodeType::Internal4;
  uint8_t owner_index = 0;
  uint64_t cache_state = 0;
  std::shared_ptr<const NavigationEntry> retained{};
};
inline bool matches_verified_path(const NavigationHint &h, uint64_t slot_addr, ChildSlot slot,
                                  uint16_t depth) {
  return h.remote_slot_addr == slot_addr && h.slot.raw == slot.raw && h.depth == depth &&
         !slot.empty() && !slot.frozen();
}
struct RouteAudit {
  struct Key {
    uint64_t tag;
    uint16_t depth;
    bool operator==(const Key &) const = default;
  };
  struct Hash {
    size_t operator()(Key k) const {
      return size_t(k.tag ^ (uint64_t(k.depth) * 0x9e3779b97f4a7c15ULL));
    }
  };
  struct Shard {
    std::mutex lock;
    std::unordered_map<Key, bool, Hash> keys;
    uint64_t calls = 0, collisions = 0;
    bool capped = false;
  };
  std::array<Shard, 16> shards;
  void record(uint64_t tag, uint16_t depth, bool leaf, bool collision) {
    auto &s = shards[tag % shards.size()];
    std::lock_guard lock(s.lock);
    ++s.calls;
    s.collisions += collision;
    if (s.keys.size() < 131072)
      s.keys.emplace(Key{tag, depth}, leaf);
    else if (!s.keys.contains(Key{tag, depth}))
      s.capped = true;
  }
  void print(std::ostream &o, const char *phase, size_t L, uint64_t capacity) {
    uint64_t n = 0, leaf = 0, calls = 0, collisions = 0, buckets = 0;
    bool capped = false;
    for (auto &s : shards) {
      std::lock_guard lock(s.lock);
      n += s.keys.size();
      for (auto &[k, v] : s.keys)
        leaf += v;
      calls += s.calls;
      collisions += s.collisions;
      buckets += s.keys.bucket_count();
      capped |= s.capped;
    }
    o << "route_record_audit phase=" << phase << " L=" << L << " route_budget=" << capacity
      << " distinct_record_tags=" << n << " leaf_tags=" << leaf << " internal_tags=" << n - leaf
      << " record_calls=" << calls << " overwrite_collision_calls=" << collisions
      << " capped=" << capped << " diagnostic_heap_estimate=" << n * 64 + buckets * 8
      << " timed=0 scope=cacheable_record_requests_not_all_lookup_prefixes\n";
  }
};
class DirectCache {
  static constexpr uint64_t Busy = 1ULL << 63;
  size_t count_;
  std::unique_ptr<NavigationCacheSlot[]> slots_;
  struct PayloadAccount {
    std::atomic<uint64_t> bytes{0}, objects{0};
  };
  std::shared_ptr<PayloadAccount> payload_account_ = std::make_shared<PayloadAccount>();
  std::atomic<uint64_t> payload_admissions_{0}, payload_reuses_{0}, budget_rejects_{0};
  bool accounted_ = false;
  size_t assigned_ = 0;
  std::unique_ptr<RouteAudit> audit_;
  static size_t allocation_fee(size_t x) { return x ? ((x + 15) & ~size_t(15)) + 16 : 0; }
  size_t count_for(size_t budget) const {
    auto fixed = allocation_fee(sizeof(*this)) + allocation_fee(sizeof(PayloadAccount) + 32);
    return budget > fixed + 16 ? (budget - fixed - 16) /
                                     (sizeof(NavigationCacheSlot) + sizeof(NavigationEntry) + 64)
                               : 0;
  }
  std::atomic<uint64_t> used_{0}, verified_{0}, rejected_{0};

public:
  explicit DirectCache(size_t content_budget) : count_(0) {
    accounted_ = std::getenv("DMINDEX_ROUTE_ACCOUNTED_BUDGET") &&
                 std::string_view(std::getenv("DMINDEX_ROUTE_ACCOUNTED_BUDGET")) == "1";
    assigned_ = content_budget;
    count_ = accounted_
                 ? count_for(content_budget)
                 : content_budget /
                       ((std::getenv("DMINDEX_ROUTE_PHYSICAL_BUDGET") &&
                         std::string_view(std::getenv("DMINDEX_ROUTE_PHYSICAL_BUDGET")) == "1")
                            ? sizeof(NavigationCacheSlot)
                            : 16);
    slots_ = count_ ? std::make_unique<NavigationCacheSlot[]>(count_) : nullptr;
  }
  void reconfigure_quiescent(size_t budget) {
    check(accounted_, "route reconfigure needs accounted policy");
    audit_.reset();
    slots_.reset();
    count_ = count_for(budget);
    assigned_ = budget;
    slots_ = count_ ? std::make_unique<NavigationCacheSlot[]>(count_) : nullptr;
    used_ = 0;
    check(accounted_bytes() <= assigned_, "route accounted budget");
  }
  size_t assigned_budget() const { return assigned_; }
  size_t fixed_bytes() const {
    return allocation_fee(sizeof(*this)) + allocation_fee(sizeof(PayloadAccount) + 32) +
           allocation_fee(count_ * sizeof(NavigationCacheSlot));
  }
  size_t accounted_bytes() const {
    return fixed_bytes() + payload_account_->bytes.load(std::memory_order_relaxed);
  }
  size_t slots() const { return count_; }
  bool accounted_policy() const { return accounted_; }
  void begin_record_audit() {
    check(!audit_, "nested route audit");
    audit_ = std::make_unique<RouteAudit>();
  }
  void finish_record_audit(std::ostream &o, const char *phase, size_t L) {
    check(bool(audit_), "missing route audit");
    audit_->print(o, phase, L, assigned_);
    audit_.reset();
  }

  void validation(bool ok) { (ok ? verified_ : rejected_).fetch_add(1, std::memory_order_relaxed); }
  uint64_t verified() const { return verified_.load(); }
  uint64_t rejected() const { return rejected_.load(); }
  void clear_quiescent() {
    for (size_t i = 0; i < count_; ++i) {
      slots_[i].entry.store({}, std::memory_order_relaxed);
      slots_[i].state.store(0, std::memory_order_relaxed);
    }
    used_ = 0;
  }
  size_t physical_bytes() const { return count_ * sizeof(NavigationCacheSlot); }
  size_t content_bytes() const { return used_.load(std::memory_order_relaxed) * 16; }
  size_t capacity_bytes() const { return count_ * 16; }
  bool record(uint64_t tag, uint16_t depth, uint64_t original_slot, ChildSlot value,
              NodeType owner_type = NodeType::Internal4, uint8_t owner_index = 0,
              uint64_t observed = 0, std::optional<std::string_view> prefix = {}) {
    if (!count_ || value.empty() || value.frozen())
      return false;
    check(capacity(owner_type) && owner_index < capacity(owner_type), "cache owner");
    auto &s = slots_[tag % count_];
    auto old = s.state.load(std::memory_order_acquire);
    if (observed) {
      if (old != observed || (old & Busy) || uint16_t(old) != depth ||
          !s.state.compare_exchange_strong(old, observed | Busy, std::memory_order_acq_rel))
        return false;
      if (s.prefix_tag.load(std::memory_order_relaxed) != tag) {
        s.state.store(observed, std::memory_order_release);
        return false;
      }
    } else
      do {
        if (old & Busy) {
          old = s.state.load(std::memory_order_acquire);
          continue;
        }
        if (s.state.compare_exchange_weak(old, old | Busy, std::memory_order_acq_rel))
          break;
      } while (true);
    struct Guard {
      NavigationCacheSlot &s;
      uint64_t publish;
      ~Guard() { s.state.store(publish, std::memory_order_release); }
    } guard{s, old};
    auto previous = s.entry.load(std::memory_order_relaxed);
    const bool empty = !previous;
    auto generation = (old & ~Busy) >> 27;
    if (generation == ((1ULL << 36) - 1))
      return false;
    ++generation;
    auto next = previous;
    if (!previous || previous->remote_slot_addr != original_slot ||
        previous->slot.raw != value.raw || previous->bound != bool(prefix) ||
        (prefix && previous->prefix != *prefix)) {
      auto fresh = std::make_unique<NavigationEntry>(original_slot, value, prefix);
      const auto charge = fresh->charge();
      auto account = payload_account_;
      auto live = account->bytes.load(std::memory_order_relaxed);
      do {
        if (accounted_ && (fixed_bytes() > assigned_ || live > assigned_ - fixed_bytes() ||
                           charge > assigned_ - fixed_bytes() - live)) {
          budget_rejects_.fetch_add(1, std::memory_order_relaxed);
          return false;
        }
      } while (
          !account->bytes.compare_exchange_weak(live, live + charge, std::memory_order_relaxed));
      account->objects.fetch_add(1, std::memory_order_relaxed);
      next = std::shared_ptr<const NavigationEntry>(
          fresh.release(), [account, charge](const NavigationEntry *p) {
            delete p;
            account->bytes.fetch_sub(charge, std::memory_order_relaxed);
            account->objects.fetch_sub(1, std::memory_order_relaxed);
          });
      payload_admissions_.fetch_add(1, std::memory_order_relaxed);
    } else
      payload_reuses_.fetch_add(1, std::memory_order_relaxed);
    if (audit_)
      audit_->record(tag, depth, value.is_leaf(),
                     !empty && (s.prefix_tag.load(std::memory_order_relaxed) != tag ||
                                uint16_t(old) != depth));
    s.prefix_tag.store(tag, std::memory_order_relaxed);
    s.entry.store(std::move(next), std::memory_order_release);
    if (empty)
      used_.fetch_add(1, std::memory_order_relaxed);
    guard.publish =
        (generation << 27) | (uint64_t(owner_index) << 19) | (uint64_t(owner_type) << 16) | depth;
    return true;
  }
  // Delete only the exact observed epoch. Keep a versioned empty state so
  // a stale reader cannot delete a newly recorded entry (including same value).
  bool invalidate_observed(uint64_t tag, uint16_t depth, uint64_t observed) {
    if (!count_ || !observed || (observed & Busy) || uint16_t(observed) != depth)
      return false;
    auto &s = slots_[tag % count_];
    auto expected = observed;
    if (!s.state.compare_exchange_strong(expected, observed | Busy, std::memory_order_acq_rel))
      return false;
    auto generation = (observed & ~Busy) >> 27;
    if (s.prefix_tag.load(std::memory_order_relaxed) != tag || generation == ((1ULL << 36) - 1)) {
      s.state.store(observed, std::memory_order_release);
      return false;
    }
    const bool occupied = bool(s.entry.load(std::memory_order_relaxed));
    s.entry.store({}, std::memory_order_release);
    s.prefix_tag.store(0, std::memory_order_relaxed);
    if (occupied)
      used_.fetch_sub(1, std::memory_order_relaxed);
    s.state.store((generation + 1) << 27, std::memory_order_release);
    return occupied;
  }
  bool hint(uint64_t tag, uint16_t depth, NavigationHint &out) const {
    if (!count_)
      return false;
    auto &s = slots_[tag % count_];
    auto before = s.state.load(std::memory_order_acquire);
    if (!before || (before & Busy) || uint16_t(before) != depth)
      return false;
    auto got_tag = s.prefix_tag.load(std::memory_order_relaxed);
    if (got_tag != tag)
      return false;
    auto p = s.entry.load(std::memory_order_acquire);
    if (!p)
      return false;
    NavigationHint h{
        p->remote_slot_addr,           p->slot, depth,       NodeType((before >> 16) & 7),
        uint8_t((before >> 19) & 255), before,  std::move(p)};
    std::atomic_thread_fence(std::memory_order_acquire);
    if (s.state.load(std::memory_order_acquire) != before || got_tag != tag || h.slot.empty())
      return false;
    out = h;
    return true;
  }
  bool prefix_matches(const std::shared_ptr<const NavigationEntry> &p, std::string_view node_prefix,
                      bool required) const {
    if (!p || !p->bound) {
      return !required;
    }
    return p->prefix == node_prefix;
  }
  void print(std::ostream &o, std::string_view phase, size_t L) const {
    uint64_t entries = 0, bound = 0, resident = 0, prefix = 0, heap = 0;
    for (size_t i = 0; i < count_; ++i) {
      auto p = slots_[i].entry.load(std::memory_order_relaxed);
      if (p) {
        ++entries;
        bound += p->bound;
        resident += p->charge();
        prefix += p->prefix.size();
        heap += p->heap_bytes();
      }
    }
    const auto live = payload_account_->bytes.load(std::memory_order_relaxed);
    o << "load_route_cache phase=" << phase << " L=" << L << " budget=" << assigned_
      << " slots=" << count_ << " slot_size=" << sizeof(NavigationCacheSlot)
      << " directory_bytes=" << physical_bytes() << " fixed_accounted_bytes=" << fixed_bytes()
      << " entry_size=" << sizeof(NavigationEntry)
      << " entry_control_allowance=64 entries=" << entries << " bound_entries=" << bound
      << " resident_payload_charge=" << resident << " prefix_bytes=" << prefix
      << " prefix_heap_request=" << heap << " live_payload_charge=" << live
      << " retained_payload_charge=" << (live > resident ? live - resident : 0)
      << " accounted_bytes=" << accounted_bytes() << " strict_budget=" << accounted_
      << " payload_admissions=" << payload_admissions_.load()
      << " payload_reuses=" << payload_reuses_.load()
      << " budget_rejects=" << budget_rejects_.load() << "\n";
  }
};
} // namespace index_bench::art8
