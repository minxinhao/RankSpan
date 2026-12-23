#pragma once
#include "proxy_ready_queue.h"
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <exception>
#include <memory>
#include <mutex>
#include <vector>
#include <unordered_map>
#include <algorithm>
#include <stdexcept>
namespace cn_read_proxy {
inline uint64_t clock_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}
inline constexpr size_t round_retained_cap = 8192;
struct Budget {
  std::atomic<size_t> live{0};
};
struct Round {
  uint32_t mn;
  uint64_t extent, id, start;
  size_t shard, active = 0, admitted = 0, retained = 0;
  bool frozen = false;
  uint64_t cutoff_ticket = 0;
  std::array<std::pair<uint64_t, uint64_t>, 8> recent_base{};
  size_t recent_count = 0, recent_next = 0;
};
class Registry;
struct Lease {
  Registry *registry;
  std::shared_ptr<Round> round;
  uint64_t ticket = 0;
  Lease(Registry *r, std::shared_ptr<Round> p) : registry(r), round(std::move(p)) {}
  ~Lease();
};
struct Waiter {
  std::coroutine_handle<> handle;
  std::shared_ptr<proxy_ready::Queue> queue;
};
struct Entry {
  uint64_t extent, address;
  uint32_t mn, purpose;
  std::vector<unsigned char> bytes;
  std::atomic<bool> done{false};
  std::exception_ptr error;
  std::mutex wait_mutex;
  std::vector<Waiter> waiters;
  std::shared_ptr<Budget> budget;
  size_t charge;
  uint64_t round_id = 0;
  bool retain = false;
  std::weak_ptr<Round> round;
  Entry(uint32_t m, uint64_t e, uint64_t a, uint32_t p, size_t n, std::shared_ptr<Budget> b)
      : extent(e), address(a), mn(m), purpose(p), bytes(n), budget(std::move(b)),
        charge(sizeof(Entry) + bytes.capacity()) {
    budget->live.fetch_add(charge);
  }
  ~Entry() { budget->live.fetch_sub(charge); }
};
struct Ticket {
  std::shared_ptr<Entry> entry;
  size_t offset = 0;
  bool leader = false;
  size_t shard = 0;
};
struct Counters {
  uint64_t requests = 0, leaders = 0, followers = 0, bypass = 0, saved_bytes = 0, failed = 0,
           waiters = 0, wakes = 0;
  uint64_t inflight_hit = 0, completed_hit = 0, no_extent = 0, other_round = 0, other_purpose = 0,
           coverage_miss = 0, disjoint = 0, base_completed_overlap = 0, retention_bypass = 0;
};
struct Key {
  uint32_t mn;
  uint64_t extent;
  bool operator==(const Key &) const = default;
};
struct Hash {
  size_t operator()(const Key &k) const {
    uint64_t x = (k.extent >> 6) ^ (uint64_t(k.mn) << 48);
    x ^= x >> 30;
    x *= 0xbf58476d1ce4e5b9ULL;
    x ^= x >> 27;
    x *= 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
  }
};
class Registry {
  static constexpr size_t shards = 64;
  struct Shard {
    std::mutex mutex;
    std::unordered_map<Key, std::vector<std::shared_ptr<Entry>>, Hash> groups;
    std::unordered_map<Key, std::weak_ptr<Round>, Hash> current;
    std::shared_ptr<Budget> budget = std::make_shared<Budget>();
    size_t count = 0, peak = 0, active_rounds = 0, peak_rounds = 0;
    uint64_t serial = 0, joins = 0, new_rounds = 0, frozen_closed = 0, header_freezes = 0,
             frozen_members = 0, max_frozen_members = 0;
    std::array<Counters, 8> counts{};
  };
  std::array<Shard, shards> table_;
  size_t cap_, max_entries_;
  static bool compatible(uint32_t want, uint32_t have) {
    return want == have || (want == 1 && have == 2);
  }

public:
  explicit Registry(size_t cap = 16 * 1024 * 1024, size_t entries = 1024)
      : cap_(cap / shards), max_entries_(std::max(size_t(1), entries / shards)) {}
  std::shared_ptr<Lease> join(uint32_t mn, uint64_t extent, uint64_t now = 0) {
    Key key{mn, extent};
    size_t index = Hash{}(key) % shards;
    auto &s = table_[index];
    std::lock_guard lock(s.mutex);
    auto it = s.current.find(key);
    auto r = it == s.current.end() ? std::shared_ptr<Round>{} : it->second.lock();
    if (r && r->frozen) {
      ++s.frozen_closed;
      r.reset();
    }
    if (!r) {
      r = std::make_shared<Round>();
      r->mn = mn;
      r->extent = extent;
      r->id = ++s.serial;
      r->shard = index;
      r->start = now;
      s.current[key] = r;
      ++s.new_rounds;
      ++s.active_rounds;
      s.peak_rounds = std::max(s.peak_rounds, s.active_rounds);
    }
    auto lease = std::make_shared<Lease>(this, r);
    ++r->active;
    lease->ticket = ++r->admitted;
    ++s.joins;
    return lease;
  }
  void header_done(const std::shared_ptr<Lease> &lease) {
    if (!lease)
      return;
    auto &r = lease->round;
    auto &s = table_[r->shard];
    std::lock_guard lock(s.mutex);
    freeze_locked(s, r);
  }

private:
  static void freeze_locked(Shard &s, const std::shared_ptr<Round> &r) {
    if (r && !r->frozen) {
      r->frozen = true;
      r->cutoff_ticket = r->admitted;
      ++s.header_freezes;
      s.frozen_members += r->cutoff_ticket;
      s.max_frozen_members = std::max(s.max_frozen_members, r->cutoff_ticket);
    }
  }

public:
  void release(const std::shared_ptr<Round> &r) {
    auto &s = table_[r->shard];
    std::lock_guard lock(s.mutex);
    if (--r->active)
      return;
    Key key{r->mn, r->extent};
    auto it = s.groups.find(key);
    if (it != s.groups.end()) {
      auto &v = it->second;
      for (auto &e : v)
        if (e->round_id == r->id && e->retain) {
          if (!e->done.load())
            std::terminate();
          --s.count;
        }
      v.erase(std::remove_if(v.begin(), v.end(),
                             [&](auto &e) { return e->round_id == r->id && e->retain; }),
              v.end());
      if (v.empty())
        s.groups.erase(it);
    }
    auto current = s.current.find(key);
    if (current != s.current.end()) {
      auto cur = current->second.lock();
      if (!cur || cur == r)
        s.current.erase(current);
    }
    --s.active_rounds;
  }
  Ticket acquire(uint32_t mn, uint64_t a, size_t n, uint32_t purpose, bool containment,
                 uint64_t extent, std::shared_ptr<Lease> lease = {}) {
    if (!n || purpose >= 8 || a > UINT64_MAX - n || a < extent)
      throw std::invalid_argument("proxy range");
    Key key{mn, extent};
    size_t index = Hash{}(key) % shards;
    auto &s = table_[index];
    std::lock_guard lock(s.mutex);
    auto &c = s.counts[purpose];
    ++c.requests;
    auto round = lease ? lease->round : nullptr;
    uint64_t rid = round ? round->id : 0;
    if (round && round->frozen && lease->ticket > round->cutoff_ticket)
      throw std::logic_error("proxy ticket beyond cutoff");
    if (round && (round->mn != mn || round->extent != extent))
      throw std::logic_error("proxy wrong round");
    auto it = s.groups.find(key);
    bool same_round = false, same_purpose = false, overlap = false;
    if (it != s.groups.end())
      for (auto &e : it->second) {
        const bool match_round = purpose == 3 || e->round_id == rid;
        if (!match_round)
          continue;
        same_round = true;
        if (!compatible(purpose, e->purpose))
          continue;
        same_purpose = true;
        const bool intersects = a < e->address + e->bytes.size() && e->address < a + n;
        overlap |= intersects;
        bool covered = a >= e->address && a - e->address <= e->bytes.size() &&
                       n <= e->bytes.size() - (a - e->address);
        if (covered && (containment || (a == e->address && (n == e->bytes.size() ||
                                                            (purpose == 1 && e->purpose == 2))))) {
          ++c.followers;
          c.saved_bytes += n;
          if (e->done.load(std::memory_order_acquire))
            ++c.completed_hit;
          else
            ++c.inflight_hit;
          return {e, size_t(a - e->address), false, index};
        }
      }
    if (it == s.groups.end())
      ++c.no_extent;
    else if (!same_round)
      ++c.other_round;
    else if (!same_purpose)
      ++c.other_purpose;
    else if (overlap)
      ++c.coverage_miss;
    else
      ++c.disjoint;
    if (purpose == 3 && round)
      for (size_t i = 0; i < round->recent_count; ++i) {
        auto [lo, hi] = round->recent_base[i];
        if (a < hi && lo < a + n) {
          ++c.base_completed_overlap;
          break;
        }
      }
    if (s.count >= max_entries_ || n + sizeof(Entry) > cap_ ||
        s.budget->live.load() > cap_ - n - sizeof(Entry)) {
      ++c.bypass;
      return {};
    }
    auto e = std::make_shared<Entry>(mn, extent, a, purpose, n, s.budget);
    e->round_id = rid;
    e->round = round;
    if (round && (purpose == 1 || purpose == 2 || purpose == 4)) {
      if (round->retained + e->charge <= round_retained_cap) {
        e->retain = true;
        round->retained += e->charge;
      } else
        ++c.retention_bypass;
    }
    s.groups[key].push_back(e);
    ++s.count;
    ++c.leaders;
    s.peak = std::max(s.peak, s.budget->live.load());
    return {e, 0, true, index};
  }
  void complete(const Ticket &t, std::exception_ptr error = {}) {
    if (!t.entry || !t.leader)
      throw std::logic_error("proxy nonleader completion");
    std::vector<Waiter> waiters;
    {
      auto &s = table_[t.shard];
      std::lock_guard lock(s.mutex);
      auto &e = t.entry;
      std::lock_guard entry_lock(e->wait_mutex);
      if (e->done.load())
        throw std::logic_error("proxy double completion");
      e->error = error;
      if (e->purpose == 1 || e->purpose == 2)
        freeze_locked(s, e->round.lock());
      auto &c = s.counts[e->purpose];
      if (error)
        ++c.failed;
      waiters.swap(e->waiters);
      c.waiters += waiters.size();
      c.wakes += waiters.size();
      if (e->purpose == 3)
        if (auto r = e->round.lock()) {
          r->recent_base[r->recent_next] = {e->address, e->address + e->bytes.size()};
          r->recent_next = (r->recent_next + 1) % 8;
          r->recent_count = std::min(size_t(8), r->recent_count + 1);
        }
      if (!e->retain) {
        auto it = s.groups.find(Key{e->mn, e->extent});
        if (it == s.groups.end())
          throw std::logic_error("proxy missing group");
        auto &v = it->second;
        v.erase(std::remove(v.begin(), v.end(), e), v.end());
        if (v.empty())
          s.groups.erase(it);
        --s.count;
      }
      e->done.store(true, std::memory_order_release);
    }
    for (auto &w : waiters)
      w.queue->post(w.handle);
  }
  static bool ready(const Ticket &t) { return t.entry->done.load(std::memory_order_acquire); }
  struct Awaiter {
    std::shared_ptr<Entry> entry;
    std::shared_ptr<proxy_ready::Queue> queue;
    bool await_ready() const { return entry->done.load(std::memory_order_acquire); }
    bool await_suspend(std::coroutine_handle<> h) {
      std::lock_guard lock(entry->wait_mutex);
      if (entry->done.load(std::memory_order_acquire))
        return false;
      entry->waiters.push_back({h, queue});
      return true;
    }
    void await_resume() const {
      if (entry->error)
        std::rethrow_exception(entry->error);
    }
  };
  static Awaiter wait(const Ticket &t, std::shared_ptr<proxy_ready::Queue> q) {
    return {t.entry, std::move(q)};
  }
  static void copy(const Ticket &t, void *dst, size_t n) {
    if (!ready(t))
      throw std::logic_error("proxy unfinished copy");
    if (t.entry->error)
      std::rethrow_exception(t.entry->error);
    if (t.offset > t.entry->bytes.size() || n > t.entry->bytes.size() - t.offset)
      throw std::out_of_range("proxy copy");
    std::memcpy(dst, t.entry->bytes.data() + t.offset, n);
  }
  struct Snapshot {
    std::array<Counters, 8> counters{};
    size_t live_bytes = 0, peak_bytes = 0, pending = 0, active_rounds = 0, peak_rounds = 0;
    uint64_t joins = 0, new_rounds = 0, frozen_closed = 0, header_freezes = 0, frozen_members = 0,
             max_frozen_members = 0;
  };
  Snapshot snapshot() {
    Snapshot out;
    for (auto &s : table_) {
      std::lock_guard lock(s.mutex);
      out.live_bytes += s.budget->live.load();
      out.peak_bytes += s.peak;
      for (auto &[k, v] : s.groups)
        for (auto &e : v)
          out.pending += !e->done.load();
      out.active_rounds += s.active_rounds;
      out.peak_rounds += s.peak_rounds;
      out.joins += s.joins;
      out.new_rounds += s.new_rounds;
      out.frozen_closed += s.frozen_closed;
      out.header_freezes += s.header_freezes;
      out.frozen_members += s.frozen_members;
      out.max_frozen_members = std::max(out.max_frozen_members, s.max_frozen_members);
      for (size_t i = 0; i < 8; ++i) {
        auto &a = out.counters[i];
        auto &b = s.counts[i];
#define ADD(f) a.f += b.f
        ADD(requests);
        ADD(leaders);
        ADD(followers);
        ADD(bypass);
        ADD(saved_bytes);
        ADD(failed);
        ADD(waiters);
        ADD(wakes);
        ADD(inflight_hit);
        ADD(completed_hit);
        ADD(no_extent);
        ADD(other_round);
        ADD(other_purpose);
        ADD(coverage_miss);
        ADD(disjoint);
        ADD(base_completed_overlap);
        ADD(retention_bypass);
#undef ADD
      }
    }
    return out;
  }
};
inline Lease::~Lease() { registry->release(round); }
inline Registry registry;
inline std::atomic<bool> enabled{false};
} // namespace cn_read_proxy
