#include <thread>
#include <atomic>
#include "extent/tree_extent_index.h"
#include "extent/art_ra_reader.h"
#include "delta/bi_delta_live.h"
#include "ycsba_history.h"
#include "trace/tree_extent_trace_support.h"
#include "rdma/control.h"
#include "rdma/native_words.h"
#include <barrier>
#include <deque>
#include <functional>
#include <iostream>
#include <latch>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <thread>
using namespace index_bench::tree_extent;
namespace prefix_hash = index_bench::prefix_hash;
namespace tree_group = index_bench::tree_group;
// Written for post-audit execution only. No verbs/server is created here.
struct MemoryIo : Io {
  enum class EventKind {
    BeforeRead,
    AfterRead,
    BeforeWrite,
    AfterWrite,
    BeforeCas,
    AfterCas,
    BeforeReserve,
    AfterReserve
  };
  struct Event {
    EventKind kind;
    r_addr addr;
    uint32_t bytes;
    Purpose purpose;
    uint64_t expected = 0, desired = 0, old = 0;
  };
  struct Scheduled {
    std::deque<std::coroutine_handle<>> queue;
  };
  Bytes memory = Bytes(64ULL << 20);
  Scheduled scheduler;
  bool delay_writes = true, inject_building = false, yield_upper_io = false;
  bool reverse_unfenced_art = std::getenv("DMINDEX_TEST_REVERSE_ART_READS") != nullptr;
  uint64_t reverse_art_batches = 0, art_batch_fences = 0;
  std::function<std::string(const Event &)> hook;
  std::map<std::string, std::vector<std::coroutine_handle<>>> gates;
  uint64_t building_reserves = 0, upper_read_calls = 0;
  std::array<uint64_t, size_t(Purpose::Count)> read_calls{};

  std::set<uint64_t> injected;
  uint8_t *at(r_addr a, uint32_t n) {
    require(a.mem_id == 0 && a.p_addr <= memory.size() && n <= memory.size() - a.p_addr,
            "memory transport bounds");
    return memory.data() + a.p_addr;
  }
  task<> pause() override {
    struct Wait {
      Scheduled *s;
      bool await_ready() { return false; }
      void await_suspend(std::coroutine_handle<> h) { s->queue.push_back(h); }
      void await_resume() {}
    };
    co_await Wait{&scheduler};
  }
  task<> checkpoint(Event event) {
    std::string gate = hook ? hook(event) : std::string{};
    if (!gate.empty()) {
      struct Park {
        MemoryIo *io;
        std::string name;
        bool await_ready() { return false; }
        void await_suspend(std::coroutine_handle<> h) { io->gates[name].push_back(h); }
        void await_resume() {}
      };
      co_await Park{this, gate};
    }
    if (yield_upper_io && event.purpose == Purpose::Upper &&
        (event.kind == EventKind::AfterRead || event.kind == EventKind::AfterWrite ||
         event.kind == EventKind::AfterCas))
      co_await pause();
  }
  bool parked(const std::string &name) const {
    auto it = gates.find(name);
    return it != gates.end() && !it->second.empty();
  }
  void release(const std::string &name) {
    auto it = gates.find(name);
    require(it != gates.end() && !it->second.empty(), "model gate not reached");
    for (auto h : it->second)
      scheduler.queue.push_back(h);
    gates.erase(it);
  }
  template <class Predicate> void drive_until(Predicate ready) {
    uint64_t steps = 0;
    while (!ready()) {
      require(!scheduler.queue.empty(), "model deadlock or missing hook");
      auto h = scheduler.queue.front();
      scheduler.queue.pop_front();
      h.resume();
      require(++steps < 10000000, "model step bound");
    }
  }
  template <class T> struct Completion {
    std::optional<task_result<T>> result;
  };
  template <class T> std::shared_ptr<Completion<T>> launch(task<T> t) {
    auto state = std::make_shared<Completion<T>>();
    std::move(t).start([state](auto &&result) { state->result.emplace(std::move(result)); });
    return state;
  }
  template <class T> T finish(const std::shared_ptr<Completion<T>> &state) {
    drive_until([&] { return state->result.has_value(); });
    return std::move(*state->result).result();
  }
  task<> read(r_addr a, void *d, uint32_t n, Purpose purpose) override {
    ++read_calls[size_t(purpose)];
    if (purpose == Purpose::Upper)
      ++upper_read_calls;
    co_await checkpoint({EventKind::BeforeRead, a, n, purpose});
    std::memcpy(d, at(a, n), n);
    co_await checkpoint({EventKind::AfterRead, a, n, purpose});
    auto &s = stats.by[size_t(purpose)];
    ++s.reads;
    s.read_bytes += n;
    ++s.completions;
    ++s.stages;
  }
  task<> write(r_addr a, const void *p, uint32_t n, Purpose purpose) override {
    co_await checkpoint({EventKind::BeforeWrite, a, n, purpose});
    if (delay_writes && purpose == Purpose::Delta)
      co_await pause();
    std::memcpy(at(a, n), p, n);
    co_await checkpoint({EventKind::AfterWrite, a, n, purpose});
  }
  task<uint64_t> cas(r_addr a, uint64_t e, uint64_t d, Purpose purpose) override {
    co_await checkpoint({EventKind::BeforeCas, a, 8, purpose, e, d});
    uint64_t o;
    std::memcpy(&o, at(a, 8), 8);
    if (inject_building && purpose == Purpose::Publication &&
        Control::state(o) == ExtentState::Building && Control::state(d) == ExtentState::Open &&
        injected.insert(addr_raw(a)).second) {
      o = (o & ~Control::kTailMask) | uint32_t(Control::tail(o) + 24);
      std::memcpy(at(a, 8), &o, 8);
      ++building_reserves;
    }
    if (o == e)
      std::memcpy(at(a, 8), &d, 8);
    co_await checkpoint({EventKind::AfterCas, a, 8, purpose, e, d, o});
    co_return o;
  }
  task<uint64_t> reserve(r_addr a, uint32_t n) override {
    co_await checkpoint({EventKind::BeforeReserve, a, n, Purpose::Delta});
    uint64_t o;
    std::memcpy(&o, at(a, 8), 8);
    if (Control::state(o) == ExtentState::Building)
      ++building_reserves;
    auto v = (o & ~Control::kTailMask) | uint32_t(Control::tail(o) + n);
    std::memcpy(at(a, 8), &v, 8);
    co_await checkpoint({EventKind::AfterReserve, a, n, Purpose::Delta, 0, v, o});
    co_return o;
  }
  task<uint64_t> reserve_ds(r_addr a, uint32_t n) override {
    co_await checkpoint({EventKind::BeforeReserve, a, n, Purpose::Delta});
    uint64_t old;
    std::memcpy(&old, at(a, 8), 8);
    const auto next = index_bench::art_ra::bi_delta::tagged(n)
                          ? index_bench::art_ra::bi_delta::after(old, n)
                          : index_bench::tree_extent::ds12::Control::after(old, n);
    std::memcpy(at(a, 8), &next, 8);
    co_await checkpoint({EventKind::AfterReserve, a, n, Purpose::Delta, 0, next, old});
    co_return old;
  }
  task<uint64_t> cas_field(r_addr a, uint64_t expected, uint64_t desired, uint64_t mask,
                           Purpose p) override {
    co_await checkpoint({EventKind::BeforeCas, a, 8, p, expected, desired});
    uint64_t old;
    std::memcpy(&old, at(a, 8), 8);
    if ((old & mask) == (expected & mask)) {
      auto next = (old & ~mask) | (desired & mask);
      std::memcpy(at(a, 8), &next, 8);
    }
    co_await checkpoint({EventKind::AfterCas, a, 8, p, expected, desired, old});
    co_return old;
  }
  task<> read_batch(std::vector<ReadRequest> rs) override {
    const bool art_pair = rs.size() == 2 && rs[0].purpose == Purpose::Upper &&
                          rs[1].purpose == Purpose::Upper && rs[0].bytes == 8 && rs[1].bytes == 8;
    if (art_pair) {
      for (auto &r : rs)
        art_batch_fences += r.fence_after_previous_reads;
      if (reverse_unfenced_art && !rs[0].fence_after_previous_reads &&
          !rs[1].fence_after_previous_reads) {
        std::reverse(rs.begin(), rs.end());
        ++reverse_art_batches;
      }
    }
    for (auto &r : rs) {
      ++read_calls[size_t(r.purpose)];
      if (r.purpose == Purpose::Upper)
        ++upper_read_calls;
      co_await checkpoint({EventKind::BeforeRead, r.addr, r.bytes, r.purpose});
      std::memcpy(r.dst, at(r.addr, r.bytes), r.bytes);
      co_await checkpoint({EventKind::AfterRead, r.addr, r.bytes, r.purpose});
      auto &s = stats.by[size_t(r.purpose)];
      ++s.reads;
      s.read_bytes += r.bytes;
    }
    if (!rs.empty()) {
      ++stats.batches;
      auto &last = stats.by[size_t(rs.back().purpose)];
      ++last.completions;
      ++last.stages;
    }
    co_return;
  }
  template <class T> T run(task<T> t) { return finish(launch(std::move(t))); }
};

template <class F> void throws(F f) {
  bool ok = false;
  try {
    f();
  } catch (const std::exception &) {
    ok = true;
  }
  require(ok, "expected failure");
}
std::string key(int i) {
  auto s = std::to_string(i);
  return std::string(6 - s.size(), '0') + s;
}
ExtentIndex fixture(r_addr a, Bound low, Bound high, uint32_t gen = 1) {
  IndexLayoutConfig cfg;
  auto x = encode_extent({}, low, high, a, {}, gen, cfg);
  require(bool(x), "fixture");
  return std::move(x->index);
}
UpperImage page(Bound low, Bound high, uint8_t level, r_addr child, ExtentRef ref = {}) {
  UpperImage p;
  p.level = level;
  p.high = high;
  p.right = high ? child : r_addr::Null();
  p.entries.push_back({low, ref, child});
  return p;
}
void terminal_ref_cache_contract() {
  TerminalRefSlot slot;
  auto ref = [](uint32_t n) {
    return ExtentRef::fixed(address(0, 16384 + uint64_t(n - 1) * 8), n, 64);
  };
  slot.initialize(ref(1), 2);
  TerminalRefSlot::Snapshot first;
  require(slot.read(first), "slot initial read");
  std::atomic_bool finished = false, bad = false;
  std::thread writer([&] {
    for (uint32_t n = 2; n <= 20000; ++n)
      if (!slot.update(uint64_t(n) * 2, ref(n - 1), ref(n)))
        bad = true;
    finished = true;
  });
  do {
    TerminalRefSlot::Snapshot s;
    if (slot.read(s) &&
        (s.ref != ref(s.ref.generation) || s.version != uint64_t(s.ref.generation) * 2))
      bad = true;
  } while (!finished.load());
  writer.join();
  require(!bad, "atomic Ref torn/failed publication");
  require(!slot.invalidate(first) && !slot.update(2, ref(1), ref(2)),
          "old invalidation/update won");
  SharedCache cache(4096, 4096, 512);
  UpperImage p;
  p.version_lock = 2;
  p.high = Bound("z");
  p.right = address(0, 8192);
  p.entries = {{Bound("a"), ref(1), {}}, {Bound("m"), ref(2), {}}, {Bound("t"), ref(3), {}}};
  const auto owner = address(0, 4096);
  cache.fill_upper(owner, p);
  auto old = cache.upper("m");
  require(SharedCache::terminal_ref(old, 1) == ref(2), "cached Ref initial");
  auto *identity = old.value.get();
  const auto allocated = old.value->memory->allocated.load();
  require(cache.update_terminal_ref(owner, 4, Bound("m"), ref(2), ref(4)), "Ref update failed");
  auto latest = cache.page_by_address(owner, "m", 0);
  require(latest.value.get() == identity && latest.value->memory->allocated.load() == allocated,
          "ordinary update allocated/replaced skeleton");
  require(SharedCache::terminal_ref(latest, 1) == ref(4) && !cache.invalidate(old),
          "old hint invalidated new Ref");
  cache.fill_upper(owner, p); // Late whole-page snapshot cannot undo slot update.
  auto same = cache.upper("m");
  require(SharedCache::terminal_ref(same, 1) == ref(4), "old page overwrote Ref");
  require(!cache.update_terminal_ref(owner, 2, Bound("m"), ref(2), ref(5)), "old version updated");
  require(cache.invalidate(latest), "current slot invalidation failed");
  auto remaining = cache.upper("a");
  require(SharedCache::terminal_ref(remaining, 0) == ref(1), "unrelated slot discarded");
  p.version_lock = 4;
  p.entries[1].ref = ref(4);
  cache.fill_upper(owner, p);
  auto refreshed = cache.upper("m");
  require(SharedCache::terminal_ref(refreshed, 1) == ref(4), "invalid slot did not refill");
  p.version_lock = 6;
  p.entries.insert(p.entries.begin() + 2, {Bound("n"), ref(5), {}});
  cache.fill_upper(owner, p);
  auto structural = cache.upper("n");
  require(structural.value.get() != identity &&
              SharedCache::terminal_ref(structural, 2) == ref(5) && !cache.invalidate(refreshed),
          "structural rebuild/old-pointer invalidation");
  std::cout << "Compact terminal atomic Ref PASS "
               "torn/old-update/old-invalidate/no-allocation/structural-refill\n";
}

void cache_split_policy() {
  SharedCache c(1024, 384, 512);
  CacheEffects ie, te;
  auto internal = page(Bound("a"), Bound("z"), 1, address(0, 8192));
  auto terminal =
      page(Bound("a"), Bound("z"), 0, {}, fixture(address(0, 16384), Bound("a"), Bound("z")).ref);
  c.fill_upper(address(0, 4096), internal, &ie);
  c.fill_upper(address(0, 8192), terminal, &te);
  auto t = c.upper("b");
  require(t && t.value->kind == SharedCache::Kind::UpperTerminal, "terminal range priority");
  auto old = c.page_by_address(address(0, 8192), "b", 0);
  terminal.version_lock = 2;
  c.fill_upper(address(0, 8192), terminal, &te);
  require(!c.invalidate(old), "old terminal cannot delete replacement");
  c.fill_upper(address(0, 12288), terminal, &te);
  require(c.page_by_address(address(0, 4096), "b", 1) &&
              !c.page_by_address(address(0, 8192), "b", 0) &&
              c.page_by_address(address(0, 12288), "b", 0),
          "terminal replacement preserves internal");
  c.fill_upper(address(0, 20480), internal, &ie);
  auto p = c.audit_pools_quiescent();
  require(p.internal == 2 && !p.terminal && p.upper_charge == 1024,
          "internal evicts terminal first");
  c.fill_upper(address(0, 24576), internal, &ie);
  p = c.audit_pools_quiescent();
  require(p.internal == 2 && p.upper_charge == 1024 && ie.internal_victims == 1,
          "internal is bounded");
  c.fill_upper(address(0, 28672), terminal, &te);
  require(!c.page_by_address(address(0, 28672), "b", 0) && te.rejected > 0,
          "terminal cannot evict protected internal");

  auto ranges = c.counters().range_nodes;
  std::vector<SharedCache::Handle> dirs;
  for (int i = 0; i < 4; ++i)
    dirs.push_back(
        c.fill_directory(fixture(address(1, 16384 + i * 16384), Bound("a"), Bound("z"))));
  require(c.counters().range_nodes == ranges && c.audit_pools_quiescent().directory == 4,
          "Directory Hash has no range nodes");
  auto hot = dirs[0];
  (void)c.use_directory(hot, DirectoryUse::Get);
  auto cold = dirs[1];
  (void)c.use_directory(cold, DirectoryUse::ScanContinuation);
  CacheEffects demand_effect;
  auto added = c.fill_directory(fixture(address(1, 81920), Bound("a"), Bound("z")),
                                DirectoryUse::Get, &demand_effect);
  uint64_t cold_missing = 0;
  for (size_t i = 1; i < dirs.size(); ++i)
    cold_missing += !c.directory(dirs[i].value->address);
  require(added.entry && c.directory(hot.value->address) && cold_missing == 1 &&
              demand_effect.directory_victims == 1 && !demand_effect.terminal_victims &&
              !demand_effect.internal_victims,
          "Directory demand evicts cold Directory only");
  auto nodes = c.counters().hash_nodes;
  CacheEffects low;
  auto temp = c.fill_directory(fixture(address(1, 98304), Bound("a"), Bound("z")),
                               DirectoryUse::Rebuild, &low);
  require(temp && !temp.entry && low.rejected == 1 && c.counters().hash_nodes == nodes,
          "low Directory reject before Hash ghost");
  auto before = c.heat_quiescent(hot);
  (void)c.directory(hot.value->address);
  require(c.heat_quiescent(hot) == before, "raw Hash lookup does not heat");
  c.audit_pools_quiescent();
  require(ie.attempts == ie.admitted + ie.rejected + ie.deduplicated &&
              te.attempts == te.admitted + te.rejected + te.deduplicated,
          "Upper admission accounting");
  const auto live = c.live_counters(), full = c.counters();
  require(live.upper_live_bytes == full.upper_live_bytes &&
              live.directory_live_bytes == full.directory_live_bytes &&
              live.evictions == full.evictions && live.range_nodes == 0 && live.hash_nodes == 0,
          "atomic-only live counters changed values/scanned structure");
  std::cout << "r3_cache terminal/internal/70-30/hash-only/bounded PASS\n";
}
void concurrent_directory_budget() {
  SharedCache c(1 << 20, 384, 512);
  std::array<SharedCache::Handle, 8> views;
  std::array<CacheEffects, 8> out;
  std::barrier start(8);
  std::atomic_bool bad = false;
  std::vector<std::thread> ts;
  for (size_t i = 0; i < 8; ++i)
    ts.emplace_back([&, i] {
      try {
        start.arrive_and_wait();
        views[i] =
            c.fill_directory(fixture(address(i % 2, 65536 + i * 16384), Bound("a"), Bound("z")),
                             DirectoryUse::Rebuild, &out[i]);
      } catch (...) {
        bad = true;
      }
    });
  for (auto &t : ts)
    t.join();
  require(!bad, "concurrent Directory fill");
  uint64_t admitted = 0, rejected = 0;
  for (auto &e : out) {
    admitted += e.admitted;
    rejected += e.rejected;
  }
  auto p = c.audit_pools_quiescent();
  require(admitted == 4 && rejected == 4 && p.directory == 4 && p.directory_charge == 384 &&
              c.counters().hash_nodes == 4,
          "concurrent Directory budget/no ghosts");
}
struct UpperFixture {
  MemoryIo io;
  Options options;
  std::unique_ptr<Index> index;
  r_addr root, child, left_leaf, right_leaf;
  ExtentImage left, right;
  UpperImage root_page, child_page, left_page, right_page;
  UpperFixture() {
    io.delay_writes = false;
    options.layout.extent_bytes = 2048;
    options.layout.delta_capacity = 512;
    options.layout.upper_page_bytes = 512;
    options.layout.max_key_bytes = 32;
    index = std::make_unique<Index>(
        options, std::vector<std::vector<ArenaRegion>>{{{address(0, 4096), 48 << 20}}});
    io.run(index->initialize(io));
    root = index->upper.root();
    auto &a = *index->arenas[0];
    auto la = a.allocate(options.layout.extent_bytes, options.layout.extent_bytes);
    auto ra = a.allocate(options.layout.extent_bytes, options.layout.extent_bytes);
    auto l = encode_extent(std::vector<Record>{{"b", "B"}}, std::nullopt, Bound("m"), la, ra, 2,
                           options.layout);
    auto r = encode_extent(std::vector<Record>{{"t", "T"}}, Bound("m"), std::nullopt, ra, {}, 2,
                           options.layout);
    require(l && r, "Extent fixtures");
    left = std::move(*l);
    right = std::move(*r);
    for (auto *e : {&left, &right}) {
      auto open = Control::make(2, ExtentState::Open);
      std::memcpy(e->bytes.data(), &open, 8);
      io.run(io.write(e->index.ref.extent_addr, e->bytes.data(), e->bytes.size(),
                      Purpose::Publication));
    }
    auto alloc = [&] { return a.allocate(512, 512, AllocationKind::UpperPage); };
    child = alloc();
    left_leaf = alloc();
    right_leaf = alloc();
    left_page.version_lock = 2;
    left_page.high = Bound("m");
    left_page.right = right_leaf;
    left_page.entries = {{std::nullopt, left.index.ref, {}}};
    right_page.version_lock = 2;
    right_page.entries = {{Bound("m"), right.index.ref, {}}};
    child_page.level = 1;
    child_page.version_lock = 2;
    child_page.entries = {{std::nullopt, {}, left_leaf}, {Bound("m"), {}, right_leaf}};
    root_page.level = 2;
    root_page.version_lock = 2;
    root_page.entries = {{std::nullopt, {}, child}};
    write(root, root_page);
    write(child, child_page);
    write(left_leaf, left_page);
    write(right_leaf, right_page);
    index->begin_read_phase_after_join();
    index->clear_cache_after_join();
  }
  void write(r_addr a, const UpperImage &p) {
    auto w = encode_upper(p, 512);
    require(bool(w), "Upper encode");
    io.run(io.write(a, w->data(), w->size(), Purpose::Upper));
  }
  void block() {
    for (int i = 0; i < 64; ++i) {
      auto a = address(0, (50 << 20) + i * 512);
      auto p = page(Bound("c"), Bound("d"), 0, a,
                    fixture(address(1, 16384 + i * 16384), Bound("c"), Bound("d")).ref);
      index->cache.fill_upper(a, p);
      auto h = index->cache.page_by_address(a, "c", 0);
      index->cache.invalidate(h);
    }
  }
};
void upper_terminal_routes() {
  {
    UpperFixture f;
    f.index->cache.fill_upper(f.left_leaf, f.left_page);
    auto q = f.io.run(f.index->upper.lookup(f.io, "b"));
    require(q.ref == f.left.index.ref && q.metrics.range_terminal_hits == 1 &&
                !q.metrics.address_probes && !q.metrics.upper_remote_pages,
            "terminal range hit returns ExtentRef");
  }
  {
    UpperFixture f;
    f.block();
    f.index->cache.fill_upper(f.root, f.root_page);
    f.index->cache.fill_upper(f.child, f.child_page);
    f.index->cache.fill_upper(f.left_leaf, f.left_page);
    auto q = f.io.run(f.index->upper.lookup(f.io, "b"));
    require(q.ref == f.left.index.ref && q.metrics.range_caps == 1 && q.metrics.address_hits == 3 &&
                q.metrics.address_internal_hits == 2 && q.metrics.address_terminal_hits == 1 &&
                q.metrics.cap_recovered_lookups == 1 && !q.metrics.upper_remote_pages,
            "cap recovers through internal+terminal address pages");
  }
  {
    UpperFixture f;
    f.index->cache.clear_quiescent();
    // Tiny isolated cache: internal fills it; terminal admission must fail but
    // the stable remote page remains the current lookup result.
    SharedCache tiny(512, 512, 512);
    tiny.fill_upper(f.root, f.root_page);
    auto root = tiny.page_by_address(f.root, "b", 2);
    require(bool(root), "tiny root");
    auto p = tiny.audit_pools_quiescent();
    require(p.internal == 1 && !p.terminal, "tiny internal only");
    CacheEffects te;
    tiny.fill_upper(f.left_leaf, f.left_page, &te);
    require(te.rejected == 1 && !tiny.page_by_address(f.left_leaf, "b", 0),
            "failed terminal admission is bounded");
  }
  {
    UpperFixture f;
    auto old = f.left_page;
    old.version_lock = 0;
    f.index->cache.fill_upper(f.left_leaf, old);
    auto guard = f.index->cache.page_by_address(f.left_leaf, "b", 0);
    f.index->cache.fill_upper(f.left_leaf, f.left_page);
    require(!f.index->cache.invalidate(guard) &&
                f.index->cache.page_by_address(f.left_leaf, "b", 0),
            "terminal version replacement exact identity");
  }
  {
    UpperFixture f;
    auto stale = f.child_page;
    stale.version_lock = 0;
    stale.entries = {{std::nullopt, {}, f.left_leaf}};
    f.index->cache.fill_upper(f.root, f.root_page);
    f.index->cache.fill_upper(f.child, stale);
    auto q = f.io.run(f.index->upper.lookup(f.io, "t"));
    require(q.ref == f.right.index.ref && q.metrics.range_internal_hits == 1 &&
                q.metrics.upper_remote_pages == 2,
            "stale internal hint corrected by terminal right-link");
    Client c(*f.index, f.io, 0);
    require(f.io.run(c.get("t")) == std::optional<std::string>("T"), "right-link exact Get");
  }
  std::cout << "r3_upper terminal range/address/version/failure/right-link PASS\n";
}
task<> insert_source(Client &c, int source, int sources, int n) {
  for (int i = source; i < n; i += sources)
    co_await c.put(key(i * 2), "v");
}
void index_exact_and_put_no_directory() {
  MemoryIo io;
  io.delay_writes = true;
  Options o;
  o.layout.extent_bytes = 2048;
  o.layout.delta_capacity = 512;
  o.layout.upper_page_bytes = 512;
  o.layout.max_key_bytes = 32;
  o.diagnostic_branches = true;
  std::vector<std::vector<ArenaRegion>> regions;
  for (int s = 0; s < 64; ++s)
    regions.push_back({{address(0, 4096 + uint64_t(s) * (1 << 19)), 1 << 19}});
  Index index(o, regions);
  io.run(index.initialize(io));
  std::vector<std::unique_ptr<Client>> clients;
  std::vector<std::shared_ptr<MemoryIo::Completion<void>>> tasks;
  for (int s = 0; s < 64; ++s)
    clients.push_back(std::make_unique<Client>(index, io, s));
  for (int s = 0; s < 64; ++s)
    tasks.push_back(io.launch(insert_source(*clients[s], s, 64, 2048)));
  for (auto &t : tasks)
    io.finish(t);
  std::array<uint64_t, 3> put_classes{};
  uint64_t diagnostic_puts = 0, diagnostic_rebuilds = 0;
  for (const auto &client : clients) {
    diagnostic_puts += client->stats.diagnostic_put_requests;
    diagnostic_rebuilds += client->stats.diagnostic_rebuild_events;
    for (size_t i = 0; i < put_classes.size(); ++i)
      put_classes[i] += client->stats.put_branch[i].operations;
  }
  require(diagnostic_puts == 2048 &&
              std::accumulate(put_classes.begin(), put_classes.end(), 0ULL) == diagnostic_puts &&
              put_classes[size_t(PutBranchClass::Ordinary)] > 0 &&
              put_classes[size_t(PutBranchClass::MaintenanceExecutor)] > 0 &&
              put_classes[size_t(PutBranchClass::MaintenanceWaiter)] > 0 && diagnostic_rebuilds > 0,
          "P0 concurrent Put ordinary/executor/waiter classification");
  uint64_t put_dir = 0;
  for (auto &c : clients)
    put_dir += c->stats.put_directory_lookups + c->stats.put_directory_reads +
               c->stats.put_directory_admissions;
  require(!put_dir && io.read_calls[size_t(Purpose::Directory)] == 0,
          "Put route has no Directory lookup/read/admit");
  index.begin_read_phase_after_join();
  index.clear_cache_after_join();
  auto &c = *clients[0];
  for (int i = 0; i < 2048; ++i)
    require(io.run(c.get(key(i * 2))) == std::optional<std::string>("v"), "full Get");
  for (int start = 0; start < 4100; start += 73)
    for (auto mode : {ScanMode::Sequential, ScanMode::CountPlanned}) {
      auto got = io.run(c.scan(key(start), 256, mode));
      size_t first = (start + 1) / 2;
      size_t expected = first >= 2048 ? 0 : std::min<size_t>(256, 2048 - first);
      require(got.size() == expected, "Scan count");
      for (size_t j = 0; j < got.size(); ++j)
        require(got[j].key == key(2 * (first + j)) && got[j].value == "v", "Scan exact");
    }
  auto comp = index.cache.snapshot_composition_quiescent();
  auto pools = index.cache.audit_pools_quiescent();
  require(pools.internal && pools.terminal && comp.directory_pages &&
              comp.total_charge <= 100ULL << 20,
          "R3 Upper and Directory composition");
  std::cout << "r3_index 64source put_dir=0 exact_get_scan/continuation PASS\n";
}

void failed_terminal_update_hides_old_version() {
  SharedCache::TestHooks hooks;
  SharedCache c(1024, 512, 512, true, true, &hooks);
  c.fill_upper(address(0, 4096), page(Bound("a"), Bound("z"), 1, address(0, 12288)));
  auto old_page =
      page(Bound("a"), Bound("z"), 0, {}, fixture(address(0, 16384), Bound("a"), Bound("z")).ref);
  c.fill_upper(address(0, 8192), old_page);
  auto old = c.page_by_address(address(0, 8192), "b", 0);
  require(bool(old), "old terminal");
  std::latch held(1), release(1);
  std::thread owner([&] {
    auto lock = c.lock_entry_for_test(old);
    held.count_down();
    release.wait();
  });
  held.wait();
  auto current = old_page;
  current.version_lock = 2;
  current.high = Bound("m");
  current.right = address(0, 16384);
  CacheEffects effects;
  c.fill_upper(address(0, 8192), current, &effects);
  require(effects.rejected == 1 && !c.page_by_address(address(0, 8192), "b", 0),
          "failed newer admission left old terminal searchable");
  release.count_down();
  owner.join();
  c.fill_upper(address(0, 8192), current, &effects);
  auto now = c.page_by_address(address(0, 8192), "b", 0);
  require(now && now.value->version == 2 && now.value->page.high == Bound("m"),
          "new terminal not admitted after lock cleared");
  c.audit_pools_quiescent();
}

void terminal_reject_still_serves_lookup() {
  MemoryIo io;
  io.delay_writes = false;
  IndexLayoutConfig cfg;
  cfg.extent_bytes = 2048;
  cfg.delta_capacity = 512;
  cfg.upper_page_bytes = 512;
  cfg.max_key_bytes = 32;
  SharedCache cache(512, 512, 512);
  SourceArena arena({{address(0, 4096), 1 << 20}});
  auto ref = fixture(address(0, 2 << 20), std::nullopt, std::nullopt).ref;
  Upper upper(cfg, cache);
  io.run(upper.initialize(io, arena, ref));
  cache.fill_upper(address(0, 3 << 20), page(Bound("z"), std::nullopt, 1, address(0, 4 << 20)));
  auto q = io.run(upper.lookup(io, "b"));
  require(q.ref == ref && q.metrics.upper_remote_pages == 1 &&
              q.metrics.upper_admission.rejected == 1 && !q.cached,
          "failed terminal admission still serves current stable lookup");
}
void stale_terminal_token_redirect() {
  MemoryIo io;
  io.delay_writes = false;
  Options o;
  o.layout.extent_bytes = 2048;
  o.layout.delta_capacity = 512;
  o.layout.upper_page_bytes = 512;
  o.layout.max_key_bytes = 32;
  Index index(o, {{{address(0, 4096), 16 << 20}}, {{address(0, 20 << 20), 16 << 20}}});
  io.run(index.initialize(io));
  Client a(index, io, 0), b(index, io, 1);
  io.run(a.put("b", "B"));
  require(io.run(a.force_rebuild("b")), "prepare Base");
  (void)io.run(index.upper.lookup(io, "b"));
  bool held = false;
  io.hook = [&](const MemoryIo::Event &e) -> std::string {
    if (!held && e.kind == MemoryIo::EventKind::BeforeReserve) {
      held = true;
      return "old-terminal";
    }
    return {};
  };
  auto writer = io.launch(b.put("c", "C"));
  require(io.parked("old-terminal"), "old token gate");
  require(io.run(a.force_rebuild("b")), "replace owner");
  io.release("old-terminal");
  io.finish(writer);
  io.hook = {};
  require(b.stats.failed_reservations > 0, "old terminal token did not hit closed/redirect owner");
  index.begin_read_phase_after_join();
  require(io.run(a.get("b")) == std::optional<std::string>("B") &&
              io.run(a.get("c")) == std::optional<std::string>("C"),
          "redirect token lost update");
}

IoCounters total_io(const IoStats &s) {
  IoCounters out;
  for (auto &x : s.by) {
    out.reads += x.reads;
    out.read_bytes += x.read_bytes;
    out.completions += x.completions;
    out.stages += x.stages;
  }
  return out;
}
Options q1_options() {
  Options o;
  o.layout.extent_bytes = 2048;
  o.layout.delta_capacity = 512;
  o.layout.upper_page_bytes = 512;
  o.layout.max_key_bytes = 32;
  return o;
}
void p0_range_miss_reasons() {
  SharedCache cache(1 << 20, 1 << 20, 512);
  SharedCache::UpperProbe probe;
  probe.measure_time = true;
  require(!cache.upper("m", &probe) && probe.miss_reason == RangeMissReason::NoEntry &&
              probe.candidates == 0,
          "P0 empty Range miss reason");
  std::vector<SharedCache::Handle> stale;
  for (uint64_t i = 0; i < 65; ++i) {
    auto p = page(Bound("a"), Bound("z"), 0, {},
                  fixture(address(0, 1 << 20), Bound("a"), Bound("z")).ref);
    cache.fill_upper(address(0, 4096 + i * 4096), p);
    auto h = cache.page_by_address(address(0, 4096 + i * 4096), "m", 0);
    require(bool(h), "P0 stale Range fixture");
    stale.push_back(h);
    require(cache.invalidate(h), "P0 invalidate Range fixture");
  }
  probe = {};
  probe.measure_time = true;
  require(!cache.upper("m", &probe) && probe.miss_reason == RangeMissReason::CandidateLimit &&
              probe.candidates == SharedCache::kUpperCandidateBudget &&
              probe.invalid_candidates == SharedCache::kUpperCandidateBudget,
          "P0 candidate-limit Range miss reason");
  SharedCache one(1 << 20, 1 << 20, 512);
  auto p =
      page(Bound("a"), Bound("z"), 0, {}, fixture(address(0, 1 << 20), Bound("a"), Bound("z")).ref);
  one.fill_upper(address(0, 4096), p);
  auto h = one.page_by_address(address(0, 4096), "m", 0);
  require(one.invalidate(h), "P0 one rejected fixture");
  probe = {};
  require(!one.upper("m", &probe) && probe.miss_reason == RangeMissReason::RejectedCandidate &&
              probe.invalid_candidates == 1,
          "P0 rejected-candidate Range miss reason");
}
void p0_get_diagnostic_contract() {
  MemoryIo io;
  io.delay_writes = false;
  auto o = q1_options();
  o.diagnostic_branches = true;
  o.diagnostic_timing = true;
  o.diagnostic_sample_log2 = 0;
  Index index(o, {{{address(0, 4096), 16 << 20}}});
  io.run(index.initialize(io));
  Client c(index, io, 0);
  io.run(c.put("a", "A"));
  io.run(c.put("b", std::string(31, 'B')));
  index.begin_read_phase_after_join();
  index.clear_cache_after_join();
  require(io.run(c.get("a")) == std::optional<std::string>("A") &&
              io.run(c.get("a")) == std::optional<std::string>("A") && !io.run(c.get("z")),
          "P0 diagnostic Get results");
  uint64_t branch_ops = 0, branch_success = 0, branch_absent = 0, joint_ops = 0;
  for (const auto &cost : c.stats.get_branch) {
    branch_ops += cost.operations;
    branch_success += cost.successes;
    branch_absent += cost.absent;
  }
  for (const auto &cost : c.stats.get_joint)
    joint_ops += cost.operations;
  require(branch_ops == joint_ops && joint_ops == 3 && branch_success == 2 && branch_absent == 1 &&
              c.stats.diagnostic_get_requests == 3 && c.stats.diagnostic_get_samples == 3 &&
              c.stats.get_latency_samples.size() == 3,
          "P0 Get branch/sample conservation");
  for (const auto &sample : c.stats.get_latency_samples)
    require(sample.e2e_ns >= sample.upper_await_ns && sample.e2e_ns >= sample.context_await_ns &&
                sample.e2e_ns >= sample.payload_await_ns && sample.e2e_ns >= sample.local_parse_ns,
            "P0 Get inclusive timing");

  MemoryIo off_io;
  off_io.delay_writes = false;
  auto off_options = q1_options();
  Index off(off_options, {{{address(0, 4096), 16 << 20}}});
  off_io.run(off.initialize(off_io));
  Client off_client(off, off_io, 0);
  off_io.run(off_client.put("a", "A"));
  off.begin_read_phase_after_join();
  require(off_io.run(off_client.get("a")) == std::optional<std::string>("A") &&
              off_client.stats.diagnostic_get_requests == 0 &&
              off_client.stats.diagnostic_get_samples == 0 &&
              off_client.stats.get_latency_samples.empty(),
          "P0 diagnostics disabled by default");
}
struct R4Delta {
  uint64_t accepted_records, accepted_bytes, invalid_positions, targeted_unique, header_reads,
      header_bytes, full_reads, full_bytes, retry_rounds, crc_waits;
};
R4Delta r4_delta(const ClientStats &a, const ClientStats &b) {
  return {a.rebuild_snapshot_accepted_records - b.rebuild_snapshot_accepted_records,
          a.rebuild_snapshot_accepted_bytes - b.rebuild_snapshot_accepted_bytes,
          a.rebuild_snapshot_invalid_positions - b.rebuild_snapshot_invalid_positions,
          a.rebuild_targeted_unique_records - b.rebuild_targeted_unique_records,
          a.rebuild_targeted_header_reads - b.rebuild_targeted_header_reads,
          a.rebuild_targeted_header_read_bytes - b.rebuild_targeted_header_read_bytes,
          a.rebuild_targeted_full_reads - b.rebuild_targeted_full_reads,
          a.rebuild_targeted_full_read_bytes - b.rebuild_targeted_full_read_bytes,
          a.rebuild_targeted_retry_rounds - b.rebuild_targeted_retry_rounds,
          a.rebuild_targeted_crc_waits - b.rebuild_targeted_crc_waits};
}
void require_r4_io(const R4Delta &d, const MemoryIo &io, uint64_t rebuilds, uint64_t extent_bytes) {
  const auto &delta = io.stats.by[size_t(Purpose::Delta)];
  const auto &publication = io.stats.by[size_t(Purpose::Publication)];
  require(d.invalid_positions == d.targeted_unique &&
              d.header_reads == d.targeted_unique + d.retry_rounds &&
              d.header_bytes == sizeof(RecordHeader) * d.header_reads &&
              d.full_reads >= d.targeted_unique && d.full_reads <= d.header_reads &&
              d.crc_waits == d.retry_rounds && delta.reads == d.header_reads + d.full_reads &&
              delta.read_bytes == d.header_bytes + d.full_bytes && publication.reads >= rebuilds &&
              publication.read_bytes >= rebuilds * extent_bytes,
          "R4 model/actual IO accounting");
}
void r4_all_ready_snapshot() {
  MemoryIo io;
  io.delay_writes = false;
  auto o = q1_options();
  Index index(o, {{{address(0, 4096), 16 << 20}}});
  io.run(index.initialize(io));
  Client c(index, io, 0);
  std::vector<Record> records{{"a", "A"}, {"b", std::string(19, 'B')}, {"c", std::string(73, 'C')}};
  uint64_t bytes = 0;
  for (const auto &r : records) {
    bytes += encode_record(r, o.layout).size();
    io.run(c.put(r.key, r.value));
  }
  auto before = c.stats;
  io.stats = {};
  require(io.run(c.force_rebuild("a")), "R4 all-ready rebuild");
  auto delta = r4_delta(c.stats, before);
  require(delta.accepted_records == records.size() && delta.accepted_bytes == bytes &&
              !delta.invalid_positions && !delta.targeted_unique && !delta.header_reads &&
              !delta.header_bytes && !delta.full_reads && !delta.full_bytes &&
              !delta.retry_rounds && !delta.crc_waits,
          "R4 all-ready snapshot must avoid extra Delta READ");
  require_r4_io(delta, io, 1, o.layout.extent_bytes);
  std::cout << "r4_all_ready accepted=" << delta.accepted_records
            << " delta_reads=" << io.stats.by[size_t(Purpose::Delta)].reads << "\n";
  index.begin_read_phase_after_join();
  for (const auto &r : records)
    require(io.run(c.get(r.key)) == std::optional<std::string>(r.value), "R4 all-ready exact");
}
enum class R4Damage { Empty, PartialHeader, PartialBody, BadCrc };
void r4_one_delayed(R4Damage damage) {
  MemoryIo io;
  io.delay_writes = false;
  auto o = q1_options();
  Index index(o, {{{address(0, 4096), 16 << 20}}, {{address(0, 20 << 20), 16 << 20}}});
  io.run(index.initialize(io));
  Client owner(index, io, 0), writer(index, io, 1);
  std::vector<Record> ready{{"a", "A"}, {"b", std::string(29, 'B')}};
  uint64_t ready_bytes = 0;
  for (const auto &r : ready) {
    ready_bytes += encode_record(r, o.layout).size();
    io.run(owner.put(r.key, r.value));
  }
  Record delayed{"c", std::string(77, 'C')};
  Bytes wire = encode_record(delayed, o.layout);
  bool writer_held = false, targeted_held = false;
  r_addr write_addr{};
  io.hook = [&](const MemoryIo::Event &e) -> std::string {
    if (!writer_held && e.kind == MemoryIo::EventKind::BeforeWrite && e.purpose == Purpose::Delta) {
      writer_held = true;
      write_addr = e.addr;
      return "r4-writer";
    }
    const bool header_gate = damage == R4Damage::Empty || damage == R4Damage::PartialHeader;
    if (writer_held && !targeted_held && e.purpose == Purpose::Delta &&
        e.kind == MemoryIo::EventKind::AfterRead &&
        e.bytes == (header_gate ? sizeof(RecordHeader) : wire.size())) {
      targeted_held = true;
      return "r4-targeted";
    }
    return {};
  };
  auto pending_writer = io.launch(writer.put(delayed.key, delayed.value));
  io.drive_until([&] { return io.parked("r4-writer"); });
  if (damage == R4Damage::PartialHeader) {
    std::memcpy(io.at(write_addr, 4), wire.data(), 4);
  } else if (damage == R4Damage::PartialBody) {
    std::memcpy(io.at(write_addr, 20), wire.data(), 20);
  } else if (damage == R4Damage::BadCrc) {
    std::memcpy(io.at(write_addr, wire.size()), wire.data(), wire.size());
    io.at(write_addr, wire.size())[wire.size() - 1] ^= 1;
  }
  auto before = owner.stats;
  io.stats = {};
  auto rebuild = io.launch(owner.force_rebuild("a"));
  io.drive_until([&] { return io.parked("r4-targeted"); });
  // Publish the reserved record before allowing the stale targeted image to
  // be decoded. The stale image must still fail closed and force a retry.
  io.release("r4-writer");
  io.release("r4-targeted");
  require(io.finish(rebuild), "R4 delayed rebuild");
  io.finish(pending_writer);
  io.hook = {};
  auto delta = r4_delta(owner.stats, before);
  require(delta.accepted_records == ready.size() && delta.accepted_bytes == ready_bytes &&
              delta.invalid_positions == 1 && delta.targeted_unique == 1 &&
              delta.header_reads == 2 && delta.full_reads >= 1 && delta.retry_rounds == 1 &&
              delta.crc_waits == 1,
          "R4 one delayed/partial/corrupt targeted retry");
  require_r4_io(delta, io, 1, o.layout.extent_bytes);
  std::cout << "r4_delayed damage=" << int(damage) << " accepted=" << delta.accepted_records
            << " targeted=" << delta.targeted_unique << " header_reads=" << delta.header_reads
            << " full_reads=" << delta.full_reads << " retry_rounds=" << delta.retry_rounds << "\n";
  index.begin_read_phase_after_join();
  for (const auto &r : ready)
    require(io.run(owner.get(r.key)) == std::optional<std::string>(r.value),
            "R4 delayed ready exact");
  require(io.run(owner.get(delayed.key)) == std::optional<std::string>(delayed.value),
          "R4 delayed record exact");
}
void r4_split_and_ordinary() {
  MemoryIo io;
  io.delay_writes = false;
  auto o = q1_options();
  o.diagnostic_branches = true;
  o.diagnostic_timing = true;
  o.diagnostic_sample_log2 = 0;
  Index index(o, {{{address(0, 4096), 48 << 20}}});
  io.run(index.initialize(io));
  Client c(index, io, 0);
  ClientStats zero{};
  constexpr int records = 1024;
  for (int i = 0; i < records; ++i)
    io.run(c.put(key(2 * i), std::string(1 + i % 83, char('a' + i % 26))));
  auto delta = r4_delta(c.stats, zero);
  require(c.stats.rebuilds > 0 && c.stats.ordinary_rebuilds > 0 && c.stats.extent_splits > 0 &&
              delta.accepted_records > 0 && !delta.targeted_unique,
          "R4 ordinary/split rebuild coverage");
  const uint64_t put_ops =
      c.stats.put_branch[size_t(PutBranchClass::Ordinary)].operations +
      c.stats.put_branch[size_t(PutBranchClass::MaintenanceExecutor)].operations +
      c.stats.put_branch[size_t(PutBranchClass::MaintenanceWaiter)].operations;
  const uint64_t rebuild_events = c.stats.rebuild_event[size_t(RebuildClass::Ordinary)].events +
                                  c.stats.rebuild_event[size_t(RebuildClass::Split)].events;
  require(put_ops == records && c.stats.diagnostic_put_requests == records &&
              c.stats.diagnostic_put_samples == records &&
              c.stats.put_latency_samples.size() == records && rebuild_events == c.stats.rebuilds &&
              c.stats.diagnostic_rebuild_events == c.stats.rebuilds &&
              c.stats.diagnostic_rebuild_samples == c.stats.rebuilds &&
              c.stats.rebuild_event_samples.size() == c.stats.rebuilds,
          "P0 Put/rebuild event/sample conservation");
  uint64_t put_attempts = 0, put_rejections = 0, put_state_waits = 0, rebuilt_extents = 0;
  for (const auto &cost : c.stats.put_branch) {
    put_attempts += cost.attempts;
    put_rejections += cost.failed_reservations;
    put_state_waits += cost.state_waits;
  }
  for (const auto &cost : c.stats.rebuild_event) {
    require(cost.input_index_bytes ==
                    cost.input_index_header_bytes + cost.input_fixed_group_dir_entry_bytes +
                        cost.input_group_pivot_bytes + cost.input_low_fence_bytes +
                        cost.input_high_fence_bytes + cost.input_index_padding_bytes &&
                cost.input_index_header_bytes == 64 * cost.events,
            "P0 rebuild aggregate index byte components");
    rebuilt_extents += cost.output_extents;
  }
  for (const auto &sample : c.stats.rebuild_event_samples)
    require(sample.input_index_bytes ==
                    sample.input_index_header_bytes + sample.input_fixed_group_dir_entry_bytes +
                        sample.input_group_pivot_bytes + sample.input_low_fence_bytes +
                        sample.input_high_fence_bytes + sample.input_index_padding_bytes &&
                sample.input_index_header_bytes == 64,
            "P0 rebuild sample index byte components");
  require(
      c.stats.control_reason[size_t(ControlReason::MfaaAccepted)].events +
                  c.stats.control_reason[size_t(ControlReason::MfaaRejected)].events ==
              put_attempts &&
          c.stats.control_reason[size_t(ControlReason::MfaaRejected)].events == put_rejections &&
          c.stats.control_reason[size_t(ControlReason::SealBoundaryWrite)].events ==
              c.stats.rebuilds &&
          c.stats.control_reason[size_t(ControlReason::OpenFreshRead)].events >= rebuilt_extents &&
          c.stats.control_reason[size_t(ControlReason::OpenFreshCas)].events >= rebuilt_extents &&
          c.stats.control_reason[size_t(ControlReason::WaitProgressRead)].events ==
              put_rejections + put_state_waits,
      "P0 Load control reason event conservation");
  require_r4_io(delta, io, c.stats.rebuilds, o.layout.extent_bytes);
  std::cout << "r4_rebuild_shapes rebuilds=" << c.stats.rebuilds
            << " ordinary=" << c.stats.ordinary_rebuilds << " splits=" << c.stats.extent_splits
            << " accepted=" << delta.accepted_records << "\n";
  index.begin_read_phase_after_join();
  for (int i = 0; i < records; ++i)
    require(io.run(c.get(key(2 * i))) ==
                std::optional<std::string>(std::string(1 + i % 83, char('a' + i % 26))),
            "R4 split/ordinary exact Get");
  auto scan = io.run(c.scan(key(333), 256, ScanMode::CountPlanned));
  require(scan.size() == 256 && scan.front().key == key(334), "R4 split/ordinary exact Scan");
  uint64_t scan_ops = 0, scan_returns = 0, scan_contexts = 0;
  for (const auto &cost : c.stats.scan_request) {
    scan_ops += cost.operations;
    scan_returns += cost.returned_records;
    scan_contexts += cost.contexts;
  }
  uint64_t context_events = 0;
  for (const auto &cost : c.stats.scan_context)
    context_events += cost.contexts;
  require(scan_ops == 1 && scan_returns == 256 && scan_contexts > 0 &&
              context_events == scan_contexts && c.stats.diagnostic_scan_requests == 1 &&
              c.stats.diagnostic_scan_samples == 1 && c.stats.scan_latency_samples.size() == 1,
          "P0 Scan request/context/sample conservation");
  const auto &scan_sample = c.stats.scan_latency_samples.front();
  require(
      c.stats.scan_request[scan_request_index(scan_sample.route, scan_sample.address)].operations ==
          1,
      "P0 Scan route/address joint classification");
}
void q11_phase_alias_contract() {
  require(index_bench::tree_extent::trace_test::is_scan_phase("scan") &&
              index_bench::tree_extent::trace_test::is_scan_phase("verify_scan") &&
              !index_bench::tree_extent::trace_test::is_scan_phase("load") &&
              !index_bench::tree_extent::trace_test::is_scan_phase("verify_get"),
          "Q1.1 unified Scan phase predicate");
  require(index_bench::tree_extent::trace_test::q1_scan_counters_valid("verify_scan", true) &&
              !index_bench::tree_extent::trace_test::q1_scan_counters_valid("verify_get", true) &&
              !index_bench::tree_extent::trace_test::q1_scan_counters_valid("load", true) &&
              index_bench::tree_extent::trace_test::q1_scan_counters_valid("verify_get", false),
          "Q1.1 phase/counter contract");
  require(index_bench::tree_extent::trace_test::is_get_diagnostic_phase("verify_all") &&
              index_bench::tree_extent::trace_test::is_get_diagnostic_phase("get") &&
              index_bench::tree_extent::trace_test::is_get_diagnostic_phase("verify_get") &&
              !index_bench::tree_extent::trace_test::is_get_diagnostic_phase("load") &&
              !index_bench::tree_extent::trace_test::is_get_diagnostic_phase("scan"),
          "P0 Get diagnostic phase predicate");
}
void q1_combined_delta_base() {
  for (auto mode : {ScanMode::Sequential, ScanMode::CountPlanned}) {
    MemoryIo io;
    io.delay_writes = false;
    auto o = q1_options();
    Index index(o, {{{address(0, 4096), 16 << 20}}});
    io.run(index.initialize(io));
    Client c(index, io, 0);
    io.run(c.put("b", "B"));
    io.run(c.put("d", "D"));
    require(io.run(c.force_rebuild("b")), "Base prep");
    io.run(c.put("b", "B2"));
    io.run(c.put("c", "C"));
    index.begin_read_phase_after_join();
    require(io.run(c.get("b")) == std::optional<std::string>("B2"), "prime caches");
    io.stats = {};
    auto before = c.stats;
    auto got = io.run(c.scan("b", 3, mode));
    require(got == std::vector<Record>({{"b", "B2"}, {"c", "C"}, {"d", "D"}}),
            "combined Scan exact");
    auto sum = total_io(io.stats);
    require(sum.reads == 3 && sum.completions == 2 && sum.stages == 2 &&
                io.stats.by[size_t(Purpose::Header)].reads == 1 &&
                io.stats.by[size_t(Purpose::Delta)].reads == 1 &&
                io.stats.by[size_t(Purpose::Base)].reads == 1,
            "Header then Delta+Base one batch");
    require(c.stats.scan_delta_first_base_combined_batches -
                        before.scan_delta_first_base_combined_batches ==
                    1 &&
                c.stats.scan_delta_first_base_combined_wqes -
                        before.scan_delta_first_base_combined_wqes ==
                    2 &&
                c.stats.scan_delta_first_base_stage_savings -
                        before.scan_delta_first_base_stage_savings ==
                    1 &&
                c.stats.scan_delta_first_base_combined_bytes -
                        before.scan_delta_first_base_combined_bytes ==
                    io.stats.by[size_t(Purpose::Delta)].read_bytes +
                        io.stats.by[size_t(Purpose::Base)].read_bytes,
            "combined counters/WQE/bytes/stage");
  }
}
void q1_single_payload(bool base_only) {
  MemoryIo io;
  io.delay_writes = false;
  auto o = q1_options();
  Index index(o, {{{address(0, 4096), 16 << 20}}});
  io.run(index.initialize(io));
  Client c(index, io, 0);
  io.run(c.put("b", "B"));
  if (base_only)
    require(io.run(c.force_rebuild("b")), "base-only prep");
  index.begin_read_phase_after_join();
  require(io.run(c.get("b")) == std::optional<std::string>("B"), "prime");
  io.stats = {};
  auto before = c.stats;
  auto got = io.run(c.scan("b", 1, ScanMode::CountPlanned));
  require(got == std::vector<Record>({{"b", "B"}}), "single payload exact");
  auto sum = total_io(io.stats);
  require(sum.reads == 2 && sum.completions == 2 && sum.stages == 2 &&
              c.stats.scan_delta_first_base_combined_batches ==
                  before.scan_delta_first_base_combined_batches &&
              c.stats.scan_delta_first_base_stage_savings ==
                  before.scan_delta_first_base_stage_savings,
          "single nonempty payload must not report combined stage saving");
  require(base_only ? io.stats.by[size_t(Purpose::Base)].reads == 1
                    : io.stats.by[size_t(Purpose::Delta)].reads == 1,
          "single payload purpose");
}
void q1_continuation_tail_prefix() {
  MemoryIo io;
  io.delay_writes = false;
  auto o = q1_options();
  o.layout.extent_bytes = 512;
  o.layout.delta_capacity = 128;
  o.layout.group_target_records = 2;
  Index index(o, {{{address(0, 4096), 32 << 20}}});
  io.run(index.initialize(io));
  Client c(index, io, 0);
  for (int i = 0; i < 40; ++i)
    io.run(c.put(key(2 * i), std::string(17, 'v')));
  index.begin_read_phase_after_join();
  index.clear_cache_after_join();
  io.stats = {};
  auto before = c.stats;
  auto got = io.run(c.scan("", 40, ScanMode::CountPlanned));
  require(got.size() == 40, "continuation full result");
  for (int i = 0; i < 40; ++i)
    require(got[i].key == key(2 * i), "continuation key/order");
  uint64_t reads = c.stats.continuation_tail_prefix_reads - before.continuation_tail_prefix_reads;
  uint64_t bytes = c.stats.continuation_tail_prefix_bytes - before.continuation_tail_prefix_bytes;
  uint64_t avoided = c.stats.avoided_header_reread_bytes - before.avoided_header_reread_bytes;
  auto &dir = io.stats.by[size_t(Purpose::Directory)];
  uint64_t start_prefix = dir.read_bytes - bytes;
  uint64_t old_equivalent = start_prefix + bytes + reads * sizeof(ExtentHeader);
  require(reads > 0 && start_prefix >= 80 &&
              start_prefix <= o.layout.extent_bytes - o.layout.delta_capacity &&
              avoided == reads * sizeof(ExtentHeader) && dir.reads == reads + 1 &&
              dir.completions == dir.reads && dir.stages == dir.reads &&
              old_equivalent - dir.read_bytes == avoided,
          "continuation tail exact reads/bytes/avoided Header");
  require(c.stats.scan_delta_first_base_combined_batches >=
              before.scan_delta_first_base_combined_batches,
          "combined counter monotonic");
}

void compact_geometry(bool allow_rebuild) {
  MemoryIo io;
  io.delay_writes = false;
  auto o = q1_options();
  o.layout.compact_split_only = true;
  o.layout.compact_allow_rebuild = allow_rebuild;
  o.layout.format_version = kCompactWireVersion;
  o.layout.group_target_records = 2;
  Index index(o, {{{address(0, 4096), 48 << 20}}});
  io.run(index.initialize(io));
  Client client(index, io, 0);
  constexpr int records = 384;
  for (int i = 0; i < records; ++i)
    io.run(client.put(key(2 * i), std::string(1 + i % 91, char('a' + i % 26))));
  require(client.stats.rebuilds > 0 && client.stats.extent_splits > 0 &&
              client.stats.rebuilds ==
                  client.stats.extent_splits + client.stats.ordinary_rebuilds &&
              (allow_rebuild ? client.stats.ordinary_rebuilds > 0
                             : client.stats.ordinary_rebuilds == 0),
          "compact rebuild/split policy accounting");
  index.begin_read_phase_after_join();
  index.prepare_extent_ownership_index_quiescent();

  const auto &manifest = index.arenas.front()->manifest();
  uint64_t previous_end = 4096, extent_bytes = 0, extent_allocations = 0,
           extent_alignment_padding = 0, upper_alignment_padding = 0;
  for (const auto &allocation : manifest) {
    require(allocation.addr.mem_id == 0 && allocation.addr.p_addr >= previous_end,
            "compact allocation overlap/order");
    const uint64_t padding = allocation.addr.p_addr - previous_end;
    if (allocation.kind == AllocationKind::Extent) {
      extent_alignment_padding += padding;
      ++extent_allocations;
      extent_bytes += allocation.bytes;
      require(allocation.alignment == ExtentRef::kAllocationUnit &&
                  allocation.bytes <= o.layout.extent_bytes &&
                  allocation.bytes % ExtentRef::kAllocationUnit == 0,
              "compact Extent allocation/alignment");
      auto bytes =
          std::span<const uint8_t>(io.at(allocation.addr, allocation.bytes), allocation.bytes);
      const auto header = decode_extent_header(bytes, o.layout);
      require(header.allocation_bytes == allocation.bytes &&
                  extent_allocation_bytes(header, o.layout) == allocation.bytes &&
                  extent_delta_offset(header, o.layout) == header.base_offset + header.base_bytes &&
                  allocation.bytes ==
                      header.base_offset + header.base_bytes + o.layout.delta_capacity &&
                  index.extent_of(add(allocation.addr, allocation.bytes - 1)) == allocation.addr,
              "compact no-Base-slack geometry/manifest ownership");
    } else {
      upper_alignment_padding += padding;
      require(allocation.kind == AllocationKind::UpperPage, "unknown compact allocation kind");
    }
    previous_end = allocation.addr.p_addr + allocation.bytes;
  }
  const uint64_t manifest_bytes =
      std::accumulate(manifest.begin(), manifest.end(), uint64_t{0},
                      [](uint64_t sum, const auto &allocation) { return sum + allocation.bytes; });
  require(extent_allocations > 1 && extent_bytes < extent_allocations * o.layout.extent_bytes &&
              extent_alignment_padding <= (ExtentRef::kAllocationUnit - 1) * extent_allocations &&
              index.arenas.front()->allocated_bytes == manifest_bytes,
          "compact allocation byte/padding conservation");

  for (int i = 0; i < records; ++i) {
    const std::string expected(1 + i % 91, char('a' + i % 26));
    require(io.run(client.get(key(2 * i))) == std::optional<std::string>(expected),
            "compact exact Get");
  }
  require(client.stats.get_contiguous_base_delta_reads > 0 &&
              client.stats.get_contiguous_wqe_savings ==
                  client.stats.get_contiguous_base_delta_reads &&
              io.stats.by[size_t(Purpose::CoalescedPayload)].reads > 0,
          "compact contiguous Get Base-tail/Delta read");
  const uint64_t get_contiguous = client.stats.get_contiguous_base_delta_reads;
  auto scan = io.run(client.scan("", records, ScanMode::CountPlanned));
  require(scan.size() == records, "compact Scan count");
  for (int i = 0; i < records; ++i)
    require(scan[i].key == key(2 * i) &&
                scan[i].value == std::string(1 + i % 91, char('a' + i % 26)),
            "compact Scan key/value/order");
  require(client.stats.scan_contiguous_base_delta_reads > 0 &&
              client.stats.scan_contiguous_wqe_savings ==
                  client.stats.scan_contiguous_base_delta_reads &&
              client.stats.get_contiguous_base_delta_reads == get_contiguous,
          "compact contiguous Scan Base-tail/Delta read");
  std::cout << "Compact Baseline " << (allow_rebuild ? "rebuild-then-split" : "split-only")
            << "/no-Base-slack PASS"
            << " splits=" << client.stats.extent_splits
            << " extents_allocated=" << extent_allocations
            << " actual_extent_bytes=" << extent_bytes
            << " fixed_extent_equivalent_bytes=" << extent_allocations * o.layout.extent_bytes
            << " extent_alignment_padding=" << extent_alignment_padding
            << " upper_alignment_padding=" << upper_alignment_padding
            << " ordinary_rebuilds=" << client.stats.ordinary_rebuilds
            << " get_contiguous_reads=" << client.stats.get_contiguous_base_delta_reads
            << " scan_contiguous_reads=" << client.stats.scan_contiguous_base_delta_reads
            << " exact_errors=0\n";
}

void upper_multicn_split_contract(bool peer_replay) {
  MemoryIo io;
  io.delay_writes = false;
  IndexLayoutConfig cfg;
  cfg.upper_page_bytes = 512;
  SharedCache ca(1 << 20, 1 << 20, 512), cb(1 << 20, 1 << 20, 512);
  Upper a(cfg, ca), b(cfg, cb);
  SourceArena aa({{address(0, 4096), 20ULL << 20}}), ab({{address(0, 24ULL << 20), 20ULL << 20}});
  auto ref = [](int n) { return ExtentRef::fixed(address(0, (52ULL << 20) + n * 64ULL), 1, 64); };
  io.run(a.initialize(io, aa, ref(0)));
  b.attach_existing_root(a.root());
  std::set<int> expected{0};
  for (int n = 1; n < 60; ++n) {
    require(io.run(a.upsert(io, aa, Bound(key(n * 10)), ref(n * 10), std::nullopt)), "seed insert");
    expected.insert(n * 10);
  }
  auto image = [&](r_addr node) {
    return decode_upper(std::span<const uint8_t>(io.at(node, 512), 512), 512);
  };
  require(image(a.root()).level == 1, "split fixture must start at level one");
  std::vector<int> ak, bk;
  for (int n = 0; n < 60; ++n)
    ak.push_back(n * 10 + 5);
  for (int n = 0; n < 60; ++n)
    for (int d = 1; d <= 4; ++d)
      bk.push_back(n * 10 + d);
  for (int n = 100; n < 500; ++n)
    bk.push_back(n * 10);
  expected.insert(ak.begin(), ak.end());
  auto inserts = [&](Upper &upper, SourceArena &arena, const std::vector<int> &keys) -> task<> {
    for (int n : keys)
      require(co_await upper.upsert(io, arena, Bound(key(n)), ref(n), std::nullopt),
              "interleaved insert");
  };
  bool captured = false;
  io.yield_upper_io = true;
  io.hook = [&](const MemoryIo::Event &event) -> std::string {
    if (!captured && event.kind == MemoryIo::EventKind::BeforeCas &&
        event.purpose == Purpose::Upper && event.addr == a.root() && !(event.expected & 1) &&
        (event.desired & 1)) {
      captured = true;
      return "pending_parent";
    }
    return {};
  };
  auto writer = io.launch(inserts(a, aa, ak));
  io.drive_until([&] { return io.parked("pending_parent"); });
  require(captured, "parent CAS gate");
  if (peer_replay) {
    // Model an already completed peer publication of the exact pending edge.
    // The real protocol must recognize it instead of duplicating its entry.
    const auto right = aa.manifest().back().addr;
    const auto separator = image(right).entries.front().pivot;
    auto p = image(a.root());
    const auto old = p.version_lock;
    auto pos =
        std::lower_bound(p.entries.begin(), p.entries.end(), separator,
                         [](const UpperEntry &e, const Bound &k) { return less(e.pivot, k); });
    p.entries.insert(pos, UpperEntry{separator, {}, right});
    auto wire = encode_upper(p, 512);
    require(bool(wire), "peer publication fixture fit");
    require(io.run(io.cas(a.root(), old, old | 1, Purpose::Upper)) == old, "peer parent lock");
    io.run(io.write(add(a.root(), 8), wire->data() + 8, 504, Purpose::Upper));
    io.run(write_word(io, a.root(), next_upper_version(old), Purpose::Upper));
  } else {
    // Other CN re-splits the pending left range and grows the old parent/root
    // while CN-A retains its pre-CAS snapshot. Its old ancestry is unusable.
    expected.insert(bk.begin(), bk.end());
    io.finish(io.launch(inserts(b, ab, bk)));
    require(image(a.root()).level >= 2, "peer must grow/relocate parent");
  }
  io.release("pending_parent");
  io.finish(writer);
  io.hook = {};
  io.yield_upper_io = false;
  require(a.stats.cas_retries > 0, "stale parent CAS must be retried");
  for (int n : expected) {
    auto q = io.run(a.lookup(io, key(n), false));
    auto r = io.run(b.lookup(io, key(n), false));
    const Bound pivot = n == 0 ? Bound{} : Bound(key(n)); // Initial -infinity anchor.
    require(q.pivot == pivot && q.ref == ref(n) && r.ref == q.ref,
            ("multi-CN split lost/changed pivot key=" + key(n)).c_str());
  }
  std::set<uint64_t> visited;
  std::vector<r_addr> todo{a.root()};
  while (!todo.empty()) {
    auto node = todo.back();
    todo.pop_back();
    if (!visited.insert(addr_raw(node)).second)
      continue;
    auto p = image(node);
    require(!(p.version_lock & 1), "leaked remote Upper lock");
    for (size_t i = 1; i < p.entries.size(); ++i)
      require(less(p.entries[i - 1].pivot, p.entries[i].pivot), "duplicate/unordered Upper pivot");
    if (p.right != r_addr::Null()) {
      require(image(p.right).level == p.level, "sibling level mismatch");
      todo.push_back(p.right);
    }
    if (p.level)
      for (const auto &entry : p.entries) {
        require(image(entry.child).level + 1 == p.level, "child level mismatch");
        todo.push_back(entry.child);
      }
  }
  std::cout << "Compact multi-CN Upper CAS/parent recovery/re-split/root-grow/idempotent PASS "
               "peer_replay="
            << peer_replay << " pivots=" << expected.size() << " no_network=1\n";
}

void existing_root_attach_contract() {
  MemoryIo io;
  io.delay_writes = false;
  Options options;
  options.layout.compact_split_only = true;
  options.layout.compact_allow_rebuild = true;
  options.layout.format_version = kCompactWireVersion;
  const std::vector<std::vector<ArenaRegion>> regions{{{address(0, 16384), 20ULL << 20}},
                                                      {{address(0, 24ULL << 20), 20ULL << 20}}};
  Index writer(options, regions), reader(options, regions);
  io.run(writer.initialize(io));
  reader.attach_existing_root(writer.upper.root());
  require(reader.upper.root() == writer.upper.root() && reader.arenas[0]->manifest().empty() &&
              reader.arenas[1]->manifest().empty(),
          "local attach changed allocation plan");
  bool rejected = false;
  try {
    reader.attach_existing_root(writer.upper.root());
  } catch (const std::exception &) {
    rejected = true;
  }
  require(rejected, "double attach accepted");
  rejected = false;
  try {
    io.run(reader.initialize(io));
  } catch (const std::exception &) {
    rejected = true;
  }
  require(rejected && reader.arenas[0]->manifest().empty(),
          "initialize after attach allocated/wrote before rejection");
  Client first(writer, io, 0), second(reader, io, 1);
  for (uint64_t n = 0; n < 100; ++n)
    io.run((n % 2 ? second : first).put(key(n), std::string(128, char('a' + n % 26))));
  writer.begin_read_phase_after_join();
  reader.begin_read_phase_after_join();
  for (uint64_t n = 0; n < 100; ++n) {
    const auto expected = std::string(128, char('a' + n % 26));
    require(io.run(first.get(key(n))) == expected && io.run(second.get(key(n))) == expected,
            "attached root did not observe both source writers");
  }
  require(io.run(first.scan(key(0), 50, ScanMode::CountPlanned)) ==
              io.run(second.scan(key(0), 50, ScanMode::CountPlanned)),
          "attached root scan differs");
  for (auto bad : {r_addr::Null(), address(0, 16385), address(0, 60ULL << 20)}) {
    Index invalid(options, regions);
    rejected = false;
    try {
      invalid.attach_existing_root(bad);
    } catch (const std::exception &) {
      rejected = true;
    }
    require(rejected && invalid.upper.root() == r_addr::Null(), "invalid root attached");
  }
  std::cout << "Compact existing-root local attach model PASS no_network=1\n";
}

struct ModelWords {
  MemoryIo &io;
  task<uint64_t> load(uint64_t offset) {
    uint64_t value = 0;
    co_await io.read(address(0, offset), &value, 8, Purpose::Publication);
    co_return value;
  }
  task<> store(uint64_t offset, uint64_t value) {
    co_await io.write(address(0, offset), &value, 8, Purpose::Publication);
  }
  task<bool> cas(uint64_t offset, uint64_t expected, uint64_t desired) {
    co_return (co_await io.cas(address(0, offset), expected, desired, Purpose::Publication)) ==
        expected;
  }
  task<> pause() { co_await io.pause(); }
};
void compact_control_contract() {
  require(index_bench::tree_extent::trace_test::q1_prefix_counters_valid("verify_all", true) &&
              index_bench::tree_extent::trace_test::q1_prefix_counters_valid("get", true) &&
              !index_bench::tree_extent::trace_test::q1_prefix_counters_valid("load", true) &&
              !index_bench::tree_extent::trace_test::q1_scan_counters_valid("get", true),
          "cold Get prefix must not relax Scan-only counter scope");
  using Plane = dmindex::runtime::compact::Control;
  MemoryIo io;
  io.delay_writes = false;
  ModelWords words{io};
  Plane plane{77, 8, 1000};
  io.run(plane.prepare(words));
  std::vector<uint64_t> writes;
  io.hook = [&](const MemoryIo::Event &e) {
    if (e.kind == MemoryIo::EventKind::BeforeWrite)
      writes.push_back(e.addr.p_addr);
    return std::string{};
  };
  io.run(plane.publish_root(words, 65536));
  require(writes == std::vector<uint64_t>{Plane::kOffset + 8, Plane::kOffset},
          "root before ready epoch");
  io.hook = {};
  require(io.run(plane.wait_root(words)) == 65536, "published root wait");
  io.run(words.store(Plane::kOffset + 16, 76));
  io.run(plane.check_failure(words)); // old run's failure is not current
  std::array<unsigned, 8> completed{};
  auto participant = [&](uint32_t id) -> task<> {
    for (uint32_t phase = 0; phase < 4; ++phase) {
      co_await plane.start(words, id, phase);
      // Deliberately zero work: last source can depart before late starters
      // sample the full arrival counter. Persistent release must handle it.
      ++completed[id];
      co_await plane.stop(words, id, phase);
    }
  };
  std::vector<std::shared_ptr<MemoryIo::Completion<void>>> pending;
  for (uint32_t id = 0; id < 8; ++id)
    pending.push_back(io.launch(participant(id)));
  for (auto &result : pending)
    io.finish(result);
  for (auto n : completed)
    require(n == 4, "all participants/phases completed");
  for (uint32_t phase = 0; phase < 4; ++phase)
    require(io.run(words.load(plane.counter(phase))) == 0 &&
                io.run(words.load(plane.counter(phase) + 8)) == 1,
            "phase departure/release state");
  require(plane.counter(Plane::kPhases - 1) > plane.counter(0), "last phase is valid");
  throws([&] { plane.counter(Plane::kPhases); });
  throws([&] { io.run(plane.start(words, 8, 0)); });
  Plane next{78, 8, 1000};
  auto waiter = io.launch(next.wait_root(words));
  io.run(next.failed(words, 3, 2));
  throws([&] { io.finish(waiter); });
  Plane timeout{79, 1, 1};
  throws([&] { io.run(timeout.wait_root(words)); });
  std::cout << "Compact control model PASS root "
               "publication/8sources/4phases/zero-work/failure/timeout no_network=1\n";
}

void prefix_forward_contract(prefix_hash::RouteVariants::Kind kind,
                             std::optional<index_bench::base_route::Kind> packed = {},
                             bool cover = false, bool enable = true) {
  MemoryIo io;
  io.delay_writes = false;
  auto o = q1_options();
  o.layout.compact_split_only = true;
  o.layout.compact_allow_rebuild = true;
  o.layout.format_version = kCompactWireVersion;
  o.layout.group_target_records = 2;
  o.prefix_hash_forward = enable;
  o.prefix_route_kind = kind;
  o.base_route_kind = packed;
  o.scan_cover_uncertainty = cover;
  Index index(o, {{{address(0, 4096), 48 << 20}}});
  io.run(index.initialize(io));
  Client client(index, io, 0);
  std::map<std::string, std::string> expected;
  for (int i = 0; i < 400; ++i) {
    auto k = key(2 * i), v = std::string(1 + i % 71, char('a' + i % 26));
    io.run(client.put(k, v));
    expected[k] = v;
  }
  // Leave both overwrites and genuinely new keys in live Deltas.
  for (int i = 0; i < 80; ++i) {
    auto k = key(3 * i), v = std::string(19, 'D');
    io.run(client.put(k, v));
    expected[k] = v;
  }
  index.begin_read_phase_after_join();
  for (int pass = 0; pass < 2; ++pass) {
    index.clear_cache_after_join();
    for (int i = -1; i <= 805; ++i) {
      std::string q = i < 0 ? "" : key(i);
      auto it = expected.find(q);
      auto got = io.run(client.get(q));
      require(got == (it == expected.end() ? std::nullopt : std::optional(it->second)),
              "prefix Compact exact Get");
      for (auto mode : {ScanMode::Sequential, ScanMode::CountPlanned})
        for (size_t n : {size_t(1), size_t(10), size_t(50)}) {
          auto before_followups = client.stats.scan_followup_base_reads;
          auto scan = io.run(client.scan(q, n, mode));
          if (cover && mode == ScanMode::CountPlanned)
            require(client.stats.scan_followup_base_reads == before_followups,
                    "certified first read unexpectedly needs Base followup");
          std::vector<Record> want;
          for (auto p = expected.lower_bound(q); p != expected.end() && want.size() < n; ++p)
            want.push_back({p->first, p->second});
          require(scan.size() == want.size(), "prefix Compact Scan length");
          for (size_t j = 0; j < want.size(); ++j)
            require(scan[j].key == want[j].key && scan[j].value == want[j].value,
                    "prefix Compact Scan key/value");
        }
    }
  }
  require((!enable || (client.prefix_stats.builds &&
                       (!packed && kind == prefix_hash::RouteVariants::Kind::AllSuccessor
                            ? client.prefix_stats.left_records == 0
                            : client.prefix_stats.left_records > 0))) &&
              client.stats.extent_splits && client.stats.ordinary_rebuilds,
          "prefix model actually exercises cache/correction/splits/rebuilds");
  std::cout << "PrefixHash Compact model PASS kind="
            << (packed   ? index_bench::base_route::name(*packed)
                : enable ? prefix_hash::RouteVariants::name(kind)
                         : "original")
            << " cover=" << cover
            << " queries=11298 absent+overwrite+new-delta+cross-extent cold_clear=2\n";
}

void art_ra_ds_prefix_cache_contract(
    index_bench::compact_codec::Kind codec = index_bench::compact_codec::Kind::ShortSep) {
  namespace ra = index_bench::art_ra;
  constexpr uint64_t Root = 8, Parent = 64, First = 1024, Fresh = 8192;
  const auto addr = [](uint64_t x) { return r_addr(0, x); };
  const ra::ExtentLayout layout{1024, true, codec};
  const ra::Range range{"p", 0, 255};
  MemoryIo io;
  std::vector<ra::Record> base{
      {"p", "BASEVAL8"}, {"pa", "OLDVAL08"}, {"pb", "BASEVAL8"}, {"pz", "BASEVAL8"}};
  auto image = ra::build_extent(base, range, 1, layout);
  auto original = ra::decode_extent_meta(image, layout);
  std::memcpy(io.at(addr(First), image.size()), image.data(), image.size());
  auto slot = ra::Slot::extent({0, First}, original.M, image.size(), 0);
  ra::UpperHeader h;
  h.capacity = 4;
  const ra::UpperSlot child[]{{slot, 255}};
  auto upper = ra::encode_upper(h, "p", child);
  std::memcpy(io.at(addr(Parent), upper.size()), upper.data(), upper.size());
  io.run(tree_group::write_word(io, addr(Root), ra::Slot::internal({0, Parent}, 4, 0).raw));
  Bytes delta;
  unsigned count = 0;
  const auto append = [&](const ra::Record &row) {
    unsigned offset = delta.size();
    ra::append_record(delta, row);
    std::memcpy(io.at(addr(First + original.M + original.B), delta.size()), delta.data(),
                delta.size());
    auto projection =
        index_bench::tree_extent::ds12::projection(range.lower_bound(), range.upper_bound(), 16);
    projection.bits = 22;
    auto entry = ra::DsEntry::make(offset, projection.code(row.key));
    std::memcpy(io.at(addr(First + ra::ControlBytes + 4 * count), 4), &entry, 4);
    ++count;
    io.run(tree_group::write_word(
        io, addr(First), ra::Control::Packed::make(1, ExtentState::Open, delta.size(), count)));
  };
  append({"pa", "UPDATED8"});
  ra::ReadCaches caches(64, 4096, 64, 4096, codec);
  caches.configure_ds_prefix_cache(true);
  ra::Reader reader(io, addr(Root), layout, &caches);
  require(io.run(reader.get("pa")) == "UPDATED8", "DS prefix first miss");
  auto cached = caches.meta({0, First});
  require(cached && cached->ds_count == 1, "DS only published prefix cached");
  const std::vector<ra::Record> one{{"pa", "UPDATED8"}};
  require(io.run(reader.scan("pa", 1)) == one, "DS prefix combined with rank-derived Base bound");
  const auto bytes = io.stats.by[size_t(Purpose::Header)].read_bytes;
  require(io.run(reader.get("pa")) == "UPDATED8" &&
              io.stats.by[size_t(Purpose::Header)].read_bytes - bytes == 8,
          "DS cached prefix keeps a live Control check and saves descriptor READ");
  const auto prior_delta = io.stats.by[size_t(Purpose::Delta)].read_bytes;
  append({"pc", "NEWVAL08"});
  require(io.run(reader.get("pc")) == "NEWVAL08" &&
              io.stats.by[size_t(Purpose::Delta)].read_bytes - prior_delta == delta.size(),
          "DS prefix growth conservatively reads full captured Delta");
  append({"pa", "NEWEST08"});
  const std::vector<ra::Record> expected{{"p", "BASEVAL8"},
                                         {"pa", "NEWEST08"},
                                         {"pb", "BASEVAL8"},
                                         {"pc", "NEWVAL08"},
                                         {"pz", "BASEVAL8"}};
  require(io.run(reader.scan("p", 10)) == expected,
          "DS growing prefix preserves duplicate last-write");
  caches.configure_partial_ds_prefix_quiescent(true);
  require(io.run(reader.scan("p", 10)) == expected && io.run(reader.get("pa")) == "NEWEST08",
          "partial DS prefix preserves unknown suffix and last-write Get/Scan");
  caches.configure_partial_ds_prefix_quiescent(false);
  // A later descriptor cannot make an unpublished middle reservation cacheable.
  uint32_t saved;
  auto *entry = io.at(addr(First + ra::ControlBytes + 4), 4);
  std::memcpy(&saved, entry, 4);
  uint32_t unpublished = saved & ~ra::DsEntry::Published;
  std::memcpy(entry, &unpublished, 4);
  Bytes wire(slot.read_bytes());
  std::memcpy(wire.data(), io.at(addr(First), wire.size()), wire.size());
  auto partial = ra::CachedBaseMeta::make(ra::decode_extent_meta(wire, layout), true);
  require(partial->ds_count == 1, "DS prefix stops at first unpublished descriptor");
  std::memcpy(entry, &saved, 4);
  const auto without = ra::CachedBaseMeta::make(ra::decode_extent_meta(wire, layout), false);
  require(partial->charge(codec) == without->charge(codec) + 4,
          "DS prefix actual retained bytes enter cache budget");
  ra::ReadCaches resident(64, 4096, 64, 4096, codec);
  resident.configure_ds_prefix_cache(true);
  resident.begin_full_meta_preload();
  std::memcpy(wire.data(), io.at(addr(First), wire.size()), wire.size());
  resident.preload_meta({0, First}, ra::decode_extent_meta(wire, layout));
  require(resident.full_meta_control_bytes() == ra::ControlBytes &&
              resident.meta({0, First})->ds_count == count,
          "full Meta includes the real published DS prefix");
  ra::Reader resident_reader(io, addr(Root), layout, &resident);
  const auto header_before = io.stats.by[size_t(Purpose::Header)].read_bytes;
  require(io.run(resident_reader.scan("p", 10)) == expected, "full DS-aware Meta scan exact");
  require(io.stats.by[size_t(Purpose::Header)].read_bytes - header_before == ra::ControlBytes,
          "full DS-aware Meta still reads live Control only");
  auto fresh = ra::build_extent(expected, range, 2, layout);
  auto meta = ra::decode_extent_meta(fresh, layout);
  std::memcpy(io.at(addr(Fresh), fresh.size()), fresh.data(), fresh.size());
  const auto fresh_slot = ra::Slot::extent({0, Fresh}, meta.M, fresh.size(), 0);
  io.run(tree_group::write_word(
      io, addr(First), ra::Control::Packed::make(1, ExtentState::Redirect, delta.size(), count)));
  io.run(tree_group::write_word(io, addr(Parent + ra::slot_offset(0)), fresh_slot.raw));
  require(io.run(reader.get("pa")) == "NEWEST08" && caches.meta({0, Fresh}) &&
              caches.meta({0, Fresh})->ds_count == 0,
          "DS prefix follows COW address and never aliases old descriptors");
  std::cout << "ART-RA DS-prefix cache hit/growth/unpublished/COW/budget PASS\n";
}

void art_ra_associative_meta_contract() {
  namespace ra = index_bench::art_ra;
  std::vector<ra::Bytes> wires;
  std::vector<ra::ExtentMeta> metas;
  std::vector<ra::Address> addresses;
  size_t total = 0, largest = 0;
  for (unsigned i = 0; i < 8; ++i) {
    std::vector<ra::Record> rows;
    for (unsigned j = 0; j < i + 2; ++j)
      rows.push_back({"k" + std::string(1, char('0' + j)), "VALUE888"});
    wires.push_back(ra::build_extent(rows, {"", 0, 255}, 7, {1024, false, ra::Kind::Shared}));
    metas.push_back(ra::decode_extent_meta(wires.back(), {1024, false, ra::Kind::Shared}));
    addresses.push_back({0, 512ULL * (i + 1)}); // All eight hash to home0 with eight buckets.
    const auto charge = ra::CachedBaseMeta::make(metas.back())->charge(ra::Kind::Shared);
    total += charge;
    largest = std::max(largest, charge);
  }
  ra::ReadCaches direct(1, 4096, 8, total, ra::Kind::Shared, false, false, false, 1);
  ra::ReadCaches grouped(1, 4096, 8, total, ra::Kind::Shared, false, false, false, 8);
  for (unsigned i = 0; i < 8; ++i) {
    direct.fill_meta(addresses[i], metas[i]);
    grouped.fill_meta(addresses[i], metas[i]);
  }
  require(direct.audit_meta_quiescent().first == 1 && grouped.audit_meta_quiescent().first == 8,
          "eight-way cache uses free ways instead of replacing its home slot");
  require(direct.meta_table_bytes() == grouped.meta_table_bytes(),
          "control policies use the same directory allocation");
  for (unsigned i = 0; i < 8; ++i)
    require(grouped.meta(addresses[i])->B == metas[i].B, "associative tag/value identity");
  auto held = grouped.meta(addresses[0]);
  bool rejected = false;
  try {
    grouped.configure_meta_ways_quiescent(1);
  } catch (const std::exception &) {
    rejected = true;
  }
  require(rejected, "policy change requires cache clearing");
  grouped.clear_quiescent();
  grouped.configure_meta_ways_quiescent(1);
  for (unsigned i = 0; i < 8; ++i)
    grouped.fill_meta(addresses[i], metas[i]);
  require(grouped.audit_meta_quiescent().first == 1 && held->B == metas[0].B,
          "policy switch and retained immutable reader");
  grouped.clear_quiescent();
  grouped.configure_meta_ways_quiescent(8);
  std::atomic<bool> valid{true};
  std::vector<std::thread> workers;
  for (unsigned t = 0; t < 8; ++t)
    workers.emplace_back([&, t] {
      for (unsigned j = 0; j < 512; ++j) {
        const auto i = (j + t) % 8;
        grouped.fill_meta(addresses[i], metas[i]);
        if (auto v = grouped.meta(addresses[i]))
          if (v->B != metas[i].B)
            valid = false;
      }
    });
  for (auto &t : workers)
    t.join();
  for (unsigned i = 0; i < 8; ++i)
    grouped.fill_meta(addresses[i], metas[i]);
  auto audit = grouped.audit_meta_quiescent();
  require(valid && audit.first == 8 && audit.second == grouped.meta_charge() &&
              audit.second <= total,
          "concurrent set inserts are unique and quota closes");
  for (unsigned i = 0; i < 8; ++i)
    require(grouped.meta(addresses[i]) && grouped.meta(addresses[i])->B == metas[i].B,
            "no duplicate-address slot consumes another key's capacity");
  ra::ReadCaches bounded(1, 4096, 16, 2 * largest, ra::Kind::Shared, true, false, false, 8);
  for (unsigned j = 0; j < 512; ++j) {
    unsigned i = j % 8;
    bounded.fill_meta(addresses[i], metas[i]);
    auto a = bounded.audit_meta_quiescent();
    require(a.second == bounded.meta_charge() && a.second <= 2 * largest,
            "associative reclaim respects exact byte quota");
  }
  ra::ReadCaches preload(1, 4096, 16, total, ra::Kind::Shared, false, false, false, 8);
  preload.begin_full_meta_preload();
  for (unsigned i = 0; i < 8; ++i)
    preload.preload_meta(addresses[i], metas[i]);
  for (unsigned i = 0; i < 8; ++i)
    require(preload.meta(addresses[i]) && preload.meta(addresses[i])->B == metas[i].B,
            "full-resident reference remains compatible");
  std::cout << "ART-RA associative Meta collisions/concurrent uniqueness/retained reader/byte "
               "quota/full reference PASS"
            << std::endl;
}

void art_ra_navigation_meta_contract() {
  namespace ra = index_bench::art_ra;
  using index_bench::tree_group::Purpose;
  for (auto kind : {ra::Kind::ShortSep, ra::Kind::Shared, ra::Kind::Direct, ra::Kind::Span,
                    ra::Kind::ColumnarAC, ra::Kind::FixedRankShortSep5, ra::Kind::Blind})
    for (unsigned mode = 0; mode < 3; ++mode)
      for (unsigned depth = 0; depth < 3; ++depth) {
        if (mode && kind == ra::Kind::Blind)
          continue;
        MemoryIo io;
        const r_addr root(0, 8), eaddr(0, 1024);
        std::string prefix = depth == 2 ? "k" : "";
        ra::ExtentLayout layout{1024, mode != 0, kind};
        layout.base_relative_ds = mode != 0;
        layout.length_ds = mode != 0;
        std::vector<ra::Record> rows;
        for (unsigned i = 0; i < 30; ++i)
          rows.push_back(
              {"k" + std::string(1, char('0' + i / 10)) + char('0' + i % 10), "BASE8888"});
        auto wire = ra::build_extent(rows, {prefix, 0, 255}, 7, layout);
        auto meta = ra::decode_extent_meta(wire, layout);
        size_t tail = 0;
        unsigned count = 0;
        auto append = [&](std::string key, std::string value) {
          ra::Bytes record;
          ra::append_record(record, {key, value});
          if (layout.ds) {
            auto entry = ra::LengthDsEntry::make(record.size(),
                                                 ra::base_relative_delta_code(meta, layout, key));
            std::memcpy(wire.data() + 8 + 2 * count, &entry, 2);
          }
          std::memcpy(wire.data() + meta.M + meta.B + tail, record.data(), record.size());
          tail += record.size();
          ++count;
          auto c = layout.ds
                       ? ra::Control::Packed::make(7, tree_group::ExtentState::Open, tail, count)
                       : ra::Control::Legacy::make(7, tree_group::ExtentState::Open, tail);
          std::memcpy(wire.data(), &c, 8);
          std::memcpy(io.at(eaddr, wire.size()), wire.data(), wire.size());
        };
        append("k055", "D1VALUE8");
        auto entry = ra::Slot::extent({0, 1024}, meta.M, wire.size(), 0);
        auto install_upper = [&](uint64_t address, ra::UpperSlot child) {
          ra::UpperHeader h;
          h.capacity = 4;
          auto image = ra::encode_upper(h, "", std::span<const ra::UpperSlot>(&child, 1));
          std::memcpy(io.at(r_addr(0, address), image.size()), image.data(), image.size());
          return ra::Slot::internal({0, address}, 4, 0);
        };
        if (depth) {
          entry = install_upper(256, {entry, 255});
          if (depth == 2) {
            entry = ra::Slot::internal({0, 256}, 4, 'k');
            entry = install_upper(64, {entry, 'k'});
          }
        }
        std::memcpy(io.at(root, 8), &entry, 8);
        ra::ReadCaches cache(0, 0, 128, 1 << 20, kind);
        cache.configure_ds_prefix_cache(mode == 2);
        ra::Coverage coverage;
        coverage.sample_query_local = true;
        ra::Reader reader(io, root, layout, &cache, &coverage);
        require(io.run(reader.get("k05")) == "BASE8888", "navigation initial cold read");
        const auto before = io.stats.by[size_t(Purpose::Directory)].reads;
        require(io.run(reader.get("k055")) == "D1VALUE8", "navigation cached Meta Delta lookup");
        require(io.stats.by[size_t(Purpose::Directory)].reads == before,
                "cold Upper descent reuses resident Meta");
        append("k065", "D2VALUE8");
        require(io.run(reader.get("k065")) == "D2VALUE8",
                "cached Meta handles a newer published Delta suffix");
        require(io.stats.by[size_t(Purpose::Directory)].reads == before,
                "new Delta count does not force immutable Meta reread");
        const auto &q = coverage.query_local.meta_lookup;
        require(q.navigation_hits >= 2 &&
                    q.lookups == q.hits + q.empty + q.conflict + q.busy + q.geometry,
                "navigation lookup counters close");
      }
  std::cout
      << "ART-RA normal Meta reuse on root/Upper/internal descent, DS prefix on/off and append PASS"
      << std::endl;
}

void art_ra_ordered_ds_contract() {
  namespace ra = index_bench::art_ra;
  namespace cc = index_bench::compact_codec;
  require(cc::rank_cell_step(cc::Kind::Blind) == 0, "B speculative results require a witness");
  std::vector<std::string> keys = {"",  std::string(1, '\0'),  std::string(2, '\0'),
                                   "a", std::string("a\0", 2), "ab"};
  for (unsigned i = 0; i < 36; ++i) {
    std::string k = "p";
    k += char((i * 3) >> 8);
    k += char(i * 3);
    keys.push_back(k);
  }
  keys.push_back("q" + std::string(80, 'x') + "a");
  keys.push_back("q" + std::string(80, 'x') + "b");
  std::sort(keys.begin(), keys.end());
  std::vector<std::string> queries = keys;
  for (const auto &k : keys) {
    queries.push_back(k + char(0));
    queries.push_back(k + char(0xff));
    if (!k.empty())
      queries.push_back(k.substr(0, k.size() - 1));
  }
  queries.push_back(std::string(1, char(0xff)));
  std::sort(queries.begin(), queries.end());
  queries.erase(std::unique(queries.begin(), queries.end()), queries.end());
  uint64_t checked = 0;
  for (auto kind : {cc::Kind::ShortSep, cc::Kind::Shared, cc::Kind::Direct, cc::Kind::Span,
                    cc::Kind::ColumnarAC, cc::Kind::FixedRankShortSep5})
    for (unsigned value_bytes : {8U, 128U}) {
      std::vector<ra::Record> rows;
      for (auto &k : keys)
        rows.push_back({k, std::string(value_bytes, 'v')});
      ra::ExtentLayout layout{4096, true, kind};
      layout.base_relative_ds = true;
      layout.length_ds = true;
      auto wire = ra::build_extent(rows, {"", 0, 255}, 7, layout);
      auto meta = ra::decode_extent_meta(wire, layout);
      unsigned previous = 0;
      for (const auto &q : queries) {
        const auto cell = cc::query_rank_cell(kind, meta.locator, q, "");
        const auto actual = std::lower_bound(keys.begin(), keys.end(), q) - keys.begin();
        require(cell.lo <= actual && actual <= cell.hi && cell.hi >= previous,
                "ordered DS cell contains lower bound and is monotone");
        previous = cell.hi;
        ra::Bytes delta;
        ra::append_record(delta,
                          {q, std::string(q.empty() && value_bytes == 8 ? 16 : value_bytes, 'd')});
        const unsigned code = ra::base_relative_delta_code(meta, layout, q, cell);
        const auto entry = ra::LengthDsEntry::make(delta.size(), code);
        std::memcpy(wire.data() + ra::ControlBytes, &entry, 2);
        const auto control =
            ra::Control::Packed::make(7, tree_group::ExtentState::Open, delta.size(), 1);
        std::memcpy(wire.data(), &control, 8);
        std::memcpy(wire.data() + meta.M + meta.B, delta.data(), delta.size());
        auto live = ra::decode_extent_meta(wire, layout);
        auto cache = ra::CachedBaseMeta::make(live, true);
        auto cached = cache->view(control, {}, meta.range, kind);
        auto exact = ra::plan_delta_read(cached, layout, q, true, 0, true, 2, cell);
        require(!exact.fallback && exact.bytes == delta.size(),
                "rank DS exact query retains its own record");
        for (unsigned limit : {1U, 2U}) {
          auto full =
              ra::plan_delta_read(cached, layout, q, false, 0, true, limit, cell, false, true);
          require(!full.fallback && !full.bounded && full.size == 1 && full.spans[0].first == 0 &&
                      full.spans[0].second == delta.size() && full.bytes == delta.size() &&
                      full.candidates == 1,
                  "explicit full-used control retains all captured Delta bytes for every codec");
        }
        for (unsigned end = 1; end <= keys.size(); ++end)
          if (q <= keys[end - 1]) {
            require(cell.hi <= cc::upper_rank_cell(kind, meta.N, end),
                    "DS upper uses the same ordered-cell domain");
            auto plan = ra::plan_delta_read(cached, layout, "", false, end, true, 2);
            require(!plan.fallback && plan.bytes == delta.size(),
                    "DS range cannot reject a required Delta record");
            ++checked;
          }
      }
    }
  std::cout << "ART-RA six-codec ordered DS contract PASS checks=" << checked << std::endl;
}

void art_ra_fixedrank_g5_contract() {
  namespace ra = index_bench::art_ra;
  namespace cc = index_bench::compact_codec;
  for (unsigned n : {2U, 4U, 5U, 6U, 9U, 10U, 11U, 32U, 65U, 257U}) {
    std::vector<std::string> keys;
    for (unsigned i = 0; i < n; ++i) {
      std::string key = "p";
      key += char(i >> 8);
      key += char(i);
      keys.push_back(key);
    }
    const auto locator = cc::build(cc::Kind::FixedRankShortSep5, keys, "p");
    for (unsigned rank = 1; rank < n; ++rank) {
      auto sep = cc::separator_before_rank(cc::Kind::FixedRankShortSep5, locator, rank, "p");
      const auto boundary = ((rank + 4) / 5) * 5;
      require(bool(sep) == (boundary < n), "G5 final partial group has no fabricated separator");
      if (sep)
        require(keys[rank - 1] < *sep &&
                    std::lower_bound(keys.begin(), keys.end(), *sep) - keys.begin() == boundary,
                "G5 DS bound rounds outward to its stored rank-five boundary");
    }
    for (unsigned i = 0; i < n; ++i) {
      const auto z = cc::query(cc::Kind::FixedRankShortSep5, locator, keys[i], "p");
      require(z.lo <= i && i <= z.hi, "G5 member candidate covers its rank");
    }
    std::vector<ra::Record> rows;
    for (auto &key : keys)
      rows.push_back({key, "VALUE888"});
    ra::ExtentLayout layout{4096, true, cc::Kind::FixedRankShortSep5};
    auto wire = ra::build_extent(rows, {"p", 0, 255}, 1, layout);
    auto meta = ra::decode_extent_meta(wire, layout);
    require(meta.N == n, "RA fixed G5 Base record count");
    auto cached = ra::CachedBaseMeta::make(meta, true);
    for (unsigned i = 0; i <= n; ++i)
      require(meta.pos(i) == cached->view(meta.control, {}, meta.range, layout.codec).pos(i),
              "G5 cached residual positions");
  }
  std::cout << "ART-RA fixed-rank G5 group-safe DS upper bounds/cache/positions PASS" << std::endl;
}

void art_ra_residual_pos_contract() {
  namespace ra = index_bench::art_ra;
  for (unsigned n : {0U, 1U, 2U, 31U, 32U, 33U, 127U, 600U}) {
    std::vector<ra::Record> rows;
    std::vector<unsigned> positions{0};
    for (unsigned i = 0; i < n; ++i) {
      std::string key = "p";
      key += char(i >> 8);
      key += char(i);
      rows.push_back({key, std::string(8 + (i % 7) * 8, char(i))});
    }
    // Actual record bytes, independent of either POS representation.
    positions.assign(1, 0);
    for (const auto &row : rows) {
      ra::Bytes record;
      ra::append_record(record, row);
      positions.push_back(positions.back() + record.size());
    }
    ra::ExtentLayout layout{4096, true, ra::Kind::Shared};
    ra::Bytes reference_base, reference_locator;
    for (bool residual : {false, true}) {
      layout.residual_pos = residual;
      const auto wire = ra::build_extent(rows, {"", 0, 255}, 7, layout);
      auto decoder = layout;
      decoder.residual_pos = !residual;
      const auto meta = ra::decode_extent_meta(wire, decoder);
      require(bool(meta.pos_stride) == (residual && n >= 2), "RA POS format tag");
      const auto probe = ra::decode_extent_probe(wire, decoder, meta.M);
      const auto head =
          std::span<const uint8_t>(wire).first(ra::rebuild_probe_bytes(probe, decoder));
      require(ra::decode_rebuild_count(head, decoder, probe) == n,
              "RA residual short maintenance probe");
      const auto cached = ra::CachedBaseMeta::make(meta, true);
      const auto view = cached->view(meta.control, {}, meta.range, layout.codec);
      require(cached->charge(layout.codec) ==
                  24 + sizeof(ra::CachedBaseMeta) + meta.locator.size() + meta.pos_bytes(),
              "RA residual cache charge");
      for (unsigned rank = 0; rank <= n; ++rank) {
        require(meta.pos(rank) == positions[rank], "RA wire residual POS roundtrip");
        require(view.pos(rank) == positions[rank], "RA cached residual POS roundtrip");
      }
      const auto base = std::span<const uint8_t>(wire).subspan(meta.M, meta.B);
      if (!residual) {
        reference_base.assign(base.begin(), base.end());
        reference_locator.assign(meta.locator.begin(), meta.locator.end());
      } else {
        require(std::equal(base.begin(), base.end(), reference_base.begin(), reference_base.end()),
                "RA residual leaves Base bytes unchanged");
        require(std::equal(meta.locator.begin(), meta.locator.end(), reference_locator.begin(),
                           reference_locator.end()),
                "RA residual leaves locator bytes unchanged");
      }
    }
  }
}

void art_ra_control_only_cache_contract() {
  namespace ra = index_bench::art_ra;
  for (bool ds : {false, true}) {
    MemoryIo io;
    const ra::ExtentLayout layout{256, ds};
    const r_addr root(0, 8), parent(0, 64), left_addr(0, 1024), right_addr(0, 4096),
        fresh_addr(0, 8192);
    const ra::Record left[] = {{"xa", "old-A"}, {"xc", "old-C"}};
    const ra::Record right[] = {{"xn", "right-N"}, {"xz", "right-Z"}};
    const auto left_image = ra::build_extent(left, {"x", 0, 'm'}, 1, layout);
    const auto right_image = ra::build_extent(right, {"x", 'n', 255}, 1, layout);
    const auto lm = ra::decode_extent_meta(left_image, layout),
               rm = ra::decode_extent_meta(right_image, layout);
    const auto ls = ra::Slot::extent({0, 1024}, lm.M, left_image.size(), 0);
    const auto rs = ra::Slot::extent({0, 4096}, rm.M, right_image.size(), 'n');
    ra::UpperHeader h;
    h.capacity = 4;
    const ra::UpperSlot children[] = {{ls, 'm'}, {rs, 255}};
    const auto upper = ra::encode_upper(h, "x", children);
    const auto decoded = ra::decode_upper(upper, 4);
    std::memcpy(io.at(left_addr, left_image.size()), left_image.data(), left_image.size());
    std::memcpy(io.at(right_addr, right_image.size()), right_image.data(), right_image.size());
    std::memcpy(io.at(parent, upper.size()), upper.data(), upper.size());
    io.run(tree_group::write_word(io, root, ra::Slot::internal({0, 64}, 4, 0).raw));
    ra::ReadCaches cache(64, 1U << 20, 64, 1U << 20, layout.codec, true);
    const auto prime = [&] {
      cache.clear_quiescent();
      cache.fill_upper(ra::CachedUpperNode::make({0, 64}, decoded, "x"));
      cache.fill_meta({0, 1024}, lm);
      cache.fill_meta({0, 4096}, rm);
    };
    ra::Reader reader(io, root, layout, &cache);
    prime();
    auto ur = io.upper_read_calls;
    require(io.run(reader.get("xa")) == "old-A" && !io.run(reader.get("xb")) &&
                io.run(reader.scan("xa", 2)) ==
                    std::vector<ra::Record>(std::begin(left), std::end(left)) &&
                io.upper_read_calls == ur,
            "control-only containing-range positive/negative Get and Scan");
    cache.clear_quiescent();
    cache.fill_upper(ra::CachedUpperNode::make({0, 64}, decoded, "x"));
    ur = io.upper_read_calls;
    const auto dirs = io.read_calls[size_t(Purpose::Directory)];
    require(io.run(reader.get("xa")) == "old-A" && io.upper_read_calls == ur &&
                io.read_calls[size_t(Purpose::Directory)] == dirs + 1,
            "control-only Meta miss still verifies decoded immutable range");
    auto retired = decoded.header;
    retired.flags = 0;
    std::memcpy(io.at(parent, 8), &retired, 8);
    ur = io.upper_read_calls;
    require(io.run(reader.get("xa")) == "old-A" && io.upper_read_calls == ur,
            "retired/migrated P cannot invalidate a still-readable containing E");
    std::memcpy(io.at(parent, upper.size()), upper.data(), upper.size());
    prime();
    ur = io.upper_read_calls;
    require(io.run(reader.scan("xa", 3)) == std::vector<ra::Record>({left[0], left[1], right[0]}) &&
                io.upper_read_calls > ur,
            "cross-Extent successor keeps Upper route verification");
    // An old snapshot with only the right range must not skip the new left range.
    cache.clear_quiescent();
    const ra::UpperSlot old_children[] = {{rs, 255}};
    const auto old_upper = ra::encode_upper(h, "x", old_children);
    cache.fill_upper(ra::CachedUpperNode::make({0, 64}, ra::decode_upper(old_upper, 4), "x"));
    ur = io.upper_read_calls;
    require(io.run(reader.scan("xa", 1)) == std::vector<ra::Record>({left[0]}) &&
                io.upper_read_calls > ur,
            "non-containing cached successor validates P before returning a later range");
    prime();
    cache.fill_write_geometry({0, 1024}, lm.M, lm.B, 0);
    tree_group::SourceArena arena({{r_addr(0, 16384), 8U << 20}});
    ra::Coverage coverage;
    ra::Writer writer(io, arena, root, layout, 512, &coverage, &cache, true,
                      ra::RebuildTailWrite::CheckKnownZero, 0);
    ur = io.upper_read_calls;
    const auto hr = io.read_calls[size_t(Purpose::Header)];
    io.run(writer.put({"xb", "new-B-00"}));
    require(io.upper_read_calls == ur && io.read_calls[size_t(Purpose::Header)] == hr &&
                io.run(reader.get("xb")) == "new-B-00",
            "cached Put uses returned control without a cached-generation prerequisite");
    const auto overflow = ds ? ra::Control::Packed::make(1, ra::ExtentState::Open, 264, 1)
                             : ra::Control::Legacy::make(1, ra::ExtentState::Open, 264);
    require(!ra::Control::readable(overflow, layout) &&
                ra::Control::admit(overflow, 24, layout) == ra::Control::Admission::Retry,
            "Open alone is insufficient: overflowing control remains closed");
    const ra::Record replacement[] = {{"xa", "new-A"}, {"xb", "new-B-00"}, {"xc", "old-C"}};
    const auto fresh = ra::build_extent(replacement, {"x", 0, 'm'}, 2, layout);
    const auto fm = ra::decode_extent_meta(fresh, layout);
    std::memcpy(io.at(fresh_addr, fresh.size()), fresh.data(), fresh.size());
    auto control = ra::Control::redirect(io.run(tree_group::read_word(io, left_addr)));
    io.run(tree_group::write_word(io, left_addr, control));
    io.run(tree_group::write_word(io, parent + ra::slot_offset(0),
                                  ra::Slot::extent({0, 8192}, fm.M, fresh.size(), 0).raw));
    unsigned stale_body_reads = 0;
    io.hook = [&](const MemoryIo::Event &e) -> std::string {
      if (e.kind == MemoryIo::EventKind::BeforeRead &&
          (e.purpose == Purpose::Base || e.purpose == Purpose::Delta) &&
          e.addr.p_addr >= left_addr.p_addr + lm.M &&
          e.addr.p_addr < left_addr.p_addr + left_image.size())
        ++stale_body_reads;
      return {};
    };
    require(ra::Control::Legacy::generation(control) == 1 && io.run(reader.get("xa")) == "new-A" &&
                stale_body_reads == 0,
            "same-generation Redirect rejects stale Meta before any stale payload read");
    io.hook = {};
  }
  std::cout << "ART-RA control-only cache/Meta miss/retired P/successor/overflow/Redirect "
               "DS-off+on PASS\n";
}

void art_ra_cold_contract() {
  namespace ra = index_bench::art_ra;
  constexpr uint64_t Root = 8, Parent = 64, Child = 192;
  constexpr uint64_t First = 1024, Middle = 4096, Last = 8192, Fresh = 12288;
  const auto addr = [](uint64_t n) { return r_addr(0, n); };
  for (const auto codec :
       {ra::Kind::ShortSep, ra::Kind::Direct, ra::Kind::Span, ra::Kind::ColumnarAC,
        ra::Kind::Shared, ra::Kind::Blind, ra::Kind::FixedRankShortSep5}) {
    MemoryIo io;
    const ra::ExtentLayout layout{1024, codec == ra::Kind::ShortSep, codec};
    const ra::Record left[] = {
        {"a", "left-one"}, {std::string("a\0", 2), "left-two"}, {"aa", "left-three"}};
    const ra::Record middle[] = {{"abq1", "middle-one"}, {"abq3", "middle-two"}};
    const ra::Record right[] = {{"ac", "right-one"}, {"az", "right-two"}};
    const auto install = [&](uint64_t at, std::span<const ra::Record> rows, ra::Range range) {
      auto bytes = ra::build_extent(rows, range, 1, layout);
      const auto meta = ra::decode_extent_meta(bytes, layout);
      std::memcpy(io.at(addr(at), bytes.size()), bytes.data(), bytes.size());
      return ra::Slot::extent({0, at}, meta.M, bytes.size(), range.start);
    };
    const auto left_slot = install(First, left, {"a", 0, 'a'});
    const auto mid_slot = install(Middle, middle, {"abq", 0, 255});
    const auto right_slot = install(Last, right, {"a", 'c', 255});
    ra::UpperHeader h;
    h.capacity = 4;
    const auto child_slot = ra::Slot::internal({0, Child}, 4, 'b');
    const ra::UpperSlot children[] = {{mid_slot, 255}};
    const ra::UpperSlot parents[] = {{right_slot, 255}, {child_slot, 'b'}, {left_slot, 'a'}};
    const auto install_upper = [&](uint64_t at, const ra::UpperHeader &h, std::string_view partial,
                                   std::span<const ra::UpperSlot> slots) {
      auto bytes = ra::encode_upper(h, partial, slots);
      std::memcpy(io.at(addr(at), bytes.size()), bytes.data(), bytes.size());
    };
    install_upper(Child, h, "q", children);
    install_upper(Parent, h, "a", parents);
    io.run(tree_group::write_word(io, addr(Root), ra::Slot::internal({0, Parent}, 4, 0).raw));
    ra::Reader reader(io, addr(Root), layout);

    std::vector<ra::Record> all;
    all.insert(all.end(), std::begin(left), std::end(left));
    all.insert(all.end(), std::begin(middle), std::end(middle));
    all.insert(all.end(), std::begin(right), std::end(right));
    for (const auto &row : all)
      require(io.run(reader.get(row.key)) == row.value, "ART-RA exact Get");
    require(!io.run(reader.get("abq2")) && !io.run(reader.get("z")), "ART-RA absent Get");
    for (const std::string begin : {"", "a", "ab", "abp", "abq2", "abz", "ad", "z"}) {
      auto first = std::lower_bound(all.begin(), all.end(), begin,
                                    [](const auto &row, const auto &key) { return row.key < key; });
      const auto length = std::min<size_t>(3, all.end() - first);
      require(io.run(reader.scan(begin, 3)) == std::vector<ra::Record>(first, first + length),
              "ART-RA cross-Extent Scan");
    }

    {
      ra::ReadCaches cache(1, 4096, 64, 4096, codec);
      ra::Coverage coverage;
      ra::Reader reader_with_cursor(io, addr(Root), layout, &cache, &coverage);
      require(io.run(reader_with_cursor.get("aa")) == "left-three",
              "ART-RA prime cached internal entry");
      unsigned root_reads = 0;
      io.hook = [&](const MemoryIo::Event &event) -> std::string {
        if (event.kind == MemoryIo::EventKind::BeforeRead && event.addr.p_addr == Root)
          ++root_reads;
        return {};
      };
      require(io.run(reader_with_cursor.get("abq1")) == "middle-one" &&
                  coverage.cached_internal_reads == 1 && root_reads == 0,
              "ART-RA cached internal descent bypasses root");
      cache.clear_quiescent();
      const std::vector<ra::Record> across{middle[0], middle[1], right[0]};
      require(io.run(reader_with_cursor.scan("abq1", 3)) == across && coverage.cursor_reads > 0 &&
                  root_reads == 2,
              "ART-RA Scan cursor keeps parent after a one-slot cache collision");
      io.hook = {};
    }

    {
      const auto image = ra::build_extent(left, {"a", 0, 255}, 123, layout);
      const auto meta = ra::decode_extent_meta(image, layout);
      ra::ReadCaches cache(1, 4096, 2, 1, codec);
      cache.begin_full_meta_preload();
      const ra::Address a{0, 64}, b{0, 192}, c{0, 320};
      cache.preload_meta(a, meta);
      cache.preload_meta(b, meta);
      require(cache.meta(a) && cache.meta(b) && !cache.meta(c) &&
                  cache.audit_meta_quiescent().first == 2 && cache.meta_charge() > 1,
              "ART-RA full residency retains colliding Meta beyond diagnostic budget");
      bool rejected = false;
      try {
        cache.preload_meta(c, meta);
      } catch (const std::exception &) {
        rejected = true;
      }
      require(rejected, "ART-RA full residency reports exhausted table");
      cache.clear_quiescent();
      require(!cache.full_meta_resident() && !cache.meta(a) && !cache.meta(b) &&
                  cache.meta_charge() == 0,
              "ART-RA full residency resets quiescent state");
    }

    {
      ra::ReadCaches full(1, 4096, 64, 4096, codec);
      full.begin_full_meta_preload();
      for (const auto slot : {left_slot, mid_slot, right_slot}) {
        Bytes wire(slot.read_bytes());
        std::memcpy(wire.data(), io.at(addr(slot.address().byte), wire.size()), wire.size());
        full.preload_meta(slot.address(), ra::decode_extent_meta(wire, layout));
      }
      ra::Coverage coverage;
      ra::Reader resident_reader(io, addr(Root), layout, &full, &coverage);
      const auto directories = io.read_calls[size_t(Purpose::Directory)];
      for (const auto &row : all)
        require(io.run(resident_reader.get(row.key)) == row.value,
                "ART-RA full Meta cold Upper exact Get");
      require(io.run(resident_reader.scan("", all.size())) == all &&
                  io.read_calls[size_t(Purpose::Directory)] == directories,
              "ART-RA full Meta used on root/cached-internal/cross-Extent paths");
    }

    ra::ReadCaches caches(64, 4096, 64, 4096, codec);
    ra::Reader cached_reader(io, addr(Root), layout, &caches);
    require(io.run(cached_reader.get("abq1")) == "middle-one" &&
                caches.upper("a") && caches.upper("abq") &&
                caches.upper_charge() == (34 + 9 * 3 + 1) + (34 + 9 + 3) &&
                caches.meta_charge() > 30,
            "ART-RA GET caches and charges both verified Upper nodes");
    const auto upper_reads = io.upper_read_calls;
    const auto header_reads = io.read_calls[size_t(Purpose::Header)];
    const auto directory_reads = io.read_calls[size_t(Purpose::Directory)];
    require(io.run(cached_reader.get("abq1")) == "middle-one" &&
                io.upper_read_calls - upper_reads == 0 &&
                io.read_calls[size_t(Purpose::Header)] - header_reads == 1 &&
                io.read_calls[size_t(Purpose::Directory)] == directory_reads,
            "ART-RA containing-range double hit needs only live E.control/DS");

    // Change P after the P.Header READ of the H1/child batch. H1 alone
    // has already passed. The final path proof must cause another route.
    bool changed = false;
    const auto before = io.read_calls[size_t(Purpose::Directory)];
    io.hook = [&](const MemoryIo::Event &event) -> std::string {
      if (!changed && event.kind == MemoryIo::EventKind::BeforeRead && event.addr.p_addr == Child &&
          event.bytes > 8) {
        ++h.revision;
        install_upper(Parent, h, "a", parents);
        changed = true;
      }
      return {};
    };
    require(io.run(reader.get("abq1")) == "middle-one" && changed &&
                io.read_calls[size_t(Purpose::Directory)] - before == 2,
            "ART-RA final ancestor validation");

    // A captured E remains readable after the writer redirects it and
    // swaps the owning slot. A new Get must observe the replacement.
    auto fresh_rows = std::vector<ra::Record>(std::begin(middle), std::end(middle));
    fresh_rows.front().value = "middle-new";
    const auto replacement = install(Fresh, fresh_rows, {"abq", 0, 255});
    changed = false;
    io.hook = [&](const MemoryIo::Event &event) -> std::string {
      if (!changed && event.kind == MemoryIo::EventKind::BeforeRead &&
          event.purpose == Purpose::Base && event.addr.p_addr >= Middle &&
          event.addr.p_addr < Last) {
        const auto redirect =
            ra::Control::redirect(ra::Control::Legacy::make(1, ra::ExtentState::Open));
        std::memcpy(io.at(addr(Middle), 8), &redirect, 8);
        std::memcpy(io.at(addr(Child) + ra::slot_offset(0), 8), &replacement.raw, 8);
        changed = true;
      }
      return {};
    };
    require(io.run(reader.get("abq1")) == "middle-one" && changed &&
                io.run(reader.get("abq1")) == "middle-new",
            "ART-RA captured view");
    require(io.run(cached_reader.get("abq1")) == "middle-new" &&
                io.run(cached_reader.get("abq1")) == "middle-new",
            "ART-RA Redirect refreshes cached slot even without Upper revision");

    ra::Bytes delta;
    ra::append_record(delta, {"abq1", "delta-old"});
    ra::append_record(delta, {"abq1", "delta-new"});
    const auto raw = ra::Control::Legacy::make(1, ra::ExtentState::Open) +
                     2 * ra::Control::increment(delta.size() / 2, layout.ds);
    const auto meta = ra::decode_extent_meta(
        {io.at(addr(Fresh), replacement.read_bytes()), replacement.read_bytes()}, layout);
    const auto delta_addr = addr(Fresh) + meta.M + meta.B;
    io.run(tree_group::write_word(io, addr(Fresh), raw));
    changed = false;
    uint64_t upper_before_delta = 0;
    io.hook = [&](const MemoryIo::Event &event) -> std::string {
      if (!changed && event.kind == MemoryIo::EventKind::AfterRead &&
          event.purpose == Purpose::Delta) {
        upper_before_delta = io.upper_read_calls;
        std::memcpy(io.at(delta_addr, delta.size()), delta.data(), delta.size());
        changed = true;
      }
      return {};
    };
    require(io.run(reader.get("abq1")) == "delta-new" && changed &&
                io.upper_read_calls == upper_before_delta,
            "ART-RA Delta local retry and last-write ordering");
  }
  std::cout << "ART-RA cold Get/Scan, ancestor race, captured Extent, Delta retry PASS\n";
}

void art_ra_length_ds_contract() {
  namespace ra = index_bench::art_ra;
  ra::ExtentLayout layout{4096, true, ra::Kind::ShortSep, 4, true, false, false, true};
  require(layout.ds_bytes() == 384, "2B DS 4KiB reservation");
  auto small = layout;
  small.delta_capacity = 1024;
  require(small.ds_bytes() == 128, "2B DS 1KiB reservation");
  require(ra::LengthDsEntry::make(504, 511).record_bytes() == 504 &&
              ra::LengthDsEntry::make(512, 511).record_bytes() == 0,
          "2B DS max length and escape");
  MemoryIo io;
  tree_group::SourceArena arena({{r_addr(0, 4096), 8ULL << 20}});
  const r_addr root(0, 8);
  ra::ReadCaches caches(256, 1 << 20, 1024, 1 << 20, layout.codec, true, true, false);
  ra::Coverage coverage;
  ra::Writer w0(io, arena, root, layout, 8192, &coverage, &caches, true,
                ra::RebuildTailWrite::CheckKnownZero, 0);
  ra::Writer w1(io, arena, root, layout, 8192, &coverage, &caches, true,
                ra::RebuildTailWrite::CheckKnownZero, 1);
  ra::Writer w2(io, arena, root, layout, 8192, &coverage, &caches, true,
                ra::RebuildTailWrite::CheckKnownZero, 2);
  ra::Writer w3(io, arena, root, layout, 8192, &coverage, &caches, true,
                ra::RebuildTailWrite::CheckKnownZero, 3);
  io.run(w0.initialize());
  auto p0 = io.launch(w0.put({"k0", std::string(8, 'a')}));
  auto p1 = io.launch(w1.put({"k1", std::string(16, 'b')}));
  auto p2 = io.launch(w2.put({"k2", std::string(24, 'c')}));
  auto p3 = io.launch(w3.put({"k3", std::string(32, 'd')}));
  io.finish(p0);
  io.finish(p1);
  io.finish(p2);
  io.finish(p3);
  const ra::Slot root_entry{io.run(tree_group::read_word(io, root))};
  const auto root_address = index_bench::art8::remote(root_entry.address());
  const auto root_node =
      ra::decode_upper({io.at(root_address, root_entry.read_bytes()), root_entry.read_bytes()},
                       root_entry.capacity());
  require(root_node.slots.size() == 1 && root_node.slots[0].slot.is_extent(),
          "2B fixture root owns the initial Extent");
  const auto entry = root_node.slots[0].slot;
  const auto address = index_bench::art8::remote(entry.address());
  auto meta =
      ra::decode_extent_meta({io.at(address, entry.read_bytes()), entry.read_bytes()}, layout);
  require(meta.length_ds && ra::Control::Packed::count(meta.control) == 4,
          "2B DS joint reservation count");
  uint64_t word;
  std::memcpy(&word, io.at(address + 8, 8), 8);
  unsigned total = 0;
  std::array<ra::DsEntry, 4> expanded;
  for (unsigned i = 0; i < 4; ++i) {
    ra::LengthDsEntry d{uint16_t(word >> (16 * i))};
    require(d.published() && d.record_bytes() >= 24, "2B four masked lanes preserve neighbours");
    auto row = ra::read_record(
        {io.at(address + meta.M + meta.B + total, d.record_bytes()), d.record_bytes()}, true);
    require(row && row->bytes == d.record_bytes(), "2B length prefix matches physical record");
    expanded[i] = ra::DsEntry::make(total, d.code());
    total += d.record_bytes();
  }
  require(total == ra::Control::tail(meta.control, true),
          "2B prefix length sum equals captured tail");
  auto full_used = ra::plan_delta_read(meta, layout, "zzzz", true, 0, true, 2, {}, false, true);
  require(full_used.size == 1 && full_used.spans[0].first == 0 &&
              full_used.spans[0].second == total && full_used.bytes == total &&
              full_used.candidates == 4 && !full_used.fallback,
          "full-used control spans variable-length 2B descriptors without filtering");
  auto compact = ra::CachedBaseMeta::make(meta, true, false);
  auto prior = meta;
  prior.length_ds = false;
  prior.ds = {reinterpret_cast<const uint8_t *>(expanded.data()), sizeof(expanded)};
  auto normal = ra::CachedBaseMeta::make(prior, true, false);
  require(compact->length_ds() && compact->descriptor_count() == 4 &&
              normal->charge(layout.codec) - compact->charge(layout.codec) == 8,
          "2B cached descriptors keep actual two-byte charge");
  auto view = compact->view(meta.control, {}, meta.range, layout.codec);
  require(view.length_ds && view.ds.size() == 8, "2B cached view format and stride");
  ra::Reader reader(io, root, layout, nullptr, &coverage);
  for (auto key : {"k0", "k1", "k2", "k3"})
    require(io.run(reader.get(key)).has_value(), "2B cold Get preserves records");
  const auto original = ra::LengthDsEntry{uint16_t(word)};
  uint16_t unpublished = original.raw & ~ra::LengthDsEntry::Published;
  std::memcpy(io.at(address + 8, 2), &unpublished, 2);
  auto broken =
      ra::decode_extent_meta({io.at(address, entry.read_bytes()), entry.read_bytes()}, layout);
  require(ra::plan_delta_read(broken, layout, "k0", true, 0, true, 2).fallback &&
              io.run(reader.get("k0")).has_value(),
          "2B unpublished predecessor falls back safely");
  uint16_t wrong = ra::LengthDsEntry::make(original.record_bytes() + 8, original.code()).raw;
  std::memcpy(io.at(address + 8, 2), &wrong, 2);
  broken = ra::decode_extent_meta({io.at(address, entry.read_bytes()), entry.read_bytes()}, layout);
  require(ra::plan_delta_read(broken, layout, "k0", true, 0, true, 2).fallback,
          "2B length-sum mismatch falls back");
  std::memcpy(io.at(address + 8, 2), &original.raw, 2);
  caches.clear_quiescent();
  caches.configure_ds_prefix_cache(true);
  ra::Reader cached_reader(io, root, layout, &caches, &coverage);
  require(io.run(cached_reader.get("k0")).has_value(), "2B cached fill");
  auto kept = caches.meta(entry.address());
  require(kept && kept->length_ds(), "2B cache keeps format bit");
  const auto longkey = std::string("z") + std::string(520, 'x');
  io.run(w0.put({longkey, "VALUE008"}));
  require(io.run(cached_reader.get(longkey)) == "VALUE008", "2B cache growth/escape retains value");
  io.run(w1.put({"k0", "LATEST08"}));
  require(io.run(reader.get("k0")) == "LATEST08", "2B last-write after long-record escape");
  auto rows = io.run(reader.scan("", 100));
  require(rows.size() == 5 && rows.back().key == longkey, "2B full fallback ordered Scan");
  std::cout
      << "ART-RA 2B DS four-lane publication/cache charge/growth/escape/tail/CRC/last-write PASS\n";
}

void art_ra_marked_delta_slots_contract(bool check_positions = false) {
  namespace ra = index_bench::art_ra;
  const ra::ExtentLayout layout{.delta_capacity = 4096,
                                .ds = true,
                                .codec = ra::Kind::Blind,
                                .sources = 1,
                                .base_relative_ds = true,
                                .length_ds = true,
                                .new_key_bit_ds = true};
  MemoryIo io;
  tree_group::SourceArena arena({{r_addr(0, 65536), 16U << 20}});
  const r_addr root(0, 8);
  ra::ReadCaches caches(256, 1 << 20, 1024, 1 << 20, layout.codec, true, true, false);
  caches.configure_ds_prefix_cache(false);
  ra::Coverage coverage;
  ra::Writer writer(io, arena, root, layout, 32768, &coverage, &caches, true,
                    ra::RebuildTailWrite::CheckKnownZero, 0);
  io.run(writer.initialize());
  const auto key = [](unsigned rank) { return "k" + std::to_string(100000 + rank); };
  std::vector<ra::Record> base;
  std::map<std::string, std::string> oracle;
  for (unsigned i = 0; i < 128; ++i) {
    base.push_back({key(2 * i), std::string(32, 'a')});
    oracle.emplace(base.back().key, base.back().value);
  }

  auto image = ra::build_extent(base, {"", 0, 255}, 1, layout);
  const auto meta = ra::decode_extent_meta(image, layout);
  const auto address = arena.allocate(image.size(), 64, tree_group::AllocationKind::Extent);
  io.run(io.write(address, image.data(), image.size(), Purpose::Publication));
  const auto leaf = ra::Slot::extent(index_bench::art8::local(address), meta.M, image.size(), 0);
  const ra::Slot parent{io.run(tree_group::read_word(io, root))};
  const ra::UpperSlot children[] = {{leaf, 255}};
  ra::UpperHeader header;
  header.capacity = parent.capacity();
  const auto upper = ra::encode_upper(header, "", children);
  io.run(io.write(index_bench::art8::remote(parent.address()), upper.data(), upper.size(),
                  Purpose::Upper));

  if (check_positions) {
    require(ra::bi_delta::side_tagged(), "position test needs two-sided slots");
    {
      ra::ReadCaches routes(8, 4096, 64, 4096, layout.codec, true);
      routes.enable_d2_budget(1 << 20);
      const auto node = ra::decode_upper(upper, header.capacity);
      std::vector<std::string> prefixes;
      for (unsigned i = 0; prefixes.size() < 2 && i < 100000; ++i) {
        auto s = std::to_string(i);
        if ((std::hash<std::string_view>{}(s) >> 48) % 127 == 0)
          prefixes.push_back(s);
      }
      require(prefixes.size() == 2, "test prefix tag collision");
      for (unsigned i = 2; i < 8; ++i)
        prefixes.push_back("x" + std::to_string(i));
      for (auto &p : prefixes)
        routes.fill_upper(ra::CachedUpperNode::make(parent.address(), node, p));
      for (auto &p : prefixes)
        require(routes.upper(p) && routes.upper(p)->prefix() == p, "resident prefix");
      auto a = routes.upper(prefixes[0]);
      auto updated = routes.refresh_upper_slot(a, 0, leaf);
      require(updated && updated != a, "update correct way");
      routes.invalidate_upper(a);
      require(routes.upper(prefixes[0]) == updated, "stale invalidation rejected");
      routes.invalidate_upper(updated);
      require(!routes.upper(prefixes[0]) && routes.upper(prefixes[1]), "collision separation");
      routes.fill_upper(ra::CachedUpperNode::make(parent.address(), node, "new"));
      routes.fill_upper(ra::CachedUpperNode::make(parent.address(), node, "wrap"));
      const auto audit = routes.audit_upper_quiescent();
      require(routes.upper("wrap") && audit.objects == 8 &&
                  audit.resident_charge + audit.table_bytes + routes.meta_table_bytes() ==
                      routes.d2_total(),
              "route replacement and total accounting");
      routes.clear_quiescent();
      require(!routes.upper("wrap") &&
                  routes.d2_total() == audit.table_bytes + routes.meta_table_bytes(),
              "clear route tags");
    }
    {
      ra::ReadCaches pair(2, 256, 8, 4096, layout.codec, true);
      pair.enable_d2_budget(16384);
      pair.configure_ds_prefix_cache(true);
      const auto put_hint = [&](std::string_view k, unsigned at, bool writer = false) {
        pair.remember_position(
            k, ra::ReadCaches::Position::make({0, 64}, 1, at, 24, 32, 1, writer, writer));
      };
      put_hint("a", 48);
      put_hint("b", 72);
      require(pair.position_bytes() == 64 && pair.position("a").offset == 48 &&
                  pair.position("b").offset == 72,
              "two read hints share one cache line");
      put_hint("c", 96);
      require(!pair.position("a").bytes && pair.position("b").bytes, "read recency");
      put_hint("new", 120, true);
      put_hint("new", 120); // reader validated the writer's publication
      put_hint("d", 144);
      put_hint("e", 168);
      pair.remember_position("d", {});
      require(pair.position("e").offset == 168 && pair.position("new").offset == 120,
              "unrelated read fills and stale invalidation preserve write");
      put_hint("next", 192, true);
      put_hint("f", 216);
      require(pair.position("next").offset == 192 && pair.position("f").offset == 216,
              "later publication moves priority");
      pair.clear_quiescent();
      require(!pair.position("f").bytes && !pair.position("next").bytes, "both hints cleared");
    }
    caches.clear_quiescent();
    caches.enable_d2_budget(4 << 20);
    caches.configure_ds_prefix_cache(true);
    ra::Reader probe(io, root, layout, &caches, &coverage);
    const auto get = [&](unsigned rank) { return io.run(probe.get(key(rank))); };
    const auto repeat = [&](unsigned rank) {
      for (int i = 0; i < 4; ++i)
        require(get(rank) == oracle.at(key(rank)), "position replay returned stale value");
    };
    const auto put = [&](unsigned rank, std::string value) {
      io.run(writer.put({key(rank), value}));
      oracle[key(rank)] = value;
    };
    repeat(2);
    require(coverage.point_base > 0 && !get(1), "cold, hit and absence");
    auto hint = caches.position(key(2));
    require(hint.bytes && !hint.delta, "missing base hint");
    caches.remember_position(key(4), hint);
    require(get(4) == oracle.at(key(4)) && coverage.point_stale, "full-key check on wrong tag");
    const auto old_stale = coverage.point_stale;
    put(2, "updated");
    require(caches.position(key(2)).from_write, "writer publishes a location");
    caches.remember_position(key(2), hint); // another CN can still hold the old Base location
    repeat(2);
    require(coverage.point_stale > old_stale && coverage.point_delta,
            "changed control must reject old Base");
    put(245, "right");
    repeat(245);
    require(coverage.point_published, "first read checked the published record");
    require(caches.position(key(245)).delta, "right end not cached");
    put(245, "newest");
    caches.remember_position(key(245), {}); // force the regular newest-candidate path
    repeat(245);
    put(7, "left");
    repeat(7);
    auto historic = caches.position(key(7));
    require(historic.delta && historic.watch && !historic.from_write, "validated append location");
    put(245, "remote change on right");
    const auto advanced = coverage.point_advanced;
    repeat(7);
    require(coverage.point_advanced > advanced, "unrelated growth retains prior match");
    historic = caches.position(key(7));
    put(7, "replacement");
    caches.remember_position(key(7), historic);
    repeat(7);
    require(coverage.point_redirected, "later matching Delta supersedes earlier version");
    require(caches.position(key(7)).delta, "left end not cached");
    put(7, "older");
    put(7, "last matching");
    io.run(writer.put({key(7) + "b", "other key, same gap"}));
    repeat(7);
    require(coverage.newest_ok, "newest matching record");
    require(coverage.newest_miss, "same gap requires full-key fallback");
    // Two distinct prefixes of the same Extent, each with a new publication.
    const auto before_ahead = coverage.ds_ahead_used;
    put(2, "first advance");
    caches.remember_position(key(2), {});
    require(get(2) == oracle.at(key(2)), "observe growth");
    put(2, "second advance");
    caches.remember_position(key(2), {});
    require(get(2) == oracle.at(key(2)), "observe growth on the next read");
    std::cout << "point checks " << coverage.newest_ok << " " << coverage.newest_miss << " "
              << coverage.ds_ahead << " " << coverage.ds_ahead_used << "\n";
    require(coverage.ds_ahead && coverage.ds_ahead_used > before_ahead,
            "advance in prefetched summaries");

    const auto before_rebuild = caches.position(key(7));
    for (int i = 0; i < 130; ++i)
      put(2, std::string(24, 'a' + i % 20));
    caches.remember_position(key(7), before_rebuild);
    repeat(2);
    repeat(245);
    repeat(7);
    require(caches.position_bytes() > 0 && caches.d2_total() <= caches.d2_limit(),
            "position budget");
    caches.clear_quiescent();
    require(!caches.position(key(2)).bytes &&
                caches.d2_total() == caches.position_bytes() + caches.meta_table_bytes() +
                                         caches.audit_upper_quiescent().table_bytes,
            "position reset and accounting");
    std::cout << "GET positions, collision, overwrite, both ends, rebuild, cache reset PASS\n";
    return;
  }
  constexpr std::array<unsigned, 7> lengths{280, 152, 160, 200, 288, 320, 512};
  constexpr std::array<unsigned, 7> slots{288, 152, 160, 224, 288, 320, 512};
  const auto put_sized = [&](unsigned rank, unsigned bytes, char fill) {
    auto k = key(rank);
    std::string value(bytes - 8 - k.size(), fill);
    io.run(writer.put({k, value}));
    oracle[k] = value;
  };
  unsigned offset = 0;
  for (unsigned i = 0; i < lengths.size(); ++i) {
    const auto rank = i * 30 + 1;
    put_sized(rank, lengths[i], char('b' + i));
    ra::LengthDsEntry entry;
    std::memcpy(&entry, io.at(address + ra::ControlBytes + i * 2, 2), 2);
    auto wire =
        std::span<const uint8_t>(io.at(address + meta.M + meta.B + offset, slots[i]), slots[i]);
    const auto row = ra::read_record(wire, true);
    require(entry.published() && (entry.raw & ra::LengthDsEntry::NewKeyBit) &&
                entry.record_bytes(true) == slots[i] && row && row->bytes == lengths[i] &&
                row->key == key(rank) && row->value == oracle[key(rank)] &&
                std::all_of(wire.begin() + lengths[i], wire.end(), [](uint8_t b) { return !b; }),
            "marked 2B DS publishes an exact CRC and zero-padded slot");
    offset += slots[i];
  }
  const auto control = io.run(tree_group::read_word(io, address));
  require(ra::Control::Packed::tail(control) == offset &&
              ra::Control::Packed::count(control) == lengths.size(),
          "marked slot sizes close the FAA tail");

  ra::Reader reader(io, root, layout, &caches, &coverage);
  const auto verify_scan = [&](std::string_view first, unsigned limit) {
    const auto rows = io.run(reader.scan(first, limit));
    auto next = oracle.lower_bound(std::string(first));
    const auto expected = std::min<size_t>(limit, std::distance(next, oracle.end()));
    require(rows.size() == expected, "marked Delta Scan returned count");
    for (const auto &row : rows) {
      require(row.key == next->first && row.value == next->second,
              "marked Delta Scan matches the oracle");
      ++next;
    }
  };
  unsigned delta_read = 0;
  io.hook = [&](const MemoryIo::Event &event) {
    if (event.kind == MemoryIo::EventKind::BeforeRead && event.purpose == Purpose::Delta)
      delta_read += event.bytes;
    return std::string{};
  };
  verify_scan(key(0), 5);
  io.hook = {};
  require(delta_read >= slots.front() && delta_read < offset,
          "marked short Scan prunes other padded Delta slots");

  put_sized(229, 1032, 'X');
  ra::LengthDsEntry escaped;
  std::memcpy(&escaped, io.at(address + ra::ControlBytes + lengths.size() * 2, 2), 2);
  require(escaped.published() && escaped.record_bytes(true) == 0,
          "marked Delta records above 1024 B publish the escape code");
  require(io.run(reader.get(key(229))) == oracle[key(229)], "marked escape full Delta read");
  for (unsigned i = 0; i < 16 && !coverage.ordinary; ++i)
    put_sized(300 + i, 512, 'Y');
  require(coverage.ordinary, "marked mixed-slot COW must run");
  verify_scan(key(0), 256);
  for (const auto &[k, value] : oracle)
    require(io.run(reader.get(k)) == value, "marked COW preserved canonical records");
  std::cout << "ART-RA marked Delta mixed-length publication, crop, escape, COW and CRC PASS\n";
}

void shared_direct_build_compatibility_contract() {
  namespace codec = index_bench::compact_codec;
  const char *saved = std::getenv("DMINDEX_COMPACT_BUILD_FAST");
  const std::optional<std::string> old = saved ? std::optional<std::string>(saved) : std::nullopt;
  setenv("DMINDEX_COMPACT_BUILD_FAST", "flat", 1);
  uint64_t state = 2333, checks = 0;
  auto random = [&] {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    return state;
  };
  for (const auto &owner : std::vector<std::string>{"", "owner", std::string(32, 'p')})
    for (unsigned n : {2U, 3U, 8U, 17U, 64U, 255U, 512U, 1024U}) {
      std::set<std::string> unique{owner, owner + std::string(1, '\0')};
      if (n >= 8)
        for (unsigned i = 0; i < 4; ++i)
          unique.insert(owner + std::string(64, '\0') + char(i));
      while (unique.size() < n) {
        std::string key = owner;
        const auto length = 1 + random() % 40;
        for (unsigned i = 0; i < length; ++i)
          key += char(random());
        unique.insert(std::move(key));
      }
      std::vector<std::string> keys(unique.begin(), unique.end());
      std::vector<std::string_view> views;
      for (const auto &key : keys)
        views.push_back(key);
      const auto reference = codec::build_shared_reference_views(views, owner);
      const auto optimized = codec::build_shared_views(views, owner);
      require(reference == optimized && codec::build(codec::Kind::Shared, keys, owner) == optimized,
              "A direct builder changed old wire bytes");
      codec::validate(codec::Kind::Shared, optimized);
      require(codec::count(codec::Kind::Shared, optimized) == n, "A direct builder cardinality");
      for (unsigned i = 0; i < n; ++i) {
        auto q = codec::query(codec::Kind::Shared, optimized, keys[i], owner);
        require(q.lo <= i && i <= q.hi, "A direct binary/EOS query rank");
        ++checks;
      }
      const auto b_reference = codec::build_blind_reference_views(views, owner);
      const auto b_optimized = codec::build_blind_views(views, owner);
      require(b_reference == b_optimized &&
                  codec::build(codec::Kind::Blind, keys, owner) == b_optimized,
              "B direct builder changed old wire bytes");
      codec::validate(codec::Kind::Blind, b_optimized);
      require(codec::count(codec::Kind::Blind, b_optimized) == n, "B direct builder cardinality");
      for (unsigned i = 0; i < n; ++i) {
        auto probe = keys[i];
        probe.push_back('\0');
        auto q = codec::query(codec::Kind::Blind, b_optimized, probe, owner);
        unsigned rank = q.lo;
        if (q.kind == codec::ResultKind::SpeculativeCandidate)
          rank = codec::refine_from_witness(codec::Kind::Blind, b_optimized, probe, owner, q,
                                            keys.at(q.lo));
        require(rank == unsigned(std::lower_bound(keys.begin(), keys.end(), probe) - keys.begin()),
                "B direct binary/EOS nonmember refinement");
        ++checks;
      }
    }
  if (old)
    setenv("DMINDEX_COMPACT_BUILD_FAST", old->c_str(), 1);
  else
    unsetenv("DMINDEX_COMPACT_BUILD_FAST");
  std::cout << "A/B direct build legacy-byte/EOS/binary/long-path/view compatibility PASS checks="
            << checks << "\n";
}

void art_ra_mixed_history_contract() {
  namespace ra = index_bench::art_ra;
  namespace history = index_bench::ycsba;
  constexpr unsigned sources = 4, N = 128, operations = 8192;
  const auto initial = [](uint64_t key) {
    return 0x123456789abcdef0ULL ^ (key * 0x9e3779b97f4a7c15ULL);
  };
  const auto key = [](unsigned id) { return std::to_string(10000000 + id); };
  const auto value = [](uint64_t x) {
    std::string out(8, '\0');
    std::memcpy(out.data(), &x, 8);
    return out;
  };
  for (unsigned mode = 0; mode < 3; ++mode) {
    MemoryIo io;
    io.delay_writes = true;
    io.yield_upper_io = true;
    const ra::ExtentLayout layout{256,   mode != 0, ra::Kind::Shared, sources, mode == 2,
                                  false, false,     mode == 2};
    const r_addr root(0, 8);
    ra::ReadCaches cache(1024, 2U << 20, 8192, 8U << 20, layout.codec, true, true, false);
    std::array<ra::Coverage, sources> coverage;
    std::array<std::unique_ptr<tree_group::SourceArena>, sources> arenas;
    std::array<std::unique_ptr<ra::Writer>, sources> writers;
    std::array<std::unique_ptr<ra::Reader>, sources> readers;
    for (unsigned s = 0; s < sources; ++s) {
      arenas[s].reset(
          new tree_group::SourceArena({{r_addr(0, 65536 + s * (8ULL << 20)), 8ULL << 20}}));
      writers[s] =
          std::make_unique<ra::Writer>(io, *arenas[s], root, layout, 512, &coverage[s], &cache,
                                       true, ra::RebuildTailWrite::CheckKnownZero, s);
      readers[s] = std::make_unique<ra::Reader>(io, root, layout, &cache, &coverage[s]);
    }
    io.run(writers[0]->initialize());
    for (unsigned k = 0; k < N; ++k)
      io.run(writers[0]->put({key(k), value(initial(k))}));
    std::vector<history::Access> journal;
    journal.reserve(operations);
    unsigned changed_reads = 0;
    auto operation = [&](unsigned s, unsigned local) -> task<> {
      uint64_t mix = uint64_t(local) + 0x9e3779b97f4a7c15ULL * (s + 2333);
      mix = (mix ^ (mix >> 30)) * 0xbf58476d1ce4e5b9ULL;
      mix = (mix ^ (mix >> 27)) * 0x94d049bb133111ebULL;
      mix ^= mix >> 31;
      const unsigned k = mix % 64;
      const bool updating = (mix >> 16) & 1;
      auto &w = coverage[s].witness;
      w.enabled = true;
      w.valid = false;
      uint64_t observed;
      if (updating) {
        observed = history::version_value(initial(k), s, local);
        co_await writers[s]->put({key(k), value(observed)});
      } else {
        auto got = co_await readers[s]->get(key(k));
        require(got && got->size() == 8, "RA mixed existing-key value");
        std::memcpy(&observed, got->data(), 8);
        changed_reads += observed != initial(k);
      }
      require(w.valid && w.generation, "RA mixed real access witness");
      journal.push_back(updating ? history::put(k, w.generation, w.position, observed)
                                 : history::get(k, w.generation, w.position, observed));
    };
    for (unsigned local = 0; local < operations / sources; ++local) {
      std::array<std::shared_ptr<MemoryIo::Completion<void>>, sources> pending;
      for (unsigned s = 0; s < sources; ++s)
        pending[s] = io.launch(operation(s, local));
      for (auto &p : pending)
        io.finish(p);
    }
    history::Header report;
    const auto expected = history::validate(journal, N, initial, report);
    require(report.ops == operations && report.reads && report.updates && changed_reads,
            "RA mixed gate did not observe changed values");
    for (unsigned k = 0; k < N; ++k)
      require(io.run(readers[0]->get(key(k))) == value(expected[k]), "RA mixed final state");
    std::cout << "ART-RA changed-value concurrent history/final state PASS mode=" << mode
              << " ops=" << report.ops << " reads=" << report.reads << " updates=" << report.updates
              << " changed_reads=" << changed_reads << "\n";
  }
}

void art_ra_obsolete_proof_contract() {
  namespace ra = index_bench::art_ra;
  const ra::ExtentLayout layout{4096, true, ra::Kind::Shared, 1, true, false, false, true};
  MemoryIo io;
  tree_group::SourceArena arena({{r_addr(0, 4096), 8ULL << 20}});
  const r_addr root(0, 8);
  ra::Writer writer(io, arena, root, layout, 8192);
  io.run(writer.initialize());
  std::vector<ra::Record> expected;
  for (unsigned i = 0; i < 200; ++i) {
    auto key = std::to_string(10000000 + i);
    io.run(writer.put({key, "ORIGINAL"}));
    expected.push_back({key, "ORIGINAL"});
  }
  const ra::Slot r{io.run(tree_group::read_word(io, root))};
  const auto p = index_bench::art8::remote(r.address());
  const auto node = ra::decode_upper({io.at(p, r.read_bytes()), r.read_bytes()}, r.capacity());
  require(node.slots.size() == 1 && node.slots[0].slot.is_extent(),
          "obsolete proof fixed-range fixture");
  const auto slot = node.slots[0].slot;
  const auto addr = index_bench::art8::remote(slot.address());
  const auto meta = [&] {
    return ra::decode_extent_meta({io.at(addr, slot.read_bytes()), slot.read_bytes()}, layout);
  };
  const auto old = meta();
  require(old.N >= 2, "obsolete proof nontrivial G1 Base");
  io.run(writer.put({expected.back().key, "UPDATED8"}));
  expected.back().value = "UPDATED8";
  auto current = meta();
  require(ra::Control::Packed::count(current.control) ==
              ra::Control::Packed::count(old.control) + 1,
          "obsolete proof update is one append without COW");
  ra::ReadCaches caches(256, 1 << 20, 1024, 1 << 20, layout.codec);
  caches.configure_ds_prefix_cache(false);
  caches.configure_obsolete_proof_preload(true);
  caches.begin_full_meta_preload();
  caches.preload_meta(slot.address(), current);
  ra::Coverage coverage;
  ra::Reader reader(io, root, layout, &caches, &coverage);
  require(io.run(reader.scan("", 400)) == expected && io.run(reader.scan("", 400)) == expected,
          "obsolete proof preserves values, ordering, and different keys in one cell");
  require(coverage.delta_plans.obsolete_learned && coverage.delta_plans.obsolete_skipped,
          "obsolete proof learned and used through actual Reader");
  require(io.run(reader.get(expected.back().key)) == "UPDATED8",
          "obsolete proof Get returns latest value");
  auto cached = caches.meta(slot.address());
  auto before = cached->view(old.control, current.ds, current.range, layout.codec);
  auto plain = before;
  plain.obsolete = nullptr;
  const auto a = ra::plan_delta_read(before, layout, "", false, before.N, true, 2);
  const auto b = ra::plan_delta_read(plain, layout, "", false, plain.N, true, 2);
  require(!a.obsolete_skipped && a.bytes == b.bytes && a.spans == b.spans,
          "old captured control rejects future overwrite witnesses");
  const auto raw = ra::CachedBaseMeta::make(current, false, false);
  require(cached->charge(layout.codec) >= raw->charge(layout.codec) + 32 &&
              cached->charge(layout.codec) <= raw->charge(layout.codec) + 39,
          "obsolete proof actual aligned charge");
  const auto fields = caches.audit_meta_fields_quiescent();
  require(fields.obsolete_proof == 32 && fields.charge == cached->charge(layout.codec),
          "obsolete proof field accounting");
  std::cout << "ART-RA obsolete full-key witness/current-old control/Reader Scan-Get/aligned "
               "budget PASS\n";
}

void art_ra_value_sizes_contract() {
  namespace ra = index_bench::art_ra;
  for (unsigned value_bytes : {8U, 16U, 32U, 64U, 128U})
    for (bool ds : {false, true}) {
      MemoryIo io;
      tree_group::SourceArena arena({{r_addr(0, 65536), 16U << 20}});
      const ra::ExtentLayout layout{4096, ds};
      const r_addr root(0, 8);
      ra::ReadCaches cache(1024, 1U << 20, 2048, 1U << 20, layout.codec, true, true, false);
      cache.configure_ds_prefix_cache(ds);
      ra::Coverage coverage;
      ra::Writer writer(io, arena, root, layout, 4096, &coverage, &cache, true,
                        ra::RebuildTailWrite::CheckKnownZero, 0);
      io.run(writer.initialize());
      std::map<std::string, std::string> expected;
      for (unsigned j = 0; j < 512; ++j) {
        const unsigned i = (j * 157) % 512;
        auto key = "v" + std::to_string(100000 + i);
        auto value = std::string(value_bytes, char('a' + i % 23));
        io.run(writer.put({key, value}));
        expected[key] = value;
      }
      for (unsigned i = 0; i < 512; i += 7) {
        auto key = "v" + std::to_string(100000 + i);
        auto value = std::string(value_bytes, 'Z');
        io.run(writer.put({key, value}));
        expected[key] = value;
      }
      ra::Reader reader(io, root, layout, &cache);
      for (const auto &[key, value] : expected)
        require(io.run(reader.get(key)) == value, "ART-RA variable Value Get/last-write");
      for (unsigned L : {1U, 5U, 10U, 25U, 50U})
        for (unsigned start : {0U, 113U, 487U}) {
          auto key = "v" + std::to_string(100000 + start);
          auto rows = io.run(reader.scan(key, L));
          auto it = expected.lower_bound(key);
          size_t n = 0;
          while (it != expected.end() && n < L) {
            require(n < rows.size() && rows[n].key == it->first && rows[n].value == it->second,
                    "ART-RA variable Value Scan");
            ++n;
            ++it;
          }
          require(rows.size() == n, "ART-RA variable Value Scan size");
        }
      require(coverage.ordinary && coverage.splits, "ART-RA variable Value rebuild/split coverage");
      const auto fields = cache.audit_meta_fields_quiescent();
      require(fields.charge == cache.audit_meta_quiescent().second, "ART-RA Meta field census");
    }
  std::cout << "ART-RA DS-off/on V8/16/32/64/128 Get/Scan/rebuild/split/CRC PASS\n";
}

void art_ra_no_source_proof_contract() {
  namespace ra = index_bench::art_ra;
  MemoryIo io;
  tree_group::SourceArena arena({{r_addr(0, 8192), 8U << 20}});
  const ra::ExtentLayout layout{256, true};
  const r_addr root(0, 8), parent(0, 64), old(0, 1024), next(0, 4096);
  const ra::Record base[] = {{"xa", "base-A"}, {"xz", "base-Z"}};
  const auto image = ra::build_extent(base, {"x", 0, 255}, 1, layout);
  const auto meta = ra::decode_extent_meta(image, layout);
  const auto extent = ra::Slot::extent({0, 1024}, meta.M, image.size(), 0);
  ra::UpperHeader h;
  h.capacity = 4;
  const ra::UpperSlot entries[] = {{extent, 255}};
  const auto node = ra::encode_upper(h, "x", entries);
  io.run(io.write(old, image.data(), image.size(), Purpose::Publication));
  io.run(io.write(parent, node.data(), node.size(), Purpose::Upper));
  io.run(tree_group::write_word(io, root, ra::Slot::internal({0, 64}, 4, 0).raw));
  ra::ReadCaches cache(64, 1U << 20, 64, 8192, layout.codec, true);
  ra::Coverage c;
  ra::Writer w0(io, arena, root, layout, 512, &c, &cache, true,
                ra::RebuildTailWrite::CheckKnownZero, 0);
  ra::Writer w1(io, arena, root, layout, 512, &c, &cache, true,
                ra::RebuildTailWrite::CheckKnownZero, 1);
  cache.fill_upper(ra::CachedUpperNode::make({0, 64}, ra::decode_upper(node, 4), "x"));
  cache.fill_write_geometry({0, 1024}, meta.M, meta.B, meta.control);
  const auto ur = io.upper_read_calls, hr = io.read_calls[size_t(Purpose::Header)];
  io.run(w0.put({"xb", "value-01"}));
  io.run(w1.put({"xc", "value-02"}));
  require(io.upper_read_calls == ur && io.read_calls[size_t(Purpose::Header)] == hr &&
              c.put_ds_direct_accepted == 2,
          "first FAA needs no prior Source success/precheck");
  const ra::Record rows[] = {
      {"xa", "base-A"}, {"xb", "value-01"}, {"xc", "value-02"}, {"xz", "base-Z"}};
  const auto fresh = ra::build_extent(rows, {"x", 0, 255}, 2, layout);
  const auto fm = ra::decode_extent_meta(fresh, layout);
  io.run(io.write(next, fresh.data(), fresh.size(), Purpose::Publication));
  io.run(tree_group::write_word(io, old,
                                ra::Control::Packed::make(1, ra::ExtentState::Open, 280, 11)));
  unsigned old_reserves = 0, closed_reads = 0;
  bool released = false;
  io.hook = [&](const MemoryIo::Event &e) -> std::string {
    if (e.kind == MemoryIo::EventKind::BeforeReserve && e.addr == old)
      ++old_reserves;
    if (!released && e.kind == MemoryIo::EventKind::BeforeRead && e.addr == old &&
        e.purpose == Purpose::Directory && ++closed_reads == 8) {
      uint64_t word;
      std::memcpy(&word, io.at(old, 8), 8);
      word = ra::Control::redirect(word);
      std::memcpy(io.at(old, 8), &word, 8);
      word = ra::Slot::extent({0, 4096}, fm.M, fresh.size(), 0).raw;
      std::memcpy(io.at(parent + ra::slot_offset(0), 8), &word, 8);
      released = true;
    }
    return {};
  };
  io.run(w0.put({"xd", "value-03"}));
  require(
      released && closed_reads == 8 && old_reserves == 1,
      "paused maintainer: failed Put uses fresh-control recovery, no repeated FAA before Redirect");
  const Bytes old_payload(io.at(old + 8, image.size() - 8), io.at(old + image.size(), 0));
  for (unsigned i = 0; i < 1100; ++i) {
    cache.clear_quiescent();
    cache.fill_upper(ra::CachedUpperNode::make({0, 64}, ra::decode_upper(node, 4), "x"));
    cache.fill_write_geometry({0, 1024}, meta.M, meta.B, meta.control);
    io.run(w0.put({"xe", "value-04"}));
  }
  require(old_reserves == 1101,
          "stale retired hints are rejected by returned control, without a side filter");
  require(std::equal(old_payload.begin(), old_payload.end(), io.at(old + 8, old_payload.size())),
          "retired FAA never changes record/directory bytes");
  const auto retired = io.run(tree_group::read_word(io, old));
  require(ra::Control::Legacy::state(retired) == ra::ExtentState::Redirect &&
              ra::Control::Legacy::generation(retired) == 1,
          "retired count wrapping preserves terminal state/generation");
  const auto edge =
      ra::Control::Packed::make(77, ra::ExtentState::Redirect, ra::Control::Packed::kTailMask - 7,
                                ra::Control::Packed::kCountMask);
  const auto wrapped = ra::Control::Packed::after(edge, 24);
  require(ra::Control::Packed::tail(wrapped) == 16 && ra::Control::Packed::count(wrapped) == 0 &&
              ra::Control::admit(wrapped, 77, 24, layout) == ra::Control::Admission::Retry,
          "both retired fields may wrap but never reopen an Extent");
  for (unsigned cap : {64U, 128U, 1024U, 4096U})
    for (unsigned sources : {1U, 16U, 128U, 512U}) {
      auto word = ra::Control::Packed::make(7, ra::ExtentState::Open, cap, cap / 24);
      for (unsigned j = 0; j < sources; ++j)
        word = ra::Control::Packed::after(word, cap);
      require(ra::Control::Legacy::generation(word) == 7 &&
                  ra::Control::Legacy::state(word) == ra::ExtentState::Open &&
                  ra::Control::Packed::tail(word) == cap * (sources + 1) &&
                  ra::Control::Packed::count(word) == cap / 24 + sources,
              "live maintenance closure retains pending-Source field bound");
    }
  ra::Reader reader(io, root, layout, &cache);
  require(io.run(reader.get("xe")) == "value-04" && io.run(reader.scan("x", 10)).size() == 6,
          "direct FAA preserves data/last-write/Scan");
  std::cout << "ART-RA no prior-Source proof/paused maintainer/stale retired hints/both fields "
               "wrap/512-Source bound PASS\n";
}

void art_ra_read_refine_contract() {
  namespace ra = index_bench::art_ra;
  MemoryIo io;
  tree_group::SourceArena arena({{r_addr(0, 4096), 65536}});
  const ra::ExtentLayout layout{256, true};
  const r_addr root(0, 8), parent(0, 64), old(0, 1024);
  const ra::Record base[] = {
      {"p000000000A", "base-A"}, {"p000000000B", "base-B"}, {"pzzzzzzzzzz", "base-Z"}};
  auto image = ra::build_extent(base, {"p", 0, 255}, 1, layout);
  auto meta = ra::decode_extent_meta(image, layout);
  auto extent = ra::Slot::extent({0, 1024}, meta.M, image.size(), 0);
  ra::UpperHeader h;
  h.capacity = 4;
  const ra::UpperSlot entries[] = {{extent, 255}};
  auto node = ra::encode_upper(h, "p", entries);
  io.run(io.write(old, image.data(), image.size(), Purpose::Publication));
  io.run(io.write(parent, node.data(), node.size(), Purpose::Upper));
  io.run(tree_group::write_word(io, root, ra::Slot::internal({0, 64}, 4, 0).raw));
  ra::ReadCaches cache(64, 4096, 64, 8192, layout.codec, true, false, true);
  cache.configure_ds_prefix_cache(true);
  ra::Writer writer(io, arena, root, layout, 512, nullptr, &cache);
  for (const auto *k : {"p000000000C", "p000000000D", "p000000000E"})
    io.run(writer.put({k, "delta"}));
  ra::Coverage c;
  ra::Reader reader(io, root, layout, &cache, &c);
  for (unsigned i = 0; i < 8; ++i) {
    auto got = io.run(reader.scan("p000000000B", 1));
    require(got.size() == 1 && got[0].key == "p000000000B",
            "ART-RA learned DS preserves Scan lower bound");
  }
  auto cached = cache.meta({0, 1024});
  require(cached && cached->refined() && c.delta_plans.refined,
          "ART-RA learned labels materialized in existing cache");
  uint64_t control;
  std::memcpy(&control, io.at(old, 8), 8);
  auto view = cached->view(control, {}, {"p", 0, 255}, layout.codec);
  require(reinterpret_cast<uintptr_t>(ra::ds_directory(view).data()) % 4 == 0 &&
              cached->charge(layout.codec) <= 8192,
          "ART-RA learned words aligned and charged");
  require(io.run(reader.get("p000000000D")) == "delta", "ART-RA learned DS exact Get");
  auto mixed = ra::CachedBaseMeta::make(view, true, true);
  require(mixed->refined() && mixed->charge(layout.codec) == cached->charge(layout.codec),
          "ART-RA learned cache copy preserves domains");
  // Count growth forces the existing complete-Delta fallback, never reads past the cached directory.
  io.run(writer.put({"p000000000B", "updated"}));
  require(io.run(reader.get("p000000000B")) == "updated",
          "ART-RA learned DS prefix growth preserves last-write");
  auto got = io.run(reader.scan("p", 10));
  require(got.size() == 6, "ART-RA learned DS below-range prefix Scan");
  std::cout << "ART-RA read-time mixed DS labels/Get/Scan/growth/alignment PASS\n";
}

void art_ra_generated_meta_contract() {
  namespace ra = index_bench::art_ra;
  for (const bool length_ds : {false, true})
    for (const bool split : {false, true}) {
      MemoryIo io;
      tree_group::SourceArena arena({{r_addr(0, 4096), 65536}});
      ra::ExtentLayout layout{64, true};
      layout.base_relative_ds = true;
      layout.length_ds = length_ds;
      const r_addr root(0, 8), parent(0, 64), old(0, 1024);
      const ra::Record initial[] = {{"xa", "original"}, {"xz", "original"}};
      const auto image = ra::build_extent(initial, {"x", 0, 255}, 1, layout);
      const auto meta = ra::decode_extent_meta(image, layout);
      const auto extent = ra::Slot::extent({0, 1024}, meta.M, image.size(), 0);
      ra::UpperHeader header;
      header.capacity = 4;
      const ra::UpperSlot entries[] = {{extent, 255}};
      const auto node = ra::encode_upper(header, "x", entries);
      io.run(io.write(old, image.data(), image.size(), Purpose::Publication));
      io.run(io.write(parent, node.data(), node.size(), Purpose::Upper));
      io.run(tree_group::write_word(io, root, ra::Slot::internal({0, 64}, 4, 0).raw));
      ra::ReadCaches cache(64, 4096, 64, 4096, layout.codec, true, true);
      cache.configure_ds_prefix_cache(true);
      ra::Coverage coverage;
      ra::Writer writer(io, arena, root, layout, 72, &coverage, &cache, false,
                        ra::RebuildTailWrite::CheckKnownZero);
      io.run(writer.put({split ? "xb" : "xa", "update-1"}));
      io.run(writer.put({split ? "xn" : "xa", "update-2"}));
      io.run(writer.put({"xz", "update-3"}));
      require(coverage.put_built_meta_attempts == (split ? 2 : 1) &&
                  coverage.put_built_meta_admitted == coverage.put_built_meta_attempts &&
                  coverage.put_built_meta_budget_rejects == 0,
              "ART-RA ordinary/split published generated Meta admission");
      const auto live = ra::decode_upper({io.at(parent, node.size()), node.size()}, 4);
      for (const auto &entry : live.slots) {
        const auto cached = cache.meta(entry.slot.address());
        require(cached && cached->M && cached->B,
                "ART-RA generated Meta survives replacement geometry fill");
      }
      ra::Reader reader(io, root, layout, &cache);
      require(io.run(reader.get("xz")) == "update-3" &&
                  io.run(reader.scan("x", 10)).size() == (split ? 4 : 2),
              "ART-RA generated Meta retains rank DS and last-write results");
      if (split)
        require(coverage.split_zero_checks == 2, "ART-RA DS split short-write zero-tail checks");
      else
        require(coverage.ordinary_zero_checks == 1,
                "ART-RA DS ordinary short-write zero-tail checks");
    }
  std::cout << "ART-RA generated Meta reuse and DS short writes PASS\n";
}

void art_ra_maintenance_contract() {
  namespace ra = index_bench::art_ra;
  const r_addr root(0, 8), parent(0, 64), old(0, 1024);
  for (const bool ds : {false, true}) {
    for (const bool split : {false, true}) {
      MemoryIo io;
      tree_group::SourceArena arena({{r_addr(0, 4096), 65536}});
      const ra::ExtentLayout layout{64, ds};
      const ra::Record initial[] = {{"xa", "original"}, {"xz", "original"}};
      const auto image = ra::build_extent(initial, {"x", 0, 255}, 1, layout);
      const auto meta = ra::decode_extent_meta(image, layout);
      auto e = ra::Slot::extent({0, 1024}, meta.M, image.size(), 0);
      ra::UpperHeader header;
      header.capacity = 4;
      const ra::UpperSlot entries[] = {{e, 255}};
      const auto node = ra::encode_upper(header, "x", entries);
      io.run(io.write(old, image.data(), image.size(), Purpose::Publication));
      io.run(io.write(parent, node.data(), node.size(), Purpose::Upper));
      io.run(tree_group::write_word(io, root, ra::Slot::internal({0, 64}, 4, 0).raw));
      ra::Reader reader(io, root, layout);
      ra::ReadCaches write_cache(64, 4096, 1, 4096, layout.codec);
      ra::Coverage write_coverage;
      ra::Writer writer(io, arena, root, layout, 72, &write_coverage, &write_cache, !ds,
                        ra::RebuildTailWrite::CheckKnownZero);

      const auto before_probe = io.stats.by[size_t(Purpose::Directory)].read_bytes;
      io.run(writer.put({split ? "xb" : "xa", "update-1"}));
      require(io.stats.by[size_t(Purpose::Directory)].read_bytes - before_probe ==
                  ra::FixedExtentBytes + 2 + layout.ds_bytes() + 1,
              "ART-RA cold Put reads fixed geometry plus prefix");
      // Evict only the write geometry to exercise a valid cached route without M/B.
      write_cache.fill_write_geometry({0, 2048}, meta.M, meta.B, meta.control);
      require(write_cache.upper("x") && !write_cache.write_geometry({0, 1024}),
              "ART-RA cached route without write geometry");
      const auto before_upper = io.upper_read_calls;
      const auto before_header = io.stats.by[size_t(Purpose::Header)].read_bytes;
      io.run(writer.put({split ? "xn" : "xa", "update-2"}));
      require(write_coverage.cached_puts == 1 && write_coverage.put_geometry_miss == 1 &&
                  write_cache.upper("x") && io.upper_read_calls - before_upper == 1 &&
                  io.stats.by[size_t(Purpose::Directory)].read_bytes - before_probe ==
                      ra::FixedExtentBytes + 2 + layout.ds_bytes() + 1 &&
                  io.stats.by[size_t(Purpose::Header)].read_bytes - before_header == 12,
              "ART-RA cached Put probes geometry without walking Upper or reading DS");
      require(write_cache.write_geometry({0, 1024})->write_only() && !write_cache.meta({0, 1024}) &&
                  write_cache.meta_charge() == 24 + sizeof(ra::CachedBaseMeta),
              "ART-RA Put admits only cached write geometry");
      ra::Reader cached_reader(io, root, layout, &write_cache);
      require(io.run(cached_reader.get(split ? "xn" : "xa")) == "update-2" &&
                  write_cache.meta({0, 1024}) && write_cache.meta_charge() > 30,
              "ART-RA read upgrades cached write geometry to locator");
      if (ds) {
        uint32_t first, second;
        std::memcpy(&first, io.at(old + ra::ControlBytes, 4), 4);
        std::memcpy(&second, io.at(old + ra::ControlBytes + 4, 4), 4);
        require(ra::DsEntry{first}.published() && ra::DsEntry{first}.offset() == 0 &&
                    ra::DsEntry{second}.published() && ra::DsEntry{second}.offset() == 24,
                "ART-RA DS append descriptor lanes");
        if (split) {
          const auto bytes = io.stats.by[size_t(Purpose::Delta)].read_bytes;
          require(io.run(reader.get("xn")) == "update-2" &&
                      io.stats.by[size_t(Purpose::Delta)].read_bytes - bytes == 24,
                  "ART-RA DS narrows a Get to one record");
        }
      }

      unsigned redirect_attempts = 0, root_reads = 0;
      io.hook = [&](const MemoryIo::Event &event) -> std::string {
        if (event.kind == MemoryIo::EventKind::AfterRead && event.addr.p_addr == root.p_addr)
          ++root_reads;
        if (event.kind == MemoryIo::EventKind::BeforeCas && event.purpose == Purpose::Publication &&
            event.addr.p_addr == old.p_addr) {
          require(root_reads == 0,
                  "ART-RA cached maintenance must not read root before publication");
          if (++redirect_attempts == 1) {
            // An FAA already submitted by another source reaches the closed E.
            uint64_t control;
            std::memcpy(&control, io.at(old, 8), 8);
            control += ra::Control::increment(24, ds);
            std::memcpy(io.at(old, 8), &control, 8);
          }
        }
        return {};
      };
      io.run(writer.put({"xz", "update-3"}));
      require(redirect_attempts == 2 &&
                  ra::Control::Legacy::state(io.run(tree_group::read_word(io, old))) ==
                      ra::ExtentState::Redirect,
              "ART-RA late FAA does not extend rebuild input");
      require(io.run(reader.get("xz")) == "update-3", "ART-RA Put after maintenance");
      require(write_coverage.put_rebuild_reuse == unsigned(!split),
              "ART-RA ordinary rebuild reuses its published Extent");
      if (!split)
        require(write_coverage.ordinary_zero_checks == 1 &&
                    write_coverage.ordinary_omitted_zero_bytes == layout.delta_capacity,
                "ART-RA short rebuild write relies on a verified zero Delta tail");
      if (split)
        require(write_coverage.split_extent_writes == 2 && write_coverage.split_zero_checks == 2 &&
                    write_coverage.split_omitted_zero_bytes == 2 * layout.delta_capacity,
                "ART-RA split short writes verify both fresh Delta tails");
      const auto fresh = ra::decode_upper({io.at(parent, node.size()), node.size()}, 4);
      require(fresh.header.count == (split ? 2 : 1) && fresh.header.revision == (split ? 1 : 0),
              "ART-RA ordinary/local split Header");
      const std::vector<ra::Record> expected =
          split ? std::vector<ra::Record>{{"xa", "original"},
                                          {"xb", "update-1"},
                                          {"xn", "update-2"},
                                          {"xz", "update-3"}}
                : std::vector<ra::Record>{{"xa", "update-2"}, {"xz", "update-3"}};
      require(io.run(reader.scan("x", 10)) == expected, "ART-RA Scan after rebuild/split");
      if (!split) {
        write_cache.clear_quiescent();
        write_cache.fill_upper(ra::CachedUpperNode::make({0, 64}, ra::decode_upper(node, 4), "x"));
        write_cache.fill_write_geometry({0, 1024}, meta.M, meta.B, meta.control);
        const auto stale = write_cache.write_geometry({0, 1024});
        const auto before = write_coverage.put_reads[size_t(ra::PutPart::ColdFirst)].calls;
        const auto upper_reads = io.upper_read_calls;
        io.hook = {};
        io.run(writer.put({"xz", "refreshed"}));
        require(io.upper_read_calls - upper_reads == (ds ? 3 : 2) &&
                    write_coverage.put_reads[size_t(ra::PutPart::ColdFirst)].calls == before &&
                    write_cache.upper("x")->slot(0).slot.raw == fresh.slots[0].slot.raw &&
                    io.run(reader.get("xz")) == "refreshed",
                "ART-RA Put refreshes the old physical slot and caches the replacement");
        if (!ds) {
          require(write_coverage.put_closed_refresh == 1,
                  "ART-RA rejected direct FAA uses terminal control and skips old Header reads");
          const auto prior_reads = io.upper_read_calls;
          const auto prior_header = io.read_calls[size_t(Purpose::Header)];
          io.run(writer.put({"xz", "fast"}));
          require(io.upper_read_calls == prior_reads &&
                      io.read_calls[size_t(Purpose::Header)] == prior_header &&
                      io.run(reader.get("xz")) == "fast",
                  "ART-RA direct FAA appends with neither Header read");

          bool filled = false;
          io.hook = [&](const MemoryIo::Event &event) -> std::string {
            if (filled || event.kind != MemoryIo::EventKind::AfterCas ||
                event.addr != parent + ra::slot_offset(0) || event.old != event.expected)
              return {};
            const ra::Slot replacement{event.desired};
            const auto a = replacement.address();
            const r_addr address(a.mn, a.byte);
            const auto bytes = replacement.read_bytes();
            const auto published = ra::decode_extent_meta({io.at(address, bytes), bytes}, layout);
            ra::Bytes delta;
            for (unsigned i = 0; i < 3; ++i)
              ra::append_record(delta, {"xa", "other"});
            std::memcpy(io.at(address + published.M + published.B, delta.size()), delta.data(),
                        delta.size());
            const auto control = published.control + delta.size();
            std::memcpy(io.at(address, sizeof(control)), &control, sizeof(control));
            filled = true;
            return {};
          };
          const auto ordinary_before = write_coverage.ordinary;
          io.run(writer.put({"xa", "continued"}));
          require(filled && write_coverage.ordinary == ordinary_before + 2 &&
                      write_coverage.put_rebuild_reuse == 2 &&
                      io.run(reader.get("xa")) == "continued",
                  "ART-RA successor overflow retains maintenance ownership");
        }
      }
    }
  }
  std::cout << "ART-RA FAA/DS append, rebuild, local split and late FAA PASS\n";
}

void art_ra_migration_contract(bool stale_q) {
  namespace ra = index_bench::art_ra;
  MemoryIo io;
  tree_group::SourceArena arena({{r_addr(0, 8192), 65536}});
  const r_addr root(0, 8), q(0, 64), p(0, 192);
  const ra::ExtentLayout layout{64, true};
  const auto install = [&](uint64_t at, std::span<const ra::Record> rows, uint8_t start,
                           uint8_t end) {
    const auto image = ra::build_extent(rows, {"xy", start, end}, 1, layout);
    const auto meta = ra::decode_extent_meta(image, layout);
    io.run(io.write(r_addr(0, at), image.data(), image.size(), Purpose::Publication));
    return ra::Slot::extent({0, at}, meta.M, image.size(), start);
  };
  const ra::Record initial[] = {{"xya", "original"}, {"xyz", "original"}};
  const ra::Record winner[] = {{"xy{", "winner"}};
  const auto old = install(1024, initial, 0, 'z');
  const auto sibling = install(2048, {}, '{', '{');
  const auto replacement = install(3072, winner, '{', '{');
  const auto other = install(4096, {}, '|', '|');
  const auto last = install(5120, {}, '}', 255);
  ra::UpperHeader header;
  header.capacity = 4;
  const ra::UpperSlot children[] = {{old, 'z'}, {sibling, '{'}, {other, '|'}, {last, 255}};
  const auto p_wire = ra::encode_upper(header, "y", children);
  const auto p_entry = ra::Slot::internal({0, 192}, 4, 'x');
  const ra::UpperSlot ancestor[] = {{p_entry, 'x'}};
  const auto q_wire = ra::encode_upper(header, "", ancestor);
  io.run(io.write(p, p_wire.data(), p_wire.size(), Purpose::Upper));
  io.run(io.write(q, q_wire.data(), q_wire.size(), Purpose::Upper));
  io.run(tree_group::write_word(io, root, ra::Slot::internal({0, 64}, 4, 0).raw));

  ra::ReadCaches publish_cache(1024, 4096, 64, 4096, layout.codec);
  const ra::UpperSlot old_ancestor[] = {{ra::Slot::internal({0, 128}, 4, 'x'), 'x'}};
  const auto cached_q = stale_q ? ra::encode_upper(header, "", old_ancestor) : q_wire;
  publish_cache.fill_upper(ra::CachedUpperNode::make({0, 64}, ra::decode_upper(cached_q, 4), ""));
  publish_cache.fill_upper(ra::CachedUpperNode::make({0, 192}, ra::decode_upper(p_wire, 4), "xy"));
  ra::Coverage publish_coverage;
  publish_coverage.sample_maintenance = true;
  ra::Writer writer(io, arena, root, layout, 72, &publish_coverage, &publish_cache);
  ra::Reader reader(io, root, layout);
  io.run(writer.put({"xyb", "append-1"}));
  io.run(writer.put({"xyn", "append-2"}));

  bool raced = false;
  const auto sibling_at = p + ra::slot_offset(1);
  io.hook = [&](const MemoryIo::Event &event) -> std::string {
    if (!raced && event.kind == MemoryIo::EventKind::BeforeCas &&
        event.addr.p_addr == sibling_at.p_addr && (event.desired & ra::Slot::Frozen)) {
      const auto retired =
          ra::Control::redirect(ra::Control::Legacy::make(1, ra::ExtentState::Open));
      std::memcpy(io.at(r_addr(0, 2048), 8), &retired, 8);
      std::memcpy(io.at(sibling_at, 8), &replacement.raw, 8);
      raced = true;
    }
    return {};
  };

  io.run(writer.put({"xyz", "after-split"}));
  const auto q_after = ra::decode_upper({io.at(q, q_wire.size()), q_wire.size()}, 4);
  const auto moved = q_after.slots.front().slot;
  const auto moved_address = moved.address();
  const auto moved_node = ra::decode_upper(
      {io.at(r_addr(moved_address.mn, moved_address.byte), moved.read_bytes()), moved.read_bytes()},
      8);
  const auto retired = std::bit_cast<ra::UpperHeader>(io.run(tree_group::read_word(io, p)));
  require(raced && retired.flags == 0 && moved.raw != p_entry.raw && moved.start() == 'x' &&
              moved_node.partial == "y" && moved_node.header.count == 5 &&
              moved_node.slots[1].slot.raw == replacement.raw,
          "ART-RA migration freezes and copies latest sibling slot");
  const auto &publish = publish_coverage.split_publication[1];
  require(publish.events == 1 && publish.find_parent_walks == 0 &&
              publish.cached_parent_edge == unsigned(!stale_q) &&
              publish.cached_parent_walk == unsigned(stale_q),
          "ART-RA partial prefix resolves migration through the cached parent");
  const std::vector<ra::Record> expected{{"xya", "original"},
                                         {"xyb", "append-1"},
                                         {"xyn", "append-2"},
                                         {"xyz", "after-split"},
                                         {"xy{", "winner"}};
  require(io.run(reader.scan("xy", 10)) == expected, "ART-RA Scan after Upper migration");
  ra::ReadCaches write_cache(64, 4096, 64, 4096, layout.codec);
  write_cache.fill_upper(ra::CachedUpperNode::make({0, 64}, ra::decode_upper(q_wire, 4), ""));
  write_cache.fill_upper(ra::CachedUpperNode::make({0, 192}, ra::decode_upper(p_wire, 4), "xy"));
  ra::Coverage coverage;
  ra::Writer cached_writer(io, arena, root, layout, 72, &coverage, &write_cache);
  io.run(cached_writer.put({"xyn", "from-ancestor"}));
  require(coverage.cached_puts == 1 &&
              coverage.put_reads[size_t(ra::PutPart::ColdFirst)].calls == 0 &&
              write_cache.upper("xy")->address() == moved_address &&
              io.run(reader.get("xyn")) == "from-ancestor",
          "ART-RA Put resumes from a cached ancestor after parent migration");
  std::cout << "ART-RA Q/P migration and sibling CAS before freeze PASS\n";
}

void art_ra_initialized_tree_contract() {
  namespace ra = index_bench::art_ra;
  const r_addr root(0, 8);
  for (const bool ds : {false, true}) {
    MemoryIo io;
    tree_group::SourceArena arena({{r_addr(0, 64), 4ULL << 20}});
    const ra::ExtentLayout layout{64, ds};
    ra::Reader reader(io, root, layout);
    ra::Writer writer(io, arena, root, layout, 72, nullptr, nullptr, false,
                      ds ? ra::RebuildTailWrite::Full : ra::RebuildTailWrite::CheckKnownZero);
    io.run(writer.initialize());
    std::map<std::string, std::string> oracle;
    const auto put = [&](std::string key, std::string value) {
      io.run(writer.put({key, value}));
      oracle.insert_or_assign(std::move(key), std::move(value));
    };
    put("same", "original");
    for (unsigned i = 0; i < 12; ++i) {
      put(std::string("same\0\0", 6) + char(i), "original");
      put("shared/very/long/prefix/" + std::to_string(20 - i), "original");
    }
    put(std::string("same\0", 5), "afterzero");
    put("same", "updated!");
    put("other", "late-in!");
    for (const auto &[key, value] : oracle)
      require(io.run(reader.get(key)) == value, "ART-RA initialized tree Get");
    std::vector<ra::Record> expected;
    for (const auto &[key, value] : oracle)
      expected.push_back({key, value});
    require(io.run(reader.scan("", 100)) == expected, "ART-RA initialized tree Scan");
    if (ds) {
      const auto appended = io.run(ra::append_same_value_reference(io, arena, root, layout, 72));
      require(appended.extents ==
                  appended.appended + appended.skipped_empty + appended.skipped_full,
              "same-value append skip/event closure");
      require(io.run(reader.scan("", 100)) == expected,
              "same-value append preserves keyset/values/order");
      const auto filled = io.run(ra::append_same_value_reference(io, arena, root, layout, 72, 90));
      require(filled.extents == filled.updated_extents + filled.skipped_empty +
                                    filled.skipped_full + filled.skipped_no_delta &&
                  filled.after_delta_bytes == filled.prior_delta_bytes + filled.appended_bytes,
              "bounded fill event/byte closure");
      require(io.run(reader.scan("", 100)) == expected, "bounded duplicate fill preserves values");
    }
    tree_group::SourceArena *arenas[]{&arena};
    const auto compact = io.run(ra::compact_base_only_reference(io, root, layout, arenas));
    require(compact.records == oracle.size() && compact.extents > 0 &&
                compact.retained_delta_bytes == compact.extents * layout.delta_capacity &&
                compact.new_image_bytes ==
                    compact.new_meta_bytes + compact.new_base_bytes + compact.retained_delta_bytes,
            "Base-only reference count/space closure");
    for (const auto &[key, value] : oracle)
      require(io.run(reader.get(key)) == value, "Base-only exact Get/last-write");
    require(io.run(reader.scan("", 100)) == expected, "Base-only cross-Extent/EOS Scan");
  }
  std::cout << "ART-RA empty root, deeper partition and zero-edge EOS PASS\n";
}

void art_ra_base_only_multicn_ownership_contract() {
  namespace ra = index_bench::art_ra;
  const r_addr root(0, 8);
  for (bool relative : {false, true}) {
    MemoryIo io;
    tree_group::SourceArena own({{r_addr(0, 4096), 20ULL << 20}});
    tree_group::SourceArena peer({{r_addr(0, 24ULL << 20), 20ULL << 20}});
    tree_group::SourceArena peer_shadow({{r_addr(0, 24ULL << 20), 20ULL << 20}});
    ra::ExtentLayout layout{128, true,
                            relative ? index_bench::compact_codec::Kind::Shared
                                     : index_bench::compact_codec::Kind::ShortSep};
    layout.base_relative_ds = relative;
    layout.length_ds = relative;
    ra::Writer a(io, own, root, layout, 512), b(io, peer, root, layout, 512);
    io.run(a.initialize());
    std::map<std::string, std::string> oracle;
    for (unsigned i = 0; i < 240; ++i) {
      const auto key = "peer-owned/" + std::to_string(1000 + i);
      io.run((i % 2 ? b : a).put({key, "VALUE008"}));
      oracle[key] = "VALUE008";
    }
    // CN0 has a global view including a peer allocator whose local cursor is
    // still at its initial position. Only the CN0-owned cursor may allocate.
    tree_group::SourceArena *global_view[]{&own, &peer_shadow};
    tree_group::SourceArena *owned[]{global_view[0]};
    const auto stats = io.run(ra::compact_base_only_reference(io, root, layout, owned));
    require(stats.records == oracle.size(), "multi-CN Base-only record closure");
    ra::Reader reader(io, root, layout);
    std::vector<ra::Record> expected;
    for (const auto &[key, value] : oracle) {
      require(io.run(reader.get(key)) == value, "multi-CN Base-only peer data preserved");
      expected.push_back({key, value});
    }
    require(io.run(reader.scan("", 1000)) == expected, "multi-CN Base-only complete Scan");
    std::vector<ra::Slot> todo{ra::Slot{io.run(tree_group::read_word(io, root, Purpose::Upper))}};
    while (!todo.empty()) {
      const auto slot = todo.back();
      todo.pop_back();
      if (slot.is_extent())
        require(slot.address().byte < 24ULL << 20, "new Base-only E allocated outside CN0 arena");
      else {
        auto node = ra::decode_upper(
            std::span<const uint8_t>(
                io.at(index_bench::art8::remote(slot.address()), slot.read_bytes()),
                slot.read_bytes()),
            slot.capacity());
        for (auto child : node.slots)
          todo.push_back(child.slot);
      }
    }
  }
  std::cout << "ART-RA Base-only local/peer allocator isolation PASS\n";
}

void art_ra_calibrated_context_contract() {
  namespace ra = index_bench::art_ra;
  for (auto kind :
       {index_bench::compact_codec::Kind::ShortSep, index_bench::compact_codec::Kind::Shared}) {
    const ra::ExtentLayout layout{1024, true, kind, 1, false, true};
    const ra::Range range{"p", 0, 255};
    std::vector<ra::Record> base{{"pa", "BASEVAL8"}, {"pc", "BASEVAL8"}, {"pz", "BASEVAL8"}};
    auto image = ra::build_extent(base, range, 1, layout);
    auto meta = ra::decode_extent_meta(image, layout);
    require(meta.calibrated_ds && ra::ds_calibration(meta).size() == 64 && layout.ds_bytes() == 232,
            "calibrated DS physical directory/context geometry");
    Bytes delta;
    ra::append_record(delta, {"pb", "UPDATED8"});
    auto code = ra::calibrated_delta_code(range, ra::ds_calibration(meta), "pb");
    auto entry = ra::DsEntry::make(0, code);
    std::memcpy(image.data() + ra::ControlBytes, &entry, 4);
    auto control = ra::Control::Packed::make(1, tree_group::ExtentState::Open, delta.size(), 1);
    std::memcpy(image.data(), &control, 8);
    meta = ra::decode_extent_meta(image, layout);
    auto cached = ra::CachedBaseMeta::make(meta, true);
    auto view = cached->view(control, {}, range, kind);
    require(cached->calibrated() && cached->descriptor_count() == 1 &&
                ra::ds_directory(view).size() == 4 && view.ds.size() == 68,
            "cache masks context flag and excludes context from descriptors");
    require(cached->charge(kind) ==
                24 + sizeof(ra::CachedBaseMeta) + meta.locator.size() + meta.pos_bytes() + 4 + 64,
            "calibration bytes included in exact object budget");
    auto grown = ra::Control::Packed::make(1, tree_group::ExtentState::Open, 2 * delta.size(), 2);
    auto plan =
        ra::plan_delta_read(cached->view(grown, {}, range, kind), layout, "p", false, 2, true, 2);
    require(plan.fallback && plan.bytes == 2 * delta.size(),
            "context words must never satisfy a missing descriptor");
    ra::ReadCaches cache(4, 4096, 4, 4096, kind);
    cache.fill_write_geometry({0, 64}, meta.M, meta.B, control);
    cache.fill_write_geometry({0, 64}, meta.M, meta.B, control, ra::ds_calibration(meta));
    auto geometry = cache.write_geometry({0, 64});
    require(geometry && geometry->write_only() && geometry->calibrated() &&
                geometry->charge(kind) == 24 + sizeof(ra::CachedBaseMeta) + ra::DsCalibrationBytes,
            "charged immutable64B write-context upgrade");
    std::array<uint64_t, 8> bad{};
    bad[0] = 2;
    bad[1] = 1;
    bool rejected = false;
    try {
      (void)ra::calibrated_delta_code(range, {reinterpret_cast<const uint8_t *>(bad.data()), 64},
                                      "pb");
    } catch (const std::exception &) {
      rejected = true;
    }
    require(rejected, "unordered calibration cannot silently produce a plan");
  }
  std::cout << "ART-RA calibrated context layout/cache/count-growth/charge PASS\n";
}

void art_ra_meta_reclaim_contract() {
  namespace ra = index_bench::art_ra;
  using Kind = index_bench::compact_codec::Kind;
  for (auto kind : {Kind::ShortSep, Kind::Shared}) {
    const ra::ExtentLayout layout{1024, false, kind, 1};
    const ra::Range range{"p", 0, 255};
    const std::vector<ra::Record> a{{"pa", "AAAAAAAA"}, {"pb", "BBBBBBBB"}, {"pc", "CCCCCCCC"}};
    auto b = a;
    b.push_back({"pd", "DDDDDDDD"});
    b.push_back({"pe", "EEEEEEEE"});
    const auto image = ra::build_extent(a, range, 1, layout),
               other = ra::build_extent(b, range, 1, layout);
    const auto meta = ra::decode_extent_meta(image, layout),
               meta2 = ra::decode_extent_meta(other, layout);
    const size_t charge = ra::CachedBaseMeta::make(meta)->charge(kind);
    const ra::Address x{0, 64}, y{0, 128}, z{0, 192};
    ra::ReadCaches control(1, 4096, 64, 2 * charge, kind);
    control.fill_meta(x, meta);
    control.fill_meta(y, meta);
    ra::ReadCaches::MetaFillStats rejected;
    control.fill_meta(z, meta, &rejected);
    require(control.meta(x) && control.meta(y) && !control.meta(z) && rejected.budget_rejects == 1,
            "Meta control rejects growth without an eviction policy");
    ra::ReadCaches cache(1, 4096, 64, 2 * charge, kind, true);
    cache.fill_meta(x, meta);
    cache.fill_meta(y, meta);
    auto held_x = cache.meta(x), held_y = cache.meta(y);
    ra::ReadCaches::MetaFillStats filled;
    cache.fill_meta(z, meta, &filled);
    require(cache.meta(z) && filled.admitted == 1 && filled.evicted_objects > 0 &&
                filled.reclaim_probes <= 32,
            "Meta bounded reclaim admits a new full object under the same budget");
    require(!cache.meta(x) || !cache.meta(y), "Meta reclaim really evicted another resident entry");
    require(held_x->view(meta.control, {}, range, kind).N == a.size() &&
                held_y->view(meta.control, {}, range, kind).N == a.size(),
            "Meta eviction retains existing reader object lifetime");
    auto resident = cache.audit_meta_quiescent();
    require(resident.second == cache.meta_charge() && resident.second <= cache.meta_limit(),
            "Meta reclaim exact resident charge");
    cache.clear_quiescent();
    require(cache.meta_charge() == 0 && !cache.meta(z), "Meta reclaim cold clear");
    ra::ReadCaches tiny(1, 4096, 64, charge - 1, kind, true);
    ra::ReadCaches::MetaFillStats too_big;
    tiny.fill_meta(x, meta, &too_big);
    require(!tiny.meta(x) && tiny.meta_charge() == 0 && too_big.budget_rejects == 1 &&
                too_big.evicted_objects == 0,
            "Meta oversize cannot force unlimited allocation");
    const auto bigger = std::max(charge, ra::CachedBaseMeta::make(meta2)->charge(kind));
    ra::ReadCaches concurrent(1, 4096, 128, 16 * bigger, kind, true);
    std::atomic<bool> valid{true};
    std::vector<std::thread> workers;
    for (unsigned t = 0; t < 8; ++t)
      workers.emplace_back([&, t] {
        for (unsigned i = 0; i < 512; ++i) {
          unsigned n = 1 + (i * 11 + t * 37) % 256;
          const auto &m = n & 1 ? meta : meta2;
          ra::Address addr{0, 64ULL * n};
          concurrent.fill_meta(addr, m);
          if (auto v = concurrent.meta(addr))
            if (v->B != m.B || (v->locator_bytes & ra::LocatorLengthMask) != m.locator.size())
              valid.store(false);
        }
      });
    for (auto &t : workers)
      t.join();
    resident = concurrent.audit_meta_quiescent();
    require(valid.load() && resident.second == concurrent.meta_charge() &&
                resident.second <= concurrent.meta_limit(),
            "Meta concurrent reclaim tag/version/charge");
  }
  std::cout << "ART-RA bounded Meta reclaim quota/retained-reader/oversize/concurrent PASS"
            << std::endl;
}

void art_ra_relative_coordinate_contract(bool calibrated = false, bool raw_cell = false,
                                         bool length_ds = false) {
  namespace ra = index_bench::art_ra;
  using Kind = index_bench::compact_codec::Kind;
  for (auto kind : {Kind::ShortSep, Kind::Shared}) {
    MemoryIo io;
    tree_group::SourceArena arena({{r_addr(0, 4096), 8ULL << 20}});
    const r_addr root(0, 8);
    const ra::ExtentLayout layout{256, true, kind, 1, !calibrated, calibrated, raw_cell, length_ds};
    ra::ReadCaches caches(256, 1 << 20, 1024, 1 << 20, kind);
    ra::Coverage coverage;
    ra::Writer writer(io, arena, root, layout, 512, &coverage, &caches);
    ra::Reader reader(io, root, layout, &caches, &coverage);
    io.run(writer.initialize());
    std::map<std::string, std::string> oracle;
    // Empty key plus V8 is16B, below the existing DS minimum24B. Keep this
    // corner-case key with a16B value; do not weaken the reservation check.
    auto put = [&](std::string key, std::string value) {
      if (key.empty())
        value.resize(16, '!');
      io.run(writer.put({key, value}));
      oracle[key] = value;
    };
    for (const auto &key :
         std::vector<std::string>{"", std::string(1, '\0'), std::string(2, '\0'), "p", "pa",
                                  std::string("p\0", 2), std::string("p\xff", 2)})
      put(key, "ORIGINAL");
    for (unsigned i = 0; i < 96; ++i) {
      std::string key = "p";
      key += char((i * 73) % 256);
      key += char(i);
      put(key, "BASEVAL8");
    }
    for (auto &[key, value] : oracle)
      require(io.run(reader.get(key)) == value, "relative DS Get after load");
    for (unsigned i = 0; i < 40; ++i) {
      auto it = oracle.begin();
      std::advance(it, (i * 7) % oracle.size());
      put(it->first, "UPDATED8");
    }
    auto verify = [&] {
      for (auto &[key, value] : oracle)
        require(io.run(reader.get(key)) == value, "relative DS duplicate last-write");
      for (auto begin : {std::string(""), std::string(1, '\0'), std::string("p"), std::string("px"),
                         std::string(1, char(255))})
        for (unsigned length : {1U, 5U, 10U, 50U}) {
          std::vector<ra::Record> expected;
          for (auto it = oracle.lower_bound(begin); it != oracle.end() && expected.size() < length;
               ++it)
            expected.push_back({it->first, it->second});
          require(io.run(reader.scan(begin, length)) == expected,
                  "relative DS cold/cached crossing Scan");
        }
    };
    verify();
    caches.clear_quiescent();
    caches.configure_ds_prefix_cache(true);
    verify();
    put("pa", "LATEST08");
    verify();
    require(coverage.put_coordinate_trivial &&
                (calibrated ? coverage.put_coordinate_inline > 0
                            : coverage.put_coordinate_misses && coverage.put_coordinate_hits),
            "DS coordinate exercises trivial and nontrivial Base information");
    // Check the coordinate's mathematical preconditions against full key order.
    std::vector<std::string> keys;
    for (auto &[key, value] : oracle)
      keys.push_back(key);
    auto blob = index_bench::compact_codec::build(kind, keys, "");
    std::vector<std::string> probes = keys;
    std::mt19937_64 rng(2333);
    for (unsigned i = 0; i < 256; ++i) {
      std::string key;
      for (unsigned j = 0; j < rng() % 7; ++j)
        key += char(rng() % 256);
      probes.push_back(std::move(key));
    }
    std::sort(probes.begin(), probes.end());
    std::vector<unsigned> cells;
    unsigned previous = 0;
    for (auto &key : probes) {
      auto result = index_bench::compact_codec::query(kind, blob, key, "");
      unsigned rank = std::lower_bound(keys.begin(), keys.end(), key) - keys.begin();
      require(rank <= result.hi && result.hi <= std::min<size_t>(keys.size(), rank + 1) &&
                  result.hi >= previous,
              "relative DS monotone one-row uncertainty");
      previous = result.hi;
      cells.push_back(result.hi);
    }
    for (unsigned i = 0; i < probes.size(); ++i)
      for (unsigned length : {1U, 5U, 10U}) {
        unsigned rank = std::lower_bound(keys.begin(), keys.end(), probes[i]) - keys.begin();
        if (rank + length > keys.size())
          continue;
        auto &last = keys[rank + length - 1];
        for (unsigned j = i; j < probes.size() && probes[j] <= last; ++j)
          require(cells[j] <= std::min<size_t>(keys.size(), cells[i] + length),
                  "relative DS arithmetic upper excludes needed key");
      }
  }
  std::cout << "ART-RA Base-relative DS writer cache/Get/Scan/COW/binary-key/rank-bound PASS\n";
}

int main(int argc, char **argv) {
  try {
    if (argc == 2 && std::string_view(argv[1]) == "--point-positions") {
      art_ra_marked_delta_slots_contract(true);
      return 0;
    }
    art_ra_calibrated_context_contract();
    art_ra_relative_coordinate_contract();
    art_ra_relative_coordinate_contract(true);
    art_ra_relative_coordinate_contract(false, true);
    art_ra_relative_coordinate_contract(false, false, true);
    art_ra_meta_reclaim_contract();
    art_ra_ds_prefix_cache_contract();
    art_ra_ds_prefix_cache_contract(index_bench::compact_codec::Kind::Shared);
    art_ra_associative_meta_contract();
    art_ra_navigation_meta_contract();
    art_ra_ordered_ds_contract();
    art_ra_fixedrank_g5_contract();
    art_ra_residual_pos_contract();
    art_ra_control_only_cache_contract();
    art_ra_cold_contract();
    art_ra_length_ds_contract();
    art_ra_marked_delta_slots_contract();
    art_ra_mixed_history_contract();
    shared_direct_build_compatibility_contract();
    art_ra_obsolete_proof_contract();
    art_ra_value_sizes_contract();
    art_ra_no_source_proof_contract();
    art_ra_read_refine_contract();
    art_ra_generated_meta_contract();
    art_ra_maintenance_contract();
    art_ra_migration_contract(false);
    art_ra_migration_contract(true);
    art_ra_initialized_tree_contract();
    art_ra_base_only_multicn_ownership_contract();
    if (argc == 2 && std::string_view(argv[1]) == "--art-ra")
      return 0;
    for (auto kind :
         {prefix_hash::RouteVariants::Kind::AllLeft, prefix_hash::RouteVariants::Kind::AllSuccessor,
          prefix_hash::RouteVariants::Kind::Boundary8})
      prefix_forward_contract(kind);
    prefix_forward_contract(prefix_hash::RouteVariants::Kind::AllLeft, {}, true, false);
    for (auto kind :
         {index_bench::base_route::Kind::Fixed8Lcp, index_bench::base_route::Kind::Adaptive8,
          index_bench::base_route::Kind::Byte1024, index_bench::base_route::Kind::Affine7,
          index_bench::base_route::Kind::Budget1024})
      for (bool cover : {false, true})
        prefix_forward_contract(prefix_hash::RouteVariants::Kind::AllLeft, kind, cover);
    compact_control_contract();
    terminal_ref_cache_contract();
    upper_multicn_split_contract(false);
    upper_multicn_split_contract(true);
    existing_root_attach_contract();
    p0_range_miss_reasons();
    p0_get_diagnostic_contract();
    std::cout << "Tree-Extent P0 Get branch/timing diagnostics PASS\n";
    r4_all_ready_snapshot();
    for (auto damage :
         {R4Damage::Empty, R4Damage::PartialHeader, R4Damage::PartialBody, R4Damage::BadCrc})
      r4_one_delayed(damage);
    r4_split_and_ordinary();
    std::cout << "Tree-Extent R4 snapshot/targeted rebuild PASS\n";
    q11_phase_alias_contract();
    q1_combined_delta_base();
    q1_single_payload(true);
    q1_single_payload(false);
    q1_continuation_tail_prefix();
    std::cout << "Tree-Extent Q1 bytes/WQE/stage/exact PASS\n";
    compact_geometry(false);
    compact_geometry(true);
    cache_split_policy();
    concurrent_directory_budget();
    failed_terminal_update_hides_old_version();
    upper_terminal_routes();
    terminal_reject_still_serves_lookup();
    stale_terminal_token_redirect();
    index_exact_and_put_no_directory();
    std::cout << "Tree-Extent R3 no-network model PASS\n";
  } catch (const std::exception &e) {
    std::cerr << "FAIL: " << e.what() << "\n";
    return 1;
  }
}
