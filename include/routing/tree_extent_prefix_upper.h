#pragma once
#include "tree_extent_art_upper.h"
#include "prefix_leaf_domain.h"
#include "art8_topology.h"
#include "range_entry_array_cache.h"
#include "route_cache_mode.h"
namespace index_bench::tree_extent {
// Prefix ownership backend. Shares ART wire/publication primitives, not floor routing.
// Native prefix Client uses this backend; old boundary-key ART is unchanged.
class PrefixUpper {
public:
  struct Owner {
    prefix_leaf::Domain domain;
    ExtentRef ref;
    bool ownership_pending = false;
    bool internal_hint_pending = false;
    std::vector<art8::HintProof> deferred_hints;
  };
  PrefixUpper(uint64_t budget, Upper::Stats &stats, bool direct = true, bool open = false,
              const IndexLayoutConfig *cfg = nullptr,
              RouteCacheMode mode = RouteCacheMode::PrefixSlot)
      : art_(budget, stats, false), direct_budget_(direct && budget > 64 ? budget - 64 : 0),
        open_addressing_(open), slots_count_((!cfg || !cfg->art8_mode) && direct && budget
                                                 ? std::max<uint64_t>(1, budget / 128)
                                                 : 0) {
    require(mode == RouteCacheMode::PrefixSlot ||
                (cfg && cfg->art8_mode && std::getenv("DMINDEX_RANGE_ENTRY") &&
                 std::string_view(std::getenv("DMINDEX_RANGE_ENTRY")) == "1"),
            "prefix-slot-array requires ART-RBD range entry");
    if (cfg && cfg->art8_mode) {
      cfg8_ = *cfg;
      topology8_ = std::make_unique<art8::Topology>(
          cfg->art8_mode == 1 ? art8::UpdateMode::Locked : art8::UpdateMode::EntryFreeze);
      array_after_join_ = mode == RouteCacheMode::PrefixSlotArray &&
                          std::getenv("DMINDEX_LOAD_UPPER_CACHE") &&
                          std::string_view(std::getenv("DMINDEX_LOAD_UPPER_CACHE")) == "1";
      staged_budget_ = direct ? budget : 0;
      if (mode == RouteCacheMode::PrefixSlot || array_after_join_)
        nav8_ = std::make_unique<art8::DirectCache>(direct ? budget : 0);
      else
        array8_ = std::make_unique<range_entry::SlotArrayCache>(direct ? budget : 0);
      topology8_->cache(nav8_.get());
      topology8_->witness([this](Io &io, art8::ChildSlot e) { return witness8(io, e); });
    }
    if (slots_count_)
      slots_ = std::make_unique<std::atomic<std::shared_ptr<const Direct>>[]>(slots_count_);
  }
  task<> initialize(Io &, SourceArena &, ExtentRef);
  void attach(r_addr a) {
    if (topology8_)
      topology8_->attach(art8::local(a));
    else
      art_.attach(a);
  }
  r_addr root() const { return topology8_ ? art8::remote(topology8_->root()) : art_.root(); }
  task<> validate_root(Io &io);
  task<> audit_live(Io &, const IndexLayoutConfig &, uint32_t fixed_record_bytes = 0);
  task<> prewarm_direct(Io &);
  task<> prewarm_base_meta(Io &, const IndexLayoutConfig &, SharedCache &);
  void clear();
  void print_direct_stats(const char *phase = "final", const char *point = "snapshot") const;
  auto cache_stats() const { return art_.cache_stats(); }
  auto phase_stats() const { return art_.phase_stats(); }
  void freeze() {
    clear();
    art_.freeze();
    if (array_after_join_ && !array8_) {
      topology8_->cache(nullptr);
      nav8_.reset();
      array8_ = std::make_unique<range_entry::SlotArrayCache>(staged_budget_);
    }
    if (array8_)
      array8_->enable_after_join();
  }
  task<std::optional<Owner>> locate(Io &, std::string_view, bool deferred = false,
                                    bool bypass = false);
  task<std::optional<Owner>> scan_continue(Io &io, art8::ScanCursor &cursor, std::string_view key) {
    auto t = io.perf.Start(dmindex::perf::Metric::NavigationContinue);
    try {
      auto r = co_await art8::continue_scan(io, cursor, key);
      io.perf.Stop(t);
      if (!r)
        co_return std::nullopt;
      co_return co_await owner8(io, std::move(*r));
    } catch (...) {
      if (t) {
        t.Failed();
        io.perf.Stop(t);
      }
      throw;
    }
  }
  // First owner containing q or beginning after q; strict skips the owner at q.
  task<std::optional<Owner>> successor(Io &, std::string_view, bool strict = false,
                                       bool deferred = false, bool bypass = false,
                                       art8::ScanCursor *cursor = nullptr);
  // Replace one authoritative owner by same-domain rebuild or narrower frontier.
  // Missing branches remain absent until insertion; replacement never widens domain.
  // Installs the shortest missing raw-prefix domain under the current locked path.
  auto walk_for_model(Io &io, const std::function<task<>(const art8::HintProof &)> &visitor) {
    return walk8(io, visitor);
  }
  art8::DirectCache *navigation_cache_for_model() { return nav8_.get(); }
  range_entry::SlotArrayCache *node_array_cache_for_model() { return array8_.get(); }
  void clear_navigation_quiescent() {
    if (nav8_)
      nav8_->clear_quiescent();
    if (array8_)
      array8_->clear_quiescent();
  }
  void deferred_result(bool valid) {
    if (nav8_)
      nav8_->validation(valid);
  }
  void admit_deferred(Io &io, const Owner &o) {
    art8::fill_hints(io, nav8_.get(), o.deferred_hints);
  }
  task<Owner> resolve_owner(Io &, Owner);
  task<Owner> ensure(Io &, SourceArena &, std::string_view, ExtentRef);
  task<bool> replace(Io &, SourceArena &, const Owner &, std::vector<Owner>);

private:
  IndexLayoutConfig cfg8_{};
  std::unique_ptr<art8::Topology> topology8_;
  std::unique_ptr<art8::DirectCache> nav8_;
  std::unique_ptr<range_entry::SlotArrayCache> array8_;
  bool array_after_join_ = false;
  uint64_t staged_budget_ = 0;
  art8::ChildSlot slot8(ExtentRef r) const {
    return art8::ChildSlot::leaf(art8::local(r.extent_addr), r.index_bytes(),
                                 r.allocation_bytes(cfg8_.extent_bytes), 0);
  }
  task<std::optional<std::string>> witness8(Io &, art8::ChildSlot);
  task<Owner> owner8(Io &, art8::LeafRoute);
  struct Walk8Stats {
    uint64_t entries = 0, leaves = 0, temporary_peak_estimate = 0;
  };
  task<Walk8Stats> walk8(Io &, const std::function<task<>(const art8::HintProof &)> &);
  task<> prewarm_direct8(Io &);
  task<> prewarm_meta8(Io &, const IndexLayoutConfig &, SharedCache &);
  task<> audit8(Io &);
  using Node = ArtUpper::Node;
  using SizedAddress = ArtUpper::SizedAddress;
  static constexpr uint32_t Exact = 1U << 31;
  static Owner owner(const Node &);
  task<SizedAddress> build(Io &, SourceArena &, const std::vector<Owner> &, size_t, size_t, size_t);
  task<std::optional<Owner>> seek(Io &, r_addr, uint16_t, const std::string &, std::string_view,
                                  size_t, bool, bool, bool,
                                  std::vector<std::pair<r_addr, uint64_t>> &);
  task<std::optional<Owner>> query(Io &, std::string_view, bool, bool, bool deferred = false,
                                   bool bypass = false, art8::ScanCursor *cursor = nullptr);
  struct Direct {
    std::string proof;
    Owner leaf;
    r_addr address{};
    uint32_t depth = 0;
    uint16_t bytes = 0;
    bool terminal = false;
    uint64_t hash = 0;
    uint64_t charge() const { return sizeof(Direct) + proof.size() + leaf.domain.prefix.size(); }
  };
  static constexpr size_t MaxDepth = 4096;
  bool direct_active() const { return slots_count_ && art_.frozen_.load(); }
  std::shared_ptr<const Direct> hint(const std::string &);
  void admit_hint(std::shared_ptr<const Direct>);
  ArtUpper art_;
  uint64_t direct_budget_;
  bool open_addressing_;
  uint64_t slots_count_;
  std::unique_ptr<std::atomic<std::shared_ptr<const Direct>>[]> slots_;
  std::array<std::atomic_bool, MaxDepth> depths_{};
  std::array<std::mutex, 64> admission_mutex_;
  std::atomic<uint64_t> direct_bytes_{0}, calls_{0}, probes_{0}, leaf_hits_{0}, node_hits_{0},
      fallbacks_{0}, admissions_{0}, rejects_{0}, lookup_samples_{0}, lookup_ns_{0},
      slot_probes_{0}, collision_steps_{0};
};
} // namespace index_bench::tree_extent
