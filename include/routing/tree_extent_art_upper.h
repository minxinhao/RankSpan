#pragma once
#include "tree_extent_upper.h"
#include "dart_routing_key.h"
#include "art_child_slot.h"
#include <deque>
#include <unordered_map>
#include <mutex>

namespace index_bench::tree_extent {
// ART range-owner backend. Reuses DART's order-preserving escaped alphabet,
// Compact Io/SourceArena/ExtentRef and the existing publication interface.
// Local node version locks; out-of-place grow/split publishes a redirect
// through the stable old node. Root lock is only for first insertion/floor Ref.
// No address reuse. Load caches validate node versions; frozen reads omit validation.
class ArtUpper {
  friend class PrefixUpper;
  friend struct ArtChildSlotTest;

public:
  ArtUpper(uint64_t budget, Upper::Stats &stats, bool prefix = true)
      : budget_(budget), stats_(stats), prefix_enabled_(prefix) {
    if (prefix)
      prefix_slots_ =
          std::make_unique<std::atomic<std::shared_ptr<const PrefixHint>>[]>(PrefixSlots);
  }
  task<> initialize(Io &, SourceArena &, ExtentRef);
  void attach(r_addr a) { root_ = a; }
  r_addr root() const { return root_; }
  task<> validate_root(Io &);
  void freeze() {
    clear();
    frozen_.store(true);
  }
  void clear();
  task<Upper::Lookup> lookup(Io &, std::string_view, bool);
  task<bool> upsert(Io &, SourceArena &, const Bound &, ExtentRef, std::optional<ExtentRef>);
  task<bool> erase(Io &, const Bound &, ExtentRef);
  struct CacheStats {
    uint64_t bytes = 0, entries = 0, hits = 0, misses = 0, used_shards = 0, structure_estimate = 0,
             objects_estimate = 0, prefix_calls = 0, prefix_hits = 0, prefix_probes = 0,
             prefix_fallbacks = 0, prefix_entries = 0, prefix_bytes = 0;
  };
  CacheStats cache_stats() const;
  CacheStats phase_stats() const;

private:
  static constexpr uint32_t LegacyMagic = 0x41525433, Magic = 0x41525434;
  struct Root {
    uint64_t version = 0, tree = 0;
    ExtentRef floor;
    uint64_t reserved[4]{};
  };
  static_assert(sizeof(Root) == 64);
  struct Header {
    uint64_t version = 0, redirect = 0;
    uint32_t magic = Magic, bytes = 0;
    uint16_t capacity = 0, count = 0;
    uint32_t prefix_bytes = 0, key_bytes = 0, reserved = 0;
    ExtentRef ref;
  };
  static_assert(sizeof(Header) == 56);
  struct SizedAddress {
    r_addr addr;
    uint16_t bytes;
    operator r_addr() const { return addr; }
  };
  struct Child {
    r_addr second{};
    uint16_t bytes = 0;
    uint8_t first = 0;
    Child() = default;
    Child(uint8_t k, SizedAddress a) : second(a.addr), bytes(a.bytes), first(k) {}
    Child(uint8_t k, r_addr a, uint16_t n) : second(a), bytes(n), first(k) {}
  };
  struct Node {
    Header h;
    std::string prefix, key;
    std::vector<Child> children;
  };
  struct CacheValue {
    std::shared_ptr<const Bytes> wire;
    std::shared_ptr<const Node> decoded;
    uint64_t charge = 0, version = 0;
  };
  struct ParentGuard {
    r_addr parent, slot, length_slot;
    uint64_t version = 0, expected_word = 0;
    bool packed = false;
  };
  struct PrefixHint {
    std::string prefix;
    uint64_t hash = 0, version = 0;
    r_addr address{};
    uint32_t depth = 0;
    uint16_t bytes = 0;
  };
  static constexpr size_t PrefixSlots = 1048576, PrefixMax = 1024;
  bool prefix_enabled_;
  std::unique_ptr<std::atomic<std::shared_ptr<const PrefixHint>>[]> prefix_slots_;
  std::array<std::atomic_bool, PrefixMax> prefix_depths_{};
  std::atomic<uint64_t> prefix_calls_{0}, prefix_hits_{0}, prefix_probes_{0}, prefix_fallbacks_{0};
  std::shared_ptr<const PrefixHint> prefix_lookup(const std::string &);
  void prefix_admit(std::shared_ptr<const PrefixHint>);
  struct Shard {
    mutable std::mutex mutex;
    std::unordered_map<uint64_t, std::shared_ptr<const CacheValue>> values;
    std::deque<uint64_t> fifo;
    uint64_t bytes = 0;
  };
  std::array<Shard, 64> cache_;
  uint64_t budget_;
  Upper::Stats &stats_;
  r_addr root_{};
  std::atomic_bool frozen_{false};
  std::atomic<uint64_t> hits_{0}, misses_{0};
  static std::string route(std::string_view);
  static size_t capacity(size_t n);
  static Bytes encode(const Node &);
  static Node decode(const Bytes &);
  task<std::shared_ptr<const Bytes>> read(Io &, r_addr, bool, uint32_t fixed = 0);
  task<std::shared_ptr<const Node>> node(Io &, r_addr, bool, uint16_t known_bytes = 0);
  void admit(uint64_t, std::shared_ptr<const CacheValue>);
  task<std::optional<ParentGuard>> lock_parent(Io &, r_addr, bool, r_addr);
  task<> publish_child(Io &, const ParentGuard &, r_addr, Node, SizedAddress);
  task<SizedAddress> create(Io &, SourceArena &, Node);
  task<> rewrite(Io &, r_addr, const Node &);
  task<std::optional<Upper::Lookup>> floor(Io &, r_addr, const std::string &, std::string_view,
                                           size_t, bool, bool, uint64_t,
                                           std::vector<std::pair<r_addr, uint64_t>> &, uint16_t,
                                           std::shared_ptr<const PrefixHint> &);
  task<std::optional<Upper::Lookup>> exact(Io &, r_addr, const std::string &, std::string_view,
                                           size_t);
  task<bool> insert(Io &, SourceArena &, r_addr, const std::string &, std::string_view, ExtentRef,
                    std::optional<ExtentRef>, size_t);
  task<bool> remove(Io &, r_addr, const std::string &, std::string_view, ExtentRef, size_t);
  task<> release_node(Io &, r_addr, Node);
  task<> redirect_node(Io &, r_addr, Node, SizedAddress);
  task<Root> lock(Io &);
  task<> unlock(Io &, Root);
};
} // namespace index_bench::tree_extent
