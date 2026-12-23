#pragma once

#include "chime/chime_rdma_allocator.h"
#include "mart_common/varlen_kv.h"

#include "chime/skiplist/inlineskiplist.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <stdexcept>
#include <unordered_map>
#include <utility>
#include <vector>

namespace chime_index {

// One CN owns one instance and shares it across TreeCache and IdxCache. The
// benchmark budget counts cached remote-entry content only, matching SMART's
// SmartRadixCacheEntry::content_size() convention. Local skiplist/hash/set
// structure, empty slots, locks and eviction metadata are diagnosed separately
// and do not reduce the benchmark content budget.
class ChimeRdmaCacheBudget {
public:
  explicit ChimeRdmaCacheBudget(size_t capacity_bytes)
      : capacity_bytes_(capacity_bytes) {}

  [[nodiscard]] size_t capacity_bytes() const noexcept {
    return capacity_bytes_;
  }
  [[nodiscard]] size_t used_bytes() const noexcept {
    return used_bytes_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] size_t remaining_bytes() const noexcept {
    const size_t used = used_bytes();
    return used < capacity_bytes_ ? capacity_bytes_ - used : 0;
  }

  bool try_reserve(size_t bytes) noexcept {
    size_t used = used_bytes_.load(std::memory_order_relaxed);
    while (bytes <= capacity_bytes_ - std::min(used, capacity_bytes_)) {
      if (used_bytes_.compare_exchange_weak(
              used, used + bytes, std::memory_order_acq_rel,
              std::memory_order_relaxed)) {
        return true;
      }
    }
    return false;
  }

  void release(size_t bytes) noexcept {
    const size_t old = used_bytes_.fetch_sub(bytes, std::memory_order_acq_rel);
    if (old < bytes) std::terminate();
  }

private:
  size_t capacity_bytes_ = 0;
  std::atomic<size_t> used_bytes_{0};
};

struct ChimeRdmaCachedInternalRecord {
  mart::OwnedBytes separator;
  r_addr child = r_addr::Null();
};

struct ChimeRdmaCachedInternalNode {
  r_addr internal_addr = r_addr::Null();
  uint16_t root_level = 0;
  uint8_t node_level = 0;
  std::optional<mart::OwnedBytes> low_fence;
  std::optional<mart::OwnedBytes> high_fence;
  r_addr leftmost_child = r_addr::Null();
  r_addr sibling = r_addr::Null();
  r_addr sibling_leftmost_child = r_addr::Null();
  std::vector<ChimeRdmaCachedInternalRecord> records;
};

struct ChimeRdmaTreeCacheHit {
  bool valid = false;
  size_t entry_index = 0;
  r_addr internal_addr = r_addr::Null();
  r_addr child_addr = r_addr::Null();
  r_addr sibling_addr = r_addr::Null();
  uint16_t root_level = 0;
  uint8_t node_level = 0;
};

struct ChimeRdmaRangeLeafHint {
  r_addr leaf_addr = r_addr::Null();
  r_addr sibling_addr = r_addr::Null();
  std::optional<mart::OwnedBytes> low_fence;
  std::optional<mart::OwnedBytes> high_fence;
};

inline uint16_t chime_rdma_key_fingerprint(mart::Key key) {
  uint32_t hash = 2166136261U;
  for (uint64_t i = 0; i < key.len; ++i) {
    hash ^= static_cast<unsigned char>(key.data[i]);
    hash *= 16777619U;
  }
  return static_cast<uint16_t>((hash >> 16) ^ (hash & 0xffff));
}

class ChimeRdmaTreeCache {
private:
  struct Entry;

public:
  class ReadLease {
  public:
    ReadLease() = default;
    ReadLease(const ReadLease &) = delete;
    ReadLease &operator=(const ReadLease &) = delete;
    ReadLease(ReadLease &&other) noexcept : owner_(other.owner_) {
      other.owner_ = nullptr;
    }
    ReadLease &operator=(ReadLease &&other) noexcept {
      if (this == &other) return *this;
      release();
      owner_ = other.owner_;
      other.owner_ = nullptr;
      return *this;
    }
    ~ReadLease() { release(); }

  private:
    friend class ChimeRdmaTreeCache;
    explicit ReadLease(ChimeRdmaTreeCache *owner) : owner_(owner) {}
    void release() {
      if (owner_ == nullptr) return;
      owner_->active_readers_.fetch_sub(1, std::memory_order_acq_rel);
      owner_ = nullptr;
    }
    ChimeRdmaTreeCache *owner_ = nullptr;
  };

  struct QuiescentResetResult {
    bool reset = false;
    bool nonquiescent = false;
    bool external_refs = false;
    size_t invalidated_entries = 0;
    size_t active_readers = 0;
  };

  explicit ChimeRdmaTreeCache(size_t capacity = 0)
      : capacity_(capacity),
        eviction_ring_size_(capacity),
        eviction_ring_(capacity == 0
                           ? nullptr
                           : std::make_unique<std::atomic<Entry *>[]>(capacity)),
        skiplist_(std::make_unique<TreeCacheSkipList>(comparator_,
                                                      &allocator_, 21)) {
    for (size_t i = 0; i < eviction_ring_size_; ++i) {
      eviction_ring_[i].store(nullptr, std::memory_order_relaxed);
    }
  }

  explicit ChimeRdmaTreeCache(ChimeRdmaCacheBudget *budget)
      : capacity_(budget == nullptr
                      ? 0
                      : std::max<size_t>(
                            1, budget->capacity_bytes() / kMinEntryBudgetBytes)),
        eviction_ring_size_(capacity_),
        eviction_ring_(capacity_ == 0
                           ? nullptr
                           : std::make_unique<std::atomic<Entry *>[]>(capacity_)),
        skiplist_(std::make_unique<TreeCacheSkipList>(comparator_,
                                                      &allocator_, 21)),
        budget_(budget) {
    for (size_t i = 0; i < eviction_ring_size_; ++i) {
      eviction_ring_[i].store(nullptr, std::memory_order_relaxed);
    }
  }

  ~ChimeRdmaTreeCache() {
    std::vector<Entry *> entries;
    TreeCacheSkipList::Iterator inspect(skiplist_.get());
    inspect.SeekToFirst();
    while (inspect.Valid()) {
      entries.push_back(entry_from_key(inspect.key()));
      inspect.Next();
    }
    for (Entry *entry : entries) {
      (void)invalidate_entry(*entry);
    }
    for (AddressShard &shard : address_shards_) {
      std::lock_guard<std::mutex> guard(shard.mutex);
      shard.entries.clear();
    }
    for (Entry *entry : entries) entry->~Entry();
    if (budget_ != nullptr) {
      budget_->release(budget_bytes_.load(std::memory_order_relaxed));
    }
  }

  bool enabled() const { return capacity_ != 0; }

  size_t capacity() const { return capacity_; }

  size_t valid_size() const {
    return valid_size_.load(std::memory_order_relaxed);
  }

  // Live cached remote-entry content. The append-only skiplist and eviction
  // directory are lookup/management structure and are excluded from this
  // benchmark accounting, just like SMART's radix nodes and TBB maps.
  size_t used_bytes() const {
    if (budget_ != nullptr) {
      return budget_bytes_.load(std::memory_order_relaxed);
    }
    return active_node_bytes_.load(std::memory_order_relaxed);
  }

  size_t capacity_bytes() const {
    return budget_ == nullptr ? 0 : budget_->capacity_bytes();
  }

  // Diagnostic lower-bound for concrete local allocation. It is deliberately
  // not used for admission/eviction.
  size_t allocated_bytes() const {
    return allocator_.allocated_bytes() +
           eviction_ring_size_ * sizeof(std::atomic<Entry *>) +
           active_allocated_node_bytes_.load(std::memory_order_relaxed);
  }

  std::optional<ReadLease> acquire_read_lease() {
    for (;;) {
      if (reset_in_progress_.load(std::memory_order_acquire))
        return std::nullopt;
      active_readers_.fetch_add(1, std::memory_order_acq_rel);
      if (!reset_in_progress_.load(std::memory_order_acquire))
        return ReadLease(this);
      active_readers_.fetch_sub(1, std::memory_order_acq_rel);
    }
  }

  size_t active_readers() const {
    return active_readers_.load(std::memory_order_acquire);
  }

  QuiescentResetResult reset_quiescent(bool caller_declares_quiescent) {
    QuiescentResetResult result;
    if (!caller_declares_quiescent) {
      result.nonquiescent = true;
      result.active_readers = active_readers();
      return result;
    }
    bool expected = false;
    if (!reset_in_progress_.compare_exchange_strong(
            expected, true, std::memory_order_acq_rel,
            std::memory_order_acquire)) {
      result.nonquiescent = true;
      result.active_readers = active_readers();
      return result;
    }
    result.active_readers = active_readers();
    if (result.active_readers != 0) {
      result.nonquiescent = true;
      reset_in_progress_.store(false, std::memory_order_release);
      return result;
    }

    // The atomic slot owns one reference and this local load owns the second.
    // Any count above two proves a reader/ref escaped the quiescent boundary.
    TreeCacheSkipList::Iterator inspect(skiplist_.get());
    inspect.SeekToFirst();
    while (inspect.Valid()) {
      Entry *entry = entry_from_key(inspect.key());
      NodePtr node = entry->node.load();
      if (node && node.use_count() != 2) {
        result.external_refs = true;
        reset_in_progress_.store(false, std::memory_order_release);
        return result;
      }
      inspect.Next();
    }

    TreeCacheSkipList::Iterator clear(skiplist_.get());
    clear.SeekToFirst();
    while (clear.Valid()) {
      Entry *entry = entry_from_key(clear.key());
      if (invalidate_entry(*entry)) ++result.invalidated_entries;
      clear.Next();
    }
    result.reset = valid_size() == 0 && used_bytes() == 0;
    reset_in_progress_.store(false, std::memory_order_release);
    return result;
  }

  bool add_or_update(ChimeRdmaCachedInternalNode node) {
    if (!enabled() || node.internal_addr == r_addr::Null() ||
        node.root_level <= 1 || node.leftmost_child == r_addr::Null()) {
      return false;
    }

    const size_t payload_charge = node_charge(node);
    if (!reserve_bytes_with_eviction(payload_charge)) return false;

    auto node_ptr =
        std::make_shared<ChimeRdmaCachedInternalNode>(std::move(node));
    const RangeKey new_key = range_key_for(*node_ptr);
    Entry *entry = find_entry(new_key);
    if (entry == nullptr) {
      char *buf = skiplist_->AllocateKey(sizeof(Entry));
      auto *new_entry = new (buf) Entry(new_key);
      if (skiplist_->InsertConcurrently(buf)) {
        entry = new_entry;
      } else {
        entry = find_entry(new_key);
        // InlineSkipList cannot reclaim its node allocation, but the RangeKey
        // owns heap strings and must not leak when a concurrent insert wins.
        new_entry->~Entry();
      }
    }
    if (entry == nullptr) {
      release_budget_bytes(payload_charge);
      return false;
    }

    bool newly_admitted = false;
    {
      // Entry mutation is much rarer than lookup. Serialize only writers that
      // hash to the same metadata stripe so replacement and invalidation
      // cannot make the live-entry/byte counters underflow.
      std::lock_guard<std::mutex> guard(entry_mutex(*entry));
      NodePtr current = entry->node.exchange(node_ptr);
      active_node_bytes_.fetch_add(node_charge(*node_ptr),
                                   std::memory_order_relaxed);
      active_allocated_node_bytes_.fetch_add(
          node_allocation_charge(*node_ptr), std::memory_order_relaxed);
      if (current) {
        active_node_bytes_.fetch_sub(node_charge(*current),
                                     std::memory_order_relaxed);
        active_allocated_node_bytes_.fetch_sub(
            node_allocation_charge(*current), std::memory_order_relaxed);
        release_budget_bytes(node_charge(*current));
      } else {
        valid_size_.fetch_add(1, std::memory_order_relaxed);
        newly_admitted = true;
      }
    }

    // One remote internal-page address may acquire new fences after a split.
    // Retire the previous range-key entry in O(1); otherwise both the stale
    // and current ranges remain searchable in the append-only skiplist.
    replace_address_entry(node_ptr->internal_addr, entry);

    if (newly_admitted) {
      admit_eviction_candidate(entry);
    }
    return true;
  }

  ChimeRdmaTreeCacheHit search(mart::Key key) {
    std::optional<ReadLease> lease = acquire_read_lease();
    if (!lease.has_value()) return {};
    TreeCacheSkipList::Iterator iter(skiplist_.get());
    const RangeKeyView query = query_key_for(key);
    iter.SeekDecoded(query);
    while (iter.Valid()) {
      Entry *entry = entry_from_key(iter.key());
      NodePtr node = entry->node.load();
      if (!node || !contains(*node, key)) {
        iter.Next();
        continue;
      }

      ChimeRdmaTreeCacheHit hit = route(*node, key);
      if (!hit.valid) {
        iter.Next();
        continue;
      }
      hit.entry_index = reinterpret_cast<size_t>(entry);
      entry->hits.fetch_add(1, std::memory_order_relaxed);
      return hit;
    }
    return {};
  }

  std::optional<r_addr> next_terminal_child(size_t entry_index,
                                             r_addr current_child) {
    std::optional<ReadLease> lease = acquire_read_lease();
    if (!lease.has_value()) return std::nullopt;
    auto *entry = reinterpret_cast<Entry *>(entry_index);
    if (entry == nullptr || current_child == r_addr::Null()) {
      return std::nullopt;
    }
    NodePtr node = entry->node.load();
    if (!node || node->node_level != 1) {
      return std::nullopt;
    }
    if (node->leftmost_child == current_child) {
      if (!node->records.empty()) return node->records.front().child;
      if (node->sibling_leftmost_child != r_addr::Null()) {
        return node->sibling_leftmost_child;
      }
      return std::nullopt;
    }
    for (size_t index = 0; index < node->records.size(); ++index) {
      if (node->records[index].child != current_child) continue;
      if (index + 1 < node->records.size()) {
        return node->records[index + 1].child;
      }
      if (node->sibling_leftmost_child != r_addr::Null()) {
        return node->sibling_leftmost_child;
      }
      return std::nullopt;
    }
    return std::nullopt;
  }

  std::vector<ChimeRdmaRangeLeafHint> search_range_from_cache(mart::Key from,
                                                              mart::Key to) {
    std::vector<ChimeRdmaRangeLeafHint> hints;
    std::optional<ReadLease> lease = acquire_read_lease();
    if (!lease.has_value()) return hints;
    if (!enabled() || to.compare(from) <= 0) {
      return hints;
    }

    TreeCacheSkipList::Iterator iter(skiplist_.get());
    const RangeKeyView query = query_key_for(from);
    iter.SeekDecoded(query);
    while (iter.Valid()) {
      Entry *entry = entry_from_key(iter.key());
      NodePtr node = entry->node.load();
      if (!node) {
        iter.Next();
        continue;
      }
      if (node->low_fence.has_value() && to.compare(node->low_fence->slice()) <= 0) {
        break;
      }
      if (node->node_level != 1 ||
          !ranges_overlap(node->low_fence, node->high_fence, from, to)) {
        iter.Next();
        continue;
      }
      append_leaf_hints(*node, from, to, hints);
      iter.Next();
    }

    std::sort(hints.begin(), hints.end(), leaf_hint_less);
    hints.erase(std::unique(hints.begin(), hints.end(),
                            [](const ChimeRdmaRangeLeafHint &lhs,
                               const ChimeRdmaRangeLeafHint &rhs) {
                              return lhs.leaf_addr == rhs.leaf_addr;
                            }),
                hints.end());
    return hints;
  }

  bool invalidate(size_t entry_index) {
    auto *entry = reinterpret_cast<Entry *>(entry_index);
    if (entry == nullptr) {
      return false;
    }
    return invalidate_entry(*entry);
  }

  bool invalidate(r_addr internal_addr) {
    if (internal_addr == r_addr::Null()) {
      return false;
    }

    Entry *entry = nullptr;
    AddressShard &shard = address_shard(internal_addr);
    {
      std::lock_guard<std::mutex> guard(shard.mutex);
      const auto iter = shard.entries.find(internal_addr.to_u64());
      if (iter == shard.entries.end()) {
        return false;
      }
      entry = iter->second;
      shard.entries.erase(iter);
    }
    return entry != nullptr && invalidate_entry(*entry);
  }

private:
  using NodePtr = std::shared_ptr<ChimeRdmaCachedInternalNode>;
  using AtomicNodePtr = std::atomic<NodePtr>;

  struct RangeKey {
    std::optional<mart::OwnedBytes> low;
    std::optional<mart::OwnedBytes> high;
  };

  struct RangeKeyView {
    std::optional<mart::Slice> low;
    std::optional<mart::Slice> high;
  };

  struct RangeKeyLess {
    using DecodedType = RangeKeyView;

    static DecodedType decode_key(const char *b) {
      return view_of(*reinterpret_cast<const RangeKey *>(b));
    }

    bool operator()(const RangeKey &lhs, const RangeKey &rhs) const {
      return cmp(view_of(lhs), view_of(rhs)) < 0;
    }

    int operator()(const char *lhs, const char *rhs) const {
      return cmp(decode_key(lhs), decode_key(rhs));
    }

    int operator()(const char *lhs, const DecodedType &rhs) const {
      return cmp(decode_key(lhs), rhs);
    }

    static RangeKeyView view_of(const RangeKey &key) {
      return RangeKeyView{
          key.low.has_value()
              ? std::optional<mart::Slice>(key.low->slice())
              : std::nullopt,
          key.high.has_value()
              ? std::optional<mart::Slice>(key.high->slice())
              : std::nullopt};
    }

    static int cmp(const RangeKeyView &lhs, const RangeKeyView &rhs) {
      const int high_cmp = compare_high(lhs.high, rhs.high);
      if (high_cmp != 0) {
        return high_cmp;
      }
      const int low_cmp = compare_low(lhs.low, rhs.low);
      if (low_cmp != 0) {
        return -low_cmp;
      }
      return 0;
    }

    static int compare_high(const std::optional<mart::Slice> &lhs,
                            const std::optional<mart::Slice> &rhs) {
      if (!lhs.has_value() && !rhs.has_value()) {
        return 0;
      }
      if (!lhs.has_value()) {
        return 1;
      }
      if (!rhs.has_value()) {
        return -1;
      }
      return lhs->compare(*rhs);
    }

    static int compare_low(const std::optional<mart::Slice> &lhs,
                           const std::optional<mart::Slice> &rhs) {
      if (!lhs.has_value() && !rhs.has_value()) {
        return 0;
      }
      if (!lhs.has_value()) {
        return -1;
      }
      if (!rhs.has_value()) {
        return 1;
      }
      return lhs->compare(*rhs);
    }
  };

  static constexpr uint32_t kNoEvictionSlot =
      std::numeric_limits<uint32_t>::max();

  struct Entry {
    explicit Entry(RangeKey key_) : key(std::move(key_)) {}

    RangeKey key;
    std::atomic<uint64_t> hits{0};
    std::atomic<uint32_t> eviction_slot{kNoEvictionSlot};
    AtomicNodePtr node{nullptr};
  };

  struct AddressShard {
    std::mutex mutex;
    std::unordered_map<uint64_t, Entry *> entries;
  };

  static constexpr size_t kMetadataLockStripes = 256;

  using TreeCacheSkipList = SkipList::InlineSkipList<RangeKeyLess>;

  static RangeKey range_key_for(const ChimeRdmaCachedInternalNode &node) {
    return RangeKey{node.low_fence, node.high_fence};
  }

  static RangeKeyView query_key_for(mart::Key key) {
    return RangeKeyView{key, key};
  }

  static Entry *entry_from_key(const char *key) {
    return reinterpret_cast<Entry *>(const_cast<char *>(key));
  }

  Entry *find_entry(const RangeKey &key) const {
    TreeCacheSkipList::Iterator iter(skiplist_.get());
    const RangeKeyView key_view = RangeKeyLess::view_of(key);
    iter.SeekDecoded(key_view);
    if (!iter.Valid()) {
      return nullptr;
    }
    Entry *entry = entry_from_key(iter.key());
    return RangeKeyLess::cmp(RangeKeyLess::view_of(entry->key), key_view) == 0
               ? entry
               : nullptr;
  }

  bool invalidate_entry(Entry &entry) {
    std::lock_guard<std::mutex> guard(entry_mutex(entry));
    NodePtr current = entry.node.exchange(NodePtr(nullptr));
    if (!current) {
      return false;
    }
    release_eviction_slot(entry);
    active_node_bytes_.fetch_sub(node_charge(*current),
                                 std::memory_order_relaxed);
    active_allocated_node_bytes_.fetch_sub(
        node_allocation_charge(*current), std::memory_order_relaxed);
    release_budget_bytes(node_charge(*current));
    valid_size_.fetch_sub(1, std::memory_order_relaxed);
    return true;
  }

  void release_eviction_slot(Entry &entry) {
    const uint32_t slot =
        entry.eviction_slot.exchange(kNoEvictionSlot,
                                     std::memory_order_acq_rel);
    if (slot == kNoEvictionSlot || slot >= eviction_ring_size_) {
      return;
    }
    Entry *expected = &entry;
    eviction_ring_[slot].compare_exchange_strong(
        expected, nullptr, std::memory_order_acq_rel,
        std::memory_order_acquire);
  }

  std::mutex &entry_mutex(const Entry &entry) {
    const size_t hash = reinterpret_cast<uintptr_t>(&entry) >> 4;
    return entry_mutexes_[hash % entry_mutexes_.size()];
  }

  AddressShard &address_shard(r_addr internal_addr) {
    return address_shards_[internal_addr.to_u64() % address_shards_.size()];
  }

  void replace_address_entry(r_addr internal_addr, Entry *entry) {
    AddressShard &shard = address_shard(internal_addr);
    Entry *old = nullptr;
    {
      std::lock_guard<std::mutex> guard(shard.mutex);
      Entry *&slot = shard.entries[internal_addr.to_u64()];
      old = slot;
      slot = entry;
    }
    if (old != nullptr && old != entry) {
      invalidate_entry(*old);
    }
  }

  struct EvictionCandidate {
    size_t slot = 0;
    Entry *entry = nullptr;
  };

  std::optional<EvictionCandidate> choose_eviction_candidate(
      Entry *exclude = nullptr) {
    EvictionCandidate first;
    EvictionCandidate second;
    uint64_t random = eviction_cursor_.fetch_add(
                          0x9e3779b97f4a7c15ULL,
                          std::memory_order_relaxed) +
                      0x9e3779b97f4a7c15ULL;
    auto next_random = [&]() {
      random ^= random >> 12;
      random ^= random << 25;
      random ^= random >> 27;
      return random * 0x2545f4914f6cdd1dULL;
    };

    for (uint32_t attempt = 0; attempt < 32 && second.entry == nullptr;
         ++attempt) {
      const size_t slot = next_random() % eviction_ring_size_;
      Entry *candidate =
          eviction_ring_[slot].load(std::memory_order_acquire);
      if (candidate == nullptr || candidate == exclude ||
          !candidate->node.load()) {
        continue;
      }
      if (first.entry == nullptr) {
        first = EvictionCandidate{slot, candidate};
      } else if (candidate != first.entry) {
        second = EvictionCandidate{slot, candidate};
      }
    }

    if (first.entry == nullptr) {
      return std::nullopt;
    }
    if (second.entry != nullptr &&
        second.entry->hits.load(std::memory_order_relaxed) <
            first.entry->hits.load(std::memory_order_relaxed)) {
      return second;
    }
    return first;
  }

  bool install_in_available_slot(Entry *entry) {
    for (uint32_t attempt = 0; attempt < 16; ++attempt) {
      const size_t slot =
          admission_cursor_.fetch_add(1, std::memory_order_relaxed) %
          eviction_ring_size_;
      Entry *candidate =
          eviction_ring_[slot].load(std::memory_order_acquire);
      if (candidate == entry) {
        entry->eviction_slot.store(static_cast<uint32_t>(slot),
                                   std::memory_order_release);
        return true;
      }
      if (candidate == nullptr) {
        if (eviction_ring_[slot].compare_exchange_strong(
                candidate, entry, std::memory_order_acq_rel,
                std::memory_order_acquire)) {
          entry->eviction_slot.store(static_cast<uint32_t>(slot),
                                     std::memory_order_release);
          return true;
        }
        continue;
      }

      // An inactive structural Entry can remain in a ring slot after a stale
      // cache check. Coordinate with re-admission of that Entry before
      // recycling the slot, otherwise a concurrently reactivated node could
      // disappear from the replacement population.
      std::lock_guard<std::mutex> guard(entry_mutex(*candidate));
      if (candidate->node.load()) {
        continue;
      }
      Entry *expected = candidate;
      if (eviction_ring_[slot].compare_exchange_strong(
              expected, entry, std::memory_order_acq_rel,
              std::memory_order_acquire)) {
        candidate->eviction_slot.store(kNoEvictionSlot,
                                       std::memory_order_release);
        entry->eviction_slot.store(static_cast<uint32_t>(slot),
                                   std::memory_order_release);
        return true;
      }
    }
    return false;
  }

  bool replace_active_candidate(Entry *entry) {
    for (uint32_t attempt = 0; attempt < 32; ++attempt) {
      std::optional<EvictionCandidate> victim =
          choose_eviction_candidate(entry);
      if (!victim.has_value()) {
        continue;
      }
      Entry *expected = victim->entry;
      if (!eviction_ring_[victim->slot].compare_exchange_strong(
              expected, entry, std::memory_order_acq_rel,
              std::memory_order_acquire)) {
        continue;
      }
      victim->entry->eviction_slot.store(kNoEvictionSlot,
                                         std::memory_order_release);
      entry->eviction_slot.store(static_cast<uint32_t>(victim->slot),
                                 std::memory_order_release);
      invalidate_entry(*victim->entry);
      return true;
    }
    return false;
  }

  bool evict_active_candidate(Entry *exclude) {
    for (uint32_t attempt = 0; attempt < 32; ++attempt) {
      std::optional<EvictionCandidate> victim =
          choose_eviction_candidate(exclude);
      if (!victim.has_value()) {
        continue;
      }
      Entry *expected = victim->entry;
      if (!eviction_ring_[victim->slot].compare_exchange_strong(
              expected, nullptr, std::memory_order_acq_rel,
              std::memory_order_acquire)) {
        continue;
      }
      victim->entry->eviction_slot.store(kNoEvictionSlot,
                                         std::memory_order_release);
      return invalidate_entry(*victim->entry);
    }
    return false;
  }

  void admit_eviction_candidate(Entry *entry) {
    if (entry == nullptr || eviction_ring_size_ == 0) {
      return;
    }

    // The ring represents the current replacement population, not an
    // admission-history sample. Repeated refreshes of an already-live Entry
    // therefore do not consume more slots or make older live entries
    // accidentally immortal.
    const bool may_have_available_slot =
        valid_size_.load(std::memory_order_relaxed) <= capacity_;
    bool recorded =
        may_have_available_slot && install_in_available_slot(entry);
    if (!recorded) {
      recorded = replace_active_candidate(entry);
    }
    if (!recorded) {
      invalidate_entry(*entry);
      return;
    }

    while (valid_size_.load(std::memory_order_relaxed) > capacity_) {
      if (!evict_active_candidate(entry)) {
        break;
      }
    }
  }

  static bool contains(const ChimeRdmaCachedInternalNode &node,
                       mart::Key key) {
    if (node.low_fence.has_value() &&
        key.compare(node.low_fence->slice()) < 0) {
      return false;
    }
    if (node.high_fence.has_value() &&
        key.compare(node.high_fence->slice()) >= 0) {
      return false;
    }
    return true;
  }

  static size_t owned_bytes_charge(
      const std::optional<mart::OwnedBytes> &bytes) {
    return bytes.has_value() ? bytes->size() : 0;
  }

  static size_t node_charge(const ChimeRdmaCachedInternalNode &node) {
    // Charge only fields that represent cached remote routing content. C++
    // vector/optional/rc_ptr objects and allocator metadata belong to the local
    // lookup structure and are excluded from the benchmark budget.
    size_t bytes = sizeof(node.internal_addr) + sizeof(node.root_level) +
                   sizeof(node.node_level) + sizeof(node.leftmost_child) +
                   sizeof(node.sibling) + sizeof(node.sibling_leftmost_child) +
                   owned_bytes_charge(node.low_fence) +
                   owned_bytes_charge(node.high_fence);
    for (const auto &record : node.records) {
      bytes += sizeof(record.child) + record.separator.size();
    }
    return bytes;
  }

  static size_t node_allocation_charge(
      const ChimeRdmaCachedInternalNode &node) {
    size_t bytes = sizeof(ChimeRdmaCachedInternalNode) +
                   node.records.size() *
                       sizeof(ChimeRdmaCachedInternalRecord) +
                   owned_bytes_charge(node.low_fence) +
                   owned_bytes_charge(node.high_fence);
    for (const auto &record : node.records) {
      bytes += record.separator.size();
    }
    return bytes;
  }

  bool reserve_bytes_with_eviction(size_t bytes) {
    if (budget_ == nullptr || bytes == 0) return true;
    for (;;) {
      if (budget_->try_reserve(bytes)) {
        budget_bytes_.fetch_add(bytes, std::memory_order_relaxed);
        return true;
      }
      const auto victim = choose_eviction_candidate();
      if (!victim.has_value() || victim->entry == nullptr ||
          !invalidate_entry(*victim->entry)) {
        return false;
      }
    }
  }

  void release_budget_bytes(size_t bytes) {
    if (budget_ == nullptr || bytes == 0) return;
    budget_->release(bytes);
    budget_bytes_.fetch_sub(bytes, std::memory_order_relaxed);
  }

  static ChimeRdmaTreeCacheHit route(const ChimeRdmaCachedInternalNode &node,
                                     mart::Key key) {
    r_addr child = node.leftmost_child;
    r_addr sibling = node.records.empty() ? node.sibling_leftmost_child
                                          : node.records.front().child;
    for (size_t i = 0; i < node.records.size(); ++i) {
      const ChimeRdmaCachedInternalRecord &record = node.records[i];
      if (key.compare(record.separator.slice()) < 0) {
        break;
      }
      child = record.child;
      sibling = i + 1 < node.records.size() ? node.records[i + 1].child
                                            : node.sibling_leftmost_child;
    }

    if (child == r_addr::Null()) {
      return {};
    }

    return ChimeRdmaTreeCacheHit{true,
                                 0,
                                 node.internal_addr,
                                 child,
                                 sibling,
                                 node.root_level,
                                 node.node_level};
  }

  static bool ranges_overlap(
      const std::optional<mart::OwnedBytes> &low_fence,
      const std::optional<mart::OwnedBytes> &high_fence, mart::Key from,
      mart::Key to) {
    if (high_fence.has_value() && from.compare(high_fence->slice()) >= 0) {
      return false;
    }
    if (low_fence.has_value() && to.compare(low_fence->slice()) <= 0) {
      return false;
    }
    return true;
  }

  static void add_leaf_hint_if_overlaps(
      r_addr leaf_addr, r_addr sibling_addr,
      const std::optional<mart::OwnedBytes> &low_fence,
      const std::optional<mart::OwnedBytes> &high_fence, mart::Key from,
      mart::Key to, std::vector<ChimeRdmaRangeLeafHint> &hints) {
    if (leaf_addr == r_addr::Null() ||
        !ranges_overlap(low_fence, high_fence, from, to)) {
      return;
    }
    hints.push_back(
        ChimeRdmaRangeLeafHint{leaf_addr, sibling_addr, low_fence, high_fence});
  }

  static void append_leaf_hints(
      const ChimeRdmaCachedInternalNode &node, mart::Key from, mart::Key to,
      std::vector<ChimeRdmaRangeLeafHint> &hints) {
    std::optional<mart::OwnedBytes> low = node.low_fence;
    std::optional<mart::OwnedBytes> high;
    r_addr sibling = node.records.empty() ? node.sibling_leftmost_child
                                          : node.records.front().child;

    if (!node.records.empty()) {
      high = node.records.front().separator;
    } else {
      high = node.high_fence;
    }
    add_leaf_hint_if_overlaps(node.leftmost_child, sibling, low, high, from, to,
                              hints);

    for (size_t i = 0; i < node.records.size(); ++i) {
      low = node.records[i].separator;
      if (i + 1 < node.records.size()) {
        high = node.records[i + 1].separator;
        sibling = node.records[i + 1].child;
      } else {
        high = node.high_fence;
        sibling = node.sibling_leftmost_child;
      }
      add_leaf_hint_if_overlaps(node.records[i].child, sibling, low, high,
                                from, to, hints);
    }
  }

  static bool leaf_hint_less(const ChimeRdmaRangeLeafHint &lhs,
                             const ChimeRdmaRangeLeafHint &rhs) {
    if (!lhs.low_fence.has_value() && rhs.low_fence.has_value()) {
      return true;
    }
    if (lhs.low_fence.has_value() && !rhs.low_fence.has_value()) {
      return false;
    }
    if (lhs.low_fence.has_value() && rhs.low_fence.has_value()) {
      const int cmp = lhs.low_fence->slice().compare(rhs.low_fence->slice());
      if (cmp != 0) {
        return cmp < 0;
      }
    }
    return lhs.leaf_addr < rhs.leaf_addr;
  }

  static constexpr size_t kMinEntryBudgetBytes = 512;
  size_t capacity_ = 0;
  std::atomic<size_t> valid_size_{0};
  std::atomic<size_t> active_node_bytes_{0};
  std::atomic<size_t> active_allocated_node_bytes_{0};
  size_t eviction_ring_size_ = 0;
  std::unique_ptr<std::atomic<Entry *>[]> eviction_ring_;
  std::atomic<uint64_t> admission_cursor_{0};
  std::atomic<uint64_t> eviction_cursor_{0};
  std::array<std::mutex, kMetadataLockStripes> entry_mutexes_;
  std::array<AddressShard, kMetadataLockStripes> address_shards_;
  RangeKeyLess comparator_;
  SkipList::Allocator allocator_;
  std::unique_ptr<TreeCacheSkipList> skiplist_;
  std::atomic<bool> reset_in_progress_{false};
  std::atomic<size_t> active_readers_{0};
  ChimeRdmaCacheBudget *budget_ = nullptr;
  std::atomic<size_t> budget_bytes_{0};
};

class ChimeRdmaDirectLeafSlotCache {
public:
  static constexpr size_t kMaxKeyBytes = 32;

  struct Hit {
    r_addr leaf_addr = r_addr::Null();
    uint32_t slot = 0;
  };

  explicit ChimeRdmaDirectLeafSlotCache(size_t requested_bytes = 0) {
    slot_count_ = requested_bytes / sizeof(Slot);
    if (slot_count_ != 0) {
      slots_ = std::make_unique<Slot[]>(slot_count_);
    }
  }

  bool enabled() const noexcept { return slot_count_ != 0; }
  size_t capacity() const noexcept { return slot_count_; }
  size_t allocated_bytes() const noexcept { return slot_count_ * sizeof(Slot); }
  size_t valid_size() const noexcept {
    return valid_size_.load(std::memory_order_relaxed);
  }
  size_t used_bytes() const noexcept { return valid_size() * sizeof(Slot); }

  std::optional<Hit> search(mart::Key key) const {
    if (!cacheable(key)) return std::nullopt;
    const uint64_t tag = full_key_tag(key);
    const size_t index = static_cast<size_t>(tag % slot_count_);
    std::lock_guard<std::mutex> guard(mutexes_[index % mutexes_.size()]);
    const Slot &slot = slots_[index];
    if (!slot.valid || slot.tag != tag || slot.key_len != key.len ||
        std::memcmp(slot.key.data(), key.data, static_cast<size_t>(key.len)) !=
            0) {
      return std::nullopt;
    }
    return Hit{r_addr(slot.leaf_raw), slot.slot};
  }

  bool add_or_update(mart::Key key, r_addr leaf_addr, uint32_t slot_index) {
    if (!cacheable(key) || leaf_addr == r_addr::Null() ||
        slot_index >= kChimeLeafSpanSize) {
      return false;
    }
    const uint64_t tag = full_key_tag(key);
    const size_t index = static_cast<size_t>(tag % slot_count_);
    std::lock_guard<std::mutex> guard(mutexes_[index % mutexes_.size()]);
    Slot &slot = slots_[index];
    if (!slot.valid) {
      valid_size_.fetch_add(1, std::memory_order_relaxed);
    }
    slot.valid = false;
    slot.tag = tag;
    slot.leaf_raw = leaf_addr.to_u64();
    slot.slot = static_cast<uint8_t>(slot_index);
    slot.key_len = static_cast<uint8_t>(key.len);
    std::memset(slot.key.data(), 0, slot.key.size());
    std::memcpy(slot.key.data(), key.data, static_cast<size_t>(key.len));
    slot.valid = true;
    return true;
  }

  bool invalidate(mart::Key key) {
    if (!cacheable(key)) return false;
    const uint64_t tag = full_key_tag(key);
    const size_t index = static_cast<size_t>(tag % slot_count_);
    std::lock_guard<std::mutex> guard(mutexes_[index % mutexes_.size()]);
    Slot &slot = slots_[index];
    if (!slot.valid || slot.tag != tag || slot.key_len != key.len ||
        std::memcmp(slot.key.data(), key.data, static_cast<size_t>(key.len)) !=
            0) {
      return false;
    }
    slot.valid = false;
    valid_size_.fetch_sub(1, std::memory_order_relaxed);
    return true;
  }

  void clear_quiescent() noexcept {
    for (size_t i = 0; i < slot_count_; ++i) {
      slots_[i].valid = false;
    }
    valid_size_.store(0, std::memory_order_relaxed);
  }

private:
  struct alignas(64) Slot {
    uint64_t tag = 0;
    uint64_t leaf_raw = 0;
    std::array<char, kMaxKeyBytes> key{};
    uint8_t slot = 0;
    uint8_t key_len = 0;
    bool valid = false;
  };
  static_assert(sizeof(Slot) == 64);

  bool cacheable(mart::Key key) const noexcept {
    return enabled() && key.len != 0 && key.len <= kMaxKeyBytes;
  }

  static uint64_t full_key_tag(mart::Key key) noexcept {
    uint64_t hash = 14695981039346656037ULL;
    for (uint64_t i = 0; i < key.len; ++i) {
      hash ^= static_cast<unsigned char>(key.data[i]);
      hash *= 1099511628211ULL;
    }
    return hash;
  }

  size_t slot_count_ = 0;
  std::unique_ptr<Slot[]> slots_;
  std::atomic<size_t> valid_size_{0};
  mutable std::array<std::mutex, 256> mutexes_;
};

class ChimeRdmaIdxCache {
public:
  explicit ChimeRdmaIdxCache(size_t capacity = 0) : capacity_(capacity) {
    if (enabled()) {
      const size_t leaf_capacity =
          (capacity_ + kChimeLeafSpanSize - 1) / kChimeLeafSpanSize;
      set_count_ = std::max<size_t>(
          1, (leaf_capacity + kWaysPerSet - 1) / kWaysPerSet);
      sets_ = std::make_unique<Set[]>(set_count_);
    }
  }

  // Reserve a fixed set-array footprint from the CN-wide cache budget.  The
  // requested byte share is a policy knob, while the shared budget remains the
  // hard limit across both CHIME caches.
  ChimeRdmaIdxCache(size_t requested_bytes, ChimeRdmaCacheBudget *budget)
      : budget_(budget) {
    if (budget_ == nullptr || requested_bytes < kSetContentBytes) return;
    // The fixed set array is sized by the logical cached content it can hold,
    // not by sizeof(Set), which also contains writer/eviction metadata and
    // alignment padding.
    set_count_ = requested_bytes / kSetContentBytes;
    budget_bytes_ = set_count_ * kSetContentBytes;
    if (!budget_->try_reserve(budget_bytes_)) {
      set_count_ = budget_->remaining_bytes() / kSetContentBytes;
      budget_bytes_ = set_count_ * kSetContentBytes;
      if (budget_bytes_ == 0 || !budget_->try_reserve(budget_bytes_)) {
        set_count_ = 0;
        budget_bytes_ = 0;
        return;
      }
    }
    capacity_ = set_count_ * kWaysPerSet * kChimeLeafSpanSize;
    sets_ = std::make_unique<Set[]>(set_count_);
  }

  ~ChimeRdmaIdxCache() {
    if (budget_ != nullptr && budget_bytes_ != 0) {
      budget_->release(budget_bytes_);
    }
  }

  bool enabled() const { return capacity_ != 0; }

  // Benchmark phases can disable write-side maintenance while leaving the
  // cache allocation and lookup path unchanged. This isolates the CPU cost of
  // fill/invalidation from cache-budget effects.
  void set_maintenance_enabled(bool enabled) noexcept {
    maintenance_enabled_.store(enabled, std::memory_order_release);
  }

  bool maintenance_enabled() const noexcept {
    return maintenance_enabled_.load(std::memory_order_acquire);
  }

  size_t valid_size() const {
    size_t size = 0;
    for (size_t set_idx = 0; set_idx < set_count_; ++set_idx) {
      for (const LeafWay &way : sets_[set_idx].ways) {
        size += static_cast<size_t>(__builtin_popcountll(
            way.valid_bitmap.load(std::memory_order_relaxed)));
      }
    }
    return size;
  }

  void clear_quiescent() noexcept {
    for (size_t set_idx = 0; set_idx < set_count_; ++set_idx) {
      Set &set = sets_[set_idx];
      SetLock lock(set);
      set.way_hand = 0;
      set.slot_hand = 0;
      for (LeafWay &way : set.ways) {
        way.valid_bitmap.store(0, std::memory_order_release);
        way.leaf_tag.store(0, std::memory_order_relaxed);
      }
    }
  }

  size_t capacity() const { return capacity_; }
  // Live logical fingerprint-entry content. The shared budget reserves the
  // full policy share so TreeCache cannot consume space promised to IdxCache;
  // reserved_bytes() exposes that policy reservation separately.
  size_t used_bytes() const {
    size_t bytes = 0;
    for (size_t set_idx = 0; set_idx < set_count_; ++set_idx) {
      for (const LeafWay &way : sets_[set_idx].ways) {
        const uint64_t valid =
            way.valid_bitmap.load(std::memory_order_relaxed);
        if (valid != 0) {
          bytes += sizeof(uint64_t) + sizeof(uint64_t) +
                   static_cast<size_t>(__builtin_popcountll(valid)) *
                       sizeof(uint16_t);
        }
      }
    }
    return bytes;
  }
  size_t reserved_bytes() const { return budget_bytes_; }
  size_t allocated_bytes() const { return set_count_ * sizeof(Set); }

  bool add_or_update(r_addr leaf_addr, uint32_t kv_idx, mart::Key key) {
    if (!maintenance_enabled() || !enabled() || leaf_addr == r_addr::Null() ||
        kv_idx >= kChimeLeafSpanSize) {
      return false;
    }

    const uint16_t fingerprint = chime_rdma_key_fingerprint(key);
    const uint64_t tag = leaf_addr.to_u64();
    const size_t set_idx = set_index(tag);
    Set &set = sets_[set_idx];
    SetLock lock(set);

    LeafWay *way = find_way(set, tag);
    if (way == nullptr) {
      way = choose_way(set);
      // Publish an empty way before reusing its tag. Readers either observe the
      // old complete way or miss; a remote full-key check remains authoritative.
      way->valid_bitmap.store(0, std::memory_order_release);
      way->leaf_tag.store(tag, std::memory_order_release);
    }

    const uint64_t bit = uint64_t{1} << kv_idx;
    uint64_t valid = way->valid_bitmap.load(std::memory_order_relaxed);
    if ((valid & bit) == 0 && valid_slots(set) >= set_slot_budget(set_idx)) {
      evict_slot(set);
      valid = way->valid_bitmap.load(std::memory_order_relaxed);
    }

    // Clear-before-update prevents a lock-free reader from pairing the old
    // valid bit with the replacement fingerprint.
    way->valid_bitmap.store(valid & ~bit, std::memory_order_release);
    way->fingerprints[kv_idx].store(fingerprint, std::memory_order_relaxed);
    way->valid_bitmap.store((valid & ~bit) | bit, std::memory_order_release);
    return true;
  }

  std::optional<uint32_t> search_idx_from_cache(r_addr leaf_addr,
                                                uint32_t start_idx,
                                                uint32_t entry_count,
                                                mart::Key key) {
    if (!enabled() || leaf_addr == r_addr::Null() || entry_count == 0 ||
        entry_count > kChimeLeafSpanSize) {
      return std::nullopt;
    }

    const uint16_t fingerprint = chime_rdma_key_fingerprint(key);
    const uint64_t tag = leaf_addr.to_u64();
    const Set &set = sets_[set_index(tag)];
    const LeafWay *way = find_way(set, tag);
    if (way == nullptr) {
      return std::nullopt;
    }

    const uint64_t valid =
        way->valid_bitmap.load(std::memory_order_acquire);
    for (uint32_t offset = 0; offset < entry_count; ++offset) {
      const uint32_t idx = (start_idx + offset) % kChimeLeafSpanSize;
      const uint64_t bit = uint64_t{1} << idx;
      if ((valid & bit) != 0 &&
          way->fingerprints[idx].load(std::memory_order_relaxed) ==
              fingerprint &&
          way->leaf_tag.load(std::memory_order_acquire) == tag) {
        return idx;
      }
    }
    return std::nullopt;
  }

  bool invalidate(r_addr leaf_addr) {
    if (!maintenance_enabled() || !enabled() || leaf_addr == r_addr::Null()) {
      return false;
    }
    const uint64_t tag = leaf_addr.to_u64();
    Set &set = sets_[set_index(tag)];
    SetLock lock(set);
    LeafWay *way = find_way(set, tag);
    return way != nullptr &&
           way->valid_bitmap.exchange(0, std::memory_order_release) != 0;
  }

  bool invalidate(r_addr leaf_addr, uint32_t kv_idx) {
    if (!maintenance_enabled()) {
      return false;
    }
    return invalidate_slot(leaf_addr, kv_idx);
  }

  bool invalidate(r_addr leaf_addr, uint32_t start_idx, uint32_t entry_count) {
    if (!maintenance_enabled() || !enabled() || leaf_addr == r_addr::Null()) {
      return false;
    }
    if (entry_count == 0 || entry_count > kChimeLeafSpanSize) {
      return invalidate(leaf_addr);
    }

    uint64_t clear_mask = 0;
    for (uint32_t offset = 0; offset < entry_count; ++offset) {
      const uint32_t idx = (start_idx + offset) % kChimeLeafSpanSize;
      clear_mask |= uint64_t{1} << idx;
    }

    const uint64_t tag = leaf_addr.to_u64();
    Set &set = sets_[set_index(tag)];
    SetLock lock(set);
    LeafWay *way = find_way(set, tag);
    if (way == nullptr) {
      return false;
    }
    const uint64_t old = way->valid_bitmap.load(std::memory_order_relaxed);
    way->valid_bitmap.store(old & ~clear_mask, std::memory_order_release);
    return (old & clear_mask) != 0;
  }

private:
  static constexpr size_t kWaysPerSet = 4;
  static constexpr size_t kWayContentBytes =
      sizeof(uint64_t) + sizeof(uint64_t) +
      kChimeLeafSpanSize * sizeof(uint16_t);
  static constexpr size_t kSetContentBytes =
      kWaysPerSet * kWayContentBytes;

  struct LeafWay {
    std::atomic<uint64_t> leaf_tag{0};
    std::atomic<uint64_t> valid_bitmap{0};
    std::array<std::atomic<uint16_t>, kChimeLeafSpanSize> fingerprints{};
  };

  struct alignas(64) Set {
    std::atomic_flag writer_lock = ATOMIC_FLAG_INIT;
    uint16_t way_hand = 0;
    uint16_t slot_hand = 0;
    std::array<LeafWay, kWaysPerSet> ways{};
  };

  class SetLock {
  public:
    explicit SetLock(Set &set) : set_(set) {
      while (set_.writer_lock.test_and_set(std::memory_order_acquire)) {
      }
    }
    ~SetLock() { set_.writer_lock.clear(std::memory_order_release); }

    SetLock(const SetLock &) = delete;
    SetLock &operator=(const SetLock &) = delete;

  private:
    Set &set_;
  };

  size_t set_index(uint64_t tag) const {
    uint64_t hash = tag;
    hash ^= hash >> 33;
    hash *= 0xff51afd7ed558ccdULL;
    hash ^= hash >> 33;
    hash *= 0xc4ceb9fe1a85ec53ULL;
    hash ^= hash >> 33;
    return static_cast<size_t>(hash % set_count_);
  }

  size_t set_slot_budget(size_t set_idx) const {
    const size_t base = capacity_ / set_count_;
    return base + (set_idx < capacity_ % set_count_ ? 1 : 0);
  }

  static size_t valid_slots(const Set &set) {
    size_t size = 0;
    for (const LeafWay &way : set.ways) {
      size += static_cast<size_t>(__builtin_popcountll(
          way.valid_bitmap.load(std::memory_order_relaxed)));
    }
    return size;
  }

  static LeafWay *find_way(Set &set, uint64_t tag) {
    for (LeafWay &way : set.ways) {
      if (way.leaf_tag.load(std::memory_order_relaxed) == tag &&
          way.valid_bitmap.load(std::memory_order_relaxed) != 0) {
        return &way;
      }
    }
    return nullptr;
  }

  static const LeafWay *find_way(const Set &set, uint64_t tag) {
    for (const LeafWay &way : set.ways) {
      if (way.leaf_tag.load(std::memory_order_acquire) == tag &&
          way.valid_bitmap.load(std::memory_order_acquire) != 0) {
        return &way;
      }
    }
    return nullptr;
  }

  static LeafWay *choose_way(Set &set) {
    for (LeafWay &way : set.ways) {
      if (way.valid_bitmap.load(std::memory_order_relaxed) == 0) {
        return &way;
      }
    }
    LeafWay &victim = set.ways[set.way_hand % kWaysPerSet];
    ++set.way_hand;
    return &victim;
  }

  static void evict_slot(Set &set) {
    constexpr size_t kPhysicalSlots =
        kWaysPerSet * kChimeLeafSpanSize;
    for (size_t probe = 0; probe < kPhysicalSlots; ++probe) {
      const size_t flat = set.slot_hand++ % kPhysicalSlots;
      LeafWay &way = set.ways[flat / kChimeLeafSpanSize];
      const uint32_t idx = flat % kChimeLeafSpanSize;
      const uint64_t bit = uint64_t{1} << idx;
      const uint64_t old =
          way.valid_bitmap.load(std::memory_order_relaxed);
      if ((old & bit) != 0) {
        way.valid_bitmap.store(old & ~bit, std::memory_order_release);
        return;
      }
    }
  }

  bool invalidate_slot(r_addr leaf_addr, uint32_t kv_idx) {
    if (!enabled() || leaf_addr == r_addr::Null() ||
        kv_idx >= kChimeLeafSpanSize) {
      return false;
    }
    const uint64_t tag = leaf_addr.to_u64();
    Set &set = sets_[set_index(tag)];
    SetLock lock(set);
    LeafWay *way = find_way(set, tag);
    if (way == nullptr) {
      return false;
    }
    const uint64_t bit = uint64_t{1} << kv_idx;
    const uint64_t old = way->valid_bitmap.load(std::memory_order_relaxed);
    way->valid_bitmap.store(old & ~bit, std::memory_order_release);
    return (old & bit) != 0;
  }

  size_t capacity_ = 0;
  size_t set_count_ = 0;
  std::unique_ptr<Set[]> sets_;
  ChimeRdmaCacheBudget *budget_ = nullptr;
  size_t budget_bytes_ = 0;
  std::atomic<bool> maintenance_enabled_{true};
};

} // namespace chime_index
