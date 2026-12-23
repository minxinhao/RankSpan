#include "chime/chime_index.h"
#include "chime/chime_rdma_layout.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <utility>
#include <vector>

namespace chime_index {

namespace {

constexpr uint32_t kLeafSpanSize = kChimeLeafSpanSize;
constexpr uint32_t kInternalSpanSize = kChimeInternalSpanSize;
constexpr uint32_t kNeighborSize = kChimeNeighborSize;
constexpr uint32_t kInvalidNodeId = kChimeInvalidNodeId;

uint64_t fnv1a(mart::Key key) {
  constexpr uint64_t kOffset = 14695981039346656037ULL;
  constexpr uint64_t kPrime = 1099511628211ULL;
  uint64_t hash = kOffset;
  for (uint64_t i = 0; i < key.len; ++i) {
    hash ^= static_cast<unsigned char>(key.data[i]);
    hash *= kPrime;
  }
  return hash;
}

uint32_t leaf_home(mart::Key key) {
  return static_cast<uint32_t>(fnv1a(key) % kLeafSpanSize);
}

bool key_less(mart::Key lhs, mart::Key rhs) { return lhs.compare(rhs) < 0; }

bool key_equal(mart::Key lhs, mart::Key rhs) { return lhs.compare(rhs) == 0; }

bool key_less(const mart::OwnedBytes &lhs, mart::Key rhs) {
  return lhs.slice().compare(rhs) < 0;
}

bool key_less(mart::Key lhs, const mart::OwnedBytes &rhs) {
  return lhs.compare(rhs.slice()) < 0;
}

bool key_less(const mart::OwnedBytes &lhs, const mart::OwnedBytes &rhs) {
  return lhs.slice().compare(rhs.slice()) < 0;
}

} // namespace

class ChimeIndex::Impl {
public:
  explicit Impl(ChimeIndexOptions options)
      : options_(options), store_(options.mem_id, options.base_addr) {
    leaves_.emplace_back();
    root_is_leaf_ = true;
    root_id_ = 0;
    root_level_ = 0;
  }

  std::string_view name() const { return "CHIME"; }

  bool put(mart::Key key, mart::Value value) {
    std::unique_lock lock(mutex_);

    std::vector<uint32_t> path;
    const uint32_t leaf_id = find_leaf(key, &path);
    LeafNode &leaf = leaves_[leaf_id];

    const auto existing_slot = find_slot(leaf, key);
    const mart::KVRecordPointer pointer = store_.append(key, value);
    if (existing_slot.has_value()) {
      leaf.records[*existing_slot].record = pointer;
      return true;
    }

    if (insert_pointer(leaf, pointer)) {
      return true;
    }

    auto [split_key, sibling_id] = split_leaf_and_insert(leaf_id, pointer);
    insert_into_parent(path, 0, leaf_id, std::move(split_key), sibling_id);
    return true;
  }

  std::optional<mart::OwnedBytes> get(mart::Key key) const {
    std::shared_lock lock(mutex_);

    const uint32_t leaf_id = find_leaf(key, nullptr);
    const LeafNode &leaf = leaves_[leaf_id];
    const auto slot = find_slot(leaf, key);
    if (!slot.has_value()) {
      return std::nullopt;
    }

    const mart::KVRecordPointer pointer = leaf.records[*slot].record;
    if (!key_equal(store_.key(pointer), key)) {
      return std::nullopt;
    }
    return mart::OwnedBytes(store_.value(pointer));
  }

  std::vector<mart::KVPair> scan(mart::Key start, size_t count) const {
    std::shared_lock lock(mutex_);

    std::vector<mart::KVPair> result;
    result.reserve(count);
    if (count == 0) {
      return result;
    }

    uint32_t leaf_id = find_leaf(start, nullptr);
    while (leaf_id != kInvalidNodeId && result.size() < count) {
      std::vector<mart::KVRecordPointer> records;
      records.reserve(kLeafSpanSize);
      for (const LeafEntry &entry : leaves_[leaf_id].records) {
        if (entry.occupied()) {
          records.push_back(entry.record);
        }
      }
      sort_records(records);

      for (mart::KVRecordPointer pointer : records) {
        const mart::Key key = store_.key(pointer);
        if (key_less(key, start)) {
          continue;
        }
        result.push_back(mart::KVPair{
            mart::OwnedBytes(key), mart::OwnedBytes(store_.value(pointer))});
        if (result.size() == count) {
          break;
        }
      }

      leaf_id = leaves_[leaf_id].sibling;
    }
    return result;
  }

  void reserve_records(uint64_t record_count, uint64_t average_record_size) {
    std::unique_lock lock(mutex_);
    store_.reserve(record_count, average_record_size);
  }

  uint64_t record_count() const {
    std::shared_lock lock(mutex_);
    return store_.record_count();
  }

  std::optional<mart::KVRecordPointer> record_pointer(mart::Key key) const {
    std::shared_lock lock(mutex_);
    const uint32_t leaf_id = find_leaf(key, nullptr);
    const auto slot = find_slot(leaves_[leaf_id], key);
    if (!slot.has_value()) {
      return std::nullopt;
    }
    return leaves_[leaf_id].records[*slot].record;
  }

  uint64_t record_raw_size(mart::KVRecordPointer pointer) const {
    std::shared_lock lock(mutex_);
    return store_.raw_size(pointer);
  }

  uint64_t leaf_count() const {
    std::shared_lock lock(mutex_);
    return leaves_.size();
  }

  uint16_t root_level() const {
    std::shared_lock lock(mutex_);
    return root_is_leaf_ ? 1 : static_cast<uint16_t>(root_level_ + 1);
  }

private:
  struct LeafEntry {
    uint16_t hop_bitmap = 0;
    mart::KVRecordPointer record;

    bool occupied() const { return record.valid(); }

    bool has_hop(uint32_t offset) const {
      assert(offset < kNeighborSize);
      return (hop_bitmap & (1U << (kNeighborSize - offset - 1))) != 0;
    }

    void set_hop(uint32_t offset) {
      assert(offset < kNeighborSize);
      hop_bitmap |= static_cast<uint16_t>(1U << (kNeighborSize - offset - 1));
    }

    void unset_hop(uint32_t offset) {
      assert(offset < kNeighborSize);
      hop_bitmap &=
          static_cast<uint16_t>(~(1U << (kNeighborSize - offset - 1)));
    }
  };

  struct LeafNode {
    std::array<LeafEntry, kLeafSpanSize> records{};
    uint32_t sibling = kInvalidNodeId;
    bool has_low_key = false;
    mart::OwnedBytes low_key;
    bool has_high_key = false;
    mart::OwnedBytes high_key;
  };

  struct InternalEntry {
    mart::OwnedBytes key;
    uint32_t child = kInvalidNodeId;
  };

  struct InternalNode {
    uint16_t level = 1;
    uint32_t leftmost_child = kInvalidNodeId;
    std::vector<InternalEntry> records;
    uint32_t sibling = kInvalidNodeId;
  };

  struct InternalSplit {
    mart::OwnedBytes split_key;
    uint32_t sibling_id = kInvalidNodeId;
  };

  LeafEntry &entry_at(LeafNode &leaf, int64_t logical_idx) {
    return leaf.records[static_cast<size_t>(
        (logical_idx + kLeafSpanSize) % kLeafSpanSize)];
  }

  const LeafEntry &entry_at(const LeafNode &leaf, int64_t logical_idx) const {
    return leaf.records[static_cast<size_t>(
        (logical_idx + kLeafSpanSize) % kLeafSpanSize)];
  }

  bool key_in_leaf_fence(const LeafNode &leaf, mart::Key key) const {
    if (leaf.has_low_key && key_less(key, leaf.low_key)) {
      return false;
    }
    if (leaf.has_high_key && !key_less(key, leaf.high_key)) {
      return false;
    }
    return true;
  }

  uint32_t find_leaf(mart::Key key, std::vector<uint32_t> *path) const {
    if (root_is_leaf_) {
      return root_id_;
    }

    uint32_t node_id = root_id_;
    while (true) {
      const InternalNode &node = internals_[node_id];
      if (path != nullptr) {
        path->push_back(node_id);
      }
      uint32_t child = node.leftmost_child;
      for (const InternalEntry &entry : node.records) {
        if (key_less(key, entry.key)) {
          break;
        }
        child = entry.child;
      }
      if (node.level == 1) {
        assert(child < leaves_.size());
        assert(key_in_leaf_fence(leaves_[child], key));
        return child;
      }
      assert(child < internals_.size());
      node_id = child;
    }
  }

  std::optional<uint32_t> find_slot(const LeafNode &leaf,
                                    mart::Key key) const {
    const uint32_t home = leaf_home(key);
    const LeafEntry &home_entry = leaf.records[home];
    for (uint32_t offset = 0; offset < kNeighborSize; ++offset) {
      if (!home_entry.has_hop(offset)) {
        continue;
      }
      const uint32_t idx = (home + offset) % kLeafSpanSize;
      const LeafEntry &entry = leaf.records[idx];
      if (entry.occupied() && key_equal(store_.key(entry.record), key)) {
        return idx;
      }
    }
    return std::nullopt;
  }

  bool insert_pointer(LeafNode &leaf, mart::KVRecordPointer pointer) {
    LeafNode copy = leaf;
    if (!hopscotch_insert(copy, pointer)) {
      return false;
    }
    leaf = std::move(copy);
    return true;
  }

  bool hopscotch_insert(LeafNode &leaf, mart::KVRecordPointer pointer) {
    const mart::Key key = store_.key(pointer);
    const int64_t home = leaf_home(key);

    int64_t empty = -1;
    for (int64_t idx = home; idx < home + kLeafSpanSize; ++idx) {
      if (!entry_at(leaf, idx).occupied()) {
        empty = idx;
        break;
      }
    }
    if (empty < 0) {
      return false;
    }

    int64_t cur_empty = empty;
    while (true) {
      if (cur_empty < home + kNeighborSize) {
        entry_at(leaf, cur_empty).record = pointer;
        entry_at(leaf, home).set_hop(static_cast<uint32_t>(cur_empty - home));
        return true;
      }

      bool moved = false;
      for (int64_t offset = kNeighborSize - 1; offset > 0; --offset) {
        const int64_t try_hop_idx = cur_empty - offset;

        int64_t target_home = -1;
        for (int64_t hop_off = kNeighborSize - 1; hop_off >= 0; --hop_off) {
          const int64_t candidate_home = try_hop_idx - hop_off;
          if (candidate_home + kNeighborSize <= cur_empty) {
            continue;
          }
          if (entry_at(leaf, candidate_home)
                  .has_hop(static_cast<uint32_t>(try_hop_idx -
                                                 candidate_home))) {
            target_home = candidate_home;
            break;
          }
        }
        if (target_home < 0) {
          continue;
        }

        entry_at(leaf, cur_empty).record = entry_at(leaf, try_hop_idx).record;
        entry_at(leaf, target_home)
            .unset_hop(static_cast<uint32_t>(try_hop_idx - target_home));
        entry_at(leaf, target_home)
            .set_hop(static_cast<uint32_t>(cur_empty - target_home));
        entry_at(leaf, try_hop_idx).record = {};
        cur_empty = try_hop_idx;
        moved = true;
        break;
      }

      if (!moved) {
        return false;
      }
    }
  }

  void clear_leaf_records(LeafNode &leaf) {
    for (LeafEntry &entry : leaf.records) {
      entry.hop_bitmap = 0;
      entry.record = {};
    }
  }

  bool build_leaf(LeafNode &leaf,
                  const std::vector<mart::KVRecordPointer> &records) {
    clear_leaf_records(leaf);
    for (mart::KVRecordPointer pointer : records) {
      if (!hopscotch_insert(leaf, pointer)) {
        return false;
      }
    }
    return true;
  }

  void sort_records(std::vector<mart::KVRecordPointer> &records) const {
    std::sort(records.begin(), records.end(),
              [&](mart::KVRecordPointer lhs, mart::KVRecordPointer rhs) {
                return key_less(store_.key(lhs), store_.key(rhs));
              });
  }

  std::pair<mart::OwnedBytes, uint32_t> split_leaf_and_insert(
      uint32_t leaf_id, mart::KVRecordPointer inserted_pointer) {
    LeafNode &leaf = leaves_[leaf_id];
    std::vector<mart::KVRecordPointer> records;
    records.reserve(kLeafSpanSize + 1);
    for (const LeafEntry &entry : leaf.records) {
      if (entry.occupied()) {
        records.push_back(entry.record);
      }
    }
    records.push_back(inserted_pointer);
    sort_records(records);

    const size_t median = records.size() / 2;
    std::vector<size_t> candidates;
    candidates.reserve(records.size());
    for (size_t dist = 0; dist < records.size(); ++dist) {
      if (median >= dist && median - dist > 0 &&
          median - dist < records.size()) {
        candidates.push_back(median - dist);
      }
      if (median + dist > 0 && median + dist < records.size()) {
        candidates.push_back(median + dist);
      }
    }

    for (const size_t split_pos : candidates) {
      LeafNode old_candidate = leaf;
      LeafNode sibling_candidate;
      sibling_candidate.sibling = leaf.sibling;
      sibling_candidate.has_low_key = true;
      sibling_candidate.low_key =
          mart::OwnedBytes(store_.key(records[split_pos]));
      sibling_candidate.has_high_key = leaf.has_high_key;
      sibling_candidate.high_key = leaf.high_key;

      old_candidate.has_high_key = true;
      old_candidate.high_key = sibling_candidate.low_key;

      std::vector<mart::KVRecordPointer> old_records(
          records.begin(), records.begin() + split_pos);
      std::vector<mart::KVRecordPointer> sibling_records(
          records.begin() + split_pos, records.end());

      if (!build_leaf(old_candidate, old_records) ||
          !build_leaf(sibling_candidate, sibling_records)) {
        continue;
      }

      const uint32_t sibling_id = static_cast<uint32_t>(leaves_.size());
      old_candidate.sibling = sibling_id;
      leaf = std::move(old_candidate);
      leaves_.push_back(std::move(sibling_candidate));
      return {leaves_[sibling_id].low_key, sibling_id};
    }

    assert(false && "CHIME hopscotch split could not find a valid split");
    return {mart::OwnedBytes(), kInvalidNodeId};
  }

  void insert_into_parent(std::vector<uint32_t> &path, uint16_t child_level,
                          uint32_t old_child_id, mart::OwnedBytes split_key,
                          uint32_t new_child_id) {
    if (path.empty()) {
      InternalNode new_root;
      new_root.level = static_cast<uint16_t>(child_level + 1);
      new_root.leftmost_child = old_child_id;
      new_root.records.push_back(
          InternalEntry{std::move(split_key), new_child_id});

      root_is_leaf_ = false;
      root_level_ = new_root.level;
      root_id_ = static_cast<uint32_t>(internals_.size());
      internals_.push_back(std::move(new_root));
      return;
    }

    const uint32_t parent_id = path.back();
    path.pop_back();
    InternalNode &parent = internals_[parent_id];
    insert_internal_entry(parent, std::move(split_key), new_child_id);
    if (parent.records.size() <= kInternalSpanSize) {
      return;
    }

    const uint16_t parent_level = parent.level;
    InternalSplit split = split_internal(parent_id);
    insert_into_parent(path, parent_level, parent_id,
                       std::move(split.split_key), split.sibling_id);
  }

  void insert_internal_entry(InternalNode &node, mart::OwnedBytes key,
                             uint32_t child) {
    auto pos = std::lower_bound(
        node.records.begin(), node.records.end(), key,
        [](const InternalEntry &entry, const mart::OwnedBytes &target) {
          return key_less(entry.key, target);
        });
    node.records.insert(pos, InternalEntry{std::move(key), child});
  }

  InternalSplit split_internal(uint32_t node_id) {
    InternalNode &node = internals_[node_id];
    assert(node.records.size() > kInternalSpanSize);

    const size_t mid = node.records.size() / 2;
    InternalSplit split;
    split.split_key = node.records[mid].key;

    InternalNode sibling;
    sibling.level = node.level;
    sibling.leftmost_child = node.records[mid].child;
    sibling.records.assign(node.records.begin() +
                               static_cast<std::ptrdiff_t>(mid + 1),
                           node.records.end());
    sibling.sibling = node.sibling;

    node.records.resize(mid);
    split.sibling_id = static_cast<uint32_t>(internals_.size());
    node.sibling = split.sibling_id;
    internals_.push_back(std::move(sibling));
    return split;
  }

  ChimeIndexOptions options_;
  mutable std::shared_mutex mutex_;
  mart::KVRecordStore store_;
  std::vector<LeafNode> leaves_;
  std::vector<InternalNode> internals_;
  bool root_is_leaf_ = true;
  uint32_t root_id_ = 0;
  uint16_t root_level_ = 0;
};

ChimeIndex::ChimeIndex() : ChimeIndex(ChimeIndexOptions{}) {}

ChimeIndex::ChimeIndex(ChimeIndexOptions options)
    : impl_(std::make_unique<Impl>(options)) {}

ChimeIndex::~ChimeIndex() = default;

ChimeIndex::ChimeIndex(ChimeIndex &&) noexcept = default;

ChimeIndex &ChimeIndex::operator=(ChimeIndex &&) noexcept = default;

std::string_view ChimeIndex::name() const { return impl_->name(); }

bool ChimeIndex::put(mart::Key key, mart::Value value) {
  return impl_->put(key, value);
}

std::optional<mart::OwnedBytes> ChimeIndex::get(mart::Key key) const {
  return impl_->get(key);
}

std::vector<mart::KVPair> ChimeIndex::scan(mart::Key start,
                                           size_t count) const {
  return impl_->scan(start, count);
}

void ChimeIndex::reserve_records(uint64_t record_count,
                                 uint64_t average_record_size) {
  impl_->reserve_records(record_count, average_record_size);
}

uint64_t ChimeIndex::record_count() const { return impl_->record_count(); }

std::optional<mart::KVRecordPointer> ChimeIndex::record_pointer(
    mart::Key key) const {
  return impl_->record_pointer(key);
}

uint64_t ChimeIndex::record_raw_size(mart::KVRecordPointer pointer) const {
  return impl_->record_raw_size(pointer);
}

uint64_t ChimeIndex::leaf_count() const { return impl_->leaf_count(); }

uint16_t ChimeIndex::root_level() const { return impl_->root_level(); }

} // namespace chime_index
