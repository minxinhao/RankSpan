#pragma once

#include "dart/dart_rdma_ctx.h"
#include "dart/dart_types.h"

#include <cstdint>
#include <cstring>
#include <vector>
#include <span>

namespace index_bench {
namespace dart {

using ByteSpan = std::span<const uint8_t>;

// A minimal RACE-style hash table used as DART's Express Skip Table.
// It maps a key hash to an express node (type + fptr + depth) so that
// search/insert/update can start deeper in the ART instead of always
// traversing from the root.
//
// Layout (all in remote / fake memory):
//   bucket[0] : slot[0] .. slot[kSlotsPerBucket-1]
//   bucket[1] : slot[0] .. slot[kSlotsPerBucket-1]
//   ...
// Each slot is 16 bytes and matches the original DART RACE::Node_Meta layout:
//   bytes 0-7 : key_hash (0 means empty)
//   bytes 8-15: Node_Meta { type(8) | pos/depth(8) | fptr(48) }
class DartSkipTable {
 public:
  static constexpr uint32_t kSlotsPerBucket = 4;

  // Express node metadata, binary-compatible with the original DART
  // RACE::Node_Meta: type(8) | pos(8) | fptr(48).
  struct Entry {
    DartNodeType node_type = DartNodeType::None;
    uint64_t node_fptr = 0;
    uint8_t depth = 0; // actual node depth (original Node_Meta::pos)
  };

  DartSkipTable(DartRdmaCtx* ctx, uint64_t table_fptr, uint32_t num_buckets);

  void set_hot_cache_capacity_bytes(uint64_t bytes);
  void set_doorbell_lookup(bool enabled) noexcept {
    doorbell_lookup_ = enabled;
  }
  void clear_local_cache() noexcept;
  [[nodiscard]] uint64_t hot_cache_capacity_bytes() const noexcept;
  [[nodiscard]] uint64_t hot_cache_used_bytes() const noexcept;

  // Lookup an express node for the given key hash.
  // `local_buf` must point to a registered MR buffer of at least bucket_size()
  // bytes; the implementation reads the target bucket into it.
  // Returns false if no matching entry is found.
  [[nodiscard]] task<bool> lookup(uint64_t key_hash, Entry& out,
                                  void* local_buf) const;

  // Lookup the deepest selected 1/3/7/15/... prefix whose hash matches the
  // given key.  Node_Meta::depth is the actual ART node depth and may be
  // deeper than the selected prefix that addresses it.
  // `local_buf` must point to a registered MR buffer of at least
  // 2 * bucket_size() bytes.  Doorbell mode uses the two adjacent buckets for
  // its speculative pair; baseline mode reuses the first bucket.
  // Returns false if no entry matches.
  [[nodiscard]] task<bool> lookup_best_prefix(ByteSpan key, Entry& out,
                                              void* local_buf) const;
  [[nodiscard]] task<bool> lookup_best_prefix(ByteSpan key, uint32_t max_depth,
                                              Entry& out,
                                              void* local_buf) const;

  // Insert or update an express entry for the given key hash.
  // `local_buf` must point to a registered MR buffer of at least bucket_size()
  // bytes; the implementation reads the target bucket into it.
  // Returns true on success (including replacing an existing entry).
  // Returns false if the target bucket is full (no silent overwrite).
  [[nodiscard]] task<bool> insert(uint64_t key_hash, DartNodeType node_type,
                                  uint64_t node_fptr, uint8_t prefix_depth,
                                  uint8_t node_depth, void* local_buf);

  // Update all skip-table entries that point to old_fptr so they
  // point to new_fptr/new_type instead.  Called after a node upgrade
  // (e.g. Node8->Node16) so that stale express pointers do not
  // reference orphaned memory.  Must be co_awaited from within a coroutine.
  // `local_buf` must be at least num_buckets() * bucket_size() bytes.
  [[nodiscard]] task<> update_node_fptr(uint64_t old_fptr, uint64_t new_fptr,
                                        DartNodeType new_type,
                                        void* local_buf);

  [[nodiscard]] uint32_t num_buckets() const noexcept { return num_buckets_; }
  [[nodiscard]] uint64_t table_fptr() const noexcept { return table_fptr_; }
  [[nodiscard]] uint32_t bucket_size() const noexcept;

 private:
  DartRdmaCtx* ctx_;
  uint64_t table_fptr_;
  uint32_t num_buckets_;
  struct HotCacheSlot {
    bool valid = false;
    uint64_t key_hash = 0;
    uint8_t depth = 0; // queried prefix depth, not Entry::depth
    Entry entry{};
  };
  mutable std::vector<HotCacheSlot> hot_cache_;
  bool doorbell_lookup_ = false;

  [[nodiscard]] static uint32_t bucket_index(uint64_t key_hash,
                                             uint32_t num_buckets) noexcept;
  [[nodiscard]] uint64_t slot_fptr(uint32_t bucket,
                                   uint32_t slot_index) const noexcept;
  [[nodiscard]] uint32_t hot_cache_index(uint64_t key_hash,
                                         uint8_t depth) const noexcept;
  [[nodiscard]] bool lookup_hot_cache(uint64_t key_hash, uint8_t depth,
                                      Entry& out) const noexcept;
  void update_hot_cache(uint64_t key_hash, uint8_t prefix_depth,
                        const Entry& entry) const noexcept;
};

// Simple 64-bit hash of a byte span (MurmurHash3-style mix).
[[nodiscard]] uint64_t dart_hash_bytes(ByteSpan data) noexcept;

} // namespace dart
} // namespace index_bench
