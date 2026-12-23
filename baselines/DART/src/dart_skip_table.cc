#include "dart/dart_skip_table.h"

#include "routing/dart_routing_key.h"

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>

namespace index_bench {
namespace dart {

namespace {

uint64_t routing_prefix_hash(ByteSpan key, uint32_t depth) noexcept {
  const uint32_t prefix_len = static_cast<uint32_t>(
      std::min<uint64_t>(
          std::min<uint64_t>(depth, dart_routing_key_len(key)), 255));
  std::array<uint8_t, 256> stack_buf{};
  for (uint32_t i = 0; i < prefix_len; ++i) {
    stack_buf[i] = dart_routing_key_byte(key, i);
  }
  return dart_hash_bytes(ByteSpan(stack_buf.data(), prefix_len));
}

bool is_express_depth(uint32_t depth) noexcept {
  return depth != 0 && ((depth + 1) & depth) == 0;
}

} // namespace

DartSkipTable::DartSkipTable(DartRdmaCtx* ctx, uint64_t table_fptr,
                             uint32_t num_buckets)
    : ctx_(ctx), table_fptr_(table_fptr), num_buckets_(num_buckets) {}

void DartSkipTable::set_hot_cache_capacity_bytes(uint64_t bytes) {
  const uint64_t slot_count = bytes / sizeof(HotCacheSlot);
  hot_cache_.assign(static_cast<size_t>(slot_count), HotCacheSlot{});
}

void DartSkipTable::clear_local_cache() noexcept {
  for (auto& slot : hot_cache_) {
    slot = HotCacheSlot{};
  }
}

uint64_t DartSkipTable::hot_cache_capacity_bytes() const noexcept {
  return static_cast<uint64_t>(hot_cache_.size()) * sizeof(HotCacheSlot);
}

uint64_t DartSkipTable::hot_cache_used_bytes() const noexcept {
  uint64_t valid = 0;
  for (const auto& slot : hot_cache_) valid += slot.valid ? 1 : 0;
  return valid * sizeof(HotCacheSlot);
}

uint32_t DartSkipTable::bucket_size() const noexcept {
  return kSlotsPerBucket * 16; // 16 bytes per slot: 8-byte hash + 8-byte Node_Meta
}

uint32_t DartSkipTable::bucket_index(uint64_t key_hash,
                                     uint32_t num_buckets) noexcept {
  return static_cast<uint32_t>(key_hash % static_cast<uint64_t>(num_buckets));
}

uint64_t DartSkipTable::slot_fptr(uint32_t bucket,
                                  uint32_t slot_index) const noexcept {
  return table_fptr_ + static_cast<uint64_t>(bucket) * bucket_size() +
         static_cast<uint64_t>(slot_index) * 16ULL;
}

// Pack an Entry into the 8-byte Node_Meta layout: type(8) | pos(8) | fptr(48).
static uint64_t pack_node_meta(DartNodeType type, uint64_t fptr, uint8_t depth) {
  uint64_t packed = 0;
  packed |= (static_cast<uint64_t>(type) & 0xFFULL);
  packed |= (static_cast<uint64_t>(depth) & 0xFFULL) << 8;
  // fptr is stored as a 48-bit remote address (full address, not >> 6).
  packed |= (fptr & 0xFFFFFFFFFFFFULL) << 16;
  return packed;
}

static void unpack_node_meta(uint64_t packed, DartSkipTable::Entry& out) {
  out.node_type = static_cast<DartNodeType>(packed & 0xFFULL);
  out.depth = static_cast<uint8_t>((packed >> 8) & 0xFFULL);
  // Sign-extend the 48-bit fptr to 64 bits to match original signed48to64.
  uint64_t f = (packed >> 16) & 0xFFFFFFFFFFFFULL;
  out.node_fptr = (f & 0x800000000000ULL) ? (f | 0xFFFF000000000000ULL) : f;
}

task<bool> DartSkipTable::lookup(uint64_t key_hash, Entry& out,
                                 void* local_buf) const {
  const uint32_t bidx = bucket_index(key_hash, num_buckets_);
  const uint64_t bucket_fptr =
      table_fptr_ + static_cast<uint64_t>(bidx) * bucket_size();

  // Read the whole bucket into the caller-provided registered buffer.
  co_await ctx_->read(bucket_fptr, local_buf, bucket_size());

  auto* buf = static_cast<uint8_t*>(local_buf);
  for (uint32_t i = 0; i < kSlotsPerBucket; ++i) {
    const uint8_t* slot = buf + i * 16;
    uint64_t stored_hash = 0;
    std::memcpy(&stored_hash, slot, sizeof(stored_hash));
    if (stored_hash != key_hash) continue;

    uint64_t packed = 0;
    std::memcpy(&packed, slot + 8, sizeof(packed));
    unpack_node_meta(packed, out);
    co_return true;
  }
  co_return false;
}

task<bool> DartSkipTable::lookup_best_prefix(ByteSpan key, Entry& out,
                                             void* local_buf) const {
  const uint32_t max_depth = static_cast<uint32_t>(
      std::min<uint64_t>(dart_routing_key_len(key),
                         std::numeric_limits<uint8_t>::max()));
  co_return co_await lookup_best_prefix(key, max_depth, out, local_buf);
}

task<bool> DartSkipTable::lookup_best_prefix(ByteSpan key, uint32_t max_depth,
                                             Entry& out,
                                             void* local_buf) const {
  const uint32_t key_depth = static_cast<uint32_t>(
      std::min<uint64_t>(dart_routing_key_len(key),
                         std::numeric_limits<uint8_t>::max()));
  const uint32_t probe_depth = std::min(max_depth, key_depth);

  auto parse_bucket = [&](const uint8_t* buf, uint64_t prefix_hash,
                          Entry& entry) {
    for (uint32_t i = 0; i < kSlotsPerBucket; ++i) {
      const uint8_t* slot = buf + i * 16;
      uint64_t stored_hash = 0;
      std::memcpy(&stored_hash, slot, sizeof(stored_hash));
      if (stored_hash != prefix_hash) continue;

      uint64_t packed = 0;
      std::memcpy(&packed, slot + 8, sizeof(packed));
      unpack_node_meta(packed, entry);
      return true;
    }
    return false;
  };

  // Baseline path: preserve the original early-hit behavior.  Every missing
  // express depth costs one RTT, but a hit avoids all shorter probes.
  if (!doorbell_lookup_) {
    for (uint32_t d = probe_depth; d > 0; --d) {
      if (!is_express_depth(d)) continue;
      const uint64_t prefix_hash = routing_prefix_hash(key, d);
      Entry cached;
      if (lookup_hot_cache(prefix_hash, static_cast<uint8_t>(d), cached)) {
        out = cached;
        co_return true;
      }
      const uint32_t bidx = bucket_index(prefix_hash, num_buckets_);
      const uint64_t bucket_fptr =
          table_fptr_ + static_cast<uint64_t>(bidx) * bucket_size();

      co_await ctx_->read(bucket_fptr, local_buf, bucket_size());
      Entry entry;
      if (parse_bucket(static_cast<const uint8_t*>(local_buf), prefix_hash,
                       entry)) {
        update_hot_cache(prefix_hash, static_cast<uint8_t>(d), entry);
        out = entry;
        co_return true;
      }
    }
    co_return false;
  }

  struct PrefixProbe {
    uint32_t depth = 0;
    uint64_t prefix_hash = 0;
    uint64_t bucket_fptr = 0;
  };
  std::vector<PrefixProbe> probes;
  probes.reserve(8);
  Entry cached_fallback;
  bool has_cached_fallback = false;

  // A cached result at depth d is authoritative only after every longer depth
  // has missed.  Batch exactly those longer remote probes, then use the cached
  // entry if none of them matches.
  for (uint32_t d = probe_depth; d > 0; --d) {
    if (!is_express_depth(d)) continue;
    const uint64_t prefix_hash = routing_prefix_hash(key, d);
    Entry cached;
    if (lookup_hot_cache(prefix_hash, static_cast<uint8_t>(d), cached)) {
      cached_fallback = cached;
      has_cached_fallback = true;
      break;
    }
    const uint32_t bidx = bucket_index(prefix_hash, num_buckets_);
    const uint64_t bucket_fptr =
        table_fptr_ + static_cast<uint64_t>(bidx) * bucket_size();
    probes.push_back(PrefixProbe{d, prefix_hash, bucket_fptr});
  }

  // DART's original RACE lookup speculates on two prefix buckets.  Batching
  // every possible 1/3/7/15/... depth removes early termination and can turn
  // one useful read into five WQEs.  Doorbell only the two deepest uncached
  // candidates; continue sequentially if both miss.
  constexpr size_t kDoorbellProbeWidth = 2;
  const size_t batched_probes =
      std::min(probes.size(), kDoorbellProbeWidth);
  auto* base = static_cast<uint8_t*>(local_buf);
  std::vector<DartRemoteRead> reads;
  reads.reserve(batched_probes);
  for (size_t i = 0; i < batched_probes; ++i) {
    reads.push_back(DartRemoteRead{probes[i].bucket_fptr,
                                   base + i * bucket_size(), bucket_size()});
  }
  if (reads.size() == 1) {
    co_await ctx_->read(reads[0].fptr, reads[0].local, reads[0].len);
  } else if (!reads.empty()) {
    co_await ctx_->read_batch(reads);
  }

  for (size_t i = 0; i < batched_probes; ++i) {
    Entry entry;
    if (parse_bucket(base + i * bucket_size(), probes[i].prefix_hash,
                     entry)) {
      update_hot_cache(probes[i].prefix_hash,
                       static_cast<uint8_t>(probes[i].depth), entry);
      out = entry;
      co_return true;
    }
  }
  for (size_t i = batched_probes; i < probes.size(); ++i) {
    co_await ctx_->read(probes[i].bucket_fptr, base, bucket_size());
    Entry entry;
    if (parse_bucket(base, probes[i].prefix_hash, entry)) {
      update_hot_cache(probes[i].prefix_hash,
                       static_cast<uint8_t>(probes[i].depth), entry);
      out = entry;
      co_return true;
    }
  }
  if (has_cached_fallback) {
    out = cached_fallback;
    co_return true;
  }
  co_return false;
}

task<bool> DartSkipTable::insert(uint64_t key_hash, DartNodeType node_type,
                                 uint64_t node_fptr, uint8_t prefix_depth,
                                 uint8_t node_depth, void* local_buf) {
  const uint32_t bidx = bucket_index(key_hash, num_buckets_);
  const uint64_t bucket_fptr =
      table_fptr_ + static_cast<uint64_t>(bidx) * bucket_size();

  co_await ctx_->read(bucket_fptr, local_buf, bucket_size());

  // Find an empty slot or an existing entry for this key_hash.
  int32_t target_slot = -1;
  int32_t empty_slot = -1;
  auto* buf = static_cast<uint8_t*>(local_buf);
  for (uint32_t i = 0; i < kSlotsPerBucket; ++i) {
    const uint8_t* slot = buf + i * 16;
    uint64_t stored_hash = 0;
    std::memcpy(&stored_hash, slot, sizeof(stored_hash));
    if (stored_hash == key_hash) {
      target_slot = static_cast<int32_t>(i);
      break;
    }
    if (stored_hash == 0 && empty_slot < 0) {
      empty_slot = static_cast<int32_t>(i);
    }
  }

  if (target_slot < 0) {
    if (empty_slot < 0) {
      // Bucket full: do not silently overwrite.  Caller will retry or skip.
      co_return false;
    }
    target_slot = empty_slot;
  }

  uint64_t expected_meta = 0;
  if (target_slot != empty_slot) {
    std::memcpy(&expected_meta, buf + target_slot * 16 + 8,
                sizeof(expected_meta));
  }

  // Build new slot data directly in the registered local buffer.  The bucket
  // contents are no longer needed once we have decided on the target slot.
  uint64_t packed = pack_node_meta(node_type, node_fptr, node_depth);
  std::memset(local_buf, 0, 16);
  std::memcpy(local_buf, &key_hash, sizeof(key_hash));
  std::memcpy(static_cast<uint8_t*>(local_buf) + 8, &packed, sizeof(packed));

  const uint64_t target_fptr = slot_fptr(bidx, static_cast<uint32_t>(target_slot));

  if (target_slot == empty_slot) {
    // Inserting into an empty slot: claim the hash field with CAS, then
    // write the Node_Meta payload after the hash.
    uint64_t old_hash = 0;
    bool ok = co_await ctx_->cas(target_fptr, old_hash, key_hash);
    if (!ok) co_return false;
    co_await ctx_->write(target_fptr + 8,
                         static_cast<uint8_t*>(local_buf) + 8, 8);
    Entry entry{node_type, node_fptr, node_depth};
    update_hot_cache(key_hash, prefix_depth, entry);
    co_return true;
  }

  // The hash/prefix identity is unchanged.  Publish only Node_Meta with CAS so
  // concurrent grow/split maintenance cannot tear a 16-byte slot or overwrite
  // a newer express-node pointer.
  const bool replaced =
      co_await ctx_->cas(target_fptr + 8, expected_meta, packed);
  if (!replaced) co_return false;
  Entry entry{node_type, node_fptr, node_depth};
  update_hot_cache(key_hash, prefix_depth, entry);
  co_return true;
}

task<> DartSkipTable::update_node_fptr(uint64_t old_fptr, uint64_t new_fptr,
                                       DartNodeType new_type,
                                       void* local_buf) {
  const uint64_t total_size =
      static_cast<uint64_t>(num_buckets_) * bucket_size();
  auto* buf = static_cast<uint8_t*>(local_buf);

  if (old_fptr == 0 || new_fptr == 0 || new_type == DartNodeType::None) {
    clear_local_cache();
    std::memset(buf, 0, total_size);
    co_await ctx_->write(table_fptr_, buf, static_cast<uint32_t>(total_size));
    co_return;
  }

  co_await ctx_->read(table_fptr_, buf, static_cast<uint32_t>(total_size));

  bool changed = false;
  for (uint64_t off = 0; off < total_size; off += 16) {
    uint8_t* slot = buf + off;
    uint64_t stored_hash = 0;
    std::memcpy(&stored_hash, slot, sizeof(stored_hash));
    if (stored_hash == 0) continue;

    uint64_t packed = 0;
    std::memcpy(&packed, slot + 8, sizeof(packed));
    Entry entry;
    unpack_node_meta(packed, entry);
    if (entry.node_fptr != old_fptr) continue;

    const uint64_t updated =
        pack_node_meta(new_type, new_fptr, entry.depth);
    std::memcpy(slot + 8, &updated, sizeof(updated));
    changed = true;
  }

  if (changed) {
    clear_local_cache();
    co_await ctx_->write(table_fptr_, buf, static_cast<uint32_t>(total_size));
  }
}

uint32_t DartSkipTable::hot_cache_index(uint64_t key_hash,
                                        uint8_t depth) const noexcept {
  const uint64_t mixed = key_hash ^ (static_cast<uint64_t>(depth) << 56);
  return static_cast<uint32_t>(mixed % hot_cache_.size());
}

bool DartSkipTable::lookup_hot_cache(uint64_t key_hash, uint8_t depth,
                                     Entry& out) const noexcept {
  if (hot_cache_.empty()) return false;
  const auto& slot = hot_cache_[hot_cache_index(key_hash, depth)];
  if (!slot.valid || slot.key_hash != key_hash || slot.depth != depth) {
    return false;
  }
  out = slot.entry;
  return true;
}

void DartSkipTable::update_hot_cache(uint64_t key_hash, uint8_t prefix_depth,
                                     const Entry& entry) const noexcept {
  if (hot_cache_.empty()) return;
  auto& slot = hot_cache_[hot_cache_index(key_hash, prefix_depth)];
  slot.valid = true;
  slot.key_hash = key_hash;
  slot.depth = prefix_depth;
  slot.entry = entry;
}

uint64_t dart_hash_bytes(ByteSpan data) noexcept {
  // FNV-1a 64-bit hash.
  uint64_t hash = 0xcbf29ce484222325ULL;
  for (uint8_t b : data) {
    hash ^= static_cast<uint64_t>(b);
    hash *= 0x100000001b3ULL;
  }
  // Final mix to reduce correlation.
  hash ^= hash >> 33;
  hash *= 0xff51afd7ed558ccdULL;
  hash ^= hash >> 33;
  hash *= 0xc4ceb9fe1a85ec53ULL;
  hash ^= hash >> 33;
  return hash;
}

} // namespace dart
} // namespace index_bench
