#pragma once

#include <cstdint>
#include <cstddef>
#include <limits>
#include <string_view>

namespace index_bench::deft {

// Compile-time constants mirrored from Deft paper / original code.
constexpr uint32_t kInternalCardinality = 60;
constexpr uint32_t kMaxInternalGroup    = 4;
constexpr uint32_t kGroupCardinality    = 15;   // 60 / 4
constexpr uint32_t kLeafCardinality     = 60;
constexpr uint32_t kAssociativity       = 4;
constexpr uint32_t kNumBucket           = 10;
constexpr uint32_t kNumGroup            = 5;    // 10 buckets / 2
constexpr uint32_t kPageSize            = 1024; // default page size
constexpr uint32_t kHeaderSize          = 64;
// kReadBucketSize is defined in deft_node.h after LeafEntry is known.
static_assert((kPageSize & (kPageSize - 1)) == 0,
              "Deft page size must be a power of two");
static_assert(kPageSize >= 1024,
              "DeftAddr tags require at least 10 page-aligned low bits");

using DeftAddr    = uint64_t;
using DeftKvPtr   = uint64_t;
using DeftKeyPtr  = uint64_t;

constexpr DeftAddr kNullAddr    = 0;
constexpr DeftAddr kDeftAddrClVerMask = 0xfULL;
constexpr DeftAddr kDeftAddrNodeVersionMask = 0xf0ULL;
constexpr DeftAddr kDeftAddrReadGranMask = 0x300ULL;
constexpr DeftAddr kDeftAddrChildTagMask =
    kDeftAddrNodeVersionMask | kDeftAddrReadGranMask;
constexpr DeftAddr kDeftAddrTagMask = kPageSize - 1ULL;
constexpr DeftAddr kDeftAddrOffsetMask = ~kDeftAddrTagMask;
// Page pointers keep Deft's original low tag bits and use the high three bits
// for the memory-node id:
//
//   [ MN id:3 ][ offset within that MN:51 ][ Deft tags:10 ]
//
// The 51-bit byte offset is far beyond the registered-memory sizes used by
// the benchmark. Keeping mem_id in the pointer lets child/sibling/cache
// pointers remain a single 64-bit CAS word while RDMA operations can select
// the correct connection.
constexpr uint8_t kDeftAddrMemIdBits = 3;
constexpr uint8_t kDeftAddrMemIdShift = 64 - kDeftAddrMemIdBits;
constexpr DeftAddr kDeftAddrMemIdValueMask =
    (1ULL << kDeftAddrMemIdBits) - 1ULL;
constexpr DeftAddr kDeftAddrMemIdMask =
    kDeftAddrMemIdValueMask << kDeftAddrMemIdShift;
constexpr DeftAddr kDeftAddrRemoteOffsetMask =
    ~(kDeftAddrMemIdMask | kDeftAddrTagMask);
constexpr DeftAddr kDeftRdmaOffsetMask = ~kDeftAddrMemIdMask;
constexpr uint8_t kDeftAddrNodeVersionShift = 4;
constexpr uint8_t kDeftAddrReadGranShift = 8;
constexpr DeftKvPtr kNullKvPtr  = std::numeric_limits<DeftKvPtr>::max();
constexpr DeftKeyPtr kNullKeyPtr = std::numeric_limits<DeftKeyPtr>::max();

inline DeftAddr deft_addr_offset(DeftAddr addr) noexcept {
  return addr & kDeftAddrOffsetMask;
}

inline uint8_t deft_addr_mem_id(DeftAddr addr) noexcept {
  return static_cast<uint8_t>((addr >> kDeftAddrMemIdShift) &
                              kDeftAddrMemIdValueMask);
}

inline uint64_t deft_addr_remote_offset(DeftAddr addr) noexcept {
  return addr & kDeftAddrRemoteOffsetMask;
}

inline DeftAddr deft_addr_make(uint8_t mem_id,
                               uint64_t remote_offset) noexcept {
  return (static_cast<DeftAddr>(mem_id & kDeftAddrMemIdValueMask)
          << kDeftAddrMemIdShift) |
         (remote_offset & kDeftRdmaOffsetMask);
}

// RDMA operation addresses have no low tag bits. Unlike
// deft_addr_remote_offset(), this helper preserves byte offsets within a page
// for record payloads, entry fields and hashed lock slots.
inline uint64_t deft_raddr_remote_offset(uint64_t addr) noexcept {
  return addr & kDeftRdmaOffsetMask;
}

inline bool deft_addr_is_null(DeftAddr addr) noexcept {
  return deft_addr_offset(addr) == kNullAddr;
}

inline uint8_t deft_addr_cl_ver(DeftAddr addr) noexcept {
  return static_cast<uint8_t>(addr & kDeftAddrClVerMask);
}

inline DeftAddr deft_addr_with_cl_ver(DeftAddr addr,
                                      uint8_t version) noexcept {
  return (addr & ~kDeftAddrClVerMask) |
         (static_cast<DeftAddr>(version) & kDeftAddrClVerMask);
}

inline DeftAddr deft_addr_child_ptr(DeftAddr addr) noexcept {
  return deft_addr_offset(addr) | (addr & kDeftAddrChildTagMask);
}

inline uint8_t deft_addr_node_version(DeftAddr addr) noexcept {
  return static_cast<uint8_t>((addr & kDeftAddrNodeVersionMask) >>
                              kDeftAddrNodeVersionShift);
}

inline uint8_t deft_addr_read_gran_tag(DeftAddr addr) noexcept {
  return static_cast<uint8_t>((addr & kDeftAddrReadGranMask) >>
                              kDeftAddrReadGranShift);
}

inline DeftAddr deft_addr_with_child_tags(DeftAddr addr,
                                          uint8_t node_version,
                                          uint8_t read_gran_tag) noexcept {
  return deft_addr_offset(addr) |
         ((static_cast<DeftAddr>(node_version) & 0xfULL)
          << kDeftAddrNodeVersionShift) |
         ((static_cast<DeftAddr>(read_gran_tag) & 0x3ULL)
          << kDeftAddrReadGranShift);
}

inline DeftAddr deft_addr_replace_child_ptr(DeftAddr old_addr,
                                            DeftAddr child_addr) noexcept {
  return deft_addr_child_ptr(child_addr) |
         (old_addr & kDeftAddrClVerMask);
}

// Options configurable at runtime.
struct DeftOptions {
  bool use_onchip_lock = true;
  bool enable_cache    = false;
  uint32_t cache_size_mb = 64;
  uint32_t num_coros   = 64;
  uint32_t num_threads = 1;
  // Coroutines on one worker share a QP with a 64-WQE SQ. Reserve four WQEs
  // for page/lock operations and divide the rest before issuing a doorbell
  // chain of record reads.
  uint32_t record_batch_max_reads = 60;
  // Diagnostic fallback only.  The normal Deft path follows the original
  // fine-grained SMO design: leaf/internal pages are protected by per-page SX
  // locks, and right-link followers repair the missing parent separator before
  // they are allowed to split that leaf again.
  bool serialize_smo = false;
  // Original Deft-style fast path: non-structural leaf updates/inserts use a
  // shared page lock plus entry-level CAS/install state.  Splits upgrade to X.
  // Disable only for diagnostics when bisecting concurrency bugs.
  bool leaf_fast_write_shared_lock = true;
  // Diagnostic/performance-only mode.  AddressOnly write descents may use the
  // lock-free partial internal-node hint path, which is fast but can miss keys
  // during concurrent SMO if the parent/right-link repair protocol is racing.
  bool unsafe_write_partial_search = false;
  // Diagnostic/performance-only mode.  Write operations may consume IndexCache
  // hits for no-split update/insert fast paths.  Cache-derived split remains
  // disabled; stale hits can still miss keys under concurrent SMO.
  bool unsafe_write_cache_fast_path = false;
  // Deprecated compatibility flag. DeftByteTree is now the formal default;
  // set legacy_fixed_tree to reproduce the historical fixed-u64 path.
  bool native_byte_keys = false;
  // Keep the historical fixed-u64 DeftTree only for legacy reproduction.
  // Formal comparisons use DeftByteTree for both fixed and variable KV so the
  // traversal, cache, latch and SMO protocols stay identical.
  bool legacy_fixed_tree = false;
  // DeftByteTree leaf codec for an exact 8B key/value pair:
  //   [normalized inline value:8B][verbatim key bytes:8B].
  // Internal separators and leaf fences remain immutable key-record pointers.
  bool inline_fixed_kv = false;
  // Keep bucket routing unchanged, but optionally bypass the complete 64-bit
  // hash equality check inside the selected bucket pair. This is an ablation
  // of candidate filtering, not a different page layout.
  bool leaf_hash_filter = true;
};

} // namespace index_bench::deft
