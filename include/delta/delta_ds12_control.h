#pragma once
#include "storage/tree_group_wire.h"
#include "bi_delta_live.h"
namespace index_bench::tree_extent::ds12 {
// Extent wire v4 only. Top32 retain legacy state2/gen30; low32 are
// count10/tail22. Legacy/tree-group words keep their original tail32.
struct Control {
  static constexpr uint32_t kTailBits = 22, kCountBits = 10, kTailMask = (1U << 22) - 1,
                            kCountMask = (1U << 10) - 1;
  static constexpr uint64_t kFaaBoundaryMask = 0x8000000080200000ULL;
  static constexpr uint32_t kMaxSources = 512, kMinRecordBytes = 24, kMaxDeltaBytes = 4096;
  static uint64_t make(uint32_t g, tree_group::ExtentState s, uint32_t tail = 0,
                       uint32_t count = 0) {
    tree_group::require(tail <= kTailMask && count <= kCountMask, "DS control field range");
    return tree_group::Control::make(g, s, tail) | (uint64_t(count) << kTailBits);
  }
  static uint32_t tail(uint64_t w) { return uint32_t(w) & kTailMask; }
  static uint32_t count(uint64_t w) { return (w >> kTailBits) & kCountMask; }
  static uint64_t increment(uint32_t bytes) {
    tree_group::require(bytes >= kMinRecordBytes && bytes <= kMaxDeltaBytes && bytes % 8 == 0,
                        "DS reservation record range");
    return (1ULL << kTailBits) | bytes;
  }
  static uint64_t after(uint64_t w, uint32_t bytes) {
    increment(bytes);
    // Redirect is terminal. MFAA may wrap these dead low fields; high state/gen
    // stay isolated by kFaaBoundaryMask and every caller must reject Redirect.
    if (tree_group::Control::state(w) == tree_group::ExtentState::Redirect)
      return (w & ~uint64_t(0xffffffffULL)) | uint64_t((tail(w) + bytes) & kTailMask) |
             (uint64_t((count(w) + 1) & kCountMask) << kTailBits);
    tree_group::require(tail(w) <= kTailMask - bytes && count(w) < kCountMask,
                        "DS reservation field exhaustion");
    return (w & ~uint64_t(0xffffffffULL)) | uint64_t(tail(w) + bytes) |
           (uint64_t(count(w) + 1) << kTailBits);
  }
  static bool accepts(uint64_t w, uint32_t g, uint32_t bytes, uint32_t capacity) {
    return tree_group::Control::generation(w) == g &&
           tree_group::Control::state(w) == tree_group::ExtentState::Open && bytes &&
           tail(w) <= capacity && bytes <= capacity - tail(w) &&
           count(w) < capacity / kMinRecordBytes;
  }
  static bool first_overflow(uint64_t w, uint32_t g, uint32_t bytes, uint32_t capacity) {
    return tree_group::Control::generation(w) == g &&
           tree_group::Control::state(w) == tree_group::ExtentState::Open && tail(w) <= capacity &&
           bytes > capacity - tail(w);
  }
  static void validate_capacity(uint32_t capacity) {
    if (capacity == 8192 && art_ra::bi_delta::Capacity == 8192) {
      tree_group::require(
          uint64_t(capacity) + uint64_t(kMaxSources + 1) * art_ra::bi_delta::MaxSlot <= kTailMask &&
              capacity / kMinRecordBytes + kMaxSources <= kCountMask,
          "extended DS in-flight reserve bound");
      return;
    }
    tree_group::require(capacity >= kMinRecordBytes && capacity <= kMaxDeltaBytes &&
                            capacity % 8 == 0,
                        "DS Delta capacity");
    tree_group::require(uint64_t(capacity) + uint64_t(kMaxSources) * capacity <= kTailMask &&
                            capacity / kMinRecordBytes + kMaxSources <= kCountMask,
                        "DS worst-case in-flight reserve bound");
  }
};
} // namespace index_bench::tree_extent::ds12
