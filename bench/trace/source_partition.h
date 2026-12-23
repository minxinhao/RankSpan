#pragma once
#include <cstdint>
#include <limits>
#include <stdexcept>

namespace dmindex::replay::compact {
// Pure cold-setup planner. Does not allocate, publish a root or touch RDMA.
// Existing trace streams use round-robin global source numbering.
class SourcePartition {
 public:
  SourcePartition(uint32_t cn_count, uint32_t cn_id,
                  uint32_t threads, uint32_t coros)
      : cn_id_(cn_id) {
    const uint64_t local = uint64_t(threads) * coros;
    const uint64_t global = local * cn_count;
    if (!cn_count || cn_id >= cn_count || !threads || !coros ||
        local > UINT32_MAX || global > UINT32_MAX)
      throw std::invalid_argument("invalid Compact source topology");
    local_ = uint32_t(local);
    global_ = uint32_t(global);
  }
  uint32_t local_sources() const noexcept { return local_; }
  uint32_t global_sources() const noexcept { return global_; }
  uint32_t global_id(uint32_t local_id) const {
    if (local_id >= local_) throw std::out_of_range("local source id");
    return cn_id_ * local_ + local_id;
  }
  uint64_t source_prefix(uint64_t operations, uint32_t local_id) const {
    const uint32_t id = global_id(local_id);
    return operations / global_ + uint64_t(id < operations % global_);
  }
  uint64_t cn_prefix(uint64_t operations) const noexcept {
    const uint64_t remainder = operations % global_;
    const uint64_t first = uint64_t(cn_id_) * local_;
    const uint64_t extra = remainder <= first ? 0 :
        (remainder - first >= local_ ? local_ : remainder - first);
    // Bounded by operations: no multiplying an unbounded operation count.
    return (operations / global_) * local_ + extra;
  }
 private:
  uint32_t cn_id_, local_, global_;
};

struct ArenaSlice { uint64_t begin, bytes; };
inline ArenaSlice plan_arena_slice(uint64_t mr_base, uint64_t mr_bytes,
                                  uint64_t reserved, uint64_t alignment,
                                  uint64_t slice_bytes, uint32_t global_sources,
                                  uint32_t global_id) {
  constexpr uint64_t max = std::numeric_limits<uint64_t>::max();
  if (!alignment || (alignment & (alignment - 1)) || !slice_bytes ||
      slice_bytes % alignment || !global_sources || global_id >= global_sources)
    throw std::invalid_argument("invalid Compact arena shape");
  if (mr_bytes > max - mr_base || reserved > mr_bytes ||
      reserved > max - mr_base || mr_base + reserved > max - (alignment - 1))
    throw std::overflow_error("Compact MR/alignment overflow");
  const uint64_t first = (mr_base + reserved + alignment - 1) & ~(alignment - 1);
  if (first < mr_base || first - mr_base > mr_bytes ||
      slice_bytes > (mr_bytes - (first - mr_base)) / global_sources)
    throw std::out_of_range("global Compact arenas exceed MR");
  return {first + uint64_t(global_id) * slice_bytes, slice_bytes};
}
}  // namespace dmindex::replay::compact
