#pragma once
#include "extent/direct_meta_cache.h"
#include <unordered_set>
namespace index_bench::tree_extent {
// Post-join audit only. Never called from lookup/publish or timed operations.
// Sibling aliases count once by physical Extent address.
struct LiveMetaAudit {
  std::unordered_set<uint64_t> seen;
  uint64_t references = 0, extents = 0, mn_index_bytes = 0, cache_wire_bytes = 0;
  uint64_t cache_object_charge = 0, leaf_allocation_bytes = 0, base_payload_bytes = 0,
           group_count = 0, max_base_payload = 0, max_meta_bytes = 0;
  bool observe(r_addr a, const ExtentHeader &h, uint64_t hinted_read_bytes, uint64_t allocation) {
    ++references;
    require(hinted_read_bytes >= h.index_bytes && hinted_read_bytes <= allocation,
            "audit meta read bounds");
    if (!seen.insert(tree_group::addr_raw(a)).second)
      return false;
    ++extents;
    base_payload_bytes += h.base_bytes;
    group_count += h.group_count;
    max_base_payload = std::max<uint64_t>(max_base_payload, h.base_bytes);
    max_meta_bytes = std::max<uint64_t>(max_meta_bytes, h.index_bytes);
    mn_index_bytes += h.index_bytes;
    cache_wire_bytes += hinted_read_bytes;
    cache_object_charge += sizeof(TightMetaBlob) + hinted_read_bytes + 32;
    leaf_allocation_bytes += allocation;
    return true;
  }
  void print(std::ostream &out) const {
    out << "live_meta_audit references=" << references << " unique_extents=" << extents
        << " mn_index_bytes=" << mn_index_bytes << " full_cache_wire_bytes=" << cache_wire_bytes
        << " full_cache_object_charge=" << cache_object_charge
        << " leaf_allocation_bytes=" << leaf_allocation_bytes
        << " base_payload_bytes=" << base_payload_bytes << " group_count=" << group_count
        << " max_base_payload=" << max_base_payload << " max_meta_bytes=" << max_meta_bytes
        << " hash_index_extra=1 retained_handles_extra=1 scope=post_join_unique_extent\n";
  }
};
} // namespace index_bench::tree_extent
