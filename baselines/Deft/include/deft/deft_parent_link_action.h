#pragma once

#include "deft/deft_types.h"

#include <cstddef>
#include <cstdint>

namespace index_bench::deft {

enum class DeftParentLinkAction : uint8_t {
  PublishRight,
  CompletePublishedRight,
  RepairMissingLeft,
};

enum class DeftPairedRootAction : uint8_t {
  CompleteStableProof,
  RetryRootAdvanced,
  HardFailure,
};

[[nodiscard]] constexpr size_t deft_parent_ownership_pages_in_region(
    uint64_t remote_bytes, uint64_t page_bytes) noexcept {
  return page_bytes == 0
             ? 0
             : static_cast<size_t>(remote_bytes / page_bytes);
}

// Missing ownership of the left split output always takes precedence over an
// already visible right child. Treating that combination as a completed
// publication is a no-progress return: the next structural put rediscovers
// the same missing parent ownership indefinitely.
[[nodiscard]] constexpr DeftParentLinkAction deft_parent_link_action(
    bool left_slot_present, bool right_child_already_published) noexcept {
  if (!left_slot_present) {
    return DeftParentLinkAction::RepairMissingLeft;
  }
  return right_child_already_published
             ? DeftParentLinkAction::CompletePublishedRight
             : DeftParentLinkAction::PublishRight;
}

[[nodiscard]] constexpr bool deft_authoritative_pointer_current(
    DeftAddr observed, DeftAddr current) noexcept {
  return deft_addr_child_ptr(observed) == deft_addr_child_ptr(current);
}

[[nodiscard]] constexpr bool deft_read_only_monotonic_completion(
    size_t left_owner_count, size_t right_owner_count,
    bool physical_and_fences_valid, bool enumeration_complete) noexcept {
  return left_owner_count == 1 && right_owner_count == 1 &&
         physical_and_fences_valid && enumeration_complete;
}

// Despite the historical name, deft_addr_offset() clears only Deft's low tag
// bits and preserves the high memory-node id.  This is the full physical page
// identity {MN, offset}; deft_addr_remote_offset() is the helper that drops MN.
[[nodiscard]] constexpr DeftAddr deft_physical_page_identity(
    DeftAddr addr) noexcept {
  return deft_addr_offset(addr);
}

[[nodiscard]] constexpr DeftPairedRootAction deft_paired_root_action(
    DeftAddr root_before, DeftAddr root_after,
    bool ownership_proof_valid) noexcept {
  if (deft_physical_page_identity(root_before) ==
      deft_physical_page_identity(root_after)) {
    return root_before == root_after && ownership_proof_valid
               ? DeftPairedRootAction::CompleteStableProof
               : DeftPairedRootAction::HardFailure;
  }
  return DeftPairedRootAction::RetryRootAdvanced;
}

}  // namespace index_bench::deft
