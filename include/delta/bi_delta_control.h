#pragma once

#include "bi_delta_live.h"
#include "delta_ds12_control.h"

namespace index_bench::art_ra::bi_delta {

struct LegacyControl : tree_group::Control {
  inline static const uint32_t kMaxGeneration =
      enabled() ? GenerationMask : tree_group::Control::kMaxGeneration;

  static uint32_t generation(uint64_t word) {
    return enabled() ? bi_delta::generation(word) : tree_group::Control::generation(word);
  }

  static uint64_t make(uint32_t gen, tree_group::ExtentState state, uint32_t tail = 0) {
    if (!enabled())
      return tree_group::Control::make(gen, state, tail);
    tree_group::require(gen && gen <= GenerationMask && tail % 8 == 0 && tail <= TotalMask * 8,
                        "Bi-Delta generation/control boundary");
    return bi_delta::make(gen, unsigned(state), tail);
  }
};

struct PackedControl : tree_extent::ds12::Control {
  static uint32_t tail(uint64_t word) {
    return enabled() ? bi_delta::tail(word) : tree_extent::ds12::Control::tail(word);
  }
  static uint32_t count(uint64_t word) {
    return enabled() ? bi_delta::count(word) : tree_extent::ds12::Control::count(word);
  }
  static uint64_t make(uint32_t gen, tree_group::ExtentState state, uint32_t bytes = 0,
                       uint32_t slots = 0) {
    tree_group::require(!enabled() || (!bytes && !slots),
                        "Bi-Delta constructed image must start empty");
    return enabled() ? LegacyControl::make(gen, state)
                     : tree_extent::ds12::Control::make(gen, state, bytes, slots);
  }
};

} // namespace index_bench::art_ra::bi_delta
