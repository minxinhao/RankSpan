#pragma once
#include "storage/tree_group_wire.h"
namespace index_bench::tree_extent {
// Exact 10-byte wire: label(1), address+low-length(8), high-length(1).
// The three arrays are separate; address words remain naturally CAS-aligned.
// 56-bit remote address / 64 => 50 bits; MN8 + length-low6 => 64 bits.
struct ArtChildSlot {
  static constexpr size_t WireBytes = 10;
  static bool supports(r_addr a, uint16_t bytes) {
    return a.p_addr % 64 == 0 && bytes >= 56 && bytes <= 8192 && bytes % 8 == 0;
  }
  static uint64_t word(r_addr a, uint16_t bytes) {
    require(supports(a, bytes), "ART child address alignment/read length");
    auto code = uint64_t(bytes / 8 - 1);
    return (uint64_t(a.p_addr >> 6) << 14) | (uint64_t(a.mem_id) << 6) | (code & 63);
  }
  static uint8_t tail(uint16_t bytes) {
    require(bytes >= 56 && bytes <= 8192 && bytes % 8 == 0, "ART child length encoding");
    return uint8_t((bytes / 8 - 1) >> 6);
  }
  static r_addr address(uint64_t word) { return r_addr((word >> 6) & 255, (word >> 14) << 6); }
  static uint16_t bytes(uint64_t word, uint8_t tail) {
    require(tail < 16, "ART child length tail");
    auto n = uint16_t((((uint16_t(tail) << 6) | (word & 63)) + 1) * 8);
    require(n >= 56 && n <= 8192, "ART child decoded length");
    return n;
  }
};
} // namespace index_bench::tree_extent
