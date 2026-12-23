#pragma once

#include "bi_delta_live.h"
#include "marked_ds_length.h"

#include <array>
#include <cstring>

namespace index_bench::art_ra::bi_delta {

inline uint32_t replica_generation(uint64_t word) {
  return enabled() ? generation(word) : (word >> 32) & ((1u << 30) - 1);
}
inline uint32_t replica_tail(uint64_t word) {
  return enabled() ? tail(word) : word & ((1u << 22) - 1);
}
inline uint32_t replica_count(uint64_t word) {
  return enabled() ? count(word) : (word >> 22) & 1023u;
}
inline uint64_t identity_mask() { return enabled() ? UpperMask : 0xffffffff00000000ULL; }

inline bool replica_published(uint16_t tag) {
  return side_tagged() ? marked_side_published(tag) : bool(tag & 0x8000u);
}
inline unsigned replica_slot_bytes(uint16_t tag, bool marked) {
  if (side_tagged())
    return marked ? marked_side_slot_bytes(tag) : 0;
  return marked ? decode_marked_ds_len((tag >> 9) & 31u) : ((tag >> 9) & 63u) * 8;
}
inline bool replica_goes_right(uint16_t tag) {
  return side_tagged() ? marked_side_right(tag) : (tag & 511u) >= split_code(0);
}

struct PublishedCut {
  unsigned bytes = 0, left_bytes = 0, records = 0;
  unsigned right_bytes() const { return bytes - left_bytes; }
};

inline bool cut_fits_control(const PublishedCut &cut, uint64_t word) {
  const unsigned bytes = tail(word), lhs = left(word);
  return lhs <= bytes && cut.left_bytes <= lhs && cut.right_bytes() <= bytes - lhs &&
         cut.records <= count(word);
}

// A cut ends at the first unpublished descriptor. Every slot before it has
// immutable body bytes and an immutable side under the current Base generation.
inline PublishedCut published_cut(const uint8_t *descriptors, unsigned slots, unsigned limit) {
  PublishedCut cut;
  for (; cut.records < slots; ++cut.records) {
    uint16_t tag;
    std::memcpy(&tag, descriptors + 2 * cut.records, sizeof(tag));
    const unsigned bytes = replica_slot_bytes(tag, true);
    if (!replica_published(tag) || bytes < 24 || cut.bytes > limit || bytes > limit - cut.bytes)
      break;
    cut.bytes += bytes;
    if (!replica_goes_right(tag))
      cut.left_bytes += bytes;
  }
  return cut;
}

// DMA packs the left interval followed by the physically ascending right
// interval. Restore global slot order before the existing stable bucket sort.
inline bool restore_slot_order(uint8_t *body, const uint8_t *descriptors, const PublishedCut &cut) {
  if (cut.bytes > 4096 || cut.left_bytes > cut.bytes)
    return false;
  std::array<uint8_t, 4096> ordered;
  unsigned left_pos = 0, right_pos = cut.bytes, written = 0;
  for (unsigned i = 0; i < cut.records; ++i) {
    uint16_t tag;
    std::memcpy(&tag, descriptors + 2 * i, sizeof(tag));
    const unsigned bytes = replica_slot_bytes(tag, true);
    if (!replica_published(tag) || bytes < 24 || bytes > cut.bytes - written)
      return false;
    unsigned at;
    if (!replica_goes_right(tag)) {
      if (left_pos > cut.left_bytes || bytes > cut.left_bytes - left_pos)
        return false;
      at = left_pos;
      left_pos += bytes;
    } else {
      if (right_pos < cut.left_bytes || bytes > right_pos - cut.left_bytes)
        return false;
      right_pos -= bytes;
      at = right_pos;
    }
    std::memcpy(ordered.data() + written, body + at, bytes);
    written += bytes;
  }
  if (written != cut.bytes || left_pos != cut.left_bytes || right_pos != cut.left_bytes)
    return false;
  std::memcpy(body, ordered.data(), cut.bytes);
  return true;
}

} // namespace index_bench::art_ra::bi_delta
