#pragma once

#include <algorithm>
#include <cstdint>
#include <span>

namespace index_bench {
namespace dart {

namespace dart_routing_detail {

inline uint64_t escaped_len(std::span<const uint8_t> key) {
  uint64_t encoded_len = 0;
  for (uint8_t byte : key) {
    encoded_len += byte <= 1 ? 2 : 1;
  }
  return encoded_len;
}

inline uint8_t escaped_byte(std::span<const uint8_t> key,
                            uint64_t encoded_offset) {
  uint64_t offset = 0;
  for (uint8_t byte : key) {
    if (byte <= 1) {
      if (offset == encoded_offset) return 1;
      ++offset;
      if (offset == encoded_offset) return static_cast<uint8_t>(byte + 1);
      ++offset;
      continue;
    }

    if (offset == encoded_offset) return byte;
    ++offset;
  }
  return 0;
}

inline uint32_t escaped_lcp(std::span<const uint8_t> lhs,
                            std::span<const uint8_t> rhs,
                            uint32_t start_offset) {
  const uint64_t max_depth = std::max(escaped_len(lhs), escaped_len(rhs)) + 1;
  uint32_t matched = 0;
  while (static_cast<uint64_t>(start_offset) + matched <= max_depth &&
         escaped_byte(lhs, static_cast<uint64_t>(start_offset) + matched) ==
             escaped_byte(rhs,
                          static_cast<uint64_t>(start_offset) + matched)) {
    ++matched;
  }
  return matched;
}

} // namespace dart_routing_detail

// DART stores ART child partials in an 8-bit alphabet.  Keep leaf records in
// raw key bytes, but escape bytes used for internal routing so the terminal
// marker cannot collide with a real NUL byte in a longer key:
//   terminal -> 0, raw 0 -> 1,1, raw 1 -> 1,2, raw 2..255 -> itself.
// Use this single alphabet for every key length.  A length-based raw-key fast
// path would make an 8B key and a longer key use incompatible encodings, which
// breaks prefix/LCP routing when both lengths coexist in the same tree.
inline uint64_t dart_routing_key_len(std::span<const uint8_t> key) {
  return dart_routing_detail::escaped_len(key);
}

inline uint8_t dart_routing_key_byte(std::span<const uint8_t> key,
                                     uint64_t encoded_offset) {
  return dart_routing_detail::escaped_byte(key, encoded_offset);
}

// Verify the complete consumed routing prefix, not only an Express tag.
inline bool dart_routing_prefix_equal(std::span<const uint8_t> lhs,
                                      std::span<const uint8_t> rhs,
                                      uint32_t depth) {
  for (uint32_t d = 0; d < depth; ++d)
    if (dart_routing_key_byte(lhs,d) != dart_routing_key_byte(rhs,d))
      return false;
  return true;
}

inline uint32_t dart_routing_key_lcp(std::span<const uint8_t> lhs,
                                     std::span<const uint8_t> rhs,
                                     uint32_t start_offset) {
  return dart_routing_detail::escaped_lcp(lhs, rhs, start_offset);
}

} // namespace dart
} // namespace index_bench
