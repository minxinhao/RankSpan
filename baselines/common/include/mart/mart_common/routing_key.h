#pragma once

#include "mart_common/varlen_kv.h"

#include <algorithm>
#include <cstdint>

namespace mart {

inline uint64_t escaped_routing_key_len(Key key) {
  uint64_t encoded_len = 0;
  for (uint64_t i = 0; i < key.len; ++i) {
    const auto byte = static_cast<uint8_t>(key.data[i]);
    encoded_len += byte <= 1 ? 2 : 1;
  }
  return encoded_len;
}

inline uint8_t escaped_routing_key_byte(Key key, uint64_t encoded_offset) {
  uint64_t offset = 0;
  for (uint64_t i = 0; i < key.len; ++i) {
    const auto byte = static_cast<uint8_t>(key.data[i]);
    if (byte <= 1) {
      if (offset == encoded_offset) {
        return 1;
      }
      ++offset;
      if (offset == encoded_offset) {
        return static_cast<uint8_t>(byte + 1);
      }
      ++offset;
      continue;
    }

    if (offset == encoded_offset) {
      return byte;
    }
    ++offset;
  }
  return 0;
}

inline uint8_t escaped_routing_key_partial(Key key, uint32_t depth) {
  if (depth == 0) {
    return 0;
  }
  return escaped_routing_key_byte(key, static_cast<uint64_t>(depth) - 1);
}

inline uint32_t escaped_routing_key_lcp(Key lhs, Key rhs, uint32_t depth) {
  const uint64_t max_depth =
      std::max(escaped_routing_key_len(lhs), escaped_routing_key_len(rhs)) + 1;
  uint32_t matched = 0;
  while (static_cast<uint64_t>(depth) + matched <= max_depth &&
         escaped_routing_key_partial(lhs, depth + matched) ==
             escaped_routing_key_partial(rhs, depth + matched)) {
    ++matched;
  }
  return matched;
}

} // namespace mart
