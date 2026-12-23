#pragma once
#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <string>
namespace five_index_oracle {
// Only for a complete loaded sorted-ID domain [0, records); no holes or updates.
inline uint64_t expected_count(uint64_t records, uint64_t start, uint64_t length) {
  if (!records || start >= records || !length)
    throw std::invalid_argument("invalid dense Scan oracle domain");
  return std::min(length, records - start);
}
inline void check_count(uint64_t records, uint64_t start, uint64_t length, uint64_t actual) {
  if (actual != expected_count(records, start, length))
    throw std::runtime_error("dense Scan exact result count mismatch");
}
inline void check_rank(uint64_t records, uint64_t start, uint64_t length, uint64_t offset,
                       uint64_t actual) {
  if (offset >= expected_count(records, start, length) || actual != start + offset)
    throw std::runtime_error(
        "dense Scan exact result rank mismatch: start=" + std::to_string(start) +
        " offset=" + std::to_string(offset) + " expected=" + std::to_string(start + offset) +
        " actual=" + std::to_string(actual) + " records=" + std::to_string(records) +
        " length=" + std::to_string(length));
}
} // namespace five_index_oracle
