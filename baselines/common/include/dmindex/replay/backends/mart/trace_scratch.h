#pragma once

#include "dmindex/replay/backends/mart/varlen_kv.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace mart {

inline constexpr size_t kTraceStackKeyBytes = 128;
inline constexpr size_t kTraceStackValueBytes = 4096;

struct TraceScratch {
  uint64_t key_u64 = 0;
  uint64_t value_u64 = 0;
  std::array<char, kTraceStackKeyBytes> key_stack{};
  std::array<char, kTraceStackValueBytes> value_stack{};
  std::vector<char> key_heap;
  std::vector<char> value_heap;
};

inline Key make_trace_u64_key(TraceScratch &scratch, uint64_t key) {
  scratch.key_u64 = key;
  return Key(reinterpret_cast<const char *>(&scratch.key_u64),
             sizeof(scratch.key_u64));
}

inline Key make_trace_u64_be_key(TraceScratch &scratch, uint64_t key,
                                 size_t key_size = sizeof(uint64_t)) {
  if (key_size < sizeof(key)) {
    throw std::invalid_argument("logical_u64_be key size must be at least 8");
  }
  char *dst = nullptr;
  if (key_size <= scratch.key_stack.size()) {
    dst = scratch.key_stack.data();
  } else {
    scratch.key_heap.resize(key_size);
    dst = scratch.key_heap.data();
  }
  for (size_t idx = 0; idx < sizeof(key); ++idx) {
    const uint8_t shift = static_cast<uint8_t>((sizeof(key) - 1 - idx) * 8);
    dst[idx] = static_cast<char>((key >> shift) & 0xffU);
  }
  std::memset(dst + sizeof(key), 0, key_size - sizeof(key));
  return Key(dst, key_size);
}

inline Key make_trace_u64_be_tail_key(TraceScratch &scratch, uint64_t key,
                                      size_t key_size = sizeof(uint64_t)) {
  if (key_size < sizeof(key)) {
    throw std::invalid_argument(
        "logical_u64_be_tail key size must be at least 8");
  }
  char *dst = nullptr;
  if (key_size <= scratch.key_stack.size()) {
    dst = scratch.key_stack.data();
  } else {
    scratch.key_heap.resize(key_size);
    dst = scratch.key_heap.data();
  }
  const size_t key_offset = key_size - sizeof(key);
  std::memset(dst, 0, key_offset);
  for (size_t idx = 0; idx < sizeof(key); ++idx) {
    const uint8_t shift = static_cast<uint8_t>((sizeof(key) - 1 - idx) * 8);
    dst[key_offset + idx] = static_cast<char>((key >> shift) & 0xffU);
  }
  return Key(dst, key_size);
}

inline Key make_trace_u64_le_key(TraceScratch &scratch, uint64_t key,
                                 size_t key_size = sizeof(uint64_t)) {
  if (key_size < sizeof(key)) {
    throw std::invalid_argument("binary_u64_le key size must be at least 8");
  }
  char *dst = nullptr;
  if (key_size <= scratch.key_stack.size()) {
    dst = scratch.key_stack.data();
  } else {
    scratch.key_heap.resize(key_size);
    dst = scratch.key_heap.data();
  }
  std::memcpy(dst, &key, sizeof(key));
  std::memset(dst + sizeof(key), 0, key_size - sizeof(key));
  return Key(dst, key_size);
}

inline Value make_trace_u64_value(TraceScratch &scratch, uint64_t value) {
  scratch.value_u64 = value;
  return Value(reinterpret_cast<const char *>(&scratch.value_u64),
               sizeof(scratch.value_u64));
}

template <size_t N>
Slice copy_trace_bytes(std::string_view bytes, std::array<char, N> &stack,
                       std::vector<char> &heap) {
  if (bytes.size() <= stack.size()) {
    if (!bytes.empty()) {
      std::memcpy(stack.data(), bytes.data(), bytes.size());
    }
    return Slice(stack.data(), static_cast<uint64_t>(bytes.size()));
  }
  heap.assign(bytes.begin(), bytes.end());
  return Slice(heap.data(), static_cast<uint64_t>(heap.size()));
}

inline Key make_trace_key(TraceScratch &scratch, std::string_view key) {
  return copy_trace_bytes(key, scratch.key_stack, scratch.key_heap);
}

inline Value make_trace_value(TraceScratch &scratch, std::string_view value) {
  return copy_trace_bytes(value, scratch.value_stack, scratch.value_heap);
}

} // namespace mart
