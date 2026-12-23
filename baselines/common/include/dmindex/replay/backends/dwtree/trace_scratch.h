#pragma once

#include "storage/index_kv.h"
#include "dmindex/replay/backends/dwtree/generator.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <vector>

namespace index_test {

inline constexpr size_t kTraceStackKeyBytes = 128;
inline constexpr size_t kTraceStackValueBytes = 4096;

struct TraceScratch {
  uint64_t key_u64 = 0;
  uint64_t value_u64 = 0;
  uint32_t value_stack_template_len = 0;
  uint32_t aux_value_stack_template_len = 0;
  uint32_t value_heap_template_len = 0;
  uint32_t aux_value_heap_template_len = 0;
  std::array<char, kTraceStackKeyBytes> key_stack{};
  std::array<char, kTraceStackValueBytes> value_stack{};
  std::array<char, kTraceStackValueBytes> aux_value_stack{};
  std::vector<char> key_heap;
  std::vector<char> value_heap;
  std::vector<char> aux_value_heap;
};

inline bool use_trace_u64_key_fast_path(const ycsb_trace::GeneratorConfig& config,
                                        uint32_t fixed_key_size) {
  return fixed_key_size == sizeof(uint64_t) &&
         config.key_mode == ycsb_trace::KeyMode::LogicalU64;
}

inline uint64_t deterministic_trace_value_u64(uint64_t keynum,
                                              uint64_t seed = 0) {
  uint64_t x = ycsb_trace::splitmix64(keynum ^ seed);
  return ycsb_trace::splitmix64(x);
}

inline index_bench::Slice make_trace_u64_key_slice(
    TraceScratch& scratch, uint64_t keynum) {
  scratch.key_u64 = ycsb_trace::make_u64_key(keynum);
  return index_bench::Slice(
      reinterpret_cast<const char*>(&scratch.key_u64), sizeof(scratch.key_u64));
}

inline index_bench::Slice make_trace_u64_value_slice(TraceScratch& scratch,
                                                     uint64_t keynum) {
  scratch.value_u64 = deterministic_trace_value_u64(keynum);
  return index_bench::Slice(reinterpret_cast<const char*>(&scratch.value_u64),
                            sizeof(scratch.value_u64));
}

inline void fill_trace_value_template(char* dst, size_t len,
                                      uint64_t seed = 0x74726163655f7661ull) {
  size_t offset = 0;
  while (offset < len) {
    uint64_t block = ycsb_trace::splitmix64(seed + offset);
    const size_t n = std::min(sizeof(block), len - offset);
    std::memcpy(dst + offset, &block, n);
    offset += n;
  }
}

inline void stamp_trace_value(const ycsb_trace::YCSBOp& op, char* dst,
                              size_t len, uint64_t seed = 0) {
  if (len == 0) {
    return;
  }
  const uint64_t key = op.keynum;
  const uint64_t hash = ycsb_trace::splitmix64(op.keynum ^ seed);
  const size_t first = std::min(sizeof(key), len);
  std::memcpy(dst, &key, first);
  if (len > sizeof(key)) {
    const size_t second = std::min(sizeof(hash), len - sizeof(key));
    std::memcpy(dst + sizeof(key), &hash, second);
  }
}

inline index_bench::Slice make_stamped_value_slice(
    TraceScratch& scratch, const ycsb_trace::YCSBOp& op, uint32_t value_len) {
  char* dst = nullptr;
  if (value_len <= scratch.value_stack.size()) {
    dst = scratch.value_stack.data();
    if (scratch.value_stack_template_len < value_len) {
      fill_trace_value_template(dst, value_len);
      scratch.value_stack_template_len = value_len;
    }
  } else {
    if (scratch.value_heap.size() < value_len) {
      scratch.value_heap.resize(value_len);
    }
    dst = scratch.value_heap.data();
    if (scratch.value_heap_template_len < value_len) {
      fill_trace_value_template(dst, value_len);
      scratch.value_heap_template_len = value_len;
    }
  }
  stamp_trace_value(op, dst, value_len);
  return index_bench::Slice(dst, value_len);
}

// Large-value replay uses a per-stream template and only stamps the first
// 16 bytes per op, so 1KB-value workloads do not benchmark value generation.
inline char* prepare_stamped_aux_value(TraceScratch& scratch,
                                       const ycsb_trace::YCSBOp& op,
                                       uint32_t value_len, uint64_t seed) {
  char* dst = nullptr;
  if (value_len <= scratch.aux_value_stack.size()) {
    dst = scratch.aux_value_stack.data();
    if (scratch.aux_value_stack_template_len < value_len) {
      fill_trace_value_template(dst, value_len, 0x6d657267655f7661ull);
      scratch.aux_value_stack_template_len = value_len;
    }
  } else {
    if (scratch.aux_value_heap.size() < value_len) {
      scratch.aux_value_heap.resize(value_len);
    }
    dst = scratch.aux_value_heap.data();
    if (scratch.aux_value_heap_template_len < value_len) {
      fill_trace_value_template(dst, value_len, 0x6d657267655f7661ull);
      scratch.aux_value_heap_template_len = value_len;
    }
  }
  stamp_trace_value(op, dst, value_len, seed);
  return dst;
}

} // namespace index_test
