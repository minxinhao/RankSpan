#pragma once

#include "official_ycsb.h"

#include "trace_scratch.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstdint>
#include <cstring>
#include <limits>
#include <optional>
#include <string_view>

namespace index_test {

inline uint32_t resolved_value_len(const ycsb_trace::YCSBOp& op,
                                   uint32_t fixed_value_len) {
  return fixed_value_len != 0 ? fixed_value_len : op.value_len;
}

inline index_bench::Slice make_trace_key_slice(
    TraceScratch& scratch, const ycsb_trace::TraceGenerator& generator,
    const ycsb_trace::YCSBOp& op) {
  if (ycsb_trace::is_dictionary_key_mode(generator.config().key_mode)) {
    const std::string_view key = generator.make_dictionary_key(op);
    return index_bench::Slice(key.data(), key.size());
  }
  if (ycsb_trace::is_big_endian_u64_key_mode(
          generator.config().key_mode)) {
    const size_t configured_size = generator.config().fixed_key_size == 0
                                       ? sizeof(uint64_t)
                                       : generator.config().fixed_key_size;
    const size_t key_size = ycsb_trace::make_u64_be_key(
        op.keynum, scratch.key_stack.data(), scratch.key_stack.size(),
        configured_size);
    if (key_size <= scratch.key_stack.size()) {
      return index_bench::Slice(scratch.key_stack.data(), key_size);
    }
    scratch.key_heap.resize(key_size);
    ycsb_trace::make_u64_be_key(op.keynum, scratch.key_heap.data(),
                                scratch.key_heap.size(), key_size);
    return index_bench::Slice(scratch.key_heap.data(), key_size);
  }
  if (ycsb_trace::is_big_endian_u64_tail_key_mode(
          generator.config().key_mode)) {
    const size_t configured_size = generator.config().fixed_key_size == 0
                                       ? sizeof(uint64_t)
                                       : generator.config().fixed_key_size;
    const size_t key_size = ycsb_trace::make_u64_be_tail_key(
        op.keynum, scratch.key_stack.data(), scratch.key_stack.size(),
        configured_size);
    if (key_size <= scratch.key_stack.size()) {
      return index_bench::Slice(scratch.key_stack.data(), key_size);
    }
    scratch.key_heap.resize(key_size);
    ycsb_trace::make_u64_be_tail_key(
        op.keynum, scratch.key_heap.data(), scratch.key_heap.size(), key_size);
    return index_bench::Slice(scratch.key_heap.data(), key_size);
  }
  if (ycsb_trace::is_binary_u64_le_key_mode(generator.config().key_mode)) {
    const size_t configured_size = generator.config().fixed_key_size == 0
                                       ? sizeof(uint64_t)
                                       : generator.config().fixed_key_size;
    const size_t key_size = ycsb_trace::make_u64_le_key(
        op.keynum, scratch.key_stack.data(), scratch.key_stack.size(),
        configured_size);
    if (key_size <= scratch.key_stack.size()) {
      return index_bench::Slice(scratch.key_stack.data(), key_size);
    }
    scratch.key_heap.resize(key_size);
    ycsb_trace::make_u64_le_key(op.keynum, scratch.key_heap.data(),
                                scratch.key_heap.size(), key_size);
    return index_bench::Slice(scratch.key_heap.data(), key_size);
  }
  if (ycsb_trace::is_u64_key_mode(generator.config().key_mode)) {
    uint64_t key = ycsb_trace::make_u64_key(op.keynum);
    std::memcpy(scratch.key_stack.data(), &key, sizeof(key));
    return index_bench::Slice(scratch.key_stack.data(), sizeof(key));
  }
  const size_t key_size = generator.make_key_string(
      op, scratch.key_stack.data(), scratch.key_stack.size());
  if (key_size <= scratch.key_stack.size()) {
    return index_bench::Slice(scratch.key_stack.data(), key_size);
  }
  scratch.key_heap.resize(key_size);
  const size_t copied = generator.make_key_string(op,scratch.key_heap.data(),scratch.key_heap.size());
  return index_bench::Slice(scratch.key_heap.data(), copied);
}

inline bool trace_key_bytes_are_zero(const char* data, size_t len) {
  for (size_t i = 0; i < len; ++i) {
    if (static_cast<unsigned char>(data[i]) != 0) {
      return false;
    }
  }
  return true;
}

inline uint64_t decode_trace_u64_be(const char* data) {
  uint64_t keynum = 0;
  for (size_t i = 0; i < sizeof(keynum); ++i) {
    keynum = (keynum << 8) |
             static_cast<uint64_t>(static_cast<unsigned char>(data[i]));
  }
  return keynum;
}

// Recover the final trace keynum from the exact bytes consumed by an index.
// This is used only by correctness-mode scan verification. In particular,
// keynum is already the scrambled trace key; this function never hashes it.
inline std::optional<uint64_t> decode_trace_keynum(
    const index_bench::Slice& key,
    const ycsb_trace::GeneratorConfig& config) {
  const auto expected_fixed_size = [&config]() {
    return config.fixed_key_size == 0
               ? sizeof(uint64_t)
               : static_cast<size_t>(config.fixed_key_size);
  };

  switch (config.key_mode) {
    case ycsb_trace::KeyMode::LogicalU64: {
      if (key.len != sizeof(uint64_t)) {
        return std::nullopt;
      }
      uint64_t keynum = 0;
      std::memcpy(&keynum, key.data, sizeof(keynum));
      return keynum;
    }
    case ycsb_trace::KeyMode::LogicalU64BE: {
      const size_t expected_size = expected_fixed_size();
      if (key.len != expected_size || expected_size < sizeof(uint64_t) ||
          !trace_key_bytes_are_zero(key.data + sizeof(uint64_t),
                                    expected_size - sizeof(uint64_t))) {
        return std::nullopt;
      }
      return decode_trace_u64_be(key.data);
    }
    case ycsb_trace::KeyMode::LogicalU64BETail: {
      const size_t expected_size = expected_fixed_size();
      if (key.len != expected_size || expected_size < sizeof(uint64_t)) {
        return std::nullopt;
      }
      const size_t key_offset = expected_size - sizeof(uint64_t);
      if (!trace_key_bytes_are_zero(key.data, key_offset)) {
        return std::nullopt;
      }
      return decode_trace_u64_be(key.data + key_offset);
    }
    case ycsb_trace::KeyMode::BinaryU64LE: {
      const size_t expected_size = expected_fixed_size();
      if (key.len != expected_size || expected_size < sizeof(uint64_t) ||
          !trace_key_bytes_are_zero(key.data + sizeof(uint64_t),
                                    expected_size - sizeof(uint64_t))) {
        return std::nullopt;
      }
      uint64_t keynum = 0;
      std::memcpy(&keynum, key.data, sizeof(keynum));
      return keynum;
    }
    case ycsb_trace::KeyMode::YcsbString: {
      const std::string_view encoded(key.data, static_cast<size_t>(key.len));
      if (!encoded.starts_with(config.key_prefix)) {
        return std::nullopt;
      }
      const std::string_view digits = encoded.substr(config.key_prefix.size());
      if (digits.empty()) {
        return std::nullopt;
      }

      uint64_t keynum = 0;
      const auto [parse_end, parse_error] =
          std::from_chars(digits.data(), digits.data() + digits.size(), keynum);
      if (parse_error != std::errc{} ||
          parse_end != digits.data() + digits.size()) {
        return std::nullopt;
      }

      std::array<char, std::numeric_limits<uint64_t>::digits10 + 1>
          canonical_digits{};
      const auto [format_end, format_error] =
          std::to_chars(canonical_digits.data(),
                        canonical_digits.data() + canonical_digits.size(),
                        keynum);
      if (format_error != std::errc{}) {
        return std::nullopt;
      }
      const size_t canonical_len =
          static_cast<size_t>(format_end - canonical_digits.data());
      const size_t encoded_digits_len =
          std::max<size_t>(config.zeropadding, canonical_len);
      if (digits.size() != encoded_digits_len) {
        return std::nullopt;
      }
      const size_t zero_padding = encoded_digits_len - canonical_len;
      if (!std::all_of(digits.begin(), digits.begin() + zero_padding,
                       [](char byte) { return byte == '0'; }) ||
          !std::equal(canonical_digits.begin(),
                      canonical_digits.begin() + canonical_len,
                      digits.begin() + zero_padding)) {
        return std::nullopt;
      }
      return keynum;
    }
    case ycsb_trace::KeyMode::OfficialYcsbString:
    case ycsb_trace::KeyMode::KeyDictionary:
      // This numeric decoder cannot reconstruct these trace IDs.
      return std::nullopt;
  }
  return std::nullopt;
}

inline index_bench::Slice make_trace_value_slice(
    TraceScratch& scratch, const ycsb_trace::YCSBOp& op,
    uint32_t fixed_value_len = 0, std::string_view key = {}) {
  const uint32_t value_len = resolved_value_len(op, fixed_value_len);
  if (dmindex::replay::official_ycsb::dataintegrity_enabled()) {
    if (key.empty())
      throw std::invalid_argument("dataintegrity-zero requires actual key bytes");
    char* dst=scratch.value_stack.data();
    if (value_len>scratch.value_stack.size()) {
      scratch.value_heap.resize(value_len);
      dst=scratch.value_heap.data();
    }
    dmindex::replay::official_ycsb::fill_dataintegrity_value(dst,value_len,key);
    return index_bench::Slice(dst,value_len);
  }
  return make_stamped_value_slice(scratch, op, value_len);
}

inline index_bench::Slice build_merge_value_slice(
    TraceScratch& scratch, const ycsb_trace::YCSBOp& op,
    uint32_t fixed_value_len, const index_bench::Slice* current_value) {
  const uint32_t target_len = resolved_value_len(op, fixed_value_len);
  char* dst =
      prepare_stamped_aux_value(scratch, op, target_len, 0x6d65726765ull);
  if (current_value != nullptr && current_value->len > 0) {
    const size_t mix_len =
        std::min<size_t>(target_len, static_cast<size_t>(current_value->len));
    for (size_t i = 0; i < std::min<size_t>(mix_len, 16); ++i) {
      dst[i] ^= current_value->data[i];
    }
  }
  return index_bench::Slice(dst, target_len);
}

} // namespace index_test
