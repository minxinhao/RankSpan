#pragma once

#include "mart_common/packed_kv_record.h"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <vector>

namespace mart {

class KVRecordPointer {
public:
  KVRecordPointer() = default;

  static KVRecordPointer pack(uint64_t offset, uint64_t record_len) {
    return pack(0, offset, record_len);
  }

  static KVRecordPointer pack(uint8_t mem_id, uint64_t p_addr,
                              uint64_t record_len) {
    KVRecordPointer pointer;
    const uint64_t len_units =
        record_len <= kInlineLengthMax && record_len % kLengthUnit == 0
            ? record_len / kLengthUnit
            : 0;
    pointer.packed_ = (p_addr << kAddressShift) |
                      (static_cast<uint64_t>(mem_id) << kMemIdShift) |
                      len_units;
    return pointer;
  }

  static KVRecordPointer from_packed(uint64_t packed) {
    KVRecordPointer pointer;
    pointer.packed_ = packed;
    return pointer;
  }

  bool valid() const { return packed_ != 0; }

  uint64_t offset() const { return p_addr(); }

  uint8_t mem_id() const {
    return static_cast<uint8_t>((packed_ >> kMemIdShift) & kMemIdMask);
  }

  uint64_t p_addr() const { return packed_ >> kAddressShift; }

  uint64_t embedded_length_units() const { return packed_ & kLengthUnitsMask; }

  uint64_t embedded_length() const {
    return embedded_length_units() * kLengthUnit;
  }

  bool has_embedded_length() const { return embedded_length_units() != 0; }

  uint64_t packed() const { return packed_; }

  friend bool operator==(KVRecordPointer lhs, KVRecordPointer rhs) {
    return lhs.packed_ == rhs.packed_;
  }

  friend bool operator!=(KVRecordPointer lhs, KVRecordPointer rhs) {
    return !(lhs == rhs);
  }

private:
  static constexpr uint64_t kLengthUnit = 8;
  static constexpr uint64_t kLengthBits = 13;
  static constexpr uint64_t kMemIdBits = 3;
  static constexpr uint64_t kLengthUnitsMask = (1ULL << kLengthBits) - 1;
  static constexpr uint64_t kMemIdMask = (1ULL << kMemIdBits) - 1;
  static constexpr uint64_t kMemIdShift = kLengthBits;
  static constexpr uint64_t kAddressShift = kLengthBits + kMemIdBits;
  static constexpr uint64_t kInlineLengthMax = kLengthUnitsMask * kLengthUnit;

  uint64_t packed_ = 0;
};

class KVRecordStore {
public:
  explicit KVRecordStore(uint8_t mem_id = 0, uint64_t base_addr = 0);

  KVRecordPointer append(Key key, Value value);

  void reserve(uint64_t record_count, uint64_t average_record_size);

  Key key(KVRecordPointer pointer) const;

  Value value(KVRecordPointer pointer) const;

  uint64_t raw_size(KVRecordPointer pointer) const;

  uint64_t record_count() const { return record_count_; }

  uint64_t arena_size() const { return static_cast<uint64_t>(arena_.size()); }

private:
  uint64_t local_offset(KVRecordPointer pointer) const;

  const char *record_data(KVRecordPointer pointer) const;

  PackedKVHeader header_at(KVRecordPointer pointer) const;

  uint8_t mem_id_ = 0;
  uint64_t base_addr_ = 0;
  std::vector<char> arena_;
  uint64_t record_count_ = 0;
};

} // namespace mart
