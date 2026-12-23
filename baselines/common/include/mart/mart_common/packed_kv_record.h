#pragma once

#include "mart_common/varlen_kv.h"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <limits>
#include <vector>

namespace mart {

struct PackedKVHeader {
  uint32_t key_len = 0;
  uint32_t value_len = 0;
};

static_assert(sizeof(PackedKVHeader) == 8);

class PackedKVRecord {
public:
  PackedKVRecord() = default;
  PackedKVRecord(Key key, Value value) { assign(key, value); }

  static uint64_t payload_size(Key key, Value value) {
    return sizeof(PackedKVHeader) + key.len + value.len;
  }

  static uint64_t align_record_size(uint64_t size) {
    return (size + 7ULL) & ~7ULL;
  }

  static uint64_t required_size(Key key, Value value) {
    return align_record_size(payload_size(key, value));
  }

  void assign(Key key, Value value) {
    assert(key.len <= std::numeric_limits<uint32_t>::max());
    assert(value.len <= std::numeric_limits<uint32_t>::max());
    const PackedKVHeader header{static_cast<uint32_t>(key.len),
                                static_cast<uint32_t>(value.len)};
    bytes_.resize(static_cast<size_t>(required_size(key, value)));
    std::fill(bytes_.begin(), bytes_.end(), 0);
    std::memcpy(bytes_.data(), &header, sizeof(header));
    if (key.len > 0) {
      std::memcpy(bytes_.data() + sizeof(PackedKVHeader), key.data,
                  static_cast<size_t>(key.len));
    }
    if (value.len > 0) {
      std::memcpy(bytes_.data() + sizeof(PackedKVHeader) + key.len, value.data,
                  static_cast<size_t>(value.len));
    }
  }

  Key key() const {
    if (bytes_.size() < sizeof(PackedKVHeader)) {
      return {};
    }
    const PackedKVHeader header = load_header();
    return Key(bytes_.data() + sizeof(PackedKVHeader), header.key_len);
  }

  Value value() const {
    if (bytes_.size() < sizeof(PackedKVHeader)) {
      return {};
    }
    const PackedKVHeader header = load_header();
    return Value(bytes_.data() + sizeof(PackedKVHeader) + header.key_len,
                 header.value_len);
  }

  Slice raw() const {
    return Slice(bytes_.data(), static_cast<uint64_t>(bytes_.size()));
  }

  uint64_t raw_size() const { return static_cast<uint64_t>(bytes_.size()); }

  bool empty() const { return bytes_.empty(); }

private:
  PackedKVHeader load_header() const {
    PackedKVHeader header{};
    if (bytes_.size() >= sizeof(PackedKVHeader)) {
      std::memcpy(&header, bytes_.data(), sizeof(header));
    }
    return header;
  }

  std::vector<char> bytes_;
};

} // namespace mart
