#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <string>
#include <string_view>
#include <vector>

namespace mart {

struct Slice {
  const char *data = nullptr;
  uint64_t len = 0;

  Slice() = default;
  Slice(const char *data_, uint64_t len_) : data(data_), len(len_) {}
  Slice(std::string_view view) : data(view.data()), len(view.size()) {}
  Slice(const std::string &value) : data(value.data()), len(value.size()) {}
  Slice(const char *value)
      : data(value), len(value == nullptr ? 0 : std::strlen(value)) {}

  bool empty() const { return len == 0; }

  std::string_view view() const {
    return std::string_view(data == nullptr ? "" : data,
                            static_cast<size_t>(len));
  }

  std::string to_string() const { return std::string(view()); }

  int compare(Slice other) const {
    const size_t lhs_len = static_cast<size_t>(len);
    const size_t rhs_len = static_cast<size_t>(other.len);
    const size_t min_len = lhs_len < rhs_len ? lhs_len : rhs_len;
    int r = 0;
    if (min_len > 0) {
      r = std::memcmp(data, other.data, min_len);
    }
    if (r != 0) {
      return r;
    }
    if (len < other.len) {
      return -1;
    }
    if (len > other.len) {
      return 1;
    }
    return 0;
  }

  bool starts_with(Slice prefix) const {
    return prefix.len <= len &&
           (prefix.len == 0 || std::memcmp(data, prefix.data, prefix.len) == 0);
  }

  friend bool operator==(Slice lhs, Slice rhs) { return lhs.compare(rhs) == 0; }
  friend bool operator!=(Slice lhs, Slice rhs) { return !(lhs == rhs); }
  friend bool operator<(Slice lhs, Slice rhs) { return lhs.compare(rhs) < 0; }
  friend bool operator>(Slice lhs, Slice rhs) { return lhs.compare(rhs) > 0; }
  friend bool operator<=(Slice lhs, Slice rhs) { return lhs.compare(rhs) <= 0; }
  friend bool operator>=(Slice lhs, Slice rhs) { return lhs.compare(rhs) >= 0; }
};

class OwnedBytes {
public:
  OwnedBytes() = default;
  explicit OwnedBytes(Slice slice) { assign(slice); }
  explicit OwnedBytes(std::vector<char> bytes) {
    assign_vector(std::move(bytes));
  }
  OwnedBytes(std::initializer_list<uint8_t> bytes) {
    std::vector<char> tmp;
    tmp.reserve(bytes.size());
    for (uint8_t byte : bytes) {
      tmp.push_back(static_cast<char>(byte));
    }
    assign_vector(std::move(tmp));
  }

  static OwnedBytes from_string(std::string_view s) {
    return OwnedBytes(Slice(s));
  }

  void assign(Slice slice) {
    if (slice.len == 0) {
      size_ = 0;
      inline_storage_ = true;
      heap_.clear();
      return;
    }
    const size_t len = static_cast<size_t>(slice.len);
    size_ = len;
    if (len <= kInlineCapacity) {
      inline_storage_ = true;
      heap_.clear();
      std::memcpy(inline_.data(), slice.data, len);
      return;
    }

    inline_storage_ = false;
    heap_.assign(slice.data, slice.data + len);
  }

  Slice slice() const {
    if (size_ == 0) {
      return Slice(nullptr, 0);
    }
    const char *data = inline_storage_ ? inline_.data() : heap_.data();
    return Slice(data, static_cast<uint64_t>(size_));
  }

  const std::vector<char> &bytes() const {
    if (!inline_storage_) {
      return heap_;
    }
    heap_.assign(inline_.data(), inline_.data() + size_);
    return heap_;
  }

  bool empty() const { return size_ == 0; }

  size_t size() const { return size_; }

  bool starts_with(Slice prefix) const { return slice().starts_with(prefix); }

  std::string to_string() const { return slice().to_string(); }

  friend bool operator==(const OwnedBytes &lhs, const OwnedBytes &rhs) {
    return lhs.slice() == rhs.slice();
  }

  friend bool operator==(const OwnedBytes &lhs, Slice rhs) {
    return lhs.slice() == rhs;
  }

  friend bool operator==(Slice lhs, const OwnedBytes &rhs) {
    return lhs == rhs.slice();
  }

  friend bool operator!=(const OwnedBytes &lhs, const OwnedBytes &rhs) {
    return !(lhs == rhs);
  }

  friend bool operator<(const OwnedBytes &lhs, const OwnedBytes &rhs) {
    return lhs.slice() < rhs.slice();
  }

private:
  static constexpr size_t kInlineCapacity = 24;

  void assign_vector(std::vector<char> bytes) {
    size_ = bytes.size();
    if (size_ <= kInlineCapacity) {
      inline_storage_ = true;
      heap_.clear();
      if (size_ != 0) {
        std::memcpy(inline_.data(), bytes.data(), size_);
      }
      return;
    }

    inline_storage_ = false;
    heap_ = std::move(bytes);
  }

  size_t size_ = 0;
  bool inline_storage_ = true;
  std::array<char, kInlineCapacity> inline_{};
  mutable std::vector<char> heap_;
};

using Key = Slice;
using Value = Slice;

struct KVPair {
  OwnedBytes key;
  OwnedBytes value;

  Slice key_slice() const { return key.slice(); }
  Slice value_slice() const { return value.slice(); }
};

} // namespace mart
