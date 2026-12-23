#pragma once

#include <concepts>
#include <cstdint>
#include <cstring>
#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace index_bench {

constexpr uint64_t kDeletedValueLen = UINT64_MAX;

struct Slice {
  const char* data = nullptr;
  uint64_t len = 0;

  Slice() = default;
  Slice(const char* data_, uint64_t len_) : data(data_), len(len_) {}
  Slice(std::string_view view) : data(view.data()), len(view.size()) {}
  Slice(const std::string& value) : data(value.data()), len(value.size()) {}
  Slice(const char* value) : data(value), len(value == nullptr ? 0 : std::strlen(value)) {}

  bool empty() const { return len == 0; }
  std::string to_string() const { return std::string(data, static_cast<size_t>(len)); }
  std::string_view view() const { return std::string_view(data, static_cast<size_t>(len)); }

  // Three-way comparison (memcmp semantics).
  int compare(const Slice& other) const {
    size_t min_len = len < other.len ? len : other.len;
    int r = std::memcmp(data, other.data, min_len);
    if (r == 0) {
      if (len < other.len) return -1;
      if (len > other.len) return 1;
    }
    return r;
  }

  bool operator==(const Slice& other) const {
    return len == other.len && std::memcmp(data, other.data, len) == 0;
  }

  bool operator!=(const Slice& other) const {
    return !(*this == other);
  }

  bool operator<(const Slice& other) const { return compare(other) < 0; }
  bool operator>(const Slice& other) const { return compare(other) > 0; }
  bool operator<=(const Slice& other) const { return compare(other) <= 0; }
  bool operator>=(const Slice& other) const { return compare(other) >= 0; }
};

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#endif
struct PackedSliceHeader {
  uint64_t len = 0;
  char data[0];
};

inline uint64_t packed_slice_size(Slice slice) {
  return sizeof(PackedSliceHeader) + slice.len;
}

inline Slice packed_slice_view(const PackedSliceHeader* slice) {
  if (slice == nullptr) {
    return {};
  }
  return Slice(slice->data, slice->len);
}

struct KVSliceHeader {
  uint64_t key_len = 0;
  uint64_t val_len = 0;
  char data[0];
};
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

class KVSlice {
public:
  KVSlice() = default;
  KVSlice(Slice key, Slice value) { reset(key, value); }

  static KVSlice tombstone(Slice key) {
    KVSlice kv;
    const size_t total = sizeof(KVSliceHeader) + key.len;
    kv.storage_ = std::make_shared<std::vector<char>>(total);
    auto* header = reinterpret_cast<KVSliceHeader*>(kv.storage_->data());
    header->key_len = key.len;
    header->val_len = kDeletedValueLen;
    if (key.len > 0) {
      std::memcpy(header->data, key.data, static_cast<size_t>(key.len));
    }
    return kv;
  }

  void reset(Slice key, Slice value) {
    const size_t total = sizeof(KVSliceHeader) + key.len + value.len;
    storage_ = std::make_shared<std::vector<char>>(total);
    raw_ref_ = nullptr;
    raw_ref_size_ = 0;
    auto* header = reinterpret_cast<KVSliceHeader*>(storage_->data());
    header->key_len = key.len;
    header->val_len = value.len;
    if (key.len > 0) {
      std::memcpy(header->data, key.data, static_cast<size_t>(key.len));
    }
    if (value.len > 0) {
      std::memcpy(header->data + key.len, value.data, static_cast<size_t>(value.len));
    }
  }

  // Non-owning: directly reference an external buffer that must outlive this KVSlice.
  static KVSlice ref(const char* raw_data, uint64_t raw_size) {
    KVSlice kv;
    kv.raw_ref_ = raw_data;
    kv.raw_ref_size_ = raw_size;
    return kv;
  }

  Slice key() const {
    const char* data = raw_ref_ != nullptr ? raw_ref_
                           : storage_ ? storage_->data()
                                      : nullptr;
    if (data == nullptr) {
      return {};
    }
    const auto* header = reinterpret_cast<const KVSliceHeader*>(data);
    return Slice(header->data, header->key_len);
  }

  Slice value() const {
    const char* data = raw_ref_ != nullptr ? raw_ref_
                           : storage_ ? storage_->data()
                                      : nullptr;
    if (data == nullptr) {
      return {};
    }
    const auto* header = reinterpret_cast<const KVSliceHeader*>(data);
    if (header->val_len == kDeletedValueLen) {
      return {};
    }
    return Slice(header->data + header->key_len, header->val_len);
  }

  const char* raw_data() const {
    return raw_ref_ != nullptr ? raw_ref_ : (storage_ ? storage_->data() : nullptr);
  }
  uint64_t raw_size() const {
    return raw_ref_ != nullptr ? raw_ref_size_ : (storage_ ? storage_->size() : 0);
  }
  bool empty() const { return raw_ref_ == nullptr && !storage_; }
  bool is_tombstone() const {
    const char* data = raw_ref_ != nullptr ? raw_ref_
                           : storage_ ? storage_->data()
                                      : nullptr;
    if (data == nullptr) {
      return false;
    }
    const auto* header = reinterpret_cast<const KVSliceHeader*>(data);
    return header->val_len == kDeletedValueLen;
  }

private:
  std::shared_ptr<std::vector<char>> storage_;
  const char* raw_ref_ = nullptr;
  uint64_t raw_ref_size_ = 0;
};

using ByteKey = Slice;
using ByteValue = Slice;

struct KVPair {
  KVSlice kv;

  Slice key() const { return kv.key(); }
  Slice value() const { return kv.value(); }
};

template <typename T>
concept VarLenKVIndex = requires(T index, const ByteKey& key,
                                 const ByteValue& value, size_t limit) {
  { index.put(key, value) } -> std::same_as<void>;
  { index.remove(key) } -> std::same_as<void>;
  { index.get(key) } -> std::same_as<std::optional<KVSlice>>;
  { index.scan(key, limit) } -> std::same_as<std::vector<KVPair>>;
};

}  // namespace index_bench
