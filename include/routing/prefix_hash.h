#pragma once
// Uncompressed, immutable Prefix SkipTable baseline. No Base key array or
// rank->offset array is retained. Construction consumes sorted key/offset views.
#include <algorithm>
#include <cstdint>
#include <memory_resource>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>

namespace index_bench::prefix_hash {
struct Input { std::string_view key; uint32_t offset; };
struct Anchor { uint32_t offset; size_t prefix_bytes, probes; };
class CountingResource final : public std::pmr::memory_resource {
public:
  size_t live = 0, peak = 0;
private:
  void *do_allocate(size_t n, size_t a) override {
    auto p = std::pmr::new_delete_resource()->allocate(n, a);
    live += n; peak = std::max(peak, live); return p;
  }
  void do_deallocate(void *p, size_t n, size_t a) override {
    live -= n; std::pmr::new_delete_resource()->deallocate(p, n, a);
  }
  bool do_is_equal(const memory_resource &o) const noexcept override {
    return this == &o;
  }
};
struct Hash {
  using is_transparent = void;
  size_t operator()(std::string_view s) const noexcept {
    return std::hash<std::string_view>{}(s);
  }
};
struct Equal {
  using is_transparent = void;
  bool operator()(std::string_view a, std::string_view b) const noexcept {
    return a == b;
  }
};
class Table {
  CountingResource memory_;
  std::pmr::unordered_map<std::pmr::string, uint32_t, Hash, Equal> entries_{&memory_};
  size_t prefix_bytes_ = 0, max_length_ = 0;
public:
  explicit Table(std::span<const Input> input, uint32_t empty_offset = 0) {
    entries_.emplace(std::pmr::string(&memory_),
                     input.empty() ? empty_offset : input.front().offset);
    for (size_t i = 0; i < input.size(); ++i) {
      const auto &[key, offset] = input[i];
      if (i && (!(input[i-1].key < key) || input[i-1].offset >= offset))
        throw std::invalid_argument("PrefixHash requires unique sorted keys/offsets");
      max_length_ = std::max(max_length_, key.size());
      for (size_t len = 1; len <= key.size(); ++len) {
        auto p = key.substr(0, len);
        if (entries_.find(p) == entries_.end()) {
          entries_.emplace(std::pmr::string(p, &memory_), offset);
          prefix_bytes_ += len;
        }
      }
    }
  }
  Table(const Table &) = delete;
  Table &operator=(const Table &) = delete;
  Anchor route(std::string_view query) const {
    // Lengths above the maximum stored key length cannot hit. Exact equality
    // (not just a hash/fingerprint) certifies each successful prefix lookup.
    size_t probes = 0, len = std::min(query.size(), max_length_);
    for (;;) {
      ++probes;
      auto it = entries_.find(query.substr(0, len));
      if (it != entries_.end()) return {it->second, len, probes};
      if (!len) throw std::logic_error("PrefixHash root missing");
      --len;
    }
  }
  size_t entries() const { return entries_.size(); }
  size_t prefix_bytes() const { return prefix_bytes_; }
  size_t resident_requested_bytes() const { return sizeof(*this) + memory_.live; }
  size_t build_peak_requested_bytes() const { return sizeof(*this) + memory_.peak; }
};
} // namespace index_bench::prefix_hash
