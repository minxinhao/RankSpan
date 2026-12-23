#pragma once
#include "art8_wire.h"
#include <vector>
#include <algorithm>
#include <optional>
#include <cstdlib>
#include <string_view>
namespace index_bench::range_entry {
using art8::ChildSlot;
inline bool slot_cas_policy() {
  static const bool on = []() {
    auto *p = std::getenv("DMINDEX_RANGE_UPPER_CONCURRENCY");
    if (!p || std::string_view(p) == "locked-cow")
      return false;
    art8::check(std::string_view(p) == "slot-cas-freeze", "Upper concurrency policy");
    return true;
  }();
  return on;
}
inline size_t minimum_capacity() {
  static const size_t n = []() {
    auto *p = std::getenv("DMINDEX_RANGE_UPPER_MIN_CAPACITY");
    if (!p)
      return slot_cas_policy() ? size_t(8) : size_t(4);
    auto n = std::strtoull(p, nullptr, 10);
    art8::check(n >= 4 && n <= 512 && (n & (n - 1)) == 0, "Upper minimum capacity");
    return size_t(n);
  }();
  return n;
}
inline unsigned range_code(ChildSlot t) { return unsigned((t.raw >> 48) & 63); }
inline bool slot_cas_token(ChildSlot t) {
  auto c = range_code(t);
  return !t.is_leaf() && c >= 33 && c <= 40;
}

struct Bounds {
  uint16_t low, high;
}; // inclusive ordinal: EOS=0, raw byte+1
static_assert(sizeof(Bounds) == 4);
struct Header {
  uint8_t kind = 0, flags = 1, prefix_length = 0, reserved = 0;
  uint16_t count = 0, capacity = 0;
};
static_assert(sizeof(Header) == 8);
// First isolated wire version: prefix bytes stored after header; fixed 8B prefix
// field includes 6-byte partial prefix and two reserved bytes. Slots stay aligned.
// v2: [8B Header][8B partial prefix][8*C token incl low label][C high bytes], aligned8. EOS is flags bit2 and slot0.
inline size_t bytes(size_t c) {
  art8::check(c >= 4 && c <= 512 && (c & (c - 1)) == 0, "capacity");
  return (16 + 9 * c + 7) & ~size_t(7);
}
inline constexpr uint8_t WireKind = 2, AppendWireKind = 3, HasEOS = 4;
inline bool range_kind(uint8_t k) { return k == WireKind || k == AppendWireKind; }
inline ChildSlot with_label(ChildSlot t, uint8_t label) {
  return {(t.raw & ~(uint64_t(255) << 54)) | (uint64_t(label) << 54)};
}
struct Entry {
  Bounds bounds{};
  uint16_t ordinal = UINT16_MAX, reserved = 0;
  ChildSlot token{};
  Entry() = default;
  Entry(Bounds b, ChildSlot t, uint16_t o = UINT16_MAX) : bounds(b), ordinal(o), token(t) {}
};
static_assert(sizeof(Entry) == 16);
struct Node {
  Header h;
  std::vector<uint8_t> partial;
  std::vector<Entry> entries;
  std::vector<uint8_t> encode(size_t cap) const {
    art8::check(partial.size() <= 6 && entries.size() <= cap, "node size");
    auto n = bytes(cap);
    std::vector<uint8_t> w(n, 0);
    Header header{uint8_t(h.kind == AppendWireKind ? AppendWireKind : WireKind),
                  uint8_t(1 | (!entries.empty() && entries[0].bounds.low == 0 ? HasEOS : 0)),
                  uint8_t(partial.size()),
                  0,
                  uint16_t(entries.size()),
                  uint16_t(cap)};
    std::memcpy(w.data(), &header, 8);
    if (!partial.empty())
      std::memcpy(w.data() + 8, partial.data(), partial.size());
    for (size_t i = 0; i < entries.size(); ++i) {
      auto e = entries[i];
      art8::check(!e.token.empty() && !e.token.frozen(), "token");
      art8::check(e.bounds.low <= e.bounds.high && e.bounds.high <= 256, "bounds");
      art8::check(!i || entries[i - 1].bounds.high < e.bounds.low, "overlap/order");
      art8::check(e.bounds.low != 0 || e.bounds.high == 0, "EOS singleton");
      art8::check(e.token.is_leaf() || e.bounds.low == e.bounds.high, "internal singleton");
      art8::check(e.bounds.low != 0 || e.token.is_leaf(), "EOS must be leaf");
      auto token = range_entry::with_label(e.token, e.bounds.low ? uint8_t(e.bounds.low - 1) : 0);
      std::memcpy(w.data() + 16 + 8 * i, &token.raw, 8);
      w[16 + 8 * cap + i] = e.bounds.low ? uint8_t(e.bounds.high - 1) : 0;
    }
    return w;
  }
  static Node decode(const std::vector<uint8_t> &w) {
    art8::check(w.size() >= 16, "short");
    Node n;
    std::memcpy(&n.h, w.data(), 8);
    art8::check(range_kind(n.h.kind) && (n.h.flags == 1 || n.h.flags == (1 | HasEOS)) &&
                    (n.h.kind == AppendWireKind || !n.h.reserved) && n.h.prefix_length <= 6 &&
                    n.h.count <= n.h.capacity && w.size() == bytes(n.h.capacity),
                "header");
    n.partial.assign(w.begin() + 8, w.begin() + 8 + n.h.prefix_length);
    art8::check(!(n.h.flags & HasEOS) || n.h.count, "empty EOS");
    for (size_t i = 0; i < n.h.count; ++i) {
      Entry e{};
      std::memcpy(&e.token.raw, w.data() + 16 + 8 * i, 8);
      auto high = w[16 + 8 * n.h.capacity + i];
      if (i == 0 && (n.h.flags & HasEOS)) {
        art8::check(e.token.is_leaf() && e.token.label() == 0 && high == 0, "EOS encoding");
        e.bounds = {0, 0};
      } else
        e.bounds = {uint16_t(e.token.label() + 1), uint16_t(high + 1)};
      e.ordinal = i;
      n.entries.push_back(e);
    }
    if (n.h.kind == AppendWireKind)
      std::sort(n.entries.begin(), n.entries.end(),
                [](const Entry &a, const Entry &b) { return a.bounds.low < b.bounds.low; });
    for (size_t i = 0; i < n.entries.size(); ++i) {
      auto &e = n.entries[i];
      art8::check(!e.token.empty() && !e.token.frozen() && e.bounds.low <= e.bounds.high &&
                      e.bounds.high <= 256,
                  "entry");
      art8::check(!i || n.entries[i - 1].bounds.high < e.bounds.low, "overlap/order");
      art8::check(e.bounds.low != 0 || e.bounds.high == 0, "EOS singleton");
      art8::check(e.token.is_leaf() || (e.bounds.low == e.bounds.high && e.bounds.low != 0),
                  "internal singleton");
    }
    for (size_t i = 8 + n.h.prefix_length; i < 16; ++i)
      art8::check(w[i] == 0, "prefix padding");
    for (size_t i = 16 + 8 * n.h.count; i < 16 + 8 * n.h.capacity; ++i)
      art8::check(w[i] == 0, "unused token");
    for (size_t i = 16 + 8 * n.h.capacity + n.h.count; i < w.size(); ++i)
      art8::check(w[i] == 0, "unused bounds");
    return n;
  }
  std::optional<size_t> logical_slot(size_t physical) const {
    for (size_t i = 0; i < entries.size(); ++i)
      if (entries[i].ordinal == physical)
        return i;
    if (physical < entries.size() && entries[physical].ordinal == UINT16_MAX)
      return physical;
    return {};
  }
  std::optional<size_t> lookup(uint16_t symbol) const {
    art8::check(symbol <= 256, "symbol");
    auto it = std::lower_bound(entries.begin(), entries.end(), symbol,
                               [](auto &e, auto x) { return e.bounds.high < x; });
    if (it == entries.end() || it->bounds.low > symbol)
      return {};
    return size_t(it - entries.begin());
  }
  std::optional<size_t> successor(uint16_t symbol) const {
    art8::check(symbol <= 256, "symbol");
    auto it = std::lower_bound(entries.begin(), entries.end(), symbol,
                               [](auto &e, auto x) { return e.bounds.high < x; });
    return it == entries.end() ? std::optional<size_t>{}
                               : std::optional<size_t>(it - entries.begin());
  }
};
} // namespace index_bench::range_entry
