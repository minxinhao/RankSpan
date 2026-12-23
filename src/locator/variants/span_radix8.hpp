#pragma once
#include "direct_run8.hpp"
namespace cpp_trie {
struct BVSelect {
  Wire w;
  unsigned p;
  unsigned select(unsigned k) const {
    unsigned n = w.u16(p), ones = w.u16(p + 2);
    require(k < ones && (w.b[p + 4] & 2) && w.b[p + 5] == 4);
    if (ones == n)
      return k;
    unsigned lut = p + 6 + (n + 7) / 8 + ((w.b[p + 4] & 1) ? 2 * (n / 512 + 1) : 0),
             start = w.u16(lut + 2 * (k / 16)), rem = k % 16;
    if (!rem)
      return start;
    unsigned wi = start / 64;
    U x = w.word(p + 6 + wi * 8) & ~mask(start % 64 + 1);
    for (;;) {
      unsigned count = std::popcount(x);
      if (count >= rem) {
        for (unsigned j = 1; j < rem; j++)
          x &= x - 1;
        return wi * 64 + std::countr_zero(x);
      }
      rem -= count;
      wi++;
      x = w.word(p + 6 + wi * 8);
    }
  }
};
struct SpanRadix8 {
  Wire w;
  explicit SpanRadix8(Bytes b, TrustedTag) : w{b} {}
  explicit SpanRadix8(Bytes b) : w{b} {
    w.checksum();
    if (w.compact_span())
      require(!(b[1] & 0xe0) && terminal_mode() <= 2);
    else
      require(!w.compact_direct() && std::memcmp(b.data(), "RKC1", 4) == 0 && b[4] == 3 &&
              b[6] == 14 && b[7] == 0 && !(b[5] & 4) && b[37] == 8);
    require(w.off(1) == w.off(2));
    require(rank_before(nodes()) == n());
  }
  unsigned field(unsigned old) const {
    if (!w.compact_span())
      return w.u16(old);
    switch (old) {
    case 8:
      return w.u16(2);
    case 10:
      return w.u16(4);
    case 16:
      return w.u16(6);
    case 20:
      return w.u16(8);
    case 22:
      return w.u16(10);
    default:
      require(false);
      return 0;
    }
  }
  bool star() const { return w.compact_span() ? (w.b[1] & 1) : (w.b[5] & 32); }
  bool fixed_path() const { return w.compact_span() ? (w.b[1] & 2) : (w.b[5] & 64); }
  bool root_index() const { return w.compact_span() ? (w.b[1] & 4) : (w.b[5] & 16); }
  unsigned terminal_mode() const { return w.compact_span() ? ((w.b[1] >> 3) & 3) : w.b[31]; }
  unsigned span_width() const { return w.b[w.compact_span() ? 12 : 30]; }
  unsigned n() const { return field(8); }
  unsigned nodes() const { return field(10); }
  unsigned rank_before(unsigned i) const {
    if (terminal_mode() == 1)
      return i;
    if (terminal_mode() == 2)
      return i ? i - 1 : 0;
    return BV{w, w.off(3)}.rank(i);
  }
  std::pair<unsigned, unsigned> path(unsigned i) const {
    if (!i)
      return {0, 0};
    if (fixed_path()) {
      unsigned len = field(22);
      return {(i - 1) * len, i * len};
    }
    unsigned p = w.off(9);
    return {w.u16(p + 2 * i), w.u16(p + 2 * (i + 1))};
  }
  unsigned subtree_end(unsigned i) const {
    if (!i)
      return nodes();
    if (star())
      return i + 1;
    BV bv{w, w.off(4)};
    if (!bv.bit(i))
      return i + 1;
    unsigned at = bv.rank(i), width = span_width();
    return i + w.get(w.off(5), size_t(at) * width, width) + 2;
  }
  unsigned root_child(unsigned i) const {
    return (star()) ? i + 1 : BVSelect{w, w.off(13)}.select(i);
  }
  unsigned ch(unsigned p) const {
    require(w.off(10) + p < w.b.size());
    return w.b[w.off(10) + p];
  }
  Range query(std::string_view q, std::string_view owner, bool g1) const {
    auto outside = [&](std::string_view prefix) -> int {
      unsigned common = std::min(q.size(), prefix.size());
      int c = common ? std::memcmp(q.data(), prefix.data(), common) : 0;
      if (c < 0 || (!c && q.size() < prefix.size()))
        return -1;
      if (c > 0)
        return 1;
      return 0;
    };
    int c = outside(owner);
    if (c)
      return c < 0 ? Range{0, 0} : Range{n(), n()};
    q.remove_prefix(owner.size());
    std::string_view prefix((const char *)w.b.data() + w.off(0), field(16));
    if (q == prefix)
      return {0, 0};
    c = outside(prefix);
    if (c)
      return c < 0 ? Range{0, 0} : Range{n(), n()};
    q.remove_prefix(prefix.size());
    unsigned node = 0, at = 0;
    for (;;) {
      auto [a, z] = path(node);
      unsigned count = std::min<unsigned>(z - a, q.size() - at);
      int order = count ? std::memcmp(w.b.data() + w.off(10) + a, q.data() + at, count) : 0;
      if (order < 0) {
        unsigned r = rank_before(subtree_end(node));
        return {r, r};
      }
      if (order > 0) {
        unsigned r = rank_before(node);
        return {r, r};
      }
      at += count;
      unsigned end = subtree_end(node), r = rank_before(node);
      if (g1 && node + 1 == end && count == z - a)
        return {r, std::min(r + 1, n())};
      if (at == q.size())
        return {r, r};
      if (!g1 && node + 1 == end) {
        unsigned v = rank_before(end);
        return {v, v};
      }
      unsigned byte = (unsigned char)q[at];
      if (!node && (root_index() || star())) {
        unsigned lo = 0, hi = field(20);
        while (lo < hi) {
          unsigned m = (lo + hi) / 2, v = root_child(m);
          if (ch(path(v).first) < byte)
            lo = m + 1;
          else
            hi = m;
        }
        if (lo == field(20)) {
          unsigned v = rank_before(end);
          return {v, v};
        }
        unsigned v = root_child(lo);
        if (ch(path(v).first) > byte) {
          unsigned rank = rank_before(v);
          return {rank, rank};
        }
        node = v;
      } else {
        unsigned child = node + 1;
        for (;;) {
          if (child >= end) {
            unsigned v = rank_before(end);
            return {v, v};
          }
          unsigned first = ch(path(child).first);
          if (first > byte) {
            unsigned v = rank_before(child);
            return {v, v};
          }
          if (first == byte) {
            node = child;
            break;
          }
          child = subtree_end(child);
        }
      }
    }
  }
};
} // namespace cpp_trie
