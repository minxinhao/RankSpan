#pragma once
#include <span>
#include <string_view>
#include <cstdint>
#include <cstring>
#include <bit>
#include <array>
#include <stdexcept>
#include <algorithm>
namespace cpp_trie {
inline void require(bool v) {
  if (!v)
    throw std::runtime_error("C++ trie format/contract");
}
using U = uint64_t;
using Bytes = std::span<const uint8_t>;
using Range = std::pair<unsigned, unsigned>;
inline U mask(unsigned n) { return n == 64 ? ~U(0) : ((U(1) << n) - 1); }
struct Wire {
  Bytes b;
  unsigned u16(size_t p) const {
    require(p + 2 <= b.size());
    return b[p] | unsigned(b[p + 1]) << 8;
  }
  U word(size_t p) const {
    require(p + 8 <= b.size());
    U x = 0;
    std::memcpy(&x, b.data() + p, 8);
    return x;
  }
  unsigned get(size_t p, size_t bit, unsigned n) const {
    require(n <= 32);
    if (!n)
      return 0;
    return (word(p + bit / 8) >> (bit % 8)) & mask(n);
  }
  bool compact_direct() const { return !b.empty() && b[0] == 0xd1; }
  bool compact_span() const { return !b.empty() && b[0] == 0xd2; }
  unsigned front_bytes() const {
    if (compact_direct())
      return 34;
    if (compact_span())
      return 25;
    require(b.size() >= 4 && std::memcmp(b.data(), "RKC1", 4) == 0);
    return 72;
  }
  unsigned off(unsigned s) const {
    require(s <= 15);
    if (compact_direct()) {
      if (!s)
        return 34;
      if (s <= 2)
        return 34 + u16(8);
      if (s <= 4)
        return u16(20);
      if (s <= 6)
        return u16(22);
      if (s <= 10)
        return u16(24);
      if (s <= 12)
        return u16(26);
      if (s == 13)
        return u16(28);
      if (s == 14)
        return u16(30);
      return u16(32);
    }
    if (compact_span()) {
      if (!s)
        return 25;
      if (s <= 3)
        return 25 + u16(6);
      if (s == 4)
        return u16(13);
      if (s == 5)
        return u16(15);
      if (s <= 9)
        return u16(17);
      if (s == 10)
        return u16(19);
      if (s <= 13)
        return u16(21);
      return u16(23);
    }
    return u16(40 + 2 * s);
  }
  void checksum() const {
    unsigned front = front_bytes();
    require(b.size() >= front + 12);
    unsigned end = off(15);
    require(end >= front && b.size() == end + 12);
    uint32_t x = 2166136261u;
    for (unsigned i = 0; i < end; i++)
      x = (x ^ b[i]) * 16777619u;
    uint32_t stored = 0;
    std::memcpy(&stored, b.data() + end, 4);
    require(x == stored);
    for (unsigned i = end + 4; i < b.size(); i++)
      require(b[i] == 0);
    for (unsigned i = 0; i < 15; i++)
      require(off(i) >= front && off(i) <= off(i + 1));
  }
};
struct BV {
  Wire w;
  unsigned p;
  unsigned n() const { return w.u16(p); }
  bool bit(unsigned i) const {
    require(i < n());
    return (w.b[p + 6 + i / 8] >> (i % 8)) & 1;
  }
  unsigned rank(unsigned i) const {
    require(i <= n() && (w.b[p + 4] & 1));
    unsigned block = i / 512, lut = p + 6 + (n() + 7) / 8, r = w.u16(lut + 2 * block);
    for (unsigned j = block * 8; j < i / 64; j++)
      r += std::popcount(w.word(p + 6 + 8 * j));
    if (i % 64)
      r += std::popcount(w.word(p + 6 + 8 * (i / 64)) & mask(i % 64));
    return r;
  }
};
struct TrustedTag {};
struct DirectRun8 {
  Wire w;
  explicit DirectRun8(Bytes b, TrustedTag) : w{b} {}
  explicit DirectRun8(Bytes b) : w{b} {
    w.checksum();
    if (w.compact_direct())
      require(!(b[1] & 0xe0));
    else
      require(!w.compact_span() && std::memcmp(b.data(), "RKC1", 4) == 0 && b[4] == 5 &&
              !(b[5] & 4) && b[37] == 8);
    require(w.off(1) == w.off(2)); // common POS explicitly removed by selected fixture format
    if (!w.compact_direct())
      require(b[6] == 0 || b[6] == 3);
    unsigned c = w.off(14);
    require(c + 8 <= b.size() && b[c] <= 56);
    unsigned sum = 0;
    for (unsigned j = 0; j < 5; j++)
      sum += b[c + 1 + j];
    require(sum == b[c]);
  }
  unsigned field(unsigned old) const {
    if (!w.compact_direct())
      return w.u16(old);
    switch (old) {
    case 8:
      return w.u16(2);
    case 10:
      return w.u16(4);
    case 12:
      return w.u16(6);
    case 16:
      return w.u16(8);
    case 38:
      return w.u16(10);
    case 20:
      return w.u16(12);
    case 22:
      return w.u16(14);
    case 24:
      return w.u16(16);
    case 26:
      return w.u16(18);
    default:
      require(false);
      return 0;
    }
  }
  bool implicit_terminal() const { return w.b[w.compact_direct() ? 1 : 5] & 1; }
  bool dense_root() const { return w.b[w.compact_direct() ? 1 : 5] & 2; }
  bool constant_output() const { return w.compact_direct() ? (w.b[1] & 4) : w.b[6] == 3; }
  bool root_is_run() const { return w.compact_direct() ? (w.b[1] & 8) : w.u16(28) != 65535; }
  bool has_targets() const { return w.compact_direct() ? (w.b[1] & 16) : w.u16(34) != 0; }
  unsigned n() const { return field(8); }
  unsigned root() const { return field(12); }
  bool final(unsigned id) const {
    if (implicit_terminal())
      return id == 0;
    unsigned c = w.off(14), rb = w.b[c];
    return w.get(w.off(2), size_t(id) * rb, 1);
  }
  struct Desc {
    unsigned edge, degree, out, label, run;
  };
  Desc desc(unsigned id) const {
    require(id < field(10));
    if (id == root() && !root_is_run())
      return {field(22), field(20), field(24), field(26), 65535};
    unsigned c = w.off(14), rb = w.b[c];
    size_t bit = size_t(id) * rb;
    U word = w.word(w.off(2) + bit / 8) >> (bit % 8);
    std::array<unsigned, 5> v{};
    for (unsigned j = 0; j < 5; j++) {
      unsigned width = w.b[c + 1 + j];
      v[j] = word & mask(width);
      word >>= width;
    }
    if (v[0] & 2)
      return {v[3], 1, v[1], v[2], 0};
    unsigned out = w.b[c + 5] ? v[4] : (implicit_terminal() ? v[2] - (id ? id - 1 : 0) : 0);
    return {v[2], v[1], out, v[3], 65535};
  }
  unsigned output(unsigned node, unsigned start, unsigned k) const {
    unsigned j = final(node) ? k : (k ? k - 1 : 0);
    if (!final(node) && !k)
      return 0;
    if (constant_output())
      return (j + 1) * field(38);
    return w.get(w.off(6), size_t(start + j) * field(38), field(38)) + 1;
  }
  unsigned child(unsigned edge) const {
    if (!has_targets())
      return 0;
    BV bv{w, w.off(4)};
    return bv.bit(edge) ? bv.rank(edge + 1) + 1 : 0;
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
    unsigned node = root(), sum = 0, next = n(), at = 0;
    while (at < q.size()) {
      auto d = desc(node);
      if (!d.degree)
        return g1 ? Range{sum, std::min(sum + 1, n())} : Range{next, next};
      if (d.run != 65535) {
        unsigned count = std::min<unsigned>(d.out, q.size() - at);
        int order = count ? std::memcmp(w.b.data() + w.off(10) + d.label, q.data() + at, count) : 0;
        if (order < 0)
          return {next, next};
        if (order > 0)
          return {sum, sum};
        at += count;
        if (count < d.out)
          return {sum, sum};
        node = d.edge;
        continue;
      }
      unsigned byte = (unsigned char)q[at], k = 0;
      bool hit = false;
      if (node == root() && dense_root()) {
        unsigned p = w.off(13);
        for (unsigned j = 0; j < byte / 64; j++)
          k += std::popcount(w.word(p + 8 * j));
        U word = w.word(p + 8 * (byte / 64));
        k += std::popcount(word & mask(byte % 64));
        hit = (word >> (byte % 64)) & 1;
      } else {
        unsigned p = w.off(12) + d.label, hi = d.degree;
        while (k < hi) {
          unsigned m = (k + hi) / 2;
          if (w.b[p + m] < byte)
            k = m + 1;
          else
            hi = m;
        }
        hit = k < d.degree && w.b[p + k] == byte;
      }
      if (k == d.degree)
        return {next, next};
      unsigned out = output(node, d.out, k);
      if (!hit)
        return {sum + out, sum + out};
      if (k + 1 < d.degree)
        next = sum + output(node, d.out, k + 1);
      sum += out;
      node = child(d.edge + k);
      at++;
    }
    return g1 && node == 0 ? Range{sum, std::min(sum + 1, n())} : Range{sum, sum};
  }
};
} // namespace cpp_trie
