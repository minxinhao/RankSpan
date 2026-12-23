#pragma once
// Build shared and complemented record planes for the columnar locator.
#include <array>
#include <cstdint>
#include <span>
#include <vector>
#include <string>
#include <string_view>
#include <map>
#include <functional>
#include <algorithm>
#include <bit>
#include <stdexcept>
#include <cstring>
namespace ac_dynamic {
using Bytes = std::vector<unsigned char>;
using Plane = std::array<uint64_t, 32>;
inline void need(bool x) {
  if (!x)
    throw std::runtime_error("AC invariant");
}
inline unsigned bit(std::string_view s, unsigned d) {
  unsigned k = d / 9;
  unsigned c = k < s.size() ? unsigned((unsigned char)s[k]) + 1 : 0;
  return (c >> (8 - d % 9)) & 1;
}
inline void put(Bytes &b, size_t off, uint32_t x) {
  for (int i = 0; i < 4; i++)
    b[off + i] = x >> (8 * i);
}
inline unsigned get(std::span<const unsigned char> b, size_t off) {
  need(off + 4 <= b.size());
  unsigned x = 0;
  for (int i = 0; i < 4; i++)
    x |= unsigned(b[off + i]) << (8 * i);
  return x;
}
inline unsigned bits(std::span<const unsigned char> b, size_t off, unsigned w) {
  unsigned x = 0;
  for (unsigned i = 0; i < w; i++)
    x |= ((b[(off + i) / 8] >> ((off + i) % 8)) & 1) << i;
  return x;
}
inline void setbits(Bytes &b, size_t off, unsigned x, unsigned w) {
  for (unsigned i = 0; i < w; i++)
    b[(off + i) / 8] |= ((x >> i) & 1) << ((off + i) % 8);
}
inline Plane all(unsigned n) {
  Plane p{};
  for (unsigned i = 0; i < n; i++)
    p[i / 64] |= 1ULL << (i % 64);
  return p;
}
inline unsigned count(Plane p) {
  unsigned x = 0;
  for (auto w : p)
    x += std::popcount(w);
  return x;
}
inline unsigned first(Plane p) {
  for (unsigned i = 0; i < 32; i++)
    if (p[i])
      return i * 64 + std::countr_zero(p[i]);
  throw std::runtime_error("empty plane");
}
inline Bytes build(const std::vector<std::string> &keys, unsigned G) {
  unsigned n = keys.size();
  need(n && n <= 2048 && G);
  need(std::is_sorted(keys.begin(), keys.end()));
  need(std::adjacent_find(keys.begin(), keys.end()) == keys.end());
  unsigned cl = 0;
  while (cl < std::min(keys.front().size(), keys.back().size()) &&
         keys.front()[cl] == keys.back()[cl])
    cl++;
  std::vector<unsigned> exits(n);
  std::function<void(unsigned, unsigned, unsigned)> cut = [&](unsigned lo, unsigned hi,
                                                              unsigned d) {
    if (hi - lo <= G) {
      for (unsigned i = lo; i < hi; i++)
        exits[i] = d;
      return;
    }
    unsigned mid = lo;
    while (mid < hi && !bit(std::string_view(keys[mid]).substr(cl), d))
      ++mid;
    need(d < 9 * (keys.back().size() + 1) + 65536);
    if (mid > lo)
      cut(lo, mid, d + 1);
    if (mid < hi)
      cut(mid, hi, d + 1);
  };
  cut(0, n, 0);
  unsigned D = *std::max_element(exits.begin(), exits.end()), db = (D + 7) / 8;
  Plane a = all(n);
  Bytes flags(db), constants(db);
  std::vector<Plane> planes;
  std::vector<unsigned> codes;
  for (unsigned d = 0; d < D; d++) {
    Plane active{}, values{};
    for (unsigned i = 0; i < n; i++)
      if (d < exits[i]) {
        active[i / 64] |= 1ULL << (i % 64);
        if (bit(std::string_view(keys[i]).substr(cl), d))
          values[i / 64] |= 1ULL << (i % 64);
      }
    if (count(values) == 0 || values == active) {
      if (count(values))
        constants[d / 8] |= 1 << (d % 8);
      continue;
    }
    flags[d / 8] |= 1 << (d % 8);
    unsigned id = planes.size(), flip = 0;
    for (unsigned j = 0; j < planes.size(); j++) {
      bool same = true, inverse = true;
      for (unsigned w = 0; w < 32; w++) {
        same &= (planes[j][w] & active[w]) == values[w];
        inverse &= ((~planes[j][w]) & active[w]) == values[w];
      }
      if (same || inverse) {
        id = j;
        flip = !same;
        break;
      }
    }
    if (id == planes.size())
      planes.push_back(values);
    codes.push_back(2 * id + flip);
  }
  unsigned width = planes.empty() ? 0 : std::bit_width(unsigned(2 * planes.size() - 1)),
           wb = (n + 7) / 8;
  size_t idbase = 32 + cl + 2 * db, planebase = idbase + (codes.size() * width + 7) / 8;
  Bytes b(planebase + planes.size() * wb);
  put(b, 0, 0x32434d41);
  put(b, 4, n);
  put(b, 8, G);
  put(b, 12, cl);
  put(b, 16, D);
  put(b, 20, planes.size());
  put(b, 24, codes.size());
  put(b, 28, width);
  std::copy_n(keys[0].begin(), cl, b.begin() + 32);
  std::copy(flags.begin(), flags.end(), b.begin() + 32 + cl);
  std::copy(constants.begin(), constants.end(), b.begin() + 32 + cl + db);
  for (unsigned i = 0; i < codes.size(); i++)
    setbits(b, idbase * 8 + i * width, codes[i], width);
  for (unsigned j = 0; j < planes.size(); j++)
    for (unsigned i = 0; i < wb; i++)
      b[planebase + j * wb + i] = planes[j][i / 8] >> (8 * (i % 8));
  return b;
}
} // namespace ac_dynamic
