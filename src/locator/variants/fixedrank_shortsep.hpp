#pragma once
#include "grouped_locator.hpp"
namespace fixedrank_shortsep {
using namespace std;
using BV = vector<uint8_t>;
using Bounds = pair<unsigned, unsigned>;
using grouped_locator::ck;
using grouped_locator::lcpv;
using grouped_locator::outside;
using grouped_locator::put16;
using grouped_locator::set16;
using grouped_locator::u16;
inline BV build(const vector<string> &keys, string_view owner) {
  ck(keys.size() >= 2 && keys.size() <= 2048 && is_sorted(keys.begin(), keys.end()) &&
         adjacent_find(keys.begin(), keys.end()) == keys.end(),
     "fixedrank keys");
  unsigned n = keys.size(), m = (n + 4) / 5, C = lcpv(keys.front(), keys.back());
  ck(C >= owner.size() && keys.front().starts_with(owner), "fixedrank owner");
  BV b(12);
  b[0] = 0xf0;
  b[1] = 5;
  set16(b, 2, n);
  set16(b, 4, m);
  set16(b, 6, C - owner.size());
  b.insert(b.end(), keys.front().begin() + owner.size(), keys.front().begin() + C);
  if (m > 1) {
    vector<string> seps;
    unsigned off = 0;
    put16(b, 0);
    for (unsigned j = 1; j < m; ++j) {
      auto &x = keys[j * 5 - 1];
      auto &y = keys[j * 5];
      string s = y.substr(0, lcpv(x, y) + 1);
      ck(x < s && s <= y && s.size() >= C, "fixedrank separator");
      seps.push_back(s.substr(C));
      off += seps.back().size();
      put16(b, off);
    }
    for (auto &s : seps)
      b.insert(b.end(), s.begin(), s.end());
  }
  for (unsigned j = 0; j < 4; ++j)
    b[8 + j] = uint32_t(b.size()) >> (8 * j);
  return b;
}
inline void validate(span<const uint8_t> b) {
  ck(b.size() >= 12 && b[0] == 0xf0 && b[1] == 5, "fixedrank frame");
  unsigned n = u16(b, 2), m = u16(b, 4), C = u16(b, 6);
  ck(n >= 2 && n <= 2048 && m == (n + 4) / 5, "fixedrank cardinality");
  uint32_t len = 0;
  memcpy(&len, b.data() + 8, 4);
  ck(len == b.size(), "fixedrank length");
  size_t at = 12 + C;
  ck(at <= b.size(), "fixedrank prefix");
  if (m == 1) {
    ck(at == b.size(), "fixedrank single group");
    return;
  }
  ck(at + 2 * m <= b.size() && u16(b, at) == 0, "fixedrank offset directory");
  unsigned last = 0;
  string_view previous;
  for (unsigned i = 1; i < m; ++i) {
    unsigned end = u16(b, at + 2 * i);
    ck(end > last && at + 2 * m + end <= b.size(), "fixedrank separator bound");
    string_view s((const char *)b.data() + at + 2 * m + last, end - last);
    ck(i == 1 || previous < s, "fixedrank separator order");
    previous = s;
    last = end;
  }
  ck(at + 2 * m + last == b.size(), "fixedrank trailing bytes");
}
inline Bounds query(span<const uint8_t> b, string_view q, string_view owner) {
  ck(b.size() >= 12 && b[0] == 0xf0 && b[1] == 5, "fixedrank query frame");
  unsigned n = u16(b, 2), m = u16(b, 4), C = u16(b, 6);
  int s = outside(q, owner);
  if (s)
    return s < 0 ? Bounds{0, 0} : Bounds{n, n};
  q.remove_prefix(owner.size());
  string_view p((const char *)b.data() + 12, C);
  s = outside(q, p);
  if (s)
    return s < 0 ? Bounds{0, 0} : Bounds{n, n};
  if (q == p)
    return {0, 0};
  q.remove_prefix(C);
  if (m == 1)
    return {0, n};
  size_t at = 12 + C, chars = at + 2 * m;
  unsigned lo = 0, hi = m - 1;
  while (lo < hi) {
    unsigned mid = (lo + hi) / 2, a = u16(b, at + 2 * mid), z = u16(b, at + 2 * (mid + 1));
    string_view sep((const char *)b.data() + chars + a, z - a);
    if (sep <= q)
      lo = mid + 1;
    else
      hi = mid;
  }
  return {lo * 5, min(n, (lo + 1) * 5)};
}
} // namespace fixedrank_shortsep
