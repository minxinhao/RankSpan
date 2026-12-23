#pragma once
#include "trie_build.hpp"
#include <numeric>
namespace grouped_locator {
using namespace std;
using U = uint64_t;
using BV = vector<uint8_t>;
using Bounds = pair<unsigned, unsigned>;
inline void ck(bool x, const char *s) {
  if (!x)
    throw runtime_error(s);
}
inline unsigned lcpv(string_view a, string_view b) {
  unsigned i = 0;
  while (i < a.size() && i < b.size() && a[i] == b[i])
    ++i;
  return i;
}
inline unsigned u16(span<const uint8_t> b, size_t p) {
  ck(p + 2 <= b.size(), "grouped u16");
  return b[p] | unsigned(b[p + 1]) << 8;
}
inline void put16(BV &b, unsigned x) {
  ck(x <= 65535, "grouped u16 overflow");
  b.push_back(x);
  b.push_back(x >> 8);
}
inline void set16(BV &b, size_t p, unsigned x) {
  ck(p + 2 <= b.size() && x <= 65535, "grouped set16");
  b[p] = x;
  b[p + 1] = x >> 8;
}
struct Groups {
  vector<unsigned> rank;
  vector<string> prefix;
};
inline Groups partition(const vector<string> &k, unsigned G) {
  Groups z;
  unsigned C = lcpv(k.front(), k.back());
  function<void(unsigned, unsigned, unsigned)> rec = [&](unsigned a, unsigned b, unsigned depth) {
    if (b - a <= G) {
      z.rank.push_back(a);
      z.prefix.push_back(k[a].substr(0, depth));
      return;
    }
    if (k[a].size() == depth) {
      z.rank.push_back(a);
      z.prefix.push_back(k[a]);
      ++a;
    }
    while (a < b) {
      unsigned e = a + 1;
      while (e < b && uint8_t(k[e][depth]) == uint8_t(k[a][depth]))
        ++e;
      rec(a, e, depth + 1);
      a = e;
    }
  };
  rec(0, k.size(), C);
  z.rank.push_back(k.size());
  for (unsigned i = 0; i < z.prefix.size(); ++i)
    ck(z.rank[i + 1] > z.rank[i] && z.rank[i + 1] - z.rank[i] <= G, "group capacity");
  return z;
}
inline int outside(string_view q, string_view p) {
  unsigned n = min(q.size(), p.size());
  int c = n ? memcmp(q.data(), p.data(), n) : 0;
  if (c < 0 || (!c && q.size() < p.size()))
    return -1;
  if (c > 0)
    return 1;
  return 0;
}
struct Parts {
  U head = 0, prefix = 0, content = 0, nav = 0, total = 0;
};
inline Parts trie_parts(const BV &b, unsigned kind) {
  cpp_trie::Wire w{b};
  w.checksum();
  Parts p;
  p.head = kind == 1 ? 46 : 37;
  p.prefix = w.off(1) - w.off(0);
  p.content = w.off(11) - w.off(10);
  if (kind == 1)
    p.content += w.off(13) - w.off(12) + w.off(14) - w.off(13);
  p.total = b.size();
  ck(p.head + p.prefix + p.content <= p.total, "parts");
  p.nav = p.total - p.head - p.prefix - p.content;
  return p;
}
struct Enc {
  unsigned kind = 0, G = 1, n = 0, m = 0;
  string owner;
  BV wire;
  Parts parts;
  Bounds query(string_view q) const {
    if (n < 2)
      return {0, n};
    if (kind && G == 1) {
      if (kind == 1)
        return cpp_trie::DirectRun8(wire, cpp_trie::TrustedTag{}).query(q, owner, true);
      return cpp_trie::SpanRadix8(wire, cpp_trie::TrustedTag{}).query(q, owner, true);
    }
    ck(wire.size() >= 12 && wire[0] == 0xe0 + kind && wire[1] == G && u16(wire, 2) == n &&
           u16(wire, 4) == m,
       "frame");
    unsigned C = u16(wire, 6);
    int s = outside(q, owner);
    if (s)
      return s < 0 ? Bounds{0, 0} : Bounds{n, n};
    q.remove_prefix(owner.size());
    string_view p((const char *)wire.data() + 12, C);
    s = outside(q, p);
    if (s)
      return s < 0 ? Bounds{0, 0} : Bounds{n, n};
    if (q == p)
      return {0, 0};
    q.remove_prefix(C);
    size_t rank_at = 12 + C, at = rank_at + (G == 1 ? 0 : 2 * (m + 1));
    auto rank = [&](unsigned i) {
      ck(i <= m, "rank map");
      return G == 1 ? i : u16(wire, rank_at + 2 * i);
    };
    if (!kind) {
      unsigned lo = 0, hi = m - 1;
      size_t chars = at + 2 * m;
      while (lo < hi) {
        unsigned mid = (lo + hi) / 2, a = u16(wire, at + 2 * mid),
                 z = u16(wire, at + 2 * (mid + 1));
        string_view sep((const char *)wire.data() + chars + a, z - a);
        if (sep <= q)
          lo = mid + 1;
        else
          hi = mid;
      }
      return {rank(lo), rank(lo + 1)};
    }
    if (m == 1)
      return {0, n};
    auto payload = span<const uint8_t>(wire).subspan(at);
    Bounds r = kind == 1 ? cpp_trie::DirectRun8(payload, cpp_trie::TrustedTag{}).query(q, "", true)
                         : cpp_trie::SpanRadix8(payload, cpp_trie::TrustedTag{}).query(q, "", true);
    return {rank(r.first), rank(r.second)};
  }
};
inline Enc encode(const vector<string> &keys, string owner, unsigned kind, unsigned G,
                  const Groups &groups) {
  Enc e;
  e.kind = kind;
  e.G = G;
  e.n = keys.size();
  e.m = groups.prefix.size();
  e.owner = std::move(owner);
  if (e.n < 2)
    return e;
  unsigned C = lcpv(keys.front(), keys.back());
  ck(C >= e.owner.size() && keys.front().starts_with(e.owner), "owner prefix");
  if (kind && G == 1) {
    e.wire = cpp_trie::build(keys, e.owner, kind - 1, true, cpp_trie::HeaderFormat::CompactV1);
    e.parts = trie_parts(e.wire, kind);
    return e;
  }
  e.wire.resize(12);
  e.wire[0] = 0xe0 + kind;
  e.wire[1] = G;
  set16(e.wire, 2, e.n);
  set16(e.wire, 4, e.m);
  set16(e.wire, 6, C - e.owner.size());
  e.wire.insert(e.wire.end(), keys.front().begin() + e.owner.size(), keys.front().begin() + C);
  e.parts.head = 12;
  e.parts.prefix = C - e.owner.size();
  if (G != 1) {
    for (auto r : groups.rank)
      put16(e.wire, r);
    e.parts.nav += 2 * groups.rank.size();
  }
  if (!kind) {
    vector<string> seps;
    for (unsigned i = 1; i < e.m; ++i) {
      auto &left = keys[groups.rank[i] - 1];
      auto &right = keys[groups.rank[i]];
      string sep = right.substr(0, lcpv(left, right) + 1);
      ck(left < sep && sep <= right && sep.size() >= C, "short separator contract");
      seps.push_back(sep.substr(C));
    }
    unsigned off = 0;
    put16(e.wire, 0);
    for (auto &s : seps) {
      off += s.size();
      put16(e.wire, off);
    }
    ck(off <= 65535, "separator bytes");
    for (auto &s : seps)
      e.wire.insert(e.wire.end(), s.begin(), s.end());
    e.parts.content = off;
    e.parts.nav += 2 * e.m;
  } else if (e.m >= 2) {
    auto payload = cpp_trie::build(groups.prefix, keys.front().substr(0, C), kind - 1, true,
                                   cpp_trie::HeaderFormat::CompactV1);
    auto p = trie_parts(payload, kind);
    e.parts.head += p.head;
    e.parts.prefix += p.prefix;
    e.parts.content += p.content;
    e.parts.nav += p.nav;
    e.wire.insert(e.wire.end(), payload.begin(), payload.end());
  }
  e.parts.total = e.wire.size();
  ck(e.parts.total == e.parts.head + e.parts.prefix + e.parts.content + e.parts.nav, "sum parts");
  for (unsigned j = 0; j < 4; ++j)
    e.wire[8 + j] = uint32_t(e.wire.size()) >> (8 * j);
  return e;
}
struct Reader {
  unsigned kind, G, n, m;
  string_view owner;
  span<const uint8_t> wire;
  Bounds query(string_view q) const {
    if (n < 2)
      return {0, n};
    if (kind && G == 1) {
      if (kind == 1)
        return cpp_trie::DirectRun8(wire, cpp_trie::TrustedTag{}).query(q, owner, true);
      return cpp_trie::SpanRadix8(wire, cpp_trie::TrustedTag{}).query(q, owner, true);
    }
    ck(wire.size() >= 12 && wire[0] == 0xe0 + kind && wire[1] == G && u16(wire, 2) == n &&
           u16(wire, 4) == m,
       "frame");
    unsigned C = u16(wire, 6);
    int s = outside(q, owner);
    if (s)
      return s < 0 ? Bounds{0, 0} : Bounds{n, n};
    q.remove_prefix(owner.size());
    string_view p((const char *)wire.data() + 12, C);
    s = outside(q, p);
    if (s)
      return s < 0 ? Bounds{0, 0} : Bounds{n, n};
    if (q == p)
      return {0, 0};
    q.remove_prefix(C);
    size_t rank_at = 12 + C, at = rank_at + (G == 1 ? 0 : 2 * (m + 1));
    auto rank = [&](unsigned i) {
      ck(i <= m, "rank map");
      return G == 1 ? i : u16(wire, rank_at + 2 * i);
    };
    if (!kind) {
      unsigned lo = 0, hi = m - 1;
      size_t chars = at + 2 * m;
      while (lo < hi) {
        unsigned mid = (lo + hi) / 2, a = u16(wire, at + 2 * mid),
                 z = u16(wire, at + 2 * (mid + 1));
        string_view sep((const char *)wire.data() + chars + a, z - a);
        if (sep <= q)
          lo = mid + 1;
        else
          hi = mid;
      }
      return {rank(lo), rank(lo + 1)};
    }
    if (m == 1)
      return {0, n};
    auto payload = span<const uint8_t>(wire).subspan(at);
    Bounds r = kind == 1 ? cpp_trie::DirectRun8(payload, cpp_trie::TrustedTag{}).query(q, "", true)
                         : cpp_trie::SpanRadix8(payload, cpp_trie::TrustedTag{}).query(q, "", true);
    return {rank(r.first), rank(r.second)};
  }
};

// Safe lower_bound lies in [lo,hi]; any equal key lies in [lo,max(lo+1,hi)).
inline Reader reader(span<const uint8_t> b, string_view owner) {
  ck(b.size() >= 12 && b[0] >= 0xe0 && b[0] <= 0xe2, "grouped tag");
  return Reader{unsigned(b[0] - 0xe0), b[1], u16(b, 2), u16(b, 4), owner, b};
}
inline unsigned fixed_header(span<const uint8_t> b) {
  auto r = reader(b, "");
  return 12 + ((r.kind && r.m >= 2) ? (r.kind == 1 ? 46 : 37) : 0);
}
inline void validate(span<const uint8_t> b, unsigned expected_kind, unsigned expected_g) {
  auto r = reader(b, "");
  ck(r.kind == expected_kind && r.G == expected_g && r.n >= 2 && r.n <= 2048 && r.m > 0 &&
         r.m <= r.n,
     "grouped geometry");
  uint32_t len = 0;
  memcpy(&len, b.data() + 8, 4);
  ck(len == b.size(), "grouped length");
  unsigned C = u16(b, 6);
  size_t at = 12 + C;
  ck(at <= b.size(), "grouped prefix");
  if (r.G != 1) {
    ck(at + 2 * (r.m + 1) <= b.size() && u16(b, at) == 0 && u16(b, at + 2 * r.m) == r.n,
       "grouped rank endpoints");
    for (unsigned i = 0; i < r.m; ++i)
      ck(u16(b, at + 2 * i) < u16(b, at + 2 * (i + 1)) &&
             u16(b, at + 2 * (i + 1)) - u16(b, at + 2 * i) <= r.G,
         "grouped rank width");
    at += 2 * (r.m + 1);
  } else
    ck(r.m == r.n, "grouped identity rank");
  if (!r.kind) {
    ck(at + 2 * r.m <= b.size() && u16(b, at) == 0, "separator offsets");
    unsigned last = 0;
    string_view previous;
    for (unsigned i = 1; i < r.m; ++i) {
      unsigned end = u16(b, at + 2 * i);
      ck(end > last && at + 2 * r.m + end <= b.size(), "separator bound");
      string_view v((const char *)b.data() + at + 2 * r.m + last, end - last);
      ck(i == 1 || previous < v, "separator order");
      previous = v;
      last = end;
    }
    ck(at + 2 * r.m + last == b.size(), "separator trailing bytes");
  } else if (r.m >= 2) {
    auto p = b.subspan(at);
    if (r.kind == 1) {
      cpp_trie::DirectRun8 v(p);
      ck(v.n() == r.m, "Direct grouped cardinality");
    } else {
      cpp_trie::SpanRadix8 v(p);
      ck(v.n() == r.m, "Span grouped cardinality");
    }
  } else
    ck(at == b.size(), "single-group payload");
}
} // namespace grouped_locator
