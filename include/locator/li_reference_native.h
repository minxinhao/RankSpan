#pragma once
#include <vector>
#include <string>
#include <string_view>
#include <algorithm>
#include <cmath>
#include <stdexcept>
#include <cstdint>
namespace index_bench::tree_extent::li_native::reference {
using namespace std;
using U = uint64_t;
using W = __uint128_t;
using V = vector<uint8_t>;
using B = pair<int, int>;
inline void check(bool x, const char *m = "check") {
  if (!x)
    throw runtime_error(m);
}
inline U u64(const uint8_t *p) {
  U v = 0;
  for (int i = 0; i < 8; i++)
    v |= U(p[i]) << (8 * i);
  return v;
}
inline unsigned u32(const uint8_t *p) {
  unsigned v = 0;
  for (int i = 0; i < 4; i++)
    v |= unsigned(p[i]) << (8 * i);
  return v;
}
inline void put(V &b, size_t p, U x, int n) {
  check(p + n <= b.size());
  for (int i = 0; i < n; i++)
    b[p + i] = x >> (8 * i);
}
inline void append(V &b, U x, int n) {
  size_t p = b.size();
  b.resize(p + n);
  put(b, p, x, n);
}
inline string lcp0(const vector<string> &ks) {
  size_t c = 0;
  while (c < min(ks.front().size(), ks.back().size()) && ks.front()[c] == ks.back()[c])
    c++;
  return ks.front().substr(0, c);
}
inline U project(string_view q, int mode) {
  if (mode == 7) {
    U x = 0;
    for (int i = 0; i < 7; i++)
      x = x * 512 + (i < int(q.size()) ? int((uint8_t)q[i]) + 1 : 0);
    return x;
  }
  double x = 0;
  for (size_t i = q.size(); i-- > 0;)
    x = (double((uint8_t)q[i]) + 1.0 + x) / 257.0;
  double scaled = ldexp(x, 61);
  check(isfinite(x) && x >= 0 && x <= 1 && scaled == floor(scaled), "coordinate scaling");
  return U(scaled);
}
struct Model {
  V b;
  int mode, n, eps, over, under;
  vector<U> xs;
  int knots, collision;
  Model(const vector<string> &ks, int md, int e) : mode(md), n(ks.size()), eps(e) {
    string C = lcp0(ks);
    for (auto &k : ks)
      xs.push_back(project(string_view(k).substr(C.size()), mode));
    check(is_sorted(xs.begin(), xs.end()), "projection reversal");
    collision = 0;
    for (int i = 0; i < n;) {
      int j = i + 1;
      while (j < n && xs[j] == xs[i])
        j++;
      collision = max(collision, j - i);
      i = j;
    }
    vector<U> x = xs;
    for (U v : xs)
      if (v)
        x.push_back(v - 1);
    sort(x.begin(), x.end());
    x.erase(unique(x.begin(), x.end()), x.end());
    int M = x.size();
    vector<int> y;
    for (U t : x)
      y.push_back(upper_bound(xs.begin(), xs.end(), t) - xs.begin());
    vector<int> d(M, M + 1), prev(M, -1);
    d[0] = 0;
    for (int i = 0; i < M - 1; i++) {
      int ln = 0, un = 0;
      U ld = 1, ud = 1;
      bool have = false;
      for (int j = i + 1; j < M; j++) {
        U dx = x[j] - x[i];
        int dy = y[j] - y[i], a = dy - e, z = dy + e + 1;
        if (a > 0 && W(a) * ld > W(ln) * dx) {
          ln = a;
          ld = dx;
        }
        if (!have || W(z) * ud < W(un) * dx) {
          un = z;
          ud = dx;
          have = true;
        }
        if (W(ln) * ud >= W(un) * ld)
          break;
        if (W(dy) * ld >= W(ln) * dx && W(dy) * ud < W(un) * dx && d[i] + 1 < d[j]) {
          d[j] = d[i] + 1;
          prev[j] = i;
        }
      }
    }
    vector<int> ids{M - 1};
    while (ids.back() > 0) {
      check(prev[ids.back()] >= 0, "DP path");
      ids.push_back(prev[ids.back()]);
    }
    reverse(ids.begin(), ids.end());
    knots = ids.size();
    b.resize(32);
    U hd[] = {0x33494c42u, U(n), C.size(), U(mode), U(knots), 0, 0, U(e)};
    for (int i = 0; i < 8; i++)
      put(b, 4 * i, hd[i], 4);
    b.insert(b.end(), C.begin(), C.end());
    for (int i : ids) {
      append(b, x[i], 8);
      append(b, y[i], 4);
    }
    over = under = 0;
    for (int i = 0; i < M; i++) {
      int p = predict(x[i]);
      over = max(over, p - y[i]);
      under = max(under, y[i] - p);
    }
    check(over <= e && under <= e, "epsilon");
    put(b, 20, over, 4);
    put(b, 24, under, 4);
  }
  Model(V blob) : b(std::move(blob)) {
    n = u32(b.data() + 4);
    mode = u32(b.data() + 12);
    knots = u32(b.data() + 16);
    over = u32(b.data() + 20);
    under = u32(b.data() + 24);
    eps = u32(b.data() + 28);
    collision = 0;
  }
  int predict(U x) const {
    auto a = b.data() + 32 + u32(b.data() + 8);
    if (x < u64(a))
      return 0;
    if (x > u64(a + 12 * (knots - 1)))
      return n;
    int l = 0, h = knots;
    while (l < h) {
      int m = (l + h) / 2;
      if (u64(a + 12 * m) <= x)
        l = m + 1;
      else
        h = m;
    }
    int j = l - 1;
    U left = u64(a + 12 * j);
    int y = u32(a + 12 * j + 8);
    if (j == knots - 1)
      return y;
    U right = u64(a + 12 * (j + 1));
    int yy = u32(a + 12 * (j + 1) + 8);
    return y + int(W(x - left) * (yy - y) / (right - left));
  }
  B query(string_view q) const {
    int cl = u32(b.data() + 8);
    string_view C((char *)b.data() + 32, cl);
    if (q.size() < C.size() || q.substr(0, C.size()) != C || q == C) {
      int r = q <= C ? 0 : n;
      return {r, r};
    }
    U x = project(q.substr(cl), mode);
    auto a = b.data() + 32 + cl;
    if (x < u64(a))
      return {0, 0};
    if (x > u64(a + 12 * (knots - 1)))
      return {n, n};
    return {max(0, (x ? predict(x - 1) : 0) - over), min(n, predict(x) + under)};
  }
};
} // namespace index_bench::tree_extent::li_native::reference
