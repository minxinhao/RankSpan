// Direct final-flat emission. Same preorder, split ranks and literal paths as
// range_build -> gamma lengths -> FlatRangeView, without intermediate streams.
RangeEncoded flat_build_direct(const vector<string> &keys, string_view owner, const Bytes &seed,
                               bool blind) {
  const unsigned n = keys.size(), C = get(seed, 12);
  ck(n >= 2 && n < 65536 && C >= owner.size() && C - owner.size() < 65536);
  struct Node {
    unsigned lo, s, d, run;
  };
  vector<Node> nodes;
  nodes.reserve(n - 1);
  unsigned maxrun = 0;
  uint64_t path_bits = 0;
  function<void(unsigned, unsigned, unsigned)> visit = [&](unsigned lo, unsigned hi, unsigned d) {
    if (hi - lo == 1)
      return;
    const auto &a = keys[lo];
    const auto &b = keys[hi - 1];
    unsigned j = C + d / 9;
    while (j < min(a.size(), b.size()) && a[j] == b[j])
      ++j;
    const unsigned x = (j < a.size() ? unsigned(uint8_t(a[j])) + 1 : 0) ^
                       (j < b.size() ? unsigned(uint8_t(b[j])) + 1 : 0);
    ck(x != 0);
    const unsigned split = (j - C) * 9 + countl_zero(x) - 23;
    ck(split >= d);
    unsigned left = lo, right = hi;
    while (left < right) {
      unsigned mid = left + (right - left) / 2;
      if (bit(string_view(keys[mid]).substr(C), split))
        right = mid;
      else
        left = mid + 1;
    }
    const unsigned middle = left;
    ck(lo < middle && middle < hi);
    const unsigned run = split - d;
    maxrun = max(maxrun, run);
    path_bits += run;
    nodes.push_back({lo, middle, d, run});
    visit(lo, middle, split + 1);
    visit(middle, hi, split + 1);
  };
  visit(0, n, 0);
  ck(nodes.size() == n - 1 && path_bits < UINT32_MAX);
  const unsigned sw = bit_width(n - 2), rw = bit_width(maxrun), P = blind ? 0 : unsigned(path_bits),
                 pw = bit_width(P);
  BitWriter splits, lengths, paths, anchors;
  unsigned path = 0;
  for (unsigned i = 0; i < nodes.size(); ++i) {
    auto node = nodes[i];
    splits.add(node.s - 1, sw);
    lengths.add(node.run, rw);
    if (!blind) {
      if (i && i % 8 == 0)
        anchors.add(path, pw);
      for (unsigned j = 0; j < node.run; ++j)
        paths.add(bit(string_view(keys[node.lo]).substr(C), node.d + j), 1);
    }
    path += node.run;
  }
  RangeEncoded out;
  out.b.resize(16);
  out.b[0] = n;
  out.b[1] = n >> 8;
  out.b[2] = C - owner.size();
  out.b[3] = (C - owner.size()) >> 8;
  put(out.b, 4, maxrun);
  put(out.b, 8, P);
  out.b[12] = 8;
  out.b[13] = blind ? 68 : 67;
  out.b.insert(out.b.end(), keys[0].begin() + owner.size(), keys[0].begin() + C);
  for (auto *p : {&splits.b, &lengths.b, &paths.b, &anchors.b})
    out.b.insert(out.b.end(), p->begin(), p->end());
  out.split_bytes = splits.b.size();
  out.length_bytes = lengths.b.size();
  out.path_bytes = paths.b.size();
  out.anchor_bytes = anchors.b.size();
  return out;
}

// One-factor follow-up: packed fixed-width run lengths; no new branching semantics.
RangeEncoded flat_build(const vector<string> &keys, string_view owner, const Bytes &ac,
                        bool blind) {
  auto old = range_build(keys, owner, ac, false);
  RangeView v(old.b, owner);
  unsigned maxrun = 0;
  vector<unsigned> runs;
  for (unsigned i = 0; i < v.M; i++) {
    auto x = v.locate(i);
    runs.push_back(x.run);
    maxrun = max(maxrun, x.run);
  }
  unsigned rw = bit_width(maxrun), P = blind ? 0 : v.P, pw = bit_width(P);
  BitWriter lengths, anchors;
  unsigned path = 0;
  for (unsigned i = 0; i < v.M; i++) {
    if (!blind && i && i % 8 == 0)
      anchors.add(path, pw);
    lengths.add(runs[i], rw);
    path += runs[i];
  }
  ck(path == v.P);
  RangeEncoded e;
  e.b.resize(16);
  e.b[0] = v.n;
  e.b[1] = v.n >> 8;
  unsigned C = g16(old.b, 2);
  e.b[2] = C;
  e.b[3] = C >> 8;
  put(e.b, 4, maxrun);
  put(e.b, 8, P);
  e.b[12] = 8;
  e.b[13] = blind ? 68 : 67;
  e.b.insert(e.b.end(), old.b.begin() + 16, old.b.begin() + 16 + C);
  e.b.insert(e.b.end(), v.sv.begin(), v.sv.end());
  e.b.insert(e.b.end(), lengths.b.begin(), lengths.b.end());
  if (!blind)
    e.b.insert(e.b.end(), v.pv.begin(), v.pv.end());
  e.b.insert(e.b.end(), anchors.b.begin(), anchors.b.end());
  e.split_bytes = v.sv.size();
  e.length_bytes = lengths.b.size();
  e.path_bytes = blind ? 0 : v.pv.size();
  e.anchor_bytes = anchors.b.size();
  return e;
}
struct FlatRangeView {
  span<const unsigned char> b, sv, rv, pv, av;
  unsigned n, M, P, sw, rw, pw;
  bool blind;
  DirectPrefix prefix;
  FlatRangeView(span<const unsigned char> x, string_view owner)
      : b(x), n(g16(b, 0)), M(n - 1), P(get(b, 8)), sw(bit_width(n - 2)), rw(bit_width(get(b, 4))),
        pw(bit_width(P)), blind(b[13] == 68),
        prefix{owner, string_view((const char *)b.data() + 16, g16(b, 2)), n} {
    ck(n >= 2 && b[12] == 8 && (b[13] == 67 || b[13] == 68) && (!blind || P == 0));
    size_t off = 16 + g16(b, 2);
    auto take = [&](size_t bytes) {
      ck(off + bytes <= b.size());
      auto a = b.subspan(off, bytes);
      off += bytes;
      return a;
    };
    sv = take((size_t(M) * sw + 7) / 8);
    rv = take((size_t(M) * rw + 7) / 8);
    pv = take((P + 7) / 8);
    av = take(blind ? 0 : (size_t((M - 1) / 8) * pw + 7) / 8);
    ck(off == b.size());
  }
  struct Location {
    unsigned run, path;
  };
  Location locate(unsigned i) const {
    ck(i < M);
    unsigned run = fastbits(rv, size_t(i) * rw, rw), path = 0;
    if (!blind) {
      unsigned block = i / 8;
      if (block)
        path = fastbits(av, size_t(block - 1) * pw, pw);
      for (unsigned j = block * 8; j < i; j++)
        path += fastbits(rv, size_t(j) * rw, rw);
      ck(size_t(path) + run <= P);
    }
    return {run, path};
  }
};
