
// Candidate A/B: internal-node preorder, absolute split rank, packed bit anchors.
// No production layout changes. No persistent expanded nodes in query views.
struct RangeEncoded {
  Bytes b;
  uint64_t split_bytes = 0, length_bytes = 0, path_bytes = 0, anchor_bytes = 0;
};
RangeEncoded range_build(const vector<string> &keys, string_view owner, const Bytes &ac, bool blind,
                         unsigned stride = 8) {
  unsigned n = keys.size(), C = get(ac, 12);
  ck(n >= 2 && n < 65536 && C >= owner.size());
  struct Node {
    unsigned lo, hi, s, d, run;
  };
  vector<Node> nodes;
  function<void(unsigned, unsigned, unsigned)> visit = [&](unsigned lo, unsigned hi, unsigned d) {
    if (hi - lo == 1)
      return;
    unsigned split = d;
    while (bit(string_view(keys[lo]).substr(C), split) ==
           bit(string_view(keys[hi - 1]).substr(C), split)) {
      ++split;
      ck(split < 9 * (keys[hi - 1].size() + 1));
    }
    unsigned s = lo;
    while (s < hi && !bit(string_view(keys[s]).substr(C), split))
      ++s;
    ck(lo < s && s < hi);
    nodes.push_back({lo, hi, s, d, split - d});
    visit(lo, s, split + 1);
    visit(s, hi, split + 1);
  };
  visit(0, n, 0);
  ck(nodes.size() == n - 1);
  BitWriter splits, lens, paths, anchors;
  vector<unsigned> lp, pp;
  unsigned sw = bit_width(n - 2);
  for (unsigned i = 0; i < nodes.size(); i++) {
    auto a = nodes[i];
    if (a.s - a.lo > 1)
      ck(nodes.at(i + 1).lo == a.lo && nodes.at(i + 1).hi == a.s);
    if (a.hi - a.s > 1)
      ck(nodes.at(i + a.s - a.lo).lo == a.s && nodes.at(i + a.s - a.lo).hi == a.hi);
    lp.push_back(lens.n);
    pp.push_back(paths.n);
    splits.add(a.s - 1, sw);
    lens.gamma(a.run + 1);
    if (!blind)
      for (unsigned j = 0; j < a.run; j++)
        paths.add(bit(string_view(keys[a.lo]).substr(C), a.d + j), 1);
  }
  ck(lens.n < UINT32_MAX && paths.n < UINT32_MAX);
  unsigned lw = bit_width(unsigned(lens.n)), pw = bit_width(unsigned(paths.n));
  for (unsigned i = stride; i < nodes.size(); i += stride) {
    anchors.add(lp[i], lw);
    if (!blind)
      anchors.add(pp[i], pw);
  }
  RangeEncoded e;
  e.b.resize(16);
  auto put16 = [&](unsigned at, unsigned v) {
    ck(v < 65536);
    e.b[at] = v;
    e.b[at + 1] = v >> 8;
  };
  put16(0, n);
  put16(2, C - owner.size());
  put(e.b, 4, lens.n);
  put(e.b, 8, paths.n);
  e.b[12] = stride;
  e.b[13] = blind ? 66 : 65;
  e.b.insert(e.b.end(), keys[0].begin() + owner.size(), keys[0].begin() + C);
  for (auto *a : {&splits.b, &lens.b, &paths.b, &anchors.b})
    e.b.insert(e.b.end(), a->begin(), a->end());
  e.split_bytes = splits.b.size();
  e.length_bytes = lens.b.size();
  e.path_bytes = paths.b.size();
  e.anchor_bytes = anchors.b.size();
  return e;
}
struct RangeView {
  span<const unsigned char> b, sv, lv, pv, av;
  unsigned n, M, L, P, sw, lw, pw, stride;
  bool blind;
  DirectPrefix prefix;
  RangeView(span<const unsigned char> x, string_view owner)
      : b(x), n(g16(b, 0)), M(n - 1), L(get(b, 4)), P(get(b, 8)), sw(bit_width(n - 2)),
        lw(bit_width(L)), pw(bit_width(P)), stride(b[12]), blind(b[13] == 66),
        prefix{owner, string_view((const char *)b.data() + 16, g16(b, 2)), n} {
    ck(n >= 2 && stride == 8 && (b[13] == 65 || b[13] == 66) && (!blind || P == 0));
    size_t off = 16 + g16(b, 2);
    auto take = [&](size_t bytes) {
      ck(off + bytes <= b.size());
      auto a = b.subspan(off, bytes);
      off += bytes;
      return a;
    };
    sv = take((size_t(M) * sw + 7) / 8);
    lv = take((L + 7) / 8);
    pv = take((P + 7) / 8);
    av = take((size_t((M - 1) / stride) * (lw + pw) + 7) / 8);
    ck(off == b.size());
  }
  struct Location {
    unsigned run, path;
  };
  Location locate(unsigned i) const {
    ck(i < M);
    unsigned block = i / stride, lp = 0, pp = 0;
    if (block) {
      size_t pos = size_t(block - 1) * (lw + pw);
      lp = fastbits(av, pos, lw);
      if (pw)
        pp = fastbits(av, pos + lw, pw);
    }
    FastReader reader(lv, L);
    reader.n = lp;
    for (unsigned j = block * stride; j < i; j++) {
      unsigned run = reader.gamma() - 1;
      if (!blind)
        pp += run;
    }
    unsigned run = reader.gamma() - 1;
    if (!blind)
      ck(size_t(pp) + run <= P);
    return {run, pp};
  }
};
