#ifndef DMINDEX_CODEC_READER_ONLY
struct PathDictBuild {
  Bytes b;
  unsigned raw_bits = 0, unique_bits = 0, templates = 0, chosen_iw = 0;
};
PathDictBuild pathdict_build(const vector<string> &keys, string_view owner, const Bytes &original,
                             bool share = true) {
  const char *mode = std::getenv("DMINDEX_COMPACT_BUILD_FAST");
  auto a = mode && std::string_view(mode) == "flat"
               ? flat_build_direct(keys, owner, original, false)
               : flat_build(keys, owner, original, false);
  FlatRangeView av(a.b, owner);
  vector<string> paths(av.M);
  vector<unsigned> runs(av.M);
  for (unsigned i = 0; i < av.M; i++) {
    auto x = av.locate(i);
    runs[i] = x.run;
    paths[i].resize(x.run);
    for (unsigned j = 0; j < x.run; j++)
      paths[i][j] = char(fastbits(av.pv, x.path + j, 1));
  }
  const auto *fast_env = std::getenv("DMINDEX_COMPACT_BUILD_FAST");
  const bool fast =
      fast_env && (std::string_view(fast_env) == "1" || std::string_view(fast_env) == "hist" ||
                   std::string_view(fast_env) == "flat");
  std::array<unsigned, 17> length_count{}, length_bits{};
  unsigned activeT = 0, activeU = 0;
  if (fast) {
    std::map<string_view, unsigned> distinct;
    for (unsigned i = 0; i < av.M; ++i)
      if (runs[i] && (!share || distinct.emplace(paths[i], 0).second)) {
        ++activeT;
        activeU += runs[i];
        if (runs[i] <= 16) {
          ++length_count[runs[i]];
          length_bits[runs[i]] += runs[i];
        }
      }
  }
  unsigned bestw = 0, bestT = 0, bestU = 0;
  size_t best = SIZE_MAX;
  for (unsigned iw = 0; iw <= 16; iw++) {
    unsigned T = 0, U = 0;
    if (fast) {
      if (iw) {
        activeT -= length_count[iw];
        activeU -= length_bits[iw];
      }
      T = activeT;
      U = activeU;
    } else {
      map<string_view, unsigned> dict;
      for (unsigned i = 0; i < av.M; i++)
        if (runs[i] > iw) {
          if (!share || dict.emplace(paths[i], T).second) {
            T++;
            U += runs[i];
          }
        }
    }
    if (T > (1u << iw) || T >= 65536)
      continue;
    size_t bytes = 16 + g16(a.b, 2) + (size_t(av.M) * (av.sw + av.rw + iw) + 7) / 8 +
                   (size_t(T) * bit_width(U) + 7) / 8 + (U + 7) / 8;
    if (bytes < best) {
      best = bytes;
      bestw = iw;
      bestT = T;
      bestU = U;
    }
  }
  ck(best != SIZE_MAX);
  map<string_view, unsigned> dict;
  vector<string_view> templates;
  vector<unsigned> codes(av.M);
  for (unsigned i = 0; i < av.M; i++) {
    if (runs[i] <= bestw) {
      unsigned code = 0;
      for (unsigned j = 0; j < runs[i]; j++)
        code |= unsigned((unsigned char)paths[i][j]) << j;
      codes[i] = code;
    } else if (!share) {
      codes[i] = templates.size();
      templates.push_back(paths[i]);
    } else {
      auto [it, inserted] = dict.emplace(paths[i], templates.size());
      if (inserted)
        templates.push_back(paths[i]);
      codes[i] = it->second;
    }
  }
  ck(templates.size() == bestT);
  BitWriter field, pool, offset;
  for (unsigned i = 0; i < av.M; i++) {
    field.add(fastbits(av.sv, size_t(i) * av.sw, av.sw), av.sw);
    field.add(runs[i], av.rw);
    field.add(codes[i], bestw);
  }
  for (auto s : templates) {
    offset.add(pool.n, bit_width(bestU));
    for (unsigned char v : s)
      pool.add(v, 1);
  }
  ck(pool.n == bestU);
  PathDictBuild out;
  out.raw_bits = av.P;
  out.unique_bits = bestU;
  out.templates = bestT;
  out.chosen_iw = bestw;
  out.b.resize(16);
  out.b[0] = av.n;
  out.b[1] = av.n >> 8;
  unsigned C = g16(a.b, 2);
  out.b[2] = C;
  out.b[3] = C >> 8;
  put(out.b, 4, get(a.b, 4));
  put(out.b, 8, bestU);
  out.b[12] = bestw;
  out.b[13] = 74;
  out.b[14] = bestT;
  out.b[15] = bestT >> 8;
  out.b.insert(out.b.end(), a.b.begin() + 16, a.b.begin() + 16 + C);
  for (auto *p : {&field.b, &offset.b, &pool.b})
    out.b.insert(out.b.end(), p->begin(), p->end());
  ck(out.b.size() == best);
  return out;
}
#endif

struct PathDictView {
  span<const unsigned char> b, fields, offsets, pool, escape_masks, escape_ranks, escape_values;
  unsigned n, M, sw, rw, iw, T, pool_bits, ow, split_bits, stride, escape_count = 0;
  bool relative;
  DirectPrefix prefix;
  PathDictView(span<const unsigned char> x, string_view owner)
      : b(x), n(g16(b, 0)), M(n - 1), sw(bit_width(n - 2)), rw(bit_width(get(b, 4))), iw(b[12]),
        T(g16(b, 14)), pool_bits(get(b, 8)), ow(bit_width(pool_bits)), split_bits(sw),
        stride(sw + rw + iw), relative(b[13] == 75),
        prefix{owner, string_view((const char *)b.data() + 16, g16(b, 2)), n} {
    ck(n >= 2 && (b[13] == 74 || relative) && iw <= 16 && T <= (1u << iw));
    size_t at = 16 + g16(b, 2);
    auto take = [&](size_t bytes) {
      ck(at + bytes <= b.size());
      auto a = b.subspan(at, bytes);
      at += bytes;
      return a;
    };
    if (relative) {
      const auto format = g16(take(2), 0);
      split_bits = format & 7u;
      escape_count = format >> 3;
      ck(split_bits && split_bits <= 6 && split_bits < sw && escape_count <= M);
      stride = split_bits + rw + iw;
    }
    ck(stride <= 64);
    fields = take((size_t(M) * stride + 7) / 8);
    offsets = take((size_t(T) * ow + 7) / 8);
    pool = take((pool_bits + 7) / 8);
    if (escape_count) {
      const unsigned blocks = (M + 63) / 64;
      escape_masks = take(8 * blocks);
      escape_ranks = take(2 * (blocks - 1));
      escape_values = take((size_t(escape_count) * sw + 7) / 8);
    }
    ck(at == b.size());
  }
  struct Node {
    unsigned split, run, code;
  };
  Node node(unsigned i, unsigned lo, unsigned hi) const {
    ck(i < M);
    const U x = fastwide(fields, size_t(i) * stride, stride);
    const unsigned mask = (1u << split_bits) - 1;
    const unsigned split = x & mask;
    unsigned s = split + 1;
    if (relative) {
      s += lo;
      if (split == mask)
        s = relative_split_escape(escape_masks, escape_ranks, escape_values, escape_count, i, sw);
    }
    const unsigned run = (x >> split_bits) & ((uint64_t(1) << rw) - 1),
                   code = x >> (split_bits + rw);
    ck(lo < s && s < hi);
    if (run > iw)
      ck(code < T);
    else
      ck(!run ? code == 0 : (code >> run) == 0);
    return {s, run, code};
  }
  unsigned path_offset(unsigned code, unsigned run) const {
    ck(code < T);
    unsigned p = fastbits(offsets, size_t(code) * ow, ow);
    ck(size_t(p) + run <= pool_bits);
    return p;
  }
};
