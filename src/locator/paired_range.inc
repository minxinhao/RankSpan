// B emits final paired fields directly; no owning keys, seed/flat image or reparse.
#ifndef DMINDEX_CODEC_READER_ONLY
Bytes paired_build_views(span<const string_view> keys, string_view owner) {
  const unsigned n = keys.size();
  ck(n >= 2 && n < 65536);
  struct Node {
    unsigned split, run, local_split, hi;
  };
  vector<Node> nodes;
  nodes.reserve(n - 1);
  unsigned maxrun = 0;
  static const bool relative_splits = std::getenv("DMINDEX_ART_RA_B_LOCAL_SPLIT") != nullptr;
  std::array<unsigned, 8> lengths{};
  const unsigned C = radix_preorder_views(
      keys, owner, [&](unsigned, unsigned split, unsigned, unsigned run, unsigned lo, unsigned hi) {
        maxrun = max(maxrun, run);
        const auto local_split = split - lo - 1;
        if (relative_splits)
          ++lengths[min(7u, unsigned(bit_width(local_split + 1)))];
        nodes.push_back({split, run, local_split, hi});
      });
  const unsigned M = n - 1, sw = bit_width(n - 2), rw = bit_width(maxrun);
  ck(nodes.size() == M);
  const auto packing = relative_splits ? choose_relative_splits(M, sw, rw, lengths, 0)
                                       : RelativeSplits{sw, 0, (size_t(M) * (sw + rw) + 7) / 8};
  static const bool pure_tree = [] {
    const auto *flag = std::getenv("DMINDEX_ART_RA_D1_SUBTREE_BITS");
    return flag && std::string_view(flag) == "1";
  }();
  if (pure_tree && n <= subtree_bits::MaxRecords &&
      subtree_bits::encoded_bytes(n, rw) < packing.bytes)
    return subtree_bits::encode(keys, owner, nodes, C, maxrun);
  const unsigned stride = packing.width + rw, blocks = (M + 63) / 64;
  ck(stride <= 64);
  const size_t fields = 16 + C - owner.size(), size = fields + packing.bytes;
  const size_t masks = fields + (size_t(M) * stride + 7) / 8;
  const size_t ranks = masks + (packing.escapes ? 8 * blocks : 0);
  const size_t values = ranks + (packing.escapes ? 2 * (blocks - 1) : 0);
  ck(values + (size_t(packing.escapes) * sw + 7) / 8 == size);
  Bytes out(size + 8, 0);
  out[0] = n;
  out[1] = n >> 8;
  out[2] = C - owner.size();
  out[3] = (C - owner.size()) >> 8;
  put(out, 4, maxrun);
  out[12] = 8;
  out[13] = packing.relative ? 71 : 69;
  if (packing.relative)
    put(out, 8, packing.width | (packing.escapes << 3));
  if (C > owner.size())
    std::memcpy(out.data() + 16, keys.front().data() + owner.size(), C - owner.size());
  RelativeSplitWriter split_writer{packing.width, sw, packing.escapes, 0, masks, ranks, values};
  for (unsigned i = 0; i < M; ++i) {
    const auto &node = nodes[i];
    const unsigned split = packing.relative
                               ? split_writer.write(out, i, node.local_split, node.split - 1)
                               : node.split - 1;
    const uint64_t word = uint64_t(split) | (uint64_t(node.run) << packing.width);
    apath_write_bits(out, fields * 8 + size_t(i) * stride, word, stride);
  }
  ck(split_writer.written == packing.escapes);
  out.resize(size);
  return out;
}

Bytes paired_build(const Bytes &old, string_view owner, bool aligned) {
  FlatRangeView v(old, owner);
  ck(v.blind);
  unsigned C = g16(old, 2), stride = v.sw + v.rw;
  if (aligned)
    stride = (stride + 7) / 8 * 8;
  ck(stride <= 64);
  Bytes b(old.begin(), old.begin() + 16 + C);
  b[13] = aligned ? 70 : 69;
  BitWriter w;
  for (unsigned i = 0; i < v.M; i++) {
    w.add(fastbits(v.sv, size_t(i) * v.sw, v.sw), v.sw);
    w.add(fastbits(v.rv, size_t(i) * v.rw, v.rw), v.rw);
    if (stride > v.sw + v.rw)
      w.add(0, stride - v.sw - v.rw);
  }
  b.insert(b.end(), w.b.begin(), w.b.end());
  ck(b.size() == 16 + C + (size_t(v.M) * stride + 7) / 8);
  return b;
}
#endif

unsigned witness_first_difference(string_view a, string_view b) {
  unsigned k = 0, limit = min(a.size(), b.size());
  while (k < limit && a[k] == b[k])
    ++k;
  unsigned x = (k < a.size() ? unsigned((unsigned char)a[k]) + 1 : 0) ^
               (k < b.size() ? unsigned((unsigned char)b[k]) + 1 : 0);
  ck(x != 0);
  return 9 * k + countl_zero(x) - 23;
}

struct PairedRangeView {
  span<const unsigned char> b, fields, escape_masks, escape_ranks, escape_values;
  unsigned n, M, sw, rw, split_bits, stride, escape_count = 0;
  bool relative;
  DirectPrefix prefix;
  PairedRangeView(span<const unsigned char> x, string_view owner)
      : b(x), n(g16(b, 0)), M(n - 1), sw(bit_width(n - 2)), rw(bit_width(get(b, 4))),
        split_bits(sw), stride(sw + rw), relative(b[13] == 71),
        prefix{owner, string_view((const char *)b.data() + 16, g16(b, 2)), n} {
    ck(n >= 2 && b[12] == 8 && (b[13] == 69 || b[13] == 70 || relative));
    const auto format = get(b, 8);
    if (relative) {
      split_bits = format & 7u;
      escape_count = format >> 3;
      ck(split_bits && split_bits <= 6 && split_bits < sw && escape_count < 8192 &&
         escape_count <= M);
      stride = split_bits + rw;
    } else {
      ck(format == 0);
      if (b[13] == 70)
        stride = (stride + 7) / 8 * 8;
    }
    ck(stride <= 64);
    size_t off = 16 + g16(b, 2);
    auto take = [&](size_t bytes) {
      ck(off + bytes <= b.size());
      auto a = b.subspan(off, bytes);
      off += bytes;
      return a;
    };
    fields = take((size_t(M) * stride + 7) / 8);
    if (escape_count) {
      const unsigned blocks = (M + 63) / 64;
      escape_masks = take(8 * blocks);
      escape_ranks = take(2 * (blocks - 1));
      escape_values = take((size_t(escape_count) * sw + 7) / 8);
    }
    ck(off == b.size());
  }
  pair<unsigned, unsigned> node(unsigned i, unsigned lo, unsigned hi) const {
    ck(i < M);
    const U x = fastwide(fields, size_t(i) * stride, split_bits + rw);
    const unsigned mask = (1u << split_bits) - 1, split = x & mask;
    unsigned s = split + 1;
    if (relative) {
      s += lo;
      if (split == mask)
        s = relative_split_escape(escape_masks, escape_ranks, escape_values, escape_count, i, sw);
    }
    const unsigned run = x >> split_bits;
    ck(lo < s && s < hi);
    return {s, run};
  }
  pair<B, unsigned> query_suffix(string_view q) const {
    unsigned lo = 0, hi = n, row = 0, depth = 0;
    while (hi - lo > 1) {
      const auto [split, run] = node(row, lo, hi);
      depth += run;
      if (bit(q, depth++)) {
        row += split - lo;
        lo = split;
      } else {
        ++row;
        hi = split;
      }
    }
    return {{lo, hi}, depth};
  }
};
