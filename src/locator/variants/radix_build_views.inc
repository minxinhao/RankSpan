// The final buffer has eight scratch bytes. OR preserves adjacent streams when
// a word crosses a byte boundary; no scratch/padding is retained on the wire.
void apath_write_bits(Bytes &out, size_t at, uint64_t value, unsigned width) {
  if (!width)
    return;
  ck(width <= 64);
  if (width < 64)
    value &= (uint64_t(1) << width) - 1;
  const unsigned shift = at % 8;
  auto *data = out.data() + at / 8;
  uint64_t word;
  std::memcpy(&word, data, 8);
  if constexpr (std::endian::native != std::endian::little)
    word = __builtin_bswap64(word);
  word |= value << shift;
  if constexpr (std::endian::native != std::endian::little)
    word = __builtin_bswap64(word);
  std::memcpy(data, &word, 8);
  if (shift && width > 64 - shift)
    data[8] |= uint8_t(value >> (64 - shift));
}
struct RelativeSplits {
  unsigned width, escapes = 0;
  size_t bytes;
  bool relative = false;
};

RelativeSplits choose_relative_splits(unsigned nodes, unsigned absolute_bits, unsigned other_bits,
                                      const std::array<unsigned, 8> &lengths, unsigned metadata) {
  RelativeSplits best{absolute_bits, 0, (size_t(nodes) * (absolute_bits + other_bits) + 7) / 8};
  const unsigned blocks = (nodes + 63) / 64;
  unsigned escapes = nodes;
  for (unsigned width = 1; width < absolute_bits && width <= 6; ++width) {
    escapes -= lengths[width];
    if (escapes >= 8192)
      continue;
    const size_t fields = (size_t(nodes) * (width + other_bits) + 7) / 8;
    const size_t extra =
        escapes ? 8 * blocks + 2 * (blocks - 1) + (size_t(escapes) * absolute_bits + 7) / 8 : 0;
    if (fields + extra + metadata < best.bytes)
      best = {width, escapes, fields + extra + metadata, true};
  }
  return best;
}

struct RelativeSplitWriter {
  unsigned width, absolute_bits, count, written = 0;
  size_t masks, ranks, values;
  unsigned write(Bytes &out, unsigned row, unsigned relative_split, unsigned absolute_split) {
    if (count && row && row % 64 == 0)
      apath_write_bits(out, 8 * ranks + 16 * (row / 64 - 1), written, 16);
    const unsigned sentinel = (1u << width) - 1;
    if (relative_split < sentinel)
      return relative_split;
    ck(written < count);
    apath_write_bits(out, 8 * masks + row, 1, 1);
    apath_write_bits(out, 8 * values + size_t(written++) * absolute_bits, absolute_split,
                     absolute_bits);
    return sentinel;
  }
};

unsigned apath_lcp(string_view a, string_view b) {
  const size_t end = min(a.size(), b.size());
  ck(end <= UINT32_MAX);
  size_t at = 0;
  while (at + 8 <= end) {
    uint64_t x, y;
    std::memcpy(&x, a.data() + at, 8);
    std::memcpy(&y, b.data() + at, 8);
    const auto different = x ^ y;
    if (different) {
      if constexpr (std::endian::native == std::endian::little)
        return at + countr_zero(different) / 8;
      else
        return at + countl_zero(different) / 8;
    }
    at += 8;
  }
  while (at < end && a[at] == b[at])
    ++at;
  return at;
}
// Adjacent critical bits define the same preorder radix topology for A and B.
template <class Emit>
unsigned radix_preorder_views(span<const string_view> keys, string_view owner, Emit emit) {
  const unsigned n = keys.size();
  ck(n >= 2 && n < 65536);
  const unsigned C = apath_lcp(keys.front(), keys.back());
  ck(C >= owner.size() && C - owner.size() < 65536 && keys.front().starts_with(owner));
  struct Join {
    unsigned bit = 0;
    int left = -1, right = -1;
  };
  vector<Join> joins(n);
  vector<unsigned> spine;
  spine.reserve(n - 1);
  for (unsigned i = 1; i < n; ++i) {
    const auto a = keys[i - 1], b = keys[i];
    const unsigned j = apath_lcp(a, b);
    ck(j < b.size() && (j == a.size() || uint8_t(a[j]) < uint8_t(b[j])) && j >= C);
    const unsigned x =
        (j < a.size() ? unsigned(uint8_t(a[j])) + 1 : 0) ^ (unsigned(uint8_t(b[j])) + 1);
    ck(x && (j - C) <= UINT32_MAX / 9);
    joins[i].bit = (j - C) * 9 + countl_zero(x) - 23;
    int last = -1;
    while (!spine.empty() && joins[spine.back()].bit > joins[i].bit) {
      last = spine.back();
      spine.pop_back();
    }
    if (!spine.empty())
      joins[spine.back()].right = i;
    joins[i].left = last;
    spine.push_back(i);
  }
  struct Visit {
    unsigned index, lo, hi, depth;
  };
  vector<Visit> todo;
  todo.reserve(n - 1);
  todo.push_back({spine.front(), 0, n, 0});
  while (!todo.empty()) {
    const auto v = todo.back();
    todo.pop_back();
    const auto &join = joins[v.index];
    ck(v.lo < v.index && v.index < v.hi && join.bit >= v.depth);
    emit(v.index - 1, v.index, v.depth, join.bit - v.depth, v.lo, v.hi);
    if (join.right >= 0)
      todo.push_back({unsigned(join.right), v.index, v.hi, join.bit + 1});
    if (join.left >= 0)
      todo.push_back({unsigned(join.left), v.lo, v.index, join.bit + 1});
  }
  return C;
}
