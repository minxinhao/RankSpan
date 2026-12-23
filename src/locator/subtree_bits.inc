// Section 4.2. The locator stores the common prefix after a 16-byte header.
// Zero padding makes each subtree size a function of its record count and skip width.
namespace subtree_bits {
constexpr unsigned MaxRecords = 2048;
constexpr auto split_budget = [] {
  std::array<uint16_t, MaxRecords + 1> bits{};
  for (unsigned m = 2; m <= MaxRecords; ++m)
    bits[m] = 3 * m - 3 - std::bit_width(m * m);
  return bits;
}();
inline unsigned size(unsigned records, unsigned width) {
  return (records - 1) * width + split_budget[records];
}
inline unsigned encoded_bytes(unsigned records, unsigned width) {
  return (size(records, width) + 7) / 8;
}

template <class Nodes>
Bytes encode(span<const string_view> keys, string_view owner, const Nodes &nodes, unsigned common,
             unsigned max_run) {
  const unsigned n = keys.size(), width = std::bit_width(max_run);
  const size_t prefix = common - owner.size(), head = 16 + prefix;
  const size_t used = head + encoded_bytes(n, width);
  Bytes out(used + 8, 0); // scratch for the existing word emitter
  out[0] = n;
  out[1] = n >> 8;
  out[2] = prefix;
  out[3] = prefix >> 8;
  put(out, 4, max_run);
  out[12] = 8;
  out[13] = index_bench::compact_codec::BlindTreeBitsTag;
  if (prefix)
    std::memcpy(out.data() + 16, keys.front().data() + owner.size(), prefix);
  size_t cursor = 0;
  for (const auto &node : nodes) {
    const unsigned left = node.local_split + 1, right = node.hi - node.split,
                   records = left + right;
    const unsigned charge =
        width + split_budget[records] - split_budget[left] - split_budget[right];
    uint64_t word = node.run;
    unsigned written = width;
    if (records > 2) {
      const unsigned smaller = std::min(left, right), log = std::bit_width(smaller) - 1;
      word |= uint64_t(1) << (width + log);
      word |= uint64_t(right < left) << (width + log + 1);
      word |= uint64_t(smaller - (1u << log)) << (width + log + 2);
      written += 2 + 2 * log;
    }
    ck(written <= charge && cursor + charge <= size(n, width));
    apath_write_bits(out, head * 8 + cursor, word, written);
    cursor += charge;
  }
  ck(cursor == size(n, width));
  out.resize(used);
  return out;
}

struct View {
  span<const unsigned char> tree;
  DirectPrefix prefix;
  unsigned records, width, tree_bits;

  View(span<const unsigned char> b, string_view owner) {
    ck(index_bench::compact_codec::is_blind_tree_bits(b) && b[12] == 8 && !get(b, 8));
    const unsigned prefix_bytes = g16(b, 2);
    records = g16(b, 0);
    width = std::bit_width(get(b, 4));
    ck(records >= 2 && records <= MaxRecords && prefix_bytes <= b.size() - 16);
    tree_bits = size(records, width);
    tree = b.subspan(16 + prefix_bytes);
    ck(tree.size() == encoded_bytes(records, width));
    prefix = {owner, string_view((const char *)b.data() + 16, prefix_bytes), records};
  }

  uint64_t word_at(unsigned bit_offset) const {
    ck(bit_offset <= tree_bits);
    const size_t byte = bit_offset / 8;
    uint64_t word = 0;
    const size_t count = std::min(sizeof(word), tree.size() - byte);
    if (count)
      std::memcpy(&word, tree.data() + byte, count);
    if constexpr (std::endian::native != std::endian::little)
      word = __builtin_bswap64(word);
    return word >> (bit_offset % 8);
  }

  template <bool Repair>
  pair<unsigned, unsigned> descend(string_view key, unsigned mismatch = 0) const {
    unsigned lo = 0, length = records, cursor = 0, depth = 0;
    const uint64_t run_mask = (uint64_t(1) << width) - 1;
    while (length > 1) {
      const auto word = word_at(cursor);
      depth += word & run_mask;
      if constexpr (Repair)
        if (mismatch < depth)
          return {lo + (bit(key, mismatch) ? length : 0), 0};
      const bool right = bit(key, depth++);
      if (length == 2) {
        lo += right;
        break;
      }
      const auto encoded = word >> width;
      const unsigned log = std::countr_zero(encoded);
      ck(log <= 10);
      const unsigned base = 1u << log;
      const auto payload = encoded >> (log + 1);
      const unsigned small = base + ((payload >> 1) & (base - 1));
      ck(small <= length / 2 && (!(payload & 1) || small * 2 < length));
      const unsigned left = (payload & 1) ? length - small : small;
      const unsigned right_length = length - left;
      const auto right_cursor = cursor + size(length, width) - size(right_length, width);
      if (right) {
        lo += left;
        length = right_length;
        cursor = right_cursor;
      } else {
        length = left;
        cursor = right_cursor - size(left, width);
      }
    }
    if constexpr (Repair)
      return {lo + bit(key, mismatch), 0};
    return {lo, depth};
  }
};
} // namespace subtree_bits
