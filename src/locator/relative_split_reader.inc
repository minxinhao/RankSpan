// Escape values carry original absolute ranks. The bitmap and block counts
// map a preorder row to the packed value without walking neighboring rows.
unsigned relative_split_escape(std::span<const uint8_t> masks, std::span<const uint8_t> ranks,
                               std::span<const uint8_t> values, unsigned count, unsigned row,
                               unsigned rank_bits) {
  ck(count);
  const unsigned block = row / 64, within = row % 64;
  const uint64_t bits = fastwide(masks, 64 * size_t(block), 64);
  ck((bits >> within) & 1);
  const unsigned offset = block ? g16(ranks, 2 * (block - 1)) : 0;
  const unsigned index = offset + popcount(bits & ((uint64_t(1) << within) - 1));
  ck(index < count);
  return 1 + fastbits(values, size_t(index) * rank_bits, rank_bits);
}
