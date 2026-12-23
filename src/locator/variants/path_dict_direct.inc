// A-only direct construction with legacy and relative split formats.
// Paths stay views of the 9-bit key symbols; no intermediate flat image or
// one-char-per-bit strings are created.
struct APathBits {
  string_view suffix;
  unsigned start = 0, length = 0;
  uint64_t inline_word = 0; // Canonical low-bit word when length <= 56.
};
uint64_t apath_word(const APathBits &p, unsigned offset, unsigned width) {
  ck(width <= 56 && offset + width <= p.length);
  static constexpr auto reversed = [] {
    array<uint16_t, 512> out{};
    for (unsigned x = 0; x < 512; ++x)
      for (unsigned b = 0; b < 9; ++b)
        out[x] |= uint16_t((x >> (8 - b)) & 1) << b;
    return out;
  }();
  unsigned pos = p.start + offset, used = 0;
  uint64_t word = 0;
  while (used < width) {
    const auto byte = pos / 9, skip = pos % 9, take = min(9 - skip, width - used);
    const unsigned symbol = byte < p.suffix.size() ? unsigned(uint8_t(p.suffix[byte])) + 1 : 0;
    word |= uint64_t((reversed[symbol] >> skip) & ((1U << take) - 1)) << used;
    used += take;
    pos += take;
  }
  return word;
}
struct APathHash {
  size_t operator()(const APathBits &p) const {
    uint64_t h = 0x9e3779b97f4a7c15ULL ^ p.length;
    for (unsigned at = 0; at < p.length; at += 56) {
      const auto x = apath_word(p, at, min(56U, p.length - at));
      h ^= x + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
    }
    return h;
  }
};
struct APathEqual {
  bool operator()(const APathBits &a, const APathBits &b) const {
    if (a.length != b.length)
      return false;
    for (unsigned at = 0; at < a.length; at += 56) {
      const unsigned width = min(56U, a.length - at);
      if (apath_word(a, at, width) != apath_word(b, at, width))
        return false;
    }
    return true;
  }
};
PathDictBuild apathdict_build_views(span<const string_view> keys, string_view owner) {
  const unsigned n = keys.size();
  ck(n >= 2 && n < 65536);
  struct Node {
    unsigned key, split, depth, run, local_split, path_id = UINT32_MAX;
  };
  vector<Node> nodes;
  nodes.reserve(n - 1);
  unsigned maxrun = 0, word_paths = 0, long_paths = 0;
  uint64_t raw_bits = 0;
  static const bool relative_splits = std::getenv("DMINDEX_ART_RA_A_LOCAL_SPLIT") != nullptr;
  array<unsigned, 8> split_lengths{};
  const unsigned C = radix_preorder_views(
      keys, owner,
      [&](unsigned key, unsigned split, unsigned depth, unsigned run, unsigned lo, unsigned) {
        maxrun = max(maxrun, run);
        raw_bits += run;
        word_paths += run > 8 && run <= 56;
        long_paths += run > 56;
        const auto local_split = split - lo - 1;
        if (relative_splits)
          ++split_lengths[min(7u, unsigned(bit_width(local_split + 1)))];
        nodes.push_back({key, split, depth, run, local_split});
      });
  ck(nodes.size() == n - 1 && raw_bits < UINT32_MAX);
  const unsigned M = n - 1, sw = bit_width(n - 2), rw = bit_width(maxrun);
  vector<APathBits> paths;
  paths.reserve(M);
  // Preserve global first-appearance IDs; lookup storage is not serialized.
  // Tiny paths need no hash nodes. Other word-sized paths use one integer
  // key, so hashing/equality never re-extract their 9-bit key symbols.
  array<uint16_t, 510> tiny_ids;
  tiny_ids.fill(UINT16_MAX);
  unordered_map<uint64_t, unsigned> word_ids;
  unordered_map<APathBits, unsigned, APathHash, APathEqual> long_ids;
  if (word_paths)
    word_ids.reserve(word_paths);
  if (long_paths)
    long_ids.reserve(long_paths);
  array<unsigned, 17> length_count{}, length_bits{};
  unsigned activeT = 0, activeU = 0;
  for (auto &node : nodes)
    if (node.run) {
      APathBits path{keys[node.key].substr(C), node.depth, node.run};
      if (node.run <= 56)
        path.inline_word = apath_word(path, 0, node.run);
      bool inserted;
      if (node.run <= 8) {
        auto &id = tiny_ids[(1U << node.run) - 2 + unsigned(path.inline_word)];
        inserted = id == UINT16_MAX;
        if (inserted)
          id = uint16_t(paths.size());
        node.path_id = id;
      } else if (node.run <= 56) {
        const auto [it, fresh] =
            word_ids.try_emplace((uint64_t(node.run) << 56) | path.inline_word, paths.size());
        inserted = fresh;
        node.path_id = it->second;
      } else {
        const auto [it, fresh] = long_ids.try_emplace(path, paths.size());
        inserted = fresh;
        node.path_id = it->second;
      }
      if (inserted) {
        paths.push_back(path);
        ++activeT;
        activeU += node.run;
        if (node.run <= 16) {
          ++length_count[node.run];
          length_bits[node.run] += node.run;
        }
      }
    }
  unsigned bestw = 0, bestT = 0, bestU = 0;
  size_t best = SIZE_MAX;
  for (unsigned iw = 0; iw <= 16; ++iw) {
    if (iw) {
      activeT -= length_count[iw];
      activeU -= length_bits[iw];
    }
    if (activeT > (1U << iw) || activeT >= 65536)
      continue;
    const size_t bytes = 16 + C - owner.size() + (size_t(M) * (sw + rw + iw) + 7) / 8 +
                         (size_t(activeT) * bit_width(activeU) + 7) / 8 + (activeU + 7) / 8;
    if (bytes < best) {
      best = bytes;
      bestw = iw;
      bestT = activeT;
      bestU = activeU;
    }
  }
  ck(best != SIZE_MAX);
  vector<unsigned> template_ids(paths.size(), UINT32_MAX);
  vector<APathBits> templates;
  templates.reserve(bestT);
  for (unsigned i = 0; i < paths.size(); ++i)
    if (paths[i].length > bestw) {
      template_ids[i] = templates.size();
      templates.push_back(paths[i]);
    }
  ck(templates.size() == bestT);
  const unsigned blocks = (M + 63) / 64;
  const size_t legacy_fields = (size_t(M) * (sw + rw + bestw) + 7) / 8;
  const auto packing = relative_splits ? choose_relative_splits(M, sw, rw + bestw, split_lengths, 2)
                                       : RelativeSplits{sw, 0, legacy_fields};
  best = best - legacy_fields + packing.bytes;
  const auto split_bits = packing.width, escape_count = packing.escapes;
  const bool relative = packing.relative;
  const unsigned stride = split_bits + rw + bestw, ow = bit_width(bestU);
  ck(stride <= 64);
  const size_t split_header = 16 + C - owner.size();
  const size_t field = split_header + (relative ? 2 : 0);
  const size_t offset = field + (size_t(M) * stride + 7) / 8;
  const size_t pool = offset + (size_t(bestT) * ow + 7) / 8;
  const size_t masks = pool + (bestU + 7) / 8;
  const size_t ranks = masks + (escape_count ? 8 * blocks : 0);
  const size_t escape_values = ranks + (escape_count ? 2 * (blocks - 1) : 0);
  ck(escape_values + (size_t(escape_count) * sw + 7) / 8 == best);
  PathDictBuild out;
  out.raw_bits = raw_bits;
  out.unique_bits = bestU;
  out.templates = bestT;
  out.chosen_iw = bestw;
  out.b.resize(best + 8, 0);
  out.b[0] = n;
  out.b[1] = n >> 8;
  out.b[2] = C - owner.size();
  out.b[3] = (C - owner.size()) >> 8;
  put(out.b, 4, maxrun);
  put(out.b, 8, bestU);
  out.b[12] = bestw;
  out.b[13] = relative ? 75 : 74;
  out.b[14] = bestT;
  out.b[15] = bestT >> 8;
  if (C > owner.size())
    std::memcpy(out.b.data() + 16, keys.front().data() + owner.size(), C - owner.size());
  if (relative)
    apath_write_bits(out.b, 8 * split_header, split_bits | (escape_count << 3), 16);
  RelativeSplitWriter split_writer{split_bits, sw, escape_count, 0, masks, ranks, escape_values};
  for (unsigned i = 0; i < M; ++i) {
    const auto &node = nodes[i];
    const unsigned code = !node.run           ? 0
                          : node.run <= bestw ? unsigned(paths[node.path_id].inline_word)
                                              : template_ids[node.path_id];
    const unsigned split =
        relative ? split_writer.write(out.b, i, node.local_split, node.split - 1) : node.split - 1;
    const uint64_t word = uint64_t(split) | (uint64_t(node.run) << split_bits) |
                          (uint64_t(code) << (split_bits + rw));
    apath_write_bits(out.b, field * 8 + size_t(i) * stride, word, stride);
  }
  ck(split_writer.written == escape_count);
  unsigned position = 0;
  for (unsigned i = 0; i < templates.size(); ++i) {
    const auto &path = templates[i];
    apath_write_bits(out.b, offset * 8 + size_t(i) * ow, position, ow);
    for (unsigned at = 0; at < path.length; at += 56) {
      const unsigned width = min(56U, path.length - at);
      const auto word = path.length <= 56 ? path.inline_word : apath_word(path, at, width);
      apath_write_bits(out.b, pool * 8 + position + at, word, width);
    }
    position += path.length;
  }
  ck(position == bestU);
  out.b.resize(best);
  return out;
}
