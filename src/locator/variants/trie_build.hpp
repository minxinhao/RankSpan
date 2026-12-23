#pragma once
#include "span_radix8.hpp"
#include <vector>
#include <map>
#include <queue>
#include <functional>
#include <limits>
namespace cpp_trie {
using ByteVec = std::vector<uint8_t>;
inline unsigned width(unsigned x) { return std::bit_width(x); }
inline void set16(ByteVec &b, size_t p, unsigned x) {
  require(x <= 65535 && p + 2 <= b.size());
  b[p] = x;
  b[p + 1] = x >> 8;
}
inline void put16(ByteVec &b, unsigned x) {
  require(x <= 65535);
  b.push_back(x);
  b.push_back(x >> 8);
}
struct BitStream {
  ByteVec b;
  unsigned n = 0;
  void push(U v, unsigned len) {
    require(len <= 32);
    if (!len)
      return;
    if (len == 1) {
      if (!(n & 7))
        b.push_back(uint8_t(v & 1));
      else
        b.back() |= uint8_t((v & 1) << (n & 7));
      ++n;
      return;
    }
    unsigned at = n >> 3, shift = n & 7, bytes = (shift + len + 7) >> 3;
    U word = (v & ((U(1) << len) - 1)) << shift;
    b.resize((n + len + 7) >> 3, 0);
    for (unsigned j = 0; j < bytes; ++j)
      b[at + j] |= uint8_t(word >> (j * 8));
    n += len;
  }
};
// Exact-size columns allocate and zero once, not on every field append.
struct FixedBitStream {
  ByteVec b;
  unsigned n = 0, limit;
  explicit FixedBitStream(unsigned bits) : b((bits + 7) / 8, 0), limit(bits) {}
  void push(U value, unsigned len) {
    require(len <= 56 && n + len <= limit);
    if (!len)
      return;
    unsigned at = n >> 3, shift = n & 7, bytes = (shift + len + 7) >> 3;
    U word = (value & ((U(1) << len) - 1)) << shift;
    for (unsigned j = 0; j < bytes; ++j)
      b[at + j] |= uint8_t(word >> (j * 8));
    n += len;
  }
};
inline ByteVec packed(const std::vector<unsigned> &v, unsigned w) {
  FixedBitStream b(v.size() * w);
  for (unsigned x : v)
    b.push(x, w);
  return std::move(b.b);
}
inline ByteVec bitvector(const BitStream &bits, bool rank, bool select) {
  require(bits.n <= 65535);
  std::vector<unsigned> ones;
  for (unsigned i = 0; i < bits.n; i++)
    if ((bits.b[i / 8] >> (i % 8)) & 1)
      ones.push_back(i);
  ByteVec b;
  put16(b, bits.n);
  put16(b, ones.size());
  b.push_back(unsigned(rank) | (unsigned(select) << 1));
  b.push_back(4);
  b.insert(b.end(), bits.b.begin(), bits.b.end());
  if (rank) {
    unsigned count = 0;
    for (unsigned at = 0; at <= bits.n / 512; at++) {
      if (at)
        for (unsigned i = (at - 1) * 512; i < at * 512; i++)
          count += (bits.b[i / 8] >> (i % 8)) & 1;
      put16(b, count);
    }
  }
  if (select)
    for (unsigned i = 0; i < ones.size(); i += 16)
      put16(b, ones[i]);
  return b;
}
enum class HeaderFormat { Legacy84, CompactV1 };
inline ByteVec finish(ByteVec header, const std::array<ByteVec, 15> &sections) {
  require(header.size() == 72);
  for (unsigned i = 0; i < 15; i++) {
    set16(header, 40 + 2 * i, header.size());
    header.insert(header.end(), sections[i].begin(), sections[i].end());
  }
  set16(header, 70, header.size());
  uint32_t hash = 2166136261u;
  for (uint8_t c : header)
    hash = (hash ^ c) * 16777619u;
  for (unsigned j = 0; j < 4; j++)
    header.push_back(hash >> (8 * j));
  header.insert(header.end(), 8, 0);
  return header;
}
inline ByteVec finish_variant(ByteVec h, const std::array<ByteVec, 15> &sections,
                              HeaderFormat format, unsigned variant) {
  if (format == HeaderFormat::Legacy84)
    return finish(std::move(h), sections);
  require(h.size() == 72 && variant < 2);
  unsigned total = 72;
  for (auto &part : sections)
    total += part.size();
  require(total <= 65535);
  unsigned front = variant ? 25 : 34;
  ByteVec out(front, 0);
  std::array<unsigned, 16> offset{};
  unsigned cursor = front;
  const std::array<bool, 15> direct_sections{true,  false, true, false, true, false, true, false,
                                             false, false, true, false, true, true,  true};
  const std::array<bool, 15> span_sections{true,  false, false, true,  true,  true, false, false,
                                           false, true,  true,  false, false, true, false};
  const auto &active = variant ? span_sections : direct_sections;
  for (unsigned i = 0; i < 15; i++) {
    require(active[i] || sections[i].empty());
    offset[i] = cursor;
    cursor += sections[i].size();
  }
  offset[15] = cursor;
  Wire old{h};
  out[0] = variant ? 0xd2 : 0xd1;
  auto copy16 = [&](unsigned dst, unsigned src) { set16(out, dst, old.u16(src)); };
  copy16(2, 8);
  copy16(4, 10);
  if (!variant) {
    out[1] =
        (h[5] & 3) | (h[6] == 3 ? 4 : 0) | (old.u16(28) != 65535 ? 8 : 0) | (old.u16(34) ? 16 : 0);
    for (auto [dst, src] : std::array<std::pair<unsigned, unsigned>, 7>{
             {{6, 12}, {8, 16}, {10, 38}, {12, 20}, {14, 22}, {16, 24}, {18, 26}}})
      copy16(dst, src);
    for (auto [dst, id] : std::array<std::pair<unsigned, unsigned>, 7>{
             {{20, 4}, {22, 6}, {24, 10}, {26, 12}, {28, 13}, {30, 14}, {32, 15}}})
      set16(out, dst, offset[id]);
  } else {
    out[1] =
        (h[5] & 32 ? 1 : 0) | (h[5] & 64 ? 2 : 0) | (h[5] & 16 ? 4 : 0) | (unsigned(h[31]) << 3);
    copy16(6, 16);
    copy16(8, 20);
    copy16(10, 22);
    out[12] = h[30];
    for (auto [dst, id] : std::array<std::pair<unsigned, unsigned>, 6>{
             {{13, 4}, {15, 5}, {17, 9}, {19, 10}, {21, 13}, {23, 15}}})
      set16(out, dst, offset[id]);
  }
  for (auto &part : sections)
    out.insert(out.end(), part.begin(), part.end());
  require(out.size() == cursor);
  uint32_t hash = 2166136261u;
  for (auto c : out)
    hash = (hash ^ c) * 16777619u;
  for (unsigned j = 0; j < 4; j++)
    out.push_back(hash >> (8 * j));
  out.insert(out.end(), 8, 0);
  return out;
}
struct TrieNode {
  bool terminal = false;
  std::map<uint8_t, unsigned> edges;
};
template <class Strings> inline std::vector<TrieNode> plain_trie(const Strings &keys) {
  std::vector<TrieNode> t(1);
  for (auto &k : keys) {
    unsigned at = 0;
    for (unsigned char c : k) {
      auto it = t[at].edges.find(c);
      unsigned next;
      if (it == t[at].edges.end()) {
        next = t.size();
        t.emplace_back();
        t[at].edges.emplace(c, next);
      } else
        next = it->second;
      at = next;
    }
    require(!t[at].terminal);
    t[at].terminal = true;
  }
  return t;
}
struct Edge {
  unsigned label, target, out;
};
struct GraphNode {
  bool terminal = false;
  std::vector<Edge> edges;
  ByteVec run;
};
struct Graph {
  std::vector<GraphNode> nodes;
  unsigned root = 0;
};
inline Graph bfs_graph(Graph g) {
  if (!g.root)
    return g;
  std::vector<unsigned> order{0}, ids(g.nodes.size());
  std::vector<bool> seen(g.nodes.size());
  std::queue<unsigned> q;
  q.push(g.root);
  while (!q.empty()) {
    unsigned i = q.front();
    q.pop();
    require(i && i < g.nodes.size() && !seen[i]);
    seen[i] = true;
    order.push_back(i);
    for (auto &e : g.nodes[i].edges)
      if (e.target)
        q.push(e.target);
  }
  require(order.size() == g.nodes.size());
  for (unsigned i = 0; i < order.size(); i++)
    ids[order[i]] = i;
  Graph out;
  out.root = 1;
  out.nodes.reserve(order.size());
  for (unsigned old : order) {
    auto n = std::move(g.nodes[old]);
    for (auto &e : n.edges)
      e.target = ids[e.target];
    out.nodes.push_back(std::move(n));
  }
  return out;
}
template <class Strings> inline Graph trie_graph(const Strings &keys) {
  auto t = plain_trie(keys);
  std::vector<unsigned> counts(t.size()), ids(t.size());
  std::function<unsigned(unsigned)> count = [&](unsigned i) {
    unsigned n = t[i].terminal;
    for (auto [c, j] : t[i].edges)
      n += count(j);
    return counts[i] = n;
  };
  require(count(0) == keys.size());
  Graph g;
  g.nodes.push_back({true, {}, {}});
  for (unsigned i = 0; i < t.size(); i++)
    if (!t[i].edges.empty()) {
      ids[i] = g.nodes.size();
      g.nodes.push_back({t[i].terminal, {}, {}});
    } else
      require(t[i].terminal);
  for (unsigned i = 0; i < t.size(); i++)
    if (!t[i].edges.empty()) {
      unsigned rank = t[i].terminal;
      for (auto [c, j] : t[i].edges) {
        g.nodes[ids[i]].edges.push_back({c, ids[j], rank});
        rank += counts[j];
      }
    }
  g.root = ids[0];
  return bfs_graph(std::move(g));
}
// Sorted keys append labels monotonically at each node. Two reserved flat
// arrays replace one ordered-map allocation per character edge. Creation ids,
// lexical edge order and the final BFS graph match trie_graph() exactly.
inline Graph trie_graph_flat(const std::vector<std::string> &keys) {
  struct Node {
    bool terminal = false;
    unsigned first = UINT32_MAX, last = UINT32_MAX, degree = 0;
  };
  struct Link {
    uint8_t label;
    unsigned child, next = UINT32_MAX;
  };
  size_t cap = 1;
  for (auto &k : keys)
    cap += k.size();
  std::vector<Node> t;
  t.reserve(cap);
  t.emplace_back();
  std::vector<Link> links;
  links.reserve(cap - 1);
  for (auto &key : keys) {
    unsigned at = 0;
    for (unsigned char c : key) {
      auto last = t[at].last;
      unsigned next;
      if (last != UINT32_MAX && links[last].label == c)
        next = links[last].child;
      else {
        require(last == UINT32_MAX || links[last].label < c);
        next = t.size();
        t.emplace_back();
        unsigned edge = links.size();
        links.push_back({c, next});
        if (last == UINT32_MAX)
          t[at].first = edge;
        else
          links[last].next = edge;
        t[at].last = edge;
        ++t[at].degree;
      }
      at = next;
    }
    require(!t[at].terminal);
    t[at].terminal = true;
  }
  std::vector<unsigned> counts(t.size()), ids(t.size());
  for (size_t i = t.size(); i-- > 0;) {
    unsigned count = t[i].terminal;
    for (auto j = t[i].first; j != UINT32_MAX; j = links[j].next) {
      require(links[j].child > i);
      count += counts[links[j].child];
    }
    counts[i] = count;
  }
  require(counts[0] == keys.size());
  Graph g;
  g.nodes.reserve(t.size());
  g.nodes.push_back({true, {}, {}});
  for (unsigned i = 0; i < t.size(); ++i)
    if (t[i].degree) {
      ids[i] = g.nodes.size();
      g.nodes.push_back({t[i].terminal, {}, {}});
      g.nodes.back().edges.reserve(t[i].degree);
    } else
      require(t[i].terminal);
  for (unsigned i = 0; i < t.size(); ++i)
    if (t[i].degree) {
      unsigned rank = t[i].terminal;
      for (auto j = t[i].first; j != UINT32_MAX; j = links[j].next) {
        auto e = links[j];
        g.nodes[ids[i]].edges.push_back({e.label, ids[e.child], rank});
        rank += counts[e.child];
      }
    }
  g.root = ids[0];
  return bfs_graph(std::move(g));
}
inline Graph fold_runs(Graph g) {
  unsigned n = g.nodes.size();
  std::vector<unsigned> indeg(n), parent(n, UINT32_MAX);
  std::vector<bool> eligible(n), removed(n);
  for (unsigned i = 0; i < n; i++)
    for (auto &e : g.nodes[i].edges) {
      indeg[e.target]++;
      parent[e.target] = i;
    }
  for (unsigned i = 0; i < n; i++)
    eligible[i] =
        !g.nodes[i].terminal && g.nodes[i].edges.size() == 1 && g.nodes[i].edges[0].out == 0;
  std::map<unsigned, GraphNode> replacement;
  for (unsigned i = 1; i < n; i++) {
    if (!eligible[i] || (i != g.root && indeg[i] == 1 && eligible[parent[i]]))
      continue;
    unsigned current = i, end = 0;
    ByteVec chars;
    std::vector<unsigned> interior;
    for (;;) {
      auto e = g.nodes[current].edges[0];
      chars.push_back(e.label);
      if (e.target && eligible[e.target] && indeg[e.target] == 1) {
        interior.push_back(e.target);
        current = e.target;
      } else {
        end = e.target;
        break;
      }
    }
    if (chars.size() >= 2) {
      for (unsigned j : interior)
        removed[j] = true;
      replacement[i] = {false, {{0, end, 0}}, std::move(chars)};
    }
  }
  std::vector<unsigned> kept, ids(n, UINT32_MAX);
  for (unsigned i = 0; i < n; i++)
    if (!removed[i]) {
      ids[i] = kept.size();
      kept.push_back(i);
    }
  Graph out;
  out.root = ids[g.root];
  out.nodes.reserve(kept.size());
  for (unsigned i : kept) {
    auto it = replacement.find(i);
    auto node = it == replacement.end() ? std::move(g.nodes[i]) : std::move(it->second);
    for (auto &e : node.edges) {
      require(ids[e.target] != UINT32_MAX);
      e.target = ids[e.target];
    }
    out.nodes.push_back(std::move(node));
  }
  return bfs_graph(std::move(out));
}
// Emit the already-folded graph in final BFS order directly from sorted keys.
// A pending range is one trie state; endpoints give the complete unary run.
// No per-character graph, run-fold pass or BFS remapping is materialized.
template <class Strings> inline Graph trie_graph_compact(const Strings &keys) {
  struct Range {
    unsigned begin, end, depth;
  };
  require(!keys.empty());
  Graph g;
  g.root = 1;
  g.nodes.reserve(keys.size() * 4 + 1);
  g.nodes.push_back({true, {}, {}});
  g.nodes.emplace_back();
  std::vector<Range> pending;
  pending.reserve(keys.size() * 4 + 1);
  pending.push_back({0, 0, 0});
  pending.push_back({0, unsigned(keys.size()), 0});
  auto child = [&](unsigned b, unsigned e, unsigned d) {
    require(b < e && keys[b].size() >= d);
    if (e == b + 1 && keys[b].size() == d)
      return 0U;
    unsigned id = g.nodes.size();
    g.nodes.emplace_back();
    pending.push_back({b, e, d});
    return id;
  };
  for (unsigned id = 1; id < pending.size(); ++id) {
    auto [b, e, d] = pending[id];
    GraphNode node;
    node.terminal = keys[b].size() == d;
    unsigned common = d;
    if (!node.terminal) {
      unsigned stop = std::min(keys[b].size(), keys[e - 1].size());
      while (common < stop && keys[b][common] == keys[e - 1][common])
        ++common;
    }
    if (common >= d + 2) {
      node.run.assign(keys[b].begin() + d, keys[b].begin() + common);
      node.edges.push_back({0, child(b, e, common), 0});
    } else {
      unsigned start = b + unsigned(node.terminal);
      // At most 256 byte-labelled children; count once for exact allocation.
      unsigned degree = 0;
      for (unsigned i = start; i < e;) {
        require(keys[i].size() > d);
        unsigned c = uint8_t(keys[i][d]);
        ++degree;
        do {
          ++i;
        } while (i < e && keys[i].size() > d && uint8_t(keys[i][d]) == c);
      }
      node.edges.reserve(degree);
      while (start < e) {
        unsigned c = uint8_t(keys[start][d]), end = start + 1;
        while (end < e && keys[end].size() > d && uint8_t(keys[end][d]) == c)
          ++end;
        node.edges.push_back({c, child(start, end, d + 1), start - b});
        start = end;
      }
    }
    g.nodes[id] = std::move(node);
  }
  require(g.nodes.size() == pending.size());
  return g;
}
template <class Strings>
inline ByteVec direct_build(const Strings &suffix, std::string_view prefix,
                            HeaderFormat format = HeaderFormat::Legacy84, bool flat = false) {
  Graph g = flat ? trie_graph_compact(suffix) : fold_runs(trie_graph(suffix));
  require(g.nodes.size() <= 65535);
  ByteVec h(72);
  std::memcpy(h.data(), "RKC1", 4);
  h[4] = 5;
  set16(h, 8, suffix.size());
  set16(h, 10, g.nodes.size());
  set16(h, 12, g.root);
  set16(h, 16, prefix.size());
  unsigned final_count = 0;
  for (auto &n : g.nodes)
    final_count += n.terminal;
  bool implicit = final_count == 1 && g.nodes[0].terminal,
       dense = g.nodes[g.root].run.empty() && g.nodes[g.root].edges.size() >= 48;
  if (implicit)
    h[5] |= 1;
  if (dense)
    h[5] |= 2;
  BitStream tf;
  std::vector<unsigned> outputs, gaps;
  ByteVec chars, labels, dense_bytes;
  std::vector<std::array<unsigned, 5>> records;
  unsigned edges = 0, opos = 0, labels_count = 0, rpos = 0, runs = 0;
  for (unsigned i = 0; i < g.nodes.size(); i++) {
    auto &node = g.nodes[i];
    bool run = !node.run.empty();
    unsigned flags = unsigned(node.terminal) | (unsigned(run) << 1);
    if (i == g.root) {
      set16(h, 20, node.edges.size());
      set16(h, 22, edges);
      set16(h, 24, outputs.size());
      set16(h, 26, labels.size());
      set16(h, 28, run ? runs : 65535);
    }
    records.push_back(run ? std::array<unsigned, 5>{flags, unsigned(node.run.size()), rpos,
                                                    node.edges[0].target, 0}
                          : std::array<unsigned, 5>{flags, unsigned(node.edges.size()), edges,
                                                    labels_count, opos});
    if (run) {
      chars.insert(chars.end(), node.run.begin(), node.run.end());
      rpos += node.run.size();
      runs++;
    }
    unsigned previous = 0;
    for (unsigned k = 0; k < node.edges.size(); k++) {
      auto e = node.edges[k];
      tf.push(e.target != 0, 1);
      if (!node.terminal && !k)
        require(e.out == 0);
      else {
        require(e.out > previous);
        outputs.push_back(e.out);
        gaps.push_back(e.out - previous);
        previous = e.out;
      }
      if (!run && !(dense && i == g.root))
        labels.push_back(e.label);
    }
    if (dense && i == g.root) {
      dense_bytes.resize(32);
      for (auto e : node.edges)
        dense_bytes[e.label / 8] |= 1 << (e.label % 8);
    }
    edges += node.edges.size();
    opos += node.edges.size() - unsigned(!node.terminal);
    if (!run && !(dense && i == g.root))
      labels_count += node.edges.size();
  }
  set16(h, 14, edges);
  set16(h, 18, runs);
  set16(h, 32, outputs.size());
  unsigned targets = 0;
  for (unsigned i = 0; i < tf.n; i++)
    targets += (tf.b[i / 8] >> (i % 8)) & 1;
  set16(h, 34, targets);
  unsigned ow = 0;
  std::vector<unsigned> vals;
  for (unsigned x : outputs) {
    ow = std::max(ow, width(x - 1));
    vals.push_back(x - 1);
  }
  auto out = packed(vals, ow);
  bool constant = gaps.empty() ||
                  std::all_of(gaps.begin(), gaps.end(), [&](unsigned x) { return x == gaps[0]; });
  h[6] = constant && !out.empty() ? 3 : 0;
  set16(h, 38, h[6] == 3 ? (gaps.empty() ? 0 : gaps[0]) : ow);
  if (h[6] == 3)
    out.clear();
  h[37] = 8;
  std::array<unsigned, 5> w{2, 0, 0, 0, 0};
  for (unsigned j = 1; j < 5; j++)
    for (auto &r : records)
      w[j] = std::max(w[j], width(r[j]));
  if (implicit || h[6] == 3)
    w[4] = 0;
  unsigned rb = 0;
  for (unsigned v : w)
    rb += v;
  require(rb <= 56);
  BitStream desc;
  desc.b.reserve((records.size() * rb + 7) / 8);
  for (auto &r : records)
    for (unsigned j = 0; j < 5; j++)
      desc.push(w[j] ? r[j] : 0, w[j]);
  ByteVec config{uint8_t(rb)};
  for (unsigned x : w)
    config.push_back(x);
  config.push_back(0);
  config.push_back(0);
  std::array<ByteVec, 15> s;
  s[0] = ByteVec(prefix.begin(), prefix.end());
  s[2] = std::move(desc.b);
  if (targets)
    s[4] = bitvector(tf, true, false);
  s[6] = std::move(out);
  s[10] = std::move(chars);
  s[12] = std::move(labels);
  s[13] = std::move(dense_bytes);
  s[14] = std::move(config);
  return finish_variant(std::move(h), s, format, 0);
}
// The fast Direct producer emits the same columns as direct_build(), while
// traversing the final BFS ranges. No GraphNode or per-node edge vector exists.
template <class Strings>
inline ByteVec direct_build_ranges(const Strings &suffix, std::string_view prefix,
                                   HeaderFormat format) {
  struct Range {
    unsigned begin, end, depth;
  };
  std::vector<Range> pending;
  pending.reserve(suffix.size() * 4 + 1);
  pending.push_back({0, 0, 0});
  pending.push_back({0, unsigned(suffix.size()), 0});
  auto child = [&](unsigned b, unsigned e, unsigned d) {
    require(b < e && suffix[b].size() >= d);
    if (e == b + 1 && suffix[b].size() == d)
      return 0U;
    unsigned id = pending.size();
    pending.push_back({b, e, d});
    return id;
  };
  ByteVec h(72);
  std::memcpy(h.data(), "RKC1", 4);
  h[4] = 5;
  set16(h, 8, suffix.size());
  set16(h, 12, 1);
  set16(h, 16, prefix.size());
  BitStream tf;
  tf.b.reserve((suffix.size() * 4 + 7) / 8);
  std::vector<unsigned> outputs, gaps;
  outputs.reserve(suffix.size());
  gaps.reserve(suffix.size());
  ByteVec chars, labels, dense_bytes;
  std::vector<std::array<unsigned, 5>> records;
  records.reserve(suffix.size() * 4 + 1);
  records.push_back({1, 0, 0, 0, 0});
  unsigned edges = 0, opos = 0, labels_count = 0, rpos = 0, runs = 0, final_count = 1;
  bool dense = false;
  for (unsigned id = 1; id < pending.size(); ++id) {
    auto [b, e, d] = pending[id];
    bool terminal = suffix[b].size() == d;
    final_count += terminal;
    unsigned common = d;
    if (!terminal) {
      unsigned stop = std::min(suffix[b].size(), suffix[e - 1].size());
      while (common < stop && suffix[b][common] == suffix[e - 1][common])
        ++common;
    }
    bool run = common >= d + 2;
    unsigned degree = 1;
    if (!run)
      degree = 0;
    const unsigned output_begin = outputs.size(), label_begin = labels.size(), run_begin = runs;
    unsigned flags = unsigned(terminal) | (unsigned(run) << 1);
    if (run) {
      unsigned target = child(b, e, common);
      records.push_back({flags, common - d, rpos, target, 0});
      chars.insert(chars.end(), suffix[b].begin() + d, suffix[b].begin() + common);
      rpos += common - d;
      ++runs;
      tf.push(target != 0, 1);
    } else {
      records.push_back({flags, degree, edges, labels_count, opos});
      unsigned start = b + unsigned(terminal), previous = 0, k = 0;
      while (start < e) {
        require(suffix[start].size() > d);
        unsigned c = uint8_t(suffix[start][d]), end = start + 1;
        while (end < e && suffix[end].size() > d && uint8_t(suffix[end][d]) == c)
          ++end;
        unsigned out = start - b;
        auto target = child(start, end, d + 1);
        tf.push(target != 0, 1);
        if (!terminal && !k)
          require(out == 0);
        else {
          require(out > previous);
          outputs.push_back(out);
          gaps.push_back(out - previous);
          previous = out;
        }
        labels.push_back(c);
        start = end;
        ++k;
      }
      degree = k;
      records.back()[1] = degree;
    }
    if (id == 1) {
      dense = !run && degree >= 48;
      if (dense) {
        h[5] |= 2;
        dense_bytes.resize(32);
        // Only root labels have been emitted at this point.
        for (unsigned c : labels)
          dense_bytes[c / 8] |= 1 << (c % 8);
        labels.clear();
      }
      set16(h, 20, degree);
      set16(h, 22, edges);
      set16(h, 24, output_begin);
      set16(h, 26, label_begin);
      set16(h, 28, run ? run_begin : 65535);
    }
    edges += degree;
    opos += degree - unsigned(!terminal);
    if (!run && !(dense && id == 1))
      labels_count += degree;
  }
  require(records.size() == pending.size() && pending.size() <= 65535);
  bool implicit = final_count == 1;
  if (implicit)
    h[5] |= 1;
  set16(h, 10, pending.size());
  set16(h, 14, edges);
  set16(h, 18, runs);
  set16(h, 32, outputs.size());
  unsigned targets = 0;
  for (unsigned j = 0; j < tf.n; ++j)
    targets += (tf.b[j / 8] >> (j % 8)) & 1;
  set16(h, 34, targets);
  unsigned ow = 0;
  std::vector<unsigned> vals;
  vals.reserve(outputs.size());
  for (unsigned x : outputs) {
    ow = std::max(ow, width(x - 1));
    vals.push_back(x - 1);
  }
  auto out = packed(vals, ow);
  bool constant = gaps.empty() ||
                  std::all_of(gaps.begin(), gaps.end(), [&](unsigned x) { return x == gaps[0]; });
  h[6] = constant && !out.empty() ? 3 : 0;
  set16(h, 38, h[6] == 3 ? (gaps.empty() ? 0 : gaps[0]) : ow);
  if (h[6] == 3)
    out.clear();
  h[37] = 8;
  std::array<unsigned, 5> w{2, 0, 0, 0, 0};
  for (unsigned j = 1; j < 5; ++j)
    for (auto &r : records)
      w[j] = std::max(w[j], width(r[j]));
  if (implicit || h[6] == 3)
    w[4] = 0;
  unsigned rb = 0;
  for (auto x : w)
    rb += x;
  require(rb <= 56);
  FixedBitStream desc(records.size() * rb);
  for (auto &r : records) {
    U word = 0;
    unsigned shift = 0;
    for (unsigned j = 0; j < 5; ++j) {
      if (w[j])
        word |= U(r[j]) << shift;
      shift += w[j];
    }
    desc.push(word, rb);
  }
  require(desc.n == records.size() * rb);
  ByteVec config{uint8_t(rb)};
  for (unsigned x : w)
    config.push_back(x);
  config.push_back(0);
  config.push_back(0);
  std::array<ByteVec, 15> s;
  s[0] = ByteVec(prefix.begin(), prefix.end());
  s[2] = std::move(desc.b);
  if (targets)
    s[4] = bitvector(tf, true, false);
  s[6] = std::move(out);
  s[10] = std::move(chars);
  s[12] = std::move(labels);
  s[13] = std::move(dense_bytes);
  s[14] = std::move(config);
  return finish_variant(std::move(h), s, format, 0);
}
struct RadixNode {
  std::string label;
  bool terminal;
  std::vector<unsigned> children;
  unsigned end = 0;
};
inline ByteVec span_build(const std::vector<std::string> &suffix, std::string_view prefix,
                          HeaderFormat format = HeaderFormat::Legacy84) {
  auto t = plain_trie(suffix);
  std::vector<RadixNode> r;
  std::function<unsigned(unsigned, std::string)> visit = [&](unsigned id, std::string label) {
    unsigned me = r.size();
    r.push_back({std::move(label), t[id].terminal, {}, 0});
    for (auto [c, child] : t[id].edges) {
      std::string path(1, char(c));
      unsigned next = child;
      while (!t[next].terminal && t[next].edges.size() == 1) {
        auto [c2, n] = *t[next].edges.begin();
        path.push_back(char(c2));
        next = n;
      }
      unsigned ri = visit(next, std::move(path));
      r[me].children.push_back(ri);
    }
    r[me].end = r.size();
    return me;
  };
  visit(0, "");
  unsigned terminals = 0;
  for (auto &n : r)
    terminals += n.terminal;
  require(terminals == suffix.size());
  ByteVec h(72);
  std::memcpy(h.data(), "RKC1", 4);
  h[4] = 3;
  h[6] = 14;
  h[7] = 0;
  set16(h, 8, suffix.size());
  set16(h, 10, r.size());
  set16(h, 14, r.size() - 1);
  set16(h, 16, prefix.size());
  set16(h, 20, r[0].children.size());
  unsigned runs = 0;
  for (auto &n : r)
    runs += n.label.size() > 1;
  set16(h, 18, runs);
  bool star = true;
  for (unsigned i : r[0].children)
    star &= r[i].children.empty();
  if (star)
    h[5] |= 32;
  bool fixed = true;
  unsigned len = r.size() == 1 ? 0 : r[1].label.size();
  for (unsigned i = 1; i < r.size(); i++)
    fixed &= r[i].label.size() == len;
  if (fixed) {
    h[5] |= 64;
    set16(h, 22, len);
  }
  bool all = true, except = true;
  for (unsigned i = 0; i < r.size(); i++) {
    all &= r[i].terminal;
    if (i)
      except &= r[i].terminal;
  }
  h[31] = all ? 1 : (!r[0].terminal && except ? 2 : 0);
  bool root_index = !star && r[0].children.size() > 1;
  if (root_index)
    h[5] |= 16;
  BitStream finals, flags, roots;
  std::vector<unsigned> spans, offsets{0};
  ByteVec chars;
  unsigned sw = 0;
  std::vector<bool> is_root(r.size());
  for (unsigned i : r[0].children)
    is_root[i] = true;
  for (unsigned i = 0; i < r.size(); i++) {
    auto &n = r[i];
    finals.push(n.terminal, 1);
    bool interior = i && !n.children.empty();
    flags.push(interior, 1);
    if (interior) {
      unsigned gap = n.end - i - 2;
      spans.push_back(gap);
      sw = std::max(sw, width(gap));
    }
    chars.insert(chars.end(), n.label.begin(), n.label.end());
    offsets.push_back(chars.size());
    roots.push(is_root[i], 1);
  }
  h[30] = sw;
  set16(h, 34, spans.size());
  h[37] = 8;
  std::array<ByteVec, 15> s;
  s[0] = ByteVec(prefix.begin(), prefix.end());
  if (!h[31])
    s[3] = bitvector(finals, true, false);
  if (!star) {
    s[4] = bitvector(flags, true, false);
    s[5] = packed(spans, sw);
  }
  if (!fixed)
    for (unsigned x : offsets)
      put16(s[9], x);
  s[10] = std::move(chars);
  if (root_index)
    s[13] = bitvector(roots, false, true);
  return finish_variant(std::move(h), s, format, 1);
}
inline unsigned lcp(std::string_view a, std::string_view b) {
  unsigned i = 0;
  while (i < std::min(a.size(), b.size()) && a[i] == b[i])
    i++;
  return i;
}
inline ByteVec build_flat_views(std::span<const std::string_view> keys, std::string_view owner,
                                HeaderFormat format) {
  require(keys.size() >= 2 && keys.size() < 65535);
  for (unsigned i = 1; i < keys.size(); ++i)
    require(keys[i - 1] < keys[i]);
  unsigned c = lcp(keys.front(), keys.back());
  require(owner.size() <= c && keys.front().substr(0, owner.size()) == owner);
  auto prefix = keys.front().substr(owner.size(), c - owner.size());
  std::vector<std::string_view> suffix;
  suffix.reserve(keys.size());
  for (auto k : keys)
    suffix.push_back(k.substr(c));
  // Keep the original adjacent LCP before truncating the current view.
  unsigned previous = 0;
  for (unsigned i = 0; i < suffix.size(); ++i) {
    unsigned next = i + 1 < suffix.size() ? lcp(suffix[i], suffix[i + 1]) : 0;
    suffix[i] =
        suffix[i].substr(0, std::min<unsigned>(suffix[i].size(), 1 + std::max(previous, next)));
    previous = next;
  }
  return direct_build_ranges(suffix, prefix, format);
}
inline ByteVec build(const std::vector<std::string> &keys, std::string_view owner, unsigned variant,
                     bool g1, HeaderFormat format = HeaderFormat::Legacy84, bool flat = false) {
  require(keys.size() >= 2 && keys.size() < 65535 && std::is_sorted(keys.begin(), keys.end()) &&
          std::adjacent_find(keys.begin(), keys.end()) == keys.end());
  unsigned c = lcp(keys.front(), keys.back());
  require(owner.size() <= c && std::string_view(keys.front()).substr(0, owner.size()) == owner);
  std::string prefix = keys.front().substr(owner.size(), c - owner.size());
  std::vector<std::string> suffix;
  for (auto &k : keys)
    suffix.push_back(k.substr(c));
  if (g1) {
    std::vector<unsigned> lens;
    for (unsigned i = 0; i < suffix.size(); i++) {
      unsigned left = i ? lcp(suffix[i - 1], suffix[i]) : 0,
               right = i + 1 < suffix.size() ? lcp(suffix[i], suffix[i + 1]) : 0;
      lens.push_back(std::min<unsigned>(suffix[i].size(), 1 + std::max(left, right)));
    }
    for (unsigned i = 0; i < suffix.size(); i++)
      suffix[i].resize(lens[i]);
  }
  require(variant < 2);
  return variant ? span_build(suffix, prefix, format) : direct_build(suffix, prefix, format, flat);
}
} // namespace cpp_trie
