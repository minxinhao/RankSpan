// Shared typed contract: native integration must resolve speculative results with a completed record READ.
namespace native_contract {
using Range = cpp_trie::Range;
enum class Kind { ExactRank, SafeBounds, SpeculativeCandidate };
enum class Proof : uint8_t {
  Unknown,
  EmptyBase,
  PrefixMismatch,
  VerifiedPathMismatch,
  MissingBranch
};
struct Result {
  Kind kind;
  unsigned lo, hi;
  Proof proof;
  uint16_t witness_path_bits = 0;
};
inline Result typed(Range r, Proof p = Proof::Unknown) {
  ck(r.first <= r.second && r.second - r.first <= 1);
  return {r.first == r.second ? Kind::ExactRank : Kind::SafeBounds, r.first, r.second, p};
}
inline bool absent(const Result &r) { return r.proof != Proof::Unknown; }
inline pair<bool, Result> prefix_result(const DirectPrefix &p, string_view q) {
  bool done = false;
  auto r = p.outside(q, done);
  if (!done)
    return {false, typed(r)};
  unsigned C = p.owner.size() + p.res.size();
  bool equal = q.size() == C;
  if (equal)
    for (unsigned j = 0; j < C; j++)
      if (q[j] != (j < p.owner.size() ? p.owner[j] : p.res[j - p.owner.size()])) {
        equal = false;
        break;
      }
  return {true, typed(r, equal ? Proof::Unknown : Proof::PrefixMismatch)};
}
inline Result cardinality(unsigned n) {
  ck(n < 2);
  return n ? typed({0, 1}) : typed({0, 0}, Proof::EmptyBase);
}
struct Direct : cpp_trie::DirectRun8 {
  using cpp_trie::DirectRun8::DirectRun8;
  Result query_proof(string_view q, string_view owner) const {
    auto outside = [&](string_view prefix) -> int {
      unsigned common = min(q.size(), prefix.size());
      int c = common ? memcmp(q.data(), prefix.data(), common) : 0;
      if (c < 0 || (!c && q.size() < prefix.size()))
        return -1;
      if (c > 0)
        return 1;
      return 0;
    };
    int c = outside(owner);
    if (c)
      return typed(c < 0 ? Range{0, 0} : Range{n(), n()}, Proof::PrefixMismatch);
    q.remove_prefix(owner.size());
    string_view prefix((const char *)w.b.data() + w.off(0), field(16));
    if (q == prefix)
      return typed({0, 0});
    c = outside(prefix);
    if (c)
      return typed(c < 0 ? Range{0, 0} : Range{n(), n()}, Proof::PrefixMismatch);
    q.remove_prefix(prefix.size());
    unsigned node = root(), sum = 0, next = n(), at = 0;
    while (at < q.size()) {
      auto d = desc(node);
      if (!d.degree)
        return typed({sum, min(sum + 1, n())});
      if (d.run != 65535) {
        unsigned count = min<unsigned>(d.out, q.size() - at);
        int order = count ? memcmp(w.b.data() + w.off(10) + d.label, q.data() + at, count) : 0;
        if (order < 0)
          return typed({next, next}, Proof::VerifiedPathMismatch);
        if (order > 0)
          return typed({sum, sum}, Proof::VerifiedPathMismatch);
        at += count;
        if (count < d.out)
          return typed({sum, sum}, Proof::VerifiedPathMismatch);
        node = d.edge;
        continue;
      }
      unsigned byte = (unsigned char)q[at], k = 0;
      bool hit = false;
      if (node == root() && dense_root()) {
        unsigned p = w.off(13);
        for (unsigned j = 0; j < byte / 64; j++)
          k += popcount(w.word(p + 8 * j));
        U word = w.word(p + 8 * (byte / 64));
        k += popcount(word & cpp_trie::mask(byte % 64));
        hit = (word >> (byte % 64)) & 1;
      } else {
        unsigned p = w.off(12) + d.label, hi = d.degree;
        while (k < hi) {
          unsigned m = (k + hi) / 2;
          if (w.b[p + m] < byte)
            k = m + 1;
          else
            hi = m;
        }
        hit = k < d.degree && w.b[p + k] == byte;
      }
      if (k == d.degree)
        return typed({next, next}, Proof::MissingBranch);
      unsigned out = output(node, d.out, k);
      if (!hit)
        return typed({sum + out, sum + out}, Proof::MissingBranch);
      if (k + 1 < d.degree)
        next = sum + output(node, d.out, k + 1);
      sum += out;
      node = child(d.edge + k);
      at++;
    }
    return typed(node == 0 ? Range{sum, min(sum + 1, n())} : Range{sum, sum});
  }
};
struct Span : cpp_trie::SpanRadix8 {
  using cpp_trie::SpanRadix8::SpanRadix8;
  Result query_proof(string_view q, string_view owner) const {
    DirectPrefix p{owner, string_view((const char *)w.b.data() + w.off(0), field(16)), n()};
    auto pre = prefix_result(p, q);
    if (pre.first)
      return pre.second;
    q.remove_prefix(owner.size() + p.res.size());
    unsigned node = 0, at = 0;
    for (;;) {
      auto [a, z] = path(node);
      unsigned count = min<unsigned>(z - a, q.size() - at);
      int order = count ? memcmp(w.b.data() + w.off(10) + a, q.data() + at, count) : 0;
      if (order < 0) {
        unsigned r = rank_before(subtree_end(node));
        return typed({r, r}, Proof::VerifiedPathMismatch);
      }
      if (order > 0) {
        unsigned r = rank_before(node);
        return typed({r, r}, Proof::VerifiedPathMismatch);
      }
      at += count;
      unsigned end = subtree_end(node), r = rank_before(node);
      if (node + 1 == end && count == z - a)
        return typed({r, min(r + 1, n())});
      if (at == q.size()) {
        bool terminal = count == z - a && rank_before(node + 1) > r;
        return typed({r, r}, terminal ? Proof::Unknown : Proof::VerifiedPathMismatch);
      }
      unsigned byte = (unsigned char)q[at];
      if (!node && (root_index() || star())) {
        unsigned lo = 0, hi = field(20);
        while (lo < hi) {
          unsigned m = (lo + hi) / 2, v = root_child(m);
          if (ch(path(v).first) < byte)
            lo = m + 1;
          else
            hi = m;
        }
        if (lo == field(20)) {
          unsigned v = rank_before(end);
          return typed({v, v}, Proof::MissingBranch);
        }
        unsigned v = root_child(lo);
        if (ch(path(v).first) > byte) {
          unsigned rank = rank_before(v);
          return typed({rank, rank}, Proof::MissingBranch);
        }
        node = v;
      } else {
        unsigned child = node + 1;
        for (;;) {
          if (child >= end) {
            unsigned v = rank_before(end);
            return typed({v, v}, Proof::MissingBranch);
          }
          unsigned first = ch(path(child).first);
          if (first > byte) {
            unsigned v = rank_before(child);
            return typed({v, v}, Proof::MissingBranch);
          }
          if (first == byte) {
            node = child;
            break;
          }
          child = subtree_end(child);
        }
      }
    }
  }
};
struct Shared : PathDictView {
  using PathDictView::PathDictView;
  Result query_proof(string_view q) const {
    auto pre = prefix_result(prefix, q);
    if (pre.first)
      return pre.second;
    q.remove_prefix(prefix.owner.size() + prefix.res.size());
    unsigned lo = 0, hi = n, i = 0, d = 0;
    while (hi - lo > 1) {
      auto a = node(i, lo, hi);
      if (a.run <= iw) {
        U bad = a.code ^ queryword(q, d, a.run);
        if (bad) {
          unsigned t = countr_zero(bad), r = bit(q, d + t) ? hi : lo;
          return typed({r, r}, Proof::VerifiedPathMismatch);
        }
      } else {
        unsigned p = path_offset(a.code, a.run);
        for (unsigned used = 0; used < a.run;) {
          unsigned width = min(64u, a.run - used);
          U actual = fastwide(pool, p + used, width), wanted = queryword(q, d + used, width),
            bad = actual ^ wanted;
          if (bad) {
            unsigned t = countr_zero(bad), r = (wanted >> t & 1) ? hi : lo;
            return typed({r, r}, Proof::VerifiedPathMismatch);
          }
          used += width;
        }
      }
      d += a.run;
      if (bit(q, d++)) {
        i += a.split - lo;
        lo = a.split;
      } else {
        ++i;
        hi = a.split;
      }
    }
    return typed({lo, hi});
  }
};
struct Blind : PairedRangeView {
  using PairedRangeView::PairedRangeView;
  Result query_proof(string_view q) const {
    auto pre = prefix_result(prefix, q);
    if (pre.first)
      return pre.second;
    q.remove_prefix(prefix.owner.size() + prefix.res.size());
    const auto [range, depth] = query_suffix(q);
    const auto path_bits = static_cast<uint16_t>(depth <= UINT16_MAX ? depth : 0);
    return {Kind::SpeculativeCandidate, range.first, range.second, Proof::Unknown, path_bits};
  }
  // Actual integration must supply this witness from a completed READ buffer.
  // This interface has no resident key vector and performs no hidden binary search.
  unsigned refine_from_witness(string_view q, const Result &z, string_view key) const {
    if (z.kind == Kind::ExactRank)
      return z.lo;
    if (z.kind == Kind::SafeBounds)
      return z.lo + (key < q);
    if (q == key)
      return z.lo;
    unsigned C = prefix.owner.size() + prefix.res.size();
    q.remove_prefix(C);
    key.remove_prefix(C);
    const unsigned t = witness_first_difference(q, key);
    if (z.witness_path_bits && t >= z.witness_path_bits)
      return z.lo + bit(q, t);
    unsigned lo = 0, hi = n, i = 0, d = 0;
    while (hi - lo > 1) {
      auto [s, run] = node(i, lo, hi);
      ck(t >= d);
      if (t < d + run)
        return bit(q, t) ? hi : lo;
      d += run;
      if (bit(q, d++)) {
        i += s - lo;
        lo = s;
      } else {
        ++i;
        hi = s;
      }
    }
    ck(lo == z.lo);
    return lo + (key < q);
  }
};
} // namespace native_contract
