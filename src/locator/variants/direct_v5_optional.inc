U fastwide(span<const unsigned char> b, size_t p, unsigned w) {
  ck(w <= 64 && p + w <= b.size() * 8);
  if (!w)
    return 0;
  size_t at = p / 8;
  unsigned shift = p % 8;
  U v = 0;
  if (b.size() - at >= 8)
    memcpy(&v, b.data() + at, 8);
  else
    for (unsigned j = 0; j < b.size() - at; j++)
      v |= U(b[at + j]) << (8 * j);
  v >>= shift;
  if (shift && w + shift > 64) {
    ck(at + 8 < b.size());
    v |= U(b[at + 8]) << (64 - shift);
  }
  return w == 64 ? v : v & ((U(1) << w) - 1);
}
unsigned fastbits(span<const unsigned char> b, size_t p, unsigned w) {
  ck(w <= 32);
  return fastwide(b, p, w);
}
unsigned reverse32(unsigned v) {
  v = ((v & 0x55555555) << 1) | ((v >> 1) & 0x55555555);
  v = ((v & 0x33333333) << 2) | ((v >> 2) & 0x33333333);
  v = ((v & 0x0f0f0f0f) << 4) | ((v >> 4) & 0x0f0f0f0f);
  v = (v << 24) | ((v & 0xff00) << 8) | ((v >> 8) & 0xff00) | (v >> 24);
  return v;
}
struct FastReader {
  span<const unsigned char> b;
  size_t n = 0, limit;
  FastReader(span<const unsigned char> x, size_t l) : b(x), limit(l) {}
  unsigned get(unsigned w) {
    ck(n + w <= limit && w <= 32);
    if (w == 1) {
      unsigned v = (b[n / 8] >> (n % 8)) & 1;
      n++;
      return v;
    }
    unsigned v = fastbits(b, n, w);
    n += w;
    return v;
  }
  unsigned gamma() {
    ck(n < limit);
    if ((b[n / 8] >> (n % 8)) & 1) {
      n++;
      return 1;
    }
    unsigned avail = min<size_t>(32, limit - n);
    ck(avail);
    unsigned v = fastbits(b, n, avail), z = countr_zero(v);
    ck(z < avail && z < 31);
    n += z + 1;
    if (!z)
      return 1;
    unsigned tail = get(z);
    return (1u << z) | (reverse32(tail) >> (32 - z));
  }
};
Plane fastall(unsigned n) {
  Plane p{};
  unsigned words = (n + 63) / 64;
  for (unsigned i = 0; i < words; i++)
    p[i] = ~U(0);
  if (n % 64)
    p[words - 1] = (U(1) << (n % 64)) - 1;
  return p;
}
void insertbits(Plane &a, unsigned at, U v, unsigned w) {
  unsigned word = at / 64, shift = at % 64;
  a[word] |= v << shift;
  if (shift && shift + w > 64) {
    ck(word + 1 < 32);
    a[word + 1] |= v >> (64 - shift);
  }
}
// Direct byte queries: no expanded nodes or reconstructed AC pool.
struct DirectPrefix {
  string_view owner, res;
  unsigned n;
  B outside(string_view q, bool &done) const {
    size_t cl = owner.size() + res.size();
    for (size_t i = 0; i < min(q.size(), cl); i++) {
      unsigned a = (unsigned char)q[i],
               b = (unsigned char)(i < owner.size() ? owner[i] : res[i - owner.size()]);
      if (a != b) {
        done = true;
        unsigned r = a < b ? 0 : n;
        return {r, r};
      }
    }
    if (q.size() <= cl) {
      done = true;
      return {0, 0};
    }
    done = false;
    return {};
  }
};
U queryword(string_view q, unsigned base, unsigned len) {
  U v = 0;
  for (unsigned i = 0; i < len;) {
    unsigned at = base + i, index = at / 9, skip = at % 9, take = min(9 - skip, len - i),
             symbol = index < q.size() ? unsigned((unsigned char)q[index]) + 1 : 0,
             reverse = reverse32(symbol) >> (32 - 9);
    v |= U((reverse >> skip) & ((1u << take) - 1)) << i;
    i += take;
  }
  return v;
}
struct DirectAC {
  span<const unsigned char> b;
  unsigned n, D, T, K = 0, iw, db, wb, mode;
  size_t flags, constant, ids, dir, data;
  DirectPrefix prefix;
  DirectAC(span<const unsigned char> x, string_view owner)
      : b(x), n(g16(b, 0)), D(g16(b, 2)), T(x[7] == 4 ? 0 : g16(b, 8)), db((D + 7) / 8),
        wb((n + 7) / 8), mode(b[7]), flags((x[7] == 4 ? 8 : 10) + g16(b, 4)), constant(flags + db),
        ids(constant + db),
        prefix{owner, string_view((const char *)b.data() + (x[7] == 4 ? 8 : 10), g16(b, 4)), n} {
    ck(mode == 3 || mode == 6 || mode == 7 || mode == 9 || mode == 4);
    for (unsigned j = 0; j < db; j++)
      K += popcount(b[flags + j]);
    if (mode == 4) {
      T = K;
      iw = 0;
      dir = data = ids;
      ck(data + T * wb == b.size());
    } else {
      iw = T ? bit_width(2 * T - 1) : 0;
      dir = ids + (K * iw + 7) / 8;
      data = dir + (mode == 9   ? 0
                    : mode == 3 ? 4 * (T + 1)
                    : mode == 6 ? 2 * (T + 1)
                                : 2 * ((T + 7) / 8));
      ck(data <= b.size());
    }
  }
  DirectAC(span<const unsigned char> x)
      : b(x), n(get(b, 4)), D(get(b, 16)), T(get(b, 20)), K(get(b, 24)), iw(get(b, 28)),
        db((D + 7) / 8), wb((n + 7) / 8), mode(8), flags(32 + get(b, 12)), constant(flags + db),
        ids(constant + db), dir(0), data(ids + (K * iw + 7) / 8),
        prefix{"", string_view((const char *)b.data() + 32, get(b, 12)), n} {
    ck(get(b, 0) == 0x32434d41 && data + T * wb == b.size());
  }
  size_t payload(unsigned t) const {
    ck(t < T);
    if (mode == 3)
      return data + get(b, dir + 4 * t);
    if (mode == 6)
      return data + g16(b, dir + 2 * t);
    unsigned first = t / 8 * 8;
    size_t p = data + g16(b, dir + 2 * (t / 8));
    for (unsigned j = first; j < t; j++)
      p += chunklen(b, p, n);
    return p;
  }
  Plane plane(unsigned t) const {
    Plane a{};
    ck(t < T);
    if (mode == 8 || mode == 9 || mode == 4) {
      size_t p = data + t * wb;
      memcpy(a.data(), b.data() + p, wb);
      return a;
    }
    size_t p = payload(t);
    ck(p < b.size());
    unsigned kind = b[p++];
    if (kind == 0) {
      ck(p + wb <= b.size());
      memcpy(a.data(), b.data() + p, wb);
    } else if (kind == 1) {
      unsigned lo = g16(b, p), len = g16(b, p + 2);
      p += 4;
      ck(lo + len <= n && p + (len + 7) / 8 <= b.size());
      for (unsigned i = 0; i < len; i += 64) {
        unsigned w = min(64u, len - i);
        insertbits(a, lo + i, fastwide(b, p * 8 + i, w), w);
      }
    } else if (kind == 2 || kind == 3) {
      unsigned count = g16(b, p), w = bit_width(n - 1);
      p += 2;
      ck(p + (count * w + 7) / 8 <= b.size());
      if (kind == 3)
        a = fastall(n);
      for (unsigned i = 0; i < count; i++) {
        unsigned at = fastbits(b, p * 8 + i * w, w);
        ck(at < n);
        a[at / 64] ^= U(1) << (at % 64);
      }
    } else {
      ck(kind == 4);
      unsigned count = g16(b, p);
      p += 2;
      ck(p + 4 * count <= b.size());
      for (unsigned i = 0; i < count; i++) {
        unsigned lo = g16(b, p), len = g16(b, p + 2);
        p += 4;
        ck(lo + len <= n);
        while (len) {
          unsigned w = min(len, 64 - lo % 64);
          U v = w == 64 ? ~U(0) : (U(1) << w) - 1;
          insertbits(a, lo, v, w);
          lo += w;
          len -= w;
        }
      }
    }
    return a;
  }
  B query(string_view q) const {
    bool done;
    auto z = prefix.outside(q, done);
    if (done)
      return z;
    q.remove_prefix(prefix.owner.size() + prefix.res.size());
    Plane universe{};
    unsigned words = (n + 63) / 64;
    for (unsigned j = 0; j < words; j++)
      universe[j] = ~U(0);
    if (n % 64)
      universe[words - 1] = (U(1) << (n % 64)) - 1;
    Plane mask = universe;
    unsigned mi = 0;
    for (unsigned base = 0; base < D; base += 64) {
      unsigned len = min(64u, D - base);
      U query = queryword(q, base, len), m = fastwide(b, flags * 8 + base, len),
        c = fastwide(b, constant * 8 + base, len);
      U valid = len == 64 ? ~U(0) : (U(1) << len) - 1, bad = (query ^ c) & ~m & valid;
      unsigned stop = bad ? countr_zero(bad) : len;
      U pending = m & (stop == 64 ? ~U(0) : (U(1) << stop) - 1);
      while (pending) {
        unsigned d = countr_zero(pending);
        pending &= pending - 1;
        unsigned code = mode == 4 ? 2 * mi++ : fastbits(b, ids * 8 + mi++ * iw, iw);
        Plane w = plane(code / 2), prev = mask;
        if (code & 1)
          for (unsigned j = 0; j < words; j++)
            w[j] ^= universe[j];
        bool x = (query >> d) & 1;
        unsigned ct = 0;
        for (unsigned j = 0; j < words; j++) {
          mask[j] &= x ? w[j] : ~w[j];
          ct += popcount(mask[j]);
        }
        if (ct <= 1) {
          unsigned r;
          if (ct)
            r = first(mask);
          else {
            Plane left{};
            unsigned leftct = 0;
            for (unsigned j = 0; j < words; j++) {
              left[j] = prev[j] & ~w[j];
              leftct += popcount(left[j]);
            }
            r = first(prev) + (x ? leftct : 0);
          }
          return {r, r + ct};
        }
      }
      if (bad) {
        unsigned r = first(mask) + (((query >> stop) & 1) ? count(mask) : 0);
        return {r, r};
      }
    }
    throw runtime_error("direct AC no interval");
  }
};
