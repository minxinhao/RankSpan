struct LinearIntervalAC {
  DirectAC a;
  LinearIntervalAC(span<const unsigned char> b) : a(b) {}
  LinearIntervalAC(span<const unsigned char> b, string_view owner) : a(b, owner) {}
  U word(const unsigned char *p, unsigned k) const {
    unsigned at = 8 * k;
    U v = 0;
    if (at + 8 <= a.wb)
      memcpy(&v, p + at, 8);
    else
      for (unsigned j = at; j < a.wb; j++)
        v |= U(p[j]) << (8 * (j - at));
    return v;
  }
  B query(string_view q) const {
    bool done;
    auto z = a.prefix.outside(q, done);
    if (done)
      return z;
    q.remove_prefix(a.prefix.owner.size() + a.prefix.res.size());
    unsigned lo = 0, hi = a.n, mi = 0;
    for (unsigned base = 0; base < a.D; base += 64) {
      unsigned len = min(64u, a.D - base);
      U query = queryword(q, base, len), mixed = fastwide(a.b, a.flags * 8 + base, len),
        constant = fastwide(a.b, a.constant * 8 + base, len),
        valid = len == 64 ? ~U(0) : (U(1) << len) - 1, bad = (query ^ constant) & ~mixed & valid;
      unsigned stop = bad ? countr_zero(bad) : len;
      U pending = mixed & (stop == 64 ? ~U(0) : (U(1) << stop) - 1);
      while (pending) {
        unsigned d = countr_zero(pending);
        pending &= pending - 1;
        unsigned code = a.mode == 4 ? 2 * mi++ : fastbits(a.b, a.ids * 8 + U(mi++) * a.iw, a.iw),
                 t = code / 2;
        ck(t < a.T);
        const unsigned char *plane = a.b.data() + a.data + t * a.wb;
        U polarity = (code & 1) ? ~U(0) : 0;
        unsigned first = lo / 64, last = (hi - 1) / 64;
        if ((query >> d) & 1) {
          unsigned next = lo;
          for (unsigned k = last + 1; k-- > first;) {
            U zeros = ~(word(plane, k) ^ polarity);
            if (k == first && lo % 64)
              zeros &= ~U(0) << (lo % 64);
            if (k == last && hi % 64)
              zeros &= (U(1) << (hi % 64)) - 1;
            if (zeros) {
              next = k * 64 + 64 - countl_zero(zeros);
              break;
            }
          }
          lo = next;
        } else {
          unsigned next = hi;
          for (unsigned k = first; k <= last; k++) {
            U ones = word(plane, k) ^ polarity;
            if (k == first && lo % 64)
              ones &= ~U(0) << (lo % 64);
            if (k == last && hi % 64)
              ones &= (U(1) << (hi % 64)) - 1;
            if (ones) {
              next = k * 64 + countr_zero(ones);
              break;
            }
          }
          hi = next;
        }
        if (hi - lo <= 1)
          return {lo, hi};
      }
      if (bad) {
        unsigned r = ((query >> stop) & 1) ? hi : lo;
        return {r, r};
      }
    }
    throw runtime_error("linear interval did not reach G1");
  }
};
