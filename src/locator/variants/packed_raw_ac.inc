Bytes packedRawAC10(const Bytes &legacy, string_view owner) {
  unsigned N = get(legacy, 4), D = get(legacy, 16), C = get(legacy, 12), T = get(legacy, 20);
  ck(N < 65536 && D < 65536 && T < 65536 && C >= owner.size());
  Bytes b;
  u16(b, N);
  u16(b, D);
  u16(b, C - owner.size());
  b.push_back(1);
  b.push_back(9);
  u16(b, T);
  b.insert(b.end(), legacy.begin() + 32 + owner.size(), legacy.begin() + 32 + C);
  b.insert(b.end(), legacy.begin() + 32 + C, legacy.end());
  ck(b.size() == 10 + C - owner.size() + legacy.size() - 32 - C);
  return b;
}

Bytes constbuild(const Bytes &ac, string_view owner) {
  Bytes z;
  unsigned n = get(ac, 4), C = get(ac, 12), D = get(ac, 16), G = get(ac, 8), K = get(ac, 24),
           iw = get(ac, 28), db = (D + 7) / 8, wb = (n + 7) / 8;
  u16(z, n);
  u16(z, D);
  u16(z, C - owner.size());
  z.push_back(G);
  z.push_back(4);
  z.insert(z.end(), ac.begin() + 32 + owner.size(), ac.begin() + 32 + C + 2 * db);
  size_t ids = 32 + C + 2 * db, pool = ids + (K * iw + 7) / 8;
  for (unsigned j = 0; j < K; j++) {
    unsigned code = bits(ac, ids * 8 + j * iw, iw);
    for (unsigned i = 0; i < wb; i++) {
      unsigned v = ac[pool + (code / 2) * wb + i] ^ (code & 1 ? 255 : 0);
      if (i + 1 == wb && n % 8)
        v &= (1 << (n % 8)) - 1;
      z.push_back(v);
    }
  }
  return z;
}
