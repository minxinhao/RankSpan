#include "variants/ac_dynamic.h"
#include <cstdlib>
#include <utility>

using namespace std;
using namespace ac_dynamic;
using B = pair<unsigned, unsigned>;
using U = uint64_t;
void ck(bool x) {
  if (!x)
    throw runtime_error("hybrid invariant");
}
void u16(Bytes &b, unsigned x) {
  ck(x < 65536);
  b.push_back(x);
  b.push_back(x >> 8);
}
unsigned g16(span<const unsigned char> b, size_t p) {
  ck(p + 2 <= b.size());
  return b[p] | (unsigned(b[p + 1]) << 8);
}

struct BitWriter {
  Bytes b;
  size_t n = 0;
  // The explicit flat builder keeps the existing least-significant-bit wire order.
  // Whole-byte chunks avoid a branch and vector boundary check for every bit.
  bool packed = [] {
    const char *mode = std::getenv("DMINDEX_COMPACT_BUILD_FAST");
    return mode && std::string_view(mode) == "flat";
  }();
  void add(unsigned v, unsigned w) {
    if (!packed) {
      for (unsigned i = 0; i < w; i++) {
        if (n % 8 == 0)
          b.push_back(0);
        if (v >> i & 1)
          b[n / 8] |= 1 << (n % 8);
        ++n;
      }
      return;
    }
    if (!w)
      return;
    ck(w <= 32);
    const size_t at = n / 8;
    const unsigned shift = n % 8;
    const size_t bytes = (shift + w + 7) / 8;
    b.resize(at + bytes, 0);
    const uint64_t word = (uint64_t(v) & ((uint64_t(1) << w) - 1)) << shift;
    for (size_t i = 0; i < bytes; ++i)
      b[at + i] |= uint8_t(word >> (8 * i));
    n += w;
  }
  void gamma(unsigned v) {
    ck(v);
    unsigned w = bit_width(v);
    add(0, w - 1);
    for (unsigned i = w; i-- > 0;)
      add((v >> i) & 1, 1);
  }
};
size_t chunklen(span<const unsigned char> b, size_t p, unsigned N) {
  ck(p < b.size());
  unsigned mode = b[p], wb = (N + 7) / 8, w = bit_width(N - 1);
  if (mode == 0)
    return 1 + wb;
  if (mode == 1)
    return 5 + (g16(b, p + 3) + 7) / 8;
  if (mode == 2 || mode == 3)
    return 3 + (g16(b, p + 1) * w + 7) / 8;
  ck(mode == 4);
  return 3 + 4 * g16(b, p + 1);
}
