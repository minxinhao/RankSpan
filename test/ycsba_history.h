#pragma once
#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <limits>
#include <span>
#include <stdexcept>
#include <vector>
namespace index_bench::ycsba {
inline constexpr uint64_t magic = 0x315f414253435959ULL;
struct Access {
  uint64_t key, generation, position_kind, value;
};
static_assert(sizeof(Access) == 32);
struct Header {
  uint64_t signature = magic, records = 0, ops = 0, reads = 0, updates = 0, digest = 0,
           reserved0 = 0, reserved1 = 0;
};
static_assert(sizeof(Header) == 64);
inline uint64_t hash(uint64_t h, const void *p, size_t n) {
  auto *b = static_cast<const uint8_t *>(p);
  for (size_t i = 0; i < n; ++i)
    h = (h ^ b[i]) * 1099511628211ULL;
  return h;
}
inline bool update(const Access &a) { return a.position_kind & 1; }
inline Access put(uint64_t key, uint64_t gen, uint64_t offset, uint64_t value) {
  return {key, gen, (offset << 1) | 1, value};
}
inline Access get(uint64_t key, uint64_t gen, uint64_t tail, uint64_t value) {
  return {key, gen, tail << 1, value};
}
inline bool before(const Access &a, const Access &b) {
  if (a.key != b.key)
    return a.key < b.key;
  if (a.generation != b.generation)
    return a.generation < b.generation;
  return a.position_kind < b.position_kind;
}
inline void require(bool b, const char *m) {
  if (!b)
    throw std::runtime_error(m);
}
inline uint64_t version_value(uint64_t original, uint64_t source, uint64_t local) {
  require(source < 0x80000000ULL && local < 0x100000000ULL, "A value ID bound");
  return original ^ (0x8000000000000000ULL | (source << 32) | local);
}
// Generation strictly increases on every range rebuild/split. Within a
// generation, FAA byte offset orders writes. A validated Get consumes the
// CRC-complete Delta prefix below its captured header tail. Sorting Get at
// (tail,kind=0) BEFORE Update at (same offset,kind=1) implements the strict cut.
inline std::vector<uint64_t> validate(std::vector<Access> &rows, uint64_t records,
                                      const std::function<uint64_t(uint64_t)> &initial, Header &h) {
  std::sort(rows.begin(), rows.end(), before);
  std::vector<uint64_t> expected(records);
  for (uint64_t k = 0; k < records; ++k)
    expected[k] = initial(k);
  Access previous{};
  bool have_update = false;
  uint64_t key = ~uint64_t{0};
  h.records = records;
  h.ops = rows.size();
  h.reads = h.updates = 0;
  for (const auto &r : rows) {
    require(r.key < records && r.generation > 0, "A history key/generation");
    if (r.key != key) {
      key = r.key;
      have_update = false;
    }
    if (update(r)) {
      if (have_update)
        require(previous.generation != r.generation || previous.position_kind != r.position_kind,
                "duplicate A write version");
      expected[r.key] = r.value;
      previous = r;
      have_update = true;
      ++h.updates;
    } else {
      require(r.value == expected[r.key],
              "A Get differs from independently replayed generation/tail snapshot");
      ++h.reads;
    }
  }
  h.digest = hash(14695981039346656037ULL, expected.data(), expected.size() * 8);
  return expected;
}
inline void save_history(const std::filesystem::path &p, uint64_t records,
                         const std::vector<std::vector<Access>> &sources) {
  std::ofstream o(p, std::ios::binary);
  require(bool(o), "A history output");
  Header h;
  h.records = records;
  for (auto &v : sources)
    h.ops += v.size();
  o.write(reinterpret_cast<const char *>(&h), sizeof(h));
  for (auto &v : sources)
    o.write(reinterpret_cast<const char *>(v.data()), v.size() * sizeof(Access));
  require(bool(o), "A history write");
}
inline void read_history(const std::filesystem::path &p, uint64_t records,
                         std::vector<Access> &out) {
  std::ifstream in(p, std::ios::binary);
  Header h;
  in.read(reinterpret_cast<char *>(&h), sizeof(h));
  require(bool(in) && h.signature == magic && h.records == records && h.ops <= 100000000,
          "A history header");
  require(std::filesystem::file_size(p) == sizeof(h) + h.ops * sizeof(Access), "A history size");
  size_t old = out.size();
  out.resize(old + h.ops);
  in.read(reinterpret_cast<char *>(out.data() + old), h.ops * sizeof(Access));
  require(bool(in), "A history read");
}
inline void save_expected(const std::filesystem::path &p, const Header &h,
                          const std::vector<uint64_t> &values) {
  std::ofstream o(p, std::ios::binary);
  o.write(reinterpret_cast<const char *>(&h), sizeof(h));
  o.write(reinterpret_cast<const char *>(values.data()), values.size() * 8);
  require(bool(o), "A expected write");
}
inline std::vector<uint64_t> load_expected(const std::filesystem::path &p, uint64_t records) {
  std::ifstream in(p, std::ios::binary);
  Header h;
  in.read(reinterpret_cast<char *>(&h), sizeof(h));
  require(bool(in) && h.signature == magic && h.records == records, "A expected header");
  require(std::filesystem::file_size(p) == sizeof(h) + records * 8, "A expected size");
  std::vector<uint64_t> out(records);
  in.read(reinterpret_cast<char *>(out.data()), out.size() * 8);
  require(bool(in), "A expected read");
  require(hash(14695981039346656037ULL, out.data(), out.size() * 8) == h.digest,
          "A expected digest");
  return out;
}
} // namespace index_bench::ycsba
