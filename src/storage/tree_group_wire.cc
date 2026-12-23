#include "storage/tree_group_wire.h"
#include <algorithm>
#if defined(__x86_64__)
#include <nmmintrin.h>
#elif defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
#include <arm_acle.h>
#endif

namespace index_bench::tree_group {
namespace {
template <class T> void put(Bytes &out, size_t off, const T &v) {
  require(off <= out.size() && sizeof(T) <= out.size() - off,
          "wire write bounds");
  std::memcpy(out.data() + off, &v, sizeof(T));
}
template <class T> T get(std::span<const uint8_t> in, size_t off) {
  require(off <= in.size() && sizeof(T) <= in.size() - off, "wire read bounds");
  T v{};
  std::memcpy(&v, in.data() + off, sizeof(T));
  return v;
}
KeyRef append_key(Bytes &out, size_t &pos, const Bound &key) {
  if (!key)
    return {};
  require(pos && pos <= UINT16_MAX && key->size() <= UINT16_MAX,
          "key ref overflow");
  require(pos <= out.size() && key->size() <= out.size() - pos,
          "key blob overflow");
  KeyRef ref{uint16_t(pos), uint16_t(key->size())};
  std::memcpy(out.data() + pos, key->data(), key->size());
  pos += key->size();
  return ref;
}
void put_desc(Bytes &b, size_t off, const GroupDesc &d) {
  put(b, off, addr_raw(d.group_addr));
  put(b, off + 8, d.generation);
  put(b, off + 12, d.payload_bytes);
  put(b, off + 14, d.record_count);
}
GroupDesc get_desc(std::span<const uint8_t> b, size_t off) {
  return {addr_from_raw(get<uint64_t>(b, off)), get<uint32_t>(b, off + 8),
          get<uint16_t>(b, off + 12), get<uint16_t>(b, off + 14)};
}
bool valid_desc(const GroupDesc &d) {
  return d.group_addr != r_addr::Null() && d.group_addr.p_addr % 8 == 0 &&
         d.generation > 0 && d.generation <= Control::kMaxGeneration &&
         d.payload_bytes % 8 == 0 &&
         ((d.payload_bytes == 0) == (d.record_count == 0)) &&
         uint32_t(d.record_count) * 16 <= d.payload_bytes;
}
} // namespace
void IndexLayoutConfig::validate() const {
  require(format_version == 1 && record_alignment == 8,
          "unsupported wire version/alignment");
  require(extent_bytes >= 512 && extent_bytes <= 32768 &&
              std::has_single_bit(extent_bytes),
          "extent size");
  require(upper_page_bytes >= 512 && upper_page_bytes <= 32768 &&
              std::has_single_bit(upper_page_bytes),
          "upper page size");
  require(delta_capacity >= 16 && delta_capacity % 8 == 0 &&
              delta_capacity <= extent_bytes / 2,
          "delta capacity");
  require(group_target_records && group_target_records <= UINT16_MAX,
          "group target");
  require(max_key_bytes && max_key_bytes <= 400, "maximum key size");
  require(48ULL + 2ULL * max_key_bytes <= upper_page_bytes,
          "upper page cannot fit one pivot and high fence");
}
#if defined(__x86_64__)
__attribute__((target("sse4.2")))
#endif
uint32_t crc32c(std::span<const uint8_t> bytes, size_t zero_offset) {
  uint64_t c = UINT32_MAX;
  size_t i = 0;
#if defined(__x86_64__) || (defined(__aarch64__) && defined(__ARM_FEATURE_CRC32))
  for (; i + 8 <= bytes.size(); i += 8) {
    uint64_t word;
    std::memcpy(&word, bytes.data() + i, 8);
    // Same four zero bytes, including a field crossing a word boundary.
    if (zero_offset >= i && zero_offset - i < 8) {
      const unsigned first = unsigned(zero_offset - i);
      const unsigned count = std::min<unsigned>(4, 8 - first);
      word &= ~(((uint64_t(1) << (8 * count)) - 1) << (8 * first));
    } else if (i > zero_offset && i - zero_offset < 4) {
      const unsigned count = unsigned(4 - (i - zero_offset));
      word &= ~((uint64_t(1) << (8 * count)) - 1);
    }
#if defined(__x86_64__)
    c = _mm_crc32_u64(c, word);
#else
    c = __crc32cd(uint32_t(c), word);
#endif
  }
#endif
  for (; i < bytes.size(); ++i) {
    const uint8_t byte = (i >= zero_offset && i - zero_offset < 4) ? 0 : bytes[i];
#if defined(__x86_64__)
    c = _mm_crc32_u8(uint32_t(c), byte);
#elif defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
    c = __crc32cb(uint32_t(c), byte);
#else
    c ^= byte;
    for (unsigned bit=0; bit<8; ++bit)
      c = (c >> 1) ^ ((c & 1) ? UINT32_C(0x82f63b78) : 0);
#endif
  }
  return ~uint32_t(c);
}
Bytes encode_record(const Record &r, const IndexLayoutConfig &cfg) {
  require(r.key.size() <= cfg.max_key_bytes && r.value.size() <= UINT16_MAX,
          "record field length");
  const auto n =
      align_up(sizeof(RecordHeader) + r.key.size() + r.value.size(), 8);
  require(n <= cfg.delta_capacity, "record cannot fit Delta");
  Bytes b(n, 0);
  RecordHeader h{uint32_t(n), uint16_t(r.key.size()), uint16_t(r.value.size()),
                 0};
  put(b, 0, h);
  std::memcpy(b.data() + 12, r.key.data(), r.key.size());
  std::memcpy(b.data() + 12 + r.key.size(), r.value.data(), r.value.size());
  h.crc32c = crc32c(b, 8);
  put(b, 0, h);
  return b;
}
bool valid_record_size(const RecordHeader &h, uint64_t available) {
  const uint64_t expected = align_up(12ULL + h.key_len + h.value_len, 8);
  return h.total_bytes == expected && h.total_bytes >= 16 &&
         h.total_bytes <= available;
}
std::optional<WireRecordView> decode_record_view(std::span<const uint8_t> b, bool verify_crc) {
  if (b.size() < 12)
    return std::nullopt;
  auto h = get<RecordHeader>(b, 0);
  if (!valid_record_size(h, b.size()) || h.total_bytes != b.size() ||
      (verify_crc && crc32c(b, 8) != h.crc32c))
    return std::nullopt;
  for (size_t i = 12ULL + h.key_len + h.value_len; i < b.size(); ++i)
    if (b[i])
      return std::nullopt;
  return WireRecordView{
      std::string_view(reinterpret_cast<const char*>(b.data()+12),h.key_len),
      std::string_view(reinterpret_cast<const char*>(b.data()+12+h.key_len),h.value_len),b};
}
std::optional<Record> decode_record(std::span<const uint8_t> b, bool verify_crc) {
  if (b.size() < 12)
    return std::nullopt;
  auto h = get<RecordHeader>(b, 0);
  if (!valid_record_size(h, b.size()) || h.total_bytes != b.size() ||
      (verify_crc && crc32c(b, 8) != h.crc32c))
    return std::nullopt;
  for (size_t i = 12ULL + h.key_len + h.value_len; i < b.size(); ++i)
    if (b[i])
      return std::nullopt;
  return Record{
      std::string(reinterpret_cast<const char *>(b.data() + 12), h.key_len),
      std::string(reinterpret_cast<const char *>(b.data() + 12 + h.key_len),
                  h.value_len)};
}
Bound decode_bound(std::span<const uint8_t> b, KeyRef r, uint32_t minimum) {
  if (!r.offset) {
    require(!r.bytes, "invalid infinity key ref");
    return std::nullopt;
  }
  require(r.offset >= minimum && r.offset <= b.size() &&
              r.bytes <= b.size() - r.offset,
          "key ref bounds");
  return std::string(reinterpret_cast<const char *>(b.data() + r.offset),
                     r.bytes);
}
std::optional<Bytes> encode_upper(const UpperImage &p, uint32_t n) {
  require(n <= UINT16_MAX && n >= 24, "upper wire size");
  const size_t stride = p.level ? sizeof(InternalSlot) : sizeof(TerminalSlot);
  size_t pos = 24 + stride * p.entries.size();
  if (p.entries.size() > UINT16_MAX || pos > n)
    return std::nullopt;
  size_t key_bytes = p.high ? p.high->size() : 0;
  for (size_t i = 0; i < p.entries.size(); ++i) {
    if (i)
      require(less(p.entries[i - 1].pivot, p.entries[i].pivot),
              "unordered upper pivots");
    if (p.entries[i].pivot)
      key_bytes += p.entries[i].pivot->size();
    else
      require(i == 0, "negative infinity must be first");
  }
  if (key_bytes > n - pos)
    return std::nullopt;
  Bytes b(n, 0);
  put(b, 0, p.version_lock);
  put(b, 8, addr_raw(p.right));
  put(b, 20, uint16_t(p.entries.size()));
  put(b, 22, p.level);
  uint8_t bits = (!p.high ? 1 : 0) |
                 (!p.entries.empty() && !p.entries.front().pivot ? 2 : 0);
  put(b, 23, bits);
  for (size_t i = 0; i < p.entries.size(); ++i) {
    const auto &e = p.entries[i];
    auto ref = append_key(b, pos, e.pivot);
    put(b, 24 + i * stride, ref);
    if (p.level) {
      require(e.child != r_addr::Null(), "null upper child");
      put(b, 24 + i * stride + 8, addr_raw(e.child));
    } else {
      require(valid_desc(e.desc), "invalid GroupDesc fields");
      put_desc(b, 24 + i * stride + 8, e.desc);
    }
  }
  put(b, 16, append_key(b, pos, p.high));
  return b;
}
UpperImage decode_upper(std::span<const uint8_t> b, uint32_t n) {
  require(b.size() == n && n >= 24, "upper read size");
  UpperImage p;
  p.version_lock = get<uint64_t>(b, 0);
  p.right = addr_from_raw(get<uint64_t>(b, 8));
  p.level = b[22];
  require(!(b[23] & ~3U), "upper boundary bits");
  const auto count = get<uint16_t>(b, 20);
  const size_t stride = p.level ? 16 : 24;
  const size_t blob = 24 + size_t(count) * stride;
  require(blob <= n, "upper count bounds");
  p.high = decode_bound(b, get<KeyRef>(b, 16), blob);
  require(bool(p.high) == !(b[23] & 1), "upper high boundary mismatch");
  require(bool(p.high) == (p.right != r_addr::Null()),
          "upper high fence/sibling mismatch");
  for (size_t i = 0; i < count; ++i) {
    UpperEntry e;
    e.pivot = decode_bound(b, get<KeyRef>(b, 24 + i * stride), blob);
    require(e.pivot || (i == 0 && (b[23] & 2)), "unmarked infinity pivot");
    if (p.level) {
      e.child = addr_from_raw(get<uint64_t>(b, 24 + i * stride + 8));
      require(e.child != r_addr::Null(), "null child");
    } else {
      e.desc = get_desc(b, 24 + i * stride + 8);
      require(valid_desc(e.desc), "invalid descriptor");
    }
    if (!p.entries.empty())
      require(less(p.entries.back().pivot, e.pivot), "upper key order");
    require(!p.high || !e.pivot || *e.pivot < *p.high,
            "pivot exceeds high fence");
    p.entries.push_back(std::move(e));
  }
  require(!p.level || count, "empty internal page");
  return p;
}
std::optional<ExtentImage> encode_extent(std::span<const Record> records,
                                         const Bound &low, const Bound &high,
                                         r_addr self, r_addr next,
                                         uint32_t generation,
                                         const IndexLayoutConfig &cfg) {
  cfg.validate();
  std::vector<Bytes> encoded;
  size_t total = 0;
  for (size_t i = 0; i < records.size(); ++i) {
    require(at_or_after(records[i].key, low) && below(records[i].key, high),
            "record outside extent");
    if (i)
      require(records[i - 1].key < records[i].key, "Base not strictly ordered");
    encoded.push_back(encode_record(records[i], cfg));
    total += encoded.back().size();
  }
  const size_t groups =
      std::max<size_t>(1, (records.size() + cfg.group_target_records - 1) /
                              cfg.group_target_records);
  const size_t fence_bytes =
      (low ? low->size() : 0) + (high ? high->size() : 0);
  const size_t dir = align_up(48 + fence_bytes, 2),
               base = align_up(dir + groups * 6, 8);
  if (base + total > cfg.extent_bytes - cfg.delta_capacity ||
      groups > UINT16_MAX)
    return std::nullopt;
  ExtentImage out;
  out.bytes.assign(cfg.extent_bytes, 0);
  size_t pos = 48;
  out.header.low_fence = append_key(out.bytes, pos, low);
  out.header.high_fence = append_key(out.bytes, pos, high);
  out.header.reserve_control = Control::make(generation, ExtentState::Building);
  out.header.next_or_redirect = next;
  out.header.base_offset = base;
  out.header.base_bytes = total;
  out.header.group_dir_offset = dir;
  out.header.group_count = groups;
  // Encode scalar fields explicitly; do not serialize r_addr bitfield object
  // representations.
  put(out.bytes, 0, out.header.reserve_control);
  put(out.bytes, 8, addr_raw(next));
  put(out.bytes, 16, uint32_t(base));
  put(out.bytes, 20, uint32_t(total));
  put(out.bytes, 24, uint32_t(dir));
  put(out.bytes, 28, uint32_t(groups));
  put(out.bytes, 32, UINT64_MAX);
  put(out.bytes, 40, out.header.low_fence);
  put(out.bytes, 44, out.header.high_fence);
  pos = base;
  for (size_t g = 0; g < groups; ++g) {
    const size_t first = g * cfg.group_target_records,
                 end =
                     std::min(records.size(), first + cfg.group_target_records),
                 start = pos;
    for (size_t i = first; i < end; ++i) {
      std::memcpy(out.bytes.data() + pos, encoded[i].data(), encoded[i].size());
      pos += encoded[i].size();
    }
    GroupDirEntry d{uint16_t(start), uint16_t(pos - start),
                    uint16_t(end - first)};
    out.directory.push_back(d);
    put(out.bytes, dir + g * 6, d);
    out.pivots.push_back(
        {g == 0 ? low : Bound(records[first].key),
         {add(self, start), generation, d.payload_bytes, d.record_count},
         {}});
  }
  return out;
}
ExtentHeader decode_extent_header(std::span<const uint8_t> b,
                                  const IndexLayoutConfig &cfg) {
  require(b.size() >= 48, "short ExtentHeader");
  ExtentHeader h;
  h.reserve_control = get<uint64_t>(b, 0);
  h.next_or_redirect = addr_from_raw(get<uint64_t>(b, 8));
  h.base_offset = get<uint32_t>(b, 16);
  h.base_bytes = get<uint32_t>(b, 20);
  h.group_dir_offset = get<uint32_t>(b, 24);
  h.group_count = get<uint32_t>(b, 28);
  h.sealed_reservation_end = get<uint64_t>(b, 32);
  h.low_fence = get<KeyRef>(b, 40);
  h.high_fence = get<KeyRef>(b, 44);
  require(Control::generation(h.reserve_control) > 0, "invalid generation");
  require(h.group_count && h.group_dir_offset >= 48 &&
              uint64_t(h.group_dir_offset) + 6ULL * h.group_count <=
                  h.base_offset,
          "directory geometry");
  require(h.base_offset % 8 == 0 && uint64_t(h.base_offset) + h.base_bytes <=
                                        cfg.extent_bytes - cfg.delta_capacity,
          "Base geometry");
  return h;
}
} // namespace index_bench::tree_group
