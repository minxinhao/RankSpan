#include "delta/delta_ds12.h"
#include <array>
#include "extent/art_ra_wire.h"
#include "delta/bi_delta_live.h"

#include <algorithm>
#include <limits>

namespace index_bench::art_ra {
namespace {
using art8::check;
constexpr size_t align8(size_t n) { return (n + 7) & ~size_t(7); }
constexpr uint64_t AddressLimit = 1ULL << 48;
constexpr size_t MaxMetaBytes = 8192;
constexpr size_t RecordHeaderBytes = 8;
constexpr size_t CrcOffset = 4;
constexpr size_t MinDsRecordBytes = Control::Packed::kMinRecordBytes;

template <class T> T load(std::span<const uint8_t> bytes, size_t at) {
  check(at <= bytes.size() && sizeof(T) <= bytes.size() - at, "ART-RA wire read");
  T value;
  std::memcpy(&value, bytes.data() + at, sizeof(value));
  return value;
}

template <class T> void store(std::span<uint8_t> bytes, size_t at, T value) {
  check(at <= bytes.size() && sizeof(T) <= bytes.size() - at, "ART-RA wire write");
  std::memcpy(bytes.data() + at, &value, sizeof(value));
}

void append_text(Bytes &bytes, std::string_view text) {
  if (!text.empty())
    bytes.insert(bytes.end(), text.begin(), text.end());
}

void validate_slots(std::span<const UpperSlot> slots) {
  std::array<bool, 256> used{};
  for (const auto &[slot, end] : slots) {
    check(!slot.frozen() && slot.raw && slot.start() <= end, "ART-RA slot bounds");
    check(slot.is_extent() || slot.start() == end, "ART-RA internal slot range");
    (void)slot.read_bytes();
    for (unsigned c = slot.start(); c <= end; ++c) {
      check(!used[c], "ART-RA overlapping Upper slots");
      used[c] = true;
    }
  }
}

size_t bitmap_bytes(size_t base_bytes) { return (base_bytes + 63) / 64; }
size_t anchor_bytes(unsigned n) { return n ? 2 * ((n - 1) / 32) : 0; }

} // namespace

size_t upper_bytes(size_t capacity) {
  check(capacity >= 4 && capacity <= 256 && std::has_single_bit(capacity), "ART-RA Upper capacity");
  return align8(end_char_offset(capacity, capacity));
}

size_t Slot::capacity() const {
  check(raw && !is_extent() && !(raw & (1ULL << 53)), "ART-RA internal slot");
  const unsigned type = (raw >> 48) & 31;
  const auto capacity = art8::capacity(art8::NodeType(type));
  check(capacity != 0, "ART-RA internal slot type");
  return capacity;
}

size_t Slot::read_bytes() const {
  check(raw && raw != Frozen, "ART-RA empty slot");
  return is_extent() ? (((raw >> 45) & 511) + 1) * 16 : upper_bytes(capacity());
}

Slot Slot::internal(Address address, size_t capacity, uint8_t start) {
  (void)upper_bytes(capacity);
  const auto type = art8::NodeType(std::countr_zero(capacity) - 1);
  return {art8::ChildSlot::internal(address, type, start).raw};
}

Slot Slot::extent(Address address, size_t meta_bytes, size_t allocation, uint8_t start) {
  check(address.mn < 8 && address.byte < AddressLimit && address.byte % 64 == 0,
        "ART-RA extent slot address");
  check(meta_bytes && meta_bytes <= MaxMetaBytes, "ART-RA extent meta length");
  const size_t rounded = (meta_bytes + 15) & ~size_t(15);
  check(rounded <= allocation && allocation <= AddressLimit - address.byte,
        "ART-RA extent read exceeds allocation");
  return {Leaf | (uint64_t(start) << 54) | (uint64_t(rounded / 16 - 1) << 45) |
          ((address.byte / 64) << 3) | address.mn};
}

Bytes encode_upper(UpperHeader header, std::string_view partial, std::span<const UpperSlot> slots) {
  const size_t bytes = upper_bytes(header.capacity);
  check(header.kind == UpperHeader::KindTag && header.readable() && partial.size() <= 6 &&
            slots.size() <= header.capacity,
        "ART-RA Upper image header");
  validate_slots(slots);
  header.count = slots.size();
  header.partial_len = partial.size();
  Bytes result(bytes);
  store(result, 0, header);
  if (!partial.empty())
    std::memcpy(result.data() + 8, partial.data(), partial.size());
  for (size_t i = 0; i < slots.size(); ++i) {
    store(result, slot_offset(i), slots[i].slot);
    result[end_char_offset(header.capacity, i)] = slots[i].end_char;
  }
  return result;
}

UpperNode decode_upper(std::span<const uint8_t> bytes, size_t expected_capacity) {
  const auto header = load<UpperHeader>(bytes, 0);
  check(header.kind == UpperHeader::KindTag && header.readable() &&
            header.capacity == expected_capacity && header.count <= header.capacity &&
            header.partial_len <= 6 && bytes.size() == upper_bytes(expected_capacity),
        "ART-RA invalid Upper image");
  UpperNode node{
      header, {reinterpret_cast<const char *>(bytes.data() + 8), header.partial_len}, {}};
  node.slots.reserve(header.count);
  for (size_t i = 0; i < header.count; ++i)
    node.slots.push_back(
        {load<Slot>(bytes, slot_offset(i)), bytes[end_char_offset(header.capacity, i)]});
  validate_slots(node.slots);
  return node;
}

void ExtentLayout::validate() const {
  check(delta_capacity && delta_capacity <= UINT16_MAX && delta_capacity % 8 == 0 && sources > 0 &&
            codec != Kind::None,
        "ART-RA extent layout");
  check(!length_ds || (ds && base_relative_ds && !base_relative_raw && !calibrated_ds),
        "ART-RA 2B DS requires normalized 9bit Base-relative coordinate");
  check(!(new_key_bit_ds && fingerprint_ds) &&
            (!(fingerprint_ds || new_key_bit_ds) || (length_ds && codec == Kind::Blind)),
        "ART-RA DS membership tags require witnessed normalized rank DS");
  check(!(base_relative_ds && calibrated_ds), "ART-RA DS coordinate modes conflict");
  check(!base_relative_raw || base_relative_ds, "ART-RA raw cell needs Base-relative mode");
  check(!base_relative_ds || (ds && compact_codec::supports_rank_ds(codec)),
        "ART-RA rank DS needs an ordered-cell contract");
  check(!calibrated_ds || (ds && (codec == Kind::ShortSep || codec == Kind::Shared)),
        "ART-RA calibrated DS needs a supported separator map");
  if (bi_delta::wide_slots())
    check(bi_delta::enabled() && bi_delta::side_tagged() &&
              delta_capacity == bi_delta::WideCapacity && bi_delta::Capacity == delta_capacity &&
              length_ds && new_key_bit_ds && sources <= bi_delta::MaxSources,
          "Wide Bi-Delta needs the bounded Side/Len 4 KiB layout");
  if (bi_delta::side_tagged()) {
    // Side-tag transport flags are fixed at process launch. Reader validates
    // each layout, including the per-instance capacity and DS contract below.
    static const bool supported_transport = [] {
      const auto mode = [](const char *name, std::string_view value) {
        const auto *actual = std::getenv(name);
        return actual && actual == value;
      };
      const bool direct = !std::getenv("DMINDEX_ART_RA_DPU_HOST") &&
                          !std::getenv("DMINDEX_ART_RA_DPU_BASE_VIEW") &&
                          !std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA") &&
                          !std::getenv("DMINDEX_ART_RA_DPU_PREFILL");
      const bool native_full = mode("DMINDEX_ART_RA_DPU_SIDE_TAGS", "1") &&
                               std::getenv("DMINDEX_ART_RA_DPU_HOST") &&
                               mode("DMINDEX_ART_RA_DPU_BASE_WITH_DELTA", "1") &&
                               mode("DMINDEX_ART_RA_DPU_LZ4_BASE", "1") &&
                               mode("DMINDEX_ART_RA_DPU_ORDERED_DELTA", "1") &&
                               mode("DMINDEX_ART_RA_DPU_ORDERED_DELTA_DS", "live") &&
                               mode("DMINDEX_ART_RA_DPU_ORDERED_DELTA_ARM_DDR", "1") &&
                               !std::getenv("DMINDEX_ART_RA_DPU_DELTA_BODY_REUSE") &&
                               !std::getenv("DMINDEX_ART_RA_DPU_RANK_PACKED_DELTA");
      const bool native_hot = std::getenv("DMINDEX_ART_RA_DPU_HOST") &&
                              mode("DMINDEX_ART_RA_DPU_BASE_VIEW", "1") &&
                              mode("DMINDEX_ART_RA_DPU_LZ4_BASE", "1") &&
                              !std::getenv("DMINDEX_ART_RA_DPU_BASE_WITH_DELTA") &&
                              !std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA") &&
                              !std::getenv("DMINDEX_ART_RA_DPU_PREFILL");
      return direct || native_full || native_hot;
    }();
    static const bool capacity_direct =
        !std::getenv("DMINDEX_ART_RA_DPU_HOST") && !std::getenv("DMINDEX_ART_RA_DPU_BASE_VIEW") &&
        !std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA") &&
        !std::getenv("DMINDEX_ART_RA_DPU_PREFILL") && !std::getenv("DMINDEX_ART_RA_DPU_SIDE_TAGS");
    check(bi_delta::enabled() && supported_transport &&
              (delta_capacity == 4096 || (delta_capacity == 8192 && bi_delta::Capacity == 8192 &&
                                          !bi_delta::wide_slots() && capacity_direct)),
          "ART-RA Side tags require Direct, Base-only Hot, or the qualified live ARM Full path");
  }
  if (bi_delta::enabled())
    check(
        ds && length_ds && new_key_bit_ds && codec == Kind::Blind &&
            delta_capacity == bi_delta::Capacity && sources <= bi_delta::MaxSources,
        "Bi-Delta requires B-rank 2B New DS, the selected Delta capacity and at most 512 sources");
  if (!ds)
    return;
  check(delta_capacity >= MinDsRecordBytes && delta_capacity <= bi_delta::MaxCapacity &&
            (delta_capacity <= 4096 ||
             (delta_capacity == bi_delta::Capacity && length_ds && new_key_bit_ds)) &&
            (delta_capacity <= 4096
                 ? uint64_t(sources + uint64_t(1)) * delta_capacity
                 : uint64_t(delta_capacity) + (uint64_t(sources) + 1) * bi_delta::MaxSlot) <=
                Control::Packed::kTailMask &&
            delta_capacity / MinDsRecordBytes + uint64_t(sources) <= Control::Packed::kCountMask,
        "ART-RA DS FAA field capacity");
}

size_t ExtentLayout::ds_bytes() const {
  if (!ds)
    return 0;
  const size_t records = ds_entry_bytes() * (delta_capacity / MinDsRecordBytes);
  return calibrated_ds ? align8(records) + DsCalibrationBytes : (records + 63) & ~size_t(63);
}

uint32_t Control::tail(uint64_t word, bool ds) {
  if (ds && bi_delta::enabled())
    return bi_delta::tail(word);
  return ds ? Packed::tail(word) : Legacy::tail(word);
}

uint64_t Control::increment(size_t record_bytes, bool ds) {
  check(record_bytes >= RecordHeaderBytes && record_bytes <= UINT16_MAX && record_bytes % 8 == 0 &&
            (!ds || record_bytes >= MinDsRecordBytes),
        "ART-RA FAA record bytes");
  if (ds && (bi_delta::enabled() || bi_delta::Capacity > 4096))
    check(bi_delta::valid_size(record_bytes),
          "Delta record exceeds the active Bi-Delta slot class");
  return ds ? Packed::increment(record_bytes) : record_bytes;
}

uint64_t Control::boundary_mask(bool ds) {
  return ds ? Packed::kFaaBoundaryMask : Legacy::kFaaBoundaryMask;
}

bool Control::readable(uint64_t word, const ExtentLayout &layout) {
  return Legacy::generation(word) && Legacy::state(word) == ExtentState::Open &&
         tail(word, layout.ds) <= layout.delta_capacity;
}

Control::Admission Control::admit(uint64_t old, size_t record_bytes, const ExtentLayout &layout) {
  check(record_bytes <= layout.delta_capacity, "ART-RA record exceeds Delta");
  (void)increment(record_bytes, layout.ds);
  if (!readable(old, layout))
    return Admission::Retry;
  if (record_bytes > layout.delta_capacity - tail(old, layout.ds))
    return Admission::FirstOverflow;
  if (layout.ds)
    check(Packed::count(old) < layout.delta_capacity / MinDsRecordBytes,
          "ART-RA DS reservation count");
  return Admission::Accepted;
}

Control::Admission Control::admit(uint64_t old, uint32_t generation, size_t record_bytes,
                                  const ExtentLayout &layout) {
  if (Legacy::generation(old) != generation)
    return Admission::Retry;
  return admit(old, record_bytes, layout);
}

uint64_t Control::redirect(uint64_t word) {
  check(Legacy::state(word) == ExtentState::Open, "ART-RA Redirect transition");
  constexpr uint64_t state_mask = 3ULL << 62;
  return (word & ~state_mask) | (uint64_t(ExtentState::Redirect) << 62);
}

DsEntry DsEntry::make(unsigned offset, unsigned code) {
  check(offset < 4096 && offset % 8 == 0 && code <= CodeMask, "ART-RA DS entry");
  return {Published | ((offset / 8) << 22) | code};
}

std::string_view Range::locator_prefix() const {
  // An EOS key follows byte zero. A chain of zero edges can therefore
  // inherit keys ending at the nearest nonzero ancestor.
  auto owner = prefix;
  if (start == 0)
    while (!owner.empty() && owner.back() == '\0')
      owner.remove_suffix(1);
  return owner;
}

std::string Range::lower_bound() const {
  std::string key(locator_prefix());
  if (start)
    key += char(start);
  return key;
}

std::optional<std::string> Range::upper_bound() const {
  std::string key(prefix);
  if (end != 255) {
    key += char(end + 1);
    return key;
  }
  while (!key.empty() && uint8_t(key.back()) == 255)
    key.pop_back();
  if (key.empty())
    return std::nullopt;
  key.back() = char(uint8_t(key.back()) + 1);
  return key;
}

uint8_t Range::symbol(std::string_view key) const {
  return key.size() <= prefix.size() ? 0 : uint8_t(key[prefix.size()]);
}

void append_record(Bytes &result, const Record &record) {
  check(result.size() % 8 == 0 && record.key.size() <= UINT16_MAX &&
            record.value.size() <= UINT16_MAX,
        "ART-RA record header");
  const size_t at = result.size();
  result.resize(at + RecordHeaderBytes);
  store(result, at, uint16_t(record.key.size()));
  store(result, at + 2, uint16_t(record.value.size()));
  append_text(result, record.key);
  append_text(result, record.value);
  result.resize(align8(result.size()));
  store(result, at + CrcOffset,
        tree_group::crc32c(std::span<const uint8_t>(result).subspan(at), CrcOffset));
}

std::optional<RecordView> read_record(std::span<const uint8_t> wire, bool verify_crc) {
  if (wire.size() < RecordHeaderBytes)
    return std::nullopt;
  const size_t key = load<uint16_t>(wire, 0);
  const size_t value = load<uint16_t>(wire, 2);
  const size_t bytes = align8(RecordHeaderBytes + key + value);
  if (bytes > wire.size() || (verify_crc && tree_group::crc32c(wire.first(bytes), CrcOffset) !=
                                                load<uint32_t>(wire, CrcOffset)))
    return std::nullopt;
  const char *data = reinterpret_cast<const char *>(wire.data() + RecordHeaderBytes);
  return RecordView{{data, key}, {data + key, value}, bytes, wire.data()};
}

std::span<const uint8_t> ds_directory(const ExtentMeta &meta) {
  if (!meta.calibrated_ds)
    return meta.ds;
  check(meta.ds.size() >= DsCalibrationBytes, "ART-RA missing DS calibration");
  return meta.ds.first(meta.ds.size() - DsCalibrationBytes);
}
std::span<const uint8_t> ds_calibration(const ExtentMeta &meta) {
  if (!meta.calibrated_ds)
    return {};
  check(meta.ds.size() >= DsCalibrationBytes, "ART-RA missing DS calibration");
  return meta.ds.last(DsCalibrationBytes);
}
int calibrated_delta_code(Range range, std::span<const uint8_t> context, std::string_view key) {
  check(context.size() == DsCalibrationBytes, "ART-RA calibration size");
  std::array<uint64_t, 8> a;
  std::memcpy(a.data(), context.data(), context.size());
  check(std::is_sorted(a.begin(), a.end()) && a.back() < (uint64_t(1) << 63),
        "ART-RA calibration order");
  auto p = tree_extent::ds12::projection(range.lower_bound(), range.upper_bound(), 16);
  p.bits = 22;
  constexpr int levels = 1 << 22;
  if (a.front() == a.back())
    return p.code(key);
  if (!key.starts_with(p.prefix))
    return key < p.prefix ? -1 : levels;
  const auto x = tree_extent::ds12::coordinate(key.substr(p.prefix.size()));
  if (x < a.front())
    return 0;
  if (x > a.back())
    return levels - 1;
  if (x == a.back())
    return levels - 2;
  const unsigned i = std::upper_bound(a.begin(), a.end(), x) - a.begin() - 1;
  check(i + 1 < a.size() && a[i] < a[i + 1], "ART-RA calibration segment");
  const unsigned lo = 1 + uint64_t(i) * (levels - 2) / 7,
                 hi = 1 + uint64_t(i + 1) * (levels - 2) / 7;
  return lo + __uint128_t(x - a[i]) * (hi - lo) / (a[i + 1] - a[i]);
}

unsigned ExtentMeta::pos(unsigned rank) const {
  check(rank <= N, "ART-RA POS rank");
  if (rank == N)
    return B;
  if (N == 1)
    return 0;
  const unsigned anchor = rank / 32;
  unsigned need = rank % 32;
  unsigned unit = anchor ? load<uint16_t>(anchors, 2 * (anchor - 1)) : 0;
  for (; unit < (unsigned(B) - N * pos_stride) / 8; ++unit) {
    if (((bitmap[unit / 8] >> (unit % 8)) & 1) == 0)
      continue;
    if (need == 0)
      return rank * pos_stride + unit * 8;
    --need;
  }
  throw std::runtime_error("ART-RA POS rank missing");
}

namespace {
struct ExtentFixedMeta {
  ExtentProbe probe;
  size_t locator_offset;
  uint16_t locator_bytes;
};

ExtentFixedMeta decode_extent_fixed(std::span<const uint8_t> bytes, const ExtentLayout &layout,
                                    size_t meta_read_limit) {
  const size_t s = layout.ds_bytes(), at = ControlBytes + s;
  check(bytes.size() >= FixedExtentBytes + s, "ART-RA truncated extent meta");
  const auto control = load<uint64_t>(bytes, 0);
  const auto M = load<uint16_t>(bytes, at), B = load<uint16_t>(bytes, at + 2);
  const auto prefix_len = load<uint16_t>(bytes, at + 4);
  const uint8_t start = bytes[at + 6], end = bytes[at + 7];
  const auto encoded_length = load<uint16_t>(bytes, at + 8);
  const auto L = uint16_t(encoded_length & LocatorLengthMask);
  const bool residual = encoded_length & ResidualPosFlag;
  const size_t prefix_offset = FixedExtentBytes + s + (residual ? 2 : 0);
  check(bytes.size() >= prefix_offset, "ART-RA truncated residual POS header");
  const uint16_t stride = residual ? load<uint16_t>(bytes, FixedExtentBytes + s) : 0;
  check(!residual || (stride && stride % 8 == 0), "ART-RA residual POS stride");
  const size_t locator_offset = align8(prefix_offset + prefix_len);
  check(M <= MaxMetaBytes && M <= meta_read_limit && M % 8 == 0 && B % 8 == 0 && start <= end &&
            prefix_offset + prefix_len <= bytes.size() && locator_offset + L <= M,
        "ART-RA extent meta geometry");
  const Range range{
      {reinterpret_cast<const char *>(bytes.data() + prefix_offset), prefix_len}, start, end};
  const auto context = layout.calibrated_ds ? bytes.subspan(ControlBytes + s - DsCalibrationBytes,
                                                            DsCalibrationBytes)
                                            : std::span<const uint8_t>{};
  return {{control, M, B, range, context, stride}, locator_offset, L};
}
} // namespace

ExtentProbe decode_extent_probe(std::span<const uint8_t> bytes, const ExtentLayout &layout,
                                size_t meta_read_limit) {
  return decode_extent_fixed(bytes, layout, meta_read_limit).probe;
}

namespace {
unsigned decode_extent_count(std::span<const uint8_t> locator_head, const ExtentLayout &layout,
                             const ExtentFixedMeta &fixed) {
  const auto [probe, locator_offset, L] = fixed;
  unsigned N = probe.B != 0;
  if (L) {
    check(L >= compact_codec::fixed_envelope_bytes(layout.codec, locator_head),
          "ART-RA truncated locator");
    N = compact_codec::count(layout.codec, locator_head);
    check(N >= 2 && N <= 2048 && N <= probe.B / RecordHeaderBytes, "ART-RA locator count");
  }
  check(N * unsigned(probe.pos_stride) <= probe.B && (!probe.pos_stride || N >= 2),
        "ART-RA residual POS geometry");
  const unsigned span = probe.B - N * probe.pos_stride;
  check(align8(locator_offset + L + (N >= 2 ? bitmap_bytes(span) : 0) + anchor_bytes(N)) == probe.M,
        "ART-RA locator/POS boundary");
  return N;
}
} // namespace

ExtentMeta decode_extent_meta(std::span<const uint8_t> bytes, const ExtentLayout &layout) {
  const auto fixed = decode_extent_fixed(bytes, layout, bytes.size());
  const auto [probe, locator_offset, L] = fixed;
  const auto locator = bytes.subspan(locator_offset, L);
  const auto N = decode_extent_count(locator, layout, fixed);
  const size_t bitmap_size = N >= 2 ? bitmap_bytes(probe.B - N * probe.pos_stride) : 0;
  const size_t anchors_size = anchor_bytes(N);
  const size_t pos = locator_offset + L;
  return {probe.control,
          bytes.subspan(ControlBytes, layout.ds_bytes()),
          probe.M,
          probe.B,
          probe.range,
          locator,
          bytes.subspan(pos, bitmap_size),
          bytes.subspan(pos + bitmap_size, anchors_size),
          N,
          layout.calibrated_ds,
          false,
          layout.length_ds,
          nullptr,
          probe.pos_stride};
}

size_t rebuild_probe_bytes(const ExtentProbe &meta, const ExtentLayout &layout) {
  // The largest supported count and envelope tag end within the first 16 bytes.
  constexpr size_t LocatorPrefixBytes = 16;
  const auto offset = align8(FixedExtentBytes + layout.ds_bytes() + 2 + meta.range.prefix.size());
  return std::min<size_t>(meta.M, offset + LocatorPrefixBytes);
}

unsigned decode_rebuild_count(std::span<const uint8_t> bytes, const ExtentLayout &layout,
                              const ExtentProbe &expected) {
  const auto fixed = decode_extent_fixed(bytes, layout, expected.M);
  const auto [probe, offset, length] = fixed;
  check(probe.M == expected.M && probe.B == expected.B &&
            probe.range.prefix == expected.range.prefix &&
            probe.range.start == expected.range.start && probe.range.end == expected.range.end &&
            Control::Legacy::generation(probe.control) ==
                Control::Legacy::generation(expected.control) &&
            offset <= bytes.size(),
        "ART-RA rebuild extent geometry changed");
  return decode_extent_count(bytes.subspan(offset, std::min<size_t>(length, bytes.size() - offset)),
                             layout, fixed);
}

namespace {
size_t record_bytes(const Record &row) {
  return align8(RecordHeaderBytes + row.key.size() + row.value.size());
}
size_t record_bytes(const RecordView &row) { return row.bytes; }

template <class Row, class Pack>
Bytes build_extent_impl(std::span<const Row> rows, Range range, uint32_t generation,
                        const ExtentLayout &layout, Pack pack) {
  layout.validate();
  check(range.start <= range.end, "ART-RA extent range");
  if (rows.size() > 2048 || range.prefix.size() > MaxMetaBytes)
    throw std::length_error("ART-RA Extent exceeds locator geometry");
  const auto owner = range.locator_prefix();
  const auto lo = range.lower_bound();
  const auto hi = range.upper_bound();
  size_t B = 0, minimum_record = UINT16_MAX;
  std::vector<uint16_t> starts;
  std::vector<std::string_view> keys;
  starts.reserve(rows.size());
  keys.reserve(rows.size());
  for (const auto &row : rows) {
    check(row.key >= lo && (!hi || row.key < *hi) && row.key.starts_with(owner) &&
              (keys.empty() || keys.back() < row.key),
          "ART-RA Base key range/order");
    starts.push_back(B / 8);
    keys.push_back(row.key);
    const size_t bytes = record_bytes(row);
    minimum_record = std::min(minimum_record, bytes);
    B += bytes;
    check(B <= UINT16_MAX, "ART-RA Base bytes");
  }

  Bytes locator;
  if (keys.size() >= 2) {
    if (layout.codec == Kind::ShortSep)
      locator = compact_codec::build_shortsep_views(keys, owner);
    else if (layout.codec == Kind::Shared)
      locator = compact_codec::build_shared_views(keys, owner);
    else if (layout.codec == Kind::Blind)
      locator = compact_codec::build_blind_views(keys, owner);
    else if (layout.codec == Kind::Direct)
      locator = compact_codec::build_direct_flat_views(keys, owner);
    else
      locator = compact_codec::build(layout.codec,
                                     std::vector<std::string>(keys.begin(), keys.end()), owner);
  }

  const size_t s = layout.ds_bytes(), at = ControlBytes + s;
  const uint16_t stride =
      layout.residual_pos && keys.size() >= 2 && minimum_record > 8 ? minimum_record - 8 : 0;
  const auto prefix_offset = FixedExtentBytes + s + (stride ? 2 : 0);
  const auto locator_offset = align8(prefix_offset + range.prefix.size());
  const auto bitmap = locator_offset + locator.size();
  const auto anchors = bitmap + (keys.size() >= 2 ? bitmap_bytes(B - keys.size() * stride) : 0);
  const auto M = align8(anchors + anchor_bytes(keys.size()));
  if (M > MaxMetaBytes)
    throw std::length_error("ART-RA meta exceeds extent-slot length code");
  Bytes result;
  result.reserve(M + B + layout.delta_capacity);
  result.resize(M);
  if (!range.prefix.empty())
    std::memcpy(result.data() + prefix_offset, range.prefix.data(), range.prefix.size());
  if (!locator.empty())
    std::memcpy(result.data() + locator_offset, locator.data(), locator.size());
  if (keys.size() >= 2) {
    for (size_t rank = 0; rank < starts.size(); ++rank) {
      const auto unit = uint16_t(starts[rank] - rank * (stride / 8));
      result[bitmap + unit / 8] |= uint8_t(1U << (unit % 8));
      if (rank && rank % 32 == 0)
        store(result, anchors + 2 * (rank / 32 - 1), unit);
    }
  }
  store(result, 0, Control::Legacy::make(generation, ExtentState::Open));
  store(result, at, uint16_t(M));
  store(result, at + 2, uint16_t(B));
  store(result, at + 4, uint16_t(range.prefix.size()));
  result[at + 6] = range.start;
  result[at + 7] = range.end;
  check(locator.size() <= LocatorLengthMask, "ART-RA locator length tag range");
  store(result, at + 8, uint16_t(locator.size() | (stride ? ResidualPosFlag : 0)));
  if (stride)
    store(result, FixedExtentBytes + s, stride);
  if (layout.calibrated_ds) {
    std::array<uint64_t, 8> calibration{};
    bool valid = keys.size() >= 3;
    if (valid) {
      auto p = tree_extent::ds12::projection(range.lower_bound(), range.upper_bound(), 16);
      for (unsigned i = 0; i < calibration.size(); ++i) {
        const unsigned rank = 1 + uint64_t(i) * (keys.size() - 2) / 7;
        auto separator = compact_codec::separator_before_rank(layout.codec, locator, rank, owner);
        if (!separator || !separator->starts_with(p.prefix)) {
          valid = false;
          break;
        }
        calibration[i] =
            tree_extent::ds12::coordinate(std::string_view(*separator).substr(p.prefix.size()));
      }
      valid = valid && std::is_sorted(calibration.begin(), calibration.end()) &&
              calibration.front() < calibration.back();
    }
    if (!valid)
      calibration.fill(0);
    std::memcpy(result.data() + ControlBytes + s - DsCalibrationBytes, calibration.data(),
                DsCalibrationBytes);
  }
  for (const auto &row : rows)
    pack(result, row);
  result.resize(M + B + layout.delta_capacity);
  return result;
}

} // namespace

Bytes build_extent(std::span<const Record> rows, Range range, uint32_t generation,
                   const ExtentLayout &layout) {
  return build_extent_impl(rows, range, generation, layout, append_record);
}

Bytes build_extent_views(std::span<const RecordView> rows, Range range, uint32_t generation,
                         const ExtentLayout &layout) {
  return build_extent_impl(rows, range, generation, layout, [](Bytes &out, const RecordView &row) {
    out.insert(out.end(), row.wire, row.wire + row.bytes);
  });
}

} // namespace index_bench::art_ra
