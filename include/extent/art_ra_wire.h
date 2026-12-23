#pragma once

#include "routing/art8_wire.h"
#include "delta/marked_ds_length.h"
#include "locator/compact_codec_api.h"
#include "delta/delta_ds12_control.h"
#include "delta/bi_delta_control.h"

#include <optional>
#include <string_view>
#include <vector>

namespace index_bench::art_ra {

using art8::Address;
using compact_codec::Kind;
using tree_group::Bytes;
using tree_group::ExtentState;
using tree_group::Record;

// Both the Header and slots are individually aligned 8B atomic words.
struct UpperHeader {
  static constexpr uint8_t KindTag = 4;
  static constexpr uint8_t Valid = 1, Locked = 2;

  uint8_t kind = KindTag, flags = Valid, partial_len = 0, revision = 0;
  uint16_t count = 0, capacity = 0;

  uint64_t word() const { return std::bit_cast<uint64_t>(*this); }
  bool readable() const { return flags == Valid; }
};
static_assert(sizeof(UpperHeader) == 8);

struct alignas(8) Slot {
  uint64_t raw = 0;
  static constexpr uint64_t Leaf = art8::ChildSlot::Leaf;
  static constexpr uint64_t Frozen = art8::ChildSlot::Frozen;

  bool is_extent() const { return raw & Leaf; }
  bool frozen() const { return raw & Frozen; }
  uint8_t start() const { return uint8_t(raw >> 54); }
  Address address() const { return art8::ChildSlot{raw}.address(); }
  size_t capacity() const;
  size_t read_bytes() const;

  static Slot internal(Address, size_t capacity, uint8_t start);
  static Slot extent(Address, size_t meta_bytes, size_t allocation_bytes, uint8_t start);
};
static_assert(sizeof(Slot) == 8 && alignof(Slot) == 8);

size_t upper_bytes(size_t capacity);
constexpr size_t slot_offset(size_t i) { return 16 + 8 * i; }
constexpr size_t end_char_offset(size_t capacity, size_t i) { return slot_offset(capacity) + i; }

struct UpperSlot {
  Slot slot;
  uint8_t end_char;
};

struct UpperNode {
  UpperHeader header;
  std::string_view partial;
  std::vector<UpperSlot> slots; // Physical order matches remote slot indexes.
};

Bytes encode_upper(UpperHeader, std::string_view partial, std::span<const UpperSlot>);
UpperNode decode_upper(std::span<const uint8_t>, size_t expected_capacity);

struct ExtentLayout {
  uint32_t delta_capacity;
  bool ds;
  Kind codec = Kind::ShortSep;
  uint32_t sources = 512;
  bool base_relative_ds = false;
  bool calibrated_ds = false;
  bool base_relative_raw = false; // store G1 hi directly in the existing 22-bit field
  bool length_ds = false;         // 2B: published1 / length6 (or New1 and size class5) / rank9
  bool residual_pos = true; // Builder choice; each immutable image describes its own POS format.

  bool fingerprint_ds = false;
  bool new_key_bit_ds = false;

  void validate() const;
  size_t ds_entry_bytes() const { return length_ds && !fingerprint_ds ? 2 : 4; }
  size_t ds_bytes() const;
};

struct Control {
  using Legacy = bi_delta::LegacyControl;
  using Packed = bi_delta::PackedControl;
  enum class Admission { Accepted, FirstOverflow, Retry };

  static uint32_t tail(uint64_t word, bool ds);
  static uint64_t increment(size_t record_bytes, bool ds);
  static uint64_t boundary_mask(bool ds);
  static bool readable(uint64_t word, const ExtentLayout &);
  static Admission admit(uint64_t old, size_t record_bytes, const ExtentLayout &);
  static Admission admit(uint64_t old, uint32_t generation, size_t record_bytes,
                         const ExtentLayout &);
  static uint64_t redirect(uint64_t word);
};

struct DsEntry {
  uint32_t raw = 0;
  static constexpr uint32_t CodeMask = (1U << 22) - 1;
  static constexpr uint32_t Published = 1U << 31;

  bool published() const { return raw & Published; }
  unsigned offset() const { return ((raw >> 22) & 511) * 8; }
  unsigned code() const { return raw & CodeMask; }
  static DsEntry make(unsigned offset, unsigned code);
};
static_assert(sizeof(DsEntry) == 4);
struct LengthDsEntry {
  uint16_t raw = 0;
  static constexpr uint16_t Published = uint16_t(1U << 15);
  static constexpr uint16_t NewKeyBit = uint16_t(1U << 14);
  unsigned length_code() const { return marked_side_len_code(raw); }
  bool published(bool side_tagged = false) const {
    return side_tagged ? marked_side_published(raw) : bool(raw & Published);
  }
  bool right() const { return marked_side_right(raw); }
  bool side_length_overflow() const { return length_code() == 1; }
  unsigned side_record_bytes() const { return marked_side_slot_bytes(raw); }
  static LengthDsEntry make_side(unsigned bytes, unsigned code, bool right, bool new_key) {
    const auto normal = make(bytes, code, true);
    const auto length = normal.length_code();
    art8::check(length == 0 || length >= 3, "ART-RA side-tag length range");
    return {uint16_t((right ? Published : 0) | (new_key ? NewKeyBit : 0) |
                     ((length ? length : 1) << 9) | code)};
  }
  unsigned record_bytes(bool new_key_bit = false) const {
    return new_key_bit ? decode_marked_ds_len((raw >> 9) & 31u) : ((raw >> 9) & 63u) * 8;
  }
  unsigned code() const { return raw & 511; }
  static LengthDsEntry make(unsigned bytes, unsigned code, bool new_key_bit = false) {
    art8::check(bytes >= 24 && bytes <= 4096 && bytes % 8 == 0 && code < 512,
                "ART-RA 2B DS entry range");
    const auto length = new_key_bit ? encode_marked_ds_len(bytes) : (bytes <= 504 ? bytes / 8 : 0);
    return {uint16_t(Published | (length << 9) | code)};
  }
};
static_assert(sizeof(LengthDsEntry) == 2);

struct FingerprintedDsEntry {
  LengthDsEntry descriptor;
  uint16_t tag = 0;
  static constexpr uint16_t AbsentFromBase = uint16_t(1u << 15);
};
static_assert(sizeof(FingerprintedDsEntry) == 4);

struct Range {
  std::string_view prefix;
  uint8_t start, end;

  std::string_view locator_prefix() const;
  std::string lower_bound() const;
  std::optional<std::string> upper_bound() const;
  uint8_t symbol(std::string_view key) const;
};

struct RecordView {
  std::string_view key, value;
  size_t bytes;
  const uint8_t *wire;
};

void append_record(Bytes &, const Record &);
std::optional<RecordView> read_record(std::span<const uint8_t>, bool verify_crc);

// The leading control word precedes the DS array. All fixed metadata fields
// following that array use these offsets, relative to the end of the array.
inline constexpr size_t ControlBytes = 8, FixedExtentBytes = 18;
inline constexpr uint16_t ResidualPosFlag = 0x8000, LocatorLengthMask = 0x7fff;
inline constexpr size_t DsCalibrationBytes = 64;
struct ObsoleteProof; // CN-only optional state; never part of the wire image.
struct ExtentMeta {
  uint64_t control;
  std::span<const uint8_t> ds;
  uint16_t M, B;
  Range range;
  std::span<const uint8_t> locator, bitmap, anchors;
  unsigned N;
  bool calibrated_ds = false;
  bool refined_ds = false; // CN cache labels only; never serialized to MN
  bool length_ds = false;
  ObsoleteProof *obsolete = nullptr;
  uint16_t pos_stride = 0; // 0: original bitmap; otherwise p[i] = i*stride + residual[i].
  size_t pos_bytes() const { return bitmap.size() + anchors.size() + (pos_stride ? 2 : 0); }

  unsigned pos(unsigned rank) const;
};

struct ExtentProbe {
  uint64_t control;
  uint16_t M, B;
  Range range;
  std::span<const uint8_t> calibration{};
  uint16_t pos_stride = 0;
};

std::span<const uint8_t> ds_directory(const ExtentMeta &);
std::span<const uint8_t> ds_calibration(const ExtentMeta &);
int calibrated_delta_code(Range, std::span<const uint8_t> context, std::string_view key);

ExtentProbe decode_extent_probe(std::span<const uint8_t>, const ExtentLayout &,
                                size_t meta_read_limit);
ExtentMeta decode_extent_meta(std::span<const uint8_t>, const ExtentLayout &);
size_t rebuild_probe_bytes(const ExtentProbe &, const ExtentLayout &);
unsigned decode_rebuild_count(std::span<const uint8_t>, const ExtentLayout &, const ExtentProbe &);
Bytes build_extent(std::span<const Record> sorted_base, Range, uint32_t generation,
                   const ExtentLayout &);
Bytes build_extent_views(std::span<const RecordView> sorted_base, Range, uint32_t generation,
                         const ExtentLayout &);

} // namespace index_bench::art_ra
