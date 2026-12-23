#pragma once

// Shared by the CN wire format and the DOCA service. Code zero carries no
// offset information. The Delta record header and CRC keep their original
// align8 lengths; only the space between successive Delta records can grow.
#ifdef __cplusplus
#define DMINDEX_DS_LENGTH_CONSTEXPR constexpr
#else
#define DMINDEX_DS_LENGTH_CONSTEXPR
#endif

static inline DMINDEX_DS_LENGTH_CONSTEXPR unsigned decode_marked_ds_len(unsigned code) {
  if (code <= 24)
    return code * 8;
  if (code <= 28)
    return 192 + (code - 24) * 32;
  return code <= 31 ? (code - 27) * 256 : 0;
}

static inline DMINDEX_DS_LENGTH_CONSTEXPR unsigned encode_marked_ds_len(unsigned raw_len) {
  if (raw_len <= 192)
    return (raw_len + 7) / 8;
  if (raw_len <= 320)
    return 24 + (raw_len - 192 + 31) / 32;
  if (raw_len <= 1024)
    return 27 + (raw_len + 255) / 256;
  return 0;
}

static inline DMINDEX_DS_LENGTH_CONSTEXPR unsigned marked_delta_slot_bytes(unsigned raw_len) {
  if (raw_len <= 192 || raw_len > 1024)
    return (raw_len + 7) & ~7u;
  return decode_marked_ds_len(encode_marked_ds_len(raw_len));
}

// Side mode uses Len zero for an unpublished reservation. Codes one and
// two describe no usable length (overflow and reserved, respectively).
static inline DMINDEX_DS_LENGTH_CONSTEXPR unsigned marked_side_len_code(unsigned tag) {
  return (tag >> 9) & 31u;
}
static inline DMINDEX_DS_LENGTH_CONSTEXPR unsigned marked_side_published(unsigned tag) {
  return marked_side_len_code(tag) != 0;
}
static inline DMINDEX_DS_LENGTH_CONSTEXPR unsigned marked_side_right(unsigned tag) {
  return (tag >> 15) & 1u;
}
static inline DMINDEX_DS_LENGTH_CONSTEXPR unsigned marked_side_slot_bytes(unsigned tag) {
  const unsigned code = marked_side_len_code(tag);
  return code >= 3 ? decode_marked_ds_len(code) : 0;
}

#undef DMINDEX_DS_LENGTH_CONSTEXPR
