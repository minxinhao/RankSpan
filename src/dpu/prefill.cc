#define DMINDEX_DMA_CAPACITY 32768
#include "dpu_dma.hh"
#include "../common/protocol.h"
#include "../common/bi_delta_replica.h"
#include <algorithm>
#include <array>
#include <cstdlib>
#include <string_view>

static_assert(LANES == DpaPrefillDmaLanes);
namespace bi_delta = index_bench::art_ra::bi_delta;

#if defined(__aarch64__) && defined(__linux__) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
#include <arm_acle.h>
#include <asm/hwcap.h>
#include <sys/auxv.h>
#endif

namespace {
#if defined(__aarch64__) && defined(__linux__) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
__attribute__((target("+crc"))) uint32_t arm_base_record_crc(const uint8_t *data, size_t bytes) {
  if (bytes < 8)
    return record_crc(data, bytes);

  uint64_t header;
  std::memcpy(&header, data, sizeof(header));
  // The CRC field is bytes 4..7. Feed the header with that field zeroed.
  uint32_t crc = __crc32cd(UINT32_MAX, uint32_t(header));
  size_t offset = 8;
  for (; bytes - offset >= 8; offset += 8) {
    uint64_t word;
    std::memcpy(&word, data + offset, sizeof(word));
    crc = __crc32cd(crc, word);
  }
  for (; offset < bytes; ++offset)
    crc = __crc32cb(crc, data[offset]);
  return ~crc;
}
#endif

RecordCrc base_record_crc() {
#if defined(__aarch64__) && defined(__linux__) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
  if (getauxval(AT_HWCAP) & HWCAP_CRC32)
    return arm_base_record_crc;
#endif
  return record_crc;
}

RecordCrc prefill_record_crc() {
  static const auto crc = [] {
    const auto selected = base_record_crc();
    std::cerr << "art_ra_arm_prefill_crc backend="
              << (selected == record_crc ? "software" : "arm-crc32c") << '\n';
    return selected;
  }();
  return crc;
}
} // namespace

extern "C" void *dpa_prefill_open(const char *pci, const char *runtime) {
  try {
    return new Dma(pci, runtime);
  } catch (const std::exception &error) {
    std::cerr << "DPA prefill open: " << error.what() << '\n';
    return nullptr;
  }
}

extern "C" bool dpa_order_prefilled_delta(const DpaDeltaCacheEntry *entry, const uint8_t *meta,
                                          uint8_t *payload, bool new_key_bit_ds) {
  uint64_t control;
  std::memcpy(&control, meta, sizeof(control));
  if ((control >> 62) != 1 || bi_delta::replica_generation(control) != entry->generation ||
      bi_delta::replica_tail(control) != entry->bytes ||
      bi_delta::replica_count(control) != entry->records || !entry->records ||
      entry->records > DpaMaxChunks || entry->bytes > DpaDeltaCapacity)
    return false;
  const unsigned max_described = bi_delta::replica_slot_bytes(UINT16_MAX, new_key_bit_ds);
  struct Record {
    unsigned offset, bytes, code, key_bytes;
  };
  std::array<Record, DpaMaxChunks> records;
  unsigned offset = 0;
  for (unsigned i = 0; i < entry->records; ++i) {
    uint16_t raw, key, value;
    std::memcpy(&raw, meta + sizeof(control) + 2 * i, 2);
    const unsigned described = bi_delta::replica_slot_bytes(raw, new_key_bit_ds);
    const unsigned remaining = entry->bytes - offset;
    if (!bi_delta::replica_published(raw) || remaining < 8 ||
        (bi_delta::side_tagged() && !described))
      return false;
    std::memcpy(&key, payload + offset, 2);
    std::memcpy(&value, payload + offset + 2, 2);
    const unsigned record_bytes = 8u + key + value;
    const unsigned slot =
        new_key_bit_ds ? marked_delta_slot_bytes(record_bytes) : (record_bytes + 7u) & ~7u;
    // A zero descriptor is reserved for records beyond the last size class.
    if (slot < 24 || slot > remaining ||
        (described ? described != slot : record_bytes <= max_described))
      return false;
    records[i] = {offset, slot, raw & 511u, key};
    offset += slot;
  }
  if (offset != entry->bytes)
    return false;
  static const bool key_order = [] {
    const char *mode = std::getenv("DMINDEX_ART_RA_DPU_DELTA_KEY_ORDER");
    return mode && std::string_view(mode) == "1";
  }();
  const auto key = [&](const Record &record) {
    return std::string_view(reinterpret_cast<const char *>(payload + record.offset + 8),
                            record.key_bytes);
  };
  // Preserve append order on equal keys, or on the entire code in the legacy format.
  std::stable_sort(records.begin(), records.begin() + entry->records,
                   [&](const auto &a, const auto &b) {
                     return a.code == b.code ? key_order && key(a) < key(b) : a.code < b.code;
                   });
  std::array<uint8_t, DpaDeltaCapacity> ordered;
  offset = 0;
  for (unsigned i = 0; i < entry->records; ++i) {
    const auto &r = records[i];
    std::memcpy(ordered.data() + offset, payload + r.offset, r.bytes);
    offset += r.bytes;
  }
  std::memcpy(payload, ordered.data(), entry->bytes);
  return true;
}

static bool prefill_read_blob_piece(void *context, uint64_t address, unsigned length, void *out) {
  try {
    auto &dma = *static_cast<Dma *>(context);
    need(length > 0 && length <= CAP && address >= dma.base && address - dma.base <= dma.size &&
             length <= dma.size - (address - dma.base),
         "DPA prefill range outside live MR");
    dma.prepare(0, address - dma.base, length, 0);
    dma.submit(dma.tasks[0]);
    dma.wait();
    std::memcpy(out, dma.local, length);
    return true;
  } catch (const std::exception &error) {
    std::cerr << "DPA prefill read: " << error.what() << '\n';
    return false;
  }
}

extern "C" bool dpa_prefill_read_batch(void *context, const DpaPrefillRead *reads, unsigned count) {
  auto &dma = *static_cast<Dma *>(context);
  try {
    need(count > 0 && count <= LANES && !dma.pending.n, "DPA prefill DMA batch bounds");
    for (unsigned lane = 0; lane < count; ++lane) {
      const auto &read = reads[lane];
      need(read.destination && read.length && read.length <= DpaDeltaCapacity &&
               read.address >= dma.base && read.address - dma.base <= dma.size &&
               read.length <= dma.size - (read.address - dma.base),
           "DPA prefill range outside live MR");
      dma.prepare(lane, read.address - dma.base, read.length, lane * DpaDeltaCapacity);
    }
    for (unsigned lane = 0; lane < count; ++lane)
      dma.submit(dma.tasks[lane]);
    dma.wait();
    for (unsigned lane = 0; lane < count; ++lane) {
      const auto &read = reads[lane];
      const auto *data = dma.local + lane * DpaDeltaCapacity;
      if (!read.descriptors)
        validate_records(data, read.length, prefill_record_crc());
      std::memcpy(read.destination, data, read.length);
    }
    return true;
  } catch (const std::exception &error) {
    std::cerr << "DPA prefill DMA batch: " << error.what() << '\n';
    if (dma.pending.n) {
      try {
        dma.wait();
      } catch (const std::exception &drain_error) {
        std::cerr << "DPA prefill DMA drain: " << drain_error.what() << '\n';
      }
    }
    return false;
  }
}

extern "C" bool dpa_prefill_read_blob(void *context, uint64_t address, unsigned length, void *out) {
  if (!length || address > UINT64_MAX - length)
    return false;
  for (unsigned offset = 0; offset < length;) {
    const unsigned bytes = std::min<size_t>(length - offset, CAP);
    if (!prefill_read_blob_piece(context, address + offset, bytes,
                                 static_cast<uint8_t *>(out) + offset))
      return false;
    offset += bytes;
  }
  return true;
}

extern "C" uint32_t dpa_base_frame_crc(const uint8_t *data, unsigned length) {
  // The encoder already cleared all record CRC fields, including bytes 4..7.
  static const auto crc = base_record_crc();
  return crc(data, length);
}

extern "C" bool dpa_prefill_validate_records(const uint8_t *data, unsigned length,
                                             bool marked_delta) {
  static const auto crc = [] {
    const auto selected = base_record_crc();
    std::cerr << "art_ra_arm_base_crc backend="
              << (selected == record_crc ? "software" : "arm-crc32c") << '\n';
    return selected;
  }();
  try {
    if (marked_delta)
      validate_records(data, length, crc, marked_delta_slot_bytes);
    else
      validate_records(data, length, crc);
    return true;
  } catch (const std::exception &error) {
    std::cerr << "DPA record verification: " << error.what() << '\n';
    return false;
  }
}

extern "C" bool dpa_prefill_close(void *context) {
  if (!context)
    return true;
  auto *dma = static_cast<Dma *>(context);
  bool ok = dma->close();
  delete dma;
  return ok;
}
