#pragma once

#include "aiordma_common.h"
#include "deft/deft_node.h"
#include "deft/deft_rdma_ctx.h"
#include "storage/index_kv.h"

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace index_bench::deft {

struct DeftRemoteKvRecordHeader {
  uint32_t key_len = 0;
  uint32_t value_len = 0;
};

static_assert(sizeof(DeftRemoteKvRecordHeader) == 8);

struct DeftRecordStoreStats {
  uint64_t records_written = 0;
  uint64_t record_bytes_written = 0;
  uint64_t records_read = 0;
  uint64_t record_bytes_read = 0;
  uint64_t header_probes = 0;
  uint64_t tail_reads = 0;
  uint64_t key_prefix_reads = 0;
  uint64_t key_prefix_bytes = 0;
  uint64_t key_tail_reads = 0;
  uint64_t key_tail_bytes = 0;
  uint64_t record_batch_calls = 0;
  uint64_t record_batch_records = 0;
  uint64_t record_batch_doorbells = 0;
};

struct DeftPreparedRecordRead {
  DeftValue pointer = kDeftValueNull;
  uint64_t remote_offset = 0;
  char* local = nullptr;
  uint32_t bytes = 0;
};

inline bool deft_prepared_record_header_matches(
    const DeftPreparedRecordRead& prepared,
    const DeftRemoteKvRecordHeader& header) noexcept {
  const uint64_t logical = sizeof(header) + header.key_len +
                           static_cast<uint64_t>(header.value_len);
  const uint64_t aligned =
      (logical + kDeftRemoteOffsetUnit - 1) &
      ~(kDeftRemoteOffsetUnit - 1);
  return prepared.bytes != 0 && aligned == prepared.bytes &&
         prepared.bytes == deft_remote_record_length(prepared.pointer);
}

// Coroutine-local access to immutable remote key/value records.
//
// Tree pages occupy the first few KiB of DeftClient::local_buf(). Record I/O
// uses a disjoint staging range so resolving a key never destroys the page
// snapshot that contains its pointer.
class DeftRecordStore {
 public:
  static constexpr uint64_t kScratchOffset = 4 * 1024;
  static constexpr uint32_t kKeyPrefixBytes = 64;

  explicit DeftRecordStore(DeftClient* client,
                           uint32_t batch_max_reads = 60);

  [[nodiscard]] task<DeftValue> write(const index_bench::Slice& key,
                                      const index_bench::Slice& value);
  [[nodiscard]] task<DeftValue> write_key(const index_bench::Slice& key);
  [[nodiscard]] task<index_bench::KVSlice> read(DeftValue ptr);
  [[nodiscard]] task<std::string> read_key(DeftValue ptr);
  [[nodiscard]] task<std::vector<index_bench::KVSlice>> read_batch(
      const std::vector<DeftValue>& pointers);
  [[nodiscard]] task<std::vector<std::string>> read_keys_batch(
      const std::vector<DeftValue>& pointers);
  [[nodiscard]] std::optional<DeftPreparedRecordRead>
  prepare_known_length_read(DeftValue ptr) noexcept;
  [[nodiscard]] index_bench::KVSlice finish_prepared_read(
      const DeftPreparedRecordRead& prepared);

  [[nodiscard]] DeftRecordStoreStats stats() const noexcept { return stats_; }

  static uint64_t aligned_record_size(uint64_t logical_size) noexcept;

 private:
  [[nodiscard]] char* scratch() const noexcept;
  [[nodiscard]] uint64_t scratch_capacity() const noexcept;
  [[nodiscard]] task<uint64_t> read_record_into_scratch(DeftValue ptr);

  DeftClient* client_ = nullptr;
  uint32_t batch_max_reads_ = 60;
  DeftRecordStoreStats stats_;
};

}  // namespace index_bench::deft
