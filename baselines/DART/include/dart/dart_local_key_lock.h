#pragma once

#include "aiordma.h"

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <span>
#include <vector>

namespace index_bench {
namespace dart {

struct DartLocalKeyWriteGroup {
  std::vector<uint8_t> key;
  std::vector<uint8_t> latest_value;
  uint64_t latest_sequence = 0;
  uint64_t published_sequence = 0;
  uint64_t published_slot_raw = 0;
  uint32_t participants = 0;

  void reset(std::span<const uint8_t> new_key) {
    key.assign(new_key.begin(), new_key.end());
    latest_value.clear();
    latest_sequence = 0;
    published_sequence = 0;
    published_slot_raw = 0;
    participants = 0;
  }

  void clear() {
    key.clear();
    latest_value.clear();
    latest_sequence = 0;
    published_sequence = 0;
    published_slot_raw = 0;
    participants = 0;
  }
};

struct DartLocalKeyLockTicket {
  uint64_t slot = 0;
  DartLocalKeyWriteGroup* group = nullptr;
  uint64_t sequence = 0;
  uint64_t publish_sequence = 0;
  uint64_t published_slot_raw = 0;
  bool conflict = false;
  bool owns_lock = false;
  bool waited = false;
  bool should_publish = false;
  uint64_t wait_yields = 0;
  std::vector<uint8_t> publish_value;
};

// CN-local write-combining table for exact-key leaf replacement. Concurrent
// writers to one key join a local window. One publisher writes the latest
// value observed in that window; covered writers subsequently hand over
// without repeating the remote leaf update.
class DartLocalKeyLockTable {
 public:
  explicit DartLocalKeyLockTable(uint64_t slot_count);
  ~DartLocalKeyLockTable();

  DartLocalKeyLockTable(const DartLocalKeyLockTable&) = delete;
  DartLocalKeyLockTable& operator=(const DartLocalKeyLockTable&) = delete;

  [[nodiscard]] task<DartLocalKeyLockTicket> acquire(
      std::span<const uint8_t> key, std::span<const uint8_t> value,
      rdma_client* client);
  void release(DartLocalKeyLockTicket& ticket, bool published,
               uint64_t published_slot_raw) noexcept;

  [[nodiscard]] uint64_t slot_count() const noexcept { return slot_count_; }

 private:
  struct alignas(64) Slot {
    std::atomic<bool> locked{false};
    bool occupied = false;
    DartLocalKeyWriteGroup group;
  };

  uint64_t slot_count_ = 0;
  std::unique_ptr<Slot[]> slots_;
  uint64_t group_mutex_count_ = 0;
  std::unique_ptr<std::mutex[]> group_mutexes_;
};

} // namespace dart
} // namespace index_bench
