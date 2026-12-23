#pragma once

#include "mart_common/varlen_kv.h"

#include "aiordma.h"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <stdexcept>

namespace chime_index {

struct ChimeLocalKeyWriteGroup;

struct ChimeLocalKeyLockTicket {
  uint64_t slot = 0;
  ChimeLocalKeyWriteGroup *group = nullptr;
  uint64_t sequence = 0;
  uint64_t publish_sequence = 0;
  bool conflict = false;
  bool owns_lock = false;
  bool waited = false;
  bool should_publish = false;
  uint64_t wait_yields = 0;
  mart::OwnedBytes publish_value;
};

struct ChimeLocalKeyWriteGroup {
  mart::OwnedBytes key;
  mart::OwnedBytes latest_value;
  uint64_t latest_sequence = 0;
  uint64_t published_sequence = 0;
  uint32_t participants = 0;

  void reset(mart::Key new_key) {
    key.assign(new_key);
    latest_value.assign(mart::Slice(nullptr, 0));
    latest_sequence = 0;
    published_sequence = 0;
    participants = 0;
  }

  void clear() {
    key.assign(mart::Slice(nullptr, 0));
    latest_value.assign(mart::Slice(nullptr, 0));
    latest_sequence = 0;
    published_sequence = 0;
    participants = 0;
  }
};

// CN-local exact-key write combining. Hash collisions never combine: the
// complete variable-length key is checked under a striped metadata mutex.
class ChimeLocalKeyLockTable {
public:
  explicit ChimeLocalKeyLockTable(uint64_t slot_count)
      : slot_count_(slot_count),
        slots_(slot_count == 0
                   ? nullptr
                   : std::make_unique<Slot[]>(slot_count)),
        group_mutex_count_(std::min<uint64_t>(slot_count, 4096)),
        group_mutexes_(group_mutex_count_ == 0
                           ? nullptr
                           : std::make_unique<std::mutex[]>(
                                 group_mutex_count_)) {
    if (slot_count_ == 0) {
      throw std::invalid_argument(
          "ChimeLocalKeyLockTable: slot_count must be non-zero");
    }
  }

  ChimeLocalKeyLockTable(const ChimeLocalKeyLockTable &) = delete;
  ChimeLocalKeyLockTable &operator=(const ChimeLocalKeyLockTable &) = delete;

  task<ChimeLocalKeyLockTicket> acquire(mart::Key key, mart::Value value,
                                        rdma_client *client) {
    if (client == nullptr) {
      throw std::invalid_argument(
          "ChimeLocalKeyLockTable: null RDMA client");
    }
    const uint64_t slot_index = hash_key(key) % slot_count_;
    Slot &slot = slots_[slot_index];
    ChimeLocalKeyWriteGroup *group = nullptr;
    uint64_t sequence = 0;
    bool waited = false;
    uint64_t wait_yields = 0;

    {
      std::lock_guard<std::mutex> guard(group_mutex(slot_index));
      if (!slot.occupied) {
        slot.group.reset(key);
        slot.occupied = true;
      }
      if (slot.group.key == key) {
        group = &slot.group;
        sequence = ++group->latest_sequence;
        group->latest_value.assign(value);
        ++group->participants;
      } else {
        ChimeLocalKeyLockTicket ticket;
        ticket.slot = slot_index;
        ticket.conflict = true;
        ticket.should_publish = true;
        ticket.publish_value.assign(value);
        co_return ticket;
      }
    }

    ChimeLocalKeyLockTicket ticket;
    ticket.slot = slot_index;
    ticket.group = group;
    ticket.sequence = sequence;
    while (true) {
      {
        std::lock_guard<std::mutex> guard(group_mutex(slot_index));
        if (slot.occupied && &slot.group == group &&
            group->published_sequence >= sequence) {
          ticket.waited = waited;
          ticket.wait_yields = wait_yields;
          co_return ticket;
        }
      }
      bool expected = false;
      if (slot.locked.compare_exchange_weak(
              expected, true, std::memory_order_acquire,
              std::memory_order_relaxed)) {
        ticket.owns_lock = true;
        break;
      }
      waited = true;
      ++wait_yields;
      co_await client->yield();
    }

    ticket.waited = waited;
    ticket.wait_yields = wait_yields;
    {
      std::lock_guard<std::mutex> guard(group_mutex(slot_index));
      ticket.should_publish = group->published_sequence < sequence;
      if (ticket.should_publish) {
        ticket.publish_sequence = group->latest_sequence;
        ticket.publish_value = group->latest_value;
      }
    }
    co_return ticket;
  }

  void release(ChimeLocalKeyLockTicket &ticket, bool published) noexcept {
    if (ticket.conflict || ticket.group == nullptr) {
      return;
    }
    Slot &slot = slots_[ticket.slot];
    {
      std::lock_guard<std::mutex> guard(group_mutex(ticket.slot));
      if (slot.occupied && &slot.group == ticket.group) {
        if (published && ticket.should_publish) {
          slot.group.published_sequence =
              std::max(slot.group.published_sequence,
                       ticket.publish_sequence);
        }
        if (slot.group.participants != 0) {
          --slot.group.participants;
        }
        if (slot.group.participants == 0) {
          slot.group.clear();
          slot.occupied = false;
        }
      }
    }
    if (ticket.owns_lock) {
      slot.locked.store(false, std::memory_order_release);
    }
  }

  uint64_t slot_count() const noexcept { return slot_count_; }

private:
  struct alignas(64) Slot {
    std::atomic<bool> locked{false};
    bool occupied = false;
    ChimeLocalKeyWriteGroup group;
  };

  static uint64_t hash_key(mart::Key key) noexcept {
    uint64_t hash = 14695981039346656037ULL;
    for (uint64_t i = 0; i < key.len; ++i) {
      hash ^= static_cast<uint8_t>(key.data[i]);
      hash *= 1099511628211ULL;
    }
    return hash;
  }

  std::mutex &group_mutex(uint64_t slot) noexcept {
    return group_mutexes_[slot % group_mutex_count_];
  }

  uint64_t slot_count_ = 0;
  std::unique_ptr<Slot[]> slots_;
  uint64_t group_mutex_count_ = 0;
  std::unique_ptr<std::mutex[]> group_mutexes_;
};

} // namespace chime_index
