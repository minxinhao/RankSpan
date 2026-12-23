#pragma once

#include "aiordma.h"
#include "mart_common/varlen_kv.h"
#include "util.h"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <tuple>

namespace smart_index {

inline constexpr uint64_t kSmartLocalLockNum = 64llu * 1024;

using SmartLocalLockResult = std::tuple<bool, bool>;

struct SmartLocalWriteGroup;

struct SmartLocalWriteTicket {
  uint64_t slot = 0;
  SmartLocalWriteGroup *group = nullptr;
  uint64_t sequence = 0;
  uint64_t publish_sequence = 0;
  bool conflict = false;
  bool owns_lock = false;
  bool waited = false;
  bool should_publish = false;
  uint64_t wait_yields = 0;
  mart::OwnedBytes publish_value;
};

struct SmartLocalWriteGroup {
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

struct SmartLocalLockNode {
  std::atomic<uint8_t> read_current{0};
  std::atomic<uint8_t> read_ticket{0};
  std::atomic<bool> read_handover{false};

  std::atomic<uint8_t> write_current{0};
  std::atomic<uint8_t> write_ticket{0};
  std::atomic<bool> write_handover{false};

  std::atomic<bool> window_start{false};
  std::atomic<uint8_t> read_window{0};
  std::atomic<uint8_t> write_window{0};
  std::mutex r_lock;
  std::mutex w_lock;

  std::atomic<std::shared_ptr<mart::OwnedBytes>> unique_read_key;
  std::atomic<std::shared_ptr<mart::OwnedBytes>> unique_write_key;

  bool read_found = false;
  std::optional<mart::OwnedBytes> read_value;

  std::mutex wc_lock;
  mart::OwnedBytes wc_buffer;

  // The write path uses a closed sequence window. A publisher snapshots both
  // latest_sequence and latest_value before issuing the remote write; writers
  // arriving after that snapshot cannot be delegated by the old publication.
  std::atomic<bool> write_group_locked{false};
  bool write_group_occupied = false;
  SmartLocalWriteGroup write_group;
};

class SmartLocalLockTable {
public:
  explicit SmartLocalLockTable(uint64_t lock_count = kSmartLocalLockNum);

  SmartLocalLockTable(const SmartLocalLockTable &) = delete;
  SmartLocalLockTable &operator=(const SmartLocalLockTable &) = delete;

  task<SmartLocalLockResult>
  acquire_local_read_lock(mart::Key key, rdma_client *client,
                          CallerID &caller_id);
  void release_local_read_lock(mart::Key key,
                               SmartLocalLockResult acquire_ret,
                               std::optional<mart::OwnedBytes> &result,
                               CallerID &caller_id);

  task<SmartLocalWriteTicket>
  acquire_local_write_lock(mart::Key key, mart::Value value,
                           rdma_client *client, CallerID &caller_id);
  void release_local_write_lock(SmartLocalWriteTicket &ticket,
                                bool published) noexcept;

private:
  uint64_t lock_idx(mart::Key key) const;

  uint64_t lock_count_ = 0;
  std::unique_ptr<SmartLocalLockNode[]> local_locks_;
};

inline SmartLocalLockTable::SmartLocalLockTable(uint64_t lock_count)
    : lock_count_(lock_count == 0 ? 1 : lock_count),
      local_locks_(std::make_unique<SmartLocalLockNode[]>(lock_count_)) {}

inline uint64_t SmartLocalLockTable::lock_idx(mart::Key key) const {
  static constexpr char kEmptyKeyByte = 0;
  const char *data = key.len == 0 ? &kEmptyKeyByte : key.data;
  return static_cast<uint64_t>(
             hash(data, static_cast<int>(key.len)) & 0xffffffffffffffffULL) %
         lock_count_;
}

inline task<SmartLocalLockResult>
SmartLocalLockTable::acquire_local_read_lock(mart::Key key,
                                             rdma_client *client,
                                             CallerID &caller_id) {
  (void)caller_id;
  uint64_t idx = lock_idx(key);
  auto &node = local_locks_[idx];

  std::shared_ptr<mart::OwnedBytes> unique_key;
  auto new_key = std::make_shared<mart::OwnedBytes>(key);
  bool claimed =
      node.unique_read_key.compare_exchange_strong(unique_key, new_key);
  if (!claimed) {
    if (!unique_key || *unique_key != key) {
      co_return std::make_tuple(false, true);
    }
  }

  uint8_t ticket = node.read_ticket.fetch_add(1);
  uint8_t current = node.read_current.load(std::memory_order_acquire);
  while (ticket != current) {
    co_await client->yield();
    current = node.read_current.load(std::memory_order_acquire);
  }

  unique_key = node.unique_read_key.load(std::memory_order_acquire);
  if (!unique_key || *unique_key != key) {
    if (node.read_window.load(std::memory_order_relaxed) != 0) {
      node.read_window.fetch_sub(1);
      if (node.read_window.load(std::memory_order_relaxed) == 0 &&
          node.write_window.load(std::memory_order_relaxed) == 0) {
        node.window_start.store(false, std::memory_order_release);
      }
    }
    node.read_current.fetch_add(1, std::memory_order_release);
    co_return std::make_tuple(false, true);
  }

  if (node.read_window.load(std::memory_order_relaxed) == 0) {
    node.read_handover.store(false, std::memory_order_release);
  }

  co_return std::make_tuple(
      node.read_handover.load(std::memory_order_acquire), false);
}

inline void SmartLocalLockTable::release_local_read_lock(
    mart::Key key, SmartLocalLockResult acquire_ret,
    std::optional<mart::OwnedBytes> &result, CallerID &caller_id) {
  (void)caller_id;
  auto [is_handover, is_conflict] = acquire_ret;
  (void)is_handover;
  if (is_conflict) {
    return;
  }

  uint64_t idx = lock_idx(key);
  auto &node = local_locks_[idx];

  if (!node.read_handover.load(std::memory_order_acquire)) {
    node.read_found = result.has_value();
    node.read_value = result;
  } else {
    result = node.read_found ? node.read_value : std::nullopt;
  }

  uint8_t ticket = node.read_ticket.load(std::memory_order_relaxed);
  uint8_t current = node.read_current.load(std::memory_order_relaxed);

  bool start_window = false;
  if (!node.read_handover.load(std::memory_order_acquire) &&
      node.window_start.compare_exchange_strong(start_window, true)) {
    node.read_window.store(
        static_cast<uint8_t>(((1UL << 8) + ticket - current) % (1UL << 8)),
        std::memory_order_relaxed);

    node.w_lock.lock();
    auto w_current = node.write_current.load(std::memory_order_relaxed);
    auto w_ticket = node.write_ticket.load(std::memory_order_relaxed);
    node.write_window.store(
        static_cast<uint8_t>(((1UL << 8) + w_ticket - w_current) %
                             (1UL << 8)),
        std::memory_order_relaxed);
    node.w_lock.unlock();
  }

  node.read_handover.store(ticket != static_cast<uint8_t>(current + 1),
                           std::memory_order_release);
  if (!node.read_handover.load(std::memory_order_acquire)) {
    node.unique_read_key.store(std::shared_ptr<mart::OwnedBytes>(),
                               std::memory_order_release);
  }

  node.r_lock.lock();
  if (node.read_window.load(std::memory_order_relaxed) != 0) {
    node.read_window.fetch_sub(1);
    if (node.read_window.load(std::memory_order_relaxed) == 0 &&
        node.write_window.load(std::memory_order_relaxed) == 0) {
      node.window_start.store(false, std::memory_order_release);
    }
  }
  node.read_current.fetch_add(1, std::memory_order_release);
  node.r_lock.unlock();
}

inline task<SmartLocalWriteTicket>
SmartLocalLockTable::acquire_local_write_lock(mart::Key key,
                                              mart::Value value,
                                              rdma_client *client,
                                              CallerID &caller_id) {
  (void)caller_id;
  const uint64_t idx = lock_idx(key);
  auto &node = local_locks_[idx];

  SmartLocalWriteTicket ticket;
  ticket.slot = idx;

  {
    std::lock_guard<std::mutex> guard(node.wc_lock);
    if (!node.write_group_occupied) {
      node.write_group.reset(key);
      node.write_group_occupied = true;
    }
    if (node.write_group.key != key) {
      // A hash collision is not a dependency. Bypass local coordination rather
      // than serializing two unrelated keys behind one table slot.
      ticket.conflict = true;
      ticket.should_publish = true;
      ticket.publish_value.assign(value);
      co_return ticket;
    }
    ticket.group = &node.write_group;
    ticket.sequence = ++node.write_group.latest_sequence;
    node.write_group.latest_value.assign(value);
    ++node.write_group.participants;
  }

  while (true) {
    {
      std::lock_guard<std::mutex> guard(node.wc_lock);
      if (node.write_group_occupied &&
          &node.write_group == ticket.group &&
          node.write_group.published_sequence >= ticket.sequence) {
        co_return ticket;
      }
    }
    bool expected = false;
    if (node.write_group_locked.compare_exchange_weak(
            expected, true, std::memory_order_acquire,
            std::memory_order_relaxed)) {
      ticket.owns_lock = true;
      break;
    }
    ticket.waited = true;
    ++ticket.wait_yields;
    co_await client->yield();
  }

  {
    std::lock_guard<std::mutex> guard(node.wc_lock);
    // published_sequence is the closed-window boundary. Only operations at or
    // below that sequence may hand over; a writer joining after this snapshot
    // must become a later publisher.
    ticket.should_publish =
        node.write_group.published_sequence < ticket.sequence;
    if (ticket.should_publish) {
      ticket.publish_sequence = node.write_group.latest_sequence;
      ticket.publish_value = node.write_group.latest_value;
    }
  }
  co_return ticket;
}

inline void SmartLocalLockTable::release_local_write_lock(
    SmartLocalWriteTicket &ticket, bool published) noexcept {
  if (ticket.conflict || ticket.group == nullptr) {
    return;
  }
  auto &node = local_locks_[ticket.slot];
  {
    std::lock_guard<std::mutex> guard(node.wc_lock);
    if (node.write_group_occupied && &node.write_group == ticket.group) {
      if (published && ticket.should_publish) {
        node.write_group.published_sequence =
            std::max(node.write_group.published_sequence,
                     ticket.publish_sequence);
      }
      if (node.write_group.participants != 0) {
        --node.write_group.participants;
      }
      if (node.write_group.participants == 0) {
        node.write_group.clear();
        node.write_group_occupied = false;
      }
    }
  }
  if (ticket.owns_lock) {
    node.write_group_locked.store(false, std::memory_order_release);
  }
}

} // namespace smart_index
