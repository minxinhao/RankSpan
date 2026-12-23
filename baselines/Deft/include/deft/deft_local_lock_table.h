#pragma once

#include "aiordma.h"
#include "deft/deft_byte_node.h"
#include "deft/deft_node.h"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <tuple>
#include <vector>

namespace index_bench::deft {

inline constexpr uint64_t kDeftLocalLockNum = 64ULL * 1024;

using DeftLocalLockResult = std::tuple<bool, bool>;

struct DeftLocalLockStats {
  uint64_t read_acquires = 0;
  uint64_t read_delegations = 0;
  uint64_t read_conflicts = 0;
  uint64_t write_acquires = 0;
  uint64_t write_delegations = 0;
  uint64_t write_conflicts = 0;
  uint64_t write_combines = 0;
  uint64_t write_hash_conflicts = 0;
};

struct alignas(64) DeftLocalLockNode {
  static constexpr DeftKey kEmptyKey = std::numeric_limits<DeftKey>::max();

  std::atomic<uint64_t> read_current{0};
  std::atomic<uint64_t> read_ticket{0};
  std::atomic<bool> read_handover{false};

  std::atomic<uint64_t> write_current{0};
  std::atomic<uint64_t> write_ticket{0};
  std::atomic<uint64_t> write_delegate_until{0};
  std::atomic<bool> write_handover{false};

  std::atomic<bool> window_start{false};
  std::atomic<uint64_t> read_window{0};
  std::atomic<uint64_t> write_window{0};

  std::atomic<DeftKey> unique_read_key{kEmptyKey};
  std::atomic<DeftKey> unique_write_key{kEmptyKey};

  std::atomic<bool> read_found{false};
  std::atomic<DeftValue> read_value{kDeftValueNull};
  std::atomic<DeftValue> wc_buffer{kDeftValueNull};
};

class DeftLocalLockTable {
 public:
  explicit DeftLocalLockTable(uint64_t lock_count = kDeftLocalLockNum);

  DeftLocalLockTable(const DeftLocalLockTable&) = delete;
  DeftLocalLockTable& operator=(const DeftLocalLockTable&) = delete;

  [[nodiscard]] task<DeftLocalLockResult> acquire_local_read_lock(
      DeftKey key, rdma_client* client);
  void release_local_read_lock(DeftKey key, DeftLocalLockResult acquire_ret,
                               std::optional<DeftValue>& result);

  [[nodiscard]] task<DeftLocalLockResult> acquire_local_write_lock(
      DeftKey key, DeftValue value, rdma_client* client);
  [[nodiscard]] bool get_combining_value(DeftKey key, DeftValue& value);
  void release_local_write_lock(DeftKey key, DeftLocalLockResult acquire_ret);

  [[nodiscard]] DeftLocalLockStats stats() const noexcept;

 private:
  [[nodiscard]] uint64_t lock_idx(DeftKey key) const noexcept;
  [[nodiscard]] static uint64_t ticket_distance(uint64_t ticket,
                                                uint64_t current) noexcept;
  static void decrement_window(std::atomic<uint64_t>& window,
                               std::atomic<uint64_t>& other_window,
                               std::atomic<bool>& window_start) noexcept;
  void note_read_conflict() noexcept;
  void note_write_conflict() noexcept;

  uint64_t lock_count_ = 0;
  std::unique_ptr<DeftLocalLockNode[]> local_locks_;
  std::atomic<uint64_t> read_acquires_{0};
  std::atomic<uint64_t> read_delegations_{0};
  std::atomic<uint64_t> read_conflicts_{0};
  std::atomic<uint64_t> write_acquires_{0};
  std::atomic<uint64_t> write_delegations_{0};
  std::atomic<uint64_t> write_conflicts_{0};
  std::atomic<uint64_t> write_combines_{0};
};

struct DeftByteLocalWriteGroup;

struct DeftByteLocalLockTicket {
  uint64_t slot = 0;
  DeftByteLocalWriteGroup* group = nullptr;
  uint64_t sequence = 0;
  uint64_t publish_sequence = 0;
  bool conflict = false;
  bool owns_lock = false;
  bool waited = false;
  bool should_publish = false;
  uint64_t wait_yields = 0;
  std::vector<char> publish_value;
};

struct DeftByteLocalWriteGroup {
  std::vector<char> key;
  std::vector<char> latest_value;
  uint64_t latest_sequence = 0;
  uint64_t published_sequence = 0;
  uint32_t participants = 0;

  void reset(Slice new_key) {
    if (new_key.len == 0) {
      key.clear();
    } else {
      key.assign(new_key.data, new_key.data + new_key.len);
    }
    latest_value.clear();
    latest_sequence = 0;
    published_sequence = 0;
    participants = 0;
  }

  void clear() {
    key.clear();
    latest_value.clear();
    latest_sequence = 0;
    published_sequence = 0;
    participants = 0;
  }
};

// Variable-key counterpart of DeftLocalLockTable. It verifies the complete
// key and lets one publisher cover all same-key values visible in its local
// window before the remote record allocation and page update begin.
class DeftByteLocalLockTable {
 public:
  explicit DeftByteLocalLockTable(uint64_t slot_count)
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
          "DeftByteLocalLockTable: slot_count must be non-zero");
    }
  }

  DeftByteLocalLockTable(const DeftByteLocalLockTable&) = delete;
  DeftByteLocalLockTable& operator=(const DeftByteLocalLockTable&) = delete;

  task<DeftByteLocalLockTicket> acquire(
      Slice key, Slice value, rdma_client* client) {
    if (client == nullptr) {
      throw std::invalid_argument(
          "DeftByteLocalLockTable: null RDMA client");
    }
    const uint64_t slot_index = hash_deft_key(key) % slot_count_;
    Slot& slot = slots_[slot_index];
    DeftByteLocalWriteGroup* group = nullptr;
    uint64_t sequence = 0;
    bool waited = false;
    uint64_t wait_yields = 0;

    {
      std::lock_guard<std::mutex> guard(group_mutex(slot_index));
      if (!slot.occupied) {
        slot.group.reset(key);
        slot.occupied = true;
      }
      if (slot.group.key.size() == key.len &&
          std::equal(slot.group.key.begin(), slot.group.key.end(),
                     key.data)) {
        group = &slot.group;
        sequence = ++group->latest_sequence;
        if (value.len == 0) {
          group->latest_value.clear();
        } else {
          group->latest_value.assign(value.data, value.data + value.len);
        }
        ++group->participants;
      } else {
        DeftByteLocalLockTicket ticket;
        ticket.slot = slot_index;
        ticket.conflict = true;
        ticket.should_publish = true;
        if (value.len != 0) {
          ticket.publish_value.assign(value.data, value.data + value.len);
        }
        co_return ticket;
      }
    }

    DeftByteLocalLockTicket ticket;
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

  void release(DeftByteLocalLockTicket& ticket, bool published) noexcept {
    if (ticket.conflict || ticket.group == nullptr) return;
    Slot& slot = slots_[ticket.slot];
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

 private:
  struct alignas(64) Slot {
    std::atomic<bool> locked{false};
    bool occupied = false;
    DeftByteLocalWriteGroup group;
  };

  std::mutex& group_mutex(uint64_t slot) noexcept {
    return group_mutexes_[slot % group_mutex_count_];
  }

  uint64_t slot_count_ = 0;
  std::unique_ptr<Slot[]> slots_;
  uint64_t group_mutex_count_ = 0;
  std::unique_ptr<std::mutex[]> group_mutexes_;
};

inline DeftLocalLockTable::DeftLocalLockTable(uint64_t lock_count)
    : lock_count_(lock_count == 0 ? 1 : lock_count),
      local_locks_(std::make_unique<DeftLocalLockNode[]>(lock_count_)) {}

inline uint64_t DeftLocalLockTable::lock_idx(DeftKey key) const noexcept {
  uint64_t x = key;
  x ^= x >> 33;
  x *= 0xff51afd7ed558ccdULL;
  x ^= x >> 33;
  x *= 0xc4ceb9fe1a85ec53ULL;
  x ^= x >> 33;
  return x % lock_count_;
}

inline uint64_t DeftLocalLockTable::ticket_distance(
    uint64_t ticket, uint64_t current) noexcept {
  return ticket - current;
}

inline void DeftLocalLockTable::decrement_window(
    std::atomic<uint64_t>& window, std::atomic<uint64_t>& other_window,
    std::atomic<bool>& window_start) noexcept {
  uint64_t old = window.load(std::memory_order_relaxed);
  while (old != 0 &&
         !window.compare_exchange_weak(old, old - 1,
                                       std::memory_order_acq_rel,
                                       std::memory_order_relaxed)) {
  }
  if (old == 1 && other_window.load(std::memory_order_acquire) == 0) {
    window_start.store(false, std::memory_order_release);
  }
}

inline void DeftLocalLockTable::note_read_conflict() noexcept {
  read_conflicts_.fetch_add(1, std::memory_order_relaxed);
}

inline void DeftLocalLockTable::note_write_conflict() noexcept {
  write_conflicts_.fetch_add(1, std::memory_order_relaxed);
}

inline task<DeftLocalLockResult> DeftLocalLockTable::acquire_local_read_lock(
    DeftKey key, rdma_client* client) {
  read_acquires_.fetch_add(1, std::memory_order_relaxed);
  if (key == DeftLocalLockNode::kEmptyKey) {
    note_read_conflict();
    co_return std::make_tuple(false, true);
  }

  auto& node = local_locks_[lock_idx(key)];
  DeftKey empty = DeftLocalLockNode::kEmptyKey;
  if (!node.unique_read_key.compare_exchange_strong(
          empty, key, std::memory_order_acq_rel,
          std::memory_order_acquire) &&
      empty != key) {
    note_read_conflict();
    co_return std::make_tuple(false, true);
  }

  const uint64_t ticket =
      node.read_ticket.fetch_add(1, std::memory_order_acq_rel);
  uint64_t current = node.read_current.load(std::memory_order_acquire);
  while (ticket != current) {
    co_await client->yield();
    current = node.read_current.load(std::memory_order_acquire);
  }

  DeftKey observed_key = node.unique_read_key.load(std::memory_order_acquire);
  if (observed_key != key) {
    if (observed_key == DeftLocalLockNode::kEmptyKey &&
        node.unique_read_key.compare_exchange_strong(
            observed_key, key, std::memory_order_acq_rel,
            std::memory_order_acquire)) {
      node.read_handover.store(false, std::memory_order_release);
    } else {
      decrement_window(node.read_window, node.write_window, node.window_start);
      node.read_current.fetch_add(1, std::memory_order_release);
      note_read_conflict();
      co_return std::make_tuple(false, true);
    }
  }

  if (node.read_window.load(std::memory_order_relaxed) == 0) {
    node.read_handover.store(false, std::memory_order_release);
  }
  const bool handover = node.read_handover.load(std::memory_order_acquire);
  if (handover) {
    read_delegations_.fetch_add(1, std::memory_order_relaxed);
  }
  co_return std::make_tuple(handover, false);
}

inline void DeftLocalLockTable::release_local_read_lock(
    DeftKey key, DeftLocalLockResult acquire_ret,
    std::optional<DeftValue>& result) {
  auto [is_handover, is_conflict] = acquire_ret;
  (void)is_handover;
  if (is_conflict || key == DeftLocalLockNode::kEmptyKey) {
    return;
  }

  auto& node = local_locks_[lock_idx(key)];
  if (!node.read_handover.load(std::memory_order_acquire)) {
    node.read_found.store(result.has_value(), std::memory_order_release);
    node.read_value.store(result.value_or(kDeftValueNull),
                          std::memory_order_release);
  } else {
    if (node.read_found.load(std::memory_order_acquire)) {
      result = node.read_value.load(std::memory_order_acquire);
    } else {
      result = std::nullopt;
    }
  }

  const uint64_t ticket = node.read_ticket.load(std::memory_order_relaxed);
  const uint64_t current = node.read_current.load(std::memory_order_relaxed);

  bool start_window = false;
  if (!node.read_handover.load(std::memory_order_acquire) &&
      node.window_start.compare_exchange_strong(
          start_window, true, std::memory_order_acq_rel,
          std::memory_order_relaxed)) {
    node.read_window.store(ticket_distance(ticket, current),
                           std::memory_order_release);
    const auto w_current = node.write_current.load(std::memory_order_relaxed);
    const auto w_ticket = node.write_ticket.load(std::memory_order_relaxed);
    node.write_window.store(ticket_distance(w_ticket, w_current),
                            std::memory_order_release);
  }

  node.read_handover.store(ticket != current + 1,
                           std::memory_order_release);
  if (!node.read_handover.load(std::memory_order_acquire)) {
    node.unique_read_key.store(DeftLocalLockNode::kEmptyKey,
                               std::memory_order_release);
  }

  decrement_window(node.read_window, node.write_window, node.window_start);
  node.read_current.fetch_add(1, std::memory_order_release);
}

inline task<DeftLocalLockResult> DeftLocalLockTable::acquire_local_write_lock(
    DeftKey key, DeftValue value, rdma_client* client) {
  write_acquires_.fetch_add(1, std::memory_order_relaxed);
  if (key == DeftLocalLockNode::kEmptyKey) {
    note_write_conflict();
    co_return std::make_tuple(false, true);
  }

  auto& node = local_locks_[lock_idx(key)];
  DeftKey empty = DeftLocalLockNode::kEmptyKey;
  if (!node.unique_write_key.compare_exchange_strong(
          empty, key, std::memory_order_acq_rel,
          std::memory_order_acquire) &&
      empty != key) {
    note_write_conflict();
    co_return std::make_tuple(false, true);
  }

  node.wc_buffer.store(value, std::memory_order_release);

  const uint64_t ticket =
      node.write_ticket.fetch_add(1, std::memory_order_acq_rel);
  uint64_t current = node.write_current.load(std::memory_order_acquire);
  while (ticket != current) {
    co_await client->yield();
    current = node.write_current.load(std::memory_order_acquire);
  }

  DeftKey observed_key = node.unique_write_key.load(std::memory_order_acquire);
  if (observed_key != key) {
    if (observed_key == DeftLocalLockNode::kEmptyKey &&
        node.unique_write_key.compare_exchange_strong(
            observed_key, key, std::memory_order_acq_rel,
            std::memory_order_acquire)) {
      node.write_delegate_until.store(ticket + 1, std::memory_order_release);
      node.write_handover.store(false, std::memory_order_release);
    } else {
      decrement_window(node.write_window, node.read_window, node.window_start);
      node.write_current.fetch_add(1, std::memory_order_release);
      note_write_conflict();
      co_return std::make_tuple(false, true);
    }
  }

  if (node.write_window.load(std::memory_order_relaxed) == 0) {
    node.write_handover.store(false, std::memory_order_release);
  }
  const bool handover =
      node.write_handover.load(std::memory_order_acquire) &&
      ticket < node.write_delegate_until.load(std::memory_order_acquire);
  if (handover) {
    write_delegations_.fetch_add(1, std::memory_order_relaxed);
  }
  co_return std::make_tuple(handover, false);
}

inline bool DeftLocalLockTable::get_combining_value(DeftKey key,
                                                    DeftValue& value) {
  if (key == DeftLocalLockNode::kEmptyKey) {
    return false;
  }
  auto& node = local_locks_[lock_idx(key)];
  if (node.unique_write_key.load(std::memory_order_acquire) != key) {
    return false;
  }
  const uint64_t current = node.write_current.load(std::memory_order_acquire);
  const uint64_t delegate_until =
      node.write_ticket.load(std::memory_order_acquire);
  node.write_delegate_until.store(delegate_until, std::memory_order_release);
  node.write_handover.store(delegate_until != current + 1,
                            std::memory_order_release);
  const DeftValue combined = node.wc_buffer.load(std::memory_order_acquire);
  const bool changed = combined != value;
  value = combined;
  if (changed) {
    write_combines_.fetch_add(1, std::memory_order_relaxed);
  }
  return changed;
}

inline void DeftLocalLockTable::release_local_write_lock(
    DeftKey key, DeftLocalLockResult acquire_ret) {
  auto [is_handover, is_conflict] = acquire_ret;
  (void)is_handover;
  if (is_conflict || key == DeftLocalLockNode::kEmptyKey) {
    return;
  }

  auto& node = local_locks_[lock_idx(key)];
  const uint64_t total_ticket = node.write_ticket.load(std::memory_order_relaxed);
  const uint64_t current = node.write_current.load(std::memory_order_relaxed);
  uint64_t delegate_until =
      node.write_delegate_until.load(std::memory_order_acquire);
  if (!is_handover) {
    if (delegate_until <= current || delegate_until > total_ticket) {
      delegate_until = current + 1;
      node.write_delegate_until.store(delegate_until,
                                      std::memory_order_release);
    }
  }

  bool start_window = false;
  if (!is_handover &&
      node.window_start.compare_exchange_strong(
          start_window, true, std::memory_order_acq_rel,
          std::memory_order_relaxed)) {
    const auto r_current = node.read_current.load(std::memory_order_relaxed);
    const auto r_ticket = node.read_ticket.load(std::memory_order_relaxed);
    node.read_window.store(ticket_distance(r_ticket, r_current),
                           std::memory_order_release);
    node.write_window.store(ticket_distance(delegate_until, current),
                            std::memory_order_release);
  }

  if (is_handover) {
    node.write_handover.store(delegate_until != current + 1,
                              std::memory_order_release);
  } else {
    node.write_handover.store(delegate_until != current + 1,
                              std::memory_order_release);
  }
  if (!node.write_handover.load(std::memory_order_acquire) &&
      total_ticket == current + 1) {
    node.unique_write_key.store(DeftLocalLockNode::kEmptyKey,
                                std::memory_order_release);
  }

  decrement_window(node.write_window, node.read_window, node.window_start);
  node.write_current.fetch_add(1, std::memory_order_release);
}

inline DeftLocalLockStats DeftLocalLockTable::stats() const noexcept {
  DeftLocalLockStats out;
  out.read_acquires = read_acquires_.load(std::memory_order_relaxed);
  out.read_delegations = read_delegations_.load(std::memory_order_relaxed);
  out.read_conflicts = read_conflicts_.load(std::memory_order_relaxed);
  out.write_acquires = write_acquires_.load(std::memory_order_relaxed);
  out.write_delegations = write_delegations_.load(std::memory_order_relaxed);
  out.write_conflicts = write_conflicts_.load(std::memory_order_relaxed);
  out.write_combines = write_combines_.load(std::memory_order_relaxed);
  return out;
}

} // namespace index_bench::deft
