#include "dart/dart_index.h"
#include "dmindex/replay/worker_observation.h"

#include <algorithm>
#include <cstdio>
#include <iomanip>
#include <sstream>
#include <stdexcept>
#include <string>

namespace index_bench {
namespace dart {

namespace {

std::string format_key_hex(ByteSpan key) {
  std::ostringstream oss;
  oss << std::hex << std::setfill('0');
  for (size_t i = 0; i < key.size(); ++i) {
    if (i != 0) oss << ' ';
    oss << std::setw(2) << static_cast<unsigned>(key[i]);
  }
  return oss.str();
}

} // namespace

DartLocalKeyLockTable::DartLocalKeyLockTable(uint64_t slot_count)
    : slot_count_(slot_count),
      slots_(slot_count == 0 ? nullptr : std::make_unique<Slot[]>(slot_count)),
      group_mutex_count_(std::min<uint64_t>(slot_count, 4096)),
      group_mutexes_(group_mutex_count_ == 0
                         ? nullptr
                         : std::make_unique<std::mutex[]>(
                               group_mutex_count_)) {
  if (slot_count_ == 0) {
    throw std::invalid_argument(
        "DartLocalKeyLockTable: slot_count must be non-zero");
  }
}

DartLocalKeyLockTable::~DartLocalKeyLockTable() = default;

task<DartLocalKeyLockTicket> DartLocalKeyLockTable::acquire(
    ByteSpan key, ByteSpan value, rdma_client* client) {
  if (client == nullptr) {
    throw std::invalid_argument("DartLocalKeyLockTable: null RDMA client");
  }
  const uint64_t slot_index = dart_hash_bytes(key) % slot_count_;
  auto& slot = slots_[slot_index];
  bool waited = false;
  uint64_t wait_yields = 0;

  DartLocalKeyWriteGroup* group = nullptr;
  uint64_t sequence = 0;
  {
    std::lock_guard<std::mutex> guard(
        group_mutexes_[slot_index % group_mutex_count_]);
    if (!slot.occupied) {
      slot.group.reset(key);
      slot.occupied = true;
    }
    if (slot.group.key.size() == key.size() &&
        std::equal(slot.group.key.begin(), slot.group.key.end(),
                   key.begin())) {
      group = &slot.group;
      sequence = ++group->latest_sequence;
      group->latest_value.assign(value.begin(), value.end());
      ++group->participants;
    } else {
      // A hash collision is not a dependency. Execute this operation outside
      // the local combining window; only equal full keys may share a publish.
      DartLocalKeyLockTicket ticket;
      ticket.slot = slot_index;
      ticket.conflict = true;
      ticket.should_publish = true;
      ticket.publish_value.assign(value.begin(), value.end());
      co_return ticket;
    }
  }

  DartLocalKeyLockTicket ticket;
  ticket.slot = slot_index;
  ticket.group = group;
  ticket.sequence = sequence;
  while (true) {
    {
      std::lock_guard<std::mutex> guard(
          group_mutexes_[slot_index % group_mutex_count_]);
      if (slot.occupied && &slot.group == group &&
          group->published_sequence >= sequence) {
        ticket.published_slot_raw = group->published_slot_raw;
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
    std::lock_guard<std::mutex> guard(
        group_mutexes_[slot_index % group_mutex_count_]);
    ticket.should_publish = group->published_sequence < sequence;
    if (ticket.should_publish) {
      ticket.publish_sequence = group->latest_sequence;
      ticket.publish_value = group->latest_value;
    } else {
      ticket.published_slot_raw = group->published_slot_raw;
    }
  }
  co_return ticket;
}

void DartLocalKeyLockTable::release(DartLocalKeyLockTicket& ticket,
                                    bool published,
                                    uint64_t published_slot_raw) noexcept {
  if (ticket.conflict || ticket.group == nullptr) return;
  auto& slot = slots_[ticket.slot];
  {
    std::lock_guard<std::mutex> guard(
        group_mutexes_[ticket.slot % group_mutex_count_]);
    if (slot.occupied && &slot.group == ticket.group) {
      if (published && ticket.should_publish) {
        slot.group.published_sequence =
            std::max(slot.group.published_sequence,
                     ticket.publish_sequence);
        slot.group.published_slot_raw = published_slot_raw;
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

DartIndex::DartIndex(DartTree* tree, DartClient* client,
                     DartLocalKeyLockTable* local_key_locks)
    : tree_(tree), client_(client) {
  if (!tree_ || !client_) {
    throw std::invalid_argument("DartIndex: null tree or client");
  }
  if (!client_->rdma_ctx()) {
    throw std::invalid_argument("DartIndex: client has no RDMA context");
  }
  tree_->set_local_key_locks(local_key_locks);
}

task<> DartIndex::put(const ByteKey& key, const ByteValue& value) {
  ByteSpan k(reinterpret_cast<const uint8_t*>(key.data), key.len);
  ByteSpan v(reinterpret_cast<const uint8_t*>(value.data), value.len);

  // DART handles the same-key case with an out-of-place immutable leaf update.
  // Cached access validates the parent slot and owner after reading the leaf;
  // publication therefore needs only the parent-slot CAS. Calling insert
  // directly gives upsert semantics with one tree traversal, matching the
  // original DART PrheartTree::insert retry loop.
  constexpr int kMaxRetries = 65536;
  for (int retry = 0; retry < kMaxRetries; ++retry) {
    if (co_await tree_->insert(*client_, k, v)) co_return;
    co_await client_->rdma_ctx()->client()->yield();
  }
  throw std::runtime_error(
      std::string("DartIndex::put failed after retries")
      + " reason=" + dart_last_insert_fail_reason()
      + " key_hex=" + format_key_hex(k));
}

task<> DartIndex::remove(const ByteKey& key) {
  (void)key;
  throw std::runtime_error(
      "DART does not implement Delete; formal runners must reject Delete "
      "during trace preflight");
}

task<std::optional<KVSlice>> DartIndex::get(const ByteKey& key) {
  ByteSpan k(reinterpret_cast<const uint8_t*>(key.data), key.len);
  bool found = co_await tree_->search(*client_, k);
  if (!found) co_return std::nullopt;

  // After a successful search the leaf content is in client_->local_buf().
  const DartLeafData* leaf =
      reinterpret_cast<const DartLeafData*>(client_->local_buf());
  Slice value(leaf->value_data(), leaf->value_len);
  // Copy value into KVSlice (which owns its storage) because the leaf buffer
  // in client_->local_buf() may be overwritten by the next operation.
  co_return KVSlice(key, value);
}

task<std::vector<KVPair>> DartIndex::scan(const ByteKey& begin, size_t limit) {
  dmindex::replay::observation::ScanCompletion worker_scan;
  auto scan_session=client_->rdma_ctx()->scan_trace.begin();
  if (limit == 0) co_return std::vector<KVPair>{};

  ByteSpan start(reinterpret_cast<const uint8_t*>(begin.data), begin.len);
  std::vector<KVPair> result;
  bool ok = co_await tree_->scan(*client_, start, result, limit);
  if (!ok) co_return std::vector<KVPair>{};
  co_return result;
}

} // namespace dart
} // namespace index_bench
