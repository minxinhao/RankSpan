#pragma once
#include "range_entry_wire.h"
#include "art8_update.h"
#include <bit>
namespace index_bench::range_entry {
using tree_group::Io;
using tree_group::Purpose;
using PC = tree_group::RangePublishCounters;
struct RetryNode {};
inline size_t token_capacity(ChildSlot t) {
  art8::check(!t.empty() && !t.is_leaf(), "range internal token");
  unsigned code = range_code(t);
  art8::check((code >= 17 && code <= 24) || slot_cas_token(t), "range type");
  return size_t(1) << ((code & 15) + 1);
}
inline ChildSlot internal(art8::Address a, size_t cap, bool entry_cas = false) {
  bytes(cap);
  art8::check(a.mn < 8 && a.byte < (1ULL << 48) && a.byte % 8 == 0, "range address");
  unsigned code = 15 + std::countr_zero(cap) + (entry_cas ? 16 : 0);
  return {uint64_t(a.mn) | ((a.byte / 8) << 3) | (uint64_t(code) << 48)};
}
inline r_addr token_address(ChildSlot node, size_t index) {
  art8::check(index < token_capacity(node), "range slot index");
  return art8::remote(node.address()) + 16 + 8 * index;
}
inline task<Node> read_node(Io &io, ChildSlot entry) {
  if (entry.frozen())
    throw RetryNode{};
  auto cap = token_capacity(entry);
  std::vector<uint8_t> w(bytes(cap));
  io.publish_count(PC::NodeReads);
  co_await io.read(art8::remote(entry.address()), w.data(), w.size(), Purpose::Upper);
  Header h{};
  std::memcpy(&h, w.data(), 8);
  if (!(h.flags & 1)) {
    io.publish_count(PC::NodeInvalid);
    throw RetryNode{};
  }
  if (h.flags & 2) {
    io.publish_count(PC::NodeBusy);
    throw RetryNode{};
  }
  art8::check(h.capacity == cap && h.count <= cap, "range type/header disagreement");
  // A full-node READ can overlap a migration after its Header was fetched.
  // Frozen tokens are a retry, not malformed serialized data.
  for (size_t i = 0; i < h.count; ++i) {
    uint64_t v = 0;
    std::memcpy(&v, w.data() + 16 + 8 * i, 8);
    if (ChildSlot{v}.frozen())
      throw RetryNode{};
  }
  if (h.kind == AppendWireKind) {
    art8::check(slot_cas_token(entry), "append node protocol identity");
    auto after = co_await tree_group::read_word(io, art8::remote(entry.address()), Purpose::Upper);
    if (after != std::bit_cast<uint64_t>(h))
      throw RetryNode{};
  } else
    art8::check(h.reserved == 0, "range reserved header");
  co_return Node::decode(w);
}
inline task<std::optional<Header>> lock(Io &io, ChildSlot entry,
                                        std::optional<Header> proved = {}) {
  auto at = art8::remote(entry.address());
  // The previous routing proof supplies the full unlocked Header. COW retirement
  // is permanent and addresses are not reused: successful CAS proves liveness
  // and acquires the SAME existing lock. On mismatch retain the checked loop.
  if (proved) {
    auto h = *proved;
    art8::check(range_kind(h.kind) && (h.kind != AppendWireKind || slot_cas_token(entry)) &&
                    h.capacity == token_capacity(entry) && (h.flags & 1) && !(h.flags & 2),
                "range proved lock header");
    auto held = h;
    held.flags |= 2;
    io.publish_count(PC::HeaderCasTry);
    io.publish_count(PC::LockCas);
    auto observed = co_await io.cas(at, std::bit_cast<uint64_t>(h), std::bit_cast<uint64_t>(held),
                                    Purpose::Upper);
    if (observed == std::bit_cast<uint64_t>(h)) {
      io.publish_count(PC::HeaderCasSuccess);
      co_return held;
    }
    io.publish_count(PC::LockCasFail);
    auto now = std::bit_cast<Header>(observed);
    art8::check(range_kind(now.kind) && (now.kind != AppendWireKind || slot_cas_token(entry)) &&
                    now.capacity == token_capacity(entry),
                "range proved lock mismatch");
    if (!(now.flags & 1)) {
      io.publish_count(PC::HeaderCasRetired);
      io.publish_count(PC::LockInvalid);
      co_return std::nullopt;
    }
  }

  for (size_t tries = 0; tries < 100000; ++tries) {
    io.publish_count(PC::LockReads);
    auto word = co_await tree_group::read_word(io, at, Purpose::Upper);
    auto h = std::bit_cast<Header>(word);
    art8::check(range_kind(h.kind) && (h.kind != AppendWireKind || slot_cas_token(entry)) &&
                    h.capacity == token_capacity(entry),
                "range lock header");
    if (!(h.flags & 1)) {
      io.publish_count(PC::LockInvalid);
      co_return std::nullopt;
    }
    if (h.flags & 2) {
      io.publish_count(PC::LockBusy);
      co_await io.pause();
      continue;
    }
    auto held = h;
    held.flags |= 2;
    io.publish_count(PC::LockCas);
    if ((co_await io.cas(at, word, std::bit_cast<uint64_t>(held), Purpose::Upper)) == word)
      co_return held;
    io.publish_count(PC::LockCasFail);
  }
  throw std::runtime_error("range lock retry limit");
}
inline task<> unlock(Io &io, ChildSlot node, Header held) {
  auto free = held;
  free.flags &= uint8_t(~2);
  auto w = std::bit_cast<uint64_t>(held);
  art8::check((co_await io.cas(art8::remote(node.address()), w, std::bit_cast<uint64_t>(free),
                               Purpose::Upper)) == w,
              "range unlock ownership");
}
// Bounds and prefix are immutable at this address. Structural changes use COW
// and invalidate the old Header; normal replacement changes exactly one token.
inline task<bool> replace_leaf(Io &io, ChildSlot node, size_t index, ChildSlot old, ChildSlot fresh,
                               std::optional<Header> proved = {}) {
  art8::check(old.is_leaf() && fresh.is_leaf() && !old.frozen() && !fresh.frozen(), "leaf replace");
  fresh = range_entry::with_label(fresh, old.label());
  if (slot_cas_token(node)) {
    io.publish_count(PC::SlotCas);
    io.publish_count(PC::SlotOnlyPublish);
    bool ok = (co_await io.cas(token_address(node, index), old.raw, fresh.raw, Purpose::Upper)) ==
              old.raw;
    if (!ok) {
      io.publish_count(PC::SlotCasFail);
      io.publish_count(PC::SlotOnlyFailed);
    }
    co_return ok;
  }
  auto held = co_await lock(io, node, proved);
  if (!held)
    co_return false;
  art8::check(index < held->count, "replace occupied slot");
  io.publish_count(PC::SlotCas);
  bool ok =
      (co_await io.cas(token_address(node, index), old.raw, fresh.raw, Purpose::Upper)) == old.raw;
  if (!ok)
    io.publish_count(PC::SlotCasFail);
  co_await unlock(io, node, *held);
  co_return ok;
}
inline task<> freeze_mutable_slots(Io &io, ChildSlot node, std::vector<uint8_t> &wire,
                                   Header held) {
  if (!slot_cas_token(node))
    co_return;
  art8::check(range_kind(held.kind) && held.capacity == token_capacity(node) &&
                  held.count <= held.capacity && wire.size() == bytes(held.capacity),
              "freeze geometry");
  io.publish_count(PC::FreezeNodes);
  io.publish_count(PC::FreezeCapacity, token_capacity(node));
  std::vector<uint64_t> expected(held.count), observed(held.count);
  std::vector<size_t> pending, next;
  for (size_t i = 0; i < held.count; ++i) {
    std::memcpy(&expected[i], wire.data() + 16 + 8 * i, 8);
    pending.push_back(i);
  }
  for (size_t retry = 0; !pending.empty(); ++retry) {
    art8::check(retry < 100000, "freeze retry bound");
    std::vector<tree_group::CasRequest> requests;
    requests.reserve(pending.size());
    for (auto i : pending) {
      art8::check(!ChildSlot{expected[i]}.frozen(), "freeze ownership");
      requests.push_back({token_address(node, i), expected[i], expected[i] | ChildSlot::Frozen,
                          &observed[i], Purpose::Upper});
    }
    io.publish_count(PC::FreezeCAS, requests.size());
    auto before = io.stats.cas_batches, suspends = io.stats.cas_batch_suspends;
    co_await io.cas_batch(std::move(requests));
    io.publish_count(PC::FreezeBatches, io.stats.cas_batches - before);
    io.publish_count(PC::FreezeSuspends, io.stats.cas_batch_suspends - suspends);
    io.publish_count(PC::FreezeRounds);
    next.clear();
    for (auto i : pending) {
      if (observed[i] == expected[i]) {
        std::memcpy(wire.data() + 16 + 8 * i, &expected[i], 8);
        io.publish_count(PC::FreezeSlots);
      } else {
        expected[i] = observed[i];
        io.publish_count(PC::FreezeCASFailed);
        next.push_back(i);
      }
    }
    pending.swap(next);
  }
}
inline task<> thaw_mutable_slots(Io &io, ChildSlot node, const std::vector<uint8_t> &wire,
                                 Header held) {
  if (!slot_cas_token(node))
    co_return;
  for (size_t i = 0; i < held.count; ++i) {
    uint64_t value = 0;
    std::memcpy(&value, wire.data() + 16 + 8 * i, 8);
    io.publish_count(PC::ThawCAS);
    art8::check((co_await io.cas(token_address(node, i), value | ChildSlot::Frozen, value,
                                 Purpose::Upper)) == (value | ChildSlot::Frozen),
                "thaw ownership");
  }
}

} // namespace index_bench::range_entry
