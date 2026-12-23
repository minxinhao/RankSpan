#pragma once
#include "art8_wire.h"
#include <optional>
#include "storage/tree_group_io.h"
namespace index_bench::art8 {
using tree_group::Io;
using tree_group::Purpose;
enum class UpdateMode { Locked, EntryFreeze };
inline r_addr remote(Address a) { return r_addr(a.mn, a.byte); }
inline Address local(r_addr a) {
  check(a.mem_id < 8 && a.p_addr < (1ULL << 48), "ART8 remote address contract");
  return {uint8_t(a.mem_id), uint64_t(a.p_addr)};
}
inline r_addr slot_address(Address owner, size_t slot) { return remote(owner) + 8 + slot * 8; }
inline task<uint64_t> header_word(Io &io, Address a) {
  co_return co_await tree_group::read_word(io, remote(a), Purpose::Upper);
}
// Locked fields never change type or partial in-place. A Header value is not
// treated as a generation/version; invalid addresses are never resurrected.
inline task<std::optional<InternalHeader>> lock_header(Io &io, Address a, NodeType type) {
  for (size_t retry = 0; retry < 10000000; ++retry) {
    auto word = co_await header_word(io, a);
    auto h = InternalHeader::from_word(word);
    h.validate(type);
    if (!h.valid())
      co_return std::nullopt;
    if (h.locked()) {
      co_await io.pause();
      continue;
    }
    auto locked = h;
    locked.flags |= 2;
    if ((co_await io.cas(remote(a), word, locked.word(), Purpose::Upper)) == word)
      co_return locked;
  }
  throw std::runtime_error("ART8 lock retry bound");
}
inline task<> unlock_header(Io &io, Address a, InternalHeader held) {
  check(held.valid() && held.locked(), "unlock invalid lock");
  auto next = held;
  next.flags &= uint8_t(~2);
  check((co_await io.cas(remote(a), held.word(), next.word(), Purpose::Upper)) == held.word(),
        "ART8 lock ownership changed");
}
inline task<bool> insert_empty(Io &io, Address owner, NodeType type, size_t index, ChildSlot value,
                               UpdateMode mode) {
  check(index < capacity(type) && !value.empty() && !value.frozen(),
        "ordinary slot insertion arguments");
  if (mode == UpdateMode::Locked) {
    auto held = co_await lock_header(io, owner, type);
    if (!held)
      co_return false;
    auto old = co_await io.cas(slot_address(owner, index), 0, value.raw, Purpose::Upper);
    co_await unlock_header(io, owner, *held);
    co_return old == 0;
  }
  auto h = InternalHeader::from_word(co_await header_word(io, owner));
  h.validate(type);
  if (!h.valid())
    co_return false;
  // CAS against raw zero rejects frozen-empty. A successful CAS is included
  // by any later freezer; do not roll it back after seeing invalid Header.
  co_return (co_await io.cas(slot_address(owner, index), 0, value.raw, Purpose::Upper)) == 0;
}
// Structural writer must already own this Header lock. Other structural
// writers also lock Header, including when replacing a child of this node.
inline task<std::vector<ChildSlot>> stable_children(Io &io, Address owner, InternalHeader held,
                                                    UpdateMode mode) {
  check(held.valid() && held.locked(), "stable snapshot needs owner lock");
  auto type = NodeType(held.node_type);
  held.validate(type);
  std::vector<ChildSlot> out(capacity(type));
  if (mode == UpdateMode::Locked) {
    co_await io.read(remote(owner) + 8, out.data(), uint32_t(out.size() * 8), Purpose::Upper);
    for (auto s : out)
      check(!s.frozen(), "frozen slot in Locked mode");
    co_return out;
  }
  for (size_t i = 0; i < out.size(); ++i) {
    auto a = slot_address(owner, i);
    auto word = co_await tree_group::read_word(io, a, Purpose::Upper);
    for (;;) {
      auto next = word | ChildSlot::Frozen;
      auto old = co_await io.cas(a, word, next, Purpose::Upper);
      if (old == word) {
        out[i] = {next};
        break;
      }
      word = old;
    }
  }
  co_return out;
}
// Called only after the parent Header lock and the old-node Header lock have
// both been acquired (parent first), and new objects are completely written.
inline task<> publish_internal(Io &io, Address parent, InternalHeader parent_held, size_t index,
                               ChildSlot expected, Address old, InternalHeader old_held,
                               ChildSlot fresh) {
  check(parent_held.valid() && parent_held.locked() && old_held.valid() && old_held.locked(),
        "publication requires both locks");
  check(index < capacity(NodeType(parent_held.node_type)) && !expected.empty() &&
            !expected.is_leaf() && expected.type() == NodeType(old_held.node_type) &&
            !fresh.empty() && !fresh.frozen() && expected.address() == old,
        "publication relation");
  check(expected.label() == fresh.label(), "publication label changed");
  auto at = slot_address(parent, index);
  check((co_await tree_group::read_word(io, at, Purpose::Upper)) == expected.raw,
        "parent relation changed before invalidation");
  auto invalid = old_held;
  invalid.flags &= uint8_t(~3);
  check((co_await io.cas(remote(old), old_held.word(), invalid.word(), Purpose::Upper)) ==
            old_held.word(),
        "old lock changed before publication");
  check((co_await io.cas(at, expected.raw, fresh.raw, Purpose::Upper)) == expected.raw,
        "parent slot changed under structural lock");
  co_await unlock_header(io, parent, parent_held);
}
} // namespace index_bench::art8
