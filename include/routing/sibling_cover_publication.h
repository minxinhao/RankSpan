#pragma once
#include "sibling_range.h"
#include <map>
namespace index_bench::art8 {
// COW only the union of paths to all aliases derived from the old Owner.
// Unrelated child subtrees keep their addresses. Caller owns sealed/drained
// old Extent and the fresh-leaf BUILDING -> OPEN lifecycle.
inline task<bool> replace_alias_cover(Io &io, Address parent, NodeType parent_type,
                                      size_t parent_index, ChildSlot expected, std::string before,
                                      const tree_extent::sibling_range::Owner &owner,
                                      ChildSlot old_leaf,
                                      const std::map<std::string, ChildSlot> &replacement,
                                      UpdateMode mode,
                                      const std::function<Address(size_t)> &allocate) {
  check(!expected.empty() && !expected.is_leaf() && old_leaf.is_leaf(), "cover args");
  auto all = tree_extent::sibling_range::aliases(owner, old_leaf);
  check(all.size() == replacement.size(), "incomplete replacement key set");
  for (auto &a : all)
    check(replacement.count(a.encoded_path) && !replacement.at(a.encoded_path).frozen(),
          "missing replacement alias");
  ++io.stats.art8.range_cover_calls;
  auto hp = co_await lock_header(io, parent, parent_type);
  if (!hp) {
    ++io.stats.art8.range_cover_parent_busy;
    co_return false;
  }
  if ((co_await tree_group::read_word(io, slot_address(parent, parent_index), Purpose::Upper)) !=
      expected.raw) {
    ++io.stats.art8.range_cover_stale;
    co_await unlock_header(io, parent, *hp);
    co_return false;
  }
  struct Plan {
    ChildSlot entry;
    InternalHeader held;
    std::vector<ChildSlot> old;
    std::map<size_t, ChildSlot> replace;
    std::map<size_t, size_t> child_plan;
    Address fresh{};
  };
  std::vector<Plan> plans;
  size_t found = 0;
  auto needed = [&](const std::string &p) {
    for (auto &a : all)
      if (a.encoded_path.starts_with(p))
        return true;
    return false;
  };
  std::function<task<bool>(ChildSlot, std::string)> discover = [&](ChildSlot e,
                                                                   std::string path) -> task<bool> {
    auto h = co_await lock_header(io, e.address(), e.type());
    if (!h) {
      ++io.stats.art8.range_cover_descendant_busy;
      co_return false;
    }
    size_t n = plans.size();
    plans.push_back({e, *h, std::vector<ChildSlot>(capacity(e.type()))});
    co_await io.read(remote(e.address()) + 8, plans[n].old.data(), plans[n].old.size() * 8,
                     Purpose::Upper);
    path.append(reinterpret_cast<const char *>(h->partial), h->partial_length());
    for (size_t i = 0; i < plans[n].old.size(); ++i) {
      auto c = plans[n].old[i];
      if (c.empty())
        continue;
      if (c.frozen())
        co_return false;
      auto p = path + char(c.label());
      if (!needed(p))
        continue;
      if (c.is_leaf()) {
        auto it = replacement.find(p);
        if (it == replacement.end() || c.address() != old_leaf.address())
          co_return false;
        plans[n].replace[i] = it->second.empty() ? ChildSlot{} : with_label(it->second, c.label());
        ++found;
      } else {
        if (replacement.count(p))
          co_return false;
        size_t child = plans.size();
        if (!(co_await discover(c, std::move(p))))
          co_return false;
        plans[n].child_plan[i] = child;
      }
    }
    co_return true;
  };
  bool ok = co_await discover(expected, std::move(before));
  if (!ok || found != all.size()) {
    if (ok)
      ++io.stats.art8.range_cover_alias_mismatch;
    for (size_t i = plans.size(); i-- > 0;)
      co_await unlock_header(io, plans[i].entry.address(), plans[i].held);
    co_await unlock_header(io, parent, *hp);
    co_return false;
  }
  // Reserve all fresh storage before freezing. Allocation exceptions are fatal
  // at this prototype stage; crash recovery/reclamation is not claimed.
  for (auto &n : plans)
    n.fresh = allocate(node_bytes(n.entry.type()));
  for (size_t i = plans.size(); i-- > 0;) {
    auto &n = plans[i];
    auto slots = co_await stable_children(io, n.entry.address(), n.held, mode);
    for (auto &c : slots)
      c = c.thaw();
    for (auto &[slot, value] : n.replace) {
      check(slots[slot].address() == old_leaf.address(), "alias changed under structural lock");
      slots[slot] = value;
    }
    for (auto &[slot, child] : n.child_plan)
      slots[slot] =
          ChildSlot::internal(plans[child].fresh, plans[child].entry.type(), slots[slot].label());
    auto h = n.held;
    h.flags = uint8_t((h.flags | 1) & ~2);
    std::vector<uint8_t> wire(node_bytes(n.entry.type()), 0);
    std::memcpy(wire.data(), &h, 8);
    std::memcpy(wire.data() + 8, slots.data(), slots.size() * 8);
    co_await io.write(remote(n.fresh), wire.data(), wire.size(), Purpose::Upper);
  }
  // Retire affected descendants before publishing the one covering entry.
  for (size_t i = plans.size(); i-- > 1;) {
    auto &n = plans[i];
    auto invalid = n.held;
    invalid.flags &= uint8_t(~3);
    check((co_await io.cas(remote(n.entry.address()), n.held.word(), invalid.word(),
                           Purpose::Upper)) == n.held.word(),
          "cover lock changed");
  }
  auto fresh = ChildSlot::internal(plans[0].fresh, expected.type(), expected.label());
  co_await publish_internal(io, parent, *hp, parent_index, expected, expected.address(),
                            plans[0].held, fresh);
  ++io.stats.art8.range_cover_success;
  co_return true;
}
} // namespace index_bench::art8
