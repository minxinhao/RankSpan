#pragma once
#include "range_entry_update.h"
#include "sibling_range.h"
#include <map>
#include <set>
namespace index_bench::range_entry {
namespace sr = tree_extent::sibling_range;
struct Owned {
  sr::Owner owner;
  ChildSlot leaf;
};
struct Image {
  art8::Address address;
  std::vector<uint8_t> wire;
};
struct Built {
  ChildSlot root;
  std::vector<Image> nodes;
};
using Alloc = std::function<art8::Address(size_t)>;
inline Built build(std::vector<Owned> leaves, std::string prefix, const Alloc &alloc,
                   bool entry_cas = false);
inline std::vector<Entry> forest(const std::vector<Owned> &leaves, const std::string &prefix,
                                 const Alloc &alloc, std::vector<Image> &images,
                                 bool entry_cas = false) {
  std::vector<Entry> result;
  std::map<uint16_t, std::vector<Owned>> below;
  for (auto &l : leaves) {
    art8::check(l.owner.prefix.starts_with(prefix), "frontier prefix");
    if (l.owner.prefix.size() == prefix.size()) {
      if (l.owner.exact)
        result.push_back({{0, 0}, l.leaf});
      else if (l.owner.whole) {
        result.push_back({{0, 0}, l.leaf});
        result.push_back({{1, 256}, l.leaf});
      } else
        result.push_back({{uint16_t(l.owner.lo + 1), l.owner.hi}, l.leaf});
    } else
      below[uint16_t(uint8_t(l.owner.prefix[prefix.size()])) + 1].push_back(l);
  }
  for (auto &[symbol, children] : below) {
    auto part = build(std::move(children), prefix + char(symbol - 1), alloc, entry_cas);
    result.push_back({{symbol, symbol}, part.root});
    images.insert(images.end(), std::make_move_iterator(part.nodes.begin()),
                  std::make_move_iterator(part.nodes.end()));
  }
  std::sort(result.begin(), result.end(),
            [](auto &a, auto &b) { return a.bounds.low < b.bounds.low; });
  for (size_t i = 1; i < result.size(); ++i)
    art8::check(result[i - 1].bounds.high < result[i].bounds.low, "frontier overlaps");
  return result;
}
inline Built build(std::vector<Owned> leaves, std::string prefix, const Alloc &alloc,
                   bool entry_cas) {
  art8::check(!leaves.empty(), "empty frontier");
  if (leaves.size() == 1 && leaves[0].owner.whole && leaves[0].owner.prefix == prefix)
    return {leaves[0].leaf, {}};
  Built out;
  Node n;
  if (entry_cas)
    n.h.kind = AppendWireKind;
  size_t common = 0;
  while (common < 6) {
    bool ok = true;
    int c = -1;
    for (auto &l : leaves) {
      if (l.owner.prefix.size() <= prefix.size() + common) {
        ok = false;
        break;
      }
      int x = uint8_t(l.owner.prefix[prefix.size() + common]);
      if (c < 0)
        c = x;
      else if (c != x) {
        ok = false;
        break;
      }
    }
    if (!ok)
      break;
    n.partial.push_back(uint8_t(c));
    ++common;
  }
  // Keep a branch byte for a sole whole-prefix owner, instead of emitting
  // duplicate EOS/byte ranges pointing to the same leaf after compression.
  if (leaves.size() == 1 && leaves[0].owner.whole &&
      prefix.size() + common == leaves[0].owner.prefix.size()) {
    art8::check(common > 0, "whole prefix progress");
    n.partial.pop_back();
    --common;
  }
  prefix.append(reinterpret_cast<const char *>(n.partial.data()), n.partial.size());
  n.entries = forest(leaves, prefix, alloc, out.nodes, entry_cas);
  size_t cap = minimum_capacity();
  while (cap < n.entries.size())
    cap *= 2;
  auto wire = n.encode(cap);
  auto a = alloc(wire.size());
  out.root = internal(a, cap, entry_cas);
  out.nodes.push_back({a, std::move(wire)});
  return out;
}
struct Location {
  ChildSlot node;
  size_t index = 0;
  ChildSlot leaf;
  std::string prefix;
  bool root_leaf = false;
  ChildSlot parent;
  size_t parent_index = 0;
  bool top = false;
  std::optional<Header> header{};
};
struct UpperStructure {
  uint64_t nodes = 0, slots = 0, capacity = 0, wire_bytes = 0, extent_refs = 0, unique_extents = 0;
  std::array<uint64_t, 8> nodes_by_capacity{}, used_by_capacity{};
};
struct PublicationHint {
  Location where{};
  ChildSlot current{};
  bool resolved = false, published = false, from_root = false;
};
class Topology {
  Io &io_;
  Alloc alloc_;
  r_addr root_;
  bool entry_cas_ = slot_cas_policy();
  task<> write_images(const std::vector<Image> &images) {
    for (auto &x : images)
      co_await io_.write(art8::remote(x.address), x.wire.data(), x.wire.size(), Purpose::Upper);
  }
  task<> lock_root() {
    io_.publish_count(PC::HeaderCasTry);
    io_.publish_count(PC::LockCas);
    if ((co_await io_.cas(root_, 1, 3, Purpose::Upper)) == 1) {
      io_.publish_count(PC::HeaderCasSuccess);
      co_return;
    }
    io_.publish_count(PC::LockCasFail);
    for (size_t i = 0; i < 100000; ++i) {
      io_.publish_count(PC::LockReads);
      auto w = co_await tree_group::read_word(io_, root_, Purpose::Upper);
      art8::check(w == 1 || w == 3, "root word");
      if (w == 1) {
        io_.publish_count(PC::LockCas);
        if ((co_await io_.cas(root_, 1, 3, Purpose::Upper)) == 1)
          co_return;
        io_.publish_count(PC::LockCasFail);
      } else
        io_.publish_count(PC::LockBusy);
      co_await io_.pause();
    }
    throw std::runtime_error("range root lock");
  }
  task<> unlock_root() {
    art8::check((co_await io_.cas(root_, 3, 1, Purpose::Upper)) == 3, "root unlock");
  }
  task<bool> swap_root(ChildSlot expected, ChildSlot fresh) {
    if (entry_cas_ && expected.is_leaf()) {
      io_.publish_count(PC::SlotCas);
      io_.publish_count(PC::SlotOnlyPublish);
      bool ok =
          (co_await io_.cas(root_ + 8, expected.raw, fresh.raw, Purpose::Upper)) == expected.raw;
      if (!ok) {
        io_.publish_count(PC::SlotCasFail);
        io_.publish_count(PC::SlotOnlyFailed);
      }
      co_return ok;
    }
    co_await lock_root();
    io_.publish_count(PC::SlotCas);
    bool ok =
        (co_await io_.cas(root_ + 8, expected.raw, fresh.raw, Purpose::Upper)) == expected.raw;
    if (!ok)
      io_.publish_count(PC::SlotCasFail);
    co_await unlock_root();
    co_return ok;
  }
  using Edit = std::function<task<bool>(Node &)>;
  task<bool> mutate(Location where, Edit edit, PublicationHint *out = nullptr) {
    std::optional<Header> ph;
    if (where.top)
      co_await lock_root();
    else {
      ph = co_await lock(io_, where.parent);
      if (!ph)
        co_return false;
    }
    auto incoming = where.top ? root_ + 8 : token_address(where.parent, where.parent_index);
    auto release = [&]() -> task<> {
      if (where.top)
        co_await unlock_root();
      else
        co_await unlock(io_, where.parent, *ph);
    };
    io_.publish_count(PC::IncomingReads);
    if ((co_await tree_group::read_word(io_, incoming, Purpose::Upper)) != where.node.raw) {
      io_.publish_count(PC::IncomingMismatch);
      co_await release();
      co_return false;
    }
    auto held = co_await lock(io_, where.node, where.header);
    if (!held) {
      co_await release();
      co_return false;
    }
    io_.publish_count(PC::MutationReads);
    std::vector<uint8_t> wire(bytes(token_capacity(where.node)));
    co_await io_.read(art8::remote(where.node.address()), wire.data(), wire.size(), Purpose::Upper);
    co_await freeze_mutable_slots(io_, where.node, wire, *held);
    auto free = *held;
    free.flags &= uint8_t(~2);
    std::memcpy(wire.data(), &free, 8);
    auto n = Node::decode(wire);
    if (!(co_await edit(n))) {
      co_await thaw_mutable_slots(io_, where.node, wire, *held);
      co_await unlock(io_, where.node, *held);
      co_await release();
      co_return false;
    }
    size_t cap = minimum_capacity();
    while (cap < n.entries.size())
      cap *= 2;
    wire = n.encode(cap);
    auto addr = alloc_(wire.size());
    auto fresh = range_entry::with_label(internal(addr, cap, slot_cas_token(where.node)),
                                         where.node.label());
    co_await io_.write(art8::remote(addr), wire.data(), wire.size(), Purpose::Upper);
    auto dead = *held;
    dead.flags = 0;
    auto hw = std::bit_cast<uint64_t>(*held);
    art8::check((co_await io_.cas(art8::remote(where.node.address()), hw,
                                  std::bit_cast<uint64_t>(dead), Purpose::Upper)) == hw,
                "invalidate node");
    art8::check((co_await io_.cas(incoming, where.node.raw, fresh.raw, Purpose::Upper)) ==
                    where.node.raw,
                "node publication");
    ++io_.stats.upper_retired_nodes;
    io_.stats.upper_retired_bytes += bytes(token_capacity(where.node));
    if (cap > token_capacity(where.node)) {
      auto from = std::countr_zero(token_capacity(where.node)) - 2, to = std::countr_zero(cap) - 2;
      ++io_.stats.upper_growth[from * 8 + to];
    }
    if (out) {
      out->current = fresh;
      out->published = true;
    }
    co_await release();
    co_return true;
  }
  // V3 appends fresh physical slots. Existing unrelated ordinals never move.
  // Header revision is the multi-output commit; wrap forces fresh-address COW.
  task<std::optional<bool>> local_split(Location where, ChildSlot expected,
                                        const std::vector<Owned> &fresh, PublicationHint *out) {
    io_.publish_count(PC::LocalAttempts);
    auto held = co_await lock(io_, where.node, where.header);
    if (!held)
      co_return false;
    auto release = [&]() -> task<> { co_await unlock(io_, where.node, *held); };
    if (held->kind != AppendWireKind) {
      io_.publish_count(PC::LocalLegacy);
      co_await release();
      co_return std::nullopt;
    }
    if (held->reserved == 255) {
      io_.publish_count(PC::LocalRevision);
      co_await release();
      co_return std::nullopt;
    }
    std::vector<uint8_t> wire(bytes(held->capacity));
    io_.publish_count(PC::MutationReads);
    co_await io_.read(art8::remote(where.node.address()), wire.data(), wire.size(), Purpose::Upper);
    auto free = *held;
    free.flags &= uint8_t(~2);
    std::memcpy(wire.data(), &free, 8);
    auto n = Node::decode(wire);
    auto logical = n.logical_slot(where.index);
    if (!logical || n.entries[*logical].token.raw != expected.raw) {
      io_.publish_count(PC::LocalRetry);
      co_await release();
      co_return false;
    }
    const auto prefix = where.prefix + std::string(reinterpret_cast<const char *>(n.partial.data()),
                                                   n.partial.size());
    size_t width = 0;
    std::array<bool, 257> below{};
    bool compatible = true;
    for (auto &f : fresh) {
      if (!f.owner.prefix.starts_with(prefix)) {
        compatible = false;
        break;
      }
      if (f.owner.prefix.size() == prefix.size())
        width += f.owner.whole ? 2 : 1;
      else
        below[uint8_t(f.owner.prefix[prefix.size()]) + 1] = true;
    }
    for (auto x : below)
      width += x;
    if (!compatible || !width) {
      io_.publish_count(PC::LocalReorg);
      co_await release();
      co_return std::nullopt;
    }
    const size_t count = n.entries.size() + width - 1;
    if (count > held->capacity) {
      io_.publish_count(PC::LocalFull);
      co_await release();
      co_return std::nullopt;
    }
    std::vector<Image> images;
    auto parts = forest(fresh, prefix, alloc_, images, entry_cas_);
    art8::check(parts.size() == width, "local frontier width");
    auto domain = n.entries[*logical].bounds;
    art8::check(parts.front().bounds.low >= domain.low && parts.back().bounds.high <= domain.high,
                "local split owner bounds");
    co_await write_images(images);
    io_.publish_count(PC::FreezeCAS);
    auto got = co_await io_.cas(token_address(where.node, where.index), expected.raw,
                                expected.raw | ChildSlot::Frozen, Purpose::Upper);
    if (got != expected.raw) {
      io_.publish_count(PC::FreezeCASFailed);
      io_.publish_count(PC::LocalRetry);
      co_await release();
      co_return false;
    }
    io_.publish_count(PC::LocalFrozen);
    io_.publish_count(PC::FreezeSlots);
    std::vector<uint64_t> words(width), observed(width);
    std::vector<uint8_t> highs(width);
    for (size_t i = 0; i < width; ++i) {
      auto &e = parts[i];
      words[i] = range_entry::with_label(e.token, e.bounds.low ? uint8_t(e.bounds.low - 1) : 0).raw;
      highs[i] = e.bounds.low ? uint8_t(e.bounds.high - 1) : 0;
    }
    // Bound bytes are hidden by Header lock. Publish pointers with aligned CAS,
    // never clear Frozen by a multi-word WRITE that could race a late old CAS.
    std::vector<tree_group::WriteRequest> bounds_writes;
    if (highs[0] != (domain.low ? uint8_t(domain.high - 1) : 0))
      bounds_writes.push_back(
          {art8::remote(where.node.address()) + 16 + 8 * held->capacity + where.index, &highs[0], 1,
           Purpose::Upper});
    if (width > 1)
      bounds_writes.push_back(
          {art8::remote(where.node.address()) + 16 + 8 * held->capacity + held->count,
           highs.data() + 1, uint32_t(width - 1), Purpose::Upper});
    if (!bounds_writes.empty()) {
      io_.publish_count(PC::LocalWrites, bounds_writes.size());
      for (auto &r : bounds_writes)
        io_.publish_count(PC::LocalWriteBytes, r.bytes);
      co_await io_.write_batch(std::move(bounds_writes));
    }
    std::vector<tree_group::CasRequest> installs;
    installs.reserve(width);
    for (size_t i = 0; i < width; ++i)
      installs.push_back({token_address(where.node, i ? held->count + i - 1 : where.index),
                          i ? 0 : expected.raw | ChildSlot::Frozen, words[i], &observed[i],
                          Purpose::Upper});
    io_.publish_count(PC::LocalInstallCAS, width);
    io_.publish_count(PC::SlotCas, width);
    co_await io_.cas_batch(std::move(installs));
    for (size_t i = 0; i < width; ++i)
      art8::check(observed[i] == (i ? 0 : expected.raw | ChildSlot::Frozen),
                  "local slot install ownership");
    auto committed = *held;
    committed.flags = uint8_t(
        1 |
        (((held->flags & HasEOS) && *logical != 0) || parts.front().bounds.low == 0 ? HasEOS : 0));
    committed.count = count;
    committed.reserved = held->reserved + 1;
    art8::check(
        (co_await io_.cas(art8::remote(where.node.address()), std::bit_cast<uint64_t>(*held),
                          std::bit_cast<uint64_t>(committed), Purpose::Upper)) ==
            std::bit_cast<uint64_t>(*held),
        "local Header commit ownership");
    io_.publish_count(PC::LocalSuccess);
    if (out) {
      out->current = where.node;
      out->published = true;
    }
    co_return true;
  }

public:
  Topology(Io &io, r_addr root, Alloc a) : io_(io), alloc_(std::move(a)), root_(root) {}
  static task<> initialize(Io &io, r_addr root, ChildSlot leaf) {
    uint64_t words[]{1, leaf.raw};
    co_await io.write(root, words, 16, Purpose::Upper);
  }
  r_addr root_address() const { return root_; }
  task<UpperStructure> structure_stats() {
    UpperStructure stats;
    std::set<uint64_t> visited, leaves;
    std::vector<ChildSlot> todo{co_await root_entry()};
    while (!todo.empty()) {
      auto token = todo.back();
      todo.pop_back();
      if (token.is_leaf()) {
        ++stats.extent_refs;
        leaves.insert(tree_group::addr_raw(art8::remote(token.address())));
        continue;
      }
      auto key = tree_group::addr_raw(art8::remote(token.address()));
      if (!visited.insert(key).second)
        continue;
      auto node = co_await range_entry::read_node(io_, token);
      auto cap = token_capacity(token);
      auto bin = std::countr_zero(cap) - 2;
      ++stats.nodes;
      stats.slots += node.entries.size();
      stats.capacity += cap;
      stats.wire_bytes += bytes(cap);
      ++stats.nodes_by_capacity[bin];
      stats.used_by_capacity[bin] += node.entries.size();
      for (auto &e : node.entries)
        todo.push_back(e.token);
    }
    stats.unique_extents = leaves.size();
    co_return stats;
  }

  task<ChildSlot> root_entry() {
    uint64_t w[2]{};
    io_.publish_count(PC::RootReads);
    co_await io_.read(root_, w, 16, Purpose::Upper);
    if (w[0] != 1) {
      io_.publish_count(PC::RootBusy);
      throw RetryNode{};
    }
    co_return ChildSlot{w[1]};
  }
  task<std::optional<Route>> locate(std::string key, bool scan, Cursor *cursor = nullptr,
                                    Trace *trace = nullptr) {
    auto e = co_await root_entry();
    if (cursor)
      cursor->clear();
    if (trace && trace->capture) {
      trace->capture->root_address = root_;
      trace->capture->root_entry = e;
    }
    if (trace && trace->slot_hints)
      trace->hints.push_back({{}, 0, e, "", false, true});
    if (e.is_leaf())
      co_return Route{{}, 0, e, "", {}};
    co_return co_await range_entry::route(io_, e, std::move(key), scan, cursor, trace);
  }
  task<Location> location(std::string key) {
    io_.publish_count(PC::Locations);
    auto e = co_await root_entry();
    if (e.is_leaf())
      co_return Location{{}, 0, e, "", true, {}, 0, true};
    ChildSlot parent{};
    size_t index = 0;
    bool top = true;
    std::string prefix;
    for (size_t depth = 0; depth < 65536; ++depth) {
      auto n = co_await range_entry::read_node(io_, e);
      auto before = prefix;
      prefix.append(reinterpret_cast<const char *>(n.partial.data()), n.partial.size());
      if (!key.starts_with(prefix))
        co_return Location{e, SIZE_MAX, {}, std::move(before), false, parent, index, top};
      uint16_t symbol = key.size() == prefix.size() ? 0 : uint16_t(uint8_t(key[prefix.size()])) + 1;
      auto i = n.lookup(symbol);
      if (!i)
        co_return Location{e, SIZE_MAX, {}, std::move(before), false, parent, index, top};
      auto child = n.entries[*i];
      if (child.token.is_leaf())
        co_return Location{e,     child.ordinal, child.token, std::move(before), false, parent,
                           index, top,           n.h};
      parent = e;
      index = child.ordinal;
      e = child.token;
      top = false;
      prefix += char(child.bounds.low - 1);
    }
    throw std::runtime_error("range depth bound");
  }
  task<bool> replace(std::string key, ChildSlot expected, std::vector<Owned> fresh,
                     PublicationHint *out = nullptr) {
    auto at = co_await location(std::move(key));
    if (out)
      out->from_root = true;
    co_return co_await replace_at(std::move(at), expected, std::move(fresh), out);
  }
  task<bool> replace_at(Location at, ChildSlot expected, std::vector<Owned> fresh,
                        PublicationHint *out = nullptr) {
    if (out) {
      out->where = at;
      out->current = at.root_leaf ? at.leaf : at.node;
      out->resolved = true;
      out->published = false;
    }
    if (at.leaf.raw != expected.raw)
      co_return false;
    if (at.root_leaf) {
      auto b = build(std::move(fresh), "", alloc_, entry_cas_);
      co_await write_images(b.nodes);
      bool ok = co_await swap_root(expected, b.root);
      if (ok && out) {
        out->current = b.root;
        out->published = true;
      }
      co_return ok;
    }
    if (entry_cas_) {
      auto local = co_await local_split(at, expected, fresh, out);
      if (local)
        co_return *local;
    }
    co_return co_await mutate(
        at,
        [&, fresh = std::move(fresh)](Node &n) -> task<bool> {
          auto logical = n.logical_slot(at.index);
          if (!logical || n.entries[*logical].token.raw != expected.raw)
            co_return false;
          auto index = *logical;
          auto prefix = at.prefix + std::string(reinterpret_cast<const char *>(n.partial.data()),
                                                n.partial.size());
          std::vector<Image> images;
          auto entries = forest(fresh, prefix, alloc_, images, entry_cas_);
          auto old = n.entries[index].bounds;
          if (entries.empty() || entries.front().bounds.low < old.low ||
              entries.back().bounds.high > old.high)
            throw std::runtime_error("split bounds");
          co_await write_images(images);
          n.entries.erase(n.entries.begin() + index);
          n.entries.insert(n.entries.begin() + index, entries.begin(), entries.end());
          co_return true;
        },
        out);
  }
  // Reuse an already proved route only for unchanged owner bounds. The node
  // address has immutable slot ordinals/ranges and is never recycled; its lock
  // rejects retired COW nodes. CAS still proves the exact expected leaf token.
  // Structural edits retain mutate's incoming-owner lock, incoming token check,
  // target lock, latest node read and expected-leaf test even with a saved Location.
  task<bool> replace_same_at(ChildSlot node, size_t index, ChildSlot expected, ChildSlot fresh,
                             std::optional<Header> proved = {}) {
    if (node.empty())
      co_return co_await swap_root(expected, fresh);
    co_return co_await range_entry::replace_leaf(io_, node, index, expected, fresh, proved);
  }
  task<bool> replace_same(std::string key, ChildSlot expected, ChildSlot fresh) {
    auto at = co_await location(std::move(key));
    if (at.leaf.raw != expected.raw)
      co_return false;
    if (at.root_leaf)
      co_return co_await swap_root(expected, fresh);
    co_return co_await range_entry::replace_leaf(io_, at.node, at.index, expected, fresh);
  }
  task<> ensure(std::string key, std::function<task<ChildSlot>(sr::Owner)> prepare) {
    for (size_t retry = 0; retry < 100000; ++retry) {
      try {
        auto at = co_await location(key);
        if (!at.leaf.empty())
          co_return;
        bool ok = co_await mutate(at, [&, key](Node &n) -> task<bool> {
          std::string partial(reinterpret_cast<const char *>(n.partial.data()), n.partial.size());
          size_t common = 0;
          while (common < partial.size() && at.prefix.size() + common < key.size() &&
                 partial[common] == key[at.prefix.size() + common])
            ++common;
          auto shared = at.prefix + partial.substr(0, common);
          uint16_t sym =
              key.size() == shared.size() ? 0 : uint16_t(uint8_t(key[shared.size()])) + 1;
          sr::Owner owner{sym ? shared + char(sym - 1) : shared, 0, 256, sym == 0, sym != 0};
          if (common == partial.size()) {
            if (n.lookup(sym))
              co_return false;
            auto leaf = co_await prepare(owner);
            co_return insert_gap(n, {{sym, sym}, leaf});
          }
          auto leaf = co_await prepare(owner);
          auto oldsym = uint16_t(uint8_t(partial[common])) + 1;
          Node tail = n;
          tail.partial.assign(n.partial.begin() + common + 1, n.partial.end());
          size_t cap = minimum_capacity();
          while (cap < tail.entries.size())
            cap *= 2;
          auto wire = tail.encode(cap);
          auto addr = alloc_(wire.size());
          co_await io_.write(art8::remote(addr), wire.data(), wire.size(), Purpose::Upper);
          n.partial.assign(partial.begin(), partial.begin() + common);
          n.entries = {
              {{uint16_t(oldsym), uint16_t(oldsym)}, internal(addr, cap, slot_cas_token(at.node))},
              {{sym, sym}, leaf}};
          std::sort(n.entries.begin(), n.entries.end(),
                    [](auto &a, auto &b) { return a.bounds.low < b.bounds.low; });
          co_return true;
        });
        if (ok)
          co_return;
      } catch (RetryNode &) {
      }
      co_await io_.pause();
    }
    throw std::runtime_error("range ensure retry bound");
  }
};
} // namespace index_bench::range_entry
