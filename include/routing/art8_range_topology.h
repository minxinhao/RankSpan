#pragma once
#include "art8_build.h"
#include "art8_route.h"
namespace index_bench::art8 {
class RangeTopology {
  Address root_{};
  UpdateMode mode_;
  DirectCache *cache_ = nullptr;
  WitnessReader witness_;
  static Address allocate(tree_group::SourceArena &arena, size_t n) {
    return local(arena.allocate(n, 8, tree_group::AllocationKind::UpperPage));
  }
  static task<ChildSlot> write_node(Io &io, tree_group::SourceArena &arena, InternalHeader h,
                                    const std::vector<ChildSlot> &children) {
    auto t = NodeType(h.node_type);
    h.validate(t);
    check(children.size() <= capacity(t), "node image capacity");
    h.flags = uint8_t((h.flags | 1) & ~2);
    std::vector<uint8_t> b(node_bytes(t), 0);
    std::memcpy(b.data(), &h, 8);
    for (size_t i = 0; i < children.size(); ++i) {
      auto c = children[i].thaw();
      std::memcpy(b.data() + 8 + i * 8, &c.raw, 8);
    }
    auto a = allocate(arena, b.size());
    co_await io.write(remote(a), b.data(), b.size(), Purpose::Upper);
    co_return ChildSlot::internal(a, t, 0);
  }
  static task<ChildSlot> write_frontier(Io &io, tree_group::SourceArena &arena,
                                        std::vector<BuildLeaf> v, size_t depth) {
    auto b = build_frontier(std::move(v), depth, [&](size_t n) { return allocate(arena, n); });
    for (auto &n : b.nodes)
      co_await io.write(remote(n.address), n.wire.data(), n.wire.size(), Purpose::Upper);
    co_return b.root;
  }
  struct Gap {
    Address parent;
    NodeType parent_type;
    size_t index;
    ChildSlot entry;
    ReadNode node;
    std::string before;
    size_t common;
  };
  task<Gap> gap(Io &io, std::string_view q) {
    auto root = co_await read_node(io, ChildSlot::internal(root_, NodeType::Internal4, 0));
    Address parent = root_;
    NodeType pt = NodeType::Internal4;
    size_t index = 0;
    auto entry = root.children[0];
    std::string path;
    for (;;) {
      if (entry.empty() || entry.is_leaf())
        throw RetryRoute{};
      auto n = co_await read_node(io, entry);
      size_t common = 0;
      while (common < n.header.partial_length() && path.size() + common < q.size() &&
             n.header.partial[common] == uint8_t(q[path.size() + common]))
        ++common;
      if (common != n.header.partial_length())
        co_return Gap{parent, pt, index, entry, std::move(n), path, common};
      auto prefix = path;
      prefix.append(reinterpret_cast<const char *>(n.header.partial), common);
      check(prefix.size() < q.size(), "query lacks EOS");
      size_t child = n.children.size();
      for (size_t i = 0; i < n.children.size(); ++i) {
        if (n.children[i].frozen())
          throw RetryRoute{};
        if (!n.children[i].empty() && n.children[i].label() == uint8_t(q[prefix.size()])) {
          child = i;
          break;
        }
      }
      if (child == n.children.size())
        co_return Gap{parent, pt, index, entry, std::move(n), path, common};
      parent = entry.address();
      pt = entry.type();
      index = child;
      entry = n.children[child];
      path = prefix + char(entry.label());
    }
  }
  static std::string complete_prefix(std::string_view q, size_t end) {
    check(end <= q.size(), "prefix bound");
    size_t i = 0;
    while (i < end) {
      auto c = uint8_t(q[i++]);
      if (c == 1) {
        check(i < q.size(), "escape bound");
        ++i;
      } else if (c == 0)
        break;
    }
    return std::string(q.substr(0, i));
  }

public:
  explicit RangeTopology(UpdateMode m) : mode_(m) {}
  void cache(DirectCache *p) { cache_ = p; }
  void witness(WitnessReader w) { witness_ = std::move(w); }
  Address root() const { return root_; }
  void attach(Address a) { root_ = a; }
  task<> initialize(Io &io, tree_group::SourceArena &arena, ChildSlot seed) {
    check(seed.is_leaf() && !seed.frozen(), "root seed");
    auto r = co_await write_node(io, arena, InternalHeader::make(NodeType::Internal4, {}),
                                 {with_label(seed, 0)});
    root_ = r.address();
  }
  task<std::optional<LeafRoute>> locate(Io &io, std::string_view key, bool scan = false,
                                        bool defer_leaf = false, bool bypass_cache = false,
                                        ScanCursor *cursor = nullptr) {
    auto t = io.perf.Start(dmindex::perf::Metric::Navigation);
    try {
      auto out =
          co_await route(io, root_, key, scan, cache_, witness_, defer_leaf, bypass_cache, cursor);
      io.perf.Stop(t);
      co_return out;
    } catch (...) {
      t.Failed();
      io.perf.Stop(t);
      throw;
    }
  }
  // The caller seals/drains the old Base/Delta leaf before invoking replace.
  task<bool> replace_leaf(Io &io, tree_group::SourceArena &arena, std::string_view old_key,
                          ChildSlot old_leaf, std::vector<BuildLeaf> frontier) {
    auto timing = io.perf.Start(dmindex::perf::Metric::UpperLeafPublish);
    try {
      for (size_t attempt = 0; attempt < 100000; ++attempt) {
        auto r = co_await route(io, root_, old_key, false);
        if (!r || r->leaf.address() != old_leaf.address()) {
          io.perf.Stop(timing);
          co_return false;
        }
        auto held = co_await lock_header(io, r->parent, r->parent_type);
        if (!held) {
          co_await io.pause();
          continue;
        }
        auto at = slot_address(r->parent, r->slot_index);
        auto current = co_await tree_group::read_word(io, at, Purpose::Upper);
        if (current != r->leaf.raw) {
          co_await unlock_header(io, r->parent, *held);
          continue;
        }
        auto fresh = co_await write_frontier(io, arena, frontier, r->encoded_path.size());
        fresh = with_label(fresh, r->leaf.label());
        check((co_await io.cas(at, current, fresh.raw, Purpose::Upper)) == current,
              "leaf replacement under parent lock");
        co_await unlock_header(io, r->parent, *held);
        io.perf.Stop(timing);
        ++io.stats.art8.leaf_publications;
        co_return true;
      }
      throw std::runtime_error("leaf replace retry bound");
    } catch (...) {
      if (timing) {
        timing.Failed();
        io.perf.Stop(timing);
      }
      throw;
    }
  }
  // A fresh empty Base/Delta leaf is supplied by the existing FAA client.
  task<LeafRoute> ensure(Io &io, tree_group::SourceArena &arena, std::string_view key,
                         std::function<task<ChildSlot>(Domain)> prepare) {
    auto q = encode_key(key);
    for (size_t attempt = 0; attempt < 100000; ++attempt) {
      auto found = co_await locate(io, key);
      if (found)
        co_return *found;
      std::optional<Gap> g;
      try {
        g = co_await gap(io, q);
      } catch (const RetryRoute &) {
      }
      if (!g) {
        co_await io.pause();
        continue;
      }
      auto &x = *g;
      auto consumed = x.before.size() + x.common;
      auto path = complete_prefix(q, consumed + 1);
      auto leaf = co_await prepare(decode_domain(path));
      auto fresh_part = co_await write_frontier(io, arena, {{path, leaf}}, consumed + 1);
      fresh_part = with_label(fresh_part, uint8_t(q[consumed]));
      if (x.common == x.node.header.partial_length()) {
        size_t empty = x.node.children.size();
        for (size_t i = 0; i < x.node.children.size(); ++i)
          if (x.node.children[i].empty() && !x.node.children[i].frozen()) {
            empty = i;
            break;
          }
        if (empty < x.node.children.size()) {
          if (co_await insert_empty(io, x.entry.address(), x.entry.type(), empty, fresh_part,
                                    mode_)) {
            auto result = co_await locate(io, key);
            if (result)
              co_return *result;
          }
          continue;
        }
      }
      const bool split = x.common < x.node.header.partial_length();
      auto timing = io.perf.Start(split ? dmindex::perf::Metric::UpperSplit
                                        : dmindex::perf::Metric::UpperGrow);
      try {
        auto parent = co_await lock_header(io, x.parent, x.parent_type);
        if (!parent) {
          io.perf.Stop(timing);
          continue;
        }
        auto at = slot_address(x.parent, x.index);
        if ((co_await tree_group::read_word(io, at, Purpose::Upper)) != x.entry.raw) {
          co_await unlock_header(io, x.parent, *parent);
          io.perf.Stop(timing);
          continue;
        }
        auto old = co_await lock_header(io, x.entry.address(), x.entry.type());
        if (!old) {
          co_await unlock_header(io, x.parent, *parent);
          io.perf.Stop(timing);
          continue;
        }
        auto children = co_await stable_children(io, x.entry.address(), *old, mode_);
        for (auto &s : children)
          s = s.thaw();
        ChildSlot replacement;
        if (x.common < old->partial_length()) {
          auto clone = *old;
          auto label = clone.partial[x.common];
          auto left = clone.partial_length() - x.common - 1;
          for (size_t i = 0; i < left; ++i)
            clone.partial[i] = old->partial[x.common + 1 + i];
          clone.flags = uint8_t(1 | (left << 2));
          auto oldchild = co_await write_node(io, arena, clone, children);
          auto branch =
              InternalHeader::make(NodeType::Internal4, std::span(old->partial, x.common));
          replacement =
              co_await write_node(io, arena, branch, {with_label(oldchild, label), fresh_part});
        } else {
          // A full node has no concurrent ordinary insertion. An observed duplicate
          // here would violate the monotonic empty-slot protocol, so do not hide it.
          for (auto c : children)
            check(c.empty() || c.label() != fresh_part.label(), "grow duplicate label");
          check(x.entry.type() != NodeType::Internal256, "full alphabet has no missing label");
          auto h = *old;
          h.node_type++;
          children.push_back(fresh_part);
          replacement = co_await write_node(io, arena, h, children);
        }
        replacement = with_label(replacement, x.entry.label());
        co_await publish_internal(io, x.parent, *parent, x.index, x.entry, x.entry.address(), *old,
                                  replacement);
        io.perf.Stop(timing);
        if (split)
          ++io.stats.art8.splits;
        else
          ++io.stats.art8.grows;
      } catch (...) {
        if (timing) {
          timing.Failed();
          io.perf.Stop(timing);
        }
        throw;
      }
    }
    throw std::runtime_error("ensure retry bound");
  }
};
} // namespace index_bench::art8
