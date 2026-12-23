#pragma once
#include "art8_update.h"
#include "art8_direct.h"
#include <algorithm>
#include <string>
#include <functional>
#include <cstdlib>
#include <cstring>
namespace index_bench::art8 {
inline std::string encode_key(std::string_view key) {
  std::string out;
  for (unsigned char c : key) {
    if (c <= 1) {
      out += char(1);
      out += char(c + 1);
    } else
      out += char(c);
  }
  out += char(0);
  return out;
}
struct Domain {
  std::string prefix;
  bool exact = false;
};
inline Domain decode_domain(std::string_view path) {
  Domain out;
  for (size_t i = 0; i < path.size(); ++i) {
    auto c = uint8_t(path[i]);
    if (c == 0) {
      check(i + 1 == path.size(), "EOS inside domain");
      out.exact = true;
      return out;
    }
    if (c == 1) {
      check(++i < path.size() && (uint8_t(path[i]) == 1 || uint8_t(path[i]) == 2),
            "incomplete escaped domain");
      out.prefix += char(uint8_t(path[i]) - 1);
    } else
      out.prefix += char(c);
  }
  return out;
}
struct ReadNode {
  InternalHeader header;
  std::vector<ChildSlot> children;
};
inline uint64_t prefix_tag(std::string_view p) {
  uint64_t h = 14695981039346656037ULL;
  for (unsigned char c : p)
    h = (h ^ c) * 1099511628211ULL;
  return h;
}
struct HintProof {
  std::string path;
  uint64_t slot;
  ChildSlot value;
  NodeType owner_type;
  uint8_t owner_index;
};
struct RouteStep {
  Address owner;
  NodeType type;
  uint64_t header;
};
struct LeafRoute {
  Domain domain;
  std::string encoded_path;
  ChildSlot leaf;
  Address parent;
  NodeType parent_type;
  size_t slot_index = 0;
  uint64_t remote_slot = 0;
  bool ownership_pending = false;
  bool internal_hint_pending = false;
  std::vector<HintProof> deferred_hints;
};
struct RetryRoute {};
struct ScanFrame {
  ChildSlot entry;
  std::string path;
  Address parent;
  NodeType parent_type;
  size_t index;
};
struct ScanCursor {
  std::vector<ScanFrame> pending;
  void clear() { pending.clear(); }
  bool empty() const { return pending.empty(); }
};
inline bool scan_cursor_enabled() {
  static const bool on = [] {
    auto *p = std::getenv("DMINDEX_SCAN_CURSOR");
    return !p || std::strcmp(p, "0") != 0;
  }();
  return on;
}

inline task<ReadNode> read_node(Io &io, ChildSlot entry) {
  check(!entry.empty() && !entry.is_leaf(), "read non-internal");
  if (entry.frozen())
    throw RetryRoute{};
  std::vector<uint8_t> wire(entry.read_bytes());
  co_await io.read(remote(entry.address()), wire.data(), uint32_t(wire.size()), Purpose::Upper);
  ReadNode n;
  std::memcpy(&n.header, wire.data(), 8);
  n.header.validate(entry.type());
  if (!n.header.valid() || n.header.locked())
    throw RetryRoute{};
  n.children.resize(capacity(entry.type()));
  std::memcpy(n.children.data(), wire.data() + 8, n.children.size() * 8);
  co_return n;
}
// Route proof comes only from actual MN path reads. No hash-derived ownership.
inline task<std::optional<LeafRoute>>
seek_path(Io &io, ChildSlot entry, std::string path, std::string_view query, bool scan,
          Address parent, NodeType parent_type, size_t slot_index, std::vector<RouteStep> &proof,
          std::vector<HintProof> &hint_proof, ScanCursor *cursor = nullptr) {
  if (entry.empty())
    co_return std::nullopt;
  if (entry.frozen())
    throw RetryRoute{};
  hint_proof.push_back({path, tree_group::addr_raw(slot_address(parent, slot_index)), entry,
                        parent_type, uint8_t(slot_index)});
  if (entry.is_leaf()) {
    const bool contains = query.size() >= path.size() && query.substr(0, path.size()) == path;
    if (contains || (scan && path > query)) {
      auto d = decode_domain(path);
      co_return LeafRoute{std::move(d),
                          path,
                          entry,
                          parent,
                          parent_type,
                          slot_index,
                          tree_group::addr_raw(slot_address(parent, slot_index))};
    }
    co_return std::nullopt;
  }
  auto node = co_await read_node(io, entry);
  proof.push_back({entry.address(), entry.type(), node.header.word()});
  path.append(reinterpret_cast<const char *>(node.header.partial), node.header.partial_length());
  const bool matches = query.size() >= path.size() && query.substr(0, path.size()) == path;
  if (!matches && (!scan || path < query))
    co_return std::nullopt;
  std::vector<size_t> order;
  for (size_t i = 0; i < node.children.size(); ++i) {
    auto c = node.children[i];
    if (c.frozen())
      throw RetryRoute{};
    if (!c.empty())
      order.push_back(i);
  }
  std::sort(order.begin(), order.end(),
            [&](auto a, auto b) { return node.children[a].label() < node.children[b].label(); });
  for (size_t i = 1; i < order.size(); ++i)
    check(node.children[order[i - 1]].label() != node.children[order[i]].label(),
          "duplicate ART label");
  for (size_t oi = 0; oi < order.size(); ++oi) {
    auto i = order[oi];
    auto c = node.children[i];
    auto next = path + char(c.label());
    if (matches) {
      if (query.size() == path.size()) {
        if (!scan)
          co_return std::nullopt;
      } else if (c.label() < uint8_t(query[path.size()]) ||
                 (!scan && c.label() != uint8_t(query[path.size()])))
        continue;
    }
    auto got = co_await seek_path(io, c, std::move(next), query, scan, entry.address(),
                                  entry.type(), i, proof, hint_proof, cursor);
    if (got) {
      if (cursor) {
        std::vector<ScanFrame> right;
        for (size_t j = order.size(); j-- > oi + 1;) {
          auto k = order[j];
          auto sibling = node.children[k];
          right.push_back(
              {sibling, path + char(sibling.label()), entry.address(), entry.type(), k});
        }
        cursor->pending.insert(cursor->pending.begin(), std::make_move_iterator(right.begin()),
                               std::make_move_iterator(right.end()));
      }
      co_return got;
    }
  }
  co_return std::nullopt;
}
// Only consumed after prefix_read accepted the first owner's normal payload;
// caller restricts reuse to the joined-writer read phase.
inline task<std::optional<LeafRoute>> continue_scan(Io &io, ScanCursor &cursor,
                                                    std::string_view key) {
  auto encoded = encode_key(key);
  while (!cursor.pending.empty()) {
    auto f = std::move(cursor.pending.back());
    cursor.pending.pop_back();
    std::vector<RouteStep> proof;
    std::vector<HintProof> hints;
    ScanCursor child;
    auto out = co_await seek_path(io, f.entry, std::move(f.path), encoded, true, f.parent,
                                  f.parent_type, f.index, proof, hints, &child);
    // Deeper siblings precede the outer pending frontier.
    cursor.pending.insert(cursor.pending.end(), std::make_move_iterator(child.pending.begin()),
                          std::make_move_iterator(child.pending.end()));
    if (out)
      co_return out;
  }
  co_return std::nullopt;
}
inline bool defer_internal_enabled() {
  static const bool on = [] {
    const char *p = std::getenv("DMINDEX_DEFER_INTERNAL");
    return !p || std::strcmp(p, "0") != 0;
  }();
  return on;
}
using WitnessReader = std::function<task<std::optional<std::string>>(Io &, ChildSlot)>;
inline task<std::optional<std::string>> subtree_witness(Io &io, ChildSlot entry,
                                                        const WitnessReader &read) {
  std::vector<RouteStep> proof;
  for (size_t step = 0; step < 100000; ++step) {
    if (entry.empty() || entry.frozen())
      throw RetryRoute{};
    if (entry.is_leaf()) {
      auto key = co_await read(io, entry);
      if (!key)
        co_return std::nullopt;
      for (auto &s : proof) {
        auto h = InternalHeader::from_word(co_await header_word(io, s.owner));
        h.validate(s.type);
        if (!h.valid() || h.locked() || h.word() != s.header)
          throw RetryRoute{};
      }
      co_return key;
    }
    auto n = co_await read_node(io, entry);
    proof.push_back({entry.address(), entry.type(), n.header.word()});
    bool found = false;
    for (auto c : n.children) {
      if (c.frozen())
        throw RetryRoute{};
      if (!c.empty()) {
        entry = c;
        found = true;
        break;
      }
    }
    if (!found) {
      ++io.stats.art8.proof_empty;
      co_return std::nullopt;
    }
  }
  throw std::runtime_error("witness path bound");
}
inline void fill_hints(Io &io, DirectCache *cache, const std::vector<HintProof> &items) {
  if (!cache)
    return;
  for (auto &e : items) {
    if (e.path.size() > 65535)
      continue;
    auto t = io.perf.Start(dmindex::perf::Metric::CacheFill);
    try {
      cache->record(prefix_tag(e.path), uint16_t(e.path.size()), e.slot, e.value, e.owner_type,
                    e.owner_index);
    } catch (...) {
      t.Failed();
      io.perf.Stop(t);
      throw;
    }
    io.perf.Stop(t);
  }
}
// Complete-key witness proves the prefix at the cache entry's admission depth.
// valid/Open and no address reuse establish liveness; neither substitutes for
// the complete prefix comparison. Empty/incomplete/stale witnesses fall back.
inline task<std::optional<LeafRoute>> route(Io &io, Address root, std::string_view key, bool scan,
                                            DirectCache *cache = nullptr,
                                            const WitnessReader &witness = {},
                                            bool defer_leaf = false, bool bypass_cache = false,
                                            ScanCursor *cursor = nullptr) {
  if (cursor)
    cursor->clear();
  ++io.stats.art8.lookups;
  auto encoded = encode_key(key);
  NavigationHint hint;
  bool hinted = false;
  if (cache && !bypass_cache) {
    auto t = io.perf.Start(dmindex::perf::Metric::CacheLookup);
    try {
      std::array<uint64_t, 256> short_tags;
      std::vector<uint64_t> long_tags;
      if (encoded.size() + 1 > short_tags.size())
        long_tags.resize(encoded.size() + 1);
      auto *tags = long_tags.empty() ? short_tags.data() : long_tags.data();
      tags[0] = 14695981039346656037ULL;
      for (size_t i = 0; i < encoded.size(); ++i)
        tags[i + 1] = (tags[i] ^ uint8_t(encoded[i])) * 1099511628211ULL;
      for (size_t n = std::min<size_t>(encoded.size(), 65535) + 1; n-- > 0;)
        if (cache->hint(tags[n], uint16_t(n), hint)) {
          hinted = true;
          break;
        }
    } catch (...) {
      t.Failed();
      io.perf.Stop(t);
      throw;
    }
    io.perf.Stop(t, hinted);
    io.perf.Outcome(dmindex::perf::Metric::CacheLookup, hinted);
  }
  if (hinted)
    ++io.stats.art8.hints;
  if (hinted && defer_leaf && hint.slot.is_leaf() && !hint.slot.frozen()) {
    auto p = encoded.substr(0, hint.depth);
    std::optional<Domain> domain;
    try {
      domain = decode_domain(p);
    } catch (const std::invalid_argument &) {
      ++io.stats.art8.proof_incomplete;
    }
    if (domain) {
      auto slot = tree_group::addr_from_raw(hint.remote_slot_addr);
      auto offset = 8 + size_t(hint.owner_index) * 8;
      check(slot.p_addr >= offset && hint.owner_index < capacity(hint.owner_type),
            "hint owner address");
      Address parent{uint8_t(slot.mem_id), uint64_t(slot.p_addr - offset)};
      ++io.stats.art8.proof_attempts;
      co_return LeafRoute{
          std::move(*domain),    p,   hint.slot, parent, hint.owner_type, hint.owner_index,
          hint.remote_slot_addr, true};
    }
  }
  // Read path: seek the actual target once; ownership is checked from its normal payload.
  if (hinted && defer_leaf && !hint.slot.is_leaf() && defer_internal_enabled()) {
    auto timing = io.perf.Start(dmindex::perf::Metric::NavigationValidate);
    std::optional<LeafRoute> candidate;
    std::vector<HintProof> items;
    std::vector<RouteStep> proof;
    bool prefix_complete = true;
    auto p = encoded.substr(0, hint.depth);
    try {
      (void)decode_domain(p);
    } catch (const std::invalid_argument &) {
      prefix_complete = false;
      ++io.stats.art8.proof_incomplete;
    }
    try {
      ++io.stats.art8.proof_attempts;
      if (prefix_complete) {
        auto slot = tree_group::addr_from_raw(hint.remote_slot_addr);
        auto offset = 8 + size_t(hint.owner_index) * 8;
        check(slot.p_addr >= offset && hint.owner_index < capacity(hint.owner_type),
              "hint owner address");
        Address parent{uint8_t(slot.mem_id), uint64_t(slot.p_addr - offset)};
        candidate = co_await seek_path(io, hint.slot, p, encoded, scan, parent, hint.owner_type,
                                       hint.owner_index, proof, items, cursor);
        for (auto &s : proof) {
          auto h = InternalHeader::from_word(co_await header_word(io, s.owner));
          h.validate(s.type);
          if (!h.valid() || h.locked() || h.word() != s.header)
            throw RetryRoute{};
        }
      }
    } catch (const RetryRoute &) {
      candidate.reset();
      ++io.stats.art8.proof_stale;
    } catch (...) {
      timing.Failed();
      io.perf.Stop(timing);
      throw;
    }
    io.perf.Stop(timing, bool(candidate));
    io.perf.Outcome(dmindex::perf::Metric::NavigationValidate, bool(candidate));
    if (candidate) {
      items.erase(std::remove_if(items.begin(), items.end(),
                                 [&](auto &e) {
                                   return e.slot == hint.remote_slot_addr &&
                                          e.value.raw == hint.slot.raw;
                                 }),
                  items.end());
      candidate->ownership_pending = true;
      candidate->internal_hint_pending = true;
      candidate->deferred_hints = std::move(items);
      co_return candidate;
    }
    if (cursor)
      cursor->clear();
    cache->validation(false); // A cached subtree miss is not an authoritative absent result.
  }
  if (hinted && witness && !(defer_leaf && !hint.slot.is_leaf() && defer_internal_enabled())) {
    auto t = io.perf.Start(dmindex::perf::Metric::NavigationValidate);
    bool proven = false;
    std::optional<LeafRoute> out;
    std::vector<HintProof> items;
    try {
      ++io.stats.art8.proof_attempts;
      auto full = co_await subtree_witness(io, hint.slot, witness);
      if (full) {
        auto e = encode_key(*full);
        auto p = encoded.substr(0, hint.depth);
        if (e.size() >= hint.depth && e.compare(0, hint.depth, p) == 0) {
          auto slot = tree_group::addr_from_raw(hint.remote_slot_addr);
          auto offset = 8 + size_t(hint.owner_index) * 8;
          check(slot.p_addr >= offset && hint.owner_index < capacity(hint.owner_type),
                "hint owner address");
          Address parent{uint8_t(slot.mem_id), uint64_t(slot.p_addr - offset)};
          std::vector<RouteStep> proof;
          out = co_await seek_path(io, hint.slot, p, encoded, scan, parent, hint.owner_type,
                                   hint.owner_index, proof, items, cursor);
          for (auto &s : proof) {
            auto h = InternalHeader::from_word(co_await header_word(io, s.owner));
            h.validate(s.type);
            if (!h.valid() || h.locked() || h.word() != s.header)
              throw RetryRoute{};
          }
          // Scan must widen to the root if this proven subtree has no successor.
          proven = bool(out) || !scan;
        } else
          ++io.stats.art8.proof_mismatch;
      }
    } catch (const RetryRoute &) {
      ++io.stats.art8.proof_stale;
    } catch (...) {
      t.Failed();
      io.perf.Stop(t);
      throw;
    }
    io.perf.Stop(t, proven);
    io.perf.Outcome(dmindex::perf::Metric::NavigationValidate, proven);
    cache->validation(proven);
    if (proven) {
      if (hint.slot.is_leaf())
        ++io.stats.art8.fast_leaf;
      else
        ++io.stats.art8.fast_internal;
      // Do not rewrite the already verified incoming hint on every warm lookup.
      items.erase(std::remove_if(items.begin(), items.end(),
                                 [&](auto &e) {
                                   return e.slot == hint.remote_slot_addr &&
                                          e.value.raw == hint.slot.raw;
                                 }),
                  items.end());
      fill_hints(io, cache, items);
      co_return out;
    }
  }
  if (hinted)
    ++io.stats.art8.fallbacks;
  ++io.stats.art8.root_routes;
  auto fallback = io.perf.Start(dmindex::perf::Metric::NavigationFallback);
  try {
    for (size_t retry = 0; retry < 1000000; ++retry) {
      std::optional<LeafRoute> out;
      bool again = false;
      std::vector<HintProof> items;
      try {
        if (cursor)
          cursor->clear();
        auto node = co_await read_node(io, ChildSlot::internal(root, NodeType::Internal4, 0));
        std::vector<RouteStep> proof{{root, NodeType::Internal4, node.header.word()}};
        out = co_await seek_path(io, node.children[0], "", encoded, scan, root, NodeType::Internal4,
                                 0, proof, items, cursor);
        for (auto &s : proof) {
          auto h = InternalHeader::from_word(co_await header_word(io, s.owner));
          h.validate(s.type);
          if (!h.valid() || h.locked() || h.word() != s.header)
            throw RetryRoute{};
        }
      } catch (const RetryRoute &) {
        again = true;
      }
      if (!again) {
        io.perf.Stop(fallback);
        if (cache && hinted && !witness) {
          bool verified = false;
          for (auto &e : items)
            if (e.path == std::string_view(encoded).substr(0, e.path.size()) &&
                matches_verified_path(hint, e.slot, e.value, uint16_t(e.path.size())))
              verified = true;
          cache->validation(verified);
        }
        fill_hints(io, cache, items);
        co_return out;
      }
      co_await io.pause();
    }
    throw std::runtime_error("ART8 route retry bound");
  } catch (...) {
    if (fallback) {
      fallback.Failed();
      io.perf.Stop(fallback);
    }
    throw;
  }
}
} // namespace index_bench::art8
