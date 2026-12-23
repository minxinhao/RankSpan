#pragma once
#include "range_entry_io.h"
#include <string>
#include <memory>
#include <mutex>
#include <utility>
#include <stdexcept>
namespace index_bench::range_entry {
using Bound = std::optional<std::string>;
inline Bound after_prefix(std::string p) {
  while (!p.empty() && uint8_t(p.back()) == 255)
    p.pop_back();
  if (p.empty())
    return {};
  p.back() = char(uint8_t(p.back()) + 1);
  return p;
}
struct HintRecord {
  ChildSlot parent;
  size_t index;
  ChildSlot value;
  std::string prefix;
  bool exact = false;
  bool root_parent = false;
  Bounds range{0, 0};
};
struct ReadProof {
  ChildSlot node;
  Header header;
};
struct WarmNodeImage {
  ChildSlot node;
  Node image;
  std::string prefix;
};

// Validation-only source/coroutine-private I/O accounting, never shared atomics.
struct UpperValidationScope {
  Io &io;
  tree_group::IoCounters before;
  tree_group::DetailedIoReason previous_reason;
  explicit UpperValidationScope(Io &v)
      : io(v), before(v.stats.by[size_t(Purpose::Upper)]), previous_reason(v.detailed_reason) {
    if (io.detailed_perf)
      io.detailed_reason = tree_group::DetailedIoReason::UpperValidation;
  }
  ~UpperValidationScope() {
    io.detailed_reason = previous_reason;
    auto &a = io.stats.by[size_t(Purpose::Upper)];
    auto &s = io.stats.art8;
    s.upper_validation_reads += a.reads - before.reads;
    s.upper_validation_bytes += a.read_bytes - before.read_bytes;
    s.upper_validation_stages += a.stages - before.stages;
  }
};
inline bool valid_live_node_word(ChildSlot node, uint64_t word,
                                 std::optional<Header> expected = {}) {
  auto h = std::bit_cast<Header>(word);
  return range_kind(h.kind) && h.capacity == token_capacity(node) && (h.flags & 1) &&
         !(h.flags & 2) && (!expected || word == std::bit_cast<uint64_t>(*expected));
}
inline task<> validate_live_node(Io &io, ChildSlot node, std::optional<Header> expected = {}) {
  UpperValidationScope accounting(io);
  auto word = co_await tree_group::read_word(io, art8::remote(node.address()), Purpose::Upper);
  if (!valid_live_node_word(node, word, expected))
    throw RetryNode{};
}

// Both cache representations use this edge/owner check. No FENCE: addresses
// are not reused, slots advance to fresh children, invalidation is permanent;
// the downstream Extent state/generation/range checks remain mandatory.
inline task<> validate_cached_edge(Io &io, ChildSlot parent, size_t index, ChildSlot expected,
                                   std::optional<Header> expected_header = {}) {
  if (parent.empty() || parent.is_leaf() || index >= token_capacity(parent))
    throw RetryNode{};
  UpperValidationScope accounting(io);
  uint64_t slot = 0, owner = 0;
  std::vector<tree_group::ReadRequest> reads{
      {token_address(parent, index), &slot, 8, Purpose::Upper},
      {art8::remote(parent.address()), &owner, 8, Purpose::Upper}};
  co_await io.read_batch(std::move(reads));
  auto h = std::bit_cast<Header>(owner);
  if (!range_kind(h.kind) || h.capacity != token_capacity(parent) || !(h.flags & 1) ||
      (h.flags & 2) || slot != expected.raw ||
      (expected_header && owner != std::bit_cast<uint64_t>(*expected_header)))
    throw RetryNode{};
}

// CN-only immutable snapshot. Ordinal is the ORIGINAL MN token-array index;
// bounds retain EOS=0 and raw byte+1, including the 256 endpoint.
struct SnapshotSlot {
  ChildSlot token;
  Bounds bounds;
  uint16_t ordinal = 0, reserved = 0;
};
static_assert(sizeof(SnapshotSlot) == 16);
// Measured-loop audit only. Disabled during setup, preparation and warming.
// Thread-local counters avoid introducing shared atomic/lock traffic.
inline thread_local bool diagnostic_query_allocation_audit = false;
inline thread_local uint64_t diagnostic_snapshot_allocations = 0,
                             diagnostic_snapshot_store_calls = 0;
struct NodeSnapshot {
  ChildSlot node, root_entry;
  Header header{};
  r_addr root_address{};
  uint64_t epoch = 0;
  // full prefix = parent prefix + incoming byte + this node's partial.
  // The partial length is in Header; no duplicate bounds or full ancestor chain.
  std::string prefix;
  std::vector<SnapshotSlot> slots;
};
#if defined(DMINDEX_RETAIN_ARRAY_SNAPSHOTS) && DMINDEX_RETAIN_ARRAY_SNAPSHOTS
// Non-owning references are valid until the owning cache is destroyed after
// all local readers have joined. Clear/eviction never frees these snapshots.
using SnapshotPtr = const NodeSnapshot *;
inline size_t snapshot_string_request(const std::string &s) {
  auto b = reinterpret_cast<uintptr_t>(&s), p = reinterpret_cast<uintptr_t>(s.data());
  return p >= b && p < b + sizeof(s) ? 0 : s.capacity() + 1;
}
inline uint64_t snapshot_storage_request(const NodeSnapshot &p) {
  return sizeof(p) + p.slots.capacity() * sizeof(SnapshotSlot) + snapshot_string_request(p.prefix);
}
class RetainedSnapshotStore {
  mutable std::mutex mutex_;
  std::vector<std::unique_ptr<NodeSnapshot>> objects_;
  uint64_t bytes_ = 0, limit_ = 16ULL << 30;

public:
  struct Stats {
    uint64_t objects, request_bytes, index_capacity_bytes, limit_bytes;
  };
  explicit RetainedSnapshotStore(uint64_t limit = 16ULL << 30) : limit_(limit) {}
  SnapshotPtr keep(std::unique_ptr<NodeSnapshot> p) {
    if (diagnostic_query_allocation_audit)
      ++diagnostic_snapshot_store_calls;
    const auto n = snapshot_storage_request(*p);
    auto *raw = p.get();
    std::lock_guard lock(mutex_);
    if (n > limit_ || bytes_ > limit_ - n)
      throw std::runtime_error("retained snapshot safety byte limit exceeded");
    objects_.push_back(std::move(p));
    bytes_ += n;
    return raw;
  }
  Stats stats() const {
    std::lock_guard lock(mutex_);
    return {objects_.size(), bytes_, objects_.capacity() * sizeof(std::unique_ptr<NodeSnapshot>),
            limit_};
  }
};
#else
using SnapshotPtr = std::shared_ptr<const NodeSnapshot>;
#endif
struct NodeCapture {
  r_addr root_address{};
  ChildSlot root_entry;
  uint64_t epoch = 0;
  std::vector<ReadProof> stack;
  std::vector<SnapshotPtr> observed;
#if defined(DMINDEX_RETAIN_ARRAY_SNAPSHOTS) && DMINDEX_RETAIN_ARRAY_SNAPSHOTS
  RetainedSnapshotStore *retained = nullptr;
#endif
};
struct Trace {
  std::vector<HintRecord> hints;
  std::vector<ReadProof> nodes;
  std::shared_ptr<NodeCapture> capture;
  bool slot_hints = true;
  bool warm_first = false;
  std::shared_ptr<WarmNodeImage> warm_image{};
};
struct CaptureScope {
  std::shared_ptr<NodeCapture> capture;
  size_t base = 0;
  ~CaptureScope() {
    if (capture)
      capture->stack.resize(base);
  }
};
inline SnapshotPtr capture_node(Trace &trace, ChildSlot node, const Node &n,
                                const std::string &input, const std::string &prefix) {
  auto &c = *trace.capture;
  if (diagnostic_query_allocation_audit)
    ++diagnostic_snapshot_allocations;
#if defined(DMINDEX_RETAIN_ARRAY_SNAPSHOTS) && DMINDEX_RETAIN_ARRAY_SNAPSHOTS
  auto owned = std::make_unique<NodeSnapshot>();
  auto *p = owned.get();
#else
  auto p = std::make_shared<NodeSnapshot>();
#endif
  p->node = node;
  p->header = n.h;
  p->root_entry = c.root_entry;
  p->root_address = c.root_address;
  p->epoch = c.epoch;
  art8::check(prefix.size() == input.size() + n.h.prefix_length && prefix.starts_with(input),
              "captured node prefix decomposition");
  p->prefix = prefix;
  p->slots.reserve(n.entries.size());
  for (size_t i = 0; i < n.entries.size(); ++i)
    p->slots.push_back({n.entries[i].token, n.entries[i].bounds, n.entries[i].ordinal, 0});

#if defined(DMINDEX_RETAIN_ARRAY_SNAPSHOTS) && DMINDEX_RETAIN_ARRAY_SNAPSHOTS
  if (!c.retained)
    throw std::logic_error("retained snapshot capture has no owner");
  auto ref = c.retained->keep(std::move(owned));
  c.observed.push_back(ref);
  return ref;
#else
  c.observed.push_back(p);
  return p;
#endif
}
struct Route {
  ChildSlot node;
  size_t index;
  ChildSlot leaf;
  std::string lower;
  Bound upper;
  std::optional<Header> node_header{};
};
struct Pending {
  ChildSlot node;
  size_t index;
  Entry entry;
  std::string prefix;
};
struct ArrayFrame {
  SnapshotPtr snapshot{};
  size_t next = 0;
};
struct Cursor {
  std::vector<Pending> pending;
  std::vector<ArrayFrame> arrays;
  SnapshotPtr deferred_ancestors{};
  uint16_t deferred_next = 0;
  bool array_mode = false, arrays_validated = false, defer_ancestors = false;
  // Preserve the per-query deferral policy across a route retry.
  void clear() {
    pending.clear();
    arrays.clear();
    deferred_ancestors = {};
    deferred_next = 0;
    arrays_validated = false;
  }
}; // only reused after writer join; shared_ptr owns bytes across awaits/eviction
inline std::pair<std::string, Bound> bounds(std::string p, Bounds b) {
  if (b.low == 0)
    return {p, p + char(0)};
  auto low = p + char(b.low - 1);
  Bound high = b.high == 256 ? after_prefix(p) : Bound(p + char(b.high));
  return {std::move(low), std::move(high)};
}
// A caller supplies a prefix certificate admitted by a real complete traversal
// or exact snapshot. This helper proves the CURRENT slot/range under that node;
// it never reuses a cached end-char or derives the prefix from the query.
struct CertifiedSlotRoute {
  Route route;
  Bounds range;
  bool exact = false;
};
inline task<std::optional<CertifiedSlotRoute>>
read_certified_slot(Io &io, ChildSlot node, size_t index, std::string prefix) {
  if (node.empty() || node.is_leaf() || index >= token_capacity(node))
    co_return std::nullopt;
  UpperValidationScope accounting(io);
  uint64_t before = 0, after = 0, raw = 0;
  uint8_t high = 0;
  auto address = art8::remote(node.address());
  std::vector<tree_group::ReadRequest> reads{
      {address, &before, 8, Purpose::Upper},
      {token_address(node, index), &raw, 8, Purpose::Upper},
      {address + 16 + 8 * token_capacity(node) + index, &high, 1, Purpose::Upper},
      {address, &after, 8, Purpose::Upper, true}};
  co_await io.read_batch(std::move(reads));
  auto h = std::bit_cast<Header>(before);
  ChildSlot current{raw};
  if (before != after || !valid_live_node_word(node, before) || index >= h.count ||
      h.prefix_length > prefix.size() || current.empty() || !current.is_leaf() || current.frozen())
    co_return std::nullopt;
  const bool eos = (h.flags & HasEOS) && index == 0;
  Bounds range = eos ? Bounds{0, 0} : Bounds{uint16_t(current.label() + 1), uint16_t(high + 1)};
  if (!eos && range.low > range.high)
    co_return std::nullopt;
  auto [lo, hi] = bounds(prefix, range);
  co_return CertifiedSlotRoute{Route{node, index, current, std::move(lo), std::move(hi), h}, range,
                               eos};
}
// Untimed census/export traversal: prefix is the actual path before the node's
// partial. Leaf bounds are derived from the full Upper path, never a hash hint.
struct RangeWalkEntry {
  ChildSlot token;
  std::string prefix, lower;
  Bound upper;
};
inline std::vector<RangeWalkEntry> range_walk_children(const RangeWalkEntry &at, const Node &node) {
  auto full = at.prefix;
  full.append(reinterpret_cast<const char *>(node.partial.data()), node.partial.size());
  std::vector<RangeWalkEntry> out;
  out.reserve(node.entries.size());
  for (const auto &e : node.entries) {
    auto [lo, hi] = bounds(full, e.bounds);
    auto prefix = full;
    if (e.bounds.low)
      prefix += char(e.bounds.low - 1);
    out.push_back({e.token, std::move(prefix), std::move(lo), std::move(hi)});
  }
  return out;
}
inline task<std::optional<Route>> seek(Io &, ChildSlot, std::string, std::string, bool, Cursor *,
                                       Trace *);
inline task<std::optional<Route>> visit(Io &io, Pending p, std::string query, bool scan,
                                        Cursor *cursor, Trace *trace = nullptr) {
  auto [lo, hi] = bounds(p.prefix, p.entry.bounds);
  if (hi && query >= *hi)
    co_return std::nullopt;
  if (!scan && query < lo)
    co_return std::nullopt;
  if (p.entry.token.frozen())
    throw RetryNode{};
  if (trace && trace->slot_hints) {
    std::string prefix = p.prefix;
    bool exact = p.entry.bounds.low == 0;
    if (!exact) {
      uint16_t symbol = p.entry.bounds.low;
      if (query.starts_with(prefix) && query.size() > prefix.size()) {
        auto q = uint16_t(uint8_t(query[prefix.size()])) + 1;
        if (q >= p.entry.bounds.low && q <= p.entry.bounds.high)
          symbol = q;
      }
      prefix += char(symbol - 1);
    }
    trace->hints.push_back(
        {p.node, p.index, p.entry.token, std::move(prefix), exact, false, p.entry.bounds});
  }
  if (p.entry.token.is_leaf())
    co_return Route{p.node, p.index, p.entry.token, std::move(lo), std::move(hi)};
  art8::check(p.entry.bounds.low != 0 && p.entry.bounds.low == p.entry.bounds.high,
              "internal edge");
  co_return co_await seek(io, p.entry.token, p.prefix + char(p.entry.bounds.low - 1),
                          std::move(query), scan, cursor, trace);
}
inline task<std::optional<Route>> seek(Io &io, ChildSlot node, std::string prefix,
                                       std::string query, bool scan, Cursor *cursor, Trace *trace) {
  auto n = co_await range_entry::read_node(io, node);
  const bool warm_this = trace && trace->warm_first;
  if (warm_this)
    trace->warm_first = false;
  if (trace)
    trace->nodes.push_back({node, n.h});
  CaptureScope scope{trace ? trace->capture : nullptr,
                     trace && trace->capture ? trace->capture->stack.size() : 0};
  std::string input;
  if (scope.capture) {
    input = prefix;
    scope.capture->stack.push_back({node, n.h});
  }
  const size_t cursor_base = cursor ? cursor->pending.size() : 0,
               array_base = cursor ? cursor->arrays.size() : 0;
  prefix.append(reinterpret_cast<const char *>(n.partial.data()), n.partial.size());
  auto snapshot = scope.capture ? capture_node(*trace, node, n, input, prefix) : SnapshotPtr{};
  bool within = query.starts_with(prefix);
  if (!within && (!scan || query > prefix))
    co_return std::nullopt;
  uint16_t sym = !within                         ? 0
                 : query.size() == prefix.size() ? 0
                                                 : uint16_t(uint8_t(query[prefix.size()])) + 1;
  auto first = scan ? n.successor(sym) : n.lookup(sym);
  if (!first)
    co_return std::nullopt;
  for (size_t i = *first; i < n.entries.size(); ++i) {
    auto result = co_await visit(io, Pending{node, n.entries[i].ordinal, n.entries[i], prefix},
                                 query, scan, cursor, trace);
    if (result) {
      if (result->node.raw == node.raw)
        result->node_header = n.h;
      // Parent siblings must sit below the deeper frames on the LIFO stack.
      if (cursor && scan) {
        if (cursor->array_mode) {
          art8::check(bool(snapshot), "array cursor requires captured source");
          if (i + 1 < n.entries.size())
            cursor->arrays.insert(cursor->arrays.begin() + array_base, ArrayFrame{snapshot, i + 1});
        } else
          for (size_t j = i + 1; j < n.entries.size(); ++j)
            cursor->pending.insert(cursor->pending.begin() + cursor_base,
                                   Pending{node, n.entries[j].ordinal, n.entries[j], prefix});
      }
      if (warm_this)
        trace->warm_image =
            std::make_shared<WarmNodeImage>(WarmNodeImage{node, std::move(n), prefix});
      co_return result;
    }
    if (!scan)
      break;
  }
  co_return std::nullopt;
}
inline task<std::optional<Route>> route(Io &io, ChildSlot root, std::string query, bool scan,
                                        Cursor *cursor = nullptr, Trace *trace = nullptr) {
  if (cursor)
    cursor->clear();
  co_return co_await seek(io, root, "", std::move(query), scan, cursor, trace);
}
inline task<> validate_trace(Io &, const Trace &, std::optional<r_addr>, bool);
inline task<std::optional<Route>> next(Io &io, Cursor &cursor, std::string query,
                                       bool immutable_nodes = false) {
  while (!cursor.pending.empty()) {
    auto p = std::move(cursor.pending.back());
    cursor.pending.pop_back();
    auto owner = p.node;
    Trace trace;
    auto r = co_await visit(io, std::move(p), query, true, &cursor, &trace);
    co_await validate_trace(io, trace, {}, immutable_nodes);
    if (!immutable_nodes)
      co_await validate_live_node(io, owner);
    if (r)
      co_return r;
  }
  co_return std::nullopt;
}
inline task<> validate_trace(Io &io, const Trace &trace, std::optional<r_addr> root = {},
                             bool immutable_nodes = false) {
  if (root) {
    UpperValidationScope accounting(io);
    if ((co_await tree_group::read_word(io, *root, Purpose::Upper)) != 1)
      throw RetryNode{};
  }
  // Only the explicit joined-writer immutable-Upper contract permits elision.
  // read_node() already checked the full image; keep the independent root guard.
  if (immutable_nodes)
    co_return;
  for (auto &p : trace.nodes)
    co_await validate_live_node(io, p.node, p.header);
}

} // namespace index_bench::range_entry
