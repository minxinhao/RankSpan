#pragma once
#include "range_entry_io.h"
#include "range_entry_route.h"
#include "art8_direct.h"
#include "art8_route.h"
namespace index_bench::range_entry {
// This is a CN-only encoding of DirectCache's opaque address word. MN token,
// high-byte array, and DirectCache publication/version protocol are unchanged.
// Bit58 preserves the owning node protocol; bits59..63 stay reserved.
enum class HintKind : uint8_t { Edge = 0, Eos = 1, Root = 2 };
struct PackedRouteContext {
  static constexpr uint64_t AddressMask = (1ULL << 45) - 1;
  r_addr address{};
  uint8_t end_char = 0;
  HintKind kind = HintKind::Edge;
  bool entry_cas = false;
  static std::optional<uint64_t> pack(r_addr a, uint8_t end, HintKind kind,
                                      bool entry_cas = false) {
    if (a.mem_id >= 8 || a.p_addr >= (1ULL << 48) || (a.p_addr & 7) ||
        (uint8_t(kind) > 2 || (kind == HintKind::Root && entry_cas)))
      return {};
    return (a.p_addr >> 3) | (uint64_t(a.mem_id) << 45) | (uint64_t(end) << 48) |
           (uint64_t(kind) << 56) | (uint64_t(entry_cas) << 58);
  }
  static std::optional<PackedRouteContext> unpack(uint64_t word) {
    if (word >> 59 || ((word >> 56) & 3) > 2 ||
        (((word >> 56) & 3) == uint8_t(HintKind::Root) && ((word >> 58) & 1)))
      return {};
    return PackedRouteContext{tree_group::address((word >> 45) & 7, (word & AddressMask) << 3),
                              uint8_t(word >> 48), HintKind((word >> 56) & 3),
                              bool((word >> 58) & 1)};
  }
};
static_assert(sizeof(art8::NavigationCacheSlot) == 32);
struct CachedHint {
  ChildSlot parent;
  size_t index;
  ChildSlot token;
  uint16_t depth;
  bool root_owner = false;
  uint64_t slot_addr = 0;
  uint8_t end_char = 0;
  HintKind kind = HintKind::Edge;
  uint64_t cache_state = 0;
  std::shared_ptr<const art8::NavigationEntry> retained{};
  std::optional<std::string_view> bound_prefix() const {
    return retained && retained->bound ? std::optional<std::string_view>(retained->prefix)
                                       : std::nullopt;
  }
};
// Advisory retirement markers share the existing bounded CN slot table.
// Reserved context kind 3 is rejected by cache_hint(), so a marker can only
// reject a hint, never authorize routing. Eviction/address reuse is a miss.
inline constexpr uint64_t RetiredNodeContext = 3ULL << 56;
inline constexpr uint16_t RetiredNodeDepth = 65535;
inline ChildSlot retired_node_identity(ChildSlot node) {
  return index_bench::range_entry::with_label(node, 0);
}
inline uint64_t retired_node_tag(ChildSlot node) {
  uint64_t x = retired_node_identity(node).raw ^ 0xd6e8feb86659fd93ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}
inline bool cache_node_retired(const art8::DirectCache &cache, ChildSlot node) {
  if (node.empty() || node.is_leaf() || node.frozen())
    return false;
  art8::NavigationHint h;
  return cache.hint(retired_node_tag(node), RetiredNodeDepth, h) &&
         h.remote_slot_addr == RetiredNodeContext && h.slot.raw == retired_node_identity(node).raw;
}
inline void cache_record_retired_node(art8::DirectCache &cache, ChildSlot node) {
  if (node.empty() || node.is_leaf() || node.frozen())
    return;
  cache.record(retired_node_tag(node), RetiredNodeDepth, RetiredNodeContext,
               retired_node_identity(node));
}
inline constexpr uint64_t WarmNodeContext = RetiredNodeContext | (1ULL << 48);
inline uint64_t warm_node_tag(ChildSlot node) {
  return retired_node_tag(node) ^ 0xa0761d6478bd642fULL;
}
inline uint64_t warm_context(std::optional<Header> version = {}) {
  if (!version)
    return WarmNodeContext;
  auto h = *version;
  return WarmNodeContext | uint64_t(h.kind) | (uint64_t(h.flags) << 8) |
         (uint64_t(h.prefix_length) << 16) | (uint64_t(h.reserved) << 24) |
         (uint64_t(h.count) << 32);
}
inline bool cache_node_warmed(const art8::DirectCache &cache, ChildSlot node,
                              std::optional<Header> version = {}) {
  if (node.empty() || node.is_leaf() || node.frozen())
    return false;
  art8::NavigationHint h;
  return cache.hint(warm_node_tag(node), RetiredNodeDepth, h) &&
         h.remote_slot_addr == warm_context(version) &&
         h.slot.raw == retired_node_identity(node).raw;
}
inline void cache_record_warmed_node(art8::DirectCache &cache, ChildSlot node,
                                     std::optional<Header> version = {}) {
  if (node.empty() || node.is_leaf() || node.frozen())
    return;
  cache.record(warm_node_tag(node), RetiredNodeDepth, warm_context(version),
               retired_node_identity(node));
}
inline bool cache_record(art8::DirectCache &cache, uint64_t tag, uint16_t depth, ChildSlot parent,
                         size_t index, ChildSlot token, Bounds range, uint64_t observed = 0,
                         std::optional<std::string_view> prefix = {}) {
  auto cap = token_capacity(parent);
  if (cap > 256 || index >= cap)
    return false; // No lossy index/address encoding.
  if (range.low > range.high || range.high > 256)
    return false;
  const bool eos = range.low == 0;
  if (eos ? (range.high != 0 || !token.is_leaf() || token.label() != 0)
          : (token.label() != range.low - 1 || (!token.is_leaf() && range.low != range.high)))
    return false;
  auto context =
      PackedRouteContext::pack(token_address(parent, index), eos ? 0 : uint8_t(range.high - 1),
                               eos ? HintKind::Eos : HintKind::Edge, slot_cas_token(parent));
  if (!context)
    return false;
  auto capacity_class = art8::NodeType(std::countr_zero(cap) - 1);
  return cache.record(tag, depth, *context, token, capacity_class, uint8_t(index), observed,
                      prefix);
}
inline void cache_record_root(art8::DirectCache &cache, uint64_t tag, uint16_t depth, r_addr slot,
                              ChildSlot value, std::optional<std::string_view> prefix = {}) {
  if (depth)
    return;
  if (auto context = PackedRouteContext::pack(slot, 0, HintKind::Root))
    cache.record(tag, depth, *context, value, art8::NodeType::Internal4, 0, 0, prefix);
}
inline std::optional<CachedHint> cache_hint(const art8::DirectCache &cache, uint64_t tag,
                                            uint16_t depth) {
  art8::NavigationHint h;
  if (!cache.hint(tag, depth, h))
    return {};
  auto c = PackedRouteContext::unpack(h.remote_slot_addr);
  if (!c || h.slot.empty() || h.slot.frozen())
    return {};
  auto raw = tree_group::addr_raw(c->address);
  if (c->kind == HintKind::Root) {
    if (depth || c->end_char || h.owner_index)
      return {};
    return CachedHint{{},  0, h.slot,  h.depth,       true,
                      raw, 0, c->kind, h.cache_state, std::move(h.retained)};
  }
  if (c->kind == HintKind::Eos) {
    if (c->end_char || h.slot.label() || !h.slot.is_leaf())
      return {};
  } else if (c->end_char < h.slot.label() || (!h.slot.is_leaf() && c->end_char != h.slot.label()))
    return {};
  auto offset = 16 + 8 * size_t(h.owner_index);
  if (c->address.p_addr < offset)
    return {};
  auto parent =
      internal(art8::local(c->address - offset), art8::capacity(h.owner_type), c->entry_cas);
  return CachedHint{parent, h.owner_index, h.slot,  h.depth,       false,
                    raw,    c->end_char,   c->kind, h.cache_state, std::move(h.retained)};
}

// The stored prefix belongs to the slot's node, excluding its edge byte.
// Hash/depth choose a candidate only. Full bytes are compared before any reuse.
inline bool cached_prefix_matches(const art8::DirectCache &cache, const CachedHint &h,
                                  const art8::Domain &d, bool required) {
  std::string_view prefix = d.prefix;
  if (h.kind == HintKind::Root) {
    if (d.exact || !d.prefix.empty())
      return false;
  } else if (h.kind == HintKind::Eos) {
    if (!d.exact)
      return false;
  } else {
    if (d.exact || prefix.empty())
      return false;
    prefix.remove_suffix(1);
  }
  return cache.prefix_matches(h.retained, prefix, required);
}

// Validate cached edge + owner. Read order/fence follows existing ReadRequest API.
inline task<> validate_cached_hint(Io &io, const CachedHint &h) {
  if (h.root_owner) {
    UpperValidationScope accounting(io);
    uint64_t words[2]{};
    co_await io.read(tree_group::addr_from_raw(h.slot_addr) - 8, words, 16, Purpose::Upper);
    if (words[0] != 1 || words[1] != h.token.raw)
      throw RetryNode{};
  } else
    co_await validate_cached_edge(io, h.parent, h.index, h.token);
}

enum class LiveHintStatus { Same, Replacement, OwnerUnavailable, Unrefreshable };
struct LiveHintProof {
  LiveHintStatus status;
  ChildSlot current;
  bool owner_locked = false, owner_invalid = false;
  std::optional<Header> header{};
  std::optional<uint8_t> end_char{};
  bool header_reuse_attempted = false, header_reused = false;
};
struct CachedHeaderProof {
  CachedHint hint;
  Header header;
};
struct SameOwnerCandidate {
  CachedHint previous;
  Header header;
  ChildSlot current;
};
inline bool cached_header_matches(const CachedHint &h, const CachedHeaderProof &p) {
  const auto &v = p.hint;
  return !h.root_owner && h.token.is_leaf() && h.kind == HintKind::Edge &&
         slot_cas_token(h.parent) && p.header.kind == AppendWireKind &&
         valid_live_node_word(h.parent, std::bit_cast<uint64_t>(p.header)) &&
         h.index < p.header.count && h.parent.raw == v.parent.raw && h.index == v.index &&
         h.token.raw == v.token.raw && h.depth == v.depth && h.slot_addr == v.slot_addr &&
         h.end_char == v.end_char && h.kind == v.kind && h.cache_state == v.cache_state;
}
// V2 range changes retire the node. V3 local publication keeps its address:
// a changed pointer therefore requires a version-consistent range refresh.
// Unchanged pointers keep their immutable range; Extent proof is still required.
inline task<LiveHintProof> read_live_cached_hint(Io &io, const CachedHint &h,
                                                 bool refresh_internal = false,
                                                 const CachedHeaderProof *prior = nullptr) {
  UpperValidationScope accounting(io);
  uint64_t slot = 0, owner = 0;
  bool attempted = false, reused = false;
  auto done = [&](LiveHintProof p) {
    p.header_reuse_attempted = attempted;
    p.header_reused = reused;
    return p;
  };
  if (h.root_owner) {
    uint64_t words[2]{};
    co_await io.read(tree_group::addr_from_raw(h.slot_addr) - 8, words, 16, Purpose::Upper);
    if (words[0] != 1)
      co_return done(LiveHintProof{LiveHintStatus::OwnerUnavailable, {}});
    ChildSlot current{words[1]};
    if (words[1] == h.token.raw)
      co_return done(LiveHintProof{LiveHintStatus::Same, current});
    if (refresh_internal && !h.token.is_leaf() && !current.empty() && !current.is_leaf() &&
        !current.frozen() && current.label() == h.token.label())
      co_return done(LiveHintProof{LiveHintStatus::Replacement, current});
    co_return done(LiveHintProof{LiveHintStatus::Unrefreshable, h.token});
  }
  // The prior word came from the failed Put's valid Upper proof. A fresh
  // fenced trailing word must equal it; identity and version changes use the
  // original proof below. Only Redirect recovery supplies this hint, so a
  // merely busy unchanged slot is not charged a speculative high-byte read.
  if (prior && cached_header_matches(h, *prior)) {
    attempted = true;
    uint8_t high = 0;
    uint64_t after = 0;
    std::vector<tree_group::ReadRequest> batch{
        {token_address(h.parent, h.index), &slot, 8, Purpose::Upper},
        {art8::remote(h.parent.address()) + 16 + 8 * prior->header.capacity + h.index, &high, 1,
         Purpose::Upper},
        {art8::remote(h.parent.address()), &after, 8, Purpose::Upper, true}};
    co_await io.read_batch(std::move(batch));
    if (after == std::bit_cast<uint64_t>(prior->header)) {
      reused = true;
      ChildSlot current{slot};
      if (current.empty() || current.frozen() || !current.is_leaf() ||
          current.label() != h.token.label() || high < current.label())
        co_return done(LiveHintProof{LiveHintStatus::Unrefreshable, current});
      if (slot == h.token.raw && high == h.end_char)
        co_return done(LiveHintProof{LiveHintStatus::Same, current, false, false, prior->header});
      co_return done(
          LiveHintProof{LiveHintStatus::Replacement, current, false, false, prior->header, high});
    }
  }
  std::vector<tree_group::ReadRequest> reads{
      {token_address(h.parent, h.index), &slot, 8, Purpose::Upper},
      {art8::remote(h.parent.address()), &owner, 8, Purpose::Upper}};
  co_await io.read_batch(std::move(reads));
  auto header = std::bit_cast<Header>(owner);
  if (!range_kind(header.kind) || header.capacity != token_capacity(h.parent) ||
      h.index >= header.count || !(header.flags & 1) || (header.flags & 2))
    co_return done(LiveHintProof{LiveHintStatus::OwnerUnavailable,
                                 {},
                                 bool((header.flags & 1) && (header.flags & 2)),
                                 !(header.flags & 1)});
  ChildSlot current{slot};
  if (slot == h.token.raw)
    co_return done(LiveHintProof{LiveHintStatus::Same, current, false, false, header});
  if (!current.empty() && !current.frozen() && current.label() == h.token.label() &&
      ((h.token.is_leaf() && current.is_leaf()) ||
       (refresh_internal && !h.token.is_leaf() && !current.is_leaf()))) {
    if (header.kind == AppendWireKind && h.kind == HintKind::Edge && current.is_leaf()) {
      uint8_t high = 0;
      uint64_t after = 0;
      // A changed v3 slot may also have a narrower range. Recover that range,
      // then fence the trailing Header READ to prove one unchanged revision.
      std::vector<tree_group::ReadRequest> bounds_proof{
          {art8::remote(h.parent.address()) + 16 + 8 * header.capacity + h.index, &high, 1,
           Purpose::Upper},
          {art8::remote(h.parent.address()), &after, 8, Purpose::Upper, true}};
      co_await io.read_batch(std::move(bounds_proof));
      if (after != owner)
        co_return done(LiveHintProof{LiveHintStatus::OwnerUnavailable, {}});
      if (high < current.label())
        co_return done(LiveHintProof{LiveHintStatus::Unrefreshable, current});
      co_return done(
          LiveHintProof{LiveHintStatus::Replacement, current, false, false, header, high});
    }
    co_return done(LiveHintProof{LiveHintStatus::Replacement, current, false, false, header});
  }
  co_return done(LiveHintProof{LiveHintStatus::Unrefreshable, current});
}

inline bool changed_same_parent_relation(const CachedHint &old, const HintRecord &fresh) {
  if (old.root_owner || fresh.root_parent ||
      retired_node_identity(old.parent).raw != retired_node_identity(fresh.parent).raw)
    return false;
  auto kind = fresh.exact ? HintKind::Eos : HintKind::Edge;
  auto end = fresh.exact ? uint8_t(0) : uint8_t(fresh.range.high - 1);
  return old.index != fresh.index || old.token.raw != fresh.value.raw || old.kind != kind ||
         old.end_char != end;
}

// Recover the full entry range, not the hash-matched child prefix. Decode ART
// escapes before dropping a child byte. The caller must still prove ownership
// against live Header/generation and existing MN owner boundaries.
inline std::optional<Route> hint_route(const CachedHint &h, art8::Domain domain) {
  if (h.kind == HintKind::Root) {
    if (domain.exact || !domain.prefix.empty())
      return {};
    return Route{h.parent, h.index, h.token, "", {}};
  }
  Bounds range{};
  if (h.kind == HintKind::Eos) {
    if (!domain.exact)
      return {};
    range = {0, 0};
  } else {
    if (domain.exact || domain.prefix.empty())
      return {};
    auto child = uint8_t(domain.prefix.back());
    if (child < h.token.label() || child > h.end_char)
      return {};
    domain.prefix.pop_back();
    range = {uint16_t(h.token.label() + 1), uint16_t(h.end_char + 1)};
  }
  if (auto p = h.bound_prefix()) {
    if (domain.prefix != *p)
      return {};
    domain.prefix = *p;
  }
  auto [lo, hi] = bounds(std::move(domain.prefix), range);
  return Route{h.parent, h.index, h.token, std::move(lo), std::move(hi)};
}
} // namespace index_bench::range_entry
