#include "locator/compact_codec_api.h"
#include "query_compile_policy.hpp"
#include "compact_codec_query_fast.h"
#include <atomic>
#include <array>
#include <bit>
#include <unordered_map>
#include "compact.inc"
#include "variants/direct_v5_optional.inc"
#include "variants/linear_interval_ac_optional.inc"
#include "variants/packed_raw_ac.inc"
#include "variants/range_candidates.inc"
#include "variants/range_flat.inc"
#include "relative_split_reader.inc"
#include "variants/radix_build_views.inc"
#include "subtree_bits.inc"
#include "paired_range.inc"
#include "variants/path_dict.inc"
#include "variants/path_dict_direct.inc"
#include "variants/trie_build.hpp"
#include "query_contract.hpp"
#include "variants/grouped_locator.hpp"
#include "variants/fixedrank_shortsep.hpp"
#include "variants/learned_locator.hpp"
namespace index_bench::compact_codec {
namespace {
std::atomic<ACExecution> &ac_state() {
  static std::atomic<ACExecution> value([] {
    const char *p = std::getenv("DMINDEX_AC_EXECUTION");
    if (!p || std::string_view(p) == "interval" || std::string_view(p) == "both")
      return ACExecution::Interval;
    cpp_trie::require(std::string_view(p) == "mask");
    return ACExecution::Mask;
  }());
  return value;
}
} // namespace
static bool is_learned(Kind kind) { return kind == Kind::LearnedE0 || kind == Kind::LearnedE1; }
static unsigned learned_epsilon(Kind kind) { return kind == Kind::LearnedE0 ? 0 : 1; }
bool query_fast_enabled() { return DMINDEX_CODEC_QUERY_FAST != 0; }
ACExecution ac_execution() { return ac_state().load(std::memory_order_relaxed); }
void set_ac_execution(ACExecution x) { ac_state().store(x, std::memory_order_relaxed); }
const char *ac_execution_name() {
  return ac_execution() == ACExecution::Interval ? "interval" : "mask";
}
// range_build consumes only original[12..15], the common byte-prefix length.
// Avoid building an unused intermediate AC image when the explicit fast mode is selected.
static std::vector<uint8_t> range_build_seed(const std::vector<std::string> &keys,
                                             std::string_view owner) {
  const auto *raw = std::getenv("DMINDEX_COMPACT_BUILD_FAST");
  const bool fast = raw && (std::string_view(raw) == "1" || std::string_view(raw) == "seed" ||
                            std::string_view(raw) == "flat");
  if (!fast)
    return ::build(keys, 1);
  cpp_trie::require(keys.size() >= 2 && keys.size() < 65536 &&
                    std::is_sorted(keys.begin(), keys.end()) &&
                    std::adjacent_find(keys.begin(), keys.end()) == keys.end());
  const auto C = grouped_locator::lcpv(keys.front(), keys.back());
  cpp_trie::require(C >= owner.size() && keys.front().starts_with(owner));
  Bytes seed(16);
  put(seed, 12, C);
  return seed;
}
static bool shared_reference_enabled() {
  static const bool enabled = [] {
    auto *p = std::getenv("DMINDEX_A_BUILD_REFERENCE");
    cpp_trie::require(!p || std::string_view(p) == "0" || std::string_view(p) == "1");
    return p && std::string_view(p) == "1";
  }();
  return enabled;
}
std::vector<uint8_t> build(Kind kind, const std::vector<std::string> &keys,
                           std::string_view owner) {
  if (is_learned(kind))
    return learned_locator::build(keys, owner, learned_epsilon(kind));
  if (kind == Kind::FixedRankShortSep5) {
    auto b = fixedrank_shortsep::build(keys, owner);
    fixedrank_shortsep::validate(b);
    return b;
  }
  if (kind == Kind::DirectGrouped || kind == Kind::SpanGrouped || kind == Kind::ShortSep) {
    unsigned g = kind == Kind::ShortSep ? 1 : 5, k = kind == Kind::ShortSep        ? 0
                                                     : kind == Kind::DirectGrouped ? 1
                                                                                   : 2;
    auto groups = grouped_locator::partition(keys, g);
    auto e = grouped_locator::encode(keys, std::string(owner), k, g, groups);
    grouped_locator::validate(e.wire, k, g);
    return std::move(e.wire);
  }
  if (kind == Kind::Direct) {
    auto *name = std::getenv("DMINDEX_TRIE_HEADER");
    bool compact = name && std::string_view(name) == "compact-v1";
    if (name)
      cpp_trie::require(compact || std::string_view(name) == "legacy84");
    return cpp_trie::build(keys, owner, 0, true,
                           compact ? cpp_trie::HeaderFormat::CompactV1
                                   : cpp_trie::HeaderFormat::Legacy84);
  }
  if (kind == Kind::Span)
    return cpp_trie::build(keys, owner, 1, true, cpp_trie::HeaderFormat::CompactV1);
  if (kind == Kind::ColumnarAC) {
    cpp_trie::require(keys.size() >= 2 && keys.size() <= 2048 &&
                      std::is_sorted(keys.begin(), keys.end()) &&
                      std::adjacent_find(keys.begin(), keys.end()) == keys.end());
    auto original = ::build(keys, 1);
    cpp_trie::require(get(original, 12) >= owner.size() && keys.front().starts_with(owner));
    auto raw = packedRawAC10(original, owner);
    auto columns = constbuild(original, owner);
    return columns.size() <= raw.size() ? std::move(columns) : std::move(raw);
  }
  if (kind == Kind::Shared) {
    if (shared_reference_enabled()) {
      auto original = range_build_seed(keys, owner);
      return pathdict_build(keys, owner, original, true).b;
    }
    std::vector<std::string_view> views;
    views.reserve(keys.size());
    for (const auto &key : keys)
      views.push_back(key);
    return apathdict_build_views(views, owner).b;
  }
  if (kind == Kind::Blind) {
    const char *mode = std::getenv("DMINDEX_COMPACT_BUILD_FAST");
    if (mode && std::string_view(mode) == "flat") {
      std::vector<std::string_view> views;
      views.reserve(keys.size());
      for (const auto &key : keys)
        views.push_back(key);
      return paired_build_views(views, owner);
    }
    auto original = range_build_seed(keys, owner);
    return paired_build(flat_build(keys, owner, original, true).b, owner, false);
  }
  throw std::runtime_error("native compact codec kind");
}
// G1 has one group per record: emit the existing ShortSep wire directly.
// Avoid recursive group partitioning and owning copies of keys/separators.
bool build_self_check_enabled() {
  static const bool on = []() {
    auto *p = std::getenv("DMINDEX_DEBUG_NEW_IMAGE_VALIDATION");
    cpp_trie::require(!p || std::string_view(p) == "0" || std::string_view(p) == "1");
    return p && std::string_view(p) == "1";
  }();
  return on;
}
std::vector<uint8_t> build_shortsep_views(std::span<const std::string_view> keys,
                                          std::string_view owner) {
  using namespace grouped_locator;
  ck(keys.size() >= 2 && keys.size() <= 2048, "ShortSep view count");
  const auto C = lcpv(keys.front(), keys.back());
  ck(C >= owner.size() && C - owner.size() <= 65535 && keys.front().starts_with(owner),
     "ShortSep owner");
  std::array<uint32_t, 2048> ends{};
  uint64_t chars = 0;
  // One adjacent-key pass supplies both strict ordering and separator lengths.
  for (size_t i = 1; i < keys.size(); ++i) {
    const auto lcp = lcpv(keys[i - 1], keys[i]);
    ck(lcp < keys[i].size() &&
           (lcp == keys[i - 1].size() || uint8_t(keys[i - 1][lcp]) < uint8_t(keys[i][lcp])),
       "ShortSep ordered keys");
    const auto end = uint64_t(lcp) + 1;
    ck(end >= C && end <= UINT32_MAX, "ShortSep separator");
    ends[i] = end;
    chars += end - C;
  }
  ck(chars <= 65535, "ShortSep separator bytes");
  const size_t prefix = C - owner.size(), offsets = 12 + prefix,
               content = offsets + 2 * keys.size();
  BV b(content + chars, 0);
  b[0] = 0xe0;
  b[1] = 1;
  set16(b, 2, keys.size());
  set16(b, 4, keys.size());
  set16(b, 6, prefix);
  if (prefix)
    std::memcpy(b.data() + 12, keys.front().data() + owner.size(), prefix);
  size_t off = 0;
  for (size_t i = 1; i < keys.size(); ++i) {
    auto n = ends[i] - C;
    std::memcpy(b.data() + content + off, keys[i].data() + C, n);
    off += n;
    set16(b, offsets + 2 * i, off);
  }
  for (unsigned j = 0; j < 4; ++j)
    b[8 + j] = uint32_t(b.size()) >> (8 * j);
  if (build_self_check_enabled())
    grouped_locator::validate(b, 0, 1);
  return b;
}
std::vector<uint8_t> build_shared_reference_views(std::span<const std::string_view> keys,
                                                  std::string_view owner) {
  std::vector<std::string> owned;
  owned.reserve(keys.size());
  for (auto key : keys)
    owned.emplace_back(key);
  const auto seed = range_build_seed(owned, owner);
  return pathdict_build(owned, owner, seed, true).b;
}
std::vector<uint8_t> build_shared_views(std::span<const std::string_view> keys,
                                        std::string_view owner) {
  if (shared_reference_enabled())
    return build_shared_reference_views(keys, owner);
  return apathdict_build_views(keys, owner).b;
}
std::vector<uint8_t> build_blind_views(std::span<const std::string_view> keys,
                                       std::string_view owner) {
  return paired_build_views(keys, owner);
}
std::vector<uint8_t> build_blind_reference_views(std::span<const std::string_view> keys,
                                                 std::string_view owner) {
  std::vector<std::string> owned;
  owned.reserve(keys.size());
  for (auto key : keys)
    owned.emplace_back(key);
  const auto seed = range_build_seed(owned, owner);
  const char *mode = std::getenv("DMINDEX_COMPACT_BUILD_FAST");
  auto flat = mode && std::string_view(mode) == "flat" ? flat_build_direct(owned, owner, seed, true)
                                                       : flat_build(owned, owner, seed, true);
  return paired_build(flat.b, owner, false);
}
unsigned rank_cell_step(Kind kind) {
  switch (kind) {
  case Kind::ShortSep:
  case Kind::Shared:
  case Kind::Direct:
  case Kind::Span:
  case Kind::ColumnarAC:
    return 1;
  case Kind::FixedRankShortSep5:
    return 5;
  default:
    return 0;
  }
}
bool supports_rank_ds(Kind kind) {
  return rank_cell_step(kind) || kind == Kind::LearnedE0 || kind == Kind::Blind;
}
RankCell rank_cell_hint(Kind kind, const Result &result, uint32_t records) {
  const auto step = rank_cell_step(kind);
  if (result.kind == ResultKind::SpeculativeCandidate || result.lo > result.hi ||
      result.hi > records)
    throw std::runtime_error("locator has no proven ordered-cell contract");
  const bool witnessed =
      kind == Kind::Blind && result.kind == ResultKind::ExactRank && result.lo == result.hi;
  if (!(witnessed || kind == Kind::LearnedE0 || (step && result.hi - result.lo <= step)))
    throw std::runtime_error("locator has no proven ordered-cell contract");
  return {kind, result.lo, result.hi, records};
}
RankCell query_rank_cell(Kind kind, std::span<const uint8_t> b, std::string_view key,
                         std::string_view owner) {
  return rank_cell_hint(kind, query(kind, b, key, owner), count(kind, b));
}
uint32_t upper_rank_cell(Kind kind, uint32_t records, uint32_t record_end,
                         std::span<const uint8_t> locator) {
  if (record_end > records)
    throw std::runtime_error("ordered-cell upper boundary");
  if (kind == Kind::Blind)
    return record_end;
  if (kind == Kind::LearnedE0) {
    const learned_locator::View view(locator, {}, 0);
    if (view.records() != records)
      throw std::runtime_error("LI ordered-cell record count");
    return view.bucket_end(record_end);
  }
  const auto step = rank_cell_step(kind);
  if (!step)
    throw std::runtime_error("ordered-cell upper boundary");
  return std::min<uint32_t>(records, ((record_end + step - 1) / step) * step);
}

std::optional<std::string> separator_before_rank(Kind kind, std::span<const uint8_t> b,
                                                 uint32_t rank, std::string_view owner) {
  if (kind == Kind::Shared) {
    PathDictView v(b, owner);
    if (!rank || rank >= v.n)
      return std::nullopt;
    std::string out(owner);
    out.append(v.prefix.res);
    unsigned symbol = 0, used = 0;
    const auto append = [&](unsigned bit) {
      symbol = (symbol << 1) | bit;
      if (++used == 9) {
        cpp_trie::require(symbol >= 1 && symbol <= 256);
        out += char(symbol - 1);
        symbol = used = 0;
      }
    };
    unsigned lo = 0, hi = v.n, index = 0;
    while (hi - lo > 1) {
      auto node = v.node(index, lo, hi);
      unsigned path = node.run > v.iw ? v.path_offset(node.code, node.run) : 0;
      for (unsigned j = 0; j < node.run; ++j)
        append(node.run <= v.iw ? (node.code >> j) & 1 : fastbits(v.pool, path + j, 1));
      if (rank == node.split) {
        append(1);
        if (used) {
          symbol <<= 9 - used;
          cpp_trie::require(symbol >= 1 && symbol <= 256);
          out += char(symbol - 1);
        }
        return out;
      }
      if (rank < node.split) {
        append(0);
        ++index;
        hi = node.split;
      } else {
        append(1);
        index += node.split - lo;
        lo = node.split;
      }
    }
    throw std::runtime_error("Shared rank boundary missing");
  }
  if (kind == Kind::FixedRankShortSep5) {
    using namespace grouped_locator;
    ck(b.size() >= 12 && b[0] == 0xf0 && b[1] == 5, "G5 separator frame");
    const unsigned n = u16(b, 2), m = u16(b, 4), prefix = u16(b, 6), group = (rank + 4) / 5;
    ck(n >= 2 && m == (n + 4) / 5, "G5 separator cardinality");
    // A non-boundary rank rounds outward to the next stored group separator.
    if (!rank || rank >= n || group >= m)
      return std::nullopt;
    const size_t offsets = 12 + prefix, chars = offsets + 2 * m;
    ck(chars <= b.size(), "G5 separator directory");
    const unsigned lo = u16(b, offsets + 2 * (group - 1)), hi = u16(b, offsets + 2 * group);
    ck(hi > lo && chars + hi <= b.size(), "G5 separator bounds");
    std::string out(owner);
    out.append((const char *)b.data() + 12, prefix);
    out.append((const char *)b.data() + chars + lo, hi - lo);
    return out;
  }
  if (kind != Kind::ShortSep)
    return std::nullopt;
  using namespace grouped_locator;
  ck(b.size() >= 12 && b[0] == 0xe0 && b[1] == 1, "ShortSep separator frame");
  const unsigned n = u16(b, 2), m = u16(b, 4), prefix = u16(b, 6);
  ck(n == m && n >= 2 && 12 + prefix + 2 * size_t(n) <= b.size(), "ShortSep separator directory");
  if (!rank || rank >= n)
    return std::nullopt;
  const size_t offsets = 12 + prefix, chars = offsets + 2 * n;
  const unsigned lo = u16(b, offsets + 2 * (rank - 1)), hi = u16(b, offsets + 2 * rank);
  ck(hi > lo && chars + hi <= b.size(), "ShortSep separator bounds");
  std::string out(owner);
  out.append((const char *)b.data() + 12, prefix);
  out.append((const char *)b.data() + chars + lo, hi - lo);
  return out;
}
std::vector<uint8_t> build_direct_flat_views(std::span<const std::string_view> keys,
                                             std::string_view owner) {
  auto *name = std::getenv("DMINDEX_TRIE_HEADER");
  bool compact = name && std::string_view(name) == "compact-v1";
  if (name)
    cpp_trie::require(compact || std::string_view(name) == "legacy84");
  return cpp_trie::build_flat_views(
      keys, owner, compact ? cpp_trie::HeaderFormat::CompactV1 : cpp_trie::HeaderFormat::Legacy84);
}
std::vector<uint8_t> build_direct_flat(const std::vector<std::string> &keys,
                                       std::string_view owner) {
  std::vector<std::string_view> views;
  views.reserve(keys.size());
  for (auto &k : keys)
    views.push_back(k);
  return build_direct_flat_views(views, owner);
}

uint32_t count(Kind kind, std::span<const uint8_t> b) {
  if (is_learned(kind)) {
    cpp_trie::require(b.size() >= 2);
    return unsigned(b[0]) | (unsigned(b[1]) << 8);
  }
  if (kind == Kind::FixedRankShortSep5) {
    cpp_trie::require(b.size() >= 4 && b[0] == 0xf0);
    return unsigned(b[2]) | (unsigned(b[3]) << 8);
  }
  if (kind == Kind::DirectGrouped || kind == Kind::SpanGrouped || kind == Kind::ShortSep) {
    unsigned tag = kind == Kind::ShortSep ? 0xe0 : kind == Kind::DirectGrouped ? 0xe1 : 0xe2;
    cpp_trie::require(b.size() >= 4 && b[0] == tag);
    return unsigned(b[2]) | (unsigned(b[3]) << 8);
  }
  if (kind == Kind::Direct || kind == Kind::Span) {
    cpp_trie::require(!b.empty());
    if (b[0] == (kind == Kind::Direct ? 0xd1 : 0xd2)) {
      cpp_trie::require(b.size() >= 4);
      return unsigned(b[2]) | (unsigned(b[3]) << 8);
    }
    cpp_trie::require(b.size() >= 10 && std::memcmp(b.data(), "RKC1", 4) == 0);
    return unsigned(b[8]) | (unsigned(b[9]) << 8);
  }
  if (kind == Kind::Shared || kind == Kind::Blind || kind == Kind::ColumnarAC) {
    cpp_trie::require(b.size() >= 2);
    return unsigned(b[0]) | (unsigned(b[1]) << 8);
  }
  throw std::runtime_error("native compact count kind");
}
unsigned fixed_envelope_bytes(Kind kind, std::span<const uint8_t> b) {
  if (is_learned(kind))
    return learned_locator::HeaderBytes;
  if (kind == Kind::FixedRankShortSep5)
    return 12;
  if (kind == Kind::DirectGrouped || kind == Kind::SpanGrouped || kind == Kind::ShortSep)
    return grouped_locator::fixed_header(b);
  if (kind == Kind::Direct || kind == Kind::Span) {
    cpp_trie::require(!b.empty());
    return b[0] == (kind == Kind::Direct ? 0xd1 : 0xd2) ? (kind == Kind::Direct ? 46 : 37) : 84;
  }
  if (kind == Kind::ColumnarAC) {
    cpp_trie::require(b.size() >= 8 && (b[7] == 4 || b[7] == 9));
    return b[7] == 4 ? 8 : 10;
  }
  return 16;
}
void validate(Kind kind, std::span<const uint8_t> b) {
  if (is_learned(kind)) {
    learned_locator::View(b, {}, learned_epsilon(kind)).validate();
    return;
  }
  cpp_trie::require(b.size() >= fixed_envelope_bytes(kind, b));
  auto n = count(kind, b);
  cpp_trie::require(n >= 2 && n <= 2048);
  if (kind == Kind::DirectGrouped || kind == Kind::SpanGrouped || kind == Kind::ShortSep) {
    grouped_locator::validate(b,
                              kind == Kind::ShortSep        ? 0
                              : kind == Kind::DirectGrouped ? 1
                                                            : 2,
                              kind == Kind::ShortSep ? 1 : 5);
  } else if (kind == Kind::FixedRankShortSep5) {
    fixedrank_shortsep::validate(b);
  } else if (kind == Kind::Direct) {
    cpp_trie::DirectRun8 v(b);
  } else if (kind == Kind::Span) {
    cpp_trie::SpanRadix8 v(b);
  } else if (kind == Kind::Shared) {
    PathDictView v(b, "");
  } else if (kind == Kind::Blind) {
    if (is_blind_tree_bits(b))
      (void)subtree_bits::View(b, {});
    else
      (void)native_contract::Blind(b, "");
  } else if (kind == Kind::ColumnarAC) {
    unsigned header = fixed_envelope_bytes(kind, b), D = g16(b, 2), C = g16(b, 4), db = (D + 7) / 8;
    cpp_trie::require(D > 0 && b[6] == 1 && size_t(header) + C + 2 * db <= b.size());
    DirectAC a(b, "");
    cpp_trie::require(a.n == n && a.data + size_t(a.T) * a.wb == b.size());
    if (D % 8)
      cpp_trie::require((b[a.flags + db - 1] >> (D % 8)) == 0);
    if (a.mode == 9)
      for (unsigned i = 0; i < a.K; i++)
        cpp_trie::require(fastbits(b, a.ids * 8 + size_t(i) * a.iw, a.iw) / 2 < a.T);
  } else
    throw std::runtime_error("native compact validate kind");
}
Result query(Kind kind, std::span<const uint8_t> b, std::string_view key, std::string_view owner) {
  if (kind == Kind::Blind && is_blind_tree_bits(b)) {
    const subtree_bits::View v(b, owner);
    const auto [done, proof] = native_contract::prefix_result(v.prefix, key);
    if (done)
      return {ResultKind::ExactRank, proof.lo, proof.hi, native_contract::absent(proof)};
    key.remove_prefix(v.prefix.owner.size() + v.prefix.res.size());
    const auto [rank, depth] = v.descend<false>(key);
    return {ResultKind::SpeculativeCandidate, rank, rank + 1, false,
            uint16_t(depth <= UINT16_MAX ? depth : 0)};
  }
  if (is_learned(kind)) {
    const auto [lo, hi] = learned_locator::View(b, owner, learned_epsilon(kind)).bounds(key);
    return {lo == hi ? ResultKind::ExactRank : ResultKind::SafeBounds, lo, hi, false};
  }
#if DMINDEX_CODEC_QUERY_FAST
  if (kind == Kind::Direct || kind == Kind::Span || kind == Kind::Blind)
    return query_fast_reader(kind, b, key, owner);
  if (kind == Kind::Shared && b.size() > 13 && b[13] == 75) {
    static const auto *fast_relative = std::getenv("DMINDEX_ART_RA_A_FAST_RELATIVE_QUERY");
    if (fast_relative && std::string_view(fast_relative) == "1")
      return query_fast_reader(kind, b, key, owner);
  }
#endif

  if (kind == Kind::FixedRankShortSep5) {
    auto z = fixedrank_shortsep::query(b, key, owner);
    return {z.first == z.second ? ResultKind::ExactRank : ResultKind::SafeBounds, z.first, z.second,
            false};
  }
  if (kind == Kind::DirectGrouped || kind == Kind::SpanGrouped || kind == Kind::ShortSep) {
    auto z = grouped_locator::reader(b, owner).query(key);
    return {z.first == z.second ? ResultKind::ExactRank : ResultKind::SafeBounds, z.first, z.second,
            false};
  }
  if (kind == Kind::ColumnarAC) {
    const auto execution = ac_execution();
#if DMINDEX_CODEC_QUERY_FAST
    if (execution == ACExecution::Mask)
      return query_fast_reader(kind, b, key, owner);
#endif
    B z;
    if (execution == ACExecution::Interval) {
      LinearIntervalAC v(b, owner);
      z = v.query(key);
    } else {
      DirectAC v(b, owner);
      z = v.query(key);
    }
    auto n = count(kind, b);
    cpp_trie::require(z.first <= z.second && z.second <= n && z.second - z.first <= 1);
    unsigned head = fixed_envelope_bytes(kind, b), C = g16(b, 4);
    bool equals_prefix =
        key.size() == owner.size() + C && key.substr(0, owner.size()) == owner &&
        key.substr(owner.size()) == std::string_view((const char *)b.data() + head, C);
    bool absent = z.first == z.second && !equals_prefix;
    return {z.first == z.second ? ResultKind::ExactRank : ResultKind::SafeBounds, z.first, z.second,
            absent};
  }

  native_contract::Result r{};
  if (kind == Kind::Direct) {
    native_contract::Direct v(b, cpp_trie::TrustedTag{});
    r = v.query_proof(key, owner);
  } else if (kind == Kind::Span) {
    native_contract::Span v(b, cpp_trie::TrustedTag{});
    r = v.query_proof(key, owner);
  } else if (kind == Kind::Shared) {
    native_contract::Shared v(b, owner);
    r = v.query_proof(key);
  } else if (kind == Kind::Blind) {
    native_contract::Blind v(b, owner);
    r = v.query_proof(key);
  } else
    throw std::runtime_error("native compact query kind");

  return {r.kind == native_contract::Kind::ExactRank    ? ResultKind::ExactRank
          : r.kind == native_contract::Kind::SafeBounds ? ResultKind::SafeBounds
                                                        : ResultKind::SpeculativeCandidate,
          r.lo, r.hi, native_contract::absent(r), r.witness_path_bits};
}
uint32_t refine_from_witness(Kind kind, std::span<const uint8_t> b, std::string_view key,
                             std::string_view owner, const Result &z, std::string_view witness) {
  if (kind == Kind::Blind && is_blind_tree_bits(b)) {
    if (z.kind == ResultKind::ExactRank || key == witness)
      return z.lo;
    if (z.kind == ResultKind::SafeBounds)
      return z.lo + (witness < key);
    const subtree_bits::View v(b, owner);
    const auto prefix_bytes = v.prefix.owner.size() + v.prefix.res.size();
    cpp_trie::require(key.size() >= prefix_bytes && witness.size() >= prefix_bytes);
    key.remove_prefix(prefix_bytes);
    witness.remove_prefix(prefix_bytes);
    const unsigned mismatch = witness_first_difference(key, witness);
    if (z.witness_path_bits && mismatch >= z.witness_path_bits)
      return z.lo + bit(key, mismatch);
    return v.descend<true>(key, mismatch).first;
  }
#if DMINDEX_CODEC_QUERY_FAST
  return refine_fast_reader(kind, b, key, owner, z, witness);
#endif

  cpp_trie::require(kind == Kind::Blind);
  native_contract::Blind v(b, owner);
  native_contract::Result q{z.kind == ResultKind::SpeculativeCandidate
                                ? native_contract::Kind::SpeculativeCandidate
                            : z.kind == ResultKind::ExactRank ? native_contract::Kind::ExactRank
                                                              : native_contract::Kind::SafeBounds,
                            z.lo, z.hi, native_contract::Proof::Unknown, z.witness_path_bits};
  auto rank = v.refine_from_witness(key, q, witness);
  cpp_trie::require(rank <= v.n);
  return rank;
}

} // namespace index_bench::compact_codec
