#include <bits/stdc++.h>
#include <immintrin.h>
#include "compact_codec_query_fast.h"
// Private implementation types avoid cross-TU inline/ODR policy mixing.
// Standard-library headers are included globally before the private namespace.
namespace {
#include "compact.inc"
#include "variants/direct_v5_optional.inc"
#include "relative_split_reader.inc"
#define DMINDEX_CODEC_READER_ONLY
#include "paired_range.inc"
#include "variants/path_dict.inc"
#undef DMINDEX_CODEC_READER_ONLY
#include "variants/trie_build.hpp"
#include "query_contract.hpp"
} // namespace
namespace index_bench::compact_codec {
Result query_fast_reader(Kind kind, std::span<const uint8_t> b, std::string_view key,
                         std::string_view owner) {
  if (kind == Kind::ColumnarAC) {
    DirectAC v(b, owner);
    auto z = v.query(key);
    auto n = count(kind, b);
    cpp_trie::require(z.first <= z.second && z.second <= n && z.second - z.first <= 1);
    unsigned head = fixed_envelope_bytes(kind, b), C = g16(b, 4);
    bool equal = key.size() == owner.size() + C && key.substr(0, owner.size()) == owner &&
                 key.substr(owner.size()) == std::string_view((const char *)b.data() + head, C);
    return {z.first == z.second ? ResultKind::ExactRank : ResultKind::SafeBounds, z.first, z.second,
            z.first == z.second && !equal};
  }
  native_contract::Result r{};
  if (kind == Kind::Direct) {
    native_contract::Direct v(b, cpp_trie::TrustedTag{});
    r = v.query_proof(key, owner);
  } else if (kind == Kind::Span) {
    native_contract::Span v(b, cpp_trie::TrustedTag{});
    r = v.query_proof(key, owner);
  } else if (kind == Kind::Blind) {
    native_contract::Blind v(b, owner);
    r = v.query_proof(key);
  } else if (kind == Kind::Shared) {
    native_contract::Shared v(b, owner);
    r = v.query_proof(key);
  } else
    throw std::runtime_error("optimized reader kind");
  return {r.kind == native_contract::Kind::ExactRank    ? ResultKind::ExactRank
          : r.kind == native_contract::Kind::SafeBounds ? ResultKind::SafeBounds
                                                        : ResultKind::SpeculativeCandidate,
          r.lo, r.hi, native_contract::absent(r), r.witness_path_bits};
}
uint32_t refine_fast_reader(Kind kind, std::span<const uint8_t> b, std::string_view key,
                            std::string_view owner, const Result &z, std::string_view witness) {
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
