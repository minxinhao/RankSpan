#pragma once
#include <cstdint>
#include <span>
#include <optional>
#include <string>
#include <string_view>
#include <vector>
namespace index_bench::compact_codec {
enum class Kind : uint16_t {
  None = 0,
  Direct = 3,
  Shared = 4,
  Blind = 5,
  ColumnarAC = 6,
  Span = 7,
  DirectGrouped = 8,
  ShortSep = 9,
  SpanGrouped = 10,
  FixedRankShortSep5 = 11,
  LearnedE1 = 12,
  LearnedE0 = 13
};
enum class ACExecution : uint8_t { Interval, Mask };
bool query_fast_enabled();
bool build_self_check_enabled();
ACExecution ac_execution();
void set_ac_execution(ACExecution); // only after local query join
const char *ac_execution_name();
enum class ResultKind : uint8_t { ExactRank, SafeBounds, SpeculativeCandidate };
struct Result {
  ResultKind kind;
  uint32_t lo, hi;
  bool proven_absent;
  // B suffix depth through the last split. Zero uses the general repair path.
  uint16_t witness_path_bits = 0;
};
// Ordered-cell coordinate contract, separate from the physical locator result.
// Fixed-cell step is 1 for G1 and 5 for G5. Other rank DS locators have
// exact witnessed ranks (B) or variable projection buckets (LI-e0).
struct RankCell {
  Kind source;
  uint32_t lo, hi, records;
};
unsigned rank_cell_step(Kind);
bool supports_rank_ds(Kind);
RankCell rank_cell_hint(Kind, const Result &, uint32_t records);
RankCell query_rank_cell(Kind, std::span<const uint8_t>, std::string_view key,
                         std::string_view owner);
uint32_t upper_rank_cell(Kind, uint32_t records, uint32_t record_end,
                         std::span<const uint8_t> locator = {});
std::vector<uint8_t> build(Kind, const std::vector<std::string> &, std::string_view owner);
std::vector<uint8_t> build_shortsep_views(std::span<const std::string_view>,
                                          std::string_view owner);
std::vector<uint8_t> build_shared_views(std::span<const std::string_view>, std::string_view owner);
// Byte-compatible former builder, retained for local/native construction controls.
std::vector<uint8_t> build_shared_reference_views(std::span<const std::string_view>,
                                                  std::string_view owner);
std::vector<uint8_t> build_blind_views(std::span<const std::string_view>, std::string_view owner);
std::vector<uint8_t> build_blind_reference_views(std::span<const std::string_view>,
                                                 std::string_view owner);
std::vector<uint8_t> build_direct_flat_views(std::span<const std::string_view>,
                                             std::string_view owner);
std::vector<uint8_t> build_direct_flat(const std::vector<std::string> &, std::string_view owner);
inline constexpr uint8_t BlindTreeBitsTag = 209;
inline bool is_blind_tree_bits(std::span<const uint8_t> image) {
  return image.size() >= 16 && image[13] == BlindTreeBitsTag;
}
unsigned fixed_envelope_bytes(Kind, std::span<const uint8_t>);
void validate(Kind, std::span<const uint8_t>);
uint32_t count(Kind, std::span<const uint8_t>);
uint32_t refine_from_witness(Kind, std::span<const uint8_t>, std::string_view query,
                             std::string_view owner, const Result &, std::string_view witness);
Result query(Kind, std::span<const uint8_t>, std::string_view query, std::string_view owner);
// If available, every Base key before rank is strictly below this separator.
std::optional<std::string> separator_before_rank(Kind, std::span<const uint8_t>, uint32_t rank,
                                                 std::string_view owner);
} // namespace index_bench::compact_codec
