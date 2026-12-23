#pragma once
#include "extent/art_ra_wire.h"

#include <array>
#include <functional>
#include <optional>
#include <string_view>
#include <vector>

namespace index_bench::art_ra {

// The ordered replica covers a prefix of published slots. Its tail remains on the MN.
struct OrderedDeltaSelection {
  unsigned count = 0, bytes = 0;
  unsigned before = 0, selected = 0, tail_begin = 0, tail_end = 0;
  std::array<std::pair<unsigned, unsigned>, 2> bi_tail{};
  unsigned bi_tail_count = 0;
  bool cut_verified = false;
};

// Byte ranges are half-open offsets into the Delta. The default plan has at most two reads.
struct DeltaReadPlan {
  std::array<std::pair<unsigned, unsigned>, 2> spans{};
  std::vector<std::pair<unsigned, unsigned>> payload_parts;
  std::pair<unsigned, unsigned> part(unsigned i) const {
    return payload_parts.empty() ? spans.at(i) : payload_parts.at(i);
  }
  unsigned size = 0, bytes = 0, candidates = 0;
  bool bounded = false, fallback = false, partial = false;
  unsigned unknown_bytes = 0;
  unsigned learn_index = UINT32_MAX;
  unsigned obsolete_skipped = 0;
  std::pair<unsigned, unsigned> newest{}; // physical offset, padded slot length
  unsigned point_code = 0;
};

// Translate rank bounds into reads before fetching the variable-length records.
DeltaReadPlan plan_delta_read(const ExtentMeta &, const ExtentLayout &, std::string_view key,
                              bool exact, unsigned base_end_rank, bool use_base_bound,
                              unsigned max_spans,
                              std::optional<compact_codec::RankCell> query_cell = {},
                              bool partial_prefix = false, bool full_used = false,
                              const std::function<void(unsigned, unsigned)> &selected = {},
                              OrderedDeltaSelection *ordered = nullptr,
                              std::pair<unsigned, unsigned> *next_gap = nullptr);
unsigned base_relative_delta_code(const ExtentMeta &, const ExtentLayout &, std::string_view key,
                                  std::optional<compact_codec::RankCell> known_cell = {});

// On success, last is the exclusive upper Base rank. The Delta filter must still
// keep updates at the boundary: they can precede the Base key with that rank.
bool plan_rank_tagged_scan(const ExtentMeta &meta, unsigned first, unsigned &last, size_t limit,
                           bool use_prefix, bool split, DeltaReadPlan &out);

unsigned rank_tag_scan_end(const ExtentMeta &, unsigned first, unsigned last, size_t limit,
                           unsigned count);
unsigned fingerprint_scan_end(const ExtentMeta &, unsigned first, unsigned last, size_t limit);

} // namespace index_bench::art_ra
