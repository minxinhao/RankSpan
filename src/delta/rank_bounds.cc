#include "delta/read_plan.h"
#include "spans.h"

#include <algorithm>
#include <bit>
#include <cstring>

namespace index_bench::art_ra {

// Section 4.3: Only credit new keys whose entire rank bucket lies within the scan.
// Multiple updates in one bucket count once, even if all have the New flag.
static unsigned scan_end_from_rank_tags(const std::array<uint64_t, 8> &codes, unsigned ranks,
                                        unsigned first, unsigned last, size_t limit) {
  unsigned end = first + limit;
  for (unsigned word = 0; word < codes.size(); ++word) {
    for (auto bits = codes[word]; bits; bits &= bits - 1) {
      const unsigned code = word * 64 + std::countr_zero(bits);
      const unsigned upper = ((code + 1) * ranks - 1) / 512;
      if (upper >= end)
        return std::min(last, end);
      --end;
    }
  }
  return std::min(last, end);
}

// One credit per rank code preserves the lower bound without a fingerprint.
unsigned rank_tag_scan_end(const ExtentMeta &meta, unsigned first, unsigned last, size_t limit,
                           unsigned count) {
  constexpr unsigned MaxEntries = bi_delta::MaxCapacity / Control::Packed::kMinRecordBytes;
  const auto ds = ds_directory(meta);
  if (!count || count > MaxEntries || ds.size() < count * sizeof(LengthDsEntry) ||
      limit > meta.N - first + count || first >= last || first + limit >= last + count)
    return last;

  std::array<uint64_t, 8> codes{};
  const unsigned ranks = meta.N + 1;
  const unsigned low = first * 512 / ranks;
  const unsigned high = last * 512 / ranks;
  for (unsigned i = 0; i < count; ++i) {
    LengthDsEntry entry;
    std::memcpy(&entry, ds.data() + i * sizeof(entry), sizeof(entry));
    const auto code = entry.code();
    if (entry.published(bi_delta::side_tagged()) && (entry.raw & LengthDsEntry::NewKeyBit) &&
        code > low && code < high)
      codes[code / 64] |= uint64_t(1) << (code % 64);
  }
  return scan_end_from_rank_tags(codes, ranks, first, last, limit);
}

// B-rank and a verified starting rank. Find the largest physical gap only
// among candidates that survive the final rank bound.
bool plan_rank_tagged_scan(const ExtentMeta &meta, unsigned first, unsigned &last, size_t limit,
                           bool use_prefix, bool split, DeltaReadPlan &out) {
  constexpr unsigned MaxEntries = bi_delta::MaxCapacity / Control::Packed::kMinRecordBytes;
  const auto count = Control::Packed::count(meta.control);
  const auto tail = Control::tail(meta.control, true);
  const bool bidirectional = bi_delta::enabled();
  if (bidirectional && use_prefix)
    return false;
  bi_delta::Placements positions;
  const auto cutoff = bi_delta::split_code(meta.N);
  const bool side_tagged = bi_delta::side_tagged();
  const auto directory = ds_directory(meta);
  const auto available = directory.size() / sizeof(LengthDsEntry);
  if (!count || count > MaxEntries || !tail || !available || (use_prefix != (count > available)))
    return false;

  struct Candidate {
    uint16_t begin, end, code;
  };
  std::array<Candidate, MaxEntries> candidates;
  std::array<uint64_t, 8> codes{};
  const unsigned ranks = meta.N + 1;
  const unsigned low = first * 512 / ranks;
  const unsigned high = last * 512 / ranks;
  const bool can_trim = first < last && limit < last - first + count;
  unsigned num_candidates = 0, offset = 0, known = 0;
  const unsigned selected_count = std::min<size_t>(count, available);
  for (; known < selected_count; ++known) {
    LengthDsEntry entry;
    std::memcpy(&entry, directory.data() + known * sizeof(entry), sizeof(entry));
    const unsigned bytes = side_tagged ? entry.side_record_bytes() : entry.record_bytes(true);
    if (!entry.published(side_tagged) || bytes < Control::Packed::kMinRecordBytes) {
      if (use_prefix)
        break;
      return false;
    }
    if (bytes > tail - offset)
      return false;
    const auto code = entry.code();
    const unsigned end = offset + bytes;
    const auto physical =
        bidirectional ? positions.append(bytes, side_tagged ? entry.right() : code >= cutoff)
                      : offset;
    if (code >= low && code <= high)
      candidates[num_candidates++] = {uint16_t(physical), uint16_t(physical + bytes),
                                      uint16_t(code)};
    if (can_trim && (entry.raw & LengthDsEntry::NewKeyBit) && code > low && code < high)
      codes[code / 64] |= uint64_t(1) << (code % 64);
    offset = end;
  }
  // The captured Control may include reservations whose descriptors are
  // still unpublished. Trust only a contiguous decoded prefix.
  if (use_prefix) {
    if (!known || tail - offset < (count - known) * Control::Packed::kMinRecordBytes)
      return false;
  } else if (offset != tail) {
    return false;
  }

  if (can_trim)
    last = scan_end_from_rank_tags(codes, ranks, first, last, limit);
  const unsigned bounded_high = last * 512 / ranks;
  if (bidirectional) {
    art8::check(positions.matches(meta.control), "Bi-Delta fused DS/Control range mismatch");
    for (unsigned i = 0; i < num_candidates; ++i) {
      const auto &candidate = candidates[i];
      if (candidate.code <= bounded_high) {
        const bool right = side_tagged ? candidate.begin >= bi_delta::right_begin(meta.control)
                                       : candidate.code >= cutoff;
        positions.add_candidate(candidate.begin, candidate.end, right);
        ++out.candidates;
      }
    }
    out.bounded = last < meta.N;
    set_bi_delta_spans(out, positions.combined(), split);
    return true;
  }
  unsigned begin = tail, end = 0, matched = 0, gap_begin = 0, gap_end = 0;
  for (unsigned i = 0; i < num_candidates; ++i) {
    const auto &candidate = candidates[i];
    if (candidate.code > bounded_high)
      continue;
    if (split && matched && candidate.begin - end > gap_end - gap_begin) {
      gap_begin = end;
      gap_end = candidate.begin;
    }
    begin = std::min<unsigned>(begin, candidate.begin);
    end = candidate.end;
    ++matched;
  }
  out.bounded = last < meta.N;
  out.candidates = matched;
  if (use_prefix) {
    begin = std::min(begin, offset);
    end = tail;
    out.partial = true;
    out.unknown_bytes = tail - offset;
    out.candidates += count - known;
  }
  if (begin < end) {
    out.spans[0] = {begin, end};
    out.size = 1;
    out.bytes = end - begin;
    if (gap_end > gap_begin) {
      out.spans[0].second = gap_begin;
      out.spans[1] = {gap_end, end};
      out.size = 2;
      out.bytes -= gap_end - gap_begin;
    }
  }
  return true;
}

// Fingerprint variant used for the comparison in the evaluation.
// A published tag certifies absence from this immutable Base. Distinct
// deterministic tags are a lower bound on distinct new keys, even with collisions.
unsigned fingerprint_scan_end(const ExtentMeta &meta, unsigned first, unsigned last, size_t limit) {
  constexpr unsigned MaxEntries = 4096 / Control::Packed::kMinRecordBytes;
  constexpr unsigned SeenSlots = 256;
  static_assert(SeenSlots > MaxEntries && MaxEntries < 256);
  const auto count = Control::Packed::count(meta.control);
  const auto ds = ds_directory(meta);
  if (!count || count > MaxEntries || ds.size() < count * sizeof(FingerprintedDsEntry) ||
      limit > meta.N - first + count || first >= last)
    return last;

  const unsigned earliest = first + (limit > count ? limit - count : 0);
  if (earliest >= last)
    return last;

  std::array<uint16_t, SeenSlots> seen{};
  std::array<uint8_t, MaxEntries + 1> credits{};
  const unsigned ranks = meta.N + 1;
  for (unsigned i = 0; i < count; ++i) {
    FingerprintedDsEntry entry;
    std::memcpy(&entry, ds.data() + i * sizeof(entry), sizeof(entry));
    if (!entry.descriptor.published() || !(entry.tag & FingerprintedDsEntry::AbsentFromBase))
      continue;
    const auto code = entry.descriptor.code();
    const unsigned lower = (code * ranks + 511) / 512;
    const unsigned upper = ((code + 1) * ranks - 1) / 512;
    // Keys in the start gap may precede the requested key. The upper bound
    // only credits keys that precede the first Base key beyond the new READ.
    if (lower <= first || lower > upper || upper >= last)
      continue;
    unsigned slot = (entry.tag ^ (entry.tag >> 8)) & (SeenSlots - 1);
    while (seen[slot] && seen[slot] != entry.tag)
      slot = (slot + 1) & (SeenSlots - 1);
    if (seen[slot])
      continue;
    seen[slot] = entry.tag;
    ++credits[upper > earliest ? upper - earliest : 0];
  }

  unsigned added = 0;
  for (unsigned end = earliest; end < last; ++end) {
    added += credits[end - earliest];
    if (end - first + added >= limit)
      return end;
  }
  return last;
}

} // namespace index_bench::art_ra
