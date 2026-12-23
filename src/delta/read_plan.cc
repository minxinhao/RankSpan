#include "delta/read_plan.h"
#include "delta/delta_ds12.h"
#include "extent/art_ra_cache.h"
#include "spans.h"

#include <algorithm>
#include <numeric>

namespace index_bench::art_ra {

unsigned base_relative_delta_code(const ExtentMeta &meta, const ExtentLayout &layout,
                                  std::string_view key,
                                  std::optional<compact_codec::RankCell> known_cell) {
  if (meta.N >= 2) {
    const auto ordered = known_cell
                             ? *known_cell
                             : compact_codec::query_rank_cell(layout.codec, meta.locator, key,
                                                              meta.range.locator_prefix());
    art8::check(ordered.source == layout.codec && ordered.records == meta.N,
                "ART-RA DS coordinate source mismatch");
    const unsigned cell = ordered.hi;
    return layout.base_relative_raw ? cell : uint64_t(cell) * 512 / (meta.N + 1);
  }
  auto projection =
      tree_extent::ds12::projection(meta.range.lower_bound(), meta.range.upper_bound(), 16);
  projection.bits = 9;
  return std::clamp(projection.code(key), 0, 511);
}

DeltaReadPlan
plan_delta_read(const ExtentMeta &meta, const ExtentLayout &layout, std::string_view key,
                bool exact, unsigned base_end_rank, bool use_base_bound, unsigned max_spans,
                std::optional<compact_codec::RankCell> query_cell, bool partial_prefix,
                bool full_used, const std::function<void(unsigned, unsigned)> &selected,
                OrderedDeltaSelection *ordered, std::pair<unsigned, unsigned> *next_gap) {
  art8::check(max_spans == 1 || max_spans == 2, "ART-RA Delta span limit");
  const auto tail = Control::tail(meta.control, layout.ds);
  const bool bidirectional = layout.ds && bi_delta::enabled();
  const auto full = [&](bool fallback) {
    if (bidirectional)
      return bi_delta_full(meta.control, fallback);
    DeltaReadPlan out;
    out.fallback = fallback;
    if (tail) {
      out.spans[0] = {0, tail};
      out.size = 1;
      out.bytes = tail;
    }
    return out;
  };
  if (!layout.ds || !tail)
    return full(false);
  if (full_used) {
    auto out = full(false);
    out.candidates = Control::Packed::count(meta.control);
    return out;
  }
  const auto count = Control::Packed::count(meta.control);
  if (bi_delta::side_tagged() && meta.N < 2)
    return full(true);
  const auto directory = ds_directory(meta);
  const auto stride = meta.length_ds ? layout.ds_entry_bytes() : sizeof(DsEntry);
  const auto available = directory.size() / stride;
  unsigned planned_count = count, unknown = tail;
  bool prefix_partial = false;
  if (!count)
    return full(true);
  if (count > available) {
    if (!partial_prefix || meta.length_ds || !available)
      return full(true);
    const auto boundary = CachedBaseMeta::entry(meta, available - 1);
    if (!boundary.published() || boundary.offset() >= tail)
      return full(true);
    // Offset-only descriptors do not reveal the last retained record's end.
    // Treat that record and every newly appended byte as the unknown suffix.
    planned_count = available - 1;
    unknown = boundary.offset();
    prefix_partial = true;
  }
  int low, high;
  bool bounded = false;
  if (layout.base_relative_ds) {
    low = base_relative_delta_code(meta, layout, key, query_cell);
    high = layout.base_relative_raw && meta.N >= 2 ? int(meta.N) : 512;
    if (use_base_bound && !exact && meta.N >= 2) {
      art8::check(base_end_rank <= meta.N, "ART-RA relative DS rank upper");
      const auto upper =
          compact_codec::upper_rank_cell(layout.codec, meta.N, base_end_rank, meta.locator);
      high = layout.base_relative_raw ? upper : uint64_t(upper) * 512 / (meta.N + 1);
      bounded = upper < meta.N;
    }
  } else if (layout.calibrated_ds) {
    const auto context = ds_calibration(meta);
    low = calibrated_delta_code(meta.range, context, key);
    high = 1 << 22;
    if (use_base_bound && !exact && meta.N >= 2 && base_end_rank < meta.N) {
      if (auto sep = compact_codec::separator_before_rank(layout.codec, meta.locator, base_end_rank,
                                                          meta.range.locator_prefix())) {
        high = calibrated_delta_code(meta.range, context, *sep);
        bounded = true;
      }
    }
  } else {
    auto projection =
        tree_extent::ds12::projection(meta.range.lower_bound(), meta.range.upper_bound(), 16);
    projection.bits = 22;
    low = projection.code(key);
    high = projection.scale();
    if (use_base_bound && !exact && meta.N >= 2 && base_end_rank < meta.N) {
      if (auto sep = compact_codec::separator_before_rank(layout.codec, meta.locator, base_end_rank,
                                                          meta.range.locator_prefix())) {
        high = projection.code(*sep);
        bounded = true;
      }
    }
  }
  if (bidirectional) {
    art8::check(meta.length_ds && !meta.refined_ds && !meta.obsolete && !next_gap &&
                    !partial_prefix,
                "Bi-Delta planning contract");
    bi_delta::Placements positions;
    bi_delta::Placements tail_candidates;
    DeltaReadPlan out;
    out.bounded = bounded;
    unsigned used = 0;
    const auto cutoff = bi_delta::split_code(meta.N);
    const bool side_tagged = bi_delta::side_tagged();
    for (unsigned i = 0; i < count; ++i) {
      LengthDsEntry entry;
      std::memcpy(&entry, directory.data() + i * stride, sizeof(entry));
      const unsigned bytes = side_tagged ? entry.side_record_bytes() : entry.record_bytes(true);
      if (!entry.published(side_tagged) || !bi_delta::valid_size(bytes) || bytes > tail - used)
        return full(true);
      used += bytes;
      const auto code = entry.code();
      const bool right = side_tagged ? entry.right() : code >= cutoff;
      const auto offset = positions.append(bytes, right);
      const bool matches = exact ? int(code) == low : int(code) >= low && int(code) <= high;
      if (ordered) {
        if (i < ordered->count) {
          if (int(code) < low)
            ordered->before += bytes;
          if (matches)
            ordered->selected += bytes;
          if (i + 1 == ordered->count)
            ordered->cut_verified = used == ordered->bytes;
        } else if (matches) {
          tail_candidates.add_candidate(offset, offset + bytes, right);
        }
      }
      if (matches) {
        positions.add_candidate(offset, offset + bytes, right);
        if (exact && side_tagged) {
          out.newest = {offset, bytes};
          out.point_code = code;
        }
        ++out.candidates;
        if (selected)
          selected(offset, offset + bytes);
      }
    }
    if (used != tail)
      return full(true);
    art8::check(positions.matches(meta.control), "Bi-Delta DS/Control range mismatch");
    set_bi_delta_spans(out, positions.combined(), max_spans == 2);
    if (ordered) {
      DeltaReadPlan tail_plan;
      const auto span = tail_candidates.combined();
      set_bi_delta_spans(tail_plan, span, span.gap.second - span.gap.first >= 512);
      remember_bi_tail(*ordered, tail_plan);
    }
    return out;
  }
  const unsigned fine_low =
      meta.refined_ds && meta.N >= 2
          ? (query_cell ? query_cell->hi
                        : compact_codec::query_rank_cell(layout.codec, meta.locator, key,
                                                         meta.range.locator_prefix())
                              .hi)
          : 0;
  const unsigned fine_high = exact ? fine_low : base_end_rank;
  if (meta.refined_ds) {
    low = low < 0 ? -1 : int(CachedBaseMeta::coarse_code(low));
    high = high < 0 ? -1 : int(CachedBaseMeta::coarse_code(high));
  }
  unsigned learn_index = UINT32_MAX;
  unsigned first = tail, end = 0, previous = 0, last_selected_end = 0;
  unsigned gap = 0, gap_lo = 0, gap_hi = 0, candidates = 0;
  const auto consider_gap = [&](unsigned begin, unsigned end) {
    const auto bytes = end - begin;
    if (bytes > gap) {
      if (next_gap)
        *next_gap = {gap_lo, gap_hi};
      gap = bytes;
      gap_lo = begin;
      gap_hi = end;
    } else if (next_gap && bytes > next_gap->second - next_gap->first) {
      *next_gap = {begin, end};
    }
  };
  bool previous_selected = false;
  const auto obsolete = meta.obsolete ? meta.obsolete->snapshot(count) : std::array<uint64_t, 3>{};
  unsigned obsolete_skipped = 0;
  unsigned running_offset = 0;
  const bool ordered_supported = ordered && meta.length_ds && !layout.fingerprint_ds &&
                                 !meta.refined_ds && !meta.obsolete && !prefix_partial &&
                                 ordered->count && ordered->count <= count;
  for (unsigned i = 0; i < planned_count; ++i) {
    unsigned offset, stored_code;
    bool published;
    if (meta.length_ds) {
      LengthDsEntry entry;
      std::memcpy(&entry, directory.data() + i * stride, sizeof(entry));
      const auto bytes = entry.record_bytes(layout.new_key_bit_ds);
      if (!entry.published() || bytes < Control::Packed::kMinRecordBytes || running_offset > tail ||
          bytes > tail - running_offset)
        return full(true);
      offset = running_offset;
      running_offset += bytes;
      stored_code = entry.code();
      published = true;
    } else {
      const auto entry = CachedBaseMeta::entry(meta, i);
      offset = entry.offset();
      stored_code = entry.code();
      published = entry.published();
    }
    if (!published || offset >= tail || (i == 0 && offset != 0) ||
        (i && offset < previous + Control::Packed::kMinRecordBytes))
      return full(true);
    if (previous_selected) {
      end = offset;
      last_selected_end = offset;
      if (selected)
        selected(previous, offset);
    }
    const bool fine = meta.refined_ds && stored_code >= CachedBaseMeta::FineBase;
    const auto code = fine ? stored_code - CachedBaseMeta::FineBase : stored_code;
    if (fine && code > meta.N)
      return full(true);
    const bool candidate = fine    ? (code >= fine_low && code <= fine_high)
                           : exact ? int(code) == low
                                   : int(code) >= low && int(code) <= high;
    const bool dead =
        meta.obsolete && i < ObsoleteProof::MaxRecords && ((obsolete[i / 64] >> (i % 64)) & 1);
    const bool selected = candidate && !dead;
    if (ordered_supported) {
      if (i < ordered->count) {
        const auto bytes = running_offset - offset;
        if (int(code) < low)
          ordered->before += bytes;
        if (selected)
          ordered->selected += bytes;
        if (i + 1 == ordered->count)
          ordered->cut_verified = running_offset == ordered->bytes;
      } else if (selected) {
        if (!ordered->tail_end)
          ordered->tail_begin = offset;
        ordered->tail_end = running_offset;
      }
    }
    obsolete_skipped += candidate && dead;
    if (selected && meta.refined_ds && !fine && meta.N >= 2 && learn_index == UINT32_MAX)
      learn_index = i;
    if (selected) {
      if (first == tail)
        first = offset;
      else if (max_spans == 2)
        consider_gap(last_selected_end, offset);
      ++candidates;
    }
    previous_selected = selected;
    previous = offset;
  }
  if ((meta.length_ds && running_offset != tail) ||
      tail < previous + Control::Packed::kMinRecordBytes)
    return full(true);
  if (prefix_partial) {
    if ((planned_count && unknown < previous + Control::Packed::kMinRecordBytes) ||
        (!planned_count && unknown != 0))
      return full(true);
    if (previous_selected) {
      end = unknown;
      last_selected_end = unknown;
      if (selected)
        selected(previous, unknown);
    }
    if (first == tail)
      first = unknown;
    else if (max_spans == 2)
      consider_gap(last_selected_end, unknown);
    end = tail;
    candidates += count - planned_count;
  } else if (previous_selected) {
    end = tail;
    if (selected)
      selected(previous, tail);
  }
  DeltaReadPlan out;
  out.bounded = bounded;
  out.candidates = candidates;
  out.learn_index = learn_index;
  out.obsolete_skipped = obsolete_skipped;
  out.partial = prefix_partial;
  out.unknown_bytes = prefix_partial ? tail - unknown : 0;
  if (first >= end)
    return out;
  if (gap && max_spans == 2) {
    out.spans[0] = {first, gap_lo};
    out.spans[1] = {gap_hi, end};
    out.size = 2;
  } else {
    out.spans[0] = {first, end};
    out.size = 1;
  }
  for (unsigned i = 0; i < out.size; ++i)
    out.bytes += out.spans[i].second - out.spans[i].first;
  return out;
}

} // namespace index_bench::art_ra
