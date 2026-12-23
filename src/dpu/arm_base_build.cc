#include "../common/protocol.h"
#include "lz4.h"
#include "../common/base_prefix_frame.h"
#include "../common/base_rank_record.h"
#include "../common/bi_delta_replica.h"

#include <algorithm>
#include <atomic>
#include <array>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <numeric>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

extern "C" bool dpa_prefill_read_blob(void *, uint64_t, unsigned, void *);
extern "C" bool dpa_prefill_validate_records(const uint8_t *, unsigned, bool);
extern "C" uint32_t dpa_base_frame_crc(const uint8_t *, unsigned);
extern "C" bool dpa_prefill_read_batch(void *, const DpaPrefillRead *, unsigned);
extern "C" bool dpa_order_prefilled_delta(const DpaDeltaCacheEntry *, const uint8_t *, uint8_t *,
                                          bool);
namespace bi_delta = index_bench::art_ra::bi_delta;

extern "C" uint32_t dpa_base_control_generation(uint64_t word) {
  return bi_delta::replica_generation(word);
}

namespace {
using Clock = std::chrono::steady_clock;

uint64_t ns_since(Clock::time_point start) {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
}

enum class BaseRead { Ready, Stale, Error };
const uint64_t BaseIdentityMask = bi_delta::identity_mask();

bool valid_base_source(const DpaBaseExtent &extent, uint32_t begin, uint32_t length) {
  return extent.address && extent.meta_bytes && extent.base_bytes && extent.base_bytes <= 32768 &&
         begin <= extent.base_bytes && length <= extent.base_bytes - begin &&
         extent.address <= UINT64_MAX - extent.meta_bytes - extent.base_bytes;
}

BaseRead read_base(void *dma, const DpaBaseExtent &extent, uint64_t control, uint8_t *bytes,
                   DpaBaseBuildStats &stats, uint32_t begin = 0, uint32_t length = 0) {
  if (!length)
    length = extent.base_bytes;
  if (!valid_base_source(extent, begin, length))
    return BaseRead::Error;
  auto read = [&](uint64_t address, uint32_t length, void *dst) {
    const auto start = Clock::now();
    const bool ok = dpa_prefill_read_blob(dma, address, length, dst);
    stats.source_dma_ns += ns_since(start);
    if (ok)
      stats.source_dma_B += length;
    return ok;
  };
  uint64_t before = 0, after = 0;
  if (!read(extent.address, sizeof(before), &before))
    return BaseRead::Error;
  if ((before & BaseIdentityMask) != (control & BaseIdentityMask))
    return BaseRead::Stale;
  if (!read(extent.address + extent.meta_bytes + begin, length, bytes) ||
      !read(extent.address, sizeof(after), &after))
    return BaseRead::Error;
  return (after & BaseIdentityMask) == (before & BaseIdentityMask) ? BaseRead::Ready
                                                                   : BaseRead::Stale;
}

uint32_t base_generation(uint64_t control) { return bi_delta::replica_generation(control); }

struct BaseCandidate {
  size_t first, last;
  uint64_t control, requested_bytes;
  DpaBaseExtent extent;
  bool single_visit, hot_successor, without_sample;
  uint32_t source_begin = 0, source_end = 0;
  uint32_t retained_begin = 0, retained_end = 0;

  uint32_t source_size() const {
    return source_end ? source_end - source_begin : extent.base_bytes;
  }
};

struct BaseSpanRead {
  const BaseCandidate *candidate;
  uint8_t *destination;
  uint64_t before = 0, after = 0;
  bool ready = false;
};

bool read_small_base_spans(void *dma, std::span<BaseSpanRead> spans, DpaBaseBuildStats &stats) {
  std::array<DpaPrefillRead, DpaPrefillDmaLanes> reads;
  const auto transfer = [&](unsigned count) {
    if (!count)
      return true;
    const auto start = Clock::now();
    const bool ok = dpa_prefill_read_batch(dma, reads.data(), count);
    stats.source_dma_ns += ns_since(start);
    if (ok)
      for (unsigned i = 0; i < count; ++i)
        stats.source_dma_B += reads[i].length;
    return ok;
  };
  unsigned count = 0;
  for (auto &span : spans) {
    const auto &c = *span.candidate;
    if (!valid_base_source(c.extent, c.source_begin, c.source_size()))
      return false;
    reads[count++] = {c.extent.address, sizeof(span.before), &span.before, 1};
  }
  if (!transfer(count))
    return false;
  count = 0;
  for (auto &span : spans) {
    const auto &c = *span.candidate;
    span.ready = (span.before & BaseIdentityMask) == (c.control & BaseIdentityMask);
    if (span.ready)
      reads[count++] = {c.extent.address + c.extent.meta_bytes + c.source_begin, c.source_size(),
                        span.destination, 1};
  }
  if (!transfer(count))
    return false;
  count = 0;
  for (auto &span : spans)
    if (span.ready)
      reads[count++] = {span.candidate->extent.address, sizeof(span.after), &span.after, 1};
  if (!transfer(count))
    return false;
  for (auto &span : spans)
    span.ready = span.ready && (span.before & BaseIdentityMask) == (span.after & BaseIdentityMask);
  return true;
}

struct BaseSpanExpansion {
  size_t candidate = 0;
  uint32_t begin = 0, end = 0;
  uint64_t demand_gain = 0, estimated_charge = 0;
};

uint64_t estimated_hot_span_charge(uint32_t source_bytes) {
  // The V16 Scan50 window used about half of the original bytes after LZ4
  // and the frame directory. Actual encoded sizes still enforce the pool.
  return (uint64_t(source_bytes) * 53 + 99) / 100 + sizeof(DpaBaseExtent) + sizeof(uint32_t);
}

void select_hot_base_span(BaseCandidate &item, std::span<const DpaBaseHeatSummary> samples,
                          BaseSpanExpansion *expansion = nullptr) {
  std::vector<uint16_t> starts;
  std::vector<const DpaBaseHeatSummary *> by_end;
  starts.reserve(samples.size());
  by_end.reserve(samples.size());
  for (const auto &range : samples) {
    starts.push_back(range.begin);
    by_end.push_back(&range);
  }
  std::sort(starts.begin(), starts.end());
  starts.erase(std::unique(starts.begin(), starts.end()), starts.end());
  std::sort(by_end.begin(), by_end.end(),
            [](const auto *a, const auto *b) { return a->end < b->end; });

  uint64_t best_demand = item.requested_bytes;
  uint32_t best_size = item.extent.base_bytes;
  for (const auto begin : starts) {
    uint64_t demand = 0;
    for (const auto *range : by_end) {
      if (range->begin < begin)
        continue;
      demand += range->requested_bytes;
      const auto size = uint32_t(range->end) - begin;
      const auto left = demand * best_size;
      const auto right = best_demand * size;
      if (left > right || (left == right && demand > best_demand)) {
        best_demand = demand;
        best_size = size;
        item.source_begin = begin;
        item.source_end = range->end;
      }
    }
  }
  item.requested_bytes = best_demand;
  if (!expansion || best_size == item.extent.base_bytes)
    return;
  const auto old_charge = estimated_hot_span_charge(best_size);
  for (const auto begin : starts) {
    if (begin > item.source_begin)
      break;
    uint64_t demand = 0;
    for (const auto *range : by_end) {
      if (range->begin < begin)
        continue;
      demand += range->requested_bytes;
      if (range->end < item.source_end || demand <= best_demand)
        continue;
      const auto charge = estimated_hot_span_charge(uint32_t(range->end) - begin) - old_charge;
      if (!charge)
        continue;
      const auto gain = demand - best_demand;
      if (!expansion->demand_gain ||
          gain * expansion->estimated_charge > expansion->demand_gain * charge) {
        expansion->begin = begin;
        expansion->end = range->end;
        expansion->demand_gain = gain;
        expansion->estimated_charge = charge;
      }
    }
  }
}

struct OnlineBaseSamples {
  struct Predecessor {
    uint64_t address, heat = 0;
  };
  struct PublishedHeat {
    uint64_t heat = 0;
    bool without_sample = false;
  };
  uint64_t epoch = 0;
  unsigned cn_count = 0, seen = 0, round = 0;
  bool full_heat = false, refill_misses = false, ranked = false;
  bool retain_heat = false, inherit_heat = false;
  std::map<uint64_t, Predecessor> predecessors;
  std::map<uint64_t, PublishedHeat> published_heat;
  size_t next_candidate = 0;
  std::vector<DpaBaseHeatSummary> ranges;
  std::vector<BaseCandidate> candidates;
  std::vector<std::pair<uint64_t, uint32_t>> retired;
};

struct Lz4BaseImage {
  unsigned base_records = 0;
  uint32_t raw_begin = 0;
  std::vector<uint8_t> bytes;
  std::vector<uint32_t> raw_ends;
  std::vector<uint32_t> encoded_ends;
};

bool append_lz4_base_frame(const uint8_t *raw, std::span<const uint32_t> positions,
                           std::array<char, 65536> &scratch, std::array<uint8_t, 32768> &sanitized,
                           Lz4BaseImage &image, bool frame_crc) {
  const auto lo = positions.front();
  const auto end = positions.back();
  const auto *data = raw + lo;
  uint32_t checksum = 0;
  if (frame_crc) {
    std::memcpy(sanitized.data(), data, end - lo);
    for (auto offset : positions.first(positions.size() - 1))
      std::memset(sanitized.data() + offset - lo + 4, 0, 4);
    data = sanitized.data();
    checksum = dpa_base_frame_crc(data, end - lo);
  }
  const auto zipped = LZ4_compress_default(reinterpret_cast<const char *>(data), scratch.data(),
                                           end - lo, scratch.size());
  if (zipped <= 0)
    return false;
  const DpaBaseFrameHeader frame{end - lo, uint32_t(zipped) |
                                               (frame_crc ? uint32_t(DpaBaseFrameChecksum) : 0)};
  const auto *header = reinterpret_cast<const uint8_t *>(&frame);
  image.bytes.insert(image.bytes.end(), header, header + sizeof(frame));
  if (frame_crc) {
    const auto *field = reinterpret_cast<const uint8_t *>(&checksum);
    image.bytes.insert(image.bytes.end(), field, field + sizeof(checksum));
  }
  image.bytes.insert(image.bytes.end(), scratch.data(), scratch.data() + zipped);
  image.raw_ends.push_back(end);
  image.encoded_ends.push_back(image.bytes.size());
  return true;
}

bool encode_lz4_base(const uint8_t *raw, const std::vector<uint32_t> &positions,
                     size_t records_per_frame, std::array<char, 65536> &scratch,
                     Lz4BaseImage &image, bool frame_crc, uint32_t raw_begin = 0,
                     uint32_t retained_begin = 0, uint32_t retained_end = 0) {
  std::array<uint8_t, 32768> sanitized;
  image.raw_begin = raw_begin;
  image.bytes.clear();
  image.raw_ends.clear();
  image.base_records = positions.empty() ? 0 : positions.size() - 1;
  image.encoded_ends.assign(1, 0);
  const auto records = positions.size() - 1;
  const auto offsets = std::span<const uint32_t>(positions);
  const auto append_range = [&](size_t begin, size_t end) {
    for (size_t first = begin; first < end; first += records_per_frame) {
      const auto stop = std::min(first + records_per_frame, end);
      if (!append_lz4_base_frame(raw, offsets.subspan(first, stop - first + 1), scratch, sanitized,
                                 image, frame_crc))
        return false;
    }
    return true;
  };
  if (retained_end) {
    if (retained_begin < raw_begin || retained_end <= retained_begin ||
        retained_end - raw_begin > offsets.back())
      return false;
    const auto begin = std::lower_bound(offsets.begin(), offsets.end(), retained_begin - raw_begin);
    const auto end = std::lower_bound(begin, offsets.end(), retained_end - raw_begin);
    if (begin == offsets.end() || end == offsets.end() || *begin != retained_begin - raw_begin ||
        *end != retained_end - raw_begin)
      return false;
    const auto lo = begin - offsets.begin(), hi = end - offsets.begin();
    // The original interval retains its frame starts and its short last frame.
    if (!append_range(0, lo) || !append_range(lo, hi) || !append_range(hi, records))
      return false;
  } else if (!append_range(0, records)) {
    return false;
  }
  if (raw_begin)
    for (auto &end : image.raw_ends)
      end += raw_begin;
  return true;
}

uint64_t sample_lz4_savings(std::span<const DpaBaseHeatSummary> samples, const Lz4BaseImage &image,
                            bool accumulate, bool weight_visits = false) {
  uint64_t saved = 0;
  for (const auto &sample : samples) {
    if (sample.begin == sample.end || sample.begin < image.raw_begin ||
        sample.end > image.raw_ends.back())
      continue;
    const auto first = std::upper_bound(image.raw_ends.begin(), image.raw_ends.end(), sample.begin);
    const auto last = std::lower_bound(first, image.raw_ends.end(), sample.end);
    const auto wire = image.encoded_ends[last - image.raw_ends.begin() + 1] -
                      image.encoded_ends[first - image.raw_ends.begin()];
    const auto raw = uint32_t(sample.end) - sample.begin;
    if (wire < raw) {
      saved += uint64_t(raw - wire) * (weight_visits ? sample.visits : 1);
      if (!accumulate)
        break;
    }
  }
  return saved;
}

size_t charge_lz4(const Lz4BaseImage &image) {
  return image.bytes.size() + sizeof(DpaBaseExtent) +
         image.raw_ends.size() * (sizeof(DpaScanCorpusFrame) + sizeof(uint32_t));
}

std::array<size_t, 2> repeated_base_endpoints(std::span<const DpaBaseHeatSummary> samples,
                                              std::span<const uint32_t> positions,
                                              size_t frame_records) {
  struct Endpoint {
    size_t rank;
    unsigned reports;
    uint64_t visits;
  };
  if (samples.size() < 2)
    return {};
  std::vector<Endpoint> endpoints;
  endpoints.reserve(2 * samples.size());
  // Full heat reports retain one representative interval per CN.
  for (const auto &sample : samples) {
    for (uint32_t offset : {uint32_t(sample.begin), uint32_t(sample.end)}) {
      const auto it = std::lower_bound(positions.begin(), positions.end(), offset);
      if (it == positions.end() || *it != offset || it == positions.end() - 1)
        continue;
      const size_t rank = it - positions.begin();
      if (rank % frame_records == 0)
        continue;
      auto hit = std::find_if(endpoints.begin(), endpoints.end(),
                              [rank](const auto &e) { return e.rank == rank; });
      if (hit == endpoints.end())
        endpoints.push_back({rank, 1, sample.visits});
      else {
        ++hit->reports;
        hit->visits += sample.visits;
      }
    }
  }
  std::erase_if(endpoints, [](const auto &e) { return e.reports < 2; });
  std::sort(endpoints.begin(), endpoints.end(), [](const auto &a, const auto &b) {
    return a.visits != b.visits ? a.visits > b.visits : a.rank < b.rank;
  });
  std::array<size_t, 2> cuts{};
  for (size_t i = 0; i < std::min(cuts.size(), endpoints.size()); ++i)
    cuts[i] = endpoints[i].rank;
  return cuts;
}

bool split_lz4_base_frame(const uint8_t *raw, std::span<const uint32_t> positions,
                          size_t frame_records, std::span<const size_t> cuts,
                          std::array<char, 65536> &scratch, Lz4BaseImage &image, bool frame_crc) {
  const auto frame = cuts.front() / frame_records;
  auto first = frame * frame_records;
  const auto stop = std::min(first + frame_records, positions.size() - 1);
  std::array<uint8_t, 32768> sanitized;
  Lz4BaseImage pieces;
  pieces.encoded_ends.push_back(0);
  for (auto cut : cuts) {
    if (!append_lz4_base_frame(raw, positions.subspan(first, cut - first + 1), scratch, sanitized,
                               pieces, frame_crc))
      return false;
    first = cut;
  }
  if (!append_lz4_base_frame(raw, positions.subspan(first, stop - first + 1), scratch, sanitized,
                             pieces, frame_crc))
    return false;

  const auto begin = image.encoded_ends[frame];
  const auto end = image.encoded_ends[frame + 1];
  image.bytes.erase(image.bytes.begin() + begin, image.bytes.begin() + end);
  image.bytes.insert(image.bytes.begin() + begin, pieces.bytes.begin(), pieces.bytes.end());
  const auto delta = int64_t(pieces.bytes.size()) - int64_t(end - begin);
  for (size_t i = frame + 1; i < image.encoded_ends.size(); ++i)
    image.encoded_ends[i] = uint32_t(int64_t(image.encoded_ends[i]) + delta);
  for (auto &offset : pieces.encoded_ends)
    offset += begin;
  image.encoded_ends.insert(image.encoded_ends.begin() + frame + 1, pieces.encoded_ends.begin() + 1,
                            pieces.encoded_ends.end() - 1);
  image.raw_ends.insert(image.raw_ends.begin() + frame, pieces.raw_ends.begin(),
                        pieces.raw_ends.end() - 1);
  return true;
}

unsigned choose_base_frame_splits(const uint8_t *raw, std::span<const uint32_t> positions,
                                  size_t frame_records, std::array<size_t, 2> cuts,
                                  std::array<char, 65536> &scratch,
                                  std::span<const DpaBaseHeatSummary> samples, Lz4BaseImage &image,
                                  bool frame_crc) {
  const auto saved = sample_lz4_savings(samples, image, true, true);
  auto best_density = double(saved) / charge_lz4(image);
  unsigned chosen = 0;
  Lz4BaseImage best;
  const auto consider = [&](std::span<const size_t> trial_cuts) {
    auto trial = image;
    if (trial_cuts.size() == 2 &&
        trial_cuts.front() / frame_records != trial_cuts.back() / frame_records) {
      // Replace the later frame first so the earlier frame's index remains valid.
      if (!split_lz4_base_frame(raw, positions, frame_records, trial_cuts.last(1), scratch, trial,
                                frame_crc) ||
          !split_lz4_base_frame(raw, positions, frame_records, trial_cuts.first(1), scratch, trial,
                                frame_crc))
        return;
    } else if (!split_lz4_base_frame(raw, positions, frame_records, trial_cuts, scratch, trial,
                                     frame_crc)) {
      return;
    }
    const auto trial_saved = sample_lz4_savings(samples, trial, true, true);
    const auto density = double(trial_saved) / charge_lz4(trial);
    if (trial_saved > saved && density > best_density) {
      best_density = density;
      best = std::move(trial);
      chosen = trial_cuts.size();
    }
  };
  const auto endpoints = std::span<const size_t>(cuts);
  consider(endpoints.first(1));
  if (cuts[1]) {
    consider(endpoints.last(1));
    std::sort(cuts.begin(), cuts.end());
    consider(endpoints);
  }
  if (chosen)
    image = std::move(best);
  return chosen;
}

void base_record_positions(const uint8_t *data, unsigned bytes, std::vector<uint32_t> &positions) {
  positions.assign(1, 0);
  for (uint32_t pos = 0; pos < bytes;) {
    uint16_t key_bytes, value_bytes;
    std::memcpy(&key_bytes, data + pos, sizeof(key_bytes));
    std::memcpy(&value_bytes, data + pos + 2, sizeof(value_bytes));
    pos += (8u + key_bytes + value_bytes + 7u) & ~7u;
    positions.push_back(pos);
  }
}

struct RecyclePlacement {
  unsigned directory_capacity;
  // Ordered by size, then offset. Each selected extent receives one hole.
  std::set<std::pair<uint32_t, uint32_t>> holes;
  std::map<uint64_t, uint32_t> offsets;
};

struct ScoredBase {
  DpaBaseExtent extent;
  Lz4BaseImage image;
  uint64_t saved;
  size_t charge;
  OnlineBaseSamples::PublishedHeat heat;
};

bool better_savings_density(const ScoredBase &a, const ScoredBase &b) {
  const auto left = a.saved * b.charge;
  const auto right = b.saved * a.charge;
  return left != right ? left > right : a.extent.address < b.extent.address;
}

bool append_ds_only(DpaHotDeltaBuild &out, std::vector<DpaOrderedDeltaView> &directory,
                    std::vector<uint8_t> &prefixes, DpaHotDeltaRefreshSource source,
                    const uint8_t *descriptors, unsigned region) {
  const auto bytes = 2 * source.view.records;
  const auto charge = sizeof(DpaOrderedDeltaView) + bytes;
  if (!bytes || charge > out.ds_only_reserve || out.ds_only_bytes > out.ds_only_reserve - charge ||
      directory.size() >= 65536)
    return false;
  source.view.offset = region;
  source.view.reserved = DpaOrderedDeltaDsOnly | (uint32_t(prefixes.size() / 2) + 1);
  source.body_crc = 0;
  source.ds_crc = dpa_base_frame_crc(descriptors, bytes);
  prefixes.insert(prefixes.end(), descriptors, descriptors + bytes);
  directory.push_back(source.view);
  if (out.refresh_count < out.refresh_capacity)
    out.refresh_sources[out.refresh_count++] = source;
  out.ds_only_bytes += charge;
  ++out.ds_only_extents;
  return true;
}

bool fits_delta_image(const DpaHotDeltaBuild &out, unsigned body_end, size_t metadata) {
  if (out.catalog_capacity)
    return body_end <= dpa_shared_delta_body_limit(out.capacity) &&
           metadata <= out.catalog_capacity;
  return uint64_t(body_end) + metadata <= out.capacity - out.ds_only_reserve + out.ds_only_bytes;
}

bool fits_delta_catalog(const DpaHotDeltaBuild &out, size_t metadata) {
  return !out.catalog_capacity || metadata <= out.catalog_capacity;
}

void delta_catalog_patch(const std::vector<DpaOrderedDeltaView> &directory,
                         const std::vector<uint8_t> &ds_prefixes,
                         std::span<const DpaHotDeltaRefreshSource> sources,
                         std::vector<DpaOrderedDeltaView> &patch, std::vector<uint8_t> &patch_ds) {
  std::vector<DpaOrderedDeltaView> previous;
  previous.reserve(sources.size());
  for (const auto &source : sources)
    if (source.view.records)
      previous.push_back(source.view);
  std::sort(previous.begin(), previous.end(),
            [](const auto &a, const auto &b) { return a.extent < b.extent; });
  auto old = previous.begin();
  const auto remove = [&](const auto &view) { patch.push_back({view.extent, 0, 0, 0, 0, 0}); };
  for (auto entry : directory) {
    while (old != previous.end() && old->extent < entry.extent)
      remove(*old++);
    const auto ds_only = entry.reserved & DpaOrderedDeltaDsOnly;
    if (old != previous.end() && old->extent == entry.extent) {
      const auto &prior = *old++;
      // Published descriptors for a cut of the same generation never
      // change. Shared body offsets survive the cut unchanged.
      if (prior.generation == entry.generation && prior.records == entry.records &&
          prior.bytes == entry.bytes && (prior.reserved & DpaOrderedDeltaDsOnly) == ds_only &&
          (ds_only || prior.offset == entry.offset))
        continue;
    }
    const auto first = 2 * size_t(dpa_ordered_delta_ds_start(entry.reserved) - 1);
    const auto bytes = 2 * size_t(entry.records);
    entry.reserved = ds_only | uint32_t(patch_ds.size() / 2 + 1);
    patch_ds.insert(patch_ds.end(), ds_prefixes.data() + first, ds_prefixes.data() + first + bytes);
    patch.push_back(entry);
  }
  while (old != previous.end())
    remove(*old++);
}

bool write_delta_catalog(DpaHotDeltaBuild &out, uint64_t epoch, unsigned region, unsigned used,
                         std::vector<DpaOrderedDeltaView> &directory,
                         const std::vector<uint8_t> &ds_prefixes, DpaHotDeltaDirectory *deferred,
                         std::span<const DpaHotDeltaRefreshSource> previous = {},
                         size_t retained_metadata = 0) {
  std::sort(directory.begin(), directory.end(),
            [](const auto &a, const auto &b) { return a.extent < b.extent; });
  const auto offset = out.catalog_capacity ? out.catalog_offset : region + used;
  std::span<const DpaOrderedDeltaView> view = directory;
  std::span<const uint8_t> descriptors = ds_prefixes;
  out.full_catalog_bytes = view.size_bytes() + descriptors.size() + retained_metadata;
  std::vector<DpaOrderedDeltaView> patch;
  std::vector<uint8_t> patch_ds;
  uint32_t patch_flag = 0;
  if (out.sparse_catalog) {
    delta_catalog_patch(directory, ds_prefixes, previous, patch, patch_ds);
    const auto bytes = patch.size() * sizeof(DpaOrderedDeltaView) + patch_ds.size();
    const bool partial = out.refresh_shards > 1 || out.demand_filter;
    if (partial && (patch.size() > 65536 || bytes > out.catalog_capacity))
      return false;
    if (patch.size() <= 65536 && (partial || bytes < out.full_catalog_bytes)) {
      view = patch;
      descriptors = patch_ds;
      patch_flag = DpaHotDeltaCatalogPatch;
    }
  }
  const DpaHotDeltaDirectory header{epoch, offset, patch_flag | uint32_t(view.size())};
  auto *dest = out.image + (out.catalog_capacity ? offset : used);
  if (!view.empty())
    std::memcpy(dest, view.data(), view.size_bytes());
  if (!descriptors.empty())
    std::memcpy(dest + view.size_bytes(), descriptors.data(), descriptors.size());
  if (deferred) {
    *deferred = header;
  } else {
    std::memset(out.image, 0, DpaHotDeltaPayloadStart);
    std::memcpy(out.image, &header, sizeof(header));
  }
  out.catalog_bytes = view.size_bytes() + descriptors.size();
  out.image_bytes = used + out.full_catalog_bytes;
  out.extents = directory.size() + out.retained_extents;
  return true;
}

bool read_delta_payloads(void *dma, const DpaPrefillRead *reads, unsigned count) {
  for (unsigned first = 0; first < count; first += DpaPrefillDmaLanes) {
    const auto size = std::min(unsigned(DpaPrefillDmaLanes), count - first);
    if (!dpa_prefill_read_batch(dma, reads + first, size))
      return false;
  }
  return true;
}

bool build_hot_delta(void *dma, const std::vector<BaseCandidate> &ranked, uint64_t epoch,
                     DpaHotDeltaBuild &out) {
  static_assert(sizeof(DpaOrderedDeltaView) == 24);
  const auto start = Clock::now();
  if (!out.image || out.capacity < DpaHotDeltaPayloadStart ||
      out.ds_only_reserve > out.capacity - DpaHotDeltaPayloadStart)
    return false;
  const bool live_prefix = out.mode == DpaLiveDeltaWithDs || out.mode == DpaLiveDeltaFreshPlan;
  const bool cache_ds = out.mode == DpaCapturedDeltaWithDs || out.mode == DpaLiveDeltaWithDs;
  const bool bidirectional = bi_delta::enabled();
  if (bidirectional && (!live_prefix || !out.new_key_bit_ds))
    return false;
  struct Item {
    DpaDeltaCacheEntry entry{};
    uint64_t control = 0;
    uint32_t descriptor_bytes = 0;
    bi_delta::PublishedCut cut{};
    std::array<uint8_t, 8 + 2 * DpaMaxChunks> descriptors;
  };
  std::vector<DpaOrderedDeltaView> directory;
  std::vector<uint8_t> ds_prefixes;
  unsigned used = DpaHotDeltaPayloadStart;
  unsigned grown_prefixes = 0, extended_prefixes = 0;
  uint64_t extra_prefix_bytes = 0;
  for (size_t next = 0; next < ranked.size();) {
    std::array<Item, DpaPrefillDmaLanes> batch{};
    std::array<DpaPrefillRead, 2 * DpaPrefillDmaLanes> payload_reads{};
    std::array<DpaPrefillRead, DpaPrefillDmaLanes> ds_reads{};
    unsigned lanes = 0;
    for (; next < ranked.size() && lanes < DpaPrefillDmaLanes; ++next) {
      const auto &candidate = ranked[next];
      const auto &e = candidate.extent;
      const uint64_t control = candidate.control;
      const unsigned bytes = bi_delta::replica_tail(control);
      const unsigned records = bi_delta::replica_count(control);
      if (directory.size() >= 65536)
        break;
      if ((control >> 62) != 1 || !e.generation || records > DpaMaxChunks ||
          bytes > DpaDeltaCapacity || bytes < 24 * records || e.meta_bytes < 8 + 2 * records ||
          e.base_bytes > 32768 ||
          e.address > UINT64_MAX - e.meta_bytes - e.base_bytes - DpaDeltaCapacity)
        continue;
      if (!live_prefix && (!records || bytes < out.min_tail))
        continue;
      auto &item = batch[lanes];
      item.entry = {e.address,       uint32_t(e.generation), 0,
                    uint16_t(bytes), uint16_t(records),      e.meta_bytes + e.base_bytes};
      item.control = control;
      const unsigned ds_bytes =
          live_prefix ? std::min<unsigned>(8 + 2 * DpaMaxChunks, e.meta_bytes) : 8 + 2 * records;
      item.descriptor_bytes = ds_bytes;
      ds_reads[lanes] = {e.address, ds_bytes, item.descriptors.data(), 1};
      ++lanes;
    }
    if (!lanes)
      break;
    if (!dpa_prefill_read_batch(dma, ds_reads.data(), lanes))
      return false;

    std::array<Item *, DpaPrefillDmaLanes> prepared{};
    unsigned count = 0, payload_count = 0, staged = used;
    size_t staged_ds = ds_prefixes.size();
    for (unsigned i = 0; i < lanes; ++i) {
      auto &item = batch[i];
      auto &e = item.entry;
      uint64_t current = 0;
      std::memcpy(&current, item.descriptors.data(), sizeof(current));
      out.dma_bytes += ds_reads[i].length;
      const unsigned tail = bi_delta::replica_tail(current);
      const unsigned records = bi_delta::replica_count(current);
      if ((current & BaseIdentityMask) != (item.control & BaseIdentityMask) || tail < e.bytes ||
          records < e.records || tail > DpaDeltaCapacity || records > DpaMaxChunks ||
          (live_prefix && 8 + 2 * records > ds_reads[i].length)) {
        ++out.stale;
        continue;
      }
      grown_prefixes += tail > e.bytes || records > e.records;
      if (live_prefix) {
        unsigned published = 0, bytes = 0;
        while (published < records) {
          uint16_t word = 0;
          std::memcpy(&word, item.descriptors.data() + 8 + 2 * published, 2);
          const auto length = bi_delta::replica_slot_bytes(word, out.new_key_bit_ds);
          if (!bi_delta::replica_published(word) || length < 24 || length > tail - bytes)
            break;
          bytes += length;
          ++published;
        }
        if (!published || bytes < out.min_tail)
          continue;
        if (bytes > e.bytes) {
          ++extended_prefixes;
          extra_prefix_bytes += bytes - e.bytes;
        }
        e.records = published;
        e.bytes = bytes;
        if (bidirectional) {
          item.cut = bi_delta::published_cut(item.descriptors.data() + 8, published, bytes);
          if (item.cut.records != published || item.cut.bytes != bytes ||
              !bi_delta::cut_fits_control(item.cut, current))
            return false;
          item.control = bi_delta::make(e.generation, 1, bytes, published, item.cut.left_bytes);
        } else {
          item.control = (current & ~uint64_t(UINT32_MAX)) | (uint64_t(published) << 22) | bytes;
        }
      }
      const unsigned padded = (e.bytes + 63) & ~63u;
      const unsigned replica_ds = cache_ds ? 2 * e.records : 0;
      if (directory.size() + count >= 65536)
        continue;
      const size_t metadata =
          staged_ds + replica_ds + (directory.size() + count + 1) * sizeof(DpaOrderedDeltaView);
      if (!fits_delta_image(out, staged + padded, metadata)) {
        if (cache_ds && fits_delta_catalog(out, metadata) &&
            append_ds_only(out, directory, ds_prefixes,
                           {{e.extent, e.generation, 0, e.records, e.bytes, 0},
                            e.delta_offset,
                            item.descriptor_bytes,
                            0,
                            0},
                           item.descriptors.data() + 8, 0))
          staged_ds += replica_ds;
        continue;
      }
      e.offset = staged;
      prepared[count] = &item;
      ++count;
      if (bidirectional) {
        if (item.cut.left_bytes)
          payload_reads[payload_count++] = {e.extent + e.delta_offset, item.cut.left_bytes,
                                            out.image + staged, 1};
        if (item.cut.right_bytes())
          payload_reads[payload_count++] = {
              e.extent + e.delta_offset + DpaDeltaCapacity - item.cut.right_bytes(),
              item.cut.right_bytes(), out.image + staged + item.cut.left_bytes, 1};
      } else {
        payload_reads[payload_count++] = {e.extent + e.delta_offset, e.bytes, out.image + staged,
                                          1};
      }
      staged += padded;
      staged_ds += replica_ds;
    }
    if (payload_count && !read_delta_payloads(dma, payload_reads.data(), payload_count))
      return false;
    for (unsigned i = 0; i < count; ++i) {
      auto &item = *prepared[i];
      const auto &e = item.entry;
      out.dma_bytes += e.bytes;
      auto *data = out.image + e.offset;
      if (bidirectional &&
          !bi_delta::restore_slot_order(data, item.descriptors.data() + 8, item.cut))
        return false;
      // Only the contiguous, published cut is included in the replica.
      std::memcpy(item.descriptors.data(), &item.control, sizeof(item.control));
      if (!dpa_prefill_validate_records(data, e.bytes, out.new_key_bit_ds) ||
          !dpa_order_prefilled_delta(&e, item.descriptors.data(), data, out.new_key_bit_ds)) {
        ++out.invalid;
        continue;
      }
      if (used != e.offset)
        std::memmove(out.image + used, data, e.bytes);
      const unsigned padded = (e.bytes + 63) & ~63u;
      std::memset(out.image + used + e.bytes, 0, padded - e.bytes);
      uint32_t ds_start = 0;
      if (cache_ds) {
        ds_start = ds_prefixes.size() / 2 + 1;
        const auto *ds = item.descriptors.data() + 8;
        ds_prefixes.insert(ds_prefixes.end(), ds, ds + 2 * e.records);
      }
      directory.push_back({e.extent, e.generation, used, e.records, e.bytes, ds_start});
      if (out.refresh_count < out.refresh_capacity) {
        const auto crc = dpa_base_frame_crc(out.image + used, e.bytes);
        const auto ds_crc = dpa_base_frame_crc(item.descriptors.data() + 8, 2 * e.records);
        out.refresh_sources[out.refresh_count++] = {directory.back(), e.delta_offset,
                                                    item.descriptor_bytes, crc, ds_crc};
      }
      used += padded;
      out.payload_bytes += e.bytes;
    }
  }
  std::fprintf(stderr, "art_ra_arm_growing_delta prefixes=%u extended=%u extra_B=%llu\n",
               grown_prefixes, extended_prefixes,
               static_cast<unsigned long long>(extra_prefix_bytes));
  if (!write_delta_catalog(out, epoch, 0, used, directory, ds_prefixes,
                           out.catalog_capacity ? &out.initial_catalog : nullptr))
    return false;
  out.build_ns = ns_since(start);
  return true;
}

uint16_t delta_descriptor(std::span<const uint8_t> wire, unsigned index) {
  uint16_t raw;
  std::memcpy(&raw, wire.data() + 8 + 2 * index, sizeof(raw));
  return raw;
}

bool newer_delta_cut(const DpaOrderedDeltaView &prior, std::span<const uint8_t> wire,
                     DpaOrderedDeltaView &next, bool new_key_bit_ds, bool carry_complete) {
  uint64_t control;
  if (wire.size() < sizeof(control) || bool(prior.records) != bool(prior.bytes) ||
      (!prior.records && !carry_complete))
    return false;
  std::memcpy(&control, wire.data(), sizeof(control));
  const unsigned reserved = bi_delta::replica_count(control);
  const unsigned tail = bi_delta::replica_tail(control);
  if ((control >> 62) != 1 || bi_delta::replica_generation(control) != prior.generation ||
      reserved < prior.records || reserved > DpaMaxChunks || tail < prior.bytes ||
      tail > DpaDeltaCapacity || wire.size() < 8 + 2 * reserved ||
      (!carry_complete && (reserved == prior.records || tail == prior.bytes)))
    return false;
  unsigned count = 0, bytes = 0;
  for (; count < reserved; ++count) {
    const auto raw = delta_descriptor(wire, count);
    const unsigned length = bi_delta::replica_slot_bytes(raw, new_key_bit_ds);
    if (!bi_delta::replica_published(raw) || length < 24 || length > tail - bytes)
      break;
    bytes += length;
    if (count + 1 == prior.records && bytes != prior.bytes)
      return false;
  }
  if (count < prior.records || (count == prior.records && !carry_complete) ||
      (count == reserved && bytes != tail))
    return false;
  next = {prior.extent, prior.generation, 0, uint16_t(count), uint16_t(bytes), 0};
  return true;
}

unsigned delta_record_slot_bytes(const uint8_t *data, bool marked_delta) {
  uint16_t key, value;
  std::memcpy(&key, data, 2);
  std::memcpy(&value, data + 2, 2);
  const unsigned bytes = 8u + key + value;
  return marked_delta ? marked_delta_slot_bytes(bytes) : (bytes + 7u) & ~7u;
}

std::string_view delta_record_key(const uint8_t *data) {
  uint16_t bytes;
  std::memcpy(&bytes, data, 2);
  return {reinterpret_cast<const char *>(data + 8), bytes};
}

// The source lists have disjoint allocation lifetimes. A stable merge keeps
// prior versions before new versions of the same key.
bool merge_delta_cut(const DpaOrderedDeltaView &prior, const DpaOrderedDeltaView &next,
                     std::span<const uint8_t> descriptors, const uint8_t *ordered,
                     const uint8_t *tail, uint8_t *out, bool new_key_bit_ds) {
  struct Piece {
    const uint8_t *data;
    uint16_t bytes, code;
  };
  static const bool key_order = [] {
    const char *mode = std::getenv("DMINDEX_ART_RA_DPU_DELTA_KEY_ORDER");
    return mode && std::string_view(mode) == "1";
  }();
  std::array<Piece, DpaMaxChunks> pieces;
  unsigned tail_offset = 0;
  for (unsigned i = 0; i < next.records; ++i) {
    const auto raw = delta_descriptor(descriptors, i);
    const unsigned length = bi_delta::replica_slot_bytes(raw, new_key_bit_ds);
    const auto *data = i < prior.records ? nullptr : tail + tail_offset;
    if (data && (length < 8 || delta_record_slot_bytes(data, new_key_bit_ds) != length))
      return false;
    pieces[i] = {data, uint16_t(length), uint16_t(raw & 511u)};
    if (data)
      tail_offset += length;
  }
  const auto code_less = [](const Piece &a, const Piece &b) { return a.code < b.code; };
  const auto compare = [&](const Piece &a, const Piece &b) {
    return a.code == b.code ? key_order && delta_record_key(a.data) < delta_record_key(b.data)
                            : code_less(a, b);
  };
  const auto middle = pieces.begin() + prior.records, end = pieces.begin() + next.records;
  std::stable_sort(pieces.begin(), middle, code_less);
  std::stable_sort(middle, end, compare);
  unsigned old_offset = 0;
  if (!key_order) {
    for (auto src = pieces.begin(); src != middle; ++src) {
      if (src->bytes < 8 || src->bytes > prior.bytes - old_offset)
        return false;
      src->data = ordered + old_offset;
      if (delta_record_slot_bytes(src->data, new_key_bit_ds) != src->bytes)
        return false;
      old_offset += src->bytes;
    }
  }
  for (auto first = key_order ? pieces.begin() : middle; first != middle;) {
    auto stop = first;
    unsigned group_end = old_offset;
    while (stop != middle && stop->code == first->code)
      group_end += stop++->bytes;
    if (group_end > prior.bytes)
      return false;
    // The DS entries describe the original append order. A key-ordered
    // group retains their total bytes and count but can permute lengths.
    for (auto src = first; src != stop; ++src) {
      if (group_end - old_offset < 8)
        return false;
      src->data = ordered + old_offset;
      const auto length = delta_record_slot_bytes(src->data, new_key_bit_ds);
      if (length < 24 || length > group_end - old_offset)
        return false;
      src->bytes = uint16_t(length);
      old_offset += length;
    }
    if (old_offset != group_end)
      return false;
    first = stop;
  }
  unsigned written = 0;
  const auto append = [&](const Piece &piece) {
    std::memcpy(out + written, piece.data, piece.bytes);
    written += piece.bytes;
  };
  auto left = pieces.begin(), right = middle;
  while (left != middle && right != end)
    append(compare(*right, *left) ? *right++ : *left++);
  for (; left != middle; ++left)
    append(*left);
  for (; right != end; ++right)
    append(*right);
  return written == next.bytes && old_offset == prior.bytes &&
         tail_offset == next.bytes - prior.bytes;
}

} // namespace

// Refresh starts only after readers of the previous catalog have retired.
// All bodies referenced by the current catalog remain pinned for this build.
class SharedDeltaFreeSpace {
  std::multimap<unsigned, unsigned> ranges; // bytes -> offset

public:
  bool collect(const DpaHotDeltaRefreshSource *sources, unsigned count, unsigned end) {
    std::vector<std::pair<unsigned, unsigned>> pinned;
    pinned.reserve(count);
    for (unsigned i = 0; i < count; ++i) {
      const auto &body = sources[i].view;
      if (body.bytes && !(body.reserved & DpaOrderedDeltaDsOnly))
        pinned.emplace_back(body.offset, (body.bytes + 63u) & ~63u);
    }
    std::sort(pinned.begin(), pinned.end());
    unsigned offset = DpaHotDeltaPayloadStart;
    for (const auto &[begin, length] : pinned) {
      if (begin < offset || (begin & 63u) || begin > end || length > end - begin)
        return false;
      if (begin > offset)
        ranges.emplace(begin - offset, offset);
      offset = begin + length;
    }
    if (offset < end)
      ranges.emplace(end - offset, offset);
    return true;
  }

  unsigned allocate(unsigned bytes) {
    const auto it = ranges.lower_bound(bytes);
    if (it == ranges.end())
      return 0;
    const auto [size, offset] = *it;
    ranges.erase(it);
    if (size > bytes)
      ranges.emplace(size - bytes, offset + bytes);
    return offset;
  }
};

extern "C" bool dpa_build_delta_refresh(
    void *dma, void *context, const uint8_t *(*read_old)(void *, unsigned, unsigned, uint8_t *),
    const DpaHotDeltaRefreshSource *sources, unsigned source_count, uint64_t epoch, unsigned region,
    DpaHotDeltaBuild *out, DpaHotDeltaDirectory *deferred_header = nullptr) {
  const auto start = Clock::now();
  const bool time_refresh = std::getenv("DMINDEX_DPA_DELTA_REFRESH_TIMING");
  uint64_t descriptor_ns = 0, tail_ns = 0, descriptor_reads = 0, tail_reads = 0;
  if (!dma || !out || !out->image || out->capacity < DpaHotDeltaPayloadStart || !epoch ||
      out->ds_only_reserve > out->capacity - DpaHotDeltaPayloadStart)
    return false;
  SharedDeltaFreeSpace shared_bodies;
  const bool shared = out->catalog_capacity != 0;
  if (shared && (!deferred_header || !shared_bodies.collect(sources, source_count, out->capacity)))
    return false;
  using Descriptors = std::array<uint8_t, 8 + 2 * DpaMaxChunks>;
  const bool cache_ds = out->mode == DpaLiveDeltaWithDs;
  if (out->sparse_catalog && (!cache_ds || !shared || !out->carry_complete))
    return false;
  std::vector<DpaHotDeltaRefreshSource> chosen;
  unsigned used = DpaHotDeltaPayloadStart;
  size_t retained_metadata = 0;
  if (out->refresh_shards > 1 || out->demand_filter) {
    if (!out->sparse_catalog || !shared ||
        (!out->demand_filter && out->refresh_shard >= out->refresh_shards))
      return false;
    std::unordered_map<uint64_t, uint64_t> demand;
    if (out->demand_filter) {
      demand.reserve(out->demand_hint_count);
      for (const auto &hint : std::span(out->demand_hints, out->demand_hint_count)) {
        auto &control = demand[hint.extent];
        control = std::max(control, hint.control);
      }
    }
    chosen.reserve(source_count);
    for (const auto &source : std::span(sources, source_count)) {
      bool inspect = false;
      if (out->demand_filter) {
        const auto found = demand.find(source.view.extent);
        if (found != demand.end()) {
          const auto word = found->second;
          inspect = bi_delta::replica_generation(word) == source.view.generation &&
                    bi_delta::replica_count(word) > source.view.records &&
                    bi_delta::replica_tail(word) > source.view.bytes;
        }
        inspect |= !source.view.records;
      } else {
        const auto h = (source.view.extent >> 6) * UINT64_C(11400714819323198485);
        inspect = (h >> 32) % out->refresh_shards == out->refresh_shard;
      }
      if (inspect) {
        chosen.push_back(source);
        continue;
      }
      if (out->refresh_count == out->refresh_capacity)
        return false;
      out->refresh_sources[out->refresh_count++] = source;
      if (!source.view.records)
        continue;
      ++out->retained_extents;
      const auto charge = sizeof(DpaOrderedDeltaView) + 2 * source.view.records;
      retained_metadata += charge;
      if (source.view.reserved & DpaOrderedDeltaDsOnly) {
        ++out->ds_only_extents;
        out->ds_only_bytes += charge;
      } else {
        used += (source.view.bytes + 63u) & ~63u;
        out->payload_bytes += source.view.bytes;
        out->reused_body_bytes += source.view.bytes;
      }
    }
    if (!fits_delta_image(*out, used, retained_metadata) ||
        out->ds_only_bytes > out->ds_only_reserve)
      return false;
    sources = chosen.data();
    source_count = chosen.size();
  }
  out->examined_sources = source_count;
  std::vector<DpaOrderedDeltaView> directory;
  std::vector<uint8_t> ds_prefixes;
  for (unsigned first = 0; first < source_count; first += DpaPrefillDmaLanes) {
    const unsigned lanes = std::min<unsigned>(DpaPrefillDmaLanes, source_count - first);
    std::array<Descriptors, DpaPrefillDmaLanes> descriptors;
    std::array<DpaPrefillRead, 2 * DpaPrefillDmaLanes> reads;
    for (unsigned i = 0; i < lanes; ++i) {
      const auto &source = sources[first + i];
      if (source.descriptor_bytes > sizeof(Descriptors) || source.descriptor_bytes < 8)
        return false;
      reads[i] = {source.view.extent, source.descriptor_bytes, descriptors[i].data(), 1};
      out->dma_bytes += source.descriptor_bytes;
    }
    const auto descriptor_start = time_refresh ? Clock::now() : Clock::time_point{};
    if (!dpa_prefill_read_batch(dma, reads.data(), lanes))
      return false;
    if (time_refresh) {
      descriptor_ns += ns_since(descriptor_start);
      descriptor_reads += lanes;
    }
    std::array<DpaOrderedDeltaView, DpaPrefillDmaLanes> next{};
    std::array<std::array<uint8_t, DpaDeltaCapacity>, DpaPrefillDmaLanes> tails;
    std::array<bi_delta::PublishedCut, DpaPrefillDmaLanes> appended_cuts{};
    std::array<unsigned, DpaPrefillDmaLanes> selected;
    std::array<unsigned, DpaPrefillDmaLanes> destinations{};
    unsigned ready = 0, payload_count = 0, staged = used;
    size_t staged_ds = ds_prefixes.size();
    for (unsigned i = 0; i < lanes; ++i) {
      const auto &source = sources[first + i];
      const auto wire = std::span(descriptors[i].data(), source.descriptor_bytes);
      if (!newer_delta_cut(source.view, wire, next[i], out->new_key_bit_ds, out->carry_complete)) {
        ++out->stale;
        continue;
      }
      if (!next[i].records) {
        if (out->refresh_count < out->refresh_capacity)
          out->refresh_sources[out->refresh_count++] = source;
        continue;
      }
      if (source.view.records &&
          dpa_base_frame_crc(wire.data() + 8, 2 * source.view.records) != source.ds_crc) {
        std::fprintf(stderr,
                     "ordered Delta refresh changed published DS at %llu gen=%u records=%u\n",
                     static_cast<unsigned long long>(source.view.extent), source.view.generation,
                     source.view.records);
        return false;
      }
      if (out->retained_extents + directory.size() + ready >= 65536)
        continue;
      const size_t directory_bytes =
          retained_metadata + (directory.size() + ready + 1) * sizeof(DpaOrderedDeltaView);
      const auto metadata_size = [&](const auto &cut) {
        return directory_bytes + staged_ds + (cache_ds ? 2u * cut.records : 0u);
      };
      const auto fits_body = [&](const auto &cut) {
        return fits_delta_image(*out, staged + ((cut.bytes + 63u) & ~63u), metadata_size(cut));
      };
      const bool ds_only = source.view.reserved & DpaOrderedDeltaDsOnly;
      if (shared && !ds_only) {
        destinations[i] = next[i].bytes == source.view.bytes ? source.view.offset : 0;
        if (!destinations[i] && fits_body(next[i]))
          destinations[i] = shared_bodies.allocate((next[i].bytes + 63u) & ~63u);
        if (!destinations[i] && source.view.bytes && fits_body(source.view)) {
          // Defer the append when no disjoint span can hold it. CN
          // can still use this cut and read the newer tail from MN.
          next[i] = source.view;
          destinations[i] = source.view.offset;
          ++out->deferred_bodies;
        }
      }
      const unsigned padded = (next[i].bytes + 63u) & ~63u;
      const unsigned ds_bytes = cache_ds ? 2 * next[i].records : 0;
      if (ds_only || !fits_body(next[i]) || (shared && !destinations[i])) {
        auto metadata = source;
        metadata.view = next[i];
        if (cache_ds && fits_delta_catalog(*out, metadata_size(next[i])) &&
            append_ds_only(*out, directory, ds_prefixes, metadata, wire.data() + 8, region)) {
          staged_ds += ds_bytes;
          out->refresh_admitted += !source.view.records;
        } else if (!source.view.records && out->refresh_count < out->refresh_capacity) {
          out->refresh_sources[out->refresh_count++] = source;
        }
        continue;
      }
      const unsigned bytes = next[i].bytes - source.view.bytes;
      if (bytes && bi_delta::enabled()) {
        const auto prior_cut =
            bi_delta::published_cut(wire.data() + 8, source.view.records, source.view.bytes);
        const auto next_cut =
            bi_delta::published_cut(wire.data() + 8, next[i].records, next[i].bytes);
        if (prior_cut.records != source.view.records || prior_cut.bytes != source.view.bytes ||
            next_cut.records != next[i].records || next_cut.bytes != next[i].bytes)
          return false;
        uint64_t observed = 0;
        std::memcpy(&observed, wire.data(), sizeof(observed));
        if (!bi_delta::cut_fits_control(next_cut, observed) ||
            next_cut.left_bytes < prior_cut.left_bytes ||
            next_cut.right_bytes() < prior_cut.right_bytes())
          return false;
        const auto left = next_cut.left_bytes - prior_cut.left_bytes;
        const auto right = next_cut.right_bytes() - prior_cut.right_bytes();
        appended_cuts[i] = {bytes, left, unsigned(next_cut.records - prior_cut.records)};
        if (left)
          reads[payload_count++] = {source.view.extent + source.delta_offset + prior_cut.left_bytes,
                                    left, tails[i].data(), 1};
        if (right)
          reads[payload_count++] = {source.view.extent + source.delta_offset + DpaDeltaCapacity -
                                        next_cut.right_bytes(),
                                    right, tails[i].data() + left, 1};
      } else if (bytes) {
        reads[payload_count++] = {source.view.extent + source.delta_offset + source.view.bytes,
                                  bytes, tails[i].data(), 1};
      }
      selected[ready++] = i;
      staged += padded;
      staged_ds += ds_bytes;
      out->dma_bytes += bytes;
      out->refresh_tail_bytes += bytes;
    }
    if (payload_count) {
      const auto tail_start = time_refresh ? Clock::now() : Clock::time_point{};
      if (!read_delta_payloads(dma, reads.data(), payload_count))
        return false;
      if (time_refresh) {
        tail_ns += ns_since(tail_start);
        tail_reads += payload_count;
      }
    }
    std::array<uint8_t, DpaDeltaCapacity> old;
    for (unsigned j = 0; j < ready; ++j) {
      const unsigned i = selected[j];
      const auto &source = sources[first + i];
      const auto wire = std::span(descriptors[i].data(), source.descriptor_bytes);
      const unsigned appended = next[i].bytes - source.view.bytes;
      if (appended && bi_delta::enabled() &&
          !bi_delta::restore_slot_order(tails[i].data(), wire.data() + 8 + 2 * source.view.records,
                                        appended_cuts[i]))
        return false;
      if (appended &&
          !dpa_prefill_validate_records(tails[i].data(), appended, out->new_key_bit_ds)) {
        ++out->invalid;
        ++out->refresh_invalid_tail;
        continue;
      }
      const bool reuse = shared && !appended;
      const uint8_t *previous = old.data();
      if (source.view.bytes && !reuse) {
        previous = read_old(context, source.view.offset, source.view.bytes, old.data());
        if (!previous)
          return false;
      }
      const auto offset = shared ? destinations[i] : region + used;
      uint8_t *body = out->image + (shared ? offset : used);
      if (!reuse)
        out->refresh_old_bytes += source.view.bytes;
      if (!shared && !appended)
        std::memcpy(body, previous, source.view.bytes);
      // Shared unchanged bodies are immutable and already CRC-checked.
      const uint8_t *checked = appended ? previous : body;
      if (!reuse && source.view.bytes &&
          dpa_base_frame_crc(checked, source.view.bytes) != source.body_crc) {
        std::fprintf(
            stderr, "ordered Delta refresh invalid resident body at %llu gen=%u offset=%u len=%u\n",
            static_cast<unsigned long long>(source.view.extent), source.view.generation,
            source.view.offset, source.view.bytes);
        return false;
      }
      if (appended && !merge_delta_cut(source.view, next[i], wire, previous, tails[i].data(), body,
                                       out->new_key_bit_ds)) {
        ++out->invalid;
        ++out->refresh_invalid_merge;
        continue;
      }
      next[i].offset = offset;
      if (cache_ds) {
        next[i].reserved = ds_prefixes.size() / 2 + 1;
        const auto *start = wire.data() + 8;
        ds_prefixes.insert(ds_prefixes.end(), start, start + 2 * next[i].records);
      }
      directory.push_back(next[i]);
      out->refresh_admitted += !source.view.records;
      if (out->refresh_count < out->refresh_capacity) {
        const auto crc = appended ? dpa_base_frame_crc(body, next[i].bytes) : source.body_crc;
        const auto ds_crc = dpa_base_frame_crc(wire.data() + 8, 2 * next[i].records);
        out->refresh_sources[out->refresh_count++] = {next[i], source.delta_offset,
                                                      source.descriptor_bytes, crc, ds_crc};
      }
      const unsigned padded = (next[i].bytes + 63u) & ~63u;
      if (reuse) {
        out->reused_body_bytes += next[i].bytes;
      } else {
        std::memset(body + next[i].bytes, 0, padded - next[i].bytes);
        out->written_body_bytes += next[i].bytes;
      }
      used += padded;
      out->payload_bytes += next[i].bytes;
    }
  }
  const auto catalog_start = time_refresh ? Clock::now() : Clock::time_point{};
  if (!write_delta_catalog(*out, epoch, region, used, directory, ds_prefixes, deferred_header,
                           std::span(sources, source_count), retained_metadata))
    return false;
  out->build_ns = ns_since(start);
  if (time_refresh) {
    const auto catalog_ns = ns_since(catalog_start);
    std::fprintf(
        stderr,
        "art_ra_arm_delta_refresh_timing descriptor_dma_ns=%llu"
        " tail_dma_ns=%llu catalog_ns=%llu total_ns=%llu"
        " descriptor_reads=%llu tail_reads=%llu status=PASS\n",
        static_cast<unsigned long long>(descriptor_ns), static_cast<unsigned long long>(tail_ns),
        static_cast<unsigned long long>(catalog_ns), static_cast<unsigned long long>(out->build_ns),
        static_cast<unsigned long long>(descriptor_reads),
        static_cast<unsigned long long>(tail_reads));
  }
  return true;
}

extern "C" void dpa_base_hot_close(void *learner) {
  delete static_cast<OnlineBaseSamples *>(learner);
}

extern "C" int dpa_base_hot_report(void **learner, void *dma, const DpaDeltaRequest *request,
                                   DpaBaseHotStats *stats) {
  const auto cn = request->delta_offset;
  const auto bytes = request->control;
  const unsigned cn_count = request->count;
  static_assert(sizeof(DpaBaseHotSample) == sizeof(DpaBaseHeatSummary));
  const bool full_heat = request->flags == DpaBaseHeatSummaryReport;
  const bool refill_misses = request->flags == DpaBaseMissReport;
  if ((!full_heat && !refill_misses && request->flags != DpaBaseHotRankReport) || !cn_count ||
      cn_count > 8 || cn >= cn_count || !request->reserved || !request->generation ||
      request->generation > (refill_misses ? 3u : 2u) || (full_heat && request->generation != 1) ||
      (refill_misses && request->generation < 2) || bytes > DpaBaseHotMaxReportBytes ||
      bytes % sizeof(DpaBaseHotSample))
    return -1;
  if (!*learner)
    *learner = new (std::nothrow) OnlineBaseSamples;
  if (!*learner)
    return -1;
  try {
    auto &state = *static_cast<OnlineBaseSamples *>(*learner);
    if (!state.epoch) {
      state.epoch = request->reserved;
      state.cn_count = cn_count;
      state.round = request->generation;
      state.full_heat = full_heat;
      state.refill_misses = refill_misses;
      const auto enabled = [](const char *key) {
        const auto *value = std::getenv(key);
        return value && std::strcmp(value, "1") == 0;
      };
      state.retain_heat = enabled("DMINDEX_DPA_BASE_RECYCLE");
      state.inherit_heat = refill_misses && enabled("DMINDEX_DPA_BASE_COW_INHERIT");
    }
    const unsigned bit = 1u << cn;
    if (state.epoch != request->reserved || state.cn_count != cn_count ||
        state.round != request->generation || state.full_heat != full_heat ||
        state.refill_misses != refill_misses || (state.seen & bit))
      return -1;
    const auto count = bytes / sizeof(DpaBaseHotSample);
    const auto first = state.ranges.size();
    const auto read = [&](void *destination) {
      if (!bytes)
        return true;
      const auto start = Clock::now();
      const bool ok = dpa_prefill_read_blob(dma, request->extent, bytes, destination);
      stats->report_dma_ns += ns_since(start);
      return ok;
    };
    if (full_heat) {
      state.ranges.resize(first + count);
      if (bytes && !read(state.ranges.data() + first))
        return -1;
    } else {
      std::vector<DpaBaseHotSample> samples(count);
      if (!read(samples.data()))
        return -1;
      state.ranges.reserve(first + count);
      for (auto r : samples) {
        if (r.meta_bytes & DPA_BASE_HOT_PREDECESSOR) {
          const auto prior = uint64_t(r.begin) | (uint64_t(r.end) << 32);
          if (!refill_misses || !prior || prior == r.address)
            return -1;
          const auto [entry, added] =
              state.predecessors.try_emplace(r.address, OnlineBaseSamples::Predecessor{prior});
          if (!added && entry->second.address != prior)
            return -1;
          r.meta_bytes &= ~DPA_BASE_HOT_PREDECESSOR;
          r.begin = r.end = 0;
          if (!r.meta_bytes || !r.base_bytes)
            return -1;
        }
        if (refill_misses && !r.meta_bytes && !r.base_bytes && !r.begin && !r.end) {
          if (!r.address || !base_generation(r.control))
            return -1;
          state.retired.emplace_back(r.address, base_generation(r.control));
          continue;
        }
        if (r.meta_bytes > UINT16_MAX || r.base_bytes > 32768 || r.begin > r.end ||
            r.end > r.base_bytes || (r.begin == r.end && (state.round < 2 || r.begin)))
          return -1;
        state.ranges.push_back({r.address, r.control, r.end - r.begin, uint32_t(r.begin != r.end),
                                uint16_t(r.meta_bytes), uint16_t(r.base_bytes), uint16_t(r.begin),
                                uint16_t(r.end)});
      }
    }
    uint64_t visits = 0;
    for (size_t i = first; i < state.ranges.size(); ++i) {
      const auto &r = state.ranges[i];
      if (!r.address || !base_generation(r.control) || !r.meta_bytes || !r.base_bytes ||
          r.base_bytes > 32768 || r.begin > r.end || r.end > r.base_bytes ||
          (full_heat && (r.begin == r.end || !r.visits || r.requested_bytes < r.visits ||
                         r.requested_bytes < uint32_t(r.end - r.begin))))
        return -1;
      visits += r.visits;
    }
    stats->report_bytes += bytes;
    stats->samples += full_heat ? visits : count;
    state.seen |= bit;
    return state.seen == (1u << cn_count) - 1 ? 1 : 0;
  } catch (...) {
    return -1;
  }
}

struct PublishedExtent {
  DpaBaseExtent extent;
  std::vector<char> context;
  uint32_t raw_begin = 0, base_records = 0;
};

// Pack the already compressed Base and the already ordered, validated Delta prefix.
// No contents are sorted, compressed, or removed by this pass.
bool pack_rank_delta(const DpaHotDeltaBuild &delta, unsigned capacity, unsigned width,
                     std::vector<PublishedExtent> &extents, std::vector<uint32_t> &sizes,
                     std::vector<uint32_t> &raw_ends, std::vector<uint8_t> &payload) {
  const auto started = Clock::now();
  DpaHotDeltaDirectory catalog = delta.initial_catalog;
  if (!delta.catalog_capacity)
    std::memcpy(&catalog, delta.image, sizeof(catalog));
  if (!delta.image || !width || catalog.count > 65536 ||
      uint64_t(catalog.count) * sizeof(DpaOrderedDeltaView) > delta.catalog_bytes ||
      (delta.catalog_capacity ? catalog.offset != delta.catalog_offset
                              : uint64_t(catalog.offset) + delta.catalog_bytes > delta.capacity))
    return false;
  const auto *entries = reinterpret_cast<const DpaOrderedDeltaView *>(delta.image + catalog.offset);
  const auto *words = reinterpret_cast<const uint8_t *>(entries + catalog.count);
  const auto ds_bytes = delta.catalog_bytes - size_t(catalog.count) * sizeof(*entries);
  std::vector<uint32_t> old(sizes.size() + 1);
  for (size_t i = 1; i < sizes.size(); ++i)
    old[i + 1] = old[i] + sizes[i];
  if (old.back() != payload.size() || raw_ends.size() != sizes.size())
    return false;
  std::vector<PublishedExtent> result;
  std::vector<uint32_t> new_sizes{0}, new_ends{0}, chunks;
  std::vector<uint8_t> packed;
  packed.reserve(std::min<size_t>(capacity, payload.size() + delta.payload_bytes));
  uint64_t paired = 0, duplicate = 0, base_bytes = 0;
  size_t packed_frames = 0;
  for (auto &source : extents) {
    const auto e = source.extent;
    if (!source.base_records || e.frame_count != (source.base_records + width - 1) / width ||
        e.first_frame + uint64_t(e.frame_count) > sizes.size())
      return false;
    const auto original = old[e.first_frame + e.frame_count] - old[e.first_frame];
    const auto cost =
        sizeof(DpaScanCorpusHeader) + sizeof(DpaBaseViewWireHeader) +
        (result.size() + 1) * sizeof(DpaBaseExtent) +
        (new_sizes.size() + e.frame_count) * (sizeof(DpaScanCorpusFrame) + sizeof(uint32_t)) +
        packed.size() + original;
    if (cost > capacity)
      break;
    chunks.assign(e.frame_count, 0);
    const auto *item =
        std::lower_bound(entries, entries + catalog.count, e.address,
                         [](const auto &v, uint64_t address) { return v.extent < address; });
    const uint8_t *body = nullptr;
    if (item != entries + catalog.count && item->extent == e.address &&
        item->generation == e.generation && !(item->reserved & DpaOrderedDeltaDsOnly) &&
        item->reserved && item->records && item->bytes && cost + item->bytes <= capacity) {
      const uint32_t at = 2 * (item->reserved - 1);
      if (uint64_t(at) + 2 * item->records > ds_bytes ||
          uint64_t(item->offset) + item->bytes > delta.capacity)
        return false;
      unsigned described = 0;
      for (unsigned j = 0; j < item->records; ++j) {
        uint16_t d;
        std::memcpy(&d, words + at + 2 * j, sizeof(d));
        const unsigned bytes = bi_delta::replica_slot_bytes(d, delta.new_key_bit_ds);
        if (!bi_delta::replica_published(d) || !bytes)
          break;
        const auto lowest = (uint64_t(d & 511) * (source.base_records + 1) + 511) / 512;
        const auto frame = std::min<uint64_t>(e.frame_count - 1, lowest / width);
        chunks[frame] += bytes;
        described += bytes;
      }
      if (described == item->bytes) {
        body = delta.image + item->offset;
        duplicate += described;
        ++paired;
      } else
        std::fill(chunks.begin(), chunks.end(), 0);
    }
    source.extent.first_frame = new_sizes.size();
    uint32_t before = 0;
    for (unsigned j = 0; j < e.frame_count; ++j) {
      const unsigned f = e.first_frame + j;
      packed.insert(packed.end(), payload.begin() + old[f], payload.begin() + old[f + 1]);
      if (chunks[j]) {
        if (!body)
          return false;
        packed.insert(packed.end(), body + before, body + before + chunks[j]);
        ++packed_frames;
      }
      before += chunks[j];
      if (raw_ends[f] > 32768 || before > 4096)
        return false;
      new_sizes.push_back(sizes[f] + chunks[j]);
      new_ends.push_back(raw_ends[f] | (before << 16));
    }
    base_bytes += original;
    result.push_back(std::move(source));
  }
  std::fprintf(stderr,
               "art_ra_arm_rank_packed before=%zu after=%zu paired=%llu tagged_frames=%zu "
               "base_body_B=%llu embedded_delta_B=%llu pack_ns=%llu status=PASS\n",
               extents.size(), result.size(), static_cast<unsigned long long>(paired),
               packed_frames, static_cast<unsigned long long>(base_bytes),
               static_cast<unsigned long long>(duplicate),
               static_cast<unsigned long long>(ns_since(started)));
  extents.swap(result);
  sizes.swap(new_sizes);
  raw_ends.swap(new_ends);
  payload.swap(packed);
  return !extents.empty();
}

static unsigned build_online_base(void *learner, void *dma, uint8_t *output, unsigned capacity,
                                  DpaBaseHotStats *stats, DpaHotDeltaBuild *delta,
                                  RecyclePlacement *placement) {
  try {
    const auto start = Clock::now();
    auto &state = *static_cast<OnlineBaseSamples *>(learner);
    auto &ranges = state.ranges;
    auto &candidates = state.candidates;
    std::array<unsigned, 3> successor_visits{};
    if (!state.ranked) {
      std::sort(ranges.begin(), ranges.end(),
                [](const auto &a, const auto &b) { return a.address < b.address; });
      for (size_t first = 0; first < ranges.size();) {
        const auto &r = ranges[first];
        const auto generation = base_generation(r.control);
        auto control = r.control;
        uint64_t requested = 0;
        bool consistent = true, successor = false;
        uint64_t visits = 0;
        size_t last = first;
        while (last < ranges.size() && ranges[last].address == r.address) {
          const auto &sample = ranges[last++];
          consistent &= sample.meta_bytes == r.meta_bytes && sample.base_bytes == r.base_bytes &&
                        base_generation(sample.control) == generation;
          control = std::max(control, sample.control);
          requested += sample.requested_bytes;
          successor |= sample.begin == sample.end;
          visits += sample.visits;
        }
        if (consistent && state.round > 1 && successor)
          ++successor_visits[std::min<uint64_t>(visits, 2)];
        const auto previous = state.predecessors.find(r.address);
        const auto heat = previous == state.predecessors.end() ? 0 : previous->second.heat;
        const bool without_sample = !visits && state.inherit_heat && heat;
        if (!consistent)
          ++stats->stale;
        else if (state.round == 1 || without_sample ||
                 (visits && (state.refill_misses || successor)))
          candidates.push_back({first,
                                last,
                                control,
                                heat ? heat : requested,
                                {r.address, generation, r.meta_bytes, r.base_bytes, 0, 0},
                                state.round > 1 && !state.refill_misses && visits == 1,
                                state.refill_misses && successor,
                                without_sample});
        first = last;
      }
      // The cheap score favors frequently read Base bytes per source byte.
      // Actual encoded frame sizes are inspected only while filling the view.
      std::sort(candidates.begin(), candidates.end(), [](const auto &a, const auto &b) {
        if (a.hot_successor != b.hot_successor)
          return a.hot_successor;
        // Fill any space left by repeated visits with observed single visits.
        if (a.single_visit != b.single_visit)
          return !a.single_visit;
        const auto left = a.requested_bytes * b.extent.base_bytes;
        const auto right = b.requested_bytes * a.extent.base_bytes;
        return left != right ? left > right : a.extent.address < b.extent.address;
      });
      state.ranked = true;
    }
    const auto *growth_value = std::getenv("DMINDEX_DPA_BASE_GROWTH_PPM");
    const auto growth_ppm = growth_value ? std::strtoul(growth_value, nullptr, 10) : 0;
    if (growth_ppm > 1000000)
      return 0;
    const auto *span_mode = std::getenv("DMINDEX_DPA_BASE_HOT_SPAN");
    const bool hot_span = span_mode && std::strcmp(span_mode, "1") == 0;
    const auto *widen_mode = std::getenv("DMINDEX_DPA_BASE_HOT_SPAN_WIDEN");
    const bool widen_hot_span = hot_span && widen_mode && std::strcmp(widen_mode, "1") == 0;
    const auto *dma_mode = std::getenv("DMINDEX_DPA_BASE_HOT_SPAN_DMA_BATCH");
    const bool batch_span_dma = hot_span && dma_mode && std::strcmp(dma_mode, "1") == 0;
    const auto *pipeline_mode = std::getenv("DMINDEX_DPA_BASE_HOT_SPAN_PIPELINE");
    const bool pipeline = hot_span && pipeline_mode && std::strcmp(pipeline_mode, "1") == 0;
    if (hot_span && (state.round != 1 || !state.full_heat))
      return 0;
    std::vector<BaseCandidate> delta_order;
    if ((growth_ppm || hot_span) && state.round == 1) {
      if (delta)
        delta_order = candidates;
      if (hot_span) {
        std::vector<BaseSpanExpansion> expansions;
        uint64_t estimated_charge = 0;
        for (size_t i = 0; i < candidates.size(); ++i) {
          auto &candidate = candidates[i];
          BaseSpanExpansion expansion;
          expansion.candidate = i;
          select_hot_base_span(candidate,
                               std::span<const DpaBaseHeatSummary>(ranges).subspan(
                                   candidate.first, candidate.last - candidate.first),
                               widen_hot_span ? &expansion : nullptr);
          if (widen_hot_span) {
            estimated_charge += estimated_hot_span_charge(candidate.source_size());
            if (expansion.demand_gain)
              expansions.push_back(expansion);
          }
        }
        if (widen_hot_span) {
          std::sort(expansions.begin(), expansions.end(), [](const auto &a, const auto &b) {
            const auto left = a.demand_gain * b.estimated_charge;
            const auto right = b.demand_gain * a.estimated_charge;
            return left != right ? left > right : a.candidate < b.candidate;
          });
          const auto base_charge = estimated_charge;
          size_t widened = 0;
          for (const auto &expansion : expansions) {
            if (estimated_charge + expansion.estimated_charge > capacity)
              continue;
            auto &c = candidates[expansion.candidate];
            c.retained_begin = c.source_begin;
            c.retained_end = c.source_begin + c.source_size();
            c.source_begin = expansion.begin;
            c.source_end = expansion.end;
            c.requested_bytes += expansion.demand_gain;
            estimated_charge += expansion.estimated_charge;
            ++widened;
          }
          std::fprintf(stderr,
                       "art_ra_arm_hot_span_widen candidates=%zu widened=%zu"
                       " estimated_base_B=%llu estimated_extra_B=%llu status=PASS\n",
                       expansions.size(), widened, static_cast<unsigned long long>(base_charge),
                       static_cast<unsigned long long>(estimated_charge - base_charge));
        }
      }
      const auto score = [&](const BaseCandidate &candidate) {
        const auto occupied =
            std::min<uint64_t>(bi_delta::replica_tail(candidate.control), DpaDeltaCapacity);
        const auto expected =
            (uint64_t(candidate.extent.base_bytes) * growth_ppm + 999999) / 1000000;
        constexpr unsigned one_record = 48;
        const auto live = std::min(1.0, double(DpaDeltaCapacity - occupied + one_record) /
                                            (expected + one_record));
        return double(candidate.requested_bytes) * live / candidate.source_size();
      };
      std::sort(candidates.begin(), candidates.end(), [&](const auto &a, const auto &b) {
        const auto left = score(a), right = score(b);
        return left != right ? left > right : a.extent.address < b.extent.address;
      });
      if (growth_ppm)
        std::fprintf(stderr,
                     "art_ra_arm_base_lifetime_rank growth_ppm=%lu candidates=%zu status=PASS\n",
                     growth_ppm, candidates.size());
    }
    const auto *span_limit = std::getenv("DMINDEX_DPA_BASE_HOT_SPAN_LIMIT");
    if (hot_span && span_limit && *span_limit) {
      char *rest = nullptr;
      const auto limit = std::strtoull(span_limit, &rest, 10);
      if (!limit || *rest || limit > UINT32_MAX)
        return 0;
      const auto before = candidates.size();
      candidates.resize(std::min<size_t>(before, limit));
      std::fprintf(stderr,
                   "art_ra_arm_hot_span_limit candidates=%zu admitted_prefix=%zu status=PASS\n",
                   before, candidates.size());
    }
    const auto &delta_ranked = delta_order.empty() ? candidates : delta_order;
    stats->candidates = candidates.size();
    const bool capture_late_delta =
        delta && (delta->mode == DpaLiveDeltaWithDs || delta->mode == DpaLiveDeltaFreshPlan);
    if (delta && !capture_late_delta && !build_hot_delta(dma, delta_ranked, state.epoch, *delta))
      return 0;

    std::vector<PublishedExtent> extents;
    std::vector<uint32_t> raw_ends{0}, sizes{0};
    std::vector<uint8_t> payload;
    std::array<uint8_t, 32768> raw;
    std::vector<uint32_t> positions;
    const char *value_mode = std::getenv("DMINDEX_DPA_BASE_SHARED_VALUE");
    const bool share_value = value_mode && std::strcmp(value_mode, "1") == 0;
    const char *base_mode = std::getenv("DMINDEX_DPA_BASE_LZ4");
    const bool lz4 = base_mode && std::strcmp(base_mode, "1") == 0;
    const char *crc_mode = std::getenv("DMINDEX_DPA_BASE_FRAME_CRC");
    const bool frame_crc = lz4 && crc_mode && std::strcmp(crc_mode, "1") == 0;
    const char *admission_mode = std::getenv("DMINDEX_DPA_BASE_SAVINGS_RANK");
    if (state.refill_misses && !lz4)
      return 0;
    const bool savings_rank =
        lz4 && (state.refill_misses ||
                (state.round == 1 && admission_mode && std::strcmp(admission_mode, "1") == 0));
    const char *parallel_mode = std::getenv("DMINDEX_DPA_BASE_PARALLEL_BUILD");
    const bool parallel_lz4 =
        lz4 && !savings_rank && parallel_mode && std::strcmp(parallel_mode, "1") == 0;
    if (!savings_rank)
      payload.reserve(capacity);
    const char *frame_mode = std::getenv("DMINDEX_DPA_BASE_FRAME_RECORDS");
    const bool explicit_frame_size = frame_mode && *frame_mode;
    size_t records_per_frame = 32;
    uint32_t frame_limit = dpa_base_view_frame_limit(capacity);
    if (explicit_frame_size) {
      const std::string_view frame_size(frame_mode);
      if (!lz4 || (frame_size != "8" && frame_size != "16" && frame_size != "32"))
        return 0;
      records_per_frame = std::strtoul(frame_mode, nullptr, 10);
      // Smaller frames need more directory entries to use the same byte budget.
      const bool large_frame_directory =
          records_per_frame == 8 || (records_per_frame == 16 && capacity > (128u << 20));
      if (capacity > DpaScanCorpusMaxCapacity)
        frame_limit = DpaOnlineBaseMaxFrames;
      else
        frame_limit = large_frame_directory ? DpaBaseViewMaxFrames : DpaBaseViewStandardFrames;
    }
    if (explicit_frame_size)
      std::fprintf(stderr,
                   "art_ra_arm_lz4_policy records_per_frame=%zu frame_limit=%u capacity_B=%u\n",
                   records_per_frame, frame_limit, capacity);
    const auto fixed_bytes =
        dpa_scan_corpus_directory_bytes(1) + sizeof(DpaBaseViewWireHeader) + sizeof(uint32_t);
    const auto frames_fit = [&](size_t bytes, size_t frames) {
      return bytes + fixed_bytes <= capacity && frames + 1 <= frame_limit;
    };
    const auto add_lz4_directory = [&](DpaBaseExtent extent, const Lz4BaseImage &image) {
      extent.first_frame = sizes.size();
      extent.frame_count = image.raw_ends.size();
      raw_ends.insert(raw_ends.end(), image.raw_ends.begin(), image.raw_ends.end());
      for (size_t i = 1; i < image.encoded_ends.size(); ++i)
        sizes.push_back(image.encoded_ends[i] - image.encoded_ends[i - 1]);
      extents.push_back({extent, {}, image.raw_begin, image.base_records});
    };
    std::vector<ScoredBase> selected;
    size_t examined_bytes = 0, examined_frames = 0, examined = 0;
    size_t resident_bytes = 0, resident_frames = 0, single_published = 0;
    const auto install_lz4 = [&](const BaseCandidate &item, const Lz4BaseImage &encoded,
                                 size_t charge) {
      const auto frames = encoded.raw_ends.size();
      if (!frames_fit(resident_bytes + charge, resident_frames + frames))
        return false;
      add_lz4_directory(item.extent, encoded);
      payload.insert(payload.end(), encoded.bytes.begin(), encoded.bytes.end());
      resident_bytes += charge;
      resident_frames += frames;
      single_published += item.single_visit;
      if (state.retain_heat)
        state.published_heat.emplace(
            item.extent.address,
            OnlineBaseSamples::PublishedHeat{item.requested_bytes, item.without_sample});
      return true;
    };
    Lz4BaseImage lz4_image;
    std::array<char, 65536> compressed;
    auto &next_candidate = state.next_candidate;
    const auto *split_mode = std::getenv("DMINDEX_DPA_BASE_HOT_FRAME_SPLIT");
    const bool split_twice = split_mode && std::strcmp(split_mode, "2") == 0;
    const bool split_hot = split_twice || (split_mode && std::strcmp(split_mode, "1") == 0);
    if (split_hot && (!parallel_lz4 || !state.full_heat))
      return 0;
    if (hot_span && (!parallel_lz4 || split_hot || !frame_crc))
      return 0;
    if (parallel_lz4) {
      constexpr size_t Batch = 256, Workers = 4;
      struct Job {
        const BaseCandidate *candidate = nullptr;
        std::array<uint8_t, 32768> raw;
        Lz4BaseImage image;
        uint64_t crc_ns = 0;
        bool valid = false, split_candidate = false;
        unsigned split_cuts = 0;
      };
      std::vector<Job> batch(Batch);
      size_t split_candidates = 0, split_published = 0, split_twice_published = 0;
      uint64_t ready_body_bytes = 0, ready_full_bytes = 0;
      size_t span_extents = 0, dma_batches = 0, batched_spans = 0;
      size_t retained_spans = 0, left_extensions = 0, right_extensions = 0;
      bool full = false;
      auto &next = next_candidate;
      const auto read_batch = [&](std::vector<Job> &batch) -> std::optional<size_t> {
        size_t count = 0;
        const auto add_ready = [&](const BaseCandidate &item) {
          ready_body_bytes += item.source_size();
          ready_full_bytes += item.extent.base_bytes;
          batch[count++].candidate = &item;
        };
        while (next < candidates.size() && count < batch.size()) {
          const auto &item = candidates[next];
          if (batch_span_dma && item.source_size() <= DpaDeltaCapacity) {
            std::array<BaseSpanRead, DpaPrefillDmaLanes> reads{};
            size_t lanes = 0;
            const auto available = std::min(reads.size(), batch.size() - count);
            while (lanes < available && next + lanes < candidates.size() &&
                   candidates[next + lanes].source_size() <= DpaDeltaCapacity) {
              reads[lanes] = {&candidates[next + lanes], batch[count + lanes].raw.data()};
              ++lanes;
            }
            if (lanes > 1) {
              const auto group = std::span(reads).first(lanes);
              if (!read_small_base_spans(dma, group, stats->build))
                return std::nullopt;
              ++dma_batches;
              batched_spans += lanes;
              next += lanes;
              for (const auto &result : group) {
                if (!result.ready) {
                  ++stats->stale;
                  continue;
                }
                auto *target = batch[count].raw.data();
                if (target != result.destination)
                  std::memcpy(target, result.destination, result.candidate->source_size());
                add_ready(*result.candidate);
              }
              continue;
            }
          }
          const auto read = read_base(dma, item.extent, item.control, batch[count].raw.data(),
                                      stats->build, item.source_begin, item.source_size());
          ++next;
          if (read == BaseRead::Error)
            return std::nullopt;
          if (read == BaseRead::Stale) {
            ++stats->stale;
            continue;
          }
          add_ready(item);
        }
        return count;
      };
      const auto encode = [&](std::span<Job> batch, size_t worker, std::vector<uint32_t> &positions,
                              std::array<char, 65536> &scratch) {
        const auto count = batch.size();
        for (size_t i = worker; i < count; i += Workers) {
          auto &job = batch[i];
          const auto size = job.candidate->source_size();
          const auto start = Clock::now();
          job.valid = dpa_prefill_validate_records(job.raw.data(), size, false);
          job.crc_ns = ns_since(start);
          if (!job.valid)
            continue;
          base_record_positions(job.raw.data(), size, positions);
          job.valid = encode_lz4_base(job.raw.data(), positions, records_per_frame, scratch,
                                      job.image, frame_crc, job.candidate->source_begin,
                                      job.candidate->retained_begin, job.candidate->retained_end);
          job.split_candidate = false;
          job.split_cuts = 0;
          if (split_hot && job.valid) {
            const auto &item = *job.candidate;
            const auto samples = std::span<const DpaBaseHeatSummary>(ranges).subspan(
                item.first, item.last - item.first);
            auto cuts = repeated_base_endpoints(samples, positions, records_per_frame);
            if (!split_twice)
              cuts[1] = 0;
            job.split_candidate = cuts[0] != 0;
            if (job.split_candidate)
              job.split_cuts =
                  choose_base_frame_splits(job.raw.data(), positions, records_per_frame, cuts,
                                           scratch, samples, job.image, frame_crc);
          }
        }
      };
      const auto install_batch = [&](std::span<const Job> batch) {
        const auto count = batch.size();
        for (size_t i = 0; i < count; ++i) {
          const auto &job = batch[i];
          if (!job.valid)
            return false;
          stats->crc_ns += job.crc_ns;
          split_candidates += job.split_candidate;
          const auto &item = *job.candidate;
          const auto samples = std::span<const DpaBaseHeatSummary>(ranges).subspan(
              item.first, item.last - item.first);
          const auto charge = charge_lz4(job.image) + (hot_span ? sizeof(uint32_t) : 0);
          const bool useful = item.without_sample
                                  ? charge < item.extent.base_bytes
                                  : sample_lz4_savings(samples, job.image, false) > 0;
          if (!useful) {
            ++stats->unprofitable;
            continue;
          }
          if (!install_lz4(item, job.image, charge)) {
            next = job.candidate - candidates.data();
            full = true;
            break;
          }
          split_published += job.split_cuts > 0;
          split_twice_published += job.split_cuts == 2;
          span_extents += item.source_size() < item.extent.base_bytes;
          if (item.retained_end) {
            ++retained_spans;
            left_extensions += item.source_begin < item.retained_begin;
            right_extensions += item.source_end > item.retained_end;
          }
        }
        return true;
      };
      if (!pipeline) {
        while (next < candidates.size() && !full) {
          const auto count = read_batch(batch);
          if (!count)
            return 0;
          auto jobs = std::span(batch).first(*count);
          std::array<std::future<void>, Workers> tasks;
          for (size_t worker = 0; worker < Workers && worker < jobs.size(); ++worker)
            tasks[worker] = std::async(std::launch::async, [&, worker] {
              std::vector<uint32_t> positions;
              std::array<char, 65536> scratch;
              encode(jobs, worker, positions, scratch);
            });
          for (auto &task : tasks)
            if (task.valid())
              task.get();
          if (!install_batch(jobs))
            return 0;
        }
      } else {
        std::vector<Job> staging(Batch);
        std::span<Job> working;
        std::mutex mutex;
        std::condition_variable_any available;
        std::condition_variable complete;
        size_t revision = 0, finished = 0, groups = 0;
        std::exception_ptr failure;
        std::array<std::jthread, Workers> workers;
        for (size_t i = 0; i < Workers; ++i) {
          workers[i] = std::jthread([&, i](std::stop_token stop) {
            std::vector<uint32_t> positions;
            std::array<char, 65536> scratch;
            size_t observed = 0;
            for (;;) {
              std::span<Job> jobs;
              {
                std::unique_lock lock(mutex);
                if (!available.wait(lock, stop, [&] { return revision != observed; }))
                  return;
                jobs = working;
                observed = revision;
              }
              std::exception_ptr error;
              try {
                encode(jobs, i, positions, scratch);
              } catch (...) {
                error = std::current_exception();
              }
              {
                std::lock_guard lock(mutex);
                if (error && !failure)
                  failure = error;
                ++finished;
              }
              complete.notify_one();
            }
          });
        }
        auto *current = &batch;
        auto *upcoming = &staging;
        auto count = read_batch(*current);
        if (!count)
          return 0;
        while (*count && !full) {
          const auto jobs = std::span(*current).first(*count);
          {
            std::lock_guard lock(mutex);
            working = jobs;
            finished = 0;
            failure = nullptr;
            ++revision;
          }
          available.notify_all();
          const auto next_count = read_batch(*upcoming);
          {
            std::unique_lock lock(mutex);
            complete.wait(lock, [&] { return finished == Workers; });
            if (failure)
              std::rethrow_exception(failure);
          }
          if (!next_count || !install_batch(jobs))
            return 0;
          ++groups;
          count = next_count;
          std::swap(current, upcoming);
        }
        std::fprintf(stderr, "art_ra_arm_hot_span_pipeline groups=%zu workers=%zu status=PASS\n",
                     groups, Workers);
      }
      if (widen_hot_span)
        std::fprintf(stderr,
                     "art_ra_arm_hot_span_retained extents=%zu left=%zu right=%zu status=PASS\n",
                     retained_spans, left_extensions, right_extensions);
      if (split_hot)
        std::fprintf(stderr,
                     "art_ra_arm_lz4_hot_split candidates=%zu extents=%zu double_extents=%zu\n",
                     split_candidates, split_published, split_twice_published);
      if (batch_span_dma)
        std::fprintf(stderr, "art_ra_arm_base_dma_batch groups=%zu spans=%zu status=PASS\n",
                     dma_batches, batched_spans);
      if (hot_span)
        std::fprintf(stderr,
                     "art_ra_arm_lz4_hot_span extents=%zu partial=%zu"
                     " source_body_B=%llu full_body_B=%llu status=PASS\n",
                     extents.size(), span_extents,
                     static_cast<unsigned long long>(ready_body_bytes),
                     static_cast<unsigned long long>(ready_full_bytes));
      std::fprintf(stderr, "art_ra_arm_lz4_build workers=%zu batch=%zu\n", Workers, Batch);
    } else
      for (; next_candidate < candidates.size(); ++next_candidate) {
        const auto &item = candidates[next_candidate];
        if (state.refill_misses && stats->build.source_dma_B >= 4ull * capacity)
          break;
        auto extent = item.extent;
        const auto read = read_base(dma, extent, item.control, raw.data(), stats->build);
        if (read == BaseRead::Error)
          return 0;
        if (read == BaseRead::Stale) {
          ++stats->stale;
          continue;
        }
        const auto crc_start = Clock::now();
        if (!dpa_prefill_validate_records(raw.data(), extent.base_bytes, false))
          return 0;
        stats->crc_ns += ns_since(crc_start);

        base_record_positions(raw.data(), extent.base_bytes, positions);
        if (lz4) {
          if (!encode_lz4_base(raw.data(), positions, records_per_frame, compressed, lz4_image,
                               frame_crc))
            return 0;
          ++examined;
          const auto samples = std::span<const DpaBaseHeatSummary>(ranges).subspan(
              item.first, item.last - item.first);
          const auto charge = charge_lz4(lz4_image);
          const auto saved =
              item.without_sample
                  ? item.extent.base_bytes - std::min<size_t>(charge, item.extent.base_bytes)
                  : sample_lz4_savings(samples, lz4_image, savings_rank);
          if (!saved) {
            ++stats->unprofitable;
            continue;
          }
          const auto frames = lz4_image.raw_ends.size();
          if (!savings_rank) {
            if (!install_lz4(item, lz4_image, charge))
              break;
            continue;
          }
          if (!frames_fit(charge, frames))
            continue;
          examined_bytes += charge;
          examined_frames += frames;
          resident_bytes += charge;
          resident_frames += frames;
          const auto previous = state.predecessors.find(extent.address);
          const auto score =
              previous != state.predecessors.end() && previous->second.heat &&
                      charge < extent.base_bytes
                  ? std::max<uint64_t>(1, item.requested_bytes * (extent.base_bytes - charge) /
                                              extent.base_bytes)
                  : saved;
          selected.push_back({extent,
                              std::move(lz4_image),
                              score,
                              charge,
                              {item.requested_bytes, item.without_sample}});
          if (!placement) {
            std::push_heap(selected.begin(), selected.end(), better_savings_density);
            while (!frames_fit(resident_bytes, resident_frames)) {
              std::pop_heap(selected.begin(), selected.end(), better_savings_density);
              resident_bytes -= selected.back().charge;
              resident_frames -= selected.back().image.raw_ends.size();
              selected.pop_back();
            }
          }
          // Both policies score the same amount of source data. Packing can
          // consider every scored image within that budget.
          if (examined_bytes >= 2ull * capacity || examined_frames >= 2ull * frame_limit)
            break;
          continue;
        }
        const std::string_view raw_extent(reinterpret_cast<const char *>(raw.data()),
                                          extent.base_bytes);
        const auto prefix = index_bench::base_prefix_frame::common_prefix(raw_extent, positions);
        auto image =
            index_bench::base_rank_record::encode(raw_extent, positions, prefix, share_value);
        const auto dir = index_bench::base_rank_record::parse(
            {image.context.data(), image.context.size()}, image.data.size());
        if (!dir || !index_bench::base_rank_record::validate(*dir))
          return 0;
        bool useful = false;
        for (size_t i = item.first; i < item.last; ++i) {
          const auto lo = std::lower_bound(positions.begin(), positions.end(), ranges[i].begin);
          const auto hi = std::lower_bound(lo, positions.end(), ranges[i].end);
          if (hi == positions.end() || *lo != ranges[i].begin || *hi != ranges[i].end)
            return 0;
          useful |= dir->position(hi - positions.begin()) - dir->position(lo - positions.begin()) <
                    ranges[i].end - ranges[i].begin;
        }
        if (!useful) {
          ++stats->unprofitable;
          continue;
        }
        const auto bytes = sizeof(DpaBaseFrameHeader) + image.data.size();
        const auto count = sizes.size() + 1;
        const auto needed = dpa_scan_corpus_directory_bytes(count) + sizeof(DpaBaseViewWireHeader) +
                            (extents.size() + 1) * sizeof(DpaBaseExtent) +
                            count * sizeof(uint32_t) + payload.size() + bytes +
                            stats->prefix_bytes + stats->rank_directory_bytes +
                            image.context.size();
        if (needed > capacity || count > DpaScanCorpusMaxFrames)
          break;
        const DpaBaseFrameHeader h{extent.base_bytes, uint32_t(image.data.size())};
        const auto *header = reinterpret_cast<const uint8_t *>(&h);
        payload.insert(payload.end(), header, header + sizeof(h));
        payload.insert(payload.end(), image.data.begin(), image.data.end());
        extent.first_frame = sizes.size();
        extent.frame_count = 1;
        sizes.push_back(bytes);
        raw_ends.push_back(extent.base_bytes);
        if (!dir->shared_value.empty()) {
          ++stats->shared_value_extents;
          stats->shared_value_bytes += dir->shared_value.size();
          stats->shared_value_elided_bytes += dir->shared_value.size() * (positions.size() - 1);
        }
        const auto prefix_bytes = sizeof(uint16_t) + prefix.size();
        stats->prefix_bytes += prefix_bytes;
        stats->rank_directory_bytes += image.context.size() - prefix_bytes;
        extents.push_back({extent, std::move(image.context)});
      }

    if (savings_rank) {
      std::sort(selected.begin(), selected.end(), better_savings_density);
      if (placement) {
        const auto scored = selected.size();
        size_t kept = 0, no_fit = 0, kept_after_skip = 0;
        size_t directory_bytes = sizeof(DpaBaseRecycleHeader);
        resident_bytes = resident_frames = 0;
        for (size_t i = 0; i < selected.size(); ++i) {
          auto &item = selected[i];
          const auto bytes = uint32_t(item.image.bytes.size());
          const auto frames = item.image.raw_ends.size();
          const auto metadata = item.charge - bytes;
          if (!frames_fit(resident_bytes + item.charge, resident_frames + frames) ||
              directory_bytes + metadata > placement->directory_capacity)
            continue;
          const auto hole = placement->holes.lower_bound({bytes, 0});
          if (hole == placement->holes.end()) {
            ++no_fit;
            continue;
          }
          const auto [available, offset] = *hole;
          placement->holes.erase(hole);
          if (available > bytes)
            placement->holes.emplace(available - bytes, offset + bytes);
          placement->offsets.emplace(item.extent.address, offset);
          resident_bytes += item.charge;
          resident_frames += frames;
          directory_bytes += metadata;
          if (kept != i)
            selected[kept] = std::move(item);
          ++kept;
          kept_after_skip += no_fit > 0;
        }
        selected.resize(kept);
        std::fprintf(stderr,
                     "art_ra_arm_base_recycle_fit round=%u scored=%zu"
                     " no_fit=%zu selected=%zu after_skip=%zu status=PASS\n",
                     state.round, scored, no_fit, kept, kept_after_skip);
      }
      uint64_t sampled_saved = 0;
      for (const auto &item : selected) {
        add_lz4_directory(item.extent, item.image);
        if (state.retain_heat)
          state.published_heat.emplace(item.extent.address, item.heat);
        sampled_saved += item.saved;
      }
      std::fprintf(stderr,
                   "art_ra_arm_base_admission mode=sampled_savings examined=%zu"
                   " scored_B=%zu scored_frames=%zu resident_charge_B=%zu"
                   " sampled_saved_B=%llu selected=%zu\n",
                   examined, examined_bytes, examined_frames, resident_bytes + fixed_bytes,
                   static_cast<unsigned long long>(sampled_saved), selected.size());
    }
    if (state.refill_misses)
      std::fprintf(stderr, "art_ra_arm_base_miss_refill candidates=%zu examined=%zu extents=%zu\n",
                   candidates.size(), examined, extents.size());
    if (state.round == 2 && !state.refill_misses)
      std::fprintf(stderr,
                   "art_ra_arm_base_renewal_admission no_visit=%u single_visit=%u"
                   " repeat_visit=%u single_published=%zu\n",
                   successor_visits[0], successor_visits[1], successor_visits[2], single_published);
    if (capture_late_delta && !build_hot_delta(dma, delta_ranked, state.epoch, *delta))
      return 0;
    const char *packed_mode = std::getenv("DMINDEX_DPA_RANK_PACKED_DELTA");
    const bool pack = packed_mode && std::string_view(packed_mode) == "1";
    if (pack &&
        (!delta || !capture_late_delta || !lz4 || !parallel_lz4 || !frame_crc || hot_span ||
         split_hot || savings_rank || placement || state.round != 1 ||
         !pack_rank_delta(*delta, capacity, records_per_frame, extents, sizes, raw_ends, payload)))
      return 0;
    if (extents.empty()) {
      const DpaScanCorpusHeader empty{state.epoch, sizeof(DpaScanCorpusHeader), 0};
      std::memcpy(output, &empty, sizeof(empty));
      stats->build.build_ns = ns_since(start) - (delta ? delta->build_ns : 0);
      return sizeof(empty);
    }
    std::sort(extents.begin(), extents.end(),
              [](const auto &a, const auto &b) { return a.extent.address < b.extent.address; });
    sizes[0] = sizeof(DpaBaseViewWireHeader) + extents.size() * sizeof(DpaBaseExtent) +
               (raw_ends.size() + (hot_span ? extents.size() : 0)) * sizeof(uint32_t) +
               stats->prefix_bytes + stats->rank_directory_bytes;
    uint32_t offset = dpa_scan_corpus_directory_bytes(sizes.size());
    std::vector<DpaScanCorpusFrame> frames;
    frames.reserve(sizes.size());
    for (auto size : sizes) {
      frames.push_back({offset, size});
      offset += size;
    }
    if (offset > capacity)
      return 0;
    const DpaScanCorpusHeader header{state.epoch, offset, uint32_t(frames.size())};
    const DpaBaseViewWireHeader directory{state.epoch, uint32_t(extents.size()),
                                          header.count | (lz4 ? DPA_BASE_VIEW_LZ4 : 0) |
                                              (pack ? DPA_BASE_VIEW_PACKED_DELTA : 0) |
                                              (hot_span ? DPA_BASE_VIEW_HOT_SPAN : 0)};
    auto *out = output;
    auto append = [&](const void *from, size_t bytes) {
      std::memcpy(out, from, bytes);
      out += bytes;
    };
    append(&header, sizeof(header));
    append(frames.data(), frames.size() * sizeof(frames[0]));
    append(&directory, sizeof(directory));
    for (const auto &e : extents)
      append(&e.extent, sizeof(e.extent));
    append(raw_ends.data(), raw_ends.size() * sizeof(raw_ends[0]));
    if (hot_span)
      for (const auto &e : extents)
        append(&e.raw_begin, sizeof(e.raw_begin));
    for (const auto &e : extents)
      append(e.context.data(), e.context.size());
    if (savings_rank) {
      for (const auto &item : selected)
        append(item.image.bytes.data(), item.image.bytes.size());
    } else {
      append(payload.data(), payload.size());
    }
    if (size_t(out - output) != offset)
      return 0;
    stats->extents = extents.size();
    stats->frames = frames.size() - 1;
    stats->build.build_ns = ns_since(start) - (delta ? delta->build_ns : 0);
    return offset;
  } catch (...) {
    return 0;
  }
}

extern "C" unsigned dpa_build_online_base(void *learner, void *dma, uint8_t *output,
                                          unsigned capacity, DpaBaseHotStats *stats,
                                          DpaHotDeltaBuild *delta) {
  return build_online_base(learner, dma, output, capacity, stats, delta, nullptr);
}

namespace {
struct RecycleSpan {
  uint32_t offset, bytes;
};
struct RecycleResident {
  uint64_t address, heat;
  uint32_t generation;
  RecycleSpan span;
};
struct BaseRecycle {
  uint64_t epoch = 0;
  std::vector<RecycleResident> residents;
  std::vector<RecycleSpan> free;
};
} // namespace

extern "C" void dpa_base_recycle_close(void *state) { delete static_cast<BaseRecycle *>(state); }

extern "C" bool dpa_base_recycle_register(void **state, const uint8_t *image, unsigned length,
                                          const void *learner) {
  try {
    if (length < sizeof(DpaScanCorpusHeader))
      return false;
    const auto &header = *reinterpret_cast<const DpaScanCorpusHeader *>(image);
    if (header.bytes != length || !header.epoch)
      return false;
    if (!*state)
      *state = new BaseRecycle;
    auto &recycle = *static_cast<BaseRecycle *>(*state);
    recycle.epoch = header.epoch;
    if (!header.count)
      return length == sizeof(header);
    const auto *frames = reinterpret_cast<const DpaScanCorpusFrame *>(image + sizeof(header));
    const auto *view = reinterpret_cast<const DpaBaseViewWireHeader *>(image + frames[0].offset);
    if (!(view->frames & DPA_BASE_VIEW_LZ4) || view->epoch != recycle.epoch)
      return false;
    const auto *extents = reinterpret_cast<const DpaBaseExtent *>(view + 1);
    recycle.residents.reserve(view->extents);
    const auto &heat = static_cast<const OnlineBaseSamples *>(learner)->published_heat;
    for (unsigned i = 0; i < view->extents; ++i) {
      const auto &extent = extents[i];
      const auto start = frames[extent.first_frame].offset;
      const auto last = frames[extent.first_frame + extent.frame_count - 1];
      const auto learned = heat.find(extent.address);
      recycle.residents.push_back({extent.address,
                                   learned == heat.end() ? 0 : learned->second.heat,
                                   uint32_t(extent.generation),
                                   {start, last.offset + last.bytes - start}});
    }
    return true;
  } catch (...) {
    return false;
  }
}

extern "C" unsigned dpa_base_recycle_retire(void *state, void *learner, void *dma, uint8_t *output,
                                            unsigned capacity) {
  try {
    auto &recycle = *static_cast<BaseRecycle *>(state);
    auto &samples = *static_cast<OnlineBaseSamples *>(learner);
    if (recycle.epoch != samples.epoch)
      return 0;
    auto &retired = samples.retired;
    std::sort(retired.begin(), retired.end());
    retired.erase(std::unique(retired.begin(), retired.end()), retired.end());
    std::vector<uint64_t> removed;
    std::map<uint64_t, uint64_t> retired_heat;
    for (const auto &[address, generation] : retired) {
      const auto found =
          std::lower_bound(recycle.residents.begin(), recycle.residents.end(), address,
                           [](const auto &old, uint64_t key) { return old.address < key; });
      if (found == recycle.residents.end() || found->address != address ||
          found->generation != generation)
        continue;
      uint64_t control = 0;
      if (!dpa_prefill_read_blob(dma, address, sizeof(control), &control))
        return 0;
      // Redirect is terminal in the Legacy Extent control word.
      if (control >> 62 != 3 || base_generation(control) != generation)
        continue;
      removed.push_back(address);
      if (!samples.predecessors.empty())
        retired_heat.emplace(address, found->heat);
      recycle.free.push_back(found->span);
    }
    for (auto &[address, prior] : samples.predecessors) {
      const auto heat = retired_heat.find(prior.address);
      if (heat != retired_heat.end())
        prior.heat = heat->second;
    }
    std::sort(recycle.free.begin(), recycle.free.end(),
              [](auto a, auto b) { return a.offset < b.offset; });
    size_t merged = 0;
    for (auto span : recycle.free) {
      if (merged && recycle.free[merged - 1].offset + recycle.free[merged - 1].bytes == span.offset)
        recycle.free[merged - 1].bytes += span.bytes;
      else
        recycle.free[merged++] = span;
    }
    recycle.free.resize(merged);
    std::erase_if(recycle.residents, [&](const auto &entry) {
      return std::binary_search(removed.begin(), removed.end(), entry.address);
    });
    const auto bytes = sizeof(DpaBaseRecycleHeader) + removed.size() * sizeof(uint64_t);
    if (bytes > capacity)
      return 0;
    const DpaBaseRecycleHeader header{
        DpaBaseRecycleRetire, recycle.epoch, uint32_t(bytes), uint32_t(removed.size()), 0,
        samples.round};
    std::memcpy(output, &header, sizeof(header));
    if (!removed.empty())
      std::memcpy(output + sizeof(header), removed.data(), bytes - sizeof(header));
    return bytes;
  } catch (...) {
    return 0;
  }
}

extern "C" unsigned dpa_base_recycle_fill(void *state, void *learner, void *dma, uint8_t *output,
                                          unsigned capacity, DpaBaseHotStats *stats,
                                          bool (*copy_body)(void *, unsigned, const uint8_t *,
                                                            unsigned),
                                          void *copy_context) {
  try {
    auto &recycle = *static_cast<BaseRecycle *>(state);
    auto &samples = *static_cast<OnlineBaseSamples *>(learner);
    DpaBaseRecycleHeader header{DpaBaseRecycleInstall, recycle.epoch, sizeof(header), 0, 0,
                                samples.round};
    const auto bytes_free =
        std::accumulate(recycle.free.begin(), recycle.free.end(), 0u,
                        [](unsigned total, const auto &span) { return total + span.bytes; });
    if (bytes_free <= sizeof(DpaScanCorpusHeader)) {
      std::memcpy(output, &header, sizeof(header));
      return sizeof(header);
    }
    std::erase_if(samples.ranges, [&](const auto &sample) {
      const auto found = std::lower_bound(
          recycle.residents.begin(), recycle.residents.end(), sample.address,
          [](const auto &entry, uint64_t address) { return entry.address < address; });
      return found != recycle.residents.end() && found->address == sample.address;
    });
    const auto *fit_mode = std::getenv("DMINDEX_DPA_BASE_RECYCLE_FIT");
    const bool fit_aware = fit_mode && std::strcmp(fit_mode, "1") == 0;
    RecyclePlacement placement{capacity, {}, {}};
    if (fit_aware)
      for (const auto &hole : recycle.free)
        if (hole.bytes)
          placement.holes.emplace(hole.bytes, hole.offset);
    std::vector<uint8_t> image(bytes_free);
    const auto length = build_online_base(learner, dma, image.data(), image.size(), stats, nullptr,
                                          fit_aware ? &placement : nullptr);
    if (!length)
      return 0;
    const auto &built = *reinterpret_cast<const DpaScanCorpusHeader *>(image.data());
    if (!built.count) {
      std::memcpy(output, &header, sizeof(header));
      return sizeof(header);
    }
    const auto *source_frames =
        reinterpret_cast<const DpaScanCorpusFrame *>(image.data() + sizeof(built));
    const auto *view =
        reinterpret_cast<const DpaBaseViewWireHeader *>(image.data() + source_frames[0].offset);
    const auto *extents = reinterpret_cast<const DpaBaseExtent *>(view + 1);
    const auto *raw = reinterpret_cast<const uint32_t *>(extents + view->extents);
    std::vector<DpaBaseExtent> installed;
    std::vector<DpaScanCorpusFrame> frames;
    std::vector<uint32_t> raw_ends;
    uint64_t copied = 0;
    unsigned without_sample = 0;
    for (unsigned i = 0; i < view->extents; ++i) {
      auto entry = extents[i];
      const auto first = entry.first_frame;
      const auto last = source_frames[first + entry.frame_count - 1];
      const auto source = source_frames[first].offset;
      const auto bytes = last.offset + last.bytes - source;
      auto best = recycle.free.end();
      uint32_t target = 0;
      if (fit_aware) {
        const auto placed = placement.offsets.find(entry.address);
        if (placed == placement.offsets.end())
          return 0;
        target = placed->second;
      } else {
        for (auto it = recycle.free.begin(); it != recycle.free.end(); ++it)
          if (it->bytes >= bytes && (best == recycle.free.end() || it->bytes < best->bytes))
            best = it;
        if (best == recycle.free.end())
          continue;
        target = best->offset;
      }
      const auto catalog_charge =
          sizeof(entry) + entry.frame_count * (sizeof(DpaScanCorpusFrame) + sizeof(uint32_t));
      if (header.bytes + catalog_charge > capacity)
        break;
      if (!copy_body(copy_context, target, image.data() + source, bytes))
        return 0;
      copied += bytes;
      if (!fit_aware) {
        best->offset += bytes;
        best->bytes -= bytes;
      }
      const auto heat = samples.published_heat.find(entry.address);
      if (heat != samples.published_heat.end())
        without_sample += heat->second.without_sample;
      recycle.residents.push_back({entry.address,
                                   heat == samples.published_heat.end() ? 0 : heat->second.heat,
                                   uint32_t(entry.generation),
                                   {target, bytes}});
      entry.first_frame = frames.size();
      installed.push_back(entry);
      for (unsigned j = first; j < first + entry.frame_count; ++j) {
        frames.push_back({target + source_frames[j].offset - source, source_frames[j].bytes});
        raw_ends.push_back(raw[j]);
      }
      header.bytes += catalog_charge;
    }
    if (fit_aware) {
      if (installed.size() != placement.offsets.size())
        return 0;
      recycle.free.clear();
      for (const auto &[bytes, offset] : placement.holes)
        recycle.free.push_back({offset, bytes});
    }
    std::ranges::sort(recycle.residents, {}, &RecycleResident::address);
    header.extents = installed.size();
    header.frames = frames.size();
    auto *buffer = output;
    const auto append = [&](const void *data, size_t bytes) {
      if (bytes)
        std::memcpy(buffer, data, bytes);
      buffer += bytes;
    };
    append(&header, sizeof(header));
    append(installed.data(), installed.size() * sizeof(installed[0]));
    append(frames.data(), frames.size() * sizeof(frames[0]));
    append(raw_ends.data(), raw_ends.size() * sizeof(raw_ends[0]));
    if (buffer - output != header.bytes)
      return 0;
    std::fprintf(stderr,
                 "art_ra_arm_base_recycle_fill round=%u candidates=%u installed=%u"
                 " without_sample=%u released_B=%u copied_B=%llu frames=%u status=PASS\n",
                 samples.round, stats->candidates, header.extents, without_sample, bytes_free,
                 static_cast<unsigned long long>(copied), header.frames);
    return header.bytes;
  } catch (...) {
    return 0;
  }
}

namespace {
struct RankCreditExtent {
  DpaBaseExtent view;
  uint32_t offset, bytes;
};
struct RankCreditBase {
  DpaRankCreditHeader header{};
  std::vector<RankCreditExtent> extents;
  std::thread worker;
  std::atomic<bool> finished{true};
};

bool decode_credit_base(std::span<const uint8_t> encoded, std::span<uint8_t> raw) {
  while (!encoded.empty()) {
    DpaBaseFrameHeader frame;
    if (encoded.size() < sizeof(frame))
      return false;
    std::memcpy(&frame, encoded.data(), sizeof(frame));
    encoded = encoded.subspan(sizeof(frame));
    const bool checked = frame.compressed_bytes & DpaBaseFrameChecksum;
    frame.compressed_bytes &= ~uint32_t(DpaBaseFrameChecksum);
    uint32_t crc = 0;
    if (checked) {
      if (encoded.size() < sizeof(crc))
        return false;
      std::memcpy(&crc, encoded.data(), sizeof(crc));
      encoded = encoded.subspan(sizeof(crc));
    }
    if (!frame.raw_bytes || frame.raw_bytes > raw.size() || !frame.compressed_bytes ||
        frame.compressed_bytes > encoded.size())
      return false;
    auto output = raw.first(frame.raw_bytes);
    const auto n = LZ4_decompress_safe(reinterpret_cast<const char *>(encoded.data()),
                                       reinterpret_cast<char *>(output.data()),
                                       frame.compressed_bytes, frame.raw_bytes);
    if (n != int(output.size()) ||
        (checked && dpa_base_frame_crc(output.data(), output.size()) != crc))
      return false;
    raw = raw.subspan(output.size());
    encoded = encoded.subspan(frame.compressed_bytes);
  }
  return raw.empty();
}

bool collect_rank_keys(std::span<const uint8_t> wire, std::vector<std::string_view> &keys) {
  keys.clear();
  while (!wire.empty()) {
    if (wire.size() < 8)
      return false;
    uint16_t key, value;
    std::memcpy(&key, wire.data(), 2);
    std::memcpy(&value, wire.data() + 2, 2);
    const size_t bytes = (8u + key + value + 7u) & ~size_t(7);
    if (!key || bytes > wire.size())
      return false;
    keys.emplace_back(reinterpret_cast<const char *>(wire.data() + 8), key);
    wire = wire.subspan(bytes);
  }
  return true;
}

size_t rank_credit_bytes(const DpaRankCreditHeader &h) {
  return sizeof(h) + sizeof(uint32_t) * h.extents + h.frames;
}
} // namespace

extern "C" void *dpa_rank_credit_open(const uint8_t *image, unsigned length) {
  try {
    if (length < sizeof(DpaScanCorpusHeader))
      return nullptr;
    const auto &header = *reinterpret_cast<const DpaScanCorpusHeader *>(image);
    if (!header.epoch || header.bytes != length)
      return nullptr;
    auto base = std::make_unique<RankCreditBase>();
    base->header.epoch = header.epoch;
    if (header.count) {
      const auto *frames = reinterpret_cast<const DpaScanCorpusFrame *>(image + sizeof(header));
      const auto *view = reinterpret_cast<const DpaBaseViewWireHeader *>(image + frames[0].offset);
      if (view->frames != (header.count | DPA_BASE_VIEW_LZ4) || view->epoch != header.epoch)
        return nullptr;
      const auto *extents = reinterpret_cast<const DpaBaseExtent *>(view + 1);
      base->extents.reserve(view->extents);
      for (unsigned i = 0; i < view->extents; ++i) {
        const auto &e = extents[i];
        if (!e.first_frame || !e.frame_count || e.first_frame >= header.count ||
            e.frame_count > header.count - e.first_frame)
          return nullptr;
        const auto first = frames[e.first_frame].offset;
        const auto last = frames[e.first_frame + e.frame_count - 1];
        if (first > last.offset || last.offset > length || last.bytes > length - last.offset)
          return nullptr;
        base->extents.push_back({e, first, last.offset + last.bytes - first});
      }
      base->header.extents = view->extents;
      base->header.frames = header.count;
    }
    return rank_credit_bytes(base->header) <= DpaRankCreditReserveBytes - 7 ? base.release()
                                                                            : nullptr;
  } catch (...) {
    return nullptr;
  }
}

extern "C" void dpa_rank_credit_close(void *state) {
  auto *base = static_cast<RankCreditBase *>(state);
  if (base && base->worker.joinable())
    base->worker.join();
  delete base;
}

extern "C" bool dpa_rank_credit_finished(void *state) {
  const auto *base = static_cast<const RankCreditBase *>(state);
  return !base || base->finished.load(std::memory_order_acquire);
}

static unsigned build_rank_credit(const RankCreditBase &base, const uint8_t *base_image,
                                  const uint8_t *bank, const DpaHotDeltaDirectory &delta,
                                  uint8_t *memory) {
  try {
    const auto started = Clock::now();
    const auto &h = base.header;
    const auto failure = [&](const char *what, uint64_t extent = 0) {
      std::fprintf(stderr, "art_ra_arm_rank_credit_failure reason=%s extent=%llu\n", what,
                   static_cast<unsigned long long>(extent));
      return 0u;
    };
    if (delta.epoch != h.epoch || delta.offset < DpaHotDeltaPayloadStart)
      return failure("delta_header");
    const auto bytes = rank_credit_bytes(h);
    std::memset(memory, 0, bytes);
    std::memcpy(memory, &h, sizeof(h));
    auto *cuts = reinterpret_cast<uint32_t *>(memory + sizeof(h));
    auto *counts = reinterpret_cast<uint8_t *>(cuts + h.extents);
    const auto *it = reinterpret_cast<const DpaOrderedDeltaView *>(bank + delta.offset);
    const auto *end = it + delta.count;
    std::array<uint8_t, 32768> raw;
    std::vector<std::string_view> base_keys, delta_keys;
    unsigned built = 0;
    uint64_t decoded_B = 0;
    for (size_t i = 0; i < base.extents.size(); ++i) {
      const auto &resident = base.extents[i];
      const auto &entry = resident.view;
      while (it != end && it->extent < entry.address)
        ++it;
      if (it == end)
        break;
      if (it->extent != entry.address || it->generation != entry.generation ||
          (it->reserved & DpaOrderedDeltaDsOnly))
        continue;
      if (it->offset < DpaHotDeltaPayloadStart || it->offset > delta.offset ||
          it->bytes > delta.offset - it->offset || !it->records || it->records > 170 ||
          !entry.first_frame || entry.first_frame >= h.frames ||
          entry.frame_count > h.frames - entry.first_frame)
        return failure("extent_geometry", entry.address);
      const uint32_t cut = uint32_t(it->records) << 16 | it->bytes;

      if (entry.base_bytes > raw.size() ||
          !decode_credit_base({base_image + resident.offset, resident.bytes},
                              {raw.data(), entry.base_bytes}) ||
          !collect_rank_keys({raw.data(), entry.base_bytes}, base_keys) ||
          !std::is_sorted(base_keys.begin(), base_keys.end()) ||
          (base_keys.size() + DpaRankCreditGroup - 1) / DpaRankCreditGroup != entry.frame_count)
        return failure("base_image", entry.address);
      if (!collect_rank_keys({bank + it->offset, it->bytes}, delta_keys) ||
          delta_keys.size() != it->records)
        return failure("delta_records", entry.address);
      decoded_B += resident.bytes;
      std::sort(delta_keys.begin(), delta_keys.end());
      const auto unique = std::unique(delta_keys.begin(), delta_keys.end());
      auto *group = counts + entry.first_frame;
      for (auto k = delta_keys.begin(); k != unique; ++k) {
        const auto p = std::lower_bound(base_keys.begin(), base_keys.end(), *k);
        if (p == base_keys.begin() || p == base_keys.end() || *p == *k)
          continue;
        const auto rank = p - base_keys.begin();
        ++group[(rank - 1) / DpaRankCreditGroup];
      }
      std::partial_sum(group, group + entry.frame_count, group);
      cuts[i] = cut;
      ++built;
    }
    std::fprintf(stderr,
                 "art_ra_arm_rank_credit revision=1 image_B=%zu rebuilt=%u reused=0"
                 " base_decoded_B=%llu build_ns=%llu status=PASS\n",
                 bytes, built, static_cast<unsigned long long>(decoded_B),
                 static_cast<unsigned long long>(ns_since(started)));
    return bytes;
  } catch (...) {
    return 0;
  }
}

extern "C" bool dpa_rank_credit_start(void *state, const uint8_t *base_image, const uint8_t *bank,
                                      const DpaHotDeltaDirectory *captured, uint8_t *destination) {
  auto &base = *static_cast<RankCreditBase *>(state);
  try {
    base.finished.store(false, std::memory_order_relaxed);
    base.worker = std::thread([&base, base_image, bank, header = *captured, destination] {
      try {
        std::vector<uint8_t> image(rank_credit_bytes(base.header));
        const auto bytes = build_rank_credit(base, base_image, bank, header, image.data());
        if (bytes) {
          std::memcpy(destination + sizeof(uint64_t), image.data() + sizeof(uint64_t),
                      bytes - sizeof(uint64_t));
          __atomic_store_n(reinterpret_cast<uint64_t *>(destination), base.header.epoch,
                           __ATOMIC_RELEASE);
        }
      } catch (...) {
        std::fprintf(stderr, "art_ra_arm_rank_credit_worker status=FAIL\n");
      }
      base.finished.store(true, std::memory_order_release);
    });
    return true;
  } catch (...) {
    base.finished.store(true, std::memory_order_release);
    return false;
  }
}
