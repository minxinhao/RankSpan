#pragma once
#include <functional>

#include "delta/read_plan.h"
#include "art_ra_cache.h"
#include "storage/tree_group_io.h"

namespace index_bench::art_ra {

enum class PutPart : size_t {
  CachedAccepted,
  CachedFallback,
  ColdFirst,
  ColdRetry,
  Maintenance,
  ColdAppend,
  Count
};

struct PutReads {
  uint64_t calls = 0;
  uint64_t upper_reads = 0, upper_bytes = 0;
  uint64_t header_reads = 0, header_bytes = 0;
  uint64_t meta_reads = 0, meta_bytes = 0;
  tree_group::IoCounters io{};
};

// Local counters only. These views overlap each other, but each view is summed separately.
enum class PutPrecheck : size_t {
  GeometryMissing,
  SlotRefresh,
  FaaRejected,
  GenerationUnknown,
  DirectDisabled,
  Other,
  Count
};
struct EventIo {
  uint64_t events = 0;
  tree_group::IoCounters io{};
};
inline tree_group::IoCounters io_total(const tree_group::Io &io) {
  tree_group::IoCounters out{};
  for (const auto &v : io.stats.by) {
    out.reads += v.reads;
    out.writes += v.writes;
    out.atomics += v.atomics;
    out.read_bytes += v.read_bytes;
    out.write_bytes += v.write_bytes;
    out.completions += v.completions;
    out.stages += v.stages;
  }
  return out;
}
inline tree_group::IoCounters io_difference(const tree_group::IoCounters &after,
                                            const tree_group::IoCounters &before) {
  return {after.reads - before.reads,
          after.writes - before.writes,
          after.atomics - before.atomics,
          after.read_bytes - before.read_bytes,
          after.write_bytes - before.write_bytes,
          after.completions - before.completions,
          after.stages - before.stages};
}
inline void add_io(tree_group::IoCounters &out, const tree_group::IoCounters &v) {
  out.reads += v.reads;
  out.writes += v.writes;
  out.atomics += v.atomics;
  out.read_bytes += v.read_bytes;
  out.write_bytes += v.write_bytes;
  out.completions += v.completions;
  out.stages += v.stages;
}

enum class MaintenancePart : size_t { Read, Retry, Merge, Build, Write, Publish, Count };

struct MaintenanceSample {
  uint64_t samples = 0, total_ns = 0, delta_retries = 0;
  std::array<uint64_t, size_t(MaintenancePart::Count)> ns{};
};

enum class SplitStep : size_t {
  LockQ,
  LockP,
  ReadP,
  ReadIncoming,
  Freeze,
  Install,
  WriteNode,
  Redirect,
  Commit,
  UnlockQForRetry,
  CachedParent,
  FindParent,
  RetryRoot,
  Pause,
  Count
};

struct SplitStepStats {
  uint64_t calls = 0, ns = 0, upper_reads = 0, wqe = 0;
  SplitStepStats &operator+=(const SplitStepStats &other) {
    calls += other.calls;
    ns += other.ns;
    upper_reads += other.upper_reads;
    wqe += other.wqe;
    return *this;
  }
};

struct SplitPublicationStats {
  uint64_t events = 0, samples = 0, total_ns = 0, find_parent_walks = 0;
  uint64_t cached_parent_edge = 0, cached_parent_walk = 0;
  std::array<SplitStepStats, size_t(SplitStep::Count)> steps{};
  // Indexed by Q/P, then by locked, changed, or retired Header.
  std::array<std::array<uint64_t, 3>, 2> lock_failures{};
  SplitPublicationStats &operator+=(const SplitPublicationStats &other) {
    events += other.events;
    samples += other.samples;
    total_ns += other.total_ns;
    find_parent_walks += other.find_parent_walks;
    cached_parent_edge += other.cached_parent_edge;
    cached_parent_walk += other.cached_parent_walk;
    for (size_t i = 0; i < steps.size(); ++i)
      steps[i] += other.steps[i];
    for (size_t i = 0; i < lock_failures.size(); ++i)
      for (size_t j = 0; j < lock_failures[i].size(); ++j)
        lock_failures[i][j] += other.lock_failures[i][j];
    return *this;
  }
};

enum class RebuildTailWrite { Full, KnownZero, CheckKnownZero };

struct QueryLocalStats {
  uint64_t scan_calls = 0, extent_visits = 0, crossed_queries = 0;
  uint64_t local_seen = 0, local_samples = 0, local_ns = 0;
  uint64_t locator_calls = 0, locator_samples = 0, locator_ns = 0, pos_ns = 0, ds_plan_ns = 0;
  uint64_t rank_witness_reads = 0, rank_witness_bytes = 0, rank_witness_reused = 0;
  uint64_t meta_seen = 0, meta_samples = 0, meta_wire_bytes = 0, meta_records = 0;
  uint64_t locator_bytes = 0, pos_bytes = 0, range_prefix_bytes = 0, ds_bytes = 0;
  ReadCaches::MetaLookupStats meta_lookup{};
  ReadCaches::MetaFillStats meta_fills{};
};

struct PrefetchStats {
  uint64_t issued = 0, used = 0, unused = 0, bytes = 0, unused_bytes = 0;
};

struct OrderedDeltaView {
  uint64_t extent, image;
  uint16_t generation, count, bytes, reserved;
};
static_assert(sizeof(OrderedDeltaView) == 24);
struct OrderedDeltaBuild {
  static constexpr unsigned TransferBytes = 64 * 1024;
  std::vector<OrderedDeltaView> views;
  r_addr catalog = r_addr::Null();
  uint64_t extents = 0, navigation_bytes = 0, source_bytes = 0;
  uint64_t written_bytes = 0, echo_bytes = 0, materialize_ns = 0;
};
// Native plan trace contains offsets and byte counts only. One buffer per source.
struct DeltaPrefixEvent {
  uint64_t extent;
  uint16_t generation, tail, original_bytes;
  uint8_t original_reads, pieces, kind;
  uint8_t reserved[7]{};
};
static_assert(sizeof(DeltaPrefixEvent) == 24);
struct DeltaPrefixProbe {
  struct Counts {
    uint64_t visits = 0, complete = 0, favorable = 0;
    uint64_t original_bytes = 0, original_reads = 0, saved_bytes = 0, saved_reads = 0;
  };
  std::array<Counts, 2> counts{};
  Bytes events;
};
struct OrderedDeltaStats {
  uint64_t visits = 0, matched = 0, grown = 0, used = 0, with_tail = 0;
  uint64_t prefix_bytes = 0, tail_bytes = 0, saved_bytes = 0, saved_reads = 0;
  uint64_t lookup_samples = 0, lookup_ns = 0, updates = 0;
  void add(const OrderedDeltaStats &x) {
    visits += x.visits;
    matched += x.matched;
    grown += x.grown;
    used += x.used;
    with_tail += x.with_tail;
    prefix_bytes += x.prefix_bytes;
    tail_bytes += x.tail_bytes;
    saved_bytes += x.saved_bytes;
    saved_reads += x.saved_reads;
    lookup_samples += x.lookup_samples;
    lookup_ns += x.lookup_ns;
    updates += x.updates;
  }
};
struct QuiescentExtentRange {
  std::string lower;
  std::optional<std::string> upper;
  uint32_t records;
  r_addr address;
  uint64_t control;
  uint32_t meta_bytes, base_bytes;
};
task<std::vector<QuiescentExtentRange>> quiescent_extent_ranges(tree_group::Io &, r_addr root,
                                                                const ExtentLayout &);

struct DpuDeltaPrefill {
  uint64_t extents = 0, bytes = 0, base_bytes = 0, skipped_extents = 0, skipped_bytes = 0, rpc = 0;
  uint64_t budget_skipped_extents = 0, budget_skipped_bytes = 0;
  uint64_t navigation_bytes = 0, navigation_reads = 0, navigation_batches = 0,
           navigation_read_ns = 0;
  std::vector<tree_group::DpuDeltaResident> resident;
  std::vector<tree_group::DpuOrderedDeltaView> ordered;
};
task<DpuDeltaPrefill> prefill_dpu_delta(tree_group::Io &, r_addr root, const ExtentLayout &,
                                        bool include_base);

task<OrderedDeltaBuild> build_ordered_delta_prefix(tree_group::Io &, r_addr root,
                                                   const ExtentLayout &, tree_group::SourceArena &);

bool parse_side_bi_delta_payload(std::span<const uint8_t>, const DeltaReadPlan &, uint64_t,
                                 std::span<const uint8_t>, std::vector<RecordView> &,
                                 bool *pending_tag = nullptr, bool *full_needed = nullptr);
bool parse_side_ordered_and_tail(std::span<const uint8_t> prefix, std::span<const uint8_t> tail,
                                 const DeltaReadPlan &, uint64_t, std::span<const uint8_t>,
                                 std::vector<RecordView> &, bool *pending_tag = nullptr,
                                 bool *full_needed = nullptr);

struct QueryPlanSample {
  uint64_t control, sequence;
  uint32_t M, B, N, first, last, count;
  uint8_t start, end;
  std::string key, prefix;
  Bytes locator, bitmap, anchors, base, delta, full_base;
};

struct BaseFrameSample {
  uint64_t extent, generation;
  uint32_t first, last;
  std::vector<uint32_t> positions;
  Bytes full_base;
};

struct Coverage {
  uint64_t point_probe = 0, point_base = 0, point_delta = 0, point_stale = 0;
  uint64_t point_tracked = 0, point_published = 0, point_advanced = 0, point_redirected = 0;
  uint64_t ds_ahead = 0, ds_ahead_bytes = 0, ds_ahead_used = 0, newest_ok = 0, newest_miss = 0;
  const std::vector<OrderedDeltaView> *ordered_delta_views = nullptr;
  DeltaPrefixProbe *delta_prefix_probe = nullptr;
  std::array<OrderedDeltaStats, 4> ordered_delta_stats{};
  unsigned ordered_delta_interval = 0;
  // Optional per-Source tracing, using control already obtained by the access.
  // A Put is ordered at its FAA byte offset. A Get consumes offsets < tail.
  struct AccessWitness {
    bool enabled = false, valid = false;
    uint64_t generation = 0, position = 0;
    void note(uint64_t control, uint64_t cut) {
      if (enabled) {
        generation = Control::Legacy::generation(control);
        position = cut;
        valid = true;
      }
    }
  } witness;
  uint64_t appends = 0, ds_published = 0, ordinary = 0, splits = 0, migrations = 0;
  uint64_t double_hits = 0, redirects = 0, crossed_extents = 0;
  uint64_t cached_puts = 0, cached_internal_reads = 0, cursor_reads = 0;
  std::array<PutReads, size_t(PutPart::Count)> put_reads{};
  std::array<EventIo, size_t(PutPrecheck::Count)> put_prechecks{};
  // Ordinary / local split / split with Upper migration; excludes the triggering FAA.
  std::array<EventIo, 3> maintenance_io{}, maintenance_publish_io{};
  uint64_t put_route_miss = 0, put_geometry_miss = 0;
  uint64_t put_ds_direct_attempts = 0, put_ds_direct_accepted = 0, put_ds_generation_missing = 0;
  uint64_t put_built_meta_attempts = 0, put_built_meta_admitted = 0;
  uint64_t put_built_meta_budget_rejects = 0, put_built_meta_bytes = 0;
  uint64_t put_coordinate_hits = 0, put_coordinate_misses = 0, put_coordinate_bytes = 0;
  uint64_t retired_meta_entries = 0, retired_meta_bytes = 0;
  uint64_t slot_refresh_replacements = 0, slot_refresh_meta_entries = 0;
  uint64_t put_coordinate_prefetch_reads = 0, put_coordinate_prefetch_bytes = 0;
  uint64_t put_coordinate_prefetch_used = 0, put_coordinate_prefetch_used_bytes = 0;
  bool audit_put_meta_reads = false;
  std::vector<uint64_t> put_meta_read_addresses;
  uint64_t put_rank_witness_reads = 0, put_rank_witness_bytes = 0;
  uint64_t put_coordinate_trivial = 0, put_coordinate_inline = 0, put_coordinate_inline_bytes = 0;
  uint64_t put_coordinate_geometry_only = 0, put_coordinate_no_entry = 0,
           put_coordinate_fill_attempts = 0, put_coordinate_fill_allocations = 0,
           put_coordinate_fill_admitted = 0, put_coordinate_fill_budget_rejects = 0,
           put_coordinate_fill_busy = 0, put_coordinate_fill_duplicates = 0,
           put_coordinate_fill_copied_bytes = 0, put_coordinate_fill_discarded_bytes = 0,
           put_coordinate_reject_used_sum = 0, put_coordinate_reject_samples = 0;
  uint64_t put_coordinate_reclaim_calls = 0, put_coordinate_reclaim_probes = 0,
           put_coordinate_reclaim_objects = 0, put_coordinate_reclaim_bytes = 0;
  uint64_t put_precheck_reject = 0, put_cached_faa_reject = 0;
  uint64_t put_closed_refresh = 0, put_rebuild_reuse = 0;
  uint64_t ordinary_write_bytes = 0, ordinary_omitted_zero_bytes = 0, ordinary_zero_checks = 0;
  uint64_t split_extent_writes = 0, split_write_bytes = 0;
  uint64_t split_omitted_zero_bytes = 0, split_zero_checks = 0;
  uint64_t put_cold_route_retry = 0, put_cold_closed = 0, put_cold_faa_reject = 0;
  bool sample_maintenance = false, sample_query_local = false;
  QueryLocalStats query_local{};
  bool capture_base_frames = false;
  uint64_t base_frame_visits = 0;
  std::vector<BaseFrameSample> base_frame_samples;
  bool capture_plans = false;
  uint64_t plan_seen = 0;
  std::vector<QueryPlanSample> plan_samples;
  struct DeltaPlans {
    uint64_t calls = 0, bounded = 0, fallback = 0, zero = 0, two = 0;
    uint64_t bytes = 0, candidates = 0;
    uint64_t partial = 0, unknown_bytes = 0;
    uint64_t refine_attempts = 0, refined = 0;
    uint64_t obsolete_skipped = 0, obsolete_learned = 0;
  } delta_plans;

  unsigned prefetch_min_record_bytes = 0;
  PrefetchStats prefetch{};
  bool sample_meta_admission = false;
  ReadCaches::MetaFillStats meta_admission{};
  ReadCaches::MetaFillStats *meta_admission_sample() {
    return sample_meta_admission ? &meta_admission
           : sample_query_local  ? &query_local.meta_fills
                                 : nullptr;
  }
  std::array<MaintenanceSample, 2> maintenance_samples{};
  std::array<SplitPublicationStats, 2> split_publication{};
};

// Diagnostic only: callers must stop every writer/reader before invoking this
// and keep the resulting tree read-only. Upper ranges and the DS wire format
// remain unchanged; Delta's allocation is retained but contains no records.
// Pass only arenas owned by the calling CN: copies of a peer's global arena
// geometry do not share that peer's allocation cursor.
struct BaseOnlyReferenceStats {
  uint64_t extents = 0, records = 0, old_base_bytes = 0, old_delta_bytes = 0;
  uint64_t old_meta_bytes = 0, new_base_bytes = 0, new_meta_bytes = 0;
  uint64_t new_image_bytes = 0, retained_delta_bytes = 0;
};
struct SameValueAppendStats {
  uint64_t extents = 0, appended = 0, skipped_empty = 0, skipped_full = 0;
  uint64_t appended_bytes = 0, prior_delta_bytes = 0;
  uint64_t updated_extents = 0, skipped_no_delta = 0, after_delta_bytes = 0;
};
// Diagnostic setup only, with all other clients quiescent. Append the latest
// value of an existing key once per eligible E through the normal Writer API.
// Skip E without room, and assert that no generation/range/rebuild changed.
task<SameValueAppendStats> append_same_value_reference(tree_group::Io &, tree_group::SourceArena &,
                                                       r_addr root, const ExtentLayout &,
                                                       uint32_t base_capacity,
                                                       unsigned fill_percent = 0,
                                                       ReadCaches *caches = nullptr);
task<BaseOnlyReferenceStats>
compact_base_only_reference(tree_group::Io &, r_addr root, const ExtentLayout &,
                            std::span<tree_group::SourceArena *const> arenas);

class Reader {
public:
  Reader(tree_group::Io &io, r_addr root, ExtentLayout layout, ReadCaches *caches = nullptr,
         Coverage *coverage = nullptr)
      : io_(io), root_(root), layout_(layout), caches_(caches), coverage_(coverage) {
    layout_.validate();
  }

  task<std::optional<std::string>> get(std::string_view key);
  task<std::vector<Record>> scan(std::string_view begin, size_t count);

private:
  tree_group::Io &io_;
  r_addr root_;
  ExtentLayout layout_;
  ReadCaches *caches_;
  Coverage *coverage_;
};

class Writer {
public:
  Writer(tree_group::Io &io, tree_group::SourceArena &arena, r_addr root, ExtentLayout layout,
         uint32_t base_capacity, Coverage *coverage = nullptr, ReadCaches *caches = nullptr,
         bool direct_put_faa = false, RebuildTailWrite tail_write = RebuildTailWrite::Full,
         uint32_t source = UINT32_MAX)
      : io_(io), arena_(arena), root_(root), layout_(layout), base_capacity_(base_capacity),
        coverage_(coverage), caches_(caches), direct_put_faa_(direct_put_faa),
        tail_write_(tail_write), source_(source) {
    layout_.validate();
    art8::check(base_capacity_ > 0 && base_capacity_ <= UINT16_MAX, "ART-RA Base capacity");
    if (direct_put_faa_) {
      if (layout_.ds) {
        // While an overflowed E is still Open, a failed Put stays in the
        // fresh-control recovery loop and cannot complete before Redirect.
        // Thus each serial Source contributes at most one pending FAA there.
        // Redirect is terminal; its unused low fields may wrap without rearming.
        art8::check(caches_ && source_ < layout_.sources,
                    "ART-RA DS direct FAA source/cache bound");
        art8::check((layout_.delta_capacity <= 4096
                         ? uint64_t(layout_.delta_capacity) * (layout_.sources + 1)
                         : uint64_t(layout_.delta_capacity) +
                               (uint64_t(layout_.sources) + 1) * bi_delta::MaxSlot) <=
                            Control::Packed::kTailMask &&
                        layout_.delta_capacity / Control::Packed::kMinRecordBytes +
                                layout_.sources <=
                            Control::Packed::kCountMask,
                    "ART-RA DS per-source reserve bound");
      } else {
        const uint64_t bound = uint64_t(layout_.sources) + 2;
        art8::check(bound <= UINT32_MAX / layout_.delta_capacity / bound,
                    "ART-RA direct Put FAA tail bound");
      }
    }
  }

  task<> initialize();
  task<> put(Record record);

private:
  tree_group::Io &io_;
  tree_group::SourceArena &arena_;
  r_addr root_;
  ExtentLayout layout_;
  uint32_t base_capacity_;
  Coverage *coverage_;
  ReadCaches *caches_;
  bool direct_put_faa_;
  RebuildTailWrite tail_write_;
  uint32_t source_;
};

} // namespace index_bench::art_ra
