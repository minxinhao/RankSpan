namespace cn_read_proxy {
struct Lease;
}
#include "proxy_ready_queue.h"
#pragma once
#include <algorithm>
#include "replica/dpu_delta_protocol.h"
#include <map>
#include "rdma/bltree_rdma_ctx.h"
#include "tree_group_wire.h"
#include <array>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include "wall_perf.h"
#include "locator/a_route_diagnostics.h"

namespace index_bench::base_rank_record {
struct Directory;
}

namespace index_bench::tree_group {
enum class Purpose : size_t {
  Upper,
  Header,
  Directory,
  Base,
  Delta,
  Publication,
  // One physical READ covering an exactly contiguous Base tail and Delta.
  // Appended after the stable historical purpose ids.
  CoalescedPayload,
  Count
};
struct IoCounters {
  uint64_t reads = 0, writes = 0, atomics = 0, read_bytes = 0, write_bytes = 0, completions = 0,
           stages = 0;
};
struct ReadRequest {
  r_addr addr;
  void *dst;
  uint32_t bytes;
  Purpose purpose;
  bool fence_after_previous_reads = false;
  bool base_witness = false;
  bool is_base_payload() const { return purpose == Purpose::Base && !base_witness; }
};
struct WriteRequest {
  r_addr addr;
  const void *src;
  uint32_t bytes;
  Purpose purpose;
};
struct CasRequest {
  r_addr addr;
  uint64_t expected, desired;
  uint64_t *observed;
  Purpose purpose;
};
struct WaitCounters {
  uint64_t awaits = 0, suspends = 0, wait_ns = 0;
};
enum class DetailedIoReason : uint8_t {
  UpperContent,
  UpperValidation,
  ExtentHeader,
  Meta,
  Payload,
  Repair,
  ExtentPost,
  Other,
  Auto
};
struct DetailedIoCounts {
  uint64_t reads = 0, bytes = 0, batches = 0, awaits = 0, suspends = 0, sampled_awaits = 0,
           sampled_suspends = 0, sampled_wait_ns = 0;
};
inline uint64_t perf_wall_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             dmindex::perf::Clock::now().time_since_epoch())
      .count();
}
struct Art8Counters {
  uint64_t upper_validation_reads = 0, upper_validation_bytes = 0, upper_validation_stages = 0;
  uint64_t range_cover_calls = 0, range_cover_parent_busy = 0, range_cover_descendant_busy = 0,
           range_cover_stale = 0, range_cover_alias_mismatch = 0, range_cover_success = 0;
  uint64_t lookups = 0, hints = 0, fast_leaf = 0, fast_internal = 0, root_routes = 0, fallbacks = 0,
           proof_attempts = 0, proof_empty = 0, proof_stale = 0, proof_mismatch = 0,
           proof_incomplete = 0, proof_record_bytes = 0, proof_header_reads = 0,
           proof_header_bytes = 0, proof_base_reads = 0, proof_base_bytes = 0,
           proof_delta_reads = 0, proof_delta_bytes = 0, grows = 0, splits = 0,
           leaf_publications = 0;
};
struct QueryCRCCounts {
  uint64_t calls = 0, bytes = 0;
};
struct QueryCRCPolicyCounts {
  uint64_t Base_records = 0, Base_checked = 0, Base_skipped = 0, Delta_records = 0,
           Delta_checked = 0;
};
// Publication callback only; source/coroutine-private counters, no shared atomics.
struct RangePublishCounters {
  enum Field : size_t {
    Attempts,
    Success,
    Reads,
    ReadBytes,
    Writes,
    WriteBytes,
    Atomics,
    Stages,
    RootReads,
    NodeReads,
    LockReads,
    IncomingReads,
    MutationReads,
    Locations,
    NodeBusy,
    NodeInvalid,
    RootBusy,
    LockBusy,
    LockInvalid,
    LockCas,
    LockCasFail,
    SlotCas,
    SlotCasFail,
    IncomingMismatch,
    HintTry,
    HintSuccess,
    HintFallback,
    HeaderCasTry,
    HeaderCasSuccess,
    HeaderCasRetired,
    SplitHintTry,
    SplitHintSuccess,
    SplitHintMiss,
    SplitHintFail,
    ParentRoot,
    ParentCacheMiss,
    ParentNoContext,
    ParentBadPrefix,
    ParentNoNav,
    ParentKindMismatch,
    ParentLabelOnly,
    ParentStaleChild,
    ParentBackfill,
    SlotOnlyPublish,
    SlotOnlyFailed,
    FreezeNodes,
    FreezeCapacity,
    FreezeSlots,
    FreezeCAS,
    FreezeCASFailed,
    ThawCAS,
    FreezeBatches,
    FreezeRounds,
    FreezeSuspends,
    LocalAttempts,
    LocalSuccess,
    LocalFrozen,
    LocalInstallCAS,
    LocalWrites,
    LocalWriteBytes,
    LocalRetry,
    LocalFull,
    LocalLegacy,
    LocalRevision,
    LocalReorg,
    Count
  };
  static constexpr std::array<std::string_view, Count> names{"attempts",
                                                             "success",
                                                             "reads",
                                                             "read_bytes",
                                                             "writes",
                                                             "write_bytes",
                                                             "atomics",
                                                             "stages",
                                                             "root_reads",
                                                             "node_reads",
                                                             "lock_reads",
                                                             "incoming_reads",
                                                             "mutation_reads",
                                                             "locations",
                                                             "node_busy",
                                                             "node_invalid",
                                                             "root_busy",
                                                             "lock_busy",
                                                             "lock_invalid",
                                                             "lock_cas",
                                                             "lock_cas_fail",
                                                             "slot_cas",
                                                             "slot_cas_fail",
                                                             "incoming_mismatch",
                                                             "hint_try",
                                                             "hint_success",
                                                             "hint_fallback",
                                                             "header_cas_try",
                                                             "header_cas_success",
                                                             "header_cas_retired",
                                                             "split_hint_try",
                                                             "split_hint_success",
                                                             "split_hint_miss",
                                                             "split_hint_fail",
                                                             "parent_root",
                                                             "parent_cache_miss",
                                                             "parent_no_context",
                                                             "parent_bad_prefix",
                                                             "parent_no_nav",
                                                             "parent_kind_mismatch",
                                                             "parent_label_only",
                                                             "parent_stale_child",
                                                             "parent_backfill",
                                                             "slot_only_publish",
                                                             "slot_only_failed",
                                                             "freeze_nodes",
                                                             "freeze_capacity",
                                                             "freeze_slots",
                                                             "freeze_cas",
                                                             "freeze_cas_failed",
                                                             "thaw_cas",
                                                             "freeze_batches",
                                                             "freeze_rounds",
                                                             "freeze_suspends",
                                                             "local_attempts",
                                                             "local_success",
                                                             "local_frozen",
                                                             "local_install_cas",
                                                             "local_writes",
                                                             "local_write_bytes",
                                                             "local_retry",
                                                             "local_fallback_full",
                                                             "local_fallback_legacy",
                                                             "local_fallback_revision",
                                                             "local_fallback_reorg"};
  std::array<uint64_t, Count> values{};
  void add(const RangePublishCounters &x) {
    for (size_t i = 0; i < Count; ++i)
      values[i] += x.values[i];
  }
};
struct DeltaLongGatherTiming {
  uint64_t samples = 0, bytes = 0, ranges = 0, rtt_ns = 0, exposed_ns = 0;
  void add(unsigned nbytes, unsigned nranges, uint64_t rtt, uint64_t exposed) {
    ++samples;
    bytes += nbytes;
    ranges += nranges;
    rtt_ns += rtt;
    exposed_ns += exposed;
  }
};
struct DeltaRpcTiming {
  DeltaLongGatherTiming over15;
  uint64_t samples = 0, bytes = 0, ranges = 0, prep_ns = 0, post_ns = 0, rtt_ns = 0, mn_ns = 0,
           exposed_ns = 0, unpack_ns = 0, mn_reads = 0, observed_to_use_ns = 0,
           exposed_after_observed_ns = 0, cqe_age_count = 0, cqe_age_lo_ns = 0, cqe_age_hi_ns = 0,
           cqe_clock_bad = 0, early_decode_samples = 0, early_decode_wall_ns = 0,
           hidden_decode_lo_ns = 0, hidden_decode_hi_ns = 0;
};
struct DeltaReadBatchTiming {
  uint64_t samples = 0, delta_bytes = 0, base_bytes = 0, total_wqes = 0,
           submit_to_completion_ns = 0;
};
struct ExtentPayloadArrival {
  uint64_t start_ns = 0, submit_ns = 0, base_ns = 0, delta_ns = 0, ready_ns = 0;
  uint64_t base_submit_ns = 0, delta_submit_ns = 0;
  uint32_t base_bytes = 0, delta_bytes = 0;
  bool hot_base = false;
};
struct ExtentPayloadPair {
  ExtentPayloadArrival direct, rpc;
  bool rpc_first = false;
  uint32_t delta_spans = 0, rpc_parts = 0;
};
struct NativePayloadArrival {
  uint64_t start_ns = 0, ready_ns = 0;
  uint64_t base_submit_ns = 0, base_ns = 0, ordered_submit_ns = 0, ordered_ns = 0;
  uint64_t mn_submit_ns = 0, mn_ns = 0;
  uint32_t base_bytes = 0, ordered_bytes = 0, mn_base_bytes = 0, mn_delta_bytes = 0, mn_wqes = 0;
  uint32_t tail_bytes = 0, returned_tail_records = 0;
};

struct DpuPairDemandSample {
  uint64_t extent, time_ns;
  uint32_t generation, base_B, delta_B, base_rows;
  bool overlap;
};

inline constexpr unsigned DpuOrderedTailSavingDefault = 1024;

struct DpuDeltaReuseStats {
  uint64_t probes = 0, control_misses = 0, ordered_hits = 0, tail_hits = 0, both_hits = 0,
           ordered_bytes = 0, tail_bytes = 0, admitted = 0;
  uint64_t same_cut_hits = 0, same_cut_bytes = 0;
};

struct OrderedDeltaAudit {
  enum Outcome {
    Ineligible,
    Missing,
    InvalidCopy,
    Unverified,
    ExtraRead,
    NoSaving,
    Adopted,
    Count
  };
  struct Entry {
    uint64_t samples = 0, planned_bytes = 0, remaining_mn_bytes = 0;
    uint64_t known = 0, ideal_saved_bytes = 0, prefix_saved_bytes = 0;
    uint64_t grown = 0, growth_bytes = 0, tail_bytes = 0;
  };
  uint64_t visits = 0;
  std::array<Entry, Count> outcomes{};
};
struct BaseCowFrameAudit {
  uint64_t resident = 0, sampled = 0, frames = 0, raw_bytes = 0, wire_bytes = 0;
  uint64_t stable_frames = 0, stable_wire_bytes = 0, aligned_frames = 0, aligned_wire_bytes = 0;
};
struct OrderedDeltaDemandAudit {
  struct Visit {
    uint64_t extent, control;
    uint32_t operation;
    uint16_t planned_bytes, exact_bytes, replica_bytes, read_plan_bytes;
    uint8_t outcome, flags, planned_reads, read_plan_reads;
  };
  static_assert(sizeof(Visit) == 32);
  static constexpr uint8_t Exact = 1, DirectoryReady = 2;
  uint32_t operation = 0;
  std::vector<Visit> visits;
};

struct BiDeltaReservationTiming {
  uint64_t faa_post = 0, read_post = 0, faa_complete = 0, read_complete = 0;
};

struct BiDeltaAppendStats {
  uint64_t published = 0, candidates = 0, cross = 0, actual_cross = 0;
  uint64_t paired = 0, paired_published = 0, paired_retry = 0, paired_overflow = 0;
  uint64_t scan_tag_reads = 0, scan_tag_bytes = 0, rebuild_tag_reads = 0, rebuild_tag_bytes = 0;
  uint64_t faa_suspends = 0, read_suspends = 0;
  uint64_t timing_samples = 0, faa_completion_ns = 0, read_completion_ns = 0;
  uint64_t reserve_to_publish_ns = 0, faa_to_publish_issue_ns = 0;
  uint64_t publish_ns = 0;
  uint64_t scan_prefix_reads = 0, scan_prefix_bytes = 0;
  uint64_t scan_pending_reads = 0, scan_pending_bytes = 0;
  uint64_t scan_other_retry_reads = 0, scan_other_retry_bytes = 0;
  uint64_t rebuild_pending_reads = 0;
  uint64_t replica_prefix_uses = 0, replica_tail_uses = 0, replica_dual_tail_uses = 0;
};

struct D1LocatorStats {
  uint64_t packed_builds = 0, fixed_builds = 0, fixed_over_eight = 0, locator_bytes = 0,
           locator_records = 0;
  uint64_t packed_reads = 0, fixed_reads = 0, meta_hits = 0, meta_misses = 0;
};

struct ScanReplicaAccess {
  uint64_t base_catalog_queries = 0, delta_catalog_queries = 0, delta_sidecars = 0,
           heat_samples = 0;
  bool operator==(const ScanReplicaAccess &) const = default;
};

struct IoStats {
  ScanReplicaAccess scan_replica;
  uint64_t short_direct_scans = 0, short_direct_crossings = 0, eligible_short_suffixes = 0;
  D1LocatorStats d1;
  BiDeltaAppendStats bi_append;
  struct PrefixMetrics {
    uint64_t hits = 0, control_B = 0, cold = 0, empty = 0, local = 0, live = 0, partial = 0,
             suffix_reads = 0, suffix_B = 0, pending = 0, invalid = 0, shortened = 0, detached = 0,
             sidecar_rejected = 0, known_B = 0, generation_retries = 0;
  } prefix_metrics;
  OrderedDeltaAudit ordered_delta_audit;
  DpuDeltaReuseStats dpu_delta_reuse;
  uint64_t dpu_ordered_refresh_reads = 0;
  uint64_t delta_prefix_sort_reused = 0, delta_prefix_sort_fallback = 0,
           delta_prefix_sort_merged = 0;
  uint64_t stack_read_batches = 0;
  uint64_t route_check_batches = 0, route_check_words = 0;
  uint64_t batched_blind_reads = 0, batched_blind_used = 0;
  uint64_t blind_witness_cache_hits = 0, blind_witness_cache_bytes = 0;
  uint64_t put_witness_cache_hits = 0, put_witness_cache_bytes = 0;
  uint64_t base_prefetch_reads = 0, base_prefetch_used = 0, base_prefetch_discarded_bytes = 0;
  uint64_t dpu_delta_ds_only_uses = 0, dpu_ds_only_read_mn = 0;
  uint64_t ds_prefix_reads = 0, ds_prefix_saved_bytes = 0, ds_prefix_overflow = 0;
  uint64_t ds_fp_new = 0, ds_fp_clipped = 0, ds_fp_rows = 0, ds_fp_saved_bytes = 0,
           ds_fp_sidecar_clipped = 0;
  uint64_t ds_tag_plan_seen = 0, ds_tag_plan_samples = 0, ds_tag_plan_ns = 0;
  uint64_t ds_tag_fused = 0, ds_tag_partial = 0, ds_tag_partial_saved_bytes = 0,
           ds_tag_partial_unknown_bytes = 0;
  uint64_t dpu_delta_miss_split_reads = 0, dpu_delta_miss_split_saved_bytes = 0;
  uint64_t dpu_delta_miss_third_reads = 0, dpu_delta_miss_third_saved_bytes = 0;
  // First index is the number of Delta READs, second indicates an MN Base READ.
  std::array<std::array<DeltaReadBatchTiming, 2>, 3> delta_read_batches{};
  std::array<DeltaRpcTiming, dpu_delta::TimingModes> dpu_delta_timing{};
  // Transport WQEs are separate from index mutations.
  std::array<uint64_t, 10> dpu_delta{};
  uint64_t dpu_scan_decode_ns = 0, dpu_credit_bypassed = 0, dpu_saving_bypassed = 0;
  uint64_t dpu_credit_recovered = 0, dpu_reply_waiters = 0;
  uint64_t dpu_membership_bypassed = 0, dpu_short_plan_skips = 0;
  uint64_t dpu_base_candidates = 0, dpu_base_reads = 0, dpu_base_queries = 0,
           dpu_base_original_bytes = 0, dpu_base_read_bytes = 0, dpu_base_wait_ns = 0,
           dpu_base_decode_ns = 0, dpu_base_decoded_bytes = 0, dpu_base_frames = 0;
  uint64_t dpu_base_reuse_hits = 0, dpu_base_reuse_saved_bytes = 0;
  uint64_t mn_base_reuse_hits = 0, mn_base_reuse_saved_bytes = 0, base_body_reuse_busy = 0;
  uint64_t local_base_body_candidates = 0, local_base_body_oversize = 0,
           local_base_body_wide_hits = 0;
  uint64_t dpu_base_delta_joint = 0, dpu_base_decode_first = 0, dpu_base_decode_first_ns = 0;
  uint64_t dpu_base_joint_attempts = 0, dpu_base_joint_replies = 0, dpu_base_joint_bytes = 0;
  uint64_t dpu_ordered_delta_reads = 0, dpu_ordered_delta_bytes = 0, dpu_ordered_delta_wait_ns = 0;
  uint64_t dpu_packed_delta_reads = 0, dpu_packed_delta_bytes = 0, dpu_packed_edge_bytes = 0;
  uint64_t dpu_ordered_delta_tail_reads = 0, dpu_ordered_delta_saved_bytes = 0;
  uint64_t dpu_ordered_delta_extra_tail = 0, dpu_ordered_delta_extra_saved_bytes = 0;
  uint64_t dpu_control_reads = 0, dpu_control_matches = 0, dpu_control_grown = 0,
           dpu_control_both = 0, dpu_control_discarded_base = 0, dpu_control_discarded_delta = 0;
  uint64_t dpu_control_grown_reused = 0, dpu_control_grown_tail_bytes = 0,
           dpu_control_grown_ordered = 0, dpu_control_witness_reads = 0,
           dpu_control_rank_misses = 0;
  uint64_t dpu_control_meta_reads = 0, dpu_control_meta_matches = 0, dpu_control_unverified = 0;
  uint64_t dpu_source_fixture_checks = 0;
  uint64_t dpu_base_no_copy = 0, dpu_base_stale_copy = 0, dpu_base_no_saving = 0,
           dpu_base_ineligible = 0;
  uint64_t dpu_base_span_outside = 0, dpu_base_span_near = 0;
  uint64_t dpu_base_mixed_reads = 0, dpu_base_mixed_mn_bytes = 0, dpu_base_mixed_saved_bytes = 0;
  uint64_t dpu_base_mixed_decode_reordered = 0, dpu_base_mixed_mn_pending = 0;
  uint64_t dpu_base_extra_matches = 0, dpu_base_extra_selected = 0;
  uint64_t dpu_base_renew_matches = 0, dpu_base_renew_selected = 0;
  uint64_t dpu_scan_read_hits = 0, dpu_scan_read_bytes = 0, dpu_scan_read_wait_ns = 0;
  uint64_t local_scan_reply_hits = 0;
  uint64_t dpu_scan_scratch_writes = 0, dpu_scan_scratch_bytes = 0;
  QueryCRCPolicyCounts query_crc_policy{};
  std::array<QueryCRCCounts, 2> query_crc{};
  std::array<IoCounters, 8> by_mn{};
  WaitCounters proxy_wait{};
  std::array<DetailedIoCounts, 8> detailed_io{};
  Art8Counters art8{};
  std::array<WaitCounters, 5> waits{};
  uint64_t fine_active_wall_ns = 0; // Upper / Base meta / payload / publication

  std::array<IoCounters, size_t(Purpose::Count)> by{};
  uint64_t batches = 0, cas_batches = 0, cas_batch_suspends = 0, upper_retired_nodes = 0,
           upper_retired_bytes = 0;
  std::array<uint64_t, 64> upper_growth{};
  // Source/coroutine-private lookup-attempt classifications, not request hits.
  uint64_t upper_lookup_attempts = 0, upper_terminal_hits = 0, upper_internal_hits = 0,
           upper_misses = 0, upper_bypasses = 0;
  uint64_t directory_successful_fills = 0;
  uint64_t upper_probe_calls = 0, upper_candidates_visited = 0, upper_cap_fallbacks = 0;
};
namespace dpu_delta {
struct Header;
struct PrefillItem;
} // namespace dpu_delta
class ScanReplyDirectory {
  struct Entry {
    uint32_t offset, length, id;
  };
  std::vector<char> bytes_;
  std::vector<Entry> entries_;
  std::string_view key(const Entry &) const;

public:
  void add(std::string_view key, uint32_t id);
  void finish();
  uint32_t find(std::string_view key) const;
  size_t size() const { return entries_.size(); }
  size_t allocated_bytes() const { return bytes_.capacity() + entries_.capacity() * sizeof(Entry); }
};

struct LocalScanReplies {
  ScanReplyDirectory keys;
  std::vector<uint8_t> image;
  std::vector<Record> frame(uint32_t id, uint32_t limit) const;
};

std::vector<Record> decode_scan_reply_records(const uint8_t *payload, size_t bytes, uint32_t count);

struct DpuHotScanTable {
  uint64_t epoch = 0;
  uint32_t round = 0;
  ScanReplyDirectory keys;
  std::vector<DpaScanCorpusFrame> remote_frames;
};

using DpuBaseExtent = DpaBaseExtent;

struct DpuBaseView {
  uint64_t epoch = 0;
  bool lz4 = false, packed_delta = false;
  std::vector<DpuBaseExtent> extents;
  std::vector<uint32_t> raw_begins, raw_ends;
  std::vector<DpaScanCorpusFrame> frames;
  std::vector<uint32_t> context_offsets;
  std::string contexts;

  const DpuBaseExtent *find(uint64_t address) const {
    const auto it =
        std::lower_bound(extents.begin(), extents.end(), address,
                         [](const auto &extent, uint64_t key) { return extent.address < key; });
    return it != extents.end() && it->address == address ? &*it : nullptr;
  }
};

struct BasePayloadGeometry {
  uint32_t meta_bytes, base_bytes, first_rank, last_rank;
  bool allow_local_body = false;
};

struct DpuDeltaResident {
  uint64_t extent;
  uint32_t generation, bytes;
};
static_assert(sizeof(DpuDeltaResident) == 16);

using DpuOrderedDeltaView = DpaOrderedDeltaView;
static_assert(sizeof(DpuOrderedDeltaView) == 24);
// CN-local tag. Shared bodies can be referenced by either catalog.
inline constexpr uint32_t DpuOrderedDeltaSecondCatalog = UINT32_C(1) << 30;

struct DpuOrderedDeltaRead {
  uint32_t offset, bytes;
  uint8_t *destination;
  uint32_t before = 0, cut_bytes = 0;
};

// Original Base frames and stable DS-ordered Delta fragments share an immutable image.
// Directory words retain the raw Base endpoint and the cumulative Delta byte endpoint.
struct DpuPackedPayload {
  const DpuBaseView *view = nullptr;
  const DpuOrderedDeltaRead *delta = nullptr;
  uint32_t extent_first = 0, base_first = 0, base_stop = 0, delta_first = 0, delta_stop = 0;
  uint32_t wire_offset = 0, combined_offset = 0, combined_bytes = 0, extra_bytes = 0;
  uint32_t delta_before(unsigned f) const {
    return f == extent_first ? 0 : dpa_packed_delta_end(view->raw_ends[f - 1]);
  }
  uint32_t base_bytes(unsigned f) const {
    return view->frames[f].bytes - (dpa_packed_delta_end(view->raw_ends[f]) - delta_before(f));
  }
  uint32_t delta_address(unsigned f, uint32_t logical) const {
    return view->frames[f].offset + base_bytes(f) + (logical - delta_before(f));
  }
};

// The cache lives for one immutable DPU directory publication. Control and
// byte coordinates come from the caller's already validated read snapshot.
struct BaseBodyCacheKey {
  uint64_t extent = 0;
  uint32_t generation = 0, begin = 0, bytes = 0;
  unsigned mn = 0;
  bool operator==(const BaseBodyCacheKey &) const = default;
};

template <unsigned Slots, bool Shared = false, unsigned Capacity = 4096> class BaseBodyCache {
public:
  using Key = BaseBodyCacheKey;
  static constexpr unsigned PayloadBytes = Capacity;

  bool reuse(const Key &key, void *out, uint64_t *busy = nullptr) {
    auto &slot = for_key(key);
    if (!acquire(slot, busy))
      return false;
    const bool hit = slot.key == key;
    if (hit)
      std::memcpy(out, slot.body.data(), key.bytes);
    if constexpr (Shared)
      slot.lock.clear(std::memory_order_release);
    return hit;
  }

  void remember(const Key &key, const void *from, uint64_t *busy = nullptr) {
    auto &slot = for_key(key);
    if (!acquire(slot, busy))
      return;
    std::memcpy(slot.body.data(), from, key.bytes);
    slot.key = key;
    if constexpr (Shared)
      slot.lock.clear(std::memory_order_release);
  }

private:
  struct NoLock {};
  struct Slot {
    Key key;
    [[no_unique_address]] std::conditional_t<Shared, std::atomic_flag, NoLock> lock{};
    std::array<uint8_t, PayloadBytes> body;
  };
  static bool acquire(Slot &slot, uint64_t *busy) {
    if constexpr (Shared) {
      if (slot.lock.test_and_set(std::memory_order_acquire)) {
        if (busy)
          ++*busy;
        return false;
      }
    }
    return true;
  }
  Slot &for_key(const Key &key) {
    uint64_t h = key.extent ^ (uint64_t(key.begin) << 23) ^ (uint64_t(key.mn) << 48);
    h = (h ^ (h >> 30)) * 0xbf58476d1ce4e5b9ULL;
    h = (h ^ (h >> 27)) * 0x94d049bb133111ebULL;
    return slots_[(h ^ (h >> 31)) % Slots];
  }
  std::array<Slot, Slots> slots_{};
};

using DpuBaseBodyCache = BaseBodyCache<32>;
using SharedBaseBodyCache = BaseBodyCache<512, true>;
using WideBaseBodyCache = BaseBodyCache<384, true, 5440>;
static_assert(sizeof(WideBaseBodyCache) <= sizeof(SharedBaseBodyCache));
static_assert(16 * sizeof(DpuBaseBodyCache) <= 3 * (1u << 20));
static_assert(sizeof(SharedBaseBodyCache) <= 3 * (1u << 20));

class BlindWitnessCache {
public:
  struct Entry {
    r_addr extent{};
    uint32_t generation = 0, rank = 0, bytes = 0;
    std::array<uint8_t, 128> record;
  };

  const Entry *find(r_addr extent, unsigned rank, unsigned bytes) {
    const auto &entry = slot(extent, rank);
    if (entry.generation && entry.extent.mem_id == extent.mem_id &&
        entry.extent.p_addr == extent.p_addr && entry.rank == rank && entry.bytes == bytes)
      return &entry;
    return nullptr;
  }

  void remember(r_addr extent, unsigned generation, unsigned rank,
                std::span<const uint8_t> record) {
    if (record.size() > Entry{}.record.size())
      return;
    auto &entry = slot(extent, rank);
    entry.extent = extent;
    entry.generation = generation;
    entry.rank = rank;
    entry.bytes = record.size();
    std::memcpy(entry.record.data(), record.data(), record.size());
  }

private:
  static constexpr unsigned Slots = 128;
  Entry &slot(r_addr extent, unsigned rank) {
    uint64_t h = (extent.p_addr >> 6) ^ (uint64_t(extent.mem_id) << 42) ^ (uint64_t(rank) << 31);
    h = (h ^ (h >> 30)) * 0xbf58476d1ce4e5b9ULL;
    h = (h ^ (h >> 27)) * 0x94d049bb133111ebULL;
    return entries_[(h ^ (h >> 31)) & (Slots - 1)];
  }
  std::array<Entry, Slots> entries_{};
};

static_assert(16 * sizeof(BlindWitnessCache) < (1u << 20));

class DpuDeltaBodyCache {
public:
  struct Key {
    uint64_t extent = 0, control = 0;
    uint32_t tail_begin = 0;
    unsigned mn = 0;
    // Equal cuts of the same Extent have the same sorted body in either bank.
    uint32_t prefix_bytes = 0, generation = 0;
    bool operator==(const Key &) const = default;
  };
  struct Hit {
    bool ordered = false, tail = false;
  };
  static constexpr size_t BudgetMiB = 7;
  explicit DpuDeltaBodyCache(bool reuse_cut = false) : reuse_cut_(reuse_cut) {}

  Hit reuse(const Key &key, uint32_t ordered_begin, std::span<uint8_t> ordered,
            std::span<uint8_t> tail, DpuDeltaReuseStats &stats) {
    ++stats.probes;
    auto &slot = for_key(key);
    std::unique_lock lock(slot.mu, std::try_to_lock);
    if (!lock)
      return {};
    const bool exact = slot.key == key;
    if (!exact) {
      stats.control_misses += slot.key.extent == key.extent && slot.key.mn == key.mn &&
                              slot.key.tail_begin == key.tail_begin &&
                              slot.key.control != key.control;
      // The sorted body of a published cut is immutable within this Base
      // generation, even when a later Control exposes additional tail bytes.
      const bool same_cut = reuse_cut_ && key.generation && slot.key.generation == key.generation &&
                            slot.key.extent == key.extent && slot.key.mn == key.mn &&
                            slot.key.prefix_bytes == key.prefix_bytes;
      if (!same_cut)
        return {};
    }
    Hit hit;
    if (exact && !tail.empty() && tail.size() == slot.tail_bytes) {
      std::memcpy(tail.data(), slot.body.data(), tail.size());
      hit.tail = true;
      ++stats.tail_hits;
      stats.tail_bytes += tail.size();
    }
    if (!ordered.empty() && ordered_begin >= slot.ordered_begin) {
      const auto begin = ordered_begin - slot.ordered_begin;
      if (begin <= slot.ordered_bytes && ordered.size() <= slot.ordered_bytes - begin) {
        std::memcpy(ordered.data(), slot.body.data() + slot.tail_bytes + begin, ordered.size());
        hit.ordered = true;
        ++stats.ordered_hits;
        stats.ordered_bytes += ordered.size();
        stats.same_cut_hits += !exact;
        stats.same_cut_bytes += !exact ? ordered.size() : 0;
      }
    }
    stats.both_hits += hit.ordered && hit.tail;
    return hit;
  }

  void remember(const Key &key, uint32_t ordered_begin, std::span<const uint8_t> ordered,
                std::span<const uint8_t> tail) {
    const size_t tail_bytes = tail.size() <= PayloadBytes ? tail.size() : 0;
    const size_t ordered_bytes = ordered.size() <= PayloadBytes - tail_bytes ? ordered.size() : 0;
    if (!tail_bytes && !ordered_bytes)
      return;
    auto &slot = for_key(key);
    std::unique_lock lock(slot.mu, std::try_to_lock);
    if (!lock)
      return;
    if (tail_bytes)
      std::memcpy(slot.body.data(), tail.data(), tail_bytes);
    if (ordered_bytes)
      std::memcpy(slot.body.data() + tail_bytes, ordered.data(), ordered_bytes);
    slot.key = key;
    slot.ordered_begin = ordered_begin;
    slot.tail_bytes = tail_bytes;
    slot.ordered_bytes = ordered_bytes;
  }

private:
  static constexpr size_t Slots = 4096, PayloadBytes = 1536;
  struct Slot {
    std::mutex mu;
    Key key;
    uint32_t ordered_begin = 0;
    uint16_t tail_bytes = 0, ordered_bytes = 0;
    std::array<uint8_t, PayloadBytes> body;
  };
  static_assert(sizeof(Slot) * Slots <= BudgetMiB * (1 << 20));

  Slot &for_key(const Key &key) {
    uint64_t h = (key.extent ^ (uint64_t(key.mn) << 48));
    h = (h ^ (h >> 30)) * 0xbf58476d1ce4e5b9ULL;
    h = (h ^ (h >> 27)) * 0x94d049bb133111ebULL;
    return entries_[(h ^ (h >> 31)) & (Slots - 1)];
  }

  std::array<Slot, Slots> entries_{};
  bool reuse_cut_;
};

struct DpuBaseSampleBuffer {
  std::vector<DpaBaseHotSample> ranges;
  uint64_t dropped = 0;
  size_t limit = DpaBaseHotMaxRangesPerSource;
  bool only_missing = false, record_predecessor = false;

  void append(const DpaBaseHotSample &sample) {
    if (!limit || ranges.size() < limit)
      ranges.push_back(sample);
    else
      ++dropped;
  }
};

struct BaseAccessAudit {
  enum Outcome : uint8_t { NoBase, BeforeDirectory, NoCopy, StaleCopy, NoSaving, Used, Ineligible };
  struct Visit {
    uint64_t address;
    uint32_t operation, key, generation;
    uint16_t meta_bytes, base_bytes, begin, end, replica_bytes;
    uint8_t outcome, scan_len;
  };
  struct Rebuild {
    uint64_t before, after;
    uint32_t generation, next_generation, operation, split;
  };
  static_assert(sizeof(Visit) == 32 && sizeof(Rebuild) == 32);
  uint32_t operation = 0, key = 0;
  uint8_t scan_len = 0;
  std::vector<Visit> visits;
  std::vector<Rebuild> rebuilds;
};

// Per-source admission history for speculative payload reads.
struct VerifiedDeltaCuts {
  struct Entry {
    uint64_t address = 0;
    uint64_t control = 0;
    unsigned memory_node = 0;
    bool matches(r_addr extent, uint64_t expected) const {
      return address == extent.p_addr && memory_node == extent.mem_id && control == expected;
    }
  };
  std::array<Entry, 256> cuts{};
  Entry &slot(r_addr extent) {
    const auto address = uint64_t(extent.p_addr);
    return cuts[((address >> 6) ^ (address >> 15) ^ (address >> 24)) % cuts.size()];
  }
};

class Io {
public:
  virtual ~Io() = default;
  virtual task<> read(r_addr, void *, uint32_t, Purpose) = 0;
  virtual task<> write(r_addr, const void *, uint32_t, Purpose) = 0;
  virtual task<uint64_t> cas(r_addr, uint64_t expected, uint64_t desired,
                             Purpose) = 0;                    // old value
  virtual task<uint64_t> reserve(r_addr, uint32_t bytes) = 0; // complete old 64-bit word
  virtual task<uint64_t> reserve_ds(r_addr, uint32_t) {
    throw std::runtime_error("DS joint FAA not implemented by this Io");
    co_return 0;
  }
  virtual task<uint64_t> cas_field(r_addr, uint64_t, uint64_t, uint64_t, Purpose) {
    throw std::runtime_error("masked publication not implemented by this Io");
    co_return 0;
  }
  virtual task<uint64_t> write_publish(r_addr a, const void *src, uint32_t n, r_addr publish,
                                       uint64_t expected, uint64_t desired, uint64_t mask,
                                       Purpose p) {
    co_await write(a, src, n, p);
    co_return co_await cas_field(publish, expected, desired, mask, p);
  }
  virtual task<> read_batch(std::vector<ReadRequest>) = 0;
  // Multiple requests per worker can overlap short RDMA reads.
  bool pipelined_requests = false;
  std::optional<r_addr> load_extra_write_target;
  bool dpu_delta_enabled = false, dpu_full_scan_enabled = false, dpu_scan_credit = false;
  bool dpu_delta_prefill_empty = false, dpu_delta_credit_on_reply = false,
       dpu_delta_reply_events = false;
  bool dpu_scan_raw = false;
  bool dpu_scan_read = false;
  bool dpu_hot_scan_mode = false;
  std::shared_ptr<const LocalScanReplies> local_scan_replies;
  unsigned dpu_mn_count = 1;
  std::array<const std::atomic<const DpuBaseView *> *, 2> dpu_learned_base{};
  std::array<const std::atomic<const DpuBaseView *> *, 2> dpu_renewed_base{};
  std::array<DpuBaseSampleBuffer *, 2> dpu_base_capture{};
  DpuBaseSampleBuffer *dpu_base_successors = nullptr;
  DpuBaseSampleBuffer *dpu_base_retirements = nullptr;
  DpuBaseSampleBuffer *dpu_delta_successors = nullptr;
  uint64_t dpu_delta_demand_sequence = 0;
  BaseAccessAudit *base_access_audit = nullptr;
  OrderedDeltaDemandAudit *ordered_delta_demand = nullptr;
  BaseCowFrameAudit base_cow_frames;
  std::shared_ptr<const DpuHotScanTable> dpu_hot_scans;
  const std::atomic<const DpuHotScanTable *> *dpu_learned_scans = nullptr;
  unsigned dpu_min_scan_length = 0;
  bool dpu_early_direct = false;
  bool bypass_scan_replicas(size_t original_count) const {
    return dpu_early_direct && original_count < dpu_min_scan_length;
  }
  bool dpu_delta_timing = false, dpu_overlap_base_decode = false, dpu_delta_source_compare = false;
  bool dpu_base_delta_reply = false;
  bool dpu_delta_gather_compare = false, dpu_delta_raw_compare = false;
  bool dpu_delta_prune_prefill = false, dpu_delta_batch_prefill = false;
  unsigned dpu_delta_prefill_limit_mib = 0;
  bool dpu_delta_membership = false, dpu_delta_batch_walk = false,
       dpu_delta_skip_short_plan = false;
  const std::vector<DpuDeltaResident> *dpu_delta_resident = nullptr;
  bool dpu_ordered_delta = false, dpu_online_ordered_delta = false;
  bool dpu_overlap_control = false, dpu_overlap_cached_control = false,
       dpu_overlap_grown_tail = false;
  std::unique_ptr<VerifiedDeltaCuts> dpu_verified_delta_cuts;
  const std::vector<DpuOrderedDeltaView> *dpu_ordered_delta_views = nullptr;
  const std::atomic<const std::vector<DpuOrderedDeltaView> *> *dpu_learned_ordered_delta = nullptr;
  const std::vector<uint8_t> *dpu_ordered_delta_ds = nullptr;
  const std::vector<uint8_t> *dpu_ordered_refresh_ds = nullptr;
  const std::atomic<const std::vector<uint8_t> *> *dpu_rank_credit = nullptr;
  uint64_t rank_credit_clipped = 0, rank_credit_rows = 0;
  uint32_t dpu_ordered_refresh_region = UINT32_MAX;
  DpuDeltaBodyCache *dpu_delta_body_cache = nullptr;
  SharedBaseBodyCache *shared_base_body_cache = nullptr;
  WideBaseBodyCache *wide_base_body_cache = nullptr;
  std::unique_ptr<BlindWitnessCache> blind_witness_cache;
  bool scan_witness_reuse = false, put_witness_reuse = false;
  std::optional<unsigned> dpu_delta_min_saving;
  unsigned dpu_ordered_tail_min_saving = DpuOrderedTailSavingDefault;
  unsigned dpu_source = 0, dpu_local_sources = 1, dpu_group_size = 1;
  virtual void register_dpu_delta() {}
  virtual void connect_dpu_delta() {}
  uint16_t dpu_request_phase = 0xd304;
  bool pair_extent_payload = false, pair_delta_order = false, dpu_delta_first = false;
  uint32_t pair_random = 0;
  ExtentPayloadArrival *payload_arrival = nullptr;
  std::vector<ExtentPayloadPair> payload_pairs;
  bool observe_native_payload = false;
  uint64_t native_payload_sequence = 0;
  NativePayloadArrival *native_payload_arrival = nullptr;
  std::vector<NativePayloadArrival> native_payload_samples;
  bool observe_pair_demand = false;
  uint64_t pair_demand_sequence = 0;
  std::vector<DpuPairDemandSample> pair_demand_samples;
  virtual task<> prepare_dpu_delta() { co_return; }
  virtual task<> reset_dpu_delta(uint64_t, uint64_t, unsigned, unsigned) { co_return; }
  virtual task<> prefill_dpu_delta(r_addr, uint64_t, uint32_t, uint32_t) {
    require(false, "DPU prefill unavailable");
    co_return;
  }
  virtual task<> prefill_dpu_delta_batch(unsigned, std::span<const dpu_delta::PrefillItem>) {
    require(false, "DPU batch prefill unavailable");
    co_return;
  }
  virtual task<> finish_dpu_delta_prefill(unsigned, uint64_t, uint64_t) {
    require(false, "DPU prefill unavailable");
    co_return;
  }
  virtual task<std::vector<Record>> scan_on_dpu(r_addr, std::string_view, uint32_t, uint32_t,
                                                uint64_t &, uint32_t = 0,
                                                const DpuHotScanTable * = nullptr) {
    throw std::runtime_error("DPU full Scan unavailable");
    co_return std::vector<Record>{};
  }
  virtual task<> close_dpu_delta() { co_return; }
  virtual bool start_base_prefetch(r_addr, uint32_t, const ReadRequest &) { return false; }
  virtual task<> discard_base_prefetch() { co_return; }
  virtual bool try_acquire_dpu_delta_credit(unsigned) { return false; }
  virtual void release_dpu_delta_credit(unsigned) noexcept {}
  // The selected ranges refer to this validated Extent snapshot.
  virtual task<> read_extent_payload(r_addr, uint64_t, BasePayloadGeometry,
                                     std::vector<ReadRequest> requests,
                                     const DpuOrderedDeltaRead *ordered = nullptr) {
    require(!ordered, "DPU ordered Delta requires native I/O");
    return read_batch(std::move(requests));
  }
  virtual task<bool> read_delta_batch(r_addr, uint64_t, BasePayloadGeometry,
                                      std::vector<ReadRequest>) {
    throw std::runtime_error("DPU Delta backend unavailable");
    co_return false;
  }
  virtual task<> write_batch(std::vector<WriteRequest> requests) {
    for (auto &r : requests)
      co_await write(r.addr, r.src, r.bytes, r.purpose);
  }
  virtual task<> cas_batch(std::vector<CasRequest> r) {
    for (auto &x : r) {
      *x.observed = co_await cas(x.addr, x.expected, x.desired, x.purpose);
      ++stats.cas_batches;
    }
  }
  virtual task<> pause() = 0;
  std::shared_ptr<cn_read_proxy::Lease> proxy_round;
  r_addr proxy_extent{};
  bool proxy_extent_known = false;
  dmindex::perf::Perf perf;
  ARouteDiagnostics a_diag;
  IoStats stats;
  RangePublishCounters *range_publish = nullptr;
  void publish_count(RangePublishCounters::Field f, uint64_t n = 1) {
    if (range_publish)
      range_publish->values[f] += n;
  }
  dmindex::rdma_observation::Observer observation;
  bool observation_enabled = false;
  bool plain_ds_publish_during_load = false;
  bool audit_ds = false; // post-Load/final verifier only, outside timed query windows
  struct CrcPairs {
    uint64_t parent_calls = 0, parent_samples = 0, parent_wall_ns = 0;
    uint64_t total_crc_calls = 0, total_crc_bytes = 0;
    uint64_t crc_calls = 0, crc_bytes = 0, crc_wall_ns = 0;
  } crc_pairs;
  bool crc_pair_active = false;
  void configure_observation(dmindex::perf::Config c, uint64_t source) {
    observation_enabled = c.enabled;
    observation.reset(c.sample_log2, source);
    crc_pairs = {};
    crc_pair_active = false;
    const char *ad = std::getenv("DMINDEX_A_ROUTE_DIAGNOSTICS");
    a_diag.configure(c.enabled && ad && std::string_view(ad) == "1", source);
  }
  template <class F> decltype(auto) observed_submit(F &&f) {
    dmindex::rdma_observation::Scope binding(observation_enabled ? &observation : nullptr);
    return std::forward<F>(f)();
  }
  // One parent cohort: the child clocks are deliberately inside the sampled
  // parser. This closes observed times, not uninstrumented CRC CPU cost.
  template <class F> decltype(auto) measure_delta_parse(F &&f) {
    auto metric =
        detailed_perf ? dmindex::perf::Metric::DDeltaParse : dmindex::perf::Metric::RecordParse;
    const auto before = perf.data()[size_t(metric)].wall_ns;
    auto token = perf.Start(metric);
    const bool previous = crc_pair_active;
    const bool paired = observation_enabled && detailed_perf && bool(token);
    crc_pair_active = paired;
    if (observation_enabled && detailed_perf)
      ++crc_pairs.parent_calls;
    auto finish = [&] {
      perf.Stop(token);
      if (paired) {
        ++crc_pairs.parent_samples;
        crc_pairs.parent_wall_ns += perf.data()[size_t(metric)].wall_ns - before;
      }
      crc_pair_active = previous;
    };
    try {
      if constexpr (std::is_void_v<std::invoke_result_t<F>>) {
        std::forward<F>(f)();
        finish();
        return;
      } else {
        decltype(auto) result = std::forward<F>(f)();
        finish();
        return result;
      }
    } catch (...) {
      token.Failed();
      finish();
      throw;
    }
  }
  uint64_t fine_wall_mark = 0, fine_wall_accum = 0;
  bool fine_active = false; // source-local, set only for sampled index calls
  bool validate_query_base_crc =
      true;                   // phase/context policy; defaults to validation, never controls Delta
  bool detailed_perf = false; // quiescent per-window switch; source/coroutine private
  DetailedIoReason detailed_reason = DetailedIoReason::Auto;
  uint64_t detailed_base_records = 0, detailed_delta_records = 0, detailed_base_parse_bytes = 0,
           detailed_delta_parse_bytes = 0;
};
inline DetailedIoReason resolve_detailed_reason(const Io &io, Purpose p) {
  if (io.detailed_reason != DetailedIoReason::Auto)
    return io.detailed_reason;
  if (p == Purpose::Upper)
    return DetailedIoReason::UpperContent;
  if (p == Purpose::Header)
    return DetailedIoReason::ExtentHeader;
  if (p == Purpose::Directory)
    return DetailedIoReason::Meta;
  if (p == Purpose::Base || p == Purpose::Delta || p == Purpose::CoalescedPayload)
    return DetailedIoReason::Payload;
  return DetailedIoReason::Other;
}
inline dmindex::perf::Metric detailed_read_metric(const Io &io, Purpose p, bool batch) {
  using M = dmindex::perf::Metric;
  if (!io.detailed_perf)
    return batch ? M::ReadBatch : M::Read;
  constexpr std::array<M, 8> single{
      M::DReadUpperContent, M::DReadUpperValidation, M::DReadExtentHeader, M::DReadMeta,
      M::DReadPayload,      M::DReadRepair,          M::DReadExtentPost,   M::DReadOther};
  constexpr std::array<M, 8> multi{
      M::DBatchUpperContent, M::DBatchUpperValidation, M::DBatchExtentHeader, M::DBatchMeta,
      M::DBatchPayload,      M::DBatchRepair,          M::DBatchExtentPost,   M::DBatchOther};
  return (batch ? multi : single)[size_t(resolve_detailed_reason(io, p))];
}
// Classification only: no clocks, no task wrapping and no shared state.
struct DetailedIoReasonScope {
  Io &io;
  DetailedIoReason previous;
  DetailedIoReasonScope(Io &v, DetailedIoReason reason) : io(v), previous(v.detailed_reason) {
    if (io.detailed_perf)
      io.detailed_reason = reason;
  }
  ~DetailedIoReasonScope() { io.detailed_reason = previous; }
};
class DpuNativeClient;
class NativeIo final : public Io {
public:
  explicit NativeIo(bltree::BlTreeRdmaCtx *c, std::atomic_bool *cancel = nullptr)
      : ctx_(c), cancel_(cancel) {
    require(c, "null RDMA context");
    if (const char *sample = std::getenv("DMINDEX_ART_RA_DELTA_READ_TIMING")) {
      require(std::string_view(sample) == "1", "Delta READ timing switch");
      sample_delta_read_batches_ = true;
    }
    const auto *scan_witness = std::getenv("DMINDEX_ART_RA_B_WITNESS_REUSE");
    const auto *put_witness = std::getenv("DMINDEX_ART_RA_B_PUT_WITNESS_REUSE");
    scan_witness_reuse = scan_witness != nullptr;
    put_witness_reuse = put_witness != nullptr;
    if (scan_witness_reuse || put_witness_reuse) {
      require((!scan_witness || std::string_view(scan_witness) == "1") &&
                  (!put_witness || std::string_view(put_witness) == "1"),
              "B witness reuse switches require value 1");
      blind_witness_cache = std::make_unique<BlindWitnessCache>();
    }
    const char *h = std::getenv("DMINDEX_ART_RA_DPU_HOST");
    dpu_delta_enabled = h && *h;
    const auto *base_scope = std::getenv("DMINDEX_ART_RA_DPU_BASE_BODY_SCOPE");
    if (base_scope) {
      const std::string_view mode(base_scope);
      require((mode == "private" || mode == "shared" || mode == "wide") && dpu_delta_enabled &&
                  std::getenv("DMINDEX_ART_RA_DPU_BASE_FRAME_CRC"),
              "Base body scope requires frame-checked DPU Base reads");
      base_body_all_origins_ = true;
      if (mode == "private")
        dpu_base_body_cache_ = std::make_unique<DpuBaseBodyCache>();
    }
    if (const auto *reuse = std::getenv("DMINDEX_ART_RA_DPU_BASE_BODY_REUSE")) {
      require(std::string_view(reuse) == "1" && dpu_delta_enabled &&
                  std::getenv("DMINDEX_ART_RA_DPU_BASE_FRAME_CRC"),
              "Base body reuse requires frame-checked DPU Base reads");
      dpu_base_body_cache_ = std::make_unique<DpuBaseBodyCache>();
    }
    if (std::getenv("DMINDEX_ART_RA_DPU_HOST_1")) {
      require(dpu_delta_enabled && c->remote_segments().size() == 2,
              "Two-MN DPU endpoint configuration");
      dpu_mn_count = 2;
    }
    const char *credit = std::getenv("DMINDEX_ART_RA_DPU_SCAN_CREDIT");
    dpu_scan_credit = dpu_delta_enabled && credit && std::string_view(credit) == "1";
    if (const char *minimum = std::getenv("DMINDEX_ART_RA_DPU_MIN_SCAN_LENGTH")) {
      char *end = nullptr;
      const auto length = std::strtoul(minimum, &end, 10);
      require(dpu_scan_credit && end != minimum && !*end && length > 0 && length <= 256,
              "DPU minimum Scan length requires the Scan credit path");
      dpu_min_scan_length = static_cast<unsigned>(length);
    }
    if (const auto *early = std::getenv("DMINDEX_ART_RA_DPU_EARLY_DIRECT")) {
      require(std::string_view(early) == "1" && dpu_scan_credit && dpu_min_scan_length > 1,
              "Early Direct requires DPU Scan credit and a minimum Scan length greater than one");
      dpu_early_direct = true;
    }
    if (const char *minimum = std::getenv("DMINDEX_ART_RA_DPU_DELTA_MIN_SAVING")) {
      char *end = nullptr;
      const auto bytes = std::strtoul(minimum, &end, 10);
      require(dpu_scan_credit && end != minimum && !*end && bytes <= 4096,
              "DPU Delta minimum byte saving requires the Scan credit path");
      dpu_delta_min_saving = static_cast<unsigned>(bytes);
    }
    if (const char *minimum = std::getenv("DMINDEX_ART_RA_DPU_ORDERED_TAIL_MIN_SAVING")) {
      char *end = nullptr;
      const auto bytes = std::strtoul(minimum, &end, 10);
      require(end != minimum && !*end && bytes <= 4096, "Ordered Delta tail threshold in bytes");
      dpu_ordered_tail_min_saving = static_cast<unsigned>(bytes);
    }
    if (const char *skip = std::getenv("DMINDEX_ART_RA_DPU_DELTA_SKIP_SHORT_PLAN")) {
      require(dpu_scan_credit && dpu_delta_min_saving.value_or(0) > 0 &&
                  std::string_view(skip) == "1",
              "Short Delta planning bound requires a positive byte gate");
      dpu_delta_skip_short_plan = true;
    }
    if (const char *prune = std::getenv("DMINDEX_ART_RA_DPU_DELTA_PRUNE_PREFILL")) {
      require(dpu_scan_credit && dpu_delta_min_saving.value_or(0) > 0 &&
                  std::string_view(prune) == "1",
              "Pruned Delta prefill requires a positive byte gate");
      dpu_delta_prune_prefill = true;
    }
    if (const char *limit = std::getenv("DMINDEX_ART_RA_DPU_DELTA_PREFILL_LIMIT_MIB")) {
      char *end = nullptr;
      const auto mib = std::strtoul(limit, &end, 10);
      require(dpu_delta_prune_prefill && end != limit && !*end && mib > 3 && mib <= 512,
              "Budgeted Delta prefill requires a pruned, fixed append snapshot");
      dpu_delta_prefill_limit_mib = static_cast<unsigned>(mib);
    }
    if (const char *ordered = std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA")) {
      require(dpu_scan_credit && std::string_view(ordered) == "1",
              "Ordered Delta needs native DPU READ");
      dpu_ordered_delta = true;
      const auto *base_view = std::getenv("DMINDEX_ART_RA_DPU_BASE_VIEW");
      dpu_online_ordered_delta = base_view && std::string_view(base_view) == "1";
    }
    if (const char *control = std::getenv("DMINDEX_ART_RA_DPU_OVERLAP_CONTROL")) {
      require(dpu_ordered_delta && std::string_view(control) == "1",
              "Control overlap requires native ordered Delta READ");
      dpu_overlap_control = true;
    }
    if (const char *grown = std::getenv("DMINDEX_ART_RA_DPU_OVERLAP_GROWN_TAIL")) {
      require(dpu_overlap_control && std::string_view(grown) == "1",
              "Grown-tail reuse requires Control overlap");
      dpu_overlap_grown_tail = true;
    }
    if (const char *cut = std::getenv("DMINDEX_ART_RA_DPU_OVERLAP_VERIFIED_CUT")) {
      require(dpu_overlap_control && std::string_view(cut) == "1",
              "Verified-cut admission requires Control overlap");
      dpu_verified_delta_cuts = std::make_unique<VerifiedDeltaCuts>();
    }
    if (const char *control = std::getenv("DMINDEX_ART_RA_DPU_OVERLAP_CACHED_CONTROL")) {
      require(dpu_overlap_control && std::string_view(control) == "1",
              "Caching Control requires verified Control overlap");
      dpu_overlap_cached_control = true;
    }
    if (const char *view = std::getenv("DMINDEX_ART_RA_DPU_DELTA_MEMBERSHIP")) {
      require(dpu_scan_credit && dpu_delta_min_saving.value_or(0) > 0 &&
                  std::string_view(view) == "1",
              "Delta membership needs the resident byte gate");
      dpu_delta_membership = true;
    }
    if (const char *batch = std::getenv("DMINDEX_ART_RA_DPU_DELTA_BATCH_PREFILL")) {
      require(dpu_scan_credit && std::string_view(batch) == "1",
              "Batch Delta prefill requires DPA credit");
      dpu_delta_batch_prefill = true;
    }
    if (const char *walk = std::getenv("DMINDEX_ART_RA_DPU_DELTA_BATCH_WALK")) {
      require(dpu_delta_batch_prefill && std::string_view(walk) == "1",
              "Batch directory walk requires batch Delta prefill");
      dpu_delta_batch_walk = true;
    }
    if (const char *pair = std::getenv("DMINDEX_ART_RA_DPU_EXTENT_PAIR")) {
      require(dpu_scan_credit && std::string_view(pair) == "1",
              "Extent pair requires Delta RPC credit");
      pair_extent_payload = true;
    }
    if (const char *events = std::getenv("DMINDEX_ART_RA_DPU_DELTA_REPLY_EVENTS")) {
      const std::string_view mode(events);
      require(dpu_scan_credit && (mode == "1" || mode == "immediate"),
              "DPU reply events require the Scan credit path");
      dpu_delta_reply_events = true;
    }
    if (const char *join = std::getenv("DMINDEX_ART_RA_DPU_BASE_DELTA_REPLY")) {
      require(dpu_scan_credit && std::string_view(join) == "1",
              "Joint Base/Delta reply requires the Scan credit path");
      dpu_base_delta_reply = true;
    }
    if (const char *credit = std::getenv("DMINDEX_ART_RA_DPU_DELTA_CREDIT_CQE")) {
      require(dpu_scan_credit && std::string_view(credit) == "1",
              "CQE credit return requires the scan credit path");
      dpu_delta_credit_on_reply = true;
    }
    if (const char *first = std::getenv("DMINDEX_ART_RA_DPU_DELTA_FIRST")) {
      require(dpu_scan_credit && std::string_view(first) == "1", "Delta first requires RPC credit");
      dpu_delta_first = true;
    }
    if (const char *pair = std::getenv("DMINDEX_ART_RA_DPU_DELTA_ORDER_PAIR")) {
      require(dpu_scan_credit && !pair_extent_payload && !dpu_delta_first &&
                  std::string_view(pair) == "1",
              "Delta order pair requires a single baseline");
      pair_extent_payload = true;
      pair_delta_order = true;
    }
    if (const char *timing = std::getenv("DMINDEX_ART_RA_DPU_DELTA_TIMING")) {
      require(dpu_scan_credit && std::string_view(timing) == "1",
              "DPU Delta timing requires the Scan credit path");
      dpu_delta_timing = true;
    }
    if (const char *compare = std::getenv("DMINDEX_ART_RA_DPU_DELTA_SOURCE_COMPARE")) {
      require(dpu_delta_timing && std::string_view(compare) == "1",
              "DPU Delta source comparison requires timestamped replies");
      dpu_delta_source_compare = true;
    }
    if (const char *compare = std::getenv("DMINDEX_ART_RA_DPU_DELTA_GATHER_COMPARE")) {
      require(dpu_delta_timing && !dpu_delta_source_compare && std::string_view(compare) == "1",
              "DPU gather comparison requires timestamped replies");
      dpu_delta_gather_compare = true;
    }
    if (const char *raw = std::getenv("DMINDEX_ART_RA_DPU_DELTA_RAW_COMPARE")) {
      require(dpu_delta_timing && !dpu_delta_source_compare && !dpu_delta_gather_compare &&
                  std::string_view(raw) == "1",
              "Raw WQE comparison requires timestamped gather");
      dpu_delta_raw_compare = true;
    }
    if (const char *overlap = std::getenv("DMINDEX_ART_RA_DPU_OVERLAP_BASE_DECODE")) {
      const bool mixed = std::getenv("DMINDEX_ART_RA_DPU_BASE_HOT_SPAN_MIX_MIN_SAVING") != nullptr;
      require((dpu_scan_credit || mixed) && std::string_view(overlap) == "1",
              "Base decode overlap requires Delta Scan credit or mixed Base reads");
      dpu_overlap_base_decode = true;
    }
  }
  task<> read(r_addr, void *, uint32_t, Purpose) override;
  task<> write(r_addr, const void *, uint32_t, Purpose) override;
  task<uint64_t> cas(r_addr, uint64_t, uint64_t, Purpose) override;
  task<uint64_t> reserve(r_addr, uint32_t) override;
  task<uint64_t> reserve_ds(r_addr, uint32_t) override;
  task<uint64_t> reserve_ds_witness(r_addr, uint32_t, r_addr, void *, uint32_t,
                                    BiDeltaReservationTiming *);
  task<uint64_t> cas_field(r_addr, uint64_t, uint64_t, uint64_t, Purpose) override;
  task<uint64_t> write_publish(r_addr, const void *, uint32_t, r_addr, uint64_t, uint64_t, uint64_t,
                               Purpose) override;
  task<> read_batch(std::vector<ReadRequest>) override;
  task<> read_extent_payload(r_addr, uint64_t, BasePayloadGeometry, std::vector<ReadRequest>,
                             const DpuOrderedDeltaRead *ordered = nullptr) override;
  task<bool> read_delta_batch(r_addr, uint64_t, BasePayloadGeometry,
                              std::vector<ReadRequest>) override;
  bool try_acquire_dpu_delta_credit(unsigned) override;
  void release_dpu_delta_credit(unsigned) noexcept override;
  task<> prefill_dpu_delta(r_addr, uint64_t, uint32_t, uint32_t) override;
  task<> prefill_dpu_delta_batch(unsigned, std::span<const dpu_delta::PrefillItem>) override;
  task<> finish_dpu_delta_prefill(unsigned, uint64_t, uint64_t) override;
  task<std::vector<Record>> scan_on_dpu(r_addr, std::string_view, uint32_t, uint32_t, uint64_t &,
                                        uint32_t, const DpuHotScanTable *) override;
  task<std::vector<uint64_t>> dpu_scan_control(dpu_delta::Header, unsigned mn = 0);
  void bind_dpu_scan_scratch(r_addr, uint32_t);
  task<> stage_dpu_scan_data(const void *, uint32_t, unsigned mn = 0);
  task<std::vector<DpaScanCorpusFrame>> read_dpu_scan_directory(uint32_t, uint64_t,
                                                                bool base = false, unsigned mn = 0,
                                                                uint32_t offset = 0);
  task<std::vector<uint8_t>> read_dpu_scan_blob(uint32_t, uint32_t, unsigned mn = 0,
                                                bool delta = false);
  uint32_t dpu_scan_corpus_capacity(unsigned mn = 0, bool delta = false) const;
  task<> publish_dpu_scan_corpus(r_addr, uint32_t, uint64_t);
  task<> close_dpu_delta() override;
  bool start_base_prefetch(r_addr, uint32_t, const ReadRequest &) override;
  task<> discard_base_prefetch() override;
  static void set_dpu_reply_progress(bool);
  void register_dpu_delta() override;
  void connect_dpu_delta() override;
  task<> prepare_dpu_delta() override;
  task<> reset_dpu_delta(uint64_t, uint64_t, unsigned, unsigned) override;
  task<> write_batch(std::vector<WriteRequest>) override;
  task<> cas_batch(std::vector<CasRequest>) override;
  task<> pause() override;

private:
  std::array<std::shared_ptr<DpuNativeClient>, 2> dpu_delta_clients_{};
  void capture_base_view(r_addr, uint64_t, BasePayloadGeometry, const std::vector<ReadRequest> &);
  struct BaseViewRead {
    ReadRequest original;
    uint32_t offset, bytes;
    uint64_t epoch;
    uint32_t raw_skip = 0, raw_size = 0;
    std::optional<ReadRequest> mn_remainder = std::nullopt;
    DpuPackedPayload packed{};
  };
  struct BasePrefetch {
    r_addr extent;
    uint64_t epoch;
    uint32_t generation, offset, bytes;
  };
  std::optional<BasePrefetch> base_prefetch_;
  std::unique_ptr<DpuBaseBodyCache> dpu_base_body_cache_;
  bool base_body_all_origins_ = false;
  static std::optional<BaseViewRead> lz4_base_read(const DpuBaseView &, const DpaBaseExtent &,
                                                   const ReadRequest &,
                                                   uint32_t *uncovered = nullptr,
                                                   uint32_t min_mixed_saving = 0,
                                                   const DpuOrderedDeltaRead *ordered = nullptr);
  std::optional<BaseViewRead> select_base_view(r_addr, uint64_t, BasePayloadGeometry,
                                               const std::vector<ReadRequest> &,
                                               base_rank_record::Directory &,
                                               uint32_t min_mixed_saving = 0,
                                               const DpuOrderedDeltaRead *ordered = nullptr);
  std::array<r_addr, 2> dpu_scan_scratch_{};
  std::array<uint32_t, 2> dpu_scan_scratch_capacity_{};
  task<> read_unshared(r_addr, void *, uint32_t, Purpose);
  struct MixedBaseDecode {
    task<> work;
    bool &pending;
  };
  task<> read_batch_unshared(std::vector<ReadRequest>, MixedBaseDecode *early_base = nullptr);
  bool sample_delta_read_batches_ = false;
  uint64_t delta_read_batch_seq_ = 0;
  uint64_t proxy_wait_sequence_ = 0;
  std::shared_ptr<proxy_ready::Queue> proxy_queue_;
  void check(r_addr, uint32_t) const;
  bltree::BlTreeRdmaCtx *ctx_;
  std::atomic_bool *cancel_;
};
struct ArenaRegion {
  r_addr begin;
  uint64_t bytes = 0;
};
enum class AllocationKind { Extent, UpperPage, DeltaPrefix, ScanCorpus };
struct AllocationRecord {
  r_addr addr;
  uint64_t bytes, alignment;
  AllocationKind kind;
};
// Exactly one coroutine owns each SourceArena. Regions are preassigned,
// disjoint, monotonic and never returned/reused during an index lifetime.
class SourceArena {
public:
  explicit SourceArena(std::vector<ArenaRegion> regions)
      : regions_(std::move(regions)), next_(regions_.size(), 0) {
    require(!regions_.empty(), "no source regions");
  }
  r_addr allocate(uint64_t bytes, uint64_t alignment, AllocationKind kind = AllocationKind::Extent);
  r_addr allocate_on_mn(unsigned mn, uint64_t bytes, uint64_t alignment, AllocationKind kind);
  uint64_t allocated_bytes = 0, allocations = 0;
  uint64_t alignment_padding_bytes = 0;
  uint64_t consumed_bytes() const { return allocated_bytes + alignment_padding_bytes; }
  const std::vector<uint64_t> &used_offsets() const { return next_; }
  const std::vector<AllocationRecord> &manifest() const { return manifest_; }

private:
  r_addr allocate_in(uint64_t, uint64_t, AllocationKind, std::optional<unsigned> mn);
  std::vector<ArenaRegion> regions_;
  std::vector<uint64_t> next_;
  size_t cursor_ = 0;
  std::vector<AllocationRecord> manifest_; // page/Extent allocations only, never per record
};
inline task<uint64_t> read_word(Io &io, r_addr a, Purpose p = Purpose::Header) {
  uint64_t word = 0;
  co_await io.read(a, &word, 8, p);
  co_return word;
}
inline task<> write_word(Io &io, r_addr a, uint64_t v, Purpose p = Purpose::Publication) {
  co_await io.write(a, &v, 8, p);
}
} // namespace index_bench::tree_group
