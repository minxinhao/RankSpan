#include "locator/compact_query_stats.h"
#pragma once
#include "extent/rebuild_profile.h"
#include "routing/tree_extent_upper.h"
#include "routing/tree_extent_prefix_upper.h"
#include "routing/prefix_route_variants.h"
#include "routing/base_route.h"
#include "direct_meta_cache.h"
#include "art_ra_reader.h"
#include <map>
#include <mutex>

namespace index_bench::tree_extent {
namespace sibling_range {
class RangeClient;
}
namespace range_node {
class EntryClient;
}
enum class ScanMode { Sequential, CountPlanned };
enum class DeltaReadMode { Exact, ReservedBatch };
struct Options {
  bool art_ra = false, art_ra_direct_put_faa = false;
  uint32_t art_ra_ds_entry_bytes = 0; // Auto: rank DS-2B when RA DS is enabled.
  bool art_ra_residual_pos = true;
  unsigned art_ra_meta_ways = 8;
  art_ra::RebuildTailWrite art_ra_rebuild_tail_write = art_ra::RebuildTailWrite::Full;
  IndexLayoutConfig layout;
  RouteCacheMode route_cache_mode = RouteCacheMode::PrefixSlot;
  bool bounded_base_meta = false;
  uint64_t cache_content_bytes = 100ULL << 20;
  uint64_t upper_cache_content_bytes = 70ULL << 20;
  uint64_t directory_cache_content_bytes = 30ULL << 20;
  bool cache_upper = true, cache_directory = true;
  // Read-only, single-CN mechanism experiment. Additional unbounded prefix
  // content is reported separately; it is NOT part of the 70/30 cache budget.
  bool prefix_hash_forward = false;
  prefix_hash::RouteVariants::Kind prefix_route_kind = prefix_hash::RouteVariants::Kind::AllLeft;
  // Controlled warm-prefix ablation: Upper/Directory still clear normally.
  // Prefix tables built by the full post-load verifier remain resident.
  bool prefix_warm_cache = false;
  std::optional<base_route::Kind> base_route_kind;
  // Count-Planned ablation: include a certified start-position uncertainty in
  // the FIRST read. Original Directory gets the same option as the new codec.
  bool scan_cover_uncertainty = false;
  bool diagnostic_branches = false, diagnostic_timing = false;
  uint32_t diagnostic_sample_log2 = 10;
  uint64_t diagnostic_seed = 0x9e3779b97f4a7c15ULL;
  // Test-only diagnostic; formal Native has no enabling CLI and requires false.
  bool verify_fresh_extent_readback = false;
  uint32_t wait_timeout_ms = 30000;
  ScanMode scan_mode = ScanMode::Sequential;
  DeltaReadMode delta_read_mode = DeltaReadMode::Exact;
  UpperAdmissionPolicy upper_admission_policy = UpperAdmissionPolicy::All;
};
struct DirectoryUseStats {
  uint64_t uses = 0, hits = 0;
  CacheEffects effects;
};
enum class GetRouteClass : uint8_t { Terminal = 0, Internal = 1, Miss = 2 };
inline const char *get_route_class_name(GetRouteClass c) {
  switch (c) {
  case GetRouteClass::Terminal:
    return "terminal";
  case GetRouteClass::Internal:
    return "internal";
  case GetRouteClass::Miss:
    return "miss";
  }
  return "unknown";
}
enum class AddressOutcome : uint8_t { NotProbed = 0, Hit = 1, Miss = 2 };
inline const char *address_outcome_name(AddressOutcome value) {
  switch (value) {
  case AddressOutcome::NotProbed:
    return "not_probed";
  case AddressOutcome::Hit:
    return "hit";
  case AddressOutcome::Miss:
    return "miss";
  }
  return "unknown";
}
inline size_t scan_request_index(GetRouteClass route, AddressOutcome address) {
  return size_t(route) * 3 + size_t(address);
}
inline size_t get_joint_index(GetRouteClass route, bool directory_hit) {
  return size_t(route) * 2 + (directory_hit ? 1 : 0);
}
inline size_t get_branch_index(GetRouteClass route, RangeMissReason reason, AddressOutcome address,
                               bool directory_hit, bool delta_nonempty) {
  return (
      (((size_t(route) * 4 + size_t(reason)) * 3 + size_t(address)) * 2 + size_t(directory_hit)) *
          2 +
      size_t(delta_nonempty));
}
struct GetJointCost {
  uint64_t operations = 0, retry_operations = 0, retry_attempts = 0, stale_events = 0;
  std::array<IoCounters, size_t(Purpose::Count)> by_purpose{};
};
struct GetBranchCost {
  uint64_t operations = 0, successes = 0, absent = 0, retry_operations = 0, retry_attempts = 0,
           stale_events = 0, base_bytes = 0, delta_bytes = 0, address_probes = 0, address_hits = 0,
           range_candidates = 0, range_invalid_candidates = 0, range_rejected_candidates = 0;
  std::array<IoCounters, size_t(Purpose::Count)> by_purpose{};
};
struct GetLatencySample {
  uint32_t source = 0;
  uint64_t request_sequence = 0;
  GetRouteClass route = GetRouteClass::Miss;
  RangeMissReason range_miss_reason = RangeMissReason::None;
  AddressOutcome address = AddressOutcome::NotProbed;
  bool directory_hit = false, delta_nonempty = false, found = false;
  uint32_t attempts = 0, base_bytes = 0, delta_bytes = 0;
  uint64_t e2e_ns = 0, upper_await_ns = 0, range_lookup_ns = 0, address_lookup_ns = 0,
           context_await_ns = 0, directory_lookup_ns = 0, payload_await_ns = 0, local_parse_ns = 0;
};
enum class PutBranchClass : uint8_t {
  Ordinary = 0,
  MaintenanceExecutor = 1,
  MaintenanceWaiter = 2
};
inline const char *put_branch_class_name(PutBranchClass value) {
  switch (value) {
  case PutBranchClass::Ordinary:
    return "ordinary";
  case PutBranchClass::MaintenanceExecutor:
    return "maintenance_executor";
  case PutBranchClass::MaintenanceWaiter:
    return "maintenance_waiter";
  }
  return "unknown";
}
struct PutBranchCost {
  uint64_t operations = 0, attempts = 0, failed_reservations = 0, state_waits = 0, record_bytes = 0;
  std::array<IoCounters, size_t(Purpose::Count)> by_purpose{};
};
struct PutLatencySample {
  uint32_t source = 0;
  uint64_t request_sequence = 0;
  PutBranchClass branch = PutBranchClass::Ordinary;
  uint32_t attempts = 0, record_bytes = 0;
  uint64_t e2e_ns = 0, upper_await_ns = 0, reserve_await_ns = 0, record_write_await_ns = 0,
           maintenance_await_ns = 0, wait_progress_await_ns = 0;
};
enum class RebuildClass : uint8_t { Ordinary = 0, Split = 1 };
inline const char *rebuild_class_name(RebuildClass value) {
  return value == RebuildClass::Ordinary ? "ordinary" : "split";
}
struct RebuildEventCost {
  uint64_t events = 0, input_base_records = 0, input_base_bytes = 0, input_delta_records = 0,
           input_delta_bytes = 0, input_index_bytes = 0, input_index_header_bytes = 0,
           input_fixed_group_dir_entry_bytes = 0, input_group_pivot_bytes = 0,
           input_low_fence_bytes = 0, input_high_fence_bytes = 0, input_index_padding_bytes = 0,
           output_extents = 0, output_extent_bytes = 0, extent_ref_updates = 0,
           arena_allocations = 0, arena_allocation_bytes = 0;
  std::array<IoCounters, size_t(Purpose::Count)> by_purpose{};
};
struct RebuildEventSample {
  uint32_t source = 0;
  uint64_t event_sequence = 0;
  RebuildClass event_class = RebuildClass::Ordinary;
  uint32_t input_base_records = 0, input_delta_records = 0, input_base_bytes = 0,
           input_delta_bytes = 0, input_index_bytes = 0, input_index_header_bytes = 0,
           input_fixed_group_dir_entry_bytes = 0, input_group_pivot_bytes = 0,
           input_low_fence_bytes = 0, input_high_fence_bytes = 0, input_index_padding_bytes = 0,
           output_extents = 0, extent_ref_updates = 0;
  uint64_t output_extent_bytes = 0, arena_allocations = 0, arena_allocation_bytes = 0, e2e_ns = 0,
           wait_delta_await_ns = 0, local_merge_partition_ns = 0, write_fresh_await_ns = 0,
           upper_publish_await_ns = 0;
  std::array<IoCounters, size_t(Purpose::Count)> by_purpose{};
};
enum class ControlReason : uint8_t {
  MfaaAccepted = 0,
  MfaaRejected = 1,
  SealRead = 2,
  SealCas = 3,
  SealBoundaryWrite = 4,
  WaitProgressRead = 5,
  RedirectControlRead = 6,
  RedirectControlCas = 7,
  OpenFreshRead = 8,
  OpenFreshCas = 9,
  Count = 10
};
inline const char *control_reason_name(ControlReason value) {
  switch (value) {
  case ControlReason::MfaaAccepted:
    return "mfaa_accepted";
  case ControlReason::MfaaRejected:
    return "mfaa_rejected";
  case ControlReason::SealRead:
    return "seal_read";
  case ControlReason::SealCas:
    return "seal_cas";
  case ControlReason::SealBoundaryWrite:
    return "seal_boundary_write";
  case ControlReason::WaitProgressRead:
    return "wait_progress_read";
  case ControlReason::RedirectControlRead:
    return "redirect_control_read";
  case ControlReason::RedirectControlCas:
    return "redirect_control_cas";
  case ControlReason::OpenFreshRead:
    return "open_fresh_read";
  case ControlReason::OpenFreshCas:
    return "open_fresh_cas";
  case ControlReason::Count:
    break;
  }
  return "unknown";
}
struct ControlReasonCost {
  uint64_t events = 0;
  std::array<IoCounters, size_t(Purpose::Count)> by_purpose{};
};
struct ContextDiagnostic {
  bool measure_time = false, initial_known_index_bytes = false, final_directory_hit = false;
  uint64_t directory_lookup_ns = 0, directory_probes = 0, directory_hits = 0, header_reads = 0,
           directory_reads = 0, redirects = 0, state_retries = 0;
  uint64_t directory_lookup_wall_ns = 0, directory_decode_wall_ns = 0;
};
enum class ScanContextReason : uint8_t { Consumed = 0, RangeSkipped = 1, AuthorityRestart = 2 };
inline const char *scan_context_reason_name(ScanContextReason value) {
  switch (value) {
  case ScanContextReason::Consumed:
    return "consumed";
  case ScanContextReason::RangeSkipped:
    return "range_skipped";
  case ScanContextReason::AuthorityRestart:
    return "authority_restart";
  }
  return "unknown";
}
inline size_t scan_context_index(bool start, bool directory_hit, bool known_index_bytes,
                                 ScanContextReason reason) {
  return (((size_t(start) * 2 + size_t(directory_hit)) * 2 + size_t(known_index_bytes)) * 3 +
          size_t(reason));
}
struct ScanRequestCost {
  uint64_t operations = 0, short_returns = 0, returned_records = 0, contexts = 0,
           consumed_contexts = 0, skipped_contexts = 0, authority_restarts = 0, redirects = 0,
           state_retries = 0, base_segments = 0, candidate_records = 0,
           filtered_or_duplicate_records = 0, base_bytes = 0, delta_bytes = 0,
           combined_first_batches = 0;
  std::array<IoCounters, size_t(Purpose::Count)> by_purpose{};
};
struct ScanContextCost {
  uint64_t contexts = 0, redirects = 0, state_retries = 0, directory_probes = 0, directory_hits = 0,
           header_reads = 0, directory_reads = 0, base_segments = 0, candidate_records = 0,
           filtered_or_duplicate_records = 0, returned_records = 0, base_bytes = 0, delta_bytes = 0,
           combined_first_batches = 0;
  std::array<IoCounters, size_t(Purpose::Count)> by_purpose{};
};
struct ScanLatencySample {
  uint32_t source = 0, length = 0;
  uint64_t request_sequence = 0;
  GetRouteClass route = GetRouteClass::Miss;
  AddressOutcome address = AddressOutcome::NotProbed;
  uint32_t returned_records = 0, contexts = 0, base_segments = 0;
  uint64_t e2e_ns = 0, first_result_ns = 0, upper_await_ns = 0, range_lookup_ns = 0,
           address_lookup_ns = 0, context_and_payload_await_ns = 0, local_merge_ns = 0;
};
struct PrefixReadCost {
  uint64_t accesses = 0, base_candidates = 0, delta_candidates = 0;
  uint64_t sampled_accesses = 0, sampled_base_candidates = 0, sampled_delta_candidates = 0,
           base_parse_wall_ns = 0, delta_parse_wall_ns = 0, merge_wall_ns = 0,
           meta_lookup_elapsed_ns = 0, meta_lookup_wall_ns = 0, meta_decode_wall_ns = 0,
           meta_use_wall_ns = 0;
  std::array<IoCounters, size_t(Purpose::Count)> by{};
};
struct ClientStats {
  struct DynamicWitness {
    bool enabled = false, valid = false;
    uint64_t generation = 0, position = 0;
  } dynamic_witness;
  uint64_t range_rebuild_image_write_bytes = 0;
  uint64_t delta_incomplete_header_retries = 0, delta_local_rereads = 0;

  CompactQueryObservation last_compact_query;
  bool ds_sample = false;
  bool compact_route_sample = false; // per-source/coroutine, set by optional trace diagnostic
  std::array<PrefixReadCost, 2> prefix_meta_access{}; // miss / hit, per leaf access

  uint64_t put_directory_lookups = 0, put_directory_reads = 0, put_directory_admissions = 0;
  LookupMetrics lookup;
  std::array<DirectoryUseStats, size_t(DirectoryUse::Count)> directory;
  uint64_t directory_decode_wire_bytes = 0, directory_decode_wire_peak = 0;
  uint64_t continuation_tail_prefix_reads = 0, continuation_tail_prefix_bytes = 0,
           avoided_header_reread_bytes = 0;
  uint64_t scan_delta_first_base_combined_batches = 0, scan_delta_first_base_combined_wqes = 0,
           scan_delta_first_extra_delta_wqes = 0, scan_delta_first_base_combined_bytes = 0,
           scan_delta_first_base_stage_savings = 0, scan_first_base_reads = 0,
           scan_first_base_bytes = 0, scan_followup_base_reads = 0;
  uint64_t get_contiguous_base_delta_reads = 0, get_contiguous_base_bytes = 0,
           get_contiguous_delta_bytes = 0, get_contiguous_wqe_savings = 0,
           scan_contiguous_base_delta_reads = 0, scan_contiguous_base_bytes = 0,
           scan_contiguous_delta_bytes = 0, scan_contiguous_wqe_savings = 0;
  uint64_t puts = 0, gets = 0, scans = 0, reservations = 0, failed_reservations = 0,
           first_overflow = 0, early_seals = 0;
  uint64_t fresh_readbacks = 0, fresh_readback_bytes = 0;
  uint64_t rebuild_snapshot_accepted_records = 0, rebuild_snapshot_accepted_bytes = 0,
           rebuild_snapshot_invalid_positions = 0, rebuild_targeted_unique_records = 0,
           rebuild_targeted_header_reads = 0, rebuild_targeted_header_read_bytes = 0,
           rebuild_targeted_full_reads = 0, rebuild_targeted_full_read_bytes = 0,
           rebuild_targeted_retry_rounds = 0, rebuild_targeted_crc_waits = 0;
  uint64_t upper_seek_comparisons = 0, ordinary_rebuilds = 0, extent_reference_updates = 0,
           local_index_rewrites = 0, local_index_write_bytes = 0, local_index_loads = 0,
           local_index_cache_hits = 0;
  uint64_t extent_control_polls = 0;
  uint64_t rebuild_geometry_reuses = 0;
  struct RebuildWallTiming {
    uint64_t attempts = 0, completed = 0, failed = 0, total_ns = 0, post_seal_ns = 0,
             min_ns = UINT64_MAX, max_ns = 0;
  } rebuild_wall;

  struct PublishUpperIO {
    uint64_t attempts = 0, reads = 0, read_bytes = 0, stages = 0, atomics = 0;
  } publish_upper_io;
  std::array<tree_group::RangePublishCounters, 2> publish_upper_detail{};

  uint64_t rebuild_wire_view_builds = 0, rebuild_wire_view_records = 0,
           rebuild_flat_trie_builds = 0;
  struct LoadOwnerStats {
    uint64_t requests = 0, initial_bytes = 0, fallbacks = 0, fallback_bytes = 0, validated = 0;
  } load_owner_prefix;

  struct LoadCacheRepairStats {
    uint64_t failed_proofs = 0, erased = 0, erase_races = 0, shallower_steps = 0, ancestor_hits = 0,
             exhausted = 0;
  } load_cache_repair;

  struct BusyCacheStats {
    uint64_t contexts = 0, cache_retries = 0, budget_fallbacks = 0;
  } busy_cache;

  struct SealedGetStats {
    uint64_t ready = 0, not_ready = 0, completed = 0, post_redirect = 0;
  } sealed_get;

  // The existing API sampler requests one operation on this coroutine-private
  // client. Phase wall regions are disjoint; nested Recorder rows are separate.
  struct PutApiProfile {
    enum Phase : size_t { Other, Locate, Context, Reserve, AppendPublish, Maintenance, Count };
    static constexpr std::array<std::string_view, Count> names{
        "other", "locate", "context", "reserve", "append_publish", "maintenance"};
    struct Bucket {
      uint64_t samples = 0, successes = 0, wall_ns = 0, api_samples = 0, api_wall_ns = 0;
      std::array<uint64_t, Count> phase_ns{}, phase_calls{};
    };
    std::array<Bucket, 4> buckets{};
    bool requested = false, active = false, recovery = false, completed_sample = false;
    unsigned last_bucket = 0;
    std::array<uint64_t, Count> current_ns{}, current_calls{};
    struct Guard {
      PutApiProfile *p = nullptr;
      uint64_t *rebuilds = nullptr;
      uint64_t before = 0, last = 0;
      Phase current = Other;
      bool success = false;
      Guard(PutApiProfile *x, uint64_t *r) : p(x && x->requested ? x : nullptr), rebuilds(r) {
        if (p) {
          p->active = true;
          p->recovery = false;
          p->current_ns.fill(0);
          p->current_calls.fill(0);
          before = *r;
          last = tree_group::perf_wall_ns();
        }
      }
      Guard(const Guard &) = delete;
      void phase(Phase next) {
        if (!p)
          return;
        auto now = tree_group::perf_wall_ns();
        p->current_ns[current] += now - last;
        last = now;
        current = next;
        if (next != Other)
          ++p->current_calls[next];
      }
      ~Guard() {
        if (!p)
          return;
        phase(Other);
        unsigned mask = (*rebuilds > before ? 1u : 0u) | (p->recovery ? 2u : 0u);
        auto &b = p->buckets[mask];
        ++b.samples;
        b.successes += success;
        for (size_t i = 0; i < Count; ++i) {
          b.phase_ns[i] += p->current_ns[i];
          b.phase_calls[i] += p->current_calls[i];
          b.wall_ns += p->current_ns[i];
        }
        p->last_bucket = mask;
        p->completed_sample = true;
        p->active = false;
        p->requested = false;
      }
    };
  } put_api_profile;

  struct WriteContextStats {
    enum Field : size_t {
      Lookups,
      Hits,
      LocalMiss,
      Observations,
      ObservationUnavailable,
      Admitted,
      AdmissionVersionMiss,
      Uncacheable,
      AcceptedFAA,
      RejectedFAA,
      IdentityRemoved,
      CollisionPreserved,
      Count
    };
    static constexpr std::array<std::string_view, Count> names{"lookups",
                                                               "hits",
                                                               "local_miss",
                                                               "observations",
                                                               "observation_unavailable",
                                                               "admitted",
                                                               "admission_version_miss",
                                                               "uncacheable",
                                                               "accepted_FAA",
                                                               "rejected_FAA",
                                                               "identity_removed",
                                                               "collision_preserved"};
    std::array<uint64_t, Count> v{};
  } write_context{};
  struct CachedLeafRefreshStats {
    uint64_t attempts = 0, unchanged = 0, refreshed = 0, owner_unavailable = 0, unrefreshable = 0,
             owner_locked = 0, owner_invalid = 0;
    uint64_t header_reuse_attempts = 0, header_reused = 0, header_reuse_fallbacks = 0,
             header_reuse_same = 0, header_reuse_changed = 0;
  } cached_leaf_refresh;

  struct ScanTwoBatchStats {
    uint64_t queries = 0, cached_candidates = 0, header_batches = 0, completed = 0;
    uint64_t meta_fallbacks = 0, payload_fallbacks = 0, header_failures = 0,
             next_extent_attempts = 0, cross_extent_queries = 0;
  } scan_two_batch;

  uint64_t rebuilds = 0, extent_splits = 0, crc_waits = 0, state_waits = 0, redirects = 0,
           base_groups = 0, delta_passes = 0, returned_records = 0;
  std::array<GetJointCost, 6> get_joint{};
  std::array<GetBranchCost, 144> get_branch{};
  uint64_t diagnostic_get_requests = 0, diagnostic_get_samples = 0;
  std::vector<GetLatencySample> get_latency_samples;
  std::array<PutBranchCost, 3> put_branch{};
  std::array<RebuildEventCost, 2> rebuild_event{};
  uint64_t diagnostic_put_requests = 0, diagnostic_put_samples = 0, diagnostic_rebuild_events = 0,
           diagnostic_rebuild_samples = 0;
  std::vector<PutLatencySample> put_latency_samples;
  std::vector<RebuildEventSample> rebuild_event_samples;
  std::array<ScanRequestCost, 9> scan_request{};
  std::array<ScanContextCost, 24> scan_context{};
  uint64_t diagnostic_scan_requests = 0, diagnostic_scan_samples = 0;
  std::vector<ScanLatencySample> scan_latency_samples;
  std::array<ControlReasonCost, size_t(ControlReason::Count)> control_reason{};
  rebuild_profile::Stats rebuild_phases{};
  struct PutBatchStats {
    enum Field : size_t {
      Candidates,
      HeaderBatches,
      HeaderValid,
      ContextValid,
      Completed,
      ForcedRefresh,
      HeaderInvalid,
      HeaderLocked,
      ExtentUnavailable,
      OwnerMismatch,
      FaaRejected,
      RetiredNodeChecks,
      RetiredNodeMarks,
      RetiredNodeSkips,
      InternalRefreshes,
      OwnPublishFills,
      OwnRebuildReuses,
      WalkHeaderBatches,
      WalkHeaderFailures,
      WarmChecks,
      WarmAlready,
      WarmNodes,
      WarmHints,
      WarmTempPeak,
      WarmScanned,
      WarmLiveRepairs,
      RefreshHeaderSaved,
      RefreshHeaderAfterWait,
      SameOwnerSlotReads,
      SameOwnerCandidates,
      SameOwnerSlotMiss,
      SameOwnerHeaderMiss,
      SameOwnerOwnerMiss,
      SameOwnerUnavailable,
      SameOwnerAccepted,
      SameOwnerCacheRaces,
      SameOwnerFullProofFallback,
      MaintenanceParentReads,
      MaintenanceParentValid,
      MaintenanceParentRejected,
      RangeAuthorityCache,
      RangeAuthorityRoot,
      RangeAuthoritySnapshot,
      RangeAuthorityInherited,
      RangeNodeAdmit,
      RangeNodeLookup,
      RangeNodeHit,
      RangeNodeCold,
      RangeNodeVerifyFail,
      RangeNodeOutside,
      PrefixChecks,
      PrefixRejected,
      PrefixUnbound,
      Count
    };
    static constexpr std::array<std::string_view, Count> names{"candidates",
                                                               "header_batches",
                                                               "header_valid",
                                                               "context_valid",
                                                               "completed",
                                                               "forced_refresh",
                                                               "header_invalid",
                                                               "header_locked",
                                                               "extent_unavailable",
                                                               "owner_mismatch",
                                                               "faa_rejected",
                                                               "retired_node_checks",
                                                               "retired_node_marks",
                                                               "retired_node_skips",
                                                               "internal_refreshes",
                                                               "own_publish_fills",
                                                               "own_rebuild_reuses",
                                                               "walk_header_batches",
                                                               "walk_header_failures",
                                                               "warm_checks",
                                                               "warm_already",
                                                               "warm_nodes",
                                                               "warm_hints",
                                                               "warm_temp_logical_thread_peaks",
                                                               "warm_scanned",
                                                               "warm_live_repairs",
                                                               "refresh_header_saved",
                                                               "refresh_header_after_wait",
                                                               "same_owner_slot_reads",
                                                               "same_owner_candidates",
                                                               "same_owner_slot_miss",
                                                               "same_owner_header_miss",
                                                               "same_owner_owner_miss",
                                                               "same_owner_unavailable",
                                                               "same_owner_accepted",
                                                               "same_owner_cache_races",
                                                               "same_owner_full_proof_fallback",
                                                               "maintenance_parent_reads",
                                                               "maintenance_parent_valid",
                                                               "maintenance_parent_rejected",
                                                               "range_authority_cache",
                                                               "range_authority_root",
                                                               "range_authority_snapshot",
                                                               "range_authority_inherited",
                                                               "range_node_admit",
                                                               "range_node_lookup",
                                                               "range_node_hit",
                                                               "range_node_cold",
                                                               "range_node_verify_fail",
                                                               "range_node_outside",
                                                               "prefix_checks",
                                                               "prefix_rejected",
                                                               "prefix_unbound"};
    std::array<uint64_t, Count> v{};
  } put_batch{};

  struct DSStats {
    enum Field : size_t {
      HeaderBatches,
      RemoteBytes,
      ReadEntries,
      Candidates,
      SpanRecords,
      SpanBytes,
      SkipDelta,
      PlanCalls,
      FallbackNotReady,
      FallbackCapacity,
      FallbackGeneration,
      JointReservations,
      PublishedSlots,
      PublicationFailures,
      PublishSlotBytes,
      PublishAtomicWidthBytes,
      Builds,
      BuildReservedBytes,
      BuildContextBytes,
      BuildBoundBytes,
      BuildNs,
      AuditRecords,
      AuditExtents,
      FallbackFormat,
      CombinedPublishes,
      TwoSpanReads,
      ShadowExtentSamples,
      ShadowReady,
      ShadowFallback,
      Shadow12Candidates,
      Shadow16Candidates,
      Shadow12CandidateBytes,
      Shadow16CandidateBytes,
      Shadow12SingleBytes,
      Shadow16SingleBytes,
      Shadow16TwoBytes,
      Shadow16Runs,
      Shadow16RunBytes,
      ShadowBaseBytes,
      Shadow12SingleRequests,
      Shadow16SingleRequests,
      Shadow16TwoRequests,
      Shadow16RunRequests,
      BaseEndpointOwnerEnd,
      BaseEndpointCovered,
      BaseEndpointMissing,
      BaseEndpointSame,
      BaseEndpointCoarseCode,
      BaseEndpointFineCode,
      BaseEndpointFineCandidates,
      BaseEndpointFineCandidateBytes,
      BaseEndpointFineSingleBytes,
      BaseEndpointFineTwoBytes,
      BaseEndpointFineSingleRequests,
      BaseEndpointFineTwoRequests,
      BaseEndpointFineSkipped,
      ShadowQuerySamples,
      ShadowQueryReadRequests,
      ShadowQueryReadBytes,
      BaseEndpointCoarseCandidates,
      BaseEndpointCoarseCandidateBytes,
      BaseEndpointCoarseSingleBytes,
      BaseEndpointCoarseTwoBytes,
      BaseEndpointCoarseSingleRequests,
      BaseEndpointCoarseTwoRequests,
      Count
    };
    static constexpr std::array<std::string_view, Count> names{"header_batches",
                                                               "remote_ds_bytes",
                                                               "read_entries",
                                                               "candidates",
                                                               "span_records",
                                                               "span_bytes",
                                                               "skip_delta",
                                                               "plan_calls",
                                                               "fallback_not_ready",
                                                               "fallback_capacity",
                                                               "fallback_generation",
                                                               "joint_reservations",
                                                               "published_slots",
                                                               "publication_failures",
                                                               "publish_slot_bytes",
                                                               "publish_atomic_width_bytes",
                                                               "builds",
                                                               "build_reserved_bytes",
                                                               "build_context_bytes",
                                                               "build_bound_bytes",
                                                               "build_ns",
                                                               "audit_records",
                                                               "audit_extents",
                                                               "fallback_format",
                                                               "combined_publishes",
                                                               "two_span_reads",
                                                               "shadow_extent_samples",
                                                               "shadow_ready",
                                                               "shadow_fallback",
                                                               "shadow12_candidates",
                                                               "shadow16_candidates",
                                                               "shadow12_candidate_bytes",
                                                               "shadow16_candidate_bytes",
                                                               "shadow12_single_bytes",
                                                               "shadow16_single_bytes",
                                                               "shadow16_two_bytes",
                                                               "shadow16_runs",
                                                               "shadow16_run_bytes",
                                                               "shadow_base_bytes",
                                                               "shadow12_single_requests",
                                                               "shadow16_single_requests",
                                                               "shadow16_two_requests",
                                                               "shadow16_run_requests",
                                                               "endpoint_owner_end",
                                                               "endpoint_covered",
                                                               "endpoint_missing",
                                                               "endpoint_same_code",
                                                               "endpoint_coarse_code_sum",
                                                               "endpoint_fine_code_sum",
                                                               "endpoint_fine_candidates",
                                                               "endpoint_fine_candidate_bytes",
                                                               "endpoint_fine_single_bytes",
                                                               "endpoint_fine_two_bytes",
                                                               "endpoint_fine_single_requests",
                                                               "endpoint_fine_two_requests",
                                                               "endpoint_fine_skipped",
                                                               "shadow_query_samples",
                                                               "shadow_query_read_requests",
                                                               "shadow_query_read_bytes",
                                                               "endpoint_coarse_candidates",
                                                               "endpoint_coarse_candidate_bytes",
                                                               "endpoint_coarse_single_bytes",
                                                               "endpoint_coarse_two_bytes",
                                                               "endpoint_coarse_single_requests",
                                                               "endpoint_coarse_two_requests"};
    std::array<uint64_t, Count> v{};
  } ds{};
};
class Client;
class Index {
public:
  Index(Options, std::vector<std::vector<ArenaRegion>> regions);
  task<> initialize(Io &);
  // Cold attach to a root already initialized and published by CN0.
  // The complete global source-region plan must include its allocation.
  void attach_existing_root(r_addr);
  task<> validate_attached_root(Io &);
  r_addr root() const { return options.art_ra ? ra_root_ : upper.root(); }
  art_ra::ExtentLayout ra_layout() const;
  std::unique_ptr<art_ra::ReadCaches> ra_cache;
  // Caller has joined EVERY Load coroutine; this is not an in-flight counter.
  void begin_read_phase_after_join() {
    if (!options.art_ra)
      upper.begin_read_phase();
    read_phase_.store(true, std::memory_order_release);
  }
  void clear_cache_after_join() {
    if (options.art_ra) {
      ra_cache->clear_quiescent();
      return;
    }
    upper.clear_backend_cache();
    cache.clear_quiescent();
    if (direct_meta)
      direct_meta->clear_quiescent();
    if (!options.prefix_warm_cache) {
      prefix_tables.clear();
      base_tables.clear();
    }
  }
  const Options options;
  SharedCache cache;
  std::unique_ptr<DirectMetaCache> direct_meta;
  bool meta_validate_diagnostic = false;
  Upper upper;
  const std::vector<std::vector<ArenaRegion>> source_regions;
  r_addr extent_of(r_addr group) const;
  bool read_phase() const { return read_phase_.load(std::memory_order_acquire); }
  std::vector<std::unique_ptr<SourceArena>> arenas;
  std::mutex prefix_mutex;
  std::map<std::pair<uint64_t, uint32_t>, std::shared_ptr<const prefix_hash::RouteVariants>>
      prefix_tables;
  std::map<std::pair<uint64_t, uint32_t>, std::shared_ptr<const base_route::Packed>> base_tables;
  uint64_t prefix_table_bytes_quiescent() const {
    uint64_t n = 0;
    for (const auto &[id, table] : prefix_tables)
      n += table->resident_requested_bytes();
    for (const auto &[id, table] : base_tables)
      n += table->resident_requested_bytes();
    return n;
  }
  // Compact-only, quiescent audit helper. Build after every writer has joined;
  // never consulted by Put/Get/Scan or timed phases.
  void prepare_extent_ownership_index_quiescent();
  uint64_t extent_ownership_entries() const { return compact_extent_ownership_entries_; }

private:
  r_addr ra_root_;
  std::map<uint8_t, uint64_t> arena_bases_;
  std::map<uint8_t, std::vector<std::pair<uint64_t, uint64_t>>> compact_extent_intervals_;
  uint64_t compact_extent_ownership_entries_ = 0;
  bool compact_extent_ownership_ready_ = false;
  std::atomic_bool read_phase_{false};
};
class Client {
public:
  Client(Index &index, Io &io, uint32_t source)
      : index_(index), io_(io), arena_(*index.arenas.at(source)), source_(source) {}
  size_t prepare_query_workspace();
  void set_rebuild_optimized(bool enabled);
  void set_load_cache_repair(bool enabled);
  void set_load_owner_prefix(bool enabled);
  void set_load_write_context_cache(bool enabled, uint32_t sources = 0);
  void set_load_rebuild_views(bool enabled);
  void set_load_flat_trie(bool enabled);
  task<> put(std::string key, std::string value);
  task<std::optional<std::string>> get(std::string key);
  task<std::vector<Record>> scan(std::string begin, size_t count, ScanMode);
  task<bool> force_rebuild(std::string key); // early-seal path, Load phase only
  ClientStats stats;
  art_ra::Coverage ra_coverage;
  struct PrefixStats {
    uint64_t calls = 0, probes = 0, builds = 0, build_bytes = 0, build_ns = 0, left_records = 0,
             left_bytes = 0;
  } prefix_stats;

private:
  struct Context {
    r_addr addr;
    ExtentHeader header;
    SharedCache::Handle index;
    std::shared_ptr<const TightMetaBlob> tight;
    bool tight_hit = false;
    bool meta_hit() const { return tight ? tight_hit : bool(index.entry); }
    MetaDirectoryView directory_view() const {
      return {{tight ? nullptr : &index.value->extent, tight.get()}};
    }
  };
  void observe_lookup(const Upper::Lookup &t) {
    stats.upper_seek_comparisons += t.seek_comparisons;
    stats.lookup += t.metrics;
  }
  void use_directory(Context &, DirectoryUse);
  task<Context> tight_context(r_addr, ExtentRef);
  task<bool> seal(r_addr, uint32_t, uint32_t T, bool early);
  task<> rebuild(ExtentRef);
  task<> prefix_put(std::string, std::string);
  task<> prefix_rebuild(PrefixUpper::Owner);
  task<std::vector<Record>> prefix_read(PrefixUpper::Owner, std::string_view, size_t, ScanMode,
                                        bool);
  task<std::optional<std::string>> prefix_get(std::string);
  task<std::vector<Record>> prefix_scan(std::string, size_t, ScanMode);
  task<> open_fresh(r_addr, uint32_t);
  task<> write_fresh(r_addr, const ExtentImage &);
  task<> wait_state(r_addr, uint32_t);
  task<std::vector<Record>> wait_delta(r_addr, uint32_t delta_offset, uint32_t T,
                                       std::span<const uint8_t> snapshot);
  task<Context> context(r_addr, ExtentRef expected = {}, SharedCache::Handle hint = {},
                        ContextDiagnostic *diagnostic = nullptr);
  task<Bytes> read_delta(const Context &);
  task<prefix_hash::Anchor> prefix_anchor(const Context &, std::string_view);
  task<std::shared_ptr<const base_route::Packed>> packed_locator(const Context &);
  std::vector<Record> parse_records(std::span<const uint8_t>, uint32_t expected = UINT32_MAX);
  void check_deadline(std::chrono::steady_clock::time_point, const char *);
  Index &index_;
  Io &io_;
  SourceArena &arena_;
  uint32_t source_ = 0;
  std::optional<art_ra::Writer> ra_writer_;
  std::shared_ptr<sibling_range::RangeClient> range_client_;
  sibling_range::RangeClient &sibling_client();
  std::shared_ptr<range_node::EntryClient> entry_client_;
  bool entry_read_cache_bound_ = false;
  range_node::EntryClient &range_entry_client();
  uint64_t diagnostic_sequence_ = 0, diagnostic_put_sequence_ = 0, diagnostic_rebuild_sequence_ = 0,
           diagnostic_scan_sequence_ = 0;
};
} // namespace index_bench::tree_extent
