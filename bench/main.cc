#include "locator/codec_control_plan.h"
#include "delta/bi_delta_live.h"
#include "delta/bi_delta_replica.h"
#include "storage/rdma_device.h"

#include <bit>
#include "full_meta_preload.h"
#include "locator/b_get_mode.h"
#include "storage/cn_read_proxy.h"
#include <sys/syscall.h>
#include <linux/perf_event.h>
#include "persistent_run_workers.h"
#include <unistd.h>
#include "routing/range_entry_client.h"
static_assert(index_bench::range_entry::WireKind == 2);
#include "routing/sibling_range.h"
#include "storage/operation_latency.h"
#include "trace/official_e_state.h"
#include "replica/dpu_delta_protocol.h"
#include "replica/base_rank_record.h"
#include <charconv>
#include <dlfcn.h>
#include "extent/tree_extent_index.h"
#include "trace/unified_extent_trace_support.h"
#include "rdma/control.h"
#include "rdma/native_words.h"
#include <algorithm>
#include <array>
#include <barrier>
#include <chrono>
#include <ctime>
#include <cstring>
#include <iostream>
#include <fstream>
#include <numeric>
#include <random>
#include <sched.h>
#include <syncstream>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
using namespace index_bench::tree_extent;
namespace prefix_hash = index_bench::prefix_hash;
namespace base_route = index_bench::base_route;
namespace tt = index_bench::tree_extent::unified_trace_test;
namespace {
struct Config {
  Options options;
  std::string meta_cache_modes;
  uint64_t meta_full_mib = 2048;
  bool fine_perf = []() {
    auto *p = std::getenv("DMINDEX_PREFIX_FINE_PERF");
    return p && std::string_view(p) == "1";
  }();
  uint32_t prefix_audit_record_bytes = 0;
  bool prefix_direct_prewarm = false;
  std::string hosts, cache_state = "cold";
  std::string trace_mode = "synthetic", query_phases = "all", scan_modes = "count-planned";
  std::filesystem::path load_trace, get_trace, scan_trace, key_dictionary;
  int port = 24283, gid = 1, mr = 253, cpu = 20;
  // Conservative correctness-canary defaults, not a performance matrix.
  uint32_t threads = 1, coros = 1, key_bytes = 27, value_bytes = 128, queries = 1000, warmup = 0;
  uint64_t records = 10000, seed = 2333, arena_mib = 128;
  uint32_t num_cn = 1, cn_id = 0;
  uint64_t run_epoch = 0;
  bool enable_multicn = false;
  bool art_ra_ds = false, art_ra_perf = false, art_ra_maintenance_perf = false;
  bool art_ra_direct_explicit = false;
  uint64_t art8_mixed_ops = 0; // correctness-only idempotent writers + exact readers
  bool cache_ablation = false; // Explicit bounded mechanism diagnosis only.
  bool debug_progress_all = false;
  uint64_t get_queries = 100000000, scan_queries = 1000000, progress_ops = 100000,
           load_segment_records = 0;
  uint32_t session_round = 0;
  bool execute = false, extent_ownership_audit = false, structure_audit = false,
       post_load_full_verifier = true, query_exact_verifier = true;
  std::vector<size_t> lengths{1, 50};
  std::vector<size_t> scan_windows;
};
std::vector<size_t> numbers(std::string s) {
  std::vector<size_t> v;
  size_t begin = 0;
  for (;;) {
    auto end = s.find(',', begin);
    v.push_back(std::stoull(s.substr(begin, end - begin)));
    if (end == std::string::npos)
      break;
    begin = end + 1;
  }
  return v;
}
Config parse(int argc, char **argv) {
  Config c;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    if (a == "--execute-reviewed") {
      c.execute = true;
      continue;
    }
    require(i + 1 < argc, "option needs value");
    std::string v = argv[++i];
    auto n = [&]() {
      size_t used = 0;
      auto x = std::stoull(v, &used);
      require(used == v.size() && x <= UINT32_MAX, "invalid/overflowing integer");
      return x;
    };
    if (a == "--debug-progress-all")
      c.debug_progress_all = n() != 0;
    else if (a == "--cache-ablation")
      c.cache_ablation = n() != 0;
    else if (a == "--enable-multicn")
      c.enable_multicn = n() != 0;
    else if (a == "--num-cn")
      c.num_cn = n();
    else if (a == "--cn-id")
      c.cn_id = n();
    else if (a == "--run-epoch") {
      size_t used = 0;
      c.run_epoch = std::stoull(v, &used);
      require(used == v.size() && !v.empty() && v.front() != '-', "invalid run epoch");
    } else if (a == "--hosts")
      c.hosts = v;
    else if (a == "--key-dictionary")
      c.key_dictionary = v;
    else if (a == "--trace-mode")
      c.trace_mode = v;
    else if (a == "--load-trace-root")
      c.load_trace = v;
    else if (a == "--get-trace-root")
      c.get_trace = v;
    else if (a == "--scan-trace-root")
      c.scan_trace = v;
    else if (a == "--get-queries")
      c.get_queries = n();
    else if (a == "--scan-queries")
      c.scan_queries = n();
    else if (a == "--scan-window-endpoints") {
      require(!v.empty() && v.front() != ',' && v.back() != ',' &&
                  v.find(",,") == std::string::npos &&
                  v.find_first_not_of("0123456789,") == std::string::npos,
              "invalid Scan window endpoints");
      c.scan_windows = numbers(v);
    } else if (a == "--query-phases")
      c.query_phases = v;
    else if (a == "--scan-modes")
      c.scan_modes = v;
    else if (a == "--progress-ops")
      c.progress_ops = n();
    else if (a == "--load-segment-records")
      c.load_segment_records = n();
    else if (a == "--port")
      c.port = n();
    else if (a == "--gid-index")
      c.gid = n();
    else if (a == "--mr-id")
      c.mr = n();
    else if (a == "--threads")
      c.threads = n();
    else if (a == "--coroutines")
      c.coros = n();
    else if (a == "--cpu-start")
      c.cpu = n();
    else if (a == "--records")
      c.records = n();
    else if (a == "--queries")
      c.queries = n();
    else if (a == "--seed")
      c.seed = n();
    else if (a == "--session-round")
      c.session_round = n();
    else if (a == "--key-bytes")
      c.key_bytes = n();
    else if (a == "--value-bytes")
      c.value_bytes = n();
    else if (a == "--arena-mib-per-source-per-mn")
      c.arena_mib = n();
    else if (a == "--extent-bytes")
      c.options.layout.extent_bytes = n();
    else if (a == "--compact-split-only") {
      c.options.layout.compact_split_only = n() != 0;
      c.options.layout.format_version =
          c.options.layout.compact_split_only ? kCompactWireVersion : kWireVersion;
    } else if (a == "--compact-allow-rebuild")
      c.options.layout.compact_allow_rebuild = n() != 0;
    else if (a == "--delta-bytes")
      c.options.layout.delta_capacity = n();
    else if (a == "--prefix-audit-record-bytes")
      c.prefix_audit_record_bytes = n();
    else if (a == "--meta-cache-modes")
      c.meta_cache_modes = v;
    else if (a == "--meta-full-mib")
      c.meta_full_mib = n();
    else if (a == "--bounded-base-meta")
      c.options.bounded_base_meta = n() != 0;
    else if (a == "--prefix-direct-open")
      c.options.layout.prefix_direct_open = n() != 0;
    else if (a == "--prefix-direct-prewarm")
      c.prefix_direct_prewarm = n() != 0;
    else if (a == "--art-ra")
      c.options.art_ra = n() != 0;
    else if (a == "--art-ra-direct-put-faa") {
      c.options.art_ra_direct_put_faa = n() != 0;
      c.art_ra_direct_explicit = true;
    } else if (a == "--art-ra-pos") {
      const auto &mode = v;
      require(mode == "bitmap" || mode == "residual", "ART-RA POS mode");
      c.options.art_ra_residual_pos = mode == "residual";
    } else if (a == "--art-ra-meta-ways")
      c.options.art_ra_meta_ways = n();
    else if (a == "--art-ra-ds-entry-bytes")
      c.options.art_ra_ds_entry_bytes = n();
    else if (a == "--art-ra-ds")
      c.art_ra_ds = n() != 0;
    else if (a == "--art-ra-omit-zero-delta")
      c.options.art_ra_rebuild_tail_write = n() != 0
                                                ? index_bench::art_ra::RebuildTailWrite::KnownZero
                                                : index_bench::art_ra::RebuildTailWrite::Full;
    else if (a == "--art-ra-maintenance-perf")
      c.art_ra_maintenance_perf = n() != 0;
    else if (a == "--art-ra-perf")
      c.art_ra_perf = n() != 0;
    else if (a == "--art8-mixed-ops")
      c.art8_mixed_ops = n();
    else if (a == "--art8-mode") {
      auto mode = n();
      require(mode <= 2, "ART8 mode");
      c.options.layout.art8_mode = mode;
    } else if (a == "--prefix-owned-leaves")
      c.options.layout.prefix_owned = n() != 0;
    else if (a == "--art-prefix-cache")
      c.options.layout.art_prefix_cache = n() != 0;
    else if (a == "--upper-kind") {
      auto kind = v;
      require(kind == "art" || kind == "page", "Upper backend name");
      c.options.layout.art_upper = kind == "art";
    } else if (a == "--base-capacity-bytes")
      c.options.layout.base_capacity_bytes = n();
    else if (a == "--group-records")
      c.options.layout.group_target_records = n();
    else if (a == "--upper-page-bytes")
      c.options.layout.upper_page_bytes = n();
    else if (a == "--cache-mib")
      c.options.cache_content_bytes = n() << 20;
    else if (a == "--prefix-hash-forward")
      c.options.prefix_hash_forward = n() != 0;
    else if (a == "--prefix-warm-cache")
      c.options.prefix_warm_cache = n() != 0;
    else if (a == "--scan-cover-uncertainty")
      c.options.scan_cover_uncertainty = n() != 0;
    else if (a == "--base-route-kind") {
      using K = base_route::Kind;
      if (v == "none")
        c.options.base_route_kind.reset();
      else if (v == "packed8-lcp")
        c.options.base_route_kind = K::Fixed8Lcp;
      else if (v == "adaptive8")
        c.options.base_route_kind = K::Adaptive8;
      else if (v == "byte1024")
        c.options.base_route_kind = K::Byte1024;
      else if (v == "affine7")
        c.options.base_route_kind = K::Affine7;
      else if (v == "budget1024")
        c.options.base_route_kind = K::Budget1024;
      else
        throw std::runtime_error("unknown Base route codec");
    } else if (a == "--prefix-route-kind") {
      using K = prefix_hash::RouteVariants::Kind;
      if (v == "all-left")
        c.options.prefix_route_kind = K::AllLeft;
      else if (v == "all-successor")
        c.options.prefix_route_kind = K::AllSuccessor;
      else if (v == "boundary8")
        c.options.prefix_route_kind = K::Boundary8;
      else
        throw std::runtime_error("unknown prefix route kind");
    } else if (a == "--diagnostic-branches")
      c.options.diagnostic_branches = n() != 0;
    else if (a == "--diagnostic-timing")
      c.options.diagnostic_timing = n() != 0;
    else if (a == "--diagnostic-sample-log2")
      c.options.diagnostic_sample_log2 = n();
    else if (a == "--diagnostic-seed")
      c.options.diagnostic_seed = std::stoull(v);
    else if (a == "--extent-ownership-audit")
      c.extent_ownership_audit = n() != 0;
    else if (a == "--structure-audit")
      c.structure_audit = n() != 0;
    else if (a == "--post-load-full-verifier")
      c.post_load_full_verifier = n() != 0;
    else if (a == "--query-exact-verifier")
      c.query_exact_verifier = n() != 0;
    else if (a == "--route-cache")
      c.options.route_cache_mode = parse_route_cache(v);
    else if (a == "--upper-cache-mib")
      c.options.upper_cache_content_bytes = n() << 20;
    else if (a == "--directory-cache-mib")
      c.options.directory_cache_content_bytes = n() << 20;
    else if (a == "--upper-cache")
      c.options.cache_upper = n() != 0;
    else if (a == "--upper-admission-policy") {
      require(v == "all", "R3 caches internal and terminal Upper pages");
      c.options.upper_admission_policy = UpperAdmissionPolicy::All;
    } else if (a == "--dir-cache")
      c.options.cache_directory = n() != 0;
    else if (a == "--cache-state")
      c.cache_state = v;
    else if (a == "--warmup-queries")
      c.warmup = n();
    else if (a == "--wait-ms")
      c.options.wait_timeout_ms = n();
    else if (a == "--scan-lengths")
      c.lengths = numbers(v);
    else if (a == "--delta-mode") {
      require(v == "exact" || v == "reserved", "delta mode");
      c.options.delta_read_mode =
          v == "exact" ? DeltaReadMode::Exact : DeltaReadMode::ReservedBatch;
    } else
      throw std::runtime_error("unknown option: " + a);
  }
  c.options.layout.max_key_bytes = c.key_dictionary.empty() ? c.key_bytes : 400;
  c.options.layout.delta_ds12 = std::getenv("DMINDEX_DELTA_DS12") &&
                                std::string_view(std::getenv("DMINDEX_DELTA_DS12")) == "1";
  if (auto *p = std::getenv("DMINDEX_DELTA_DS_CODE_BITS")) {
    auto bits = std::strtoul(p, nullptr, 10);
    require(bits == 12 || bits == 16, "DS code width");
    c.options.layout.delta_ds_code_bits = uint8_t(bits);
  }
  if (c.options.art_ra && !c.art_ra_direct_explicit)
    c.options.art_ra_direct_put_faa = true;
  if (c.options.art_ra && !std::getenv("DMINDEX_COMPACT_BUILD_FAST")) {
    const auto kind = compact_native::kind();
    if (kind == compact_native::Kind::Shared || kind == compact_native::Kind::Blind)
      ::setenv("DMINDEX_COMPACT_BUILD_FAST", "flat", 0);
  }
  if (!c.options.art_ra_ds_entry_bytes)
    c.options.art_ra_ds_entry_bytes = c.options.art_ra && c.art_ra_ds ? 2 : 4;
  require(c.options.art_ra_ds_entry_bytes == 4 ||
              (c.options.art_ra && c.art_ra_ds && c.options.art_ra_ds_entry_bytes == 2),
          "ART-RA DS entry width");
  require(!c.art_ra_ds || c.options.art_ra, "ART-RA DS requires --art-ra");
  require(!c.art_ra_maintenance_perf || c.options.art_ra, "maintenance perf requires --art-ra");
  using RebuildTailWrite = index_bench::art_ra::RebuildTailWrite;
  if (c.options.art_ra_rebuild_tail_write != RebuildTailWrite::Full) {
    require(c.options.art_ra && (c.trace_mode == "common" || c.trace_mode == "synthetic"),
            "ART-RA short rebuild write requires fresh zeroed MR");
    if (c.trace_mode == "synthetic")
      c.options.art_ra_rebuild_tail_write = RebuildTailWrite::CheckKnownZero;
  }
  require(!c.options.art_ra_direct_put_faa ||
              (c.options.art_ra && (!c.art_ra_ds || uint64_t(c.threads) * c.coros <= 64)),
          "ART-RA DS direct Put FAA requires at most 64 local sources");
  require(!c.art_ra_perf || (c.options.art_ra && c.trace_mode == "common" &&
                             c.cache_state == "cold" && c.query_phases != "none"),
          "ART-RA timed queries require common trace and cold cache");
  if (c.options.art_ra) {
    const auto codec = compact_native::kind();
    require(c.options.art_ra_meta_ways == 1 || c.options.art_ra_meta_ways == 8,
            "ART-RA Meta cache ways");
    require(codec == compact_native::Kind::ShortSep || codec == compact_native::Kind::Direct ||
                codec == compact_native::Kind::Span || codec == compact_native::Kind::ColumnarAC ||
                codec == compact_native::Kind::Shared || codec == compact_native::Kind::Blind ||
                codec == compact_native::Kind::FixedRankShortSep5 ||
                codec == compact_native::Kind::LearnedE0,
            "ART-RA requires a supported locator");
    if (c.art_ra_ds && codec == compact_native::Kind::LearnedE0)
      require(c.options.art_ra_ds_entry_bytes == 2, "ART-RA LI-e0 DS requires the rank 2B format");
    if (c.art_ra_ds && c.options.art_ra_ds_entry_bytes == 2)
      require(index_bench::compact_codec::supports_rank_ds(codec),
              "rank DS-2B requires proven ordered cells; speculative candidates need witness "
              "correction");
    require(!c.options.layout.delta_ds12 && !c.session_round && !c.structure_audit &&
                !c.extent_ownership_audit && !c.art8_mixed_ops && !c.prefix_direct_prewarm &&
                c.meta_cache_modes.empty() && c.post_load_full_verifier && c.query_exact_verifier,
            "ART-RA correctness mode requires full verification without RBD-only controls");
    c.options.layout.delta_ds12 = c.art_ra_ds;
    if (c.art_ra_ds)
      require((c.value_bytes == 8 || c.value_bytes == 16 || c.value_bytes == 32 ||
               c.value_bytes == 64 || c.value_bytes == 128 || c.value_bytes == 256) &&
                  (c.options.layout.delta_capacity <= 4096 ||
                   (c.value_bytes == 8 &&
                    c.options.layout.delta_capacity == index_bench::art_ra::bi_delta::Capacity &&
                    index_bench::art_ra::bi_delta::Capacity == 8192)),
              "ART-RA DS requires a supported Value width and matching Delta capacity");
  } else if (c.options.layout.delta_ds12)
    require(c.value_bytes == 8 && c.num_cn * c.threads * c.coros <= 512 &&
                index_bench::tree_extent::range_node::enabled(),
            "DS V8/source/range-entry support bound");
  if (auto *p = std::getenv("DMINDEX_EXTENT_LAYOUT")) {
    std::string_view mode(p);
    require(mode == "legacy" || mode == "upper-range-hot-v1" || mode == "cold-owner-hot-v1",
            "Extent layout mode");
    c.options.layout.upper_range_hot = mode == "upper-range-hot-v1";
    c.options.layout.cold_owner_hot = mode == "cold-owner-hot-v1";
  }
  if (extent_hot_layout(c.options.layout))
    require(index_bench::tree_extent::range_node::enabled() &&
                compact_native::kind() == compact_native::Kind::ShortSep,
            "Upper-range hot layout requires range-entry ShortSep G1");
  c.options.layout.validate();
  require(!c.options.prefix_hash_forward || (c.num_cn == 1 && !c.options.diagnostic_branches &&
                                             c.options.layout.compact_allow_rebuild),
          "PrefixHash experiment requires single CN Compact-Rebuild, diagnostics off");
  require(!c.options.prefix_warm_cache ||
              (c.options.prefix_hash_forward && c.post_load_full_verifier),
          "warm prefix ablation requires enabled prefix route and full verifier");
  require(!c.options.base_route_kind || c.options.prefix_hash_forward,
          "Base codec requires enabled experimental route");
  require(!c.options.scan_cover_uncertainty ||
              (c.num_cn == 1 && c.options.layout.compact_allow_rebuild &&
               !c.options.diagnostic_branches &&
               (!c.options.prefix_hash_forward || c.options.base_route_kind)),
          "cover experiment requires single CN Compact and a certified route");
  require(((std::getenv("DMINDEX_CACHE_CAPACITY_DIAG") &&
            c.options.cache_content_bytes <= (8ULL << 30)) ||
           c.options.cache_content_bytes == (100ULL << 20) ||
           (c.options.layout.prefix_owned && (c.options.cache_content_bytes == (200ULL << 20) ||
                                              c.options.cache_content_bytes == (300ULL << 20)))) &&
              ((c.options.cache_upper &&
                (c.options.cache_directory == (c.options.directory_cache_content_bytes != 0) ||
                 (c.options.layout.prefix_owned && !c.options.cache_directory))) ||
               c.cache_ablation) &&
              c.options.upper_cache_content_bytes > 0 &&
              c.options.upper_cache_content_bytes <= c.options.cache_content_bytes &&
              c.options.directory_cache_content_bytes ==
                  c.options.cache_content_bytes - c.options.upper_cache_content_bytes &&
              c.options.upper_admission_policy == UpperAdmissionPolicy::All &&
              c.options.delta_read_mode == DeltaReadMode::Exact &&
              (c.cache_state == "cold" || c.cache_state == "post-verify") && c.warmup == 0 &&
              c.session_round == 0 && !c.options.verify_fresh_extent_readback,
          "Tree-Extent fixed profile: "
          "C100 or prefix C200/C300; Upper+Directory=total; cold/post-verify/Exact/readback "
          "OFF");
  require((!c.options.diagnostic_timing || c.options.diagnostic_branches) &&
              c.options.diagnostic_sample_log2 <= 20,
          "diagnostic configuration");
  require(!c.extent_ownership_audit || c.structure_audit,
          "extent ownership audit requires structure audit");

  require(c.trace_mode == "synthetic" || c.trace_mode == "common",
          "trace mode must be synthetic or common");
  const bool common = c.trace_mode == "common";
  require(!c.debug_progress_all || (common && c.num_cn == 1),
          "live debug progress requires common/1CN");
  require(!c.cache_ablation || (common && c.num_cn == 1 && c.records <= 1000000),
          "cache ablation requires common/1CN/at most 1M records");
  const dmindex::replay::compact::SourcePartition partition(c.num_cn, c.cn_id, c.threads, c.coros);
  require(c.num_cn <= 8 &&
              (c.num_cn == 1 || (common && c.run_epoch && !c.session_round && !c.structure_audit &&
                                 !c.extent_ownership_audit && !c.load_segment_records)),
          "multi-CN setup requires common/fresh/epoch and no local-only audit/segmentation");
  require(partition.global_sources() <= 512, "global source bound");
  require(c.records > 0 && c.records <= (common ? 100000000 : 1000000) && c.queries > 0 &&
              c.queries <= 1000000,
          "records/query bound for selected mode");
  require(c.threads && c.threads <= 16 && c.coros && c.coros <= 4 && c.cpu >= 0 &&
              c.cpu + int(c.threads) <= CPU_SETSIZE,
          "thread/coro/CPU bounds");
  require(c.key_bytes >= 8 && c.key_bytes <= 400 && c.value_bytes <= 65535, "KV widths");
  require(c.arena_mib && c.arena_mib <= (common ? 1792 : 1024), "arena bound");
  require(c.options.cache_content_bytes <= (8ULL << 30), "cache budget bound");
  require(c.cache_state == "cold" || c.cache_state == "post-verify" || c.cache_state == "warm",
          "cache initial state");
  for (auto l : c.lengths)
    require(l && l <= 256, "Scan length <=256");
  if (common) {
    const bool prebound_e =
        c.query_phases == "e" && (std::getenv("DMINDEX_OFFICIAL_E_TRACE_KEYS") ||
                                  std::getenv("DMINDEX_ART_RA_E_TRACE_KEYS"));
    const auto get_limit =
        prebound_e ? dmindex::replay::official_ycsb::max_prebound_e_operations : 100000000;
    require(c.session_round == 0 &&
                (c.key_bytes == 8 || c.key_bytes == 27 || !c.key_dictionary.empty()) &&
                (c.value_bytes == 8 || c.value_bytes == 16 || c.value_bytes == 32 ||
                 c.value_bytes == 64 || c.value_bytes == 128 || c.value_bytes == 256) &&
                (c.cache_state == "cold" || c.cache_state == "post-verify") && c.warmup == 0 &&
                c.get_queries && c.get_queries <= get_limit && c.scan_queries &&
                c.scan_queries <= 50000000 && !c.load_trace.empty(),
            "common trace contract requires a supported key/value width, cold cache, no warmup, "
            "fresh load");
    require(c.query_phases == "all" || c.query_phases == "get" || c.query_phases == "scan" ||
                c.query_phases == "a" || c.query_phases == "e" || c.query_phases == "none",
            "query phase selection");
    require(c.scan_modes == "count-planned" || c.scan_modes == "sequential" ||
                c.scan_modes == "both",
            "Scan mode selection");
    require((c.query_phases != "all" && c.query_phases != "get" && c.query_phases != "e") ||
                !c.get_trace.empty(),
            "common Get needs trace");
    require((c.query_phases != "all" && c.query_phases != "scan") || !c.scan_trace.empty(),
            "common Scan needs trace");
    require(!c.load_segment_records || (c.load_segment_records >= c.threads * c.coros &&
                                        c.records % c.load_segment_records == 0),
            "common Load segment must divide records and cover all sources");
  } else {
    require(!c.load_segment_records, "synthetic canary does not support segmented Load");
  }
  if (!c.scan_windows.empty()) {
    require(common && c.num_cn == 1 && c.query_phases == "scan" &&
                c.scan_modes == "count-planned" && c.lengths.size() == 1 &&
                c.cache_state == "post-verify" && c.post_load_full_verifier &&
                c.query_exact_verifier && c.scan_windows.size() == 3 &&
                c.scan_windows.back() == c.scan_queries,
            "Scan windows require single-CN verified scan-only post-verify mode");
    size_t previous = 0;
    for (auto end : c.scan_windows) {
      require(end > previous && end <= c.scan_queries && end - previous >= c.threads * c.coros,
              "Scan windows must increase and cover every source");
      previous = end;
    }
  }
  return c;
}
std::string make_key(uint64_t n, uint32_t bytes) {
  std::string s(bytes, 'k');
  for (int i = 7; i >= 0; --i) {
    s[i] = char(n & 255);
    n >>= 8;
  }
  return s;
}
std::string make_value(uint64_t n, uint32_t bytes) {
  std::string s(bytes, char('a' + n % 26));
  for (uint32_t i = 0; i < std::min<uint32_t>(8, bytes); ++i)
    s[i] = char((n >> (8 * i)) & 255);
  return s;
}
struct Query {
  std::string key;
  size_t lower;
  bool exists;
};
static_assert(size_t(Purpose::Count) == 7, "Update compact query purpose arrays");
struct CompactClassTotals {
  uint64_t ops = 0, full_elapsed_ns = 0, meta_hits = 0, meta_misses = 0;
  uint64_t speculative = 0, deviated = 0, repair_queries = 0, repair_stages = 0, repair_bytes = 0;
  uint64_t observed_rank = 0, b_get_key_checks = 0, b_get_rank_calls = 0, b_get_processing_ns = 0;
  uint64_t payload_stages = 0, payload_wait_ns = 0, repair_wait_ns = 0, logical_base_bytes = 0,
           logical_delta_bytes = 0;
  std::array<uint64_t, 7> reads{}, read_bytes{};
};

// Optional diagnostic request scoped to our own short-lived worker only.
// No governor/sysfs setting is changed. Its previous attributes are restored.
inline uint64_t diagnostic_proc_kib(const char *path, const char *field) {
  std::ifstream in(path);
  std::string line;
  while (std::getline(in, line)) {
    if (line.starts_with(field)) {
      std::istringstream row(line.substr(std::char_traits<char>::length(field)));
      uint64_t n = 0;
      row >> n;
      return n;
    }
  }
  throw std::runtime_error("diagnostic memory field unavailable");
}
inline uint64_t diagnostic_mem_available() {
  return diagnostic_proc_kib("/proc/meminfo", "MemAvailable:") * 1024;
}
struct QueryCpuRequest {
  struct Attr {
    uint32_t size, policy;
    uint64_t flags;
    int32_t nice;
    uint32_t priority;
    uint64_t runtime, deadline, period;
    uint32_t util_min, util_max;
  };
  Attr before{};
  uint32_t active_min = 0;
  bool changed = false;
  static Attr get() {
    Attr a{};
    a.size = sizeof(a);
    if (::syscall(SYS_sched_getattr, 0, &a, sizeof(a), 0))
      throw std::runtime_error("query CPU request get failed");
    return a;
  }
  explicit QueryCpuRequest(bool enabled) {
    before = get();
    active_min = before.util_min;
    if (enabled) {
      Attr a = before;
      a.flags |= 0x60;
      a.util_min = a.util_max = 1024;
      if (::syscall(SYS_sched_setattr, 0, &a, 0))
        throw std::runtime_error("query CPU request failed");
      changed = true;
      active_min = get().util_min;
      require(active_min == 1024, "query CPU request not applied");
    }
  }
  ~QueryCpuRequest() {
    if (changed) {
      before.flags |= 0x60;
      ::syscall(SYS_sched_setattr, 0, &before, 0);
    }
  }
};
struct QueryHardware {
  struct Count {
    uint64_t value, enabled, running;
  };
  int cycles = -1, reference = -1;
  struct FrequencySample {
    uint64_t begin_ns, end_ns, cycles, reference, completed;
  };
  std::vector<FrequencySample> frequency;
  uint64_t cpu_begin_ns = 0, cpu_end_ns = 0;
  Count last_cycles{}, last_reference{};
  uint64_t mark_ns = 0, completed = 0, expected = 0, sample_mask = 1023;
  bool sampling_started = false;
  static uint64_t now_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
  }
  void configure(uint64_t count, uint64_t every = 1024) {
    require(cycles >= 0 && reference >= 0 && count > 0 && every && !(every & (every - 1)),
            "continuous frequency configuration");
    expected = count;
    sample_mask = every - 1;
    frequency.reserve(count / every + 2);
  }
  static uint64_t thread_cpu_ns() {
    timespec t{};
    require(clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t) == 0, "A thread CPU clock");
    return uint64_t(t.tv_sec) * 1000000000 + t.tv_nsec;
  }
  void continuous_begin() {
    if (expected && !sampling_started) {
      last_cycles = read(cycles);
      last_reference = read(reference);
      mark_ns = now_ns();
      cpu_begin_ns = thread_cpu_ns();
      sampling_started = true;
    }
  }
  void continuous_complete() {
    if (!expected)
      return;
    require(sampling_started && completed < expected, "continuous frequency query count");
    ++completed;
    if ((completed & sample_mask) && completed != expected)
      return;
    auto c = read(cycles), r = read(reference);
    auto end = now_ns();
    require(frequency.size() < frequency.capacity(), "frequency collection capacity");
    frequency.push_back({mark_ns, end, delta(last_cycles, c), delta(last_reference, r), completed});
    last_cycles = c;
    last_reference = r;
    mark_ns = end;
    if (completed == expected)
      cpu_end_ns = thread_cpu_ns();
  }

  static int open(uint64_t config) {
    perf_event_attr a{};
    a.size = sizeof(a);
    a.type = PERF_TYPE_HARDWARE;
    a.config = config;
    a.exclude_kernel = 1;
    a.exclude_hv = 1;
    a.read_format = PERF_FORMAT_TOTAL_TIME_ENABLED | PERF_FORMAT_TOTAL_TIME_RUNNING;
    int fd = int(::syscall(SYS_perf_event_open, &a, 0, -1, -1, 0));
    if (fd < 0)
      throw std::runtime_error("query hardware counter open failed");
    return fd;
  }
  explicit QueryHardware(bool enabled) {
    if (enabled) {
      cycles = open(PERF_COUNT_HW_CPU_CYCLES);
      try {
        reference = open(PERF_COUNT_HW_REF_CPU_CYCLES);
      } catch (...) {
        ::close(cycles);
        cycles = -1;
        throw;
      }
    }
  }
  ~QueryHardware() {
    if (cycles >= 0)
      ::close(cycles);
    if (reference >= 0)
      ::close(reference);
  }
  static Count read(int fd) {
    Count c{};
    if (::read(fd, &c, sizeof(c)) != sizeof(c))
      throw std::runtime_error("query hardware counter read failed");
    return c;
  }
  static uint64_t delta(Count a, Count b) {
    require(b.running > a.running && b.enabled >= a.enabled && b.value >= a.value,
            "query counter monotonic/multiplex");
    return uint64_t((long double)(b.value - a.value) * (b.enabled - a.enabled) /
                    (b.running - a.running));
  }
};
thread_local QueryHardware *query_hardware = nullptr;

struct CqWorkerPmu {
  static constexpr std::array<uint64_t, 4> events{
      PERF_COUNT_HW_CPU_CYCLES, PERF_COUNT_HW_REF_CPU_CYCLES, PERF_COUNT_HW_INSTRUCTIONS,
      PERF_COUNT_HW_CACHE_MISSES};
  static constexpr std::array<const char *, 4> names{"cycles", "ref_cycles", "instructions",
                                                     "cache_misses"};
  std::array<int, 4> fd{-1, -1, -1, -1};
  std::array<int, 4> errors{};
  std::array<QueryHardware::Count, 4> before{};
  uint64_t cpu_before = 0;

  void prepare() {
    for (size_t i = 0; i < events.size(); ++i) {
      perf_event_attr attr{};
      attr.size = sizeof(attr);
      attr.type = PERF_TYPE_HARDWARE;
      attr.config = events[i];
      attr.exclude_kernel = 1;
      attr.exclude_hv = 1;
      attr.read_format = PERF_FORMAT_TOTAL_TIME_ENABLED | PERF_FORMAT_TOTAL_TIME_RUNNING;
      fd[i] = int(::syscall(SYS_perf_event_open, &attr, 0, -1, -1, PERF_FLAG_FD_CLOEXEC));
      if (fd[i] < 0)
        errors[i] = errno;
    }
  }
  void begin() {
    for (size_t i = 0; i < fd.size(); ++i)
      if (fd[i] >= 0 && ::read(fd[i], &before[i], sizeof(before[i])) != sizeof(before[i]))
        errors[i] = EIO;
    cpu_before = QueryHardware::thread_cpu_ns();
  }
  uint64_t finish(std::array<uint64_t, 4> &values, std::array<uint64_t, 4> &running_ppm) {
    const auto elapsed = QueryHardware::thread_cpu_ns() - cpu_before;
    for (size_t i = 0; i < fd.size(); ++i) {
      if (errors[i])
        continue;
      QueryHardware::Count after{};
      if (::read(fd[i], &after, sizeof(after)) != sizeof(after) ||
          after.enabled <= before[i].enabled || after.running <= before[i].running ||
          after.value < before[i].value) {
        errors[i] = EIO;
        continue;
      }
      values[i] = QueryHardware::delta(before[i], after);
      running_ppm[i] =
          1000000 * (after.running - before[i].running) / (after.enabled - before[i].enabled);
    }
    return elapsed;
  }
  ~CqWorkerPmu() {
    for (auto f : fd)
      if (f >= 0)
        ::close(f);
  }
};

struct DpuHotScanLearning {
  static constexpr uint64_t period = 8192;
  static constexpr uint64_t stride = period / DpaHotScanSamplesPerSource;
  static constexpr uint64_t second_start = 196608;
  struct Source {
    std::array<std::array<uint64_t, DpaHotScanSamplesPerSource>, DpaHotScanRounds> samples{};
    std::atomic<unsigned> ready{0};
  };
  std::array<Source, 16> sources;
  std::array<index_bench::tree_group::DpuHotScanTable, DpaHotScanRounds> tables;
  std::atomic<const index_bench::tree_group::DpuHotScanTable *> latest{nullptr};
  std::array<uint64_t, DpaHotScanRounds> installed_after{};
  r_addr scratch{};
  unsigned active = 0, reported = 0, built = 0;
  uint64_t sample_bytes = 0, raw_bytes = 0, control_requests = 0, control_reply_bytes = 0;

  void observe(unsigned source, uint64_t local, uint64_t key) {
    const unsigned round = local >= second_start;
    const uint64_t offset = round ? local - second_start : local;
    if (offset >= period)
      return;
    auto &state = sources[source];
    if (offset % stride == source % stride)
      state.samples[round][offset / stride] = key;
    if (offset + 1 == period)
      state.ready.store(round + 1, std::memory_order_release);
  }
};

uint64_t online_base_read_bytes(const index_bench::tree_group::IoStats &stats) {
  uint64_t bytes = stats.dpu_base_read_bytes + stats.dpu_base_joint_bytes;
  for (const auto &purpose : stats.by)
    bytes += purpose.read_bytes;
  return bytes;
}

struct DpuBaseLearning {
  static constexpr std::array<const char *, 16> metric_names{"scans",
                                                             "candidates",
                                                             "no_copy",
                                                             "stale_copy",
                                                             "no_saving",
                                                             "reads",
                                                             "scan_hits",
                                                             "extra_matches",
                                                             "extra_selected",
                                                             "ordinary_rebuilds",
                                                             "splits",
                                                             "migrations",
                                                             "ordered_scan_hits",
                                                             "ordered_dpu_reads",
                                                             "ordered_local_hits",
                                                             "ordered_tail_reads"};
  using Metrics = std::array<uint64_t, metric_names.size()>;
  struct Source {
    std::array<index_bench::tree_group::DpuBaseSampleBuffer, 2> samples;
    std::atomic<bool> ready{false};
    uint64_t first_active = UINT64_MAX, hits_before_active = 0, read_B_before_active = 0;
    std::array<Metrics, 5> e_boundaries{};
    uint64_t ordered_scan_hits = 0;
    struct RenewalReport {
      index_bench::tree_group::DpuBaseSampleBuffer samples, retired;
      std::atomic<bool> ready{false};
    };
    std::array<RenewalReport, 2> renewal;
    index_bench::tree_group::BaseAccessAudit audit;
    std::atomic<unsigned> base_quiescent{0};
    std::atomic<uint32_t> delta_quiescent{0};
    std::array<index_bench::tree_group::DpuBaseSampleBuffer, 2> delta_successors;
    std::array<uint32_t, 2> successor_revisions{};
  };
  struct Replica {
    std::shared_ptr<const index_bench::tree_group::DpuBaseView> first_view;
    std::shared_ptr<const index_bench::tree_group::DpuBaseView> view;
    std::atomic<const index_bench::tree_group::DpuBaseView *> latest{nullptr};
    r_addr scratch{};
    bool reported = false;
    bool first_installed = false;
    bool installed = false;
    std::shared_ptr<const index_bench::tree_group::DpuBaseView> renewal_view;
    std::shared_ptr<const index_bench::tree_group::DpuBaseView> retired_view;
    std::vector<std::shared_ptr<const index_bench::tree_group::DpuBaseView>> superseded;
    std::atomic<const index_bench::tree_group::DpuBaseView *> renewed{nullptr};
  };
  std::array<Source, DpaBaseHotMaxSources> sources;
  std::array<Replica, 2> replicas;
  std::vector<index_bench::tree_group::DpuOrderedDeltaView> ordered_delta;
  std::vector<uint8_t> ordered_delta_ds;
  std::vector<uint8_t> refreshed_ordered_delta_ds;
  std::vector<uint8_t> rank_credit;
  std::atomic<const std::vector<uint8_t> *> latest_rank_credit{nullptr};
  bool use_rank_credit = false;
  uint64_t rank_credit_read_B = 0;
  std::vector<index_bench::tree_group::DpuOrderedDeltaView> refreshed_ordered_delta;
  std::atomic<bool> delta_refresh_installed{false};
  bool delta_refresh = false, delta_rolling = false, delta_shared_bodies = false,
       admit_delta_successors = false;
  bool delta_catalog_patch = false;
  std::atomic<uint32_t> delta_revision{1};
  uint32_t delta_acknowledged = 1;
  std::unique_ptr<index_bench::tree_group::DpuDeltaBodyCache> delta_reuse;
  std::atomic<const std::vector<index_bench::tree_group::DpuOrderedDeltaView> *>
      latest_ordered_delta{nullptr};
  std::atomic<bool> any_view{false}, ready{false};
  std::atomic<unsigned> renewal_installed{0}, retire_installed{0};
  bool renew = false, renewal_reported = false, full_heat = false, refill_misses = false,
       early_batch = false;
  bool recycle = false, recycle_acked = false, prioritize_cow = false;
  unsigned renewal_batches = 1;
  uint64_t heat_operations = DpuHotScanLearning::period;
  unsigned delta_control_source = 0;
  r_addr delta_scratch{};
  uint64_t delta_control_requests = 0, delta_directory_bytes = 0, delta_directory_reads = 0;
  uint64_t renewal_successors = 0, renewal_samples = 0, renewal_directory_bytes = 0;
  uint64_t installed_after = 0, sample_bytes = 0, dropped = 0, control_requests = 0,
           directory_bytes = 0, directory_reads = 0, report_ack_ns = 0;
};

// Test-only global acknowledged counter. All words live in the existing
// reserved MN0 control area, outside index arenas. A bit is set only after put
// completes. Prefix CAS publishes the contiguous acknowledged range.
struct EVisibility {
  static constexpr uint64_t base = 6ULL << 20, next = base, prefix = base + 8;
  static constexpr uint64_t bits = base + 16, bitmap_bytes = 1ULL << 20;
  static constexpr uint64_t capacity = bitmap_bytes * 8;
  using Words = dmindex::runtime::compact::NativeWords;
  static_assert(base >= dmindex::runtime::compact::Control::kOffset +
                            dmindex::runtime::compact::Control::kBytes);
  static_assert(bits + bitmap_bytes < 8ULL << 20);
  struct alignas(64) Counters {
    uint64_t prefix_reads = 0, reserve_reads = 0, reserve_cas = 0, ack_reads = 0, ack_cas = 0;
  };

  static task<uint64_t> reserve(Words &io, Counters &stats) {
    for (;;) {
      ++stats.reserve_reads;
      auto n = co_await io.load(next);
      require(n < capacity, "E acknowledgement capacity");
      ++stats.reserve_cas;
      if (co_await io.cas(next, n, n + 1))
        co_return n;
    }
  }
  static task<> acknowledge(Words &io, uint64_t id, Counters &stats) {
    const auto addr = bits + 8 * (id / 64), mask = uint64_t(1) << (id % 64);
    for (;;) {
      ++stats.ack_reads;
      auto word = co_await io.load(addr);
      require(!(word & mask), "duplicate E acknowledgement");
      ++stats.ack_cas;
      if (co_await io.cas(addr, word, word | mask))
        break;
    }
    for (;;) {
      ++stats.ack_reads;
      auto p = co_await io.load(prefix);
      if (p == capacity)
        co_return;
      ++stats.ack_reads;
      auto word = co_await io.load(bits + 8 * (p / 64));
      auto count = std::countr_one(word >> (p % 64));
      if (!count)
        co_return;
      ++stats.ack_cas;
      (void)co_await io.cas(prefix, p, p + count);
    }
  }
};
struct EScanSegments {
  uint64_t samples = 0, before_api_ns = 0, api_ns = 0, after_api_ns = 0;
  uint64_t base_control_calls = 0, base_control_ns = 0, delta_control_calls = 0,
           delta_control_ns = 0;
};

struct ScanReadShape {
  uint64_t sequence = 0, api_ns = 0, meta_hits = 0, meta_misses = 0;
  std::array<uint32_t, 5> reads{}, bytes{};
};

struct Driver {
  Config cfg;
  bool observe_cq_resumes = false;
  std::vector<std::vector<ScanReadShape>> scan_read_shapes;
  std::vector<Record> rows;
  std::vector<size_t> load_order;
  std::vector<Query> queries;
  std::atomic_bool aborted{false};
  std::atomic_bool first_failure_reported{false};
  std::unique_ptr<tt::TracePhase> load_input, get_input, scan_input;
  std::vector<uint64_t> e_inserts, e_scans;
  std::vector<EScanSegments> e_scan_segments;
  uint64_t e_final_records = 0;
  bool e_point_replay = false;
  std::vector<uint64_t> e_gets, e_updates;
  bool dataintegrity_value = false;
  bool e_fixed_keys = false;
  uint64_t e_trace_insert_count = 0;
  std::vector<EVisibility::Counters> e_coordination;
  std::vector<std::pair<std::string, uint64_t>> e_oracle;
  Index *index = nullptr;
  std::unique_ptr<index_bench::tree_group::SharedBaseBodyCache> shared_base_body_cache;
  std::unique_ptr<index_bench::tree_group::WideBaseBodyCache> wide_base_body_cache;
  std::vector<std::unique_ptr<NativeIo>> ios;
  std::vector<r_addr> load_extra_write_scratch;
  std::vector<std::unique_ptr<Client>> clients;
  bool ds_shadow_diagnostics = []() {
    auto *p = std::getenv("DMINDEX_DS_SHADOW_DIAGNOSTICS");
    require(!p || std::string_view(p) == "0" || std::string_view(p) == "1",
            "DS shadow diagnostics flag");
    return p && std::string_view(p) == "1";
  }();
  std::optional<dmindex::runtime::compact::Control> control;
  std::vector<std::unique_ptr<dmindex::runtime::compact::NativeWords>> words;
  std::vector<std::chrono::steady_clock::time_point> source_begin, source_end;
  uint32_t control_phase = 0;
  std::unique_ptr<DpuHotScanLearning> dpu_hot_learning;
  std::unique_ptr<DpuBaseLearning> dpu_base_learning;
  uint64_t dpu_window_sequence = 0;
  bool ordered_delta_active = false;
  std::vector<index_bench::art_ra::OrderedDeltaView> ordered_delta_views;
  std::vector<index_bench::tree_group::DpuDeltaResident> dpa_delta_resident;
  std::vector<index_bench::tree_group::DpuOrderedDeltaView> dpu_ordered_delta_views;
  std::vector<index_bench::art_ra::DeltaPrefixProbe> delta_prefix_probes;
  using DiagnosticPlan = range_node::EntryClient::DiagnosticPlan;
  struct DiagnosticSource {
    std::unique_ptr<range_node::EntryClient> client;
    std::vector<DiagnosticPlan> plans;
    std::vector<std::vector<Record>> hit_results, miss_results;
    std::unique_ptr<DirectMetaCache> fixture;
    uint64_t calls = 0, hits = 0, empty_skips = 0, returned = 0, verified = 0;
    uint64_t first_query_begin = 0, first_query_done = 0, first_result_stored = 0,
             last_query_done = 0, loop_body_end = 0, thread_cpu_ns = 0, worker_tid = 0,
             hw_cycles = 0, hw_reference = 0;
    struct Slow {
      uint64_t sequence, begin_ns, query_done_ns, store_done_ns, meta_reads, base_reads;
      range_node::EntryClient::DiagnosticTiming stage;
    };
    std::vector<Slow> slow;
    uint64_t slow_count = 0;
    range_node::EntryClient::DiagnosticTiming stage_totals;
    uint64_t query_ns = 0, store_ns = 0;
  };
  std::vector<DiagnosticSource> diagnostic;
  std::unique_ptr<DirectMetaCache> diagnostic_limited_cache;
  std::string diagnostic_action;
  std::string diagnostic_guard_variant;
  bool diagnostic_same_impl = false;
  std::unique_ptr<index_bench::diagnostic::PersistentRunWorkers> query_workers;
  bool full_scan_observe = false;
  uint64_t cpu_frequency_sample_ops = 1024;
  bool detailed_control = false, detailed_window_metrics = false;
  struct CalibrationProbe {
    uint64_t api_ns = 0, samples = 0, main_calls = 0, main_samples = 0;
  };
  std::array<CalibrationProbe, 3> detailed_calibration{};
  int full_scan_window = -1;
  bool diagnostic_continuous = false;
  int continuous_window = -1;
  std::string continuous_scheme;
  uint64_t continuous_capacity = 0;
  unsigned continuous_repeat = 0;
  struct ContinuousCheck {
    double seconds = 0, max_low_fraction = 0, min_median_ratio = 0;
  };
  ContinuousCheck continuous_check;

  uint64_t diagnostic_slow_ns = 0;
  bool diagnostic_independent_results = false, diagnostic_cpu_boost = false;
  bool full_meta_mode = false;
  bool codec_full_control = false;
  std::optional<index_bench::compact_codec::Kind> codec_preload_canary_arm;
  uint64_t codec_canary_digest = 0;
  bool sample_phase = false;
  std::vector<uint64_t> sample_offsets, wall_clock_floor;
  std::vector<std::vector<dmindex::replay::OperationLatencySample>> operation_samples;
  std::vector<std::array<CompactClassTotals, 4>> compact_classes;
  std::vector<std::vector<CompactQueryObservation>> compact_sample_observations;
  bool synthetic_global_absent = false;
};

struct ScanCorpusImage {
  std::vector<uint8_t> bytes;
  uint64_t raw_bytes;
};

task<ScanCorpusImage> capture_dpu_scan_corpus(Driver &d, const std::vector<uint64_t> &logical_keys,
                                              uint64_t epoch, bool encode_on_cn) {
  namespace ra = index_bench::art_ra;
  namespace wire = index_bench::tree_group::dpu_delta;
  const bool synthetic = d.cfg.trace_mode == "synthetic";
  auto &io = *d.ios[0];
  ra::Reader reader(io, d.index->root(), d.index->ra_layout(), d.index->ra_cache.get(), nullptr);
  using Encode = int (*)(const char *, char *, int, int);
  void *library = encode_on_cn ? dlopen("liblz4.so.1", RTLD_NOW | RTLD_LOCAL) : nullptr;
  require(!encode_on_cn || library, "DPU Scan corpus LZ4 runtime");
  const std::unique_ptr<void, decltype(&dlclose)> lz4(library, &dlclose);
  const auto encode =
      library ? reinterpret_cast<Encode>(dlsym(lz4.get(), "LZ4_compress_default")) : nullptr;
  require(!encode_on_cn || encode, "DPU Scan corpus LZ4 entry");

  DpaScanCorpusHeader corpus{};
  corpus.epoch = epoch;
  corpus.count = logical_keys.size();
  require(corpus.count && corpus.count <= DpaScanCorpusMaxFrames, "Scan corpus frame count");
  std::vector<uint8_t> image(dpa_scan_corpus_directory_bytes(corpus.count));
  const auto capacity =
      corpus.count > DpaScanCorpusFrames ? DpaScanCorpusMaxCapacity : DpaScanCorpusCapacity;
  std::vector<uint8_t> plain;
  std::vector<uint8_t> compressed(wire::MaxScanReply);
  index_test::TraceScratch scratch;
  uint64_t raw_bytes = 0;
  for (uint32_t i = 0; i < corpus.count; ++i) {
    const auto logical = logical_keys[i];
    auto rows = co_await reader.scan(synthetic ? d.rows.at(logical).key : tt::key27(logical),
                                     DpaScanCorpusLength);
    if (synthetic) {
      const auto count = std::min<uint64_t>(DpaScanCorpusLength, d.cfg.records - logical);
      require(rows.size() == count && std::equal(rows.begin(), rows.end(), d.rows.begin() + logical,
                                                 [](const auto &a, const auto &b) {
                                                   return a.key == b.key && a.value == b.value;
                                                 }),
              "synthetic DPU Scan corpus row verification");
    } else {
      tt::verify_scan(rows, logical, d.cfg.records, DpaScanCorpusLength, scratch);
    }
    require(!rows.empty(), "DPU Scan corpus empty frame");
    plain.clear();
    for (const auto &row : rows) {
      require(row.key.size() <= UINT16_MAX && row.value.size() <= UINT16_MAX,
              "DPU Scan corpus record sizes");
      const uint16_t sizes[] = {static_cast<uint16_t>(row.key.size()),
                                static_cast<uint16_t>(row.value.size())};
      const auto *size_bytes = reinterpret_cast<const uint8_t *>(sizes);
      plain.insert(plain.end(), size_bytes, size_bytes + sizeof(sizes));
      plain.insert(plain.end(), row.key.begin(), row.key.end());
      plain.insert(plain.end(), row.value.begin(), row.value.end());
    }
    require(plain.size() <= wire::MaxScanReply - sizeof(wire::Response),
            "DPU Scan corpus frame size");
    const uint32_t original = plain.size();
    int zipped = 0;
    if (encode) {
      zipped = encode(reinterpret_cast<const char *>(plain.data()),
                      reinterpret_cast<char *>(compressed.data()), original, compressed.size());
      require(zipped > 0 && uint32_t(zipped) + sizeof(original) < original,
              "DPU Scan corpus LZ4 result");
    }
    wire::Response response;
    response.sequence = i + 1;
    response.magic = encode ? wire::CompressedReplyMagic : wire::ReplyMagic;
    response.count = rows.size();
    response.bytes = sizeof(response) + (encode ? sizeof(original) + zipped : original);
    require(image.size() + response.bytes <= capacity, "Scan corpus image capacity");
    const DpaScanCorpusFrame descriptor{static_cast<uint32_t>(image.size()), response.bytes};
    std::memcpy(image.data() + sizeof(corpus) + i * sizeof(descriptor), &descriptor,
                sizeof(descriptor));
    const auto *frame_header = reinterpret_cast<const uint8_t *>(&response);
    const auto *size_header = reinterpret_cast<const uint8_t *>(&original);
    image.insert(image.end(), frame_header, frame_header + sizeof(response));
    if (encode) {
      image.insert(image.end(), size_header, size_header + sizeof(original));
      image.insert(image.end(), compressed.begin(), compressed.begin() + zipped);
    } else {
      image.insert(image.end(), plain.begin(), plain.end());
    }
    raw_bytes += sizeof(response) + original;
  }
  corpus.bytes = image.size();
  std::memcpy(image.data(), &corpus, sizeof(corpus));
  co_return ScanCorpusImage{std::move(image), raw_bytes};
}

task<> write_scan_corpus_mn(NativeIo &io, r_addr address, const void *data, uint32_t length) {
  const auto *bytes = static_cast<const uint8_t *>(data);
  for (uint32_t offset = 0; offset < length;) {
    const auto count = std::min(4096u, length - offset);
    co_await io.write(address + offset, bytes + offset, count, Purpose::Publication);
    offset += count;
  }
}

void emit_scan_block_ranges(Driver &d, index_bench::bltree::BlTreeRdmaCluster &cluster) {
  if (d.cfg.cn_id != 0 || d.cfg.trace_mode == "synthetic")
    return;
  const auto &dictionary = index_bench::tree_group::unified_trace_test::input_dictionary;
  require(dictionary && dictionary->size() == d.cfg.records,
          "Scan block snapshot ordered dictionary");
  const auto ranges =
      cluster.rdma_context(0, 0)->client()->run(index_bench::art_ra::quiescent_extent_ranges(
          *d.ios[0], d.index->root(), d.index->ra_layout()));
  const auto lower_rank = [&](std::string_view key) {
    uint64_t lo = 0, hi = d.cfg.records;
    while (lo < hi) {
      const auto mid = lo + (hi - lo) / 2;
      if (dictionary->key(mid) < key)
        lo = mid + 1;
      else
        hi = mid;
    }
    return lo;
  };
  std::vector<std::pair<uint64_t, uint64_t>> ranks;
  for (const auto &range : ranges) {
    const auto lo = lower_rank(range.lower);
    const auto hi = range.upper ? lower_rank(*range.upper) : d.cfg.records;
    require(hi >= lo && hi - lo == range.records, "Scan block snapshot live Extent rank span");
    if (hi != lo)
      ranks.emplace_back(lo, hi);
  }
  std::sort(ranks.begin(), ranks.end());
  uint64_t covered = 0;
  for (auto [lo, hi] : ranks) {
    require(lo == covered, "Scan block snapshot Extent coverage");
    covered = hi;
  }
  require(covered == d.cfg.records, "Scan block snapshot total record coverage");
  std::cout << "art_ra_scan_block_snapshot extents=" << ranks.size() << " records=" << covered
            << '\n';
  for (auto [lo, hi] : ranks)
    std::cout << "art_ra_scan_block_extent lo=" << lo << " hi=" << hi << '\n';
}

using BaseViewWireHeader = DpaBaseViewWireHeader;
uint64_t base_view_rank(Driver &d, std::string_view key) {
  if (d.cfg.trace_mode == "synthetic")
    return std::lower_bound(
               d.rows.begin(), d.rows.end(), key,
               [](const auto &row, std::string_view wanted) { return row.key < wanted; }) -
           d.rows.begin();
  const auto &dictionary = index_bench::tree_group::unified_trace_test::input_dictionary;
  require(dictionary && dictionary->size() == d.cfg.records, "Base view needs ordered dictionary");
  uint64_t lo = 0, hi = d.cfg.records;
  while (lo < hi) {
    const auto mid = lo + (hi - lo) / 2;
    if (dictionary->key(mid) < key)
      lo = mid + 1;
    else
      hi = mid;
  }
  return lo;
}

task<std::shared_ptr<index_bench::tree_group::DpuBaseView>>
read_dpu_base_view(NativeIo &io, uint64_t epoch, uint32_t count, unsigned mn,
                   uint32_t image_offset = 0) {
  namespace tg = index_bench::tree_group;
  auto view = std::make_shared<tg::DpuBaseView>();
  view->epoch = epoch;
  view->frames = co_await io.read_dpu_scan_directory(count, epoch, true, mn, image_offset);
  const auto first = view->frames[0];
  auto dir = co_await io.read_dpu_scan_blob(first.offset, first.bytes, mn);
  require(dir.size() >= sizeof(BaseViewWireHeader), "Base view directory header");
  BaseViewWireHeader header;
  std::memcpy(&header, dir.data(), sizeof(header));
  const bool hot_span = (header.frames & DPA_BASE_VIEW_HOT_SPAN) != 0;
  view->packed_delta = (header.frames & DPA_BASE_VIEW_PACKED_DELTA) != 0;
  require(view->packed_delta == (std::getenv("DMINDEX_ART_RA_DPU_RANK_PACKED_DELTA") != nullptr) &&
              (!view->packed_delta || !hot_span),
          "DPU paired directory format");
  const auto frame_directory = sizeof(header) +
                               uint64_t(header.extents) * sizeof(tg::DpuBaseExtent) +
                               uint64_t(count) * sizeof(uint32_t);
  const auto fixed_directory =
      frame_directory + (hot_span ? uint64_t(header.extents) * sizeof(uint32_t) : 0);
  view->lz4 = (header.frames & DPA_BASE_VIEW_LZ4) != 0;
  require(view->lz4 == (std::getenv("DMINDEX_ART_RA_DPU_LZ4_BASE") != nullptr) &&
              hot_span == (std::getenv("DMINDEX_ART_RA_DPU_BASE_HOT_SPAN") != nullptr) &&
              (!hot_span || view->lz4),
          "DPU Base view frame format");
  require(header.epoch == epoch &&
              (header.frames & ~(DPA_BASE_VIEW_LZ4 | DPA_BASE_VIEW_HOT_SPAN |
                                 DPA_BASE_VIEW_PACKED_DELTA)) == count &&
              header.extents > 0 && uint64_t(header.extents) + 1 <= count &&
              (view->lz4 ? dir.size() == fixed_directory
                         : uint64_t(header.extents) + 1 == count && dir.size() > fixed_directory),
          "Base view directory closure");
  view->extents.resize(header.extents);
  view->raw_ends.resize(count);
  std::memcpy(view->extents.data(), dir.data() + sizeof(header),
              view->extents.size() * sizeof(view->extents[0]));
  std::memcpy(view->raw_ends.data(),
              dir.data() + sizeof(header) + view->extents.size() * sizeof(view->extents[0]),
              count * sizeof(uint32_t));
  if (hot_span) {
    view->raw_begins.resize(header.extents);
    std::memcpy(view->raw_begins.data(), dir.data() + frame_directory,
                view->raw_begins.size() * sizeof(uint32_t));
  }
  namespace rank = index_bench::base_rank_record;
  size_t offset = fixed_directory;
  if (!view->lz4) {
    view->context_offsets.reserve(header.extents + 1);
    view->contexts.reserve(dir.size() - fixed_directory);
    view->context_offsets.push_back(0);
  }
  if (!view->lz4)
    for (const auto &extent : view->extents) {
      const auto start = offset;
      require(extent.first_frame > 0 && extent.first_frame < count && extent.frame_count == 1,
              "Base view rank header");
      const auto &frame = view->frames[extent.first_frame];
      require(frame.bytes > sizeof(DpaBaseFrameHeader), "Base view rank payload");
      const std::string_view available(reinterpret_cast<const char *>(dir.data() + start),
                                       dir.size() - start);
      size_t consumed = 0;
      const auto positions =
          rank::parse_prefix(available, frame.bytes - sizeof(DpaBaseFrameHeader), consumed);
      require(positions && positions->prefix.size() < extent.base_bytes &&
                  rank::validate(*positions),
              "Base view rank positions");
      offset += consumed;
      view->contexts.append(available.substr(0, consumed));
      view->context_offsets.push_back(view->contexts.size());
    }
  require(offset == dir.size(), "Base view context closure");
  require(std::is_sorted(view->extents.begin(), view->extents.end(),
                         [](const auto &a, const auto &b) { return a.address < b.address; }),
          "Base view address order");
  require(view->raw_ends[0] == 0, "Base view directory sentinel");
  uint64_t previous = 0;
  std::vector<bool> owned(count, false);
  owned[0] = true;
  for (const auto &e : view->extents) {
    require(e.address > previous && e.first_frame && e.frame_count && e.first_frame < count &&
                e.frame_count <= count - e.first_frame,
            "Base view extent descriptor");
    previous = e.address;
    uint32_t raw = hot_span ? view->raw_begins[&e - view->extents.data()] : 0;
    uint32_t prefix = 0;
    for (uint32_t f = e.first_frame; f < e.first_frame + e.frame_count; ++f) {
      const auto word = view->raw_ends[f];
      const auto raw_end = view->packed_delta ? dpa_base_raw_end(word) : word;
      const auto delta_end = view->packed_delta ? dpa_packed_delta_end(word) : 0;
      require(!owned[f] && raw_end > raw && delta_end >= prefix && delta_end <= 4096 &&
                  view->frames[f].bytes > delta_end - prefix,
              "Base view frame ordinal and prefix");
      owned[f] = true;
      raw = raw_end;
      prefix = delta_end;
    }
    require(hot_span ? raw <= e.base_bytes : raw == e.base_bytes, "Base view source coverage");
  }
  require(std::all_of(owned.begin(), owned.end(), [](bool x) { return x; }),
          "Base view frame ownership");
  co_return view;
}

task<> verify_dpu_base_view_updates(Driver &d) {
  namespace ra = index_bench::art_ra;
  auto &io = *d.ios[0];
  auto &client = *d.clients[0];
  const auto layout = d.index->ra_layout();
  auto ranges = co_await ra::quiescent_extent_ranges(io, d.index->root(), layout);
  size_t rank = d.rows.size(), length = 0;
  ra::QuiescentExtentRange before{};
  const auto verify = [&](size_t start, size_t count, const std::vector<Record> &rows) {
    require(rows.size() == count && start + rows.size() <= d.rows.size(),
            "Base view gate Scan count");
    for (size_t i = 0; i < rows.size(); ++i)
      require(rows[i].key == d.rows[start + i].key && rows[i].value == d.rows[start + i].value,
              "Base view gate exact Scan");
  };
  for (const auto &r : ranges) {
    if (r.base_bytes < 4096 || ra::Control::Packed::tail(r.control) + 256 >= layout.delta_capacity)
      continue;
    const auto lo = base_view_rank(d, r.lower),
               hi = r.upper ? base_view_rank(d, *r.upper) : d.rows.size();
    if (hi <= lo + 1)
      continue;
    const auto count = std::min<uint64_t>(200, hi - lo - 1);
    const auto n = io.stats.dpu_base_reads;
    const auto used = client.ra_coverage.ordered_delta_stats[0].used;
    const auto ordered_saved = io.stats.dpu_ordered_delta_saved_bytes;
    auto rows = co_await client.scan(d.rows[lo + 1].key, count, ScanMode::CountPlanned);
    verify(lo + 1, count, rows);
    if (io.stats.dpu_base_reads == n + 1 &&
        (!d.ordered_delta_active || client.ra_coverage.ordered_delta_stats[0].used > used) &&
        (!io.dpu_ordered_delta || io.stats.dpu_ordered_delta_saved_bytes > ordered_saved)) {
      rank = lo + 1;
      length = count;
      before = r;
      break;
    }
  }
  require(rank < d.rows.size(), "Base view gate selected no covered query");
  const std::string key = d.rows[rank].key, original = d.rows[rank].value;
  if (io.dpu_overlap_control) {
    d.index->clear_cache_after_join();
    d.index->ra_cache->configure_ds_prefix_cache(true, io.dpu_overlap_cached_control);
    verify(rank, length, co_await client.scan(key, length, ScanMode::CountPlanned));
    const auto matches = io.stats.dpu_control_matches;
    verify(rank, length, co_await client.scan(key, length, ScanMode::CountPlanned));
    require(io.stats.dpu_control_matches > matches,
            "Control overlap did not verify a cached snapshot");
    if (io.dpu_overlap_cached_control) {
      const auto *replicas = io.dpu_ordered_delta_views;
      const auto *learned = io.dpu_learned_ordered_delta;
      io.dpu_ordered_delta_views = nullptr;
      io.dpu_learned_ordered_delta = nullptr;
      const auto cached_matches = io.stats.dpu_control_meta_matches;
      verify(rank, length, co_await client.scan(key, length, ScanMode::CountPlanned));
      require(io.stats.dpu_control_meta_matches > cached_matches,
              "Cached Control must overlap without a replica");
      io.dpu_ordered_delta_views = replicas;
      io.dpu_learned_ordered_delta = learned;
    }
  }
  const auto current = [&]() -> task<ra::QuiescentExtentRange> {
    auto live = co_await ra::quiescent_extent_ranges(io, d.index->root(), layout);
    for (auto &r : live)
      if (r.lower <= key && (!r.upper || key < *r.upper))
        co_return std::move(r);
    throw std::runtime_error("Base view gate lost updated key");
  };
  const auto put = [&](unsigned version) -> task<> {
    auto next = original;
    next[0] ^= static_cast<char>(version);
    co_await client.put(key, next);
    d.rows[rank].value = next;
  };
  co_await put(1);
  auto append = co_await current();
  require(append.address == before.address &&
              ra::Control::Legacy::generation(append.control) ==
                  ra::Control::Legacy::generation(before.control) &&
              ra::Control::Packed::tail(append.control) > ra::Control::Packed::tail(before.control),
          "Base view gate changed value must append in the same generation");
  if (io.dpu_overlap_control) {
    const auto growth = io.stats.dpu_control_grown;
    verify(rank, length, co_await client.scan(key, length, ScanMode::CountPlanned));
    require(io.stats.dpu_control_grown > growth,
            "Control overlap did not reject the old Delta cut");
    std::cout << "art_ra_dpu_control_gate matched=1 appended_cut_rejected=1 status=PASS\n";
    if (io.dpu_overlap_cached_control) {
      const auto *replicas = io.dpu_ordered_delta_views;
      const auto *learned = io.dpu_learned_ordered_delta;
      io.dpu_ordered_delta_views = nullptr;
      io.dpu_learned_ordered_delta = nullptr;
      const auto attempted = io.stats.dpu_control_meta_reads;
      const auto matched = io.stats.dpu_control_meta_matches;
      const auto grew = io.stats.dpu_control_grown;
      verify(rank, length, co_await client.scan(key, length, ScanMode::CountPlanned));
      require(io.stats.dpu_control_meta_reads == attempted + 1 &&
                  io.stats.dpu_control_meta_matches == matched &&
                  io.stats.dpu_control_grown == grew + 1,
              "Cached Control must reject a grown cut and return the updated value");
      io.dpu_ordered_delta_views = replicas;
      io.dpu_learned_ordered_delta = learned;
      std::cout << "art_ra_dpu_cached_control_gate stable=1 stale=1 exact_values=1 status=PASS\n";
    }
    d.index->clear_cache_after_join();
    d.index->ra_cache->configure_ds_prefix_cache(false);
  }
  auto hits = io.stats.dpu_base_reads;
  const auto ordered_tail = io.stats.dpu_ordered_delta_tail_reads;
  const auto mn_delta = io.stats.by[size_t(Purpose::Delta)].read_bytes;
  const auto *ds_plan = std::getenv("DMINDEX_ART_RA_DS_PLAN");
  const bool check_mn_tail =
      io.dpu_ordered_delta && ds_plan && std::string_view(ds_plan) == "base-bound-1";
  auto rows = co_await client.scan(key, length, ScanMode::CountPlanned);
  verify(rank, length, rows);
  require(io.stats.dpu_base_reads == hits + 1,
          "Base view gate lost unchanged Base after Delta append");
  if (check_mn_tail)
    require(io.stats.dpu_ordered_delta_tail_reads == ordered_tail &&
                io.stats.by[size_t(Purpose::Delta)].read_bytes > mn_delta,
            "DPU Delta one-span path did not read the updated Delta from MN");
  else if (io.dpu_ordered_delta)
    require(io.stats.dpu_ordered_delta_tail_reads > ordered_tail,
            "DPU ordered Delta did not join the new MN tail");
  auto cow = append;
  for (unsigned n = 2; n <= 200 && cow.address == before.address; ++n) {
    co_await put(n);
    cow = co_await current();
  }
  require(cow.address != before.address && ra::Control::Legacy::generation(cow.control) !=
                                               ra::Control::Legacy::generation(before.control),
          "Base view gate COW did not change live extent generation");
  hits = io.stats.dpu_base_reads;
  const auto matched = client.ra_coverage.ordered_delta_stats[0].matched;
  const auto ordered_reads = io.stats.dpu_ordered_delta_reads;
  rows = co_await client.scan(key, length, ScanMode::CountPlanned);
  verify(rank, length, rows);
  require(io.stats.dpu_base_reads == hits, "Base view gate used old Base after COW");
  if (d.ordered_delta_active) {
    require(client.ra_coverage.ordered_delta_stats[0].matched == matched,
            "combined Base and ordered Delta gate used old Delta after COW");
    std::cout << "art_ra_base_delta_gate shared_scan=1 delta_cow_fallback=1 status=PASS\n";
  }
  if (io.dpu_ordered_delta) {
    require(io.stats.dpu_ordered_delta_reads == ordered_reads,
            "DPU ordered Delta used an old generation");
    std::cout << "art_ra_dpu_ordered_delta_gate stable=1 appended_tail=" << !check_mn_tail
              << " mn_tail_fallback=" << check_mn_tail << " cow_fallback=1 status=PASS\n";
  }
  std::cout << "art_ra_dpu_base_updates status=PASS delta_value_changed=1 same_generation_hit=1 "
               "cow_fallback=1 L="
            << length << '\n';
  if (const char *enabled = std::getenv("DMINDEX_ART_RA_DPU_DELTA_UPDATE_PROBE");
      enabled && std::string_view(enabled) == "1" && !io.dpu_ordered_delta) {
    require(io.dpu_scan_credit && io.dpu_delta_min_saving == 0,
            "Delta update probe needs zero byte gate");
    struct DeltaProbeCounts {
      uint64_t hits = 0, misses = 0, rpc = 0;
    };
    auto snapshot = [&] {
      return DeltaProbeCounts{io.stats.dpu_delta[8], io.stats.dpu_delta[9], io.stats.dpu_delta[0]};
    };
    auto diff = [&](DeltaProbeCounts before) {
      auto a = snapshot();
      return DeltaProbeCounts{a.hits - before.hits, a.misses - before.misses, a.rpc - before.rpc};
    };
    auto unchanged = snapshot();
    uint64_t changed = 0, replaced = 0;
    unsigned stable_ranges = 0;
    DeltaProbeCounts after_updates, old_prefix;
    for (const auto &r : ranges) {
      if (stable_ranges >= 16)
        break;
      if (!ra::Control::Packed::tail(r.control))
        continue;
      const auto lo = base_view_rank(d, r.lower),
                 hi = r.upper ? base_view_rank(d, *r.upper) : d.rows.size();
      if (hi <= lo + 4 || (lo <= rank && rank < hi))
        continue;
      ++stable_ranges;
      const auto n = std::min<uint64_t>(100, hi - lo);
      verify(lo, n, co_await client.scan(d.rows[lo].key, n, ScanMode::CountPlanned));
    }
    require(stable_ranges, "Delta update probe found no unmodified snapshot ranges");
    const auto clean = diff(unchanged);
    require(clean.hits > 0 && clean.misses == 0 && clean.hits == clean.rpc,
            "Delta update probe expected untouched ranges to hit");
    for (const auto &r : ranges) {
      if (changed >= 32)
        break;
      const auto tail = ra::Control::Packed::tail(r.control);
      if (!tail || tail + 128 >= layout.delta_capacity)
        continue;
      const auto lo = base_view_rank(d, r.lower),
                 hi = r.upper ? base_view_rank(d, *r.upper) : d.rows.size();
      if (hi <= lo + 4 || (lo <= rank && rank < hi))
        continue;
      auto value = d.rows[lo].value;
      value.front() ^= 0x53;
      co_await client.put(d.rows[lo].key, value);
      d.rows[lo].value = value;
      const auto live = co_await ra::quiescent_extent_ranges(io, d.index->root(), layout);
      const auto it = std::find_if(live.begin(), live.end(), [&](const auto &e) {
        return e.lower <= d.rows[lo].key && (!e.upper || d.rows[lo].key < *e.upper);
      });
      require(it != live.end(), "Delta update probe lost changed key");
      auto before_probe = snapshot();
      const auto n = std::min<uint64_t>(100, hi - lo);
      verify(lo, n, co_await client.scan(d.rows[lo].key, n, ScanMode::CountPlanned));
      const auto ds = diff(before_probe);
      after_updates.hits += ds.hits;
      after_updates.misses += ds.misses;
      after_updates.rpc += ds.rpc;
      ++changed;
      replaced += it->address != r.address;
      auto before_prefix = snapshot();
      const auto prefix_count = std::min<uint64_t>(100, hi - lo - 1);
      verify(lo + 1, prefix_count,
             co_await client.scan(d.rows[lo + 1].key, prefix_count, ScanMode::CountPlanned));
      const auto prefix = diff(before_prefix);
      old_prefix.hits += prefix.hits;
      old_prefix.misses += prefix.misses;
      old_prefix.rpc += prefix.rpc;
    }
    require(old_prefix.hits > 0 && old_prefix.hits + old_prefix.misses == old_prefix.rpc,
            "Delta update probe retained-prefix witness");
    require(changed && after_updates.misses > 0 &&
                after_updates.hits + after_updates.misses == after_updates.rpc,
            "Delta update fallback witness");
    std::cout << "art_ra_dpu_delta_update_probe stable_ranges=" << stable_ranges
              << " stable_hits=" << clean.hits << " changed_ranges=" << changed
              << " replaced=" << replaced << " updated_rpc=" << after_updates.rpc
              << " updated_hits=" << after_updates.hits
              << " updated_misses=" << after_updates.misses
              << " excluded_update_rpc=" << old_prefix.rpc
              << " excluded_update_hits=" << old_prefix.hits
              << " excluded_update_misses=" << old_prefix.misses << " status=PASS\n";
  }
}

void write_base_access_audit(Driver &d, index_bench::bltree::BlTreeRdmaCluster &cluster,
                             const char *path) {
  using namespace index_bench::tree_group;
  namespace ra = index_bench::art_ra;
  const auto &learning = *d.dpu_base_learning;
  struct Image {
    BaseAccessAudit::Visit visit;
    std::vector<std::array<uint16_t, 2>> frames;
  };
  std::vector<Image> images;
  std::unordered_map<uint64_t, size_t> image_index;
  for (size_t i = 0; i < d.ios.size(); ++i)
    for (const auto &visit : learning.sources[i].audit.visits) {
      if (visit.begin == visit.end)
        continue;
      const auto [it, inserted] = image_index.try_emplace(visit.address, images.size());
      if (inserted) {
        images.push_back({visit, {}});
      } else {
        const auto &prior = images[it->second].visit;
        require(prior.generation == visit.generation && prior.meta_bytes == visit.meta_bytes &&
                    prior.base_bytes == visit.base_bytes,
                "Base audit immutable geometry");
      }
    }
  using Encode = int (*)(const char *, char *, int, int);
  const std::unique_ptr<void, decltype(&dlclose)> lz4(dlopen("liblz4.so.1", RTLD_NOW | RTLD_LOCAL),
                                                      &dlclose);
  require(bool(lz4), "Base audit LZ4 runtime");
  const auto encode = reinterpret_cast<Encode>(dlsym(lz4.get(), "LZ4_compress_default"));
  require(encode != nullptr, "Base audit LZ4 entry");
  std::cout << "art_ra_base_access_audit_collect cn=" << d.cfg.cn_id
            << " versions=" << images.size() << std::endl;
  std::vector<std::exception_ptr> failures(d.ios.size());
  std::vector<std::jthread> workers;
  workers.reserve(d.ios.size());
  for (size_t source = 0; source < d.ios.size(); ++source)
    workers.emplace_back([&, source] {
      try {
        auto collect = [&]() -> task<> {
          auto &io = *d.ios[source];
          std::array<uint8_t, 32768> raw;
          std::array<char, 65536> compressed;
          for (size_t i = source; i < images.size(); i += d.ios.size()) {
            auto &[v, frames] = images[i];
            const auto a = address(0, v.address);
            require(v.base_bytes > 0 && v.base_bytes <= raw.size(), "Base audit image bounds");
            uint64_t control = 0;
            std::vector<ReadRequest> reads{
                {a, &control, 8, Purpose::Header},
                {a + v.meta_bytes, raw.data(), v.base_bytes, Purpose::Base}};
            co_await io.read_batch(std::move(reads));
            require(ra::Control::Legacy::generation(control) == v.generation,
                    "Base audit image generation");
            size_t begin = 0, end = 0, n = 0;
            while (end < v.base_bytes) {
              const auto row = ra::read_record(
                  std::span<const uint8_t>(raw).subspan(end, v.base_bytes - end), true);
              require(bool(row), "Base audit image record CRC");
              end += row->bytes;
              ++n;
              if (n % 16 == 0 || end == v.base_bytes) {
                const int bytes = encode(reinterpret_cast<const char *>(raw.data() + begin),
                                         compressed.data(), end - begin, compressed.size());
                require(bytes > 0 && end <= UINT16_MAX &&
                            bytes + sizeof(DpaBaseFrameHeader) <= UINT16_MAX,
                        "Base audit frame encoding");
                frames.push_back({uint16_t(end), uint16_t(bytes + sizeof(DpaBaseFrameHeader))});
                begin = end;
              }
            }
          }
        };
        cluster.rdma_context(source, 0)->client()->run(collect());
      } catch (...) {
        failures[source] = std::current_exception();
      }
    });
  workers.clear();
  for (const auto &error : failures)
    if (error)
      std::rethrow_exception(error);

  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  require(bool(out), "Base access audit output");
  const auto write = [&](const auto &values) {
    out.write(reinterpret_cast<const char *>(values.data()), values.size() * sizeof(values[0]));
  };
  const auto section = [&](const auto &rows) {
    write(std::array<uint64_t, 1>{rows.size()});
    write(rows);
  };
  write(std::array<uint64_t, 7>{0x4152545241424155ULL, d.cfg.run_epoch, d.cfg.cn_id, d.cfg.num_cn,
                                d.ios.size(), d.cfg.get_queries, d.cfg.records});
  uint64_t visits = 0, rebuilds = 0;
  for (size_t i = 0; i < d.ios.size(); ++i) {
    const auto &state = learning.sources[i];
    write(std::array<uint64_t, 2>{d.e_scans[i], d.e_inserts[i]});
    section(state.audit.visits);
    section(state.audit.rebuilds);
    section(state.samples[0].ranges);
    const auto &first = state.renewal[0].samples.ranges;
    const auto &second = state.renewal[1].samples.ranges;
    write(std::array<uint64_t, 1>{first.size() + second.size()});
    write(first);
    write(second);
    visits += state.audit.visits.size();
    rebuilds += state.audit.rebuilds.size();
  }
  const auto &replica = learning.replicas[0];
  require(bool(replica.view), "Base access audit missing initial directory");
  section(replica.view->extents);
  if (replica.renewal_view)
    section(replica.renewal_view->extents);
  else
    write(std::array<uint64_t, 1>{0});
  write(std::array<uint64_t, 1>{images.size()});
  for (const auto &[v, frames] : images) {
    write(std::array<uint64_t, 2>{v.address, (uint64_t(v.generation) << 32) |
                                                 (uint32_t(v.meta_bytes) << 16) | v.base_bytes});
    section(frames);
  }
  out.close();
  require(bool(out), "Base access audit complete output");
  std::cout << "art_ra_base_access_audit cn=" << d.cfg.cn_id << " visits=" << visits
            << " rebuild_links=" << rebuilds << " versions=" << images.size() << " status=PASS"
            << std::endl;
}

task<> submit_dpu_base_report(Driver &d, unsigned mn, unsigned round,
                              std::span<const std::byte> report,
                              uint16_t flags = DpaBaseHotRankReport) {
  auto &learning = *d.dpu_base_learning;
  auto &io = *d.ios[0];
  require(report.size_bytes() <= DpaBaseHotMaxReportBytes, "Online Base report size");
  const auto bytes = uint32_t(report.size_bytes());
  if (bytes)
    co_await io.stage_dpu_scan_data(report.data(), bytes, mn);
  index_bench::tree_group::dpu_delta::Header request;
  request.flags = flags;
  request.extent = learning.replicas[mn].scratch.p_addr;
  request.control = bytes;
  request.generation = round;
  request.delta_offset = d.cfg.cn_id;
  request.count = d.cfg.num_cn;
  request.reserved = d.cfg.run_epoch ? d.cfg.run_epoch : 1;
  const auto started = std::chrono::steady_clock::now();
  co_await io.dpu_scan_control(request, mn);
  learning.report_ack_ns += std::chrono::duration_cast<std::chrono::nanoseconds>(
                                std::chrono::steady_clock::now() - started)
                                .count();
  ++learning.control_requests;
  learning.sample_bytes += bytes;
}

task<> submit_full_base_heat(Driver &d) {
  const auto started = std::chrono::steady_clock::now();
  auto &learning = *d.dpu_base_learning;
  std::vector<DpaBaseHeatSummary> report;
  std::unordered_map<uint64_t, size_t> offset;
  const bool hot_span = std::getenv("DMINDEX_ART_RA_DPU_BASE_HOT_SPAN") != nullptr;
  uint64_t visits = 0;
  for (size_t source = 0; source < d.ios.size(); ++source) {
    const auto &samples = learning.sources[source].samples[0];
    require(!samples.dropped, "Full Base heat loses visits");
    visits += samples.ranges.size();
    for (const auto &range : samples.ranges) {
      const auto bytes = range.end - range.begin;
      require(bytes > 0 && range.meta_bytes <= UINT16_MAX && range.base_bytes <= UINT16_MAX &&
                  range.end <= range.base_bytes,
              "Full Base heat interval bounds");
      if (hot_span) {
        report.push_back({range.address, range.control, bytes, 1, uint16_t(range.meta_bytes),
                          uint16_t(range.base_bytes), uint16_t(range.begin), uint16_t(range.end)});
        continue;
      }
      const auto [it, added] = offset.try_emplace(range.address, report.size());
      if (added) {
        report.push_back({range.address, range.control, bytes, 1, uint16_t(range.meta_bytes),
                          uint16_t(range.base_bytes), uint16_t(range.begin), uint16_t(range.end)});
        continue;
      }
      auto &summary = report[it->second];
      require(summary.meta_bytes == range.meta_bytes && summary.base_bytes == range.base_bytes &&
                  (summary.control & index_bench::art_ra::bi_delta::identity_mask()) ==
                      (range.control & index_bench::art_ra::bi_delta::identity_mask()) &&
                  summary.requested_bytes <= UINT32_MAX - bytes,
              "Full Base heat extent identity or byte count");
      summary.control = std::max(summary.control, range.control);
      summary.requested_bytes += bytes;
      ++summary.visits;
      // Keep a real read interval for the builder's compression check.
      if (bytes > uint32_t(summary.end - summary.begin)) {
        summary.begin = uint16_t(range.begin);
        summary.end = uint16_t(range.end);
      }
    }
  }
  if (hot_span) {
    std::ranges::sort(report, [](const auto &a, const auto &b) {
      return std::tie(a.address, a.begin, a.end) < std::tie(b.address, b.begin, b.end);
    });
    const auto fold = [&](bool by_extent) {
      size_t kept = 0;
      for (const auto source : report) {
        if (kept && report[kept - 1].address == source.address &&
            (by_extent ||
             (report[kept - 1].begin == source.begin && report[kept - 1].end == source.end))) {
          auto &summary = report[kept - 1];
          require(summary.meta_bytes == source.meta_bytes &&
                      summary.base_bytes == source.base_bytes &&
                      (summary.control & index_bench::art_ra::bi_delta::identity_mask()) ==
                          (source.control & index_bench::art_ra::bi_delta::identity_mask()) &&
                      summary.requested_bytes <= UINT32_MAX - source.requested_bytes,
                  "Full Base heat interval identity");
          summary.control = std::max(summary.control, source.control);
          summary.requested_bytes += source.requested_bytes;
          summary.visits += source.visits;
          if (by_extent && source.end - source.begin > summary.end - summary.begin) {
            summary.begin = source.begin;
            summary.end = source.end;
          }
        } else {
          report[kept++] = source;
        }
      }
      report.resize(kept);
    };
    fold(false);
    if (report.size() * sizeof(report[0]) > DpaBaseHotMaxReportBytes)
      fold(true);
  }
  // Keep the original training window and prefer the most frequently visited
  // extents when read-only or wide-value replay exceeds the fixed report capacity.
  constexpr size_t max_heat_entries = DpaBaseHotMaxReportBytes / sizeof(DpaBaseHeatSummary);
  if ((d.cfg.records == 25'000'000 || d.cfg.records == 100'000'000) && d.cfg.coros == 4 &&
      d.e_fixed_keys &&
      ((!d.e_trace_insert_count && std::getenv("DMINDEX_ART_RA_PREBOUND_E_SOURCE_COUNTS")) ||
       index_bench::art_ra::bi_delta::wide_slots()) &&
      report.size() > max_heat_entries) {
    const auto by_interval = [](const auto &a, const auto &b) {
      return std::tie(a.address, a.begin, a.end) < std::tie(b.address, b.begin, b.end);
    };
    const auto more_frequent = [&](const auto &a, const auto &b) {
      if (a.visits != b.visits)
        return a.visits > b.visits;
      if (a.requested_bytes != b.requested_bytes)
        return a.requested_bytes > b.requested_bytes;
      return by_interval(a, b);
    };
    const auto dropped = report.size() - max_heat_entries;
    std::nth_element(report.begin(), report.begin() + max_heat_entries, report.end(),
                     more_frequent);
    report.resize(max_heat_entries);
    if (hot_span)
      std::ranges::sort(report, by_interval);
    std::cout << "art_ra_base_report_trim cn=" << d.cfg.cn_id << " dropped=" << dropped
              << " kept=" << report.size()
              << " report_B=" << report.size() * sizeof(DpaBaseHeatSummary) << '\n';
  }
  const auto aggregate_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                std::chrono::steady_clock::now() - started)
                                .count();
  co_await submit_dpu_base_report(d, 0, 1, std::as_bytes(std::span(report)),
                                  DpaBaseHeatSummaryReport);
  std::cout << "art_ra_base_full_heat cn=" << d.cfg.cn_id << " visits=" << visits
            << " extents=" << report.size()
            << " report_B=" << report.size() * sizeof(DpaBaseHeatSummary)
            << " aggregate_ns=" << aggregate_ns << " status=PASS\n";
}

task<> advance_dpu_rank_credit(Driver &d) {
  auto &learning = *d.dpu_base_learning;
  if (!learning.use_rank_credit || !learning.ready.load(std::memory_order_acquire) ||
      learning.latest_rank_credit.load(std::memory_order_relaxed))
    co_return;
  auto &io = *d.ios[0];
  const auto capacity = io.dpu_scan_corpus_capacity(0, true);
  const auto &base = learning.replicas[0].view;
  require(base && base->lz4 && capacity > DpaRankCreditReserveBytes,
          "Rank credit needs an immutable LZ4 Base directory");
  const auto offset = capacity - DpaRankCreditReserveBytes;
  const auto marker = co_await io.read_dpu_scan_blob(offset, sizeof(uint64_t), 0, true);
  uint64_t seen;
  std::memcpy(&seen, marker.data(), sizeof(seen));
  learning.directory_bytes += marker.size();
  learning.rank_credit_read_B += marker.size();
  ++learning.directory_reads;
  if (!seen)
    co_return;
  const auto epoch = d.cfg.run_epoch ? d.cfg.run_epoch : 1;
  const auto bytes =
      sizeof(DpaRankCreditHeader) + sizeof(uint32_t) * base->extents.size() + base->frames.size();
  require(seen == epoch && bytes <= DpaRankCreditReserveBytes, "Rank credit directory bounds");
  learning.rank_credit = co_await io.read_dpu_scan_blob(offset, bytes, 0, true);
  DpaRankCreditHeader header;
  std::memcpy(&header, learning.rank_credit.data(), sizeof(header));
  require(header.epoch == epoch && header.extents == base->extents.size() &&
              header.frames == base->frames.size(),
          "Rank credit Base identity");
  learning.directory_bytes += bytes;
  learning.rank_credit_read_B += bytes;
  ++learning.directory_reads;
  learning.latest_rank_credit.store(&learning.rank_credit, std::memory_order_release);
}

task<> advance_dpu_base_learning(Driver &d, uint64_t completed) {
  auto &learning = *d.dpu_base_learning;
  auto &io = *d.ios[0];
  const uint64_t epoch = d.cfg.run_epoch ? d.cfg.run_epoch : 1;
  const auto end = learning.sources.begin() + d.ios.size();
  if (!std::all_of(learning.sources.begin(), end,
                   [](const auto &source) { return source.ready.load(std::memory_order_acquire); }))
    co_return;
  for (unsigned mn = 0; mn < io.dpu_mn_count; ++mn) {
    auto &replica = learning.replicas[mn];
    if (replica.reported)
      continue;
    if (learning.full_heat) {
      co_await submit_full_base_heat(d);
      replica.reported = true;
      continue;
    }
    std::vector<DpaBaseHotSample> report;
    for (auto it = learning.sources.begin(); it != end; ++it) {
      const auto &sample = it->samples[mn];
      report.insert(report.end(), sample.ranges.begin(), sample.ranges.end());
      learning.dropped += sample.dropped;
    }
    co_await submit_dpu_base_report(d, mn, 1, std::as_bytes(std::span(report)));
    replica.reported = true;
  }
  bool all_installed = true;
  for (unsigned mn = 0; mn < io.dpu_mn_count; ++mn) {
    auto &replica = learning.replicas[mn];
    if (replica.installed)
      continue;
    const auto capacity = io.dpu_scan_corpus_capacity(mn);
    const auto first_capacity = learning.early_batch ? dpa_base_first_batch_bytes(capacity) : 0;
    const bool first = learning.early_batch && !replica.first_installed;
    const auto offset = first ? 0 : first_capacity;
    const auto wire = co_await io.read_dpu_scan_blob(offset, sizeof(DpaScanCorpusHeader), mn);
    DpaScanCorpusHeader header;
    std::memcpy(&header, wire.data(), sizeof(header));
    learning.directory_bytes += wire.size();
    ++learning.directory_reads;
    if (header.epoch != epoch) {
      all_installed = false;
      continue;
    }
    require(header.bytes >= sizeof(header) &&
                header.bytes <= (first ? first_capacity : capacity - offset),
            "Online Base published image bounds");
    if (first) {
      if (header.count) {
        replica.first_view = co_await read_dpu_base_view(io, epoch, header.count, mn);
        constexpr auto chunk = index_bench::tree_group::dpu_delta::MaxScanReply;
        const auto frame_dir = dpa_scan_corpus_directory_bytes(header.count);
        const auto extent_dir = replica.first_view->frames[0].bytes;
        learning.directory_bytes += frame_dir + extent_dir;
        learning.directory_reads +=
            (frame_dir + chunk - 1) / chunk + (extent_dir + chunk - 1) / chunk;
        replica.latest.store(replica.first_view.get(), std::memory_order_release);
        learning.any_view.store(true, std::memory_order_release);
      } else {
        require(header.bytes == sizeof(header), "Online Base first batch empty publication");
      }
      replica.first_installed = true;
      all_installed = false;
      std::cout << "art_ra_dpu_base_first_batch cn=" << d.cfg.cn_id << " source0_ops=" << completed
                << " frames=" << header.count << " status=PASS\n";
      continue;
    }
    if (io.dpu_online_ordered_delta) {
      using index_bench::tree_group::DpuOrderedDeltaView;
      static_assert(sizeof(DpaHotDeltaDirectory) == 16);
      const auto bytes = co_await io.read_dpu_scan_blob(0, sizeof(DpaHotDeltaDirectory), mn, true);
      DpaHotDeltaDirectory directory;
      std::memcpy(&directory, bytes.data(), sizeof(directory));
      const auto capacity = io.dpu_scan_corpus_capacity(mn, true);
      const auto layout = dpa_shared_delta_layout(capacity, learning.use_rank_credit);
      const auto body_end = learning.delta_shared_bodies ? layout.body_end : directory.offset;
      const auto catalog_end =
          learning.delta_shared_bodies ? layout.body_end + layout.catalog_bytes : capacity;
      require(directory.epoch == epoch && directory.offset >= DpaHotDeltaPayloadStart &&
                  !(directory.offset & 63) && directory.offset <= catalog_end &&
                  (!learning.delta_shared_bodies ||
                   directory.offset == body_end + DpaHotDeltaPayloadStart) &&
                  directory.count <= 65536 &&
                  directory.count <= (catalog_end - directory.offset) / sizeof(DpuOrderedDeltaView),
              "Online ordered Delta directory bounds");
      const auto span = directory.count * sizeof(DpuOrderedDeltaView);
      if (span) {
        const auto wire = co_await io.read_dpu_scan_blob(directory.offset, span, mn, true);
        learning.ordered_delta.resize(directory.count);
        std::memcpy(learning.ordered_delta.data(), wire.data(), span);
      }
      uint64_t prev = 0;
      size_t ds_count = 0, ds_end = 0;
      const bool include_ds = io.dpu_ordered_delta_ds != nullptr;
      for (const auto &e : learning.ordered_delta) {
        const bool ds_only = e.reserved & DpaOrderedDeltaDsOnly;
        require(e.extent > prev && e.generation && e.bytes && e.records && e.records <= 170 &&
                    e.bytes <= d.index->ra_layout().delta_capacity &&
                    bool(dpa_ordered_delta_ds_start(e.reserved)) == include_ds &&
                    (ds_only ? include_ds && e.offset == 0
                             : e.offset >= DpaHotDeltaPayloadStart && !(e.offset & 63) &&
                                   e.offset <= body_end && e.bytes <= body_end - e.offset),
                "Online ordered Delta entry");
        prev = e.extent;
        if (include_ds) {
          ds_count += e.records;
          ds_end = std::max(ds_end, size_t(dpa_ordered_delta_ds_start(e.reserved) - 1) + e.records);
        }
      }
      require(ds_end == ds_count && ds_count <= (catalog_end - directory.offset - span) / 2,
              "Online ordered Delta DS prefix bounds");
      if (ds_count) {
        learning.ordered_delta_ds =
            co_await io.read_dpu_scan_blob(directory.offset + span, 2 * ds_count, mn, true);
      }
      std::cout << "art_ra_dpu_online_delta_directory cn=" << d.cfg.cn_id
                << " extents=" << directory.count << " bytes=" << span + 2 * ds_count
                << " ds_B=" << 2 * ds_count << " status=PASS" << std::endl;
    }
    if (header.count) {
      auto view = co_await read_dpu_base_view(io, epoch, header.count, mn, offset);
      constexpr auto chunk = index_bench::tree_group::dpu_delta::MaxScanReply;
      const auto frame_dir = dpa_scan_corpus_directory_bytes(header.count);
      const auto extent_dir = view->frames[0].bytes;
      learning.directory_bytes += frame_dir + extent_dir;
      learning.directory_reads +=
          (frame_dir + chunk - 1) / chunk + (extent_dir + chunk - 1) / chunk;
      if (replica.first_view) {
        // The frames keep their absolute remote addresses. Only their directory
        // indices change. Keep the first view alive for in-flight readers.
        const auto &before = *replica.first_view;
        require(before.lz4 && view->lz4, "Online Base batches are LZ4");
        const auto first_frame = uint32_t(view->frames.size() - 1);
        const auto prior_count = view->extents.size();
        view->frames.insert(view->frames.end(), before.frames.begin() + 1, before.frames.end());
        view->raw_ends.insert(view->raw_ends.end(), before.raw_ends.begin() + 1,
                              before.raw_ends.end());
        for (auto e : before.extents) {
          e.first_frame += first_frame;
          view->extents.push_back(e);
        }
        const auto by_address = [](const auto &a, const auto &b) { return a.address < b.address; };
        std::inplace_merge(view->extents.begin(), view->extents.begin() + prior_count,
                           view->extents.end(), by_address);
        require(std::adjacent_find(view->extents.begin(), view->extents.end(),
                                   [](const auto &a, const auto &b) {
                                     return a.address == b.address;
                                   }) == view->extents.end(),
                "Online Base batches contain duplicate Extents");
      }
      if (d.index->ra_cache->d2()) {
        require(mn == 0 && !replica.first_view && !learning.renew, "D2 expects one Base directory");
        const auto bytes = view->extents.capacity() * sizeof(view->extents[0]) +
                           view->raw_ends.capacity() * sizeof(view->raw_ends[0]) +
                           view->frames.capacity() * sizeof(view->frames[0]) +
                           view->context_offsets.capacity() * sizeof(view->context_offsets[0]) +
                           view->contexts.capacity();
        d.index->ra_cache->account_directory(0, bytes);
      }
      replica.view = std::move(view);
      replica.latest.store(replica.view.get(), std::memory_order_release);
      learning.any_view.store(true, std::memory_order_release);
    } else {
      require(header.bytes == sizeof(header), "Online Base empty publication");
    }
    if (io.dpu_online_ordered_delta) {
      d.index->ra_cache->account_directory(1, learning.ordered_delta.capacity() *
                                                      sizeof(learning.ordered_delta[0]) +
                                                  learning.ordered_delta_ds.capacity());
      learning.latest_ordered_delta.store(&learning.ordered_delta, std::memory_order_release);
    }
    replica.installed = true;
  }
  if (all_installed) {
    learning.installed_after = completed;
    learning.ready.store(true, std::memory_order_release);
  }
}

task<> advance_dpu_base_recycle(Driver &d, unsigned offset, unsigned batch) {
  auto &learning = *d.dpu_base_learning;
  auto &io = *d.ios[0];
  auto &replica = learning.replicas[0];
  const auto generation = batch + 1;
  if (learning.retire_installed.load(std::memory_order_acquire) == batch &&
      !learning.recycle_acked) {
    const auto end = learning.sources.begin() + d.ios.size();
    if (!std::all_of(learning.sources.begin(), end, [batch](const auto &source) {
          return source.base_quiescent.load(std::memory_order_acquire) >= batch;
        }))
      co_return;
    replica.superseded.clear();
    index_bench::tree_group::dpu_delta::Header request{};
    request.flags = DpaBaseRecycleAck;
    request.generation = generation;
    request.delta_offset = d.cfg.cn_id;
    request.count = d.cfg.num_cn;
    request.reserved = d.cfg.run_epoch ? d.cfg.run_epoch : 1;
    co_await io.dpu_scan_control(request);
    learning.recycle_acked = true;
    ++learning.control_requests;
  }
  auto wire = co_await io.read_dpu_scan_blob(offset, sizeof(DpaBaseRecycleHeader), 0);
  DpaBaseRecycleHeader header;
  std::memcpy(&header, wire.data(), sizeof(header));
  learning.directory_bytes += wire.size();
  ++learning.directory_reads;
  const auto epoch = d.cfg.run_epoch ? d.cfg.run_epoch : 1;
  if (header.epoch != epoch || header.round != generation ||
      (!learning.recycle_acked && header.phase != DpaBaseRecycleRetire) ||
      (learning.recycle_acked && header.phase != DpaBaseRecycleInstall))
    co_return;
  const size_t charge =
      header.phase == DpaBaseRecycleRetire
          ? size_t(header.extents) * sizeof(uint64_t)
          : size_t(header.extents) * sizeof(DpaBaseExtent) +
                size_t(header.frames) * (sizeof(DpaScanCorpusFrame) + sizeof(uint32_t));
  require(header.bytes == sizeof(header) + charge && header.bytes <= DpaBaseRenewalBytes,
          "Base recycle catalog geometry");
  std::vector<uint8_t> bytes;
  if (charge) {
    bytes = co_await io.read_dpu_scan_blob(offset + sizeof(header), charge, 0);
    learning.directory_bytes += charge;
    ++learning.directory_reads;
  }
  if (header.phase == DpaBaseRecycleRetire) {
    require(!header.frames && learning.retire_installed.load(std::memory_order_relaxed) < batch,
            "Base recycle retire phase");
    std::vector<uint64_t> retired(header.extents);
    if (!retired.empty())
      std::memcpy(retired.data(), bytes.data(), charge);
    require(std::is_sorted(retired.begin(), retired.end()), "Base recycle address ordering");
    const auto remove = [&](auto &owner, auto &published) {
      if (!owner || retired.empty())
        return;
      auto current = std::make_shared<index_bench::tree_group::DpuBaseView>(*owner);
      std::erase_if(current->extents, [&](const auto &e) {
        return std::binary_search(retired.begin(), retired.end(), e.address);
      });
      replica.superseded.push_back(std::move(owner));
      owner = std::move(current);
      published.store(owner.get(), std::memory_order_release);
    };
    if (!replica.retired_view)
      replica.retired_view = replica.view;
    remove(replica.retired_view, replica.latest);
    remove(replica.renewal_view, replica.renewed);
    // Each source finishes an operation after this switch before its CN acks.
    learning.retire_installed.store(batch, std::memory_order_release);
    std::cout << "art_ra_base_recycle_directory cn=" << d.cfg.cn_id << " batch=" << batch
              << " retired=" << header.extents << " status=PASS\n";
    co_return;
  }
  if (header.extents) {
    auto view = std::make_shared<index_bench::tree_group::DpuBaseView>();
    view->epoch = epoch;
    view->lz4 = true;
    view->extents.resize(header.extents);
    view->frames.resize(header.frames);
    view->raw_ends.resize(header.frames);
    const size_t extent_bytes = header.extents * sizeof(view->extents[0]);
    const size_t frame_bytes = header.frames * sizeof(view->frames[0]);
    std::memcpy(view->extents.data(), bytes.data(), extent_bytes);
    std::memcpy(view->frames.data(), bytes.data() + extent_bytes, frame_bytes);
    std::memcpy(view->raw_ends.data(), bytes.data() + extent_bytes + frame_bytes,
                header.frames * sizeof(view->raw_ends[0]));
    uint64_t previous = 0;
    uint32_t owned = 0;
    for (const auto &e : view->extents) {
      require(e.address > previous && e.generation && e.meta_bytes && e.base_bytes &&
                  e.first_frame == owned && e.frame_count && e.first_frame < header.frames &&
                  e.frame_count <= header.frames - e.first_frame,
              "Base recycle extent ownership");
      previous = e.address;
      uint32_t raw = 0, next = view->frames[e.first_frame].offset;
      for (unsigned i = e.first_frame; i < e.first_frame + e.frame_count; ++i) {
        const auto &frame = view->frames[i];
        require(view->raw_ends[i] > raw && frame.offset == next && frame.offset < offset &&
                    frame.bytes && frame.bytes <= offset - frame.offset,
                "Base recycle frame bounds");
        raw = view->raw_ends[i];
        next += frame.bytes;
      }
      require(raw == e.base_bytes, "Base recycle source coverage");
      owned += e.frame_count;
    }
    require(owned == header.frames, "Base recycle frame ownership");
    if (replica.renewal_view) {
      auto merged = std::make_shared<index_bench::tree_group::DpuBaseView>(*replica.renewal_view);
      for (auto &e : view->extents)
        e.first_frame += merged->frames.size();
      merged->extents.insert(merged->extents.end(), view->extents.begin(), view->extents.end());
      std::ranges::sort(merged->extents, {}, &DpaBaseExtent::address);
      require(std::adjacent_find(merged->extents.begin(), merged->extents.end(),
                                 [](const auto &a, const auto &b) {
                                   return a.address == b.address;
                                 }) == merged->extents.end(),
              "Duplicate recycled Base extent");
      merged->frames.insert(merged->frames.end(), view->frames.begin(), view->frames.end());
      merged->raw_ends.insert(merged->raw_ends.end(), view->raw_ends.begin(), view->raw_ends.end());
      replica.superseded.push_back(std::move(replica.renewal_view));
      view = std::move(merged);
    }
    replica.renewal_view = std::move(view);
    replica.renewed.store(replica.renewal_view.get(), std::memory_order_release);
  } else {
    require(!header.frames, "Empty Base recycle catalog");
  }
  learning.renewal_directory_bytes += header.bytes;
  learning.renewal_reported = false;
  learning.recycle_acked = false;
  learning.renewal_installed.store(batch, std::memory_order_release);
  std::cout << "art_ra_base_recycle_directory cn=" << d.cfg.cn_id << " batch=" << batch
            << " installed=" << header.extents << " status=PASS\n";
}

task<> advance_dpu_base_renewal(Driver &d) {
  auto &learning = *d.dpu_base_learning;
  if (!learning.ready.load(std::memory_order_acquire))
    co_return;
  auto &io = *d.ios[0];
  auto &replica = learning.replicas[0];
  const auto batch = learning.renewal_installed.load(std::memory_order_relaxed) + 1;
  if (batch > learning.renewal_batches)
    co_return;
  if (!learning.renewal_reported) {
    const auto end = learning.sources.begin() + d.ios.size();
    if (!std::all_of(learning.sources.begin(), end, [batch](const auto &source) {
          return source.renewal[batch - 1].ready.load(std::memory_order_acquire);
        }))
      co_return;
    std::vector<DpaBaseHotSample> report;
    for (auto it = learning.sources.begin(); it != end; ++it) {
      const auto &batch_report = it->renewal[batch - 1];
      const auto &samples = batch_report.samples;
      if (learning.refill_misses)
        require(!samples.dropped, "Base miss refill loses samples");
      const auto marked =
          std::count_if(samples.ranges.begin(), samples.ranges.end(), [](const auto &r) {
            return (r.meta_bytes & DPA_BASE_HOT_PREDECESSOR) || r.begin == r.end;
          });
      learning.renewal_successors += marked;
      learning.renewal_samples += samples.ranges.size() - marked;
      learning.dropped += samples.dropped;
      report.insert(report.end(), samples.ranges.begin(), samples.ranges.end());
      if (learning.recycle)
        report.insert(report.end(), batch_report.retired.ranges.begin(),
                      batch_report.retired.ranges.end());
    }
    co_await submit_dpu_base_report(d, 0, batch + 1, std::as_bytes(std::span(report)),
                                    learning.refill_misses ? DpaBaseMissReport
                                                           : DpaBaseHotRankReport);
    learning.renewal_reported = true;
  }
  const auto capacity = io.dpu_scan_corpus_capacity();
  const auto offset = capacity - DpaBaseRenewalBytes;
  if (learning.recycle) {
    co_await advance_dpu_base_recycle(d, offset, batch);
    co_return;
  }
  const auto wire = co_await io.read_dpu_scan_blob(offset, sizeof(DpaScanCorpusHeader), 0);
  DpaScanCorpusHeader header;
  std::memcpy(&header, wire.data(), sizeof(header));
  learning.directory_bytes += wire.size();
  ++learning.directory_reads;
  const auto epoch = d.cfg.run_epoch ? d.cfg.run_epoch : 1;
  if (header.epoch != epoch)
    co_return;
  require(header.bytes >= sizeof(header) && header.bytes <= DpaBaseRenewalBytes,
          "Base renewal published image bounds");
  if (header.count) {
    replica.renewal_view = co_await read_dpu_base_view(io, epoch, header.count, 0, offset);
    const auto frame_bytes = dpa_scan_corpus_directory_bytes(header.count);
    const auto extent_bytes = replica.renewal_view->frames[0].bytes;
    constexpr auto chunk = index_bench::tree_group::dpu_delta::MaxScanReply;
    learning.renewal_directory_bytes = frame_bytes + extent_bytes;
    learning.directory_bytes += learning.renewal_directory_bytes;
    learning.directory_reads +=
        (frame_bytes + chunk - 1) / chunk + (extent_bytes + chunk - 1) / chunk;
    replica.renewed.store(replica.renewal_view.get(), std::memory_order_release);
  } else {
    require(header.bytes == sizeof(header), "Base renewal empty publication");
  }
  learning.renewal_installed.store(true, std::memory_order_release);
}

void merge_ordered_delta_catalog(
    const std::vector<index_bench::tree_group::DpuOrderedDeltaView> &old,
    const std::vector<uint8_t> &old_ds,
    const std::vector<index_bench::tree_group::DpuOrderedDeltaView> &patch,
    const std::vector<uint8_t> &patch_ds, uint32_t region,
    std::vector<index_bench::tree_group::DpuOrderedDeltaView> &next,
    std::vector<uint8_t> &next_ds) {
  constexpr auto second = index_bench::tree_group::DpuOrderedDeltaSecondCatalog;
  next.reserve(old.size() + patch.size());
  next_ds.clear();
  next_ds.reserve(old_ds.size() + patch_ds.size());
  const auto append = [&](auto entry, const auto &descriptors) {
    const auto index = dpa_ordered_delta_ds_start(entry.reserved & ~second);
    const auto start = 2 * size_t(index - 1);
    const auto bytes = 2 * size_t(entry.records);
    require(index && start <= descriptors.size() && bytes <= descriptors.size() - start,
            "Patched Delta descriptor span");
    const auto ds_only = entry.reserved & DpaOrderedDeltaDsOnly;
    if (ds_only)
      entry.offset = region;
    entry.reserved = ds_only | (region ? second : 0) | uint32_t(next_ds.size() / 2 + 1);
    next_ds.insert(next_ds.end(), descriptors.data() + start, descriptors.data() + start + bytes);
    next.push_back(entry);
  };
  auto prior = old.begin();
  for (const auto &entry : patch) {
    while (prior != old.end() && prior->extent < entry.extent)
      append(*prior++, old_ds);
    if (prior != old.end() && prior->extent == entry.extent)
      ++prior;
    if (entry.records)
      append(entry, patch_ds);
  }
  for (; prior != old.end(); ++prior)
    append(*prior, old_ds);
  require(next.size() <= 65536, "Patched Delta catalog count");
}

task<> advance_dpu_ordered_delta_refresh(Driver &d) {
  using View = index_bench::tree_group::DpuOrderedDeltaView;
  auto &learning = *d.dpu_base_learning;
  if (!learning.ready.load(std::memory_order_acquire))
    co_return;
  auto &io = *d.ios[learning.delta_control_source];
  const auto scratch =
      learning.delta_control_source ? learning.delta_scratch : learning.replicas[0].scratch;
  const auto capacity = io.dpu_scan_corpus_capacity(0, true);
  const auto epoch = d.cfg.run_epoch ? d.cfg.run_epoch : 1;
  const auto installed = learning.delta_revision.load(std::memory_order_relaxed);
  auto region = io.dpu_ordered_refresh_region;
  auto image_end = capacity;
  const auto shared = dpa_shared_delta_layout(capacity, learning.use_rank_credit);
  uint32_t revision = installed + 1;
  if (learning.delta_rolling) {
    if (installed > learning.delta_acknowledged &&
        std::all_of(learning.sources.begin(), learning.sources.begin() + d.ios.size(),
                    [&](const auto &src) {
                      return src.delta_quiescent.load(std::memory_order_acquire) >= installed;
                    })) {
      index_bench::tree_group::dpu_delta::Header ack;
      ack.flags = DpaOrderedDeltaAck;
      ack.generation = installed;
      ack.delta_offset = d.cfg.cn_id;
      ack.count = d.cfg.num_cn;
      ack.reserved = epoch;
      if (learning.admit_delta_successors) {
        const auto retired = installed - 1;
        const auto slot = retired & 1u;
        std::vector<DpaBaseHotSample> report;
        for (size_t source = 0; source < d.ios.size(); ++source) {
          const auto &state = learning.sources[source];
          if (state.successor_revisions[slot] != retired)
            continue;
          const auto &samples = state.delta_successors[slot];
          report.insert(report.end(), samples.ranges.begin(), samples.ranges.end());
        }
        static const bool dedup = std::getenv("DMINDEX_ART_RA_DPU_DELTA_DEMAND_DEDUP") != nullptr;
        if (dedup && !report.empty()) {
          const auto start = index_bench::tree_group::perf_wall_ns();
          const auto original = report.size();
          std::unordered_map<uint64_t, size_t> by_extent;
          size_t next = 0, hints = 0;
          for (const auto sample : report) {
            if (sample.begin == DpaOrderedDeltaDemandHint) {
              ++hints;
              const auto [found, new_extent] = by_extent.try_emplace(sample.address, next);
              if (!new_extent) {
                auto &prior = report[found->second];
                if (sample.control > prior.control)
                  prior = sample;
                continue;
              }
            }
            report[next++] = sample;
          }
          report.resize(next);
          std::cout << "art_ra_delta_demand_report cn=" << d.cfg.cn_id << " revision=" << installed
                    << " before=" << original << " sent=" << report.size()
                    << " hints_before=" << hints << " hints_sent=" << by_extent.size()
                    << " pack_ns=" << index_bench::tree_group::perf_wall_ns() - start
                    << " status=PASS\n";
        }
        if (!report.empty()) {
          const auto bytes = std::as_bytes(std::span(report));
          require(bytes.size() <= DpaBaseHotMaxReportBytes,
                  "Ordered Delta successor report bounds");
          co_await io.stage_dpu_scan_data(bytes.data(), bytes.size(), 0);
          ack.extent = scratch.p_addr;
          ack.control = bytes.size();
        }
      }
      co_await io.dpu_scan_control(ack, 0);
      learning.delta_acknowledged = installed;
      ++learning.delta_control_requests;
    }
    const auto marker =
        co_await io.read_dpu_scan_blob(DpaOrderedDeltaRevisionOffset, sizeof(uint64_t), 0, true);
    learning.delta_directory_bytes += marker.size();
    ++learning.delta_directory_reads;
    uint64_t published_revision;
    std::memcpy(&published_revision, marker.data(), sizeof(published_revision));
    if (published_revision == installed)
      co_return;
    require(published_revision == revision && learning.delta_acknowledged == installed,
            "Ordered Delta rolling revision advanced before retirement");
    if (learning.delta_shared_bodies) {
      region = (revision & 1u) ? 0 : shared.body_end + shared.catalog_bytes;
      image_end = (region ? region : shared.body_end) + shared.catalog_bytes;
    } else {
      const auto bank = dpa_rank_delta_bank_bytes(capacity, learning.use_rank_credit);
      region = (revision & 1u) ? 0 : bank;
      image_end = region + bank;
    }
  }
  const auto wire = co_await io.read_dpu_scan_blob(region, sizeof(DpaHotDeltaDirectory), 0, true);
  DpaHotDeltaDirectory published;
  std::memcpy(&published, wire.data(), sizeof(published));
  learning.delta_directory_bytes += wire.size();
  ++learning.delta_directory_reads;
  if (published.epoch != epoch) {
    require(!learning.delta_rolling, "Published rolling Delta directory epoch");
    co_return;
  }
  const bool sparse = published.count & DpaHotDeltaCatalogPatch;
  require(!sparse || (learning.delta_catalog_patch && learning.delta_rolling),
          "Unexpected ordered Delta catalog patch");
  published.count &= ~DpaHotDeltaCatalogPatch;
  const auto body_begin = learning.delta_shared_bodies ? unsigned(DpaHotDeltaPayloadStart)
                                                       : region + DpaHotDeltaPayloadStart;
  const auto body_end = learning.delta_shared_bodies ? shared.body_end : published.offset;
  require(published.offset >= region + DpaHotDeltaPayloadStart &&
              (!learning.delta_shared_bodies ||
               published.offset == (region ? region : shared.body_end) + DpaHotDeltaPayloadStart) &&
              !(published.offset & 63u) && published.offset <= image_end &&
              published.count <= 65536 &&
              published.count <= (image_end - published.offset) / sizeof(View),
          "Refreshed Delta directory bounds");
  uint64_t local_directory_bytes = 0;
  if (published.count || learning.delta_rolling) {
    const auto bytes = published.count * sizeof(View);
    std::vector<uint8_t> entries;
    if (bytes) {
      entries = co_await io.read_dpu_scan_blob(published.offset, bytes, 0, true);
      learning.delta_directory_bytes += entries.size();
      ++learning.delta_directory_reads;
    }
    auto &next = region ? learning.refreshed_ordered_delta : learning.ordered_delta;
    auto &sidecar = region ? learning.refreshed_ordered_delta_ds : learning.ordered_delta_ds;
    const auto *previous = learning.latest_ordered_delta.load(std::memory_order_acquire);
    require(previous && previous != &next, "Refreshed Delta would overwrite the active directory");
    if (learning.delta_rolling)
      next.clear();
    else
      next = *previous;
    std::vector<View> patch;
    if (sparse)
      patch.reserve(published.count);
    auto old = previous->begin();
    uint64_t prior_extent = 0;
    const bool include_ds = io.dpu_ordered_refresh_ds != nullptr;
    size_t ds_count = 0, ds_end = 0;
    for (unsigned i = 0; i < published.count; ++i) {
      View replacement;
      std::memcpy(&replacement, entries.data() + sizeof(View) * i, sizeof(View));
      require(replacement.extent > prior_extent, "Refreshed Delta entry ordering");
      prior_extent = replacement.extent;
      while (old != previous->end() && old->extent < replacement.extent)
        ++old;
      const bool present = old != previous->end() && old->extent == replacement.extent;
      if (sparse && !replacement.records) {
        require(present && !replacement.generation && !replacement.offset && !replacement.bytes &&
                    !replacement.reserved,
                "Patched Delta tombstone");
        patch.push_back(replacement);
        ++old;
        continue;
      }
      const bool ds_only = replacement.reserved & DpaOrderedDeltaDsOnly;
      require(replacement.generation &&
                  bool(dpa_ordered_delta_ds_start(replacement.reserved)) == include_ds &&
                  (ds_only ? include_ds && replacement.offset == region
                           : !(replacement.offset & 63u) && replacement.offset >= body_begin &&
                                 replacement.offset <= body_end &&
                                 replacement.bytes <= body_end - replacement.offset) &&
                  replacement.bytes && replacement.bytes <= d.index->ra_layout().delta_capacity &&
                  replacement.records && replacement.records <= 170,
              "Refreshed Delta entry bounds");
      if (present) {
        require(old->generation == replacement.generation && replacement.records >= old->records &&
                    replacement.bytes >= old->bytes &&
                    (learning.delta_rolling ||
                     (old->offset < region && replacement.records > old->records &&
                      replacement.bytes > old->bytes)),
                "Refreshed Delta entry needs an older same-generation cut");
      } else {
        require(learning.admit_delta_successors && replacement.generation && replacement.records &&
                    replacement.bytes,
                "Refreshed Delta unexpected new Extent");
      }
      if (!sparse && learning.delta_shared_bodies && region)
        replacement.reserved |= index_bench::tree_group::DpuOrderedDeltaSecondCatalog;
      if (sparse)
        patch.push_back(replacement);
      else if (learning.delta_rolling)
        next.push_back(replacement);
      else
        next[old - previous->begin()] = replacement;
      if (present)
        ++old;
      if (include_ds) {
        ds_count += replacement.records;
        const auto ds_index = dpa_ordered_delta_ds_start(
            replacement.reserved & ~index_bench::tree_group::DpuOrderedDeltaSecondCatalog);
        ds_end = std::max(ds_end, size_t(ds_index - 1) + replacement.records);
      }
    }
    require(ds_end == ds_count && ds_count <= (image_end - published.offset - bytes) / 2,
            "Refreshed Delta DS prefix bounds");
    std::vector<uint8_t> descriptors;
    if (ds_count) {
      descriptors = co_await io.read_dpu_scan_blob(published.offset + bytes, 2 * ds_count, 0, true);
      learning.delta_directory_bytes += 2 * ds_count;
      ++learning.delta_directory_reads;
    }
    if (sparse) {
      const auto &old_sidecar = previous == &learning.ordered_delta
                                    ? learning.ordered_delta_ds
                                    : learning.refreshed_ordered_delta_ds;
      merge_ordered_delta_catalog(*previous, old_sidecar, patch, descriptors, region, next,
                                  sidecar);
    } else {
      sidecar = std::move(descriptors);
    }
    // The inactive catalog can be reused only after the previous revision's
    // readers have all quiesced. The new revision is visible after its catalog.
    local_directory_bytes = next.capacity() * sizeof(View) + sidecar.capacity();
    d.index->ra_cache->account_directory(region ? 2 : 1, local_directory_bytes);
    learning.latest_ordered_delta.store(&next, std::memory_order_release);
  }
  learning.delta_revision.store(revision, std::memory_order_release);
  learning.delta_refresh_installed.store(true, std::memory_order_release);
  std::cout << "art_ra_ordered_delta_refresh_directory cn=" << d.cfg.cn_id
            << " revision=" << revision << " extents=" << published.count
            << " local_B=" << local_directory_bytes << " patch=" << sparse << " status=PASS\n";
}

void prepare_dpu_online_base(Driver &d, index_bench::bltree::BlTreeRdmaCluster &cluster) {
  static_assert(sizeof(DpaBaseHotSample) == 32 && sizeof(DpaBaseHeatSummary) == 32);
  d.dpu_base_learning = std::make_unique<DpuBaseLearning>();
  auto &learning = *d.dpu_base_learning;
  auto &io = *d.ios[0];
  learning.renew = std::getenv("DMINDEX_ART_RA_DPU_BASE_RENEW") != nullptr;
  if (const auto *early = std::getenv("DMINDEX_ART_RA_DPU_BASE_EARLY_BATCH")) {
    require(std::string_view(early) == "1" && !learning.renew && io.dpu_mn_count == 1 &&
                dpa_base_first_batch_bytes(io.dpu_scan_corpus_capacity()) >=
                    DpaScanCorpusCapacity &&
                std::getenv("DMINDEX_ART_RA_DPU_LZ4_BASE") &&
                !std::getenv("DMINDEX_ART_RA_DPU_BASE_SAVINGS_RANK"),
            "Online Base first batch geometry");
    learning.early_batch = true;
  }
  const auto *static_cut = std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_STATIC_CUT");
  if (static_cut) {
    require(std::string_view(static_cut) == "1" && d.e_fixed_keys && !d.e_trace_insert_count &&
                std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_ROLLING"),
            "Static ordered Delta needs a read-only trace and rolling-bank geometry");
  }
  const auto *multi = std::getenv("DMINDEX_ART_RA_DPU_E_TWO_CORO");
  const bool e_grouped_coro = multi && std::string_view(multi) == "1" &&
                              d.cfg.query_phases == "e" && d.e_fixed_keys && d.cfg.coros >= 2 &&
                              d.cfg.coros <= 4 && io.dpu_group_size == d.cfg.coros;
  require(!multi || e_grouped_coro,
          "Grouped E needs one RC group per worker and two to four coroutines");
  learning.delta_refresh =
      !static_cut && std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_REFRESH_MS");
  learning.delta_rolling = !static_cut && std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_ROLLING");
  if (const auto *shared = std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_SHARED_BODIES")) {
    require(std::string_view(shared) == "1" && learning.delta_rolling,
            "Shared Delta bodies need rolling refresh");
    learning.delta_shared_bodies = true;
  }
  if (const auto *patch = std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_CATALOG_PATCH")) {
    require(std::string_view(patch) == "1" && learning.delta_shared_bodies,
            "Delta catalog patches require shared bodies");
    learning.delta_catalog_patch = true;
  }
  learning.admit_delta_successors =
      !static_cut && std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_SUCCESSORS");
  require(!learning.delta_rolling || learning.delta_refresh,
          "Rolling Delta needs a refresh interval");
  if (const auto *credit = std::getenv("DMINDEX_ART_RA_DPU_BASE_RANK_CREDIT")) {
    require(std::string_view(credit) == "1" && learning.delta_rolling &&
                io.dpu_online_ordered_delta && d.e_fixed_keys && d.cfg.coros == 1,
            "Rank credit requires fixed-key E with rolling ordered Delta");
    learning.use_rank_credit = true;
    for (auto &source : d.ios)
      source->dpu_rank_credit = &learning.latest_rank_credit;
  }
  require(!learning.admit_delta_successors || learning.delta_rolling,
          "Delta successors need rolling refresh");
  if (learning.admit_delta_successors) {
    for (size_t source = 0; source < d.ios.size(); ++source) {
      auto &state = learning.sources[source];
      state.successor_revisions[1] = 1;
      d.ios[source]->dpu_delta_successors = &state.delta_successors[1];
    }
  }
  if (learning.delta_refresh) {
    const auto *mode = std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_DS");
    require(d.e_fixed_keys && d.cfg.query_phases == "e" && io.dpu_mn_count == 1 &&
                (d.cfg.coros == 1 || e_grouped_coro) && io.dpu_online_ordered_delta &&
                (!learning.renew || std::getenv("DMINDEX_ART_RA_DPU_BASE_RECYCLE")) && mode &&
                (std::string_view(mode) == "live-exact" ||
                 (std::string_view(mode) == "live" &&
                  std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_ARM_DDR"))),
            "Ordered Delta refresh geometry");
    const auto capacity = io.dpu_scan_corpus_capacity(0, true);
    const auto shared = dpa_shared_delta_layout(capacity, learning.use_rank_credit);
    const auto region = learning.delta_shared_bodies ? shared.body_end + shared.catalog_bytes
                        : learning.delta_rolling
                            ? dpa_rank_delta_bank_bytes(capacity, learning.use_rank_credit)
                            : capacity - dpa_hot_delta_refresh_bytes(capacity);
    require(!learning.delta_shared_bodies || shared.catalog_bytes > DpaHotDeltaPayloadStart,
            "Shared Delta catalog reserve");
    require(region >= DpaHotDeltaPayloadStart && capacity - region > DpaHotDeltaPayloadStart,
            "Ordered Delta refresh reserve");
    for (auto &source : d.ios)
      source->dpu_ordered_refresh_region = region;
  }
  learning.refill_misses = std::getenv("DMINDEX_ART_RA_DPU_BASE_MISS_REFILL") != nullptr;
  if (const auto *recycle = std::getenv("DMINDEX_ART_RA_DPU_BASE_RECYCLE")) {
    require(std::string_view(recycle) == "1" && learning.refill_misses && learning.renew &&
                d.e_fixed_keys && d.cfg.coros == 1,
            "Base recycling requires fixed-key E miss renewal");
    learning.recycle = true;
  }
  if (const auto *batches = std::getenv("DMINDEX_ART_RA_DPU_BASE_RECYCLE_BATCHES")) {
    const auto count = std::string_view(batches);
    require(learning.recycle && (count == "1" || (count == "2" && learning.delta_rolling)),
            "Two Base recycle batches require rolling ordered Delta");
    learning.renewal_batches = count == "2" ? 2 : 1;
    learning.prioritize_cow = true;
  }
  if (const auto *reuse = std::getenv("DMINDEX_ART_RA_DPU_DELTA_BODY_REUSE")) {
    const auto *ds = std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_DS");
    require(std::string_view(reuse) == "1" && d.e_fixed_keys && d.cfg.query_phases == "e" &&
                io.dpu_online_ordered_delta && io.dpu_mn_count == 1 && ds &&
                std::string_view(ds) == "live",
            "Delta body cache needs one live ordered snapshot");
    using Cache = index_bench::tree_group::DpuDeltaBodyCache;
    const bool same_cut = std::getenv("DMINDEX_ART_RA_DPU_DELTA_REUSE_SAME_CUT") != nullptr;
    learning.delta_reuse = std::make_unique<Cache>(same_cut);
    for (auto &source : d.ios)
      source->dpu_delta_body_cache = learning.delta_reuse.get();
    std::cout << "art_ra_delta_body_cache cn=" << d.cfg.cn_id << " bytes=" << sizeof(Cache) << "\n";
  }
  require(!learning.refill_misses || (learning.renew && d.e_fixed_keys && d.cfg.coros == 1),
          "Base miss refill needs fixed-key E with renewal enabled");
  learning.full_heat = std::getenv("DMINDEX_ART_RA_DPU_BASE_FULL_HEAT") != nullptr;
  if (const auto *operations = std::getenv("DMINDEX_ART_RA_DPU_BASE_HEAT_OPS")) {
    require(learning.full_heat && std::string_view(operations) == "4096",
            "Short Base training needs full heat and 4096 operations per source");
    learning.heat_operations = 4096;
  }
  if (learning.full_heat) {
    require(d.cfg.query_phases == "e" && d.e_fixed_keys && io.dpu_mn_count == 1 &&
                (d.cfg.coros == 1 || e_grouped_coro),
            "Full Base heat geometry");
    for (size_t i = 0; i < d.ios.size(); ++i)
      learning.sources[i].samples[0].limit = 0;
  }
  if (learning.renew) {
    require(d.cfg.query_phases == "e" && io.dpu_mn_count == 1 &&
                io.dpu_scan_corpus_capacity() > DpaBaseRenewalBytes,
            "Base renewal geometry");
    if (io.dpu_online_ordered_delta) {
      require(learning.recycle && learning.delta_rolling && io.dpu_group_size &&
                  io.dpu_group_size < d.ios.size(),
              "Concurrent Base renewal needs two DPU RC groups");
      learning.delta_control_source = io.dpu_group_size;
    }
    for (size_t i = 0; i < d.ios.size(); ++i) {
      auto &reports = learning.sources[i].renewal;
      for (unsigned j = 0; j < learning.renewal_batches; ++j) {
        reports[j].samples.only_missing = learning.refill_misses;
        reports[j].samples.record_predecessor = learning.prioritize_cow;
        if (learning.recycle) {
          reports[j].samples.limit = DpaBaseHotMaxRangesPerSource / 2;
          reports[j].retired.limit = DpaBaseHotMaxRangesPerSource / 2;
        }
      }
      if (learning.recycle)
        d.ios[i]->dpu_base_retirements = &reports[0].retired;
      if (!learning.refill_misses || learning.prioritize_cow)
        d.ios[i]->dpu_base_successors = &reports[0].samples;
      d.ios[i]->dpu_renewed_base[0] = &learning.replicas[0].renewed;
    }
  }
  require((d.cfg.query_phases == "e" || d.cfg.lengths.size() == 1) &&
              d.ios.size() <= learning.sources.size() &&
              (d.cfg.coros == 1 ||
               (io.dpu_mn_count == 1 && io.dpu_group_size && d.cfg.coros % io.dpu_group_size == 0)),
          "Online Base requires one Scan window and RC groups within one worker");
  auto &arena = *d.index->arenas.at(d.cfg.cn_id * d.ios.size());
  const auto capacity = learning.full_heat
                            ? DpaBaseHotMaxReportBytes
                            : static_cast<uint32_t>(d.ios.size() * DpaBaseHotMaxRangesPerSource *
                                                    sizeof(DpaBaseHotSample));
  constexpr auto kind = index_bench::tree_group::AllocationKind::ScanCorpus;
  for (unsigned mn = 0; mn < io.dpu_mn_count; ++mn) {
    auto &replica = learning.replicas[mn];
    replica.scratch = io.dpu_mn_count == 1 ? arena.allocate(capacity, 64, kind)
                                           : arena.allocate_on_mn(mn, capacity, 64, kind);
    io.bind_dpu_scan_scratch(replica.scratch, capacity);
    for (auto &source : d.ios) {
      source->dpu_learned_base[mn] = &replica.latest;
      if (io.dpu_online_ordered_delta) {
        source->dpu_learned_ordered_delta = &learning.latest_ordered_delta;
        const auto *ds_mode = std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_DS");
        if (ds_mode && std::string_view(ds_mode) != "live-exact") {
          source->dpu_ordered_delta_ds = &learning.ordered_delta_ds;
          if (learning.delta_refresh)
            source->dpu_ordered_refresh_ds = &learning.refreshed_ordered_delta_ds;
        }
      }
    }
  }
  if (learning.delta_control_source) {
    learning.delta_scratch = arena.allocate(capacity, 64, kind);
    d.ios[learning.delta_control_source]->bind_dpu_scan_scratch(learning.delta_scratch, capacity);
    std::cout << "art_ra_dpu_split_control cn=" << d.cfg.cn_id
              << " base_source=0 delta_source=" << learning.delta_control_source
              << " status=PASS\n";
  }
  if (d.cfg.trace_mode != "synthetic")
    return;

  auto gate = [&]() -> task<> {
    require(d.cfg.num_cn == 1, "Online Base synthetic gate requires one CN");
    const auto count = d.cfg.lengths.front();
    auto &samples = learning.sources[0].samples;
    for (unsigned mn = 0; mn < io.dpu_mn_count; ++mn) {
      samples[mn].ranges.reserve(DpaBaseHotMaxRangesPerSource);
      io.dpu_base_capture[mn] = &samples[mn];
    }
    uint64_t completed = 0;
    for (const auto &query : d.queries) {
      if (completed == DpaHotScanSamplesPerSource)
        break;
      if (query.lower >= d.rows.size())
        continue;
      const auto got =
          co_await d.clients[0]->scan(d.rows[query.lower].key, count, ScanMode::CountPlanned);
      require(got.size() == std::min<size_t>(count, d.rows.size() - query.lower),
              "Online Base sample gate Scan count");
      for (size_t i = 0; i < got.size(); ++i) {
        const auto &expected = d.rows[query.lower + i];
        require(got[i].key == expected.key && got[i].value == expected.value,
                "Online Base sample gate replay");
      }
      ++completed;
    }
    io.dpu_base_capture = {};
    require(completed, "Online Base gate needs completed queries");
    uint64_t sampled = 0;
    for (unsigned mn = 0; mn < io.dpu_mn_count; ++mn) {
      require(!samples[mn].ranges.empty() && !samples[mn].dropped,
              "Online Base gate needs sampled Base reads on each MN");
      sampled += samples[mn].ranges.size();
    }
    for (size_t i = 0; i < d.ios.size(); ++i)
      learning.sources[i].ready.store(true, std::memory_order_release);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (!learning.installed_after) {
      co_await advance_dpu_base_learning(d, completed);
      require(learning.installed_after || std::chrono::steady_clock::now() < deadline,
              "Online Base gate publication deadline");
    }
    uint64_t extents = 0;
    for (unsigned mn = 0; mn < io.dpu_mn_count; ++mn) {
      require(bool(learning.replicas[mn].view), "Online Base gate publication on each MN");
      extents += learning.replicas[mn].view->extents.size();
    }
    co_await verify_dpu_base_view_updates(d);
    std::cout << "art_ra_dpu_online_base_gate samples=" << sampled << " extents=" << extents
              << " mn=" << io.dpu_mn_count << " status=PASS\n";
  };
  cluster.rdma_context(0, 0)->client()->run(gate());
}

void prepare_scan_reply_cache(Driver &d, index_bench::bltree::BlTreeRdmaCluster &cluster) {
  if (std::getenv("DMINDEX_ART_RA_DPU_BASE_VIEW")) {
    require(d.cfg.options.art_ra && d.ios[0]->dpu_scan_read, "Base view READ configuration");
    prepare_dpu_online_base(d, cluster);
    return;
  }
  const char *local_ids = std::getenv("DMINDEX_ART_RA_CN_HOT_IDS");
  if (!local_ids && !d.ios[0]->dpu_hot_scan_mode)
    return;
  const bool synthetic = d.cfg.trace_mode == "synthetic";
  require((d.control || d.cfg.num_cn == 1) && d.cfg.post_load_full_verifier &&
              d.cfg.query_exact_verifier &&
              (d.cfg.query_phases == "scan" || (synthetic && d.cfg.query_phases == "all")) &&
              d.cfg.lengths == std::vector<size_t>{DpaScanCorpusLength},
          "DPU Scan corpus requires a verified read-only Scan200");
  if (!local_ids &&
      std::string_view(std::getenv("DMINDEX_ART_RA_DPU_FULL_SCAN")) == "precompressed-online") {
    require(!synthetic && d.cfg.threads == 16 && d.cfg.coros == 1 && d.cfg.num_cn <= 8,
            "DPU Scan learning uses common 16T1c trace sources");
    d.dpu_hot_learning = std::make_unique<DpuHotScanLearning>();
    const auto arena = d.cfg.cn_id * d.cfg.threads;
    d.dpu_hot_learning->scratch = d.index->arenas.at(arena)->allocate(
        DpaScanCorpusCapacity, 64, index_bench::tree_group::AllocationKind::ScanCorpus);
    d.ios[0]->bind_dpu_scan_scratch(d.dpu_hot_learning->scratch, DpaScanCorpusCapacity);
    for (auto &io : d.ios)
      io->dpu_learned_scans = &d.dpu_hot_learning->latest;
    return;
  }
  const char *ids = local_ids ? local_ids : std::getenv("DMINDEX_ART_RA_DPU_HOT_IDS");
  const char *starts_file = std::getenv("DMINDEX_ART_RA_DPU_HOT_IDS_FILE");
  require((ids && *ids) != (starts_file && *starts_file), "Scan corpus needs one hot-start input");

  namespace tg = index_bench::tree_group;
  using Coord = dmindex::runtime::compact::Control;
  constexpr auto publication_word = Coord::kOffset + Coord::kBytes;
  auto keys = std::make_shared<tg::DpuHotScanTable>();
  keys->epoch = d.cfg.run_epoch ? d.cfg.run_epoch : 1;
  const auto key_of = [&](uint64_t logical) {
    return synthetic ? d.rows.at(logical).key : tt::key27(logical);
  };
  std::vector<uint64_t> logical_keys;
  if (starts_file) {
    std::ifstream input(starts_file, std::ios::binary | std::ios::ate);
    const auto bytes = input.tellg();
    require(bytes > 0 && bytes <= std::streamoff(DpaScanCorpusMaxFrames * sizeof(uint64_t)) &&
                bytes % sizeof(uint64_t) == 0,
            "Scan corpus start file size");
    logical_keys.resize(bytes / sizeof(uint64_t));
    input.seekg(0);
    require(bool(input.read(reinterpret_cast<char *>(logical_keys.data()), bytes)),
            "Scan corpus start file read");
  } else {
    for (std::string_view remaining(ids); !remaining.empty();) {
      const auto comma = remaining.find(',');
      const auto token = remaining.substr(0, comma);
      uint64_t logical = 0;
      const auto parsed = std::from_chars(token.data(), token.data() + token.size(), logical);
      require(parsed.ec == std::errc{} && parsed.ptr == token.data() + token.size() &&
                  logical_keys.size() < DpaScanCorpusMaxFrames,
              "Scan corpus start");
      logical_keys.push_back(logical);
      if (comma == std::string_view::npos)
        break;
      remaining.remove_prefix(comma + 1);
    }
  }
  for (uint32_t i = 0; i < logical_keys.size(); ++i) {
    require(logical_keys[i] < d.cfg.records, "Scan corpus start bounds");
    keys->keys.add(key_of(logical_keys[i]), i + 1);
  }
  keys->keys.finish();
  if (local_ids) {
    const auto begin = Coord::Clock::now();
    auto image = cluster.rdma_context(0, 0)->client()->run(
        capture_dpu_scan_corpus(d, logical_keys, keys->epoch, false));
    auto cache = std::make_shared<tg::LocalScanReplies>();
    cache->keys = std::move(keys->keys);
    cache->image = std::move(image.bytes);
    cache->image.shrink_to_fit();
    for (auto &io : d.ios)
      io->local_scan_replies = cache;
    std::cout
        << "art_ra_cn_scan_corpus cn=" << d.cfg.cn_id << " frames=" << cache->keys.size()
        << " raw_B=" << image.raw_bytes << " image_B=" << cache->image.size()
        << " key_directory_B=" << cache->keys.allocated_bytes()
        << " allocated_B=" << cache->image.capacity() << " wall_ns="
        << std::chrono::duration_cast<std::chrono::nanoseconds>(Coord::Clock::now() - begin).count()
        << " status=PASS\n";
    emit_scan_block_ranges(d, cluster);
    return;
  }

  auto setup = [&]() -> task<> {
    if (d.cfg.cn_id == 0) {
      const auto start = Coord::Clock::now();
      auto &io = *d.ios[0];
      require(!io.dpu_scan_raw || io.dpu_scan_read, "Raw frames use one-sided READ");
      auto image = co_await capture_dpu_scan_corpus(d, logical_keys, keys->epoch, !io.dpu_scan_raw);
      const auto bytes = static_cast<uint32_t>(image.bytes.size());
      uint64_t frame_digest = 14695981039346656037ULL;
      for (size_t i = sizeof(uint64_t); i < image.bytes.size(); ++i)
        frame_digest = (frame_digest ^ image.bytes[i]) * 1099511628211ULL;
      const auto address =
          d.index->arenas.at(0)->allocate(bytes, 64, tg::AllocationKind::ScanCorpus);
      co_await write_scan_corpus_mn(io, address, image.bytes.data(), bytes);
      co_await io.publish_dpu_scan_corpus(address, bytes, keys->epoch);
      if (d.control)
        co_await d.words[0]->store(publication_word, keys->epoch);
      std::cout << "art_ra_dpu_scan_corpus cn=0 frames=" << logical_keys.size()
                << " raw_B=" << image.raw_bytes << " resident_B=" << bytes
                << " frame_digest=" << frame_digest << " wall_ns="
                << std::chrono::duration_cast<std::chrono::nanoseconds>(Coord::Clock::now() - start)
                       .count()
                << " status=PASS\n"
                << std::flush;
    } else {
      auto &words = *d.words[0];
      const auto deadline = Coord::Clock::now() + std::chrono::milliseconds(d.control->timeout_ms);
      while ((co_await words.load(publication_word)) != keys->epoch)
        co_await d.control->pending(words, deadline);
    }
  };
  cluster.rdma_context(0, 0)->client()->run(setup());
  if (d.ios[0]->dpu_scan_read)
    keys->remote_frames = cluster.rdma_context(0, 0)->client()->run(
        d.ios[0]->read_dpu_scan_directory(logical_keys.size(), keys->epoch));
  for (auto &io : d.ios)
    io->dpu_hot_scans = keys;
  std::cout << "art_ra_dpu_scan_directory cn=" << d.cfg.cn_id << " frames=" << keys->keys.size()
            << " key_directory_B=" << keys->keys.allocated_bytes()
            << " read_directory_B=" << keys->remote_frames.capacity() * sizeof(DpaScanCorpusFrame)
            << '\n';
}

task<> advance_dpu_scan_learning(Driver &d, uint64_t completed) {
  auto &learning = *d.dpu_hot_learning;
  const unsigned round = learning.active + 1;
  if (round > DpaHotScanRounds)
    co_return;
  auto &io = *d.ios[0];
  namespace wire = index_bench::tree_group::dpu_delta;
  auto control = [&](uint16_t flag, uint32_t bytes = 0, uint16_t count = 0) {
    wire::Header request;
    request.flags = flag;
    request.extent = bytes ? learning.scratch.p_addr : 0;
    request.control = bytes;
    request.generation = round;
    request.delta_offset = d.cfg.cn_id;
    request.count = count;
    request.reserved = d.cfg.run_epoch;
    ++learning.control_requests;
    return io.dpu_scan_control(request);
  };
  if (learning.reported < round) {
    if (!std::all_of(learning.sources.begin(), learning.sources.end(), [&](const auto &source) {
          return source.ready.load(std::memory_order_acquire) >= round;
        }))
      co_return;
    std::vector<uint64_t> samples;
    samples.reserve(learning.sources.size() * DpaHotScanSamplesPerSource);
    for (const auto &source : learning.sources) {
      const auto &keys = source.samples[round - 1];
      samples.insert(samples.end(), keys.begin(), keys.end());
    }
    const uint32_t bytes = samples.size() * sizeof(uint64_t);
    co_await io.stage_dpu_scan_data(samples.data(), bytes);
    co_await control(DpaHotScanReport, bytes, d.cfg.num_cn);
    learning.sample_bytes += bytes;
    learning.reported = round;
  }
  if (d.cfg.cn_id == 0 && learning.built < round) {
    auto keys = co_await control(DpaHotScanPlanQuery);
    learning.control_reply_bytes += keys.size() * sizeof(uint64_t);
    if (!keys.empty()) {
      auto image = co_await capture_dpu_scan_corpus(d, keys, d.cfg.run_epoch, false);
      co_await io.stage_dpu_scan_data(image.bytes.data(), image.bytes.size());
      co_await control(DpaHotScanInstall, image.bytes.size());
      learning.raw_bytes += image.bytes.size();
      learning.built = round;
    }
  }
  const auto ready = co_await control(DpaHotScanReadyQuery);
  learning.control_reply_bytes += ready.size() * sizeof(uint64_t);
  if (!ready.empty()) {
    auto &table = learning.tables[round - 1];
    table.epoch = d.cfg.run_epoch;
    table.round = round;
    for (uint32_t i = 0; i < ready.size(); ++i) {
      require(ready[i] < d.cfg.records, "DPU Scan learning selected start identity");
      table.keys.add(tt::key27(ready[i]), i + 1);
    }
    table.keys.finish();
    learning.latest.store(&table, std::memory_order_release);
    learning.installed_after[round - 1] = completed;
    learning.active = round;
  }
}

void prepare_dpu_delta_prefill(Driver &d, index_bench::bltree::BlTreeRdmaCluster &cluster) {
  const auto *enabled = std::getenv("DMINDEX_ART_RA_DPU_PREFILL");
  if (!enabled || d.ios[0]->dpu_online_ordered_delta)
    return;
  const std::string_view prefill(enabled);
  const bool include_base = prefill == "base-delta";
  if (prefill != "1" && !include_base)
    return;
  namespace ra = index_bench::art_ra;
  namespace tg = index_bench::tree_group;
  using Coord = dmindex::runtime::compact::Control;
  // This publication word is shared with the mutually exclusive MN prefix preparation.
  constexpr auto slot = Coord::kOffset + Coord::kBytes;
  static_assert(slot + 24 < (8ULL << 20));
  const bool membership = d.ios[0]->dpu_delta_membership;
  const bool ordered = d.ios[0]->dpu_ordered_delta;
  constexpr auto chunk = ra::OrderedDeltaBuild::TransferBytes;
  const auto publish_directory = [&](const auto &directory) -> task<> {
    if (!d.control)
      co_return;
    auto &words = *d.words[0];
    uint64_t raw = 0;
    if (!directory.empty()) {
      const size_t bytes = directory.size() * sizeof(directory.front());
      const auto address = d.index->arenas.at(0)->allocate(bytes, 64, AllocationKind::ScanCorpus);
      const auto *data = reinterpret_cast<const uint8_t *>(directory.data());
      auto &io = *d.ios[0];
      for (uint64_t offset = 0; offset < bytes; offset += chunk)
        co_await io.write(address + offset, data + offset,
                          std::min<uint64_t>(chunk, bytes - offset), Purpose::Publication);
      raw = addr_raw(address);
    }
    co_await words.store(slot + 8, raw);
    co_await words.store(slot + 16, directory.size());
  };
  const auto read_directory = [&](auto &directory, uint64_t entries) -> task<> {
    const auto raw = co_await d.words[0]->load(slot + 8);
    require(bool(raw) == bool(entries) && entries <= 65536, "DPU Delta directory bounds");
    if (!entries)
      co_return;
    r_addr address;
    std::memcpy(&address, &raw, sizeof(raw));
    require(address.mem_id == 0 && !(address.p_addr & 63), "DPU Delta directory owner");
    directory.resize(entries);
    const auto bytes = entries * sizeof(directory.front());
    auto *out = reinterpret_cast<char *>(directory.data());
    auto &io = *d.ios[0];
    for (uint64_t offset = 0; offset < bytes; offset += chunk)
      co_await io.read(address + offset, out + offset, std::min<uint64_t>(chunk, bytes - offset),
                       Purpose::Directory);
  };
  auto *rdma = cluster.rdma_context(0, 0)->client();
  auto setup = [&]() -> task<> {
    if (d.cfg.cn_id == 0) {
      const auto begin = Coord::Clock::now();
      auto result = co_await ra::prefill_dpu_delta(*d.ios[0], d.index->root(), d.index->ra_layout(),
                                                   include_base);
      if (membership) {
        d.dpa_delta_resident = std::move(result.resident);
        require(d.dpa_delta_resident.size() == result.extents,
                "DPA Delta resident directory cardinality");
        co_await publish_directory(d.dpa_delta_resident);
      }
      if (ordered) {
        d.dpu_ordered_delta_views = std::move(result.ordered);
        require(d.dpu_ordered_delta_views.size() == result.extents,
                "DPU ordered Delta directory cardinality");
        co_await publish_directory(d.dpu_ordered_delta_views);
      }
      if (d.control) {
        if (!membership && !ordered)
          co_await d.words[0]->store(slot + 16, result.extents);
        co_await d.words[0]->store(slot, d.cfg.run_epoch);
      }
      if (!result.extents)
        for (auto &io : d.ios)
          io->dpu_delta_prefill_empty = true;
      const auto elapsed =
          std::chrono::duration_cast<std::chrono::nanoseconds>(Coord::Clock::now() - begin).count();
      std::cout << "art_ra_dpu_prefill cn=0 extents=" << result.extents << " bytes=" << result.bytes
                << " base_bytes=" << result.base_bytes
                << " delta_bytes=" << result.bytes - result.base_bytes
                << " skipped_extents=" << result.skipped_extents
                << " skipped_delta_B=" << result.skipped_bytes << " prefill_rpc=" << result.rpc
                << " budget_skipped_extents=" << result.budget_skipped_extents
                << " budget_skipped_delta_B=" << result.budget_skipped_bytes
                << " navigation_B=" << result.navigation_bytes
                << " navigation_reads=" << result.navigation_reads
                << " navigation_batches=" << result.navigation_batches
                << " navigation_read_ns=" << result.navigation_read_ns << " wall_ns=" << elapsed
                << " status=PASS\n"
                << std::flush;
    } else {
      require(bool(d.control), "DPU Delta prefill shared control");
      auto &words = *d.words[0];
      const auto deadline = Coord::Clock::now() + std::chrono::milliseconds(d.control->timeout_ms);
      while ((co_await words.load(slot)) != d.cfg.run_epoch)
        co_await d.control->pending(words, deadline);
      const auto entries = co_await words.load(slot + 16);
      if (!entries)
        for (auto &io : d.ios)
          io->dpu_delta_prefill_empty = true;
      if (membership)
        co_await read_directory(d.dpa_delta_resident, entries);
      if (ordered)
        co_await read_directory(d.dpu_ordered_delta_views, entries);
    }
    if (ordered) {
      uint64_t prev = 0;
      for (const auto &entry : d.dpu_ordered_delta_views) {
        require(entry.extent > prev && entry.generation && entry.bytes && entry.records &&
                    entry.bytes <= d.index->ra_layout().delta_capacity && entry.records <= 170 &&
                    !(entry.offset & 63) && !entry.reserved &&
                    entry.offset <= UINT32_MAX - entry.bytes,
                "DPU ordered Delta directory entry");
        prev = entry.extent;
      }
      for (auto &io : d.ios)
        io->dpu_ordered_delta_views = &d.dpu_ordered_delta_views;
      std::cout << "art_ra_dpu_ordered_delta_directory cn=" << d.cfg.cn_id
                << " extents=" << d.dpu_ordered_delta_views.size()
                << " bytes=" << d.dpu_ordered_delta_views.size() * sizeof(tg::DpuOrderedDeltaView)
                << " status=PASS" << std::endl;
    }
    if (membership) {
      uint64_t prev = 0;
      for (const auto &entry : d.dpa_delta_resident) {
        require(entry.extent > prev && entry.generation && entry.bytes &&
                    entry.bytes <= d.index->ra_layout().delta_capacity,
                "DPA Delta resident directory entry");
        prev = entry.extent;
      }
      for (auto &io : d.ios)
        io->dpu_delta_resident = &d.dpa_delta_resident;
      std::cout << "art_ra_dpu_delta_resident cn=" << d.cfg.cn_id
                << " extents=" << d.dpa_delta_resident.size()
                << " bytes=" << d.dpa_delta_resident.size() * sizeof(tg::DpuDeltaResident)
                << " status=PASS" << std::endl;
    }
  };
  rdma->run(setup());
}

void prepare_ordered_delta_prefix(Driver &d, index_bench::bltree::BlTreeRdmaCluster &cluster) {
  const auto *enabled = std::getenv("DMINDEX_ART_RA_ORDERED_DELTA_PREFIX");
  if (!enabled || std::string_view(enabled) != "1")
    return;
  namespace ra = index_bench::art_ra;
  namespace tg = index_bench::tree_group;
  using Coord = dmindex::runtime::compact::Control;
  // The first 8 MiB of MN0 are reserved before any source arena.
  constexpr auto slot = Coord::kOffset + Coord::kBytes;
  static_assert(slot + 24 < (8ULL << 20));
  const auto root = d.index->root();
  const auto layout = d.index->ra_layout();
  const bool base_online = std::getenv("DMINDEX_ART_RA_DPU_BASE_VIEW") != nullptr;
  require(d.cfg.options.art_ra && layout.length_ds && layout.base_relative_ds &&
              layout.delta_capacity == 4096 &&
              (!std::getenv("DMINDEX_ART_RA_DPU_HOST") || base_online) &&
              !std::getenv("DMINDEX_ART_RA_OBSOLETE_PROOF") &&
              !std::getenv("DMINDEX_ART_RA_DS_READ_REFINE"),
          "ordered Delta prefix requires rank DS-2B on the MN read path");
  auto *rdma = cluster.rdma_context(0, 0)->client();
  auto setup = [&]() -> task<> {
    auto &io = *d.ios[0];
    if (d.cfg.cn_id == 0) {
      using Clock = std::chrono::steady_clock;
      const auto begin = Clock::now();
      const auto &arena = d.index->arenas.at(0);
      auto result = co_await ra::build_ordered_delta_prefix(io, root, layout, *arena);
      d.ordered_delta_views = std::move(result.views);
      if (d.control) {
        auto &words = *d.words[0];
        co_await words.store(slot + 8, addr_raw(result.catalog));
        co_await words.store(slot + 16, d.ordered_delta_views.size());
        co_await words.store(slot, d.cfg.run_epoch);
      }
      const auto elapsed =
          std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - begin).count();
      std::cout << "art_ra_ordered_delta_build cn=0 extents=" << result.extents
                << " views=" << d.ordered_delta_views.size()
                << " navigation_bytes=" << result.navigation_bytes
                << " source_delta_bytes=" << result.source_bytes
                << " write_bytes=" << result.written_bytes
                << " readback_bytes=" << result.echo_bytes
                << " materialize_ns=" << result.materialize_ns << " wall_ns=" << elapsed
                << " status=PASS\n"
                << std::flush;
    } else {
      require(bool(d.control), "ordered Delta prefix publication requires shared control");
      auto &words = *d.words[0];
      const auto start = Coord::Clock::now();
      const auto deadline = start + std::chrono::milliseconds(d.control->timeout_ms);
      while ((co_await words.load(slot)) != d.cfg.run_epoch)
        co_await d.control->pending(words, deadline);
      const auto raw = co_await words.load(slot + 8);
      const auto count = co_await words.load(slot + 16);
      require(count <= d.cfg.records && (bool(raw) == bool(count)),
              "ordered Delta prefix catalog bounds");
      r_addr address;
      std::memcpy(&address, &raw, sizeof(address));
      require(address.mem_id == root.mem_id, "ordered Delta prefix catalog MN");
      d.ordered_delta_views.resize(count);
      const auto bytes = count * sizeof(ra::OrderedDeltaView);
      auto *out = reinterpret_cast<uint8_t *>(d.ordered_delta_views.data());
      const auto copy_begin = Coord::Clock::now();
      for (uint64_t offset = 0; offset < bytes; offset += ra::OrderedDeltaBuild::TransferBytes)
        co_await io.read(address + offset, out + offset,
                         std::min<uint64_t>(ra::OrderedDeltaBuild::TransferBytes, bytes - offset),
                         Purpose::Directory);
      const auto copy_elapsed =
          std::chrono::duration_cast<std::chrono::nanoseconds>(Coord::Clock::now() - copy_begin)
              .count();
      std::cout << "art_ra_ordered_delta_catalog cn=" << d.cfg.cn_id << " read_bytes=" << bytes
                << " read_wall_ns=" << copy_elapsed << "\n"
                << std::flush;
    }
    uint64_t previous = 0;
    for (const auto &view : d.ordered_delta_views) {
      require(view.extent > previous && view.image && view.generation && view.count && view.bytes &&
                  view.bytes <= layout.delta_capacity && !view.reserved,
              "ordered Delta prefix catalog entry");
      previous = view.extent;
    }
  };
  try {
    rdma->run(setup());
  } catch (...) {
    if (d.control)
      try {
        rdma->run(d.control->failed(*d.words[0], d.cfg.cn_id, d.control_phase));
      } catch (...) {
      }
    throw;
  }
  d.ordered_delta_active = true;
  for (auto &client : d.clients)
    client->ra_coverage.ordered_delta_views = &d.ordered_delta_views;
  std::cout << "art_ra_ordered_delta_memory cn=" << d.cfg.cn_id
            << " views=" << d.ordered_delta_views.size()
            << " table_bytes=" << d.ordered_delta_views.size() * sizeof(ra::OrderedDeltaView)
            << " reserved_bytes=" << d.ordered_delta_views.capacity() * sizeof(ra::OrderedDeltaView)
            << "\n"
            << std::flush;
}

void reset_ordered_delta_stats(Driver &d) {
  if (!d.ordered_delta_active)
    return;
  for (auto &client : d.clients) {
    client->ra_coverage.ordered_delta_interval = 0;
    client->ra_coverage.ordered_delta_stats = {};
  }
}

void emit_ordered_delta_stats(Driver &d, std::string_view phase, size_t length, size_t window) {
  if (!d.ordered_delta_active)
    return;
  const unsigned intervals = 1;
  for (unsigned interval = 0; interval < intervals; ++interval) {
    index_bench::art_ra::OrderedDeltaStats stats;
    for (const auto &client : d.clients)
      stats.add(client->ra_coverage.ordered_delta_stats[interval]);
    std::cout << "art_ra_ordered_delta_reads cn=" << d.cfg.cn_id << " phase=" << phase
              << " L=" << length << " window=" << window << " interval=" << interval
              << " visits=" << stats.visits << " matched=" << stats.matched
              << " grown=" << stats.grown << " used=" << stats.used
              << " with_tail=" << stats.with_tail << " prefix_bytes=" << stats.prefix_bytes
              << " tail_bytes=" << stats.tail_bytes << " saved_bytes=" << stats.saved_bytes
              << " saved_reads=" << stats.saved_reads << " lookup_samples=" << stats.lookup_samples
              << " lookup_ns=" << stats.lookup_ns << " updates=" << stats.updates << "\n"
              << std::flush;
  }
}

void audit_ordered_delta_survival(Driver &d, index_bench::bltree::BlTreeRdmaCluster &cluster) {
  if (!d.ordered_delta_active || d.cfg.cn_id != 0)
    return;
  namespace ra = index_bench::art_ra;
  namespace tg = index_bench::tree_group;
  const auto layout = d.index->ra_layout();
  auto audit = [&]() -> task<> {
    uint64_t live = 0, grown = 0, tail_bytes = 0;
    for (const auto &view : d.ordered_delta_views) {
      const auto word = co_await tg::read_word(*d.ios[0], r_addr(0, view.extent), Purpose::Header);
      if (!ra::Control::readable(word, layout) ||
          ra::Control::Legacy::generation(word) != view.generation)
        continue;
      const auto tail = ra::Control::tail(word, true);
      require(tail >= view.bytes && ra::Control::Packed::count(word) >= view.count,
              "ordered Delta prefix live boundary regressed");
      ++live;
      grown += tail > view.bytes;
      tail_bytes += tail - view.bytes;
    }
    std::cout << "art_ra_ordered_delta_survival cn=0 initial=" << d.ordered_delta_views.size()
              << " live=" << live << " grown=" << grown << " appended_live_bytes=" << tail_bytes
              << "\n"
              << std::flush;
  };
  cluster.rdma_context(0, 0)->client()->run(audit());
}

void audit_dpu_base_survival(Driver &d, index_bench::bltree::BlTreeRdmaCluster &cluster) {
  if (!d.dpu_base_learning || d.cfg.cn_id != 0)
    return;
  namespace ra = index_bench::art_ra;
  namespace tg = index_bench::tree_group;
  const auto layout = d.index->ra_layout();
  auto audit = [&]() -> task<> {
    for (unsigned mn = 0; mn < d.ios[0]->dpu_mn_count; ++mn) {
      const auto &replica = d.dpu_base_learning->replicas[mn];
      if (!replica.view)
        continue;
      std::array<uint64_t, 2> total{}, live{};
      for (const auto &extent : replica.view->extents) {
        const bool extra =
            uint64_t(extent.first_frame) + extent.frame_count > DpaScanCorpusMaxFrames;
        ++total[extra];
        const auto word =
            co_await tg::read_word(*d.ios[0], r_addr(mn, extent.address), Purpose::Header);
        if (ra::Control::readable(word, layout) &&
            ra::Control::Legacy::generation(word) == extent.generation)
          ++live[extra];
      }
      std::cout << "art_ra_dpu_base_e_survival cn=0 mn=" << mn
                << " original_frames_extents=" << total[0] << " original_frames_live=" << live[0]
                << " extra_frames_extents=" << total[1] << " extra_frames_live=" << live[1] << "\n"
                << std::flush;
    }
  };
  cluster.rdma_context(0, 0)->client()->run(audit());
}

void report_first_failure(Driver &d, const std::string &phase, uint32_t source,
                          const std::exception_ptr &failure) noexcept {
  if (d.first_failure_reported.exchange(true))
    return;
  try {
    try {
      std::rethrow_exception(failure);
    } catch (const std::exception &error) {
      std::osyncstream(std::cerr) << "first_failure phase=" << phase << " source=" << source
                                  << " thread=" << source / d.cfg.coros
                                  << " coro=" << source % d.cfg.coros << " error=" << error.what()
                                  << std::endl;
    } catch (...) {
      std::osyncstream(std::cerr) << "first_failure phase=" << phase << " source=" << source
                                  << " error=non_std_exception" << std::endl;
    }
  } catch (...) {
  }
}
tt::input::PhasePartition phase_partition(const Driver &d, std::string_view name) {
  const auto &c = d.cfg;
  const dmindex::replay::compact::SourcePartition uniform(c.num_cn, c.cn_id, c.threads, c.coros);
  return {uniform, name == "ycsbe" ? d.get_input.get() : nullptr};
}

task<uint64_t> trace_work(Driver &d, uint32_t source, const std::string &phase, ScanMode mode,
                          size_t length, uint64_t global_begin, uint64_t global_count) {
  if (phase == "upper_structure") {
    if (source)
      co_return 0;
    if (d.cfg.cn_id == 0) {
      range_node::EntryClient audit(*d.ios[0], *d.index->arenas.at(0), d.cfg.options.layout,
                                    index_bench::art8::local(d.index->upper.root()));
      auto v = co_await audit.upper_structure_stats();
      std::cout << "upper_live_stats phase=post_load timed=0 before_query_warmup=1 cn=0 "
                   "unique_global_root=1 root_entry_bytes=16 minimum_capacity="
                << index_bench::range_entry::minimum_capacity() << " nodes=" << v.nodes
                << " used_slots=" << v.slots << " slot_capacity=" << v.capacity
                << " used_per_node=" << (v.nodes ? double(v.slots) / v.nodes : 0)
                << " occupancy=" << (v.capacity ? double(v.slots) / v.capacity : 0)
                << " upper_wire_bytes=" << v.wire_bytes << " extent_refs=" << v.extent_refs
                << " unique_extent_leaves=" << v.unique_extents << " retired_included=0\n";
      for (size_t i = 0; i < 8; ++i)
        if (v.nodes_by_capacity[i])
          std::cout << "upper_live_capacity phase=post_load timed=0 cn=0 capacity="
                    << (size_t(4) << i) << " nodes=" << v.nodes_by_capacity[i]
                    << " used_slots=" << v.used_by_capacity[i]
                    << " allocated_slots=" << v.nodes_by_capacity[i] * (size_t(4) << i) << "\n";
    }
    uint64_t retired = 0, retired_bytes = 0, allocated = 0, allocated_bytes = 0, root_objects = 0,
             root_bytes = 0;
    std::array<uint64_t, 64> grows{};
    for (auto &io : d.ios) {
      retired += io->stats.upper_retired_nodes;
      retired_bytes += io->stats.upper_retired_bytes;
      for (size_t i = 0; i < 64; ++i)
        grows[i] += io->stats.upper_growth[i];
    }
    for (auto &arena : d.index->arenas)
      for (auto &a : arena->manifest())
        if (a.kind == index_bench::tree_group::AllocationKind::UpperPage) {
          if (a.bytes == 16) {
            ++root_objects;
            root_bytes += a.bytes;
          } else {
            ++allocated;
            allocated_bytes += a.bytes;
          }
        }
    std::cout << "upper_allocation_stats phase=post_load timed=0 cn=" << d.cfg.cn_id
              << " local_contribution=1 cumulative_upper_objects=" << allocated
              << " cumulative_upper_bytes=" << allocated_bytes << " retired_cow_nodes=" << retired
              << " retired_cow_bytes=" << retired_bytes << " live_is_only_cn0_census=1\n";
    for (size_t i = 0; i < 64; ++i)
      if (grows[i])
        std::cout << "upper_growth phase=post_load timed=0 cn=" << d.cfg.cn_id
                  << " old_capacity=" << (size_t(4) << (i / 8))
                  << " new_capacity=" << (size_t(4) << (i % 8)) << " count=" << grows[i] << "\n";
    co_return d.cfg.cn_id == 0 ? 1 : 0;
  }
  const bool warm = phase == "cache_warm";
  const bool mixed = phase == "mixed_canary";
  const bool load = phase == "load";
  const bool e_mixed = phase == "ycsbe";
  const bool e_final = phase == "e_verify_final";
  const bool full = phase == "verify_all" || phase == "verify_base_only" ||
                    phase == "verify_before_append" || phase == "verify_after_append" ||
                    phase == "mixed_seed_verify" || e_final;
  const bool scan = phase == "warm_scan" || tt::is_scan_phase(phase);
  const bool verify = full || phase == "verify_get" || phase == "verify_scan";
  const auto &input = load || full || mixed || warm ? *d.load_input
                      : scan                        ? *d.scan_input
                                                    : *d.get_input;
  const auto &stream = *input.streams.at(source);
  auto &client = *d.clients[source];
  dmindex::replay::OperationLatencySampler sampler(
      d.operation_samples[source], d.cfg.cn_id, source / d.cfg.coros, source % d.cfg.coros,
      d.sample_phase ? dmindex::replay::operation_latency_log2() : -1);
  const int sampling_log2 = d.sample_phase ? dmindex::replay::operation_latency_log2() : -1;
  const uint64_t global_source = uint64_t(d.cfg.cn_id) * d.cfg.threads * d.cfg.coros + source;
  const uint64_t sampling_offset = sampling_log2 >= 0
                                       ? sampler.sample_offset()
                                       : 0; // actual Sampler identity; no independent hash
  d.sample_offsets[source] = sampling_offset;
  const bool compact_track = !d.cfg.options.art_ra && d.sample_phase && compact_native::enabled() &&
                             d.diagnostic_action.empty() && (phase == "get" || phase == "scan");
  std::array<uint64_t, 7> compact_reads{}, compact_bytes{};
  uint64_t compact_begin_ns = 0;
  auto sample_begin = [&](uint64_t sequence, uint8_t kind) {
    if (compact_track)
      for (unsigned p = 0; p < 7; ++p) {
        compact_reads[p] = d.ios[source]->stats.by[p].reads;
        compact_bytes[p] = d.ios[source]->stats.by[p].read_bytes;
      }
    d.ios[source]->fine_active = dmindex::perf::EnablePerf &&
                                 (d.cfg.fine_perf || d.ios[source]->detailed_perf) &&
                                 sampler.should_sample(sequence);
    if (d.ios[source]->fine_active) {
      d.ios[source]->fine_wall_accum = 0;
      d.ios[source]->fine_wall_mark = index_bench::tree_group::perf_wall_ns();
    }
    auto token = sampler.begin(sequence, kind);
    static const bool route_diag = []() {
      const char *v = std::getenv("DMINDEX_SCAN1_ROUTE_DIAG");
      return v && std::string_view(v) == "1";
    }();
    client.stats.compact_route_sample =
        route_diag && token.sampled && phase == "scan" && length == 1;
    client.stats.ds_sample = d.ds_shadow_diagnostics && d.cfg.options.layout.delta_ds12 &&
                             token.sampled && phase == "scan";
    client.stats.put_api_profile.requested = kind == 0 && token.sampled;
    client.stats.put_api_profile.completed_sample = false;
    if (compact_track)
      compact_begin_ns = index_bench::tree_group::perf_wall_ns();
    return token;
  };
  auto sample_finish = [&](auto &token) {
    uint64_t end = compact_track ? index_bench::tree_group::perf_wall_ns() : 0;
    bool sampled = token.sampled;
    sampler.finish(token);
    if (sampled && client.stats.put_api_profile.completed_sample) {
      auto &profile = client.stats.put_api_profile;
      require(!d.operation_samples[source].empty() && d.operation_samples[source].back().kind == 0,
              "Put bucket matches existing API sample");
      auto &bucket = profile.buckets[profile.last_bucket];
      ++bucket.api_samples;
      bucket.api_wall_ns += d.operation_samples[source].back().ns;
      profile.completed_sample = false;
    }
    if (compact_track) {
      const auto &o = client.stats.last_compact_query;
      auto c = unsigned(o.query_class);
      require(o.classified && c >= 1 && c <= 3, "compact native category unresolved");
      auto &a = d.compact_classes[source][c];
      ++a.ops;
      a.full_elapsed_ns += end - compact_begin_ns;
      a.meta_hits += o.meta_hits;
      a.meta_misses += o.meta_misses;
      a.speculative += o.speculative;
      a.deviated += o.candidate_deviated;
      a.observed_rank += o.speculative && o.rank_observed;
      a.b_get_key_checks += o.b_get_key_checks;
      a.b_get_rank_calls += o.b_get_rank_calls;
      a.b_get_processing_ns += o.b_get_processing_ns;
      a.repair_queries += o.repair_stages > 0;
      a.repair_stages += o.repair_stages;
      a.repair_bytes += o.repair_bytes;
      a.payload_stages += o.payload_stages;
      a.payload_wait_ns += o.first_payload_wait_ns;
      a.repair_wait_ns += o.repair_wait_ns;
      a.logical_base_bytes += o.logical_base_bytes;
      a.logical_delta_bytes += o.logical_delta_bytes;
      for (unsigned p = 0; p < 7; ++p) {
        a.reads[p] += d.ios[source]->stats.by[p].reads - compact_reads[p];
        a.read_bytes[p] += d.ios[source]->stats.by[p].read_bytes - compact_bytes[p];
      }
      if (sampled) {
        auto observed = o;
        if (client.stats.compact_route_sample) {
          observed.diagnostic_upper_reads = d.ios[source]->stats.by[0].reads - compact_reads[0];
          observed.diagnostic_upper_bytes =
              d.ios[source]->stats.by[0].read_bytes - compact_bytes[0];
        }
        d.compact_sample_observations[source].push_back(std::move(observed));
      }
      if (client.stats.ds_sample) {
        using D = ClientStats::DSStats;
        auto &v = client.stats.ds.v;
        ++v[D::ShadowQuerySamples];
        for (unsigned p = 0; p < 7; ++p) {
          v[D::ShadowQueryReadRequests] += d.ios[source]->stats.by[p].reads - compact_reads[p];
          v[D::ShadowQueryReadBytes] += d.ios[source]->stats.by[p].read_bytes - compact_bytes[p];
        }
      }
      client.stats.ds_sample = false;
      client.stats.compact_route_sample = false;
    }
    if (d.ios[source]->fine_active)
      d.ios[source]->stats.fine_active_wall_ns += d.ios[source]->fine_wall_accum +
                                                  index_bench::tree_group::perf_wall_ns() -
                                                  d.ios[source]->fine_wall_mark;
    d.ios[source]->fine_active = false;
  };
  if (d.cfg.fine_perf) {
    std::array<uint64_t, 17> timings;
    for (auto &t : timings) {
      auto a = index_bench::tree_group::perf_wall_ns();
      t = index_bench::tree_group::perf_wall_ns() - a;
    }
    std::sort(timings.begin(), timings.end());
    d.wall_clock_floor[source] = timings[8];
  }
  index_test::TraceScratch scratch;
  const auto value_for = [&](uint64_t logical, std::string_view key) {
    if (!d.dataintegrity_value)
      return tt::owned(tt::trace_value(scratch, logical));
    std::string value(d.cfg.value_bytes, '\0');
    if (d.e_fixed_keys && tt::input::input_dictionary) {
      const auto canonical_key = dmindex::replay::official_ycsb::key(logical);
      dmindex::replay::official_ycsb::fill_dataintegrity_value(value.data(), value.size(),
                                                               canonical_key);
    } else {
      dmindex::replay::official_ycsb::fill_dataintegrity_value(value.data(), value.size(), key);
    }
    return value;
  };
  const auto partition = phase_partition(d, phase);
  const auto local_before = [&](uint64_t global) {
    return partition.source_prefix(global, source);
  };
  const uint64_t local_begin = local_before(global_begin);
  const uint64_t local_end = local_before(global_begin + global_count);
  const auto &records = stream.generator.records();
  require(local_begin <= local_end && (e_final || local_end <= records.size()),
          "trace segment exceeds source records");
  uint64_t done = 0;
  if (!d.diagnostic_action.empty()) {
    auto &v = d.diagnostic[source];
    const auto &action = d.diagnostic_action;
    if (!v.client) {
      v.client = std::make_unique<range_node::EntryClient>(
          *d.ios[source], *d.index->arenas.at(partition.global_id(source)), d.cfg.options.layout,
          index_bench::art8::local(d.index->upper.root()),
          d.index->upper.prefix_backend().navigation_cache_for_model(), d.index->direct_meta.get(),
          nullptr, d.index->upper.prefix_backend().node_array_cache_for_model());
      v.client->read_phase(true); /* explicitly frozen Base-only diagnostic */
    }
    if (action == "prepare") {
      v.plans.clear();
      v.hit_results.clear();
      v.miss_results.clear();
      v.fixture.reset();
      if (d.diagnostic_continuous)
        v.plans.reserve(local_end - local_begin);
      for (uint64_t i = local_begin; i < local_end; ++i) {
        if (d.diagnostic_continuous && ((i - local_begin) % 8192 == 0))
          require(diagnostic_mem_available() >= 8ULL * 1024 * 1024 * 1024,
                  "continuous preparation memory reserve below8GiB");
        auto key = tt::owned(tt::trace_key(scratch, stream, records[i]));
        v.plans.push_back(co_await v.client->diagnostic_prepare(std::move(key), length));
      }
      if (!d.diagnostic_continuous && !d.diagnostic_limited_cache)
        v.fixture = range_node::EntryClient::diagnostic_fixture(v.plans);
      if (!d.diagnostic_continuous) {
        v.hit_results.resize(v.plans.size());
        v.miss_results.resize(v.plans.size());
        if (d.diagnostic_slow_ns)
          v.slow.reserve(8);
      }
    } else if (d.diagnostic_continuous) {
      require(action == "continuous_warm" || action == "continuous_query" ||
                  action == "continuous_verify",
              "continuous query action");
      require(d.diagnostic_limited_cache && v.plans.size() == local_end - local_begin,
              "continuous plan count/binding");
      const bool timed_query = action == "continuous_query";
      v.calls = v.hits = v.empty_skips = v.returned = v.verified = 0;
      auto wall_ns = []() {
        return uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now().time_since_epoch())
                            .count());
      };
      auto cpu_ns = []() {
        timespec t{};
        require(clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t) == 0, "continuous CPU clock");
        return uint64_t(t.tv_sec) * 1000000000 + uint64_t(t.tv_nsec);
      };
      QueryHardware::Count cb{}, rb{};
      uint64_t cpu_begin = 0;
      if (timed_query) {
        require(query_hardware && query_hardware->expected, "continuous hardware collection");
        cb = QueryHardware::read(query_hardware->cycles);
        rb = QueryHardware::read(query_hardware->reference);
        query_hardware->continuous_begin();
        cpu_begin = cpu_ns();
        v.worker_tid = uint64_t(::syscall(SYS_gettid));
        v.first_query_done = v.first_result_stored = v.last_query_done = 0;
      }
      const auto loop_begin = std::chrono::steady_clock::now();
      if (timed_query) {
        d.source_begin[source] = loop_begin;
        v.first_query_begin =
            std::chrono::duration_cast<std::chrono::nanoseconds>(loop_begin.time_since_epoch())
                .count();
      }
      for (size_t i = 0; i < v.plans.size(); ++i) {
        auto sample = sample_begin(local_begin + i, 2);
        {
          auto result =
              co_await v.client->diagnostic_execute(v.plans[i], *d.diagnostic_limited_cache, false,
                                                    v.calls, true, &v.hits, &v.empty_skips);
          v.returned += result.size();
          if (!timed_query) {
            try {
              range_node::EntryClient::diagnostic_verify(v.plans[i], result, result);
            } catch (...) {
              auto hex = [](std::string_view x) {
                static constexpr char chars[] = "0123456789abcdef";
                std::string out;
                out.reserve(x.size() * 2);
                for (uint8_t c : x) {
                  out.push_back(chars[c >> 4]);
                  out.push_back(chars[c & 15]);
                }
                return out;
              };
              std::osyncstream(std::cerr)
                  << "continuous_query_mismatch cn=" << d.cfg.cn_id << " source=" << source
                  << " sequence=" << (local_begin + i) << " window=" << d.continuous_window
                  << " query_hex=" << hex(v.plans[i].key)
                  << " expected_count=" << v.plans[i].expected.size()
                  << " actual_count=" << result.size() << " expected_first_hex="
                  << (v.plans[i].expected.empty() ? "none" : hex(v.plans[i].expected[0].key))
                  << " actual_first_hex=" << (result.empty() ? "none" : hex(result[0].key)) << "\n";
              throw;
            }
            ++v.verified;
          }
        } // Normal result destruction is inside the operation loop; no retained output array.
        sample_finish(sample);
        if (timed_query) {
          if (!i)
            v.first_query_done = v.first_result_stored = wall_ns();
          if (i + 1 == v.plans.size())
            v.last_query_done = wall_ns();
          query_hardware->continuous_complete();
        }
      }
      const auto loop_end = std::chrono::steady_clock::now();
      if (timed_query) {
        d.source_end[source] = loop_end;
        v.loop_body_end =
            std::chrono::duration_cast<std::chrono::nanoseconds>(loop_end.time_since_epoch())
                .count();
        v.thread_cpu_ns = cpu_ns() - cpu_begin;
        v.hw_cycles = QueryHardware::delta(cb, QueryHardware::read(query_hardware->cycles));
        v.hw_reference = QueryHardware::delta(rb, QueryHardware::read(query_hardware->reference));
      }
    } else if (action == "verify") {
      auto &got =
          d.diagnostic_independent_results && (d.diagnostic_guard_variant == "phase_guard" ||
                                               d.diagnostic_guard_variant == "repeat_b")
              ? v.miss_results
              : v.hit_results;
      for (size_t i = 0; i < v.plans.size(); ++i)
        range_node::EntryClient::diagnostic_verify(
            v.plans[i], got[i], d.diagnostic_limited_cache ? got[i] : v.miss_results[i]);
    } else {
      bool hit = action == "hit";
      bool limited = action == "limited" || action == "limited_warm";
      require(hit || action == "miss" || limited, "unknown diagnostic action");
      v.calls = v.hits = v.empty_skips = v.returned = 0;
      const bool endpoints =
          d.sample_phase && action == "limited" && !d.diagnostic_guard_variant.empty();
      auto wall_ns = []() {
        return uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now().time_since_epoch())
                            .count());
      };
      auto cpu_ns = []() {
        timespec t{};
        if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t))
          throw std::runtime_error("thread CPU clock failed");
        return uint64_t(t.tv_sec) * 1000000000 + uint64_t(t.tv_nsec);
      };
      QueryHardware::Count hw_cb{}, hw_rb{};
      if (endpoints && query_hardware && query_hardware->cycles >= 0) {
        hw_cb = QueryHardware::read(query_hardware->cycles);
        hw_rb = QueryHardware::read(query_hardware->reference);
      }
      auto &saved_results =
          (d.diagnostic_independent_results && (d.diagnostic_guard_variant == "phase_guard" ||
                                                d.diagnostic_guard_variant == "repeat_b"))
              ? v.miss_results
              : ((hit || limited) ? v.hit_results : v.miss_results);
      v.stage_totals = {};
      v.query_ns = v.store_ns = 0;
      uint64_t cpu_start = 0;
      const bool slow_audit = endpoints && d.diagnostic_slow_ns;
      v.slow.clear();
      v.slow_count = 0;
      v.worker_tid = uint64_t(::syscall(SYS_gettid));
      if (endpoints) {
        v.first_query_begin = v.first_query_done = v.first_result_stored = v.last_query_done =
            v.loop_body_end = 0;
        cpu_start = cpu_ns();
        v.first_query_begin = wall_ns();
      }
      for (size_t i = 0; i < v.plans.size(); ++i) {
        auto query_start = slow_audit ? wall_ns() : uint64_t(0);
        range_node::EntryClient::DiagnosticTiming detail;
        auto meta_before =
            slow_audit ? d.ios[source]->stats.by[size_t(Purpose::Directory)].reads : 0;
        auto base_before = slow_audit ? d.ios[source]->stats.by[size_t(Purpose::Base)].reads : 0;
        auto sample = sample_begin(local_begin + i, 2);
        auto result = co_await v.client->diagnostic_execute(
            v.plans[i], limited ? *d.diagnostic_limited_cache : *v.fixture, hit, v.calls, limited,
            &v.hits, &v.empty_skips, slow_audit ? &detail : nullptr);
        sample_finish(sample);
        v.returned += result.size();
        auto query_done = slow_audit ? wall_ns() : uint64_t(0);
        if (endpoints && i == 0)
          v.first_query_done = wall_ns();
        if (endpoints && i + 1 == v.plans.size())
          v.last_query_done = wall_ns();
        saved_results[i] = std::move(result);
        if (endpoints && i == 0)
          v.first_result_stored = wall_ns();
        if (slow_audit) {
          auto stored = wall_ns();
          v.query_ns += query_done - query_start;
          v.store_ns += stored - query_done;
          v.stage_totals.lookup_ns += detail.lookup_ns;
          v.stage_totals.wire_alloc_ns += detail.wire_alloc_ns;
          v.stage_totals.meta_wait_ns += detail.meta_wait_ns;
          v.stage_totals.meta_build_ns += detail.meta_build_ns;
          v.stage_totals.publish_ns += detail.publish_ns;
          v.stage_totals.context_ns += detail.context_ns;
          v.stage_totals.read_ns += detail.read_ns;
          if (stored - query_start >= d.diagnostic_slow_ns) {
            ++v.slow_count;
            if (v.slow.size() < 8)
              v.slow.push_back(
                  {local_begin + i, query_start, query_done, stored,
                   d.ios[source]->stats.by[size_t(Purpose::Directory)].reads - meta_before,
                   d.ios[source]->stats.by[size_t(Purpose::Base)].reads - base_before, detail});
          }
        }
      }
      if (endpoints) {
        v.loop_body_end = wall_ns();
        v.thread_cpu_ns = cpu_ns() - cpu_start;
        v.hw_cycles = v.hw_reference = 0;
        if (query_hardware && query_hardware->cycles >= 0) {
          v.hw_cycles = QueryHardware::delta(hw_cb, QueryHardware::read(query_hardware->cycles));
          v.hw_reference =
              QueryHardware::delta(hw_rb, QueryHardware::read(query_hardware->reference));
        }
      }
    }
    co_return local_end - local_begin;
  }

  const auto debug_start = d.cfg.debug_progress_all ? std::chrono::steady_clock::now()
                                                    : std::chrono::steady_clock::time_point{};
  auto debug_emit = [&](bool finished) {
    const auto live = d.index->cache.live_counters();
    IoCounters total{};
    for (const auto &p : d.ios[source]->stats.by) {
      total.reads += p.reads;
      total.writes += p.writes;
      total.atomics += p.atomics;
      total.read_bytes += p.read_bytes;
      total.completions += p.completions;
    }
    const auto &s = client.stats;
    std::osyncstream out(std::cerr);
    out << "source_live phase=" << phase << " source=" << source << " completed=" << done
        << " source_total=" << local_end - local_begin << " finished=" << finished << " elapsed_s="
        << std::chrono::duration<double>(std::chrono::steady_clock::now() - debug_start).count()
        << " counters_scope=source_lifetime reads=" << total.reads << " writes=" << total.writes
        << " atomics=" << total.atomics << " read_bytes=" << total.read_bytes
        << " completions=" << total.completions << " reservations=" << s.reservations
        << " rejected=" << s.failed_reservations << " rebuilds=" << s.rebuilds
        << " splits=" << s.extent_splits << " arena_allocated_bytes="
        << d.index->arenas[partition.global_id(source)]->allocated_bytes
        << " state_waits=" << s.state_waits << " redirects=" << s.redirects
        << " cache_atomic_noncoherent=1 upper_live=" << live.upper_live_bytes
        << " directory_live=" << live.directory_live_bytes << " evictions=" << live.evictions
        << " directory_evictions=" << live.directory_evictions
        << " terminal_ref_updates=" << live.terminal_ref_updates
        << " terminal_ref_skipped=" << live.terminal_ref_skipped
        << " retired_estimated=" << live.retired_or_unpublished_estimate << "\n";
    if (load && !s.put_latency_samples.empty()) {
      const auto &p = s.put_latency_samples.back();
      out << "source_sample phase=" << phase << " source=" << source
          << " sequence=" << p.request_sequence << " sample_kind=put e2e_ns=" << p.e2e_ns
          << " upper_ns=" << p.upper_await_ns << " reserve_ns=" << p.reserve_await_ns
          << " write_ns=" << p.record_write_await_ns << " maintenance_ns=" << p.maintenance_await_ns
          << " wait_progress_ns=" << p.wait_progress_await_ns << "\n";
    } else if (!load && !s.get_latency_samples.empty()) {
      const auto &p = s.get_latency_samples.back();
      out << "source_sample phase=" << phase << " source=" << source
          << " sequence=" << p.request_sequence << " sample_kind=get e2e_ns=" << p.e2e_ns
          << " upper_ns=" << p.upper_await_ns << " range_lookup_ns=" << p.range_lookup_ns
          << " context_ns=" << p.context_await_ns
          << " directory_lookup_ns=" << p.directory_lookup_ns
          << " payload_ns=" << p.payload_await_ns << " local_parse_ns=" << p.local_parse_ns << "\n";
    }
    out << std::flush;
  };
  const bool observe_full =
      d.full_scan_observe && d.sample_phase && (phase == "scan" || phase == "get");
  const bool observe_frequency = observe_full && d.cpu_frequency_sample_ops != 0;
  if (observe_full) {
    if (observe_frequency) {
      require(query_hardware && query_hardware->expected, "fullScan frequency binding");
      query_hardware->continuous_begin();
    }
    d.source_begin[source] = std::chrono::steady_clock::now();
  }
  auto *e_learning = e_mixed ? d.dpu_base_learning.get() : nullptr;
  const auto e_base_metrics = [&]() -> DpuBaseLearning::Metrics {
    const auto &s = d.ios[source]->stats;
    const auto &c = client.ra_coverage;
    return {d.e_scans[source],
            s.dpu_base_candidates,
            s.dpu_base_no_copy,
            s.dpu_base_stale_copy,
            s.dpu_base_no_saving,
            s.dpu_base_reads + s.dpu_base_reuse_hits,
            s.dpu_base_queries,
            s.dpu_base_extra_matches,
            s.dpu_base_extra_selected,
            c.ordinary,
            c.splits,
            c.migrations,
            e_learning->sources[source].ordered_scan_hits,
            s.dpu_ordered_delta_reads,
            s.dpu_delta_reuse.ordered_hits,
            s.dpu_ordered_delta_tail_reads};
  };
  unsigned e_next_boundary = 1;
  uint64_t e_boundary_end = (local_end - local_begin + 3) / 4;
  if (e_learning)
    e_learning->sources[source].e_boundaries[0] = e_base_metrics();
  const bool e_replica_gate = e_learning && !d.e_oracle.empty();
  const auto heat_operations =
      e_learning ? e_learning->heat_operations : DpuHotScanLearning::period;
  const auto e_training_end = std::min<uint64_t>(
      heat_operations, e_replica_gate ? std::max<uint64_t>(1, (local_end - local_begin) / 8)
                                      : local_end - local_begin);
  const bool e_renew = e_learning && e_learning->renew;
  const bool e_miss_refill = e_renew && e_learning->refill_misses;
  constexpr uint64_t miss_refill_stride = 128;
  const auto e_renew_begin = (local_end - local_begin + (e_miss_refill ? 3 : 0)) / 4;
  const auto e_renew_end = e_miss_refill
                               ? (local_end - local_begin + 1) / 2
                               : std::min(local_end - local_begin, e_renew_begin + e_training_end);
  const bool e_second_batch = e_renew && e_learning->renewal_batches == 2;
  const auto e_second_end = (3 * (local_end - local_begin) + 3) / 4;
  for (uint64_t local = local_begin; local < local_end; ++local) {
    if (e_final) {
      const auto logical = partition.global_id(source) + local * partition.global_sources();
      require(logical < d.e_final_records, "E final verify domain");
      const auto key = tt::key27(logical);
      auto got = co_await client.get(key);
      require(got && *got == value_for(logical, key), "E final Get full-value mismatch");
      ++done;
      continue;
    }
    if (e_mixed && d.e_point_replay &&
        records[local].op_type != uint8_t(ycsb_trace::OpType::Insert)) {
      using Op = ycsb_trace::OpType;
      const auto &record = records[local];
      const auto operation = static_cast<Op>(record.op_type);
      require(!d.aborted.load(), "another source failed");
      const auto key = tt::key27(record.keynum);
      auto expected = value_for(record.keynum, key);
      if (operation == Op::Update) {
        auto sample = sample_begin(local, 0);
        co_await client.put(key, std::move(expected));
        sample_finish(sample);
        ++d.e_updates[source];
      } else {
        require(operation == Op::Read, "Point replay operation");
        auto sample = sample_begin(local, 1);
        const auto got = co_await client.get(key);
        sample_finish(sample);
        require(got && *got == expected, "Point replay Get value");
        ++d.e_gets[source];
      }
      ++done;
      continue;
    }
    if (e_mixed) {
      const auto &record = records[local];
      require(!d.aborted.load(), "another source failed");
      auto &words = *d.words[source];
      auto &io = *d.ios[source];
      auto &coordination = d.e_coordination[source];
      const auto e_offset = local - local_begin;
      const bool sample_scan = record.op_type == uint8_t(ycsb_trace::OpType::Scan) &&
                               ((e_offset + source * 257) & 4095u) == 0;
      const auto segment_start = sample_scan ? dmindex::rdma_observation::now_ns() : 0;
      uint64_t api_end = 0;
      auto *access_audit = io.base_access_audit;
      if (access_audit)
        access_audit->operation = uint32_t(e_offset);
      if (io.ordered_delta_demand)
        io.ordered_delta_demand->operation = uint32_t(e_offset);
      const unsigned renewal_gate_batch =
          e_offset == e_renew_end ? 1 : (e_second_batch && e_offset == e_second_end ? 2 : 0);
      const bool renewal_gate = e_replica_gate && e_renew && renewal_gate_batch;
      const bool delta_refresh_gate =
          e_replica_gate && e_learning->delta_refresh && e_offset == (local_end - local_begin) / 2;
      const bool delta_rolling_gate = e_replica_gate && e_learning->delta_rolling &&
                                      e_offset == 3 * (local_end - local_begin) / 4;
      if (e_replica_gate && (e_offset == e_training_end || renewal_gate || delta_refresh_gate ||
                             delta_rolling_gate)) {
        const auto waiting_initial = [&] {
          return e_offset == e_training_end && !e_learning->ready.load(std::memory_order_acquire);
        };
        const auto waiting_base = [&] {
          return renewal_gate &&
                 e_learning->renewal_installed.load(std::memory_order_acquire) < renewal_gate_batch;
        };
        const auto waiting_delta = [&] {
          return ((delta_refresh_gate || delta_rolling_gate) &&
                  !e_learning->delta_refresh_installed.load(std::memory_order_acquire)) ||
                 (delta_rolling_gate &&
                  e_learning->delta_revision.load(std::memory_order_acquire) < 3);
        };
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (waiting_initial() || waiting_base() || waiting_delta()) {
          require(std::chrono::steady_clock::now() < deadline, "E DPU gate publication deadline");
          if (renewal_gate)
            e_learning->sources[source].base_quiescent.store(
                e_learning->retire_installed.load(std::memory_order_acquire),
                std::memory_order_release);
          if (source == 0 && waiting_initial()) {
            co_await advance_dpu_base_learning(d, e_offset);
          } else if (source == 0 && waiting_base()) {
            co_await advance_dpu_base_renewal(d);
          } else if (source == e_learning->delta_control_source && waiting_delta()) {
            co_await advance_dpu_rank_credit(d);
            co_await advance_dpu_ordered_delta_refresh(d);
          } else {
            co_await io.pause();
          }
        }
      }
      if (record.op_type == uint8_t(ycsb_trace::OpType::Insert)) {
        auto sample = sample_begin(local, 0);
        auto logical = record.keynum;
        if (!d.e_fixed_keys)
          logical = d.cfg.records + (co_await EVisibility::reserve(words, coordination));
        auto key = tt::key27(logical);
        auto value = value_for(logical, key);
        co_await client.put(std::move(key), std::move(value));
        if (!d.e_fixed_keys)
          co_await EVisibility::acknowledge(words, logical - d.cfg.records, coordination);
        sample_finish(sample);
        ++d.e_inserts[source];
      } else {
        auto sample = sample_begin(local, 2);
        uint64_t acknowledged = 0;
        auto logical = record.keynum;
        if (!d.e_fixed_keys) {
          ++coordination.prefix_reads;
          acknowledged = co_await words.load(EVisibility::prefix);
          require(acknowledged <= EVisibility::capacity, "E prefix bound");
          logical = dmindex::replay::official_ycsb::scan_start(
              record.keynum, d.cfg.records + acknowledged,
              dmindex::replay::official_ycsb::predicted_items(d.cfg.records, d.cfg.get_queries));
        }
        const auto key = tt::key27(logical);
        if (access_audit) {
          require(logical <= UINT32_MAX && record.scan_len > 0 && record.scan_len <= UINT8_MAX,
                  "Base access audit key/length bounds");
          access_audit->key = uint32_t(logical);
          access_audit->scan_len = uint8_t(record.scan_len);
        }
        const bool collect_replica_heat = e_learning && !io.bypass_scan_replicas(record.scan_len);
        if (collect_replica_heat) {
          auto &state = e_learning->sources[source];
          if (state.first_active == UINT64_MAX &&
              e_learning->ready.load(std::memory_order_acquire)) {
            state.first_active = e_offset;
            state.hits_before_active = io.stats.dpu_base_queries;
            state.read_B_before_active = online_base_read_bytes(io.stats);
          }
          const bool sampled =
              e_offset % DpuHotScanLearning::stride == source % DpuHotScanLearning::stride;
          if (e_offset < e_training_end && (sampled || e_learning->full_heat))
            for (unsigned mn = 0; mn < io.dpu_mn_count; ++mn)
              io.dpu_base_capture[mn] = &state.samples[mn];
          const bool observe_refill =
              e_miss_refill ? e_offset % miss_refill_stride == source % miss_refill_stride
                            : sampled;
          if (observe_refill && e_renew && e_offset >= e_renew_begin &&
              e_offset < (e_second_batch ? e_second_end : e_renew_end))
            io.dpu_base_capture[0] = &state.renewal[e_offset >= e_renew_end].samples;
          client.ra_coverage.ordered_delta_interval = 4 * e_offset / (local_end - local_begin);
        }
        const auto previous_visits = access_audit ? access_audit->visits.size() : 0;
        const bool check_short_direct = e_replica_gate && io.bypass_scan_replicas(record.scan_len);
        const auto access_before = check_short_direct
                                       ? io.stats.scan_replica
                                       : index_bench::tree_group::ScanReplicaAccess{};
        const auto base_before = check_short_direct ? io.stats.dpu_base_reads : 0;
        const auto ordered_before = io.stats.dpu_ordered_delta_reads +
                                    io.stats.dpu_delta_reuse.ordered_hits +
                                    io.stats.dpu_packed_delta_reads;
        const bool compare_shape = sample_scan && d.observe_cq_resumes;
        ScanReadShape before;
        if (compare_shape) {
          before.sequence = local;
          before.meta_hits = io.stats.d1.meta_hits;
          before.meta_misses = io.stats.d1.meta_misses;
          for (size_t i = 0; i < before.reads.size(); ++i) {
            before.reads[i] = uint32_t(io.stats.by[i].reads);
            before.bytes[i] = uint32_t(io.stats.by[i].read_bytes);
          }
        }
        const auto api_start = sample_scan ? dmindex::rdma_observation::now_ns() : 0;
        auto rows = co_await client.scan(key, record.scan_len, ScanMode::Sequential);
        if (sample_scan) {
          api_end = dmindex::rdma_observation::now_ns();
          auto &sample = d.e_scan_segments[source];
          ++sample.samples;
          sample.before_api_ns += api_start - segment_start;
          sample.api_ns += api_end - api_start;
        }
        if (compare_shape) {
          before.api_ns = api_end - api_start;
          before.meta_hits = io.stats.d1.meta_hits - before.meta_hits;
          before.meta_misses = io.stats.d1.meta_misses - before.meta_misses;
          for (size_t i = 0; i < before.reads.size(); ++i) {
            before.reads[i] = uint32_t(io.stats.by[i].reads) - before.reads[i];
            before.bytes[i] = uint32_t(io.stats.by[i].read_bytes) - before.bytes[i];
          }
          d.scan_read_shapes[source].push_back(before);
        }
        const auto ordered_after = io.stats.dpu_ordered_delta_reads +
                                   io.stats.dpu_delta_reuse.ordered_hits +
                                   io.stats.dpu_packed_delta_reads;
        if (check_short_direct)
          require(io.stats.scan_replica == access_before &&
                      io.stats.dpu_base_reads == base_before && ordered_after == ordered_before,
                  "Short Scan touched a DPU replica");
        if (collect_replica_heat && ordered_after > ordered_before)
          ++e_learning->sources[source].ordered_scan_hits;
        if (access_audit)
          require(access_audit->visits.size() > previous_visits, "Base access audit missing Scan");
        io.dpu_base_capture = {};
        sample_finish(sample);
        require(!rows.empty() && rows.size() <= record.scan_len && rows.front().key == key,
                "E Scan must begin at acknowledged key");
        require(rows.front().value == value_for(logical, key), "E Scan start value mismatch");
        for (size_t i = 1; i < rows.size(); ++i)
          require(rows[i - 1].key < rows[i].key && rows[i].value.size() == d.cfg.value_bytes,
                  "E Scan order/value width");
        if (!d.e_oracle.empty()) {
          auto allocated = d.e_trace_insert_count;
          if (!d.e_fixed_keys)
            allocated = co_await words.load(EVisibility::next);
          auto it = std::lower_bound(d.e_oracle.begin(), d.e_oracle.end(), key,
                                     [](auto &row, const std::string &k) { return row.first < k; });
          size_t pos = 0;
          for (; it != d.e_oracle.end() && pos < rows.size(); ++it) {
            if (it->first == rows[pos].key) {
              require(it->second < d.cfg.records + allocated, "E Scan unexpected key");
              require(rows[pos].value == value_for(it->second, it->first),
                      "E Scan full value mismatch");
              ++pos;
            } else {
              require(it->first < rows[pos].key && it->second >= d.cfg.records + acknowledged,
                      "E Scan omitted an already acknowledged key");
            }
          }
          require(pos == rows.size(), "E Scan unknown key");
          if (rows.size() < record.scan_len)
            for (; it != d.e_oracle.end(); ++it)
              require(it->second >= d.cfg.records + acknowledged, "E Scan truncated known suffix");
        }
        ++d.e_scans[source];
      }
      if (e_learning) {
        if (e_learning->recycle) {
          auto &quiescent = e_learning->sources[source].base_quiescent;
          const unsigned batch = e_offset + 1 == local_end - local_begin
                                     ? UINT32_MAX
                                     : e_learning->retire_installed.load(std::memory_order_acquire);
          if (batch != quiescent.load(std::memory_order_relaxed))
            quiescent.store(batch, std::memory_order_release);
        }
        if (e_learning->delta_rolling) {
          // This source holds no pointers or READs from an earlier operation.
          auto &state = e_learning->sources[source];
          const auto finished = e_offset + 1 == local_end - local_begin;
          const auto revision =
              finished ? UINT32_MAX : e_learning->delta_revision.load(std::memory_order_acquire);
          if (revision != state.delta_quiescent.load(std::memory_order_relaxed)) {
            if (e_learning->admit_delta_successors) {
              const unsigned slot = revision & 1u;
              if (finished) {
                io.dpu_delta_successors = nullptr;
              } else if (state.successor_revisions[slot] != revision) {
                auto &samples = state.delta_successors[slot];
                samples.ranges.clear();
                samples.dropped = 0;
                state.successor_revisions[slot] = revision;
                io.dpu_delta_successors = &samples;
              }
            }
            state.delta_quiescent.store(revision, std::memory_order_release);
          }
        }
        if (e_offset + 1 == e_training_end)
          e_learning->sources[source].ready.store(true, std::memory_order_release);
        const bool after_first = e_offset + 1 == e_renew_end;
        if (e_renew && (after_first || (e_second_batch && e_offset + 1 == e_second_end))) {
          auto &reports = e_learning->sources[source].renewal;
          io.dpu_base_successors = after_first && e_second_batch ? &reports[1].samples : nullptr;
          io.dpu_base_retirements = after_first && e_second_batch ? &reports[1].retired : nullptr;
          reports[after_first ? 0 : 1].ready.store(true, std::memory_order_release);
        }
        if (source == 0 && (e_offset + 1) % 1024 == 0) {
          const auto started = dmindex::rdma_observation::now_ns();
          if (!e_learning->installed_after)
            co_await advance_dpu_base_learning(d, e_offset + 1);
          else if (e_renew) {
            const auto installed = e_learning->renewal_installed.load(std::memory_order_relaxed);
            if (installed < e_learning->renewal_batches &&
                e_offset + 1 >= (installed ? e_second_end : e_renew_end))
              co_await advance_dpu_base_renewal(d);
          }
          if ((e_offset + 1) % 2048 == 0)
            co_await advance_dpu_rank_credit(d);
          auto &sample = d.e_scan_segments[source];
          ++sample.base_control_calls;
          sample.base_control_ns += dmindex::rdma_observation::now_ns() - started;
        }
        if (source == e_learning->delta_control_source && e_learning->delta_refresh &&
            e_learning->ready.load(std::memory_order_acquire) &&
            (e_learning->delta_rolling
                 ? (e_offset + 1) % 2048 == 0
                 : (e_offset + 1) % 8192 == 0 &&
                       !e_learning->delta_refresh_installed.load(std::memory_order_relaxed))) {
          const auto started = dmindex::rdma_observation::now_ns();
          co_await advance_dpu_ordered_delta_refresh(d);
          auto &sample = d.e_scan_segments[source];
          ++sample.delta_control_calls;
          sample.delta_control_ns += dmindex::rdma_observation::now_ns() - started;
        }
        while (e_next_boundary <= 4 && e_offset + 1 >= e_boundary_end) {
          e_learning->sources[source].e_boundaries[e_next_boundary] = e_base_metrics();
          ++e_next_boundary;
          e_boundary_end = (e_next_boundary * (local_end - local_begin) + 3) / 4;
        }
      }
      if (sample_scan)
        d.e_scan_segments[source].after_api_ns += dmindex::rdma_observation::now_ns() - api_end;
      ++done;
      continue;
    }
    const auto &record = records[local];
    require(!d.aborted.load(), "another source failed");
    auto key = full && tt::input_official_e ? tt::key27(record.keynum)
                                            : tt::owned(tt::trace_key(scratch, stream, record));
    if (d.synthetic_global_absent && !load && !full && !warm && !mixed) {
      if (!d.cfg.key_dictionary.empty() && (record.keynum & 1)) {
        key.resize(std::max<size_t>(1, key.size() / 2));
      }
      key.push_back(char(0));
    }
    uint64_t scan_check_first = record.keynum;
    if (d.synthetic_global_absent && scan && verify) {
      auto &dict = index_bench::tree_group::unified_trace_test::input_dictionary;
      if (dict) {
        uint64_t lo = 0, hi = d.cfg.records;
        while (lo < hi) {
          auto mid = lo + (hi - lo) / 2;
          if (dict->key(mid) < key)
            lo = mid + 1;
          else
            hi = mid;
        }
        scan_check_first = lo;
      } else
        scan_check_first = record.keynum + 1;
    }
    if (mixed) {
      require(d.cfg.options.layout.art8_mode && key.size() == 27,
              "mixed canary requires ART8 User27");
      if (partition.global_id(source) % 2 == 0) {
        auto value = tt::owned(tt::trace_value(scratch, record.keynum));
        co_await client.put(key, std::move(value));
      } else {
        auto got = co_await client.get(key);
        tt::verify_get(got, record.keynum, scratch);
        auto rows = co_await client.scan(key, 10, ScanMode::CountPlanned);
        tt::verify_scan(rows, record.keynum, d.cfg.records, 10, scratch);
        auto absent = key + std::string(1, '\0');
        require(!(co_await client.get(absent)), "mixed absent Get");
        auto next = co_await client.scan(absent, 10, ScanMode::CountPlanned);
        tt::verify_scan(next, record.keynum + 1, d.cfg.records, 10, scratch);
      }
    } else if (load) {
      auto value = value_for(record.keynum, key);
      auto sample = sample_begin(local, 0);
      co_await client.put(std::move(key), std::move(value));
      sample_finish(sample);
    } else if (scan) {
      std::string failure_query;
      if (verify)
        failure_query = key;
      auto sample = sample_begin(local, 2);
      auto *base_learning = phase == "scan" ? d.dpu_base_learning.get() : nullptr;
      auto &io = *d.ios[source];
      const bool collect_replica_heat = !io.bypass_scan_replicas(length);
      if (base_learning && collect_replica_heat) {
        auto &state = base_learning->sources[source];
        if (state.first_active == UINT64_MAX &&
            base_learning->any_view.load(std::memory_order_acquire)) {
          state.first_active = local;
          state.hits_before_active = io.stats.dpu_base_queries;
          state.read_B_before_active = online_base_read_bytes(io.stats);
        }
        if (local < DpuHotScanLearning::period &&
            local % DpuHotScanLearning::stride == source % DpuHotScanLearning::stride)
          for (unsigned mn = 0; mn < io.dpu_mn_count; ++mn)
            io.dpu_base_capture[mn] = &state.samples[mn];
      }
      auto result = co_await client.scan(std::move(key), length, mode);
      sample_finish(sample);
      if (base_learning) {
        io.dpu_base_capture = {};
        if (local + 1 == DpuHotScanLearning::period)
          base_learning->sources[source].ready.store(true, std::memory_order_release);
        if (source == 0 && (local + 1) % 1024 == 0 && !base_learning->installed_after)
          co_await advance_dpu_base_learning(d, local + 1);
      }
      if (d.dpu_hot_learning && phase == "scan") {
        if (collect_replica_heat)
          d.dpu_hot_learning->observe(source, local, record.keynum);
        if (source == 0 && (local + 1) % 1024 == 0 && d.dpu_hot_learning->active < DpaHotScanRounds)
          co_await advance_dpu_scan_learning(d, local + 1);
      }
      if (verify)
        try {
          tt::verify_scan(result, scan_check_first, d.cfg.records, length, scratch,
                          d.dataintegrity_value);
        } catch (const std::exception &e) {
          static std::atomic<bool> first_scan_failure{false};
          if (!first_scan_failure.exchange(true)) {
            auto hex = [](std::string_view v) {
              static constexpr char digits[] = "0123456789abcdef";
              std::string out;
              out.reserve(v.size() * 2);
              for (uint8_t c : v) {
                out += digits[c >> 4];
                out += digits[c & 15];
              }
              return out;
            };
            const auto n = std::min<uint64_t>(
                length, scan_check_first < d.cfg.records ? d.cfg.records - scan_check_first : 0);
            std::ostringstream msg;
            msg << "trace_scan_failure_detail cn=" << d.cfg.cn_id << " source=" << source
                << " global_source=" << partition.global_id(source) << " local_index=" << local
                << " keynum=" << record.keynum << " expected_first=" << scan_check_first
                << " L=" << length << " expected_count=" << n << " actual_count=" << result.size()
                << " query_hex=" << hex(failure_query) << " expected_keys_hex=";
            for (size_t i = 0; i < n; ++i)
              msg << (i ? "," : "") << hex(tt::key27(scan_check_first + i));
            msg << " actual_keys_hex=";
            for (size_t i = 0; i < result.size(); ++i)
              msg << (i ? "," : "") << hex(result[i].key);
            msg << " error=" << e.what() << "\n";
            std::cerr << msg.str() << std::flush;
          }
          throw;
        }
    } else {
      const auto e_value =
          d.dataintegrity_value && verify ? value_for(record.keynum, key) : std::string{};
      auto sample = sample_begin(local, 1);
      auto result = co_await client.get(std::move(key));
      sample_finish(sample);
      if (verify) {
        if (d.dataintegrity_value)
          require(result && *result == e_value, "E Load Get full-value mismatch");
        else if (d.synthetic_global_absent)
          require(!result, "synthetic missing Get returned a value");
        else
          tt::verify_get(result, record.keynum, scratch);
      }
    }
    ++done;
    if (observe_frequency)
      query_hardware->continuous_complete();
    // Low-frequency source progress, not a per-request timer/global counter.
    if (d.cfg.debug_progress_all && d.cfg.progress_ops && done % d.cfg.progress_ops == 0)
      debug_emit(false);
    else if (source == 0 && d.cfg.progress_ops && done % d.cfg.progress_ops == 0)
      std::osyncstream(std::cerr) << "source_progress phase=" << phase << " L=" << length
                                  << " source=0 completed=" << done
                                  << " source_total=" << local_end - local_begin << std::endl;
  }
  if (observe_full)
    d.source_end[source] = std::chrono::steady_clock::now();
  if (d.cfg.debug_progress_all)
    debug_emit(true);
  co_return done;
}
task<uint64_t> work(Driver &d, uint32_t source, std::string phase, ScanMode mode, size_t length,
                    size_t count, uint64_t global_begin) {
  try {
    if (d.control) {
      uint64_t done = 0;
      std::exception_ptr error;
      const dmindex::replay::compact::SourcePartition partition(d.cfg.num_cn, d.cfg.cn_id,
                                                                d.cfg.threads, d.cfg.coros);
      try {
        co_await d.control->start(*d.words[source], partition.global_id(source), d.control_phase);
        d.source_begin[source] = std::chrono::steady_clock::now();
        done = co_await trace_work(d, source, phase, mode, length, global_begin, count);
        if (!(d.diagnostic_continuous && d.diagnostic_action == "continuous_query") &&
            !(d.full_scan_observe && d.sample_phase && (phase == "scan" || phase == "get")))
          d.source_end[source] = std::chrono::steady_clock::now();
        // Global completion is deferred until all local source loops have joined.
      } catch (...) {
        error = std::current_exception();
      }
      if (error) {
        // Each coroutine publishes through its own ctx/scratch, never another
        // worker's active buffer. Preserve the original error if publish fails.
        try {
          co_await d.control->failed(*d.words[source], d.cfg.cn_id, d.control_phase);
        } catch (...) {
        }
        std::rethrow_exception(error);
      }
      co_return done;
    }
    if (d.cfg.trace_mode == "common")
      co_return co_await trace_work(d, source, phase, mode, length, global_begin, count);
    auto &client = *d.clients[source];
    dmindex::replay::OperationLatencySampler sampler(
        d.operation_samples[source], d.cfg.cn_id, source / d.cfg.coros, source % d.cfg.coros,
        d.sample_phase ? dmindex::replay::operation_latency_log2() : -1);
    const int sampling_log2 = d.sample_phase ? dmindex::replay::operation_latency_log2() : -1;
    const uint64_t global_source = uint64_t(d.cfg.cn_id) * d.cfg.threads * d.cfg.coros + source;
    const uint64_t sampling_offset = sampling_log2 >= 0
                                         ? sampler.sample_offset()
                                         : 0; // actual Sampler identity; no independent hash
    d.sample_offsets[source] = sampling_offset;
    const bool compact_track = !d.cfg.options.art_ra && d.sample_phase &&
                               compact_native::enabled() && d.diagnostic_action.empty() &&
                               (phase == "get" || phase == "scan");
    std::array<uint64_t, 7> compact_reads{}, compact_bytes{};
    uint64_t compact_begin_ns = 0;
    auto sample_begin = [&](uint64_t sequence, uint8_t kind) {
      if (compact_track)
        for (unsigned p = 0; p < 7; ++p) {
          compact_reads[p] = d.ios[source]->stats.by[p].reads;
          compact_bytes[p] = d.ios[source]->stats.by[p].read_bytes;
        }
      d.ios[source]->fine_active = dmindex::perf::EnablePerf &&
                                   (d.cfg.fine_perf || d.ios[source]->detailed_perf) &&
                                   sampler.should_sample(sequence);
      if (d.ios[source]->fine_active) {
        d.ios[source]->fine_wall_accum = 0;
        d.ios[source]->fine_wall_mark = index_bench::tree_group::perf_wall_ns();
      }
      auto token = sampler.begin(sequence, kind);
      static const bool route_diag = []() {
        const char *v = std::getenv("DMINDEX_SCAN1_ROUTE_DIAG");
        return v && std::string_view(v) == "1";
      }();
      client.stats.compact_route_sample =
          route_diag && token.sampled && phase == "scan" && length == 1;
      client.stats.ds_sample = d.ds_shadow_diagnostics && d.cfg.options.layout.delta_ds12 &&
                               token.sampled && phase == "scan";
      client.stats.put_api_profile.requested = kind == 0 && token.sampled;
      client.stats.put_api_profile.completed_sample = false;
      if (compact_track)
        compact_begin_ns = index_bench::tree_group::perf_wall_ns();
      return token;
    };
    auto sample_finish = [&](auto &token) {
      uint64_t end = compact_track ? index_bench::tree_group::perf_wall_ns() : 0;
      bool sampled = token.sampled;
      sampler.finish(token);
      if (sampled && client.stats.put_api_profile.completed_sample) {
        auto &profile = client.stats.put_api_profile;
        require(!d.operation_samples[source].empty() &&
                    d.operation_samples[source].back().kind == 0,
                "Put bucket matches existing API sample");
        auto &bucket = profile.buckets[profile.last_bucket];
        ++bucket.api_samples;
        bucket.api_wall_ns += d.operation_samples[source].back().ns;
        profile.completed_sample = false;
      }
      if (compact_track) {
        const auto &o = client.stats.last_compact_query;
        auto c = unsigned(o.query_class);
        require(o.classified && c >= 1 && c <= 3, "compact native category unresolved");
        auto &a = d.compact_classes[source][c];
        ++a.ops;
        a.full_elapsed_ns += end - compact_begin_ns;
        a.meta_hits += o.meta_hits;
        a.meta_misses += o.meta_misses;
        a.speculative += o.speculative;
        a.deviated += o.candidate_deviated;
        a.observed_rank += o.speculative && o.rank_observed;
        a.b_get_key_checks += o.b_get_key_checks;
        a.b_get_rank_calls += o.b_get_rank_calls;
        a.b_get_processing_ns += o.b_get_processing_ns;
        a.repair_queries += o.repair_stages > 0;
        a.repair_stages += o.repair_stages;
        a.repair_bytes += o.repair_bytes;
        a.payload_stages += o.payload_stages;
        a.payload_wait_ns += o.first_payload_wait_ns;
        a.repair_wait_ns += o.repair_wait_ns;
        a.logical_base_bytes += o.logical_base_bytes;
        a.logical_delta_bytes += o.logical_delta_bytes;
        for (unsigned p = 0; p < 7; ++p) {
          a.reads[p] += d.ios[source]->stats.by[p].reads - compact_reads[p];
          a.read_bytes[p] += d.ios[source]->stats.by[p].read_bytes - compact_bytes[p];
        }
        if (sampled) {
          auto observed = o;
          if (client.stats.compact_route_sample) {
            observed.diagnostic_upper_reads = d.ios[source]->stats.by[0].reads - compact_reads[0];
            observed.diagnostic_upper_bytes =
                d.ios[source]->stats.by[0].read_bytes - compact_bytes[0];
          }
          d.compact_sample_observations[source].push_back(std::move(observed));
        }
        if (client.stats.ds_sample) {
          using D = ClientStats::DSStats;
          auto &v = client.stats.ds.v;
          ++v[D::ShadowQuerySamples];
          for (unsigned p = 0; p < 7; ++p) {
            v[D::ShadowQueryReadRequests] += d.ios[source]->stats.by[p].reads - compact_reads[p];
            v[D::ShadowQueryReadBytes] += d.ios[source]->stats.by[p].read_bytes - compact_bytes[p];
          }
        }
        client.stats.ds_sample = false;
        client.stats.compact_route_sample = false;
      }
      if (d.ios[source]->fine_active)
        d.ios[source]->stats.fine_active_wall_ns += d.ios[source]->fine_wall_accum +
                                                    index_bench::tree_group::perf_wall_ns() -
                                                    d.ios[source]->fine_wall_mark;
      d.ios[source]->fine_active = false;
    };
    if (d.cfg.fine_perf) {
      std::array<uint64_t, 17> timings;
      for (auto &t : timings) {
        auto a = index_bench::tree_group::perf_wall_ns();
        t = index_bench::tree_group::perf_wall_ns() - a;
      }
      std::sort(timings.begin(), timings.end());
      d.wall_clock_floor[source] = timings[8];
    }
    uint64_t done = 0, total = d.cfg.threads * d.cfg.coros;
    for (size_t i = source; i < count; i += total) {
      require(!d.aborted.load(), "another source failed");
      if (phase == "load") {
        auto &r = d.rows[d.load_order[i]];
        auto sample = sample_begin(done, 0);
        co_await client.put(r.key, r.value);
        sample_finish(sample);
      } else if (phase == "verify_all" || phase == "verify_base_only" ||
                 phase == "verify_before_append" || phase == "verify_after_append") {
        auto &r = d.rows[i];
        require((co_await client.get(r.key)) == r.value, "full verifier mismatch/missing");
      } else {
        auto &q = d.queries[i % d.queries.size()];
        if (phase == "get") {
          auto sample = sample_begin(done, 1);
          auto result = co_await client.get(q.key);
          sample_finish(sample);
          require(bool(result) == q.exists, "Get existence mismatch");
          if (result)
            require(*result == d.rows[q.lower].value, "Get value mismatch");
        } else {
          auto sample = sample_begin(done, 2);
          auto result = co_await client.scan(q.key, length, mode);
          sample_finish(sample);
          size_t n = std::min(length, d.rows.size() - q.lower);
          require(result.size() == n, "Scan result count");
          for (size_t j = 0; j < n; ++j)
            require(result[j] == d.rows[q.lower + j], "Scan exact key/value/order");
        }
      }
      ++done;
    }
    co_return done;
  } catch (...) {
    const auto &s = d.clients[source]->stats;
    std::osyncstream(std::cerr)
        << "source_failure_cost phase=" << phase << " source=" << source << " puts=" << s.puts
        << " rebuilds=" << s.rebuilds << " splits=" << s.extent_splits
        << " ordinary_rebuilds=" << s.ordinary_rebuilds
        << " leaf_rewrites=" << s.local_index_rewrites << " reservations=" << s.reservations
        << " rejected=" << s.failed_reservations << " arena_bytes="
        << d.index->arenas[uint64_t(d.cfg.cn_id) * d.cfg.threads * d.cfg.coros + source]
               ->allocated_bytes
        << " arena_allocations="
        << d.index->arenas[uint64_t(d.cfg.cn_id) * d.cfg.threads * d.cfg.coros + source]
               ->allocations
        << std::endl;
    report_first_failure(d, phase, source, std::current_exception());
    d.aborted.store(true);
    throw;
  }
}
void print_cache_composition(Driver &d, const std::string &phase_name, size_t length,
                             ScanMode mode) {
  const auto snapshot = d.index->cache.snapshot_composition_quiescent();
  const auto shards = d.index->cache.snapshot_shard_distribution_quiescent();
  const auto name = mode == ScanMode::Sequential ? "sequential" : "count-planned";
  std::cout << "cache_composition phase=" << phase_name << " L=" << length << " scan_mode=" << name
            << " total_charge=" << snapshot.total_charge
            << " directory_pages=" << snapshot.directory_pages
            << " directory_entries=" << snapshot.directory_entries
            << " directory_charge=" << snapshot.directory_charge << "\n";
  for (size_t level = 0; level < snapshot.upper.size(); ++level) {
    const auto &row = snapshot.upper[level];
    if (row.pages)
      std::cout << "cache_upper_composition phase=" << phase_name << " L=" << length
                << " scan_mode=" << name << " level=" << level << " pages=" << row.pages
                << " eligible_pages=" << row.eligible_pages << " charge=" << row.charge
                << " entries=" << row.entries << " extent_refs=" << (level == 0 ? row.entries : 0)
                << " extent_ref_bytes_included="
                << (level == 0 ? row.entries * sizeof(ExtentRef) : 0) << "\n";
  }
  for (size_t shard = 0; shard < shards.size(); ++shard)
    std::cout << "cache_shard_distribution phase=" << phase_name << " L=" << length
              << " scan_mode=" << name << " shard=" << shard
              << " upper_observations=" << shards[shard].upper_observations
              << " directory_identities=" << shards[shard].directory_identities << "\n";
}
struct WorkflowStageTimer {
  std::string name;
  size_t L;
  int exceptions = std::uncaught_exceptions();
  std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();
  ~WorkflowStageTimer() {
    std::cout << "workflow_stage_timing phase=" << name << " L=" << L << " elapsed_s="
              << std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count()
              << " status=" << (std::uncaught_exceptions() > exceptions ? "FAILED" : "PASS")
              << " scope=whole_phase_includes_coordination_and_output\n"
              << std::flush;
  }
};
void print_compact_classes(Driver &d, std::string_view name, size_t L, uint64_t global_begin,
                           uint64_t global_count, const std::vector<IoStats> &before) {
  std::array<CompactClassTotals, 4> total{};
  for (auto &source : d.compact_classes)
    for (unsigned c = 1; c <= 3; ++c) {
      auto &a = total[c];
      const auto &b = source[c];
      a.ops += b.ops;
      a.full_elapsed_ns += b.full_elapsed_ns;
      a.meta_hits += b.meta_hits;
      a.meta_misses += b.meta_misses;
      a.observed_rank += b.observed_rank;
      a.b_get_key_checks += b.b_get_key_checks;
      a.b_get_rank_calls += b.b_get_rank_calls;
      a.b_get_processing_ns += b.b_get_processing_ns;
      a.speculative += b.speculative;
      a.deviated += b.deviated;
      a.repair_queries += b.repair_queries;
      a.repair_stages += b.repair_stages;
      a.repair_bytes += b.repair_bytes;
      a.payload_stages += b.payload_stages;
      a.payload_wait_ns += b.payload_wait_ns;
      a.repair_wait_ns += b.repair_wait_ns;
      a.logical_base_bytes += b.logical_base_bytes;
      a.logical_delta_bytes += b.logical_delta_bytes;
      for (unsigned p = 0; p < 7; ++p) {
        a.reads[p] += b.reads[p];
        a.read_bytes[p] += b.read_bytes[p];
      }
    }
  const auto part = phase_partition(d, name);
  uint64_t expected = 0;
  for (unsigned src = 0; src < d.ios.size(); ++src)
    expected += part.source_prefix(global_begin + global_count, src) -
                part.source_prefix(global_begin, src);
  require(total[1].ops + total[2].ops + total[3].ops == expected,
          "compact class operation conservation");
  for (unsigned p = 0; p < 7; ++p) {
    uint64_t reads = 0, bytes = 0;
    for (unsigned src = 0; src < d.ios.size(); ++src) {
      reads += d.ios[src]->stats.by[p].reads - before[src].by[p].reads;
      bytes += d.ios[src]->stats.by[p].read_bytes - before[src].by[p].read_bytes;
    }
    require(reads == total[1].reads[p] + total[2].reads[p] + total[3].reads[p] &&
                bytes == total[1].read_bytes[p] + total[2].read_bytes[p] + total[3].read_bytes[p],
            "compact class READ conservation");
  }
  for (unsigned c = 1; c <= 3; ++c) {
    const auto &a = total[c];
    auto cls = compact_class_name(CompactQueryClass(c));
    const char *set = d.synthetic_global_absent ? "synthetic_NUL_mixture" : "original_trace";
    std::cout << "compact_query_class phase=" << name << " L=" << L << " query_set=" << set
              << " category=" << cls << " ops=" << a.ops << " full_elapsed_ns=" << a.full_elapsed_ns
              << " meta_hits=" << a.meta_hits << " meta_misses=" << a.meta_misses
              << " speculative=" << a.speculative << " candidate_deviated=" << a.deviated
              << " speculative_rank_observed=" << a.observed_rank
              << " b_get_key_checks=" << a.b_get_key_checks
              << " b_get_rank_api_calls=" << a.b_get_rank_calls
              << " b_get_witness_processing_ns=" << a.b_get_processing_ns
              << " repair_queries=" << a.repair_queries << " repair_stages=" << a.repair_stages
              << " repair_bytes=" << a.repair_bytes << " payload_stages=" << a.payload_stages
              << " payload_wait_ns=" << a.payload_wait_ns << " repair_wait_ns=" << a.repair_wait_ns
              << " logical_Base_bytes=" << a.logical_base_bytes
              << " logical_Delta_bytes=" << a.logical_delta_bytes
              << " scope=actual_index_calls_WQE_not_wait_rounds\n";
    for (unsigned p = 0; p < 7; ++p)
      std::cout << "compact_query_read phase=" << name << " L=" << L << " query_set=" << set
                << " category=" << cls << " purpose=" << p << " reads=" << a.reads[p]
                << " read_bytes=" << a.read_bytes[p] << "\n";
  }
  for (unsigned src = 0; src < d.operation_samples.size(); ++src) {
    const auto &s = d.operation_samples[src];
    const auto &o = d.compact_sample_observations[src];
    require(s.size() == o.size(), "compact sampled category alignment");
    for (unsigned i = 0; i < s.size(); ++i)
      std::cout << "compact_query_latency phase=" << name << " L=" << L << " source=" << src
                << " sequence=" << s[i].sequence << " query_set="
                << (d.synthetic_global_absent ? "synthetic_NUL_mixture" : "original_trace")
                << " category=" << compact_class_name(o[i].query_class) << " e2e_ns=" << s[i].ns
                << " first_lo=" << o[i].first_lo << " first_hi=" << o[i].first_hi
                << " refined_rank=" << o[i].refined_rank << " rank_observed=" << o[i].rank_observed
                << " speculative=" << o[i].speculative << " deviated=" << o[i].candidate_deviated
                << " first_Base_bytes=" << o[i].first_base_bytes
                << " repair_stages=" << o[i].repair_stages << " repair_bytes=" << o[i].repair_bytes
                << " repair_wait_ns=" << o[i].repair_wait_ns
                << " initial_route_class=" << unsigned(o[i].initial_route_class)
                << " initial_route_attempts=" << o[i].initial_route_attempts
                << " initial_route_ns=" << o[i].initial_route_ns
                << " diagnostic_context_ns=" << o[i].diagnostic_context_ns
                << " diagnostic_context_read_wait_ns=" << o[i].diagnostic_context_read_wait_ns
                << " diagnostic_payload_wait_ns=" << o[i].first_payload_wait_ns
                << " diagnostic_upper_reads=" << o[i].diagnostic_upper_reads
                << " diagnostic_upper_bytes=" << o[i].diagnostic_upper_bytes
                << " diagnostic_meta_hits=" << o[i].meta_hits
                << " diagnostic_meta_misses=" << o[i].meta_misses
                << " scope=index_call_excludes_adapter_checker\n";
  }
}

uint64_t configured_frequency_sample_ops() {
  uint64_t interval = 0;
  if (const char *p = std::getenv("DMINDEX_CPU_FREQ_SAMPLE_OPS")) {
    std::string v(p);
    size_t used = 0;
    auto n = std::stoull(v, &used);
    require(!v.empty() && v.front() != '-' && used == v.size() && n <= (1ULL << 30) &&
                (!n || !(n & (n - 1))),
            "CPU frequency sample interval must be zero or a power of two <=2^30");
    interval = n;
  }
  return interval;
}

void phase(Driver &d, index_bench::bltree::BlTreeRdmaCluster &cluster, const std::string &name,
           ScanMode mode, size_t length, size_t count, bool timed, uint64_t global_begin = 0) {
  if (const char *target = std::getenv("DMINDEX_CODEC_PRELOAD_CANARY");
      target && (name == "get" || name == "scan")) {
    using CanaryKind = index_bench::compact_codec::Kind;
    require(range_node::enabled() && compact_native::kind() == CanaryKind::Direct &&
                d.index->read_phase(),
            "preload canary requires physical Direct-G1 read tree");
    if (std::string_view(target) == "both" && !d.codec_preload_canary_arm) {
      const bool fixed = index_bench::codec_control::fixed_pair(std::getenv("DMINDEX_CODEC_PAIR"));
      for (auto k :
           fixed ? std::array<CanaryKind, 2>{CanaryKind::ShortSep, CanaryKind::FixedRankShortSep5}
           : index_bench::codec_control::enabled(std::getenv("DMINDEX_DIAGNOSTIC_CANARY"))
               ? std::array<CanaryKind, 2>{CanaryKind::Direct, CanaryKind::ShortSep}
               : std::array<CanaryKind, 2>{CanaryKind::Direct, CanaryKind::DirectGrouped}) {
        d.index->direct_meta->clear_quiescent();
        d.codec_preload_canary_arm = k;
        phase(d, cluster, name, mode, length, count, timed, global_begin);
      }
      d.codec_preload_canary_arm.reset();
      return;
    }
    d.codec_full_control = true;
    if (!d.index->direct_meta->full_sealed()) {
      auto k = d.codec_preload_canary_arm.value_or(
          std::string_view(target) == "g5" ? CanaryKind::DirectGrouped : CanaryKind::Direct);
      auto z = cluster.rdma_context(0, 0)->client()->run(full_meta::populate(
          *d.ios[0], d.index->upper.root(), d.cfg.options.layout, *d.index->direct_meta, k));
      if (d.codec_canary_digest)
        require(d.codec_canary_digest == z.physical_digest, "same physical canary tree");
      else
        d.codec_canary_digest = z.physical_digest;
      std::cout << "codec_preload_canary target_kind=" << unsigned(k) << " extents=" << z.extents
                << " physical_digest=" << z.physical_digest
                << " actual_facade_prefix_owned=" << d.cfg.options.layout.prefix_owned
                << " full_resident=1 same_tree=1\n";
    }
  }
  WorkflowStageTimer workflow_timer{name, length};
  if (range_node::enabled())
    std::cout << "upper_header_recheck_policy phase=" << name << " L=" << length
              << " opt_in=" << range_node::immutable_upper_opt_in()
              << " joined_read_phase=" << d.index->read_phase()
              << " root_guard_retained=1 mutable_checks_retained=1\n";
  if (index_bench::tree_extent::range_node::enabled())
    std::cout << "range_entry_variant phase=" << name << " L=" << length
              << " token_bytes=8 bounds_bytes=1 node_kind=" << index_bench::range_entry::WireKind
              << " node_c4_bytes=" << index_bench::range_entry::bytes(4)
              << " node_prefix_bytes=16 root_bytes=16 "
                 "direct_hint=leaf_and_internal_normal_meta_proof capacity512_hint=bypass\n";
  if (index_bench::tree_extent::sibling_range::enabled())
    std::cout << "sibling_range_variant phase=" << name << " L=" << length
              << " implementation=range_client_v0 owner_wire=full_fences pivot_wire=full_key "
                 "protocol_counters=legacy_partial correctness_gate_only=1\n";
  for (auto &io : d.ios)
    io->detailed_perf =
        d.detailed_control
            ? d.detailed_window_metrics
            : index_bench::codec_control::enabled(std::getenv("DMINDEX_DETAILED_METRICS"));
  // The verified Load phase joins before any client reads the DS directory.
  const bool separated_load = d.cfg.trace_mode == "common"
                                  ? bool(d.control) && d.cfg.post_load_full_verifier
                                  : d.cfg.trace_mode == "synthetic" && d.cfg.num_cn == 1;
  const bool plain_ds_publish =
      name == "load" && d.cfg.options.art_ra && separated_load && d.index->ra_layout().ds;
  const char *extra_write_mode =
      name == "load" ? std::getenv("DMINDEX_ART_RA_LOAD_EXTRA_WRITE") : nullptr;
  require(!extra_write_mode || separated_load, "extra WRITE diagnostic requires a verified Load");
  const bool extra_write = extra_write_mode && std::string_view(extra_write_mode) == "1";
  for (size_t i = 0; i < d.ios.size(); ++i) {
    auto &io = d.ios[i];
    io->plain_ds_publish_during_load = plain_ds_publish || extra_write;
    io->load_extra_write_target.reset();
    if (extra_write)
      io->load_extra_write_target = d.load_extra_write_scratch.at(i);
  }
  if (extra_write_mode)
    std::cout << "art_ra_load_extra_write enabled=" << extra_write
              << " bytes=2 scratch_per_source=64\n";
  if (plain_ds_publish)
    std::cout << "art_ra_ds_load_publish mode=write readers=after_global_barrier\n";
  const bool audit_put_meta_reads =
      name == "load" && timed && d.cfg.options.art_ra &&
      index_bench::codec_control::enabled(std::getenv("DMINDEX_ART_RA_LOAD_META_MISS_AUDIT"));
  for (auto &client : d.clients)
    client->ra_coverage.audit_put_meta_reads = audit_put_meta_reads;
  for (auto &io : d.ios)
    io->audit_ds = d.cfg.options.layout.delta_ds12 &&
                   (name == "verify_all" || name == "a_verify_final" || name == "e_verify_final");
  const bool normal_query =
      name == "scan" || name == "get" || name == "warm_scan" || name == "warm_get";
  for (auto &io : d.ios)
    io->validate_query_base_crc = !normal_query;
  std::vector<uint64_t> detailed_base_before, detailed_delta_before, detailed_base_bytes_before,
      detailed_delta_bytes_before;
  for (auto &io : d.ios) {
    detailed_base_before.push_back(io->detailed_base_records);
    detailed_delta_before.push_back(io->detailed_delta_records);
    detailed_base_bytes_before.push_back(io->detailed_base_parse_bytes);
    detailed_delta_bytes_before.push_back(io->detailed_delta_parse_bytes);
  }
  d.sample_phase = timed;
  d.wall_clock_floor.assign(d.clients.size(), 0);
  d.sample_offsets.assign(d.clients.size(), 0);
  d.operation_samples.resize(d.clients.size());
  for (auto &v : d.operation_samples)
    v.clear();
  d.compact_classes.assign(d.clients.size(), {});
  d.compact_sample_observations.resize(d.clients.size());
  for (auto &v : d.compact_sample_observations)
    v.clear();
  if (d.control && d.control_phase >= dmindex::runtime::compact::Control::kPhases)
    throw std::runtime_error("Compact distributed phase capacity exceeded");
  if (d.control || d.full_scan_observe || d.diagnostic_continuous) {
    d.source_begin.assign(d.clients.size(), {});
    d.source_end.assign(d.clients.size(), {});
  }
  std::cerr << "stage_enter phase=" << name << " L=" << length
            << " scan_mode=" << (mode == ScanMode::Sequential ? "sequential" : "count-planned")
            << " timed=" << timed << " global_begin=" << global_begin
            << " global_end=" << global_begin + count << "\n"
            << std::flush;
  const bool dpu_query = name == "get" || name == "scan";
  if (dpu_query && d.cfg.options.art_ra &&
      std::any_of(d.ios.begin(), d.ios.end(), [](auto &io) { return io->dpu_delta_enabled; })) {
    // Connection setup and a coordinated cold-cache reset precede every query timer.
    for (unsigned src = 0; src < d.ios.size(); ++src)
      if (d.ios[src]->dpu_delta_enabled)
        cluster.rdma_context(src / d.cfg.coros, src % d.cfg.coros)
            ->client()
            ->run(d.ios[src]->prepare_dpu_delta());
    if (d.cfg.cache_state == "cold")
      cluster.rdma_context(0, 0)->client()->run(d.ios[0]->reset_dpu_delta(
          d.cfg.run_epoch, ++d.dpu_window_sequence, d.cfg.cn_id, d.cfg.num_cn));
  }
  const bool observe_native_payload =
      timed && name == "ycsbe" && std::getenv("DMINDEX_ART_RA_NATIVE_PAYLOAD_AUDIT");
  const bool observe_pair_demand =
      timed && name == "ycsbe" && std::getenv("DMINDEX_ART_RA_DPU_PAIR_DEMAND_PROBE");
  for (auto &io : d.ios) {
    io->dpu_request_phase = timed && dpu_query ? 0xd300 : 0xd304;
    io->observe_native_payload = observe_native_payload;
    io->observe_pair_demand = observe_pair_demand;
  }
  d.index->upper.print_backend_phase(name.c_str(), "before");
  const char *capture_env = std::getenv("DMINDEX_ART_RA_PLAN_CAPTURE");
  const bool capture_plans =
      capture_env && std::string_view(capture_env) == "1" && name == "verify_scan";
  if (capture_plans) {
    require(d.cfg.options.art_ra && !d.cfg.art_ra_ds &&
                compact_native::kind() == index_bench::compact_codec::Kind::ShortSep,
            "ART-RA plan capture is DS-off ShortSep only");
    for (auto &client : d.clients) {
      auto &coverage = client->ra_coverage;
      coverage.capture_plans = true;
      coverage.plan_seen = 0;
      coverage.plan_samples.clear();
    }
  }
  const bool capture_base_frames =
      name == "verify_scan" && std::getenv("DMINDEX_ART_RA_BASE_FRAME_CAPTURE") != nullptr;
  if (capture_base_frames) {
    require(d.cfg.options.art_ra && !timed, "Base frame capture needs ART-RA replay");
    for (const auto &client : d.clients) {
      auto &c = client->ra_coverage;
      c.capture_base_frames = true;
      c.base_frame_visits = 0;
      c.base_frame_samples.clear();
    }
  }
  const bool ra_query_local = d.cfg.art_ra_perf && timed && (name == "get" || name == "scan");
  if (ra_query_local)
    for (const auto &client : d.clients) {
      client->ra_coverage.sample_query_local = true;
      client->ra_coverage.query_local = {};
      client->ra_coverage.delta_plans = {};
    }
  const bool ra_maintenance = name == "load" && d.cfg.art_ra_maintenance_perf;
  if (ra_maintenance)
    for (const auto &client : d.clients)
      client->ra_coverage.sample_maintenance = true;
  for (size_t i = 0; i < d.ios.size(); ++i) {
    auto c = dmindex::perf::Config::FromEnvironment();
    auto source = dmindex::perf::source_id(d.cfg.cn_id, i / d.cfg.coros, i % d.cfg.coros);
    d.ios[i]->perf.Configure(c, source);
    d.ios[i]->configure_observation(c, source);
  }
  auto cache_before = d.index->cache.counters();
  uint64_t returned_before = 0;
  for (const auto &client : d.clients)
    returned_before += client->stats.returned_records;
  std::vector<ClientStats> protocol_before;
  std::vector<Client::PrefixStats> prefix_before;
  for (const auto &client : d.clients)
    protocol_before.push_back(client->stats);
  for (const auto &client : d.clients)
    prefix_before.push_back(client->prefix_stats);
  std::vector<IoStats> io_before;
  for (auto &i : d.ios)
    io_before.push_back(i->stats);
  using Clock = std::chrono::steady_clock;
  const bool observe_cq = std::getenv("DMINDEX_ART_RA_MN_CQ_OBSERVE") != nullptr;
  struct WorkerResult {
    dmindex::rdma_observation::CqLoopStats cq;
    std::array<uint64_t, 4> cq_pmu{}, cq_pmu_running{};
    std::array<int, 4> cq_pmu_errors{};
    uint64_t cq_cpu_ns = 0;
    int actual_cpu = -1;
    std::array<uint64_t, 4> source_ops{};
    Clock::time_point operation_end{};
    bool completed = false;
    std::exception_ptr failure;
    uint64_t snapshot_allocations = 0, snapshot_store_calls = 0;
    uint32_t uclamp_before_min = 0, uclamp_min = 0;
    uint64_t worker_tid = 0, thread_cpu_begin_ns = 0, thread_cpu_end_ns = 0;
    std::vector<QueryHardware::FrequencySample> frequency;
  };
  require(d.cfg.threads > 0 && d.cfg.coros > 0 && d.cfg.coros <= 4, "phase worker/source bounds");
  std::vector<WorkerResult> worker_results(d.cfg.threads);
  std::vector<std::thread> threads;
  // Reserve before launching: an allocation failure cannot strand joinable
  // threads in a vector-growth path.
  threads.reserve(d.cfg.threads);
  Clock::time_point operation_begin{};
  bool operation_start_recorded = false;
  std::barrier ready(d.cfg.threads, [&]() noexcept {
    if (!d.aborted.load()) {
      operation_begin = Clock::now();
      operation_start_recorded = true;
    }
  });
  std::exception_ptr creation_failure;
  // Keep the legacy endpoint outside creation and the deferred log batch.
  const auto begin = Clock::now();
  const auto cpu_begin = std::clock();
  auto execute_worker = [&](uint32_t t) {
    auto &result = worker_results[t];
    bool arrived_at_ready = false;
    try {
      cpu_set_t mask;
      CPU_ZERO(&mask);
      CPU_SET(d.cfg.cpu + t, &mask);
      require(pthread_setaffinity_np(pthread_self(), sizeof(mask), &mask) == 0, "CPU bind failed");
      cpu_set_t actual;
      CPU_ZERO(&actual);
      require(pthread_getaffinity_np(pthread_self(), sizeof(actual), &actual) == 0 &&
                  CPU_COUNT(&actual) == 1 && CPU_ISSET(d.cfg.cpu + t, &actual),
              "actual CPU affinity differs");
      result.worker_tid = uint64_t(::syscall(SYS_gettid));
      result.actual_cpu = sched_getcpu();
      require(result.actual_cpu == d.cfg.cpu + int(t), "actual CPU differs after binding");
      QueryCpuRequest cpu_request(timed && !d.diagnostic_guard_variant.empty() &&
                                  d.diagnostic_cpu_boost);
      result.uclamp_before_min = cpu_request.before.util_min;
      result.uclamp_min = cpu_request.active_min;
      QueryHardware hardware(
                             (timed && !d.diagnostic_guard_variant.empty() &&
                              std::getenv("DMINDEX_BASEONLY_CPU_COUNTERS") &&
                              (!d.full_scan_observe || d.cpu_frequency_sample_ops != 0)));
      query_hardware = &hardware;
      if (timed && (d.diagnostic_continuous || (d.full_scan_observe && d.cpu_frequency_sample_ops != 0))) {
        const auto part = phase_partition(d, name);
        uint64_t n = 0;
        for (uint32_t c = 0; c < d.cfg.coros; ++c) {
          auto q = t * d.cfg.coros + c;
          n += part.source_prefix(global_begin + count, q) - part.source_prefix(global_begin, q);
        }
        hardware.configure(
            n, (d.full_scan_observe) ? d.cpu_frequency_sample_ops : 1024);
      }
      std::vector<task<uint64_t>> tasks;
      tasks.reserve(d.cfg.coros);
      for (uint32_t c = 0; c < d.cfg.coros; ++c)
        tasks.push_back(work(d, t * d.cfg.coros + c, name, mode, length, count, global_begin));
      // task<> starts suspended. Its frames (including gather's frame)
      // are prepared here; no index operation runs before ready releases.
      // tasks remains alive while pending retains its rvalue reference.
      auto pending = gather(std::move(tasks));
      const bool resume_observe = observe_cq && d.observe_cq_resumes;
      result.cq.observe_resumes = resume_observe;
      CqWorkerPmu cq_pmu;
      if (resume_observe)
        cq_pmu.prepare();
      arrived_at_ready = true;
      ready.arrive_and_wait();
      if (d.aborted.load())
        return; // another preparation or thread creation failed
      index_bench::range_entry::diagnostic_snapshot_allocations = 0;
      index_bench::range_entry::diagnostic_snapshot_store_calls = 0;
      index_bench::range_entry::diagnostic_query_allocation_audit =
          timed && !d.diagnostic_guard_variant.empty() &&
          (d.diagnostic_action == "limited" || d.diagnostic_action == "continuous_query");
      auto *context = cluster.rdma_context(t, 0);
      auto *worker =
          observe_cq ? std::get<0>(context->raw_ctx()->get_conn(0))->get_worker() : nullptr;
      if (resume_observe)
        cq_pmu.begin();
      auto results = [&] {
        dmindex::rdma_observation::CqLoopScope completion_trace(worker,
                                                                observe_cq ? &result.cq : nullptr);
        return context->client()->run(std::move(pending));
      }();
      if (resume_observe) {
        result.cq_cpu_ns = cq_pmu.finish(result.cq_pmu, result.cq_pmu_running);
        result.cq_pmu_errors = cq_pmu.errors;
      }
      index_bench::range_entry::diagnostic_query_allocation_audit = false;
      result.snapshot_allocations = index_bench::range_entry::diagnostic_snapshot_allocations;
      result.snapshot_store_calls = index_bench::range_entry::diagnostic_snapshot_store_calls;
      // Surface a coroutine's actual failure before a secondary PMU check.
      require(results.size() == d.cfg.coros, "phase did not return every coroutine");
      for (uint32_t c = 0; c < results.size(); ++c)
        result.source_ops[c] = results[c].result();
      if (hardware.expected) {
        require(hardware.completed == hardware.expected && !hardware.frequency.empty(),
                "continuous frequency incomplete");
        result.thread_cpu_begin_ns = hardware.cpu_begin_ns;
        result.thread_cpu_end_ns = hardware.cpu_end_ns;
        result.frequency = std::move(hardware.frequency);
      }
      if (d.full_scan_observe && d.cpu_frequency_sample_ops == 0)
        require(hardware.cycles < 0 && hardware.reference < 0 && hardware.frequency.empty(),
                "disabled frequency must not open counters or collect samples");
      const auto operation_end = Clock::now();
      require(results.size() == d.cfg.coros, "phase did not return every coroutine");
      for (uint32_t c = 0; c < results.size(); ++c)
        result.source_ops[c] = results[c].result();
      // Publish a valid endpoint only after every gathered result succeeds.
      result.operation_end = operation_end;
      query_hardware = nullptr;
      result.completed = true;
    } catch (...) {
      index_bench::range_entry::diagnostic_query_allocation_audit = false;
      query_hardware = nullptr;
      result.failure = std::current_exception();
      report_first_failure(d, name, t * d.cfg.coros, result.failure);
      d.aborted.store(true);
      if (!arrived_at_ready)
        ready.arrive_and_drop();
      // A worker that passed ready must not arrive in a second phase.
    }
  };
  try {
    if (d.query_workers)
      d.query_workers->run(execute_worker);
    else
      for (uint32_t t = 0; t < d.cfg.threads; ++t)
        threads.emplace_back(execute_worker, t);
  } catch (...) {
    creation_failure = std::current_exception();
    report_first_failure(d, name, 0, creation_failure);
    d.aborted.store(true);
    // The barrier was constructed for all requested workers. Supply only the
    // arrivals of workers never created; created workers handle their own slot.
    for (size_t missing = threads.size(); missing < d.cfg.threads; ++missing)
      ready.arrive_and_drop();
  }
  for (auto &t : threads)
    t.join();
  const auto joined = Clock::now();
  if (d.query_workers)
    for (uint32_t t = 0; t < d.cfg.threads; ++t)
      std::cout << "baseonly_persistent_worker phase=" << name << " action=" << d.diagnostic_action
                << " variant="
                << (d.diagnostic_guard_variant.empty() ? "none" : d.diagnostic_guard_variant)
                << " cn=" << d.cfg.cn_id << " generation=" << d.query_workers->dispatches()
                << " worker=" << t << " tid=" << worker_results[t].worker_tid
                << " cpu=" << worker_results[t].actual_cpu
                << " completed=" << worker_results[t].completed << "\n";
  const auto cpu_end = std::clock();
  if (creation_failure)
    std::rethrow_exception(creation_failure);
  for (const auto &result : worker_results)
    if (result.failure)
      std::rethrow_exception(result.failure);
  require(!d.aborted.load() && operation_start_recorded, "phase aborted or missing common start");
  uint64_t total = 0;
  const auto partition = phase_partition(d, name);
  auto operation_end = operation_begin;
  for (uint32_t t = 0; t < d.cfg.threads; ++t) {
    const auto &result = worker_results[t];
    require(result.completed && result.operation_end >= operation_begin,
            "phase missing a successful worker endpoint");
    operation_end = std::max(operation_end, result.operation_end);
    for (uint32_t c = 0; c < d.cfg.coros; ++c) {
      const uint64_t source = uint64_t(t) * d.cfg.coros + c;
      const auto local_before = [&](uint64_t global) {
        return partition.source_prefix(global, source);
      };
      const uint64_t expected = local_before(global_begin + count) - local_before(global_begin);
      require(result.source_ops[c] == expected, "source operation count differs");
      total += result.source_ops[c];
    }
  }
  require(total == partition.cn_prefix(global_begin + count) - partition.cn_prefix(global_begin),
          "CN source operation sum differs");

  if (d.control || (d.full_scan_observe && timed)) {
    operation_begin = *std::min_element(d.source_begin.begin(), d.source_begin.end());
    operation_end = *std::max_element(d.source_end.begin(), d.source_end.end());
    require(operation_begin != Clock::time_point{} && operation_end >= operation_begin,
            "source loop endpoint missing");
  }
  if (d.control) {
    const auto stop_begin = Clock::now();
    cluster.rdma_context(0, 0)->client()->run(
        d.control->stop_cn(*d.words[0], d.cfg.threads * d.cfg.coros, d.control_phase));
    std::cout << "coordination_policy phase=" << name << " L=" << length
              << " stop_after_local_join=1 local_sources=" << d.cfg.threads * d.cfg.coros
              << " poll_sleep_ms=10 last_source_end_ns="
              << std::chrono::duration_cast<std::chrono::nanoseconds>(
                     operation_end.time_since_epoch())
                     .count()
              << " stop_begin_ns="
              << std::chrono::duration_cast<std::chrono::nanoseconds>(stop_begin.time_since_epoch())
                     .count()
              << "\n";
    std::cout << "distributed_phase cn_id=" << d.cfg.cn_id << " phase=" << name
              << " ordinal=" << d.control_phase << " local_ops=" << total << " global_ops=" << count
              << " barrier_outside_loop=1"
              << " performance_eligible=0\n";
    ++d.control_phase;
  }

  if (d.full_scan_observe && timed) {
    uint64_t meta_hits = 0, meta_misses = 0;
    for (auto &source : d.compact_classes)
      for (size_t k = 1; k < source.size(); ++k) {
        meta_hits += source[k].meta_hits;
        meta_misses += source[k].meta_misses;
      }
    const auto seconds = std::chrono::duration<double>(operation_end - operation_begin).count();
    std::cout << "full_route_measured window=" << d.full_scan_window << " L=" << length
              << " cn=" << d.cfg.cn_id << " ops=" << total << " seconds=" << std::setprecision(17)
              << seconds << std::setprecision(6) << " meta_hits=" << meta_hits
              << " meta_misses=" << meta_misses << " full_entry_path=1 diagnostic_contexts=0\n";
    for (size_t k = 0; k < size_t(Purpose::Count); ++k) {
      uint64_t reads = 0, bytes = 0, stages = 0;
      for (size_t source = 0; source < d.ios.size(); ++source) {
        auto &a = d.ios[source]->stats.by[k];
        auto &b = io_before[source].by[k];
        const bool scratch =
            (d.dpu_hot_learning || d.dpu_base_learning) && k == size_t(Purpose::Publication);
        const auto &after = d.ios[source]->stats;
        const auto &before = io_before[source];
        const uint64_t scratch_writes =
            scratch ? after.dpu_scan_scratch_writes - before.dpu_scan_scratch_writes : 0;
        const uint64_t scratch_bytes =
            scratch ? after.dpu_scan_scratch_bytes - before.dpu_scan_scratch_bytes : 0;
        require(a.writes - b.writes == scratch_writes &&
                    a.write_bytes - b.write_bytes == scratch_bytes && a.atomics == b.atomics,
                "full read-only Scan mutated index");
        reads += a.reads - b.reads;
        bytes += a.read_bytes - b.read_bytes;
        stages += a.stages - b.stages;
      }
      std::cout << "full_route_io window=" << d.full_scan_window << " L=" << length
                << " cn=" << d.cfg.cn_id << " purpose=" << k << " reads=" << reads
                << " bytes=" << bytes << " await_stages=" << stages
                << " stage_scope=physical_await_points_batch_attributed_to_last_purpose_not_WQE_or_"
                   "wire_RTT\n";
    }
    {
      uint64_t vr = 0, vb = 0, vs = 0, tr = 0, tb = 0, ts = 0;
      for (size_t source = 0; source < d.ios.size(); ++source) {
        auto &a = d.ios[source]->stats;
        auto &b = io_before[source];
        vr += a.art8.upper_validation_reads - b.art8.upper_validation_reads;
        vb += a.art8.upper_validation_bytes - b.art8.upper_validation_bytes;
        vs += a.art8.upper_validation_stages - b.art8.upper_validation_stages;
        tr += a.by[0].reads - b.by[0].reads;
        tb += a.by[0].read_bytes - b.by[0].read_bytes;
        ts += a.by[0].stages - b.by[0].stages;
      }
      require(vr <= tr && vb <= tb && vs <= ts, "Upper validation subset");
      std::cout << "full_route_upper window=" << d.full_scan_window << " L=" << length
                << " cn=" << d.cfg.cn_id << " validation_reads=" << vr << " validation_bytes=" << vb
                << " validation_await_stages=" << vs << " content_reads=" << tr - vr
                << " content_bytes=" << tb - vb << " content_await_stages=" << ts - vs
                << " immutable_elision=" << range_node::immutable_upper_opt_in()
                << " normal_extent_postcheck=" << !range_node::immutable_upper_opt_in() << "\n";
    }

    for (auto &v : d.operation_samples)
      for (auto &q : v)
        std::cout << "full_route_latency window=" << d.full_scan_window << " cn=" << d.cfg.cn_id
                  << " ns=" << q.ns << "\n";
    for (uint32_t t = 0; t < d.cfg.threads; ++t) {
      auto &w = worker_results[t];
      require(d.cpu_frequency_sample_ops ? !w.frequency.empty() : w.frequency.empty(),
              "fullScan frequency configuration mismatch");
      for (auto &q : w.frequency)
        std::cout << "full_route_frequency window=" << d.full_scan_window << " cn=" << d.cfg.cn_id
                  << " worker=" << t << " tid=" << w.worker_tid << " cpu=" << w.actual_cpu
                  << " begin_ns=" << q.begin_ns << " end_ns=" << q.end_ns << " cycles=" << q.cycles
                  << " reference=" << q.reference << " completed=" << q.completed << "\n";
    }
    if (d.detailed_control && d.full_scan_window < 3) {
      auto &probe = d.detailed_calibration[d.full_scan_window];
      probe = {};
      for (auto &v : d.operation_samples)
        for (auto &q : v) {
          probe.api_ns += q.ns;
          ++probe.samples;
        }
      for (auto &io : d.ios) {
        auto &v = io->perf.data()[size_t(dmindex::perf::Metric::DExtentProcess)];
        probe.main_calls += v.calls;
        probe.main_samples += v.samples;
      }
    }
    for (size_t source = 0; source < d.source_begin.size(); ++source) {
      auto stamp = [](auto x) {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(x.time_since_epoch()).count();
      };
      uint64_t api_ns = 0, api_calls = 0;
      for (auto &c : d.compact_classes[source]) {
        api_ns += c.full_elapsed_ns;
        api_calls += c.ops;
      }
      auto loop_ns = stamp(d.source_end[source]) - stamp(d.source_begin[source]);
      std::cout << "full_route_source window=" << d.full_scan_window << " cn=" << d.cfg.cn_id
                << " source=" << source
                << " tid=" << worker_results[source / d.cfg.coros].worker_tid
                << " begin_ns=" << stamp(d.source_begin[source])
                << " end_ns=" << stamp(d.source_end[source]) << " api_calls=" << api_calls
                << " compact_call_wall_ns=" << api_ns
                << " loop_minus_compact_call_wall_ns=" << (int64_t(loop_ns) - int64_t(api_ns))
                << " scope=one_sequential_source_only_not_summed_against_global_wall\n";
      if (d.detailed_control) {
        std::cout << "detailed_source_identity window=" << d.full_scan_window
                  << " cn=" << d.cfg.cn_id << " source=" << source
                  << " recorder_source=" << d.ios[source]->perf.source()
                  << " sample_log2=" << dmindex::replay::operation_latency_log2()
                  << " api_sample_offset=" << d.sample_offsets[source]
                  << " api_samples=" << d.operation_samples[source].size() << "\n";
        for (auto &q : d.operation_samples[source]) {
          auto rate = q.sample_log2;
          require(rate <= 20 &&
                      (q.sequence & ((uint64_t(1) << rate) - 1)) == d.sample_offsets[source],
                  "actual Sampler sequence/offset contract");
        }
        std::cout << "detailed_parse_work window=" << d.full_scan_window << " cn=" << d.cfg.cn_id
                  << " source=" << source << " Base_records="
                  << d.ios[source]->detailed_base_records - detailed_base_before[source]
                  << " Delta_records="
                  << d.ios[source]->detailed_delta_records - detailed_delta_before[source]
                  << " Base_bytes="
                  << d.ios[source]->detailed_base_parse_bytes - detailed_base_bytes_before[source]
                  << " Delta_bytes="
                  << d.ios[source]->detailed_delta_parse_bytes - detailed_delta_bytes_before[source]
                  << "\n";
        for (unsigned domain = 0; domain < 2; ++domain) {
          auto &a = d.ios[source]->stats.query_crc[domain];
          auto &b = io_before[source].query_crc[domain];
          std::cout << "query_crc_work window=" << d.full_scan_window << " cn=" << d.cfg.cn_id
                    << " source=" << source << " domain=" << domain
                    << " calls=" << a.calls - b.calls << " bytes=" << a.bytes - b.bytes
                    << " scope=query_validation_only_parent_Parse_contains_CRC\n";
        }
        for (unsigned mn = 0; mn < 8; ++mn) {
          auto &a = d.ios[source]->stats.by_mn[mn];
          auto &b = io_before[source].by_mn[mn];
          if (a.reads != b.reads)
            std::cout << "mn_read_work window=" << d.full_scan_window << " cn=" << d.cfg.cn_id
                      << " source=" << source << " mn=" << mn << " reads=" << a.reads - b.reads
                      << " bytes=" << a.read_bytes - b.read_bytes
                      << " completion_batches=" << a.stages - b.stages << "\n";
        }
        for (unsigned reason = 0; reason < 8; ++reason) {
          auto &a = d.ios[source]->stats.detailed_io[reason];
          auto &b = io_before[source].detailed_io[reason];
          std::cout << "detailed_io_reason window=" << d.full_scan_window << " cn=" << d.cfg.cn_id
                    << " source=" << source << " reason=" << reason
                    << " reads=" << a.reads - b.reads << " bytes=" << a.bytes - b.bytes
                    << " batches=" << a.batches - b.batches
                    << " await_calls=" << a.awaits - b.awaits
                    << " actual_suspend_calls=" << a.suspends - b.suspends
                    << " sampled_await_calls=" << a.sampled_awaits - b.sampled_awaits
                    << " sampled_suspend_calls=" << a.sampled_suspends - b.sampled_suspends
                    << " sampled_suspend_wall_ns=" << a.sampled_wait_ns - b.sampled_wait_ns
                    << " scope=source_private_observed_future_protocol_not_hardware_RTT\n";
        }
        std::cout << "detailed_active_wall window=" << d.full_scan_window << " cn=" << d.cfg.cn_id
                  << " source=" << source << " api_samples=" << d.operation_samples[source].size()
                  << " active_wall_ns="
                  << d.ios[source]->stats.fine_active_wall_ns -
                         io_before[source].fine_active_wall_ns
                  << " scope=wall_minus_observed_suspend_not_thread_CPU\n";
      }
    }
  }
  if (!d.diagnostic_action.empty()) {
    const auto action = d.diagnostic_action;
    bool measured = action == "hit" || action == "miss" || action == "limited" ||
                    action == "limited_warm" || action == "continuous_warm" ||
                    action == "continuous_query" || action == "continuous_verify";
    uint64_t reads = 0, bytes = 0, header = 0, delta = 0, calls = 0, hits = 0, empty_skips = 0,
             returned = 0, slots = 0;
    std::array<uint64_t, size_t(Purpose::Count)> purpose_reads{}, purpose_bytes{};
    for (size_t i = 0; i < d.ios.size(); ++i) {
      calls += d.diagnostic[i].calls;
      hits += d.diagnostic[i].hits;
      empty_skips += d.diagnostic[i].empty_skips;
      returned += d.diagnostic[i].returned;
      if (d.diagnostic[i].fixture)
        slots += d.diagnostic[i].fixture->max_entries();
      for (size_t k = 0; k < size_t(Purpose::Count); ++k) {
        auto &a = d.ios[i]->stats.by[k];
        auto &b = io_before[i].by[k];
        if (measured)
          require(a.writes == b.writes && a.atomics == b.atomics, "Base-only mutated MN");
        reads += a.reads - b.reads;
        bytes += a.read_bytes - b.read_bytes;
        purpose_reads[k] += a.reads - b.reads;
        purpose_bytes[k] += a.read_bytes - b.read_bytes;
        if (k == size_t(Purpose::Header))
          header += a.reads - b.reads;
        if (k == size_t(Purpose::Delta))
          delta += a.reads - b.reads;
        if (measured && k != size_t(Purpose::Base) && k != size_t(Purpose::Directory))
          require(a.reads == b.reads, "non Base/meta read inside diagnostic");
      }
    }
    if (d.diagnostic_limited_cache)
      slots = d.diagnostic_limited_cache->max_entries();
    if (measured)
      require(!header && !delta, "Header or Delta entered diagnostic");
    if (timed && !d.diagnostic_guard_variant.empty() && !d.diagnostic_continuous) {
      uint64_t allocations = 0, stores = 0;
      for (auto &w : worker_results) {
        allocations += w.snapshot_allocations;
        stores += w.snapshot_store_calls;
      }
      std::cout << "baseonly_route_allocation variant=" << d.diagnostic_guard_variant
                << " cn=" << d.cfg.cn_id << " begin=" << global_begin << " global_ops=" << count
                << " snapshot_allocations=" << allocations << " snapshot_store_calls=" << stores
                << " scope=measured_query_loop_only\n";
      require(!allocations && !stores,
              "route snapshot allocation/store entered Base-only query loop");
      for (size_t source = 0; source < d.diagnostic.size(); ++source) {
        const auto &v = d.diagnostic[source];
        auto stamp = [](auto t) {
          return std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count();
        };
        std::cout << "baseonly_source_timing variant=" << d.diagnostic_guard_variant
                  << " cn=" << d.cfg.cn_id << " source=" << source << " worker_tid=" << v.worker_tid
                  << " begin=" << global_begin
                  << " independent_results=" << d.diagnostic_independent_results
                  << " cpu_boost=" << d.diagnostic_cpu_boost
                  << " uclamp_before_min=" << worker_results[source / d.cfg.coros].uclamp_before_min
                  << " uclamp_min=" << worker_results[source / d.cfg.coros].uclamp_min
                  << " plans=" << v.plans.size()
                  << " source_begin_ns=" << stamp(d.source_begin[source])
                  << " first_query_begin_ns=" << v.first_query_begin
                  << " first_query_done_ns=" << v.first_query_done
                  << " first_result_stored_ns=" << v.first_result_stored
                  << " last_query_done_ns=" << v.last_query_done
                  << " loop_body_end_ns=" << v.loop_body_end
                  << " source_end_ns=" << stamp(d.source_end[source])
                  << " thread_cpu_ns=" << v.thread_cpu_ns << " hw_cycles=" << v.hw_cycles
                  << " hw_reference=" << v.hw_reference
                  << " scope=source_loop_endpoints_cpu_clock_shared_by_coroutines\n";
        if (d.diagnostic_slow_ns) {
          std::cout << "baseonly_stage_totals variant=" << d.diagnostic_guard_variant
                    << " cn=" << d.cfg.cn_id << " source=" << source << " begin=" << global_begin
                    << " independent_results=" << d.diagnostic_independent_results
                    << " queries=" << v.plans.size() << " query_ns=" << v.query_ns
                    << " store_ns=" << v.store_ns << " lookup_ns=" << v.stage_totals.lookup_ns
                    << " wire_alloc_ns=" << v.stage_totals.wire_alloc_ns
                    << " meta_wait_ns=" << v.stage_totals.meta_wait_ns
                    << " meta_build_ns=" << v.stage_totals.meta_build_ns
                    << " publish_ns=" << v.stage_totals.publish_ns
                    << " context_ns=" << v.stage_totals.context_ns
                    << " read_ns=" << v.stage_totals.read_ns << "\n";
          std::cout << "baseonly_slow_summary variant=" << d.diagnostic_guard_variant
                    << " cn=" << d.cfg.cn_id << " source=" << source << " begin=" << global_begin
                    << " total=" << v.slow_count << " retained=" << v.slow.size()
                    << " threshold_ns=" << d.diagnostic_slow_ns << "\n";
          for (auto &q : v.slow)
            std::cout << "baseonly_slow_query variant=" << d.diagnostic_guard_variant
                      << " cn=" << d.cfg.cn_id << " source=" << source
                      << " worker_tid=" << v.worker_tid << " begin=" << global_begin
                      << " sequence=" << q.sequence << " begin_ns=" << q.begin_ns
                      << " query_done_ns=" << q.query_done_ns
                      << " store_done_ns=" << q.store_done_ns << " meta_reads=" << q.meta_reads
                      << " base_reads=" << q.base_reads << " lookup_ns=" << q.stage.lookup_ns
                      << " wire_alloc_ns=" << q.stage.wire_alloc_ns
                      << " meta_wait_ns=" << q.stage.meta_wait_ns
                      << " meta_build_ns=" << q.stage.meta_build_ns
                      << " publish_ns=" << q.stage.publish_ns
                      << " context_ns=" << q.stage.context_ns << " read_ns=" << q.stage.read_ns
                      << "\n";
        }
      }
    }
    if (d.diagnostic_continuous) {
      uint64_t verified = 0;
      for (auto &v : d.diagnostic)
        verified += v.verified;
      std::cout << "baseonly_continuous_phase window=" << d.continuous_window
                << " scheme=" << (d.continuous_scheme.empty() ? "prepare" : d.continuous_scheme)
                << " capacity_mib=" << d.continuous_capacity << " repeat=" << d.continuous_repeat
                << " action=" << action << " cn=" << d.cfg.cn_id << " global_ops=" << count
                << " ops=" << total << " verified=" << verified
                << " results_retained=0 timed=" << timed << "\n";
      if (timed) {
        double max_low = 0, min_median = 100;
        uint64_t records = 0;
        for (uint32_t t = 0; t < d.cfg.threads; ++t) {
          const auto &w = worker_results[t];
          require(!w.frequency.empty(), "continuous worker frequency missing");
          uint64_t low_ns = 0, all_ns = 0;
          std::vector<double> ratios;
          ratios.reserve(w.frequency.size());
          for (auto &q : w.frequency) {
            require(q.end_ns > q.begin_ns && q.cycles && q.reference,
                    "continuous frequency interval invalid");
            double ratio = double(q.cycles) / q.reference;
            all_ns += q.end_ns - q.begin_ns;
            if (ratio < .5)
              low_ns += q.end_ns - q.begin_ns;
            ratios.push_back(ratio);
            ++records;
            std::cout << "baseonly_continuous_frequency window=" << d.continuous_window
                      << " cn=" << d.cfg.cn_id << " worker=" << t << " tid=" << w.worker_tid
                      << " cpu=" << w.actual_cpu << " begin_ns=" << q.begin_ns
                      << " end_ns=" << q.end_ns << " cycles=" << q.cycles
                      << " reference=" << q.reference << " completed=" << q.completed << "\n";
          }
          std::sort(ratios.begin(), ratios.end());
          min_median = std::min(min_median, ratios[ratios.size() / 2]);
          max_low = std::max(max_low, double(low_ns) / all_ns);
        }
        const auto seconds = std::chrono::duration<double>(operation_end - operation_begin).count();
        d.continuous_check = {seconds, max_low, min_median};
        std::cout << "baseonly_continuous_frequency_summary window=" << d.continuous_window
                  << " cn=" << d.cfg.cn_id << " records=" << records
                  << " max_worker_low_fraction=" << max_low
                  << " min_worker_median_ratio=" << min_median << " no_windows_dropped=1\n";
        for (size_t source = 0; source < d.diagnostic.size(); ++source) {
          auto &v = d.diagnostic[source];
          auto stamp = [](auto x) {
            return std::chrono::duration_cast<std::chrono::nanoseconds>(x.time_since_epoch())
                .count();
          };
          std::cout << "baseonly_continuous_source window=" << d.continuous_window
                    << " cn=" << d.cfg.cn_id << " source=" << source << " tid=" << v.worker_tid
                    << " ops=" << v.plans.size() << " begin_ns=" << stamp(d.source_begin[source])
                    << " end_ns=" << stamp(d.source_end[source]) << " cycles=" << v.hw_cycles
                    << " reference=" << v.hw_reference << " thread_cpu_ns=" << v.thread_cpu_ns
                    << "\n";
        }
      }
    }
    auto seconds = std::chrono::duration<double>(operation_end - operation_begin).count();
    std::cout << "baseonly_phase action=" << action << " L=" << length << " cn=" << d.cfg.cn_id
              << " begin=" << global_begin << " global_ops=" << count << " ops=" << total
              << " seconds=" << seconds << " calls=" << calls << " hits=" << hits
              << " empty_base_skips=" << empty_skips << " returned=" << returned
              << " reads=" << reads << " bytes=" << bytes << " header_reads=" << header
              << " delta_reads=" << delta << " budget="
              << (d.diagnostic_limited_cache ? d.diagnostic_limited_cache->budget() : 0)
              << " estimate="
              << (d.diagnostic_limited_cache ? d.diagnostic_limited_cache->estimated_object_bytes()
                                             : 0)
              << " limited=" << bool(d.diagnostic_limited_cache) << " slots=" << slots
              << " fixture_slots=" << (d.diagnostic_limited_cache ? 0 : slots)
              << " exact=" << (action == "verify" ? 1 : 0) << "\n";
    if (measured) {
      for (size_t k = 0; k < size_t(Purpose::Count); ++k)
        std::cout << "baseonly_io action=" << action << " L=" << length << " cn=" << d.cfg.cn_id
                  << " begin=" << global_begin << " budget="
                  << (d.diagnostic_limited_cache ? d.diagnostic_limited_cache->budget() : 0)
                  << " purpose=" << k << " reads=" << purpose_reads[k]
                  << " bytes=" << purpose_bytes[k] << "\n";
      for (auto &io : d.ios) {
        std::ostringstream buffer;
        io->perf.Print(buffer, "baseonly", action, total);
        std::istringstream in(buffer.str());
        std::string line;
        while (std::getline(in, line))
          if (line.find("metric=CacheAddressLookup ") != std::string::npos ||
              line.find("metric=MetaConstruct ") != std::string::npos ||
              line.find("metric=Read ") != std::string::npos ||
              line.find("metric=ReadBatch ") != std::string::npos ||
              line.find("metric=RecordParse ") != std::string::npos ||
              line.find("metric=SortMerge ") != std::string::npos)
            std::cout << line << '\n';
      }
      for (auto &samples : d.operation_samples)
        for (auto &x : samples)
          std::cout << "baseonly_latency action=" << action << " L=" << length << " budget="
                    << (d.diagnostic_limited_cache ? d.diagnostic_limited_cache->budget() : 0)
                    << " begin=" << global_begin << " source=" << (x.thread * d.cfg.coros + x.coro)
                    << " ns=" << x.ns << "\n";
    }
    std::cerr << "stage_exit phase=" << name << " L=" << length << " status=PASS\n";
    return;
  }
  if (name == "mixed_seed_verify") {
    for (size_t source = 0; source < d.clients.size(); ++source) {
      const auto &a = d.clients[source]->stats;
      const auto &b = protocol_before[source];
      auto n = partition.source_prefix(global_begin + count, source) -
               partition.source_prefix(global_begin, source);
      require(a.gets - b.gets == n && a.puts == b.puts && a.scans == b.scans,
              "seed verifier operation counts");
      for (size_t purpose = 0; purpose < size_t(Purpose::Count); ++purpose)
        require(d.ios[source]->stats.by[purpose].writes == io_before[source].by[purpose].writes &&
                    d.ios[source]->stats.by[purpose].atomics ==
                        io_before[source].by[purpose].atomics,
                "seed verifier wrote MN");
    }
    std::cout << "art8_mixed_seed status=PASS cn_id=" << d.cfg.cn_id
              << " verified_records=" << total << "\n";
    std::cerr << "stage_exit phase=mixed_seed_verify status=PASS\n";
    return;
  }
  if (name == "mixed_canary") {
    uint64_t writes = 0, gets = 0, scans = 0, rebuilds = 0;
    for (size_t source = 0; source < d.clients.size(); ++source) {
      const auto &a = d.clients[source]->stats;
      const auto &b = protocol_before[source];
      auto n = partition.source_prefix(global_begin + count, source) -
               partition.source_prefix(global_begin, source);
      auto put = a.puts - b.puts, get = a.gets - b.gets, scan = a.scans - b.scans;
      const auto &ia = d.ios[source]->stats;
      const auto &ib = io_before[source];
      if (partition.global_id(source) % 2 == 0) {
        require(put == n && !get && !scan, "mixed writer operation counts");
        auto reads = ia.by[size_t(Purpose::Delta)].reads - ib.by[size_t(Purpose::Delta)].reads;
        auto bytes =
            ia.by[size_t(Purpose::Delta)].read_bytes - ib.by[size_t(Purpose::Delta)].read_bytes;
        require(
            reads == (a.rebuild_targeted_header_reads - b.rebuild_targeted_header_reads) +
                         (a.rebuild_targeted_full_reads - b.rebuild_targeted_full_reads) +
                         (ia.art8.proof_delta_reads - ib.art8.proof_delta_reads) &&
                bytes ==
                    (a.rebuild_targeted_header_read_bytes - b.rebuild_targeted_header_read_bytes) +
                        (a.rebuild_targeted_full_read_bytes - b.rebuild_targeted_full_read_bytes) +
                        (ia.art8.proof_delta_bytes - ib.art8.proof_delta_bytes),
            "mixed writer actual IO accounting");
      } else {
        require(!put && get == 2 * n && scan == 2 * n && a.rebuilds == b.rebuilds,
                "mixed reader operation counts");
        for (size_t purpose = 0; purpose < size_t(Purpose::Count); ++purpose)
          require(ia.by[purpose].writes == ib.by[purpose].writes &&
                      ia.by[purpose].atomics == ib.by[purpose].atomics,
                  "reader mutated MN");
      }
      writes += put;
      gets += get;
      scans += scan;
      rebuilds += a.rebuilds - b.rebuilds;
    }
    std::cout << "art8_mixed_canary status=PASS cn_id=" << d.cfg.cn_id << " iterations=" << total
              << " writes=" << writes << " exact_get_checks=" << gets
              << " exact_scan_checks=" << scans << " rebuilds=" << rebuilds
              << " scope=idempotent_updates_fixed_logical_set performance_eligible=0\n";
    std::cerr << "stage_exit phase=mixed_canary status=PASS\n";
    return;
  }
  for (auto &io : d.ios)
    io->perf.Print(std::cout, "compact", name, total);
  const double operation_plus_exact_wall =
      std::chrono::duration<double>(operation_end - operation_begin).count();
  if (timed && d.cfg.options.art_ra && d.cfg.art_ra_perf && name == "scan") {
    const auto unix_anchor = std::chrono::system_clock::now().time_since_epoch();
    const auto steady_anchor = Clock::now();
    const auto unix_ns = [&](Clock::time_point point) {
      return std::chrono::duration_cast<std::chrono::nanoseconds>(unix_anchor +
                                                                  (point - steady_anchor))
          .count();
    };
    std::cout << "art_ra_query_window cn=" << d.cfg.cn_id << " window=" << d.full_scan_window
              << " coros=" << d.cfg.coros << " begin_ns=" << unix_ns(operation_begin)
              << " end_ns=" << unix_ns(operation_end) << "\n";
  }
  if (ra_query_local) {
    index_bench::art_ra::QueryLocalStats s;
    for (const auto &client : d.clients) {
      auto &c = client->ra_coverage;
      c.sample_query_local = false;
      const auto &q = c.query_local;
      s.scan_calls += q.scan_calls;
      s.extent_visits += q.extent_visits;
      s.crossed_queries += q.crossed_queries;
      s.local_seen += q.local_seen;
      s.local_samples += q.local_samples;
      s.local_ns += q.local_ns;
      s.locator_calls += q.locator_calls;
      s.locator_samples += q.locator_samples;
      s.locator_ns += q.locator_ns;
      s.rank_witness_reads += q.rank_witness_reads;
      s.rank_witness_bytes += q.rank_witness_bytes;
      s.rank_witness_reused += q.rank_witness_reused;
      s.pos_ns += q.pos_ns;
      s.ds_plan_ns += q.ds_plan_ns;
      s.meta_seen += q.meta_seen;
      s.meta_samples += q.meta_samples;
      s.meta_wire_bytes += q.meta_wire_bytes;
      s.meta_records += q.meta_records;
      s.locator_bytes += q.locator_bytes;
      s.pos_bytes += q.pos_bytes;
      s.range_prefix_bytes += q.range_prefix_bytes;
      s.ds_bytes += q.ds_bytes;
      s.meta_lookup += q.meta_lookup;
      s.meta_fills.attempts += q.meta_fills.attempts;
      s.meta_fills.allocations += q.meta_fills.allocations;
      s.meta_fills.admitted += q.meta_fills.admitted;
      s.meta_fills.budget_rejects += q.meta_fills.budget_rejects;
      s.meta_fills.busy += q.meta_fills.busy;
      s.meta_fills.duplicates += q.meta_fills.duplicates;
      s.meta_fills.already_present += q.meta_fills.already_present;
      s.meta_fills.reclaim_calls += q.meta_fills.reclaim_calls;
      s.meta_fills.evicted_objects += q.meta_fills.evicted_objects;
    }
    std::cout << "art_ra_query_local cn=" << d.cfg.cn_id << " L=" << length
              << " local_seen=" << s.local_seen << " local_samples=" << s.local_samples
              << " local_ns=" << s.local_ns << " meta_seen=" << s.meta_seen
              << " meta_samples=" << s.meta_samples << " meta_wire_bytes=" << s.meta_wire_bytes
              << " meta_records=" << s.meta_records << " locator_bytes=" << s.locator_bytes
              << " pos_bytes=" << s.pos_bytes << " range_prefix_bytes=" << s.range_prefix_bytes
              << " ds_bytes=" << s.ds_bytes << " locator_calls=" << s.locator_calls
              << " locator_samples=" << s.locator_samples << " locator_ns=" << s.locator_ns
              << " rank_witness_reads=" << s.rank_witness_reads
              << " rank_witness_bytes=" << s.rank_witness_bytes
              << " rank_witness_reused=" << s.rank_witness_reused << " pos_ns=" << s.pos_ns
              << " ds_plan_ns=" << s.ds_plan_ns << '\n';
    for (size_t source = 0; source < d.clients.size(); ++source) {
      const auto &q = d.clients[source]->ra_coverage.query_local;
      std::cout << "art_ra_codec_cpu cn=" << d.cfg.cn_id << " window=" << d.full_scan_window
                << " L=" << length << " source=" << source << " samples=" << q.local_samples
                << " locator_calls=" << q.locator_calls << " locator_samples=" << q.locator_samples
                << " locator_ns=" << q.locator_ns << " first_pos_ns=" << q.pos_ns
                << " ds_plan_ns=" << q.ds_plan_ns << " parse_merge_ns=" << q.local_ns << "\n";
    }
    const auto &lookup = s.meta_lookup;
    const auto &fills = s.meta_fills;
    require(lookup.lookups ==
                lookup.hits + lookup.empty + lookup.conflict + lookup.busy + lookup.geometry,
            "Meta lookup counter closure");
    std::cout << "art_ra_meta_lookup cn=" << d.cfg.cn_id << " window=" << d.full_scan_window
              << " L=" << length << " lookups=" << lookup.lookups << " hits=" << lookup.hits
              << " probes=" << lookup.probes << " lookup_samples=" << lookup.lookup_samples
              << " lookup_ns=" << lookup.lookup_ns << " empty=" << lookup.empty
              << " conflict=" << lookup.conflict << " busy=" << lookup.busy
              << " geometry=" << lookup.geometry
              << " navigation_lookups=" << lookup.navigation_lookups
              << " navigation_hits=" << lookup.navigation_hits
              << " fill_attempts=" << fills.attempts << " fill_admitted=" << fills.admitted
              << " fill_budget_rejects=" << fills.budget_rejects << " fill_busy=" << fills.busy
              << " fill_duplicates=" << fills.duplicates
              << " fill_already_present=" << fills.already_present
              << " reclaim_calls=" << fills.reclaim_calls
              << " evicted_objects=" << fills.evicted_objects << "\n";
    std::cout << "art_ra_extent_window cn=" << d.cfg.cn_id << " window=" << d.full_scan_window
              << " L=" << length << " scan_calls=" << s.scan_calls
              << " extent_visits=" << s.extent_visits << " crossed_queries=" << s.crossed_queries
              << "\n";
    for (size_t source = 0; source < d.clients.size(); ++source) {
      const auto &p = d.clients[source]->ra_coverage.delta_plans;
      if (p.calls)
        std::cout << "art_ra_delta_plan cn=" << d.cfg.cn_id << " window=" << d.full_scan_window
                  << " L=" << length << " source=" << source << " calls=" << p.calls
                  << " bounded=" << p.bounded << " fallback=" << p.fallback << " zero=" << p.zero
                  << " two=" << p.two << " bytes=" << p.bytes << " candidates=" << p.candidates
                  << " refine_attempts=" << p.refine_attempts << " refined=" << p.refined
                  << " partial=" << p.partial << " unknown_bytes=" << p.unknown_bytes
                  << " obsolete_skipped=" << p.obsolete_skipped
                  << " obsolete_learned=" << p.obsolete_learned << "\n";
    }
  }
  if (ra_maintenance) {
    using namespace std::chrono;
    const auto unix_anchor = system_clock::now().time_since_epoch();
    const auto steady_anchor = Clock::now();
    const auto unix_ns = [&](Clock::time_point point) {
      return duration_cast<nanoseconds>(unix_anchor + (point - steady_anchor)).count();
    };
    std::cout << "art_ra_load_window cn=" << d.cfg.cn_id << " begin_ns=" << unix_ns(operation_begin)
              << " end_ns=" << unix_ns(operation_end) << '\n';
    for (unsigned k = 0; k < 2; ++k) {
      index_bench::art_ra::MaintenanceSample sum;
      uint64_t events = 0;
      for (const auto &client : d.clients) {
        const auto &c = client->ra_coverage;
        const auto &v = c.maintenance_samples[k];
        events += k ? c.splits : c.ordinary;
        sum.samples += v.samples;
        sum.total_ns += v.total_ns;
        sum.delta_retries += v.delta_retries;
        for (size_t i = 0; i < sum.ns.size(); ++i)
          sum.ns[i] += v.ns[i];
      }
      const auto &ns = sum.ns;
      std::cout << "art_ra_maintenance cn=" << d.cfg.cn_id << " kind=" << (k ? "split" : "ordinary")
                << " events=" << events << " samples=" << sum.samples
                << " total_ns=" << sum.total_ns << " read_ns=" << ns[0] << " retry_ns=" << ns[1]
                << " merge_ns=" << ns[2] << " build_ns=" << ns[3] << " write_ns=" << ns[4]
                << " publish_ns=" << ns[5] << " delta_retries=" << sum.delta_retries << '\n';
    }
    constexpr std::array<std::string_view, size_t(index_bench::art_ra::SplitStep::Count)>
        split_steps{"lock_q",        "lock_p",      "read_p",     "read_incoming", "freeze",
                    "install",       "write_node",  "redirect",   "commit",        "unlock_q_retry",
                    "cached_parent", "find_parent", "retry_root", "pause"};
    for (unsigned k = 0; k < 2; ++k) {
      index_bench::art_ra::SplitPublicationStats sum;
      for (const auto &client : d.clients)
        sum += client->ra_coverage.split_publication[k];
      const auto kind = k ? "migration" : "local";
      std::cout << "art_ra_split_publish cn=" << d.cfg.cn_id << " kind=" << kind
                << " events=" << sum.events << " samples=" << sum.samples
                << " total_ns=" << sum.total_ns << " find_parent_walks=" << sum.find_parent_walks
                << " cached_parent_edge=" << sum.cached_parent_edge
                << " cached_parent_walk=" << sum.cached_parent_walk
                << " q_locked=" << sum.lock_failures[0][0]
                << " q_changed=" << sum.lock_failures[0][1]
                << " q_retired=" << sum.lock_failures[0][2]
                << " p_locked=" << sum.lock_failures[1][0]
                << " p_changed=" << sum.lock_failures[1][1]
                << " p_retired=" << sum.lock_failures[1][2] << '\n';
      for (size_t i = 0; i < split_steps.size(); ++i) {
        const auto &s = sum.steps[i];
        std::cout << "art_ra_split_step cn=" << d.cfg.cn_id << " kind=" << kind
                  << " step=" << split_steps[i] << " calls=" << s.calls << " ns=" << s.ns
                  << " upper_reads=" << s.upper_reads << " wqe=" << s.wqe << '\n';
      }
    }
    for (const auto &client : d.clients)
      client->ra_coverage.sample_maintenance = false;
  }
  // Audit-only output after join: reuse already-recorded timestamps; no per-op hooks.
  if (d.control) {
    const auto steady_now = Clock::now();
    const auto unix_now = std::chrono::system_clock::now();
    const auto steady_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(steady_now.time_since_epoch()).count();
    const auto unix_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(unix_now.time_since_epoch()).count();
    std::cout << "phase_clock_anchor phase=" << name << " L=" << length << " cn_id=" << d.cfg.cn_id
              << " steady_ns=" << steady_ns << " unix_ns=" << unix_ns << "\n";
    for (size_t source = 0; source < d.source_begin.size(); ++source) {
      auto b = std::chrono::duration_cast<std::chrono::nanoseconds>(
                   d.source_begin[source].time_since_epoch())
                   .count();
      auto e = std::chrono::duration_cast<std::chrono::nanoseconds>(
                   d.source_end[source].time_since_epoch())
                   .count();
      std::cout << "source_window phase=" << name << " L=" << length << " cn_id=" << d.cfg.cn_id
                << " source=" << source << " begin_steady_ns=" << b << " end_steady_ns=" << e
                << " elapsed_ns=" << (e - b) << "\n";
    }
  }
  // All workers are joined and validated before output. Fast workers cannot
  // contend on this log stream while slower workers still execute the phase.
  for (uint32_t t = 0; t < d.cfg.threads; ++t) {
    const auto &result = worker_results[t];
    std::cout << "cpu_binding phase=" << name << " thread=" << t << " expected=" << d.cfg.cpu + t
              << " actual=" << result.actual_cpu << " mask_count=1\n";
    for (uint32_t c = 0; c < d.cfg.coros; ++c)
      std::cout << "source_complete phase=" << name << " thread=" << t << " coro=" << c
                << " source=" << t * d.cfg.coros + c << " ops=" << result.source_ops[c] << "\n";
  }
  const double wall = std::chrono::duration<double>(Clock::now() - begin).count();
  auto cache = d.index->cache.counters();
  uint64_t returned_after = 0;
  for (const auto &client : d.clients)
    returned_after += client->stats.returned_records;
  const bool common = d.cfg.trace_mode == "common";
  // Process-wide phase CPU includes worker startup and coordination. Do not
  // relabel this as pure index CPU or an individual request latency.
  if (name == "ycsbe") {
    for (size_t source = 0; source < d.scan_read_shapes.size(); ++source)
      for (const auto &sample : d.scan_read_shapes[source]) {
        std::cout << "art_ra_scan_read_shape cn=" << d.cfg.cn_id << " source=" << source
                  << " local=" << sample.sequence << " api_ns=" << sample.api_ns
                  << " meta_hits=" << sample.meta_hits << " meta_misses=" << sample.meta_misses;
        for (size_t i = 0; i < sample.reads.size(); ++i)
          std::cout << " r" << i << '=' << sample.reads[i] << " b" << i << '=' << sample.bytes[i];
        std::cout << '\n';
      }
    EScanSegments sum;
    for (const auto &v : d.e_scan_segments) {
      sum.samples += v.samples;
      sum.before_api_ns += v.before_api_ns;
      sum.api_ns += v.api_ns;
      sum.after_api_ns += v.after_api_ns;
      sum.base_control_calls += v.base_control_calls;
      sum.base_control_ns += v.base_control_ns;
      sum.delta_control_calls += v.delta_control_calls;
      sum.delta_control_ns += v.delta_control_ns;
    }
    std::cout << "art_ra_e_scan_segments cn=" << d.cfg.cn_id << " samples=" << sum.samples
              << " before_api_ns=" << sum.before_api_ns << " api_ns=" << sum.api_ns
              << " after_api_ns=" << sum.after_api_ns
              << " base_control_calls=" << sum.base_control_calls
              << " base_control_ns=" << sum.base_control_ns
              << " delta_control_calls=" << sum.delta_control_calls
              << " delta_control_ns=" << sum.delta_control_ns
              << " clock=steady sample_period=4096\n";
  }
  const double cpu_seconds = double(cpu_end - cpu_begin) / CLOCKS_PER_SEC;
  std::cout << "phase_cpu phase=" << name << " L=" << length
            << " scope=launch_to_join includes_coordination=1"
            << " cpu_seconds=" << cpu_seconds
            << " cpu_ns_per_op=" << (total ? cpu_seconds * 1e9 / total : 0) << '\n';
  {
    uint64_t samples = 0, suspends = 0, ns = 0;
    for (auto &io : d.ios) {
      samples += io->stats.proxy_wait.awaits;
      suspends += io->stats.proxy_wait.suspends;
      ns += io->stats.proxy_wait.wait_ns;
    }
    std::cout << "cn_proxy_wait phase=" << name << " L=" << length << " samples=" << samples
              << " suspends=" << suspends << " wait_ns=" << ns << " sample_period=1024\n";
  }
  {
    auto s = cn_read_proxy::registry.snapshot();
    require(s.pending == 0 && s.live_bytes == 0 && s.active_rounds == 0,
            "proxy leaked pending or live buffers after join");
    for (size_t i = 0; i < s.counters.size(); ++i) {
      auto c = s.counters[i];
      std::cout << "cn_proxy_phase phase=" << name << " L=" << length << " purpose=" << i
                << " enabled=" << cn_read_proxy::enabled.load()
                << " inflight_hit=" << c.inflight_hit << " completed_hit=" << c.completed_hit
                << " no_extent=" << c.no_extent << " other_round=" << c.other_round
                << " other_purpose=" << c.other_purpose << " coverage_miss=" << c.coverage_miss
                << " disjoint=" << c.disjoint
                << " base_completed_overlap=" << c.base_completed_overlap
                << " retention_bypass=" << c.retention_bypass
                << " active_rounds=" << s.active_rounds << " peak_rounds=" << s.peak_rounds
                << " round_joins=" << s.joins << " new_rounds=" << s.new_rounds
                << " frozen_closed=" << s.frozen_closed << " header_freezes=" << s.header_freezes
                << " frozen_members=" << s.frozen_members
                << " max_frozen_members=" << s.max_frozen_members << " requests=" << c.requests
                << " leaders=" << c.leaders << " followers=" << c.followers
                << " bypass=" << c.bypass << " saved_bytes=" << c.saved_bytes
                << " waiters=" << c.waiters << " wakes=" << c.wakes << " failed=" << c.failed
                << " peak_bytes=" << s.peak_bytes << " live_bytes=" << s.live_bytes
                << " pending=" << s.pending << "\n";
    }
  }
  {
    index_bench::tree_group::QueryCRCPolicyCounts c{};
    for (size_t source = 0; source < d.ios.size(); ++source) {
      auto &a = d.ios[source]->stats.query_crc_policy;
      auto &b = io_before[source].query_crc_policy;
      c.Base_records += a.Base_records - b.Base_records;
      c.Base_checked += a.Base_checked - b.Base_checked;
      c.Base_skipped += a.Base_skipped - b.Base_skipped;
      c.Delta_records += a.Delta_records - b.Delta_records;
      c.Delta_checked += a.Delta_checked - b.Delta_checked;
    }
    std::cout << "query_crc_policy_work window=" << d.full_scan_window << " cn=" << d.cfg.cn_id
              << " phase=" << name << " L=" << length << " timed=" << timed
              << " Base_enabled=" << !normal_query
              << " Delta_enabled=1 crc_field_bytes=4 Base_records=" << c.Base_records
              << " Base_checked=" << c.Base_checked << " Base_skipped=" << c.Base_skipped
              << " Delta_records=" << c.Delta_records << " Delta_checked=" << c.Delta_checked
              << "\n";
  }
  if (dmindex::perf::Config::FromEnvironment().enabled) {
    dmindex::rdma_observation::Counters total_observation;
    index_bench::tree_group::Io::CrcPairs pairs;
    for (const auto &io : d.ios) {
      total_observation += io->observation.counts;
      const auto &p = io->crc_pairs;
      pairs.parent_calls += p.parent_calls;
      pairs.parent_samples += p.parent_samples;
      pairs.parent_wall_ns += p.parent_wall_ns;
      pairs.total_crc_calls += p.total_crc_calls;
      pairs.total_crc_bytes += p.total_crc_bytes;
      pairs.crc_calls += p.crc_calls;
      pairs.crc_bytes += p.crc_bytes;
      pairs.crc_wall_ns += p.crc_wall_ns;
    }
    dmindex::rdma_observation::print(std::cout, total_observation, std::string(name).c_str(),
                                     d.cfg.cn_id, "art8");
    if (observe_cq) {
      for (size_t worker = 0; worker < worker_results.size(); ++worker) {
        const auto &q = worker_results[worker].cq;
        std::cout << "mn_cq_split phase=" << name << " cn=" << d.cfg.cn_id << " worker=" << worker
                  << " cpu=" << worker_results[worker].actual_cpu << " read_arms=" << q.read_arms
                  << " read_split=" << q.read_split << " read_unpaired=" << q.read_unpaired
                  << " read_armed_after_poll=" << q.read_armed_after_poll
                  << " read_pending=" << q.read_pending
                  << " suspend_to_poll_ns=" << q.suspend_to_poll_ns
                  << " poll_to_resume_ns=" << q.poll_to_resume_ns
                  << " resume_to_consume_ns=" << q.resume_to_consume_ns
                  << " sampled_read_batches=" << q.sampled_read_batches
                  << " sampled_read_batch_dispatch_ns=" << q.sampled_read_batch_dispatch_ns
                  << " aux_poll_installed=" << q.aux_poll_installed
                  << " aux_resume_installed=" << q.aux_resume_installed
                  << " aux_before_poll=" << q.aux_before_poll
                  << " aux_between_cqes=" << q.aux_between_cqes << " aux_resume=" << q.aux_resume
                  << " dpu_cq_drains=" << q.dpu_cq_drains
                  << " gap_empty_samples=" << q.gap_samples[0] << " gap_empty_ns=" << q.gap_ns[0]
                  << " gap_nonempty_samples=" << q.gap_samples[1]
                  << " gap_nonempty_ns=" << q.gap_ns[1]
                  << " gap_sample_period=" << q.GapSamplePeriod;
        const auto histogram = [](const char *key, const auto &values) {
          std::cout << ' ' << key << '=';
          bool first = true;
          for (const auto value : values) {
            if (!first)
              std::cout << ',';
            std::cout << value;
            first = false;
          }
        };
        histogram("sampled_polls", q.sampled_polls);
        histogram("read_batch_sizes", q.read_batch_sizes);
        histogram("read_positions", q.read_positions);
        std::cout << '\n';
        if (q.observe_resumes) {
          for (unsigned batch = 1; batch < q.resumes.size(); ++batch)
            for (unsigned position = 0; position < batch; ++position) {
              const auto &cohort = q.resumes[batch][position];
              if (!cohort.samples)
                continue;
              std::cout << "mn_cq_resume_cohort phase=" << name << " cn=" << d.cfg.cn_id
                        << " worker=" << worker << " batch=" << batch << " position=" << position
                        << " samples=" << cohort.samples
                        << " previous_resumes=" << cohort.previous_resumes
                        << " previous_resume_ns=" << cohort.previous_resume_ns
                        << " poll_to_resume_ns=" << cohort.poll_to_resume_ns
                        << " own_resumes=" << cohort.own_resumes
                        << " own_resume_ns=" << cohort.own_resume_ns << '\n';
            }
          const auto &w = worker_results[worker];
          std::cout << "mn_cq_worker_pmu phase=" << name << " cn=" << d.cfg.cn_id
                    << " worker=" << worker << " cpu=" << w.actual_cpu
                    << " thread_cpu_ns=" << w.cq_cpu_ns;
          for (size_t i = 0; i < CqWorkerPmu::names.size(); ++i)
            std::cout << ' ' << CqWorkerPmu::names[i] << '=' << w.cq_pmu[i] << ' '
                      << CqWorkerPmu::names[i] << "_running_ppm=" << w.cq_pmu_running[i] << ' '
                      << CqWorkerPmu::names[i] << "_error=" << w.cq_pmu_errors[i];
          std::cout << '\n';
        }
      }
    }
    const auto &read = total_observation.futures[0];
    std::cout << "mn_read_wait_sample phase=" << name << " cn=" << d.cfg.cn_id
              << " samples=" << read.samples << " wait_ns=" << read.wait_ns
              << " suspends=" << read.suspends << " completed=" << read.completed
              << " scope=suspend_to_completion_consumption\n";
    std::cout << "crc_pair_obs phase=" << name << " L=" << length << " cn=" << d.cfg.cn_id
              << " parent_calls=" << pairs.parent_calls
              << " parent_samples=" << pairs.parent_samples
              << " parent_wall_ns=" << pairs.parent_wall_ns
              << " total_crc_calls=" << pairs.total_crc_calls
              << " total_crc_bytes=" << pairs.total_crc_bytes
              << " paired_crc_calls=" << pairs.crc_calls << " paired_crc_bytes=" << pairs.crc_bytes
              << " paired_crc_wall_ns=" << pairs.crc_wall_ns
              << " scope=sampled_parser_cohort_including_child_clock_cost" << std::endl;
  }
  if (common) {
    using P = ClientStats::PutBatchStats;
    std::array<uint64_t, P::Count> sum{};
    for (size_t i = 0; i < d.clients.size(); ++i)
      for (size_t j = 0; j < P::Count; ++j)
        sum[j] += d.clients[i]->stats.put_batch.v[j] - protocol_before[i].put_batch.v[j];
    std::cout << "load_put_batch_stats phase=" << name << " L=" << length << " cn=" << d.cfg.cn_id;
    for (size_t j = 0; j < P::Count; ++j)
      std::cout << " " << P::names[j] << "=" << sum[j];
    std::cout << " scope=Put_cached_candidate_success_keeps_Owner_and_FAA_validation" << std::endl;
  }
  if (common && d.cfg.options.layout.delta_ds12) {
    using D = ClientStats::DSStats;
    std::array<uint64_t, D::Count> sum{};
    for (size_t i = 0; i < d.clients.size(); ++i)
      for (size_t j = 0; j < D::Count; ++j)
        sum[j] += d.clients[i]->stats.ds.v[j] - protocol_before[i].ds.v[j];
    std::cout << "ds12_stats phase=" << name << " L=" << length << " cn=" << d.cfg.cn_id;
    for (size_t j = 0; j < D::Count; ++j)
      std::cout << " " << D::names[j] << "=" << sum[j];
    std::cout << " slot_bytes=4 atomic_width_bytes=8 count_bits=10 tail_bits=22 wire_version="
              << unsigned(d.cfg.options.layout.cold_owner_hot             ? 9
                          : d.cfg.options.layout.upper_range_hot          ? 7
                          : d.cfg.options.layout.delta_ds_code_bits == 16 ? 5
                                                                          : 4)
              << " code_bits=" << unsigned(d.cfg.options.layout.delta_ds_code_bits) << " max_spans="
              << (std::getenv("DMINDEX_DELTA_DS_MAX_SPANS")
                      ? std::getenv("DMINDEX_DELTA_DS_MAX_SPANS")
                      : "1")
              << " scope=DS_subsets_not_additive_to_IO" << std::endl;
  }
  if (common) {
    ClientStats::ScanTwoBatchStats sum;
    for (size_t i = 0; i < d.clients.size(); ++i) {
      auto &a = d.clients[i]->stats.scan_two_batch;
      auto &b = protocol_before[i].scan_two_batch;
      sum.queries += a.queries - b.queries;
      sum.cached_candidates += a.cached_candidates - b.cached_candidates;
      sum.header_batches += a.header_batches - b.header_batches;
      sum.completed += a.completed - b.completed;
      sum.meta_fallbacks += a.meta_fallbacks - b.meta_fallbacks;
      sum.payload_fallbacks += a.payload_fallbacks - b.payload_fallbacks;
      sum.header_failures += a.header_failures - b.header_failures;
      sum.next_extent_attempts += a.next_extent_attempts - b.next_extent_attempts;
      sum.cross_extent_queries += a.cross_extent_queries - b.cross_extent_queries;
    }
    std::cout << "scan_two_batch_stats phase=" << name << " L=" << length << " cn=" << d.cfg.cn_id
              << " queries=" << sum.queries << " cached_candidates=" << sum.cached_candidates
              << " header_batches=" << sum.header_batches << " completed=" << sum.completed
              << " meta_fallbacks=" << sum.meta_fallbacks
              << " payload_fallbacks=" << sum.payload_fallbacks
              << " header_failures=" << sum.header_failures
              << " next_extent_attempts=" << sum.next_extent_attempts
              << " cross_extent_queries=" << sum.cross_extent_queries
              << " scope=per_client_plain_counters" << std::endl;
  }
  if (common) {
    using P = ClientStats::PutApiProfile;
    for (unsigned bucket = 0; bucket < 4; ++bucket) {
      P::Bucket sum;
      for (size_t i = 0; i < d.clients.size(); ++i) {
        const auto &a = d.clients[i]->stats.put_api_profile.buckets[bucket];
        const auto &b = protocol_before[i].put_api_profile.buckets[bucket];
        sum.samples += a.samples - b.samples;
        sum.successes += a.successes - b.successes;
        sum.wall_ns += a.wall_ns - b.wall_ns;
        sum.api_samples += a.api_samples - b.api_samples;
        sum.api_wall_ns += a.api_wall_ns - b.api_wall_ns;
        for (size_t k = 0; k < P::Count; ++k) {
          sum.phase_ns[k] += a.phase_ns[k] - b.phase_ns[k];
          sum.phase_calls[k] += a.phase_calls[k] - b.phase_calls[k];
        }
      }
      if (!sum.samples)
        continue;
      std::cout << "put_api_bucket phase=" << name << " L=" << length << " cn=" << d.cfg.cn_id
                << " bucket=" << bucket << " own_maintenance=" << (bucket & 1)
                << " extent_recovery=" << ((bucket >> 1) & 1) << " samples=" << sum.samples
                << " successes=" << sum.successes << " entry_wall_ns=" << sum.wall_ns
                << " api_samples=" << sum.api_samples << " api_wall_ns=" << sum.api_wall_ns;
      for (size_t k = 0; k < P::Count; ++k)
        std::cout << " " << P::names[k] << "_ns=" << sum.phase_ns[k] << " " << P::names[k]
                  << "_calls=" << sum.phase_calls[k];
      std::cout << " scope=disjoint_top_level_Put_wall_not_CPU API_cohort=1 "
                   "recovery_does_not_imply_other_writer=1 append_publish_excludes_Upper=1"
                << std::endl;
    }
  }
  if (common) {
    using W = ClientStats::WriteContextStats;
    W sum;
    for (size_t i = 0; i < d.clients.size(); ++i) {
      auto &a = d.clients[i]->stats.write_context;
      auto &b = protocol_before[i].write_context;
      for (size_t k = 0; k < W::Count; ++k)
        sum.v[k] += a.v[k] - b.v[k];
    }
    std::cout << "write_context_cache_stats phase=" << name << " L=" << length
              << " cn=" << d.cfg.cn_id;
    for (size_t k = 0; k < W::Count; ++k)
      std::cout << " " << W::names[k] << "=" << sum.v[k];
    std::cout << " scope=EntryClient_Load_only no_cached_live_Open=1" << std::endl;
  }
  if (common) {
    ClientStats::CachedLeafRefreshStats sum;
    for (size_t i = 0; i < d.clients.size(); ++i) {
      auto &a = d.clients[i]->stats.cached_leaf_refresh;
      auto &b = protocol_before[i].cached_leaf_refresh;
      sum.attempts += a.attempts - b.attempts;
      sum.unchanged += a.unchanged - b.unchanged;
      sum.refreshed += a.refreshed - b.refreshed;
      sum.owner_unavailable += a.owner_unavailable - b.owner_unavailable;
      sum.unrefreshable += a.unrefreshable - b.unrefreshable;
      sum.owner_locked += a.owner_locked - b.owner_locked;
      sum.owner_invalid += a.owner_invalid - b.owner_invalid;
      sum.header_reuse_attempts += a.header_reuse_attempts - b.header_reuse_attempts;
      sum.header_reused += a.header_reused - b.header_reused;
      sum.header_reuse_fallbacks += a.header_reuse_fallbacks - b.header_reuse_fallbacks;
      sum.header_reuse_same += a.header_reuse_same - b.header_reuse_same;
      sum.header_reuse_changed += a.header_reuse_changed - b.header_reuse_changed;
    }
    std::cout << "cached_leaf_refresh_stats phase=" << name << " L=" << length
              << " cn=" << d.cfg.cn_id << " attempts=" << sum.attempts
              << " unchanged=" << sum.unchanged << " refreshed=" << sum.refreshed
              << " owner_unavailable=" << sum.owner_unavailable
              << " unrefreshable=" << sum.unrefreshable << " owner_locked=" << sum.owner_locked
              << " owner_invalid=" << sum.owner_invalid
              << " header_reuse_attempts=" << sum.header_reuse_attempts
              << " header_reused=" << sum.header_reused
              << " header_reuse_fallbacks=" << sum.header_reuse_fallbacks
              << " header_reuse_same=" << sum.header_reuse_same
              << " header_reuse_changed=" << sum.header_reuse_changed
              << " scope=per_client_plain_counters" << std::endl;
  }
  if (common) {
    ClientStats::SealedGetStats sum;
    for (size_t i = 0; i < d.clients.size(); ++i) {
      auto &a = d.clients[i]->stats.sealed_get;
      auto &b = protocol_before[i].sealed_get;
      sum.ready += a.ready - b.ready;
      sum.not_ready += a.not_ready - b.not_ready;
      sum.completed += a.completed - b.completed;
      sum.post_redirect += a.post_redirect - b.post_redirect;
    }
    std::cout << "sealed_get_stats phase=" << name << " L=" << length << " cn=" << d.cfg.cn_id
              << " ready=" << sum.ready << " not_ready=" << sum.not_ready
              << " completed=" << sum.completed << " post_redirect=" << sum.post_redirect
              << " fixed_T=1 initial_Redirect_rejected=1 Put_unchanged=1" << std::endl;
  }
  if (common) {
    ClientStats::BusyCacheStats sum;
    for (size_t i = 0; i < d.clients.size(); ++i) {
      auto &a = d.clients[i]->stats.busy_cache;
      auto &b = protocol_before[i].busy_cache;
      sum.contexts += a.contexts - b.contexts;
      sum.cache_retries += a.cache_retries - b.cache_retries;
      sum.budget_fallbacks += a.budget_fallbacks - b.budget_fallbacks;
    }
    std::cout << "busy_cache_retry_stats phase=" << name << " L=" << length << " cn=" << d.cfg.cn_id
              << " contexts=" << sum.contexts << " cache_retries=" << sum.cache_retries
              << " budget_fallbacks=" << sum.budget_fallbacks
              << " per_request_limit=4 proof_owner_errors_root=1 global_retry_caps_unchanged=1"
              << std::endl;
  }
  if (common) {
    ClientStats::LoadCacheRepairStats sum;
    for (size_t i = 0; i < d.clients.size(); ++i) {
      auto &a = d.clients[i]->stats.load_cache_repair;
      auto &b = protocol_before[i].load_cache_repair;
      sum.failed_proofs += a.failed_proofs - b.failed_proofs;
      sum.erased += a.erased - b.erased;
      sum.erase_races += a.erase_races - b.erase_races;
      sum.shallower_steps += a.shallower_steps - b.shallower_steps;
      sum.ancestor_hits += a.ancestor_hits - b.ancestor_hits;
      sum.exhausted += a.exhausted - b.exhausted;
    }
    std::cout << "load_cache_repair_stats phase=" << name << " L=" << length
              << " cn=" << d.cfg.cn_id << " failed_proofs=" << sum.failed_proofs
              << " erased=" << sum.erased << " erase_races=" << sum.erase_races
              << " shallower_steps=" << sum.shallower_steps
              << " ancestor_hits=" << sum.ancestor_hits << " exhausted=" << sum.exhausted
              << " max_ancestor_steps=3 slot_Header_owner_checks_retained=1" << std::endl;
  }
  if (common) {
    ClientStats::LoadOwnerStats sum;
    for (size_t i = 0; i < d.clients.size(); ++i) {
      auto &a = d.clients[i]->stats.load_owner_prefix;
      auto &b = protocol_before[i].load_owner_prefix;
      sum.requests += a.requests - b.requests;
      sum.initial_bytes += a.initial_bytes - b.initial_bytes;
      sum.fallbacks += a.fallbacks - b.fallbacks;
      sum.fallback_bytes += a.fallback_bytes - b.fallback_bytes;
      sum.validated += a.validated - b.validated;
    }
    std::cout << "load_owner_prefix_stats phase=" << name << " L=" << length
              << " cn=" << d.cfg.cn_id << " requests=" << sum.requests
              << " initial_bytes=" << sum.initial_bytes << " fallbacks=" << sum.fallbacks
              << " fallback_bytes=" << sum.fallback_bytes << " validated=" << sum.validated
              << " query_cache_publish=0" << std::endl;
  }
  if (common) {
    uint64_t builds = 0, records = 0;
    for (size_t i = 0; i < d.clients.size(); ++i) {
      auto &a = d.clients[i]->stats;
      auto &b = protocol_before[i];
      builds += a.rebuild_wire_view_builds - b.rebuild_wire_view_builds;
      records += a.rebuild_wire_view_records - b.rebuild_wire_view_records;
    }
    std::cout << "load_rebuild_views_stats phase=" << name << " L=" << length
              << " cn=" << d.cfg.cn_id << " builds=" << builds << " record_wires=" << records
              << " geometry_rebuilt=1 CRC_fields_preserved=1" << std::endl;
  }
  if (common) {
    ClientStats::PublishUpperIO sum;
    for (size_t i = 0; i < d.clients.size(); ++i) {
      auto &a = d.clients[i]->stats.publish_upper_io;
      auto &b = protocol_before[i].publish_upper_io;
      sum.attempts += a.attempts - b.attempts;
      sum.reads += a.reads - b.reads;
      sum.read_bytes += a.read_bytes - b.read_bytes;
      sum.stages += a.stages - b.stages;
      sum.atomics += a.atomics - b.atomics;
    }
    std::cout << "publish_upper_io phase=" << name << " L=" << length << " cn=" << d.cfg.cn_id
              << " attempts=" << sum.attempts << " reads=" << sum.reads
              << " read_bytes=" << sum.read_bytes << " stages=" << sum.stages
              << " atomics=" << sum.atomics << " scope=subset_of_Upper_not_additive" << std::endl;
  }
  if (common) {
    using PC = index_bench::tree_group::RangePublishCounters;
    for (size_t kind = 0; kind < 2; ++kind) {
      PC sum;
      for (size_t i = 0; i < d.clients.size(); ++i) {
        auto &a = d.clients[i]->stats.publish_upper_detail[kind];
        auto &b = protocol_before[i].publish_upper_detail[kind];
        for (size_t j = 0; j < PC::Count; ++j)
          sum.values[j] += a.values[j] - b.values[j];
      }
      std::cout << "publish_upper_detail phase=" << name << " L=" << length << " cn=" << d.cfg.cn_id
                << " kind=" << (kind ? "split" : "ordinary");
      for (size_t j = 0; j < PC::Count; ++j)
        std::cout << " " << PC::names[j] << "=" << sum.values[j];
      std::cout << " scope=publication_callbacks_only partition=root_node_lock_incoming_mutation"
                << std::endl;
    }
  }
  if (common) {
    uint64_t rebuilds = 0, ordinary = 0, splits = 0, image_bytes = 0;
    for (size_t i = 0; i < d.clients.size(); ++i) {
      auto &a = d.clients[i]->stats;
      auto &b = protocol_before[i];
      rebuilds += a.rebuilds - b.rebuilds;
      ordinary += a.ordinary_rebuilds - b.ordinary_rebuilds;
      splits += a.extent_splits - b.extent_splits;
      image_bytes += a.range_rebuild_image_write_bytes - b.range_rebuild_image_write_bytes;
    }
    std::cout << "maintenance_event_counts phase=" << name << " L=" << length
              << " cn=" << d.cfg.cn_id << " rebuilds=" << rebuilds << " ordinary=" << ordinary
              << " splits=" << splits << " new_image_write_bytes=" << image_bytes
              << " source=existing_client_counters" << std::endl;
  }
  if (common && name == "load") {
    ClientStats::RebuildWallTiming sum;
    bool exact = true;
    for (size_t i = 0; i < d.clients.size(); ++i) {
      auto &a = d.clients[i]->stats.rebuild_wall;
      auto &b = protocol_before[i].rebuild_wall;
      sum.attempts += a.attempts - b.attempts;
      sum.completed += a.completed - b.completed;
      sum.failed += a.failed - b.failed;
      sum.total_ns += a.total_ns - b.total_ns;
      sum.post_seal_ns += a.post_seal_ns - b.post_seal_ns;
      exact = exact && b.completed == 0;
      if (a.completed > b.completed) {
        sum.min_ns = std::min(sum.min_ns, a.min_ns);
        sum.max_ns = std::max(sum.max_ns, a.max_ns);
      }
    }
    std::cout << "rebuild_wall_timing phase=" << name << " cn=" << d.cfg.cn_id
              << " attempts=" << sum.attempts << " completed=" << sum.completed
              << " failed=" << sum.failed << " total_ns=" << sum.total_ns
              << " post_seal_ns=" << sum.post_seal_ns
              << " min_ns=" << (sum.completed && exact ? sum.min_ns : 0)
              << " max_ns=" << (exact ? sum.max_ns : 0) << " min_max_phase_exact=" << exact
              << " clock=steady scope=rebuild_entry_to_return_after_all_fresh_Open "
                 "includes=claim_CPU_RDMA_publish_cleanup_and_coroutine_scheduling"
              << std::endl;
  }
  if (common && name == "load" && rebuild_profile::sample_log2() >= 0) {
    namespace rp = rebuild_profile;
    uint64_t attempts = 0, selected = 0, aborted = 0;
    for (size_t i = 0; i < d.clients.size(); ++i) {
      auto &a = d.clients[i]->stats.rebuild_phases;
      auto &b = protocol_before[i].rebuild_phases;
      attempts += a.attempts - b.attempts;
      selected += a.selected - b.selected;
      aborted += a.aborted - b.aborted;
    }
    std::cout << "rebuild_phase_control phase=load cn=" << d.cfg.cn_id
              << " log2=" << rp::sample_log2() << " attempts=" << attempts
              << " selected=" << selected << " aborted=" << aborted
              << " sampling=source_private_xorshift" << std::endl;
    for (unsigned kind = 0; kind < 2; ++kind) {
      rp::Group sum;
      uint64_t events = 0;
      bool exact = true;
      for (size_t i = 0; i < d.clients.size(); ++i) {
        auto &a = d.clients[i]->stats;
        auto &b = protocol_before[i];
        sum.add_delta(a.rebuild_phases.groups[kind], b.rebuild_phases.groups[kind]);
        exact = exact && !b.rebuild_phases.groups[kind].samples;
        events += kind ? (a.extent_splits - b.extent_splits)
                       : (a.ordinary_rebuilds - b.ordinary_rebuilds);
      }
      std::cout << "rebuild_phase_summary phase=load cn=" << d.cfg.cn_id
                << " kind=" << (kind ? "split" : "ordinary") << " events=" << events
                << " samples=" << sum.samples << " total_ns=" << sum.total_ns
                << " base_records=" << sum.base_records << " delta_records=" << sum.delta_records
                << " base_bytes=" << sum.base_bytes << " delta_bytes=" << sum.delta_bytes
                << " outputs=" << sum.outputs << " output_records=" << sum.output_records
                << " output_bytes=" << sum.output_bytes << " reuses=" << sum.reuses
                << " min_ns=" << (sum.samples && exact ? sum.min_ns : 0)
                << " max_ns=" << (exact ? sum.max_ns : 0) << " min_max_exact=" << exact << " hist=";
      for (unsigned j = 0; j < sum.hist.size(); ++j)
        std::cout << (j ? "," : "") << sum.hist[j];
      std::cout << " wall_clock=steady sync_CPU=thread_clock_outside_await "
                   "await_scope=call_issue_to_return_includes_IO_CPU_and_scheduling"
                << std::endl;
      for (unsigned j = 0; j < rp::count; ++j) {
        auto &v = sum.part[j];
        auto &io = v.io;
        std::cout << "rebuild_phase_part phase=load cn=" << d.cfg.cn_id
                  << " kind=" << (kind ? "split" : "ordinary") << " stage=" << rp::names[j]
                  << " wall_ns=" << v.wall_ns << " sync_cpu_ns=" << v.sync_cpu_ns
                  << " await_wall_ns=" << v.await_wall_ns << " await_calls=" << v.await_calls
                  << " reads=" << io.reads << " read_bytes=" << io.read_bytes
                  << " writes=" << io.writes << " write_bytes=" << io.write_bytes
                  << " atomics=" << io.atomics << " rdma_stages=" << io.stages << std::endl;
      }
    }
  }
  if (common) {
    uint64_t builds = 0;
    for (size_t i = 0; i < d.clients.size(); ++i)
      builds += d.clients[i]->stats.rebuild_flat_trie_builds -
                protocol_before[i].rebuild_flat_trie_builds;
    std::cout << "load_flat_trie_stats phase=" << name << " L=" << length << " cn=" << d.cfg.cn_id
              << " builds=" << builds << " source=actual_encoder_dispatch" << std::endl;
  }
  if (capture_plans) {
    const auto hex = [](std::string_view bytes) {
      constexpr char digits[] = "0123456789abcdef";
      std::string out;
      out.reserve(2 * bytes.size());
      for (unsigned char c : bytes) {
        out += digits[c >> 4];
        out += digits[c & 15];
      }
      return out.empty() ? std::string("-") : out;
    };
    const auto blob = [&](const auto &bytes) {
      return hex({(const char *)bytes.data(), bytes.size()});
    };
    for (size_t source = 0; source < d.clients.size(); ++source) {
      auto &coverage = d.clients[source]->ra_coverage;
      coverage.capture_plans = false;
      for (const auto &q : coverage.plan_samples)
        std::cout << "art_ra_plan_sample cn=" << d.cfg.cn_id << " source=" << source
                  << " sequence=" << q.sequence << " control=" << q.control << " M=" << q.M
                  << " B=" << q.B << " N=" << q.N << " first=" << q.first << " last=" << q.last
                  << " count=" << q.count << " start=" << unsigned(q.start)
                  << " end=" << unsigned(q.end) << " key=" << hex(q.key)
                  << " prefix=" << hex(q.prefix) << " locator=" << blob(q.locator)
                  << " bitmap=" << blob(q.bitmap) << " anchors=" << blob(q.anchors)
                  << " base=" << blob(q.base) << " delta=" << blob(q.delta)
                  << " full_base=" << blob(q.full_base) << "\n";
    }
  }
  if (capture_base_frames) {
    constexpr char digits[] = "0123456789abcdef";
    for (size_t source = 0; source < d.clients.size(); ++source) {
      auto &coverage = d.clients[source]->ra_coverage;
      coverage.capture_base_frames = false;
      std::cout << "art_ra_base_frame_capture cn=" << d.cfg.cn_id << " source=" << source
                << " visits=" << coverage.base_frame_visits
                << " samples=" << coverage.base_frame_samples.size() << '\n';
      for (const auto &sample : coverage.base_frame_samples) {
        std::string hex;
        hex.reserve(2 * sample.full_base.size());
        for (uint8_t byte : sample.full_base) {
          hex += digits[byte >> 4];
          hex += digits[byte & 15];
        }
        std::cout << "art_ra_base_frame_sample cn=" << d.cfg.cn_id << " source=" << source
                  << " extent=" << sample.extent << " generation=" << sample.generation
                  << " first=" << sample.first << " last=" << sample.last << " pos=";
        for (size_t rank = 0; rank < sample.positions.size(); ++rank)
          std::cout << (rank ? "," : "") << sample.positions[rank];
        std::cout << " base=" << hex << '\n';
      }
      coverage.base_frame_samples.clear();
    }
  }
  std::cout << "phase_timing phase=" << name
            << " scan_mode=" << (mode == ScanMode::Sequential ? "sequential" : "count-planned")
            << " L=" << length << " timed=" << timed << " ops=" << total << " wall_s=" << wall;
  if (common)
    std::cout << " phase_operation_wall_s=" << operation_plus_exact_wall
              << " launch_to_join_wall_s=" << std::chrono::duration<double>(joined - begin).count()
              << " ops_per_second=" << total / operation_plus_exact_wall
              << " scope=parameter_exploration performance_eligible="
              << (timed && !d.cfg.cache_ablation && !d.cfg.debug_progress_all &&
                  !d.cfg.options.prefix_hash_forward && !d.cfg.options.scan_cover_uncertainty)
              << " exact_errors="
              << ((timed || name == "cache_warm" || name == "warm_scan") ? "not_checked" : "0")
              << " validation="
              << ((name == "cache_warm" || name == "warm_scan") ? "cache_prewarm_only"
                  : timed                                       ? "independent_replay_follows"
                                                                : "separate_exact_replay")
              << " trace_io_in_timing=0 adapter_in_timing=1"
              << " global_begin=" << global_begin << " global_end=" << global_begin + total;
  else
    std::cout << " phase_operation_plus_exact_wall_s=" << operation_plus_exact_wall
              << " scope=correctness_canary performance_eligible=0"
              << " harness_ops_per_second=" << total / wall
              << " exact_errors=0 validation=included_precomputed_oracle";
  std::cout << " returned_records=" << returned_after - returned_before
            << " upper_admission_policy="
            << upper_admission_name(d.cfg.options.upper_admission_policy) << " upper_cache_enabled="
            << (d.cfg.options.cache_upper && d.cfg.options.cache_content_bytes != 0) << "\n";
  IoStats route{};
  for (size_t source = 0; source < d.ios.size(); ++source) {
    const auto &after = d.ios[source]->stats;
    const auto &before = io_before[source];
    route.upper_lookup_attempts += after.upper_lookup_attempts - before.upper_lookup_attempts;
    route.upper_terminal_hits += after.upper_terminal_hits - before.upper_terminal_hits;
    route.upper_internal_hits += after.upper_internal_hits - before.upper_internal_hits;
    route.upper_misses += after.upper_misses - before.upper_misses;
    route.upper_bypasses += after.upper_bypasses - before.upper_bypasses;
    route.directory_successful_fills +=
        after.directory_successful_fills - before.directory_successful_fills;
    route.upper_probe_calls += after.upper_probe_calls - before.upper_probe_calls;
    route.upper_candidates_visited +=
        after.upper_candidates_visited - before.upper_candidates_visited;
    route.upper_cap_fallbacks += after.upper_cap_fallbacks - before.upper_cap_fallbacks;
  }
  require(route.upper_lookup_attempts == route.upper_terminal_hits + route.upper_internal_hits +
                                             route.upper_misses + route.upper_bypasses,
          "lookup classification total");
  d.index->upper.print_backend_phase(name.c_str(), "after");
  std::cout << "route_delta logical_requests=" << total
            << " lookup_attempts=" << route.upper_lookup_attempts
            << " extent_snapshot_hits=" << route.upper_terminal_hits
            << " internal_only_hits=" << route.upper_internal_hits
            << " misses=" << route.upper_misses << " bypasses=" << route.upper_bypasses
            << " probe_calls=" << route.upper_probe_calls
            << " candidates_visited=" << route.upper_candidates_visited
            << " cap_fallbacks=" << route.upper_cap_fallbacks
            << " candidate_budget=" << SharedCache::kUpperCandidateBudget << "\n";
  require(route.upper_probe_calls == route.upper_lookup_attempts - route.upper_bypasses &&
              route.upper_candidates_visited <=
                  route.upper_probe_calls * SharedCache::kUpperCandidateBudget &&
              route.upper_cap_fallbacks <= route.upper_misses,
          "source-private cache probe accounting");
  std::array<IoCounters, size_t(Purpose::Count)> purpose_delta{};
  for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
    IoCounters delta{};
    for (size_t s = 0; s < d.ios.size(); ++s) {
      auto a = d.ios[s]->stats.by[p], b = io_before[s].by[p];
      delta.reads += a.reads - b.reads;
      delta.writes += a.writes - b.writes;
      delta.atomics += a.atomics - b.atomics;
      delta.read_bytes += a.read_bytes - b.read_bytes;
      delta.write_bytes += a.write_bytes - b.write_bytes;
      delta.completions += a.completions - b.completions;
      delta.stages += a.stages - b.stages;
    }
    purpose_delta[p] = delta;
    std::cout << "rdma_delta purpose=" << p << " reads=" << delta.reads
              << " writes=" << delta.writes << " atomics=" << delta.atomics
              << " read_bytes=" << delta.read_bytes << " write_bytes=" << delta.write_bytes
              << " completions=" << delta.completions << " stages=" << delta.stages << "\n";
  }
  ClientStats protocol_delta{};
  std::array<GetJointCost, 6> get_joint_delta{};
  std::array<GetBranchCost, 144> get_branch_delta{};
  std::vector<GetLatencySample> get_latency_samples;
  std::array<PutBranchCost, 3> put_branch_delta{};
  std::array<RebuildEventCost, 2> rebuild_event_delta{};
  std::vector<PutLatencySample> put_latency_samples;
  std::vector<RebuildEventSample> rebuild_event_samples;
  std::array<ScanRequestCost, 9> scan_request_delta{};
  std::array<ScanContextCost, 24> scan_context_delta{};
  std::vector<ScanLatencySample> scan_latency_samples;
  std::array<ControlReasonCost, size_t(ControlReason::Count)> control_reason_delta{};
  for (size_t s = 0; s < d.clients.size(); ++s) {
    const auto &a = d.clients[s]->stats, &b = protocol_before[s];
    protocol_delta.puts += a.puts - b.puts;
    protocol_delta.gets += a.gets - b.gets;
    protocol_delta.scans += a.scans - b.scans;
    protocol_delta.put_directory_lookups += a.put_directory_lookups - b.put_directory_lookups;
    protocol_delta.extent_control_polls += a.extent_control_polls - b.extent_control_polls;
    protocol_delta.put_directory_reads += a.put_directory_reads - b.put_directory_reads;
    protocol_delta.put_directory_admissions +=
        a.put_directory_admissions - b.put_directory_admissions;
    protocol_delta.scan_first_base_reads += a.scan_first_base_reads - b.scan_first_base_reads;
    protocol_delta.scan_first_base_bytes += a.scan_first_base_bytes - b.scan_first_base_bytes;
    protocol_delta.scan_followup_base_reads +=
        a.scan_followup_base_reads - b.scan_followup_base_reads;
    protocol_delta.upper_seek_comparisons += a.upper_seek_comparisons - b.upper_seek_comparisons;
    protocol_delta.ordinary_rebuilds += a.ordinary_rebuilds - b.ordinary_rebuilds;
    protocol_delta.extent_splits += a.extent_splits - b.extent_splits;
    protocol_delta.extent_reference_updates +=
        a.extent_reference_updates - b.extent_reference_updates;
    protocol_delta.local_index_rewrites += a.local_index_rewrites - b.local_index_rewrites;
    protocol_delta.local_index_write_bytes += a.local_index_write_bytes - b.local_index_write_bytes;
    protocol_delta.local_index_loads += a.local_index_loads - b.local_index_loads;
    protocol_delta.local_index_cache_hits += a.local_index_cache_hits - b.local_index_cache_hits;
    protocol_delta.fresh_readbacks += a.fresh_readbacks - b.fresh_readbacks;
    protocol_delta.fresh_readback_bytes += a.fresh_readback_bytes - b.fresh_readback_bytes;
    protocol_delta.rebuilds += a.rebuilds - b.rebuilds;
    protocol_delta.crc_waits += a.crc_waits - b.crc_waits;
    protocol_delta.rebuild_snapshot_accepted_records +=
        a.rebuild_snapshot_accepted_records - b.rebuild_snapshot_accepted_records;
    protocol_delta.rebuild_snapshot_accepted_bytes +=
        a.rebuild_snapshot_accepted_bytes - b.rebuild_snapshot_accepted_bytes;
    protocol_delta.rebuild_snapshot_invalid_positions +=
        a.rebuild_snapshot_invalid_positions - b.rebuild_snapshot_invalid_positions;
    protocol_delta.rebuild_targeted_unique_records +=
        a.rebuild_targeted_unique_records - b.rebuild_targeted_unique_records;
    protocol_delta.rebuild_targeted_header_reads +=
        a.rebuild_targeted_header_reads - b.rebuild_targeted_header_reads;
    protocol_delta.rebuild_targeted_header_read_bytes +=
        a.rebuild_targeted_header_read_bytes - b.rebuild_targeted_header_read_bytes;
    protocol_delta.rebuild_targeted_full_reads +=
        a.rebuild_targeted_full_reads - b.rebuild_targeted_full_reads;
    protocol_delta.rebuild_targeted_full_read_bytes +=
        a.rebuild_targeted_full_read_bytes - b.rebuild_targeted_full_read_bytes;
    protocol_delta.rebuild_targeted_retry_rounds +=
        a.rebuild_targeted_retry_rounds - b.rebuild_targeted_retry_rounds;
    protocol_delta.rebuild_targeted_crc_waits +=
        a.rebuild_targeted_crc_waits - b.rebuild_targeted_crc_waits;
    protocol_delta.diagnostic_get_requests += a.diagnostic_get_requests - b.diagnostic_get_requests;
    protocol_delta.diagnostic_get_samples += a.diagnostic_get_samples - b.diagnostic_get_samples;
    protocol_delta.diagnostic_put_requests += a.diagnostic_put_requests - b.diagnostic_put_requests;
    protocol_delta.diagnostic_put_samples += a.diagnostic_put_samples - b.diagnostic_put_samples;
    protocol_delta.diagnostic_rebuild_events +=
        a.diagnostic_rebuild_events - b.diagnostic_rebuild_events;
    protocol_delta.diagnostic_rebuild_samples +=
        a.diagnostic_rebuild_samples - b.diagnostic_rebuild_samples;
    protocol_delta.diagnostic_scan_requests +=
        a.diagnostic_scan_requests - b.diagnostic_scan_requests;
    protocol_delta.diagnostic_scan_samples += a.diagnostic_scan_samples - b.diagnostic_scan_samples;
    for (size_t g = 0; g < get_joint_delta.size(); ++g) {
      auto &dst = get_joint_delta[g];
      const auto &after = a.get_joint[g];
      const auto &before = b.get_joint[g];
      dst.operations += after.operations - before.operations;
      dst.retry_operations += after.retry_operations - before.retry_operations;
      dst.retry_attempts += after.retry_attempts - before.retry_attempts;
      dst.stale_events += after.stale_events - before.stale_events;
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        const auto &x = after.by_purpose[p];
        const auto &y = before.by_purpose[p];
        auto &z = dst.by_purpose[p];
        z.reads += x.reads - y.reads;
        z.writes += x.writes - y.writes;
        z.atomics += x.atomics - y.atomics;
        z.read_bytes += x.read_bytes - y.read_bytes;
        z.write_bytes += x.write_bytes - y.write_bytes;
        z.completions += x.completions - y.completions;
        z.stages += x.stages - y.stages;
      }
    }
    for (size_t g = 0; g < get_branch_delta.size(); ++g) {
      auto &dst = get_branch_delta[g];
      const auto &after = a.get_branch[g];
      const auto &before = b.get_branch[g];
      dst.operations += after.operations - before.operations;
      dst.successes += after.successes - before.successes;
      dst.absent += after.absent - before.absent;
      dst.retry_operations += after.retry_operations - before.retry_operations;
      dst.retry_attempts += after.retry_attempts - before.retry_attempts;
      dst.stale_events += after.stale_events - before.stale_events;
      dst.base_bytes += after.base_bytes - before.base_bytes;
      dst.delta_bytes += after.delta_bytes - before.delta_bytes;
      dst.address_probes += after.address_probes - before.address_probes;
      dst.address_hits += after.address_hits - before.address_hits;
      dst.range_candidates += after.range_candidates - before.range_candidates;
      dst.range_invalid_candidates +=
          after.range_invalid_candidates - before.range_invalid_candidates;
      dst.range_rejected_candidates +=
          after.range_rejected_candidates - before.range_rejected_candidates;
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        const auto &x = after.by_purpose[p];
        const auto &y = before.by_purpose[p];
        auto &z = dst.by_purpose[p];
        z.reads += x.reads - y.reads;
        z.writes += x.writes - y.writes;
        z.atomics += x.atomics - y.atomics;
        z.read_bytes += x.read_bytes - y.read_bytes;
        z.write_bytes += x.write_bytes - y.write_bytes;
        z.completions += x.completions - y.completions;
        z.stages += x.stages - y.stages;
      }
    }
    require(a.get_latency_samples.size() >= b.get_latency_samples.size(),
            "diagnostic sample vector shrank");
    get_latency_samples.insert(get_latency_samples.end(),
                               a.get_latency_samples.begin() + b.get_latency_samples.size(),
                               a.get_latency_samples.end());
    for (size_t g = 0; g < put_branch_delta.size(); ++g) {
      auto &dst = put_branch_delta[g];
      const auto &after = a.put_branch[g];
      const auto &before = b.put_branch[g];
      dst.operations += after.operations - before.operations;
      dst.attempts += after.attempts - before.attempts;
      dst.failed_reservations += after.failed_reservations - before.failed_reservations;
      dst.state_waits += after.state_waits - before.state_waits;
      dst.record_bytes += after.record_bytes - before.record_bytes;
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        const auto &x = after.by_purpose[p];
        const auto &y = before.by_purpose[p];
        auto &z = dst.by_purpose[p];
        z.reads += x.reads - y.reads;
        z.writes += x.writes - y.writes;
        z.atomics += x.atomics - y.atomics;
        z.read_bytes += x.read_bytes - y.read_bytes;
        z.write_bytes += x.write_bytes - y.write_bytes;
        z.completions += x.completions - y.completions;
        z.stages += x.stages - y.stages;
      }
    }
    for (size_t g = 0; g < rebuild_event_delta.size(); ++g) {
      auto &dst = rebuild_event_delta[g];
      const auto &after = a.rebuild_event[g];
      const auto &before = b.rebuild_event[g];
      dst.events += after.events - before.events;
      dst.input_base_records += after.input_base_records - before.input_base_records;
      dst.input_base_bytes += after.input_base_bytes - before.input_base_bytes;
      dst.input_delta_records += after.input_delta_records - before.input_delta_records;
      dst.input_delta_bytes += after.input_delta_bytes - before.input_delta_bytes;
      dst.input_index_bytes += after.input_index_bytes - before.input_index_bytes;
      dst.input_index_header_bytes +=
          after.input_index_header_bytes - before.input_index_header_bytes;
      dst.input_fixed_group_dir_entry_bytes +=
          after.input_fixed_group_dir_entry_bytes - before.input_fixed_group_dir_entry_bytes;
      dst.input_group_pivot_bytes += after.input_group_pivot_bytes - before.input_group_pivot_bytes;
      dst.input_low_fence_bytes += after.input_low_fence_bytes - before.input_low_fence_bytes;
      dst.input_high_fence_bytes += after.input_high_fence_bytes - before.input_high_fence_bytes;
      dst.input_index_padding_bytes +=
          after.input_index_padding_bytes - before.input_index_padding_bytes;
      dst.output_extents += after.output_extents - before.output_extents;
      dst.output_extent_bytes += after.output_extent_bytes - before.output_extent_bytes;
      dst.extent_ref_updates += after.extent_ref_updates - before.extent_ref_updates;
      dst.arena_allocations += after.arena_allocations - before.arena_allocations;
      dst.arena_allocation_bytes += after.arena_allocation_bytes - before.arena_allocation_bytes;
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        const auto &x = after.by_purpose[p];
        const auto &y = before.by_purpose[p];
        auto &z = dst.by_purpose[p];
        z.reads += x.reads - y.reads;
        z.writes += x.writes - y.writes;
        z.atomics += x.atomics - y.atomics;
        z.read_bytes += x.read_bytes - y.read_bytes;
        z.write_bytes += x.write_bytes - y.write_bytes;
        z.completions += x.completions - y.completions;
        z.stages += x.stages - y.stages;
      }
    }
    require(a.put_latency_samples.size() >= b.put_latency_samples.size() &&
                a.rebuild_event_samples.size() >= b.rebuild_event_samples.size(),
            "Load diagnostic sample vector shrank");
    put_latency_samples.insert(put_latency_samples.end(),
                               a.put_latency_samples.begin() + b.put_latency_samples.size(),
                               a.put_latency_samples.end());
    rebuild_event_samples.insert(rebuild_event_samples.end(),
                                 a.rebuild_event_samples.begin() + b.rebuild_event_samples.size(),
                                 a.rebuild_event_samples.end());
    for (size_t g = 0; g < scan_request_delta.size(); ++g) {
      auto &dst = scan_request_delta[g];
      const auto &after = a.scan_request[g];
      const auto &before = b.scan_request[g];
      dst.operations += after.operations - before.operations;
      dst.short_returns += after.short_returns - before.short_returns;
      dst.returned_records += after.returned_records - before.returned_records;
      dst.contexts += after.contexts - before.contexts;
      dst.consumed_contexts += after.consumed_contexts - before.consumed_contexts;
      dst.skipped_contexts += after.skipped_contexts - before.skipped_contexts;
      dst.authority_restarts += after.authority_restarts - before.authority_restarts;
      dst.redirects += after.redirects - before.redirects;
      dst.state_retries += after.state_retries - before.state_retries;
      dst.base_segments += after.base_segments - before.base_segments;
      dst.candidate_records += after.candidate_records - before.candidate_records;
      dst.filtered_or_duplicate_records +=
          after.filtered_or_duplicate_records - before.filtered_or_duplicate_records;
      dst.base_bytes += after.base_bytes - before.base_bytes;
      dst.delta_bytes += after.delta_bytes - before.delta_bytes;
      dst.combined_first_batches += after.combined_first_batches - before.combined_first_batches;
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        const auto &x = after.by_purpose[p];
        const auto &y = before.by_purpose[p];
        auto &z = dst.by_purpose[p];
        z.reads += x.reads - y.reads;
        z.writes += x.writes - y.writes;
        z.atomics += x.atomics - y.atomics;
        z.read_bytes += x.read_bytes - y.read_bytes;
        z.write_bytes += x.write_bytes - y.write_bytes;
        z.completions += x.completions - y.completions;
        z.stages += x.stages - y.stages;
      }
    }
    for (size_t g = 0; g < scan_context_delta.size(); ++g) {
      auto &dst = scan_context_delta[g];
      const auto &after = a.scan_context[g];
      const auto &before = b.scan_context[g];
      dst.contexts += after.contexts - before.contexts;
      dst.redirects += after.redirects - before.redirects;
      dst.state_retries += after.state_retries - before.state_retries;
      dst.directory_probes += after.directory_probes - before.directory_probes;
      dst.directory_hits += after.directory_hits - before.directory_hits;
      dst.header_reads += after.header_reads - before.header_reads;
      dst.directory_reads += after.directory_reads - before.directory_reads;
      dst.base_segments += after.base_segments - before.base_segments;
      dst.candidate_records += after.candidate_records - before.candidate_records;
      dst.filtered_or_duplicate_records +=
          after.filtered_or_duplicate_records - before.filtered_or_duplicate_records;
      dst.returned_records += after.returned_records - before.returned_records;
      dst.base_bytes += after.base_bytes - before.base_bytes;
      dst.delta_bytes += after.delta_bytes - before.delta_bytes;
      dst.combined_first_batches += after.combined_first_batches - before.combined_first_batches;
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        const auto &x = after.by_purpose[p];
        const auto &y = before.by_purpose[p];
        auto &z = dst.by_purpose[p];
        z.reads += x.reads - y.reads;
        z.writes += x.writes - y.writes;
        z.atomics += x.atomics - y.atomics;
        z.read_bytes += x.read_bytes - y.read_bytes;
        z.write_bytes += x.write_bytes - y.write_bytes;
        z.completions += x.completions - y.completions;
        z.stages += x.stages - y.stages;
      }
    }
    require(a.scan_latency_samples.size() >= b.scan_latency_samples.size(),
            "Scan diagnostic sample vector shrank");
    scan_latency_samples.insert(scan_latency_samples.end(),
                                a.scan_latency_samples.begin() + b.scan_latency_samples.size(),
                                a.scan_latency_samples.end());
    for (size_t reason = 0; reason < control_reason_delta.size(); ++reason) {
      auto &dst = control_reason_delta[reason];
      const auto &after = a.control_reason[reason];
      const auto &before = b.control_reason[reason];
      dst.events += after.events - before.events;
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        const auto &x = after.by_purpose[p];
        const auto &y = before.by_purpose[p];
        auto &z = dst.by_purpose[p];
        z.reads += x.reads - y.reads;
        z.writes += x.writes - y.writes;
        z.atomics += x.atomics - y.atomics;
        z.read_bytes += x.read_bytes - y.read_bytes;
        z.write_bytes += x.write_bytes - y.write_bytes;
        z.completions += x.completions - y.completions;
        z.stages += x.stages - y.stages;
      }
    }
  }
  if (d.cfg.options.prefix_hash_forward) {
    Client::PrefixStats sum;
    for (size_t s = 0; s < d.clients.size(); ++s) {
      const auto &a = d.clients[s]->prefix_stats, &b = prefix_before[s];
      sum.calls += a.calls - b.calls;
      sum.probes += a.probes - b.probes;
      sum.builds += a.builds - b.builds;
      sum.build_bytes += a.build_bytes - b.build_bytes;
      sum.build_ns += a.build_ns - b.build_ns;
      sum.left_records += a.left_records - b.left_records;
      sum.left_bytes += a.left_bytes - b.left_bytes;
    }
    std::cout << "prefix_hash_delta phase=" << name << " timed=" << timed << " kind="
              << (d.cfg.options.base_route_kind
                      ? base_route::name(*d.cfg.options.base_route_kind)
                      : prefix_hash::RouteVariants::name(d.cfg.options.prefix_route_kind))
              << " prefix_warm_cache=" << d.cfg.options.prefix_warm_cache << " calls=" << sum.calls
              << " probes=" << sum.probes << " builds=" << sum.builds
              << " build_read_bytes=" << sum.build_bytes << " build_wall_ns=" << sum.build_ns
              << " left_records=" << sum.left_records << " left_bytes=" << sum.left_bytes
              << " cached_bases=" << d.index->prefix_tables.size() + d.index->base_tables.size()
              << " table_requested_bytes=" << d.index->prefix_table_bytes_quiescent()
              << " registry_and_allocator_overhead_excluded=1 additional_to_70_30=1\n";
    std::map<std::string, uint64_t> selected;
    for (const auto &[id, table] : d.index->base_tables)
      ++selected[base_route::name(table->kind())];
    for (const auto &[kind, bases] : selected)
      std::cout << "base_route_selection kind=" << kind << " bases=" << bases << "\n";
  }
  require(protocol_delta.fresh_readbacks == 0 && protocol_delta.fresh_readback_bytes == 0,
          "formal path diagnostic readback forbidden");
  std::cout << "protocol_delta"
            << " upper_seek_comparisons=" << protocol_delta.upper_seek_comparisons
            << " ordinary_rebuilds=" << protocol_delta.ordinary_rebuilds
            << " extent_splits=" << protocol_delta.extent_splits
            << " extent_reference_updates=" << protocol_delta.extent_reference_updates
            << " local_index_rewrites=" << protocol_delta.local_index_rewrites
            << " local_index_write_bytes=" << protocol_delta.local_index_write_bytes
            << " local_index_loads=" << protocol_delta.local_index_loads
            << " local_index_cache_hits=" << protocol_delta.local_index_cache_hits
            << " scan_first_base_bytes=" << protocol_delta.scan_first_base_bytes
            << " scan_first_base_reads=" << protocol_delta.scan_first_base_reads
            << " scan_followup_base_reads=" << protocol_delta.scan_followup_base_reads
            << " fresh_readbacks=" << protocol_delta.fresh_readbacks
            << " fresh_readback_bytes=" << protocol_delta.fresh_readback_bytes << "\n";
  if (d.cfg.options.diagnostic_branches && tt::is_get_diagnostic_phase(name)) {
    uint64_t joint_operations = 0, branch_operations = 0;
    std::array<IoCounters, size_t(Purpose::Count)> joint_io{}, branch_io{};
    auto add = [](IoCounters &a, const IoCounters &b) {
      a.reads += b.reads;
      a.writes += b.writes;
      a.atomics += b.atomics;
      a.read_bytes += b.read_bytes;
      a.write_bytes += b.write_bytes;
      a.completions += b.completions;
      a.stages += b.stages;
    };
    for (size_t g = 0; g < get_joint_delta.size(); ++g) {
      const auto &cost = get_joint_delta[g];
      joint_operations += cost.operations;
      IoCounters total_cost{};
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        add(joint_io[p], cost.by_purpose[p]);
        add(total_cost, cost.by_purpose[p]);
      }
      std::cout << "get_joint_cost phase=" << name
                << " route=" << get_route_class_name(GetRouteClass(g / 2))
                << " directory=" << (g % 2 ? "hit" : "miss") << " operations=" << cost.operations
                << " retry_operations=" << cost.retry_operations
                << " retry_attempts=" << cost.retry_attempts
                << " stale_events=" << cost.stale_events << " reads=" << total_cost.reads
                << " writes=" << total_cost.writes << " atomics=" << total_cost.atomics
                << " read_bytes=" << total_cost.read_bytes
                << " write_bytes=" << total_cost.write_bytes
                << " completions=" << total_cost.completions << " stages=" << total_cost.stages;
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        const auto &x = cost.by_purpose[p];
        std::cout << " p" << p << "_reads=" << x.reads << " p" << p << "_writes=" << x.writes
                  << " p" << p << "_atomics=" << x.atomics << " p" << p
                  << "_read_bytes=" << x.read_bytes << " p" << p << "_write_bytes=" << x.write_bytes
                  << " p" << p << "_completions=" << x.completions << " p" << p
                  << "_stages=" << x.stages;
      }
      std::cout << "\n";
    }
    for (size_t route = 0; route < 3; ++route)
      for (size_t reason = 0; reason < 4; ++reason)
        for (size_t address = 0; address < 3; ++address)
          for (size_t directory = 0; directory < 2; ++directory)
            for (size_t delta = 0; delta < 2; ++delta) {
              const size_t index = get_branch_index(GetRouteClass(route), RangeMissReason(reason),
                                                    AddressOutcome(address), directory, delta);
              const auto &cost = get_branch_delta[index];
              if (!cost.operations)
                continue;
              branch_operations += cost.operations;
              IoCounters total_cost{};
              for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
                add(branch_io[p], cost.by_purpose[p]);
                add(total_cost, cost.by_purpose[p]);
              }
              require(cost.successes + cost.absent == cost.operations &&
                          (route == size_t(GetRouteClass::Miss)
                               ? reason != size_t(RangeMissReason::None)
                               : reason == size_t(RangeMissReason::None)),
                      "Get detailed branch classification");
              std::cout << "get_branch_cost phase=" << name
                        << " route=" << get_route_class_name(GetRouteClass(route))
                        << " range_miss_reason=" << range_miss_reason_name(RangeMissReason(reason))
                        << " address=" << address_outcome_name(AddressOutcome(address))
                        << " directory=" << (directory ? "hit" : "miss")
                        << " delta=" << (delta ? "nonempty" : "empty")
                        << " operations=" << cost.operations << " successes=" << cost.successes
                        << " absent=" << cost.absent
                        << " retry_operations=" << cost.retry_operations
                        << " retry_attempts=" << cost.retry_attempts
                        << " stale_events=" << cost.stale_events
                        << " base_bytes=" << cost.base_bytes << " delta_bytes=" << cost.delta_bytes
                        << " range_candidates=" << cost.range_candidates
                        << " range_invalid_candidates=" << cost.range_invalid_candidates
                        << " range_rejected_candidates=" << cost.range_rejected_candidates
                        << " address_probes=" << cost.address_probes
                        << " address_hits=" << cost.address_hits << " reads=" << total_cost.reads
                        << " read_bytes=" << total_cost.read_bytes
                        << " completions=" << total_cost.completions
                        << " stages=" << total_cost.stages;
              for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
                const auto &x = cost.by_purpose[p];
                std::cout << " p" << p << "_reads=" << x.reads << " p" << p
                          << "_writes=" << x.writes << " p" << p << "_atomics=" << x.atomics << " p"
                          << p << "_read_bytes=" << x.read_bytes << " p" << p
                          << "_write_bytes=" << x.write_bytes << " p" << p
                          << "_completions=" << x.completions << " p" << p
                          << "_stages=" << x.stages;
              }
              std::cout << "\n";
            }
    require(joint_operations == total && branch_operations == total &&
                protocol_delta.diagnostic_get_requests == total &&
                protocol_delta.diagnostic_get_samples == get_latency_samples.size(),
            "Get diagnostic operation/sample conservation");
    for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
      const auto &all = purpose_delta[p];
      auto equal = [&](const IoCounters &x) {
        return x.reads == all.reads && x.writes == all.writes && x.atomics == all.atomics &&
               x.read_bytes == all.read_bytes && x.write_bytes == all.write_bytes &&
               x.completions == all.completions && x.stages == all.stages;
      };
      require(equal(joint_io[p]) && equal(branch_io[p]), "Get diagnostic RDMA conservation");
    }
    if (!d.cfg.debug_progress_all)
      for (const auto &sample : get_latency_samples) {
        require(
            sample.e2e_ns >= sample.upper_await_ns && sample.e2e_ns >= sample.context_await_ns &&
                sample.e2e_ns >= sample.payload_await_ns && sample.e2e_ns >= sample.local_parse_ns,
            "Get diagnostic inclusive timing bounds");
        std::cout << "request_latency_sample phase=" << name
                  << " operation=get source=" << sample.source
                  << " sequence=" << sample.request_sequence
                  << " sample_log2=" << d.cfg.options.diagnostic_sample_log2
                  << " route=" << get_route_class_name(sample.route)
                  << " range_miss_reason=" << range_miss_reason_name(sample.range_miss_reason)
                  << " address=" << address_outcome_name(sample.address)
                  << " directory=" << (sample.directory_hit ? "hit" : "miss")
                  << " delta=" << (sample.delta_nonempty ? "nonempty" : "empty")
                  << " found=" << sample.found << " attempts=" << sample.attempts
                  << " base_bytes=" << sample.base_bytes << " delta_bytes=" << sample.delta_bytes
                  << " e2e_ns=" << sample.e2e_ns << " upper_await_ns=" << sample.upper_await_ns
                  << " range_lookup_ns=" << sample.range_lookup_ns
                  << " address_lookup_ns=" << sample.address_lookup_ns
                  << " context_await_ns=" << sample.context_await_ns
                  << " directory_lookup_ns=" << sample.directory_lookup_ns
                  << " payload_await_ns=" << sample.payload_await_ns
                  << " local_parse_ns=" << sample.local_parse_ns << "\n";
      }
    std::cout << "get_diagnostic_conservation phase=" << name << " operations=" << total
              << " samples=" << get_latency_samples.size()
              << " sample_method=splitmix64_hash dropped_samples=0"
              << " status=PASS\n";
  } else {
    require(!protocol_delta.diagnostic_get_requests && !protocol_delta.diagnostic_get_samples &&
                get_latency_samples.empty(),
            "Get diagnostics outside enabled Get phase");
  }
  if (d.cfg.options.diagnostic_branches && name == "load") {
    uint64_t put_operations = 0, rebuild_events = 0, rebuild_output_extents = 0,
             rebuild_ref_updates = 0;
    std::array<IoCounters, size_t(Purpose::Count)> put_io{}, rebuild_io{};
    auto add = [](IoCounters &a, const IoCounters &b) {
      a.reads += b.reads;
      a.writes += b.writes;
      a.atomics += b.atomics;
      a.read_bytes += b.read_bytes;
      a.write_bytes += b.write_bytes;
      a.completions += b.completions;
      a.stages += b.stages;
    };
    for (size_t branch = 0; branch < put_branch_delta.size(); ++branch) {
      const auto &cost = put_branch_delta[branch];
      put_operations += cost.operations;
      IoCounters total_cost{};
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        add(put_io[p], cost.by_purpose[p]);
        add(total_cost, cost.by_purpose[p]);
      }
      std::cout << "put_branch_cost phase=load branch="
                << put_branch_class_name(PutBranchClass(branch))
                << " operations=" << cost.operations << " attempts=" << cost.attempts
                << " failed_reservations=" << cost.failed_reservations
                << " state_waits=" << cost.state_waits << " record_bytes=" << cost.record_bytes
                << " reads=" << total_cost.reads << " writes=" << total_cost.writes
                << " atomics=" << total_cost.atomics << " read_bytes=" << total_cost.read_bytes
                << " write_bytes=" << total_cost.write_bytes
                << " completions=" << total_cost.completions << " stages=" << total_cost.stages;
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        const auto &x = cost.by_purpose[p];
        std::cout << " p" << p << "_reads=" << x.reads << " p" << p << "_writes=" << x.writes
                  << " p" << p << "_atomics=" << x.atomics << " p" << p
                  << "_read_bytes=" << x.read_bytes << " p" << p << "_write_bytes=" << x.write_bytes
                  << " p" << p << "_completions=" << x.completions << " p" << p
                  << "_stages=" << x.stages;
      }
      std::cout << "\n";
    }
    for (size_t event = 0; event < rebuild_event_delta.size(); ++event) {
      const auto &cost = rebuild_event_delta[event];
      rebuild_events += cost.events;
      rebuild_output_extents += cost.output_extents;
      rebuild_ref_updates += cost.extent_ref_updates;
      IoCounters total_cost{};
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        add(rebuild_io[p], cost.by_purpose[p]);
        add(total_cost, cost.by_purpose[p]);
      }
      std::cout << "rebuild_event_cost phase=load event_class="
                << rebuild_class_name(RebuildClass(event)) << " events=" << cost.events
                << " input_base_records=" << cost.input_base_records
                << " input_base_bytes=" << cost.input_base_bytes
                << " input_delta_records=" << cost.input_delta_records
                << " input_delta_bytes=" << cost.input_delta_bytes
                << " input_index_bytes=" << cost.input_index_bytes
                << " input_index_header_bytes=" << cost.input_index_header_bytes
                << " input_fixed_group_dir_entry_bytes=" << cost.input_fixed_group_dir_entry_bytes
                << " input_group_pivot_bytes=" << cost.input_group_pivot_bytes
                << " input_low_fence_bytes=" << cost.input_low_fence_bytes
                << " input_high_fence_bytes=" << cost.input_high_fence_bytes
                << " input_index_padding_bytes=" << cost.input_index_padding_bytes
                << " output_extents=" << cost.output_extents
                << " output_extent_bytes=" << cost.output_extent_bytes
                << " extent_ref_updates=" << cost.extent_ref_updates
                << " arena_allocations=" << cost.arena_allocations
                << " arena_allocation_bytes=" << cost.arena_allocation_bytes
                << " reads=" << total_cost.reads << " writes=" << total_cost.writes
                << " atomics=" << total_cost.atomics << " read_bytes=" << total_cost.read_bytes
                << " write_bytes=" << total_cost.write_bytes
                << " completions=" << total_cost.completions << " stages=" << total_cost.stages;
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        const auto &x = cost.by_purpose[p];
        std::cout << " p" << p << "_reads=" << x.reads << " p" << p << "_writes=" << x.writes
                  << " p" << p << "_atomics=" << x.atomics << " p" << p
                  << "_read_bytes=" << x.read_bytes << " p" << p << "_write_bytes=" << x.write_bytes
                  << " p" << p << "_completions=" << x.completions << " p" << p
                  << "_stages=" << x.stages;
      }
      std::cout << "\n";
      require(cost.input_index_bytes ==
                  cost.input_index_header_bytes + cost.input_fixed_group_dir_entry_bytes +
                      cost.input_group_pivot_bytes + cost.input_low_fence_bytes +
                      cost.input_high_fence_bytes + cost.input_index_padding_bytes,
              "rebuild aggregate index prefix byte conservation");
    }
    std::array<IoCounters, size_t(Purpose::Count)> control_io{};
    for (size_t reason = 0; reason < control_reason_delta.size(); ++reason) {
      const auto &cost = control_reason_delta[reason];
      IoCounters total_cost{};
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        add(control_io[p], cost.by_purpose[p]);
        add(total_cost, cost.by_purpose[p]);
      }
      std::cout << "control_reason_cost phase=load reason="
                << control_reason_name(ControlReason(reason)) << " events=" << cost.events
                << " reads=" << total_cost.reads << " writes=" << total_cost.writes
                << " atomics=" << total_cost.atomics << " read_bytes=" << total_cost.read_bytes
                << " write_bytes=" << total_cost.write_bytes
                << " completions=" << total_cost.completions << " stages=" << total_cost.stages;
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        const auto &x = cost.by_purpose[p];
        std::cout << " p" << p << "_reads=" << x.reads << " p" << p << "_writes=" << x.writes
                  << " p" << p << "_atomics=" << x.atomics << " p" << p
                  << "_read_bytes=" << x.read_bytes << " p" << p << "_write_bytes=" << x.write_bytes
                  << " p" << p << "_completions=" << x.completions << " p" << p
                  << "_stages=" << x.stages;
      }
      std::cout << "\n";
    }
    uint64_t put_attempts = 0, put_rejections = 0, put_state_waits = 0;
    for (const auto &cost : put_branch_delta) {
      put_attempts += cost.attempts;
      put_rejections += cost.failed_reservations;
      put_state_waits += cost.state_waits;
    }
    require(control_reason_delta[size_t(ControlReason::MfaaAccepted)].events +
                        control_reason_delta[size_t(ControlReason::MfaaRejected)].events ==
                    put_attempts &&
                control_reason_delta[size_t(ControlReason::MfaaRejected)].events ==
                    put_rejections &&
                control_reason_delta[size_t(ControlReason::SealBoundaryWrite)].events ==
                    rebuild_events &&
                control_reason_delta[size_t(ControlReason::RedirectControlRead)].events >=
                    rebuild_events &&
                control_reason_delta[size_t(ControlReason::RedirectControlCas)].events >=
                    rebuild_events &&
                control_reason_delta[size_t(ControlReason::OpenFreshRead)].events >=
                    rebuild_output_extents &&
                control_reason_delta[size_t(ControlReason::OpenFreshCas)].events >=
                    rebuild_output_extents &&
                control_reason_delta[size_t(ControlReason::WaitProgressRead)].events ==
                    put_rejections + put_state_waits,
            "Load control reason event conservation");
    require(put_operations == total && protocol_delta.diagnostic_put_requests == total &&
                protocol_delta.diagnostic_put_samples == put_latency_samples.size() &&
                rebuild_events == protocol_delta.rebuilds &&
                rebuild_event_delta[size_t(RebuildClass::Ordinary)].events ==
                    protocol_delta.ordinary_rebuilds &&
                rebuild_event_delta[size_t(RebuildClass::Split)].events ==
                    protocol_delta.extent_splits &&
                rebuild_output_extents == rebuild_ref_updates &&
                rebuild_ref_updates == protocol_delta.extent_reference_updates &&
                protocol_delta.diagnostic_rebuild_events == rebuild_events &&
                protocol_delta.diagnostic_rebuild_samples == rebuild_event_samples.size(),
            "Load request/rebuild diagnostic conservation");
    for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
      const auto &all = purpose_delta[p];
      const auto &request = put_io[p];
      const auto &events = rebuild_io[p];
      require(request.reads == all.reads && request.writes == all.writes &&
                  request.atomics == all.atomics && request.read_bytes == all.read_bytes &&
                  request.write_bytes == all.write_bytes &&
                  request.completions == all.completions && request.stages == all.stages &&
                  events.reads <= all.reads && events.writes <= all.writes &&
                  events.atomics <= all.atomics && events.read_bytes <= all.read_bytes &&
                  events.write_bytes <= all.write_bytes && events.completions <= all.completions &&
                  events.stages <= all.stages,
              "Load request total/rebuild subset RDMA conservation");
      require(
          control_io[p].reads <= all.reads && control_io[p].writes <= all.writes &&
              control_io[p].atomics <= all.atomics && control_io[p].read_bytes <= all.read_bytes &&
              control_io[p].write_bytes <= all.write_bytes &&
              control_io[p].completions <= all.completions && control_io[p].stages <= all.stages,
          "Load control reason IO subset conservation");
    }
    if (!d.cfg.debug_progress_all)
      for (const auto &sample : put_latency_samples) {
        require(sample.e2e_ns >= sample.upper_await_ns &&
                    sample.e2e_ns >= sample.reserve_await_ns &&
                    sample.e2e_ns >= sample.record_write_await_ns &&
                    sample.e2e_ns >= sample.maintenance_await_ns &&
                    sample.e2e_ns >= sample.wait_progress_await_ns,
                "Put diagnostic inclusive timing bounds");
        std::cout << "request_latency_sample phase=load operation=put source=" << sample.source
                  << " sequence=" << sample.request_sequence
                  << " sample_log2=" << d.cfg.options.diagnostic_sample_log2
                  << " branch=" << put_branch_class_name(sample.branch)
                  << " attempts=" << sample.attempts << " record_bytes=" << sample.record_bytes
                  << " e2e_ns=" << sample.e2e_ns << " upper_await_ns=" << sample.upper_await_ns
                  << " reserve_await_ns=" << sample.reserve_await_ns
                  << " record_write_await_ns=" << sample.record_write_await_ns
                  << " maintenance_await_ns=" << sample.maintenance_await_ns
                  << " wait_progress_await_ns=" << sample.wait_progress_await_ns << "\n";
      }
    if (!d.cfg.debug_progress_all)
      for (const auto &sample : rebuild_event_samples) {
        require(sample.e2e_ns >= sample.wait_delta_await_ns &&
                    sample.e2e_ns >= sample.local_merge_partition_ns &&
                    sample.e2e_ns >= sample.write_fresh_await_ns &&
                    sample.e2e_ns >= sample.upper_publish_await_ns,
                "Rebuild diagnostic inclusive timing bounds");
        require(sample.input_index_bytes ==
                    sample.input_index_header_bytes + sample.input_fixed_group_dir_entry_bytes +
                        sample.input_group_pivot_bytes + sample.input_low_fence_bytes +
                        sample.input_high_fence_bytes + sample.input_index_padding_bytes,
                "rebuild sample index prefix byte conservation");
        std::cout << "rebuild_event_sample phase=load source=" << sample.source
                  << " event_id=" << sample.event_sequence
                  << " sample_log2=" << d.cfg.options.diagnostic_sample_log2
                  << " event_class=" << rebuild_class_name(sample.event_class)
                  << " input_base_records=" << sample.input_base_records
                  << " input_base_bytes=" << sample.input_base_bytes
                  << " input_delta_records=" << sample.input_delta_records
                  << " input_delta_bytes=" << sample.input_delta_bytes
                  << " input_index_bytes=" << sample.input_index_bytes
                  << " input_index_header_bytes=" << sample.input_index_header_bytes
                  << " input_fixed_group_dir_entry_bytes="
                  << sample.input_fixed_group_dir_entry_bytes
                  << " input_group_pivot_bytes=" << sample.input_group_pivot_bytes
                  << " input_low_fence_bytes=" << sample.input_low_fence_bytes
                  << " input_high_fence_bytes=" << sample.input_high_fence_bytes
                  << " input_index_padding_bytes=" << sample.input_index_padding_bytes
                  << " output_extents=" << sample.output_extents
                  << " output_extent_bytes=" << sample.output_extent_bytes
                  << " extent_ref_updates=" << sample.extent_ref_updates
                  << " arena_allocations=" << sample.arena_allocations
                  << " arena_allocation_bytes=" << sample.arena_allocation_bytes
                  << " e2e_ns=" << sample.e2e_ns
                  << " wait_delta_await_ns=" << sample.wait_delta_await_ns
                  << " local_merge_partition_ns=" << sample.local_merge_partition_ns
                  << " write_fresh_await_ns=" << sample.write_fresh_await_ns
                  << " upper_publish_await_ns=" << sample.upper_publish_await_ns;
        for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
          const auto &x = sample.by_purpose[p];
          std::cout << " p" << p << "_reads=" << x.reads << " p" << p << "_writes=" << x.writes
                    << " p" << p << "_atomics=" << x.atomics << " p" << p
                    << "_read_bytes=" << x.read_bytes << " p" << p
                    << "_write_bytes=" << x.write_bytes << " p" << p
                    << "_completions=" << x.completions << " p" << p << "_stages=" << x.stages;
        }
        std::cout << "\n";
      }
    std::cout << "load_diagnostic_conservation operations=" << total
              << " put_samples=" << put_latency_samples.size()
              << " rebuild_events=" << rebuild_events
              << " rebuild_samples=" << rebuild_event_samples.size()
              << " sample_method=splitmix64_hash dropped_samples=0"
              << " status=PASS\n";
  } else {
    require(!protocol_delta.diagnostic_put_requests && !protocol_delta.diagnostic_put_samples &&
                !protocol_delta.diagnostic_rebuild_events &&
                !protocol_delta.diagnostic_rebuild_samples && put_latency_samples.empty() &&
                rebuild_event_samples.empty(),
            "Load diagnostics outside enabled Load phase");
  }
  if (d.cfg.options.diagnostic_branches && tt::is_scan_phase(name)) {
    uint64_t request_operations = 0, request_returns = 0, request_contexts = 0,
             request_consumed = 0, request_skipped = 0, request_restarts = 0, context_events = 0,
             context_returns = 0;
    std::array<IoCounters, size_t(Purpose::Count)> request_io{}, context_io{};
    auto add = [](IoCounters &a, const IoCounters &b) {
      a.reads += b.reads;
      a.writes += b.writes;
      a.atomics += b.atomics;
      a.read_bytes += b.read_bytes;
      a.write_bytes += b.write_bytes;
      a.completions += b.completions;
      a.stages += b.stages;
    };
    for (size_t route = 0; route < 3; ++route)
      for (size_t address = 0; address < 3; ++address) {
        const auto &cost =
            scan_request_delta[scan_request_index(GetRouteClass(route), AddressOutcome(address))];
        request_operations += cost.operations;
        request_returns += cost.returned_records;
        request_contexts += cost.contexts;
        request_consumed += cost.consumed_contexts;
        request_skipped += cost.skipped_contexts;
        request_restarts += cost.authority_restarts;
        IoCounters total_cost{};
        for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
          add(request_io[p], cost.by_purpose[p]);
          add(total_cost, cost.by_purpose[p]);
        }
        std::cout << "scan_request_cost phase=" << name << " L=" << length
                  << " route=" << get_route_class_name(GetRouteClass(route))
                  << " address=" << address_outcome_name(AddressOutcome(address))
                  << " operations=" << cost.operations << " short_returns=" << cost.short_returns
                  << " returned_records=" << cost.returned_records << " contexts=" << cost.contexts
                  << " consumed_contexts=" << cost.consumed_contexts
                  << " skipped_contexts=" << cost.skipped_contexts
                  << " authority_restarts=" << cost.authority_restarts
                  << " redirects=" << cost.redirects << " state_retries=" << cost.state_retries
                  << " base_segments=" << cost.base_segments
                  << " candidate_records=" << cost.candidate_records
                  << " filtered_or_duplicate_records=" << cost.filtered_or_duplicate_records
                  << " base_bytes=" << cost.base_bytes << " delta_bytes=" << cost.delta_bytes
                  << " combined_first_batches=" << cost.combined_first_batches
                  << " reads=" << total_cost.reads << " writes=" << total_cost.writes
                  << " atomics=" << total_cost.atomics << " read_bytes=" << total_cost.read_bytes
                  << " write_bytes=" << total_cost.write_bytes
                  << " completions=" << total_cost.completions << " stages=" << total_cost.stages;
        for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
          const auto &x = cost.by_purpose[p];
          std::cout << " p" << p << "_reads=" << x.reads << " p" << p << "_writes=" << x.writes
                    << " p" << p << "_atomics=" << x.atomics << " p" << p
                    << "_read_bytes=" << x.read_bytes << " p" << p
                    << "_write_bytes=" << x.write_bytes << " p" << p
                    << "_completions=" << x.completions << " p" << p << "_stages=" << x.stages;
        }
        std::cout << "\n";
      }
    for (size_t start = 0; start < 2; ++start)
      for (size_t directory = 0; directory < 2; ++directory)
        for (size_t known = 0; known < 2; ++known)
          for (size_t reason = 0; reason < 3; ++reason) {
            const auto &cost = scan_context_delta[scan_context_index(start, directory, known,
                                                                     ScanContextReason(reason))];
            if (!cost.contexts)
              continue;
            context_events += cost.contexts;
            context_returns += cost.returned_records;
            IoCounters total_cost{};
            for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
              add(context_io[p], cost.by_purpose[p]);
              add(total_cost, cost.by_purpose[p]);
            }
            std::cout << "scan_context_cost phase=" << name << " L=" << length
                      << " position=" << (start ? "start" : "continuation")
                      << " directory=" << (directory ? "hit" : "miss")
                      << " known_index_bytes=" << known
                      << " reason=" << scan_context_reason_name(ScanContextReason(reason))
                      << " contexts=" << cost.contexts << " redirects=" << cost.redirects
                      << " state_retries=" << cost.state_retries
                      << " directory_probes=" << cost.directory_probes
                      << " directory_hits=" << cost.directory_hits
                      << " header_reads=" << cost.header_reads
                      << " directory_reads=" << cost.directory_reads
                      << " base_segments=" << cost.base_segments
                      << " candidate_records=" << cost.candidate_records
                      << " filtered_or_duplicate_records=" << cost.filtered_or_duplicate_records
                      << " returned_records=" << cost.returned_records
                      << " base_bytes=" << cost.base_bytes << " delta_bytes=" << cost.delta_bytes
                      << " combined_first_batches=" << cost.combined_first_batches
                      << " reads=" << total_cost.reads << " read_bytes=" << total_cost.read_bytes
                      << " completions=" << total_cost.completions
                      << " stages=" << total_cost.stages;
            for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
              const auto &x = cost.by_purpose[p];
              std::cout << " p" << p << "_reads=" << x.reads << " p" << p
                        << "_read_bytes=" << x.read_bytes << " p" << p
                        << "_completions=" << x.completions << " p" << p << "_stages=" << x.stages;
            }
            std::cout << "\n";
          }
    require(request_operations == total && request_returns == returned_after - returned_before &&
                request_contexts == request_consumed + request_skipped + request_restarts &&
                context_events == request_contexts && context_returns == request_returns &&
                protocol_delta.diagnostic_scan_requests == total &&
                protocol_delta.diagnostic_scan_samples == scan_latency_samples.size(),
            "Scan request/context/sample conservation");
    for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
      const auto &all = purpose_delta[p];
      const auto &request = request_io[p];
      const auto &contexts = context_io[p];
      require(request.reads == all.reads && request.writes == all.writes &&
                  request.atomics == all.atomics && request.read_bytes == all.read_bytes &&
                  request.write_bytes == all.write_bytes &&
                  request.completions == all.completions && request.stages == all.stages &&
                  contexts.reads <= all.reads && contexts.read_bytes <= all.read_bytes &&
                  contexts.completions <= all.completions && contexts.stages <= all.stages,
              "Scan request total/context subset RDMA conservation");
    }
    if (!d.cfg.debug_progress_all)
      for (const auto &sample : scan_latency_samples) {
        require(sample.length == length && sample.e2e_ns >= sample.first_result_ns &&
                    sample.e2e_ns >= sample.upper_await_ns &&
                    sample.e2e_ns >= sample.context_and_payload_await_ns &&
                    sample.e2e_ns >= sample.local_merge_ns,
                "Scan diagnostic timing bounds");
        std::cout << "request_latency_sample phase=" << name
                  << " operation=scan source=" << sample.source
                  << " sequence=" << sample.request_sequence
                  << " sample_log2=" << d.cfg.options.diagnostic_sample_log2
                  << " L=" << sample.length << " route=" << get_route_class_name(sample.route)
                  << " address=" << address_outcome_name(sample.address)
                  << " returned_records=" << sample.returned_records
                  << " contexts=" << sample.contexts << " base_segments=" << sample.base_segments
                  << " e2e_ns=" << sample.e2e_ns << " first_result_ns=" << sample.first_result_ns
                  << " upper_await_ns=" << sample.upper_await_ns
                  << " range_lookup_ns=" << sample.range_lookup_ns
                  << " address_lookup_ns=" << sample.address_lookup_ns
                  << " context_and_payload_await_ns=" << sample.context_and_payload_await_ns
                  << " local_merge_ns=" << sample.local_merge_ns << "\n";
      }
    std::cout << "scan_diagnostic_conservation phase=" << name << " L=" << length
              << " operations=" << total << " contexts=" << context_events
              << " samples=" << scan_latency_samples.size()
              << " sample_method=splitmix64_hash dropped_samples=0"
              << " status=PASS\n";
  } else {
    require(!protocol_delta.diagnostic_scan_requests && !protocol_delta.diagnostic_scan_samples &&
                scan_latency_samples.empty(),
            "Scan diagnostics outside enabled Scan phase");
  }
  const auto &delta_io = purpose_delta[size_t(Purpose::Delta)];
  const auto &publication_io = purpose_delta[size_t(Purpose::Publication)];
  const bool any_rebuild_read =
      protocol_delta.rebuilds || protocol_delta.rebuild_snapshot_accepted_records ||
      protocol_delta.rebuild_snapshot_accepted_bytes ||
      protocol_delta.rebuild_snapshot_invalid_positions ||
      protocol_delta.rebuild_targeted_unique_records ||
      protocol_delta.rebuild_targeted_header_reads ||
      protocol_delta.rebuild_targeted_header_read_bytes ||
      protocol_delta.rebuild_targeted_full_reads ||
      protocol_delta.rebuild_targeted_full_read_bytes ||
      protocol_delta.rebuild_targeted_retry_rounds || protocol_delta.rebuild_targeted_crc_waits;
  uint64_t rebuild_initial_extent_read_bytes = 0;
  for (const auto &cost : rebuild_event_delta)
    rebuild_initial_extent_read_bytes += d.cfg.options.layout.compact_split_only
                                             ? cost.input_index_bytes + cost.input_base_bytes +
                                                   cost.events * d.cfg.options.layout.delta_capacity
                                             : cost.events * d.cfg.options.layout.extent_bytes;
  uint64_t witness_delta_reads = 0, witness_delta_bytes = 0;
  for (size_t source = 0; source < d.ios.size(); ++source) {
    witness_delta_reads +=
        d.ios[source]->stats.art8.proof_delta_reads - io_before[source].art8.proof_delta_reads;
    witness_delta_bytes +=
        d.ios[source]->stats.art8.proof_delta_bytes - io_before[source].art8.proof_delta_bytes;
  }
  if (name == "load") {
    if (sibling_range::enabled())
      std::cerr << "sibling_put_meta_accounting lookups=" << protocol_delta.put_directory_lookups
                << " directory_reads=" << protocol_delta.put_directory_reads
                << " admissions=" << protocol_delta.put_directory_admissions
                << " actual_directory_reads=" << purpose_delta[size_t(Purpose::Directory)].reads
                << " actual_header_reads=" << purpose_delta[size_t(Purpose::Header)].reads
                << " extent_control_polls=" << protocol_delta.extent_control_polls << "\n";
    if (sibling_range::enabled())
      require(
          purpose_delta[size_t(Purpose::Directory)].reads == protocol_delta.put_directory_reads &&
              purpose_delta[size_t(Purpose::Header)].reads + protocol_delta.put_directory_reads ==
                  protocol_delta.put_directory_lookups + protocol_delta.extent_control_polls &&
              purpose_delta[size_t(Purpose::Header)].read_bytes ==
                  (protocol_delta.put_directory_lookups - protocol_delta.put_directory_reads) * 64 +
                      protocol_delta.extent_control_polls * 8 &&
              protocol_delta.put_directory_admissions <= protocol_delta.put_directory_reads,
          "sibling Put meta IO accounting");
    require(protocol_delta.rebuild_snapshot_invalid_positions ==
                    protocol_delta.rebuild_targeted_unique_records &&
                protocol_delta.rebuild_targeted_header_reads ==
                    protocol_delta.rebuild_targeted_unique_records +
                        protocol_delta.rebuild_targeted_retry_rounds &&
                protocol_delta.rebuild_targeted_crc_waits ==
                    protocol_delta.rebuild_targeted_retry_rounds &&
                protocol_delta.crc_waits == protocol_delta.rebuild_targeted_crc_waits &&
                protocol_delta.rebuild_targeted_full_reads >=
                    protocol_delta.rebuild_targeted_unique_records &&
                protocol_delta.rebuild_targeted_full_reads <=
                    protocol_delta.rebuild_targeted_header_reads &&
                protocol_delta.rebuild_targeted_header_read_bytes ==
                    sizeof(RecordHeader) * protocol_delta.rebuild_targeted_header_reads &&
                delta_io.reads == protocol_delta.rebuild_targeted_header_reads +
                                      protocol_delta.rebuild_targeted_full_reads +
                                      witness_delta_reads &&
                delta_io.read_bytes == protocol_delta.rebuild_targeted_header_read_bytes +
                                           protocol_delta.rebuild_targeted_full_read_bytes +
                                           witness_delta_bytes &&
                publication_io.reads >= protocol_delta.rebuilds &&
                publication_io.read_bytes >= rebuild_initial_extent_read_bytes,
            "R4 rebuild snapshot/targeted actual IO accounting");
  } else {
    require(!any_rebuild_read, "R4 rebuild counters outside Load");
  }
  std::cout << "rebuild_read_delta rebuild_policy="
            << (d.cfg.options.layout.compact_allow_rebuild
                    ? "delta-full-compact-rebuild-then-split-v1"
                    : (d.cfg.options.layout.compact_split_only ? "delta-full-direct-split-v1"
                                                               : "snapshot-first-r4"))
            << " initial_extent_reads=" << protocol_delta.rebuilds
            << " initial_extent_read_bytes=" << rebuild_initial_extent_read_bytes
            << " snapshot_accepted_records=" << protocol_delta.rebuild_snapshot_accepted_records
            << " snapshot_accepted_bytes=" << protocol_delta.rebuild_snapshot_accepted_bytes
            << " snapshot_invalid_positions=" << protocol_delta.rebuild_snapshot_invalid_positions
            << " targeted_unique_records=" << protocol_delta.rebuild_targeted_unique_records
            << " targeted_header_reads=" << protocol_delta.rebuild_targeted_header_reads
            << " targeted_header_read_bytes=" << protocol_delta.rebuild_targeted_header_read_bytes
            << " targeted_full_reads=" << protocol_delta.rebuild_targeted_full_reads
            << " targeted_full_read_bytes=" << protocol_delta.rebuild_targeted_full_read_bytes
            << " targeted_retry_rounds=" << protocol_delta.rebuild_targeted_retry_rounds
            << " targeted_crc_waits=" << protocol_delta.rebuild_targeted_crc_waits << "\n";
  LookupMetrics lookup_delta{};
  std::array<DirectoryUseStats, size_t(DirectoryUse::Count)> uses{};
  uint64_t decode_wire_bytes = 0, decode_wire_source_peak_sum = 0;
  uint64_t continuation_tail_prefix_reads = 0, continuation_tail_prefix_bytes = 0,
           avoided_header_reread_bytes = 0, combined_batches = 0, combined_wqes = 0,
           combined_extra_delta_wqes = 0, combined_bytes = 0, combined_stage_savings = 0,
           first_base_reads = 0, first_base_bytes = 0, followup_base_reads = 0,
           get_contiguous_reads = 0, get_contiguous_base_bytes = 0, get_contiguous_delta_bytes = 0,
           get_contiguous_wqe_savings = 0, scan_contiguous_reads = 0,
           scan_contiguous_base_bytes = 0, scan_contiguous_delta_bytes = 0,
           scan_contiguous_wqe_savings = 0;
  for (size_t s = 0; s < d.clients.size(); ++s) {
    const auto &a = d.clients[s]->stats, &b = protocol_before[s];
    lookup_delta.range_caps += a.lookup.range_caps - b.lookup.range_caps;
    lookup_delta.range_internal_hits += a.lookup.range_internal_hits - b.lookup.range_internal_hits;
    lookup_delta.range_terminal_hits += a.lookup.range_terminal_hits - b.lookup.range_terminal_hits;
    lookup_delta.address_probes += a.lookup.address_probes - b.lookup.address_probes;
    lookup_delta.address_hits += a.lookup.address_hits - b.lookup.address_hits;
    lookup_delta.address_internal_hits +=
        a.lookup.address_internal_hits - b.lookup.address_internal_hits;
    lookup_delta.address_terminal_hits +=
        a.lookup.address_terminal_hits - b.lookup.address_terminal_hits;
    lookup_delta.address_assisted_lookups +=
        a.lookup.address_assisted_lookups - b.lookup.address_assisted_lookups;
    lookup_delta.cap_recovered_lookups +=
        a.lookup.cap_recovered_lookups - b.lookup.cap_recovered_lookups;
    lookup_delta.root_remote_lookups += a.lookup.root_remote_lookups - b.lookup.root_remote_lookups;
    lookup_delta.root_remote_pages += a.lookup.root_remote_pages - b.lookup.root_remote_pages;
    lookup_delta.upper_remote_pages += a.lookup.upper_remote_pages - b.lookup.upper_remote_pages;
    lookup_delta.authoritative_restarts +=
        a.lookup.authoritative_restarts - b.lookup.authoritative_restarts;
    lookup_delta.address_hop_exhaustions +=
        a.lookup.address_hop_exhaustions - b.lookup.address_hop_exhaustions;
    lookup_delta.rejected_address_hints +=
        a.lookup.rejected_address_hints - b.lookup.rejected_address_hints;
    lookup_delta.upper_admission.attempts +=
        a.lookup.upper_admission.attempts - b.lookup.upper_admission.attempts;
    lookup_delta.upper_admission.admitted +=
        a.lookup.upper_admission.admitted - b.lookup.upper_admission.admitted;
    lookup_delta.upper_admission.rejected +=
        a.lookup.upper_admission.rejected - b.lookup.upper_admission.rejected;
    lookup_delta.upper_admission.deduplicated +=
        a.lookup.upper_admission.deduplicated - b.lookup.upper_admission.deduplicated;
    lookup_delta.upper_admission.guard_reuses +=
        a.lookup.upper_admission.guard_reuses - b.lookup.upper_admission.guard_reuses;
    lookup_delta.upper_admission.demand_heats +=
        a.lookup.upper_admission.demand_heats - b.lookup.upper_admission.demand_heats;
    lookup_delta.upper_admission.directory_victims +=
        a.lookup.upper_admission.directory_victims - b.lookup.upper_admission.directory_victims;
    lookup_delta.upper_admission.terminal_victims +=
        a.lookup.upper_admission.terminal_victims - b.lookup.upper_admission.terminal_victims;
    lookup_delta.upper_admission.internal_victims +=
        a.lookup.upper_admission.internal_victims - b.lookup.upper_admission.internal_victims;
    for (size_t i = 0; i < uses.size(); ++i) {
      uses[i].uses += a.directory[i].uses - b.directory[i].uses;
      uses[i].hits += a.directory[i].hits - b.directory[i].hits;
      uses[i].effects.attempts += a.directory[i].effects.attempts - b.directory[i].effects.attempts;
      uses[i].effects.admitted += a.directory[i].effects.admitted - b.directory[i].effects.admitted;
      uses[i].effects.rejected += a.directory[i].effects.rejected - b.directory[i].effects.rejected;
      uses[i].effects.deduplicated +=
          a.directory[i].effects.deduplicated - b.directory[i].effects.deduplicated;
      uses[i].effects.guard_reuses +=
          a.directory[i].effects.guard_reuses - b.directory[i].effects.guard_reuses;
      uses[i].effects.demand_heats +=
          a.directory[i].effects.demand_heats - b.directory[i].effects.demand_heats;
      uses[i].effects.directory_victims +=
          a.directory[i].effects.directory_victims - b.directory[i].effects.directory_victims;
      uses[i].effects.terminal_victims +=
          a.directory[i].effects.terminal_victims - b.directory[i].effects.terminal_victims;
      uses[i].effects.internal_victims +=
          a.directory[i].effects.internal_victims - b.directory[i].effects.internal_victims;
    }
    decode_wire_bytes += a.directory_decode_wire_bytes - b.directory_decode_wire_bytes;
    decode_wire_source_peak_sum += a.directory_decode_wire_peak;
    continuation_tail_prefix_reads +=
        a.continuation_tail_prefix_reads - b.continuation_tail_prefix_reads;
    continuation_tail_prefix_bytes +=
        a.continuation_tail_prefix_bytes - b.continuation_tail_prefix_bytes;
    avoided_header_reread_bytes += a.avoided_header_reread_bytes - b.avoided_header_reread_bytes;
    combined_batches +=
        a.scan_delta_first_base_combined_batches - b.scan_delta_first_base_combined_batches;
    combined_wqes += a.scan_delta_first_base_combined_wqes - b.scan_delta_first_base_combined_wqes;
    combined_extra_delta_wqes +=
        a.scan_delta_first_extra_delta_wqes - b.scan_delta_first_extra_delta_wqes;
    combined_bytes +=
        a.scan_delta_first_base_combined_bytes - b.scan_delta_first_base_combined_bytes;
    combined_stage_savings +=
        a.scan_delta_first_base_stage_savings - b.scan_delta_first_base_stage_savings;
    first_base_reads += a.scan_first_base_reads - b.scan_first_base_reads;
    first_base_bytes += a.scan_first_base_bytes - b.scan_first_base_bytes;
    followup_base_reads += a.scan_followup_base_reads - b.scan_followup_base_reads;
    get_contiguous_reads += a.get_contiguous_base_delta_reads - b.get_contiguous_base_delta_reads;
    get_contiguous_base_bytes += a.get_contiguous_base_bytes - b.get_contiguous_base_bytes;
    get_contiguous_delta_bytes += a.get_contiguous_delta_bytes - b.get_contiguous_delta_bytes;
    get_contiguous_wqe_savings += a.get_contiguous_wqe_savings - b.get_contiguous_wqe_savings;
    scan_contiguous_reads +=
        a.scan_contiguous_base_delta_reads - b.scan_contiguous_base_delta_reads;
    scan_contiguous_base_bytes += a.scan_contiguous_base_bytes - b.scan_contiguous_base_bytes;
    scan_contiguous_delta_bytes += a.scan_contiguous_delta_bytes - b.scan_contiguous_delta_bytes;
    scan_contiguous_wqe_savings += a.scan_contiguous_wqe_savings - b.scan_contiguous_wqe_savings;
  }
  auto accounted = [](const CacheEffects &e) {
    require(e.attempts == e.admitted + e.rejected + e.deduplicated, "admission outcome accounting");
  };
  accounted(lookup_delta.upper_admission);
  require(lookup_delta.range_caps == route.upper_cap_fallbacks &&
              lookup_delta.address_hits <= lookup_delta.address_probes &&
              lookup_delta.address_assisted_lookups <= route.upper_lookup_attempts &&
              lookup_delta.cap_recovered_lookups <= lookup_delta.range_caps &&
              lookup_delta.root_remote_lookups <= route.upper_lookup_attempts,
          "logical vs node lookup accounting");
  std::cout << "lookup_cache_delta scope=lookup_only "
               "node_visits_not_level_histogram=1"
            << " range_cap_exhaustions=" << lookup_delta.range_caps
            << " range_internal_hits=" << lookup_delta.range_internal_hits
            << " range_terminal_hits=" << lookup_delta.range_terminal_hits
            << " address_node_probes=" << lookup_delta.address_probes
            << " address_node_hits=" << lookup_delta.address_hits
            << " address_internal_hits=" << lookup_delta.address_internal_hits
            << " address_terminal_hits=" << lookup_delta.address_terminal_hits
            << " address_assisted_lookups=" << lookup_delta.address_assisted_lookups
            << " cap_assisted_lookups=" << lookup_delta.cap_recovered_lookups
            << " lookups_with_root_remote_read=" << lookup_delta.root_remote_lookups
            << " stable_root_read_attempts=" << lookup_delta.root_remote_pages
            << " stable_upper_read_attempts=" << lookup_delta.upper_remote_pages
            << " authoritative_restarts=" << lookup_delta.authoritative_restarts
            << " route_hop_exhaustions=" << lookup_delta.address_hop_exhaustions
            << " rejected_address_hints=" << lookup_delta.rejected_address_hints
            << " lookup_only_upper_admission_attempts=" << lookup_delta.upper_admission.attempts
            << " lookup_only_upper_admission_admitted=" << lookup_delta.upper_admission.admitted
            << " lookup_only_upper_admission_rejected=" << lookup_delta.upper_admission.rejected
            << " lookup_only_upper_admission_deduplicated="
            << lookup_delta.upper_admission.deduplicated
            << " lookup_only_upper_admission_directory_victims="
            << lookup_delta.upper_admission.directory_victims
            << " lookup_only_upper_admission_terminal_victims="
            << lookup_delta.upper_admission.terminal_victims
            << " lookup_only_upper_admission_internal_victims="
            << lookup_delta.upper_admission.internal_victims << "\n";
  const char *use_names[] = {"rebuild", "get", "scan_start", "scan_continuation"};
  for (size_t i = 0; i < uses.size(); ++i) {
    const auto &u = uses[i];
    accounted(u.effects);
    require(u.hits <= u.uses, "Directory uses/hits");
    if (i == 0 || i == 3)
      require(!u.effects.demand_heats && !u.effects.directory_victims &&
                  !u.effects.terminal_victims && !u.effects.internal_victims,
              "opportunistic Directory heated/evicted");
    require(!u.effects.terminal_victims && !u.effects.internal_victims, "Directory evicted Upper");
    std::cout << "directory_policy_delta use=" << use_names[i] << " validated_uses=" << u.uses
              << " validated_cache_hits=" << u.hits << " attempts=" << u.effects.attempts
              << " admitted=" << u.effects.admitted << " rejected=" << u.effects.rejected
              << " deduplicated=" << u.effects.deduplicated
              << " guard_reuses=" << u.effects.guard_reuses
              << " demand_heats=" << u.effects.demand_heats
              << " directory_victims=" << u.effects.directory_victims
              << " terminal_victims=" << u.effects.terminal_victims
              << " internal_victims=" << u.effects.internal_victims << "\n";
  }
  require(avoided_header_reread_bytes == continuation_tail_prefix_reads * sizeof(ExtentHeader) &&
              combined_wqes == 2 * combined_batches + combined_extra_delta_wqes &&
              combined_extra_delta_wqes <= combined_batches &&
              combined_stage_savings == combined_batches &&
              get_contiguous_wqe_savings == get_contiguous_reads &&
              scan_contiguous_wqe_savings == scan_contiguous_reads,
          "Q1 byte/WQE/stage accounting");
  const bool q1_scan_counter_nonzero =
      combined_batches || combined_wqes || combined_bytes || combined_stage_savings ||
      first_base_reads || first_base_bytes || followup_base_reads || scan_contiguous_reads ||
      scan_contiguous_base_bytes || scan_contiguous_delta_bytes || scan_contiguous_wqe_savings;
  require(tt::q1_scan_counters_valid(name == "warm_scan" ? "scan" : name, q1_scan_counter_nonzero),
          "Q1 query counters outside Scan");
  require(tt::q1_prefix_counters_valid(name == "warm_scan" ? "scan" : name,
                                       continuation_tail_prefix_reads ||
                                           continuation_tail_prefix_bytes ||
                                           avoided_header_reread_bytes),
          "prefix completion counters outside Get/Scan");
  const bool get_contiguous_nonzero = get_contiguous_reads || get_contiguous_base_bytes ||
                                      get_contiguous_delta_bytes || get_contiguous_wqe_savings;
  require(!get_contiguous_nonzero || tt::is_get_diagnostic_phase(name),
          "contiguous Get payload counters outside Get/verify phase");
  std::cout << "query_read_delta query_policy=query-read-v1"
            << " continuation_tail_prefix_reads=" << continuation_tail_prefix_reads
            << " continuation_tail_prefix_bytes=" << continuation_tail_prefix_bytes
            << " avoided_header_reread_bytes=" << avoided_header_reread_bytes
            << " delta_first_base_combined_batches=" << combined_batches
            << " delta_first_base_combined_wqes=" << combined_wqes
            << " delta_first_extra_delta_wqes=" << combined_extra_delta_wqes
            << " delta_first_base_combined_bytes=" << combined_bytes
            << " delta_first_base_stage_savings=" << combined_stage_savings
            << " get_contiguous_base_delta_reads=" << get_contiguous_reads
            << " get_contiguous_base_bytes=" << get_contiguous_base_bytes
            << " get_contiguous_delta_bytes=" << get_contiguous_delta_bytes
            << " get_contiguous_wqe_savings=" << get_contiguous_wqe_savings
            << " scan_contiguous_base_delta_reads=" << scan_contiguous_reads
            << " scan_contiguous_base_bytes=" << scan_contiguous_base_bytes
            << " scan_contiguous_delta_bytes=" << scan_contiguous_delta_bytes
            << " scan_contiguous_wqe_savings=" << scan_contiguous_wqe_savings
            << " first_base_reads=" << first_base_reads << " first_base_bytes=" << first_base_bytes
            << " followup_base_reads=" << followup_base_reads << "\n";
  if (auto *nav = d.index->upper.prefix_backend().navigation_cache_for_model())
    nav->print(std::cout, name, length);
  if (d.index->direct_meta) {
    d.index->direct_meta->print(std::cout, name, length);
    std::cout << "meta_validation_mode phase=" << name << " L=" << length
              << " diagnostic=" << d.index->meta_validate_diagnostic
              << " construct_scope=make_shared_only resize_and_validation_outside=1\n";
  }
  auto pool = d.index->cache.audit_pools_quiescent();
  std::cout << "cache_policy_memory pool_directory=" << pool.directory
            << " pool_upper_terminal=" << pool.terminal << " pool_upper_internal=" << pool.internal
            << " directory_charge=" << pool.directory_charge
            << " upper_charge=" << pool.upper_charge
            << " directory_budget=" << d.cfg.options.directory_cache_content_bytes
            << " upper_budget=" << d.cfg.options.upper_cache_content_bytes
            << " decode_wire_bytes=" << decode_wire_bytes
            << " cumulative_decode_wire_source_peak_sum=" << decode_wire_source_peak_sum
            << " peak_sum_is_bound_not_RSS=1\n";
  std::cout
      << "cache_delta upper_probes=" << cache.upper_lookups - cache_before.upper_lookups
      << " upper_hits=" << cache.upper_hits - cache_before.upper_hits
      << " upper_internal_hits=" << cache.upper_internal_hits - cache_before.upper_internal_hits
      << " upper_terminal_hits=" << cache.upper_terminal_hits - cache_before.upper_terminal_hits
      << " dir_probes=" << cache.dir_lookups - cache_before.dir_lookups
      << " dir_hits=" << cache.dir_hits - cache_before.dir_hits
      << " internal_fills=" << cache.internal_fills - cache_before.internal_fills
      << " terminal_fills=" << cache.terminal_fills - cache_before.terminal_fills
      << " directory_fills=" << cache.directory_fills - cache_before.directory_fills
      << " internal_evictions=" << cache.internal_evictions - cache_before.internal_evictions
      << " terminal_evictions=" << cache.terminal_evictions - cache_before.terminal_evictions
      << " directory_evictions=" << cache.directory_evictions - cache_before.directory_evictions
      << " fills=" << cache.fills - cache_before.fills
      << " evictions=" << cache.evictions - cache_before.evictions
      << " stale_rejects=" << cache.stale_rejects - cache_before.stale_rejects
      << " invalidations=" << cache.invalidations - cache_before.invalidations
      << " upper_live_bytes=" << cache.upper_live_bytes
      << " directory_live_bytes=" << cache.directory_live_bytes
      << " live_content_bytes=" << cache.live_bytes
      << " internal_snapshot_allocation_estimated=" << cache.internal_snapshot_allocation_estimate
      << " terminal_snapshot_allocation_estimated=" << cache.terminal_snapshot_allocation_estimate
      << " directory_snapshot_allocation_estimated=" << cache.directory_snapshot_allocation_estimate
      << " snapshot_allocation_estimated=" << cache.snapshot_allocation_estimate
      << " snapshot_peak_estimated=" << cache.snapshot_peak_estimate
      << " live_snapshot_allocation_estimated=" << cache.live_snapshot_allocation_estimate
      << " retired_or_unpublished_estimated=" << cache.retired_or_unpublished_estimate
      << " upper_structure_estimated=" << cache.upper_structure_bytes_estimate
      << " directory_structure_estimated=" << cache.directory_structure_bytes_estimate
      << " structure_estimated=" << cache.structure_bytes_estimate
      << " range_nodes=" << cache.range_nodes << " hash_nodes=" << cache.hash_nodes << "\n";
  if (common && name == "load" && d.cfg.load_segment_records) {
    uint64_t cumulative_allocations = 0, cumulative_allocated_bytes = 0,
             cumulative_highwater_bytes = 0;
    for (const auto &arena : d.index->arenas) {
      cumulative_allocations += arena->allocations;
      cumulative_allocated_bytes += arena->allocated_bytes;
      for (const auto used : arena->used_offsets())
        cumulative_highwater_bytes += used;
    }
    std::cout << "load_milestone mode=segmented-load-diagnostic"
              << " global_begin=" << global_begin << " global_end=" << global_begin + total
              << " segment_records=" << total << " segment_wall_s=" << operation_plus_exact_wall
              << " segment_ops_per_second=" << total / operation_plus_exact_wall
              << " cache_preserved_between_segments=1 cache_clear=0 flush=0"
              << " force_rebuild=0 route_terminal=" << route.upper_terminal_hits
              << " route_internal=" << route.upper_internal_hits
              << " route_miss=" << route.upper_misses
              << " address_probes=" << lookup_delta.address_probes
              << " address_hits=" << lookup_delta.address_hits
              << " fills=" << cache.fills - cache_before.fills
              << " evictions=" << cache.evictions - cache_before.evictions
              << " invalidations=" << cache.invalidations - cache_before.invalidations
              << " live_content_bytes=" << cache.live_bytes
              << " rebuilds=" << protocol_delta.rebuilds
              << " splits=" << protocol_delta.extent_splits
              << " cumulative_allocations=" << cumulative_allocations
              << " cumulative_allocated_bytes=" << cumulative_allocated_bytes
              << " cumulative_highwater_bytes=" << cumulative_highwater_bytes
              << " performance_eligible=0\n";
  }
  if (d.cfg.options.layout.prefix_owned) {
    for (size_t hit = 0; hit < 2; ++hit) {
      PrefixReadCost total;
      for (size_t src = 0; src < d.clients.size(); ++src) {
        const auto &a = d.clients[src]->stats.prefix_meta_access[hit];
        const auto &b = protocol_before[src].prefix_meta_access[hit];
        total.accesses += a.accesses - b.accesses;
        total.base_candidates += a.base_candidates - b.base_candidates;
        total.delta_candidates += a.delta_candidates - b.delta_candidates;
        total.sampled_accesses += a.sampled_accesses - b.sampled_accesses;
        total.sampled_base_candidates += a.sampled_base_candidates - b.sampled_base_candidates;
        total.sampled_delta_candidates += a.sampled_delta_candidates - b.sampled_delta_candidates;
        total.base_parse_wall_ns += a.base_parse_wall_ns - b.base_parse_wall_ns;
        total.delta_parse_wall_ns += a.delta_parse_wall_ns - b.delta_parse_wall_ns;
        total.merge_wall_ns += a.merge_wall_ns - b.merge_wall_ns;
        total.meta_lookup_elapsed_ns += a.meta_lookup_elapsed_ns - b.meta_lookup_elapsed_ns;
        total.meta_lookup_wall_ns += a.meta_lookup_wall_ns - b.meta_lookup_wall_ns;
        total.meta_decode_wall_ns += a.meta_decode_wall_ns - b.meta_decode_wall_ns;
        total.meta_use_wall_ns += a.meta_use_wall_ns - b.meta_use_wall_ns;
        for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
          total.by[p].reads += a.by[p].reads - b.by[p].reads;
          total.by[p].read_bytes += a.by[p].read_bytes - b.by[p].read_bytes;
          total.by[p].stages += a.by[p].stages - b.by[p].stages;
        }
      }
      std::cout << "prefix_meta_branch phase=" << name << " L=" << length << " hit=" << hit
                << " leaf_accesses=" << total.accesses
                << " base_candidates=" << total.base_candidates
                << " delta_candidates=" << total.delta_candidates
                << " scope=leaf_context_and_payload_excludes_navigation\n";
      if (d.cfg.fine_perf)
        std::cout << "prefix_fine_wall phase=" << name << " L=" << length << " hit=" << hit
                  << " sampled_leaf_accesses=" << total.sampled_accesses
                  << " base_candidates=" << total.sampled_base_candidates
                  << " delta_candidates=" << total.sampled_delta_candidates
                  << " base_parse_wall_ns=" << total.base_parse_wall_ns
                  << " delta_parse_wall_ns=" << total.delta_parse_wall_ns
                  << " compare_merge_wall_ns=" << total.merge_wall_ns
                  << " meta_lookup_elapsed_ns=" << total.meta_lookup_elapsed_ns
                  << " meta_lookup_wall_ns=" << total.meta_lookup_wall_ns
                  << " meta_decode_wall_ns=" << total.meta_decode_wall_ns
                  << " meta_use_wall_ns=" << total.meta_use_wall_ns
                  << " clock=steady lookup_clock=steady timer_overhead_not_subtracted=1\n";
      for (size_t p = 0; p < size_t(Purpose::Count); ++p)
        std::cout << "prefix_meta_io phase=" << name << " L=" << length << " hit=" << hit
                  << " purpose=" << p << " reads=" << total.by[p].reads
                  << " read_bytes=" << total.by[p].read_bytes << " stages=" << total.by[p].stages
                  << "\n";
    }
  }
  if (d.cfg.fine_perf) {
    auto known = d.index->cache.counters();
    std::cout << "prefix_known_cache_memory phase=" << name << " L=" << length
              << " bounded_entry_alive=" << known.bounded_entry_alive
              << " bounded_entry_peak=" << known.bounded_entry_peak
              << " bounded_entry_retired=" << known.bounded_entry_retired
              << " meta_entry_objects=" << known.directory_entry_object_bytes
              << " meta_registry_capacity=" << known.directory_registry_bytes
              << " meta_bucket_arrays=" << known.directory_bucket_bytes
              << " meta_pool_capacity=" << known.directory_pool_bytes
              << " meta_live_payload_requested=" << known.directory_live_payload_requested
              << " fixed_cache_object=" << sizeof(SharedCache)
              << " scope=requested_sizes_excludes_allocator_rounding_rc_control_retired\n";
  }
  if (d.codec_full_control &&
      !(index_bench::codec_control::enabled(std::getenv("DMINDEX_CONFIGURED_RUN")) &&
        std::string_view(std::getenv("DMINDEX_RUN_META_MODE") ? std::getenv("DMINDEX_RUN_META_MODE")
                                                              : "limited") == "limited") &&
      (name == "scan" || name == "get" || name == "verify_scan" || name == "verify_get" ||
       name == "warm_scan")) {
    require(d.index->direct_meta && d.index->direct_meta->full_sealed(),
            "codec full resident phase binding");
    uint64_t miss = 0;
    for (size_t i = 0; i < d.ios.size(); ++i)
      miss += d.ios[i]->stats.by[size_t(Purpose::Directory)].reads -
              io_before[i].by[size_t(Purpose::Directory)].reads;
    require(miss == 0, "codec full resident Directory READ during query/warm/replay");
    std::cout << "codec_full_phase_check phase=" << name << " L=" << length
              << " directory_reads=0 sealed=1 no_eviction=1\n";
  }
  if (d.full_meta_mode && (name == "scan" || name == "verify_scan")) {
    auto full = d.index->cache.counters();
    require(full.dir_lookups - cache_before.dir_lookups == full.dir_hits - cache_before.dir_hits &&
                full.directory_evictions == cache_before.directory_evictions &&
                full.directory_fills == cache_before.directory_fills,
            "full meta timed/replay miss or eviction");
    std::cout << "base_meta_full_phase_check phase=" << name
              << " all_lookups_hit=1 fills=0 evictions=0\n";
  }
  if (common)
    print_cache_composition(d, name, length, mode);
  if (d.cfg.options.layout.art8_mode) {
    for (size_t source = 0; source < d.ios.size(); ++source) {
      const auto &a = d.ios[source]->stats.art8;
      const auto &b = io_before[source].art8;
      std::cout << "range_cover_delta phase=" << name << " L=" << length << " source=" << source
                << " calls=" << a.range_cover_calls - b.range_cover_calls
                << " parent_busy=" << a.range_cover_parent_busy - b.range_cover_parent_busy
                << " descendant_busy="
                << a.range_cover_descendant_busy - b.range_cover_descendant_busy
                << " stale=" << a.range_cover_stale - b.range_cover_stale
                << " alias_mismatch=" << a.range_cover_alias_mismatch - b.range_cover_alias_mismatch
                << " success=" << a.range_cover_success - b.range_cover_success << "\n";
      std::cout << "art8_route_delta phase=" << name << " L=" << length << " source=" << source
                << " lookups=" << a.lookups - b.lookups << " hints=" << a.hints - b.hints
                << " fast_leaf=" << a.fast_leaf - b.fast_leaf
                << " fast_internal=" << a.fast_internal - b.fast_internal
                << " root_routes=" << a.root_routes - b.root_routes
                << " fallbacks=" << a.fallbacks - b.fallbacks
                << " proof_attempts=" << a.proof_attempts - b.proof_attempts
                << " proof_empty=" << a.proof_empty - b.proof_empty
                << " proof_stale=" << a.proof_stale - b.proof_stale
                << " proof_mismatch=" << a.proof_mismatch - b.proof_mismatch
                << " proof_incomplete=" << a.proof_incomplete - b.proof_incomplete
                << " proof_record_bytes=" << a.proof_record_bytes - b.proof_record_bytes
                << " proof_header_reads=" << a.proof_header_reads - b.proof_header_reads
                << " proof_header_bytes=" << a.proof_header_bytes - b.proof_header_bytes
                << " proof_base_reads=" << a.proof_base_reads - b.proof_base_reads
                << " proof_base_bytes=" << a.proof_base_bytes - b.proof_base_bytes
                << " proof_delta_reads=" << a.proof_delta_reads - b.proof_delta_reads
                << " proof_delta_bytes=" << a.proof_delta_bytes - b.proof_delta_bytes
                << " grows=" << a.grows - b.grows << " splits=" << a.splits - b.splits
                << " leaf_publications=" << a.leaf_publications - b.leaf_publications << "\n";
    }
  }
  if (timed && d.cfg.fine_perf) {
    uint64_t samples = 0;
    for (auto &v : d.operation_samples)
      samples += v.size();
    for (size_t stage = 0; stage < 5; ++stage) {
      uint64_t awaits = 0, suspends = 0, ns = 0;
      for (size_t i = 0; i < d.ios.size(); ++i) {
        const auto &a = d.ios[i]->stats.waits[stage];
        const auto &b = io_before[i].waits[stage];
        awaits += a.awaits - b.awaits;
        suspends += a.suspends - b.suspends;
        ns += a.wait_ns - b.wait_ns;
      }
      std::cout << "prefix_fine_wait phase=" << name << " L=" << length << " category=" << stage
                << " sampled_requests=" << samples << " await_calls=" << awaits
                << " actual_suspends=" << suspends << " wait_elapsed_ns=" << ns
                << " scope=actual_suspend_to_resume_not_wire_RTT "
                   "categories=upper,base_meta,payload,publication_rdma,explicit_yield\n";
    }
  }
  if (timed && d.cfg.fine_perf) {
    uint64_t ns = 0, samples = 0;
    for (size_t i = 0; i < d.ios.size(); ++i) {
      ns += d.ios[i]->stats.fine_active_wall_ns - io_before[i].fine_active_wall_ns;
      samples += d.operation_samples[i].size();
      std::cout << "prefix_fine_clock phase=" << name << " source=" << i
                << " empty_pair_wall_ns=" << d.wall_clock_floor[i] << "\n";
    }
    std::cout << "prefix_fine_active_wall phase=" << name << " L=" << length
              << " sampled_requests=" << samples << " wall_ns=" << ns
              << " excludes_observed_suspension_wall=1 includes_instrumentation=1\n";
  }
  if (timed && dmindex::replay::operation_latency_log2() >= 0) {
    std::cout << "operation_latency_scope phase=" << name << " L=" << length
              << " kinds=0:put,1:get,2:scan helper=replay_operation_latency sample_log2="
              << dmindex::replay::operation_latency_log2()
              << " excludes_adapter_and_checker=1 includes_coroutine_wait=1 emitted_after_join=1 "
                 "offset_policy=hash_global_source offset_seed=1631827757\n";
    const auto sampling_partition = phase_partition(d, name);
    for (size_t src = 0; src < d.operation_samples.size(); ++src) {
      auto first = common ? sampling_partition.source_prefix(global_begin, src) : 0;
      auto operations = common ? sampling_partition.source_prefix(global_begin + count, src) - first
                               : (count > src ? (count - 1 - src) / d.clients.size() + 1 : 0);
      std::cout << "operation_latency_source phase=" << name << " cn_id=" << d.cfg.cn_id
                << " source=" << src << " offset=" << d.sample_offsets[src]
                << " first_sequence=" << first << " operations=" << operations
                << " samples=" << d.operation_samples[src].size()
                << " sample_log2=" << dmindex::replay::operation_latency_log2() << "\n";
      dmindex::replay::print_operation_latency(std::cout, "compact-prefix", name,
                                               d.operation_samples[src]);
    }
  }
  if (timed && !d.cfg.options.art_ra && compact_native::enabled() && d.diagnostic_action.empty() &&
      (name == "get" || name == "scan"))
    print_compact_classes(d, name, length, global_begin, count, io_before);
  if (name == "scan" && d.ios[0]->local_scan_replies) {
    uint64_t hits = 0;
    for (size_t src = 0; src < d.ios.size(); ++src)
      hits += d.ios[src]->stats.local_scan_reply_hits - io_before[src].local_scan_reply_hits;
    std::cout << "art_ra_cn_scan_replies cn=" << d.cfg.cn_id << " L=" << length
              << " timed=" << timed << " hits=" << hits << '\n';
  }
  if (timed && (name == "scan" || name == "ycsbe") && d.dpu_base_learning) {
    const auto &learning = *d.dpu_base_learning;
    const bool short_read_only_scan = name == "ycsbe" && d.cfg.coros == 4 && d.e_fixed_keys &&
                                      !d.e_trace_insert_count &&
                                      std::getenv("DMINDEX_ART_RA_PREBOUND_E_SOURCE_COUNTS") &&
                                      d.cfg.lengths.size() == 1 && d.cfg.lengths.front() == 1;
    require(learning.installed_after || short_read_only_scan,
            "Online Base learned directory during timed Scan");
    if (!learning.installed_after)
      std::cout << "art_ra_dpu_base_pending cn=" << d.cfg.cn_id
                << " phase=ycsbe installed_after=0 reason=short_read_only_scan\n";
    const auto partition = phase_partition(d, name);
    uint64_t active_ops = 0, active_hits = 0, active_read_B = 0;
    for (size_t src = 0; src < d.ios.size(); ++src) {
      const auto &state = learning.sources[src];
      if (state.first_active == UINT64_MAX)
        continue;
      const auto &stats = d.ios[src]->stats;
      const auto ops = partition.source_prefix(global_begin + count, src) -
                       partition.source_prefix(global_begin, src);
      require(state.first_active < ops, "Online Base active query window");
      const auto hits = stats.dpu_base_queries - state.hits_before_active;
      require(hits <= ops - state.first_active, "Online Base active query hits");
      active_ops += ops - state.first_active;
      active_hits += hits;
      active_read_B += online_base_read_bytes(stats) - state.read_B_before_active;
    }
    uint64_t extents = 0, view_bytes = 0;
    for (const auto &replica : learning.replicas) {
      if (!replica.view)
        continue;
      const auto &view = *replica.view;
      extents += view.extents.size();
      view_bytes += view.extents.capacity() * sizeof(view.extents[0]) +
                    view.raw_ends.capacity() * sizeof(view.raw_ends[0]) +
                    view.frames.capacity() * sizeof(view.frames[0]) +
                    view.context_offsets.capacity() * sizeof(view.context_offsets[0]) +
                    (view.contexts.empty() ? 0 : view.contexts.capacity());
    }
    if (name == "ycsbe") {
      if (learning.use_rank_credit) {
        uint64_t stages = 0, rows = 0;
        for (const auto &source : d.ios) {
          stages += source->rank_credit_clipped;
          rows += source->rank_credit_rows;
        }
        std::cout << "art_ra_rank_credit_online cn=" << d.cfg.cn_id << " stages=" << stages
                  << " rows=" << rows << " resident_B=" << learning.rank_credit.capacity()
                  << " read_B=" << learning.rank_credit_read_B << " status=PASS\n";
      }
      for (unsigned quarter = 1; quarter <= 4; ++quarter) {
        DpuBaseLearning::Metrics totals{};
        for (size_t source = 0; source < d.ios.size(); ++source) {
          const auto &ends = learning.sources[source].e_boundaries;
          for (size_t i = 0; i < totals.size(); ++i)
            totals[i] += ends[quarter][i] - ends[quarter - 1][i];
        }
        std::cout << "art_ra_dpu_base_e_quarter cn=" << d.cfg.cn_id << " quarter=" << quarter;
        for (size_t i = 0; i < totals.size(); ++i)
          std::cout << " " << DpuBaseLearning::metric_names[i] << "=" << totals[i];
        std::cout << "\n";
      }
    }
    if (learning.renew && name == "ycsbe") {
      uint64_t matches = 0, selected = 0;
      for (const auto &io : d.ios) {
        matches += io->stats.dpu_base_renew_matches;
        selected += io->stats.dpu_base_renew_selected;
      }
      const auto &renewed = learning.replicas[0].renewal_view;
      std::cout << "art_ra_dpu_base_renewal cn=" << d.cfg.cn_id
                << " installed=" << learning.renewal_installed.load()
                << " sampled_ranges=" << learning.renewal_samples
                << " successors=" << learning.renewal_successors
                << " extents=" << (renewed ? renewed->extents.size() : 0)
                << " directory_B=" << learning.renewal_directory_bytes << " matches=" << matches
                << " reads=" << selected << "\n";
    }
    const size_t delta_view_bytes =
        learning.ordered_delta.capacity() * sizeof(index_bench::tree_group::DpuOrderedDeltaView);
    std::cout << "art_ra_dpu_base_learning cn=" << d.cfg.cn_id << " phase=" << name
              << " delta_extents=" << learning.ordered_delta.size()
              << " delta_view_B=" << delta_view_bytes << " active_ops=" << active_ops
              << " active_hits=" << active_hits << " active_read_B=" << active_read_B
              << " source0_ops_before_install=" << learning.installed_after
              << " sample_B=" << learning.sample_bytes << " dropped=" << learning.dropped
              << " directory_B=" << learning.directory_bytes + learning.delta_directory_bytes
              << " directory_reads=" << learning.directory_reads + learning.delta_directory_reads
              << " control_requests=" << learning.control_requests + learning.delta_control_requests
              << " report_ack_ns=" << learning.report_ack_ns
              << " scratch_writes=" << d.ios[0]->stats.dpu_scan_scratch_writes
              << " extents=" << extents << " view_B=" << view_bytes;
    std::cout << " status=PASS\n";
  }
  if (timed && name == "scan" && d.dpu_hot_learning) {
    const auto &learning = *d.dpu_hot_learning;
    std::cout << "art_ra_dpu_scan_learning cn=" << d.cfg.cn_id << " rounds=" << learning.active
              << " source0_ops_before_first=" << learning.installed_after[0]
              << " source0_ops_before_second=" << learning.installed_after[1]
              << " sample_B=" << learning.sample_bytes << " raw_B=" << learning.raw_bytes
              << " scratch_writes=" << d.ios[0]->stats.dpu_scan_scratch_writes
              << " control_requests=" << learning.control_requests
              << " control_reply_key_B=" << learning.control_reply_bytes << '\n';
  }
  if (d.cfg.options.art_ra) {
    constexpr const char *names[] = {"requests",   "request_WQE", "request_B", "reply_B",
                                     "Delta_B",    "poll_spins",  "poll_ns",   "payload_groups",
                                     "cache_hits", "cache_misses"};
    for (unsigned src = 0; src < d.ios.size(); ++src) {
      const auto &stats = d.ios[src]->stats;
      const auto &before = io_before[src];
      if (timed && (name == "ycsbe" || name == "scan") && d.index->ra_cache &&
          d.index->ra_cache->d2()) {
        const auto &point = d.clients[src]->ra_coverage;
        if (point.point_probe || point.ds_ahead || point.newest_ok || point.newest_miss)
          std::cout << "position_check cn=" << d.cfg.cn_id << " src=" << src
                    << " probes=" << point.point_probe << " base=" << point.point_base
                    << " tracked=" << point.point_tracked << " published=" << point.point_published
                    << " advanced=" << point.point_advanced
                    << " redirected=" << point.point_redirected << " delta=" << point.point_delta
                    << " stale=" << point.point_stale << " ahead=" << point.ds_ahead
                    << " extra_B=" << point.ds_ahead_bytes << " used=" << point.ds_ahead_used
                    << " newest_ok=" << point.newest_ok << " newest_miss=" << point.newest_miss
                    << "\n";
        const auto &now = stats.prefix_metrics;
        const auto &was = before.prefix_metrics;
        std::cout << "art_ra_d2_prefix cn=" << d.cfg.cn_id << " phase=" << name << " src=" << src
                  << " hits=" << now.hits - was.hits
                  << " control_B=" << now.control_B - was.control_B
                  << " cold=" << now.cold - was.cold << " empty=" << now.empty - was.empty
                  << " local=" << now.local - was.local << " live=" << now.live - was.live
                  << " partial=" << now.partial - was.partial
                  << " suffix_reads=" << now.suffix_reads - was.suffix_reads
                  << " suffix_B=" << now.suffix_B - was.suffix_B
                  << " pending=" << now.pending - was.pending
                  << " invalid=" << now.invalid - was.invalid
                  << " shortened=" << now.shortened - was.shortened
                  << " detached=" << now.detached - was.detached
                  << " sidecar_rejected=" << now.sidecar_rejected - was.sidecar_rejected
                  << " known_B=" << now.known_B - was.known_B
                  << " generation_retries=" << now.generation_retries - was.generation_retries
                  << "\n";
        if (!src) {
          const auto &cache = *d.index->ra_cache;
          const auto upper = cache.audit_upper_quiescent();
          const auto meta = cache.audit_meta_fields_quiescent();
          const auto charge = cache.position_bytes() + upper.resident_charge + upper.table_bytes +
                              meta.charge + cache.meta_table_bytes() + cache.d2_reserved(0) +
                              cache.d2_reserved(1) + cache.d2_reserved(2);
          require(charge == cache.d2_total() && charge <= cache.d2_peak() &&
                      cache.d2_peak() <= cache.d2_limit(),
                  "CN D2 budget and component reconciliation");
          std::cout << "art_ra_d2_budget cn=" << d.cfg.cn_id << " phase=" << name
                    << " positions=" << cache.position_bytes() << " limit=" << cache.d2_limit()
                    << " peak=" << cache.d2_peak() << " total=" << charge
                    << " upper=" << upper.resident_charge << " upper_table=" << upper.table_bytes
                    << " meta=" << meta.charge << " meta_table=" << cache.meta_table_bytes()
                    << " locator=" << meta.locator << " pos=" << meta.anchors + meta.bitmap
                    << " ds=" << meta.ds << " base_dir=" << cache.d2_reserved(0)
                    << " delta_dir0=" << cache.d2_reserved(1)
                    << " delta_dir1=" << cache.d2_reserved(2) << "\n";
        }
      }
      if (timed && name == "scan" && d.ios[src]->pair_extent_payload) {
        const bool order = d.ios[src]->pair_delta_order;
        auto emit = [order](const index_bench::tree_group::ExtentPayloadArrival &p) {
          std::cout << ' ' << p.start_ns << ' ' << p.submit_ns << ' ' << p.base_ns << ' '
                    << p.delta_ns << ' ' << p.ready_ns << ' ' << p.base_bytes << ' '
                    << p.delta_bytes;
          if (order)
            std::cout << ' ' << p.base_submit_ns << ' ' << p.delta_submit_ns;
        };
        for (const auto &pair : d.ios[src]->payload_pairs) {
          std::cout << (order ? "art_ra_extent_order_pair " : "art_ra_extent_payload_pair ")
                    << length << ' ' << d.cfg.cn_id << ' ' << src << ' ' << pair.direct.hot_base
                    << ' ' << pair.rpc_first << ' ' << pair.delta_spans << ' ' << pair.rpc_parts;
          emit(pair.direct);
          emit(pair.rpc);
          std::cout << '\n';
        }
        d.ios[src]->payload_pairs.clear();
      }
      if (observe_pair_demand) {
        for (const auto &a : d.ios[src]->pair_demand_samples) {
          std::cout << "art_ra_pair_demand " << d.cfg.cn_id << ' ' << src << ' ' << a.extent << ' '
                    << a.time_ns << ' ' << a.generation << ' ' << a.base_B << ' ' << a.delta_B
                    << ' ' << a.base_rows << ' ' << a.overlap << '\n';
        }
        d.ios[src]->pair_demand_samples.clear();
      }
      if (observe_native_payload) {
        for (const auto &a : d.ios[src]->native_payload_samples) {
          std::cout << "art_ra_native_payload_arrival " << d.cfg.cn_id << ' ' << src << ' '
                    << a.start_ns << ' ' << a.ready_ns << ' ' << a.base_submit_ns << ' '
                    << a.base_ns << ' ' << a.ordered_submit_ns << ' ' << a.ordered_ns << ' '
                    << a.mn_submit_ns << ' ' << a.mn_ns << ' ' << a.base_bytes << ' '
                    << a.ordered_bytes << ' ' << a.mn_base_bytes << ' ' << a.mn_delta_bytes << ' '
                    << a.mn_wqes << ' ' << a.tail_bytes << ' ' << a.returned_tail_records << '\n';
        }
        d.ios[src]->native_payload_samples.clear();
      }
      if (timed && name == "ycsbe" &&
          stats.dpu_delta_ds_only_uses > before.dpu_delta_ds_only_uses) {
        std::cout << "art_ra_dpu_delta_ds_only cn=" << d.cfg.cn_id << " src=" << src
                  << " used=" << stats.dpu_delta_ds_only_uses - before.dpu_delta_ds_only_uses
                  << '\n';
      }
      if (timed && name == "ycsbe" && stats.dpu_ds_only_read_mn > before.dpu_ds_only_read_mn) {
        std::cout << "art_ra_ds_only_read_mn cn=" << d.cfg.cn_id << " src=" << src
                  << " reads=" << stats.dpu_ds_only_read_mn - before.dpu_ds_only_read_mn << '\n';
      }
      if (timed && name == "ycsbe" &&
          stats.dpu_delta_miss_split_reads > before.dpu_delta_miss_split_reads) {
        std::cout << "art_ra_dpu_delta_miss_split cn=" << d.cfg.cn_id << " src=" << src << " reads="
                  << stats.dpu_delta_miss_split_reads - before.dpu_delta_miss_split_reads
                  << " saved_B="
                  << stats.dpu_delta_miss_split_saved_bytes -
                         before.dpu_delta_miss_split_saved_bytes
                  << '\n';
      }
      if (timed && name == "ycsbe" &&
          stats.dpu_delta_miss_third_reads > before.dpu_delta_miss_third_reads) {
        std::cout << "art_ra_dpu_delta_miss_third cn=" << d.cfg.cn_id << " src=" << src << " reads="
                  << stats.dpu_delta_miss_third_reads - before.dpu_delta_miss_third_reads
                  << " saved_B="
                  << stats.dpu_delta_miss_third_saved_bytes -
                         before.dpu_delta_miss_third_saved_bytes
                  << '\n';
      }
      if (timed && name == "ycsbe" && stats.base_prefetch_reads > before.base_prefetch_reads) {
        std::cout << "art_ra_dpu_early_base cn=" << d.cfg.cn_id << " src=" << src
                  << " posted=" << stats.base_prefetch_reads - before.base_prefetch_reads
                  << " used=" << stats.base_prefetch_used - before.base_prefetch_used
                  << " discarded_B="
                  << stats.base_prefetch_discarded_bytes - before.base_prefetch_discarded_bytes
                  << '\n';
      }
      if (timed && stats.put_witness_cache_hits > before.put_witness_cache_hits) {
        std::cout << "art_ra_put_witness_reuse phase=" << name << " cn=" << d.cfg.cn_id
                  << " src=" << src
                  << " hits=" << stats.put_witness_cache_hits - before.put_witness_cache_hits
                  << " bytes=" << stats.put_witness_cache_bytes - before.put_witness_cache_bytes
                  << '\n';
      }
      if (timed && name == "ycsbe" &&
          stats.blind_witness_cache_hits > before.blind_witness_cache_hits) {
        std::cout << "art_ra_blind_witness_reuse cn=" << d.cfg.cn_id << " src=" << src
                  << " hits=" << stats.blind_witness_cache_hits - before.blind_witness_cache_hits
                  << " bytes=" << stats.blind_witness_cache_bytes - before.blind_witness_cache_bytes
                  << '\n';
      }
      if (timed && stats.route_check_batches > before.route_check_batches)
        std::cout << "art_ra_route_check_batch phase=" << name << " cn=" << d.cfg.cn_id
                  << " src=" << src
                  << " batches=" << stats.route_check_batches - before.route_check_batches
                  << " words=" << stats.route_check_words - before.route_check_words << '\n';
      if (timed && name == "ycsbe" && stats.stack_read_batches > before.stack_read_batches)
        std::cout << "art_ra_stack_read_batch cn=" << d.cfg.cn_id << " src=" << src
                  << " batches=" << stats.stack_read_batches - before.stack_read_batches << '\n';
      if (timed && name == "ycsbe" && stats.batched_blind_reads > before.batched_blind_reads) {
        std::cout << "art_ra_batched_witness cn=" << d.cfg.cn_id << " src=" << src
                  << " reads=" << stats.batched_blind_reads - before.batched_blind_reads
                  << " used=" << stats.batched_blind_used - before.batched_blind_used << '\n';
      }
      if (timed && name == "ycsbe" && d.ios[src]->dpu_ordered_refresh_region != UINT32_MAX) {
        std::cout << "art_ra_ordered_delta_refresh_reads cn=" << d.cfg.cn_id << " src=" << src
                  << " reads=" << stats.dpu_ordered_refresh_reads - before.dpu_ordered_refresh_reads
                  << '\n';
      }
      if (timed && name == "ycsbe" && d.ios[src]->dpu_delta_body_cache) {
        const auto &a = stats.dpu_delta_reuse;
        const auto &b = before.dpu_delta_reuse;
        std::cout << "art_ra_delta_body_reuse cn=" << d.cfg.cn_id << " src=" << src
                  << " probes=" << a.probes - b.probes
                  << " control_misses=" << a.control_misses - b.control_misses
                  << " ordered_hits=" << a.ordered_hits - b.ordered_hits
                  << " tail_hits=" << a.tail_hits - b.tail_hits
                  << " both_hits=" << a.both_hits - b.both_hits
                  << " same_cut_hits=" << a.same_cut_hits - b.same_cut_hits
                  << " same_cut_B=" << a.same_cut_bytes - b.same_cut_bytes
                  << " admitted=" << a.admitted - b.admitted
                  << " ordered_B=" << a.ordered_bytes - b.ordered_bytes
                  << " tail_B=" << a.tail_bytes - b.tail_bytes << '\n';
      }
      const auto bypassed = stats.dpu_credit_bypassed - before.dpu_credit_bypassed;
      const auto saving_bypassed = stats.dpu_saving_bypassed - before.dpu_saving_bypassed;
      const auto membership_bypassed =
          stats.dpu_membership_bypassed - before.dpu_membership_bypassed;
      const auto short_plan_skips = stats.dpu_short_plan_skips - before.dpu_short_plan_skips;
      if (timed && (name == "scan" || name == "ycsbe")) {
        for (unsigned delta = 1; delta <= 2; ++delta) {
          for (unsigned mn_base = 0; mn_base <= 1; ++mn_base) {
            const auto &a = stats.delta_read_batches[delta][mn_base];
            const auto &b = before.delta_read_batches[delta][mn_base];
            if (a.samples == b.samples)
              continue;
            std::cout << "art_ra_delta_read_batch L=" << length << " cn=" << d.cfg.cn_id
                      << " source=" << src << " delta_reads=" << delta << " mn_base=" << mn_base
                      << " samples=" << a.samples - b.samples
                      << " delta_B=" << a.delta_bytes - b.delta_bytes
                      << " base_B=" << a.base_bytes - b.base_bytes
                      << " total_wqes=" << a.total_wqes - b.total_wqes
                      << " submit_to_completion_ns="
                      << a.submit_to_completion_ns - b.submit_to_completion_ns << '\n';
          }
        }
      }
      if (stats.dpu_base_candidates != before.dpu_base_candidates ||
          stats.dpu_base_ineligible != before.dpu_base_ineligible)
        std::cout
            << "art_ra_dpu_base_read phase=" << name << " L=" << length << " cn=" << d.cfg.cn_id
            << " source=" << src << " timed=" << timed
            << " candidates=" << stats.dpu_base_candidates - before.dpu_base_candidates
            << " reads=" << stats.dpu_base_reads - before.dpu_base_reads
            << " no_copy=" << stats.dpu_base_no_copy - before.dpu_base_no_copy
            << " stale_copy=" << stats.dpu_base_stale_copy - before.dpu_base_stale_copy
            << " body_hits=" << stats.dpu_base_reuse_hits - before.dpu_base_reuse_hits
            << " body_saved_B="
            << stats.dpu_base_reuse_saved_bytes - before.dpu_base_reuse_saved_bytes
            << " no_saving=" << stats.dpu_base_no_saving - before.dpu_base_no_saving
            << " span_outside=" << stats.dpu_base_span_outside - before.dpu_base_span_outside
            << " span_near=" << stats.dpu_base_span_near - before.dpu_base_span_near
            << " mixed_reads=" << stats.dpu_base_mixed_reads - before.dpu_base_mixed_reads
            << " mixed_mn_B=" << stats.dpu_base_mixed_mn_bytes - before.dpu_base_mixed_mn_bytes
            << " mixed_saved_B="
            << stats.dpu_base_mixed_saved_bytes - before.dpu_base_mixed_saved_bytes
            << " mixed_decode_reordered="
            << stats.dpu_base_mixed_decode_reordered - before.dpu_base_mixed_decode_reordered
            << " mixed_mn_pending="
            << stats.dpu_base_mixed_mn_pending - before.dpu_base_mixed_mn_pending
            << " ineligible=" << stats.dpu_base_ineligible - before.dpu_base_ineligible
            << " queries=" << stats.dpu_base_queries - before.dpu_base_queries
            << " original_B=" << stats.dpu_base_original_bytes - before.dpu_base_original_bytes
            << " read_B=" << stats.dpu_base_read_bytes - before.dpu_base_read_bytes
            << " joint_requested=" << stats.dpu_base_joint_attempts - before.dpu_base_joint_attempts
            << " joint_replies=" << stats.dpu_base_joint_replies - before.dpu_base_joint_replies
            << " joint_B=" << stats.dpu_base_joint_bytes - before.dpu_base_joint_bytes
            << " covered_raw_B=" << stats.dpu_base_decoded_bytes - before.dpu_base_decoded_bytes
            << " frames=" << stats.dpu_base_frames - before.dpu_base_frames
            << " wait_ns=" << stats.dpu_base_wait_ns - before.dpu_base_wait_ns
            << " decode_ns=" << stats.dpu_base_decode_ns - before.dpu_base_decode_ns << '\n';
      if (stats.local_base_body_candidates != before.local_base_body_candidates)
        std::cout << "art_ra_base_body_reuse phase=" << name << " cn=" << d.cfg.cn_id
                  << " source=" << src << " timed=" << timed
                  << " mn_hits=" << stats.mn_base_reuse_hits - before.mn_base_reuse_hits
                  << " mn_saved_B="
                  << stats.mn_base_reuse_saved_bytes - before.mn_base_reuse_saved_bytes
                  << " busy=" << stats.base_body_reuse_busy - before.base_body_reuse_busy
                  << " candidates="
                  << stats.local_base_body_candidates - before.local_base_body_candidates
                  << " oversize="
                  << stats.local_base_body_oversize - before.local_base_body_oversize
                  << " wide_hits="
                  << stats.local_base_body_wide_hits - before.local_base_body_wide_hits << '\n';
      if (stats.ds_fp_new != before.ds_fp_new || stats.ds_fp_clipped != before.ds_fp_clipped)
        std::cout << "art_ra_ds_fingerprint phase=" << name << " cn=" << d.cfg.cn_id
                  << " source=" << src << " timed=" << timed
                  << " fresh=" << stats.ds_fp_new - before.ds_fp_new
                  << " clipped=" << stats.ds_fp_clipped - before.ds_fp_clipped
                  << " sidecar_clipped="
                  << stats.ds_fp_sidecar_clipped - before.ds_fp_sidecar_clipped
                  << " rows=" << stats.ds_fp_rows - before.ds_fp_rows
                  << " saved_B=" << stats.ds_fp_saved_bytes - before.ds_fp_saved_bytes << '\n';
      if (timed && name == "ycsbe") {
        const auto &a = stats.scan_replica;
        const auto &b = before.scan_replica;
        std::cout << "art_ra_scan_replica_route phase=" << name << " cn=" << d.cfg.cn_id
                  << " source=" << src
                  << " direct=" << stats.short_direct_scans - before.short_direct_scans
                  << " short_crossings="
                  << stats.short_direct_crossings - before.short_direct_crossings
                  << " eligible_short_suffixes="
                  << stats.eligible_short_suffixes - before.eligible_short_suffixes
                  << " base_catalog=" << a.base_catalog_queries - b.base_catalog_queries
                  << " delta_catalog=" << a.delta_catalog_queries - b.delta_catalog_queries
                  << " delta_sidecars=" << a.delta_sidecars - b.delta_sidecars
                  << " heat_samples=" << a.heat_samples - b.heat_samples << '\n';
      }
      if (stats.ds_tag_plan_seen != before.ds_tag_plan_seen)
        std::cout << "art_ra_ds_tag_plan phase=" << name << " cn=" << d.cfg.cn_id
                  << " source=" << src << " timed=" << timed
                  << " seen=" << stats.ds_tag_plan_seen - before.ds_tag_plan_seen
                  << " samples=" << stats.ds_tag_plan_samples - before.ds_tag_plan_samples
                  << " ns=" << stats.ds_tag_plan_ns - before.ds_tag_plan_ns
                  << " fused=" << stats.ds_tag_fused - before.ds_tag_fused
                  << " partial=" << stats.ds_tag_partial - before.ds_tag_partial
                  << " partial_saved_B="
                  << stats.ds_tag_partial_saved_bytes - before.ds_tag_partial_saved_bytes
                  << " unknown_B="
                  << stats.ds_tag_partial_unknown_bytes - before.ds_tag_partial_unknown_bytes
                  << '\n';
      if (timed && (stats.d1.packed_builds != before.d1.packed_builds ||
                    stats.d1.fixed_builds != before.d1.fixed_builds ||
                    stats.d1.meta_hits != before.d1.meta_hits ||
                    stats.d1.meta_misses != before.d1.meta_misses)) {
        const auto &a = stats.d1;
        const auto &b = before.d1;
        std::cout << "art_ra_d1_locator phase=" << name << " cn=" << d.cfg.cn_id << " src=" << src
                  << " packed_builds=" << a.packed_builds - b.packed_builds
                  << " fixed_builds=" << a.fixed_builds - b.fixed_builds
                  << " fixed_over_eight=" << a.fixed_over_eight - b.fixed_over_eight
                  << " locator_bytes=" << a.locator_bytes - b.locator_bytes
                  << " locator_records=" << a.locator_records - b.locator_records
                  << " packed_reads=" << a.packed_reads - b.packed_reads
                  << " fixed_reads=" << a.fixed_reads - b.fixed_reads
                  << " meta_hits=" << a.meta_hits - b.meta_hits
                  << " meta_misses=" << a.meta_misses - b.meta_misses << '\n';
      }
      if (timed && (stats.bi_append.published != before.bi_append.published ||
                    stats.bi_append.scan_tag_reads != before.bi_append.scan_tag_reads ||
                    stats.bi_append.rebuild_tag_reads != before.bi_append.rebuild_tag_reads ||
                    stats.bi_append.replica_prefix_uses != before.bi_append.replica_prefix_uses)) {
        const auto &a = stats.bi_append;
        const auto &b = before.bi_append;
        std::cout
            << "art_ra_bi_side_append phase=" << name << " cn=" << d.cfg.cn_id << " src=" << src
            << " published=" << a.published - b.published
            << " candidates=" << a.candidates - b.candidates << " cross=" << a.cross - b.cross
            << " actual_cross=" << a.actual_cross - b.actual_cross
            << " paired=" << a.paired - b.paired
            << " paired_published=" << a.paired_published - b.paired_published
            << " paired_retry=" << a.paired_retry - b.paired_retry
            << " paired_overflow=" << a.paired_overflow - b.paired_overflow
            << " scan_tag_reads=" << a.scan_tag_reads - b.scan_tag_reads
            << " scan_tag_bytes=" << a.scan_tag_bytes - b.scan_tag_bytes
            << " rebuild_tag_reads=" << a.rebuild_tag_reads - b.rebuild_tag_reads
            << " rebuild_tag_bytes=" << a.rebuild_tag_bytes - b.rebuild_tag_bytes
            << " faa_suspends=" << a.faa_suspends - b.faa_suspends
            << " read_suspends=" << a.read_suspends - b.read_suspends
            << " timing_samples=" << a.timing_samples - b.timing_samples
            << " faa_completion_ns=" << a.faa_completion_ns - b.faa_completion_ns
            << " read_completion_ns=" << a.read_completion_ns - b.read_completion_ns
            << " reserve_to_publish_ns=" << a.reserve_to_publish_ns - b.reserve_to_publish_ns
            << " faa_to_publish_issue_ns=" << a.faa_to_publish_issue_ns - b.faa_to_publish_issue_ns
            << " publish_ns=" << a.publish_ns - b.publish_ns
            << " scan_prefix_reads=" << a.scan_prefix_reads - b.scan_prefix_reads
            << " scan_prefix_bytes=" << a.scan_prefix_bytes - b.scan_prefix_bytes
            << " scan_pending_reads=" << a.scan_pending_reads - b.scan_pending_reads
            << " scan_pending_bytes=" << a.scan_pending_bytes - b.scan_pending_bytes
            << " scan_other_retry_reads=" << a.scan_other_retry_reads - b.scan_other_retry_reads
            << " scan_other_retry_bytes=" << a.scan_other_retry_bytes - b.scan_other_retry_bytes
            << " rebuild_pending_reads=" << a.rebuild_pending_reads - b.rebuild_pending_reads
            << " replica_prefix_uses=" << a.replica_prefix_uses - b.replica_prefix_uses
            << " replica_tail_uses=" << a.replica_tail_uses - b.replica_tail_uses
            << " replica_dual_tail_uses=" << a.replica_dual_tail_uses - b.replica_dual_tail_uses
            << '\n';
      }
      if (stats.ds_prefix_reads != before.ds_prefix_reads)
        std::cout << "art_ra_ds_read_prefix phase=" << name << " cn=" << d.cfg.cn_id
                  << " source=" << src << " timed=" << timed
                  << " reads=" << stats.ds_prefix_reads - before.ds_prefix_reads
                  << " saved_B=" << stats.ds_prefix_saved_bytes - before.ds_prefix_saved_bytes
                  << " overflow=" << stats.ds_prefix_overflow - before.ds_prefix_overflow << '\n';
      if (stats.dpu_control_reads != before.dpu_control_reads ||
          stats.dpu_control_unverified != before.dpu_control_unverified)
        std::cout
            << "art_ra_dpu_control_overlap phase=" << name << " L=" << length
            << " cn=" << d.cfg.cn_id << " source=" << src << " timed=" << timed
            << " reads=" << stats.dpu_control_reads - before.dpu_control_reads
            << " match=" << stats.dpu_control_matches - before.dpu_control_matches
            << " grown=" << stats.dpu_control_grown - before.dpu_control_grown
            << " grown_reused=" << stats.dpu_control_grown_reused - before.dpu_control_grown_reused
            << " grown_tail_B="
            << stats.dpu_control_grown_tail_bytes - before.dpu_control_grown_tail_bytes
            << " grown_ordered="
            << stats.dpu_control_grown_ordered - before.dpu_control_grown_ordered
            << " witness_reads="
            << stats.dpu_control_witness_reads - before.dpu_control_witness_reads
            << " rank_misses=" << stats.dpu_control_rank_misses - before.dpu_control_rank_misses
            << " unverified=" << stats.dpu_control_unverified - before.dpu_control_unverified
            << " both=" << stats.dpu_control_both - before.dpu_control_both
            << " meta_control=" << stats.dpu_control_meta_reads - before.dpu_control_meta_reads
            << " meta_match=" << stats.dpu_control_meta_matches - before.dpu_control_meta_matches
            << " discard_base="
            << stats.dpu_control_discarded_base - before.dpu_control_discarded_base
            << " discard_delta="
            << stats.dpu_control_discarded_delta - before.dpu_control_discarded_delta << '\n';
      if (stats.delta_prefix_sort_reused != before.delta_prefix_sort_reused ||
          stats.delta_prefix_sort_fallback != before.delta_prefix_sort_fallback)
        std::cout << "art_ra_delta_prefix_sort phase=" << name << " cn=" << d.cfg.cn_id
                  << " source=" << src << " timed=" << timed
                  << " reused=" << stats.delta_prefix_sort_reused - before.delta_prefix_sort_reused
                  << " fallback="
                  << stats.delta_prefix_sort_fallback - before.delta_prefix_sort_fallback
                  << " merged=" << stats.delta_prefix_sort_merged - before.delta_prefix_sort_merged
                  << '\n';
      if (stats.dpu_packed_delta_reads > before.dpu_packed_delta_reads)
        std::cout << "art_ra_dpu_rank_packed phase=" << name << " cn=" << d.cfg.cn_id
                  << " source=" << src
                  << " paired=" << stats.dpu_packed_delta_reads - before.dpu_packed_delta_reads
                  << " selected_delta_B="
                  << stats.dpu_packed_delta_bytes - before.dpu_packed_delta_bytes
                  << " edge_B=" << stats.dpu_packed_edge_bytes - before.dpu_packed_edge_bytes
                  << "\n";
      if (stats.dpu_ordered_delta_reads != before.dpu_ordered_delta_reads)
        std::cout << "art_ra_dpu_ordered_delta phase=" << name << " L=" << length
                  << " cn=" << d.cfg.cn_id << " source=" << src << " timed=" << timed
                  << " reads=" << stats.dpu_ordered_delta_reads - before.dpu_ordered_delta_reads
                  << " read_B=" << stats.dpu_ordered_delta_bytes - before.dpu_ordered_delta_bytes
                  << " tail_reads="
                  << stats.dpu_ordered_delta_tail_reads - before.dpu_ordered_delta_tail_reads
                  << " extra_tail="
                  << stats.dpu_ordered_delta_extra_tail - before.dpu_ordered_delta_extra_tail
                  << " extra_saved_B="
                  << stats.dpu_ordered_delta_extra_saved_bytes -
                         before.dpu_ordered_delta_extra_saved_bytes
                  << " saved_B="
                  << stats.dpu_ordered_delta_saved_bytes - before.dpu_ordered_delta_saved_bytes
                  << " wait_ns="
                  << stats.dpu_ordered_delta_wait_ns - before.dpu_ordered_delta_wait_ns << '\n';
      if (stats.dpu_scan_read_hits != before.dpu_scan_read_hits)
        std::cout << "art_ra_dpu_scan_read phase=" << name << " L=" << length
                  << " cn=" << d.cfg.cn_id << " source=" << src << " timed=" << timed
                  << " hits=" << stats.dpu_scan_read_hits - before.dpu_scan_read_hits
                  << " read_B=" << stats.dpu_scan_read_bytes - before.dpu_scan_read_bytes
                  << " wait_ns=" << stats.dpu_scan_read_wait_ns - before.dpu_scan_read_wait_ns
                  << " decode_ns=" << stats.dpu_scan_decode_ns - before.dpu_scan_decode_ns << '\n';
      if (stats.dpu_delta[0] == before.dpu_delta[0] && !bypassed && !saving_bypassed &&
          !membership_bypassed && !short_plan_skips)
        continue;
      std::cout << "art_ra_dpu_transport phase=" << name << " L=" << length << " cn=" << d.cfg.cn_id
                << " source=" << src << " timed=" << timed;
      for (unsigned k = 0; k < 10; ++k)
        std::cout << " " << names[k] << "=" << stats.dpu_delta[k] - before.dpu_delta[k];
      if (d.ios[src]->dpu_scan_credit)
        std::cout << " credit_bypassed=" << bypassed;
      if (d.ios[src]->dpu_delta_credit_on_reply)
        std::cout << " credit_recovered="
                  << stats.dpu_credit_recovered - before.dpu_credit_recovered;
      if (d.ios[src]->dpu_delta_reply_events)
        std::cout << " reply_waiters=" << stats.dpu_reply_waiters - before.dpu_reply_waiters;
      if (d.ios[src]->dpu_delta_min_saving)
        std::cout << " saving_bypassed=" << saving_bypassed;
      if (d.ios[src]->dpu_delta_membership)
        std::cout << " membership_bypassed=" << membership_bypassed;
      if (d.ios[src]->dpu_delta_skip_short_plan)
        std::cout << " short_plan_skips=" << short_plan_skips;
      std::cout << " base_delta_joint=" << stats.dpu_base_delta_joint - before.dpu_base_delta_joint
                << " base_decode_first="
                << stats.dpu_base_decode_first - before.dpu_base_decode_first
                << " base_decode_first_ns="
                << stats.dpu_base_decode_first_ns - before.dpu_base_decode_first_ns
                << " source_fixture_checks="
                << stats.dpu_source_fixture_checks - before.dpu_source_fixture_checks;
      if (d.ios[src]->dpu_full_scan_enabled)
        std::cout << " scan_decode_ns=" << stats.dpu_scan_decode_ns - before.dpu_scan_decode_ns;
      std::cout << " index_mutation_counters_exclude_transport=1\n";
      for (unsigned mode = 0; mode < stats.dpu_delta_timing.size(); ++mode) {
        const auto &a = stats.dpu_delta_timing[mode];
        const auto &b = before.dpu_delta_timing[mode];
        if (a.samples == b.samples)
          continue;
        std::cout << "art_ra_dpu_delta_timing phase=" << name << " L=" << length
                  << " cn=" << d.cfg.cn_id << " source=" << src << " timed=" << timed
                  << " mode=" << mode << " samples=" << a.samples - b.samples
                  << " bytes=" << a.bytes - b.bytes << " ranges=" << a.ranges - b.ranges
                  << " prep_ns=" << a.prep_ns - b.prep_ns << " post_ns=" << a.post_ns - b.post_ns
                  << " rtt_ns=" << a.rtt_ns - b.rtt_ns << " mn_ns=" << a.mn_ns - b.mn_ns
                  << " exposed_ns=" << a.exposed_ns - b.exposed_ns
                  << " unpack_ns=" << a.unpack_ns - b.unpack_ns
                  << " mn_reads=" << a.mn_reads - b.mn_reads
                  << " observed_to_use_ns=" << a.observed_to_use_ns - b.observed_to_use_ns
                  << " exposed_after_observed_ns="
                  << a.exposed_after_observed_ns - b.exposed_after_observed_ns
                  << " cqe_age_count=" << a.cqe_age_count - b.cqe_age_count
                  << " cqe_clock_bad=" << a.cqe_clock_bad - b.cqe_clock_bad
                  << " cqe_age_lo_ns=" << a.cqe_age_lo_ns - b.cqe_age_lo_ns
                  << " cqe_age_hi_ns=" << a.cqe_age_hi_ns - b.cqe_age_hi_ns
                  << " over15_samples=" << a.over15.samples - b.over15.samples
                  << " over15_bytes=" << a.over15.bytes - b.over15.bytes
                  << " over15_ranges=" << a.over15.ranges - b.over15.ranges
                  << " over15_rtt_ns=" << a.over15.rtt_ns - b.over15.rtt_ns
                  << " over15_exposed_ns=" << a.over15.exposed_ns - b.over15.exposed_ns
                  << " early_decode_samples=" << a.early_decode_samples - b.early_decode_samples
                  << " early_decode_wall_ns=" << a.early_decode_wall_ns - b.early_decode_wall_ns
                  << " hidden_decode_lo_ns=" << a.hidden_decode_lo_ns - b.hidden_decode_lo_ns
                  << " hidden_decode_hi_ns=" << a.hidden_decode_hi_ns - b.hidden_decode_hi_ns
                  << '\n';
      }
    }
  }
  for (auto &io : d.ios)
    io->dpu_request_phase = 0xd304;
  std::cout << std::flush;
  std::cerr << "stage_exit phase=" << name << " L=" << length << " status=PASS\n" << std::flush;
}
void prepare_inputs(Driver &d) {
  auto &c = d.cfg;
  std::cerr << "stage_enter phase=trace_prepare timed=0\n" << std::flush;
  if (const char *mode = std::getenv("DMINDEX_ART_RA_E_VALUE_MODE")) {
    require(c.options.art_ra && c.query_phases == "e" &&
                (c.value_bytes == 8 || c.value_bytes == 16 || c.value_bytes == 32) &&
                std::string_view(mode) == "dataintegrity-zero",
            "dataintegrity-zero requires ART-RA official E with V8, V16, or V32");
    d.dataintegrity_value = true;
  }
  if (dmindex::replay::official_ycsb::dataintegrity_enabled()) {
    require(c.options.art_ra && c.query_phases != "a",
            "dataintegrity-zero requires ART-RA Load, Scan or E");
    d.dataintegrity_value = true;
  }
  const auto trace_value_bytes = d.dataintegrity_value && c.query_phases == "e" ? 8 : c.value_bytes;
  if (d.dataintegrity_value)
    std::cout << "art_ra_trace_value_mode mode=dataintegrity-zero width=" << c.value_bytes
              << " trace_token_width=" << trace_value_bytes << '\n';
  tt::configure_input(c.key_bytes, trace_value_bytes, c.key_dictionary, c.records);
  if (const char *mode = std::getenv("DMINDEX_ART_RA_V128_INDEPENDENT_VALUE_TAIL")) {
    require(c.options.art_ra && c.value_bytes == 128 && std::string_view(mode) == "1",
            "Independent value tail is a native V128 ART-RA diagnostic");
    tt::input::input_independent_value_tail = true;
    std::cout << "art_ra_trace_value_mode independent_tail=1 width=128 preserved_prefix_B=16\n";
  }
  auto prepare = [&](const std::filesystem::path &root, tt::TraceKind kind, uint64_t ops) {
    auto phase = std::make_unique<tt::TracePhase>(tt::prepare_trace(
        root, kind, c.records, ops, c.threads, c.coros, c.seed, c.num_cn, c.cn_id));
    for (size_t source = 0; source < phase->streams.size(); ++source) {
      const auto &stream = *phase->streams[source];
      std::cout << "trace_stream phase=" << tt::kind_name(kind) << " source=" << source
                << " operations=" << stream.generator.size() << " key_digest=" << stream.key_digest
                << " record_digest=" << stream.record_digest
                << " bytes=" << stream.generator.memory_bytes() << "\n";
    }
    return phase;
  };
  const auto input_count = [](const char *variable, uint64_t requested,
                              uint64_t limit = 100000000) {
    const char *raw = std::getenv(variable);
    if (!raw)
      return requested;
    const std::string text(raw);
    require(!text.empty() && text.find_first_not_of("0123456789") == std::string::npos,
            "query input count format");
    const auto count = uint64_t(std::stoull(text));
    require(count >= requested && count <= limit, "requested query prefix exceeds audited input");
    return count;
  };
  const auto *official_load = std::getenv("DMINDEX_OFFICIAL_E_LOAD");
  require(!official_load || (std::string_view(official_load) == "1" && c.query_phases == "none" &&
                             c.options.art_ra),
          "official E Load requires the ART-RA Load-only workflow");
  tt::input_official_e = c.query_phases == "e" || official_load;
  const auto *trace_keys = std::getenv("DMINDEX_OFFICIAL_E_TRACE_KEYS");
  if (!trace_keys)
    trace_keys = std::getenv("DMINDEX_ART_RA_E_TRACE_KEYS");
  if (const char *mode = trace_keys) {
    require(c.options.art_ra && c.query_phases == "e" && std::string_view(mode) == "1",
            "prebound trace keys require ART-RA official E");
    d.e_fixed_keys = true;
  }
  tt::input::input_e_fixed_keys = d.e_fixed_keys;
  d.e_point_replay = dmindex::replay::official_e::point_replay_enabled();
  require(!d.e_point_replay ||
              (d.e_fixed_keys && d.dataintegrity_value && c.key_dictionary.empty()),
          "Point replay requires prebound keys and canonical Values");
  tt::input::input_point_replay = d.e_point_replay;
  require(!tt::input_official_e || c.key_dictionary.empty() ||
              (d.e_fixed_keys && d.dataintegrity_value),
          "E dictionary replay requires prebound Scan and canonical Values");
  d.load_input = prepare(c.load_trace, tt::TraceKind::Load, c.records);
  if (c.query_phases == "all" || c.query_phases == "get" || c.query_phases == "a" ||
      c.query_phases == "e") {
    const auto input_ops = input_count(
        "DMINDEX_GET_INPUT_OPS", c.get_queries,
        d.e_fixed_keys ? dmindex::replay::official_ycsb::max_prebound_e_operations : 100000000);
    d.get_input = prepare(c.get_trace,
                          c.query_phases == "e"   ? tt::TraceKind::E
                          : c.query_phases == "a" ? tt::TraceKind::A
                                                  : tt::TraceKind::Get,
                          input_ops);
    if (d.e_fixed_keys) {
      require(input_ops == c.get_queries, "prebound E requires the whole trace");
      const auto &streams = d.get_input->streams;
      d.e_trace_insert_count = streams.front()->generator.header().insert_count;
      require(c.key_dictionary.empty() || d.e_trace_insert_count == 0,
              "E dictionary replay is read-only");
      for (const auto &stream : streams)
        require(stream->generator.header().insert_count == d.e_trace_insert_count,
                "prebound E stream insert domain mismatch");
    }
    std::cout << "trace_query_prefix input_ops=" << input_ops << " executed_ops=" << c.get_queries
              << " selection=per_source_prefix full_input_validation=1" << std::endl;
  }
  if (c.query_phases == "all" || c.query_phases == "scan") {
    const auto input_ops = input_count("DMINDEX_SCAN_INPUT_OPS", c.scan_queries);
    d.scan_input = prepare(c.scan_trace, tt::TraceKind::Scan, input_ops);
    if (input_ops != c.scan_queries)
      std::cout << "trace_scan_prefix input_ops=" << input_ops << " executed_ops=" << c.scan_queries
                << " selection=per_source_prefix full_input_validation=1\n";
  }
  const char *key_mode = !c.key_dictionary.empty() ? "dictionary"
                         : tt::input_official_e    ? "official_ycsb_string"
                                                   : "logical_u64_be";
  const char *value_mode =
      d.dataintegrity_value
          ? (d.e_fixed_keys ? "dataintegrity-zero-logical-ycsb" : "dataintegrity-zero")
          : (tt::input::input_independent_value_tail ? "dw_independent_tail"
                                                     : "dw_stamped_template");
  std::cout << "trace_contract key=" << key_mode << " key_bytes="
            << (c.key_dictionary.empty() && !tt::input_official_e ? c.key_bytes : 0)
            << " value_bytes=" << c.value_bytes << " value_generator=" << value_mode
            << " unique_load=1 "
               "per_source_order=preserved"
               " scan_projection=length_only runtime_shuffle=0 "
               "runtime_workload_hash=0"
               " trace_io_in_timing=0 adapter_in_timing=1\n"
            << std::flush;
  std::cerr << "stage_exit phase=trace_prepare status=PASS\n" << std::flush;
}
// Read-only census of the verified tree. Never fill CN caches or enter a timed phase.
task<> art_ra_cache_census(index_bench::tree_group::Io &io, r_addr root,
                           const index_bench::art_ra::ExtentLayout &layout,
                           index_bench::art_ra::ReadCaches *preload = nullptr,
                           bool ds_prefix_cache = false) {
  namespace ra = index_bench::art_ra;
  using index_bench::art8::remote;
  using index_bench::tree_group::read_word;
  if (preload)
    ds_prefix_cache = preload->ds_prefix_cache();
  struct Pending {
    ra::Slot slot;
    std::string prefix;
    uint8_t end;
  };
  const auto entry = co_await read_word(io, root, Purpose::Upper);
  std::vector<Pending> todo{{ra::Slot{entry}, {}, 255}};
  std::unordered_set<uint64_t> visited;
  uint64_t upper_nodes = 0, upper_slots = 0, prefix_bytes = 0, upper_wire = 0;
  uint64_t extents = 0, empty = 0, singleton = 0, records = 0, base_bytes = 0;
  uint64_t meta_wire = 0, meta_read = 0, locator = 0, positions = 0, ds_prefix_bytes = 0;
  uint64_t upper_capacity = 0, internal_slots = 0, upper_padding = 0;
  uint64_t range_prefix = 0, locator_header = 0, bitmap_bytes = 0, anchor_bytes = 0,
           meta_padding = 0;
  uint64_t delta_records = 0, delta_bytes = 0;
  std::vector<unsigned> base_counts, delta_counts;
  while (!todo.empty()) {
    auto pending = std::move(todo.back());
    todo.pop_back();
    const auto slot = pending.slot;
    require(slot.raw && !slot.frozen(), "ART-RA census expects a live entry");
    const auto addr = slot.address();
    require(visited.insert((uint64_t(addr.mn) << 48) | addr.byte).second,
            "ART-RA census repeated address");
    Bytes wire(slot.read_bytes());
    co_await io.read(remote(addr), wire.data(), wire.size(),
                     slot.is_extent() ? Purpose::Directory : Purpose::Upper);
    if (slot.is_extent()) {
      const auto meta = ra::decode_extent_meta(wire, layout);
      require(ra::Control::Legacy::state(meta.control) == ExtentState::Open &&
                  ra::Control::readable(meta.control, layout),
              "ART-RA census expects a readable Open Extent");
      require(meta.range.prefix == pending.prefix && meta.range.start == slot.start() &&
                  meta.range.end == pending.end,
              "ART-RA census Extent range disagrees with parent slot");
      if (preload)
        preload->preload_meta(addr, meta);
      ++extents;
      empty += meta.N == 0;
      singleton += meta.N == 1;
      records += meta.N;
      base_bytes += meta.B;
      meta_wire += meta.M;
      meta_read += wire.size();
      locator += meta.locator.size();
      positions += meta.pos_bytes();
      if (ds_prefix_cache)
        ds_prefix_bytes += layout.ds_entry_bytes() * ra::CachedBaseMeta::published_ds_entries(meta);
      range_prefix += meta.range.prefix.size();
      if (!meta.locator.empty())
        locator_header +=
            index_bench::compact_codec::fixed_envelope_bytes(layout.codec, meta.locator);
      bitmap_bytes += meta.bitmap.size();
      anchor_bytes += meta.anchors.size();
      const auto occupied = ra::FixedExtentBytes + layout.ds_bytes() + (meta.pos_stride ? 2 : 0) +
                            meta.range.prefix.size() + meta.locator.size() + meta.bitmap.size() +
                            meta.anchors.size();
      require(occupied <= meta.M, "ART-RA census Meta fields exceed M");
      meta_padding += meta.M - occupied;
      if (!preload) {
        const auto tail = ra::Control::tail(meta.control, layout.ds);
        require(tail <= layout.delta_capacity, "ART-RA census Delta tail");
        Bytes delta(tail);
        if (tail && ra::bi_delta::enabled()) {
          const auto start = remote(addr) + meta.M + meta.B;
          const auto left = ra::bi_delta::left(meta.control);
          const auto right = ra::bi_delta::right_begin(meta.control);
          std::vector<index_bench::tree_group::ReadRequest> reads;
          if (left)
            reads.push_back({start, delta.data(), left, Purpose::Directory});
          if (right < ra::bi_delta::Capacity)
            reads.push_back({start + right, delta.data() + left, ra::bi_delta::Capacity - right,
                             Purpose::Directory});
          co_await io.read_batch(std::move(reads));
        } else if (tail) {
          co_await io.read(remote(addr) + meta.M + meta.B, delta.data(), tail, Purpose::Directory);
        }
        std::span<const uint8_t> remaining(delta);
        unsigned delta_count = 0;
        while (!remaining.empty()) {
          const auto record = ra::read_record(remaining, true);
          require(bool(record), "ART-RA census Delta length/CRC");
          const auto slot =
              layout.new_key_bit_ds ? marked_delta_slot_bytes(record->bytes) : record->bytes;
          require(slot <= remaining.size(), "ART-RA census Delta slot");
          remaining = remaining.subspan(slot);
          ++delta_count;
        }
        if (layout.ds)
          require(delta_count == ra::Control::Packed::count(meta.control),
                  "ART-RA census DS count");
        delta_records += delta_count;
        delta_bytes += tail;
        base_counts.push_back(meta.N);
        delta_counts.push_back(delta_count);
      }
      continue;
    }
    const auto node = ra::decode_upper(wire, slot.capacity());
    require(node.header.readable(), "ART-RA census expects a readable Upper node");
    pending.prefix.append(node.partial);
    ++upper_nodes;
    upper_slots += node.slots.size();
    prefix_bytes += pending.prefix.size();
    upper_wire += wire.size();
    upper_capacity += node.header.capacity;
    upper_padding += wire.size() - (16 + 9 * node.header.capacity);
    for (const auto &child : node.slots) {
      internal_slots += !child.slot.is_extent();
      auto prefix = pending.prefix;
      if (!child.slot.is_extent())
        prefix += char(child.slot.start());
      todo.push_back({child.slot, std::move(prefix), child.end_char});
    }
  }
  require((co_await read_word(io, root, Purpose::Upper)) == entry, "ART-RA census root changed");
  std::sort(base_counts.begin(), base_counts.end());
  std::sort(delta_counts.begin(), delta_counts.end());
  const auto percentile = [](const auto &v, unsigned p) {
    return v.empty() ? 0U : v[(v.size() - 1) * p / 100];
  };
  if (!preload)
    std::cout << "art_ra_space_fields cn=0 timed=0 root=" << entry
              << " upper_root=8 upper_header=" << 8 * upper_nodes
              << " upper_partial=" << 8 * upper_nodes
              << " upper_slot_capacity=" << 8 * upper_capacity
              << " upper_end_capacity=" << upper_capacity << " upper_padding=" << upper_padding
              << " upper_total=" << upper_wire + 8 << " internal_slots=" << internal_slots
              << " extent_slots=" << upper_slots - internal_slots
              << " empty_slots=" << upper_capacity - upper_slots
              << " meta_control=" << ra::ControlBytes * extents
              << " meta_fixed_after_control=" << (ra::FixedExtentBytes - ra::ControlBytes) * extents
              << " range_prefix=" << range_prefix << " locator_header=" << locator_header
              << " locator_payload=" << locator - locator_header << " pos_bitmap=" << bitmap_bytes
              << " pos_anchors=" << anchor_bytes << " ds_reserved=" << layout.ds_bytes() * extents
              << " ds_published=" << ds_prefix_bytes << " meta_padding=" << meta_padding
              << " meta_total=" << meta_wire << " base_records=" << records
              << " delta_records=" << delta_records << " delta_bytes=" << delta_bytes
              << " base_min=" << percentile(base_counts, 0)
              << " base_p50=" << percentile(base_counts, 50)
              << " base_p90=" << percentile(base_counts, 90)
              << " base_max=" << percentile(base_counts, 100)
              << " delta_min=" << percentile(delta_counts, 0)
              << " delta_p50=" << percentile(delta_counts, 50)
              << " delta_p90=" << percentile(delta_counts, 90)
              << " delta_max=" << percentile(delta_counts, 100) << "\n";
  const auto upper_fields = 18 * upper_nodes + 9 * upper_slots + prefix_bytes;
  const auto ds_context_bytes = layout.calibrated_ds ? ra::DsCalibrationBytes * extents : 0;
  const auto cached_fields =
      preload ? preload->audit_meta_fields_quiescent() : ra::ReadCaches::MetaMemoryFields{};
  const auto meta_charge = (24 + sizeof(ra::CachedBaseMeta)) * extents + locator + positions +
                           ds_prefix_bytes + ds_context_bytes + cached_fields.obsolete_proof +
                           cached_fields.padding;
  std::cout << (preload ? "art_ra_meta_preload root=" : "art_ra_full_cache root=") << entry
            << " upper_nodes=" << upper_nodes << " upper_child_slots=" << upper_slots
            << " upper_prefix_bytes=" << prefix_bytes << " upper_wire_bytes=" << upper_wire
            << " upper_fields_bytes=" << upper_fields
            << " upper_charge=" << upper_fields + 16 * upper_nodes << " extents=" << extents
            << " empty_extents=" << empty << " singleton_extents=" << singleton
            << " base_records=" << records << " base_payload_bytes=" << base_bytes
            << " meta_wire_bytes=" << meta_wire << " meta_read_bytes=" << meta_read
            << " locator_bytes=" << locator << " pos_bytes=" << positions
            << " ds_prefix_bytes=" << ds_prefix_bytes << " ds_context_bytes=" << ds_context_bytes
            << " obsolete_proof_bytes=" << cached_fields.obsolete_proof
            << " cache_padding_bytes=" << cached_fields.padding << " meta_charge=" << meta_charge
            << "\n";
}

void post_load_structure(Driver &d, index_bench::bltree::BlTreeRdmaCluster &cluster) {
  std::cerr << "stage_enter phase=structure_audit timed=0\n" << std::flush;
  double ownership_wall = 0;
  if (d.cfg.extent_ownership_audit) {
    const auto ownership_begin = std::chrono::steady_clock::now();
    d.index->prepare_extent_ownership_index_quiescent();
    ownership_wall =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - ownership_begin).count();
  }
  const auto before = d.ios.front()->stats;
  const auto cache_before = d.index->cache.counters();
  const auto begin = std::chrono::steady_clock::now();
  const auto s = cluster.rdma_context(0, 0)->client()->run(
      tt::audit_structure(*d.index, *d.ios.front(), 0, true, d.cfg.extent_ownership_audit));
  const double wall =
      std::chrono::duration<double>(std::chrono::steady_clock::now() - begin).count();
  const auto after = d.ios.front()->stats;
  const auto cache_after = d.index->cache.counters();
  require(cache_before.upper_lookups == cache_after.upper_lookups &&
              cache_before.dir_lookups == cache_after.dir_lookups &&
              cache_before.fills == cache_after.fills &&
              cache_before.live_bytes == cache_after.live_bytes,
          "structure audit changed cache");
  require(s.base_records + s.delta_records_derived == d.cfg.records,
          "live Base plus Delta does not equal unique Load N");
  require(s.terminal_descs == s.extents, "live Upper reference/Extent count mismatch");
  uint64_t allocated = 0, highwater = 0;
  for (const auto &arena : d.index->arenas) {
    allocated += arena->allocated_bytes;
    for (auto used : arena->used_offsets())
      highwater += used;
  }
  require(allocated >= s.extent_bytes + s.upper_bytes, "live bytes exceed allocation");
  require(!d.cfg.options.layout.compact_split_only || s.base_capacity == s.base_bytes,
          "compact live Extent retained Base tail slack");
  require(!d.cfg.options.layout.compact_split_only || !d.cfg.extent_ownership_audit ||
              d.index->extent_ownership_entries() >= s.extents,
          "compact ownership index misses live Extents");
  std::cout << "structure_summary phase=post_load timed=0 audit_wall_s=" << wall
            << " extent_ownership_audit=" << d.cfg.extent_ownership_audit
            << " ownership_index_build_wall_s=" << ownership_wall
            << " ownership_index_entries=" << d.index->extent_ownership_entries()
            << " upper_pages=" << s.upper_pages << " upper_internal=" << s.upper_internal
            << " upper_terminal=" << s.upper_terminal
            << " empty_terminal=" << s.upper_empty_terminal << " upper_bytes=" << s.upper_bytes
            << " terminal_extent_refs=" << s.terminal_descs << " live_extents=" << s.extents
            << " live_extent_bytes=" << s.extent_bytes
            << " redirect_refs=" << s.redirected_references << " groups=" << s.groups
            << " empty_groups=" << s.empty_groups << " partial_groups=" << s.partial_groups
            << " directory_bytes=" << s.directory_bytes << " header_bytes=" << s.header_bytes
            << " fence_bytes=" << s.fence_bytes << " group_pivot_bytes=" << s.group_pivot_bytes
            << " full_extent_index_content_bytes=" << s.full_extent_index_content_bytes
            << " full_internal_upper_content_bytes=" << s.full_internal_upper_content_bytes
            << " full_cache_content_bytes="
            << s.full_extent_index_content_bytes + s.full_internal_upper_content_bytes
            << " extent_ref_bytes=16 local_descriptor_bytes=10 "
               "directory_pivots=full_key"
            << " cache_coverage_estimate_not_RSS=1"
            << " metadata_padding_bytes=" << s.metadata_padding_bytes
            << " base_used_bytes=" << s.base_bytes << " base_capacity_bytes=" << s.base_capacity
            << " base_slack_bytes=" << s.base_capacity - s.base_bytes
            << " base_records=" << s.base_records << " delta_used_bytes=" << s.delta_bytes
            << " delta_capacity_bytes=" << s.delta_capacity
            << " delta_slack_bytes=" << s.delta_capacity - s.delta_bytes
            << " delta_records_derived=" << s.delta_records_derived
            << " allocated_bytes_cumulative=" << allocated
            << " highwater_bytes_cumulative=" << highwater
            << " allocator_alignment_padding_bytes=" << highwater - allocated
            << " historical_not_live_bytes=" << allocated - s.extent_bytes - s.upper_bytes
            << " unique_records_checked=" << d.cfg.records << " cache_unchanged=1\n";
  for (auto [level, pages] : s.upper_by_level)
    std::cout << "structure_upper_level level=" << level << " pages=" << pages << "\n";
  for (auto [count, groups] : s.group_records_histogram)
    std::cout << "structure_group_histogram records=" << count << " groups=" << groups << "\n";
  for (auto [bytes, extents] : s.delta_used_histogram)
    std::cout << "structure_delta_histogram used_bytes=" << bytes << " extents=" << extents << "\n";
  for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
    const auto &a = after.by[p], &b = before.by[p];
    std::cout << "audit_rdma_delta purpose=" << p << " reads=" << a.reads - b.reads
              << " read_bytes=" << a.read_bytes - b.read_bytes
              << " completions=" << a.completions - b.completions
              << " stages=" << a.stages - b.stages << "\n";
  }
  std::cout << std::flush;
  std::cerr << "stage_exit phase=structure_audit status=PASS\n" << std::flush;
}
#include "../test/rdma_checks.inc"
} // namespace
int main(int argc, char **argv) {
  if (argc == 2 && std::string_view(argv[1]) == "--runner-capabilities") {
    std::cout
        << "{\"codec_query_fast\":"
        << (index_bench::compact_codec::query_fast_enabled() ? "true" : "false") << ","
        << R"("schema":1,"workloads":["scan1","scan5","scan10","scan50","scan100","e50","A","B","C","D"],)"
        << R"("modes":["basic","li-e0","loc","direct","hot-base","full"],"locator":"subtree","ds_bytes":2,"bidelta":true,)"
        << R"("query_prefix_input":true,)"
        << R"("configured_run":true,"codecs":["b","shortsep","li-e0"],"meta_modes":["limited"],)"
        << R"("art_ra_correctness":true,"art_ra_side_320_count_guard":true,)"
        << R"("art_ra_residual_pos":true,"art_ra_meta_associative":true,)"
        << R"("art_ra_prior_success_precheck_removed":true,"art_ra_ordered_delta_prefix":true,)"
        << R"("compact_fast_build":true,"art_ra_length_ds16":true,)"
        << R"("art_ra_ds_rank_contract":true,"art_ra_baseline_defaults":true,)"
        << R"("art_ra_ds_relative_coordinate":true,"art_ra_reuse_built_meta":true,)"
        << R"("art_ra_ds_short_write":true,"art_ra_meta_reclaim":true,)"
        << R"("art_ra_ds_prefix_cache":true,"art_ra_published_d2_v1":true,)"
        << R"("art_ra_ds_base_bound":true,"art_ra_ds_direct_put_faa":true,)"
        << R"("art_ra_direct_put_faa":true,"art_ra_maintenance_perf":true,)"
        << R"("art_ra_omit_zero_delta":true,"art_ra_official_e":true,)"
        << R"("art_ra_e_dataintegrity_zero":true,"art_ra_trace_value_policy":true,)"
        << R"("art_ra_e_trace_keys":true,"cpu_frequency_sampling":true})"
        << std::endl;
    return 0;
  }

  try {
    Driver d;
    d.cfg = parse(argc, argv);
    // The small, single-CN correctness check uses the same binary as the measured replay.
    const bool replay = d.cfg.trace_mode == "common" && d.cfg.query_phases == "e";
    const bool check = d.cfg.trace_mode == "synthetic" && d.cfg.num_cn == 1 &&
                       d.cfg.records <= 65536 && d.cfg.query_phases == "all" && !d.cfg.art_ra_perf;
    require(d.cfg.options.art_ra && (replay || check),
            "Choose a workload with VERNIER_WORKLOAD and run ./run.sh");
    d.observe_cq_resumes = std::getenv("DMINDEX_ART_RA_MN_CQ_RESUME_OBSERVE") != nullptr;
    auto &c = d.cfg;
    if (c.execute && compact_native::kind() == index_bench::compact_codec::Kind::Blind)
      std::cout << "b_get_mode_configuration requested="
                << (std::getenv("DMINDEX_B_GET_MODE") ? std::getenv("DMINDEX_B_GET_MODE") : "rank")
                << " active=" << index_bench::tree_extent::blind_get::name() << " Scan_unchanged=1"
                << std::endl;
    const bool compact = c.options.layout.compact_split_only;
    const bool compact_rebuild = c.options.layout.compact_allow_rebuild;
    const char *object = compact_rebuild ? "Compact-Rebuild-Extent"
                                         : (compact ? "Compact-Split-Extent" : "Tree-Extent");
    const char *rebuild_policy =
        compact_rebuild ? "delta-full-compact-rebuild-then-split-v1"
                        : (compact ? "delta-full-direct-split-v1" : "snapshot-first-r4");
    if (c.debug_progress_all)
      std::cout << "live_debug enabled=1 progress_ops=" << c.progress_ops
                << " sources=" << c.threads * c.coros << " performance_eligible=0\n";
    if (c.cache_ablation)
      std::cout << "cache_ablation scope=bounded_mechanism_diagnosis performance_eligible=0\n";
    if (!c.execute) {
      std::cout << object
                << ": execution disabled; explicit "
                   "--execute-reviewed after audit required\n";
      std::cout << "native_plan object=" << object << " ds_shadow_diagnostics="
                << (std::getenv("DMINDEX_DS_SHADOW_DIAGNOSTICS") &&
                    std::string_view(std::getenv("DMINDEX_DS_SHADOW_DIAGNOSTICS")) == "1")
                << " upper_min_capacity=" << index_bench::range_entry::minimum_capacity()
                << " upper_concurrency="
                << (index_bench::range_entry::slot_cas_policy() ? "slot-cas-freeze" : "locked-cow")
                << " new_image_full_self_check="
                << index_bench::tree_extent::compact_native::debug_validate_new_images()
                << " wire_version=" << c.options.layout.wire_version()
                << " "
                   "fresh_extent_readback=0 "
                   "cache_policy=upper-terminal-dirhash-70-30-r3 "
                   "query_policy=query-read-v1 rebuild_policy="
                << rebuild_policy << " compact_split_only=" << compact
                << " compact_allow_rebuild=" << compact_rebuild
                << " prefix_owned_leaves=" << c.options.layout.prefix_owned
                << " upper_backend=" << (c.options.layout.art_upper ? "art" : "page")
                << " structure_audit=" << c.structure_audit
                << " post_load_full_verifier=" << c.post_load_full_verifier
                << " query_exact_verifier=" << c.query_exact_verifier
                << " sources=" << c.threads * c.coros << " E=" << c.options.layout.extent_bytes
                << " base_capacity_bytes=" << c.options.layout.base_capacity_bytes
                << " max_extent_bytes="
                << (c.options.layout.base_capacity_bytes ? 65528 : c.options.layout.extent_bytes)
                << " G=" << c.options.layout.group_target_records
                << " D=" << c.options.layout.delta_capacity
                << " cache_content_bytes=" << c.options.cache_content_bytes
                << " upper_cache_content_bytes=" << c.options.upper_cache_content_bytes
                << " directory_cache_content_bytes=" << c.options.directory_cache_content_bytes
                << " diagnostic_branches=" << c.options.diagnostic_branches
                << " diagnostic_timing=" << c.options.diagnostic_timing
                << " diagnostic_sample_log2=" << c.options.diagnostic_sample_log2
                << " diagnostic_seed=" << c.options.diagnostic_seed
                << " upper_admission_policy=all trace_mode=" << c.trace_mode << "\n";
      if (c.num_cn > 1)
        std::cout << "multi_cn_plan num_cn=" << c.num_cn << " cn_id=" << c.cn_id
                  << " global_sources=" << c.num_cn * c.threads * c.coros
                  << " run_epoch=" << c.run_epoch
                  << " remote_execution_enabled=" << c.enable_multicn << "\n";
      return 0;
    }
    require(!c.hosts.empty(), "explicit MN hosts required");
    const bool common = c.trace_mode == "common";
    if (common)
      require(std::getenv("MLX5_TOTAL_UUARS") &&
                  std::string(std::getenv("MLX5_TOTAL_UUARS")) == "100",
              "common trace client requires MLX5_TOTAL_UUARS=100");
    // Topology/trace/arena planning is wired, but the distributed init/barrier
    // module must be installed before enabling an actual multi-CN execution.
    require(c.num_cn == 1 || c.enable_multicn, "multi-CN execution requires --enable-multicn 1");
    std::cout << "tree_extent_config object=" << object
              << " wire_version=" << c.options.layout.wire_version()
              << " "
                 "fresh_extent_readback=0 "
                 "cache_policy=upper-terminal-dirhash-70-30-r3 "
                 "query_policy="
              << (c.options.base_route_kind || c.options.scan_cover_uncertainty
                      ? "base-range-route-v3"
                  : c.options.prefix_hash_forward ? "prefix-route-v2"
                                                  : "query-read-v1")
              << " prefix_hash_forward=" << c.options.prefix_hash_forward << " prefix_route_kind="
              << prefix_hash::RouteVariants::name(c.options.prefix_route_kind)
              << " prefix_warm_cache=" << c.options.prefix_warm_cache << " base_route_kind="
              << (c.options.base_route_kind ? base_route::name(*c.options.base_route_kind) : "none")
              << " scan_cover_uncertainty=" << c.options.scan_cover_uncertainty
              << " rebuild_policy=" << rebuild_policy << " compact_split_only=" << compact
              << " compact_allow_rebuild=" << compact_rebuild
              << " prefix_owned_leaves=" << c.options.layout.prefix_owned
              << " upper_backend=" << (c.options.layout.art_upper ? "art" : "page")
              << " structure_audit=" << c.structure_audit
              << " post_load_full_verifier=" << c.post_load_full_verifier
              << " query_exact_verifier=" << c.query_exact_verifier << " records=" << c.records
              << " queries=" << c.queries << " seed=" << c.seed << " threads=" << c.threads
              << " coroutines=" << c.coros << " sources=" << c.threads * c.coros
              << " cpu_start=" << c.cpu << " key_bytes=" << c.key_bytes
              << " value_bytes=" << c.value_bytes << " E=" << c.options.layout.extent_bytes
              << " base_capacity_bytes=" << c.options.layout.base_capacity_bytes
              << " max_extent_bytes="
              << (c.options.layout.base_capacity_bytes ? 65528 : c.options.layout.extent_bytes)
              << " G=" << c.options.layout.group_target_records
              << " D=" << c.options.layout.delta_capacity
              << " upper_page_bytes=" << c.options.layout.upper_page_bytes
              << " cache_content_bytes=" << c.options.cache_content_bytes
              << " upper_cache_content_bytes=" << c.options.upper_cache_content_bytes
              << " directory_cache_content_bytes=" << c.options.directory_cache_content_bytes
              << " diagnostic_branches=" << c.options.diagnostic_branches
              << " diagnostic_timing=" << c.options.diagnostic_timing
              << " diagnostic_sample_log2=" << c.options.diagnostic_sample_log2
              << " diagnostic_seed=" << c.options.diagnostic_seed
              << " upper_cache=" << c.options.cache_upper << " upper_admission_policy="
              << upper_admission_name(c.options.upper_admission_policy)
              << " dir_cache=" << c.options.cache_directory << " cache_state=" << c.cache_state
              << " delta_mode="
              << (c.options.delta_read_mode == DeltaReadMode::Exact ? "exact" : "reserved")
              << " arena_mib_per_source_per_mn=" << c.arena_mib
              << " local_buffer_mib_per_coro=2 worker_temp_mib=8 cq_size=256 "
                 "max_coros=256 ownership="
              << "fresh_only_no_attach"
              << "\n";
    std::cout << "trace_mode mode=" << c.trace_mode << " get_queries=" << c.get_queries
              << " scan_queries=" << c.scan_queries << " query_phases=" << c.query_phases
              << " scan_modes=" << c.scan_modes
              << " load_segment_records=" << c.load_segment_records << "\n";
    std::cout << "transport_config max_batch_wqes=8 "
                 "max_concurrent_coroutines_per_worker=4 "
                 "trailing_control_read_fenced=1 warmup_queries="
              << c.warmup << " port=" << c.port << " gid=" << c.gid << " mr_id=" << c.mr << "\n";
    if (common) {
      prepare_inputs(d);
    } else {
      for (uint64_t i = 0; i < c.records; ++i)
        d.rows.push_back({make_key(i * 2, c.key_bytes), make_value(i, c.value_bytes)});
      d.load_order.resize(c.records);
      std::iota(d.load_order.begin(), d.load_order.end(), 0);
      std::shuffle(d.load_order.begin(), d.load_order.end(), std::mt19937_64(c.seed));
      for (uint32_t q = 0; q < c.queries; ++q) {
        std::string k =
            q % 101 == 0
                ? std::string{}
                : make_key((q % 103 == 0 ? 2 * c.records + 1
                                         : 2 * (uint64_t(q) * 7919 % c.records) + (q % 7 == 0)),
                           c.key_bytes);
        auto it = std::lower_bound(d.rows.begin(), d.rows.end(), k,
                                   [](const Record &r, const std::string &x) { return r.key < x; });
        d.queries.push_back({k, size_t(it - d.rows.begin()), it != d.rows.end() && it->key == k});
      }
    }
    const uint32_t memory_nodes = 1 + std::count(c.hosts.begin(), c.hosts.end(), ',');
    index_bench::bltree::BlTreeRdmaCluster cluster(
        index_bench::tree_group::configured_rdma_device(c.gid), 1, c.gid, c.threads, c.coros,
        memory_nodes, c.hosts, c.port, c.mr, 8ULL << 20, 2, 256, 256);
    auto &mrs = cluster.rdma_context(0, 0)->remote_segments();
    require(mrs.size() == memory_nodes, "remote segment count does not match requested MNs");
    uint64_t slice = c.arena_mib << 20;
    const dmindex::replay::compact::SourcePartition partition(c.num_cn, c.cn_id, c.threads,
                                                              c.coros);
    std::vector<std::vector<ArenaRegion>> regions(partition.global_sources());
    const char *extra_mode = std::getenv("DMINDEX_ART_RA_LOAD_EXTRA_WRITE");
    constexpr uint64_t ScratchBytes = 64;
    if (extra_mode)
      require((std::string_view(extra_mode) == "0" || std::string_view(extra_mode) == "1") &&
                  c.options.art_ra && !c.art_ra_ds && memory_nodes == 1 && slice > ScratchBytes,
              "extra WRITE diagnostic requires the single-MN ART-RA DS-off case");
    std::vector<r_addr> extra_scratch(extra_mode ? regions.size() : 0);
    for (size_t m = 0; m < mrs.size(); ++m) {
      uint64_t begin = align_up(mrs[m].base + (8ULL << 20), c.options.layout.extent_bytes);
      require(begin >= mrs[m].base && begin - mrs[m].base <= mrs[m].len &&
                  slice * regions.size() <= mrs[m].len - (begin - mrs[m].base),
              "remote slice sum exceeds MR");
      std::cout << "mr_binding mn=" << m << " base=" << mrs[m].base << " length=" << mrs[m].len
                << " rkey=" << mrs[m].rkey << "\n";
      for (size_t s = 0; s < regions.size(); ++s) {
        const auto planned = dmindex::replay::compact::plan_arena_slice(
            mrs[m].base, mrs[m].len, 8ULL << 20, c.options.layout.extent_bytes, slice,
            partition.global_sources(), uint32_t(s));
        auto a = address(m, planned.begin);
        // Both diagnostic arms reserve the same tail line. Tree allocations
        // keep their original starting addresses in all source slices.
        if (extra_mode)
          extra_scratch[s] = a + (slice - ScratchBytes);
        regions[s].push_back({a, slice - (extra_mode ? ScratchBytes : 0)});
        std::cout << "source_slice source=" << s << " mn=" << m << " begin=" << a.p_addr
                  << " bytes=" << slice << " end=" << a.p_addr + slice << "\n";
      }
    }
    Index index(c.options, std::move(regions));
    d.index = &index;
    if (const auto *scope = std::getenv("DMINDEX_ART_RA_DPU_BASE_BODY_SCOPE")) {
      const std::string_view mode(scope);
      if (mode == "shared")
        d.shared_base_body_cache = std::make_unique<index_bench::tree_group::SharedBaseBodyCache>();
      else if (mode == "wide")
        d.wide_base_body_cache = std::make_unique<index_bench::tree_group::WideBaseBodyCache>();
    }
    for (uint32_t s = 0; s < c.threads * c.coros; ++s) {
      auto *context = cluster.rdma_context(s / c.coros, s % c.coros);
      if (std::getenv("DMINDEX_ART_RA_BIDELTA_POST_DIAG")) {
        for (unsigned mn = 0; mn < mrs.size(); ++mn) {
          const auto [connection, back, rkey] = context->raw_ctx()->get_conn(mn);
          const auto qp = connection->get_qp();
          ibv_qp_attr attr{};
          ibv_qp_init_attr init{};
          const auto mask = IBV_QP_STATE | IBV_QP_MAX_QP_RD_ATOMIC | IBV_QP_MAX_DEST_RD_ATOMIC |
                            IBV_QP_DEST_QPN | IBV_QP_PATH_MTU | IBV_QP_PORT | IBV_QP_TIMEOUT |
                            IBV_QP_RETRY_CNT;
          require(ibv_query_qp(qp, &attr, mask, &init) == 0 && attr.qp_state == IBV_QPS_RTS,
                  "Bi-Delta native QP pre-timing query");
          std::cout << "art_ra_bi_native_qp cn=" << c.cn_id << " src=" << s
                    << " thread=" << s / c.coros << " mn=" << mn << " qpn=" << qp->qp_num
                    << " peer_qpn=" << attr.dest_qp_num
                    << " max_rd_atomic=" << unsigned(attr.max_rd_atomic)
                    << " max_dest_rd_atomic=" << unsigned(attr.max_dest_rd_atomic)
                    << " path_mtu=" << unsigned(attr.path_mtu)
                    << " ib_port=" << unsigned(attr.port_num)
                    << " timeout=" << unsigned(attr.timeout)
                    << " retry=" << unsigned(attr.retry_cnt) << '\n';
        }
      }
      d.ios.push_back(std::make_unique<NativeIo>(context, &d.aborted));
      d.ios.back()->pipelined_requests = c.coros > 1;
      d.ios.back()->shared_base_body_cache = d.shared_base_body_cache.get();
      d.ios.back()->wide_base_body_cache = d.wide_base_body_cache.get();
      d.clients.push_back(std::make_unique<Client>(index, *d.ios.back(), partition.global_id(s)));
      if (extra_mode)
        d.load_extra_write_scratch.push_back(extra_scratch.at(partition.global_id(s)));
      d.ios.back()->dpu_source = s;
      d.ios.back()->dpu_local_sources = c.threads * c.coros;
      const char *dpu_scan_format = std::getenv("DMINDEX_ART_RA_DPU_FULL_SCAN");
      d.ios.back()->dpu_full_scan_enabled = dpu_scan_format != nullptr;
      d.ios.back()->dpu_scan_raw = std::getenv("DMINDEX_ART_RA_DPU_SCAN_RAW") != nullptr;
      d.ios.back()->dpu_scan_read = std::getenv("DMINDEX_ART_RA_DPU_SCAN_READ") != nullptr;
      d.ios.back()->dpu_hot_scan_mode =
          dpu_scan_format && !std::getenv("DMINDEX_ART_RA_DPU_BASE_WITH_DELTA") &&
          (std::string_view(dpu_scan_format) == "precompressed" ||
           std::string_view(dpu_scan_format) == "precompressed-online");
      if (const char *g = std::getenv("DMINDEX_ART_RA_DPU_GROUP_SIZE"))
        d.ios.back()->dpu_group_size = std::stoul(g);

      if (c.num_cn > 1 || c.query_phases == "e" || std::getenv("DMINDEX_COORD_SINGLE_CN_GATE"))
        d.words.push_back(std::make_unique<dmindex::runtime::compact::NativeWords>(
            *cluster.rdma_context(s / c.coros, s % c.coros)));
    }
    struct DpuShutdown {
      Driver &d;
      index_bench::bltree::BlTreeRdmaCluster &cluster;
      bool closed = false;
      void close() {
        if (closed)
          return;
        for (unsigned source = 0; source < d.ios.size(); ++source)
          if (d.ios[source]->dpu_delta_enabled)
            cluster.rdma_context(source / d.cfg.coros, source % d.cfg.coros)
                ->client()
                ->run(d.ios[source]->close_dpu_delta());
        closed = true;
      }
      ~DpuShutdown() {
        if (!closed)
          try {
            close();
          } catch (const std::exception &e) {
            std::cerr << "art_ra_dpu_shutdown_error " << e.what() << "\n";
          }
      }
    } dpu_shutdown{d, cluster};
    // Register every source before exchanging a group's descriptor table.
    for (auto &io : d.ios)
      if (io->dpu_delta_enabled)
        io->register_dpu_delta();
    for (auto &io : d.ios)
      if (io->dpu_delta_enabled)
        io->connect_dpu_delta();
    struct DpuReplyProgress {
      const bool enabled;
      explicit DpuReplyProgress(bool on) : enabled(on) {
        if (enabled)
          NativeIo::set_dpu_reply_progress(true);
      }
      ~DpuReplyProgress() {
        if (enabled)
          NativeIo::set_dpu_reply_progress(false);
      }
    } reply_progress{d.ios[0]->dpu_delta_reply_events};

    if (c.num_cn > 1 || c.query_phases == "e" || std::getenv("DMINDEX_COORD_SINGLE_CN_GATE")) {
      d.control.emplace(
          dmindex::runtime::compact::Control{c.run_epoch, partition.global_sources(), 300000});
      require(mrs[0].len >= dmindex::runtime::compact::Control::kOffset +
                                dmindex::runtime::compact::Control::kBytes,
              "MN0 control region outside MR");
      auto initialize = [&]() -> task<> {
        std::exception_ptr error;
        try {
          if (c.cn_id == 0) {
            co_await d.control->prepare(*d.words[0]);
            co_await index.initialize(*d.ios[0]);
            if (c.query_phases == "e" && !d.e_fixed_keys) {
              require(mrs[0].len >= EVisibility::bits + EVisibility::bitmap_bytes,
                      "E control outside MR");
              std::vector<uint8_t> zero(65536);
              for (uint64_t at = EVisibility::base;
                   at < EVisibility::bits + EVisibility::bitmap_bytes;) {
                const auto bytes = std::min<uint64_t>(
                    zero.size(), EVisibility::bits + EVisibility::bitmap_bytes - at);
                co_await d.ios[0]->write(address(0, mrs[0].base + at), zero.data(), bytes,
                                         Purpose::Upper);
                at += bytes;
              }
            }
            co_await d.control->publish_root(*d.words[0], addr_raw(index.root()));
          } else {
            const auto raw = co_await d.control->wait_root(*d.words[0]);
            r_addr root;
            std::memcpy(&root, &raw, sizeof(root));
            index.attach_existing_root(root); // validates range before any read
            co_await index.validate_attached_root(*d.ios[0]);
          }
        } catch (...) {
          error = std::current_exception();
        }
        if (error) {
          try {
            co_await d.control->failed(*d.words[0], c.cn_id, UINT32_MAX);
          } catch (...) {
          }
          std::rethrow_exception(error);
        }
      };
      cluster.rdma_context(0, 0)->client()->run(initialize());
      std::cout << "distributed_init cn_id=" << c.cn_id << " num_cn=" << c.num_cn
                << " epoch=" << c.run_epoch << " initializer=" << (c.cn_id == 0)
                << " global_sources=" << partition.global_sources() << "\n";
    } else {
      cluster.rdma_context(0, 0)->client()->run(index.initialize(*d.ios.front()));
    }
    std::cout << "upper_root mn=" << int(index.root().mem_id) << " address=" << index.root().p_addr
              << " cache_instances_per_cn=1\n";
    const char *load_rebuild_env = std::getenv("DMINDEX_LOAD_REBUILD_OPTIMIZED");
    const bool load_rebuild_optimized =
        load_rebuild_env && std::string_view(load_rebuild_env) == "1";
    if (load_rebuild_optimized) {
      require(common && range_node::enabled() && compact_native::enabled() &&
                  (compact_native::kind() == compact_native::Kind::Direct ||
                   compact_native::kind() == compact_native::Kind::ShortSep) &&
                  index.options.layout.group_target_records == 1,
              "optimized Load requires native Direct/ShortSep-G1");
      for (auto &client : d.clients)
        client->set_rebuild_optimized(true);
    }
    std::cout << "art_load_rebuild_policy cn=" << c.cn_id << " optimized=" << load_rebuild_optimized
              << " single_pass=0 checks=normal" << std::endl;
    const char *repair_env = std::getenv("DMINDEX_LOAD_CACHE_REPAIR");
    const bool load_cache_repair = repair_env && std::string_view(repair_env) == "1";
    if (load_cache_repair)
      for (auto &client : d.clients)
        client->set_load_cache_repair(true);
    std::cout << "load_cache_repair_policy cn=" << c.cn_id << " enabled=" << load_cache_repair
              << " stage=load max_ancestor_steps=3 MN_checks=normal" << std::endl;
    const char *owner_env = std::getenv("DMINDEX_LOAD_OWNER_PREFIX");
    const bool load_owner_prefix = owner_env && std::string_view(owner_env) == "1";
    if (load_owner_prefix)
      for (auto &client : d.clients)
        client->set_load_owner_prefix(true);
    std::cout << "load_owner_prefix_policy cn=" << c.cn_id << " enabled=" << load_owner_prefix
              << " stage=load owner_validation=MN_boundary_bytes" << std::endl;
    const bool load_write_context_cache =
        std::getenv("DMINDEX_LOAD_WRITE_CONTEXT_CACHE") &&
        std::string_view(std::getenv("DMINDEX_LOAD_WRITE_CONTEXT_CACHE")) == "1";
    if (load_write_context_cache)
      for (auto &client : d.clients)
        client->set_load_write_context_cache(true, c.num_cn * c.threads * c.coros);
    std::cout << "extent_layout_policy cn=" << c.cn_id << " mode="
              << (c.options.layout.cold_owner_hot    ? "cold-owner-hot-v1"
                  : c.options.layout.upper_range_hot ? "upper-range-hot-v1"
                                                     : "legacy")
              << " hot_control_bytes=" << (extent_hot_layout(c.options.layout) ? 8 : 64)
              << " DS_offset=" << extent_ds_offset(c.options.layout)
              << " DS_reserved_bytes=" << extent_ds_reserved_bytes(c.options.layout)
              << " cold_bytes=" << (extent_hot_layout(c.options.layout) ? 32 : 0)
              << " Owner_descriptor_bytes=" << (c.options.layout.cold_owner_hot ? 8 : 0)
              << " MN_Owner_bytes="
              << (c.options.layout.cold_owner_hot    ? "stored"
                  : c.options.layout.upper_range_hot ? "0"
                                                     : "legacy")
              << " range_authority="
              << (c.options.layout.cold_owner_hot ? "remote_low_high_Owner"
                                                  : "full_Upper_snapshot_or_publication")
              << " timed_queries_use_final_wire=1" << std::endl;
    std::cout << "load_write_context_policy cn=" << c.cn_id
              << " enabled=" << load_write_context_cache
              << " sources=" << c.num_cn * c.threads * c.coros
              << " max_record_guard=" << c.options.layout.delta_capacity
              << " only_Load=1 failed_FAA_invalidate_before_recovery=1" << std::endl;
    const bool load_put_batch = std::getenv("DMINDEX_LOAD_PUT_BATCH") &&
                                std::string_view(std::getenv("DMINDEX_LOAD_PUT_BATCH")) == "1";
    const bool load_parent_hint_fix =
        std::getenv("DMINDEX_LOAD_PARENT_HINT_FIX") &&
        std::string_view(std::getenv("DMINDEX_LOAD_PARENT_HINT_FIX")) == "1";
    const bool load_cache_node_reuse =
        std::getenv("DMINDEX_LOAD_CACHE_NODE_REUSE") &&
        std::string_view(std::getenv("DMINDEX_LOAD_CACHE_NODE_REUSE")) == "1";
    const bool load_cache_publish_reuse =
        std::getenv("DMINDEX_LOAD_CACHE_PUBLISH_REUSE") &&
        std::string_view(std::getenv("DMINDEX_LOAD_CACHE_PUBLISH_REUSE")) == "1";
    const bool load_cache_walk_batch =
        std::getenv("DMINDEX_LOAD_CACHE_WALK_BATCH") &&
        std::string_view(std::getenv("DMINDEX_LOAD_CACHE_WALK_BATCH")) == "1";
    const bool load_cache_sibling_warm =
        std::getenv("DMINDEX_LOAD_CACHE_SIBLING_WARM") &&
        std::string_view(std::getenv("DMINDEX_LOAD_CACHE_SIBLING_WARM")) == "1";
    const bool load_rebuild_control_reuse =
        std::getenv("DMINDEX_LOAD_REBUILD_CONTROL_REUSE") &&
        std::string_view(std::getenv("DMINDEX_LOAD_REBUILD_CONTROL_REUSE")) == "1";
    const bool load_cache_sibling_repair_only =
        std::getenv("DMINDEX_LOAD_CACHE_SIBLING_REPAIR_ONLY") &&
        std::string_view(std::getenv("DMINDEX_LOAD_CACHE_SIBLING_REPAIR_ONLY")) == "1";
    const bool load_rebuild_header_reuse =
        std::getenv("DMINDEX_LOAD_REBUILD_HEADER_REUSE") &&
        std::string_view(std::getenv("DMINDEX_LOAD_REBUILD_HEADER_REUSE")) == "1";
    require(!load_cache_sibling_repair_only || load_cache_sibling_warm,
            "sibling repair requires warm policy");
    require(!load_cache_sibling_warm ||
                (load_put_batch && load_cache_node_reuse && load_owner_prefix),
            "sibling warming requires cached Load Put");
    require(!load_cache_walk_batch || (load_put_batch && load_cache_node_reuse),
            "walk batching requires Load node cache reuse");
    require(!load_cache_publish_reuse || (load_put_batch && load_cache_repair),
            "publication reuse requires cached Load Put");
    require(!load_cache_node_reuse || load_cache_repair, "node reuse requires Load cache repair");
    require(!load_put_batch || load_owner_prefix, "Put batch requires Load Owner policy");
    require(!load_parent_hint_fix || load_cache_repair, "parent fix requires Load cache policy");
    std::cout << "load_access_policy cn=" << c.cn_id << " put_batch=" << load_put_batch
              << " parent_hint_fix=" << load_parent_hint_fix
              << " node_cache_reuse=" << load_cache_node_reuse
              << " publish_cache_reuse=" << load_cache_publish_reuse
              << " walk_batch=" << load_cache_walk_batch
              << " sibling_warm=" << load_cache_sibling_warm
              << " control_reuse=" << load_rebuild_control_reuse
              << " sibling_repair_only=" << load_cache_sibling_repair_only
              << " header_reuse=" << load_rebuild_header_reuse << " stage=load" << std::endl;
    const char *view_env = std::getenv("DMINDEX_LOAD_REBUILD_VIEWS");
    const bool load_rebuild_views = view_env && std::string_view(view_env) == "1";
    if (load_rebuild_views)
      for (auto &client : d.clients)
        client->set_load_rebuild_views(true);
    std::cout << "load_rebuild_views_policy cn=" << c.cn_id << " enabled=" << load_rebuild_views
              << " stage=load linear_POS_proof=1 record_CRC_fields_preserved=1" << std::endl;
    const char *flat_env = std::getenv("DMINDEX_LOAD_FLAT_TRIE");
    const bool load_flat_trie = flat_env && std::string_view(flat_env) == "1";
    if (load_flat_trie)
      for (auto &client : d.clients)
        client->set_load_flat_trie(true);
    std::cout << "load_flat_trie_policy cn=" << c.cn_id << " enabled=" << load_flat_trie
              << " stage=load format_changed=0" << std::endl;
    if (common)
      for (size_t i = 0; i < d.clients.size(); ++i) {
        auto seed = 0x9e3779b97f4a7c15ULL ^
                    ((uint64_t(c.cn_id) * d.clients.size() + i + 1) * 0xbf58476d1ce4e5b9ULL);
        d.clients[i]->stats.rebuild_phases.rng = seed ? seed : 1;
      }
    if (common && c.load_segment_records)
      for (uint64_t begin = 0; begin < c.records; begin += c.load_segment_records)
        phase(d, cluster, "load", ScanMode::Sequential, 0, c.load_segment_records, true, begin);
    else
      phase(d, cluster, "load", ScanMode::Sequential, 0, c.records, true);
    if (load_write_context_cache)
      for (auto &client : d.clients)
        client->set_load_write_context_cache(false);
    std::cout << "load_write_context_policy cn=" << c.cn_id
              << " enabled=0 stage=after_load only_Load=1" << std::endl;
    if (load_cache_repair)
      for (auto &client : d.clients)
        client->set_load_cache_repair(false);
    std::cout << "load_cache_repair_policy cn=" << c.cn_id << " enabled=0 stage=after_load"
              << std::endl;
    if (load_owner_prefix)
      for (auto &client : d.clients)
        client->set_load_owner_prefix(false);
    std::cout << "load_owner_prefix_policy cn=" << c.cn_id << " enabled=0 stage=after_load"
              << std::endl;
    std::cout
        << "load_access_policy cn=" << c.cn_id
        << " put_batch=0 parent_hint_fix=0 node_cache_reuse=0 publish_cache_reuse=0 walk_batch=0 "
           "sibling_warm=0 control_reuse=0 sibling_repair_only=0 header_reuse=0 stage=after_load"
        << std::endl;
    if (load_rebuild_views)
      for (auto &client : d.clients)
        client->set_load_rebuild_views(false);
    std::cout << "load_rebuild_views_policy cn=" << c.cn_id << " enabled=0 stage=after_load"
              << std::endl;
    if (load_flat_trie)
      for (auto &client : d.clients)
        client->set_load_flat_trie(false);
    std::cout << "load_flat_trie_policy cn=" << c.cn_id << " enabled=0 stage=after_load"
              << std::endl;
    if (c.art8_mixed_ops) {
      require(common && c.options.layout.art8_mode && c.art8_mixed_ops <= c.records,
              "mixed canary configuration");
      phase(d, cluster, "mixed_seed_verify", ScanMode::Sequential, 0, c.records, false);
      phase(d, cluster, "mixed_canary", ScanMode::CountPlanned, 10, c.art8_mixed_ops, false);
    }
    struct ProxyFinalReport {
      ~ProxyFinalReport() {
        auto s = cn_read_proxy::registry.snapshot();
        for (size_t i = 0; i < s.counters.size(); ++i) {
          auto c = s.counters[i];
          std::cout << "cn_read_proxy purpose=" << i << " inflight_hit=" << c.inflight_hit
                    << " completed_hit=" << c.completed_hit << " no_extent=" << c.no_extent
                    << " other_round=" << c.other_round << " other_purpose=" << c.other_purpose
                    << " coverage_miss=" << c.coverage_miss << " disjoint=" << c.disjoint
                    << " base_completed_overlap=" << c.base_completed_overlap
                    << " retention_bypass=" << c.retention_bypass
                    << " active_rounds=" << s.active_rounds << " peak_rounds=" << s.peak_rounds
                    << " round_joins=" << s.joins << " new_rounds=" << s.new_rounds
                    << " frozen_closed=" << s.frozen_closed
                    << " header_freezes=" << s.header_freezes
                    << " frozen_members=" << s.frozen_members
                    << " max_frozen_members=" << s.max_frozen_members << " requests=" << c.requests
                    << " leaders=" << c.leaders << " followers=" << c.followers
                    << " bypass=" << c.bypass << " saved_bytes=" << c.saved_bytes
                    << " waiters=" << c.waiters << " wakes=" << c.wakes << " failed=" << c.failed
                    << " live_bytes=" << s.live_bytes << " peak_bytes=" << s.peak_bytes
                    << " pending=" << s.pending << "\n";
        }
      }
    } proxy_final_report;
    if (const char *stats = std::getenv("DMINDEX_UPPER_STRUCTURE_STATS");
        stats && std::string_view(stats) == "1") {
      require(range_node::enabled(), "Upper stats requires range Upper");
      phase(d, cluster, "upper_structure", ScanMode::Sequential, 0, 1, false);
    }
    const auto audit_upper = [&](const char *phase, size_t window) {
      const auto upper = index.ra_cache->audit_upper_quiescent();
      if (std::string_view(phase) == "load") {
        uint64_t objects = 0, bytes = 0, root_cells = 0;
        for (const auto &arena : index.arenas)
          for (const auto &allocation : arena->manifest())
            if (allocation.kind == index_bench::tree_group::AllocationKind::UpperPage) {
              if (allocation.bytes == 8)
                ++root_cells;
              else {
                ++objects;
                bytes += allocation.bytes;
              }
            }
        std::cout << "art_ra_upper_allocations cn=" << c.cn_id << " objects=" << objects
                  << " bytes=" << bytes << " root_cells=" << root_cells << " timed=0\n";
      }
      const auto m = index.ra_cache->audit_meta_fields_quiescent();
      std::cout << "art_ra_meta_fields cn=" << c.cn_id << " phase=" << phase << " window=" << window
                << " objects=" << m.objects << " full_objects=" << m.full_objects
                << " geometry_objects=" << m.geometry_objects << " charge=" << m.charge
                << " object_header=" << m.object_header
                << " tag_and_reference=" << m.tag_and_reference << " locator=" << m.locator
                << " bitmap=" << m.bitmap << " anchors=" << m.anchors << " ds=" << m.ds
                << " calibration=" << m.calibration << " obsolete_proof=" << m.obsolete_proof
                << " padding=" << m.padding << " timed=0\n";
      require(upper.resident_charge == index.ra_cache->upper_charge(),
              "ART-RA Upper resident charge disagreement");
      std::cout << "art_ra_upper_memory cn=" << c.cn_id << " phase=" << phase
                << " window=" << window << " objects=" << upper.objects
                << " child_slots=" << upper.child_slots << " prefix_bytes=" << upper.prefix_bytes
                << " resident_charge=" << upper.resident_charge
                << " table_bytes=" << upper.table_bytes << "\n";
    };
    if (c.query_phases == "e") {
      require(common && c.options.art_ra && d.control && d.get_input &&
                  (c.value_bytes == 8 || d.dataintegrity_value) &&
                  c.options.route_cache_mode == RouteCacheMode::PrefixSlotArray,
              "E requires configured writable ART-RA with a supported Value mode");
      audit_upper("load", 0);
      phase(d, cluster, "verify_all", ScanMode::Sequential, 0, c.records, false);
      index.clear_cache_after_join();
      if (const auto *prefix = std::getenv("DMINDEX_ART_RA_DS_PREFIX_CACHE")) {
        const bool enabled = std::string_view(prefix) == "1";
        require((enabled && c.art_ra_ds) || std::string_view(prefix) == "0",
                "E DS prefix cache policy");
        index.ra_cache->configure_ds_prefix_cache(enabled);
        std::cout << "art_ra_ds_prefix_cache enabled=" << enabled
                  << " budgeted=1 query_only=1 no_incremental_refresh=" << !index.ra_cache->d2()
                  << "\n";
      }
      audit_upper("e-run-start", 0);
      d.e_inserts.resize(d.clients.size());
      d.e_gets.resize(d.clients.size());
      d.e_updates.resize(d.clients.size());
      d.e_scans.resize(d.clients.size());
      d.e_scan_segments.resize(d.clients.size());
      if (d.observe_cq_resumes) {
        d.scan_read_shapes.resize(d.clients.size());
        for (auto &samples : d.scan_read_shapes)
          samples.reserve(c.get_queries / (d.clients.size() * c.num_cn * 4096) + 4);
      }
      d.e_coordination.resize(d.clients.size());
      if (c.records + c.get_queries <= 65536) {
        const auto possible_inserts = d.e_fixed_keys ? d.e_trace_insert_count : c.get_queries;
        for (uint64_t id = 0; id < c.records + possible_inserts; ++id)
          d.e_oracle.emplace_back(tt::key27(id), id);
        std::sort(d.e_oracle.begin(), d.e_oracle.end());
        for (size_t i = 1; i < d.e_oracle.size(); ++i)
          require(d.e_oracle[i - 1].first != d.e_oracle[i].first, "E gate hash collision");
      }
      if (std::getenv("DMINDEX_ART_RA_DPU_BASE_VIEW"))
        prepare_scan_reply_cache(d, cluster);
      const auto *base_audit_path = std::getenv("DMINDEX_ART_RA_BASE_ACCESS_AUDIT");
      if (base_audit_path) {
        require(c.get_queries <= UINT32_MAX && d.e_fixed_keys && d.dpu_base_learning &&
                    d.ios[0]->dpu_mn_count == 1 && c.coros == 1,
                "Base access audit requires fixed-key E and single-MN hot Base");
        for (size_t i = 0; i < d.ios.size(); ++i) {
          auto &audit = d.dpu_base_learning->sources[i].audit;
          audit.visits.reserve(c.get_queries / (c.num_cn * d.ios.size()) * 6 / 5);
          d.ios[i]->base_access_audit = &audit;
        }
      }
      const auto *delta_audit_path = std::getenv("DMINDEX_ART_RA_DPU_ORDERED_AUDIT_FILE");
      std::vector<index_bench::tree_group::OrderedDeltaDemandAudit> delta_demand;
      if (delta_audit_path) {
        require(d.e_fixed_keys && c.get_queries <= UINT32_MAX && c.coros == 1 &&
                    std::getenv("DMINDEX_ART_RA_DPU_ORDERED_AUDIT"),
                "Ordered Delta demand audit geometry");
        delta_demand.resize(d.ios.size());
        for (size_t i = 0; i < d.ios.size(); ++i)
          d.ios[i]->ordered_delta_demand = &delta_demand[i];
      }
      phase(d, cluster, "ycsbe", ScanMode::Sequential, 0, c.get_queries, true);
      if (std::getenv("DMINDEX_ART_RA_DPU_BASE_COW_FRAME_AUDIT")) {
        for (size_t source = 0; source < d.ios.size(); ++source) {
          const auto &a = d.ios[source]->base_cow_frames;
          std::cout << "art_ra_base_cow_frames cn=" << d.cfg.cn_id << " source=" << source
                    << " resident=" << a.resident << " sampled=" << a.sampled
                    << " frames=" << a.frames << " raw_B=" << a.raw_bytes
                    << " wire_B=" << a.wire_bytes << " stable_frames=" << a.stable_frames
                    << " stable_wire_B=" << a.stable_wire_bytes
                    << " aligned_frames=" << a.aligned_frames
                    << " aligned_wire_B=" << a.aligned_wire_bytes << '\n';
        }
      }
      if (delta_audit_path) {
        std::ofstream file(delta_audit_path, std::ios::binary);
        file.write("ARDDAUD1", 8);
        const uint64_t sources = delta_demand.size();
        file.write(reinterpret_cast<const char *>(&sources), sizeof(sources));
        for (size_t i = 0; i < delta_demand.size(); ++i) {
          d.ios[i]->ordered_delta_demand = nullptr;
          const auto &visits = delta_demand[i].visits;
          const uint64_t count = visits.size();
          file.write(reinterpret_cast<const char *>(&count), sizeof(count));
          if (count)
            file.write(reinterpret_cast<const char *>(visits.data()),
                       count * sizeof(visits.front()));
        }
        file.close();
        require(bool(file), "Ordered Delta demand audit write");
      }
      if (std::getenv("DMINDEX_ART_RA_DPU_ORDERED_AUDIT")) {
        using Audit = index_bench::tree_group::OrderedDeltaAudit;
        constexpr std::array names{"ineligible", "missing",   "invalid_copy", "unverified",
                                   "extra_read", "no_saving", "adopted"};
        static_assert(names.size() == Audit::Count);
        for (size_t source = 0; source < d.ios.size(); ++source) {
          const auto &audit = d.ios[source]->stats.ordered_delta_audit;
          for (unsigned i = 0; i < names.size(); ++i) {
            const auto &e = audit.outcomes[i];
            std::cout << "art_ra_ordered_e_audit cn=" << c.cn_id << " source=" << source
                      << " reason=" << names[i] << " visits=" << audit.visits
                      << " samples=" << e.samples << " known=" << e.known
                      << " planned_B=" << e.planned_bytes
                      << " remaining_mn_B=" << e.remaining_mn_bytes
                      << " ideal_saved_B=" << e.ideal_saved_bytes
                      << " prefix_saved_B=" << e.prefix_saved_bytes << " grown=" << e.grown
                      << " growth_B=" << e.growth_bytes << " tail_B=" << e.tail_bytes << '\n';
          }
        }
      }
      for (auto &io : d.ios)
        io->base_access_audit = nullptr;
      audit_upper("e-run-end", 0);
      auto capture_final = [&]() -> task<> {
        const auto reserved = co_await d.words[0]->load(EVisibility::next);
        const auto acknowledged = co_await d.words[0]->load(EVisibility::prefix);
        require(reserved == acknowledged && acknowledged <= EVisibility::capacity,
                "E final acknowledged prefix mismatch");
        d.e_final_records = c.records + acknowledged;
      };
      if (d.e_fixed_keys)
        d.e_final_records = c.records + d.e_trace_insert_count;
      else
        cluster.rdma_context(0, 0)->client()->run(capture_final());
      phase(d, cluster, "e_verify_final", ScanMode::Sequential, 0, d.e_final_records, false);
      audit_dpu_base_survival(d, cluster);
      if (base_audit_path)
        write_base_access_audit(d, cluster, base_audit_path);
      EVisibility::Counters coordination;
      for (const auto &source : d.e_coordination) {
        coordination.prefix_reads += source.prefix_reads;
        coordination.reserve_reads += source.reserve_reads;
        coordination.reserve_cas += source.reserve_cas;
        coordination.ack_reads += source.ack_reads;
        coordination.ack_cas += source.ack_cas;
      }
      std::cout << "art_ra_e_coordination cn=" << c.cn_id << " fixed_keys=" << d.e_fixed_keys
                << " prefix_reads=" << coordination.prefix_reads
                << " reserve_reads=" << coordination.reserve_reads
                << " reserve_cas=" << coordination.reserve_cas
                << " ack_reads=" << coordination.ack_reads << " ack_cas=" << coordination.ack_cas
                << '\n';
      std::cout << "art_ycsbe_complete status=PASS cn=" << c.cn_id
                << " scans=" << std::accumulate(d.e_scans.begin(), d.e_scans.end(), uint64_t{0})
                << " inserts="
                << std::accumulate(d.e_inserts.begin(), d.e_inserts.end(), uint64_t{0})
                << " gets=" << std::accumulate(d.e_gets.begin(), d.e_gets.end(), uint64_t{0})
                << " updates="
                << std::accumulate(d.e_updates.begin(), d.e_updates.end(), uint64_t{0})
                << " final_records=" << d.e_final_records << " scan_oracle=" << !d.e_oracle.empty()
                << std::endl;
      return 0;
    }
    verify_updates(d, cluster, index);
    return 0;
  } catch (const std::exception &e) {
    std::cerr << "tree_extent_failure " << e.what() << "\n";
    return 1;
  }
}
