#include "dmindex/replay/backends/mart/official_e_replay.h"
#include "dmindex/benchmark/scan_window_plan.h"
#include "dmindex/benchmark/phase_gate.h"
#include "chime/trace_driver.h"
#include "chime/chime_rdma_replay.h"

#include "aiordma_common.h"
#include "dmindex/runtime/backends/mart/memory_server.h"
#include "dmindex/runtime/backends/mart/rdma_cluster.h"
#include "util.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <ctime>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <syncstream>
#include <thread>
#include <utility>
#include <vector>

namespace {

struct Args {
  dmindex::replay::official_e::Spec official_e;
  bool mem_node = false;
  bool serve_forever = false;
  bool preload_trace = false;
  bool independent_query_verify = false;
  uint64_t exact_scan_global_records = 0;
  std::string scan_window_endpoints;
  mart_rdma::RdmaClusterConfig cluster;
  std::filesystem::path trace_root;
  std::filesystem::path load_trace_root;
  std::filesystem::path run_trace_root;
  std::vector<std::filesystem::path> additional_run_trace_roots;
  ycsb_trace::KeyMode key_mode = ycsb_trace::KeyMode::LogicalU64;
  uint32_t fixed_key_size = 0;
  uint32_t fixed_value_len = 0;
  uint32_t zeropadding = 8;
  std::string key_prefix = "user";
  uint64_t expected_key_bytes = 0;
  uint64_t max_ops = 0;
  uint64_t load_max_ops = 0;
  uint64_t run_max_ops = 0;
  uint64_t max_retry = 100;
  uint64_t max_lock_retry = 1000000;
  uint64_t lock_retry_yield_us = 4;
  uint64_t local_key_lock_slots = 64ULL * 1024ULL;
  uint64_t tree_cache_capacity = 1024;
  uint64_t idx_cache_capacity = 0;
  uint64_t cache_budget_mb = 0;
  uint64_t direct_leaf_slot_cache_mb = 0;
  uint64_t common_slot_snapshot_cache_mb = 0;
  uint64_t idx_cache_percent = 30;
  bool clear_local_caches_before_run = false;
  bool tree_cache_level1_only = false;
  bool tree_cache_leaf_parent_refresh = false;
  uint64_t value_seed = 0;
  uint64_t progress_interval = 0;
  uint64_t slow_op_ms = 0;
  uint64_t inflight_op_ms = 0;
  bool inflight_rdma_stages = true;
  int cpu_start = 0;
  int cpu_stride = 1;
  bool threads_explicit = false;
  bool coros_explicit = false;
  bool debug_put_stages = false;
  bool use_masked_lock_cas = false;
  bool lock_use_back_conn = false;
  bool cache_latency_stats = false;
  bool allow_inline_payload = true;
  bool structure_stats = false;
  bool page_allocation_ledger_postmortem = false;
  bool leaf_hash_filter = true;
  bool load_idx_cache_maintenance = false;
  uint64_t min_total_verified_inserts = 0;
  uint64_t min_total_verified_updates = 0;
  uint64_t min_total_range_scans = 0;
  uint64_t min_total_root_reads = 0;
  uint64_t min_total_record_header_reads = 0;
  uint64_t min_total_leaf_segment_reads = 0;
  uint64_t min_total_record_batches = 0;
  uint64_t min_total_tree_cache_fills = 0;
  uint64_t min_total_idx_cache_fills = 0;
  uint64_t min_total_tree_cache_invalidations = 0;
  uint64_t min_total_idx_cache_invalidations = 0;
  uint64_t min_total_range_fallbacks = 0;
  std::filesystem::path stats_file;
  bool verify_inserts = false;
  bool verify_updates = false;
  bool check_reads = false;
  bool check_scans = false;
  bool check_range_scans = false;
  bool initialize_root = true;
  uint64_t run_epoch = 0;
  uint64_t coordination_timeout_seconds = 300;
  chime_index::ChimePhaseBarrierMode phase_barrier_mode =
      chime_index::ChimePhaseBarrierMode::CoroutineTicket;
  bool make_replay_smoke_trace = false;
  bool loopback_replay_smoke = false;
  bool summarize_stats = false;
  uint64_t loopback_memory_nodes = 1;
  uint64_t replay_smoke_load_keys_per_stream = 96;
  uint64_t replay_smoke_run_ops_per_stream = 24;
  std::string replay_smoke_run_mode = "mixed";
  bool replay_smoke_varlen_values = false;
  std::filesystem::path replay_smoke_trace_root;
  std::vector<std::filesystem::path> stats_inputs;
};

volatile std::sig_atomic_t g_stop_memory_server = 0;

constexpr size_t kChimePostmortemMaxClients = 256;
std::array<chime_index::ChimeRdmaClient *, kChimePostmortemMaxClients>
    g_chime_postmortem_clients{};
uint64_t g_chime_postmortem_client_count = 0;
struct ChimePostmortemPageMatch {
  bool valid = false;
  chime_index::ChimeRemotePageAddressClass address_class =
      chime_index::ChimeRemotePageAddressClass::NotPage;
  chime_index::ChimeRemotePageInterval interval;
};
ChimePostmortemPageMatch g_chime_postmortem_page_match;

extern "C" __attribute__((noinline, used)) uint64_t
dmindex_chime_postmortem_classify(uint8_t mem_id, uint64_t p_addr) {
  g_chime_postmortem_page_match = {};
  const r_addr target(mem_id, p_addr);
  for (uint64_t i = 0; i < g_chime_postmortem_client_count; ++i) {
    chime_index::ChimeRdmaClient *client = g_chime_postmortem_clients[i];
    if (client == nullptr) {
      continue;
    }
    const chime_index::ChimeRemotePageAddressMatch match =
        client->classify_page_address(target);
    if (match.address_class ==
            chime_index::ChimeRemotePageAddressClass::NotPage ||
        match.interval == nullptr) {
      continue;
    }
    g_chime_postmortem_page_match =
        ChimePostmortemPageMatch{true, match.address_class, *match.interval};
    return static_cast<uint64_t>(match.address_class);
  }
  return static_cast<uint64_t>(
      chime_index::ChimeRemotePageAddressClass::NotPage);
}

void request_memory_server_stop(int) { g_stop_memory_server = 1; }

void require_high_concurrency_uuars(const Args &args) {
  constexpr uint64_t kHighConcurrencySources = 64;
  constexpr uint64_t kRequiredTotalUuars = 100;
  if (!args.use_masked_lock_cas ||
      args.cluster.source_count() < kHighConcurrencySources) {
    return;
  }

  const char *raw = std::getenv("MLX5_TOTAL_UUARS");
  char *end = nullptr;
  const uint64_t configured =
      raw == nullptr ? 0 : std::strtoull(raw, &end, 10);
  if (raw == nullptr || raw[0] == '\0' || end == nullptr || *end != '\0' ||
      configured < kRequiredTotalUuars) {
    throw std::invalid_argument(
        "high-concurrency CHIME masked-CAS requires "
        "MLX5_TOTAL_UUARS>=100; start the client with "
        "`env MLX5_TOTAL_UUARS=100 ...`");
  }
}

struct ReplayPhase {
  bool official_e_run = false;
  bool prepare_query = false, query_verification = false;
  uint64_t exact_scan_records = 0;
  bool scan_window = false;
  uint64_t global_begin = 0, global_end = 0;
  std::string label;
  std::filesystem::path trace_root;
  uint64_t max_ops = 0;
  bool verify_inserts = false;
  bool verify_updates = false;
  bool check_reads = false;
  bool check_scans = false;
  bool check_range_scans = false;
  bool idx_cache_maintenance = true;
};

std::vector<std::string> split_hosts(const std::string &hosts) {
  std::vector<std::string> result;
  std::stringstream stream(hosts);
  std::string item;
  while (std::getline(stream, item, ',')) {
    if (!item.empty()) {
      result.push_back(item);
    }
  }
  return result;
}

std::vector<std::filesystem::path> split_paths(const std::string &paths) {
  std::vector<std::filesystem::path> result;
  std::stringstream stream(paths);
  std::string item;
  while (std::getline(stream, item, ',')) {
    if (!item.empty()) {
      result.emplace_back(item);
    }
  }
  return result;
}

void usage(const char *program) {
  std::cerr
      << "Usage:\n"
      << "  " << program << " --mem-node [--mem-size-gb N] [--gid-idx N]\n"
      << "       [--server-port P] [--serve-forever]\n"
      << "  " << program
      << " --servers ip[,ip] --trace-root PATH [--threads N] [--coros N]\n"
      << "       [--buf-mb N]\n"
      << "       [--max-ops N] [--max-lock-retry N]"
         " [--lock-retry-yield-us N]\n"
      << "       [--local-key-lock-slots N]\n"
      << "         whole-put exact-key write grouping; 0 disables it\n"
      << "       [--max-coro N] [--cq-size N]\n"
      << "       [--key-mode "
         "logical_u64|logical_u64_be|logical_u64_be_tail|binary_u64_le|"
         "ycsb_string|key_dictionary]\n"
      << "       [--key-size N] (fixed binary modes accept N >= 8)\n"
      << "       [--value-size N] (0 uses value_len stored in the trace)\n"
      << "       [--zeropadding N] [--key-prefix STR]"
         " [--expected-key-bytes N]\n"
      << "       [--server-ports p[,p]] [--progress-interval N]\n"
      << "         progress interval is per-stream operations, not seconds;"
         " 0 disables it\n"
      << "       [--cpu-start N] [--cpu-stride N]\n"
      << "       [--stats-file PATH] [--tree-cache-capacity N]\n"
      << "       [--idx-cache-capacity N] [--cache-budget-mb N]\n"
      << "       [--idx-cache-percent N] [--tree-cache-level1-only]\n"
      << "       [--direct-leaf-slot-cache-mb N]\n"
      << "       [--common-slot-snapshot-cache-mb N]\n"
      << "       [--tree-cache-leaf-parent-refresh]\n"
      << "       [--clear-local-caches-before-run]\n"
      << "  " << program
      << " --servers ip[,ip] --load-trace-root PATH --run-trace-root PATH\n"
      << "       [--load-max-ops N] [--run-max-ops N]\n"
      << "       [--buf-mb N]\n"
      << "       [--verify-inserts] [--verify-updates]\n"
      << "       [--check-reads] [--check-scans] [--check-range-scans]\n"
      << "       [--max-lock-retry N] [--lock-retry-yield-us N]"
         " [--max-coro N] [--cq-size N]\n"
      << "       [--debug-put-stages] [--lock-cas masked|verbs]"
         " (default verbs)\n"
      << "       [--cache-latency-stats]\n"
      << "       [--page-allocation-ledger-postmortem]\n"
      << "       [--run-epoch N]\n"
      << "       [--coord-timeout-seconds N] (default 300)\n"
      << "       [--phase-barrier cn|per-coro-smart]"
         " (default per-coro-smart)\n"
      << "       [--load-idx-cache-maintenance]\n"
      << "       [--lock-back-conn]\n"
      << "       [--slow-op-ms N]\n"
      << "       [--inflight-op-ms N] [--inflight-operation-only]\n"
      << "       [--cpu-start N] [--cpu-stride N]\n"
      << "       [--stats-file PATH] [--tree-cache-capacity N]\n"
      << "       [--idx-cache-capacity N] [--cache-budget-mb N]\n"
      << "       [--idx-cache-percent N] [--tree-cache-level1-only]\n"
      << "       [--direct-leaf-slot-cache-mb N]\n"
      << "       [--common-slot-snapshot-cache-mb N]\n"
      << "       [--tree-cache-leaf-parent-refresh]\n"
      << "       [--clear-local-caches-before-run]\n";
  std::cerr << "  " << program
            << " --summarize-stats file[,file]\n"
            << "       [--min-total-verified-inserts N]\n"
            << "       [--min-total-verified-updates N]\n"
            << "       [--min-total-range-scans N]\n"
            << "       [--min-total-root-reads N]\n"
            << "       [--min-total-record-header-reads N]\n"
            << "       [--min-total-leaf-segment-reads N]\n"
            << "       [--min-total-record-batches N]\n"
            << "       [--min-total-tree-cache-fills N]\n"
            << "       [--min-total-idx-cache-fills N]\n"
            << "       [--min-total-tree-cache-invalidations N]\n"
            << "       [--min-total-idx-cache-invalidations N]\n"
            << "       [--min-total-range-fallbacks N]\n"
      << "  " << program
      << " --make-replay-smoke-trace PATH [--threads N] [--coros N]\n"
      << "       [--num-comp N] [--replay-smoke-varlen-values]\n"
      << "       [--replay-smoke-run-mode mixed|read]\n"
      << "  " << program
            << " --loopback-replay-smoke PATH [--threads N] [--coros N]\n"
            << "       [--device DEV] [--gid-idx N] [--server-port P]\n"
            << "       [--loopback-memory-nodes N] [--max-lock-retry N]\n"
            << "       [--cpu-start N] [--cpu-stride N]\n";
}

uint64_t parse_u64(const char *value) {
  char *end = nullptr;
  const uint64_t parsed = std::strtoull(value, &end, 10);
  if (end == value || *end != '\0') {
    throw std::invalid_argument(std::string("invalid integer: ") + value);
  }
  return parsed;
}

int parse_i64_as_int(const char *value) {
  char *end = nullptr;
  const long long parsed = std::strtoll(value, &end, 10);
  if (end == value || *end != '\0') {
    throw std::invalid_argument(std::string("invalid integer: ") + value);
  }
  if (parsed < std::numeric_limits<int>::min() ||
      parsed > std::numeric_limits<int>::max()) {
    throw std::invalid_argument(std::string("integer out of range: ") + value);
  }
  return static_cast<int>(parsed);
}

std::vector<int> parse_ports(const std::string &ports) {
  std::vector<int> result;
  std::stringstream stream(ports);
  std::string item;
  while (std::getline(stream, item, ',')) {
    if (item.empty()) {
      continue;
    }
    const uint64_t port = parse_u64(item.c_str());
    if (port == 0 || port > 65535) {
      throw std::invalid_argument("port must be in 1..65535");
    }
    result.push_back(static_cast<int>(port));
  }
  return result;
}

Args parse_args(int argc, char **argv) {
  Args args;
  for (int i = 1; i < argc; ++i) {
    const std::string opt = argv[i];
    auto require_value = [&](const char *name) -> const char * {
      if (i + 1 >= argc) {
        throw std::invalid_argument(std::string("missing value for ") + name);
      }
      return argv[++i];
    };

    if (opt == "--help" || opt == "-h") {
      usage(argv[0]);
      std::exit(0);
    } else if (opt == "--mem-node") {
      args.mem_node = true;
    } else if (opt == "--serve-forever") {
      args.serve_forever = true;
    } else if (opt == "--servers") {
      args.cluster.memory_hosts = split_hosts(require_value("--servers"));
    } else if (opt == "--server-port") {
      args.cluster.server_port =
          static_cast<int>(parse_u64(require_value("--server-port")));
    } else if (opt == "--server-ports") {
      args.cluster.memory_ports = parse_ports(require_value("--server-ports"));
    } else if (opt == "--trace-root") {
      args.trace_root = require_value("--trace-root");
    } else if (opt == "--load-trace-root") {
      args.load_trace_root = require_value("--load-trace-root");
    } else if (opt == "--scan-window-endpoints") {
      args.scan_window_endpoints = require_value("--scan-window-endpoints");
    } else if (opt == "--exact-scan-global-records") {
      args.exact_scan_global_records = parse_u64(require_value("--exact-scan-global-records"));
    } else if (opt == "--independent-query-verify") {
      args.independent_query_verify=true;
    } else if (opt == "--preload-trace") {
      args.preload_trace = true;
    } else if (opt == "--additional-run-trace-root") {
      args.additional_run_trace_roots.emplace_back(require_value("--additional-run-trace-root"));
    } else if (opt == "--run-trace-root") {
      args.run_trace_root = require_value("--run-trace-root");
    } else if (opt == "--threads") {
      args.cluster.threads = parse_u64(require_value("--threads"));
      args.threads_explicit = true;
    } else if (opt == "--coros") {
      args.cluster.coros_per_thread = parse_u64(require_value("--coros"));
      args.coros_explicit = true;
    } else if (opt == "--num-comp") {
      args.cluster.num_compute = parse_u64(require_value("--num-comp"));
    } else if (opt == "--machine-id") {
      args.cluster.machine_id = parse_u64(require_value("--machine-id"));
    } else if (opt == "--buf-mb") {
      args.cluster.buffer_mb_per_coro = parse_u64(require_value("--buf-mb"));
    } else if (opt == "--gid-idx") {
      args.cluster.gid_idx = parse_u64(require_value("--gid-idx"));
    } else if (opt == "--max-coro") {
      args.cluster.max_coro = parse_u64(require_value("--max-coro"));
    } else if (opt == "--cq-size") {
      args.cluster.cq_size = parse_u64(require_value("--cq-size"));
    } else if (opt == "--mem-size-gb") {
      args.cluster.memory_gb = parse_u64(require_value("--mem-size-gb"));
    } else if (opt == "--mr-id") {
      args.cluster.remote_mr_id =
          static_cast<uint32_t>(parse_u64(require_value("--mr-id")));
    } else if (opt == "--device") {
      args.cluster.client_device = require_value("--device");
    } else if (opt == "--max-ops") {
      args.max_ops = parse_u64(require_value("--max-ops"));
    } else if (opt == "--load-max-ops") {
      args.load_max_ops = parse_u64(require_value("--load-max-ops"));
    } else if (opt == "--run-max-ops") {
      args.run_max_ops = parse_u64(require_value("--run-max-ops"));
    } else if (opt == "--max-retry") {
      args.max_retry = parse_u64(require_value("--max-retry"));
    } else if (opt == "--max-lock-retry") {
      args.max_lock_retry = parse_u64(require_value("--max-lock-retry"));
    } else if (opt == "--lock-retry-yield-us") {
      args.lock_retry_yield_us =
          parse_u64(require_value("--lock-retry-yield-us"));
    } else if (opt == "--local-key-lock-slots") {
      args.local_key_lock_slots =
          parse_u64(require_value("--local-key-lock-slots"));
    } else if (opt == "--debug-put-stages") {
      args.debug_put_stages = true;
    } else if (opt == "--no-inline-payload") {
      args.allow_inline_payload = false;
    } else if (opt == "--cache-latency-stats") {
      args.cache_latency_stats = true;
    } else if (opt == "--run-epoch") {
      args.run_epoch = parse_u64(require_value("--run-epoch"));
    } else if (opt == "--coord-timeout-seconds") {
      args.coordination_timeout_seconds =
          parse_u64(require_value("--coord-timeout-seconds"));
    } else if (opt == "--phase-barrier") {
      const std::string mode = require_value("--phase-barrier");
      if (mode == "cn") {
        args.phase_barrier_mode =
            chime_index::ChimePhaseBarrierMode::ComputeNodeEpochFaa;
      } else if (mode == "per-coro-smart") {
        args.phase_barrier_mode =
            chime_index::ChimePhaseBarrierMode::CoroutineTicket;
      } else {
        throw std::runtime_error(
            "--phase-barrier must be cn or per-coro-smart");
      }
    } else if (opt == "--structure-stats") {
      args.structure_stats = true;
    } else if (opt == "--page-allocation-ledger-postmortem") {
      args.page_allocation_ledger_postmortem = true;
    } else if (opt == "--leaf-hash-filter") {
      args.leaf_hash_filter = true;
    } else if (opt == "--no-leaf-hash-filter") {
      args.leaf_hash_filter = false;
    } else if (opt == "--load-idx-cache-maintenance") {
      args.load_idx_cache_maintenance = true;
    } else if (opt == "--load-no-idx-cache-maintenance") {
      // Backward-compatible spelling for older experiment scripts. Load
      // maintenance is disabled by default.
      args.load_idx_cache_maintenance = false;
    } else if (opt == "--lock-cas") {
      const std::string mode = require_value("--lock-cas");
      if (mode == "masked") {
        args.use_masked_lock_cas = true;
      } else if (mode == "verbs") {
        args.use_masked_lock_cas = false;
      } else {
        throw std::runtime_error("--lock-cas must be masked or verbs");
      }
    } else if (opt == "--lock-back-conn") {
      args.lock_use_back_conn = true;
      args.cluster.use_back_conn = true;
    } else if (opt == "--tree-cache-capacity") {
      args.tree_cache_capacity =
          parse_u64(require_value("--tree-cache-capacity"));
    } else if (opt == "--tree-cache-level1-only") {
      args.tree_cache_level1_only = true;
    } else if (opt == "--tree-cache-leaf-parent-refresh") {
      args.tree_cache_leaf_parent_refresh = true;
    } else if (opt == "--idx-cache-capacity") {
      args.idx_cache_capacity =
          parse_u64(require_value("--idx-cache-capacity"));
    } else if (opt == "--cache-budget-mb") {
      args.cache_budget_mb = parse_u64(require_value("--cache-budget-mb"));
    } else if (opt == "--direct-leaf-slot-cache-mb") {
      args.direct_leaf_slot_cache_mb =
          parse_u64(require_value("--direct-leaf-slot-cache-mb"));
    } else if (opt == "--common-slot-snapshot-cache-mb") {
      args.common_slot_snapshot_cache_mb =
          parse_u64(require_value("--common-slot-snapshot-cache-mb"));
    } else if (opt == "--idx-cache-percent") {
      args.idx_cache_percent =
          parse_u64(require_value("--idx-cache-percent"));
      if (args.idx_cache_percent > 100) {
        throw std::runtime_error("--idx-cache-percent must be <= 100");
      }
    } else if (opt == "--clear-local-caches-before-run") {
      args.clear_local_caches_before_run = true;
    } else if (opt == "--value-seed") {
      args.value_seed = parse_u64(require_value("--value-seed"));
    } else if (opt == "--progress-interval") {
      args.progress_interval = parse_u64(require_value("--progress-interval"));
    } else if (opt == "--slow-op-ms") {
      args.slow_op_ms = parse_u64(require_value("--slow-op-ms"));
    } else if (opt == "--inflight-op-ms") {
      args.inflight_op_ms = parse_u64(require_value("--inflight-op-ms"));
    } else if (opt == "--inflight-operation-only") {
      args.inflight_rdma_stages = false;
    } else if (opt == "--cpu-start") {
      args.cpu_start = parse_i64_as_int(require_value("--cpu-start"));
    } else if (opt == "--cpu-stride") {
      args.cpu_stride = parse_i64_as_int(require_value("--cpu-stride"));
    } else if (opt == "--min-total-verified-inserts") {
      args.min_total_verified_inserts =
          parse_u64(require_value("--min-total-verified-inserts"));
    } else if (opt == "--min-total-verified-updates") {
      args.min_total_verified_updates =
          parse_u64(require_value("--min-total-verified-updates"));
    } else if (opt == "--min-total-range-scans") {
      args.min_total_range_scans =
          parse_u64(require_value("--min-total-range-scans"));
    } else if (opt == "--min-total-root-reads") {
      args.min_total_root_reads =
          parse_u64(require_value("--min-total-root-reads"));
    } else if (opt == "--min-total-record-header-reads") {
      args.min_total_record_header_reads =
          parse_u64(require_value("--min-total-record-header-reads"));
    } else if (opt == "--min-total-leaf-segment-reads") {
      args.min_total_leaf_segment_reads =
          parse_u64(require_value("--min-total-leaf-segment-reads"));
    } else if (opt == "--min-total-record-batches") {
      args.min_total_record_batches =
          parse_u64(require_value("--min-total-record-batches"));
    } else if (opt == "--min-total-tree-cache-fills") {
      args.min_total_tree_cache_fills =
          parse_u64(require_value("--min-total-tree-cache-fills"));
    } else if (opt == "--min-total-idx-cache-fills") {
      args.min_total_idx_cache_fills =
          parse_u64(require_value("--min-total-idx-cache-fills"));
    } else if (opt == "--min-total-tree-cache-invalidations") {
      args.min_total_tree_cache_invalidations =
          parse_u64(require_value("--min-total-tree-cache-invalidations"));
    } else if (opt == "--min-total-idx-cache-invalidations") {
      args.min_total_idx_cache_invalidations =
          parse_u64(require_value("--min-total-idx-cache-invalidations"));
    } else if (opt == "--min-total-range-fallbacks") {
      args.min_total_range_fallbacks =
          parse_u64(require_value("--min-total-range-fallbacks"));
    } else if (opt == "--stats-file") {
      args.stats_file = require_value("--stats-file");
    } else if (opt == "--key-mode") {
      args.key_mode = ycsb_trace::parse_key_mode(require_value("--key-mode"));
    } else if (opt == "--key-size") {
      args.fixed_key_size =
          static_cast<uint32_t>(parse_u64(require_value("--key-size")));
    } else if (opt == "--value-size") {
      const uint64_t value_size = parse_u64(require_value("--value-size"));
      if (value_size > std::numeric_limits<uint32_t>::max()) {
        throw std::invalid_argument("--value-size exceeds uint32");
      }
      args.fixed_value_len = static_cast<uint32_t>(value_size);
    } else if (opt == "--zeropadding") {
      args.zeropadding =
          static_cast<uint32_t>(parse_u64(require_value("--zeropadding")));
    } else if (opt == "--key-prefix") {
      args.key_prefix = require_value("--key-prefix");
    } else if (opt == "--expected-key-bytes") {
      args.expected_key_bytes =
          parse_u64(require_value("--expected-key-bytes"));
    } else if (opt == "--verify-inserts") {
      args.verify_inserts = true;
    } else if (opt == "--verify-updates") {
      args.verify_updates = true;
    } else if (opt == "--verify-writes") {
      args.verify_inserts = true;
      args.verify_updates = true;
    } else if (opt == "--check-reads") {
      args.check_reads = true;
    } else if (opt == "--check-scans") {
      args.check_scans = true;
    } else if (opt == "--check-range-scans") {
      args.check_range_scans = true;
    } else if (opt == "--no-init") {
      args.initialize_root = false;
    } else if (opt == "--make-replay-smoke-trace") {
      args.make_replay_smoke_trace = true;
      args.replay_smoke_trace_root = require_value("--make-replay-smoke-trace");
    } else if (opt == "--summarize-stats") {
      args.summarize_stats = true;
      args.stats_inputs = split_paths(require_value("--summarize-stats"));
    } else if (opt == "--loopback-replay-smoke") {
      args.loopback_replay_smoke = true;
      args.replay_smoke_trace_root = require_value("--loopback-replay-smoke");
    } else if (opt == "--loopback-memory-nodes") {
      args.loopback_memory_nodes =
          parse_u64(require_value("--loopback-memory-nodes"));
    } else if (opt == "--replay-smoke-load-keys") {
      args.replay_smoke_load_keys_per_stream =
          parse_u64(require_value("--replay-smoke-load-keys"));
    } else if (opt == "--replay-smoke-run-ops") {
      args.replay_smoke_run_ops_per_stream =
          parse_u64(require_value("--replay-smoke-run-ops"));
    } else if (opt == "--replay-smoke-run-mode") {
      args.replay_smoke_run_mode =
          require_value("--replay-smoke-run-mode");
      if (args.replay_smoke_run_mode != "mixed" &&
          args.replay_smoke_run_mode != "read") {
        throw std::invalid_argument(
            "--replay-smoke-run-mode must be mixed or read");
      }
    } else if (opt == "--replay-smoke-varlen-values") {
      args.replay_smoke_varlen_values = true;
    } else {
      throw std::invalid_argument("unknown option: " + opt);
    }
  }
  if (args.cpu_stride <= 0) {
    throw std::invalid_argument("--cpu-stride must be positive");
  }
  return args;
}

ycsb_trace::TraceRecord trace_record(ycsb_trace::OpType op, uint64_t keynum,
                                     uint16_t scan_len = 0,
                                     uint16_t value_len = 8) {
  ycsb_trace::TraceRecord record;
  record.keynum = keynum;
  record.scan_len = scan_len;
  record.value_len = value_len;
  record.op_type = static_cast<uint8_t>(op);
  return record;
}

uint16_t replay_smoke_value_len(uint32_t global_stream, uint64_t op_index,
                                ycsb_trace::OpType op,
                                bool varlen_values) {
  if (!varlen_values) {
    return 8;
  }

  const uint64_t selector =
      (static_cast<uint64_t>(global_stream) * 131 + op_index * 17 +
       static_cast<uint64_t>(op)) %
      16;
  switch (selector) {
  case 0:
    return 65520;
  case 1:
  case 2:
    return 96;
  case 3:
  case 4:
  case 5:
    return 40;
  case 6:
  case 7:
  case 8:
  case 9:
    return 24;
  default:
    return 8;
  }
}

void write_trace_stream(const std::filesystem::path &root,
                        ycsb_trace::Phase phase,
                        std::vector<ycsb_trace::TraceRecord> records,
                        uint32_t cn_id = 0, uint32_t local_stream_id = 0,
                        uint32_t threads = 1, uint32_t coros = 1,
                        uint32_t num_cn = 1) {
  const uint32_t total_streams = num_cn * threads * coros;
  const std::filesystem::path stream_dir =
      root / ("cn_" + std::to_string(cn_id));
  std::filesystem::create_directories(stream_dir);
  const std::filesystem::path stream_path =
      stream_dir / ("stream_" + std::to_string(local_stream_id) + ".bin");

  ycsb_trace::TraceFileHeader header;
  header.record_count = records.size();
  header.operation_count = records.size();
  header.local_op_count = records.size();
  header.insert_count = 0;
  header.num_cn = num_cn;
  header.threads_per_cn = threads;
  header.coro_per_thread = coros;
  header.total_streams = total_streams;
  header.cn_id = cn_id;
  header.local_stream_id = local_stream_id;
  header.global_stream_id = cn_id * threads * coros + local_stream_id;
  header.phase = static_cast<uint32_t>(phase);
  header.keyspace_policy =
      static_cast<uint32_t>(ycsb_trace::KeyspacePolicy::Global);
  header.request_distribution =
      static_cast<uint32_t>(ycsb_trace::RequestDistribution::Uniform);
  header.workload = static_cast<uint32_t>(
      phase == ycsb_trace::Phase::Load ? ycsb_trace::Workload::Load
                                       : ycsb_trace::Workload::Custom);
  header.default_value_len = 8;
  header.default_scan_len = 8;
  header.max_scan_len = 0;
  for (const ycsb_trace::TraceRecord &record : records) {
    if (record.op_type == static_cast<uint8_t>(ycsb_trace::OpType::Insert)) {
      ++header.insert_count;
    }
    header.max_scan_len =
        std::max<uint32_t>(header.max_scan_len, record.scan_len);
  }
  header.insert_frac =
      records.empty()
          ? 0.0
          : static_cast<double>(header.insert_count) / records.size();

  std::ofstream out(stream_path, std::ios::binary | std::ios::trunc);
  if (!out.is_open()) {
    throw std::runtime_error("failed to create trace: " +
                             stream_path.string());
  }
  out.write(reinterpret_cast<const char *>(&header), sizeof(header));
  if (!records.empty()) {
    out.write(reinterpret_cast<const char *>(records.data()),
              static_cast<std::streamsize>(records.size() *
                                           sizeof(ycsb_trace::TraceRecord)));
  }
  if (!out) {
    throw std::runtime_error("failed to write trace: " +
                             stream_path.string());
  }
}

void write_replay_smoke_trace(const std::filesystem::path &root,
                              uint32_t num_cn, uint32_t threads,
                              uint32_t coros,
                              uint64_t load_keys_per_stream,
                              uint64_t run_ops_per_stream,
                              const std::string &run_mode,
                              bool varlen_values) {
  if (num_cn == 0) {
    throw std::invalid_argument("num-comp must be positive");
  }
  if (threads == 0 || coros == 0) {
    throw std::invalid_argument("threads/coros must be positive");
  }
  if (load_keys_per_stream == 0) {
    throw std::invalid_argument("replay smoke load keys must be positive");
  }
  if (run_mode != "mixed" && run_mode != "read") {
    throw std::invalid_argument("replay smoke run mode must be mixed or read");
  }

  const uint32_t stream_count = threads * coros;
  const uint64_t key_stride =
      std::max<uint64_t>(1'000'000,
                         load_keys_per_stream + run_ops_per_stream + 1);
  for (uint32_t cn_id = 0; cn_id < num_cn; ++cn_id) {
    for (uint32_t stream = 0; stream < stream_count; ++stream) {
      const uint32_t global_stream = cn_id * stream_count + stream;
      const uint64_t base = key_stride * global_stream;
      std::vector<ycsb_trace::TraceRecord> load;
      load.reserve(static_cast<size_t>(load_keys_per_stream));
      for (uint64_t i = 0; i < load_keys_per_stream; ++i) {
        load.push_back(trace_record(
            ycsb_trace::OpType::Insert, base + i, 0,
            replay_smoke_value_len(global_stream, i,
                                    ycsb_trace::OpType::Insert,
                                    varlen_values)));
      }
      write_trace_stream(root / "load", ycsb_trace::Phase::Load,
                         std::move(load), cn_id, stream, threads, coros,
                         num_cn);

      std::vector<ycsb_trace::TraceRecord> run;
      run.reserve(static_cast<size_t>(run_ops_per_stream));
      for (uint64_t i = 0; i < run_ops_per_stream; ++i) {
        const uint64_t key = base + (i % load_keys_per_stream);
        if (run_mode == "read") {
          run.push_back(trace_record(ycsb_trace::OpType::Read, key));
          continue;
        }
        switch (i % 6) {
        case 0:
        case 1:
          run.push_back(trace_record(ycsb_trace::OpType::Read, key));
          break;
        case 2:
          run.push_back(trace_record(
              ycsb_trace::OpType::Update, key, 0,
              replay_smoke_value_len(global_stream, i,
                                      ycsb_trace::OpType::Update,
                                      varlen_values)));
          break;
        case 3:
          run.push_back(trace_record(
              ycsb_trace::OpType::Merge, key, 0,
              replay_smoke_value_len(global_stream, i,
                                      ycsb_trace::OpType::Merge,
                                      varlen_values)));
          break;
        case 4: {
          const uint16_t scan_len = static_cast<uint16_t>(
              std::min<uint64_t>(8, load_keys_per_stream - (key - base)));
          run.push_back(trace_record(ycsb_trace::OpType::Scan, key,
                                     scan_len));
          break;
        }
        case 5:
          run.push_back(trace_record(
              ycsb_trace::OpType::Insert, base + load_keys_per_stream + i, 0,
              replay_smoke_value_len(global_stream, i,
                                      ycsb_trace::OpType::Insert,
                                      varlen_values)));
          break;
        }
      }
      write_trace_stream(root / "run", ycsb_trace::Phase::Run,
                         std::move(run), cn_id, stream, threads, coros,
                         num_cn);
    }
  }
}

Args loopback_smoke_args(Args args) {
  if (args.loopback_memory_nodes == 0) {
    throw std::invalid_argument("--loopback-memory-nodes must be positive");
  }
  if (static_cast<uint64_t>(args.cluster.server_port) +
          args.loopback_memory_nodes - 1 >
      65535) {
    throw std::invalid_argument(
        "--server-port plus --loopback-memory-nodes exceeds port range");
  }
  args.mem_node = false;
  args.trace_root.clear();
  args.initialize_root = true;
  args.cluster.memory_hosts.assign(args.loopback_memory_nodes, "127.0.0.1");
  args.cluster.memory_ports.clear();
  args.cluster.memory_ports.reserve(args.loopback_memory_nodes);
  for (uint64_t i = 0; i < args.loopback_memory_nodes; ++i) {
    args.cluster.memory_ports.push_back(args.cluster.server_port +
                                        static_cast<int>(i));
  }
  args.cluster.num_compute = 1;
  args.cluster.machine_id = 0;
  args.cluster.buffer_mb_per_coro =
      std::max<uint64_t>(args.cluster.buffer_mb_per_coro, 128);
  return args;
}

Args loopback_replay_smoke_args(Args args) {
  if (args.replay_smoke_trace_root.empty()) {
    throw std::invalid_argument("--loopback-replay-smoke requires a trace root");
  }
  args = loopback_smoke_args(std::move(args));
  args.trace_root.clear();
  args.load_trace_root = args.replay_smoke_trace_root / "load";
  args.run_trace_root = args.replay_smoke_trace_root / "run";
  args.check_reads = true;
  args.check_scans = true;
  args.check_range_scans = true;
  args.verify_inserts = true;
  args.verify_updates = true;
  args.replay_smoke_varlen_values = true;
  if (!args.threads_explicit && !args.coros_explicit &&
      args.cluster.threads == 1 && args.cluster.coros_per_thread == 1) {
    args.cluster.threads = 2;
    args.cluster.coros_per_thread = 2;
  }
  return args;
}

std::vector<ReplayPhase> replay_phases(const Args &args) {
  std::vector<ReplayPhase> phases;
  if (!args.load_trace_root.empty()) {
    ReplayPhase phase;
    phase.label = "load";
    phase.trace_root = args.load_trace_root;
    phase.max_ops = args.load_max_ops != 0 ? args.load_max_ops : args.max_ops;
    phase.verify_inserts = args.verify_inserts;
    phase.idx_cache_maintenance = args.load_idx_cache_maintenance;
    phases.push_back(std::move(phase));
  }
  if (!args.run_trace_root.empty()) {
    std::vector<std::filesystem::path> roots{args.run_trace_root};roots.insert(roots.end(),args.additional_run_trace_roots.begin(),args.additional_run_trace_roots.end());
    if(roots.size()>3 || (roots.size()>1&&!args.scan_window_endpoints.empty()))throw std::runtime_error("at most three independent run roots, without concatenated windows");
    for(const auto& root:roots){
    ReplayPhase phase;
    phase.label = "run";
    phase.trace_root = root;
    phase.official_e_run = args.official_e.enabled();
    phase.max_ops = args.run_max_ops != 0 ? args.run_max_ops : args.max_ops;
    phase.verify_inserts = !phase.official_e_run && args.verify_inserts;
    phase.verify_updates = !phase.official_e_run && args.verify_updates;
    phase.check_reads = args.check_reads;
    phase.check_scans = args.check_scans;
    phase.check_range_scans = args.check_range_scans;
    if (phase.official_e_run)
      phase.label = "run-" + root.filename().string();
    if (!args.scan_window_endpoints.empty()) {
      if (!args.preload_trace || args.cluster.num_compute != 1)
        throw std::runtime_error("Scan windows require single CN and preloaded input");
      const auto text=args.scan_window_endpoints;
      const auto final_text=text.substr(text.rfind(',')+1);
      const auto final_end=parse_u64(final_text.c_str());
      const auto windows=five_index_window::parse(text,final_end,args.cluster.source_count());
      for (const auto window:windows) {
        auto segment=phase;segment.scan_window=true;
        segment.global_begin=window.begin;segment.global_end=window.end;
        phases.push_back(std::move(segment));
      }
    } else {
      phases.push_back(std::move(phase));
    }
  }
  }
  if (phases.empty() && !args.trace_root.empty()) {
    ReplayPhase phase;
    phase.trace_root = args.trace_root;
    phase.max_ops = args.max_ops;
    phase.verify_inserts = args.verify_inserts;
    phase.verify_updates = args.verify_updates;
    phase.check_reads = args.check_reads;
    phase.check_scans = args.check_scans;
    phase.check_range_scans = args.check_range_scans;
    phases.push_back(std::move(phase));
  }
  if (args.independent_query_verify) {
    if (args.cluster.num_compute > 1 && !args.exact_scan_global_records)
      throw std::runtime_error("multi-CN independent queries require explicit global Load record count");
    if (!args.preload_trace || !args.verify_inserts || args.load_trace_root.empty())
      throw std::runtime_error("independent queries require preload and full Load verification");
    std::vector<ReplayPhase> verify;bool first=true;
    for (auto &phase:phases) {
      if (phase.label!="run") continue;
      phase.prepare_query=first;
      auto checked=phase;checked.label="run_verify";checked.query_verification=true;
      checked.check_reads=true;checked.check_scans=true;checked.check_range_scans=false;
      checked.verify_inserts=false;checked.verify_updates=false;verify.push_back(checked);
      phase.check_reads=false;phase.check_scans=false;phase.check_range_scans=false;
      phase.verify_inserts=false;phase.verify_updates=false;first=false;
    }
    if (verify.empty()) throw std::runtime_error("independent queries require run input");
    phases.insert(phases.end(),verify.begin(),verify.end());
  }
  const char* reset_windows = std::getenv("DMINDEX_RESET_CACHE_PER_WINDOW");
  if (reset_windows && std::string_view(reset_windows) == "1") {
    if (!args.independent_query_verify) throw std::runtime_error("per-window reset requires independent verification");
    for (auto& phase : phases)
      if (phase.label == "run" || phase.label == "run_verify") phase.prepare_query = true;
  }
  return phases;
}

chime_index::ChimeRdmaClientId to_chime_id(mart_rdma::RdmaCoroId id) {
  chime_index::ChimeRdmaClientId chime_id;
  chime_id.machine_id = id.machine_id;
  chime_id.thread_id = id.thread_id;
  chime_id.coro_id = id.coro_id;
  chime_id.global_id = id.global_id;
  chime_id.source_id = id.source_id;
  chime_id.total_coro = id.total_coro;
  chime_id.coro_per_thread = id.coro_per_thread;
  return chime_id;
}

chime_index::ChimeTraceReplayOptions replay_options_for(
    const Args &args, const ReplayPhase &phase, uint64_t thread_id,
    uint64_t coro_id,
    chime_index::ChimeTraceReplayInFlightSlot *inflight_slot = nullptr) {
  chime_index::ChimeTraceReplayOptions options;
  options.trace_root = phase.trace_root;
  options.cn_id = static_cast<uint32_t>(args.cluster.machine_id);
  options.thread_id = static_cast<uint32_t>(thread_id);
  options.coro_id = static_cast<uint32_t>(coro_id);
  options.coro_per_thread =
      static_cast<uint32_t>(args.cluster.coros_per_thread);
  options.key_mode = args.key_mode;
  options.fixed_key_size = args.fixed_key_size;
  options.fixed_value_len = args.fixed_value_len;
  options.zeropadding = args.zeropadding;
  options.key_prefix = args.key_prefix;
  options.max_ops = phase.max_ops;
  if (phase.scan_window) {
    const auto source=thread_id*args.cluster.coros_per_thread+coro_id;
    const auto span=five_index_window::local({phase.global_begin,phase.global_end},source,args.cluster.source_count());
    options.skip_ops=span.begin;options.max_ops=span.end-span.begin;
  }
  options.value_seed = args.value_seed;
  options.progress_interval = args.progress_interval;
  options.slow_op_ms = args.slow_op_ms;
  options.inflight_rdma_stages = args.inflight_rdma_stages;
  options.inflight_slot = inflight_slot;
  options.progress_label = phase.label;
  options.verify_inserts = phase.verify_inserts;
  options.verify_updates = phase.verify_updates;
  options.check_reads = phase.check_reads;
  options.check_scans = phase.check_scans;
  options.exact_scan_records=phase.exact_scan_records;
  options.check_range_scans = phase.check_range_scans;
  return options;
}

void print_compute_progress(const Args &args, const std::string &message) {
  if (args.cluster.num_compute <= 1) {
    return;
  }
  std::cerr << "machine_id=" << args.cluster.machine_id << " " << message
            << "\n";
}

bool validate_trace_files(const Args &args, const ReplayPhase &phase) {
  uint64_t min_key_bytes = std::numeric_limits<uint64_t>::max();
  uint64_t max_key_bytes = 0;
  uint64_t key_count = 0;
  for (uint64_t thread_id = 0; thread_id < args.cluster.threads; ++thread_id) {
    for (uint64_t coro_id = 0; coro_id < args.cluster.coros_per_thread;
         ++coro_id) {
      const auto options = replay_options_for(args, phase, thread_id, coro_id);
      ycsb_trace::GeneratorConfig config;
      config.trace_root = options.trace_root;
      config.cn_id = options.cn_id;
      config.thread_id = options.thread_id;
      config.coro_id = options.coro_id;
      config.coro_per_thread = options.coro_per_thread;
      config.key_mode = options.key_mode;
      config.fixed_key_size = options.fixed_key_size;
      config.zeropadding = options.zeropadding;
      config.key_prefix = options.key_prefix;

      ycsb_trace::TraceGenerator generator;
      std::string error;
      if (!generator.open(config, &error)) {
        std::cerr << error << "\n";
        return false;
      }
      if (!ycsb_trace::validate_no_delete_operations(generator, &error)) {
        std::cerr << error << "\n";
        return false;
      }
      if (!phase.label.empty()) {
        std::cout << "phase=" << phase.label << " ";
      }
      std::cout << "loaded trace " << config.trace_path()
                << " records=" << generator.size() << "\n";

      if (ycsb_trace::is_u64_key_mode(args.key_mode)) {
        if (!generator.records().empty()) {
          const uint64_t key_bytes =
              args.fixed_key_size == 0 ? sizeof(uint64_t)
                                       : args.fixed_key_size;
          min_key_bytes = std::min<uint64_t>(min_key_bytes, key_bytes);
          max_key_bytes = std::max<uint64_t>(max_key_bytes, key_bytes);
          key_count += generator.records().size();
        }
      } else if (args.key_mode == ycsb_trace::KeyMode::YcsbString) {
        uint64_t min_keynum = std::numeric_limits<uint64_t>::max();
        uint64_t max_keynum = 0;
        for (const ycsb_trace::TraceRecord &record : generator.records()) {
          min_keynum = std::min(min_keynum, record.keynum);
          max_keynum = std::max(max_keynum, record.keynum);
        }
        if (!generator.records().empty()) {
          const auto key_bytes = [&](uint64_t keynum) {
            const uint64_t digits = std::to_string(keynum).size();
            return args.key_prefix.size() +
                   std::max<uint64_t>(args.zeropadding, digits);
          };
          min_key_bytes = std::min<uint64_t>(min_key_bytes,
                                             key_bytes(min_keynum));
          max_key_bytes = std::max<uint64_t>(max_key_bytes,
                                             key_bytes(max_keynum));
          key_count += generator.records().size();
        }
      }
    }
  }

  if (key_count != 0) {
    std::cout << "trace_key_shape phase=" << phase.label
              << " mode=" << ycsb_trace::to_string(args.key_mode)
              << " keys=" << key_count
              << " min_bytes=" << min_key_bytes
              << " max_bytes=" << max_key_bytes
              << " expected_bytes=" << args.expected_key_bytes << "\n";
    if (args.expected_key_bytes != 0 &&
        (min_key_bytes != args.expected_key_bytes ||
         max_key_bytes != args.expected_key_bytes)) {
      std::cerr << "trace key length mismatch: expected "
                << args.expected_key_bytes << " bytes, observed ["
                << min_key_bytes << ", " << max_key_bytes << "] in phase "
                << phase.label << "\n";
      return false;
    }
  } else if (args.expected_key_bytes != 0) {
    std::cerr << "--expected-key-bytes cannot validate key mode "
              << ycsb_trace::to_string(args.key_mode) << "\n";
    return false;
  }
  return true;
}

uint64_t steady_clock_ms() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

const char *replay_state_name(uint64_t raw_state) {
  switch (static_cast<chime_index::ChimeTraceReplayState>(raw_state)) {
  case chime_index::ChimeTraceReplayState::Idle:
    return "idle";
  case chime_index::ChimeTraceReplayState::StartBarrier:
    return "start_barrier";
  case chime_index::ChimeTraceReplayState::Operation:
    return "operation";
  case chime_index::ChimeTraceReplayState::StopBarrier:
    return "stop_barrier";
  case chime_index::ChimeTraceReplayState::Done:
    return "done";
  case chime_index::ChimeTraceReplayState::Error:
    return "error";
  }
  return "unknown";
}

bool replay_state_can_block(uint64_t raw_state) {
  auto state = static_cast<chime_index::ChimeTraceReplayState>(raw_state);
  return state == chime_index::ChimeTraceReplayState::StartBarrier ||
         state == chime_index::ChimeTraceReplayState::Operation ||
         state == chime_index::ChimeTraceReplayState::StopBarrier;
}

std::string stage_name(const chime_index::ChimeRdmaStageSink &stage) {
  const char *name = stage.stage_name.load(std::memory_order_acquire);
  const uint64_t len = stage.stage_len.load(std::memory_order_relaxed);
  if (name == nullptr || len == 0) {
    return "-";
  }
  return std::string(name, static_cast<size_t>(len));
}

std::string critical_stage_name(
    const chime_index::ChimeLockOwnershipSink &ownership) {
  const char *name =
      ownership.critical_stage_name.load(std::memory_order_acquire);
  const uint64_t len =
      ownership.critical_stage_len.load(std::memory_order_relaxed);
  if (name == nullptr || len == 0) {
    return "-";
  }
  return std::string(name, static_cast<size_t>(len));
}

void print_inflight_watchdog(
    const Args &args, const ReplayPhase &phase,
    const std::vector<
        std::unique_ptr<chime_index::ChimeTraceReplayInFlightSlot>> &slots,
    std::vector<uint64_t> &last_report_ms, bool force_summary) {
  const uint64_t now = steady_clock_ms();
  uint64_t idle = 0;
  uint64_t start_barrier = 0;
  uint64_t operation = 0;
  uint64_t stop_barrier = 0;
  uint64_t done = 0;
  uint64_t error = 0;
  uint64_t unknown = 0;
  uint64_t waiting_leaf = 0;
  uint64_t waiting_internal = 0;
  uint64_t holding_leaf = 0;
  uint64_t holding_internal = 0;
  uint64_t min_op_index = UINT64_MAX;
  uint64_t max_op_index = 0;
  bool has_aged_slot = false;
  std::ostringstream details;

  for (size_t idx = 0; idx < slots.size(); ++idx) {
    const auto &slot = *slots[idx];
    const uint64_t state = slot.state.load(std::memory_order_acquire);
    const uint64_t op_index = slot.op_index.load(std::memory_order_relaxed);
    const uint64_t waiting_node =
        slot.lock_ownership.waiting_node_raw.load(std::memory_order_acquire);
    const bool waiting_on_leaf =
        slot.lock_ownership.waiting_is_leaf.load(std::memory_order_relaxed) != 0;
    const uint64_t held_leaf =
        slot.lock_ownership.held_leaf_node_raw.load(std::memory_order_acquire);
    const uint64_t held_internal =
        slot.lock_ownership.held_internal_node_raw.load(std::memory_order_acquire);
    if (waiting_node != 0) {
      waiting_on_leaf ? ++waiting_leaf : ++waiting_internal;
    }
    holding_leaf += held_leaf != 0;
    holding_internal += held_internal != 0;
    min_op_index = std::min(min_op_index, op_index);
    max_op_index = std::max(max_op_index, op_index);
    switch (static_cast<chime_index::ChimeTraceReplayState>(state)) {
    case chime_index::ChimeTraceReplayState::Idle:
      ++idle;
      break;
    case chime_index::ChimeTraceReplayState::StartBarrier:
      ++start_barrier;
      break;
    case chime_index::ChimeTraceReplayState::Operation:
      ++operation;
      break;
    case chime_index::ChimeTraceReplayState::StopBarrier:
      ++stop_barrier;
      break;
    case chime_index::ChimeTraceReplayState::Done:
      ++done;
      break;
    case chime_index::ChimeTraceReplayState::Error:
      ++error;
      break;
    default:
      ++unknown;
      break;
    }

    const uint64_t started =
        slot.state_started_ms.load(std::memory_order_relaxed);
    const uint64_t age_ms = (started == 0 || now < started) ? 0 : now - started;
    const bool aged_slot = replay_state_can_block(state) && started != 0 &&
                           age_ms >= args.inflight_op_ms;
    const bool throttle_slot =
        last_report_ms[idx] != 0 &&
        now - last_report_ms[idx] < args.inflight_op_ms;
    // A periodic summary is useful even when every operation is moving, but
    // dumping every slot changes the timing of high-concurrency runs enough
    // to hide tail stalls.  Emit per-slot details only for operations that
    // actually exceeded the watchdog threshold.
    if (!aged_slot || throttle_slot) {
      continue;
    }
    has_aged_slot = true;
    last_report_ms[idx] = now;

    if (!phase.label.empty()) {
      details << "phase=" << phase.label << " ";
    }
    const uint32_t op_type = slot.op_type.load(std::memory_order_relaxed);
    details << "cn=" << slot.cn_id.load(std::memory_order_relaxed)
            << " thread=" << slot.thread_id.load(std::memory_order_relaxed)
            << " coro=" << slot.coro_id.load(std::memory_order_relaxed)
            << " source=" << slot.source_id.load(std::memory_order_relaxed)
            << " event="
            << (aged_slot ? "inflight_watchdog" : "inflight_progress")
            << " state=" << replay_state_name(state)
            << " age_ms=" << age_ms
            << " op_index=" << op_index
            << " op="
            << ycsb_trace::to_string(static_cast<ycsb_trace::OpType>(op_type))
            << " key=" << slot.logical_keynum.load(std::memory_order_relaxed)
            << " physical_key="
            << slot.physical_keynum.load(std::memory_order_relaxed)
            << " scan_len=" << slot.scan_len.load(std::memory_order_relaxed)
            << " value_len=" << slot.value_len.load(std::memory_order_relaxed)
            << " stage=" << stage_name(slot.rdma_stage)
            << " stage_retry="
            << slot.rdma_stage.stage_retry.load(std::memory_order_relaxed)
            << " stage_key_hash="
            << slot.rdma_stage.stage_key_hash.load(std::memory_order_relaxed)
            << " waiting_node=" << waiting_node
            << " waiting_lock="
            << slot.lock_ownership.waiting_lock_raw.load(
                   std::memory_order_relaxed)
            << " waiting_kind=" << (waiting_on_leaf ? "leaf" : "internal")
            << " waiting_retry="
            << slot.lock_ownership.waiting_retry.load(
                   std::memory_order_relaxed)
            << " held_leaf=" << held_leaf
            << " held_internal=" << held_internal
            << " critical_stage="
            << critical_stage_name(slot.lock_ownership)
            << "\n";
  }

  if (!has_aged_slot && !force_summary) {
    return;
  }
  if (min_op_index == UINT64_MAX) {
    min_op_index = 0;
  }

  std::ostringstream summary;
  if (!phase.label.empty()) {
    summary << "phase=" << phase.label << " ";
  }
  summary << "event=inflight_summary threshold_ms=" << args.inflight_op_ms
          << " idle=" << idle << " start_barrier=" << start_barrier
          << " operation=" << operation
          << " stop_barrier=" << stop_barrier << " done=" << done
          << " error=" << error << " unknown=" << unknown
          << " waiting_leaf=" << waiting_leaf
          << " waiting_internal=" << waiting_internal
          << " holding_leaf=" << holding_leaf
          << " holding_internal=" << holding_internal
          << " min_op_index=" << min_op_index
          << " max_op_index=" << max_op_index << "\n";
  std::osyncstream(std::cout) << summary.str() << details.str() << std::flush;
}

uint64_t inflight_watchdog_poll_ms(uint64_t threshold_ms) {
  uint64_t poll_ms = threshold_ms / 4;
  if (poll_ms < 100) {
    poll_ms = 100;
  }
  if (poll_ms > 5000) {
    poll_ms = 5000;
  }
  return poll_ms;
}

enum class ChimeBarrierAction : uint8_t { Start, Stop };

const char *phase_barrier_mode_name(
    chime_index::ChimePhaseBarrierMode mode) {
  return mode == chime_index::ChimePhaseBarrierMode::CoroutineTicket
             ? "per-coro-smart"
             : "cn";
}

void run_phase_barrier(
    const Args &args, mart_rdma::RdmaClusterClient &cluster,
    std::vector<std::unique_ptr<chime_index::ChimeRdmaClient>> &clients,
    ChimeBarrierAction action) {
  if (clients.empty()) return;
  if (args.phase_barrier_mode ==
      chime_index::ChimePhaseBarrierMode::ComputeNodeEpochFaa) {
    if (action == ChimeBarrierAction::Start) {
      cluster.worker(0)->run(clients[0]->start());
    } else {
      cluster.worker(0)->run(clients[0]->stop());
    }
    return;
  }

  std::vector<std::thread> threads;
  std::vector<std::exception_ptr> worker_errors(args.cluster.threads);
  threads.reserve(args.cluster.threads);
  for (uint64_t thread_id = 0; thread_id < args.cluster.threads; ++thread_id) {
    threads.emplace_back([&, thread_id]() {
      try {
        if (args.cpu_start >= 0) {
          bind_core(args.cpu_start +
                    static_cast<int>(thread_id) * args.cpu_stride);
        }
        std::vector<task<>> tasks;
        tasks.reserve(args.cluster.coros_per_thread);
        for (uint64_t coro_id = 0; coro_id < args.cluster.coros_per_thread;
             ++coro_id) {
          const uint64_t source_id =
              thread_id * args.cluster.coros_per_thread + coro_id;
          if (action == ChimeBarrierAction::Start) {
            tasks.emplace_back(clients[source_id]->start());
          } else {
            tasks.emplace_back(clients[source_id]->stop());
          }
        }
        cluster.worker(thread_id)->run(gather(std::move(tasks)));
      } catch (...) {
        worker_errors[thread_id] = std::current_exception();
        try {
          const uint64_t source_id =
              thread_id * args.cluster.coros_per_thread;
          cluster.worker(thread_id)->run(
              clients[source_id]->publish_coordination_failure());
        } catch (...) {
        }
      }
    });
  }
  for (std::thread &thread : threads) thread.join();
  for (const auto &error : worker_errors) {
    if (error) std::rethrow_exception(error);
  }
}

task<chime_index::ChimeTraceReplayStats> replay_official_e_source(
    chime_index::ChimeRdmaClient &client, mart_rdma::RdmaClusterClient &cluster,
    const dmindex::replay::official_e::MartRun &e,
    const ycsb_trace::TraceGenerator *generator, unsigned thread, unsigned coro) {
  const auto &cfg = cluster.config();
  const auto local_source = thread*cfg.coros_per_thread+coro;
  const auto insert = [](chime_index::ChimeRdmaClient &idx,mart::Key key,mart::Value value)->task<> {
    dmindex::replay::official_e::require((co_await idx.put(key,value)).applied,"Official E CHIME Insert");
  };
  const auto before=client.runtime_stats();
  auto stats=co_await dmindex::replay::official_e::replay_mart<chime_index::ChimeTraceReplayStats>(
      client,*cluster.context(thread,coro),*cluster.buffer_alloc(local_source),
      e,generator,cfg.machine_id,thread,coro,
      cfg.machine_id*cfg.source_count()+local_source,cfg.total_coro(),insert);
  stats.rdma_stats=client.runtime_stats().delta_since(before);
  co_return stats;
}

chime_index::ChimeTraceReplayStats run_replay_phase(
    const Args &args, const ReplayPhase &phase,
    mart_rdma::RdmaClusterClient &cluster,
    std::vector<std::unique_ptr<chime_index::ChimeRdmaClient>> &clients,
    std::vector<uint64_t> *stream_completion_ops,
    const dmindex::replay::official_e::MartRun *official_e=nullptr) {
  const auto perf_config = dmindex::perf::Config::FromEnvironment();
  for (size_t i=0;i<clients.size();++i) clients[i]->perf.Configure(perf_config, (uint64_t(args.cluster.machine_id)<<40) | i);

  if (phase.scan_window)
    std::cout << "scan_window_boundary phase=" << phase.label
              << " global_begin=" << phase.global_begin << " global_end=" << phase.global_end
              << " cache_preserved_between_segments=" << (phase.prepare_query ? 0 : 1) << " boundary=worker-join-relaunch\n";
  std::vector<std::unique_ptr<ycsb_trace::TraceGenerator>> prepared;
  if (args.preload_trace && !(official_e && official_e->final_verify)) {
    prepared.resize(args.cluster.source_count());
    for (uint64_t t=0;t<args.cluster.threads;++t)
      for (uint64_t c=0;c<args.cluster.coros_per_thread;++c) {
        const auto id=t*args.cluster.coros_per_thread+c;
        prepared[id]=std::make_unique<ycsb_trace::TraceGenerator>();
        auto options=replay_options_for(args,phase,t,c);
        std::string error;
        if (!chime_index::prepare_replay_trace(options,*prepared[id],&error))
          throw std::runtime_error("CHIME trace preload: "+error);
      }
  }
  five_index_window::PhaseGate operation_gate(args.cluster.threads);
  using OperationClock = five_index_window::PhaseGate::Clock;
  std::vector<OperationClock::time_point> operation_ends(args.cluster.threads);
  OperationClock::time_point operation_begin{};
  std::exception_ptr creation_error;
  std::vector<std::unique_ptr<chime_index::ChimeTraceReplayInFlightSlot>>
      inflight_slots;
  if (args.inflight_op_ms != 0) {
    inflight_slots.reserve(args.cluster.source_count());
    for (uint64_t source_id = 0; source_id < args.cluster.source_count();
         ++source_id) {
      auto slot =
          std::make_unique<chime_index::ChimeTraceReplayInFlightSlot>();
      slot->cn_id.store(static_cast<uint32_t>(args.cluster.machine_id),
                        std::memory_order_relaxed);
      slot->source_id.store(source_id, std::memory_order_relaxed);
      slot->thread_id.store(
          static_cast<uint32_t>(source_id / args.cluster.coros_per_thread),
          std::memory_order_relaxed);
      slot->coro_id.store(
          static_cast<uint32_t>(source_id % args.cluster.coros_per_thread),
          std::memory_order_relaxed);
      inflight_slots.push_back(std::move(slot));
    }
  }

  std::atomic<bool> stop_watchdog{false};
  std::condition_variable watchdog_cv;
  std::mutex watchdog_mutex;
  std::thread watchdog;
  if (!inflight_slots.empty()) {
    watchdog = std::thread([&]() {
      std::vector<uint64_t> last_report_ms(inflight_slots.size(), 0);
      uint64_t last_summary_ms = 0;
      const auto poll_interval = std::chrono::milliseconds(
          inflight_watchdog_poll_ms(args.inflight_op_ms));
      std::unique_lock<std::mutex> lock(watchdog_mutex);
      while (!watchdog_cv.wait_for(lock, poll_interval, [&]() {
        return stop_watchdog.load(std::memory_order_acquire);
      })) {
        lock.unlock();
        const uint64_t now = steady_clock_ms();
        const bool force_summary =
            last_summary_ms == 0 ||
            now - last_summary_ms >= args.inflight_op_ms;
        print_inflight_watchdog(args, phase, inflight_slots, last_report_ms,
                                force_summary);
        if (force_summary) {
          last_summary_ms = now;
        }
        lock.lock();
      }
    });
  }

  std::vector<std::thread> threads;
  std::vector<std::vector<chime_index::ChimeTraceReplayStats>> thread_stats(
      args.cluster.threads);
  std::vector<std::exception_ptr> worker_errors(args.cluster.threads);
  std::atomic<bool> cancel_requested{false};
  threads.reserve(args.cluster.threads);

  try {
  for (uint64_t thread_id = 0; thread_id < args.cluster.threads; ++thread_id) {
    threads.emplace_back([&, thread_id]() {
      try {
        if (args.cpu_start >= 0) {
          bind_core(args.cpu_start +
                    static_cast<int>(thread_id) * args.cpu_stride);
        }
        std::vector<task<chime_index::ChimeTraceReplayStats>> tasks;
        tasks.reserve(args.cluster.coros_per_thread);
        for (uint64_t coro_id = 0; coro_id < args.cluster.coros_per_thread;
             ++coro_id) {
          const uint64_t source_id =
              thread_id * args.cluster.coros_per_thread + coro_id;
          if (official_e) {
            tasks.emplace_back(replay_official_e_source(
                *clients[source_id],cluster,*official_e,
                official_e->final_verify?nullptr:prepared[source_id].get(),thread_id,coro_id));
            continue;
          }
          chime_index::ChimeTraceReplayInFlightSlot *inflight_slot =
              inflight_slots.empty() ? nullptr : inflight_slots[source_id].get();
          auto options = replay_options_for(args, phase, thread_id, coro_id,
                                            inflight_slot);
          options.cancel_requested = &cancel_requested;
          if (args.preload_trace) options.prepared_generator=prepared[source_id].get();
          tasks.emplace_back(chime_index::replay_trace_task(
              *clients[source_id], std::move(options)));
        }
        // Unwrap child exceptions only after rdma_worker::run() has left its
        // event loop.  This keeps the worker reusable for failure-epoch
        // publication from the catch block below.
        auto pending=gather(std::move(tasks));
        if (args.preload_trace && !operation_gate.ready_and_wait()) return;
        auto results=cluster.worker(thread_id)->run(std::move(pending));
        operation_ends[thread_id]=OperationClock::now();
        auto &stats = thread_stats[thread_id];
        stats.reserve(results.size());
        for (auto &result : results) {
          stats.emplace_back(std::move(result).result());
        }
      } catch (...) {
        operation_gate.abort();
        cancel_requested.store(true, std::memory_order_release);
        worker_errors[thread_id] = std::current_exception();
        for (uint64_t coro_id = 0; coro_id < args.cluster.coros_per_thread;
             ++coro_id) {
          const uint64_t source_id =
              thread_id * args.cluster.coros_per_thread + coro_id;
          if (source_id < inflight_slots.size()) {
            inflight_slots[source_id]->state.store(
                static_cast<uint64_t>(
                    chime_index::ChimeTraceReplayState::Error),
                std::memory_order_release);
            inflight_slots[source_id]->state_started_ms.store(
                steady_clock_ms(), std::memory_order_relaxed);
          }
        }
        try {
          std::rethrow_exception(worker_errors[thread_id]);
        } catch (const std::exception &error) {
          std::osyncstream(std::cerr)
              << "CHIME replay worker failed"
              << " phase=" << phase.label << " cn="
              << args.cluster.machine_id << " thread=" << thread_id
              << " error=" << error.what() << "\n";
        } catch (...) {
          std::osyncstream(std::cerr)
              << "CHIME replay worker failed"
              << " phase=" << phase.label << " cn="
              << args.cluster.machine_id << " thread=" << thread_id
              << " error=unknown exception\n";
        }
        try {
          const uint64_t source_id =
              thread_id * args.cluster.coros_per_thread;
          cluster.worker(thread_id)->run(
              clients[source_id]->publish_coordination_failure());
        } catch (...) {
        }
      }
    });
  }

  } catch (...) {
    creation_error=std::current_exception(); operation_gate.abort();
    cancel_requested.store(true,std::memory_order_release);
  }
  if (args.preload_trace && !creation_error)
    operation_begin=operation_gate.release_when_ready();
  for (std::thread &thread : threads) { thread.join(); }
  stop_watchdog.store(true, std::memory_order_release);
  watchdog_cv.notify_one();
  if (watchdog.joinable()) {
    watchdog.join();
  }
  if (creation_error) std::rethrow_exception(creation_error);
  for (const auto &error : worker_errors) {
    if (error) {
      std::rethrow_exception(error);
    }
  }

  for (size_t i=0;i<clients.size();++i) clients[i]->perf.Print(std::cout, "chime", phase.label, thread_stats[i/args.cluster.coros_per_thread][i%args.cluster.coros_per_thread].total_ops);

  if (stream_completion_ops)
    stream_completion_ops->assign(args.cluster.source_count(),0);
  for (uint64_t thread_id = 0; thread_id < args.cluster.threads;
       ++thread_id) {
    if (thread_stats[thread_id].size() !=
        args.cluster.coros_per_thread) {
      throw std::runtime_error("CHIME phase did not complete every stream");
    }
    for (uint64_t coro_id = 0; coro_id < args.cluster.coros_per_thread;
         ++coro_id) {
      const uint64_t stream_id =
          thread_id * args.cluster.coros_per_thread + coro_id;
      if (stream_completion_ops)
        (*stream_completion_ops)[stream_id] = thread_stats[thread_id][coro_id].total_ops;
    }
  }

  chime_index::ChimeTraceReplayStats total;
  for (const auto &stats_list : thread_stats) {
    for (const auto &stats : stats_list) {
      total.merge(stats);
    }
  }
  if (args.preload_trace) {
    auto end=*std::max_element(operation_ends.begin(),operation_ends.end());
    const double seconds=std::chrono::duration<double>(end-operation_begin).count();
    if (operation_begin==OperationClock::time_point{} || seconds<=0)
      throw std::runtime_error("CHIME invalid operation timing");
    if (phase.scan_window && total.total_ops != phase.global_end-phase.global_begin)
      throw std::runtime_error("window actual operation count mismatch");
    std::cout << "operation_timing phase=" << phase.label
              << " timed=" << !phase.query_verification
              << " dense_scan_oracle_records=" << phase.exact_scan_records
              << " window=" << phase.scan_window
              << " global_begin=" << phase.global_begin << " global_end=" << phase.global_end
              << " ops=" << total.total_ops << " seconds=" << seconds
              << " ops_per_second=" << total.total_ops/seconds
              << " trace_io_in_timing=0 worker_launch_in_timing=0"
              << " inline_read_checks=" << phase.check_reads
              << " inline_scan_checks=" << phase.check_scans << "\n";
  }
  return total;
}

void print_native_stream_completions(
    const std::string &phase, const std::vector<uint64_t> &stream_ops) {
  std::cout << "native_stream_completion_scope index=chime phase=" << phase
            << " timed=0 streams=" << stream_ops.size() << "\n";
  for (size_t stream_id = 0; stream_id < stream_ops.size(); ++stream_id) {
    std::cout << "native_stream_completion index=chime phase=" << phase
              << " stream_id=" << stream_id
              << " ops=" << stream_ops[stream_id]
              << " status=complete\n";
  }
}

chime_index::ChimeTraceReplayStats run_verify_phase(
    const Args &args, const ReplayPhase &phase,
    mart_rdma::RdmaClusterClient &cluster,
    std::vector<std::unique_ptr<chime_index::ChimeRdmaClient>> &clients) {
  std::vector<std::thread> threads;
  std::vector<std::vector<chime_index::ChimeTraceReplayStats>> thread_stats(
      args.cluster.threads);
  std::vector<std::exception_ptr> worker_errors(args.cluster.threads);
  threads.reserve(args.cluster.threads);

  for (uint64_t thread_id = 0; thread_id < args.cluster.threads; ++thread_id) {
    threads.emplace_back([&, thread_id]() {
      try {
        if (args.cpu_start >= 0) {
          bind_core(args.cpu_start +
                    static_cast<int>(thread_id) * args.cpu_stride);
        }
        std::vector<task<chime_index::ChimeTraceReplayStats>> tasks;
        tasks.reserve(args.cluster.coros_per_thread);
        for (uint64_t coro_id = 0; coro_id < args.cluster.coros_per_thread;
             ++coro_id) {
          const uint64_t source_id =
              thread_id * args.cluster.coros_per_thread + coro_id;
          tasks.emplace_back(chime_index::verify_trace_task(
              *clients[source_id],
              replay_options_for(args, phase, thread_id, coro_id)));
        }
        auto results =
            cluster.worker(thread_id)->run(gather(std::move(tasks)));
        auto &stats = thread_stats[thread_id];
        stats.reserve(results.size());
        for (auto &result : results) {
          stats.emplace_back(std::move(result).result());
        }
      } catch (...) {
        worker_errors[thread_id] = std::current_exception();
        try {
          const uint64_t source_id =
              thread_id * args.cluster.coros_per_thread;
          cluster.worker(thread_id)->run(
              clients[source_id]->publish_coordination_failure());
        } catch (...) {
        }
      }
    });
  }
  for (std::thread &thread : threads) {
    thread.join();
  }
  for (const auto &error : worker_errors) {
    if (error) {
      std::rethrow_exception(error);
    }
  }

  chime_index::ChimeTraceReplayStats total;
  for (const auto &stats_list : thread_stats) {
    for (const auto &stats : stats_list) {
      total.merge(stats);
    }
  }
  return total;
}

void merge_verification_stats(
    chime_index::ChimeTraceReplayStats &phase,
    const chime_index::ChimeTraceReplayStats &verification) {
  phase.verified_inserts += verification.verified_inserts;
  phase.missing_inserts += verification.missing_inserts;
  phase.mismatched_inserts += verification.mismatched_inserts;
  phase.verified_updates += verification.verified_updates;
  phase.missing_updates += verification.missing_updates;
  phase.mismatched_updates += verification.mismatched_updates;
  if (phase.error.empty() && !verification.error.empty()) {
    phase.error = verification.error;
  }
}

chime_index::ChimeRdmaRuntimeStats collect_lifetime_rdma_stats(
    const std::vector<std::unique_ptr<chime_index::ChimeRdmaClient>>
        &clients) {
  chime_index::ChimeRdmaRuntimeStats lifetime;
  for (const auto &client : clients) {
    lifetime.merge(client->runtime_stats());
  }
  return lifetime;
}

void require_lifetime_covers_replay(
    const chime_index::ChimeRdmaRuntimeStats &lifetime,
    const chime_index::ChimeRdmaRuntimeStats &replay,
    size_t memory_nodes) {
  for (size_t mem_id = 0; mem_id < memory_nodes; ++mem_id) {
    if (lifetime.read_ops_by_mn[mem_id] < replay.read_ops_by_mn[mem_id] ||
        lifetime.read_bytes_by_mn[mem_id] < replay.read_bytes_by_mn[mem_id] ||
        lifetime.write_ops_by_mn[mem_id] < replay.write_ops_by_mn[mem_id] ||
        lifetime.write_bytes_by_mn[mem_id] < replay.write_bytes_by_mn[mem_id] ||
        lifetime.record_writes_by_mn[mem_id] <
            replay.record_writes_by_mn[mem_id] ||
        lifetime.record_write_bytes_by_mn[mem_id] <
            replay.record_write_bytes_by_mn[mem_id]) {
      throw std::runtime_error(
          "CHIME lifetime RDMA counters do not cover replay counters");
    }
  }
}

void write_rdma_stats(std::ostream &out, const std::string &prefix,
                      const std::string &label,
                      const chime_index::ChimeRdmaRuntimeStats &rdma) {
  if (!prefix.empty()) {
    out << prefix;
  }
  if (!label.empty()) {
    out << "phase=" << label << " ";
  }
  out << "rdma_stats"
      << " read_completion_groups=" << rdma.read_completion_groups
      << " write_completion_groups=" << rdma.write_completion_groups
      << " atomic_completion_groups=" << rdma.atomic_completion_groups
      << " completion_groups="
      << (rdma.read_completion_groups + rdma.write_completion_groups +
          rdma.atomic_completion_groups)
      << " dependent_address_stages=" << rdma.dependent_address_stages

      << " purpose_root_read_bytes=" << rdma.purpose_read_bytes[0]
      << " purpose_internal_read_bytes=" << rdma.purpose_read_bytes[1]
      << " purpose_leaf_read_bytes=" << rdma.purpose_read_bytes[2]
      << " purpose_record_read_bytes=" << rdma.purpose_read_bytes[3]
      << " purpose_other_read_bytes=" << rdma.purpose_read_bytes[4]
      << " root_entry_reads=" << rdma.root_entry_reads
      << " leaf_page_reads=" << rdma.leaf_page_reads
      << " leaf_page_retries=" << rdma.leaf_page_decode_retries
      << " leaf_page_failures=" << rdma.leaf_page_decode_failures
      << " internal_page_reads=" << rdma.internal_page_reads
      << " internal_page_retries=" << rdma.internal_page_decode_retries
      << " internal_page_failures=" << rdma.internal_page_decode_failures
      << " leaf_segment_reads=" << rdma.leaf_segment_reads
      << " leaf_segment_segments=" << rdma.leaf_segment_read_segments
      << " leaf_segment_prefix_reads=" << rdma.leaf_segment_prefix_reads
      << " leaf_segment_prefix_bytes=" << rdma.leaf_segment_prefix_bytes
      << " leaf_segment_failures=" << rdma.leaf_segment_decode_failures
      << " doorbell_batches=" << rdma.doorbell_read_batches
      << " doorbell_ops=" << rdma.doorbell_read_ops
      << " doorbell_read_bytes=" << rdma.doorbell_read_bytes
      << " doorbell_write_batches=" << rdma.doorbell_write_batches
      << " doorbell_write_ops=" << rdma.doorbell_write_ops
      << " doorbell_write_bytes=" << rdma.doorbell_write_bytes
      << " leaf_page_writes=" << rdma.leaf_page_writes
      << " leaf_segment_write_batches=" << rdma.leaf_segment_write_batches
      << " leaf_segment_write_ops=" << rdma.leaf_segment_write_ops
      << " internal_page_writes=" << rdma.internal_page_writes
      << " record_writes=" << rdma.record_writes
      << " record_write_bytes=" << rdma.record_write_bytes
      << " unlock_writes=" << rdma.unlock_writes
      << " root_entry_cas_attempts=" << rdma.root_entry_cas_attempts
      << " root_entry_cas_successes=" << rdma.root_entry_cas_successes
      << " record_batches=" << rdma.record_batch_calls
      << " record_batch_records=" << rdma.record_batch_records
      << " record_header_reads=" << rdma.record_batch_header_reads
      << " record_full_reads=" << rdma.record_batch_full_reads
      << " candidate_record_reads=" << rdma.candidate_record_reads
      << " leaf_fence_record_reads=" << rdma.leaf_fence_record_reads
      << " max_key_record_reads=" << rdma.max_key_record_reads
      << " batched_key_record_reads=" << rdma.batched_key_record_reads
      << " leaf_value_record_reads=" << rdma.leaf_value_record_reads
      << " other_record_reads=" << rdma.other_record_reads
      << " leaf_hash_checks=" << rdma.leaf_hash_checks
      << " leaf_hash_rejects=" << rdma.leaf_hash_rejects
      << " record_rereads=" << rdma.record_batch_rereads
      << " record_key_batches=" << rdma.record_key_batch_calls
      << " record_key_batch_records=" << rdma.record_key_batch_records
      << " record_key_prefix_reads=" << rdma.record_key_prefix_reads
      << " record_key_prefix_bytes=" << rdma.record_key_prefix_bytes
      << " record_key_full_records=" << rdma.record_key_full_records
      << " record_key_reads=" << rdma.record_key_reads
      << " record_key_bytes=" << rdma.record_key_bytes
      << " tree_cache_hits=" << rdma.tree_cache_hits << "/"
      << rdma.tree_cache_searches
      << " tree_cache_lookup_calls=" << rdma.tree_cache_lookup_calls
      << " tree_cache_lookup_ns=" << rdma.tree_cache_lookup_ns
      << " tree_cache_fills=" << rdma.tree_cache_fills
      << " tree_cache_invalidations=" << rdma.tree_cache_invalidations
      << " tree_cache_stale_internal_fences="
      << rdma.tree_cache_stale_internal_fences
      << " tree_cache_leaf_parent_refreshes="
      << rdma.tree_cache_leaf_parent_refreshes
      << " tree_cache_leaf_parent_refresh_routes="
      << rdma.tree_cache_leaf_parent_refresh_routes
      << " tree_cache_leaf_parent_refresh_same_child="
      << rdma.tree_cache_leaf_parent_refresh_same_child
      << " tree_cache_leaf_parent_refresh_failures="
      << rdma.tree_cache_leaf_parent_refresh_failures
      << " tree_range_hits=" << rdma.tree_cache_range_hits << "/"
      << rdma.tree_cache_range_searches
      << " tree_range_misses=" << rdma.tree_cache_range_misses
      << " idx_cache_hits=" << rdma.idx_cache_hits << "/"
      << rdma.idx_cache_searches
      << " idx_cache_lookup_calls=" << rdma.idx_cache_lookup_calls
      << " idx_cache_lookup_ns=" << rdma.idx_cache_lookup_ns
      << " idx_cache_misses=" << rdma.idx_cache_misses
      << " idx_cache_stale=" << rdma.idx_cache_stale_hits
      << " idx_cache_fills=" << rdma.idx_cache_fills
      << " idx_cache_invalidations=" << rdma.idx_cache_invalidations
      << " direct_leaf_slot_hits=" << rdma.direct_leaf_slot_hits << "/"
      << rdma.direct_leaf_slot_searches
      << " direct_leaf_slot_misses=" << rdma.direct_leaf_slot_misses
      << " direct_leaf_slot_stale=" << rdma.direct_leaf_slot_stale
      << " direct_leaf_slot_fills=" << rdma.direct_leaf_slot_fills
      << " direct_leaf_slot_invalidations="
      << rdma.direct_leaf_slot_invalidations
      << " common_slot_hits=" << rdma.common_slot_hits << "/"
      << rdma.common_slot_searches
      << " common_slot_misses=" << rdma.common_slot_misses
      << " common_slot_stale=" << rdma.common_slot_stale
      << " common_slot_fills=" << rdma.common_slot_fills
      << " common_slot_invalidations=" << rdma.common_slot_invalidations
      << " common_slot_speculative_records="
      << rdma.common_slot_speculative_record_reads
      << " common_slot_same_mn=" << rdma.common_slot_same_mn_validations
      << " common_slot_cross_mn=" << rdma.common_slot_cross_mn_validations
      << " common_slot_same_mn_combined_attempts="
      << rdma.common_slot_same_mn_combined_attempts
      << " common_slot_same_mn_combined_hits="
      << rdma.common_slot_same_mn_combined_hits
      << " common_slot_same_mn_combined_fallbacks="
      << rdma.common_slot_same_mn_combined_fallbacks
      << " common_slot_same_mn_combined_wqes="
      << rdma.common_slot_same_mn_combined_wqes
      << " common_slot_same_mn_combined_bytes="
      << rdma.common_slot_same_mn_combined_bytes
      << " range_hint_leaf_reads=" << rdma.range_hint_leaf_reads
      << " range_hint_leaf_segments=" << rdma.range_hint_leaf_segments
      << " exact_probe_keys=" << rdma.range_exact_probe_keys
      << " exact_probe_retries=" << rdma.range_exact_probe_retries
      << " range_fallbacks=" << rdma.range_fallbacks
      << " range_stale_fallbacks=" << rdma.range_stale_fallbacks
      << " put_attempts=" << rdma.put_attempts
      << " put_retries=" << rdma.put_retries
      << " leaf_sibling_follows=" << rdma.leaf_path_sibling_follows
      << " internal_sibling_follows=" << rdma.internal_path_sibling_follows
      << " leaf_fence_misses=" << rdma.leaf_fence_misses
      << " internal_fence_misses=" << rdma.internal_fence_misses
      << " lock_successes=" << rdma.lock_successes
      << " lock_attempts=" << rdma.lock_attempts
      << " lock_wait_retries=" << rdma.lock_wait_retries
      << " lock_timeouts=" << rdma.lock_timeouts
      << " leaf_lock_timeouts=" << rdma.leaf_lock_timeouts
      << " internal_lock_timeouts=" << rdma.internal_lock_timeouts
      << " local_key_lock_acquires=" << rdma.local_key_lock_acquires
      << " local_key_lock_waits=" << rdma.local_key_lock_waits
      << " local_key_lock_wait_yields="
      << rdma.local_key_lock_wait_yields
      << " local_key_lock_publishers=" << rdma.local_key_lock_publishers
      << " local_key_lock_combined=" << rdma.local_key_lock_combined
      << " local_key_lock_hash_conflicts="
      << rdma.local_key_lock_hash_conflicts;
  for (size_t mem_id = 0;
       mem_id < chime_index::ChimeRdmaRuntimeStats::kMaxMemoryNodes;
       ++mem_id) {
    if (rdma.read_ops_by_mn[mem_id] == 0 &&
        rdma.write_ops_by_mn[mem_id] == 0 &&
        rdma.atomic_ops_by_mn[mem_id] == 0 &&
        rdma.record_writes_by_mn[mem_id] == 0) {
      continue;
    }
    out << " mn" << mem_id << "_reads=" << rdma.read_ops_by_mn[mem_id]
        << " mn" << mem_id << "_read_bytes="
        << rdma.read_bytes_by_mn[mem_id]
        << " mn" << mem_id << "_writes=" << rdma.write_ops_by_mn[mem_id]
        << " mn" << mem_id << "_write_bytes="
        << rdma.write_bytes_by_mn[mem_id]
        << " mn" << mem_id << "_atomics="
        << rdma.atomic_ops_by_mn[mem_id]
        << " mn" << mem_id << "_record_writes="
        << rdma.record_writes_by_mn[mem_id]
        << " mn" << mem_id << "_record_write_bytes="
        << rdma.record_write_bytes_by_mn[mem_id];
  }
  out << "\n";
}

void write_stats(std::ostream &out, const std::string &prefix,
                 const std::string &label,
                 const chime_index::ChimeTraceReplayStats &stats) {
  dmindex::replay::print_operation_latency(std::cout, "chime", label, stats.latency_samples);
  if (!prefix.empty()) {
    out << prefix;
  }
  if (!label.empty()) {
    out << "phase=" << label << " ";
  }
  out << "total_ops=" << stats.total_ops
      << " insert_ops=" << stats.insert_ops
      << " read_ops=" << stats.read_ops
      << " update_ops=" << stats.update_ops
      << " delete_ops=" << stats.delete_ops
      << " merge_ops=" << stats.merge_ops
      << " scan_ops=" << stats.scan_ops
      << " failed_writes=" << stats.failed_writes
      << " verified_inserts=" << stats.verified_inserts
      << " missing_inserts=" << stats.missing_inserts
      << " mismatched_inserts=" << stats.mismatched_inserts
      << " verified_updates=" << stats.verified_updates
      << " missing_updates=" << stats.missing_updates
      << " mismatched_updates=" << stats.mismatched_updates
      << " missing_reads=" << stats.missing_reads
      << " mismatched_reads=" << stats.mismatched_reads
      << " scanned_records=" << stats.scanned_records
      << " short_scans=" << stats.short_scans
      << " scan_order_violations=" << stats.scan_order_violations
      << " scan_lower_bound_violations="
      << stats.scan_lower_bound_violations
      << " scan_key_decode_failures=" << stats.scan_key_decode_failures
      << " scan_value_checks=" << stats.scan_value_checks
      << " scan_value_mismatches=" << stats.scan_value_mismatches
      << " range_scan_ops=" << stats.range_scan_ops
      << " range_scanned_records=" << stats.range_scanned_records
      << " range_short_scans=" << stats.range_short_scans
      << " range_scan_boundary_skips="
      << stats.range_scan_boundary_skips
      << " range_order_violations=" << stats.range_order_violations
      << " range_lower_bound_violations="
      << stats.range_lower_bound_violations
      << " range_upper_bound_violations="
      << stats.range_upper_bound_violations
      << " range_key_decode_failures="
      << stats.range_key_decode_failures
      << " range_value_checks=" << stats.range_value_checks
      << " range_value_mismatches="
      << stats.range_value_mismatches << "\n";
  write_rdma_stats(out, prefix, label, stats.rdma_stats);
}

void print_stats(const std::string &label,
                 const chime_index::ChimeTraceReplayStats &stats) {
  write_stats(std::cout, "", label, stats);
  if (!stats.error.empty()) {
    std::cerr << stats.error << "\n";
  }
}

bool check_minimum_counter(const std::string &label, const char *name,
                           uint64_t actual, uint64_t expected) {
  if (expected == 0 || actual >= expected) {
    return true;
  }
  std::cerr << "phase=" << label << " expected " << name << ">=" << expected
            << " but got " << actual << "\n";
  return false;
}

bool validate_replay_coverage(
    const Args &args, const std::string &label,
    const chime_index::ChimeTraceReplayStats &stats) {
  bool ok = true;
  ok = check_minimum_counter(label, "verified_inserts",
                             stats.verified_inserts,
                             args.min_total_verified_inserts) &&
       ok;
  ok = check_minimum_counter(label, "verified_updates",
                             stats.verified_updates,
                             args.min_total_verified_updates) &&
       ok;
  ok = check_minimum_counter(label, "range_scan_ops", stats.range_scan_ops,
                             args.min_total_range_scans) &&
       ok;
  ok = check_minimum_counter(label, "root_entry_reads",
                             stats.rdma_stats.root_entry_reads,
                             args.min_total_root_reads) &&
       ok;
  ok = check_minimum_counter(label, "record_header_reads",
                             stats.rdma_stats.record_batch_header_reads,
                             args.min_total_record_header_reads) &&
       ok;
  ok = check_minimum_counter(label, "leaf_segment_reads",
                             stats.rdma_stats.leaf_segment_reads,
                             args.min_total_leaf_segment_reads) &&
       ok;
  ok = check_minimum_counter(label, "record_batches",
                             stats.rdma_stats.record_batch_calls,
                             args.min_total_record_batches) &&
       ok;
  ok = check_minimum_counter(label, "tree_cache_fills",
                             stats.rdma_stats.tree_cache_fills,
                             args.min_total_tree_cache_fills) &&
       ok;
  ok = check_minimum_counter(label, "idx_cache_fills",
                             stats.rdma_stats.idx_cache_fills,
                             args.min_total_idx_cache_fills) &&
       ok;
  ok = check_minimum_counter(label, "tree_cache_invalidations",
                             stats.rdma_stats.tree_cache_invalidations,
                             args.min_total_tree_cache_invalidations) &&
       ok;
  ok = check_minimum_counter(label, "idx_cache_invalidations",
                             stats.rdma_stats.idx_cache_invalidations,
                             args.min_total_idx_cache_invalidations) &&
       ok;
  ok = check_minimum_counter(label, "range_fallbacks",
                             stats.rdma_stats.range_fallbacks,
                             args.min_total_range_fallbacks) &&
       ok;
  return ok;
}

void write_compute_stats_file(std::ostream &out, const Args &args,
                              const std::string &label,
                              const chime_index::ChimeTraceReplayStats &stats) {
  write_stats(out, "machine_id=" + std::to_string(args.cluster.machine_id) + " ",
              label, stats);
  if (!stats.error.empty()) {
    out << "machine_id=" << args.cluster.machine_id << " phase=" << label
        << " error=" << stats.error << "\n";
  }
}

uint64_t parse_stats_u64(const std::string &value,
                         const std::filesystem::path &path,
                         uint64_t line_no, const std::string &field) {
  try {
    return parse_u64(value.c_str());
  } catch (const std::exception &) {
    throw std::runtime_error("invalid stats value " + field + "=" + value +
                             " at " + path.string() + ":" +
                             std::to_string(line_no));
  }
}

std::pair<uint64_t, uint64_t>
parse_stats_pair(const std::string &value, const std::filesystem::path &path,
                 uint64_t line_no, const std::string &field) {
  const size_t slash = value.find('/');
  if (slash == std::string::npos) {
    throw std::runtime_error("invalid stats pair " + field + "=" + value +
                             " at " + path.string() + ":" +
                             std::to_string(line_no));
  }
  const uint64_t first =
      parse_stats_u64(value.substr(0, slash), path, line_no, field);
  const uint64_t second =
      parse_stats_u64(value.substr(slash + 1), path, line_no, field);
  return {first, second};
}

void add_trace_counter(chime_index::ChimeTraceReplayStats &stats,
                       const std::string &key, uint64_t value) {
  if (key == "total_ops") {
    stats.total_ops += value;
  } else if (key == "insert_ops") {
    stats.insert_ops += value;
  } else if (key == "read_ops") {
    stats.read_ops += value;
  } else if (key == "update_ops") {
    stats.update_ops += value;
  } else if (key == "delete_ops") {
    stats.delete_ops += value;
  } else if (key == "merge_ops") {
    stats.merge_ops += value;
  } else if (key == "scan_ops") {
    stats.scan_ops += value;
  } else if (key == "failed_writes") {
    stats.failed_writes += value;
  } else if (key == "verified_inserts") {
    stats.verified_inserts += value;
  } else if (key == "missing_inserts") {
    stats.missing_inserts += value;
  } else if (key == "mismatched_inserts") {
    stats.mismatched_inserts += value;
  } else if (key == "verified_updates") {
    stats.verified_updates += value;
  } else if (key == "missing_updates") {
    stats.missing_updates += value;
  } else if (key == "mismatched_updates") {
    stats.mismatched_updates += value;
  } else if (key == "missing_reads") {
    stats.missing_reads += value;
  } else if (key == "mismatched_reads") {
    stats.mismatched_reads += value;
  } else if (key == "scanned_records") {
    stats.scanned_records += value;
  } else if (key == "short_scans") {
    stats.short_scans += value;
  } else if (key == "scan_order_violations") {
    stats.scan_order_violations += value;
  } else if (key == "scan_lower_bound_violations") {
    stats.scan_lower_bound_violations += value;
  } else if (key == "scan_key_decode_failures") {
    stats.scan_key_decode_failures += value;
  } else if (key == "scan_value_checks") {
    stats.scan_value_checks += value;
  } else if (key == "scan_value_mismatches") {
    stats.scan_value_mismatches += value;
  } else if (key == "range_scan_ops") {
    stats.range_scan_ops += value;
  } else if (key == "range_scanned_records") {
    stats.range_scanned_records += value;
  } else if (key == "range_short_scans") {
    stats.range_short_scans += value;
  } else if (key == "range_scan_boundary_skips") {
    stats.range_scan_boundary_skips += value;
  } else if (key == "range_order_violations") {
    stats.range_order_violations += value;
  } else if (key == "range_lower_bound_violations") {
    stats.range_lower_bound_violations += value;
  } else if (key == "range_upper_bound_violations") {
    stats.range_upper_bound_violations += value;
  } else if (key == "range_key_decode_failures") {
    stats.range_key_decode_failures += value;
  } else if (key == "range_value_checks") {
    stats.range_value_checks += value;
  } else if (key == "range_value_mismatches") {
    stats.range_value_mismatches += value;
  }
}

void add_rdma_counter(chime_index::ChimeRdmaRuntimeStats &rdma,
                      const std::string &key, uint64_t value) {
  if (key.rfind("mn", 0) == 0) {
    size_t pos = 2;
    size_t mem_id = 0;
    while (pos < key.size() && key[pos] >= '0' && key[pos] <= '9') {
      mem_id = mem_id * 10 + static_cast<size_t>(key[pos] - '0');
      ++pos;
    }
    if (pos == 2 || pos >= key.size() || key[pos] != '_' ||
        mem_id >= chime_index::ChimeRdmaRuntimeStats::kMaxMemoryNodes) {
      return;
    }

    const std::string_view suffix(key.data() + pos + 1,
                                  key.size() - pos - 1);
    if (suffix == "reads") {
      rdma.read_ops_by_mn[mem_id] += value;
    } else if (suffix == "read_bytes") {
      rdma.read_bytes_by_mn[mem_id] += value;
    } else if (suffix == "writes") {
      rdma.write_ops_by_mn[mem_id] += value;
    } else if (suffix == "write_bytes") {
      rdma.write_bytes_by_mn[mem_id] += value;
    } else if (suffix == "atomics") {
      rdma.atomic_ops_by_mn[mem_id] += value;
    } else if (suffix == "record_writes") {
      rdma.record_writes_by_mn[mem_id] += value;
    } else if (suffix == "record_write_bytes") {
      rdma.record_write_bytes_by_mn[mem_id] += value;
    }
  } else if (key == "read_completion_groups") {
    rdma.read_completion_groups += value;
  } else if (key == "write_completion_groups") {
    rdma.write_completion_groups += value;
  } else if (key == "atomic_completion_groups") {
    rdma.atomic_completion_groups += value;
  } else if (key == "dependent_address_stages") {
    rdma.dependent_address_stages += value;
  } else if (key == "root_entry_reads") {
    rdma.root_entry_reads += value;
  } else if (key == "leaf_page_reads") {
    rdma.leaf_page_reads += value;
  } else if (key == "leaf_page_retries") {
    rdma.leaf_page_decode_retries += value;
  } else if (key == "leaf_page_failures") {
    rdma.leaf_page_decode_failures += value;
  } else if (key == "internal_page_reads") {
    rdma.internal_page_reads += value;
  } else if (key == "internal_page_retries") {
    rdma.internal_page_decode_retries += value;
  } else if (key == "internal_page_failures") {
    rdma.internal_page_decode_failures += value;
  } else if (key == "leaf_segment_reads") {
    rdma.leaf_segment_reads += value;
  } else if (key == "leaf_segment_segments") {
    rdma.leaf_segment_read_segments += value;
  } else if (key == "leaf_segment_prefix_reads") {
    rdma.leaf_segment_prefix_reads += value;
  } else if (key == "leaf_segment_prefix_bytes") {
    rdma.leaf_segment_prefix_bytes += value;
  } else if (key == "leaf_segment_failures") {
    rdma.leaf_segment_decode_failures += value;
  } else if (key == "doorbell_batches") {
    rdma.doorbell_read_batches += value;
  } else if (key == "doorbell_ops") {
    rdma.doorbell_read_ops += value;
  } else if (key == "doorbell_read_bytes") {
    rdma.doorbell_read_bytes += value;
  } else if (key == "doorbell_write_batches") {
    rdma.doorbell_write_batches += value;
  } else if (key == "doorbell_write_ops") {
    rdma.doorbell_write_ops += value;
  } else if (key == "doorbell_write_bytes") {
    rdma.doorbell_write_bytes += value;
  } else if (key == "leaf_page_writes") {
    rdma.leaf_page_writes += value;
  } else if (key == "leaf_segment_write_batches") {
    rdma.leaf_segment_write_batches += value;
  } else if (key == "leaf_segment_write_ops") {
    rdma.leaf_segment_write_ops += value;
  } else if (key == "internal_page_writes") {
    rdma.internal_page_writes += value;
  } else if (key == "record_writes") {
    rdma.record_writes += value;
  } else if (key == "record_write_bytes") {
    rdma.record_write_bytes += value;
  } else if (key == "unlock_writes") {
    rdma.unlock_writes += value;
  } else if (key == "root_entry_cas_attempts") {
    rdma.root_entry_cas_attempts += value;
  } else if (key == "root_entry_cas_successes") {
    rdma.root_entry_cas_successes += value;
  } else if (key == "record_batches") {
    rdma.record_batch_calls += value;
  } else if (key == "record_batch_records") {
    rdma.record_batch_records += value;
  } else if (key == "record_header_reads") {
    rdma.record_batch_header_reads += value;
  } else if (key == "record_full_reads") {
    rdma.record_batch_full_reads += value;
  } else if (key == "candidate_record_reads") {
    rdma.candidate_record_reads += value;
  } else if (key == "leaf_fence_record_reads") {
    rdma.leaf_fence_record_reads += value;
  } else if (key == "max_key_record_reads") {
    rdma.max_key_record_reads += value;
  } else if (key == "batched_key_record_reads") {
    rdma.batched_key_record_reads += value;
  } else if (key == "leaf_value_record_reads") {
    rdma.leaf_value_record_reads += value;
  } else if (key == "other_record_reads") {
    rdma.other_record_reads += value;
  } else if (key == "record_rereads") {
    rdma.record_batch_rereads += value;
  } else if (key == "record_key_batches") {
    rdma.record_key_batch_calls += value;
  } else if (key == "record_key_batch_records") {
    rdma.record_key_batch_records += value;
  } else if (key == "record_key_prefix_reads") {
    rdma.record_key_prefix_reads += value;
  } else if (key == "record_key_prefix_bytes") {
    rdma.record_key_prefix_bytes += value;
  } else if (key == "record_key_full_records") {
    rdma.record_key_full_records += value;
  } else if (key == "record_key_reads") {
    rdma.record_key_reads += value;
  } else if (key == "record_key_bytes") {
    rdma.record_key_bytes += value;
  } else if (key == "leaf_hash_checks") {
    rdma.leaf_hash_checks += value;
  } else if (key == "leaf_hash_rejects") {
    rdma.leaf_hash_rejects += value;
  } else if (key == "tree_cache_lookup_calls") {
    rdma.tree_cache_lookup_calls += value;
  } else if (key == "tree_cache_lookup_ns") {
    rdma.tree_cache_lookup_ns += value;
  } else if (key == "tree_cache_fills") {
    rdma.tree_cache_fills += value;
  } else if (key == "tree_cache_invalidations") {
    rdma.tree_cache_invalidations += value;
  } else if (key == "tree_cache_stale_internal_fences") {
    rdma.tree_cache_stale_internal_fences += value;
  } else if (key == "tree_cache_leaf_parent_refreshes") {
    rdma.tree_cache_leaf_parent_refreshes += value;
  } else if (key == "tree_cache_leaf_parent_refresh_routes") {
    rdma.tree_cache_leaf_parent_refresh_routes += value;
  } else if (key == "tree_cache_leaf_parent_refresh_same_child") {
    rdma.tree_cache_leaf_parent_refresh_same_child += value;
  } else if (key == "tree_cache_leaf_parent_refresh_failures") {
    rdma.tree_cache_leaf_parent_refresh_failures += value;
  } else if (key == "tree_range_misses") {
    rdma.tree_cache_range_misses += value;
  } else if (key == "idx_cache_lookup_calls") {
    rdma.idx_cache_lookup_calls += value;
  } else if (key == "idx_cache_lookup_ns") {
    rdma.idx_cache_lookup_ns += value;
  } else if (key == "idx_cache_misses") {
    rdma.idx_cache_misses += value;
  } else if (key == "idx_cache_stale") {
    rdma.idx_cache_stale_hits += value;
  } else if (key == "idx_cache_fills") {
    rdma.idx_cache_fills += value;
  } else if (key == "idx_cache_invalidations") {
    rdma.idx_cache_invalidations += value;
  } else if (key == "range_hint_leaf_reads") {
    rdma.range_hint_leaf_reads += value;
  } else if (key == "range_hint_leaf_segments") {
    rdma.range_hint_leaf_segments += value;
  } else if (key == "exact_probe_keys") {
    rdma.range_exact_probe_keys += value;
  } else if (key == "exact_probe_retries") {
    rdma.range_exact_probe_retries += value;
  } else if (key == "range_fallbacks") {
    rdma.range_fallbacks += value;
  } else if (key == "range_stale_fallbacks") {
    rdma.range_stale_fallbacks += value;
  } else if (key == "put_attempts") {
    rdma.put_attempts += value;
  } else if (key == "put_retries") {
    rdma.put_retries += value;
  } else if (key == "leaf_sibling_follows") {
    rdma.leaf_path_sibling_follows += value;
  } else if (key == "internal_sibling_follows") {
    rdma.internal_path_sibling_follows += value;
  } else if (key == "leaf_fence_misses") {
    rdma.leaf_fence_misses += value;
  } else if (key == "internal_fence_misses") {
    rdma.internal_fence_misses += value;
  } else if (key == "lock_successes") {
    rdma.lock_successes += value;
  } else if (key == "lock_attempts") {
    rdma.lock_attempts += value;
  } else if (key == "lock_wait_retries") {
    rdma.lock_wait_retries += value;
  } else if (key == "lock_timeouts") {
    rdma.lock_timeouts += value;
  } else if (key == "leaf_lock_timeouts") {
    rdma.leaf_lock_timeouts += value;
  } else if (key == "internal_lock_timeouts") {
    rdma.internal_lock_timeouts += value;
  } else if (key == "local_key_lock_acquires") {
    rdma.local_key_lock_acquires += value;
  } else if (key == "local_key_lock_waits") {
    rdma.local_key_lock_waits += value;
  } else if (key == "local_key_lock_wait_yields") {
    rdma.local_key_lock_wait_yields += value;
  } else if (key == "local_key_lock_publishers") {
    rdma.local_key_lock_publishers += value;
  } else if (key == "local_key_lock_combined") {
    rdma.local_key_lock_combined += value;
  } else if (key == "local_key_lock_hash_conflicts") {
    rdma.local_key_lock_hash_conflicts += value;
  }
}

void add_rdma_pair(chime_index::ChimeRdmaRuntimeStats &rdma,
                   const std::string &key, uint64_t first,
                   uint64_t second) {
  if (key == "tree_cache_hits") {
    rdma.tree_cache_hits += first;
    rdma.tree_cache_searches += second;
  } else if (key == "tree_range_hits") {
    rdma.tree_cache_range_hits += first;
    rdma.tree_cache_range_searches += second;
  } else if (key == "idx_cache_hits") {
    rdma.idx_cache_hits += first;
    rdma.idx_cache_searches += second;
  }
}

int summarize_stats_files(const Args &args) {
  const std::vector<std::filesystem::path> &paths = args.stats_inputs;
  if (paths.empty()) {
    std::cerr << "--summarize-stats requires at least one stats file\n";
    return 2;
  }

  std::map<std::string, chime_index::ChimeTraceReplayStats> aggregate;
  std::vector<std::string> phase_order;
  bool parse_failed = false;

  auto stats_for_phase = [&](const std::string &phase)
      -> chime_index::ChimeTraceReplayStats & {
    auto [it, inserted] = aggregate.try_emplace(phase);
    if (inserted) {
      phase_order.push_back(phase);
    }
    return it->second;
  };

  for (const std::filesystem::path &path : paths) {
    std::ifstream input(path);
    if (!input) {
      std::cerr << "failed to open stats file " << path << "\n";
      return 2;
    }

    std::string line;
    uint64_t line_no = 0;
    while (std::getline(input, line)) {
      ++line_no;
      if (line.empty()) {
        continue;
      }

      std::stringstream stream(line);
      std::vector<std::string> tokens;
      std::string token;
      std::string phase;
      bool rdma_line = false;
      bool error_line = false;
      while (stream >> token) {
        tokens.push_back(token);
        if (token == "rdma_stats") {
          rdma_line = true;
        } else if (token.rfind("phase=", 0) == 0) {
          phase = token.substr(6);
        } else if (token.rfind("error=", 0) == 0) {
          error_line = true;
        }
      }

      if (phase.empty()) {
        std::cerr << "missing phase in stats file " << path << ":" << line_no
                  << "\n";
        parse_failed = true;
        continue;
      }

      chime_index::ChimeTraceReplayStats &stats = stats_for_phase(phase);
      if (error_line) {
        if (stats.error.empty()) {
          stats.error = line;
        }
        continue;
      }

      for (const std::string &item : tokens) {
        if (item == "rdma_stats") {
          continue;
        }
        const size_t eq = item.find('=');
        if (eq == std::string::npos) {
          continue;
        }
        const std::string key = item.substr(0, eq);
        const std::string value = item.substr(eq + 1);
        if (key == "machine_id" || key == "phase") {
          continue;
        }

        try {
          if (rdma_line &&
              (key == "tree_cache_hits" || key == "tree_range_hits" ||
               key == "idx_cache_hits")) {
            auto [first, second] = parse_stats_pair(value, path, line_no, key);
            add_rdma_pair(stats.rdma_stats, key, first, second);
          } else {
            const uint64_t parsed =
                parse_stats_u64(value, path, line_no, key);
            if (rdma_line) {
              add_rdma_counter(stats.rdma_stats, key, parsed);
            } else {
              add_trace_counter(stats, key, parsed);
            }
          }
        } catch (const std::exception &e) {
          std::cerr << e.what() << "\n";
          parse_failed = true;
        }
      }
    }
  }

  bool ok = !parse_failed;
  for (const std::string &phase : phase_order) {
    const chime_index::ChimeTraceReplayStats &stats = aggregate.at(phase);
    print_stats(phase, stats);
    ok = ok && stats.ok();
  }
  if (!aggregate.empty()) {
    const auto total_it = aggregate.find("total");
    chime_index::ChimeTraceReplayStats coverage_total;
    std::string coverage_label;
    if (total_it != aggregate.end()) {
      coverage_total = total_it->second;
      coverage_label = "total";
    } else {
      for (const std::string &phase : phase_order) {
        coverage_total.merge(aggregate.at(phase));
      }
      coverage_label = "aggregate";
    }
    ok = validate_replay_coverage(args, coverage_label, coverage_total) && ok;
  }
  return ok ? 0 : 1;
}

int run_compute_node(const Args &args) {
  if (args.cluster.num_compute > 1 && args.run_epoch == 0) {
    std::cerr << "multi-CN CHIME requires a shared non-zero --run-epoch\n";
    return 2;
  }
  if (args.coordination_timeout_seconds == 0) {
    std::cerr << "--coord-timeout-seconds must be nonzero\n";
    return 2;
  }
  if (args.cluster.buffer_mb_per_coro == 0) {
    std::cerr << "--buf-mb must be positive on compute node\n";
    return 2;
  }
  // aiordma reserves max_coro <= 8 for workers without a coroutine table.
  // A replay client always issues coroutine RDMA operations, so accepting that
  // configuration would make the first connection-cache read dereference a
  // null coroutine table.
  if (args.cluster.max_coro <= 8) {
    std::cerr << "--max-coro must be greater than 8 on compute node\n";
    return 2;
  }
  if (args.fixed_key_size != 0) {
    if (ycsb_trace::is_dictionary_key_mode(args.key_mode)) {
      std::cerr << "--key-size must be 0 for dictionary-backed keys\n";
      return 2;
    }
    if (ycsb_trace::is_big_endian_u64_key_mode(args.key_mode) ||
        ycsb_trace::is_big_endian_u64_tail_key_mode(args.key_mode) ||
        ycsb_trace::is_binary_u64_le_key_mode(args.key_mode)) {
      if (args.fixed_key_size < sizeof(uint64_t)) {
        std::cerr << "--key-size must be at least 8 for fixed binary keys\n";
        return 2;
      }
    } else if (ycsb_trace::is_u64_key_mode(args.key_mode) &&
               args.fixed_key_size != sizeof(uint64_t)) {
      std::cerr << "--key-size must be 8 for logical_u64\n";
      return 2;
    }
  }

  std::cout << "trace_value_size="
            << (args.fixed_value_len == 0
                    ? std::string("trace")
                    : std::to_string(args.fixed_value_len))
            << "\n";

  // Pin the initializing thread before any large first-touch allocation.
  // RdmaClusterClient registers its local MR in this thread, while replay
  // workers are pinned starting at cpu_start.  Delaying this bind can place
  // the MR and shared caches on a different NUMA node from every worker.
  if (args.cpu_start >= 0) {
    bind_core(args.cpu_start);
  }

  const std::vector<ReplayPhase> phases = replay_phases(args);
  if (phases.empty()) {
    std::cerr << "--trace-root or --load-trace-root/--run-trace-root is "
                 "required on compute node\n";
    usage("test_chime_rdma_replay_trace");
    return 2;
  }
  for (const ReplayPhase &phase : phases) {
    if (!validate_trace_files(args, phase)) {
      return 2;
    }
  }

  std::ofstream stats_file;
  if (!args.stats_file.empty()) {
    const std::filesystem::path parent = args.stats_file.parent_path();
    if (!parent.empty()) {
      std::filesystem::create_directories(parent);
    }
    stats_file.open(args.stats_file,
                    std::ios::out | std::ios::trunc);
    if (!stats_file) {
      std::cerr << "failed to open stats file " << args.stats_file << "\n";
      return 2;
    }
  }

  print_compute_progress(args, "connecting CHIME RDMA cluster client");
  mart_rdma::RdmaClusterClient cluster(args.cluster,
                                       mart_rdma::RdmaIndexKind::Chime);
  dmindex::replay::official_e::MartRun e_run;
  dmindex::replay::official_e::initialize_mart_state(e_run, cluster, args.official_e);
  uint64_t e_load_ops = 0;
  print_compute_progress(args, "connected CHIME RDMA cluster client");

  chime_index::ChimeRdmaOptions chime_options;
  chime_options.max_operation_retry = args.max_retry;
  chime_options.max_lock_retry = args.max_lock_retry;
  chime_options.lock_retry_yield_us = args.lock_retry_yield_us;
  chime_options.initialize_root = args.initialize_root;
  chime_options.ready_epoch = START_PTR + sizeof(uint64_t);
  chime_options.run_epoch = args.run_epoch;
  chime_options.coordination_timeout_seconds =
      args.coordination_timeout_seconds;
  chime_options.phase_barrier_mode = args.phase_barrier_mode;
  chime_options.barrier_participants =
      args.phase_barrier_mode ==
              chime_index::ChimePhaseBarrierMode::ComputeNodeEpochFaa
          ? args.cluster.num_compute
          : 0;
  chime_options.barrier_yield_us =
      args.phase_barrier_mode ==
              chime_index::ChimePhaseBarrierMode::CoroutineTicket
          ? 0
          : 100;
  chime_options.use_masked_lock_cas = args.use_masked_lock_cas;
  chime_options.lock_use_back_conn = args.lock_use_back_conn;
  chime_options.tree_cache_capacity = args.tree_cache_capacity;
  chime_options.idx_cache_capacity = args.idx_cache_capacity;
  chime_options.tree_cache_level1_only = args.tree_cache_level1_only;
  chime_options.tree_cache_leaf_parent_refresh =
      args.tree_cache_leaf_parent_refresh;
  chime_options.enable_cache_latency_stats = args.cache_latency_stats;
  chime_options.allow_inline_payload = args.allow_inline_payload;
  std::cout<<"chime_payload_layout inline_allowed="<<args.allow_inline_payload<<" fence_key_inline_unchanged=1\n";
  chime_options.track_page_allocations =
      args.page_allocation_ledger_postmortem;
  chime_options.track_invalid_references =
      args.page_allocation_ledger_postmortem;
  chime_options.enable_leaf_hash_filter = args.leaf_hash_filter;
  chime_options.debug_put_stages = args.debug_put_stages;
  std::cout << "leaf_hash_filter=" << (args.leaf_hash_filter ? 1 : 0)
            << "\n";
  std::cout << "lock_retry_yield_us=" << args.lock_retry_yield_us << "\n";
  std::cout << "local_key_lock_slots=" << args.local_key_lock_slots << "\n";
  std::cout << "local_coordination_mode="
            << (args.local_key_lock_slots == 0
                    ? "off"
                    : "whole_put_exact_key_write_group")
            << "\n";

  std::unique_ptr<chime_index::ChimeRdmaCacheBudget> cache_budget;
  std::unique_ptr<chime_index::ChimeRdmaIdxCache> idx_cache;
  std::unique_ptr<chime_index::ChimeRdmaTreeCache> tree_cache;
  std::unique_ptr<chime_index::ChimeRdmaDirectLeafSlotCache>
      direct_leaf_slot_cache;
  std::unique_ptr<dmindex::cache::LastLevelSlotSnapshotCache>
      common_slot_snapshot_cache;
  uint64_t configured_total_cache_bytes = 0;
  if (args.common_slot_snapshot_cache_mb != 0) {
    if (args.direct_leaf_slot_cache_mb != 0) {
      throw std::runtime_error(
          "common and direct LeafSlot caches are mutually exclusive");
    }
    const size_t total_bytes = static_cast<size_t>(args.cache_budget_mb) << 20;
    const size_t common_bytes =
        static_cast<size_t>(args.common_slot_snapshot_cache_mb) << 20;
    if (total_bytes == 0 || common_bytes >= total_bytes) {
      throw std::runtime_error(
          "common SlotSnapshot requires cache-budget-mb greater than its share");
    }
    configured_total_cache_bytes = total_bytes;
    common_slot_snapshot_cache =
        std::make_unique<dmindex::cache::LastLevelSlotSnapshotCache>(
            common_bytes, args.cache_latency_stats);
    cache_budget = std::make_unique<chime_index::ChimeRdmaCacheBudget>(
        total_bytes - common_bytes);
    idx_cache = std::make_unique<chime_index::ChimeRdmaIdxCache>(0);
    tree_cache = std::make_unique<chime_index::ChimeRdmaTreeCache>(
        cache_budget.get());
  } else if (args.direct_leaf_slot_cache_mb != 0) {
    const size_t direct_bytes =
        static_cast<size_t>(args.direct_leaf_slot_cache_mb) << 20;
    direct_leaf_slot_cache =
        std::make_unique<chime_index::ChimeRdmaDirectLeafSlotCache>(
            direct_bytes);
    tree_cache = std::make_unique<chime_index::ChimeRdmaTreeCache>(0);
    idx_cache = std::make_unique<chime_index::ChimeRdmaIdxCache>(0);
    configured_total_cache_bytes = direct_bytes;
  } else if (args.cache_budget_mb != 0) {
    const size_t total_bytes = static_cast<size_t>(args.cache_budget_mb) << 20;
    cache_budget =
        std::make_unique<chime_index::ChimeRdmaCacheBudget>(total_bytes);
    const size_t idx_bytes =
        total_bytes * static_cast<size_t>(args.idx_cache_percent) / 100;
    // IdxCache reserves its policy share in logical fingerprint-entry bytes;
    // TreeCache consumes the remaining logical internal-entry content bytes.
    idx_cache = std::make_unique<chime_index::ChimeRdmaIdxCache>(
        idx_bytes, cache_budget.get());
    tree_cache = std::make_unique<chime_index::ChimeRdmaTreeCache>(
        cache_budget.get());
    configured_total_cache_bytes = total_bytes;
  } else {
    tree_cache = std::make_unique<chime_index::ChimeRdmaTreeCache>(
        args.tree_cache_capacity);
    idx_cache = std::make_unique<chime_index::ChimeRdmaIdxCache>(
        args.idx_cache_capacity);
  }

  std::unique_ptr<chime_index::ChimeLocalKeyLockTable> local_key_locks;
  if (args.local_key_lock_slots != 0) {
    local_key_locks =
        std::make_unique<chime_index::ChimeLocalKeyLockTable>(
            args.local_key_lock_slots);
  }

  std::vector<std::unique_ptr<chime_index::ChimeRdmaClient>> clients;
  clients.reserve(args.cluster.source_count());
  for (uint64_t thread_id = 0; thread_id < args.cluster.threads; ++thread_id) {
    for (uint64_t coro_id = 0; coro_id < args.cluster.coros_per_thread;
         ++coro_id) {
      const mart_rdma::RdmaCoroId id = cluster.coro_id(thread_id, coro_id);
      clients.emplace_back(std::make_unique<chime_index::ChimeRdmaClient>(
          to_chime_id(id), cluster.worker(thread_id),
          cluster.context(thread_id), cluster.buffer_alloc(id.source_id),
          cluster.remote_alloc(id.source_id), chime_options, tree_cache.get(),
          idx_cache.get(), direct_leaf_slot_cache.get(),
          local_key_locks.get(), nullptr, common_slot_snapshot_cache.get()));
    }
  }
  if (args.page_allocation_ledger_postmortem) {
    if (clients.size() > g_chime_postmortem_clients.size()) {
      throw std::runtime_error("CHIME postmortem client registry overflow");
    }
    g_chime_postmortem_clients.fill(nullptr);
    g_chime_postmortem_client_count = clients.size();
    for (size_t i = 0; i < clients.size(); ++i) {
      g_chime_postmortem_clients[i] = clients[i].get();
    }
  }

  const auto publish_coordination_failure = [&]() noexcept {
    if (clients.empty()) {
      return;
    }
    try {
      cluster.worker(0)->run(clients[0]->publish_coordination_failure());
    } catch (...) {
      // The original error remains authoritative. Peers still have their
      // bounded timeout if this QP can no longer publish the failure epoch.
    }
  };

  if (!clients.empty()) {
    print_compute_progress(
        args, args.cluster.machine_id == 0
                  ? "initializing CHIME RDMA root"
                  : "waiting for CHIME RDMA run epoch");
    try {
      cluster.worker(0)->run(clients[0]->init());
    } catch (...) {
      publish_coordination_failure();
      throw;
    }
    print_compute_progress(
        args, args.cluster.machine_id == 0
                  ? "initialized CHIME RDMA root"
                  : "observed CHIME RDMA run epoch");
  }

  chime_index::ChimeTraceReplayStats aggregate;
  bool cold_cache_reset_done = false;
  for (ReplayPhase phase : phases) {
    if (phase.query_verification) phase.exact_scan_records=args.exact_scan_global_records ? args.exact_scan_global_records : aggregate.insert_ops;
    if (phase.label != "load" && args.clear_local_caches_before_run &&
        !cold_cache_reset_done) {
      const auto tree_reset = tree_cache->reset_quiescent(true);
      if (!tree_reset.reset || tree_reset.nonquiescent ||
          tree_reset.external_refs) {
        throw std::runtime_error("CHIME cold-query TreeCache reset failed");
      }
      idx_cache->clear_quiescent();
      if (direct_leaf_slot_cache != nullptr) {
        direct_leaf_slot_cache->clear_quiescent();
      }
      if (common_slot_snapshot_cache != nullptr) {
        common_slot_snapshot_cache->clear_quiescent();
      }
      cold_cache_reset_done = true;
      std::cout << "chime_cold_query_cache_reset tree_entries="
                << tree_cache->valid_size()
                << " tree_used_bytes=" << tree_cache->used_bytes()
                << " idx_entries=" << idx_cache->valid_size()
                << " idx_used_bytes=" << idx_cache->used_bytes()
                << " direct_entries="
                << (direct_leaf_slot_cache == nullptr
                        ? 0
                        : direct_leaf_slot_cache->valid_size())
                << " direct_used_bytes="
                << (direct_leaf_slot_cache == nullptr
                        ? 0
                        : direct_leaf_slot_cache->used_bytes())
                << " common_entries="
                << (common_slot_snapshot_cache == nullptr
                        ? 0
                        : common_slot_snapshot_cache->valid_size())
                << " common_used_bytes="
                << (common_slot_snapshot_cache == nullptr
                        ? 0
                        : common_slot_snapshot_cache->used_bytes())
                << "\n";
    }
    const auto phase_stage =
        phase.label == "load" ? mart_rdma::CoordinationStage::Load
                              : mart_rdma::CoordinationStage::Run;
    for (const auto &client : clients) {
      client->set_coordination_stage(phase_stage);
    }
    print_compute_progress(args, "starting phase=" + phase.label);
    if(phase.label=="run"||phase.label=="run_verify")std::cout<<"query_window index=chime phase="<<phase.label<<" input="<<phase.trace_root.string()<<" prepare="<<phase.prepare_query<<" verified="<<phase.query_verification<<"\n";
    idx_cache->set_maintenance_enabled(phase.idx_cache_maintenance);
    std::cout << "idx_cache_maintenance phase=" << phase.label
              << " enabled=" << (phase.idx_cache_maintenance ? 1 : 0)
              << "\n";
    if (phase.prepare_query || phase.official_e_run) {
      if (!phase.official_e_run && (direct_leaf_slot_cache || common_slot_snapshot_cache))
        throw std::runtime_error("independent CHIME gate requires Tree/Idx profile");
      if (direct_leaf_slot_cache)
        direct_leaf_slot_cache->clear_quiescent();
      if (common_slot_snapshot_cache)
        common_slot_snapshot_cache->clear_quiescent();
      const auto reset=tree_cache->reset_quiescent(true);
      if (!reset.reset || reset.nonquiescent || reset.external_refs)
        throw std::runtime_error("CHIME query content reset failed");
      idx_cache->clear_quiescent();idx_cache->set_maintenance_enabled(true);
      if (phase.official_e_run) {
        std::cout<<"query_cache_prepare next_phase="<<phase.label<<" timed=0 policy=cold resident=0\n";
      } else {
      for (auto &client:clients) client->set_coordination_stage(mart_rdma::CoordinationStage::Verify);
      ReplayPhase warm;warm.label="query_prepare";warm.trace_root=args.load_trace_root;
      warm.max_ops=args.load_max_ops ? args.load_max_ops : args.max_ops;warm.verify_inserts=true;
      const auto checked=run_verify_phase(args,warm,cluster,clients);
      if (!checked.error.empty() || checked.missing_inserts || checked.mismatched_inserts ||
          checked.verified_inserts!=aggregate.insert_ops)
        throw std::runtime_error("CHIME query preparation full Load verification failed");
      std::cout << "query_cache_prepare next_phase=" << phase.label
                << " timed=0 policy=clear-content-then-full-load-verify verified="
                << checked.verified_inserts << "\n";
      for (auto &client:clients) client->set_coordination_stage(
          phase.query_verification ? mart_rdma::CoordinationStage::Verify : mart_rdma::CoordinationStage::Run);
      }
    }
    try {
      run_phase_barrier(args, cluster, clients, ChimeBarrierAction::Start);
    } catch (...) {
      publish_coordination_failure();
      throw;
    }
    const uint64_t barrier_participants =
        args.phase_barrier_mode ==
                chime_index::ChimePhaseBarrierMode::CoroutineTicket
            ? args.cluster.num_compute * args.cluster.source_count()
            : args.cluster.num_compute;
    std::cout << "phase_barrier phase=" << phase.label
              << " action=start mode="
              << phase_barrier_mode_name(args.phase_barrier_mode)
              << " participants=" << barrier_participants << "\n";
    const auto phase_start = std::chrono::steady_clock::now();
    const auto common_latency_before = common_slot_snapshot_cache
        ? common_slot_snapshot_cache->latency_stats()
        : dmindex::cache::SlotSnapshotCacheLatencyStats{};
    const std::clock_t phase_cpu_start = std::clock();
    std::vector<uint64_t> stream_completion_ops;
    chime_index::ChimeTraceReplayStats phase_stats =
        run_replay_phase(args, phase, cluster, clients,
                         &stream_completion_ops,phase.official_e_run?&e_run:nullptr);
    const std::clock_t phase_cpu_end = std::clock();
    const auto phase_end = std::chrono::steady_clock::now();
    print_native_stream_completions(phase.label, stream_completion_ops);
    const double elapsed_seconds =
        std::chrono::duration<double>(phase_end - phase_start).count();
    const double ops_per_second =
        elapsed_seconds > 0.0
            ? static_cast<double>(phase_stats.total_ops) / elapsed_seconds
            : 0.0;
    std::cout << "phase_timing phase=" << phase.label
              << " elapsed_seconds=" << elapsed_seconds
              << " ops_per_second=" << ops_per_second << "\n";
    const double phase_cpu_seconds =
        static_cast<double>(phase_cpu_end - phase_cpu_start) /
        static_cast<double>(CLOCKS_PER_SEC);
    std::cout << "phase_cpu phase=" << phase.label
              << " cpu_seconds=" << phase_cpu_seconds
              << " cpu_ns_per_op="
              << (phase_stats.total_ops == 0
                      ? 0.0
                      : phase_cpu_seconds * 1e9 /
                            static_cast<double>(phase_stats.total_ops))
              << " average_cores="
              << phase_cpu_seconds / std::max(elapsed_seconds, 1e-9)
              << "\n";
    print_stats(phase.label, phase_stats);
    if(phase.label=="load"&&!args.allow_inline_payload){if(phase_stats.rdma_stats.record_writes!=phase_stats.insert_ops)throw std::runtime_error("external CHIME Load record allocation count mismatch");std::cout<<"chime_external_layout_check records="<<phase_stats.rdma_stats.record_writes<<" insert_ops="<<phase_stats.insert_ops<<" status=PASS\n";}
    if (common_slot_snapshot_cache)
      common_slot_snapshot_cache->print_latency_delta(
          std::cout, phase.label, common_latency_before);

    if (phase.verify_inserts || phase.verify_updates) {
      for (const auto &client : clients) {
        client->set_coordination_stage(
            mart_rdma::CoordinationStage::Verify);
      }
      const auto verify_start = std::chrono::steady_clock::now();
      chime_index::ChimeTraceReplayStats verify_stats =
          run_verify_phase(args, phase, cluster, clients);
      const auto verify_end = std::chrono::steady_clock::now();
      const double verify_seconds =
          std::chrono::duration<double>(verify_end - verify_start).count();
      const double verify_ops_per_second =
          verify_seconds > 0.0
              ? static_cast<double>(verify_stats.total_ops) / verify_seconds
              : 0.0;
      const std::string verify_label =
          phase.label.empty() ? "verify" : phase.label + "_verify";
      std::cout << "phase_timing phase=" << verify_label
                << " elapsed_seconds=" << verify_seconds
                << " ops_per_second=" << verify_ops_per_second << "\n";
      print_stats(verify_label, verify_stats);
      merge_verification_stats(phase_stats, verify_stats);
    }
    if (args.official_e.enabled() && phase.label=="load") {
      dmindex::replay::official_e::require(phase_stats.ok() &&
          phase_stats.verified_inserts==phase_stats.insert_ops,"Official E CHIME Load readback");
      e_load_ops=phase_stats.insert_ops;
    }
    try {
      run_phase_barrier(args, cluster, clients, ChimeBarrierAction::Stop);
    } catch (...) {
      publish_coordination_failure();
      throw;
    }
    std::cout << "phase_barrier phase=" << phase.label
              << " action=stop mode="
              << phase_barrier_mode_name(args.phase_barrier_mode)
              << " participants=" << barrier_participants << "\n";
    std::cout << "cache_footprint phase=" << phase.label
              << " tree_capacity_entries=" << tree_cache->capacity()
              << " tree_valid_entries=" << tree_cache->valid_size()
              << " tree_used_bytes=" << tree_cache->used_bytes()
              << " tree_allocated_bytes=" << tree_cache->allocated_bytes()
              << " idx_capacity_entries=" << idx_cache->capacity()
              << " idx_valid_entries=" << idx_cache->valid_size()
              << " idx_used_bytes=" << idx_cache->used_bytes()
              << " idx_reserved_bytes=" << idx_cache->reserved_bytes()
              << " idx_allocated_bytes=" << idx_cache->allocated_bytes()
              << " direct_capacity_entries="
              << (direct_leaf_slot_cache == nullptr
                      ? 0
                      : direct_leaf_slot_cache->capacity())
              << " direct_valid_entries="
              << (direct_leaf_slot_cache == nullptr
                      ? 0
                      : direct_leaf_slot_cache->valid_size())
              << " direct_used_bytes="
              << (direct_leaf_slot_cache == nullptr
                      ? 0
                      : direct_leaf_slot_cache->used_bytes())
              << " direct_allocated_bytes="
              << (direct_leaf_slot_cache == nullptr
                      ? 0
                      : direct_leaf_slot_cache->allocated_bytes())
              << " common_capacity_entries="
              << (common_slot_snapshot_cache == nullptr
                      ? 0
                      : common_slot_snapshot_cache->capacity())
              << " common_valid_entries="
              << (common_slot_snapshot_cache == nullptr
                      ? 0
                      : common_slot_snapshot_cache->valid_size())
              << " common_used_bytes="
              << (common_slot_snapshot_cache == nullptr
                      ? 0
                      : common_slot_snapshot_cache->used_bytes())
              << " common_allocated_bytes="
              << (common_slot_snapshot_cache == nullptr
                      ? 0
                      : common_slot_snapshot_cache->allocated_bytes())
              << " total_used_bytes="
              << (tree_cache->used_bytes() + idx_cache->used_bytes() +
                  (direct_leaf_slot_cache == nullptr
                       ? 0
                       : direct_leaf_slot_cache->used_bytes()) +
                  (common_slot_snapshot_cache == nullptr
                       ? 0
                       : common_slot_snapshot_cache->used_bytes()))
              << " total_reserved_bytes="
              << (tree_cache->used_bytes() + idx_cache->reserved_bytes() +
                  (direct_leaf_slot_cache == nullptr
                       ? 0
                       : direct_leaf_slot_cache->allocated_bytes()) +
                  (common_slot_snapshot_cache == nullptr
                       ? 0
                       : common_slot_snapshot_cache->allocated_bytes()))
              << " total_budget_bytes="
              << configured_total_cache_bytes
              << "\n";
    if (stats_file) {
      write_compute_stats_file(stats_file, args, phase.label, phase_stats);
    }
    aggregate.merge(phase_stats);
    print_compute_progress(args, "finished phase=" + phase.label);
  }
  if (args.official_e.enabled()) {
    ReplayPhase final_phase;
    final_phase.label="e_verify_final";
    final_phase.query_verification=true;
    e_run.final_verify=true;
    for (auto &client : clients)
      client->set_coordination_stage(mart_rdma::CoordinationStage::Verify);
    run_phase_barrier(args,cluster,clients,ChimeBarrierAction::Start);
    const auto final=run_replay_phase(args,final_phase,cluster,clients,nullptr,&e_run);
    run_phase_barrier(args,cluster,clients,ChimeBarrierAction::Stop);
    dmindex::replay::official_e::require(final.ok(),"Official E CHIME final check");
    std::cout<<"official_e_complete index=chime cn="<<args.cluster.machine_id
             <<" load="<<e_load_ops<<" scans="<<aggregate.scan_ops
             <<" inserts="<<aggregate.insert_ops-e_load_ops<<" returned="<<aggregate.scanned_records
                 <<" gets="<<aggregate.read_ops<<" updates="<<aggregate.update_ops
             <<" final_checked="<<final.read_ops<<" exact_scan_oracle="<<args.official_e.exact_scan_oracle()
             <<" status=PASS\n";
  }
  if (phases.size() > 1) {
    print_stats("total", aggregate);
    if (stats_file) {
      write_compute_stats_file(stats_file, args, "total", aggregate);
    }
  }
  const chime_index::ChimeRdmaRuntimeStats lifetime_rdma =
      collect_lifetime_rdma_stats(clients);
  require_lifetime_covers_replay(lifetime_rdma, aggregate.rdma_stats,
                                 args.cluster.memory_hosts.size());
  chime_index::ChimeRemotePageAllocatorStats allocated_pages;
  for (const auto &client : clients) {
    allocated_pages.merge(client->page_allocator_stats());
  }
  for (size_t mem_id = 0; mem_id < args.cluster.memory_hosts.size();
       ++mem_id) {
    const uint64_t allocated_bytes =
        allocated_pages.leaf_bytes_by_mn[mem_id] +
        allocated_pages.internal_bytes_by_mn[mem_id] +
        lifetime_rdma.record_write_bytes_by_mn[mem_id];
    std::cout << "native_mn_resource index=chime"
              << " scope=lifetime_including_init_load_verify_run"
              << " mem_id=" << mem_id
              << " alloc_ops="
              << (allocated_pages.leaf_pages_by_mn[mem_id] +
                  allocated_pages.internal_pages_by_mn[mem_id] +
                  lifetime_rdma.record_writes_by_mn[mem_id])
              << " alloc_bytes=" << allocated_bytes
              << " read_ops=" << lifetime_rdma.read_ops_by_mn[mem_id]
              << " read_bytes="
              << lifetime_rdma.read_bytes_by_mn[mem_id]
              << " write_ops="
              << lifetime_rdma.write_ops_by_mn[mem_id]
              << " write_bytes="
              << lifetime_rdma.write_bytes_by_mn[mem_id]
              << " replay_read_ops="
              << aggregate.rdma_stats.read_ops_by_mn[mem_id]
              << " replay_read_bytes="
              << aggregate.rdma_stats.read_bytes_by_mn[mem_id]
              << " replay_write_ops="
              << aggregate.rdma_stats.write_ops_by_mn[mem_id]
              << " replay_write_bytes="
              << aggregate.rdma_stats.write_bytes_by_mn[mem_id] << "\n";
  }
  if (args.page_allocation_ledger_postmortem) {
    chime_index::ChimeRemotePageIntervalLedger merged_ledger;
    uint64_t leaf_intervals = 0;
    uint64_t internal_intervals = 0;
    uint64_t interval_bytes = 0;
    uint64_t invalid_reference_clients = 0;
    chime_index::ChimeInvalidReferenceDiagnostic first_invalid_reference;
    for (const auto &client : clients) {
      merged_ledger.merge(client->page_allocation_intervals());
      for (const auto &interval : client->page_allocation_intervals()) {
        interval_bytes += interval.bytes;
        if (interval.kind == chime_index::ChimeRemotePageKind::Leaf) {
          ++leaf_intervals;
        } else {
          ++internal_intervals;
        }
      }
      const auto &diagnostic = client->invalid_reference_diagnostic();
      if (diagnostic.valid) {
        ++invalid_reference_clients;
        if (!first_invalid_reference.valid) {
          first_invalid_reference = diagnostic;
        }
      }
    }
    std::cout << "CHIME page_allocation_ledger"
              << " intervals=" << merged_ledger.intervals().size()
              << " leaf_intervals=" << leaf_intervals
              << " internal_intervals=" << internal_intervals
              << " interval_bytes=" << interval_bytes
              << " sources=" << clients.size() << "\n";

    r_addr invalid_ref_addr = r_addr::Null();
    uint64_t invalid_ref_raw = 0;
    if (first_invalid_reference.valid) {
      invalid_ref_raw = first_invalid_reference.ref.record;
      if (first_invalid_reference.ref.kind ==
              chime_index::kChimePayloadRecord &&
          invalid_ref_raw != 0) {
        const mart::KVRecordPointer pointer =
            chime_index::chime_unpack_record_pointer(invalid_ref_raw);
        invalid_ref_addr = r_addr(pointer.mem_id(), pointer.p_addr());
      }
    }
    const chime_index::ChimeRemotePageAddressMatch invalid_ref_match =
        merged_ledger.classify(invalid_ref_addr);
    std::cout << "CHIME invalid_reference_postmortem"
              << " clients=" << invalid_reference_clients
              << " valid=" << (first_invalid_reference.valid ? 1 : 0)
              << " purpose="
              << static_cast<uint32_t>(first_invalid_reference.purpose)
              << " source=" << first_invalid_reference.source_id
              << " leaf_raw="
              << chime_index::chime_pack_r_addr(
                     first_invalid_reference.leaf_addr).raw()
              << " slot=" << first_invalid_reference.slot
              << " ref_kind="
              << static_cast<uint32_t>(first_invalid_reference.ref.kind)
              << " ref_raw=" << invalid_ref_raw
              << " ref_mem_id=" << static_cast<uint32_t>(invalid_ref_addr.mem_id)
              << " ref_p_addr=" << invalid_ref_addr.p_addr
              << " page_class="
              << static_cast<uint32_t>(invalid_ref_match.address_class)
              << " match_source="
              << (invalid_ref_match.interval == nullptr
                      ? 0
                      : invalid_ref_match.interval->source_id)
              << " match_sequence="
              << (invalid_ref_match.interval == nullptr
                      ? 0
                      : invalid_ref_match.interval->sequence)
              << "\n";
  }
  if (args.structure_stats && args.cluster.machine_id == 0 &&
      !clients.empty()) {
    chime_index::ChimeRdmaStructureStats structure =
        cluster.worker(0)->run(clients[0]->audit_structure());
    const uint64_t allocated_page_bytes =
        allocated_pages.leaf_bytes + allocated_pages.internal_bytes;
    const uint64_t orphan_page_bytes =
        allocated_page_bytes > structure.reachable_page_bytes
            ? allocated_page_bytes - structure.reachable_page_bytes
            : 0;
    const uint64_t allocated_record_bytes =
        lifetime_rdma.record_write_bytes;
    const uint64_t obsolete_record_bytes =
        allocated_record_bytes > structure.reachable_record_bytes
            ? allocated_record_bytes - structure.reachable_record_bytes
            : 0;
    std::cout << "CHIME structure_summary"
              << " root_level=" << structure.root_level
              << " leaf_pages=" << structure.leaf_pages
              << " internal_pages=" << structure.internal_pages
              << " invalid_pages=" << structure.invalid_pages
              << " leaf_capacity_entries="
              << structure.leaf_capacity_entries
              << " leaf_occupied_entries="
              << structure.leaf_occupied_entries
              << " internal_capacity_entries="
              << structure.internal_capacity_entries
              << " internal_occupied_entries="
              << structure.internal_occupied_entries
              << " reachable_page_bytes="
              << structure.reachable_page_bytes
              << " reachable_record_count="
              << structure.reachable_record_count
              << " reachable_record_bytes="
              << structure.reachable_record_bytes
              << " unknown_record_lengths="
              << structure.unknown_record_lengths
              << " fence_refs=" << structure.fence_refs
              << " fence_record_refs=" << structure.fence_record_refs
              << " fence_inline8_refs=" << structure.fence_inline8_refs
              << " fence_valid_keys=" << structure.fence_valid_keys
              << " fence_invalid_keys=" << structure.fence_invalid_keys
              << " leaf_low_fences=" << structure.leaf_low_fences
              << " leaf_high_fences=" << structure.leaf_high_fences
              << " internal_low_fences=" << structure.internal_low_fences
              << " internal_high_fences=" << structure.internal_high_fences
              << " first_invalid_fence_ref_raw="
              << structure.first_invalid_fence_ref_raw
              << " first_invalid_fence_page_raw="
              << structure.first_invalid_fence_page_raw
              << " first_invalid_fence_kind="
              << static_cast<uint32_t>(structure.first_invalid_fence_kind)
              << "\n";
    std::cout << "CHIME space_summary scope=1cn"
              << " allocated_leaf_pages=" << allocated_pages.leaf_pages
              << " allocated_internal_pages="
              << allocated_pages.internal_pages
              << " allocated_page_bytes=" << allocated_page_bytes
              << " reachable_page_bytes="
              << structure.reachable_page_bytes
              << " orphan_page_bytes=" << orphan_page_bytes
              << " allocated_record_bytes=" << allocated_record_bytes
              << " reachable_record_bytes="
              << structure.reachable_record_bytes
              << " obsolete_record_bytes=" << obsolete_record_bytes
              << " leaf_occupancy_hist=";
    bool first = true;
    for (size_t i = 0; i < structure.leaf_occupancy_hist.size(); ++i) {
      if (structure.leaf_occupancy_hist[i] == 0) continue;
      std::cout << (first ? "" : ",") << i << ":"
                << structure.leaf_occupancy_hist[i];
      first = false;
    }
    std::cout << " internal_occupancy_hist=";
    first = true;
    for (size_t i = 0; i < structure.internal_occupancy_hist.size(); ++i) {
      if (structure.internal_occupancy_hist[i] == 0) continue;
      std::cout << (first ? "" : ",") << i << ":"
                << structure.internal_occupancy_hist[i];
      first = false;
    }
    std::cout << "\n";
    for (size_t mem_id = 0;
         mem_id <
         chime_index::ChimeRemotePageAllocatorStats::kMaxMemoryNodes;
         ++mem_id) {
      const uint64_t pages =
          allocated_pages.leaf_pages_by_mn[mem_id] +
          allocated_pages.internal_pages_by_mn[mem_id];
      if (pages == 0) continue;
      std::cout << "CHIME mn_page_summary mem_id=" << mem_id
                << " leaf_pages="
                << allocated_pages.leaf_pages_by_mn[mem_id]
                << " internal_pages="
                << allocated_pages.internal_pages_by_mn[mem_id]
                << " leaf_bytes="
                << allocated_pages.leaf_bytes_by_mn[mem_id]
                << " internal_bytes="
                << allocated_pages.internal_bytes_by_mn[mem_id] << "\n";
    }
  }
  const bool coverage_ok = validate_replay_coverage(args, "total", aggregate);
  return aggregate.ok() && coverage_ok ? 0 : 1;
}

std::vector<std::unique_ptr<mart_rdma::RdmaMemoryServer>>
start_loopback_memory_servers(const Args &args) {
  std::vector<std::unique_ptr<mart_rdma::RdmaMemoryServer>> servers;
  servers.reserve(args.cluster.memory_hosts.size());
  for (uint64_t mem_id = 0; mem_id < args.cluster.memory_hosts.size();
       ++mem_id) {
    mart_rdma::RdmaClusterConfig server_config = args.cluster;
    server_config.server_port = args.cluster.memory_port(mem_id);
    server_config.memory_hosts = {args.cluster.memory_hosts[mem_id]};
    server_config.memory_ports.clear();
    servers.emplace_back(
        std::make_unique<mart_rdma::RdmaMemoryServer>(server_config));
  }
  for (uint64_t mem_id = 0; mem_id < servers.size(); ++mem_id) {
    std::cout << "starting CHIME loopback RDMA memory node mem_id=" << mem_id
              << " port=" << args.cluster.memory_port(mem_id) << "\n";
    servers[mem_id]->start();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  return servers;
}

int run_loopback_replay_smoke(Args args) {
  args = loopback_replay_smoke_args(std::move(args));
  write_replay_smoke_trace(
      args.replay_smoke_trace_root,
      static_cast<uint32_t>(args.cluster.num_compute),
      static_cast<uint32_t>(args.cluster.threads),
      static_cast<uint32_t>(args.cluster.coros_per_thread),
      args.replay_smoke_load_keys_per_stream,
      args.replay_smoke_run_ops_per_stream,
      args.replay_smoke_run_mode,
      args.replay_smoke_varlen_values);

  auto servers = start_loopback_memory_servers(args);
  if (servers.empty()) {
    return 2;
  }
  try {
    return run_compute_node(args);
  } catch (const std::exception &e) {
    std::cerr << "CHIME compute error: " << e.what() << "\n";
    return 1;
  }
}

} // namespace

int dmindex::drivers::chime_trace_main(int argc, char **argv) {
  Args args;
  try {
    args = parse_args(argc, argv);
    if (!args.mem_node) {
      args.official_e = dmindex::replay::official_e::configured();
      if (args.official_e.enabled()) {
        dmindex::replay::official_e::require(
            args.verify_inserts && args.preload_trace &&
            !args.load_trace_root.empty() && !args.run_trace_root.empty() &&
            args.additional_run_trace_roots.empty() && !args.independent_query_verify &&
            args.key_mode == ycsb_trace::KeyMode::OfficialYcsbString &&
            args.fixed_key_size == 0 && args.fixed_value_len == args.official_e.value_bytes &&
            !args.max_ops && !args.load_max_ops && !args.run_max_ops &&
            args.scan_window_endpoints.empty(),
            "Official E needs one verified Load and one complete native Scan/Insert Run");
        if (!args.official_e.fixed_keys)
          args.cluster.remote_tail_reserved += dmindex::replay::official_e::state_bytes;
      }
    }
  } catch (const std::exception &e) {
    std::cerr << e.what() << "\n";
    usage(argv[0]);
    return 2;
  }
  if (args.serve_forever && !args.mem_node) {
    std::cerr << "--serve-forever requires --mem-node\n";
    usage(argv[0]);
    return 2;
  }
  if (args.summarize_stats) {
    return summarize_stats_files(args);
  }

  if (args.make_replay_smoke_trace) {
    try {
      write_replay_smoke_trace(
          args.replay_smoke_trace_root,
          static_cast<uint32_t>(args.cluster.num_compute),
          static_cast<uint32_t>(args.cluster.threads),
          static_cast<uint32_t>(args.cluster.coros_per_thread),
          args.replay_smoke_load_keys_per_stream,
          args.replay_smoke_run_ops_per_stream,
          args.replay_smoke_run_mode,
          args.replay_smoke_varlen_values);
    } catch (const std::exception &e) {
      std::cerr << e.what() << "\n";
      return 2;
    }
    std::cout << "wrote CHIME replay smoke trace under "
              << args.replay_smoke_trace_root << "\n";
    return 0;
  }

  if (args.loopback_replay_smoke) {
    try {
      require_high_concurrency_uuars(args);
      return run_loopback_replay_smoke(std::move(args));
    } catch (const std::exception &e) {
      std::cerr << e.what() << "\n";
      return 2;
    }
  }

  if (args.mem_node) {
    mart_rdma::RdmaMemoryServer server(args.cluster);
    if (args.serve_forever) {
      g_stop_memory_server = 0;
      std::signal(SIGINT, request_memory_server_stop);
      std::signal(SIGTERM, request_memory_server_stop);
      server.start();
      std::cout << "Serving until SIGINT or SIGTERM." << std::endl;
      while (g_stop_memory_server == 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
      }
      server.stop();
    } else {
      std::cout << "Press Enter to stop the RDMA memory server.\n";
      server.serve_until_enter();
    }
    return 0;
  }

  try {
    require_high_concurrency_uuars(args);
  } catch (const std::exception &e) {
    std::cerr << e.what() << "\n";
    return 2;
  }
  try {
    return run_compute_node(args);
  } catch (const std::exception &e) {
    std::cerr << "CHIME compute error: " << e.what() << "\n";
    return 1;
  }
}
