#include "dmindex/replay/backends/mart/official_e_replay.h"
#include <syncstream>
#include "dmindex/benchmark/scan_window_plan.h"
#include "dmindex/benchmark/phase_gate.h"
#include "smart/trace_driver.h"
#include "smart/smart_rdma_replay.h"

#include "aiordma_common.h"
#include "dmindex/runtime/backends/mart/memory_server.h"
#include "dmindex/runtime/backends/mart/rdma_cluster.h"
#include "smart/smart_local_lock_table.h"
#include "smart/smart_fixed_entry_cache.h"
#include "smart/smart_radix_cache.h"
#include "util.h"

#include <algorithm>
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
#include <memory>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {

struct Args {
  dmindex::replay::official_e::Spec official_e;
  Args() {
    cluster.threads = 16;
    cluster.coros_per_thread = 4;
    cluster.memory_gb = 100;
  }

  bool mem_node = false;
  bool serve_forever = false;
  bool preload_trace = false;
  bool independent_query_verify = false;
  uint64_t exact_scan_global_records = 0;
  std::string scan_window_endpoints;
  mart_rdma::RdmaClusterConfig cluster;
  std::filesystem::path trace_root;
  std::filesystem::path load_trace_root;
  std::filesystem::path warmup_trace_root;
  std::filesystem::path run_trace_root;
  std::vector<std::filesystem::path> additional_run_trace_roots;
  std::filesystem::path read_coverage_trace_root;
  ycsb_trace::KeyMode key_mode = ycsb_trace::KeyMode::LogicalU64BE;
  uint32_t fixed_key_size = 27;
  uint32_t fixed_value_len = 128;
  uint32_t zeropadding = 8;
  std::string key_prefix = "user";
  uint64_t max_ops = 0;
  uint64_t load_max_ops = 0;
  uint64_t warmup_max_ops = 0;
  uint64_t run_max_ops = 0;
  uint64_t max_retry = 1000000;
  uint64_t barrier_yield_us = 0;
  uint64_t value_seed = 0;
  bool verify_inserts = false;
  bool verify_updates = false;
  bool check_reads = false;
  bool skip_uncovered_reads = false;
  bool filter_uncovered_reads = false;
  bool check_scans = false;
  bool initialize_root = true;
  bool load_allocator_state = false;
  bool save_allocator_state = false;
  std::filesystem::path allocator_state_file;
  bool remote_allocator_overflow_percent_override = false;
  bool remote_allocator_overflow_chunk_override = false;
  bool share_remote_allocator_per_thread = true;
  bool rdma_context_per_coro = false;
  bool use_local_lock_table = true;
  uint64_t local_lock_num = smart_index::kSmartLocalLockNum;
  bool use_radix_cache = false;
  bool load_radix_cache_override = false;
  bool load_radix_cache = false;
  bool cold_query_cache = false;
  bool warmup_radix_cache_override = false;
  bool warmup_radix_cache = false;
  bool run_radix_cache_override = false;
  bool run_radix_cache = false;
  uint64_t radix_cache_mb = 64;
  bool use_fixed_entry_cache = true;
  bool fixed_entry_cache_hybrid = true;
  bool fixed_entry_cache_prefix_only = false;
  uint64_t fixed_entry_cache_mb = 100;
  bool collect_radix_cache_stats = false;
  bool radix_cache_latency_stats = false;
  bool fixed_cache_latency_stats = false;
  uint64_t scan_leaf_batch = 60;
  uint64_t scan_node_batch = 1;
  bool scan_point_cache_start = true;
  bool range_cache_survivors = true;
  bool insert_internal_cache_starts = true;
  bool serialize_all_inserts = false;
  bool serialize_structural_mutations = false;
  bool serialize_structural_writes = false;
  bool structure_stats = false;
  bool remote_allocation_audit = false;
  bool remote_write_intent_audit = false;
  bool remote_internal_provenance = false;
  bool invalid_node_cross_qp_confirm = false;
  bool verify_unpublished_internal_pages = false;
  bool verify_cross_mn_internal_prefix = false;
  bool verify_cross_mn_internal_page = false;
  uint64_t progress_interval_sec = 0;
  uint64_t run_epoch = 0;
  uint64_t coordination_timeout_seconds = 300;
  int cpu_start = 20;
  int cpu_stride = 1;
};

struct ReplayPhase {
  bool official_e_run = false;
  bool prepare_query = false;
  bool query_verification = false;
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
  bool use_radix_cache = false;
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

std::vector<int> split_ports(const std::string &ports) {
  std::vector<int> result;
  for (const std::string &item : split_hosts(ports)) {
    size_t parsed = 0;
    const uint64_t port = std::stoull(item, &parsed);
    if (parsed != item.size()) {
      throw std::invalid_argument("invalid server port: " + item);
    }
    if (port == 0 || port > 65535) {
      throw std::invalid_argument("server port must be in 1..65535");
    }
    result.push_back(static_cast<int>(port));
  }
  return result;
}

void usage(const char *program) {
  std::cerr
      << "Usage:\n"
      << "  " << program
      << " --mem-node [--mem-size-gb N] [--gid-idx N]"
         " [--server-port P] [--serve-forever]\n"
      << "  " << program
      << " --servers ip[,ip] --trace-root PATH [--threads N] [--coros N]\n"
      << "       [--max-ops N] [--key-mode "
         "logical_u64|logical_u64_be|logical_u64_be_tail|binary_u64_le|"
         "ycsb_string|key_dictionary]\n"
      << "       [--key-size N] (fixed binary modes accept N >= 8)\n"
      << "       [--value-size N] (0 uses value_len stored in the trace)\n"
      << "  " << program
      << " --servers ip[,ip] --load-trace-root PATH --run-trace-root PATH\n"
      << "       [--load-max-ops N] [--warmup-trace-root PATH]\n"
      << "       [--warmup-max-ops N] [--run-max-ops N]\n"
      << "       [--verify-inserts] [--verify-updates]\n"
      << "       [--check-reads] [--check-scans]\n"
      << "       [--read-coverage-trace-root PATH]\n"
      << "       [--skip-uncovered-reads] [--filter-uncovered-reads]\n"
      << "       [--local-lock-table] [--no-local-lock-table]"
         " [--local-lock-num N]\n"
      << "         sequence-window write combining plus read delegation;"
         " enabled by default\n"
      << "       [--radix-cache] [--radix-cache-mb N]\n"
      << "       [--fixed-entry-cache] [--fixed-entry-cache-mb N]\n"
      << "       [--fixed-entry-cache-hybrid]"
         " [--fixed-entry-cache-exact-only]\n"
      << "       [--no-fixed-entry-cache]\n"
      << "       [--radix-cache-stats]\n"
      << "       [--radix-cache-latency-stats]\n"
      << "       [--fixed-entry-cache-latency-stats]\n"
      << "       [--barrier-yield-us N] (0 disables retry backoff)\n"
      << "       [--load-radix-cache] [--load-no-radix-cache]\n"
      << "       [--warmup-radix-cache] [--warmup-no-radix-cache]\n"
      << "       [--run-radix-cache] [--run-no-radix-cache]\n"
      << "       [--scan-leaf-batch N] [--scan-node-batch N]\n"
      << "       [--no-insert-internal-cache-starts]"
         " (diagnostic: authoritative root path for structural inserts)\n"
      << "       [--serialize-all-inserts]"
         " (single-CN coroutine-friendly construction workaround)\n"
      << "       [--serialize-structural-mutations]"
         " (single-CN: serialize split/grow and revalidate from root)\n"
      << "       [--serialize-structural-writes]"
         " (diagnostic: one signaled structural WRITE at a time)\n"
      << "       [--scan-cache-start point|range] [--range-cache-survivors] [--no-range-cache-survivors]\n"
      << "       [--no-init] [--allocator-state-file PATH]\n"
      << "       [--save-allocator-state] [--load-allocator-state]\n"
      << "       [--remote-allocator-overflow-percent N] (default 90)\n"
      << "       [--remote-allocator-overflow-chunk-mb N] (default 64)\n"
      << "       [--per-coro-remote-allocator]"
         " (diagnostic: disable same-thread allocator sharing)\n"
      << "       [--per-coro-rdma-context]"
         " (diagnostic: independent QP/context per coroutine)\n"
      << "       [--cpu-start N] [--cpu-stride N]\n"
      << "       [--run-epoch N] (required and shared by all CNs when"
         " --num-comp > 1)\n"
      << "       [--coord-timeout-seconds N] (default 300)\n"
      << "       [--progress-interval-sec N] (0 disables progress; default 0)\n"
      << "       [--structure-stats] (post-phase remote tree audit)\n"
      << "       [--remote-allocation-audit]"
         " (diagnostic internal owner/collision tracking)\n"
      << "       [--remote-write-intent-audit]"
         " (diagnostic lightweight internal mutation contracts)\n"
      << "       [--remote-internal-provenance]"
         " (diagnostic low-overhead initial internal-page images)\n"
      << "       [--invalid-node-cross-qp-confirm]"
         " (diagnostic primary/back-QP authoritative reread)\n"
      << "       [--verify-unpublished-internal-pages]"
         " (diagnostic full-page back-QP readback before publish)\n"
      << "       [--verify-cross-mn-internal-prefix]"
         " (diagnostic 16-byte back-QP fence before cross-MN publish)\n"
      << "       [--verify-cross-mn-internal-page]"
         " (diagnostic full-page back-QP guard before cross-MN publish)\n";
}

uint64_t parse_u64(const char *value) {
  char *end = nullptr;
  const uint64_t parsed = std::strtoull(value, &end, 10);
  if (end == value || *end != '\0') {
    throw std::invalid_argument(std::string("invalid integer: ") + value);
  }
  return parsed;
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
      args.cluster.memory_ports =
          split_ports(require_value("--server-ports"));
    } else if (opt == "--trace-root") {
      args.trace_root = require_value("--trace-root");
    } else if (opt == "--load-trace-root") {
      args.load_trace_root = require_value("--load-trace-root");
    } else if (opt == "--cold-query-cache") {
      args.cold_query_cache = true;
    } else if (opt == "--warmup-trace-root") {
      args.warmup_trace_root = require_value("--warmup-trace-root");
    } else if (opt == "--scan-window-endpoints") {
      args.scan_window_endpoints = require_value("--scan-window-endpoints");
    } else if (opt == "--exact-scan-global-records") {
      args.exact_scan_global_records = parse_u64(require_value("--exact-scan-global-records"));
    } else if (opt == "--independent-query-verify") {
      args.independent_query_verify = true;
    } else if (opt == "--preload-trace") {
      args.preload_trace = true;
    } else if (opt == "--additional-run-trace-root") {
      args.additional_run_trace_roots.emplace_back(require_value("--additional-run-trace-root"));
    } else if (opt == "--run-trace-root") {
      args.run_trace_root = require_value("--run-trace-root");
    } else if (opt == "--read-coverage-trace-root") {
      args.read_coverage_trace_root =
          require_value("--read-coverage-trace-root");
    } else if (opt == "--threads") {
      args.cluster.threads = parse_u64(require_value("--threads"));
    } else if (opt == "--coros") {
      args.cluster.coros_per_thread = parse_u64(require_value("--coros"));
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
    } else if (opt == "--warmup-max-ops") {
      args.warmup_max_ops = parse_u64(require_value("--warmup-max-ops"));
    } else if (opt == "--run-max-ops") {
      args.run_max_ops = parse_u64(require_value("--run-max-ops"));
    } else if (opt == "--max-retry") {
      args.max_retry = parse_u64(require_value("--max-retry"));
    } else if (opt == "--barrier-yield-us") {
      args.barrier_yield_us =
          parse_u64(require_value("--barrier-yield-us"));
    } else if (opt == "--per-coro-remote-allocator") {
      args.share_remote_allocator_per_thread = false;
    } else if (opt == "--per-coro-rdma-context") {
      args.rdma_context_per_coro = true;
    } else if (opt == "--value-seed") {
      args.value_seed = parse_u64(require_value("--value-seed"));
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
    } else if (opt == "--verify-inserts") {
      args.verify_inserts = true;
    } else if (opt == "--verify-updates") {
      args.verify_updates = true;
    } else if (opt == "--check-reads") {
      args.check_reads = true;
    } else if (opt == "--skip-uncovered-reads") {
      args.skip_uncovered_reads = true;
    } else if (opt == "--filter-uncovered-reads") {
      args.filter_uncovered_reads = true;
    } else if (opt == "--check-scans") {
      args.check_scans = true;
    } else if (opt == "--no-init") {
      args.initialize_root = false;
    } else if (opt == "--allocator-state-file") {
      args.allocator_state_file = require_value("--allocator-state-file");
    } else if (opt == "--load-allocator-state") {
      args.load_allocator_state = true;
    } else if (opt == "--save-allocator-state") {
      args.save_allocator_state = true;
    } else if (opt == "--remote-allocator-overflow-percent") {
      const uint64_t percent =
          parse_u64(require_value("--remote-allocator-overflow-percent"));
      if (percent >= 100) {
        throw std::invalid_argument(
            "--remote-allocator-overflow-percent must be in 0..99");
      }
      args.cluster.remote_allocator_overflow_percent =
          static_cast<uint32_t>(percent);
      args.remote_allocator_overflow_percent_override = true;
    } else if (opt == "--remote-allocator-overflow-chunk-mb") {
      const uint64_t chunk_mb =
          parse_u64(require_value("--remote-allocator-overflow-chunk-mb"));
      if (chunk_mb == 0 ||
          chunk_mb > std::numeric_limits<uint64_t>::max() / MB) {
        throw std::invalid_argument(
            "--remote-allocator-overflow-chunk-mb must be positive");
      }
      args.cluster.remote_allocator_overflow_chunk_bytes = chunk_mb * MB;
      args.remote_allocator_overflow_chunk_override = true;
    } else if (opt == "--local-lock-table") {
      args.use_local_lock_table = true;
    } else if (opt == "--no-local-lock-table") {
      args.use_local_lock_table = false;
    } else if (opt == "--local-lock-num") {
      args.local_lock_num = parse_u64(require_value("--local-lock-num"));
    } else if (opt == "--radix-cache") {
      args.use_radix_cache = true;
    } else if (opt == "--load-radix-cache") {
      args.load_radix_cache_override = true;
      args.load_radix_cache = true;
    } else if (opt == "--load-no-radix-cache") {
      args.load_radix_cache_override = true;
      args.load_radix_cache = false;
    } else if (opt == "--warmup-radix-cache") {
      args.warmup_radix_cache_override = true;
      args.warmup_radix_cache = true;
    } else if (opt == "--warmup-no-radix-cache") {
      args.warmup_radix_cache_override = true;
      args.warmup_radix_cache = false;
    } else if (opt == "--run-radix-cache") {
      args.run_radix_cache_override = true;
      args.run_radix_cache = true;
    } else if (opt == "--run-no-radix-cache") {
      args.run_radix_cache_override = true;
      args.run_radix_cache = false;
    } else if (opt == "--radix-cache-mb") {
      args.radix_cache_mb = parse_u64(require_value("--radix-cache-mb"));
    } else if (opt == "--fixed-entry-cache") {
      args.use_fixed_entry_cache = true;
    } else if (opt == "--no-fixed-entry-cache") {
      args.use_fixed_entry_cache = false;
    } else if (opt == "--fixed-entry-cache-hybrid") {
      args.use_fixed_entry_cache = true;
      args.fixed_entry_cache_hybrid = true;
    } else if (opt == "--fixed-entry-cache-prefix-only") {
      args.use_fixed_entry_cache = true;
      args.fixed_entry_cache_hybrid = false;
      args.fixed_entry_cache_prefix_only = true;
    } else if (opt == "--fixed-entry-cache-exact-only") {
      args.use_fixed_entry_cache = true;
      args.fixed_entry_cache_hybrid = false;
    } else if (opt == "--fixed-entry-cache-mb") {
      args.fixed_entry_cache_mb =
          parse_u64(require_value("--fixed-entry-cache-mb"));
    } else if (opt == "--radix-cache-stats") {
      args.collect_radix_cache_stats = true;
    } else if (opt == "--radix-cache-latency-stats") {
      args.radix_cache_latency_stats = true;
    } else if (opt == "--fixed-entry-cache-latency-stats") {
      args.fixed_cache_latency_stats = true;
    } else if (opt == "--scan-leaf-batch") {
      args.scan_leaf_batch = parse_u64(require_value("--scan-leaf-batch"));
    } else if (opt == "--scan-node-batch") {
      args.scan_node_batch = parse_u64(require_value("--scan-node-batch"));
    } else if (opt == "--no-insert-internal-cache-starts") {
      args.insert_internal_cache_starts = false;
    } else if (opt == "--serialize-all-inserts") {
      args.serialize_all_inserts = true;
    } else if (opt == "--serialize-structural-mutations") {
      args.serialize_structural_mutations = true;
    } else if (opt == "--serialize-structural-writes") {
      args.serialize_structural_writes = true;
    } else if (opt == "--scan-cache-start") {
      const std::string mode = require_value("--scan-cache-start");
      if (mode != "point" && mode != "range")
        throw std::runtime_error("--scan-cache-start requires point or range");
      args.scan_point_cache_start = mode == "point";
    } else if (opt == "--range-cache-survivors") {
      args.range_cache_survivors = true;
    } else if (opt == "--no-range-cache-survivors") {
      args.range_cache_survivors = false;
    } else if (opt == "--progress-interval-sec") {
      args.progress_interval_sec =
          parse_u64(require_value("--progress-interval-sec"));
    } else if (opt == "--run-epoch") {
      args.run_epoch = parse_u64(require_value("--run-epoch"));
    } else if (opt == "--coord-timeout-seconds") {
      args.coordination_timeout_seconds =
          parse_u64(require_value("--coord-timeout-seconds"));
    } else if (opt == "--structure-stats") {
      args.structure_stats = true;
    } else if (opt == "--remote-allocation-audit") {
      args.remote_allocation_audit = true;
    } else if (opt == "--remote-write-intent-audit") {
      args.remote_write_intent_audit = true;
    } else if (opt == "--remote-internal-provenance") {
      args.remote_internal_provenance = true;
    } else if (opt == "--invalid-node-cross-qp-confirm") {
      args.invalid_node_cross_qp_confirm = true;
    } else if (opt == "--verify-unpublished-internal-pages") {
      args.verify_unpublished_internal_pages = true;
    } else if (opt == "--verify-cross-mn-internal-prefix") {
      args.verify_cross_mn_internal_prefix = true;
    } else if (opt == "--verify-cross-mn-internal-page") {
      args.verify_cross_mn_internal_page = true;
    } else if (opt == "--cpu-start") {
      args.cpu_start =
          static_cast<int>(parse_u64(require_value("--cpu-start")));
    } else if (opt == "--cpu-stride") {
      args.cpu_stride =
          static_cast<int>(parse_u64(require_value("--cpu-stride")));
    } else {
      throw std::invalid_argument("unknown option: " + opt);
    }
  }
  return args;
}

bool phase_uses_radix_cache(const Args &args, const std::string &label) {
  if (label == "load" && args.load_radix_cache_override) {
    return args.load_radix_cache;
  }
  if (label == "warmup" && args.warmup_radix_cache_override) {
    return args.warmup_radix_cache;
  }
  if (label == "warmup" && args.run_radix_cache_override) {
    return args.run_radix_cache;
  }
  if (label == "run" && args.run_radix_cache_override) {
    return args.run_radix_cache;
  }
  return args.use_radix_cache;
}

bool any_phase_uses_radix_cache(const std::vector<ReplayPhase> &phases) {
  for (const ReplayPhase &phase : phases) {
    if (phase.use_radix_cache) {
      return true;
    }
  }
  return false;
}

std::vector<ReplayPhase> replay_phases(const Args &args) {
  std::vector<ReplayPhase> phases;
  if (!args.load_trace_root.empty()) {
    ReplayPhase phase;
    phase.label = "load";
    phase.trace_root = args.load_trace_root;
    phase.max_ops = args.load_max_ops != 0 ? args.load_max_ops : args.max_ops;
    phase.verify_inserts = args.verify_inserts;
    phase.verify_updates = args.verify_updates;
    phase.use_radix_cache = phase_uses_radix_cache(args, phase.label);
    phases.push_back(std::move(phase));
  }
  if (!args.warmup_trace_root.empty() || args.warmup_max_ops != 0) {
    ReplayPhase phase;
    phase.label = "warmup";
    phase.trace_root = args.warmup_trace_root.empty()
                           ? args.run_trace_root
                           : args.warmup_trace_root;
    phase.max_ops =
        args.warmup_max_ops != 0 ? args.warmup_max_ops : args.max_ops;
    phase.verify_inserts = args.verify_inserts;
    phase.verify_updates = args.verify_updates;
    phase.check_reads = args.check_reads;
    phase.check_scans = args.check_scans;
    phase.use_radix_cache = phase_uses_radix_cache(args, phase.label);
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
    phase.use_radix_cache = phase_uses_radix_cache(args, phase.label);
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
    phase.use_radix_cache = phase_uses_radix_cache(args, phase.label);
    phases.push_back(std::move(phase));
  }
  if (args.cold_query_cache && (!args.independent_query_verify || !args.scan_window_endpoints.empty()))
    throw std::runtime_error("cold Scan requires independent replay and separate trace roots");
  if (args.independent_query_verify) {
    if (args.cluster.num_compute > 1 && !args.exact_scan_global_records)
      throw std::runtime_error("multi-CN independent queries require explicit global Load record count");
    const bool verified_fixed_cache = args.use_fixed_entry_cache &&
        (args.fixed_entry_cache_prefix_only || args.fixed_entry_cache_hybrid);
    if (!args.preload_trace || !args.verify_inserts || args.load_trace_root.empty() ||
        !args.warmup_trace_root.empty() || args.warmup_max_ops ||
        (!phase_uses_radix_cache(args, "run") && !verified_fixed_cache) ||
        (args.use_fixed_entry_cache && !verified_fixed_cache) ||
        args.skip_uncovered_reads || args.filter_uncovered_reads)
      throw std::runtime_error("independent queries require full Load verification, Radix or prefix cache and no warmup/filter");
    std::vector<ReplayPhase> verify;
    bool first=true;
    for (auto &phase:phases) {
      if (phase.label!="run") continue;
      phase.prepare_query=first || (std::getenv("DMINDEX_RESET_CACHE_PER_WINDOW") && std::string_view(std::getenv("DMINDEX_RESET_CACHE_PER_WINDOW"))=="1");
      auto checked=phase;checked.label="run_verify";checked.query_verification=true;
      checked.check_reads=true;checked.check_scans=true;
      checked.verify_inserts=false;checked.verify_updates=false;
      verify.push_back(checked);
      phase.check_reads=false;phase.check_scans=false;
      phase.verify_inserts=false;phase.verify_updates=false;
      first=false;
    }
    if (verify.empty()) throw std::runtime_error("independent queries require run input");
    if (args.cold_query_cache) {
      phases.erase(phases.end() - verify.size(), phases.end());
      for (auto& checked : verify) {
        const auto suffix = checked.trace_root.filename().string();
        auto timed = checked;
        timed.label = "run-" + suffix;
        timed.prepare_query = true;
        timed.query_verification = false;
        timed.check_reads = false;
        timed.check_scans = false;
        phases.push_back(std::move(timed));
        checked.label = "run-verify-" + suffix;
        checked.prepare_query = false;
        phases.push_back(std::move(checked));
      }
    } else {
      phases.insert(phases.end(),verify.begin(),verify.end());
    }
  }
  return phases;
}

smart_index::SmartRdmaClientId to_smart_id(mart_rdma::RdmaCoroId id) {
  smart_index::SmartRdmaClientId smart_id;
  smart_id.machine_id = id.machine_id;
  smart_id.thread_id = id.thread_id;
  smart_id.coro_id = id.coro_id;
  smart_id.global_id = id.global_id;
  smart_id.source_id = id.source_id;
  smart_id.total_coro = id.total_coro;
  smart_id.coro_per_thread = id.coro_per_thread;
  return smart_id;
}

smart_index::SmartTraceReplayOptions replay_options_for(const Args &args,
                                                        const ReplayPhase &phase,
                                                        uint64_t thread_id,
                                                        uint64_t coro_id,
                                                        smart_index::SmartTraceReplayProgress *progress =
                                                            nullptr,
                                                        const smart_index::SmartReadCoverage *read_coverage =
                                                            nullptr,
                                                        const ycsb_trace::MappedKeyDictionary *
                                                            shared_key_dictionary =
                                                                nullptr) {
  smart_index::SmartTraceReplayOptions options;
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
  options.verify_inserts = phase.verify_inserts;
  options.verify_updates = phase.verify_updates;
  options.check_reads = phase.check_reads;
  options.check_scans = phase.check_scans;
  options.exact_scan_records = phase.exact_scan_records;
  options.skip_uncovered_reads = args.skip_uncovered_reads;
  options.filter_uncovered_reads = args.filter_uncovered_reads;
  options.read_coverage = read_coverage;
  options.shared_key_dictionary = shared_key_dictionary;
  options.progress = progress;
  return options;
}

bool validate_trace_files(const Args &args, const ReplayPhase &phase) {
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
    }
  }
  return true;
}

bool is_write_op(ycsb_trace::OpType op) {
  return op == ycsb_trace::OpType::Insert ||
         op == ycsb_trace::OpType::Update ||
         op == ycsb_trace::OpType::Merge;
}

bool phase_contains_write_ops(const Args &args, const ReplayPhase &phase,
                              std::string *error) {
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
      if (!generator.open(config, error)) {
        return false;
      }
      for (const ycsb_trace::TraceRecord &record : generator.records()) {
        if (is_write_op(static_cast<ycsb_trace::OpType>(record.op_type))) {
          return true;
        }
      }
    }
  }
  return false;
}

std::unique_ptr<smart_index::SmartReadCoverage>
build_read_coverage(const std::filesystem::path &trace_root) {
  auto coverage = std::make_unique<smart_index::SmartReadCoverage>();
  const std::vector<std::filesystem::path> files =
      ycsb_trace::list_trace_files(trace_root, ycsb_trace::Phase::Load);
  if (files.empty()) {
    throw std::invalid_argument("read coverage trace has no load files: " +
                                trace_root.string());
  }

  uint64_t records = 0;
  uint64_t writes = 0;
  for (const auto &file : files) {
    ycsb_trace::TraceGenerator generator;
    std::string error;
    if (!generator.load(file, &error)) {
      throw std::runtime_error(error);
    }
    for (const ycsb_trace::TraceRecord &record : generator.records()) {
      ++records;
      if (!is_write_op(static_cast<ycsb_trace::OpType>(record.op_type))) {
        continue;
      }
      ++writes;
      coverage->add(record.keynum);
    }
  }

  std::cout << "read_coverage trace_root=" << trace_root
            << " files=" << files.size()
            << " records=" << records
            << " writes=" << writes
            << " covered_keys=" << coverage->covered_keys
            << " bitset_bytes=" << coverage->memory_bytes() << "\n";
  return coverage;
}

smart_index::SmartTraceReplayStats
snapshot_progress(const smart_index::SmartTraceReplayProgress &progress) {
  smart_index::SmartTraceReplayStats stats;
  stats.total_ops = progress.total_ops.load(std::memory_order_relaxed);
  stats.insert_ops = progress.insert_ops.load(std::memory_order_relaxed);
  stats.read_ops = progress.read_ops.load(std::memory_order_relaxed);
  stats.update_ops = progress.update_ops.load(std::memory_order_relaxed);
  stats.delete_ops = progress.delete_ops.load(std::memory_order_relaxed);
  stats.merge_ops = progress.merge_ops.load(std::memory_order_relaxed);
  stats.scan_ops = progress.scan_ops.load(std::memory_order_relaxed);
  stats.verified_inserts =
      progress.verified_inserts.load(std::memory_order_relaxed);
  stats.missing_inserts =
      progress.missing_inserts.load(std::memory_order_relaxed);
  stats.mismatched_inserts =
      progress.mismatched_inserts.load(std::memory_order_relaxed);
  stats.verified_updates =
      progress.verified_updates.load(std::memory_order_relaxed);
  stats.missing_updates =
      progress.missing_updates.load(std::memory_order_relaxed);
  stats.mismatched_updates =
      progress.mismatched_updates.load(std::memory_order_relaxed);
  stats.skipped_read_checks =
      progress.skipped_read_checks.load(std::memory_order_relaxed);
  stats.skipped_read_ops =
      progress.skipped_read_ops.load(std::memory_order_relaxed);
  stats.missing_reads =
      progress.missing_reads.load(std::memory_order_relaxed);
  stats.mismatched_reads =
      progress.mismatched_reads.load(std::memory_order_relaxed);
  stats.scanned_records =
      progress.scanned_records.load(std::memory_order_relaxed);
  stats.short_scans = progress.short_scans.load(std::memory_order_relaxed);
  stats.scan_order_violations =
      progress.scan_order_violations.load(std::memory_order_relaxed);
  stats.scan_lower_bound_violations =
      progress.scan_lower_bound_violations.load(std::memory_order_relaxed);
  stats.scan_key_decode_failures =
      progress.scan_key_decode_failures.load(std::memory_order_relaxed);
  stats.scan_value_checks =
      progress.scan_value_checks.load(std::memory_order_relaxed);
  stats.scan_value_mismatches =
      progress.scan_value_mismatches.load(std::memory_order_relaxed);
  return stats;
}

uint64_t replay_error_count(const smart_index::SmartTraceReplayStats &stats) {
  return stats.missing_inserts + stats.mismatched_inserts +
         stats.missing_updates + stats.mismatched_updates +
         stats.missing_reads + stats.mismatched_reads +
         stats.scan_order_violations + stats.scan_lower_bound_violations +
         stats.scan_key_decode_failures + stats.scan_value_mismatches;
}

void print_phase_start(const Args &args, const ReplayPhase &phase) {
  if (!phase.label.empty()) {
    std::cout << "phase=" << phase.label << " ";
  }
  std::cout << "start"
            << " threads=" << args.cluster.threads
            << " coros=" << args.cluster.coros_per_thread
            << " max_ops=" << phase.max_ops
            << " verify_inserts=" << phase.verify_inserts
            << " verify_updates=" << phase.verify_updates
            << " check_reads=" << phase.check_reads
            << " skip_uncovered_reads=" << args.skip_uncovered_reads
            << " filter_uncovered_reads=" << args.filter_uncovered_reads
            << " check_scans=" << phase.check_scans
            << " local_lock_table=" << args.use_local_lock_table
            << " local_coordination_mode="
            << (args.use_local_lock_table ? "sequence_window_write_group"
                                          : "off")
            << " radix_cache=" << phase.use_radix_cache
            << " radix_cache_mb=" << args.radix_cache_mb
            << " fixed_entry_cache=" << args.use_fixed_entry_cache
            << " fixed_entry_cache_hybrid="
            << args.fixed_entry_cache_hybrid
            << " fixed_entry_cache_prefix_only=" << args.fixed_entry_cache_prefix_only
              << " fixed_entry_cache_mb=" << args.fixed_entry_cache_mb
            << " insert_internal_cache_starts="
            << args.insert_internal_cache_starts
            << " serialize_all_inserts=" << args.serialize_all_inserts
            << " serialize_structural_mutations="
            << args.serialize_structural_mutations
            << " radix_cache_stats="
            << (args.collect_radix_cache_stats && phase.use_radix_cache)
            << " fixed_cache_latency_stats="
            << (args.fixed_cache_latency_stats &&
                args.use_fixed_entry_cache)
            << " scan_leaf_batch_requested=" << args.scan_leaf_batch
            << " scan_leaf_batch_effective="
            << smart_index::smart_effective_read_doorbell_batch(
                   args.scan_leaf_batch, args.cluster.coros_per_thread)
            << " scan_node_batch_requested=" << args.scan_node_batch
            << " scan_node_batch_effective="
            << smart_index::smart_effective_read_doorbell_batch(
                   args.scan_node_batch, args.cluster.coros_per_thread)
            << " structural_write_batch_cap="
            << smart_index::smart_effective_write_doorbell_batch(
                   std::numeric_limits<uint64_t>::max(),
                   args.cluster.coros_per_thread)
            << " barrier_yield_us=" << args.barrier_yield_us
            << " progress_interval_sec=" << args.progress_interval_sec
            << "\n";
}

void print_phase_progress(
    const ReplayPhase &phase,
    const smart_index::SmartTraceReplayStats &current,
    const smart_index::SmartTraceReplayStats &previous,
    std::chrono::steady_clock::time_point started_at,
    std::chrono::steady_clock::time_point previous_at,
    std::chrono::steady_clock::time_point now, uint64_t no_progress_intervals,
    const smart_index::SmartRadixCache *radix_cache,
    RAllocOverflowPool::Snapshot overflow_pool) {
  const uint64_t elapsed_ms =
      static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::milliseconds>(
              now - started_at)
              .count());
  const uint64_t delta_ms =
      static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::milliseconds>(
              now - previous_at)
              .count());
  const uint64_t delta_ops = current.total_ops - previous.total_ops;
  const uint64_t ops_per_sec =
      delta_ms == 0 ? 0 : (delta_ops * 1000) / delta_ms;
  const uint64_t avg_ops_per_sec =
      elapsed_ms == 0 ? 0 : (current.total_ops * 1000) / elapsed_ms;

  if (!phase.label.empty()) {
    std::cout << "phase=" << phase.label << " ";
  }
  std::cout << "progress"
            << " elapsed_ms=" << elapsed_ms
            << " total_ops=" << current.total_ops
            << " delta_ops=" << delta_ops
            << " ops_per_sec=" << ops_per_sec
            << " avg_ops_per_sec=" << avg_ops_per_sec
            << " insert_ops=" << current.insert_ops
            << " read_ops=" << current.read_ops
            << " update_ops=" << current.update_ops
            << " scan_ops=" << current.scan_ops
            << " verified_inserts=" << current.verified_inserts
            << " verified_updates=" << current.verified_updates
            << " skipped_read_checks=" << current.skipped_read_checks
            << " skipped_read_ops=" << current.skipped_read_ops
            << " errors=" << replay_error_count(current)
            << " status=" << (delta_ops == 0 ? "stalled" : "running")
            << " no_progress_intervals=" << no_progress_intervals
            << " overflow_granted_bytes=" << overflow_pool.granted_bytes
            << " overflow_remaining_bytes="
            << overflow_pool.remaining_bytes();
  if (radix_cache != nullptr) {
    std::cout << " radix_cache_entries=" << radix_cache->entry_count()
              << " radix_cache_bytes=" << radix_cache->used_bytes();
  }
  std::cout << "\n";
}

task<smart_index::SmartTraceReplayStats> replay_official_e_source(
    smart_index::SmartRdmaClient &client, mart_rdma::RdmaClusterClient &cluster,
    const dmindex::replay::official_e::MartRun &e,
    const ycsb_trace::TraceGenerator *generator, unsigned thread, unsigned coro) {
  const auto &cfg = cluster.config();
  const auto local_source = thread*cfg.coros_per_thread+coro;
  const auto insert = [](smart_index::SmartRdmaClient &idx,mart::Key key,mart::Value value)->task<> {
    co_await idx.insert(key,value);
  };
  co_await client.start();
  auto stats=co_await dmindex::replay::official_e::replay_mart<smart_index::SmartTraceReplayStats>(
      client,*cluster.context(thread,coro),*cluster.buffer_alloc(local_source),
      e,generator,cfg.machine_id,thread,coro,
      cfg.machine_id*cfg.source_count()+local_source,cfg.total_coro(),insert);
  co_await client.stop();
  co_return stats;
}

smart_index::SmartTraceReplayStats run_replay_phase(
    const Args &args, const ReplayPhase &phase,
    mart_rdma::RdmaClusterClient &cluster,
    std::vector<std::unique_ptr<smart_index::SmartRdmaClient>> &clients,
    smart_index::SmartRadixCache *radix_cache,
    const smart_index::SmartReadCoverage *read_coverage,
    const ycsb_trace::MappedKeyDictionary *shared_key_dictionary,
    std::vector<uint64_t> *stream_completion_ops,
    const dmindex::replay::official_e::MartRun *official_e=nullptr) {
  const auto perf_config = dmindex::perf::Config::FromEnvironment();
  for (size_t i=0;i<clients.size();++i) clients[i]->perf.Configure(perf_config, (uint64_t(args.cluster.machine_id)<<40) | i);

  smart_index::SmartRadixCache *phase_radix_cache =
      phase.use_radix_cache ? radix_cache : nullptr;
  for (const auto &client : clients) {
    client->set_radix_cache_enabled(phase.use_radix_cache);
    client->set_radix_cache_stats_enabled(
        args.collect_radix_cache_stats && phase.use_radix_cache);
    client->set_radix_cache_latency_stats_enabled(
        args.radix_cache_latency_stats && phase.use_radix_cache);
    client->set_fixed_cache_latency_stats_enabled(
        args.fixed_cache_latency_stats && args.use_fixed_entry_cache);
  }
  print_phase_start(args, phase);
  if(phase.label.starts_with("run"))std::cout<<"query_window index=smart phase="<<phase.label<<" input="<<phase.trace_root.string()<<" prepare="<<phase.prepare_query<<" verified="<<phase.query_verification<<"\n";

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
        auto options=replay_options_for(args,phase,t,c,nullptr,read_coverage,shared_key_dictionary);
        std::string error;
        if (!smart_index::prepare_replay_trace(options,*prepared[id],&error))
          throw std::runtime_error("SMART trace preload: "+error);
      }
  }
  five_index_window::PhaseGate operation_gate(args.cluster.threads);
  using OperationClock = five_index_window::PhaseGate::Clock;
  std::vector<OperationClock::time_point> operation_ends(args.cluster.threads);
  OperationClock::time_point operation_begin{};
  std::exception_ptr creation_error;
  smart_index::SmartTraceReplayProgress progress;
  smart_index::SmartTraceReplayProgress *progress_ptr =
      args.progress_interval_sec == 0 ? nullptr : &progress;
  std::atomic<bool> phase_done{false};
  std::mutex progress_mutex;
  std::condition_variable progress_cv;
  std::thread progress_thread;
  if (progress_ptr != nullptr) {
    progress_thread = std::thread([&]() {
      const auto started_at = std::chrono::steady_clock::now();
      auto previous_at = started_at;
      smart_index::SmartTraceReplayStats previous =
          snapshot_progress(progress);
      uint64_t no_progress_intervals = 0;

      std::unique_lock<std::mutex> lock(progress_mutex);
      while (!progress_cv.wait_for(
          lock, std::chrono::seconds(args.progress_interval_sec),
          [&]() { return phase_done.load(std::memory_order_acquire); })) {
        const auto now = std::chrono::steady_clock::now();
        smart_index::SmartTraceReplayStats current =
            snapshot_progress(progress);
        if (current.total_ops == previous.total_ops) {
          ++no_progress_intervals;
        } else {
          no_progress_intervals = 0;
        }
        lock.unlock();
        print_phase_progress(phase, current, previous, started_at, previous_at,
                             now, no_progress_intervals, phase_radix_cache,
                             cluster.remote_overflow_pool_snapshot());
        lock.lock();
        previous = current;
        previous_at = now;
      }
    });
  }

  std::vector<std::thread> threads;
  std::vector<std::vector<smart_index::SmartTraceReplayStats>> thread_stats(
      args.cluster.threads);
  std::vector<std::exception_ptr> worker_errors(args.cluster.threads);
  threads.reserve(args.cluster.threads);

  try {
  for (uint64_t thread_id = 0; thread_id < args.cluster.threads; ++thread_id) {
    threads.emplace_back([&, thread_id]() {
      try {
        if (args.cpu_start >= 0) {
          bind_core(args.cpu_start +
                    static_cast<int>(thread_id) * args.cpu_stride);
        }
        std::vector<task<smart_index::SmartTraceReplayStats>> tasks;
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
          auto options=replay_options_for(args,phase,thread_id,coro_id,progress_ptr,
                                          read_coverage,shared_key_dictionary);
          if (args.preload_trace) options.prepared_generator=prepared[source_id].get();
          tasks.emplace_back(smart_index::replay_trace_task(*clients[source_id],std::move(options)));
        }
        // gather_value() lets a child exception escape through the active
        // RDMA event loop before rdma_worker::run() clears loop_flag.  Gather
        // task_result objects first, then unwrap them after the loop stopped
        // so failure publication can safely reuse the worker.
        auto pending=gather(std::move(tasks));
        if (args.preload_trace && !operation_gate.ready_and_wait()) return;
        auto results = cluster.worker(thread_id)->run(std::move(pending));
        operation_ends[thread_id]=OperationClock::now();
        auto &stats = thread_stats[thread_id];
        stats.reserve(results.size());
        for (auto &result : results) {
          stats.emplace_back(std::move(result).result());
        }
      } catch (...) {
        operation_gate.abort();
        worker_errors[thread_id] = std::current_exception();
        try { std::rethrow_exception(worker_errors[thread_id]); }
        catch(const std::exception &e) { std::osyncstream(std::cerr) << "SMART worker_failure phase=" << phase.label << " thread=" << thread_id << " error=" << e.what() << std::endl; }
        catch(...) { std::osyncstream(std::cerr) << "SMART worker_failure phase=" << phase.label << " thread=" << thread_id << " error=non_std" << std::endl; }
        try {
          const uint64_t source_id =
              thread_id * args.cluster.coros_per_thread;
          cluster.worker(thread_id)->run(
              clients[source_id]->publish_coordination_failure());
        } catch (...) {
          // Preserve the worker's original exception. Peer timeout remains
          // the fallback if this QP can no longer reach the MN.
        }
      }
    });
  }

  } catch (...) {
    creation_error=std::current_exception(); operation_gate.abort();
  }
  if (args.preload_trace && !creation_error)
    operation_begin=operation_gate.release_when_ready();
  for (std::thread &thread : threads) { thread.join(); }

  phase_done.store(true, std::memory_order_release);
  progress_cv.notify_all();
  if (progress_thread.joinable()) {
    progress_thread.join();
  }
  if (creation_error) std::rethrow_exception(creation_error);
  for (const auto &error : worker_errors) {
    if (error) {
      std::rethrow_exception(error);
    }
  }

  for (size_t i=0;i<clients.size();++i) clients[i]->perf.Print(std::cout, "smart", phase.label, thread_stats[i/args.cluster.coros_per_thread][i%args.cluster.coros_per_thread].total_ops);

  if (stream_completion_ops)
    stream_completion_ops->assign(args.cluster.source_count(),0);
  for (uint64_t thread_id = 0; thread_id < args.cluster.threads;
       ++thread_id) {
    if (thread_stats[thread_id].size() !=
        args.cluster.coros_per_thread) {
      throw std::runtime_error("SMART phase did not complete every stream");
    }
    for (uint64_t coro_id = 0; coro_id < args.cluster.coros_per_thread;
         ++coro_id) {
      const uint64_t stream_id =
          thread_id * args.cluster.coros_per_thread + coro_id;
      if (stream_completion_ops)
        (*stream_completion_ops)[stream_id] = thread_stats[thread_id][coro_id].total_ops;
    }
  }

  smart_index::SmartTraceReplayStats total;
  for (const auto &stats_list : thread_stats) {
    for (const auto &stats : stats_list) {
      total.merge(stats);
    }
  }
  if (args.preload_trace) {
    auto end=*std::max_element(operation_ends.begin(),operation_ends.end());
    const double seconds=std::chrono::duration<double>(end-operation_begin).count();
    if (operation_begin==OperationClock::time_point{} || seconds<=0)
      throw std::runtime_error("SMART invalid operation timing");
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
  std::cout << "native_stream_completion_scope index=smart phase=" << phase
            << " timed=0 streams=" << stream_ops.size() << "\n";
  for (size_t stream_id = 0; stream_id < stream_ops.size(); ++stream_id) {
    std::cout << "native_stream_completion index=smart phase=" << phase
              << " stream_id=" << stream_id
              << " ops=" << stream_ops[stream_id]
              << " status=complete\n";
  }
}

smart_index::SmartTraceReplayStats run_verify_phase(
    const Args &args, const ReplayPhase &phase,
    mart_rdma::RdmaClusterClient &cluster,
    std::vector<std::unique_ptr<smart_index::SmartRdmaClient>> &clients,
    const smart_index::SmartReadCoverage *read_coverage,
    const ycsb_trace::MappedKeyDictionary *shared_key_dictionary) {
  std::vector<std::thread> threads;
  std::vector<std::vector<smart_index::SmartTraceReplayStats>> thread_stats(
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
        std::vector<task<smart_index::SmartTraceReplayStats>> tasks;
        tasks.reserve(args.cluster.coros_per_thread);
        for (uint64_t coro_id = 0; coro_id < args.cluster.coros_per_thread;
             ++coro_id) {
          const uint64_t source_id =
              thread_id * args.cluster.coros_per_thread + coro_id;
          tasks.emplace_back(smart_index::verify_trace_task(
              *clients[source_id],
              replay_options_for(args, phase, thread_id, coro_id, nullptr,
                                 read_coverage, shared_key_dictionary)));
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
        try { std::rethrow_exception(worker_errors[thread_id]); }
        catch(const std::exception &e) { std::osyncstream(std::cerr) << "SMART worker_failure phase=" << phase.label << " thread=" << thread_id << " error=" << e.what() << std::endl; }
        catch(...) { std::osyncstream(std::cerr) << "SMART worker_failure phase=" << phase.label << " thread=" << thread_id << " error=non_std" << std::endl; }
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

  smart_index::SmartTraceReplayStats total;
  for (const auto &stats_list : thread_stats) {
    for (const auto &stats : stats_list) {
      total.merge(stats);
    }
  }
  return total;
}

void print_stats(const std::string &label,
                 const smart_index::SmartTraceReplayStats &stats,
                 uint64_t elapsed_ms = 0) {
  dmindex::replay::print_operation_latency(std::cout, "smart", label, stats.latency_samples);
  if (!label.empty()) {
    std::cout << "phase=" << label << " ";
  }
  std::cout << "total_ops=" << stats.total_ops
            << " elapsed_ms=" << elapsed_ms
            << " avg_ops_per_sec="
            << (elapsed_ms == 0 ? 0 : (stats.total_ops * 1000) / elapsed_ms)
            << " insert_ops=" << stats.insert_ops
            << " read_ops=" << stats.read_ops
            << " update_ops=" << stats.update_ops
            << " delete_ops=" << stats.delete_ops
            << " merge_ops=" << stats.merge_ops
            << " scan_ops=" << stats.scan_ops
            << " verified_inserts=" << stats.verified_inserts
            << " missing_inserts=" << stats.missing_inserts
            << " mismatched_inserts=" << stats.mismatched_inserts
            << " verified_updates=" << stats.verified_updates
            << " missing_updates=" << stats.missing_updates
            << " mismatched_updates=" << stats.mismatched_updates
            << " skipped_read_checks=" << stats.skipped_read_checks
            << " skipped_read_ops=" << stats.skipped_read_ops
            << " missing_reads=" << stats.missing_reads
            << " mismatched_reads=" << stats.mismatched_reads
            << " scanned_records=" << stats.scanned_records
            << " short_scans=" << stats.short_scans
            << " scan_order_violations="
            << stats.scan_order_violations
            << " scan_lower_bound_violations="
            << stats.scan_lower_bound_violations
            << " scan_key_decode_failures="
            << stats.scan_key_decode_failures
            << " scan_value_checks=" << stats.scan_value_checks
            << " scan_value_mismatches="
            << stats.scan_value_mismatches << "\n";
  if (!stats.error.empty()) {
    std::cerr << stats.error << "\n";
  }
  if (!stats.first_error_detail.empty()) {
    std::cerr << stats.first_error_detail << "\n";
  }
}

smart_index::SmartRadixCacheStats collect_radix_cache_stats(
    const std::vector<std::unique_ptr<smart_index::SmartRdmaClient>>
        &clients) {
  smart_index::SmartRadixCacheStats total;
  for (const auto &client : clients) {
    total.merge(client->radix_cache_stats());
  }
  return total;
}

#define SMART_RDMA_STATS_FIELDS(X)                                      \
  X(rdma_await_stages)                                                  \
  X(rdma_atomic_wqes)                                                   \
  X(coordination_read_wqes)                                             \
  X(coordination_write_wqes)                                            \
  X(coordination_read_bytes)                                            \
  X(coordination_write_bytes)                                           \
  X(root_entry_reads)                                                   \
  X(root_entry_read_bytes)                                              \
  X(entry_reads)                                                        \
  X(entry_read_bytes)                                                   \
  X(node_reads)                                                         \
  X(node_read_bytes)                                                    \
  X(node_remain_reads)                                                  \
  X(node_remain_read_bytes)                                             \
  X(leaf_record_reads)                                                  \
  X(leaf_record_read_bytes)                                             \
  X(leaf_full_record_reads)                                             \
  X(leaf_full_record_read_bytes)                                        \
  X(leaf_record_size_race_retries)                                      \
  X(leaf_record_writes)                                                 \
  X(leaf_record_write_bytes)                                            \
  X(leaf_record_single_write_completions)                               \
  X(leaf_record_batched_write_wqes)                                     \
  X(leaf_reverse_pointer_writes)                                        \
  X(leaf_publish_cas)                                                   \
  X(leaf_publish_cas_failures)                                          \
  X(leaf_in_place_meta_reads)                                           \
  X(leaf_in_place_lock_cas)                                             \
  X(leaf_in_place_value_writes)                                         \
  X(leaf_in_place_value_write_bytes)                                    \
  X(leaf_in_place_checksum_writes)                                      \
  X(leaf_in_place_unlock_writes)                                        \
  X(leaf_in_place_write_doorbells)                                      \
  X(leaf_invalidate_writes)                                             \
  X(internal_write_batches)                                             \
  X(internal_write_wqes)                                                \
  X(internal_write_bytes)                                               \
  X(internal_publish_cas)                                               \
  X(internal_publish_type_rebase_attempts)                               \
  X(internal_publish_type_rebase_successes)                              \
  X(reverse_pointer_cas)                                                \
  X(point_insert_cache_starts)                                          \
  X(point_insert_root_starts)                                           \
  X(point_search_cache_starts)                                          \
  X(point_search_root_starts)                                           \
  X(point_leaf_in_place_updates)                                        \
  X(point_leaf_copy_on_write_updates)                                   \
  X(point_leaf_in_place_update_retries)                                 \
  X(local_write_group_acquires)                                         \
  X(local_write_group_waits)                                            \
  X(local_write_group_wait_yields)                                      \
  X(local_write_group_publishers)                                       \
  X(local_write_group_combined)                                         \
  X(local_write_group_hash_conflicts)                                   \
  X(structural_lock_acquires)                                           \
  X(structural_lock_waits)                                              \
  X(structural_lock_wait_yields)                                        \
  X(scan_leaf_batch_requests)                                           \
  X(scan_leaf_batch_reads)                                              \
  X(scan_leaf_batch_read_bytes)                                         \
  X(scan_leaf_batch_records)                                            \
  X(scan_leaf_full_batch_reads)                                         \
  X(scan_leaf_full_batch_read_bytes)                                    \
  X(scan_node_batch_requests)                                           \
  X(scan_node_batch_reads)                                              \
  X(scan_node_batch_read_bytes)                                         \
  X(scan_node_batch_pages)                                              \
  X(scan_exact_leaf_probes)                                             \
  X(scan_exact_leaf_hits)                                               \
  X(scan_exact_leaf_used)                                               \
  X(scan_node_remain_batch_reads)                                       \
  X(scan_node_remain_batch_read_bytes)                                  \
  X(scan_point_cache_leaf_starts) \
  X(scan_point_cache_internal_starts) \
  X(scan_point_cache_completed) \
  X(scan_point_cache_exhausted) \
  X(scan_cache_restarts)                                                \
  X(scan_cache_leaf_invalidations)                                      \
  X(scan_cache_leaf_inconsistent_restarts)                              \
  X(scan_cache_node_invalidations)                                      \
  X(scan_cache_node_type_mismatches)                                    \
  X(scan_cache_boundary_mismatches)                                     \
  X(scan_cache_leaf_full_read_skips)                                    \
  X(scan_duplicate_frame_skips)                                         \
  X(scan_leaf_invalid_retries)                                          \
  X(scan_leaf_inconsistent_retries)                                     \
  X(scan_node_invalid_retries)                                          \
  X(point_leaf_invalid_retries)                                         \
  X(point_leaf_inconsistent_retries)                                    \
  X(point_node_invalid_retries)                                         \
  X(point_cache_leaf_invalidations)                                     \
  X(point_cache_node_invalidations)                                     \
  X(point_cache_node_type_mismatches)                                   \
  X(point_cache_header_mismatches)                                      \
  X(point_cache_write_invalidations)                                    \
  X(point_cache_leaf_full_read_skips)                                  \
  X(fixed_cache_probes)                                                \
  X(fixed_cache_hits)                                                  \
  X(fixed_cache_misses)                                                \
  X(fixed_cache_records)                                               \
  X(fixed_cache_invalidations)                                         \
  X(fixed_cache_lookup_calls)                                          \
  X(fixed_cache_lookup_ns)                                             \
  X(fixed_cache_hit_lookup_ns)                                         \
  X(fixed_cache_miss_lookup_ns)                                        \
  X(fixed_cache_routing_bytes)                                         \
  X(fixed_cache_exact_slot_checks)                                     \
  X(fixed_cache_internal_slot_checks)                                  \
  X(fixed_cache_internal_fallback_steps)                               \
  X(radix_cache_lookup_calls)                                          \
  X(radix_cache_lookup_ns)                                            \
  X(radix_cache_hit_lookup_ns)                                        \
  X(radix_cache_miss_lookup_ns)                                       \
  X(radix_cache_range_lookup_calls)                                   \
  X(radix_cache_range_lookup_ns)                                      \
  X(grow_node4_to8)                                                   \
  X(grow_node8_to16)                                                  \
  X(grow_node16_to32)                                                 \
  X(grow_node32_to64)                                                 \
  X(grow_node64_to128)                                                \
  X(grow_node128_to256)                                               \
  X(grow_insert_behind_probes)                                        \
  X(grow_insert_behind_successes)                                     \
  X(grow_type_cas_batches)                                            \
  X(grow_type_cas_wqes)                                               \
  X(grow_type_cas_retries)                                            \
  X(leaf_collision_splits)                                            \
  X(compressed_prefix_splits)                                        \
  X(remote_alloc_ops)                                                 \
  X(remote_alloc_requested_bytes)                                     \
  X(remote_alloc_aligned_bytes)                                       \
  X(internal_alloc_ops)                                               \
  X(internal_alloc_pages)                                             \
  X(internal_alloc_requested_bytes)                                   \
  X(internal_alloc_aligned_bytes)                                     \
  X(leaf_alloc_ops)                                                   \
  X(leaf_alloc_requested_bytes)                                       \
  X(leaf_alloc_aligned_bytes)

smart_index::SmartRdmaStats collect_rdma_stats(
    const std::vector<std::unique_ptr<smart_index::SmartRdmaClient>>
        &clients) {
  smart_index::SmartRdmaStats total;
  std::unordered_set<const void *> seen_contexts;
  for (const auto &client : clients) {
    total.merge(client->stats());
    smart_index::smart_merge_unique_per_mn_io(
        total, client->rdma_context(), client->per_mn_io_stats(),
        seen_contexts);
  }
  return total;
}

smart_index::SmartRdmaStats rdma_stats_delta(
    const smart_index::SmartRdmaStats &after,
    const smart_index::SmartRdmaStats &before) {
  smart_index::SmartRdmaStats result;
#define ASSIGN_DELTA(field) result.field = after.field - before.field;
  SMART_RDMA_STATS_FIELDS(ASSIGN_DELTA)
#undef ASSIGN_DELTA
  for (size_t i = 0; i < result.scan_node_slot_widths.size(); ++i)
    result.scan_node_slot_widths[i] = after.scan_node_slot_widths[i] - before.scan_node_slot_widths[i];
  for (size_t depth = 0; depth < result.fixed_cache_hit_depth_hist.size();
       ++depth) {
    result.fixed_cache_hit_depth_hist[depth] =
        after.fixed_cache_hit_depth_hist[depth] -
        before.fixed_cache_hit_depth_hist[depth];
  }
  for (size_t mem_id = 0;
       mem_id < smart_index::SmartRdmaStats::kMaxMemoryNodes; ++mem_id) {
    result.read_ops_by_mn[mem_id] =
        after.read_ops_by_mn[mem_id] - before.read_ops_by_mn[mem_id];
    result.read_bytes_by_mn[mem_id] =
        after.read_bytes_by_mn[mem_id] - before.read_bytes_by_mn[mem_id];
    result.write_ops_by_mn[mem_id] =
        after.write_ops_by_mn[mem_id] - before.write_ops_by_mn[mem_id];
    result.write_bytes_by_mn[mem_id] =
        after.write_bytes_by_mn[mem_id] - before.write_bytes_by_mn[mem_id];
    result.remote_alloc_ops_by_mn[mem_id] =
        after.remote_alloc_ops_by_mn[mem_id] -
        before.remote_alloc_ops_by_mn[mem_id];
    result.remote_alloc_aligned_bytes_by_mn[mem_id] =
        after.remote_alloc_aligned_bytes_by_mn[mem_id] -
        before.remote_alloc_aligned_bytes_by_mn[mem_id];
  }
  return result;
}

void print_rdma_stats_fields(const smart_index::SmartRdmaStats &stats) {
  bool first = true;
#define PRINT_FIELD(field)                                               \
  std::cout << (first ? "" : " ") << "smart_" #field "=" << stats.field; \
  first = false;
  SMART_RDMA_STATS_FIELDS(PRINT_FIELD)
#undef PRINT_FIELD
  for (size_t i = 0; i < stats.scan_node_slot_widths.size(); ++i)
    std::cout << " smart_scan_slot_width_" << (4u << i) << "=" << stats.scan_node_slot_widths[i];
  std::cout << " smart_fixed_cache_hit_depth_hist=";
  bool first_depth = true;
  for (size_t depth = 0; depth < stats.fixed_cache_hit_depth_hist.size();
       ++depth) {
    if (stats.fixed_cache_hit_depth_hist[depth] == 0) continue;
    std::cout << (first_depth ? "" : ",") << depth << ":"
              << stats.fixed_cache_hit_depth_hist[depth];
    first_depth = false;
  }
  uint64_t low_read_ops = 0;
  uint64_t low_read_bytes = 0;
  uint64_t low_write_ops = 0;
  uint64_t low_write_bytes = 0;
  for (size_t mem_id = 0;
       mem_id < smart_index::SmartRdmaStats::kMaxMemoryNodes; ++mem_id) {
    low_read_ops += stats.read_ops_by_mn[mem_id];
    low_read_bytes += stats.read_bytes_by_mn[mem_id];
    low_write_ops += stats.write_ops_by_mn[mem_id];
    low_write_bytes += stats.write_bytes_by_mn[mem_id];
  }
  std::cout << " smart_low_read_ops=" << low_read_ops
            << " smart_low_read_bytes=" << low_read_bytes
            << " smart_low_write_ops=" << low_write_ops
            << " smart_low_write_bytes=" << low_write_bytes;
  if (low_read_ops < stats.coordination_read_wqes ||
      low_write_ops < stats.coordination_write_wqes ||
      low_read_bytes < stats.coordination_read_bytes ||
      low_write_bytes < stats.coordination_write_bytes)
    throw std::logic_error("SMART coordination IO exceeds native totals");
  std::cout << " smart_data_read_ops=" << low_read_ops - stats.coordination_read_wqes
            << " smart_data_write_ops=" << low_write_ops - stats.coordination_write_wqes
            << " smart_data_read_bytes=" << low_read_bytes - stats.coordination_read_bytes
            << " smart_data_write_bytes=" << low_write_bytes - stats.coordination_write_bytes
            << " smart_data_atomic_ops=" << stats.rdma_atomic_wqes
            << " smart_data_await_stages=" << stats.rdma_await_stages;
  for (size_t mem_id = 0;
       mem_id < smart_index::SmartRdmaStats::kMaxMemoryNodes; ++mem_id) {
    if (stats.read_ops_by_mn[mem_id] == 0 &&
        stats.write_ops_by_mn[mem_id] == 0) {
      continue;
    }
    std::cout << " smart_mn" << mem_id
              << "_read_ops=" << stats.read_ops_by_mn[mem_id]
              << " smart_mn" << mem_id
              << "_read_bytes=" << stats.read_bytes_by_mn[mem_id]
              << " smart_mn" << mem_id
              << "_write_ops=" << stats.write_ops_by_mn[mem_id]
              << " smart_mn" << mem_id
              << "_write_bytes=" << stats.write_bytes_by_mn[mem_id];
  }
}

void print_rdma_stats(const std::string &label,
                      const smart_index::SmartRdmaStats &stats) {
  if (!label.empty()) {
    std::cout << "phase=" << label << " ";
  }
  print_rdma_stats_fields(stats);
  std::cout << "\n";
}

const char *smart_node_type_name(smart_index::SmartNodeType type) {
  using smart_index::SmartNodeType;
  switch (type) {
  case SmartNodeType::Node4: return "Node4";
  case SmartNodeType::Node8: return "Node8";
  case SmartNodeType::Node16: return "Node16";
  case SmartNodeType::Node32: return "Node32";
  case SmartNodeType::Node64: return "Node64";
  case SmartNodeType::Node128: return "Node128";
  case SmartNodeType::Node256: return "Node256";
  case SmartNodeType::Deleted: return "Deleted";
  }
  return "Unknown";
}

uint32_t occupancy_percentile(
    const std::array<uint64_t, 257> &hist, uint64_t count,
    uint64_t numerator, uint64_t denominator) {
  if (count == 0) return 0;
  const uint64_t target =
      std::max<uint64_t>(1, (count * numerator + denominator - 1) /
                                denominator);
  uint64_t cumulative = 0;
  for (uint32_t value = 0; value < hist.size(); ++value) {
    cumulative += hist[value];
    if (cumulative >= target) return value;
  }
  return static_cast<uint32_t>(hist.size() - 1);
}

void print_structure_bucket(const char *prefix,
                            const smart_index::SmartStructureBucketStats &s) {
  const double occupancy = s.capacity_entries == 0
                               ? 0.0
                               : static_cast<double>(s.occupied_entries) /
                                     s.capacity_entries;
  std::cout << prefix
            << " nodes=" << s.internal_nodes
            << " capacity_entries=" << s.capacity_entries
            << " occupied_entries=" << s.occupied_entries
            << " leaf_entries=" << s.leaf_entries
            << " internal_entries=" << s.internal_entries
            << " occupancy=" << occupancy
            << " entries_p50="
            << occupancy_percentile(s.occupancy_hist, s.internal_nodes, 50, 100)
            << " entries_p90="
            << occupancy_percentile(s.occupancy_hist, s.internal_nodes, 90, 100)
            << " entries_p99="
            << occupancy_percentile(s.occupancy_hist, s.internal_nodes, 99, 100)
            << " entries_max="
            << occupancy_percentile(s.occupancy_hist, s.internal_nodes, 100, 100)
            << " compressed_partial_bytes=" << s.compressed_partial_bytes;
  std::cout << " node_type_hist=";
  bool first = true;
  for (size_t type_index = 1; type_index < s.nodes_by_type.size();
       ++type_index) {
    if (s.nodes_by_type[type_index] == 0) continue;
    std::cout << (first ? "" : ",")
              << smart_node_type_name(
                     static_cast<smart_index::SmartNodeType>(type_index))
              << ":" << s.nodes_by_type[type_index];
    first = false;
  }
  std::cout << " entry_count_hist=";
  first = true;
  for (size_t entries = 0; entries < s.occupancy_hist.size(); ++entries) {
    if (s.occupancy_hist[entries] == 0) continue;
    std::cout << (first ? "" : ",") << entries << ":"
              << s.occupancy_hist[entries];
    first = false;
  }
  std::cout << "\n";
}

void print_structure_stats(const smart_index::SmartStructureStats &stats) {
  std::cout << "SMART structure_summary"
            << " max_depth=" << stats.max_depth
            << " root_leaf_entries=" << stats.root_leaf_entries
            << " invalid_nodes=" << stats.invalid_nodes
            << " reachable_internal_bytes="
            << stats.reachable_internal_bytes
            << " reachable_leaf_record_bytes="
            << stats.reachable_leaf_record_bytes
            << " unknown_leaf_record_lengths="
            << stats.unknown_leaf_record_lengths << " ";
  print_structure_bucket("", stats.total);
  for (size_t type_index = 1; type_index < stats.type.size(); ++type_index) {
    const auto &bucket = stats.type[type_index];
    if (bucket.internal_nodes == 0) continue;
    std::string prefix =
        std::string("SMART structure_type type=") +
        smart_node_type_name(
            static_cast<smart_index::SmartNodeType>(type_index));
    print_structure_bucket(prefix.c_str(), bucket);
  }
  for (size_t depth = 0; depth < stats.depth.size(); ++depth) {
    const auto &bucket = stats.depth[depth];
    if (bucket.internal_nodes == 0) continue;
    std::string prefix =
        std::string("SMART structure_depth depth=") + std::to_string(depth);
    print_structure_bucket(prefix.c_str(), bucket);
  }
}

#undef SMART_RDMA_STATS_FIELDS

void print_radix_cache_stats_fields(
    const smart_index::SmartRadixCacheStats &cache_stats) {
  std::cout << " radix_cache_add_requests="
            << cache_stats.add_requests
            << " radix_cache_entries_added="
            << cache_stats.entries_added
            << " radix_cache_add_redundant_skips="
            << cache_stats.add_redundant_skips
            << " radix_cache_search_requests="
            << cache_stats.search_requests
            << " radix_cache_hits=" << cache_stats.hits
            << " radix_cache_misses=" << cache_stats.misses
            << " radix_cache_search_nodes=" << cache_stats.search_nodes
            << " radix_cache_search_edges=" << cache_stats.search_edges
            << " radix_cache_search_partial_bytes="
            << cache_stats.search_partial_bytes
            << " radix_cache_hit_depth_sum=" << cache_stats.hit_depth_sum
            << " radix_cache_range_requests="
            << cache_stats.range_requests
            << " radix_cache_range_hits=" << cache_stats.range_hits
            << " radix_cache_range_misses="
            << cache_stats.range_misses
            << " radix_cache_range_candidates="
            << cache_stats.range_candidates
            << " radix_cache_range_prefix_entries="
            << cache_stats.range_prefix_entries
            << " radix_cache_range_right_sibling_candidates="
            << cache_stats.range_right_sibling_candidates
            << " radix_cache_range_survivor_requests="
            << cache_stats.range_survivor_requests
            << " radix_cache_range_survivor_hits="
            << cache_stats.range_survivor_hits
            << " radix_cache_range_survivor_misses="
            << cache_stats.range_survivor_misses
            << " radix_cache_range_survivor_candidates="
            << cache_stats.range_survivor_candidates
            << " radix_cache_range_survivor_deepest_candidates="
            << cache_stats.range_survivor_deepest_candidates
            << " radix_cache_range_survivor_ancestor_candidates="
            << cache_stats.range_survivor_ancestor_candidates
            << " radix_cache_range_survivor_border_candidates="
            << cache_stats.range_survivor_border_candidates
            << " radix_cache_invalidations="
            << cache_stats.invalidations
            << " radix_cache_invalidation_misses="
            << cache_stats.invalidation_misses
            << " radix_cache_evictions=" << cache_stats.evictions
            << " radix_cache_hit_depth_hist=";
  bool first_depth = true;
  for (size_t depth = 0; depth < cache_stats.hit_depth_hist.size(); ++depth) {
    if (cache_stats.hit_depth_hist[depth] == 0) continue;
    std::cout << (first_depth ? "" : ",") << depth << ":"
              << cache_stats.hit_depth_hist[depth];
    first_depth = false;
  }
}

void print_radix_cache_snapshot_fields(
    const smart_index::SmartRadixCacheSnapshot &snapshot) {
  std::cout << " radix_cache_allocated_nodes="
            << snapshot.allocated_nodes
            << " radix_cache_allocated_slots="
            << snapshot.allocated_slots
            << " radix_cache_reachable_nodes="
            << snapshot.reachable_nodes
            << " radix_cache_reachable_slots="
            << snapshot.reachable_slots
            << " radix_cache_child_edges=" << snapshot.child_edges
            << " radix_cache_live_entries=" << snapshot.live_entries
            << " radix_cache_cached_records="
            << snapshot.cached_records
            << " radix_cache_entry_content_bytes="
            << snapshot.entry_content_bytes
            << " radix_cache_node_header_bytes="
            << snapshot.node_header_bytes
            << " radix_cache_node_record_bytes="
            << snapshot.node_record_bytes
            << " radix_cache_slot_bytes=" << snapshot.slot_bytes
            << " radix_cache_structural_bytes="
            << snapshot.structural_bytes
            << " radix_cache_total_bytes=" << snapshot.total_bytes
            << " radix_cache_max_route_depth="
            << snapshot.max_route_depth
            << " radix_cache_max_entry_depth="
            << snapshot.max_entry_depth;
}

constexpr const char *kAllocatorStateMagic = "SMART_ALLOC_STATE_V1";

bool read_expected(std::istream &input, const char *expected,
                   std::string *error) {
  std::string token;
  if (!(input >> token)) {
    if (error != nullptr) {
      *error = std::string("allocator state missing token: ") + expected;
    }
    return false;
  }
  if (token != expected) {
    if (error != nullptr) {
      *error = std::string("allocator state expected token '") + expected +
               "' but got '" + token + "'";
    }
    return false;
  }
  return true;
}

bool read_named_u64(std::istream &input, const char *name, uint64_t &value,
                    std::string *error) {
  if (!read_expected(input, name, error)) {
    return false;
  }
  if (!(input >> value)) {
    if (error != nullptr) {
      *error = std::string("allocator state missing value for: ") + name;
    }
    return false;
  }
  return true;
}

bool save_allocator_state(const std::filesystem::path &path,
                          const mart_rdma::RdmaClusterClient &cluster,
                          std::string *error) {
  std::ofstream output(path);
  if (!output.is_open()) {
    if (error != nullptr) {
      *error = "failed to open allocator state for write: " + path.string();
    }
    return false;
  }

  const mart_rdma::RdmaClusterConfig &config = cluster.config();
  output << kAllocatorStateMagic << "\n"
         << "machine_id " << config.machine_id << "\n"
         << "num_compute " << config.num_compute << "\n"
         << "threads " << config.threads << "\n"
         << "coros_per_thread " << config.coros_per_thread << "\n"
         << "remote_mr_id " << config.remote_mr_id << "\n"
         << "source_count " << config.source_count() << "\n";

  for (uint64_t source = 0; source < config.source_count(); ++source) {
    const RAlloc *allocator = cluster.remote_alloc(source);
    output << "source " << source << " last_region "
           << static_cast<uint32_t>(allocator->last_region)
           << " region_count " << allocator->regions.size() << "\n";
    for (size_t region_index = 0; region_index < allocator->regions.size();
         ++region_index) {
      const r_alloc_region &region = allocator->regions[region_index];
      output << "region " << region_index
             << " mem_id " << static_cast<uint32_t>(region.s_addr.mem_id)
             << " start " << region.s_addr.p_addr
             << " total " << region.total_len
             << " offset " << region.offset << "\n";
    }
  }

  if (!output) {
    if (error != nullptr) {
      *error = "failed to write allocator state: " + path.string();
    }
    return false;
  }
  return true;
}

bool load_allocator_state(const std::filesystem::path &path,
                          mart_rdma::RdmaClusterClient &cluster,
                          std::string *error) {
  std::ifstream input(path);
  if (!input.is_open()) {
    if (error != nullptr) {
      *error = "failed to open allocator state for read: " + path.string();
    }
    return false;
  }

  if (!read_expected(input, kAllocatorStateMagic, error)) {
    return false;
  }

  uint64_t machine_id = 0;
  uint64_t num_compute = 0;
  uint64_t threads = 0;
  uint64_t coros_per_thread = 0;
  uint64_t remote_mr_id = 0;
  uint64_t source_count = 0;
  if (!read_named_u64(input, "machine_id", machine_id, error) ||
      !read_named_u64(input, "num_compute", num_compute, error) ||
      !read_named_u64(input, "threads", threads, error) ||
      !read_named_u64(input, "coros_per_thread", coros_per_thread, error) ||
      !read_named_u64(input, "remote_mr_id", remote_mr_id, error) ||
      !read_named_u64(input, "source_count", source_count, error)) {
    return false;
  }

  const mart_rdma::RdmaClusterConfig &config = cluster.config();
  if (machine_id != config.machine_id || num_compute != config.num_compute ||
      threads != config.threads ||
      coros_per_thread != config.coros_per_thread ||
      remote_mr_id != config.remote_mr_id ||
      source_count != config.source_count()) {
    if (error != nullptr) {
      *error = "allocator state config does not match current replay config";
    }
    return false;
  }

  for (uint64_t source = 0; source < source_count; ++source) {
    uint64_t source_id = 0;
    uint64_t last_region = 0;
    uint64_t region_count = 0;
    if (!read_named_u64(input, "source", source_id, error) ||
        !read_named_u64(input, "last_region", last_region, error) ||
        !read_named_u64(input, "region_count", region_count, error)) {
      return false;
    }
    if (source_id != source) {
      if (error != nullptr) {
        *error = "allocator state source order mismatch";
      }
      return false;
    }

    RAlloc *allocator = cluster.remote_alloc(source);
    if (region_count != allocator->regions.size() ||
        (region_count != 0 && last_region >= region_count)) {
      if (error != nullptr) {
        *error = "allocator state region count does not match current replay";
      }
      return false;
    }

    for (uint64_t region_index = 0; region_index < region_count;
         ++region_index) {
      uint64_t parsed_region_index = 0;
      uint64_t mem_id = 0;
      uint64_t start = 0;
      uint64_t total = 0;
      uint64_t offset = 0;
      if (!read_named_u64(input, "region", parsed_region_index, error) ||
          !read_named_u64(input, "mem_id", mem_id, error) ||
          !read_named_u64(input, "start", start, error) ||
          !read_named_u64(input, "total", total, error) ||
          !read_named_u64(input, "offset", offset, error)) {
        return false;
      }
      if (parsed_region_index != region_index ||
          mem_id != allocator->regions[region_index].s_addr.mem_id ||
          start != allocator->regions[region_index].s_addr.p_addr ||
          total != allocator->regions[region_index].total_len ||
          offset > total) {
        if (error != nullptr) {
          *error = "allocator state region does not match current RDMA server";
        }
        return false;
      }
      allocator->regions[region_index].offset = offset;
    }
    allocator->last_region = static_cast<uint32_t>(last_region);
  }

  return true;
}

} // namespace

volatile std::sig_atomic_t g_stop_memory_server = 0;

void request_memory_server_stop(int) { g_stop_memory_server = 1; }

int run_program(int argc, char **argv) {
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
  if (args.fixed_key_size != 0) {
    if ((!ycsb_trace::is_fixed_width_binary_u64_key_mode(args.key_mode)) ||
        args.fixed_key_size < sizeof(uint64_t)) {
      std::cerr << "--key-size is supported only by fixed binary key modes "
                   "and must be at least 8\n";
      return 2;
    }
  }
  if (!args.mem_node && args.cluster.num_compute > 1 &&
      args.run_epoch == 0) {
    std::cerr << "multi-CN SMART requires a shared non-zero --run-epoch\n";
    return 2;
  }
  if (!args.mem_node && args.coordination_timeout_seconds == 0) {
    std::cerr << "--coord-timeout-seconds must be nonzero\n";
    return 2;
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

  std::cout << "trace_value_size="
            << (args.fixed_value_len == 0
                    ? std::string("trace")
                    : std::to_string(args.fixed_value_len))
            << "\n";

  // RdmaClusterClient registers the local MR in this thread.  Pin before
  // trace validation and cluster/cache construction so first-touch placement
  // matches the replay workers.
  if (args.cpu_start >= 0) {
    bind_core(args.cpu_start);
  }

  const std::vector<ReplayPhase> phases = replay_phases(args);
  if (phases.empty()) {
    std::cerr << "--trace-root or --load-trace-root/--run-trace-root is "
                 "required on compute node\n";
    usage(argv[0]);
    return 2;
  }
  for (const ReplayPhase &phase : phases) {
    if (phase.trace_root.empty()) {
      std::cerr << "phase " << phase.label
                << " has no trace root; pass --warmup-trace-root PATH or "
                   "--run-trace-root PATH when using --warmup-max-ops\n";
      return 2;
    }
  }
  if ((args.load_allocator_state || args.save_allocator_state) &&
      args.allocator_state_file.empty()) {
    std::cerr << "--load-allocator-state/--save-allocator-state requires "
                 "--allocator-state-file PATH\n";
    return 2;
  }
  if ((args.load_allocator_state || args.save_allocator_state) &&
      args.remote_allocator_overflow_percent_override &&
      args.cluster.remote_allocator_overflow_percent != 0) {
    std::cerr
        << "allocator checkpoints do not serialize overflow-pool state; "
           "use --remote-allocator-overflow-percent 0\n";
    return 2;
  }
  if (args.use_radix_cache && args.use_fixed_entry_cache) {
    std::cerr << "--radix-cache and --fixed-entry-cache are mutually "
                 "exclusive cache-ablation modes\n";
    return 2;
  }
  if (args.load_allocator_state && args.initialize_root) {
    std::cerr << "--load-allocator-state requires --no-init; otherwise the "
                 "root entry would be reset while allocator offsets are "
                 "restored from an older tree\n";
    return 2;
  }
  for (const ReplayPhase &phase : phases) {
    if (!validate_trace_files(args, phase)) {
      return 2;
    }
  }
  if (!args.initialize_root) {
    for (const ReplayPhase &phase : phases) {
      std::string error;
      const bool has_write_ops =
          phase_contains_write_ops(args, phase, &error);
      if (!error.empty()) {
        std::cerr << error << "\n";
        return 2;
      }
      if (has_write_ops) {
        if (!args.load_allocator_state) {
          std::cerr
              << "--no-init can only attach write traces when allocator "
                 "offsets are restored. Run load and run phases in one "
                 "process, or pass --load-allocator-state with a matching "
                 "--allocator-state-file before using --no-init with "
                 "INSERT/UPDATE/MERGE.\n";
          return 2;
        }
      }
    }
  }

  std::unique_ptr<smart_index::SmartReadCoverage> read_coverage;
  if (args.skip_uncovered_reads || args.filter_uncovered_reads) {
    std::filesystem::path coverage_root = args.read_coverage_trace_root;
    if (coverage_root.empty()) {
      coverage_root = args.load_trace_root;
    }
    if (coverage_root.empty()) {
      std::cerr << "--skip-uncovered-reads/--filter-uncovered-reads requires "
                   "--read-coverage-trace-root PATH or --load-trace-root PATH\n";
      return 2;
    }
    try {
      read_coverage = build_read_coverage(coverage_root);
    } catch (const std::exception &e) {
      std::cerr << e.what() << "\n";
      return 2;
    }
  }

  // SMART's allocator is consumed synchronously between coroutine yields.
  // Pool the four per-coro regions of each worker thread so a structurally hot
  // trace stream cannot exhaust its fixed slice while sibling slices are idle.
  args.cluster.share_remote_allocator_per_thread =
      args.share_remote_allocator_per_thread;
  args.cluster.rdma_context_per_coro = args.rdma_context_per_coro;
  // Checkpoint files currently serialize fixed allocator regions. Keep that
  // legacy workflow on fixed regions until overflow-pool state is part of the
  // checkpoint format; ordinary load+run replays can safely borrow chunks.
  if (args.load_allocator_state || args.save_allocator_state) {
    args.cluster.remote_allocator_overflow_percent = 0;
  } else {
    // Variable-length routing shapes can concentrate structural allocation in
    // one worker. Keep only a small static reservation per source and let
    // threads borrow most capacity from the CN-local pool. A 64 MiB chunk
    // bounds end-of-run stranded space to at most one chunk per active thread.
    if (!args.remote_allocator_overflow_percent_override) {
      args.cluster.remote_allocator_overflow_percent = 90;
    }
    if (!args.remote_allocator_overflow_chunk_override) {
      args.cluster.remote_allocator_overflow_chunk_bytes = 64ULL * MB;
    }
  }
  if (args.invalid_node_cross_qp_confirm ||
      args.verify_unpublished_internal_pages ||
      args.verify_cross_mn_internal_prefix ||
      args.verify_cross_mn_internal_page) {
    args.cluster.use_back_conn = true;
    std::cout << "smart_diagnostic_back_conn=1 invalid_node_cross_qp_confirm="
              << args.invalid_node_cross_qp_confirm
              << " verify_unpublished_internal_pages="
              << args.verify_unpublished_internal_pages
              << " verify_cross_mn_internal_prefix="
              << args.verify_cross_mn_internal_prefix
              << " verify_cross_mn_internal_page="
              << args.verify_cross_mn_internal_page << "\n";
  }
  std::cout << "remote_allocator_shared_per_thread="
            << args.cluster.share_remote_allocator_per_thread
            << " rdma_context_per_coro="
            << args.cluster.rdma_context_per_coro
            << " overflow_percent="
            << args.cluster.remote_allocator_overflow_percent
            << " overflow_chunk_mib="
            << args.cluster.remote_allocator_overflow_chunk_bytes / MB
            << "\n";
  mart_rdma::RdmaClusterClient cluster(args.cluster,
                                       mart_rdma::RdmaIndexKind::Smart);
  dmindex::replay::official_e::MartRun e_run;
  dmindex::replay::official_e::initialize_mart_state(e_run, cluster, args.official_e);
  uint64_t e_load_ops = 0;
  if (args.load_allocator_state) {
    std::string error;
    if (!load_allocator_state(args.allocator_state_file, cluster, &error)) {
      std::cerr << error << "\n";
      return 2;
    }
    std::cout << "loaded allocator_state " << args.allocator_state_file
              << "\n";
  }

  smart_index::SmartRdmaOptions smart_options;
  smart_options.max_operation_retry = args.max_retry;
  smart_options.barrier_yield_us = args.barrier_yield_us;
  smart_options.initialize_root = args.initialize_root;
  smart_options.ready_epoch = START_PTR + sizeof(uint64_t);
  smart_options.run_epoch = args.run_epoch;
  smart_options.coordination_timeout_seconds =
      args.coordination_timeout_seconds;
  smart_options.scan_leaf_batch_max = args.scan_leaf_batch;
  smart_options.scan_node_batch_max = args.scan_node_batch;
  smart_options.scan_point_cache_start = args.scan_point_cache_start;
  smart_options.scan_range_cache_survivors = args.range_cache_survivors;
  smart_options.insert_internal_cache_starts =
      args.insert_internal_cache_starts;
  smart_options.serialize_all_inserts = args.serialize_all_inserts;
  smart_options.serialize_structural_mutations =
      args.serialize_structural_mutations;
  smart_options.serialize_structural_writes =
      args.serialize_structural_writes;
  smart_options.invalid_node_cross_qp_confirm =
      args.invalid_node_cross_qp_confirm;
  smart_options.verify_unpublished_internal_pages =
      args.verify_unpublished_internal_pages;
  smart_options.verify_cross_mn_internal_prefix =
      args.verify_cross_mn_internal_prefix;
  smart_options.verify_cross_mn_internal_page =
      args.verify_cross_mn_internal_page;

  std::unique_ptr<smart_index::SmartLocalLockTable> local_lock_table;
  if (args.use_local_lock_table) {
    local_lock_table =
        std::make_unique<smart_index::SmartLocalLockTable>(
            args.local_lock_num);
  }
  std::unique_ptr<smart_index::SmartRadixCache> radix_cache;
  if (any_phase_uses_radix_cache(phases)) {
    radix_cache = std::make_unique<smart_index::SmartRadixCache>(
        args.radix_cache_mb << 20);
  }
  std::unique_ptr<smart_index::SmartFixedEntryCache> fixed_entry_cache;
  if (args.use_fixed_entry_cache) {
    fixed_entry_cache =
        std::make_unique<smart_index::SmartFixedEntryCache>(
            args.fixed_entry_cache_mb << 20,
            args.fixed_entry_cache_hybrid, args.fixed_entry_cache_prefix_only);
  }
  std::unique_ptr<smart_index::SmartRemoteAllocationAudit>
      remote_allocation_audit;
  if (args.remote_allocation_audit || args.remote_write_intent_audit) {
    remote_allocation_audit =
        std::make_unique<smart_index::SmartRemoteAllocationAudit>(
            args.remote_allocation_audit);
    std::cout << "remote_allocation_audit="
              << args.remote_allocation_audit
              << " remote_write_intent_audit="
              << args.remote_write_intent_audit << "\n";
  }
  std::unique_ptr<smart_index::SmartInternalProvenance>
      internal_provenance;
  if (args.remote_internal_provenance) {
    internal_provenance =
        std::make_unique<smart_index::SmartInternalProvenance>(
            args.cluster.source_count());
    std::cout << "remote_internal_provenance=1 records_per_source="
              << smart_index::SmartInternalProvenance::kRecordsPerSource
              << "\n";
  }

  std::vector<std::unique_ptr<smart_index::SmartRdmaClient>> clients;
  clients.reserve(args.cluster.source_count());
  for (uint64_t thread_id = 0; thread_id < args.cluster.threads; ++thread_id) {
    for (uint64_t coro_id = 0; coro_id < args.cluster.coros_per_thread;
         ++coro_id) {
      const mart_rdma::RdmaCoroId id = cluster.coro_id(thread_id, coro_id);
      clients.emplace_back(std::make_unique<smart_index::SmartRdmaClient>(
          to_smart_id(id), cluster.worker(thread_id),
          cluster.context(thread_id, coro_id),
          cluster.buffer_alloc(id.source_id), cluster.remote_alloc(id.source_id),
          smart_options, local_lock_table.get(), radix_cache.get(),
          fixed_entry_cache.get(), remote_allocation_audit.get(),
          internal_provenance.get()));
    }
  }

  if (!clients.empty()) {
    try {
      cluster.worker(0)->run(clients[0]->init());
    } catch (...) {
      try {
        cluster.worker(0)->run(clients[0]->publish_coordination_failure());
      } catch (...) {
      }
      throw;
    }
  }

  smart_index::SmartTraceReplayStats aggregate;
  smart_index::SmartTraceReplayStats verification_aggregate;
  uint64_t aggregate_elapsed_ms = 0;
  for (ReplayPhase phase : phases) {
    if (phase.query_verification) phase.exact_scan_records=args.exact_scan_global_records ? args.exact_scan_global_records : aggregate.insert_ops;
    const auto phase_stage =
        phase.label.find("verify") != std::string::npos
            ? mart_rdma::CoordinationStage::Verify
            : (phase.label == "load"
                   ? mart_rdma::CoordinationStage::Load
                   : mart_rdma::CoordinationStage::Run);
    for (const auto &client : clients) {
      client->set_coordination_stage(phase_stage);
    }
    ycsb_trace::MappedKeyDictionary shared_key_dictionary;
    const ycsb_trace::MappedKeyDictionary *shared_key_dictionary_ptr =
        nullptr;
    if (ycsb_trace::is_dictionary_key_mode(args.key_mode)) {
      std::string error;
      if (!shared_key_dictionary.open(phase.trace_root / "keys.dict",
                                      &error)) {
        std::cerr << error << "\n";
        return 2;
      }
      shared_key_dictionary_ptr = &shared_key_dictionary;
      std::cout << "phase=" << phase.label
                << " shared_key_dictionary_bytes="
                << shared_key_dictionary.mapped_bytes()
                << " shared_key_dictionary_keys="
                << shared_key_dictionary.size() << "\n";
    }
    if (args.cold_query_cache && phase.label.starts_with("run-")) {
      const bool point = phase.trace_root.filename() == "scan-l1";
      for (auto& client : clients) client->set_scan_point_cache_start(point);
    }
    if (phase.prepare_query || phase.official_e_run) {
      uint64_t removed = 0;
      if (radix_cache) {
        removed=radix_cache->clear_contents_quiescent();
        if (radix_cache->entry_count() || radix_cache->used_bytes())
          throw std::runtime_error("Radix content reset did not empty cache");
      } else if (fixed_entry_cache &&
                 (fixed_entry_cache->prefix_only() || fixed_entry_cache->hybrid())) {
        removed=fixed_entry_cache->valid_entries();
        fixed_entry_cache->clear();
        if (fixed_entry_cache->valid_entries() || fixed_entry_cache->used_bytes())
          throw std::runtime_error("fixed-entry reset did not empty cache");
      } else {
        throw std::runtime_error("missing validated cache for query preparation");
      }
      if (args.cold_query_cache || phase.official_e_run) {
        std::cout << "query_cache_prepare next_phase=" << phase.label
                  << " timed=0 policy=cold resident=0 removed=" << removed << "\n";
      } else {
        for (auto &client:clients) {
          client->set_radix_cache_enabled(radix_cache != nullptr);
          client->set_coordination_stage(mart_rdma::CoordinationStage::Verify);
        }
        ReplayPhase warm;
        warm.label="query_prepare";warm.trace_root=args.load_trace_root;
        warm.max_ops=args.load_max_ops ? args.load_max_ops : args.max_ops;
        warm.verify_inserts=true;warm.use_radix_cache=radix_cache != nullptr;
        ycsb_trace::MappedKeyDictionary load_dictionary;
        const ycsb_trace::MappedKeyDictionary *load_dictionary_ptr=nullptr;
        if (ycsb_trace::is_dictionary_key_mode(args.key_mode)) {
          std::string error;
          if (!load_dictionary.open(warm.trace_root/"keys.dict",&error))
            throw std::runtime_error(error);
          load_dictionary_ptr=&load_dictionary;
        }
        auto checked=run_verify_phase(args,warm,cluster,clients,read_coverage.get(),load_dictionary_ptr);
        if (replay_error_count(checked) || checked.verified_inserts != aggregate.insert_ops)
          throw std::runtime_error("query preparation full Load verification failed");
        std::cout << "query_cache_prepare next_phase=" << phase.label
                  << " timed=0 policy=clear-content-then-full-load-verify"
                  << " removed=" << removed << " verified=" << checked.verified_inserts << "\n";
        for (auto &client:clients) client->set_coordination_stage(phase_stage);
      }
    }
    const auto phase_started_at = std::chrono::steady_clock::now();
    const std::clock_t phase_cpu_started_at = std::clock();
    const auto window_cache_before=collect_radix_cache_stats(clients);
    const smart_index::SmartRdmaStats rdma_stats_before =
        collect_rdma_stats(clients);
    std::vector<uint64_t> stream_completion_ops;
    smart_index::SmartTraceReplayStats phase_stats =
        run_replay_phase(args, phase, cluster, clients, radix_cache.get(),
                         read_coverage.get(), shared_key_dictionary_ptr,
                         &stream_completion_ops,phase.official_e_run?&e_run:nullptr);
    const smart_index::SmartRdmaStats rdma_stats_after =
        collect_rdma_stats(clients);
    const auto window_cache_after=collect_radix_cache_stats(clients);
    const std::clock_t phase_cpu_finished_at = std::clock();
    const auto phase_finished_at = std::chrono::steady_clock::now();
    print_native_stream_completions(phase.label, stream_completion_ops);
    const uint64_t phase_elapsed_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            phase_finished_at - phase_started_at)
            .count());
    aggregate_elapsed_ms += phase_elapsed_ms;
    print_stats(phase.label, phase_stats, phase_elapsed_ms);
    const double phase_cpu_seconds =
        static_cast<double>(phase_cpu_finished_at - phase_cpu_started_at) /
        static_cast<double>(CLOCKS_PER_SEC);
    const double phase_wall_seconds =
        std::max(1e-9, static_cast<double>(phase_elapsed_ms) / 1000.0);
    std::cout << "phase_cpu phase=" << phase.label
              << " cpu_seconds=" << phase_cpu_seconds
              << " cpu_ns_per_op="
              << (phase_stats.total_ops == 0
                      ? 0.0
                      : phase_cpu_seconds * 1e9 /
                            static_cast<double>(phase_stats.total_ops))
              << " average_cores="
              << phase_cpu_seconds / phase_wall_seconds << "\n";
    if (!phase.label.empty()) {
      print_rdma_stats(
          phase.label,
          rdma_stats_delta(rdma_stats_after, rdma_stats_before));
    }
    if (args.collect_radix_cache_stats && phase.use_radix_cache) {
      if (window_cache_after.search_requests<window_cache_before.search_requests) throw std::runtime_error("cache counter reset inside phase: search_requests");
      if (window_cache_after.hits<window_cache_before.hits) throw std::runtime_error("cache counter reset inside phase: hits");
      if (window_cache_after.misses<window_cache_before.misses) throw std::runtime_error("cache counter reset inside phase: misses");
      if (window_cache_after.range_requests<window_cache_before.range_requests) throw std::runtime_error("cache counter reset inside phase: range_requests");
      if (window_cache_after.range_hits<window_cache_before.range_hits) throw std::runtime_error("cache counter reset inside phase: range_hits");
      if (window_cache_after.range_misses<window_cache_before.range_misses) throw std::runtime_error("cache counter reset inside phase: range_misses");
      if (window_cache_after.range_survivor_requests<window_cache_before.range_survivor_requests) throw std::runtime_error("cache counter reset inside phase: range_survivor_requests");
      if (window_cache_after.range_survivor_hits<window_cache_before.range_survivor_hits) throw std::runtime_error("cache counter reset inside phase: range_survivor_hits");
      if (window_cache_after.range_survivor_misses<window_cache_before.range_survivor_misses) throw std::runtime_error("cache counter reset inside phase: range_survivor_misses");
      if (window_cache_after.entries_added<window_cache_before.entries_added) throw std::runtime_error("cache counter reset inside phase: entries_added");
      if (window_cache_after.evictions<window_cache_before.evictions) throw std::runtime_error("cache counter reset inside phase: evictions");
      if (window_cache_after.invalidations<window_cache_before.invalidations) throw std::runtime_error("cache counter reset inside phase: invalidations");
      std::cout << "window_cache_delta phase=" << phase.label
                << " timed=" << !phase.query_verification
                << " global_begin=" << phase.global_begin << " global_end=" << phase.global_end
                << " ops=" << phase_stats.total_ops << " scope=cache-lookups-not-request-hits"
                << " search_requests=" << window_cache_after.search_requests-window_cache_before.search_requests
                << " hits=" << window_cache_after.hits-window_cache_before.hits
                << " misses=" << window_cache_after.misses-window_cache_before.misses
                << " range_requests=" << window_cache_after.range_requests-window_cache_before.range_requests
                << " range_hits=" << window_cache_after.range_hits-window_cache_before.range_hits
                << " range_misses=" << window_cache_after.range_misses-window_cache_before.range_misses
                << " range_survivor_requests=" << window_cache_after.range_survivor_requests-window_cache_before.range_survivor_requests
                << " range_survivor_hits=" << window_cache_after.range_survivor_hits-window_cache_before.range_survivor_hits
                << " range_survivor_misses=" << window_cache_after.range_survivor_misses-window_cache_before.range_survivor_misses
                << " entries_added=" << window_cache_after.entries_added-window_cache_before.entries_added
                << " evictions=" << window_cache_after.evictions-window_cache_before.evictions
                << " invalidations=" << window_cache_after.invalidations-window_cache_before.invalidations << "\n";
    }
    aggregate.merge(phase_stats);

    if (phase.verify_inserts || phase.verify_updates) {
      for (const auto &client : clients) {
        client->set_coordination_stage(
            mart_rdma::CoordinationStage::Verify);
      }
      const auto verify_started_at = std::chrono::steady_clock::now();
      const std::clock_t verify_cpu_started_at = std::clock();
      const smart_index::SmartRdmaStats verify_rdma_before =
          collect_rdma_stats(clients);
      smart_index::SmartTraceReplayStats verify_stats =
          run_verify_phase(args, phase, cluster, clients,
                           read_coverage.get(), shared_key_dictionary_ptr);
      const smart_index::SmartRdmaStats verify_rdma_after =
          collect_rdma_stats(clients);
      const std::clock_t verify_cpu_finished_at = std::clock();
      const auto verify_finished_at = std::chrono::steady_clock::now();
      const uint64_t verify_elapsed_ms = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::milliseconds>(
              verify_finished_at - verify_started_at)
              .count());
      const std::string verify_label =
          phase.label.empty() ? "verify" : phase.label + "_verify";
      print_stats(verify_label, verify_stats, verify_elapsed_ms);
      const double verify_cpu_seconds =
          static_cast<double>(verify_cpu_finished_at -
                              verify_cpu_started_at) /
          static_cast<double>(CLOCKS_PER_SEC);
      const double verify_wall_seconds =
          std::max(1e-9, static_cast<double>(verify_elapsed_ms) / 1000.0);
      std::cout << "phase_cpu phase=" << verify_label
                << " cpu_seconds=" << verify_cpu_seconds
                << " cpu_ns_per_op="
                << (verify_stats.total_ops == 0
                        ? 0.0
                        : verify_cpu_seconds * 1e9 /
                              static_cast<double>(verify_stats.total_ops))
                << " average_cores="
                << verify_cpu_seconds / verify_wall_seconds << "\n";
      print_rdma_stats(
          verify_label,
          rdma_stats_delta(verify_rdma_after, verify_rdma_before));
      if (args.official_e.enabled() && phase.label=="load") {
        dmindex::replay::official_e::require(verify_stats.ok() &&
            verify_stats.verified_inserts==phase_stats.insert_ops,"Official E SMART Load readback");
        e_load_ops=phase_stats.insert_ops;
      }
      verification_aggregate.merge(verify_stats);
    }
  }
  if (args.official_e.enabled()) {
    ReplayPhase final_phase;
    final_phase.label="e_verify_final";
    final_phase.query_verification=true;
    final_phase.use_radix_cache=phases.back().use_radix_cache;
    e_run.final_verify=true;
    for (auto &client : clients)
      client->set_coordination_stage(mart_rdma::CoordinationStage::Verify);
    const auto final=run_replay_phase(args,final_phase,cluster,clients,radix_cache.get(),
                                      nullptr,nullptr,nullptr,&e_run);
    dmindex::replay::official_e::require(final.ok(),"Official E SMART final check");
    std::cout<<"official_e_complete index=smart cn="<<args.cluster.machine_id
             <<" load="<<e_load_ops<<" scans="<<aggregate.scan_ops
             <<" inserts="<<aggregate.insert_ops-e_load_ops<<" returned="<<aggregate.scanned_records
                 <<" gets="<<aggregate.read_ops<<" updates="<<aggregate.update_ops
             <<" final_checked="<<final.read_ops<<" exact_scan_oracle="<<args.official_e.exact_scan_oracle()
             <<" status=PASS\n";
  }
  if (phases.size() > 1) {
    print_stats("total", aggregate, aggregate_elapsed_ms);
  }
  smart_index::SmartRadixCacheSnapshot radix_snapshot;
  if (radix_cache != nullptr) {
    radix_snapshot = radix_cache->snapshot();
  }
  if (radix_cache != nullptr) {
    std::cout << "radix_cache_entries=" << radix_cache->entry_count()
              << " radix_cache_bytes=" << radix_cache->used_bytes()
              << " radix_cache_stats="
              << args.collect_radix_cache_stats;
    print_radix_cache_snapshot_fields(radix_snapshot);
    if (args.collect_radix_cache_stats) {
      print_radix_cache_stats_fields(
          collect_radix_cache_stats(clients));
    }
    std::cout << "\n";
  }
  if (fixed_entry_cache != nullptr) {
    std::cout << "fixed_entry_cache_capacity_bytes="
              << fixed_entry_cache->capacity_bytes()
              << " fixed_entry_cache_allocated_bytes="
              << fixed_entry_cache->allocated_bytes()
              << " fixed_entry_cache_hybrid="
              << (fixed_entry_cache->hybrid() ? 1 : 0)
              << " fixed_entry_cache_used_bytes="
              << fixed_entry_cache->used_bytes()
              << " fixed_entry_cache_allocated_used_bytes="
              << fixed_entry_cache->allocated_used_bytes()
              << " fixed_entry_cache_valid_entries="
              << fixed_entry_cache->valid_entries() << "\n";
  }
  const char *cache_mode =
      radix_cache != nullptr
          ? "radix"
          : (fixed_entry_cache != nullptr ? "fixed" : "off");
  const uint64_t cache_budget_bytes =
      radix_cache != nullptr
          ? radix_cache->capacity_bytes()
          : (fixed_entry_cache != nullptr
                 ? fixed_entry_cache->capacity_bytes()
                 : 0);
  const uint64_t cache_content_used_bytes =
      radix_cache != nullptr
          ? radix_cache->used_bytes()
          : (fixed_entry_cache != nullptr
                 ? fixed_entry_cache->used_bytes()
                 : 0);
  const uint64_t cache_allocated_bytes =
      radix_cache != nullptr
          ? radix_snapshot.total_bytes
          : (fixed_entry_cache != nullptr
                 ? fixed_entry_cache->allocated_bytes()
                 : 0);
  const uint64_t cache_structural_bytes =
      radix_cache != nullptr
          ? radix_snapshot.structural_bytes
          : (cache_allocated_bytes > cache_budget_bytes
                 ? cache_allocated_bytes - cache_budget_bytes
                 : 0);
  std::cout << "smart_cache_summary mode=" << cache_mode
            << " logical_budget_bytes=" << cache_budget_bytes
            << " content_used_bytes=" << cache_content_used_bytes
            << " allocated_bytes=" << cache_allocated_bytes
            << " structural_bytes=" << cache_structural_bytes
            << " scan_cache_start=" << (args.scan_point_cache_start ? "point" : "range")
            << " range_survivors="
            << (radix_cache != nullptr &&
                        !args.scan_point_cache_start && args.range_cache_survivors
                    ? 1
                    : 0)
            << " cached_payload="
            << (radix_cache != nullptr
                    ? "records_addr_and_child_snapshot"
                    : (fixed_entry_cache != nullptr
                           ? "parent_entry_and_child_hint"
                           : "none"))
            << "\n";
  const smart_index::SmartRdmaStats final_rdma_stats =
      collect_rdma_stats(clients);
  std::cout << "rdma_stats_scope final="
            << ((args.verify_inserts || args.verify_updates)
                    ? "lifetime_including_post_verify"
                    : "replay_only")
            << "\n";
  print_rdma_stats("", final_rdma_stats);
  for (size_t mem_id = 0; mem_id < args.cluster.memory_hosts.size();
       ++mem_id) {
    std::cout << "native_mn_resource index=smart"
              << " scope=lifetime_including_init_load_verify_run"
              << " mem_id=" << mem_id
              << " alloc_ops="
              << final_rdma_stats.remote_alloc_ops_by_mn[mem_id]
              << " alloc_bytes="
              << final_rdma_stats.remote_alloc_aligned_bytes_by_mn[mem_id]
              << " read_ops=" << final_rdma_stats.read_ops_by_mn[mem_id]
              << " read_bytes=" << final_rdma_stats.read_bytes_by_mn[mem_id]
              << " write_ops=" << final_rdma_stats.write_ops_by_mn[mem_id]
              << " write_bytes="
              << final_rdma_stats.write_bytes_by_mn[mem_id] << "\n";
  }
  if (args.structure_stats && args.cluster.machine_id == 0 &&
      !clients.empty()) {
    smart_index::SmartStructureStats structure =
        cluster.worker(0)->run(clients[0]->audit_structure());
    print_structure_stats(structure);
    if (args.cluster.num_compute == 1) {
      const uint64_t orphan_internal_bytes =
          final_rdma_stats.internal_alloc_aligned_bytes >
                  structure.reachable_internal_bytes
              ? final_rdma_stats.internal_alloc_aligned_bytes -
                    structure.reachable_internal_bytes
              : 0;
      const uint64_t obsolete_leaf_record_bytes =
          final_rdma_stats.leaf_alloc_aligned_bytes >
                  structure.reachable_leaf_record_bytes
              ? final_rdma_stats.leaf_alloc_aligned_bytes -
                    structure.reachable_leaf_record_bytes
              : 0;
      std::cout << "SMART space_summary scope=1cn"
                << " allocated_internal_bytes="
                << final_rdma_stats.internal_alloc_aligned_bytes
                << " reachable_internal_bytes="
                << structure.reachable_internal_bytes
                << " orphan_internal_bytes=" << orphan_internal_bytes
                << " allocated_leaf_record_bytes="
                << final_rdma_stats.leaf_alloc_aligned_bytes
                << " reachable_leaf_record_bytes="
                << structure.reachable_leaf_record_bytes
                << " obsolete_leaf_record_bytes="
                << obsolete_leaf_record_bytes
                << " unknown_leaf_record_lengths="
                << structure.unknown_leaf_record_lengths << "\n";
    }
  }
  if (remote_allocation_audit != nullptr) {
    std::cout << "smart_remote_allocation_audit_internal_pages="
              << remote_allocation_audit->internal_page_count() << "\n";
  }
  if (internal_provenance != nullptr) {
    std::cout << "smart_internal_provenance_records="
              << internal_provenance->record_count()
              << " dropped=" << internal_provenance->dropped_count()
              << " leaf_writes="
              << internal_provenance->leaf_write_count()
              << " leaf_truncated_sources="
              << internal_provenance->leaf_write_truncated_sources()
              << "\n";
  }
  if (args.save_allocator_state) {
    std::string error;
    if (!save_allocator_state(args.allocator_state_file, cluster, &error)) {
      std::cerr << error << "\n";
      return 2;
    }
    std::cout << "saved allocator_state " << args.allocator_state_file
              << "\n";
  }
  return aggregate.ok() && verification_aggregate.ok() ? 0 : 1;
}

int dmindex::drivers::smart_trace_main(int argc, char **argv) {
  try {
    return run_program(argc, argv);
  } catch (const std::exception &e) {
    std::cerr << "SMART compute error: " << e.what() << "\n";
    return 1;
  }
}
