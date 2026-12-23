#pragma once
#include "deft/deft_local_lock_table.h"
#include "dmindex/replay/backends/dwtree/generator.h"
#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>
namespace dmindex::benchmark::deft_trace {
enum class KvLayout : uint8_t {
  Auto,
  Inline8,
  Record,
  LegacyFixed,
};

struct Options {
  std::string role = "client";
  std::string host = "127.0.0.1";
  std::vector<std::string> memory_hosts;
  std::vector<int> memory_ports;
  int port = 10004;
  int gid_idx = 3;
  int ib_port = 1;
  uint32_t mr_id = 234;
  uint64_t mem_gb = 1;
  uint64_t server_seconds = 0;

  std::filesystem::path load_trace_root;
  std::vector<std::filesystem::path> run_trace_roots;
  bool load_enabled = true;
  bool run_enabled = true;
  bool skip_reset = false;
  bool verify_load_search = false;
  bool verify_load_scan = false;
  bool verify_run_reads = false;
  bool verify_run_scans = false;
  ycsb_trace::KeyMode key_mode = ycsb_trace::KeyMode::LogicalU64;
  uint32_t fixed_key_size = 8;
  // Direct binary default: honor TraceRecord::value_len. Runners may still
  // pass an explicit benchmark-wide override.
  uint32_t fixed_value_len = 0;
  uint64_t replay_progress_interval = 0;
  bool preload_trace = false;
  bool independent_query_verify = false, query_verification = false;
  uint64_t exact_scan_global_records = 0;
  uint64_t exact_scan_records = 0;
  std::string scan_window_endpoints;
  uint64_t window_begin = 0, window_end = 0;
  uint64_t skip_ops = 0;
  uint64_t max_ops = 0;
  // Zero falls back to max_ops for compatibility with existing scripts.
  uint64_t load_max_ops = 0;
  uint64_t run_max_ops = 0;
  uint64_t init_epoch = 1;
  uint64_t coord_timeout_seconds = 300;
  bool enable_cache = false;
  uint32_t cache_size_mb = 64;
  uint32_t direct_full_key_leaf_cache_mb = 0;
  uint32_t common_slot_snapshot_cache_mb = 0;
  uint64_t parent_edge_proof_entries = 65536;
  bool cache_stats = false;
  bool cache_latency_stats = false;
  bool clear_local_caches_before_run = false;
  bool structure_stats = false;
  bool enable_local_lock_table = true;
  uint64_t local_lock_num = index_bench::deft::kDeftLocalLockNum;
  bool serialize_smo = false;
  bool leaf_fast_write_shared_lock = true;
  bool unsafe_write_partial_search = false;
  bool unsafe_write_cache_fast_path = false;
  bool leaf_hash_filter = true;
  KvLayout kv_layout = KvLayout::Auto;

  uint32_t thread_per_compute = 1;
  uint32_t coro_per_thread = 1;
  uint32_t machine_id = 0;
  uint32_t num_comp_node = 1;
  uint32_t num_mem_machine = 1;
  int cpu_start = -1;
  int cpu_stride = 1;

  uint64_t tempmp_size = 64ULL * (1ULL << 20);
  uint64_t buf_per_coro_mb = 8;
  int max_coro = 256;
  int cq_size = 64;
};

inline bool use_legacy_fixed_tree(const Options& opts) {
  return opts.kv_layout == KvLayout::LegacyFixed;
}

inline bool use_native_byte_keys(const Options& opts) {
  return !use_legacy_fixed_tree(opts);
}

inline bool use_inline_fixed_kv(const Options& opts) {
  if (opts.kv_layout == KvLayout::Inline8) return true;
  if (opts.kv_layout == KvLayout::Record ||
      opts.kv_layout == KvLayout::LegacyFixed) {
    return false;
  }
  return opts.fixed_key_size == sizeof(uint64_t) &&
         opts.fixed_value_len == sizeof(uint64_t);
}
}  // namespace dmindex::benchmark::deft_trace
