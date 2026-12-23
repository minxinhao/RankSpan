#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace index_bench {
namespace dart {

// Configuration for DART compute node (CN) and memory node (MN).
// Aligned with dLSM/DEX command-line conventions.
struct DartOptions {
  bool show_help = false;

  // Role
  std::string role = "client";  // "server" or "client"

  // Network
  std::string host = "127.0.0.1";
  std::vector<std::string> memory_hosts;
  std::vector<int> memory_ports;
  int port = 10003;     // DEX uses 10001, dLSM uses another; pick 10003 for DART
  int gid_idx = 3;      // dLSM baseline: gid_idx=3 for IPv4-mapped RDMA
  int ib_port = 1;
  uint32_t mr_id = 233; // Default mr_id used by CoawaitRDMA examples

  // Memory node
  uint64_t mem_gb = 1;

  // Client threads / coroutines
  uint32_t thread_per_compute = 1;
  uint32_t coro_per_thread = 1;
  uint32_t machine_id = 0;      // CN id among multiple compute nodes
  uint32_t num_comp_node = 1;   // Number of compute nodes participating
  uint32_t num_mem_machine = 1; // Number of memory nodes
  // One non-zero epoch is shared by every CN in a benchmark invocation.
  // It prevents a persistent MN's old init/barrier words from satisfying a
  // new run. The cluster runner generates this value once and forwards it.
  uint64_t run_epoch = 0;
  // Coordination waits are outside phase timing. Bound them so one failed CN
  // cannot leave every peer spinning forever at a remote barrier.
  uint64_t coord_timeout_seconds = 300;
  int cpu_start = 0;
  int cpu_stride = 1;

  // Tree tuning
  uint32_t hash_bucket_size = 128; // 64 or 128 bytes per bucket (DART default)
  // Minimum branch-node capacity. Node16/32/64/128 all use the same 128-byte
  // traversal bucket, making them a controlled grow/space ablation. Node256
  // uses DART's direct 8-byte child-slot lookup and is reported separately.
  uint32_t initial_node_slots = 8;
  // Grow protocol used for the compact out-of-place node baseline.
  // `entry_freeze` CAS-freezes every old-node slot (including empty slots)
  // before copying its final image. `locked` retains the earlier node-lock
  // snapshot path for A/B measurements. Entry freezing is enabled by default
  // so benchmarked grow cost includes the remote synchronization needed to
  // close stale writers; parent publication still uses the DART owner lock and
  // is therefore not a complete Arctic helping/SMR implementation.
  bool grow_entry_freeze = true;
  // Ordinary empty-slot insert and structural split protocol. `locked` keeps
  // the node-header lock + post-lock re-read baseline. `cas` publishes only
  // through the target child slot and relies on entry-freeze to arbitrate with
  // grow. The complete entry-freeze protocol is the default; the historical
  // re-read baseline explicitly selects locked grow + locked mutation.
  bool slot_mutation_cas = true;
  // DART always uses the Express Skip Table in the ported implementation.
  uint32_t skip_table_init_depth = 15;
  bool skip_table_lookup = true;
  bool skip_table_maintenance = true;
  // Batch independent EST prefix-bucket reads into one doorbell RTT.
  bool skip_table_doorbell = false;
  uint64_t express_meta_cache_bytes = 0;
  uint64_t index_cache_bytes = 0;
  // Exact-only is an ablation of the DWTree-added internal-prefix cache. The
  // complete budget then stores leaf-bearing intern slots; misses restart from
  // EST/root for reads and from root for writes.
  bool index_cache_exact_only = false;
  // Prefix-only is the complementary ablation: the complete budget stores
  // internal prefix-slot hints and never caches a full-key leaf location.
  bool index_cache_prefix_only = false;
  // Replace the flat direct-mapped prefix table with a compressed local radix
  // directory. The cached DART intern-slot payload and remote stale validation
  // remain unchanged; this mode isolates the local directory organization.
  bool index_cache_radix = false;
  // Diagnostic fairness control: discard all CN-local DART cache state after
  // Load/full verification and before the timed Run phase. Remote tree and EST
  // publication remain unchanged. This models an independent cold-query
  // process without changing the production default.
  bool clear_local_caches_before_run = false;
  // High-frequency clock reads are disabled for throughput runs.  Enable this
  // only for a dedicated cache-latency profiling phase.
  bool cache_latency_stats = false;
  // Optional grow-only timer. Disabled in throughput runs; counter-only grow
  // WQE/bytes and retry reasons remain available without this clock read.
  bool grow_latency_stats = false;
  bool structure_stats = false;
  // Optional CN-local same-key write combining. Exact updates are lock-free by
  // default and rebase a prepared leaf after a lost publish CAS. A non-zero
  // value enables the combining table; the option keeps its historical
  // local_key_lock name so existing benchmark scripts remain compatible.
  uint64_t local_key_lock_slots = 64ULL * 1024ULL;

  // Trace / key format (compatible with ycsb_trace_adapter.h)
  std::string load_trace_root;
  std::vector<std::string> run_trace_roots;
  bool load_enabled = true;
  bool run_enabled = true;
  int key_mode = 1; // ycsb_trace::KeyMode::LogicalU64 by default
  uint32_t fixed_key_size = 0;
  uint32_t fixed_value_len = 0;
  bool preload_trace = false;
  bool independent_query_verify = false, query_verification = false;
  bool cold_query_cache = false;
  uint64_t exact_scan_global_records = 0;
  uint64_t exact_scan_records = 0;
  std::string scan_window_endpoints;
  uint64_t preload_ops = 0;
  uint64_t max_ops = 0; // diagnostic per-stream replay cap; 0 means full trace
  // Optional phase-specific caps. A zero value falls back to max_ops so old
  // scripts keep their original behavior. Keeping these separate allows a
  // full database load followed by a bounded read/scan diagnostic phase.
  uint64_t load_max_ops = 0;
  uint64_t run_max_ops = 0;
  uint64_t replay_progress_interval = 0;
  bool verify_load_search = false;
  bool check_reads = false;
  bool check_scans = false;

  // RDMA worker tuning
  uint64_t tempmp_size = 64ULL * (1ULL << 20); // 64 MB per worker (control/SGE)
  uint64_t buf_per_coro_mb = 1;                // per-coroutine registered MR size
  int max_coro = 256;
  int cq_size = 64;

  // Server lifetime
  uint64_t server_seconds = 0; // 0 means wait for client disconnect (avoid cin.get())

  // Real-RDMA smoke test size
  uint32_t smoke_keys = 10;

  static DartOptions parse(int argc, char** argv);
};

} // namespace dart
} // namespace index_bench
