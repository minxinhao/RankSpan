#include "dmindex/runtime/replay_device.h"
#include "dmindex/benchmark/scan_window_plan.h"
#include "deft/trace_driver.h"
#include "dmindex/replay/backends/deft/native_stats.h"
#include "dmindex/replay/backends/deft/driver_phase.h"
#include "dmindex/runtime/adapters/deft/memory_server.h"
#include "dmindex/runtime/adapters/deft/driver_coordination.h"
#include "deft/deft_index.h"
#include "deft/deft_rdma_ctx.h"
#include "util.h"
#include "dmindex/replay/backends/dwtree/trace_adapter.h"

#include "dmindex/replay/backends/deft/verify_trace.h"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <ctime>
#include <cstdio>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <exception>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {
using namespace dmindex::benchmark::deft_trace;
using namespace dmindex::replay::deft_driver;
using dmindex::runtime::deft_server::run_server;
using namespace dmindex::runtime::deft_driver;

using deft_replay_verify::VerifyAccess;
using deft_replay_verify::make_deft_expected_value_slice;
using deft_replay_verify::normalize_deft_value_for_verify;
using deft_replay_verify::verify_deft_inserted_keys_task;
using deft_replay_verify::verify_deft_read_hits_task;

using index_bench::deft::DeftClient;
using index_bench::deft::DeftByteIndexCache;
using index_bench::deft::DeftByteStructureStats;
using index_bench::deft::DeftIndex;
using index_bench::deft::DeftIndexCache;
using index_bench::deft::DeftIndexCacheStats;
using index_bench::deft::DeftLocalLockStats;
using index_bench::deft::DeftLocalLockTable;
using index_bench::deft::DeftRdmaCluster;
using index_bench::deft::DeftRemoteLayout;
using index_bench::deft::DeftRecordStoreStats;
using index_bench::deft::DeftRdmaStats;
using index_bench::deft::DeftTreeStats;
using index_bench::deft::DeftValue;
using index_bench::deft::kDeftValueInstalling;
using index_bench::deft::kDeftValueNull;
using index_bench::deft::kDeftValuePayloadMask;
using index_test::TraceReplayStats;
using index_test::TraceVerifyStats;





KvLayout parse_kv_layout(std::string value) {
  std::transform(value.begin(), value.end(), value.begin(),
                 [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  if (value == "auto") return KvLayout::Auto;
  if (value == "inline8") return KvLayout::Inline8;
  if (value == "record" || value == "varlen") return KvLayout::Record;
  if (value == "legacy_fixed" || value == "legacy") {
    return KvLayout::LegacyFixed;
  }
  throw std::invalid_argument("unknown --kv_layout: " + value);
}

const char* kv_layout_name(const Options& opts) {
  if (use_legacy_fixed_tree(opts)) return "legacy_fixed_tree";
  if (use_inline_fixed_kv(opts)) return "byte_tree_inline8";
  return "byte_tree_record";
}

uint64_t parse_u64(const char* value) {
  return std::stoull(std::string(value));
}

std::vector<std::string> split_csv(const std::string& value) {
  std::vector<std::string> result;
  size_t begin = 0;
  while (begin <= value.size()) {
    const size_t comma = value.find(',', begin);
    const size_t end = comma == std::string::npos ? value.size() : comma;
    if (end > begin) result.push_back(value.substr(begin, end - begin));
    if (comma == std::string::npos) break;
    begin = comma + 1;
  }
  return result;
}


void print_usage() {
  std::cout
      << "usage:\n"
      << "  test_deft_trace --role server --mem_gb 1 [--port 10004]\n"
      << "  test_deft_trace --role client --hosts <mn0,mn1> "
         "[--ports <p0,p1>] --load_trace_root <dir> "
         "[--run_trace_root <dir>...]\n"
      << "    [--thread_per_compute 1] [--coro_per_thread 1]\n"
      << "    [--init_epoch <nonzero-run-epoch>]\n"
      << "    [--coord_timeout_seconds 300]\n"
      << "    [--key_mode logical_u64|logical_u64_be|logical_u64_be_tail|"
         "binary_u64_le|"
         "ycsb_string|key_dictionary]\n"
      << "    [--key_size 8] [--value_size 0]\n"
      << "    [--kv_layout auto|inline8|record|legacy_fixed]\n"
      << "    [--max_ops N] [--load_max_ops N] [--run_max_ops N]\n"
      << "    [--enable_cache] [--cache_size_mb 64] [--cache_stats]\n"
      << "    [--direct_full_key_leaf_cache_mb 100]\n"
      << "    [--common_slot_snapshot_cache_mb 30]\n"
      << "    [--cache_latency_stats]\n"
      << "    [--clear_local_caches_before_run]\n"
      << "    [--structure_stats]\n"
      << "    [--leaf_hash_filter|--no_leaf_hash_filter]\n"
      << "    [--enable_local_lock_table|--disable_local_lock_table] "
         "[--local_lock_num 65536]\n"
      << "      logical_u64: ticket-window read/write delegation\n"
      << "      byte/string keys: whole-put exact-key write grouping\n";
}

Options parse_args(int argc, char** argv) {
  Options opts;
  for (int i = 1; i < argc; ++i) {
    std::string key = argv[i];
    auto need = [&](const char* name) -> const char* {
      if (i + 1 >= argc) {
        throw std::invalid_argument(std::string(name) + " requires a value");
      }
      return argv[++i];
    };

    if (key == "--role") {
      opts.role = need("--role");
    } else if (key == "--host") {
      opts.host = need("--host");
    } else if (key == "--hosts" || key == "--servers") {
      opts.memory_hosts = split_csv(need(key.c_str()));
    } else if (key == "--port") {
      opts.port = static_cast<int>(parse_u64(need("--port")));
    } else if (key == "--ports" || key == "--server_ports") {
      opts.memory_ports.clear();
      for (const auto& port : split_csv(need(key.c_str()))) {
        opts.memory_ports.push_back(
            static_cast<int>(parse_u64(port.c_str())));
      }
    } else if (key == "--gid_idx") {
      opts.gid_idx = static_cast<int>(parse_u64(need("--gid_idx")));
    } else if (key == "--ib_port") {
      opts.ib_port = static_cast<int>(parse_u64(need("--ib_port")));
    } else if (key == "--mr_id") {
      opts.mr_id = static_cast<uint32_t>(parse_u64(need("--mr_id")));
    } else if (key == "--mem_gb") {
      opts.mem_gb = parse_u64(need("--mem_gb"));
    } else if (key == "--server_seconds") {
      opts.server_seconds = parse_u64(need("--server_seconds"));
    } else if (key == "--load_trace_root") {
      opts.load_trace_root = need("--load_trace_root");
    } else if (key == "--run_trace_root") {
      opts.run_trace_roots.emplace_back(need("--run_trace_root"));
    } else if (key == "--scan_window_endpoints") {
      opts.scan_window_endpoints=need("--scan_window_endpoints");
    } else if (key == "--exact_scan_global_records") {
      opts.exact_scan_global_records = parse_u64(need("--exact_scan_global_records"));
    } else if (key == "--independent_query_verify") {
      opts.independent_query_verify=true;
    } else if (key == "--preload_trace") {
      opts.preload_trace = true;
    } else if (key == "--skip_load") {
      opts.load_enabled = false;
    } else if (key == "--skip_run") {
      opts.run_enabled = false;
    } else if (key == "--skip_reset") {
      opts.skip_reset = true;
    } else if (key == "--clear_local_caches_before_run") {
      opts.clear_local_caches_before_run = true;
    } else if (key == "--verify_load_search" || key == "--verify_load") {
      opts.verify_load_search = true;
    } else if (key == "--verify_load_scan") {
      opts.verify_load_scan = true;
    } else if (key == "--verify_run_reads") {
      opts.verify_run_reads = true;
    } else if (key == "--verify_run_scans") {
      opts.verify_run_scans = true;
    } else if (key == "--key_mode") {
      opts.key_mode = ycsb_trace::parse_key_mode(need("--key_mode"));
    } else if (key == "--key_size") {
      opts.fixed_key_size = static_cast<uint32_t>(parse_u64(need("--key_size")));
    } else if (key == "--value_size") {
      opts.fixed_value_len =
          static_cast<uint32_t>(parse_u64(need("--value_size")));
    } else if (key == "--kv_layout" || key == "--kv-layout") {
      opts.kv_layout = parse_kv_layout(need(key.c_str()));
    } else if (key == "--replay_progress_interval" ||
               key == "--trace_progress_interval") {
      opts.replay_progress_interval = parse_u64(need(key.c_str()));
    } else if (key == "--skip_ops") {
      opts.skip_ops = parse_u64(need("--skip_ops"));
    } else if (key == "--max_ops") {
      opts.max_ops = parse_u64(need("--max_ops"));
    } else if (key == "--load_max_ops") {
      opts.load_max_ops = parse_u64(need("--load_max_ops"));
    } else if (key == "--run_max_ops") {
      opts.run_max_ops = parse_u64(need("--run_max_ops"));
    } else if (key == "--init_epoch") {
      opts.init_epoch = parse_u64(need("--init_epoch"));
    } else if (key == "--coord_timeout_seconds" ||
               key == "--coord-timeout-seconds") {
      opts.coord_timeout_seconds = parse_u64(need(key.c_str()));
    } else if (key == "--enable_cache") {
      opts.enable_cache = true;
    } else if (key == "--cache_size_mb") {
      opts.cache_size_mb =
          static_cast<uint32_t>(parse_u64(need("--cache_size_mb")));
    } else if (key == "--direct_full_key_leaf_cache_mb") {
      opts.direct_full_key_leaf_cache_mb = static_cast<uint32_t>(
          parse_u64(need("--direct_full_key_leaf_cache_mb")));
    } else if (key == "--common_slot_snapshot_cache_mb") {
      opts.common_slot_snapshot_cache_mb = static_cast<uint32_t>(
          parse_u64(need("--common_slot_snapshot_cache_mb")));
    } else if (key == "--parent_edge_proof_entries") {
      opts.parent_edge_proof_entries =
          parse_u64(need("--parent_edge_proof_entries"));
    } else if (key == "--cache_stats") {
      opts.cache_stats = true;
    } else if (key == "--cache_latency_stats") {
      opts.cache_latency_stats = true;
    } else if (key == "--structure_stats") {
      opts.structure_stats = true;
    } else if (key == "--enable_local_lock_table") {
      opts.enable_local_lock_table = true;
    } else if (key == "--disable_local_lock_table") {
      opts.enable_local_lock_table = false;
    } else if (key == "--local_lock_num") {
      opts.local_lock_num = parse_u64(need("--local_lock_num"));
    } else if (key == "--serialize_smo") {
      opts.serialize_smo = true;
    } else if (key == "--no_serialize_smo") {
      opts.serialize_smo = false;
    } else if (key == "--leaf_fast_write_shared_lock") {
      opts.leaf_fast_write_shared_lock = true;
    } else if (key == "--leaf_fast_write_x_lock") {
      opts.leaf_fast_write_shared_lock = false;
    } else if (key == "--unsafe_write_partial_search") {
      opts.unsafe_write_partial_search = true;
    } else if (key == "--unsafe_write_cache_fast_path") {
      opts.unsafe_write_cache_fast_path = true;
    } else if (key == "--leaf_hash_filter") {
      opts.leaf_hash_filter = true;
    } else if (key == "--no_leaf_hash_filter") {
      opts.leaf_hash_filter = false;
    } else if (key == "--thread_per_compute" || key == "--threads") {
      opts.thread_per_compute =
          static_cast<uint32_t>(parse_u64(need(key.c_str())));
    } else if (key == "--coro_per_thread" || key == "--coro") {
      opts.coro_per_thread =
          static_cast<uint32_t>(parse_u64(need(key.c_str())));
    } else if (key == "--machine_id") {
      opts.machine_id = static_cast<uint32_t>(parse_u64(need("--machine_id")));
    } else if (key == "--num_comp" || key == "--num_compute") {
      opts.num_comp_node = static_cast<uint32_t>(parse_u64(need(key.c_str())));
    } else if (key == "--num_mem_machine") {
      opts.num_mem_machine =
          static_cast<uint32_t>(parse_u64(need("--num_mem_machine")));
    } else if (key == "--cpu_start") {
      opts.cpu_start = static_cast<int>(parse_u64(need("--cpu_start")));
    } else if (key == "--cpu_stride") {
      opts.cpu_stride = static_cast<int>(parse_u64(need("--cpu_stride")));
    } else if (key == "--tempmp_size") {
      opts.tempmp_size = parse_u64(need("--tempmp_size"));
    } else if (key == "--buf_per_coro_mb") {
      opts.buf_per_coro_mb = parse_u64(need("--buf_per_coro_mb"));
    } else if (key == "--max_coro") {
      opts.max_coro = static_cast<int>(parse_u64(need("--max_coro")));
    } else if (key == "--cq_size") {
      opts.cq_size = static_cast<int>(parse_u64(need("--cq_size")));
    } else if (key == "-h" || key == "--help") {
      print_usage();
      std::exit(0);
    } else {
      throw std::invalid_argument("unknown argument: " + key);
    }
  }
  if (opts.role != "server" && opts.init_epoch == 0) {
    throw std::invalid_argument("--init_epoch must be nonzero");
  }
  if (opts.role != "server" && opts.coord_timeout_seconds == 0) {
    throw std::invalid_argument("--coord_timeout_seconds must be nonzero");
  }
  if (opts.memory_hosts.empty()) opts.memory_hosts.push_back(opts.host);
  if (opts.memory_ports.empty()) {
    opts.memory_ports.assign(opts.memory_hosts.size(), opts.port);
  }
  if (opts.memory_ports.size() != opts.memory_hosts.size()) {
    throw std::invalid_argument(
        "--ports count must match --hosts count");
  }
  if (opts.memory_hosts.size() >
      index_bench::deft::DeftRdmaStats::kMaxMemoryNodes) {
    throw std::invalid_argument("Deft supports at most 8 memory nodes");
  }
  opts.num_mem_machine =
      static_cast<uint32_t>(opts.memory_hosts.size());
  return opts;
}








void require_trace_root(const std::filesystem::path& trace_root,
                        const char* phase_name) {
  if (trace_root.empty()) {
    throw std::invalid_argument(std::string(phase_name) +
                                " trace root is empty");
  }
  if (!std::filesystem::exists(trace_root)) {
    throw std::invalid_argument(std::string(phase_name) +
                                " trace root does not exist: " +
                                trace_root.string());
  }
  if (!std::filesystem::is_directory(trace_root)) {
    throw std::invalid_argument(std::string(phase_name) +
                                " trace root is not a directory: " +
                                trace_root.string());
  }
}

void validate_trace_files_no_delete(const Options& opts,
                                    const std::filesystem::path& trace_root,
                                    const char* phase_name) {
  for (uint32_t thread_id = 0; thread_id < opts.thread_per_compute;
       ++thread_id) {
    for (uint32_t coro_id = 0; coro_id < opts.coro_per_thread; ++coro_id) {
      ycsb_trace::GeneratorConfig config;
      config.trace_root = trace_root;
      config.cn_id = opts.machine_id;
      config.thread_id = thread_id;
      config.coro_id = coro_id;
      config.coro_per_thread = opts.coro_per_thread;
      config.key_mode = opts.key_mode;
      config.fixed_key_size = opts.fixed_key_size;
      ycsb_trace::TraceGenerator generator;
      std::string error;
      if (!generator.open(config, &error)) {
        throw std::runtime_error(std::string(phase_name) +
                                 " trace preflight failed: " + error);
      }
      if (!ycsb_trace::validate_no_delete_operations(generator, &error)) {
        throw std::runtime_error(error);
      }
    }
  }
}

void zero_remote_region(DeftReplayStream& driver_stream, uint64_t remote_offset,
                        uint64_t length) {
  if (length == 0) {
    return;
  }
  const uint64_t chunk_size = std::min<uint64_t>(
      length, static_cast<uint64_t>(driver_stream.client->local_buf_size()));
  if (chunk_size == 0) {
    throw std::runtime_error("Deft reset buffer size is zero");
  }
  std::memset(driver_stream.client->local_buf(), 0,
              static_cast<size_t>(chunk_size));
  auto zero_task = [&driver_stream, remote_offset, length,
                    chunk_size]() -> ::task<> {
    uint64_t written = 0;
    while (written < length) {
      const uint64_t step = std::min(chunk_size, length - written);
      co_await driver_stream.client->rdma_ctx()->write(
          remote_offset + written, driver_stream.client->local_buf(), step);
      written += step;
    }
  };
  driver_stream.client->rdma_ctx()->client()->run(zero_task());
}












void print_rdma_stats(const std::string& phase_name, uint32_t machine_id,
                      const DeftRdmaStats& stats) {
  std::cout << "Deft " << phase_name << " rdma stats cn=" << machine_id
            << " read_completion_groups=" << stats.read_completion_groups
            << " write_completion_groups=" << stats.write_completion_groups
            << " atomic_completion_groups=" << stats.atomic_completion_groups
            << " completion_groups="
            << (stats.read_completion_groups + stats.write_completion_groups +
                stats.atomic_completion_groups)
            << " dependent_address_stages="
            << stats.dependent_address_stages
            << " reads=" << stats.read_ops
            << " read_bytes=" << stats.read_bytes
            << " read_doorbell_batches=" << stats.read_doorbell_batches
            << " read_doorbell_wqes=" << stats.read_doorbell_wqes
            << " read_doorbell_bytes=" << stats.read_doorbell_bytes
            << " faa_read_batches=" << stats.faa_read_batches
            << " faa_read_wqes=" << stats.faa_read_wqes
            << " writes=" << stats.write_ops
            << " write_bytes=" << stats.write_bytes
            << " pure_reads=" << stats.pure_read_ops
            << " pure_writes=" << stats.pure_write_ops
            << " cas=" << stats.cas_ops
            << " cas_mask=" << stats.cas_mask_ops
            << " faa=" << stats.faa_ops
            << " faa_mask=" << stats.faa_mask_ops
            << " metadata_reads=" << stats.metadata_read_ops
            << " metadata_read_bytes=" << stats.metadata_read_bytes
            << " page_reads=" << stats.page_read_ops
            << " page_read_bytes=" << stats.page_read_bytes
            << " record_reads=" << stats.record_read_ops
            << " record_read_bytes=" << stats.record_read_bytes
            << " metadata_writes=" << stats.metadata_write_ops
            << " metadata_write_bytes=" << stats.metadata_write_bytes
            << " page_writes=" << stats.page_write_ops
            << " page_write_bytes=" << stats.page_write_bytes
            << " record_writes=" << stats.record_write_ops
            << " record_write_bytes=" << stats.record_write_bytes
            << " lock_atomics=" << stats.lock_atomic_ops
            << " publish_atomics=" << stats.publish_atomic_ops
            << " other_atomics=" << stats.other_atomic_ops << "\n";
  for (size_t mem_id = 0; mem_id < DeftRdmaStats::kMaxMemoryNodes;
       ++mem_id) {
    if (stats.read_ops_by_mn[mem_id] == 0 &&
        stats.write_ops_by_mn[mem_id] == 0 &&
        stats.atomic_ops_by_mn[mem_id] == 0 &&
        stats.remote_alloc_ops_by_mn[mem_id] == 0) {
      continue;
    }
    std::cout << "Deft " << phase_name << " mn stats cn=" << machine_id
              << " mem_id=" << mem_id
              << " reads=" << stats.read_ops_by_mn[mem_id]
              << " read_bytes=" << stats.read_bytes_by_mn[mem_id]
              << " writes=" << stats.write_ops_by_mn[mem_id]
              << " write_bytes=" << stats.write_bytes_by_mn[mem_id]
              << " atomics=" << stats.atomic_ops_by_mn[mem_id]
              << " alloc_ops=" << stats.remote_alloc_ops_by_mn[mem_id]
              << " alloc_bytes=" << stats.remote_alloc_bytes_by_mn[mem_id]
              << "\n";
  }
}

void print_structure_stats(const DeftByteStructureStats& stats,
                           const DeftRdmaStats& allocations) {
  const uint64_t allocated_page_bytes = allocations.page_alloc_bytes;
  const uint64_t allocated_record_bytes =
      allocations.remote_alloc_bytes >= allocations.page_alloc_bytes
          ? allocations.remote_alloc_bytes - allocations.page_alloc_bytes
          : 0;
  const uint64_t orphan_page_bytes =
      allocated_page_bytes >= stats.reachable_page_bytes
          ? allocated_page_bytes - stats.reachable_page_bytes
          : 0;
  const uint64_t obsolete_record_bytes =
      allocated_record_bytes >= stats.reachable_record_bytes
          ? allocated_record_bytes - stats.reachable_record_bytes
          : 0;
  std::cout << "Deft structure stats root_level="
            << static_cast<uint32_t>(stats.root_level)
            << " leaf_pages=" << stats.leaf_pages
            << " internal_pages=" << stats.internal_pages
            << " invalid_pages=" << stats.invalid_pages
            << " leaf_occupied=" << stats.leaf_occupied_entries
            << " leaf_capacity=" << stats.leaf_capacity_entries
            << " internal_occupied=" << stats.internal_occupied_entries
            << " internal_capacity=" << stats.internal_capacity_entries
            << " live_records=" << stats.reachable_record_count
            << " unknown_record_lengths=" << stats.unknown_record_lengths
            << " allocated_page_bytes=" << allocated_page_bytes
            << " reachable_page_bytes=" << stats.reachable_page_bytes
            << " orphan_page_bytes=" << orphan_page_bytes
            << " allocated_record_bytes=" << allocated_record_bytes
            << " reachable_record_bytes=" << stats.reachable_record_bytes
            << " obsolete_record_bytes=" << obsolete_record_bytes
            << " leaf_occupancy_hist=";
  for (size_t i = 0; i < stats.leaf_occupancy_hist.size(); ++i) {
    if (stats.leaf_occupancy_hist[i] != 0)
      std::cout << i << ':' << stats.leaf_occupancy_hist[i] << ',';
  }
  std::cout << " internal_occupancy_hist=";
  for (size_t i = 0; i < stats.internal_occupancy_hist.size(); ++i) {
    if (stats.internal_occupancy_hist[i] != 0)
      std::cout << i << ':' << stats.internal_occupancy_hist[i] << ',';
  }
  std::cout << '\n';
}



void print_tree_stats(const std::string& phase_name, uint32_t machine_id,
                      const DeftTreeStats& stats) {
  if (stats.leaf_splits == 0 && stats.internal_splits == 0 &&
      stats.root_splits == 0 && stats.leaf_right_link_follows == 0 &&
      stats.internal_right_link_follows == 0 &&
      stats.parent_sibling_follows == 0 &&
      stats.parent_recovery_attempts == 0 &&
      stats.parent_recovery_successes == 0 &&
      stats.parent_recovery_failures == 0 &&
      stats.parent_recovery_budget_exhausted == 0 &&
      stats.stale_parent_retries == 0 &&
      stats.ancestor_hint_refreshes == 0 &&
      stats.leaf_parent_link_repairs == 0 &&
      stats.internal_parent_link_repairs == 0 &&
      stats.parent_duplicate_inserts == 0 &&
      stats.parent_insert_returns == 0 &&
      stats.parent_authoritative_scans == 0 &&
      stats.exact_update_cas_attempts == 0 &&
      stats.exact_update_cas_successes == 0 &&
      stats.exact_update_cas_failures == 0 &&
      stats.sx_shared_lock_acquires == 0 &&
      stats.sx_exclusive_lock_acquires == 0 &&
      stats.point_leaf_partial_batches == 0 &&
      stats.scan_leaf_pages == 0 &&
      stats.scan_leaf_candidate_records == 0 &&
      stats.leaf_hash_checks == 0 &&
      stats.leaf_hash_rejects == 0 && stats.common_slot_searches == 0 &&
      stats.common_slot_fills == 0) {
    return;
  }
  std::cout << "Deft " << phase_name << " tree stats"
            << " cn=" << machine_id
            << " leaf_splits=" << stats.leaf_splits
            << " internal_splits=" << stats.internal_splits
            << " root_splits=" << stats.root_splits
            << " leaf_right_link_follows="
            << stats.leaf_right_link_follows
            << " internal_right_link_follows="
            << stats.internal_right_link_follows
            << " parent_sibling_follows="
            << stats.parent_sibling_follows
            << " parent_recovery_attempts="
            << stats.parent_recovery_attempts
            << " parent_recovery_successes="
            << stats.parent_recovery_successes
            << " parent_recovery_failures="
            << stats.parent_recovery_failures
            << " parent_recovery_budget_exhausted="
            << stats.parent_recovery_budget_exhausted
            << " stale_parent_retries=" << stats.stale_parent_retries
            << " ancestor_hint_refreshes="
            << stats.ancestor_hint_refreshes
            << " leaf_parent_link_repairs="
            << stats.leaf_parent_link_repairs
            << " internal_parent_link_repairs="
            << stats.internal_parent_link_repairs
            << " parent_duplicate_inserts="
            << stats.parent_duplicate_inserts
            << " parent_owns_child_checks="
            << stats.parent_owns_child_checks
            << " parent_owns_child_true="
            << stats.parent_owns_child_true
            << " parent_owns_child_false="
            << stats.parent_owns_child_false
            << " parent_owns_child_no_parent="
            << stats.parent_owns_child_no_parent
            << " parent_left_slot_present="
            << stats.parent_left_slot_present
            << " parent_left_slot_missing="
            << stats.parent_left_slot_missing
            << " parent_right_child_published="
            << stats.parent_right_child_published
            << " parent_right_child_missing="
            << stats.parent_right_child_missing
            << " parent_missing_left_repair_entered="
            << stats.parent_missing_left_repair_entered
            << " parent_missing_left_repair_succeeded="
            << stats.parent_missing_left_repair_succeeded
            << " parent_missing_left_repair_failed="
            << stats.parent_missing_left_repair_failed
            << " parent_insert_returns="
            << stats.parent_insert_returns
            << " parent_insert_completion_events="
            << stats.parent_insert_completion_events
            << " parent_publication_progress_events="
            << stats.parent_publication_progress_events
            << " parent_insert_no_progress_returns="
            << stats.parent_insert_no_progress_returns
            << " parent_return_root_created="
            << stats.parent_return_root_created
            << " parent_return_right_existing_left_present="
            << stats.parent_return_right_existing_left_present
            << " parent_return_duplicate_separator="
            << stats.parent_return_duplicate_separator
            << " parent_return_new_separator="
            << stats.parent_return_new_separator
            << " parent_authoritative_scans="
            << stats.parent_authoritative_scans
            << " parent_cross_parent_owned_completions="
            << stats.parent_cross_parent_owned_completions
            << " parent_authoritative_conflicts="
            << stats.parent_authoritative_conflicts
            << " parent_monotonic_tag_mismatches="
            << stats.parent_monotonic_tag_mismatches
            << " parent_paired_root_retries="
            << stats.parent_paired_root_retries
            << " exact_update_cas_attempts="
            << stats.exact_update_cas_attempts
            << " exact_update_cas_successes="
            << stats.exact_update_cas_successes
            << " exact_update_cas_failures="
            << stats.exact_update_cas_failures
            << " sx_shared_lock_acquires="
            << stats.sx_shared_lock_acquires
            << " sx_exclusive_lock_acquires="
            << stats.sx_exclusive_lock_acquires
            << " sx_shared_lock_waits=" << stats.sx_shared_lock_waits
            << " sx_exclusive_lock_waits=" << stats.sx_exclusive_lock_waits
            << " sx_lock_wait_polls=" << stats.sx_lock_wait_polls
            << " point_leaf_partial_batches="
            << stats.point_leaf_partial_batches
            << " point_leaf_partial_wqes="
            << stats.point_leaf_partial_wqes
            << " point_leaf_partial_bytes="
            << stats.point_leaf_partial_bytes
            << " scan_leaf_pages=" << stats.scan_leaf_pages
            << " scan_leaf_candidate_records="
            << stats.scan_leaf_candidate_records
            << " leaf_hash_checks=" << stats.leaf_hash_checks
            << " leaf_hash_rejects=" << stats.leaf_hash_rejects
            << " common_slot_hits=" << stats.common_slot_hits << "/"
            << stats.common_slot_searches
            << " common_slot_misses=" << stats.common_slot_misses
            << " common_slot_stale=" << stats.common_slot_stale
            << " common_slot_fills=" << stats.common_slot_fills
            << " common_slot_invalidations="
            << stats.common_slot_invalidations
            << " common_slot_speculative_records="
            << stats.common_slot_speculative_record_reads
            << " common_slot_same_mn="
            << stats.common_slot_same_mn_validations
            << " common_slot_cross_mn="
            << stats.common_slot_cross_mn_validations
            << " common_slot_validation_wqes="
            << stats.common_slot_validation_wqes
            << " common_slot_validation_bytes="
            << stats.common_slot_validation_bytes
            << " common_slot_same_mn_combined_attempts="
            << stats.common_slot_same_mn_combined_attempts
            << " common_slot_same_mn_combined_hits="
            << stats.common_slot_same_mn_combined_hits
            << " common_slot_same_mn_combined_fallbacks="
            << stats.common_slot_same_mn_combined_fallbacks
            << " common_slot_same_mn_combined_wqes="
            << stats.common_slot_same_mn_combined_wqes
            << " common_slot_same_mn_combined_bytes="
            << stats.common_slot_same_mn_combined_bytes
            << "\n";
}

void print_record_stats(const std::string& phase_name, uint32_t machine_id,
                        const DeftRecordStoreStats& stats) {
  if (stats.records_written == 0 && stats.records_read == 0 &&
      stats.record_batch_calls == 0)
    return;
  std::cout << "Deft " << phase_name << " record stats"
            << " cn=" << machine_id
            << " records_written=" << stats.records_written
            << " bytes_written=" << stats.record_bytes_written
            << " records_read=" << stats.records_read
            << " bytes_read=" << stats.record_bytes_read
            << " header_probes=" << stats.header_probes
            << " tail_reads=" << stats.tail_reads
            << " key_prefix_reads=" << stats.key_prefix_reads
            << " key_prefix_bytes=" << stats.key_prefix_bytes
            << " key_tail_reads=" << stats.key_tail_reads
            << " key_tail_bytes=" << stats.key_tail_bytes
            << " batch_calls=" << stats.record_batch_calls
            << " batch_records=" << stats.record_batch_records
            << " batch_doorbells=" << stats.record_batch_doorbells << "\n";
}

void print_local_lock_stats(const std::string& phase_name,
                            uint32_t machine_id,
                            const DeftLocalLockStats& stats) {
  if (stats.read_acquires == 0 && stats.write_acquires == 0) {
    return;
  }
  const double read_delegation_rate =
      stats.read_acquires == 0
          ? 0.0
          : static_cast<double>(stats.read_delegations) /
                static_cast<double>(stats.read_acquires);
  const double read_conflict_rate =
      stats.read_acquires == 0
          ? 0.0
          : static_cast<double>(stats.read_conflicts) /
                static_cast<double>(stats.read_acquires);
  const double write_delegation_rate =
      stats.write_acquires == 0
          ? 0.0
          : static_cast<double>(stats.write_delegations) /
                static_cast<double>(stats.write_acquires);
  const double write_conflict_rate =
      stats.write_acquires == 0
          ? 0.0
          : static_cast<double>(stats.write_conflicts) /
                static_cast<double>(stats.write_acquires);
  const double write_combine_rate =
      stats.write_acquires == 0
          ? 0.0
          : static_cast<double>(stats.write_combines) /
                static_cast<double>(stats.write_acquires);
  std::cout << "Deft " << phase_name << " local lock stats"
            << " cn=" << machine_id
            << " read_acquires=" << stats.read_acquires
            << " read_delegations=" << stats.read_delegations
            << " read_conflicts=" << stats.read_conflicts
            << " read_delegation_rate=" << read_delegation_rate
            << " read_conflict_rate=" << read_conflict_rate
            << " write_acquires=" << stats.write_acquires
            << " write_delegations=" << stats.write_delegations
            << " write_conflicts=" << stats.write_conflicts
            << " write_combines=" << stats.write_combines
            << " write_hash_conflicts=" << stats.write_hash_conflicts
            << " write_delegation_rate=" << write_delegation_rate
            << " write_conflict_rate=" << write_conflict_rate
            << " write_combine_rate=" << write_combine_rate
            << "\n";
}

void print_cache_stats(const std::string& phase_name, uint32_t machine_id,
                       const DeftIndexCacheStats& stats) {
  if (stats.lookups == 0 && stats.full_fills == 0 &&
      stats.subnode_fills == 0 && stats.invalidations == 0 &&
      stats.entries == 0) {
    return;
  }
  const double hit_rate =
      stats.lookups == 0
          ? 0.0
          : static_cast<double>(stats.hits) /
                static_cast<double>(stats.lookups);
  const double avg_lookup_ns =
      stats.lookups == 0
          ? 0.0
          : static_cast<double>(stats.lookup_ns) /
                static_cast<double>(stats.lookups);
  const double avg_hit_lookup_ns =
      stats.hits == 0
          ? 0.0
          : static_cast<double>(stats.hit_lookup_ns) /
                static_cast<double>(stats.hits);
  const double avg_miss_lookup_ns =
      stats.misses == 0
          ? 0.0
          : static_cast<double>(stats.miss_lookup_ns) /
                static_cast<double>(stats.misses);
  std::cout << "Deft " << phase_name << " cache stats"
            << " cn=" << machine_id
            << " lookups=" << stats.lookups
            << " hits=" << stats.hits
            << " misses=" << stats.misses
            << " hit_rate=" << hit_rate
            << " miss_empty=" << stats.miss_empty
            << " miss_range=" << stats.miss_range
            << " miss_group=" << stats.miss_group
            << " miss_null_child=" << stats.miss_null_child
            << " full_fills=" << stats.full_fills
            << " subnode_fills=" << stats.subnode_fills
            << " fill_rejects=" << stats.fill_rejects
            << " redirected_hits=" << stats.redirected_hits
            << " redirected_invalidations="
            << stats.redirected_invalidations
            << " stale_hits=" << stats.stale_hits
            << " stale_invalidations=" << stats.stale_invalidations
            << " invalidations=" << stats.invalidations
            << " evictions=" << stats.evictions
            << " entries=" << stats.entries
            << " bytes=" << stats.bytes
            << " allocated_bytes=" << stats.allocated_bytes
            << " address_lookup_calls=" << stats.address_lookup_calls
            << " address_lookup_wall_ns=" << stats.address_lookup_wall_ns
            << " range_lookup_calls=" << stats.range_lookup_calls
            << " range_lookup_wall_ns=" << stats.range_lookup_wall_ns
            << " avg_lookup_ns=" << avg_lookup_ns
            << " avg_hit_lookup_ns=" << avg_hit_lookup_ns
            << " avg_miss_lookup_ns=" << avg_miss_lookup_ns
            << "\n";
}

void print_phase_stats(const std::string& phase_name, uint32_t machine_id,
                       const ReplayPhaseStats& phase) {
  dmindex::replay::print_operation_latency(std::cout, "deft", phase_name, phase.total.latency_samples);
  const double wall_elapsed_s = std::max(phase.elapsed_s, 1e-9);
  const double wall_iops =
      static_cast<double>(phase.total.total_ops()) / wall_elapsed_s;
  const double loop_iops =
      phase.loop_iops_sum > 0.0 ? phase.loop_iops_sum : wall_iops;
  const double loop_elapsed_s =
      phase.max_thread_loop_s > 0.0 ? phase.max_thread_loop_s : wall_elapsed_s;
  const double mib_per_s =
      static_cast<double>(phase.total.total_bytes()) / (1024.0 * 1024.0) /
      loop_elapsed_s;

  std::cout << "Deft " << phase_name << " trace ok"
            << " cn=" << machine_id
            << " insert=" << phase.total.insert_ops
            << " read=" << phase.total.read_ops
            << " update=" << phase.total.update_ops
            << " delete=" << phase.total.delete_ops
            << " merge=" << phase.total.merge_ops
            << " scan=" << phase.total.scan_ops
            << " wall_s=" << wall_elapsed_s
            << " loop_s=" << loop_elapsed_s
            << " iops=" << loop_iops
            << " wall_iops=" << wall_iops
            << " mib_per_s=" << mib_per_s
            << " scanned_records=" << phase.total.scanned_records
            << " short_scans=" << phase.total.short_scans
            << " scan_order_violations="
            << phase.total.scan_order_violations
            << " scan_lower_bound_violations="
            << phase.total.scan_lower_bound_violations
            << " scan_key_decode_failures="
            << phase.total.scan_key_decode_failures
            << " scan_value_checks=" << phase.total.scan_value_checks
            << " scan_value_mismatches="
            << phase.total.scan_value_mismatches
            << " loop_ops=" << phase.total.loop_ops
            << " process_cpu_s=" << phase.cpu_s
            << " process_cpu_ns_per_op="
            << (phase.total.total_ops() == 0
                    ? 0.0
                    : phase.cpu_s * 1e9 /
                          static_cast<double>(phase.total.total_ops()))
            << " average_cpu_cores=" << phase.cpu_s / wall_elapsed_s
            << "\n";
}

void print_verify_stats(const std::string& phase_name, uint32_t machine_id,
                        const VerifyPhaseStats& phase) {
  const double elapsed_s = std::max(phase.elapsed_s, 1e-9);
  const double verify_iops =
      static_cast<double>(phase.total.checked_keys) / elapsed_s;
  std::cout << "Deft " << phase_name << " verify ok"
            << " cn=" << machine_id
            << " checked=" << phase.total.checked_keys
            << " missing=" << phase.total.missing_keys
            << " mismatched=" << phase.total.value_mismatches
            << " elapsed_s=" << elapsed_s
            << " verify_iops=" << verify_iops
            << " req_mib="
            << (static_cast<double>(phase.total.request_bytes) /
                (1024.0 * 1024.0))
            << " resp_mib="
            << (static_cast<double>(phase.total.response_bytes) /
                (1024.0 * 1024.0))
            << "\n";
  for (const auto& thread : phase.threads) {
    const double thread_elapsed_s = std::max(thread.elapsed_s, 1e-9);
    std::cout << "Deft " << phase_name
              << " verify thread cn=" << machine_id
              << " tid=" << thread.thread_id
              << " checked=" << thread.stats.checked_keys
              << " missing=" << thread.stats.missing_keys
              << " mismatched=" << thread.stats.value_mismatches
              << " elapsed_s=" << thread_elapsed_s
              << " verify_iops="
              << (static_cast<double>(thread.stats.checked_keys) /
                  thread_elapsed_s)
              << "\n";
  }
}


void print_native_stream_completions(
    const std::string& phase_name, const ReplayPhaseStats& phase) {
  std::cout << "native_stream_completion_scope index=deft phase="
            << phase_name << " timed=0 streams="
            << phase.stream_completion_ops.size() << "\n";
  for (size_t stream_id = 0;
       stream_id < phase.stream_completion_ops.size(); ++stream_id) {
    std::cout << "native_stream_completion index=deft phase=" << phase_name
              << " stream_id=" << stream_id
              << " ops=" << phase.stream_completion_ops[stream_id]
              << " status=complete\n";
  }
}




void run_client(Options opts) {
  const char* reset_env=std::getenv("DMINDEX_RESET_CACHE_PER_WINDOW");
  const bool reset_each_window=reset_env && std::string_view(reset_env)=="1";
  uint64_t full_load_records=0;
  std::vector<five_index_window::Segment> scan_windows;
  if (!opts.scan_window_endpoints.empty()) {
    if (!opts.preload_trace || opts.num_comp_node != 1 || opts.run_trace_roots.size()!=1)
      throw std::runtime_error("Deft windows require preloaded single-CN single input root");
    const auto text=opts.scan_window_endpoints;
    const auto total=std::stoull(text.substr(text.rfind(',')+1));
    const auto plan=five_index_window::parse(text,total,opts.thread_per_compute*opts.coro_per_thread);
    scan_windows.assign(plan.begin(),plan.end());
    const auto root=opts.run_trace_roots.front();opts.run_trace_roots.assign(3,root);
  }
  const auto timed_query_phases=opts.run_trace_roots.size();
  if (opts.independent_query_verify) {
    if (!opts.preload_trace || !opts.load_enabled || !opts.verify_load_search ||
        (opts.num_comp_node!=1 && !opts.exact_scan_global_records) || opts.skip_ops || timed_query_phases==0 || timed_query_phases>3)
      throw std::runtime_error("Deft independent queries require full fresh Load and bounded phases");
    const auto roots=opts.run_trace_roots;
    opts.run_trace_roots.insert(opts.run_trace_roots.end(),roots.begin(),roots.end());
    const auto windows=scan_windows;
    scan_windows.insert(scan_windows.end(),windows.begin(),windows.end());
  }
  if (use_inline_fixed_kv(opts) &&
      (opts.fixed_key_size != sizeof(uint64_t) ||
       opts.fixed_value_len != sizeof(uint64_t))) {
    throw std::invalid_argument(
        "Deft inline8 layout requires --key_size 8 --value_size 8");
  }
  if (use_legacy_fixed_tree(opts) &&
      (opts.key_mode != ycsb_trace::KeyMode::LogicalU64 ||
       opts.fixed_key_size != sizeof(uint64_t))) {
    throw std::invalid_argument(
        "Deft legacy_fixed layout requires logical_u64 with an 8B key");
  }

  // DeftRdmaCluster allocates and registers the client MR in this thread.
  // Bind before first touch so it shares a NUMA node with replay workers.
  if (opts.cpu_start >= 0) {
    bind_core(opts.cpu_start);
  }
  std::cout << "[DeftClient] Connecting to " << opts.memory_hosts.size()
            << " MN(s)";
  for (size_t i = 0; i < opts.memory_hosts.size(); ++i) {
    std::cout << (i == 0 ? " " : ",") << opts.memory_hosts[i] << ":"
              << opts.memory_ports[i];
  }
  std::cout << std::endl;

  if (opts.load_enabled && !opts.load_trace_root.empty()) {
    require_trace_root(opts.load_trace_root, "load");
    validate_trace_files_no_delete(opts, opts.load_trace_root, "load");
  }
  for (const auto& run_trace_root : opts.run_trace_roots) {
    require_trace_root(run_trace_root, "run");
    validate_trace_files_no_delete(opts, run_trace_root, "run");
  }

  const auto official_e_spec=dmindex::replay::official_e::configured();
  const uint64_t coord_region_bytes=align_up_64(kCoordRegionBytes);
  DeftRemoteLayout layout;
  layout.tree_offset=std::max(layout.tree_offset,coord_region_bytes);
  const auto official_e_base=layout.page_pool_offset();
  if (official_e_spec.enabled()) {
    dmindex::replay::official_e::require(
        opts.load_enabled && opts.verify_load_search && opts.preload_trace &&
        opts.run_trace_roots.size()==1 && !opts.independent_query_verify &&
        !opts.skip_reset && use_native_byte_keys(opts) && !use_inline_fixed_kv(opts) &&
        opts.key_mode==ycsb_trace::KeyMode::OfficialYcsbString &&
        opts.fixed_key_size==0 && opts.fixed_value_len==official_e_spec.value_bytes,
        "Official E needs native variable records, verified Load and a single full mixed input");
    if (!official_e_spec.fixed_keys)
      layout.page_pool_reserved_bytes=dmindex::replay::official_e::state_bytes;
  }
  DeftRdmaCluster cluster(dmindex::runtime::replay_device("mlx5_0"), opts.ib_port, opts.gid_idx,
                          opts.thread_per_compute, opts.coro_per_thread,
                          opts.num_comp_node, opts.machine_id,
                          opts.memory_hosts, opts.memory_ports,
                          opts.mr_id, opts.tempmp_size, opts.buf_per_coro_mb,
                          opts.max_coro, opts.cq_size,
                          official_e_spec.enabled() && !official_e_spec.fixed_keys ? layout.page_pool_offset() : 0);

  std::unique_ptr<DeftLocalLockTable> local_lock_table;
  std::unique_ptr<index_bench::deft::DeftByteLocalLockTable>
      byte_local_lock_table;
  if (opts.enable_local_lock_table) {
    if (use_native_byte_keys(opts)) {
      byte_local_lock_table =
          std::make_unique<index_bench::deft::DeftByteLocalLockTable>(
              opts.local_lock_num);
    } else {
      local_lock_table =
          std::make_unique<DeftLocalLockTable>(opts.local_lock_num);
    }
  }
  const char* local_coordination_mode = "off";
  if (local_lock_table) {
    local_coordination_mode = "ticket_window_rw_delegation";
  } else if (byte_local_lock_table) {
    local_coordination_mode = "whole_put_exact_key_write_group";
  }
  std::cout << "[DeftClient] Local coordination="
            << local_coordination_mode
            << " slots="
            << (opts.enable_local_lock_table ? opts.local_lock_num : 0)
            << std::endl;
  std::unique_ptr<DeftIndexCache> shared_index_cache;
  std::unique_ptr<DeftByteIndexCache> shared_byte_index_cache;
  std::unique_ptr<index_bench::deft::DeftFullKeyLeafCache>
      shared_full_key_leaf_cache;
  std::unique_ptr<dmindex::cache::LastLevelSlotSnapshotCache>
      shared_common_slot_cache;
  std::unique_ptr<index_bench::deft::DeftParentEdgeProofCache>
      shared_parent_edge_proof_cache;
  if (use_native_byte_keys(opts) && opts.parent_edge_proof_entries != 0) {
    shared_parent_edge_proof_cache =
        std::make_unique<index_bench::deft::DeftParentEdgeProofCache>(
            static_cast<size_t>(opts.parent_edge_proof_entries));
    std::cout << "[DeftClient] ParentEdgeProofCache entries="
              << shared_parent_edge_proof_cache->capacity()
              << " allocated_bytes="
              << shared_parent_edge_proof_cache->allocated_bytes()
              << std::endl;
  }
  if (opts.common_slot_snapshot_cache_mb != 0) {
    if (opts.direct_full_key_leaf_cache_mb != 0) {
      throw std::invalid_argument(
          "Deft common SlotSnapshot and FullKey LeafHint are mutually exclusive");
    }
    if (!use_native_byte_keys(opts) || use_inline_fixed_kv(opts)) {
      throw std::invalid_argument(
          "Deft common SlotSnapshot requires variable-record byte keys");
    }
    if (opts.common_slot_snapshot_cache_mb >= opts.cache_size_mb) {
      throw std::invalid_argument(
          "Deft common SlotSnapshot share must be smaller than cache_size_mb");
    }
    shared_common_slot_cache =
        std::make_unique<dmindex::cache::LastLevelSlotSnapshotCache>(
            static_cast<size_t>(opts.common_slot_snapshot_cache_mb) << 20,
            opts.cache_latency_stats);
    const uint32_t route_cache_mb =
        opts.cache_size_mb - opts.common_slot_snapshot_cache_mb;
    shared_byte_index_cache =
        std::make_unique<DeftByteIndexCache>(route_cache_mb);
    shared_byte_index_cache->set_stats_enabled(opts.cache_stats ||
                                               opts.cache_latency_stats);
    shared_byte_index_cache->set_latency_stats_enabled(
        opts.cache_latency_stats);
    std::cout << "[DeftClient] CommonSlotSnapshot enabled total_mb="
              << opts.cache_size_mb
              << " route_mb=" << route_cache_mb
              << " last_level_mb=" << opts.common_slot_snapshot_cache_mb
              << " allocated_bytes="
              << shared_common_slot_cache->allocated_bytes() << std::endl;
  } else if (opts.direct_full_key_leaf_cache_mb != 0) {
    shared_full_key_leaf_cache =
        std::make_unique<index_bench::deft::DeftFullKeyLeafCache>(
            static_cast<size_t>(opts.direct_full_key_leaf_cache_mb) << 20);
    std::cout << "[DeftClient] FullKeyLeafCache enabled size_mb="
              << opts.direct_full_key_leaf_cache_mb
              << " allocated_bytes="
              << shared_full_key_leaf_cache->allocated_bytes() << std::endl;
  } else if (opts.enable_cache) {
    if (!use_native_byte_keys(opts)) {
      shared_index_cache =
          std::make_unique<DeftIndexCache>(opts.cache_size_mb);
      shared_index_cache->set_stats_enabled(opts.cache_stats ||
                                            opts.cache_latency_stats);
      shared_index_cache->set_latency_stats_enabled(opts.cache_latency_stats);
    } else {
      shared_byte_index_cache =
          std::make_unique<DeftByteIndexCache>(opts.cache_size_mb);
      shared_byte_index_cache->set_stats_enabled(opts.cache_stats ||
                                                 opts.cache_latency_stats);
      shared_byte_index_cache->set_latency_stats_enabled(
          opts.cache_latency_stats);
    }
    std::cout << "[DeftClient] IndexCache enabled shared_per_cn=1 size_mb="
              << opts.cache_size_mb << std::endl;
    if (opts.unsafe_write_cache_fast_path) {
      std::cout << "[DeftClient] unsafe_write_cache_fast_path=1"
                << std::endl;
    }
  }

  std::vector<DeftReplayStream> streams;
  streams.reserve(static_cast<size_t>(opts.thread_per_compute) *
                  opts.coro_per_thread);
  for (uint32_t t = 0; t < opts.thread_per_compute; ++t) {
    for (uint32_t c = 0; c < opts.coro_per_thread; ++c) {
      DeftClient* client = cluster.deft_client(t, c);
      if (!client) {
        throw std::runtime_error("missing DeftClient for stream");
      }
      DeftReplayStream stream;
      stream.thread_id = t;
      stream.coro_id = c;
      stream.client = client;
      streams.push_back(std::move(stream));
    }
  }

  auto& driver_stream = streams.front();
  const DeftCoordLayout coord_layout{
      /*init_done_fptr=*/0,
      /*failure_epoch_fptr=*/sizeof(uint64_t),
      /*failure_info_fptr=*/2 * sizeof(uint64_t),
      /*barrier_base_fptr=*/kCoordHeaderWords * sizeof(uint64_t),
  };

  for (auto& stream : streams) {
    index_bench::deft::DeftOptions deft_options;
    deft_options.enable_cache = opts.enable_cache;
    deft_options.cache_size_mb = opts.cache_size_mb;
    deft_options.num_threads = opts.thread_per_compute;
    deft_options.num_coros = opts.coro_per_thread;
    deft_options.record_batch_max_reads =
        std::max<uint32_t>(1, 60 / opts.coro_per_thread);
    deft_options.serialize_smo = opts.serialize_smo;
    deft_options.leaf_fast_write_shared_lock =
        opts.leaf_fast_write_shared_lock;
    deft_options.unsafe_write_partial_search =
        opts.unsafe_write_partial_search;
    deft_options.unsafe_write_cache_fast_path =
        opts.unsafe_write_cache_fast_path;
    deft_options.native_byte_keys = use_native_byte_keys(opts);
    deft_options.legacy_fixed_tree = use_legacy_fixed_tree(opts);
    deft_options.inline_fixed_kv = use_inline_fixed_kv(opts);
    deft_options.leaf_hash_filter = opts.leaf_hash_filter;
    stream.index = std::make_unique<DeftIndex>(
        stream.client, layout, deft_options, local_lock_table.get(),
        shared_index_cache.get(), shared_byte_index_cache.get(),
        shared_full_key_leaf_cache.get(),
        byte_local_lock_table.get(), shared_common_slot_cache.get(),
        shared_parent_edge_proof_cache.get());
  }
  std::cout << "[DeftClient] kv_layout=" << kv_layout_name(opts)
            << " key_size=" << opts.fixed_key_size
            << " value_size=" << opts.fixed_value_len
            << " leaf_hash_filter=" << (opts.leaf_hash_filter ? 1 : 0)
            << std::endl;

  DeftFailureGuard failure_guard(driver_stream, coord_layout, opts.init_epoch,
                                 opts.machine_id);
  failure_guard.arm();
  if (opts.machine_id == 0) {
    if (!opts.skip_reset) {
      // Every allocated page/record is fully initialized before publication.
      // Reset only metadata and the hashed lock table on each MN; clearing the
      // whole 100-GiB data region would add a large RDMA transfer unrelated to
      // the measured phase.
      for (uint8_t mem_id = 0;
           mem_id < driver_stream.client->rdma_ctx()->num_memory_nodes();
           ++mem_id) {
        const uint64_t reset_bytes = std::min<uint64_t>(
            layout.page_pool_offset(),
            driver_stream.client->rdma_ctx()->remote_len(mem_id));
        zero_remote_region(
            driver_stream, index_bench::deft::deft_addr_make(mem_id, 0),
                           reset_bytes);
      }
    } else {
      zero_remote_region(driver_stream, 0, coord_region_bytes);
    }
    driver_stream.client->rdma_ctx()->client()->run(
        driver_stream.index->initialize_remote());
    write_u64(driver_stream, coord_layout.init_done_fptr, opts.init_epoch);
  } else {
    wait_for_flag(driver_stream, coord_layout, opts.init_epoch,
                  opts.coord_timeout_seconds);
  }
  arrive_and_wait(driver_stream, coord_layout, DeftBarrierSlot::InitReady,
                  opts.num_comp_node, opts.init_epoch,
                  opts.coord_timeout_seconds, DeftCoordStage::Initialize);
  const auto collect_current_cache_stats = [&]() {
    return collect_cache_stats(streams, shared_index_cache.get(),
                               shared_byte_index_cache.get());
  };
  const auto collect_current_local_lock_stats = [&]() {
    if (local_lock_table) return local_lock_table->stats();
    DeftLocalLockStats total;
    if (byte_local_lock_table) {
      for (const auto& stream : streams) {
        if (!stream.index) continue;
        const DeftLocalLockStats stats = stream.index->local_lock_stats();
        total.read_acquires += stats.read_acquires;
        total.read_delegations += stats.read_delegations;
        total.read_conflicts += stats.read_conflicts;
        total.write_acquires += stats.write_acquires;
        total.write_delegations += stats.write_delegations;
        total.write_conflicts += stats.write_conflicts;
        total.write_combines += stats.write_combines;
        total.write_hash_conflicts += stats.write_hash_conflicts;
      }
    }
    return total;
  };
  const bool has_local_lock_table =
      local_lock_table != nullptr || byte_local_lock_table != nullptr;
  const uint64_t load_max_ops =
      opts.load_max_ops != 0 ? opts.load_max_ops : opts.max_ops;
  const uint64_t run_max_ops =
      opts.run_max_ops != 0 ? opts.run_max_ops : opts.max_ops;

  if (opts.load_enabled && !opts.load_trace_root.empty()) {
    failure_guard.set_stage(DeftCoordStage::Load);
    arrive_and_wait(driver_stream, coord_layout, DeftBarrierSlot::LoadStart,
                    opts.num_comp_node, opts.init_epoch,
                    opts.coord_timeout_seconds, DeftCoordStage::Load);
    const DeftWorkerFailureContext load_failure{
        &coord_layout, opts.init_epoch, opts.machine_id, DeftCoordStage::Load};
    const DeftIndexCacheStats load_cache_before =
        collect_current_cache_stats();
    const DeftTreeStats load_tree_before = collect_tree_stats(streams);
    const DeftRecordStoreStats load_record_before =
        collect_record_stats(streams);
    const DeftRdmaStats load_rdma_before = collect_rdma_stats(streams);
    const DeftLocalLockStats load_lock_before =
        collect_current_local_lock_stats();
    const auto common_latency_before_load = shared_common_slot_cache
        ? shared_common_slot_cache->latency_stats()
        : dmindex::cache::SlotSnapshotCacheLatencyStats{};
    ReplayPhaseStats load =
        run_trace_phase("load", opts, opts.load_trace_root, streams,
                        load_max_ops, &load_failure);
    full_load_records=load.total.insert_ops;
    print_native_stream_completions("load", load);
    print_phase_stats("load", opts.machine_id, load);
    if (shared_common_slot_cache)
      shared_common_slot_cache->print_latency_delta(
          std::cout, "load", common_latency_before_load);
    print_tree_stats("load", opts.machine_id,
                     tree_stats_delta(load_tree_before,
                                      collect_tree_stats(streams)));
    print_record_stats(
        "load", opts.machine_id,
        record_stats_delta(load_record_before, collect_record_stats(streams)));
    print_rdma_stats(
        "load", opts.machine_id,
        rdma_stats_delta(load_rdma_before, collect_rdma_stats(streams)));
    print_cache_stats("load", opts.machine_id,
                      cache_stats_delta(load_cache_before,
                                        collect_current_cache_stats()));
    if (has_local_lock_table) {
      print_local_lock_stats(
          "load", opts.machine_id,
          local_lock_stats_delta(load_lock_before,
                                 collect_current_local_lock_stats()));
    }
    if (opts.verify_load_search) {
      failure_guard.set_stage(DeftCoordStage::Verify);
      const DeftWorkerFailureContext verify_failure{
          &coord_layout, opts.init_epoch, opts.machine_id,
          DeftCoordStage::Verify};
      const DeftIndexCacheStats verify_cache_before =
          collect_current_cache_stats();
      const DeftTreeStats verify_tree_before = collect_tree_stats(streams);
      const DeftLocalLockStats verify_lock_before =
          collect_current_local_lock_stats();
      VerifyPhaseStats verify =
          run_verify_phase("load", opts, opts.load_trace_root, streams,
                           VerifyAccess::Get, load_max_ops, &verify_failure);
      print_verify_stats("load", opts.machine_id, verify);
      print_tree_stats("load-verify", opts.machine_id,
                       tree_stats_delta(verify_tree_before,
                                        collect_tree_stats(streams)));
      print_cache_stats("load-verify", opts.machine_id,
                        cache_stats_delta(verify_cache_before,
                                          collect_current_cache_stats()));
      if (has_local_lock_table) {
        print_local_lock_stats(
            "load-verify", opts.machine_id,
            local_lock_stats_delta(verify_lock_before,
                                   collect_current_local_lock_stats()));
      }
      if (!verify.total.ok()) {
        throw std::runtime_error(
            "load verify failed: missing=" +
            std::to_string(verify.total.missing_keys) +
            " mismatched=" +
            std::to_string(verify.total.value_mismatches));
      }
    }
    if (opts.verify_load_scan) {
      failure_guard.set_stage(DeftCoordStage::Verify);
      const DeftWorkerFailureContext verify_failure{
          &coord_layout, opts.init_epoch, opts.machine_id,
          DeftCoordStage::Verify};
      const DeftIndexCacheStats verify_scan_cache_before =
          collect_current_cache_stats();
      const DeftTreeStats verify_scan_tree_before =
          collect_tree_stats(streams);
      const DeftLocalLockStats verify_scan_lock_before =
          collect_current_local_lock_stats();
      VerifyPhaseStats verify =
          run_verify_phase("load-scan", opts, opts.load_trace_root, streams,
                           VerifyAccess::Scan, load_max_ops, &verify_failure);
      print_verify_stats("load-scan", opts.machine_id, verify);
      print_tree_stats("load-scan-verify", opts.machine_id,
                       tree_stats_delta(verify_scan_tree_before,
                                        collect_tree_stats(streams)));
      print_cache_stats("load-scan-verify", opts.machine_id,
                        cache_stats_delta(verify_scan_cache_before,
                                          collect_current_cache_stats()));
      if (has_local_lock_table) {
        print_local_lock_stats(
            "load-scan-verify", opts.machine_id,
            local_lock_stats_delta(verify_scan_lock_before,
                                   collect_current_local_lock_stats()));
      }
      if (!verify.total.ok()) {
        throw std::runtime_error(
            "load scan verify failed: missing=" +
            std::to_string(verify.total.missing_keys) +
            " mismatched=" +
            std::to_string(verify.total.value_mismatches));
      }
    }
    failure_guard.set_stage(DeftCoordStage::Load);
    arrive_and_wait(driver_stream, coord_layout, DeftBarrierSlot::LoadDone,
                    opts.num_comp_node, opts.init_epoch,
                    opts.coord_timeout_seconds, DeftCoordStage::Load);
  }
  if (opts.run_enabled) {
    if (opts.clear_local_caches_before_run || official_e_spec.enabled()) {
      if (shared_index_cache) shared_index_cache->clear_quiescent();
      if (shared_byte_index_cache) shared_byte_index_cache->clear_quiescent();
      if (shared_full_key_leaf_cache)
        shared_full_key_leaf_cache->clear_quiescent();
      if (shared_common_slot_cache)
        shared_common_slot_cache->clear_quiescent();
      const DeftIndexCacheStats cleared = collect_current_cache_stats();
      std::cout << "deft_cold_query_cache_reset entries=" << cleared.entries
                << " bytes=" << cleared.bytes
                << " allocated_bytes=" << cleared.allocated_bytes << "\n";
    }
    for (size_t run_idx = 0; run_idx < opts.run_trace_roots.size(); ++run_idx) {
      failure_guard.set_stage(DeftCoordStage::Run);
      if (opts.independent_query_verify) {
        opts.query_verification=run_idx>=timed_query_phases;
        opts.verify_run_scans=opts.query_verification;opts.verify_run_reads=false;
        opts.exact_scan_records=opts.query_verification ? (opts.exact_scan_global_records ? opts.exact_scan_global_records : full_load_records) : 0;
        if (reset_each_window || run_idx==0 || run_idx==timed_query_phases) {
          if (shared_index_cache) shared_index_cache->clear_quiescent();
          if (shared_byte_index_cache) shared_byte_index_cache->clear_quiescent();
          if (shared_full_key_leaf_cache) shared_full_key_leaf_cache->clear_quiescent();
          if (shared_common_slot_cache) shared_common_slot_cache->clear_quiescent();
          const DeftWorkerFailureContext warm_failure{&coord_layout,opts.init_epoch,opts.machine_id,DeftCoordStage::Verify};
          const auto checked=run_verify_phase("query_prepare",opts,opts.load_trace_root,streams,
                                             VerifyAccess::Get,load_max_ops,&warm_failure);
          if (!checked.total.ok() || checked.total.checked_keys!=full_load_records)
            throw std::runtime_error("Deft query preparation full Load verification failed");
          std::cout << "query_cache_prepare next_phase=" << (opts.query_verification ? "run_verify" : "run")
                    << " timed=0 policy=clear-content-then-full-load-verify verified="
                    << checked.total.checked_keys << "\n";
        }
      }
      const auto& trace_root = opts.run_trace_roots[run_idx];
      const auto run_start_slot = static_cast<DeftBarrierSlot>(
          static_cast<uint32_t>(DeftBarrierSlot::RunBarrierBase) +
          static_cast<uint32_t>(run_idx * 2));
      const auto run_done_slot = static_cast<DeftBarrierSlot>(
          static_cast<uint32_t>(DeftBarrierSlot::RunBarrierBase) +
          static_cast<uint32_t>(run_idx * 2 + 1));
      arrive_and_wait(driver_stream, coord_layout, run_start_slot,
                      opts.num_comp_node, opts.init_epoch,
                      opts.coord_timeout_seconds, DeftCoordStage::Run);
      const DeftWorkerFailureContext run_failure{
          &coord_layout, opts.init_epoch, opts.machine_id, DeftCoordStage::Run};
      std::string label = trace_root.filename().string();
      if (label.empty()) label = trace_root.string();
      if (opts.query_verification) label="verify-"+label;
      const DeftIndexCacheStats run_cache_before =
          collect_current_cache_stats();
      const DeftTreeStats run_tree_before = collect_tree_stats(streams);
      const DeftRecordStoreStats run_record_before =
          collect_record_stats(streams);
      const DeftRdmaStats run_rdma_before = collect_rdma_stats(streams);
      const DeftLocalLockStats run_lock_before =
          collect_current_local_lock_stats();
      if (shared_full_key_leaf_cache)
        shared_full_key_leaf_cache->reset_stats_quiescent();
      if (shared_common_slot_cache)
        shared_common_slot_cache->reset_stats_quiescent();
      const auto common_latency_before_run = shared_common_slot_cache
          ? shared_common_slot_cache->latency_stats()
          : dmindex::cache::SlotSnapshotCacheLatencyStats{};
      if (!scan_windows.empty()) {
        const auto window=scan_windows.at(run_idx);
        opts.window_begin=window.begin;opts.window_end=window.end;
        std::cout << "scan_window_boundary phase=run-" << label
                  << " global_begin=" << window.begin << " global_end=" << window.end
                  << " cache_preserved_between_segments=" << (reset_each_window ? 0 : 1) << " boundary=worker-join-relaunch\n";
      }
      dmindex::replay::official_e::DwtreeRun e_run;
      if (official_e_spec.enabled()) {
        e_run.spec=official_e_spec;
        e_run.base=official_e_base;
        e_run.oracle=dmindex::replay::official_e::build_oracle(official_e_spec);
      }
      ReplayPhaseStats run =
          run_trace_phase("run-" + label, opts, trace_root, streams,
                          run_max_ops, &run_failure,official_e_spec.enabled()?&e_run:nullptr);
      if (opts.window_end && run.total.total_ops()!=opts.window_end-opts.window_begin)
        throw std::runtime_error("Deft window actual operation count mismatch");
      print_native_stream_completions("run-" + label, run);
      print_phase_stats("run-" + label, opts.machine_id, run);
      if (shared_common_slot_cache)
        shared_common_slot_cache->print_latency_delta(
            std::cout, "run-" + label, common_latency_before_run);
      print_tree_stats("run-" + label, opts.machine_id,
                       tree_stats_delta(run_tree_before,
                                        collect_tree_stats(streams)));
      print_record_stats(
          "run-" + label, opts.machine_id,
          record_stats_delta(run_record_before, collect_record_stats(streams)));
      print_rdma_stats(
          "run-" + label, opts.machine_id,
          rdma_stats_delta(run_rdma_before, collect_rdma_stats(streams)));
      print_cache_stats("run-" + label, opts.machine_id,
                        cache_stats_delta(run_cache_before,
                                          collect_current_cache_stats()));
      if (shared_full_key_leaf_cache) {
        const auto direct = shared_full_key_leaf_cache->stats();
        std::cout << "Deft direct cache phase=run-" << label
                  << " searches=" << direct.searches
                  << " hits=" << direct.hits
                  << " misses=" << direct.misses
                  << " fills=" << direct.fills
                  << " stale=" << direct.stale
                  << " invalidations=" << direct.invalidations
                  << " entries=" << shared_full_key_leaf_cache->valid_size()
                  << " used_bytes=" << shared_full_key_leaf_cache->used_bytes()
                  << " allocated_bytes="
                  << shared_full_key_leaf_cache->allocated_bytes() << "\n";
      }
      if (shared_common_slot_cache) {
        const auto common = shared_common_slot_cache->stats();
        std::cout << "Deft common slot cache phase=run-" << label
                  << " searches=" << common.searches
                  << " hits=" << common.hits
                  << " misses=" << common.misses
                  << " fills=" << common.fills
                  << " invalidations=" << common.invalidations
                  << " entries=" << shared_common_slot_cache->valid_size()
                  << " used_bytes=" << shared_common_slot_cache->used_bytes()
                  << " allocated_bytes="
                  << shared_common_slot_cache->allocated_bytes()
                  << " route_used_bytes="
                  << (shared_byte_index_cache
                          ? shared_byte_index_cache->stats().bytes
                          : 0)
                  << " route_allocated_bytes="
                  << (shared_byte_index_cache
                          ? shared_byte_index_cache->stats().allocated_bytes
                          : 0)
                  << " total_budget_bytes="
                  << (static_cast<uint64_t>(opts.cache_size_mb) << 20)
                  << "\n";
      }
      if (has_local_lock_table) {
        print_local_lock_stats(
            "run-" + label, opts.machine_id,
            local_lock_stats_delta(run_lock_before,
                                   collect_current_local_lock_stats()));
      }
      if (opts.verify_run_reads) {
        failure_guard.set_stage(DeftCoordStage::Verify);
        const DeftWorkerFailureContext verify_failure{
            &coord_layout, opts.init_epoch, opts.machine_id,
            DeftCoordStage::Verify};
        const DeftIndexCacheStats verify_cache_before =
            collect_current_cache_stats();
        const DeftTreeStats verify_tree_before = collect_tree_stats(streams);
        const DeftLocalLockStats verify_lock_before =
            collect_current_local_lock_stats();
        VerifyPhaseStats verify =
            run_read_hit_verify_phase("run-" + label + "-reads", opts,
                                      trace_root, streams, run_max_ops,
                                      &verify_failure);
        print_verify_stats("run-" + label + "-reads", opts.machine_id,
                           verify);
        print_tree_stats("run-" + label + "-reads-verify", opts.machine_id,
                         tree_stats_delta(verify_tree_before,
                                          collect_tree_stats(streams)));
        print_cache_stats("run-" + label + "-reads-verify", opts.machine_id,
                          cache_stats_delta(verify_cache_before,
                                            collect_current_cache_stats()));
        if (has_local_lock_table) {
          print_local_lock_stats(
              "run-" + label + "-reads-verify", opts.machine_id,
              local_lock_stats_delta(verify_lock_before,
                                     collect_current_local_lock_stats()));
        }
        if (!verify.total.ok()) {
          throw std::runtime_error(
              "run read-hit verify failed: missing=" +
              std::to_string(verify.total.missing_keys) +
              " mismatched=" +
              std::to_string(verify.total.value_mismatches));
        }
      }
      if (opts.verify_run_scans &&
          (run.total.scan_order_violations != 0 ||
           run.total.scan_lower_bound_violations != 0 ||
           run.total.scan_key_decode_failures != 0 ||
           run.total.scan_value_mismatches != 0)) {
        throw std::runtime_error("run scan verification failed");
      }
      failure_guard.set_stage(DeftCoordStage::Run);
      arrive_and_wait(driver_stream, coord_layout, run_done_slot,
                      opts.num_comp_node, opts.init_epoch,
                      opts.coord_timeout_seconds, DeftCoordStage::Run);
      if (official_e_spec.enabled()) {
        e_run.final_verify=true;
        const auto final=run_trace_phase("e_verify_final",opts,trace_root,streams,
                                         run_max_ops,&run_failure,&e_run);
        print_phase_stats("e_verify_final",opts.machine_id,final);
        std::cout<<"official_e_complete index=deft cn="<<opts.machine_id
                 <<" load="<<full_load_records<<" scans="<<run.total.scan_ops
                 <<" inserts="<<run.total.insert_ops<<" returned="<<run.total.scanned_records
                 <<" gets="<<run.total.read_ops<<" updates="<<run.total.update_ops
                 <<" final_checked="<<final.total.read_ops
                 <<" exact_scan_oracle="<<official_e_spec.exact_scan_oracle()
                 <<" status=PASS\n";
      }
    }
  }

  const DeftRdmaStats lifetime_rdma = collect_rdma_stats(streams);
  if (shared_parent_edge_proof_cache) {
    const auto proof = shared_parent_edge_proof_cache->stats();
    std::cout << "deft_parent_edge_proof_summary entries="
              << shared_parent_edge_proof_cache->capacity()
              << " allocated_bytes="
              << shared_parent_edge_proof_cache->allocated_bytes()
              << " searches=" << proof.searches
              << " hits=" << proof.hits
              << " misses=" << proof.misses
              << " records=" << proof.records
              << " publish_races=" << proof.publish_races
              << " replacements=" << proof.replacements << '\n';
  }
  for (size_t mem_id = 0; mem_id < opts.memory_hosts.size(); ++mem_id) {
    std::cout << "native_mn_resource index=deft"
              << " scope=lifetime_including_init_load_verify_run"
              << " mem_id=" << mem_id
              << " alloc_ops="
              << lifetime_rdma.remote_alloc_ops_by_mn[mem_id]
              << " alloc_bytes="
              << lifetime_rdma.remote_alloc_bytes_by_mn[mem_id]
              << " read_ops=" << lifetime_rdma.read_ops_by_mn[mem_id]
              << " read_bytes=" << lifetime_rdma.read_bytes_by_mn[mem_id]
              << " write_ops=" << lifetime_rdma.write_ops_by_mn[mem_id]
              << " write_bytes=" << lifetime_rdma.write_bytes_by_mn[mem_id]
              << "\n";
  }

  if (opts.structure_stats && opts.machine_id == 0) {
    failure_guard.set_stage(DeftCoordStage::Audit);
    const DeftRdmaStats allocations = collect_rdma_stats(streams);
    const DeftByteStructureStats structure =
        driver_stream.client->rdma_ctx()->client()->run(
            driver_stream.index->audit_byte_structure());
    print_structure_stats(structure, allocations);
  }

  std::cout << "[DeftClient] Done." << std::endl;
}

} // namespace

int dmindex::drivers::deft_trace_main(int argc, char** argv) {
  try {
    Options opts = parse_args(argc, argv);
    if (opts.role == "server") {
      run_server(opts);
    } else if (opts.role == "client") {
      run_client(opts);
    } else {
      throw std::invalid_argument("--role must be server or client");
    }
    return 0;
  } catch (const std::exception& e) {
    std::cerr << "test_deft_trace error: " << e.what() << std::endl;
    return 1;
  }
}
