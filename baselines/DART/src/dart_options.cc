#include "dart/dart_options.h"

#include "dart/dart_types.h"

#include <sstream>
#include <stdexcept>
#include <string>

namespace index_bench {
namespace dart {

namespace {

uint64_t parse_u64(const char* value) {
  return std::stoull(std::string(value));
}

int parse_i64_as_int(const char* value) {
  return static_cast<int>(std::stoll(std::string(value)));
}

int parse_key_mode_value(const char* value) {
  std::string mode(value);
  if (mode == "logical_u64") return 1;
  if (mode == "logical_u64_be" || mode == "logical_u64_big_endian" ||
      mode == "binary_u64_be")
    return 2;
  if (mode == "binary_u64_le" || mode == "fanout256") return 5;
  if (mode == "logical_u64_be_tail" || mode == "binary_u64_be_tail")
    return 6;
  if (mode == "ycsb_string") return 3;
  if (mode == "official_ycsb_string") return 7;
  if (mode == "key_dictionary" || mode == "dictionary" ||
      mode == "email_dictionary" || mode == "email")
    return 4;
  if (mode == "hashed_u64" || mode == "ycsb_string_hashed") {
    throw std::invalid_argument(
        "hashed replay key modes were removed; use logical_u64, "
        "logical_u64_be, logical_u64_be_tail, binary_u64_le, ycsb_string, "
        "or key_dictionary");
  }
  throw std::invalid_argument("unknown key mode: " + mode);
}

std::vector<std::string> split_csv(const char* value) {
  std::vector<std::string> result;
  std::stringstream stream(value);
  std::string item;
  while (std::getline(stream, item, ',')) {
    if (!item.empty()) result.push_back(item);
  }
  return result;
}

std::vector<int> split_ports(const char* value) {
  std::vector<int> result;
  for (const auto& item : split_csv(value)) {
    result.push_back(static_cast<int>(parse_u64(item.c_str())));
  }
  return result;
}

} // namespace

DartOptions DartOptions::parse(int argc, char** argv) {
  DartOptions opts;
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
    } else if (key == "--memory_hosts") {
      opts.memory_hosts = split_csv(need("--memory_hosts"));
    } else if (key == "--port") {
      opts.port = static_cast<int>(parse_u64(need("--port")));
    } else if (key == "--memory_ports") {
      opts.memory_ports = split_ports(need("--memory_ports"));
    } else if (key == "--gid_idx") {
      opts.gid_idx = static_cast<int>(parse_u64(need("--gid_idx")));
    } else if (key == "--ib_port") {
      opts.ib_port = static_cast<int>(parse_u64(need("--ib_port")));
    } else if (key == "--mr_id") {
      opts.mr_id = static_cast<uint32_t>(parse_u64(need("--mr_id")));
    } else if (key == "--mem_gb") {
      opts.mem_gb = parse_u64(need("--mem_gb"));
    } else if (key == "--threads" || key == "--thread_per_compute") {
      opts.thread_per_compute =
          static_cast<uint32_t>(parse_u64(need(key.c_str())));
    } else if (key == "--coro" || key == "--coro_per_thread") {
      opts.coro_per_thread =
          static_cast<uint32_t>(parse_u64(need(key.c_str())));
    } else if (key == "--machine_id") {
      opts.machine_id =
          static_cast<uint32_t>(parse_u64(need("--machine_id")));
    } else if (key == "--num_comp" || key == "--num_compute") {
      opts.num_comp_node =
          static_cast<uint32_t>(parse_u64(need(key.c_str())));
    } else if (key == "--num_mem_machine") {
      opts.num_mem_machine =
          static_cast<uint32_t>(parse_u64(need("--num_mem_machine")));
    } else if (key == "--run_epoch") {
      opts.run_epoch = parse_u64(need("--run_epoch"));
    } else if (key == "--coord_timeout_seconds") {
      opts.coord_timeout_seconds =
          parse_u64(need("--coord_timeout_seconds"));
    } else if (key == "--cpu_start") {
      opts.cpu_start = parse_i64_as_int(need("--cpu_start"));
    } else if (key == "--cpu_stride") {
      opts.cpu_stride = parse_i64_as_int(need("--cpu_stride"));
    } else if (key == "--hash_bucket_size") {
      opts.hash_bucket_size =
          static_cast<uint32_t>(parse_u64(need("--hash_bucket_size")));
    } else if (key == "--initial_node_slots") {
      opts.initial_node_slots =
          static_cast<uint32_t>(parse_u64(need("--initial_node_slots")));
    } else if (key == "--grow_protocol") {
      const std::string protocol = need("--grow_protocol");
      if (protocol == "entry_freeze") {
        opts.grow_entry_freeze = true;
      } else if (protocol == "locked") {
        opts.grow_entry_freeze = false;
      } else {
        throw std::invalid_argument(
            "grow_protocol must be locked or entry_freeze");
      }
    } else if (key == "--slot_mutation_protocol") {
      const std::string protocol = need("--slot_mutation_protocol");
      if (protocol == "cas") {
        opts.slot_mutation_cas = true;
      } else if (protocol == "locked") {
        opts.slot_mutation_cas = false;
      } else {
        throw std::invalid_argument(
            "slot_mutation_protocol must be locked or cas");
      }
    } else if (key == "--express_meta_cache_bytes") {
      opts.express_meta_cache_bytes =
          parse_u64(need("--express_meta_cache_bytes"));
    } else if (key == "--index_cache_bytes") {
      opts.index_cache_bytes = parse_u64(need("--index_cache_bytes"));
    } else if (key == "--index_cache_exact_only") {
      opts.index_cache_exact_only =
          parse_u64(need("--index_cache_exact_only")) != 0;
    } else if (key == "--index_cache_prefix_only") {
      opts.index_cache_prefix_only =
          parse_u64(need("--index_cache_prefix_only")) != 0;
    } else if (key == "--index_cache_radix") {
      opts.index_cache_radix =
          parse_u64(need("--index_cache_radix")) != 0;
    } else if (key == "--clear_local_caches_before_run") {
      opts.clear_local_caches_before_run = true;
    } else if (key == "--cache_latency_stats") {
      opts.cache_latency_stats = true;
    } else if (key == "--grow_latency_stats") {
      opts.grow_latency_stats = true;
    } else if (key == "--structure_stats") {
      opts.structure_stats = true;
    } else if (key == "--local_key_lock_slots") {
      opts.local_key_lock_slots = parse_u64(need("--local_key_lock_slots"));
    } else if (key == "--skip_table_lookup") {
      opts.skip_table_lookup = parse_u64(need("--skip_table_lookup")) != 0;
    } else if (key == "--skip_table_maintenance") {
      opts.skip_table_maintenance =
          parse_u64(need("--skip_table_maintenance")) != 0;
    } else if (key == "--skip_table_doorbell") {
      opts.skip_table_doorbell =
          parse_u64(need("--skip_table_doorbell")) != 0;
    } else if (key == "--use_skip_table") {
      // Kept for old scripts.  The ported DART path always creates and binds
      // the Express Skip Table, so this flag no longer toggles behavior.
    } else if (key == "--load_trace_root") {
      opts.load_trace_root = need("--load_trace_root");
    } else if (key == "--run_trace_root") {
      opts.run_trace_roots.emplace_back(need("--run_trace_root"));
    } else if (key == "--skip_load") {
      opts.load_enabled = false;
    } else if (key == "--skip_run") {
      opts.run_enabled = false;
    } else if (key == "--key_mode") {
      opts.key_mode = parse_key_mode_value(need("--key_mode"));
    } else if (key == "--key_size") {
      opts.fixed_key_size =
          static_cast<uint32_t>(parse_u64(need("--key_size")));
    } else if (key == "--value_size") {
      opts.fixed_value_len =
          static_cast<uint32_t>(parse_u64(need("--value_size")));
    } else if (key == "--scan_window_endpoints") {
      opts.scan_window_endpoints = need("--scan_window_endpoints");
    } else if (key == "--exact_scan_global_records") {
      opts.exact_scan_global_records = parse_u64(need("--exact_scan_global_records"));
    } else if (key == "--cold_query_cache") {
      opts.cold_query_cache = true;
    } else if (key == "--independent_query_verify") {
      opts.independent_query_verify=true;
    } else if (key == "--preload_trace") {
      opts.preload_trace = true;
    } else if (key == "--preload_ops") {
      opts.preload_ops = parse_u64(need("--preload_ops"));
    } else if (key == "--max_ops") {
      opts.max_ops = parse_u64(need("--max_ops"));
    } else if (key == "--load_max_ops") {
      opts.load_max_ops = parse_u64(need("--load_max_ops"));
    } else if (key == "--run_max_ops") {
      opts.run_max_ops = parse_u64(need("--run_max_ops"));
    } else if (key == "--replay_progress_interval") {
      opts.replay_progress_interval =
          parse_u64(need("--replay_progress_interval"));
    } else if (key == "--verify_load_search" || key == "--verify_load") {
      opts.verify_load_search = true;
    } else if (key == "--check_reads") {
      opts.check_reads = true;
    } else if (key == "--check_scans") {
      opts.check_scans = true;
    } else if (key == "--server_seconds") {
      opts.server_seconds = parse_u64(need("--server_seconds"));
    } else if (key == "--smoke_keys") {
      opts.smoke_keys =
          static_cast<uint32_t>(parse_u64(need("--smoke_keys")));
    } else if (key == "--tempmp_size") {
      opts.tempmp_size = parse_u64(need("--tempmp_size"));
    } else if (key == "--buf_per_coro_mb") {
      opts.buf_per_coro_mb = parse_u64(need("--buf_per_coro_mb"));
    } else if (key == "--max_coro") {
      opts.max_coro = static_cast<int>(parse_u64(need("--max_coro")));
    } else if (key == "--cq_size") {
      opts.cq_size = static_cast<int>(parse_u64(need("--cq_size")));
    } else if (key == "-h" || key == "--help") {
      opts.show_help = true;
    } else {
      throw std::invalid_argument("unknown argument: " + key);
    }
  }
  if (opts.index_cache_exact_only && opts.index_cache_prefix_only) {
    throw std::invalid_argument(
        "index cache cannot be both exact-only and prefix-only");
  }
  if (opts.index_cache_radix &&
      (opts.index_cache_exact_only || opts.index_cache_prefix_only)) {
    throw std::invalid_argument(
        "radix index cache is an internal-only cache mode and cannot be "
        "combined with exact-only or prefix-only");
  }
  if (dart_node_type_for_slot_count(opts.initial_node_slots) ==
      DartNodeType::None) {
    throw std::invalid_argument(
        "initial_node_slots must be 4, 8, 16, 32, 64, 128, or 256");
  }
  if (opts.initial_node_slots >= 16 && opts.initial_node_slots < 256 &&
      opts.hash_bucket_size != 128) {
    throw std::invalid_argument(
        "initial_node_slots=16..128 requires hash_bucket_size=128");
  }
  if (opts.slot_mutation_cas && !opts.grow_entry_freeze) {
    throw std::invalid_argument(
        "slot_mutation_protocol=cas requires grow_protocol=entry_freeze");
  }
  if (opts.num_comp_node > 1 && opts.run_epoch == 0) {
    throw std::invalid_argument(
        "multi-CN DART requires a shared non-zero --run_epoch");
  }
  if (opts.coord_timeout_seconds == 0) {
    throw std::invalid_argument(
        "coord_timeout_seconds must be positive");
  }
  return opts;
}

} // namespace dart
} // namespace index_bench
