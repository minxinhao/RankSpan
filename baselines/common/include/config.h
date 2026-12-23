#pragma once
#include <cmath>
#include <fstream>

#include "argparse/argparse.hpp"
#include "json/json.hpp"
#include "util.h"

struct Config {
  bool is_mem;
  std::vector<std::string> mem_ip;
  // mem server options
  uint64_t num_mem_machine;
  uint64_t mem_size;

  // compute server options
  uint64_t num_comp_machine;
  uint64_t machine_id;
  uint64_t thread_per_compute;
  uint64_t coro_per_thread;

  // RDMA options
  uint64_t buf_per_coro;
  uint64_t gid_idx;
  uint64_t max_coro;
  uint64_t cq_size;

  // YSCB options
  uint64_t num_run;
  uint64_t num_load;
  uint64_t load_type; // Seq : 0 , Uniform : 1 , Zipfian : 2 , Latest : 3, ZipStripDist : 4, ZipStripRand : 5
  uint64_t run_type;  // Seq : 0 , Uniform : 1 , Zipfian : 2 , Latest : 3, ZipStripDist : 4, ZipStripRand : 5
  double insert_frac;
  double read_frac;
  double update_frac;
  double delete_frac;
  double merge_frac;
  double scan_frac;


  void read_server_json() {
    // 读取JSON文件
    std::ifstream file("./server.json");
    if (!file.is_open()) {
      // 如果文件不存在，则尝试读取上一级目录下的JSON文件
      file.open("../server.json");
      if (!file.is_open()) {
        std::cerr << "Failed to open JSON file." << std::endl;
        return;
      }
    }

    // 解析JSON内容
    nlohmann::json jsonData;
    try {
      file >> jsonData;
    } catch (const nlohmann::json::parse_error &e) {
      std::cerr << "Failed to parse JSON: " << e.what() << std::endl;
      return;
    }

    // 读取servers数组内容
    if (jsonData.contains("servers") && jsonData["servers"].is_array()) {
      const auto &serversArray = jsonData["servers"];
      for (const auto &server : serversArray) {
        std::string ipAddress = server.get<std::string>();
        mem_ip.emplace_back(ipAddress);
      }
    } else {
      std::cerr << "Invalid JSON format. Missing or incorrect 'servers' array."
                << std::endl;
    }
    // for(auto &ip : mem_ip)
    //   PRINTLN("{}",ip);
  }

  void parse_args(int argc, char *argv[]) {
    argparse::ArgumentParser program("test");
    read_server_json();

    program.add_argument("--mem_node")
        .help("indicating that this machine is mem node")
        .flag()
        .store_into(is_mem);

    program.add_argument("--num_comp")
        .help(" the number of compute machines")
        .default_value<uint64_t>(1)
        .store_into(num_comp_machine);

    program.add_argument("--num_mem")
        .help(" the number of memory machines")
        .default_value<uint64_t>(1)
        .store_into(num_mem_machine);

    program.add_argument("--machine_id")
        .help("machine id of this compute/memory")
        .default_value<uint64_t>(0)
        .store_into(machine_id);

    program.add_argument("--thread_per_compute")
        .help("num of client on each compute")
        .default_value<uint64_t>(1)
        .store_into(thread_per_compute);

    program.add_argument("--coro_per_thread")
        .help("number of coroutines")
        .default_value<uint64_t>(1)
        .store_into(coro_per_thread);

    program.add_argument("--buf_per_coro")
        .help("bufffer size in each coroutine (in MB)")
        // .default_value<uint64_t>(128) // 只有lsm需要用到这么大的buf来compact
        .default_value<uint64_t>(16)
        .store_into(buf_per_coro);

    program.add_argument("--gid_idx")
        .help("gid idx of rdma nic")
        .default_value<uint64_t>(1)
        .store_into(gid_idx);

    program.add_argument("--max_coro")
        .help("max number of coroutines")
        .default_value<uint64_t>(256)
        .store_into(max_coro);

    program.add_argument("--cq_size")
        .help("cq size")
        .default_value<uint64_t>(64)
        .store_into(cq_size);

    program.add_argument("--mem_size")
        .help("memory size in GB on each memory node")
        .default_value<uint64_t>(1)
        .store_into(mem_size);

    program.add_argument("--num_run")
        .help("number of operations of total test")
        .default_value<uint64_t>(1000000)
        .store_into(num_run);

    program.add_argument("--num_load")
        .help("number of load operation")
        .default_value<uint64_t>(1000000)
        .store_into(num_load);

    program.add_argument("--load_type")
        .help("load type")
        .default_value<uint64_t>(0)
        .store_into(load_type);

    program.add_argument("--run_type")
        .help("run type")
        .default_value<uint64_t>(0)
        .store_into(run_type);

    program.add_argument("--insert_frac")
        .help("insert_frac")
        .default_value<double>(0.0)
        .store_into(insert_frac);

    program.add_argument("--read_frac")
        .help("read_frac")
        .default_value<double>(0.0)
        .store_into(read_frac);

    program.add_argument("--update_frac")
        .help("update_frac")
        .default_value<double>(0.0)
        .store_into(update_frac);

    program.add_argument("--delete_frac")
        .help("delete_frac")
        .default_value<double>(0.0)
        .store_into(delete_frac);

    program.add_argument("--merge_frac")
        .help("merge_frac")
        .default_value<double>(0.0)
        .store_into(merge_frac);

    program.add_argument("--scan_frac")
        .help("scan_frac")
        .default_value<double>(0.0)
        .store_into(scan_frac);

    // check opreation frac sum to 1.0
    double total_frac =
        insert_frac + read_frac + update_frac + delete_frac + merge_frac + scan_frac;
    if (std::abs(total_frac - 1.0) < 0.0001) {
      PRINTLN("wrong opreation fraction");
      exit(-1);
    }

    try {
      program.parse_args(argc, argv);
    } catch (const std::exception &err) {
      std::cerr << err.what() << std::endl;
      std::cerr << program;
      std::exit(1);
    }
  }

  void print() {
    PRINTLN("is_mem:{}",is_mem);

    int cnt = 0;
    // for (auto &ip : mem_ip)
    //   PRINTLN("memory server {}:{}",cnt++,ip);

    PRINTLN("num_comp_machine:{}",num_comp_machine);
    PRINTLN("num_mem_machine:{}",num_mem_machine);
    PRINTLN("machine_id:{} {}",machine_id,mem_ip[machine_id]);
    PRINTLN("thread_per_compute:{}",thread_per_compute);
    PRINTLN("coro_per_thread:{}",coro_per_thread);
    PRINTLN("gid_idx:{}",gid_idx);
    PRINTLN("max_coro:{}",max_coro);
    PRINTLN("cq_size:{}",cq_size);
    auto info = std::format("mem_size:{}", mem_size, "GB");
    PRINTLN("{}",info);
    PRINTLN("num_run:{}",num_run);
    PRINTLN("num_load:{}",num_load);

    PRINTLN("load_type:{}",load_type);
    PRINTLN("run_type:{}",run_type);
    info = std::format("opreation frac");
    info += std::format(" insert_frac:{}", insert_frac);
    info += std::format(" read_frac:{}", read_frac);
    info += std::format(" update_frac:{}", update_frac);
    info += std::format(" delete_frac:{}", delete_frac);
    info += std::format(" scan_frac:{}", scan_frac);
    PRINTLN("{}",info);
  }
};
