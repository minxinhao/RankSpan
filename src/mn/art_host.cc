#include "rdma/aiordma.h"
#include "replica/dpu_dma.hh"
#include <charconv>
#include <sched.h>
#include <map>
#include <unistd.h>
static uint64_t integer(const std::string &s) {
  uint64_t n = 0;
  auto r = std::from_chars(s.data(), s.data() + s.size(), n);
  need(r.ec == std::errc() && r.ptr == s.data() + s.size(), "server numeric option");
  return n;
}
int main(int argc, char **argv) {
  try {
    std::map<std::string, std::string> v;
    for (int i = 1; i < argc; i += 2) {
      need(i + 1 < argc, "server option value");
      v[argv[i]] = argv[i + 1];
    }
    for (auto &[k, x] : v)
      need(k == "--role" || k == "--host" || k == "--port" || k == "--gid_idx" || k == "--mr_id" ||
               k == "--mem_gb" || k == "--server_seconds" || k == "--replicas",
           "unknown native server option " + k);
    need(v.at("--role") == "server", "server role");
    auto port = integer(v.at("--port")), gid = integer(v.at("--gid_idx")),
         mrid = integer(v.at("--mr_id")), gb = integer(v.at("--mem_gb"));
    need(gb && gb <= 256, "server MR size");
    const auto replicas = v.count("--replicas") ? integer(v.at("--replicas")) : 1;
    need(replicas <= 1, "--replicas must be 0 or 1");
    cpu_set_t cpus;
    CPU_ZERO(&cpus);
    CPU_SET(2, &cpus);
    need(sched_setaffinity(0, sizeof(cpus), &cpus) == 0, "Host NIC-local CPU2 affinity");
    const size_t size = gb * (1ULL << 30);
    void *memory = nullptr;
    need(posix_memalign(&memory, 4096, size) == 0, "native MR allocation");
    std::memset(memory, 0, size);
    rdma_dev device("mlx5_0", 1, gid);
    auto *mr = device.reg_mr(mrid, size, memory, mr_flag_all);
    need(mr, "native Host MR");
    std::signal(SIGTERM, stop_signal);
    std::signal(SIGINT, stop_signal);
    auto serve = [&](const fs::path &dir) {
      rdma_server server(device);
      server.start_serve(nullptr, 1, zero_qp_cap, 64 * (1 << 20), 256, 64, port, nullptr);
      std::cout << "[Vernier] MN ready on " << v.at("--host") << ":" << port << " mr_id=" << mrid
                << " mem=" << memory << " DOCA_live_export=" << dir << std::endl;
      auto end = Clock::now() + std::chrono::minutes(30);
      while (!stop_requested && Clock::now() < end)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
      server.stop_serve();
    };
    program_core_objects resources{};
    try {
      if (replicas) {
        const char *pci = std::getenv("DMINDEX_DPU_HOST_PCI");
        ck(allocate_dma_host_resources(pci ? pci : "0000:43:00.0", &resources),
           "Host DOCA resources");
        ck(doca_mmap_set_permissions(resources.src_mmap, DOCA_ACCESS_FLAG_PCI_READ_ONLY),
           "Host DMA read permissions");
        ck(doca_mmap_set_memrange(resources.src_mmap, memory, size), "Host live MR range");
        ck(doca_mmap_start(resources.src_mmap), "Host live map start");
        const void *desc = nullptr;
        size_t bytes = 0;
        ck(doca_mmap_export_pci(resources.src_mmap, resources.dev, &desc, &bytes),
           "Host live MR export");
        const char *epoch = std::getenv("DMINDEX_S2_EPOCH");
        need(epoch && *epoch, "native lifecycle epoch");
        const char *export_root = std::getenv("DMINDEX_DPU_EXPORT_ROOT");
        need(export_root && *export_root, "set DMINDEX_DPU_EXPORT_ROOT to a private directory");
        need(fs::path(epoch).filename() == epoch && std::string(epoch) != "." &&
                 std::string(epoch) != "..",
             "invalid epoch");
        auto dir = fs::path(export_root) / epoch;
        need(fs::create_directory(dir), "use a fresh epoch in an existing private directory");
        fs::permissions(dir, fs::perms::owner_all, fs::perm_options::replace);
        std::ofstream o(dir / "export.bin", std::ios::binary);
        o.write(static_cast<const char *>(desc), bytes);
        o.close();
        std::ofstream(dir / "buffer.info") << reinterpret_cast<uintptr_t>(memory) << '\n'
                                           << size << '\n';
        std::ofstream(dir / "binding.json")
            << "{\"pid\":" << getpid() << ",\"epoch\":\"" << epoch << "\",\"port\":" << port
            << ",\"MR_bytes\":" << size << ",\"MR_id\":" << mrid << ",\"fresh_zero\":true}\n";
        std::ofstream(dir / "export.ready") << "READY\n";
        auto until = Clock::now() + std::chrono::seconds(90);
        while (!fs::exists(dir / "dpu.ready") && !stop_requested) {
          need(Clock::now() < until, "DPU import acknowledgement deadline");
          std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        need(!stop_requested, "stopped before native ready");
        serve(dir);
      } else {
        serve({});
      }
    } catch (...) {
      if (replicas)
        destroy_dma_host_resources(&resources);
      rdma_free_mr(mr, false);
      std::free(memory);
      throw;
    }
    if (replicas)
      ck(destroy_dma_host_resources(&resources), "Host DOCA cleanup");
    rdma_free_mr(mr, false);
    std::free(memory);
    std::cout << "ART_HOST_CLEANUP_PASS\n";
    return 0;
  } catch (const std::exception &e) {
    std::cerr << "ART_HOST_FAIL " << e.what() << '\n';
    return 1;
  }
}
