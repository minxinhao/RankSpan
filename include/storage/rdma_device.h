#pragma once
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>

namespace index_bench::tree_group {
// The mlx5 ordinal can differ between machines even on the same wired subnet.
inline std::string configured_rdma_device(unsigned gid, unsigned port=1) {
    const char* interface = std::getenv("DMINDEX_ART_RA_RDMA_IFACE");
    if (!interface || !*interface) return "mlx5_0";
    std::string found;
    for (const auto& device : std::filesystem::directory_iterator("/sys/class/infiniband")) {
        const auto base = device.path() / "ports" / std::to_string(port);
        std::ifstream name(base / "gid_attrs" / "ndevs" / std::to_string(gid));
        std::string netdev;
        if (!(name >> netdev) || netdev != interface) continue;
        std::ifstream state(base / "state");
        std::string active;
        std::getline(state, active);
        if (active.find("ACTIVE") == std::string::npos) continue;
        if (!found.empty()) throw std::runtime_error("ambiguous active RDMA interface");
        found = device.path().filename().string();
    }
    if (found.empty()) throw std::runtime_error("no active RDMA device for the configured interface/GID");
    return found;
}
}
