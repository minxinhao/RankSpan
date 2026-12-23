#pragma once
#include <cstdlib>

namespace dmindex::runtime {
// Set by the benchmark launcher only after resolving the requested physical
// netdev at this host and GID. Preserve each native binary's normal default.
inline const char* replay_device(const char* fallback) noexcept {
    const char* selected = std::getenv("DMINDEX_REPLAY_RDMA_DEVICE");
    return selected && *selected ? selected : fallback;
}
}  // namespace dmindex::runtime
