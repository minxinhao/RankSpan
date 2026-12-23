#pragma once

#include <cstdint>
#include <stdexcept>
#include <string>

namespace mart_rdma {

enum class CoordinationStage : uint32_t {
  Initialize = 1,
  Smoke = 2,
  Preload = 3,
  Load = 4,
  Verify = 5,
  Run = 6,
  Audit = 7,
};

inline const char *coordination_stage_name(CoordinationStage stage) {
  switch (stage) {
  case CoordinationStage::Initialize:
    return "initialize";
  case CoordinationStage::Smoke:
    return "smoke";
  case CoordinationStage::Preload:
    return "preload";
  case CoordinationStage::Load:
    return "load";
  case CoordinationStage::Verify:
    return "verify";
  case CoordinationStage::Run:
    return "run";
  case CoordinationStage::Audit:
    return "audit";
  }
  return "unknown";
}

inline uint64_t pack_coordination_failure(uint32_t machine_id,
                                          CoordinationStage stage) {
  return (static_cast<uint64_t>(machine_id + 1) << 32) |
         static_cast<uint32_t>(stage);
}

inline std::string describe_coordination_failure(uint64_t info) {
  const uint32_t encoded_machine = static_cast<uint32_t>(info >> 32);
  const auto stage =
      static_cast<CoordinationStage>(static_cast<uint32_t>(info));
  const std::string machine =
      encoded_machine == 0 ? "unknown" : std::to_string(encoded_machine - 1);
  return "machine_id=" + machine +
         " stage=" + coordination_stage_name(stage);
}

class CoordinationError : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

}  // namespace mart_rdma
