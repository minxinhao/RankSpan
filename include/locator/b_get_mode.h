#pragma once
#include <atomic>
#include <cstdlib>
#include <stdexcept>
#include <string_view>
namespace index_bench::tree_extent::blind_get {
enum class Mode : unsigned char { RankRecovery, WitnessOnly };
inline std::atomic<Mode> &state() {
  static std::atomic<Mode> v{[] {
    auto *p = std::getenv("DMINDEX_B_GET_MODE");
    std::string_view s = p ? p : "rank";
    if (s == "rank" || s == "both")
      return Mode::RankRecovery;
    if (s == "witness")
      return Mode::WitnessOnly;
    throw std::runtime_error("DMINDEX_B_GET_MODE must be rank/witness/both");
  }()};
  return v;
}
inline Mode mode() { return state().load(std::memory_order_relaxed); }
inline bool witness_only() { return mode() == Mode::WitnessOnly; }
inline const char *name() { return witness_only() ? "witness" : "rank"; }
inline void set_quiescent(Mode mode) { state().store(mode, std::memory_order_relaxed); }
} // namespace index_bench::tree_extent::blind_get
