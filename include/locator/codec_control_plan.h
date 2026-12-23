#pragma once
#include <array>
#include <string>
#include <string_view>
#include <vector>
#include <stdexcept>
namespace index_bench::codec_control {
struct Window {
  std::string stage;
  unsigned kind, repeat, position;
  size_t L;
  bool detailed = true;
};
inline constexpr std::array<unsigned, 6> detailed_kind_ids{3, 9, 7, 6, 4, 5};
inline constexpr std::array<const char *, 6> detailed_names{
    "Direct46-G1", "ShortSep-G1", "Span37-G1", "AC-Interval", "A-SharedRun", "B-PairedByteLCP"};
inline std::vector<Window> detailed_plan() {
  std::vector<Window> z{
      {"B", 0, 1, 0, 1, false}, {"B", 0, 1, 1, 1, true}, {"B", 0, 1, 2, 1, false}};
  for (size_t L : {1u, 10u})
    for (unsigned repeat = 1; repeat <= 2; ++repeat)
      for (unsigned pos = 0; pos < 2; ++pos)
        z.push_back({"C", pos ^ (repeat == 2), repeat, pos, L, true});
  for (size_t L : {1u, 10u}) {
    unsigned pos = 0;
    for (unsigned kind : {0u, 2u, 3u, 4u, 5u, 0u})
      z.push_back({"D", kind, 1, pos++, L, true});
  }
  if (z.size() != 23)
    throw std::runtime_error("detailed plan must be 23 windows");
  return z;
}
inline bool fixed_pair(const char *p) {
  if (!p)
    return false;
  if (std::string_view(p) == "shortsep-fixedrank")
    return true;
  throw std::runtime_error("unknown codec control pair");
}
inline bool enabled(const char *p) { return p && std::string_view(p) == "1"; }
inline std::vector<Window> plan(std::string_view stages, unsigned p1_repetitions = 3) {
  std::vector<Window> cases;
  auto add = [&](std::string stage, std::vector<size_t> lengths, std::array<unsigned, 2> arms,
                 unsigned reps) {
    for (auto L : lengths)
      for (unsigned r = 1; r <= reps; ++r)
        for (unsigned pos = 0; pos < 2; ++pos) {
          unsigned side = pos ^ unsigned((r + (L == 10)) % 2 == 0);
          cases.push_back({stage, arms[side], r, pos, L});
        }
  };
  if (stages == "gate")
    add("P0", {0, 1, 10}, {0, 1}, 1);
  else {
    if (stages.find("p1") != std::string_view::npos)
      add("P1", {1, 10}, {0, 1}, p1_repetitions);
    if (stages.find("p2") != std::string_view::npos)
      add("P2", {25, 50, 0}, {0, 1}, 3);
    if (stages.find("p3") != std::string_view::npos)
      add("P3", {0, 1, 10}, {2, 3}, 3);
  }
  if (cases.empty())
    throw std::runtime_error("empty codec control plan");
  return cases;
}
} // namespace index_bench::codec_control
