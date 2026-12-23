#pragma once
#include <array>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>

namespace five_index_window {
struct Segment { uint64_t begin, end; };
inline std::array<Segment, 3> parse(const std::string &text,
                                  uint64_t total, uint64_t sources) {
  if (!sources || !total || total > 50000000)
    throw std::invalid_argument("invalid window domain");
  std::vector<uint64_t> ends;
  uint64_t value = 0; bool digit = false;
  for (size_t i = 0; i <= text.size(); ++i) {
    const char ch = i == text.size() ? ',' : text[i];
    if (ch == ',') {
      if (!digit) throw std::invalid_argument("empty window endpoint");
      ends.push_back(value); value = 0; digit = false;
    } else {
      if (ch < '0' || ch > '9')
        throw std::invalid_argument("nondecimal window endpoint");
      const uint64_t d = ch - '0';
      if (value > total / 10 || (value == total / 10 && d > total % 10))
        throw std::invalid_argument("window endpoint exceeds total");
      value = value * 10 + d; digit = true;
    }
  }
  if (ends.size() != 3 || ends.back() != total)
    throw std::invalid_argument("three endpoints must cover complete trace");
  std::array<Segment, 3> result{};
  uint64_t begin = 0;
  for (size_t i = 0; i < 3; ++i) {
    if (ends[i] <= begin || ends[i] - begin < sources)
      throw std::invalid_argument("each window must cover all sources");
    result[i] = {begin, ends[i]}; begin = ends[i];
  }
  return result;
}
// Round-robin trace ordinal = local ordinal * sources + source.
inline uint64_t prefix(uint64_t end, uint64_t source, uint64_t sources) {
  if (!sources || source >= sources)
    throw std::invalid_argument("invalid source");
  return end / sources + (source < end % sources);
}
inline Segment local(Segment segment, uint64_t source, uint64_t sources) {
  if (segment.end < segment.begin)
    throw std::invalid_argument("reversed segment");
  return {prefix(segment.begin, source, sources), prefix(segment.end, source, sources)};
}
} // namespace five_index_window
