#pragma once

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string_view>
#include <stdexcept>
#include <utility>

namespace index_bench::art_ra::bi_delta {

inline constexpr unsigned MaxCapacity = 8192, MaxSlot = 48, MaxSources = 512;
inline const unsigned Capacity = [] {
  const char *raw = std::getenv("DMINDEX_ART_RA_DELTA_CAPACITY");
  if (!raw || std::string_view(raw) == "4096")
    return 4096u;
  if (std::string_view(raw) == "8192")
    return 8192u;
  throw std::runtime_error("Delta capacity experiment requires 4096 or 8192 bytes");
}();
inline constexpr unsigned TotalBits = 13, LeftBits = 11, SlotShift = 24;
inline constexpr unsigned GenerationShift = 34, GenerationMask = (1u << 28) - 1;
inline constexpr uint32_t TotalMask = (1u << TotalBits) - 1;
inline constexpr uint32_t LeftMask = (1u << LeftBits) - 1;
inline constexpr uint32_t SlotMask = (1u << 10) - 1;
inline constexpr uint32_t RequestFlag = 1u << 31, RightFlag = 1u << 30;
inline constexpr uint64_t UpperMask = ~((1ULL << GenerationShift) - 1);
inline constexpr uint64_t BoundaryMask = (1ULL << 63) | (1ULL << 33) | (1ULL << 23) | (1ULL << 12);
static_assert(TotalBits + LeftBits == SlotShift);
static_assert(MaxCapacity + (MaxSources + 1) * MaxSlot <= TotalMask * 8);
static_assert(MaxCapacity / 24 + MaxSources < SlotMask);

inline bool enabled() {
  static const bool on = [] {
    const auto *value = std::getenv("DMINDEX_ART_RA_BI_DELTA");
    return value && std::string_view(value) == "1";
  }();
  return on;
}

inline bool side_tagged() {
  static const bool on = [] {
    const auto *value = std::getenv("DMINDEX_ART_RA_BIDELTA_SPEC_SIDE");
    return value && std::string_view(value) == "1";
  }();
  return on;
}

inline bool exact_side_serial() {
  static const bool on = [] {
    const auto *value = std::getenv("DMINDEX_ART_RA_BIDELTA_EXACT_SIDE_SERIAL");
    return value && std::string_view(value) == "1";
  }();
  return on;
}

inline constexpr unsigned WideCapacity = 4096, WideMaxSlot = 320;
inline constexpr unsigned WideMaxRecords = WideCapacity / 24;
// A live prefix always has <=170 slots. Even one more maximum-width
// reservation cannot wrap the 13-bit total at that count. Once the prefix
// overflows, each source can add at most one stale reservation before Redirect.
// The isolated slot count still detects closure after a byte-counter wrap.
static_assert((WideMaxRecords + 1) * WideMaxSlot <= TotalMask * 8);
static_assert(WideMaxRecords + 1 + MaxSources < SlotMask);
static_assert(WideCapacity <= LeftMask * 8);

inline bool wide_slots() {
  static const bool on = [] {
    const auto *v = std::getenv("DMINDEX_ART_RA_BIDELTA_WIDE_SLOTS");
    return v && std::string_view(v) == "1";
  }();
  return on;
}

inline bool valid_size(unsigned bytes) {
  if (bytes < 24 || bytes % 8)
    return false;
  if (bytes <= MaxSlot)
    return true;
  return wide_slots() && bytes <= WideMaxSlot && (bytes <= 192 || bytes % 32 == 0);
}

inline constexpr unsigned count(uint64_t word) { return (word >> SlotShift) & SlotMask; }
inline constexpr unsigned raw_tail(uint64_t word) { return (word & TotalMask) * 8; }
inline unsigned tail(uint64_t word) {
  if (count(word) > WideMaxRecords && wide_slots())
    return WideCapacity + 8; // Closed, even if masked byte counters have wrapped.
  return raw_tail(word);
}
inline bool reservation_fields_safe(uint64_t old, unsigned bytes) {
  if (count(old) >= SlotMask)
    return false;
  if (wide_slots() && count(old) > WideMaxRecords)
    return count(old) < WideMaxRecords + 1 + MaxSources;
  return raw_tail(old) <= TotalMask * 8 - bytes;
}
inline constexpr unsigned left(uint64_t word) { return ((word >> TotalBits) & LeftMask) * 8; }
inline unsigned right_begin(uint64_t word) { return Capacity - (tail(word) - left(word)); }

inline constexpr uint32_t generation(uint64_t word) {
  return (word >> GenerationShift) & GenerationMask;
}
inline constexpr uint64_t make(uint32_t generation, unsigned state, unsigned total = 0,
                               unsigned slots = 0, unsigned left_bytes = 0) {
  return (uint64_t(state) << 62) | (uint64_t(generation) << GenerationShift) |
         (uint64_t(slots) << SlotShift) | (uint64_t(left_bytes / 8) << TotalBits) | (total / 8);
}

inline constexpr unsigned split_code(unsigned) { return 256; }

// Keep the existing Io reservation signature. The flags are local to this
// request and are never written to the Control word or the DS directory.
inline constexpr unsigned request(unsigned bytes, bool right) {
  return RequestFlag | (right ? RightFlag : 0) | bytes;
}

inline constexpr bool tagged(unsigned request) { return request & RequestFlag; }
inline constexpr bool goes_right(unsigned request) { return request & RightFlag; }
inline constexpr unsigned slot_bytes(unsigned request) {
  return request & ~(RequestFlag | RightFlag);
}

inline constexpr uint64_t increment(unsigned request) {
  const uint64_t units = slot_bytes(request) / 8;
  return (1ULL << SlotShift) | (goes_right(request) ? 0 : units << TotalBits) | units;
}

inline constexpr uint64_t after(uint64_t old, unsigned request) {
  const unsigned units = slot_bytes(request) / 8;
  const auto total = ((old & TotalMask) + units) & TotalMask;
  const auto new_left = ((left(old) / 8) + (goes_right(request) ? 0 : units)) & LeftMask;
  const auto slots = (count(old) + 1) & SlotMask;
  return (old & UpperMask) | (uint64_t(slots) << SlotShift) | (uint64_t(new_left) << TotalBits) |
         total;
}

inline unsigned record_offset(uint64_t old, unsigned request) {
  return goes_right(request) ? right_begin(old) - slot_bytes(request) : left(old);
}

struct CandidateSpan {
  unsigned begin = 0, end = 0;
  std::pair<unsigned, unsigned> gap{};

  void consider_gap(unsigned lo, unsigned hi) {
    if (hi - lo > gap.second - gap.first)
      gap = {lo, hi};
  }

  void add(unsigned lo, unsigned hi) {
    if (!end) {
      begin = lo;
      end = hi;
    } else if (hi <= begin) {
      consider_gap(hi, begin);
      begin = lo;
    } else {
      consider_gap(end, lo);
      end = hi;
    }
  }
};

struct Placements {
  unsigned left_head = 0, right_head = Capacity;
  CandidateSpan left_candidates, right_candidates;

  unsigned append(unsigned bytes, bool right) {
    if (right) {
      right_head -= bytes;
      return right_head;
    }
    const auto start = left_head;
    left_head += bytes;
    return start;
  }

  void add_candidate(unsigned lo, unsigned hi, bool right) {
    (right ? right_candidates : left_candidates).add(lo, hi);
  }

  bool matches(uint64_t word) const {
    return left_head == left(word) && right_head == right_begin(word);
  }

  CandidateSpan combined() const {
    if (!left_candidates.end)
      return right_candidates;
    if (!right_candidates.end)
      return left_candidates;
    auto span = left_candidates;
    span.consider_gap(span.end, right_candidates.begin);
    span.consider_gap(right_candidates.gap.first, right_candidates.gap.second);
    span.end = right_candidates.end;
    return span;
  }
};

struct Activity {
  unsigned long long left_appends = 0, right_appends = 0, two_sided_rebuilds = 0;

  ~Activity() {
    if (left_appends || right_appends || two_sided_rebuilds)
      std::fprintf(stderr, "BIDELTA_LIVE left=%llu right=%llu two_sided_rebuilds=%llu\n",
                   left_appends, right_appends, two_sided_rebuilds);
  }
};

inline thread_local Activity activity;

struct RebuildCapacity {
  unsigned long long events = 0, used_bytes = 0, allocated_bytes = 0;
  void record(unsigned used) {
    ++events;
    used_bytes += used;
    allocated_bytes += Capacity;
  }
  ~RebuildCapacity() {
    if (events)
      std::fprintf(stderr, "DELTA_REBUILD_CAPACITY events=%llu used_B=%llu allocated_B=%llu\n",
                   events, used_bytes, allocated_bytes);
  }
};
inline thread_local RebuildCapacity rebuild_capacity;

} // namespace index_bench::art_ra::bi_delta
