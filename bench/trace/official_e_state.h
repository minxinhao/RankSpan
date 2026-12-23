#pragma once

#include "official_ycsb.h"

#include <algorithm>
#include <bit>
#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace dmindex::replay::official_e {

inline constexpr uint64_t bitmap_bytes = 1ULL << 20;
inline constexpr uint64_t capacity = bitmap_bytes * 8;
inline constexpr uint64_t state_bytes = 16 + bitmap_bytes;

inline void require(bool condition, const char *message) {
  if (!condition)
    throw std::runtime_error(message);
}

inline bool point_replay_enabled() {
  const auto* flag = std::getenv("DMINDEX_OFFICIAL_POINT_REPLAY");
  require(!flag || std::string_view(flag) == "1", "Invalid point replay flag");
  return flag != nullptr;
}

struct Spec {
  uint64_t records = 0;
  uint64_t operations = 0;
  uint64_t inserts = 0;
  bool fixed_keys = false;
  uint32_t value_bytes = 8;
  bool point_replay = false;

  bool enabled() const { return records != 0; }
  bool exact_scan_oracle() const { return records + operations <= 65536; }
};

inline Spec configured() {
  const char *raw = std::getenv("DMINDEX_OFFICIAL_E_COUNTS");
  if (!raw)
    return {};
  const std::string_view text(raw);
  const auto first = text.find(',');
  const auto second = first == text.npos ? text.npos : text.find(',', first + 1);
  require(first != text.npos && second != text.npos, "Official E requires load,run,insert counts");
  const auto read_number = [](std::string_view field) {
    uint64_t value = 0;
    const auto result = std::from_chars(field.data(), field.data() + field.size(), value);
    require(result.ec == std::errc{} && result.ptr == field.data() + field.size(),
            "Invalid official E count");
    return value;
  };
  Spec spec{read_number(text.substr(0, first)),
                  read_number(text.substr(first + 1, second - first - 1)),
                  read_number(text.substr(second + 1))};
  if (const char* keys=std::getenv("DMINDEX_OFFICIAL_E_TRACE_KEYS")) {
    require(std::string_view(keys)=="1","Invalid official E trace key mode");
    spec.fixed_keys=true;
  }
  if (const char* width=std::getenv("DMINDEX_OFFICIAL_E_VALUE_BYTES")) {
    const auto n=read_number(width);
    require(n>0 && n<=UINT16_MAX,"Invalid official E Value width");
    spec.value_bytes=static_cast<uint32_t>(n);
  }
  spec.point_replay = point_replay_enabled();
  require(!spec.point_replay || (spec.fixed_keys && official_ycsb::dataintegrity_enabled()),
          "Point replay requires prebound keys and canonical Values");
  require(spec.value_bytes==8 || official_ycsb::dataintegrity_enabled(),
          "Wider official E Values require the dataintegrity-zero profile");
  require(spec.records && spec.operations > spec.inserts && (spec.fixed_keys || spec.inserts) &&
              (spec.fixed_keys || spec.inserts <= capacity) &&
              spec.records <= std::numeric_limits<uint64_t>::max() - spec.operations,
          "Invalid official E count geometry");
  return spec;
}

template <class Words> task<uint64_t> reserve(Words &io) {
  for (;;) {
    const auto next = co_await io.load(0);
    require(next < capacity, "Official E reservation capacity");
    if (co_await io.cas(0, next, next + 1))
      co_return next;
  }
}

template <class Words> task<> acknowledge(Words &io, uint64_t id) {
  const auto offset = 16 + 8 * (id / 64);
  const auto mask = uint64_t(1) << (id % 64);
  for (;;) {
    const auto word = co_await io.load(offset);
    require(!(word & mask), "Duplicate official E acknowledgement");
    if (co_await io.cas(offset, word, word | mask))
      break;
  }
  for (;;) {
    const auto prefix = co_await io.load(8);
    if (prefix == capacity)
      co_return;
    const auto word = co_await io.load(16 + 8 * (prefix / 64));
    const auto leading = std::countr_one(word >> (prefix % 64));
    if (!leading)
      co_return;
    (void)co_await io.cas(8, prefix, prefix + leading);
  }
}

inline uint64_t start(uint64_t seed, uint64_t limit, uint64_t universe) {
  return official_ycsb::scan_start(seed,limit,universe);
}

template <class Header>
bool trace_keys_match(const Header& h,Spec spec,uint32_t fixed_key_flag) {
  return bool(h.flags & fixed_key_flag)==spec.fixed_keys &&
      (!spec.fixed_keys || (h.insert_start==spec.records && h.insert_count==spec.inserts));
}

using Oracle = std::vector<std::pair<std::string, uint64_t>>;

inline Oracle build_oracle(Spec spec) {
  Oracle entries;
  if (!spec.exact_scan_oracle())
    return entries;
  entries.reserve(spec.records + spec.inserts);
  for (uint64_t id = 0; id < spec.records + spec.inserts; ++id)
    entries.emplace_back(official_ycsb::key(id), id);
  std::sort(entries.begin(), entries.end());
  for (size_t i = 1; i < entries.size(); ++i)
    require(entries[i-1].first != entries[i].first, "Official E oracle key collision");
  return entries;
}

template <class Rows, class Key, class Value, class ExpectedValue>
void verify_scan(const Rows &rows, unsigned requested, std::string_view start_key,
                 uint64_t start_id, uint64_t visible_end, uint64_t reserved_end, uint32_t value_bytes,
                 const Oracle &oracle, Key key, Value value, ExpectedValue expected_value) {
  require(!rows.empty() && rows.size() <= requested, "Official E invalid Scan result count");
  require(key(rows.front()) == start_key && value(rows.front()) == expected_value(start_id,start_key),
          "Official E Scan start key/value");
  auto it = std::lower_bound(oracle.begin(), oracle.end(), start_key,
      [](const auto &entry, std::string_view wanted) { return entry.first < wanted; });
  std::string_view previous;
  for (const auto &row : rows) {
    const auto k = key(row);
    require(previous.empty() || previous < k, "Official E Scan result order");
    require(value(row).size() == value_bytes, "Official E Scan value width");
    previous = k;
    if (oracle.empty())
      continue;
    while (it != oracle.end() && it->first < k) {
      require(it->second >= visible_end, "Official E Scan omitted visible key");
      ++it;
    }
    require(it != oracle.end() && it->first == k && it->second < reserved_end,
            "Official E Scan unknown or unreserved key");
    require(value(row) == expected_value(it->second,k), "Official E Scan returned wrong value");
    ++it;
  }
  if (rows.size() < requested)
    for (; it != oracle.end(); ++it)
      require(it->second >= visible_end, "Official E Scan truncated visible suffix");
}

}  // namespace dmindex::replay::official_e
