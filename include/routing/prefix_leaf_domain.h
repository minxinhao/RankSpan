#pragma once
#include <algorithm>
#include <functional>
#include <optional>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>
namespace index_bench::prefix_leaf {
// Ownership prefix, not a longest-common-prefix compression choice.
// exact marks the ART end-of-key branch. Otherwise the domain includes all
// extensions of prefix. An empty non-exact prefix is the initial whole space.
struct Domain {
  std::string prefix;
  bool exact = false;
  bool contains(std::string_view key) const {
    return exact ? key == prefix : key.starts_with(prefix);
  }
  // Minimum byte string strictly beyond this entire domain. Transient query
  // cursor, not a stored Fence. EOS-only P is followed by its first extension.
  std::optional<std::string> after() const {
    std::string next = prefix;
    if (exact) {
      next.push_back('\0');
      return next;
    }
    while (!next.empty() && uint8_t(next.back()) == 255)
      next.pop_back();
    if (next.empty())
      return std::nullopt;
    next.back() = char(uint8_t(next.back()) + 1);
    return next;
  }
  bool operator==(const Domain &) const = default;
};
inline bool overlaps(const Domain &a, const Domain &b) {
  if (a.exact)
    return b.contains(a.prefix);
  if (b.exact)
    return a.contains(b.prefix);
  return a.prefix.starts_with(b.prefix) || b.prefix.starts_with(a.prefix);
}
inline void validate_frontier(const std::vector<Domain> &leaves) {
  for (size_t i = 0; i < leaves.size(); ++i)
    for (size_t j = 0; j < i; ++j)
      if (overlaps(leaves[i], leaves[j]))
        throw std::runtime_error("overlapping prefix owners");
}
// Oracle for the earliest absent ART branch. Native traversal must derive this
// from its observed path; this linear scan is only a planning/model helper.
inline Domain missing_domain(std::string_view query, const std::vector<Domain> &owners) {
  for (auto &d : owners)
    if (d.contains(query))
      throw std::runtime_error("query already has owner");
  for (size_t n = 0; n <= query.size(); ++n) {
    Domain d{std::string(query.substr(0, n)), false};
    bool free = true;
    for (auto &x : owners)
      free = free && !overlaps(d, x);
    if (free)
      return d;
  }
  Domain d{std::string(query), true};
  for (auto &x : owners)
    if (overlaps(d, x))
      throw std::runtime_error("exact missing owner overlaps");
  return d;
}
struct PlannedLeaf {
  Domain owner;
  size_t begin = 0, end = 0;
};
// Keys must be sorted and unique. fits(owner,begin,end) will be supplied by the
// real leaf encoder; do not substitute record counts for wire-byte capacity.
template <class Fits>
std::vector<PlannedLeaf> partition(const std::vector<std::string> &keys, const Domain &owner,
                                   Fits fits) {
  if (!std::is_sorted(keys.begin(), keys.end()) ||
      std::adjacent_find(keys.begin(), keys.end()) != keys.end())
    throw std::runtime_error("keys must be sorted unique");
  for (auto &k : keys)
    if (!owner.contains(k))
      throw std::runtime_error("key outside prefix owner");
  std::vector<PlannedLeaf> out;
  std::function<void(Domain, size_t, size_t)> split = [&](Domain d, size_t begin, size_t end) {
    // Crucially, retain the existing domain if it fits. Never narrow ownership
    // merely because its current records happen to share a longer prefix.
    if (fits(d, begin, end)) {
      out.push_back({std::move(d), begin, end});
      return;
    }
    if (end - begin <= 1 || d.exact)
      throw std::runtime_error("single record exceeds leaf capacity");
    size_t n = d.prefix.size();
    const auto &a = keys[begin];
    const auto &b = keys[end - 1];
    while (n < a.size() && n < b.size() && a[n] == b[n])
      ++n;
    const std::string common = a.substr(0, n);
    size_t i = begin;
    if (keys[i].size() == n) {
      split({common, true}, i, i + 1);
      ++i;
    }
    while (i < end) {
      const unsigned char label = static_cast<unsigned char>(keys[i][n]);
      size_t j = i + 1;
      while (j < end && keys[j].size() > n && static_cast<unsigned char>(keys[j][n]) == label)
        ++j;
      std::string p = common;
      p.push_back(char(label));
      split({std::move(p), false}, i, j);
      i = j;
    }
  };
  split(owner, 0, keys.size());
  return out;
}
} // namespace index_bench::prefix_leaf
