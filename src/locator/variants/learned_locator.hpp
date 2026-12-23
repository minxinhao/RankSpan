#pragma once

#include "locator/li_reference_native.h"

#include <span>
#include <utility>

namespace index_bench::compact_codec::learned_locator {

namespace model = tree_extent::li_native::reference;

inline constexpr size_t HeaderBytes = 16;
inline constexpr size_t KnotBytes = 10;

class View {
public:
  View(std::span<const uint8_t> bytes, std::string_view owner, unsigned epsilon)
      : bytes_(bytes), owner_(owner) {
    model::check(bytes.size() >= HeaderBytes, "LI locator header");
    records_ = field(0);
    knots_ = field(2);
    over_ = field(4);
    under_ = field(6);
    const auto prefix_bytes = field(8);
    knot_offset_ = HeaderBytes + prefix_bytes;
    model::check(records_ >= 2 && records_ <= 2048 && knots_ && over_ <= epsilon &&
                     under_ <= epsilon && field(10) == epsilon && bytes[12] == 0 &&
                     bytes[13] == 8 && bytes[14] == 2 && bytes[15] == 0 &&
                     knot_offset_ + KnotBytes * knots_ == bytes.size(),
                 "LI locator frame");
    prefix_ = {reinterpret_cast<const char *>(bytes.data() + HeaderBytes), prefix_bytes};
  }

  unsigned records() const { return records_; }

  unsigned bucket_end(unsigned record_end) const {
    model::check(!over_ && !under_ && record_end <= records_, "LI exact bucket boundary");
    if (!record_end || record_end == records_)
      return record_end;

    // Find the first coordinate whose exact CDF reaches record_end.
    // A jump across several ranks is the projection bucket to keep whole.
    unsigned lo = 0, hi = knots_;
    while (lo < hi) {
      const unsigned mid = lo + (hi - lo) / 2;
      if (rank(mid) < record_end)
        lo = mid + 1;
      else
        hi = mid;
    }
    model::check(lo < knots_, "LI inverse CDF rank");
    if (!lo)
      return rank(0);
    const unsigned left_rank = rank(lo - 1);
    const unsigned rise = rank(lo) - left_rank;
    const uint64_t width = coordinate(lo) - coordinate(lo - 1);
    model::check(rise && width, "LI inverse CDF segment");
    const __uint128_t numerator = __uint128_t(record_end - left_rank) * width;
    const auto offset = (numerator + rise - 1) / rise;
    return left_rank + offset * rise / width;
  }

  void validate() const {
    for (unsigned i = 0; i < knots_; ++i) {
      model::check(rank(i) <= records_ &&
                       (!i || (coordinate(i - 1) < coordinate(i) && rank(i - 1) <= rank(i))),
                   "LI locator knot order");
    }
    model::check(rank(knots_ - 1) == records_, "LI locator final rank");
  }

  std::pair<unsigned, unsigned> bounds(std::string_view key) const {
    if (!key.starts_with(owner_))
      return outside(key < owner_);
    key.remove_prefix(owner_.size());
    if (!key.starts_with(prefix_) || key.size() == prefix_.size())
      return outside(key <= prefix_);

    key.remove_prefix(prefix_.size());
    const uint64_t x = model::project(key, 0);
    if (x < coordinate(0))
      return {0, 0};
    if (x > coordinate(knots_ - 1))
      return {records_, records_};
    // The projected bucket can contain several distinct keys. Its two ends
    // plus the fitting errors bound the lower_bound in the original keys.
    const unsigned previous = x ? predict(x - 1) : 0;
    const unsigned lo = previous > over_ ? previous - over_ : 0;
    return {lo, std::min(records_, predict(x) + under_)};
  }

private:
  unsigned field(size_t offset) const {
    return unsigned(bytes_[offset]) | (unsigned(bytes_[offset + 1]) << 8);
  }
  size_t knot(unsigned i) const { return knot_offset_ + KnotBytes * i; }
  uint64_t coordinate(unsigned i) const { return model::u64(bytes_.data() + knot(i)); }
  unsigned rank(unsigned i) const { return field(knot(i) + 8); }

  std::pair<unsigned, unsigned> outside(bool before) const {
    const unsigned r = before ? 0 : records_;
    return {r, r};
  }

  unsigned predict(uint64_t x) const {
    if (x < coordinate(0))
      return 0;
    unsigned lo = 0, hi = knots_;
    while (lo < hi) {
      const unsigned mid = lo + (hi - lo) / 2;
      if (coordinate(mid) <= x)
        lo = mid + 1;
      else
        hi = mid;
    }
    const unsigned i = lo - 1;
    if (i + 1 == knots_)
      return rank(i);
    const uint64_t left = coordinate(i), right = coordinate(i + 1);
    return rank(i) + __uint128_t(x - left) * (rank(i + 1) - rank(i)) / (right - left);
  }

  std::span<const uint8_t> bytes_;
  std::string_view owner_, prefix_;
  size_t knot_offset_ = 0;
  unsigned records_ = 0, knots_ = 0, over_ = 0, under_ = 0;
};

inline std::vector<uint8_t> build(const std::vector<std::string> &keys, std::string_view owner,
                                  unsigned epsilon) {
  model::check(keys.size() >= 2 && keys.size() <= 2048 &&
                   std::is_sorted(keys.begin(), keys.end()) &&
                   std::adjacent_find(keys.begin(), keys.end()) == keys.end(),
               "LI locator ordered unique keys");
  const auto prefix = model::lcp0(keys);
  model::check(prefix.starts_with(owner) && prefix.size() - owner.size() <= UINT16_MAX,
               "LI locator owner prefix");

  const model::Model fit(keys, 0, epsilon);
  const auto residual = std::string_view(prefix).substr(owner.size());
  std::vector<uint8_t> bytes(HeaderBytes);
  bytes.reserve(HeaderBytes + residual.size() + KnotBytes * fit.knots);
  model::put(bytes, 0, keys.size(), 2);
  model::put(bytes, 2, fit.knots, 2);
  model::put(bytes, 4, fit.over, 2);
  model::put(bytes, 6, fit.under, 2);
  model::put(bytes, 8, residual.size(), 2);
  model::put(bytes, 10, epsilon, 2);
  bytes[13] = 8;
  bytes[14] = 2;
  bytes.insert(bytes.end(), residual.begin(), residual.end());
  const uint8_t *source = fit.b.data() + 32 + prefix.size();
  for (int i = 0; i < fit.knots; ++i, source += 12) {
    bytes.insert(bytes.end(), source, source + 8);
    model::append(bytes, model::u32(source + 8), 2);
  }
  return bytes;
}

} // namespace index_bench::compact_codec::learned_locator
