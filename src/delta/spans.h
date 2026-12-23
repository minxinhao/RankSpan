#pragma once
#include "delta/read_plan.h"
#include "delta/bi_delta_replica.h"

#include <algorithm>

namespace index_bench::art_ra {

inline void set_bi_delta_spans(DeltaReadPlan &plan, const bi_delta::CandidateSpan &span,
                               bool split) {
  if (!span.end)
    return;
  plan.spans[0] = {span.begin, span.end};
  plan.size = 1;
  plan.bytes = span.end - span.begin;
  if (split && span.gap.second > span.gap.first) {
    plan.spans[0].second = span.gap.first;
    plan.spans[1] = {span.gap.second, span.end};
    plan.size = 2;
    plan.bytes -= span.gap.second - span.gap.first;
  }
}

inline DeltaReadPlan bi_delta_full(uint64_t control, bool fallback) {
  DeltaReadPlan plan;
  plan.fallback = fallback;
  const unsigned left = bi_delta::left(control);
  const unsigned right = bi_delta::right_begin(control);
  art8::check(left <= right && right <= bi_delta::Capacity, "Bi-Delta Control ranges");
  bi_delta::CandidateSpan span;
  if (left)
    span.add(0, left);
  if (right < bi_delta::Capacity)
    span.add(right, bi_delta::Capacity);
  set_bi_delta_spans(plan, span, true);
  return plan;
}

inline DeltaReadPlan bi_delta_tail(uint64_t current, const bi_delta::PublishedCut &cut) {
  DeltaReadPlan plan;
  const unsigned left = bi_delta::left(current), right = bi_delta::right_begin(current);
  art8::check(cut.left_bytes <= left && cut.right_bytes() <= bi_delta::Capacity - right,
              "Bi-Delta prefix must precede both captured heads");
  if (cut.left_bytes < left)
    plan.spans[plan.size++] = {cut.left_bytes, left};
  if (right < bi_delta::Capacity - cut.right_bytes())
    plan.spans[plan.size++] = {right, bi_delta::Capacity - cut.right_bytes()};
  for (unsigned i = 0; i < plan.size; ++i)
    plan.bytes += plan.spans[i].second - plan.spans[i].first;
  return plan;
}

inline void remember_bi_tail(OrderedDeltaSelection &selection, const DeltaReadPlan &tail) {
  selection.bi_tail = tail.spans;
  selection.bi_tail_count = tail.size;
  selection.tail_begin = 0;
  selection.tail_end = tail.bytes;
}

inline void merge_bi_tail(DeltaReadPlan &plan, const DeltaReadPlan &tail) {
  std::array<std::pair<unsigned, unsigned>, 4> pieces{};
  unsigned count = 0;
  for (unsigned i = 0; i < plan.size; ++i)
    pieces[count++] = plan.spans[i];
  for (unsigned i = 0; i < tail.size; ++i)
    pieces[count++] = tail.spans[i];
  std::sort(pieces.begin(), pieces.begin() + count);
  bi_delta::CandidateSpan span;
  for (unsigned i = 0; i < count; ++i) {
    const auto [begin, end] = pieces[i];
    if (span.end && begin <= span.end)
      span.end = std::max(span.end, end);
    else
      span.add(begin, end);
  }
  plan.spans = {};
  plan.size = plan.bytes = 0;
  set_bi_delta_spans(plan, span, true);
}

} // namespace index_bench::art_ra
