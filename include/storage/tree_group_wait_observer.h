#pragma once
#include "tree_group_io.h"
namespace index_bench::tree_group {
// Observe the actual low-level future protocol, without changing readiness,
// continuation installation or result/slot release. Only sampled requests pay clocks.
template <class F> struct ObservedFuture {
  F &future;
  WaitCounters *counters;
  Io *owner;
  DetailedIoReason reason = DetailedIoReason::Other;
  bool suspended = false;
  std::chrono::steady_clock::time_point start{};
  uint64_t *all_suspends = nullptr;
  bool await_ready() {
    if (counters)
      ++counters->awaits;
    if (owner && owner->detailed_perf) {
      auto &d = owner->stats.detailed_io[size_t(reason)];
      ++d.awaits;
      if (counters)
        ++d.sampled_awaits;
    }
    return future.await_ready();
  }
  void await_suspend(std::coroutine_handle<> h) {
    if (all_suspends)
      ++*all_suspends;
    if (owner && owner->detailed_perf) {
      auto &d = owner->stats.detailed_io[size_t(reason)];
      ++d.suspends;
      if (counters)
        ++d.sampled_suspends;
    }
    if (counters) {
      owner->fine_wall_accum += perf_wall_ns() - owner->fine_wall_mark;
      ++counters->suspends;
      suspended = true;
      start = std::chrono::steady_clock::now();
    }
    future.await_suspend(h);
  }
  decltype(auto) await_resume() {
    if (suspended) {
      const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
                               std::chrono::steady_clock::now() - start)
                               .count();
      counters->wait_ns += elapsed;
      if (owner && owner->detailed_perf)
        owner->stats.detailed_io[size_t(reason)].sampled_wait_ns += elapsed;
      owner->fine_wall_mark = perf_wall_ns();
    }
    return future.await_resume();
  }
};
inline size_t wait_category(Purpose p) {
  if (p == Purpose::Upper)
    return 0;
  if (p == Purpose::Header || p == Purpose::Directory)
    return 1;
  if (p == Purpose::Publication)
    return 3;
  return 2;
}
template <class F> auto observe_future(F &f, Io &io, Purpose p, uint64_t *all_suspends = nullptr) {
  auto result = ObservedFuture<F>{f, io.fine_active ? &io.stats.waits[wait_category(p)] : nullptr,
                                  (io.fine_active || io.detailed_perf) ? &io : nullptr,
                                  resolve_detailed_reason(io, p)};
  result.all_suspends = all_suspends;
  return result;
}
} // namespace index_bench::tree_group
