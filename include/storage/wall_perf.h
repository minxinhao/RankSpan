#pragma once
#include <array>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <ostream>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <type_traits>
#include <functional>
#ifndef DMINDEX_ENABLE_PERF
#define DMINDEX_ENABLE_PERF 0
#endif
namespace dmindex::perf {
using Clock = std::chrono::steady_clock;
inline constexpr bool EnablePerf = DMINDEX_ENABLE_PERF != 0;
#define DMINDEX_METRICS(X)                                                                         \
  X(CacheLookup)                                                                                   \
  X(CacheRangeLookup) X(CacheAddressLookup) X(CacheExactLookup) X(CacheFrontierLookup) X(          \
      CacheFill) X(CacheInvalidate) X(CacheMaintenance) X(IdxLookup) X(IdxFill) X(IdxInvalidate)   \
      X(FixedLookup) X(FixedFill) X(Read) X(Write) X(Atomic) X(ReadBatch) X(WriteBatch) X(         \
          AtomicBatch) X(ReadSubmit) X(WriteSubmit) X(AtomicSubmit) X(InsertE2e) X(GetE2e)         \
          X(ScanE2e) X(MetaDecode) X(RecordParse) X(RecordValidate) X(CandidateSelect) X(          \
              SortMerge) X(Navigation) X(ResultAssembly) X(NavigationContinue)                     \
              X(NavigationValidate) X(NavigationFallback) X(UpperGrow) X(UpperSplit) X(            \
                  UpperLeafPublish) X(MetaCacheFill) X(MetaCacheHitMaintain) X(MetaCacheMissAdmit) \
                  X(MetaConstruct) X(MetaValidate) X(DRouteCall) X(DRouteNext) X(DContext) X(      \
                      DExtentProcess) X(DScanControl) X(DView) X(DCodecQuery) X(DDSPlan) X(DPos)   \
                      X(DRangePlan) X(DPayloadPrepare) X(DPayloadCall) X(DJoinedCopy) X(           \
                          DBaseParse) X(DDeltaParse) X(DClassifyOwnerDeltaBuild) X(DDeltaReduce)   \
                          X(DResultMerge) X(DWitnessLocal) X(DRepairPayload) X(DPostCheck) X(      \
                              DIoPrepare) X(DIoCopy) X(DReadUpperContent) X(DReadUpperValidation)  \
                              X(DReadExtentHeader) X(DReadMeta) X(DReadPayload) X(DReadRepair)     \
                                  X(DReadExtentPost) X(DReadOther) X(DBatchUpperContent)           \
                                      X(DBatchUpperValidation) X(DBatchExtentHeader) X(DBatchMeta) \
                                          X(DBatchPayload) X(DBatchRepair) X(DBatchExtentPost)     \
                                              X(DBatchOther) X(DBaseCRC) X(DDeltaCRC)              \
                                                  X(DRouteHitLocal) X(DRouteBoundsLocal)           \
                                                      X(DScanCursorLocal) X(DScanCursorInclusive)  \
                                                          X(DPostCacheRouteInclusive)              \
                                                              X(DHeaderDecodeCheck)                \
                                                                  X(DOwnerBoundsCopy)              \
                                                                      X(DOwnerDecode)              \
                                                                          X(DOwnerRangeCheck)      \
                                                                              X(DOwnerCanonical)
enum class Metric : uint8_t {
#define ITEM(n) n,
  DMINDEX_METRICS(ITEM)
#undef ITEM
      Count
};
inline constexpr std::array<std::string_view, size_t(Metric::Count)> names{
#define ITEM(n) #n,
    DMINDEX_METRICS(ITEM)
#undef ITEM
};
#undef DMINDEX_METRICS
inline uint64_t mix(uint64_t x) noexcept {
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}
inline uint64_t source_id(uint32_t cn, uint32_t thread, uint32_t coro) noexcept {
  return (uint64_t(cn) << 40) ^ (uint64_t(thread) << 20) ^ coro;
}
struct Config {
  bool enabled = false;
  unsigned sample_log2 = 10;
  static Config FromEnvironment() {
    Config c;
    if constexpr (!EnablePerf)
      return c;
    if (const char *e = std::getenv("DMINDEX_PERF_ENABLED")) {
      if (std::string_view(e) == "1")
        c.enabled = true;
      else if (std::string_view(e) != "0")
        throw std::invalid_argument("DMINDEX_PERF_ENABLED must be 0/1");
    }
    if (const char *e = std::getenv("DMINDEX_PERF_SAMPLE_LOG2")) {
      std::string_view s(e);
      auto r = std::from_chars(s.data(), s.data() + s.size(), c.sample_log2);
      if (r.ec != std::errc{} || r.ptr != s.data() + s.size() || c.sample_log2 > 20)
        throw std::invalid_argument("DMINDEX_PERF_SAMPLE_LOG2 must be 0..20");
    }
    return c;
  }
};
struct Counts {
  uint64_t calls = 0, samples = 0, wall_ns = 0;
  uint64_t hit_calls = 0, miss_calls = 0, hit_samples = 0, miss_samples = 0, hit_wall_ns = 0,
           miss_wall_ns = 0;
  uint64_t failed_samples = 0;
};
template <class T, class = void> struct HasValid : std::false_type {};
template <class T>
struct HasValid<T, std::void_t<decltype(std::declval<T>().valid)>> : std::true_type {};
template <class T, class = void> struct HasHit : std::false_type {};
template <class T>
struct HasHit<T, std::void_t<decltype(std::declval<T>().hit)>> : std::true_type {};
template <class T, class = void> struct HasEmpty : std::false_type {};
template <class T>
struct HasEmpty<T, std::void_t<decltype(std::declval<T>().empty())>> : std::true_type {};
template <class T> int LookupOutcome(const T &v) {
  if constexpr (std::is_constructible_v<bool, T>)
    return static_cast<bool>(v);
  else if constexpr (HasValid<T>::value)
    return v.valid;
  else if constexpr (HasHit<T>::value)
    return v.hit;
  else if constexpr (HasEmpty<T>::value)
    return !v.empty();
  else
    return -1;
}
inline bool IsLookup(Metric m) {
  return m == Metric::CacheLookup || m == Metric::CacheRangeLookup ||
         m == Metric::CacheAddressLookup || m == Metric::CacheExactLookup ||
         m == Metric::CacheFrontierLookup || m == Metric::IdxLookup || m == Metric::FixedLookup;
}
// One instance per source/coroutine. Never share a Recorder concurrently.
// All scopes are inclusive; nested metrics must not be summed into e2e.
template <bool Enabled = EnablePerf, class Time = Clock> class Recorder {
public:
  class Token {
    friend class Recorder;
    Recorder *owner_ = nullptr;
    Metric metric_{};
    typename Time::time_point begin_{};
    bool consumed_ = false;
    int8_t outcome_ = -1;
    bool failed_ = false;
    uint64_t elapsed_ns_ = 0;
    Token(Recorder *o, Metric m, typename Time::time_point b) : owner_(o), metric_(m), begin_(b) {}

  public:
    Token() = default;
    Token(const Token &) = delete;
    Token &operator=(const Token &) = delete;
    Token(Token &&o) noexcept
        : owner_(std::exchange(o.owner_, nullptr)), metric_(o.metric_), begin_(o.begin_),
          consumed_(o.consumed_), outcome_(o.outcome_), failed_(o.failed_) {
      o.consumed_ = false;
    }
    Token &operator=(Token &&) = delete;
    explicit operator bool() const noexcept { return owner_ != nullptr; }
    void Hit(bool h) noexcept {
      if constexpr (Enabled) {
        if (owner_)
          outcome_ = h ? 1 : 0;
      }
    }
    void Failed() noexcept {
      if constexpr (Enabled) {
        if (owner_)
          failed_ = true;
      }
    }
  };
  explicit Recorder(Config c = {}, uint64_t source = 0) : config_(c), source_(source) {
    if (c.sample_log2 > 20)
      throw std::invalid_argument("perf frequency");
    reset_offsets();
  }
  Recorder(const Recorder &) = delete;
  Recorder &operator=(const Recorder &) = delete;
  void Configure(Config c, uint64_t source) {
    if (c.sample_log2 > 20)
      throw std::invalid_argument("perf frequency");
    config_ = c;
    source_ = source;
    counts_ = {};
    reset_offsets();
  }
  [[nodiscard]] Token Start(Metric metric) {
    if constexpr (!Enabled) {
      return {};
    } else {
      if (!config_.enabled)
        return {};
      const size_t i = size_t(metric);
      const auto seq = counts_[i].calls++;
      if (((seq + offset_[i]) & mask_) != 0)
        return {};
      return Token(this, metric, Time::now());
    }
  }
  void Stop(Token &t, int outcome = -1) {
    if constexpr (!Enabled) {
      return;
    } else {
      if (!t.owner_) {
#ifndef NDEBUG
        if (t.consumed_)
          throw std::logic_error("perf token already stopped");
#endif
        return;
      }
      const auto end = Time::now(); // end BEFORE ownership checks or accumulation
      if (t.owner_ != this)
        throw std::logic_error("perf token wrong source/owner");
      const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end - t.begin_).count();
      if (ns < 0)
        throw std::logic_error("perf clock reversed");
      if (outcome >= 0)
        t.outcome_ = outcome ? 1 : 0;
      auto &c = counts_[size_t(t.metric_)];
      ++c.samples;
      c.wall_ns += uint64_t(ns);
      if (t.outcome_ == 1) {
        ++c.hit_samples;
        c.hit_wall_ns += uint64_t(ns);
      }
      if (t.outcome_ == 0) {
        ++c.miss_samples;
        c.miss_wall_ns += uint64_t(ns);
      }
      t.elapsed_ns_ = uint64_t(ns);
      c.failed_samples += t.failed_;
      t.owner_ = nullptr;
      t.consumed_ = true;
    }
  }
  // Synchronous calls only. RDMA uses explicit Start/co_await/Stop at native submission.
  // The callback is inlined; disabled builds invoke it directly with no clocks/counters.
  template <class F> decltype(auto) Measure(Metric metric, F &&call) {
    if constexpr (!Enabled)
      return std::forward<F>(call)();
    else {
      if (!config_.enabled)
        return std::forward<F>(call)();
      auto token = Start(metric);
      try {
        if constexpr (std::is_void_v<std::invoke_result_t<F>>) {
          std::forward<F>(call)();
          Stop(token);
          return;
        } else {
          decltype(auto) result = std::forward<F>(call)();
          // Stop first; outcome classification is outside the timed interval.
          const bool sampled = bool(token);
          Stop(token);
          if (IsLookup(metric)) {
            const int hit = LookupOutcome(result);
            if (hit >= 0 && config_.enabled) {
              Outcome(metric, hit != 0);
              if (sampled) {
                auto &c = counts_[size_t(metric)];
                const auto ns = token.elapsed_ns_;
                if (hit) {
                  ++c.hit_samples;
                  c.hit_wall_ns += ns;
                } else {
                  ++c.miss_samples;
                  c.miss_wall_ns += ns;
                }
              }
            }
          }
          return result;
        }
      } catch (...) {
        token.Failed();
        Stop(token);
        throw;
      }
    }
  }
  // Full-call outcome denominators are counted separately, outside the timer.
  void Outcome(Metric m, bool hit) noexcept {
    if constexpr (Enabled) {
      if (config_.enabled) {
        auto &c = counts_[size_t(m)];
        ++(hit ? c.hit_calls : c.miss_calls);
      }
    }
  }
  const auto &data() const noexcept { return counts_; }
  Config config() const noexcept { return config_; }
  uint64_t source() const noexcept { return source_; }
  void Clear() { counts_ = {}; }
  uint64_t sample_offset(Metric m) const noexcept {
    return (mask_ + 1 - offset_[size_t(m)]) & mask_;
  }
  void Print(std::ostream &out, std::string_view index, std::string_view phase,
             uint64_t requests = 0) const {
    if constexpr (!Enabled)
      return;
    if (!config_.enabled)
      return;
    for (size_t i = 0; i < counts_.size(); ++i) {
      const auto &c = counts_[i];
      if (!c.calls)
        continue;
      out << "perf_wall_v1 index=" << index << " phase=" << phase << " source=" << source_
          << " metric=" << names[i] << " calls=" << c.calls << " samples=" << c.samples
          << " sample_log2=" << config_.sample_log2 << " wall_ns=" << c.wall_ns
          << " wall_ns_per_call=" << (c.samples ? double(c.wall_ns) / c.samples : 0)
          << " estimate=" << (config_.sample_log2 != 0) << " requests=" << requests
          << " calls_per_request=" << (requests ? double(c.calls) / requests : 0)
          << " hit_calls=" << c.hit_calls << " miss_calls=" << c.miss_calls
          << " hit_samples=" << c.hit_samples << " miss_samples=" << c.miss_samples
          << " hit_wall_ns=" << c.hit_wall_ns << " miss_wall_ns=" << c.miss_wall_ns
          << " failed_samples=" << c.failed_samples
          << " scope=inclusive_nonadditive clock=steady\n";
    }
  }

private:
  void reset_offsets() {
    mask_ = (uint64_t(1) << config_.sample_log2) - 1;
    for (size_t i = 0; i < offset_.size(); ++i)
      offset_[i] = mix(source_ ^ mix(i)) & mask_;
  }
  Config config_;
  uint64_t source_, mask_ = 0;
  std::array<uint64_t, size_t(Metric::Count)> offset_{};
  std::array<Counts, size_t(Metric::Count)> counts_{};
};
using Perf = Recorder<>;
} // namespace dmindex::perf
