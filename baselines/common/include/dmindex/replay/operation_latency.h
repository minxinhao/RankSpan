#pragma once
#include "dmindex/replay/wall_perf.h"
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <ostream>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace dmindex::replay {
struct OperationLatencySample {
  uint64_t sequence, ns;
  uint32_t cn, thread, coro;
  uint8_t kind, sample_log2;
};

inline int operation_latency_log2() {
  if constexpr (!dmindex::perf::EnablePerf) return -1;
  if (!dmindex::perf::Config::FromEnvironment().enabled) return -1;
  const char* value = std::getenv("DMINDEX_OP_LATENCY_SAMPLE_LOG2");
  if (!value || !*value) return -1;
  std::string_view text(value);
  int n = -1;
  const auto result = std::from_chars(text.data(), text.data()+text.size(), n);
  if (result.ec != std::errc{} || result.ptr != text.data()+text.size() || n < -1 || n > 20)
    throw std::invalid_argument("operation latency sample log2 must be -1..20");
  return n;
}

// Source-local samples; emit only after the phase's workers have joined.
template<class Clock = std::chrono::steady_clock, bool Enabled = dmindex::perf::EnablePerf>
class OperationLatencySampler {
 public:
  struct Token {
    const OperationLatencySampler* owner = nullptr;
    bool consumed = false;
    bool sampled = false;
    Token() = default;
    Token(const OperationLatencySampler* o,uint64_t s,uint8_t k,typename Clock::time_point b)
      : owner(o),sampled(true),sequence(s),kind(k),begin(b) {}
    Token(const Token&)=delete;
    Token& operator=(const Token&)=delete;
    Token(Token&& o) noexcept : owner(std::exchange(o.owner,nullptr)), consumed(o.consumed),
      sampled(std::exchange(o.sampled,false)),sequence(o.sequence),kind(o.kind),begin(o.begin) { o.consumed=false; }

    uint64_t sequence = 0;
    uint8_t kind = 0;
    typename Clock::time_point begin{};
  };
  OperationLatencySampler(std::vector<OperationLatencySample>& out,
      uint32_t cn, uint32_t thread, uint32_t coro, int log2 = operation_latency_log2())
      : out_(out), cn_(cn), thread_(thread), coro_(coro), log2_(Enabled ? log2 : -1) {
    if (log2 < -1 || log2 > 20) throw std::invalid_argument("sample log2 range");
    if constexpr (Enabled) { if (log2 >= 0) {
      out_.reserve(256);
      uint64_t x=(uint64_t(cn)<<40) ^ (uint64_t(thread)<<20) ^ coro;
      x+=0x9e3779b97f4a7c15ULL;
      x=(x^(x>>30))*0xbf58476d1ce4e5b9ULL;
      x=(x^(x>>27))*0x94d049bb133111ebULL;
      offset_=(x^(x>>31)) & ((1ULL<<log2)-1);
    } }
  }
  uint64_t sample_offset() const { return log2_ < 0 ? 0 : ((1ULL<<log2_)-offset_) & ((1ULL<<log2_)-1); }
  bool should_sample(uint64_t sequence) const {
    if constexpr(!Enabled) return false;
    return log2_ >= 0 && ((sequence + offset_) & ((1ULL<<log2_)-1)) == 0;
  }
  Token begin(uint64_t sequence, uint8_t kind) const {
    if constexpr (!Enabled) { return {}; } else {
    if (log2_ < 0 || ((sequence + offset_) & ((1ULL<<log2_)-1))) return {};
    return Token(this, sequence, kind, Clock::now());
    }
  }
  void finish(Token& token) {
    if constexpr (!Enabled) { return; } else {
    if (!token.sampled) {
#ifndef NDEBUG
      if (token.consumed) throw std::logic_error("e2e token already stopped");
#endif
      return;
    }
    const auto end = Clock::now();
    if (token.owner != this) throw std::logic_error("e2e token wrong owner");
    token.sampled=false; token.consumed=true; token.owner=nullptr;
    const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end-token.begin).count();
    if (ns < 0) throw std::logic_error("latency clock reversed");
    // Append/allocation is outside the measured interval.
    out_.push_back({token.sequence, static_cast<uint64_t>(ns), cn_, thread_, coro_,
                   token.kind, static_cast<uint8_t>(log2_)});
    }
  }
  void finish(Token&& token) { finish(token); }
 private:
  std::vector<OperationLatencySample>& out_;
  uint32_t cn_, thread_, coro_;
  int log2_;
  uint64_t offset_=0;
};

inline void print_operation_latency(std::ostream& out, std::string_view index,
    std::string_view phase, const std::vector<OperationLatencySample>& samples) {
  for (const auto& s : samples)
    out << "operation_latency_sample index=" << index << " phase=" << phase
        << " scope=index_call_e2e_excludes_adapter_and_checker cn_id=" << s.cn
        << " thread_id=" << s.thread << " coro_id=" << s.coro
        << " sequence=" << s.sequence << " kind=" << unsigned(s.kind)
        << " sample_log2=" << unsigned(s.sample_log2) << " e2e_ns=" << s.ns << '\n';
}
} // namespace dmindex::replay
