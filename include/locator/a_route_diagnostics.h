#pragma once
#include "storage/wall_perf.h"
#include <array>
#include <optional>
#include <ostream>
#include <utility>
namespace index_bench::tree_group {
struct ARouteDiagnostics {
  enum class Op : uint8_t { Get, Update, None };
  enum class Reason : uint8_t {
    Any,
    Initial,
    NoHint,
    CacheProof,
    HintUnusable,
    ExtentBuilding,
    ExtentSealed,
    ExtentRedirect,
    ExtentOther,
    TailOverflow,
    MetaGeneration,
    OwnerKey,
    OwnerBounds,
    PostState,
    PostGeneration,
    BaseValidation,
    ReservationFailed,
    AfterMaintenance,
    ExplicitBypass,
    OtherRetryNode,
    OtherRetryRoute,
    Count,
    Current = 255
  };
  enum class Part : uint8_t {
    Client,
    Lookup,
    CachedProof,
    CachedWalk,
    RootRound,
    Publish,
    Ensure,
    Context,
    Reserve,
    Append,
    Maintenance,
    SealClaim,
    BusyEpisode,
    RebuildDeltaWait,
    Witness,
    Journal,
    Count
  };
  inline static constexpr const char *reason_names[] = {"Any",
                                                        "Initial",
                                                        "NoHint",
                                                        "CacheProof",
                                                        "HintUnusable",
                                                        "ExtentBuilding",
                                                        "ExtentSealed",
                                                        "ExtentRedirect",
                                                        "ExtentOther",
                                                        "TailOverflow",
                                                        "MetaGeneration",
                                                        "OwnerKey",
                                                        "OwnerBounds",
                                                        "PostState",
                                                        "PostGeneration",
                                                        "BaseValidation",
                                                        "ReservationFailed",
                                                        "AfterMaintenance",
                                                        "ExplicitBypass",
                                                        "OtherRetryNode",
                                                        "OtherRetryRoute"};
  inline static constexpr const char *part_names[] = {
      "Client",      "Lookup",           "CachedProof", "CachedWalk", "RootRound",   "Publish",
      "Ensure",      "Context",          "Reserve",     "Append",     "Maintenance", "SealClaim",
      "BusyEpisode", "RebuildDeltaWait", "Witness",     "Journal"};
  struct Snapshot {
    uint64_t upper = 0, upper_bytes = 0, reads = 0, read_bytes = 0, writes = 0, write_bytes = 0,
             atomics = 0, awaits = 0, suspends = 0, read_awaits = 0, read_suspends = 0;
  };
  struct Bucket {
    uint64_t calls = 0, first_calls = 0, repeat_calls = 0, samples = 0, wall_ns = 0, upper = 0,
             upper_bytes = 0, reads = 0, read_bytes = 0, writes = 0, write_bytes = 0, atomics = 0,
             awaits = 0, suspends = 0, read_awaits = 0, read_suspends = 0;
  };
  struct OpCounts {
    uint64_t root_paths = 0, root_path_nodes = 0, maintenance_wait_episodes = 0,
             maintenance_poll_reads = 0, requests = 0, sampled_requests = 0, root_segments = 0,
             root_inner_retries = 0, proof_failures = 0, busy_iterations = 0,
             busy_same_generation = 0, busy_changed_extent = 0, reserve_attempts = 0,
             reserve_failures = 0, maintenance_wins = 0, maintenance_claim_lost = 0,
             append_requests = 0, maintenance_requests = 0, busy_requests = 0, append_samples = 0,
             append_wall_ns = 0, maintenance_samples = 0, maintenance_wall_ns = 0, busy_samples = 0,
             busy_wall_ns = 0;
  };
  bool enabled = false, selected = false;
  uint64_t source = 0, lookup_ordinal = 0;
  Op op = Op::None;
  Reason attempt = Reason::Initial, next = Reason::Initial;
  std::array<OpCounts, 2> counts{};
  static constexpr size_t np = size_t(Part::Count), nr = size_t(Reason::Count);
  std::array<Bucket, 2 * np * nr> buckets{};
  dmindex::perf::Perf perf; // existing Recorder; only selected requests call Start/Stop
  uint64_t client_sample_ns = 0;
  bool had_busy = false, had_maintenance = false, busy = false, busy_sampled = false;
  Reason busy_reason = Reason::Any;
  uint64_t busy_addr = 0, busy_gen = 0;
  Snapshot busy_start{};
  std::optional<dmindex::perf::Perf::Token> busy_token;
  void configure(bool on, uint64_t id) {
    enabled = on;
    source = id;
    op = Op::None;
    counts = {};
    buckets = {};
    busy = false;
    busy_token.reset();
    perf.Configure({on, 0}, id);
  }
  Bucket &bucket(Part p, Reason r) {
    return buckets[(size_t(op) * np + size_t(p)) * nr + size_t(r)];
  }
  template <class IO> static Snapshot snapshot(const IO &io) {
    Snapshot s;
    const auto &u = io.stats.by[0];
    const auto &c = io.observation.counts;
    s.upper = u.reads;
    s.upper_bytes = u.read_bytes;
    s.reads = c.read_wr;
    s.read_bytes = c.read_payload_bytes;
    s.writes = c.write_wr;
    s.write_bytes = c.write_payload_bytes;
    s.atomics = c.cas_wr + c.faa_wr;
    for (auto &f : c.futures) {
      s.awaits += f.awaits;
      s.suspends += f.suspends;
    }
    s.read_awaits = c.futures[0].awaits;
    s.read_suspends = c.futures[0].suspends;
    return s;
  }
  static void add(Bucket &b, const Snapshot &a, const Snapshot &z) {
#define D(f) b.f += z.f - a.f
    D(upper);
    D(upper_bytes);
    D(reads);
    D(read_bytes);
    D(writes);
    D(write_bytes);
    D(atomics);
    D(awaits);
    D(suspends);
    D(read_awaits);
    D(read_suspends);
#undef D
  }
  uint64_t stop(dmindex::perf::Perf::Token &t) {
    auto n = perf.data()[size_t(dmindex::perf::Metric::Navigation)].wall_ns;
    perf.Stop(t);
    return perf.data()[size_t(dmindex::perf::Metric::Navigation)].wall_ns - n;
  }
  template <class IO> struct Scope {
    ARouteDiagnostics *d = nullptr;
    IO *io = nullptr;
    Bucket *b = nullptr;
    Snapshot before{};
    bool sampled = false;
    Part part = Part::Client;
    dmindex::perf::Perf::Token token;
    Scope() = default;
    Scope(ARouteDiagnostics &v, IO &x, Part p, Reason r)
        : d(&v), io(&x), b(&v.bucket(p, r)), before(snapshot(x)), sampled(v.selected), part(p),
          token(v.selected ? v.perf.Start(dmindex::perf::Metric::Navigation)
                           : dmindex::perf::Perf::Token{}) {
      ++b->calls;
      if (v.lookup_ordinal <= 1)
        ++b->first_calls;
      else
        ++b->repeat_calls;
    }
    Scope(const Scope &) = delete;
    Scope(Scope &&v) noexcept
        : d(std::exchange(v.d, nullptr)), io(v.io), b(v.b), before(v.before), sampled(v.sampled),
          part(v.part), token(std::move(v.token)) {}
    void finish() {
      if (d) {
        if (sampled) {
          auto ns = d->stop(token);
          b->wall_ns += ns;
          ++b->samples;
          if (part == Part::Client)
            d->client_sample_ns = ns;
        }
        add(*b, before, snapshot(*io));
        d = nullptr;
      }
    }
    ~Scope() { finish(); }
  };
  template <class IO> Scope<IO> scope(IO &io, Part p, Reason r = Reason::Current) {
    if (!enabled || op == Op::None)
      return {};
    if (r == Reason::Current)
      r = attempt;
    return Scope<IO>(*this, io, p, r);
  }
  void begin(Op kind, bool sample) {
    if (!enabled)
      return;
    op = kind;
    selected = sample;
    lookup_ordinal = 0;
    client_sample_ns = 0;
    attempt = next = Reason::Initial;
    had_busy = had_maintenance = false;
    busy = false;
    busy_token.reset();
    auto &c = counts[size_t(op)];
    ++c.requests;
    c.sampled_requests += sample;
  }
  template <class IO> void end(IO &io) {
    if (!enabled || op == Op::None)
      return;
    end_busy(io, 0, 0);
    if (op == Op::Update) {
      auto &c = counts[1];
      if (had_maintenance) {
        ++c.maintenance_requests;
        if (selected) {
          ++c.maintenance_samples;
          c.maintenance_wall_ns += client_sample_ns;
        }
      } else if (had_busy) {
        ++c.busy_requests;
        if (selected) {
          ++c.busy_samples;
          c.busy_wall_ns += client_sample_ns;
        }
      } else {
        ++c.append_requests;
        if (selected) {
          ++c.append_samples;
          c.append_wall_ns += client_sample_ns;
        }
      }
    }
    op = Op::None;
    selected = false;
  }
  void lookup(bool bypass) {
    if (!enabled || op == Op::None)
      return;
    ++lookup_ordinal;
    attempt = next;
    if (attempt == Reason::Any)
      attempt = bypass ? Reason::ExplicitBypass : Reason::NoHint;
    next = Reason::Any;
  }
  void failure(Reason r) {
    if (enabled && op != Op::None)
      next = r;
  }
  void fallback_retry(bool node) {
    if (enabled && op != Op::None && next == Reason::Any)
      next = node ? Reason::OtherRetryNode : Reason::OtherRetryRoute;
  }
  void root_path(size_t nodes) {
    if (enabled && op != Op::None) {
      auto &c = counts[size_t(op)];
      ++c.root_paths;
      c.root_path_nodes += nodes;
    }
  }
  void maintenance_wait() {
    if (enabled && op != Op::None)
      ++counts[size_t(op)].maintenance_wait_episodes;
  }
  void maintenance_poll() {
    if (enabled && op != Op::None)
      ++counts[size_t(op)].maintenance_poll_reads;
  }
  void root_segment() {
    if (enabled && op != Op::None)
      ++counts[size_t(op)].root_segments;
  }
  void root_retry() {
    if (enabled && op != Op::None)
      ++counts[size_t(op)].root_inner_retries;
  }
  void proof_failed() {
    if (enabled && op != Op::None)
      ++counts[size_t(op)].proof_failures;
  }
  void reservation(bool failed) {
    if (enabled && op != Op::None) {
      auto &c = counts[size_t(op)];
      ++c.reserve_attempts;
      if (failed) {
        ++c.reserve_failures;
        had_busy = true;
      }
    }
  }
  void maintenance(bool won) {
    if (enabled && op != Op::None) {
      auto &c = counts[size_t(op)];
      if (won) {
        ++c.maintenance_wins;
        had_maintenance = true;
      } else
        ++c.maintenance_claim_lost;
    }
  }
  template <class IO> void busy_seen(IO &io, Reason r, uint64_t addr, uint64_t gen) {
    if (!enabled || op == Op::None)
      return;
    had_busy = true;
    ++counts[size_t(op)].busy_iterations;
    if (busy)
      return;
    busy = true;
    busy_reason = r;
    busy_addr = addr;
    busy_gen = gen;
    busy_start = snapshot(io);
    busy_sampled = selected;
    auto &b = bucket(Part::BusyEpisode, r);
    ++b.calls;
    if (lookup_ordinal <= 1)
      ++b.first_calls;
    else
      ++b.repeat_calls;
    if (selected)
      busy_token.emplace(perf.Start(dmindex::perf::Metric::Navigation));
  }
  template <class IO> void end_busy(IO &io, uint64_t addr, uint64_t gen) {
    if (!busy || op == Op::None)
      return;
    auto &b = bucket(Part::BusyEpisode, busy_reason);
    if (busy_sampled) {
      b.wall_ns += stop(*busy_token);
      ++b.samples;
    }
    add(b, busy_start, snapshot(io));
    if (addr) {
      if (addr == busy_addr && gen == busy_gen)
        ++counts[size_t(op)].busy_same_generation;
      else
        ++counts[size_t(op)].busy_changed_extent;
    }
    busy = false;
    busy_token.reset();
  }
  void print(std::ostream &out, const char *phase, uint32_t cn, uint32_t lane) const {
    if (!enabled)
      return;
    for (size_t o = 0; o < 2; ++o) {
      auto &c = counts[o];
      if (!c.requests)
        continue;
      const char *name = o ? "Update" : "Get";
      out << "art_a_diag_request phase=" << phase << " cn=" << cn << " source=" << source
          << " lane=" << lane << " op=" << name << " requests=" << c.requests
          << " sampled_requests=" << c.sampled_requests << " root_segments=" << c.root_segments
          << " root_paths=" << c.root_paths << " root_path_nodes=" << c.root_path_nodes
          << " maintenance_wait_episodes=" << c.maintenance_wait_episodes
          << " maintenance_poll_reads=" << c.maintenance_poll_reads
          << " root_inner_retries=" << c.root_inner_retries
          << " proof_failures=" << c.proof_failures << " busy_iterations=" << c.busy_iterations
          << " busy_same_generation=" << c.busy_same_generation
          << " busy_changed_extent=" << c.busy_changed_extent
          << " reserve_attempts=" << c.reserve_attempts
          << " reserve_failures=" << c.reserve_failures
          << " maintenance_wins=" << c.maintenance_wins
          << " maintenance_claim_lost=" << c.maintenance_claim_lost
          << " append_requests=" << c.append_requests
          << " maintenance_requests=" << c.maintenance_requests
          << " busy_requests=" << c.busy_requests << " append_samples=" << c.append_samples
          << " append_wall_ns=" << c.append_wall_ns
          << " maintenance_samples=" << c.maintenance_samples
          << " maintenance_wall_ns=" << c.maintenance_wall_ns << " busy_samples=" << c.busy_samples
          << " busy_wall_ns=" << c.busy_wall_ns << " sampling=API_request_cohort_1_over1024\n";
      for (size_t p = 0; p < np; ++p)
        for (size_t r = 0; r < nr; ++r) {
          auto &b = buckets[(o * np + p) * nr + r];
          if (!b.calls)
            continue;
          out << "art_a_diag_scope phase=" << phase << " cn=" << cn << " source=" << source
              << " lane=" << lane << " op=" << name << " part=" << part_names[p]
              << " reason=" << reason_names[r] << " calls=" << b.calls
              << " first_calls=" << b.first_calls << " repeat_calls=" << b.repeat_calls
              << " samples=" << b.samples << " wall_ns=" << b.wall_ns << " upper_reads=" << b.upper
              << " upper_bytes=" << b.upper_bytes << " reads=" << b.reads
              << " read_bytes=" << b.read_bytes << " writes=" << b.writes
              << " write_bytes=" << b.write_bytes << " atomics=" << b.atomics
              << " awaits=" << b.awaits << " suspends=" << b.suspends
              << " read_awaits=" << b.read_awaits << " read_suspends=" << b.read_suspends
              << " timing=inclusive_coherent_request not_additive=1\n";
        }
    }
  }
};
} // namespace index_bench::tree_group
