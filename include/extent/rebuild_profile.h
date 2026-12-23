
#pragma once
#include "storage/tree_group_io.h"
#include <array>
#include <bit>
#include <chrono>
#include <cstdlib>
#include <memory>
#include <stdexcept>
#include <string>
#include <time.h>
namespace index_bench::tree_extent::rebuild_profile {
enum class Stage : unsigned {
  Claim,
  ReadOld,
  ParseBase,
  ParseDelta,
  ReuseCheck,
  Merge,
  Plan,
  Prepare,
  Locator,
  POS,
  Assemble,
  Validate,
  WriteNew,
  Publish,
  Open,
  Cleanup,
  Count
};
inline constexpr unsigned count = unsigned(Stage::Count);
inline constexpr std::array<const char *, count> names{
    "claim",     "read_old",        "parse_base",    "parse_delta", "reuse_check", "merge",
    "plan",      "prepare_encoder", "locator",       "POS",         "assemble",    "validate_image",
    "write_new", "publish_upper",   "redirect_open", "cleanup"};
struct IO {
  uint64_t reads = 0, read_bytes = 0, writes = 0, write_bytes = 0, atomics = 0, stages = 0;
  void add(const IO &v) {
    reads += v.reads;
    read_bytes += v.read_bytes;
    writes += v.writes;
    write_bytes += v.write_bytes;
    atomics += v.atomics;
    stages += v.stages;
  }
  static IO difference(const IO &a, const IO &b) {
    return {a.reads - b.reads,     a.read_bytes - b.read_bytes,
            a.writes - b.writes,   a.write_bytes - b.write_bytes,
            a.atomics - b.atomics, a.stages - b.stages};
  }
  static IO take(const tree_group::IoStats &s) {
    IO out;
    for (auto &v : s.by)
      out.add({v.reads, v.read_bytes, v.writes, v.write_bytes, v.atomics, v.stages});
    return out;
  }
};
struct Part {
  uint64_t wall_ns = 0, sync_cpu_ns = 0, await_wall_ns = 0, await_calls = 0;
  IO io;
  void add(const Part &v) {
    wall_ns += v.wall_ns;
    sync_cpu_ns += v.sync_cpu_ns;
    await_wall_ns += v.await_wall_ns;
    await_calls += v.await_calls;
    io.add(v.io);
  }
};
struct Group {
  uint64_t samples = 0, total_ns = 0, base_records = 0, delta_records = 0, base_bytes = 0,
           delta_bytes = 0, outputs = 0, output_records = 0, output_bytes = 0, reuses = 0;
  uint64_t min_ns = UINT64_MAX, max_ns = 0;
  std::array<Part, count> part{};
  std::array<uint64_t, 128> hist{};
  void add(const Group &v) {
    samples += v.samples;
    total_ns += v.total_ns;
    base_records += v.base_records;
    delta_records += v.delta_records;
    base_bytes += v.base_bytes;
    delta_bytes += v.delta_bytes;
    outputs += v.outputs;
    output_records += v.output_records;
    output_bytes += v.output_bytes;
    reuses += v.reuses;
    if (v.samples) {
      min_ns = std::min(min_ns, v.min_ns);
      max_ns = std::max(max_ns, v.max_ns);
    }
    for (unsigned i = 0; i < count; ++i)
      part[i].add(v.part[i]);
    for (unsigned i = 0; i < hist.size(); ++i)
      hist[i] += v.hist[i];
  }
  void add_delta(const Group &a, const Group &b) {
    Group v;
    v.samples = a.samples - b.samples;
    v.total_ns = a.total_ns - b.total_ns;
    v.base_records = a.base_records - b.base_records;
    v.delta_records = a.delta_records - b.delta_records;
    v.base_bytes = a.base_bytes - b.base_bytes;
    v.delta_bytes = a.delta_bytes - b.delta_bytes;
    v.outputs = a.outputs - b.outputs;
    v.output_records = a.output_records - b.output_records;
    v.output_bytes = a.output_bytes - b.output_bytes;
    v.reuses = a.reuses - b.reuses;
    if (!b.samples) {
      v.min_ns = a.min_ns;
      v.max_ns = a.max_ns;
    }
    for (unsigned i = 0; i < count; ++i) {
      auto &x = v.part[i];
      auto &u = a.part[i];
      auto &w = b.part[i];
      x.wall_ns = u.wall_ns - w.wall_ns;
      x.sync_cpu_ns = u.sync_cpu_ns - w.sync_cpu_ns;
      x.await_wall_ns = u.await_wall_ns - w.await_wall_ns;
      x.await_calls = u.await_calls - w.await_calls;
      x.io = IO::difference(u.io, w.io);
    }
    for (unsigned i = 0; i < hist.size(); ++i)
      v.hist[i] = a.hist[i] - b.hist[i];
    add(v);
  }
};
struct Stats {
  uint64_t attempts = 0, selected = 0, aborted = 0, rng = 0x9e3779b97f4a7c15ULL;
  std::array<Group, 2> groups{};
};
inline int sample_log2() {
  static const int n = []() {
    auto *p = std::getenv("DMINDEX_REBUILD_PHASE_SAMPLE_LOG2");
    if (!p || !*p)
      return -1;
    int n = std::stoi(p);
    if (n < -1 || n > 20)
      throw std::runtime_error("rebuild phase sample log2");
    return n;
  }();
  return n;
}
inline uint64_t wall_now() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}
inline uint64_t cpu_now() {
  timespec t{};
  if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t))
    throw std::runtime_error("thread CPU clock");
  return uint64_t(t.tv_sec) * 1000000000 + t.tv_nsec;
}
struct Clock {
  struct Sample {
    Group data;
    Stage current = Stage::Claim;
    uint64_t begin = 0, last_wall = 0, cpu_start = 0, await_begin = 0;
    IO first_io, last_io;
    const tree_group::IoStats *io = nullptr;
    bool waiting = false;
  };
  Stats *stats = nullptr;
  std::unique_ptr<Sample> sample;
  bool active() const { return bool(sample); }
  void start(Stats *s, const tree_group::IoStats *io, uint64_t begin) {
    int n = sample_log2();
    if (!s || n < 0)
      return;
    ++s->attempts;
    auto random = s->rng;
    random ^= random << 13;
    random ^= random >> 7;
    random ^= random << 17;
    s->rng = random;
    if (random & ((uint64_t(1) << n) - 1))
      return;
    stats = s;
    ++s->selected;
    sample = std::make_unique<Sample>();
    auto &r = *sample;
    r.begin = r.last_wall = begin;
    r.io = io;
    r.first_io = r.last_io = IO::take(*io);
    r.cpu_start = cpu_now();
  }
  void flush(uint64_t now) {
    auto &r = *sample;
    if (r.waiting)
      throw std::runtime_error("phase changed across outstanding await");
    auto &p = r.data.part[unsigned(r.current)];
    auto cpu = cpu_now();
    p.sync_cpu_ns += cpu - r.cpu_start;
    p.wall_ns += now - r.last_wall;
    auto io = IO::take(*r.io);
    p.io.add(IO::difference(io, r.last_io));
    r.last_io = io;
    r.last_wall = now;
    r.cpu_start = cpu;
  }
  void stage(Stage next) {
    if (!sample)
      return;
    auto now = wall_now();
    flush(now);
    sample->current = next;
  }
  void before_wait() {
    if (!sample)
      return;
    auto &r = *sample;
    if (r.waiting)
      throw std::runtime_error("nested profile await");
    auto cpu = cpu_now();
    r.data.part[unsigned(r.current)].sync_cpu_ns += cpu - r.cpu_start;
    r.await_begin = wall_now();
    r.waiting = true;
  }
  void after_wait() {
    if (!sample)
      return;
    auto &r = *sample;
    if (!r.waiting)
      throw std::runtime_error("unpaired profile await");
    auto now = wall_now();
    auto &p = r.data.part[unsigned(r.current)];
    p.await_wall_ns += now - r.await_begin;
    ++p.await_calls;
    r.waiting = false;
    r.cpu_start = cpu_now();
  }
  void base(uint64_t records, uint64_t bytes, uint64_t delta_bytes) {
    if (sample) {
      sample->data.base_records = records;
      sample->data.base_bytes = bytes;
      sample->data.delta_bytes = delta_bytes;
    }
  }
  void delta() {
    if (sample)
      ++sample->data.delta_records;
  }
  void output(uint64_t records, uint64_t bytes) {
    if (sample) {
      ++sample->data.outputs;
      sample->data.output_records += records;
      sample->data.output_bytes += bytes;
    }
  }
  void reuse() {
    if (sample)
      ++sample->data.reuses;
  }
  void finish(uint64_t end, bool success, unsigned kind) {
    if (!sample)
      return;
    if (!success) {
      ++stats->aborted;
      sample.reset();
      return;
    }
    flush(end);
    auto &r = *sample;
    auto &g = r.data;
    g.samples = 1;
    g.total_ns = end - r.begin;
    g.min_ns = g.max_ns = g.total_ns;
    uint64_t sum = 0;
    IO io;
    for (auto &p : g.part) {
      sum += p.wall_ns;
      io.add(p.io);
    }
    auto expected = IO::difference(IO::take(*r.io), r.first_io);
    if (sum != g.total_ns || io.reads != expected.reads || io.read_bytes != expected.read_bytes ||
        io.writes != expected.writes || io.write_bytes != expected.write_bytes ||
        io.atomics != expected.atomics || io.stages != expected.stages)
      throw std::runtime_error("rebuild phase closure");
    uint64_t u = std::max<uint64_t>(1, g.total_ns / 1024);
    unsigned e = std::bit_width(u) - 1,
             sub = unsigned((u - (uint64_t(1) << e)) * 8 / (uint64_t(1) << e));
    ++g.hist[std::min<unsigned>(127, e * 8 + sub)];
    stats->groups[kind].add(g);
    sample.reset();
  }
};
} // namespace index_bench::tree_extent::rebuild_profile
