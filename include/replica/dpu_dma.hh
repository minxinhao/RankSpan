#pragma once
// Standalone data-path probe. Uses NVIDIA DOCA sample resource helpers unchanged.
// Timed path is native C++. No index/repository source is modified.
#include <algorithm>
#include <array>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <numeric>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
extern "C" {
#include <doca_buf.h>
#include <doca_buf_inventory.h>
#include <doca_pe.h>
#include <doca_log.h>
#include <doca_ctx.h>
#include "dma_common.h"
}
namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;
#ifndef DMINDEX_DMA_CAPACITY
#define DMINDEX_DMA_CAPACITY 4096
#endif
constexpr size_t CAP = DMINDEX_DMA_CAPACITY, LANES = 3;
void need(bool ok, const std::string &why) {
  if (!ok)
    throw std::runtime_error(why);
}
void ck(doca_error_t e, const char *what) {
  if (e != DOCA_SUCCESS)
    throw std::runtime_error(std::string(what) + ": " + doca_error_get_descr(e));
}
std::vector<uint8_t> bytes(const fs::path &p) {
  std::ifstream f(p, std::ios::binary);
  need(bool(f), "open " + p.string());
  return {std::istreambuf_iterator<char>(f), {}};
}
uint32_t u32(const uint8_t *p) {
  uint32_t x;
  std::memcpy(&x, p, 4);
  return x;
}
uint32_t record_crc(const uint8_t *p, size_t n) {
  uint32_t c = UINT32_MAX;
  for (size_t i = 0; i < n; ++i) {
    c ^= (i >= 4 && i < 8) ? 0 : p[i];
    for (unsigned j = 0; j < 8; ++j)
      c = (c >> 1) ^ ((c & 1) ? 0x82f63b78U : 0);
  }
  return ~c;
}
using RecordCrc = uint32_t (*)(const uint8_t *, size_t);
template <class SlotBytes>
void validate_records(const uint8_t *data, size_t size, RecordCrc crc, SlotBytes slot_bytes) {
  for (size_t offset = 0; offset < size;) {
    need(size - offset >= 8, "record header");
    const auto *row = data + offset;
    uint16_t key, value;
    std::memcpy(&key, row, 2);
    std::memcpy(&value, row + 2, 2);
    const size_t bytes = (8 + size_t(key) + value + 7) & ~size_t(7);
    const size_t slot = slot_bytes(bytes);
    need(bytes <= slot && slot <= size - offset, "record size");
    need(crc(row, bytes) == u32(row + 4), "record CRC");
    if (slot != bytes)
      need(std::all_of(row + bytes, row + slot, [](uint8_t byte) { return byte == 0; }),
           "record padding");
    offset += slot;
  }
}
inline void validate_records(const uint8_t *data, size_t size, RecordCrc crc = record_crc) {
  validate_records(data, size, crc, [](size_t bytes) { return bytes; });
}
struct Span {
  uint32_t off, len;
};
struct Case {
  uint32_t used;
  std::array<Span, LANES> pick;
};
struct Fixture {
  std::vector<uint8_t> data;
  std::vector<Case> cases;
  explicit Fixture(const fs::path &p) : data(bytes(p / "payload.bin")) {
    std::ifstream f(p / "plans.txt");
    need(bool(f), "plans open");
    Case c;
    while (f >> c.used) {
      for (auto &s : c.pick)
        f >> s.off >> s.len;
      need(bool(f), "plans parse");
      need(c.used <= CAP, "used bound");
      uint32_t end = 0;
      for (auto s : c.pick) {
        need(s.len && s.off >= end && s.off + s.len <= c.used, "plan bounds/order");
        end = s.off + s.len;
      }
      cases.push_back(c);
    }
    need(!cases.empty() && data.size() == cases.size() * CAP, "fixture size");
    for (size_t i = 0; i < cases.size(); ++i)
      validate_records(data.data() + i * CAP, cases[i].used);
  }
  size_t packed(const Case &c) const {
    size_t n = 0;
    for (auto s : c.pick)
      n += s.len;
    return n;
  }
  std::vector<uint8_t> expected(size_t i) const {
    std::vector<uint8_t> o;
    for (auto s : cases[i].pick)
      o.insert(o.end(), data.begin() + i * CAP + s.off, data.begin() + i * CAP + s.off + s.len);
    return o;
  }
};
volatile std::sig_atomic_t stop_requested = 0;
void stop_signal(int) { stop_requested = 1; }
void export_host(const std::string &pci, const fs::path &fixture, const fs::path &dir) {
  auto input = bytes(fixture / "payload.bin");
  need(!input.empty(), "empty payload");
  void *p = nullptr;
  need(posix_memalign(&p, 4096, input.size()) == 0, "host alloc");
  std::memcpy(p, input.data(), input.size());
  program_core_objects s{};
  ck(allocate_dma_host_resources(pci.c_str(), &s), "allocate host");
  try {
    ck(doca_mmap_set_permissions(s.src_mmap, DOCA_ACCESS_FLAG_PCI_READ_ONLY), "host permissions");
    ck(doca_mmap_set_memrange(s.src_mmap, p, input.size()), "host memrange");
    ck(doca_mmap_start(s.src_mmap), "host mmap start");
    const void *desc = nullptr;
    size_t n = 0;
    ck(doca_mmap_export_pci(s.src_mmap, s.dev, &desc, &n), "host export PCI");
    fs::create_directories(dir);
    std::ofstream out(dir / "export.bin", std::ios::binary);
    out.write(static_cast<const char *>(desc), n);
    out.close();
    std::ofstream(dir / "buffer.info") << reinterpret_cast<uintptr_t>(p) << '\n'
                                       << input.size() << '\n';
    std::ofstream(dir / "host.ready") << "READY\n";
    std::cout << "HOST_READY bytes=" << input.size() << std::endl;
    std::signal(SIGTERM, stop_signal);
    std::signal(SIGINT, stop_signal);
    auto end = Clock::now() + std::chrono::minutes(15);
    while (!stop_requested && !fs::exists(dir / "stop") && Clock::now() < end)
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
  } catch (...) {
    destroy_dma_host_resources(&s);
    std::free(p);
    throw;
  }
  ck(destroy_dma_host_resources(&s), "host cleanup");
  std::free(p);
  std::cout << "HOST_CLEANUP_PASS\n";
}
struct Pending {
  unsigned n = 0;
  doca_error_t error = DOCA_SUCCESS;
  bool measure = false;
  Clock::time_point completion;
  void finish() {
    if (measure)
      completion = Clock::now();
    --n;
  }
};
void done(doca_dma_task_memcpy *, doca_data user, doca_data) {
  static_cast<Pending *>(user.ptr)->finish();
}
void failed(doca_dma_task_memcpy *task, doca_data user, doca_data) {
  auto *p = static_cast<Pending *>(user.ptr);
  p->error = doca_task_get_status(doca_dma_task_memcpy_as_task(task));
  p->finish();
}
#ifndef DMINDEX_DMA_BUFFERS
#define DMINDEX_DMA_BUFFERS 16
#endif
#ifndef DMINDEX_DMA_TASKS
#define DMINDEX_DMA_TASKS 8
#endif
struct Dma {
  program_core_objects s{};
  doca_dma *dma = nullptr;
  doca_mmap *remote = nullptr;
  std::array<doca_buf *, LANES> src{}, dst{}, sg{};
  doca_buf *sgdst = nullptr;
  std::array<doca_dma_task_memcpy *, LANES> tasks{};
  doca_dma_task_memcpy *gather = nullptr;
  uint8_t *local = nullptr;
  uintptr_t base = 0;
  size_t size = 0;
  uint32_t max_list = 0;
  Pending pending;
  bool closed = false;
  explicit Dma(const std::string &pci, const fs::path &dir) {
    ck(open_doca_device_with_pci(pci.c_str(), dma_task_is_supported, &s.dev), "DPU device");
    ck(doca_dma_cap_task_memcpy_get_max_buf_list_len(doca_dev_as_devinfo(s.dev), &max_list),
       "list capability");
    need(max_list >= LANES, "DMA scatter list unsupported");
    ck(create_core_objects(&s, DMINDEX_DMA_BUFFERS), "core resources");
    ck(doca_dma_create(s.dev, &dma), "DMA create");
    s.ctx = doca_dma_as_ctx(dma);
    ck(doca_dma_task_memcpy_set_conf(dma, done, failed, DMINDEX_DMA_TASKS), "DMA task pool");
    ck(doca_pe_connect_ctx(s.pe, s.ctx), "PE connect");
    ck(doca_ctx_start(s.ctx), "DMA start");
    auto d = bytes(dir / "export.bin");
    ck(doca_mmap_create_from_export(nullptr, d.data(), d.size(), s.dev, &remote),
       "import host mapping");
    std::ifstream info(dir / "buffer.info");
    info >> base >> size;
    need(bool(info) && base && size, "buffer metadata");
    void *p = nullptr;
    need(posix_memalign(&p, 4096, 2 * CAP + 64) == 0, "DPU output alloc");
    local = static_cast<uint8_t *>(p);
    std::memset(local, 0xa5, 2 * CAP + 64);
    ck(doca_mmap_set_memrange(s.dst_mmap, local, 2 * CAP + 64), "DPU memrange");
    ck(doca_mmap_start(s.dst_mmap), "DPU mmap start");
    doca_data u{};
    u.ptr = &pending;
    for (size_t i = 0; i < LANES; ++i) {
      ck(doca_buf_inventory_buf_get_by_addr(s.buf_inv, remote, reinterpret_cast<void *>(base), size,
                                            &src[i]),
         "source buffer");
      ck(doca_buf_inventory_buf_get_by_addr(s.buf_inv, s.dst_mmap, local, 2 * CAP, &dst[i]),
         "destination buffer");
      ck(doca_buf_set_data(src[i], reinterpret_cast<void *>(base), 8), "source init");
      ck(doca_buf_set_data(dst[i], local, 0), "dest init");
      ck(doca_dma_task_memcpy_alloc_init(dma, src[i], dst[i], u, &tasks[i]), "task alloc");
      ck(doca_buf_inventory_buf_get_by_addr(s.buf_inv, remote, reinterpret_cast<void *>(base), size,
                                            &sg[i]),
         "gather source");
      ck(doca_buf_set_data(sg[i], reinterpret_cast<void *>(base), 8), "gather init");
    }
    for (size_t i = 1; i < LANES; ++i)
      ck(doca_buf_chain_list(sg[0], sg[i]), "source chain");
    ck(doca_buf_inventory_buf_get_by_addr(s.buf_inv, s.dst_mmap, local, 2 * CAP, &sgdst),
       "gather destination");
    ck(doca_buf_set_data(sgdst, local + CAP, 0), "gather dest init");
    ck(doca_dma_task_memcpy_alloc_init(dma, sg[0], sgdst, u, &gather), "gather task alloc");
  }
  bool close() {
    if (closed)
      return true;
    closed = true;
    bool ok = true;
    auto check = [&](doca_error_t e) {
      if (e != DOCA_SUCCESS) {
        std::cerr << "CLEANUP_FAIL " << doca_error_get_descr(e) << '\n';
        ok = false;
      }
    };
    // DOCA keeps the context in STOPPING while application-owned tasks exist.
    if (pending.n) {
      std::cerr << "CLEANUP_FAIL pending DMA tasks\n";
      return false;
    }
    for (auto &t : tasks)
      if (t) {
        doca_task_free(doca_dma_task_memcpy_as_task(t));
        t = nullptr;
      }
    if (gather) {
      doca_task_free(doca_dma_task_memcpy_as_task(gather));
      gather = nullptr;
    }
    if (s.ctx) {
      auto e = doca_ctx_stop(s.ctx);
      if (e != DOCA_SUCCESS && e != DOCA_ERROR_IN_PROGRESS)
        check(e);
      auto until = Clock::now() + std::chrono::seconds(2);
      doca_ctx_states state = DOCA_CTX_STATE_STOPPING;
      do {
        check(doca_ctx_get_state(s.ctx, &state));
        if (state == DOCA_CTX_STATE_IDLE)
          break;
        doca_pe_progress(s.pe);
      } while (Clock::now() < until);
      if (state != DOCA_CTX_STATE_IDLE) {
        std::cerr << "CLEANUP_FAIL context stop deadline\n";
        return false;
      }
    }
    for (auto b : src)
      if (b)
        check(doca_buf_dec_refcount(b, nullptr));
    for (auto b : dst)
      if (b)
        check(doca_buf_dec_refcount(b, nullptr));
    if (sg[0])
      check(doca_buf_dec_refcount(sg[0], nullptr));
    if (sgdst)
      check(doca_buf_dec_refcount(sgdst, nullptr));
    if (remote)
      check(doca_mmap_destroy(remote));
    if (dma)
      check(doca_dma_destroy(dma));
    s.ctx = nullptr;
    if (s.dev)
      check(destroy_core_objects(&s));
    std::free(local);
    return ok;
  }
  ~Dma() {
    if (!closed && !close())
      std::cerr << "CLEANUP_FAIL unresolved resources\n";
  }
  void wait() {
    auto until = Clock::now() + std::chrono::seconds(5);
    while (pending.n) {
      doca_pe_progress(s.pe);
      need(Clock::now() < until, "DMA completion timeout");
    }
    ck(pending.error, "DMA completion");
  }
  void submit(doca_dma_task_memcpy *t) {
    ++pending.n;
    auto e = doca_task_submit(doca_dma_task_memcpy_as_task(t));
    if (e != DOCA_SUCCESS) {
      --pending.n;
      ck(e, "DMA submit");
    }
  }
  void prepare(size_t lane, size_t address, size_t n, size_t target) {
    need(address + n <= size && target + n <= 2 * CAP, "DMA address bound");
    ck(doca_buf_set_data(src[lane], reinterpret_cast<void *>(base + address), n), "source range");
    ck(doca_buf_set_data(dst[lane], local + target, 0), "destination range");
  }
  struct Cost {
    size_t bytes = 0, submissions = 0, source_spans = 0;
  };
  Cost run(unsigned mode, const Case &c, size_t index) {
    pending.error = DOCA_SUCCESS;
    need(!pending.n, "pending tasks before query");
    Cost cost;
    const size_t at = index * CAP;
    if (mode == 0) {
      prepare(0, at, c.used, 0);
      submit(tasks[0]);
      wait();
      cost = {c.used, 1, 1};
    } else if (mode == 1) {
      size_t split = 1;
      uint32_t gap = 0;
      for (size_t i = 1; i < LANES; ++i) {
        auto g = c.pick[i].off - c.pick[i - 1].off - c.pick[i - 1].len;
        if (g > gap) {
          gap = g;
          split = i;
        }
      }
      std::array<Span, 2> ranges{
          {{c.pick[0].off, c.pick[split - 1].off + c.pick[split - 1].len - c.pick[0].off},
           {c.pick[split].off, c.pick.back().off + c.pick.back().len - c.pick[split].off}}};
      size_t count = gap ? 2 : 1;
      if (!gap)
        ranges[0] = {c.pick[0].off, c.pick.back().off + c.pick.back().len - c.pick[0].off};
      for (size_t i = 0; i < count; ++i) {
        prepare(i, at + ranges[i].off, ranges[i].len, ranges[i].off);
        submit(tasks[i]);
        cost.bytes += ranges[i].len;
      }
      wait();
      cost.submissions = cost.source_spans = count;
    } else if (mode == 2) {
      size_t to = CAP;
      for (size_t i = 0; i < LANES; ++i) {
        auto p = c.pick[i];
        prepare(i, at + p.off, p.len, to);
        submit(tasks[i]);
        to += p.len;
        cost.bytes += p.len;
      }
      wait();
      cost.submissions = cost.source_spans = LANES;
    } else {
      size_t total = 0;
      for (size_t i = 0; i < LANES; ++i) {
        auto p = c.pick[i];
        ck(doca_buf_set_data(sg[i], reinterpret_cast<void *>(base + at + p.off), p.len),
           "gather update");
        total += p.len;
      }
      ck(doca_buf_set_data(sgdst, local + CAP, 0), "gather dest reset");
      submit(gather);
      wait();
      cost = {total, 1, LANES};
    }
    if (mode < 2) {
      size_t to = CAP;
      for (auto p : c.pick) {
        std::memcpy(local + to, local + p.off, p.len);
        to += p.len;
      }
    }
    return cost;
  }
};
void collect(const std::string &pci, const fs::path &fixture, const fs::path &runtime,
             size_t iterations) {
  Fixture f(fixture);
  auto begin = Clock::now();
  Dma d(pci, runtime);
  need(d.size == f.data.size(), "exported size mismatch");
  auto setup = std::chrono::duration<double, std::milli>(Clock::now() - begin).count();
  const std::array<const char *, 4> names = {"whole_used", "two_spans", "three_requests",
                                             "gather_list"};
  size_t checks = 0;
  // Complete correctness replay outside timing. Timed loops never read fixture payload.
  for (unsigned mode = 0; mode < 4; ++mode)
    for (size_t i = 0; i < f.cases.size(); ++i) {
      std::memset(d.local, 0xa5, 2 * CAP + 64);
      d.run(mode, f.cases[i], i);
      auto e = f.expected(i);
      need(std::equal(e.begin(), e.end(), d.local + CAP),
           "gather output differs from host fixture");
      need(std::all_of(d.local + 2 * CAP, d.local + 2 * CAP + 64,
                       [](uint8_t x) { return x == 0xa5; }),
           "output guard changed");
      ++checks;
    }
  std::cout << "{\"type\":\"setup\",\"status\":\"PASS\",\"cases\":" << f.cases.size()
            << ",\"correctness_checks\":" << checks << ",\"setup_ms\":" << setup
            << ",\"max_source_list\":" << d.max_list
            << ",\"scope\":\"one Arm worker, one collection in flight; fixed known three-record "
               "plans; no CN network or DS query\"}"
            << std::endl;
  for (unsigned mode = 0; mode < 4; ++mode) {
    for (size_t i = 0; i < 256; ++i)
      d.run(mode, f.cases[i % f.cases.size()], i % f.cases.size());
    std::vector<uint64_t> ns;
    ns.reserve(iterations);
    uint64_t read = 0, tasks = 0, spans = 0, output = 0;
    auto window = Clock::now();
    for (size_t i = 0; i < iterations; ++i) {
      auto j = i % f.cases.size();
      auto t = Clock::now();
      auto c = d.run(mode, f.cases[j], j);
      auto stop = Clock::now();
      ns.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(stop - t).count());
      read += c.bytes;
      tasks += c.submissions;
      spans += c.source_spans;
      output += f.packed(f.cases[j]);
    }
    double seconds = std::chrono::duration<double>(Clock::now() - window).count();
    double mean = std::accumulate(ns.begin(), ns.end(), 0.0) / iterations;
    std::sort(ns.begin(), ns.end());
    auto e = f.expected((iterations - 1) % f.cases.size());
    need(std::equal(e.begin(), e.end(), d.local + CAP), "timed final output mismatch");
    std::cout << "{\"type\":\"window\",\"status\":\"PASS\",\"mode\":\"" << names[mode]
              << "\",\"queries\":" << iterations << ",\"seconds\":" << seconds
              << ",\"kcollections_s\":" << iterations / seconds / 1000
              << ",\"mean_us\":" << mean / 1000 << ",\"p50_us\":" << ns[ns.size() / 2] / 1000.0
              << ",\"p99_us\":" << ns[ns.size() * 99 / 100] / 1000.0
              << ",\"read_B_query\":" << double(read) / iterations
              << ",\"output_B_query\":" << double(output) / iterations
              << ",\"DOCA_tasks_query\":" << double(tasks) / iterations
              << ",\"source_spans_query\":" << double(spans) / iterations << "}" << std::endl;
    for (size_t j = 0; j < f.cases.size(); ++j) {
      std::memset(d.local, 0xa5, 2 * CAP + 64);
      d.run(mode, f.cases[j], j);
      auto check = f.expected(j);
      need(std::equal(check.begin(), check.end(), d.local + CAP), "post-window replay mismatch");
      need(std::all_of(d.local + 2 * CAP, d.local + 2 * CAP + 64,
                       [](uint8_t x) { return x == 0xa5; }),
           "post-window guard changed");
    }
  }
  std::cout << "{\"type\":\"post_replay\",\"status\":\"PASS\",\"checks\":" << 4 * f.cases.size()
            << "}" << std::endl;
  need(d.close(), "DMA cleanup failed");
}
