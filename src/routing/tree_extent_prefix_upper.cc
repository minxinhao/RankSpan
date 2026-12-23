#include "extent/snapshot_export.h"
#include "routing/range_entry_client.h"
static_assert(index_bench::range_entry::WireKind == 2);
#include "routing/tree_extent_prefix_upper.h"
#include <algorithm>
#include "routing/sibling_range.h"
#include "extent/live_meta_audit.h"
#include <cstring>
#include <iostream>
#include <chrono>
namespace index_bench::tree_extent {
task<> PrefixUpper::validate_root(Io &io) {
  if (range_node::enabled()) {
    require(bool(topology8_), "range root facade");
    uint64_t words[2]{};
    co_await io.read(art8::remote(topology8_->root()), words, 16, Purpose::Upper);
    require(words[0] == 1, "range root not ready/unlocked");
    art8::ChildSlot token{words[1]};
    require(!token.empty() && !token.frozen(), "range root child");
    if (!token.is_leaf())
      (void)index_bench::range_entry::token_capacity(token);
    else
      require(token.read_bytes() <= cfg8_.extent_bytes, "range root leaf geometry");
    co_return;
  }
  if (topology8_) {
    auto h = art8::InternalHeader::from_word(co_await art8::header_word(io, topology8_->root()));
    h.validate(art8::NodeType::Internal4);
    require(h.valid() && !h.locked(), "ART8 root");
  } else
    co_await art_.validate_root(io);
}

void PrefixUpper::clear() {
  clear_navigation_quiescent();
  art_.clear();
  for (size_t i = 0; i < slots_count_; ++i)
    slots_[i].store(nullptr);
  for (auto &d : depths_)
    d.store(false);
  direct_bytes_ = 0;
}
std::shared_ptr<const PrefixUpper::Direct> PrefixUpper::hint(const std::string &q) {
  ++calls_;
  auto finish = [](std::shared_ptr<const Direct> h) { return h; };
  std::array<uint64_t, MaxDepth> hashes;
  hashes[0] = 14695981039346656037ULL;
  auto n = std::min(q.size(), MaxDepth - 1);
  for (size_t i = 0; i < n; ++i)
    hashes[i + 1] = (hashes[i] ^ uint8_t(q[i])) * 1099511628211ULL;
  for (size_t len = n + 1; len-- > 0;) {
    if (!depths_[len].load(std::memory_order_relaxed))
      continue;
    ++probes_;
    auto base = cdrc::utils::hash64_2(hashes[len]) % slots_count_;
    for (uint64_t step = 0; step < (open_addressing_ ? slots_count_ : 1); ++step) {
      ++slot_probes_;
      auto h = slots_[(base + step) % slots_count_].load();
      if (!h)
        break;
      if (h->hash == hashes[len] && h->proof.size() == len && q.compare(0, len, h->proof) == 0)
        return finish(h);
    }
  }
  return finish({});
}
void PrefixUpper::admit_hint(std::shared_ptr<const Direct> h) {
  if (!slots_count_ || h->proof.size() >= MaxDepth)
    return;
  const auto base = cdrc::utils::hash64_2(h->hash) % slots_count_;
  for (uint64_t step = 0; step < (open_addressing_ ? slots_count_ : 1); ++step) {
    auto slot = (base + step) % slots_count_;
    std::lock_guard guard(admission_mutex_[slot % 64]);
    auto old = slots_[slot].load();
    if (open_addressing_ && old && old->proof != h->proof) {
      ++collision_steps_;
      continue;
    }
    if (old && old->proof == h->proof && old->terminal == h->terminal &&
        old->address == h->address && (!h->terminal || old->leaf.ref == h->leaf.ref))
      return;
    auto prev = old ? old->charge() : 0, now = h->charge();
    if (now > prev) {
      auto delta = now - prev, used = direct_bytes_.load();
      for (;;) {
        if (delta > direct_budget_ || used > direct_budget_ - delta) {
          ++rejects_;
          return;
        }
        if (direct_bytes_.compare_exchange_weak(used, used + delta))
          break;
      }
    }
    depths_[h->proof.size()].store(true, std::memory_order_relaxed);
    slots_[slot].store(h);
    if (prev > now)
      direct_bytes_.fetch_sub(prev - now);
    ++admissions_;
    return;
  }
  ++rejects_;
}
void PrefixUpper::print_direct_stats(const char *phase, const char *point) const {
  if (array8_) {
    array8_->print(std::cout, phase, point);
    return;
  }
  if (topology8_) {
    std::cout << "art8_navigation_cache phase=" << phase << " point=" << point
              << " content_bytes=" << nav8_->content_bytes()
              << " physical_bytes=" << nav8_->physical_bytes()
              << " accounted_bytes=" << nav8_->accounted_bytes()
              << " assigned_budget=" << nav8_->assigned_budget()
              << " accounted_policy=" << nav8_->accounted_policy()
              << " verified_hint_relations=" << nav8_->verified()
              << " rejected_hint_relations=" << nav8_->rejected()
              << " ownership_proof=normal_payload_leaf_and_optional_internal_writes_keep_witness "
                 "full_path_validation=fallback_only\n";
    return;
  }
  uint64_t entries = 0, terminal = 0, objects = 0, requested = 0;
  auto heap = [](const std::string &s) {
    auto p = reinterpret_cast<uintptr_t>(s.data()), b = reinterpret_cast<uintptr_t>(&s);
    return p >= b && p < b + sizeof(s) ? size_t(0) : s.capacity() + 1;
  };
  for (size_t i = 0; i < slots_count_; ++i) {
    auto h = slots_[i].load();
    if (h) {
      ++entries;
      terminal += h->terminal;
      requested += sizeof(Direct) + heap(h->proof) + heap(h->leaf.domain.prefix);
      objects += sizeof(Direct) + h->proof.capacity() + h->leaf.domain.prefix.capacity() +
                 2 * sizeof(void *);
    }
  }
  std::cout << "prefix_direct_cache phase=" << phase << " point=" << point
            << " content_budget=" << direct_budget_ << " content_bytes=" << direct_bytes_
            << " open_addressing=" << open_addressing_ << " slot_probes=" << slot_probes_
            << " collision_steps=" << collision_steps_ << " slots=" << slots_count_
            << " table_bytes=" << slots_count_ * sizeof(slots_[0])
            << " known_payload_requested=" << requested
            << " shared_control_estimate=" << entries * 2 * sizeof(void *)
            << " static_object_bytes=" << sizeof(*this) << " objects_upper_estimate=" << objects
            << " entries=" << entries << " terminal_entries=" << terminal << " calls=" << calls_
            << " probes=" << probes_ << " leaf_hits=" << leaf_hits_ << " node_hits=" << node_hits_
            << " fallbacks=" << fallbacks_ << " admissions=" << admissions_
            << " budget_rejects=" << rejects_ << " lookup_samples=" << lookup_samples_
            << " lookup_ns=" << lookup_ns_
            << " lookup_timer=source_local_perf_wall_v1 lookup_sample_stride=0 "
               "scope=joined_read_only node_content_cache_in_read="
            << !bool(slots_count_) << "\n";
}
task<> PrefixUpper::prewarm_direct(Io &io) {
  require(!array8_,
          "prefix-slot-array fills only validated query reads; full prewarm is unsupported");
  if (topology8_) {
    co_await prewarm_direct8(io);
    co_return;
  }
  require(open_addressing_ && direct_active(),
          "full Direct prewarm requires open-addressing read phase");
  auto rb = co_await art_.read(io, art_.root_, true, sizeof(ArtUpper::Root));
  ArtUpper::Root root;
  std::memcpy(&root, rb->data(), sizeof(root));
  struct Work {
    SizedAddress edge;
    std::string path;
  };
  std::vector<Work> pending = {{{addr_from_raw(root.tree), uint16_t(root.reserved[1])}, ""}};
  uint64_t visited = 0, required = 64, peak = 1;
  while (!pending.empty()) {
    size_t n = std::min<size_t>(256, pending.size());
    std::vector<Work> work;
    for (size_t i = 0; i < n; ++i) {
      work.push_back(std::move(pending.back()));
      pending.pop_back();
    }
    std::vector<Bytes> data(n);
    std::vector<ReadRequest> requests;
    for (size_t i = 0; i < n; ++i) {
      data[i].resize(work[i].edge.bytes);
      requests.push_back({work[i].edge.addr, data[i].data(), work[i].edge.bytes, Purpose::Upper});
    }
    co_await io.read_batch(std::move(requests));
    for (size_t i = 0; i < n; ++i) {
      auto node = ArtUpper::decode(data[i]);
      require(!node.h.redirect && !(node.h.version & 1), "prewarm needs stable live tree");
      auto h = std::make_shared<Direct>();
      h->address = work[i].edge.addr;
      h->bytes = node.h.bytes;
      if (node.h.capacity) {
        h->depth = work[i].path.size();
        h->proof = work[i].path + node.prefix;
        for (auto &e : node.children) {
          auto path = h->proof;
          path.push_back(char(e.first));
          pending.push_back({{e.second, e.bytes}, std::move(path)});
        }
      } else {
        h->terminal = true;
        h->leaf = owner(node);
        h->proof = ArtUpper::route(node.key);
        if (!h->leaf.domain.exact)
          h->proof.pop_back();
      }
      h->hash = 14695981039346656037ULL;
      for (uint8_t c : h->proof)
        h->hash = (h->hash ^ c) * 1099511628211ULL;
      required += h->charge();
      ++visited;
      io.perf.Measure(dmindex::perf::Metric::CacheFill, [&] { admit_hint(h); });
    }
    peak = std::max<uint64_t>(peak, pending.size());
  }
  uint64_t entries = 0;
  for (size_t i = 0; i < slots_count_; ++i)
    entries += bool(slots_[i].load());
  std::cout << "prefix_direct_prewarm visited=" << visited << " resident_entries=" << entries
            << " content_required=" << required << " content_resident=" << direct_bytes_ + 64
            << " pending_peak_entries=" << peak
            << " temporary_work_bytes_per_entry=" << sizeof(Work)
            << " scope=all_live_hints_not_node_payloads timed=0\n";
  require(entries == visited && direct_bytes_ + 64 == required,
          "Direct prewarm did not retain every live hint within budget");
}
task<> PrefixUpper::prewarm_base_meta(Io &io, const IndexLayoutConfig &cfg, SharedCache &cache) {
  if (topology8_) {
    co_await prewarm_meta8(io, cfg, cache);
    co_return;
  }
  require(art_.frozen_.load(), "full meta prewarm requires frozen tree");
  auto before = cache.counters();
  auto begin = std::chrono::steady_clock::now();
  auto io_before = io.stats;
  auto rb = co_await art_.read(io, art_.root_, true, sizeof(ArtUpper::Root));
  ArtUpper::Root root;
  std::memcpy(&root, rb->data(), sizeof(root));
  std::vector<SizedAddress> pending = {{addr_from_raw(root.tree), uint16_t(root.reserved[1])}};
  uint64_t leaves = 0, needed = 0;
  while (!pending.empty()) {
    size_t n = std::min<size_t>(256, pending.size());
    std::vector<SizedAddress> work;
    for (size_t i = 0; i < n; ++i) {
      work.push_back(pending.back());
      pending.pop_back();
    }
    std::vector<Bytes> wire(n);
    std::vector<ReadRequest> reads;
    for (size_t i = 0; i < n; ++i) {
      wire[i].resize(work[i].bytes);
      reads.push_back({work[i].addr, wire[i].data(), work[i].bytes, Purpose::Upper});
    }
    co_await io.read_batch(std::move(reads));
    std::vector<ExtentRef> refs;
    for (auto &b : wire) {
      auto node = ArtUpper::decode(b);
      require(!node.h.redirect && !(node.h.version & 1), "meta prewarm live tree");
      if (node.h.capacity) {
        for (auto &e : node.children)
          pending.push_back({e.second, e.bytes});
      } else
        refs.push_back(node.h.ref);
    }
    std::vector<Bytes> meta(refs.size());
    reads.clear();
    for (size_t i = 0; i < refs.size(); ++i) {
      meta[i].resize(refs[i].index_bytes());
      reads.push_back(
          {refs[i].extent_addr, meta[i].data(), uint32_t(meta[i].size()), Purpose::Directory});
    }
    if (!reads.empty())
      co_await io.read_batch(std::move(reads));
    for (size_t i = 0; i < refs.size(); ++i) {
      auto h = decode_extent_header(meta[i], cfg);
      require(Control::state(h.reserve_control) == ExtentState::Open &&
                  Control::generation(h.reserve_control) == refs[i].generation,
              "meta prewarm header validation");
      auto idx = decode_extent_index(meta[i], refs[i].extent_addr, cfg);
      require(idx.ref == refs[i], "meta prewarm reference");
      auto result = cache.fill_directory(std::move(idx), DirectoryUse::Get);
      require(result.entry_guard && result.value->version == refs[i].generation,
              "full meta admission rejected");
      ++leaves;
      needed += 16 + refs[i].index_bytes();
    }
  }
  auto after = cache.counters();
  require(after.hash_nodes == leaves && after.directory_live_bytes == needed &&
              after.directory_evictions == before.directory_evictions,
          "full meta residency/capacity check");
  uint64_t bytes = 0, reads = 0;
  for (size_t i = 0; i < size_t(Purpose::Count); ++i) {
    bytes += io.stats.by[i].read_bytes - io_before.by[i].read_bytes;
    reads += io.stats.by[i].reads - io_before.by[i].reads;
  }
  std::cout << "base_meta_full_prewarm leaves=" << leaves
            << " resident_entries=" << after.hash_nodes << " content_bytes=" << needed
            << " read_bytes=" << bytes << " READ=" << reads << " wall_seconds="
            << std::chrono::duration<double>(std::chrono::steady_clock::now() - begin).count()
            << " timed=0 all_targets_retained=1 capacity_evictions=0\n";
}
PrefixUpper::Owner PrefixUpper::owner(const Node &n) {
  return {{n.key, bool(n.h.reserved & Exact)}, n.h.ref};
}
task<PrefixUpper::SizedAddress> PrefixUpper::build(Io &io, SourceArena &arena,
                                                   const std::vector<Owner> &v, size_t lo,
                                                   size_t hi, size_t depth) {
  require(lo < hi, "empty prefix subtree");
  if (hi - lo == 1) {
    Node n;
    n.key = v[lo].domain.prefix;
    n.h.ref = v[lo].ref;
    n.h.reserved = v[lo].domain.exact ? Exact : 0;
    co_return co_await art_.create(io, arena, std::move(n));
  }
  auto first = ArtUpper::route(v[lo].domain.prefix),
       last = ArtUpper::route(v[hi - 1].domain.prefix);
  size_t split = depth;
  while (split < first.size() && split < last.size() && first[split] == last[split])
    ++split;
  require(split < first.size() && split < last.size(), "prefix subtree duplicate ownership");
  Node n;
  n.prefix = first.substr(depth, split - depth);
  for (size_t begin = lo; begin < hi;) {
    auto q = ArtUpper::route(v[begin].domain.prefix);
    const auto label = uint8_t(q[split]);
    size_t end = begin + 1;
    while (end < hi) {
      auto r = ArtUpper::route(v[end].domain.prefix);
      if (uint8_t(r[split]) != label)
        break;
      ++end;
    }
    auto child = co_await build(io, arena, v, begin, end, split + 1);
    n.children.emplace_back(label, child);
    begin = end;
  }
  n.h.capacity = ArtUpper::capacity(n.children.size());
  co_return co_await art_.create(io, arena, std::move(n));
}
task<> PrefixUpper::initialize(Io &io, SourceArena &arena, ExtentRef seed) {
  if (topology8_) {
    co_await topology8_->initialize(io, arena, slot8(seed));
    co_return;
  }
  co_await art_.initialize(io, arena, seed);
  std::vector<Owner> v = {{{"", false}, seed}};
  auto tree = co_await build(io, arena, v, 0, 1, 0);
  auto r = co_await art_.lock(io);
  r.tree = addr_raw(tree.addr);
  r.reserved[1] = tree.bytes;
  co_await art_.unlock(io, r);
}
task<std::optional<PrefixUpper::Owner>>
PrefixUpper::seek(Io &io, r_addr a, uint16_t bytes, const std::string &q, std::string_view raw,
                  size_t depth, bool next, bool minimum, bool strict,
                  std::vector<std::pair<r_addr, uint64_t>> &path) {
  if (a == r_addr::Null())
    co_return std::nullopt;
  auto p = co_await art_.node(io, a, !direct_active(), bytes);
  const auto &n = *p;
  if (!art_.frozen_.load())
    path.emplace_back(a, n.h.version);
  if (n.h.redirect)
    co_return co_await seek(io, addr_from_raw(n.h.redirect), uint16_t(n.h.reserved), q, raw, depth,
                            next, minimum, strict, path);
  if (!n.h.capacity) {
    auto o = owner(n);
    if (o.ref.extent_addr == r_addr::Null())
      co_return std::nullopt;
    if (direct_active()) {
      auto h = std::make_shared<Direct>();
      h->proof = ArtUpper::route(o.domain.prefix);
      if (!o.domain.exact)
        h->proof.pop_back();
      h->leaf = o;
      h->address = a;
      h->terminal = true;
      h->hash = 14695981039346656037ULL;
      for (uint8_t x : h->proof)
        h->hash = (h->hash ^ x) * 1099511628211ULL;
      io.perf.Measure(dmindex::perf::Metric::CacheFill, [&] { admit_hint(h); });
    }
    if (!next) {
      if (o.domain.contains(raw))
        co_return o;
      co_return std::nullopt;
    }
    if (minimum || o.domain.prefix > raw || (!strict && o.domain.contains(raw)))
      co_return o;
    co_return std::nullopt;
  }
  if (!minimum)
    for (size_t i = 0; i < n.prefix.size(); ++i) {
      if (depth + i >= q.size()) {
        if (!next)
          co_return std::nullopt;
        minimum = true;
        break;
      }
      auto x = uint8_t(n.prefix[i]), y = uint8_t(q[depth + i]);
      if (x == y)
        continue;
      if (!next || x < y)
        co_return std::nullopt;
      minimum = true;
      break;
    }
  if (direct_active() && !minimum) {
    auto h = std::make_shared<Direct>();
    h->proof = q.substr(0, depth + n.prefix.size());
    h->address = a;
    h->depth = depth;
    h->bytes = n.h.bytes;
    h->hash = 14695981039346656037ULL;
    for (uint8_t x : h->proof)
      h->hash = (h->hash ^ x) * 1099511628211ULL;
    io.perf.Measure(dmindex::perf::Metric::CacheFill, [&] { admit_hint(h); });
  }
  depth += n.prefix.size();
  for (auto edge : n.children) {
    bool mn = minimum;
    if (!mn) {
      if (depth >= q.size()) {
        if (!next)
          co_return std::nullopt;
        mn = true;
      } else {
        const auto target = uint8_t(q[depth]);
        if (edge.first < target)
          continue;
        if (edge.first > target) {
          if (!next)
            co_return std::nullopt;
          mn = true;
        }
      }
    }
    auto hit =
        co_await seek(io, edge.second, edge.bytes, q, raw, depth + 1, next, mn, strict, path);
    if (hit)
      co_return hit;
    if (!next)
      co_return std::nullopt;
  }
  co_return std::nullopt;
}
task<std::optional<PrefixUpper::Owner>> PrefixUpper::query(Io &io, std::string_view raw, bool next,
                                                           bool strict, bool deferred, bool bypass,
                                                           art8::ScanCursor *cursor) {
  if (topology8_) {
    auto r = co_await topology8_->locate(io, raw, next, deferred, bypass, cursor);
    if (!r)
      co_return std::nullopt;
    auto o = co_await owner8(io, std::move(*r));
    if (strict) {
      auto after = o.domain.after();
      if (!after)
        co_return std::nullopt;
      r = co_await topology8_->locate(io, *after, true, deferred, bypass);
      if (!r)
        co_return std::nullopt;
      o = co_await owner8(io, std::move(*r));
    }
    co_return o;
  }
  ++io.stats.upper_lookup_attempts;
  const bool cache = art_.budget_ > 0;
  if (cache)
    ++io.stats.upper_probe_calls;
  const auto reads_before = io.stats.by[size_t(Purpose::Upper)].reads;
  auto finish = [&](std::optional<Owner> out, int kind = 0) {
    if (!cache)
      ++io.stats.upper_bypasses;
    else if (kind == 2 ||
             (!direct_active() && reads_before == io.stats.by[size_t(Purpose::Upper)].reads))
      ++io.stats.upper_terminal_hits;
    else if (kind == 1)
      ++io.stats.upper_internal_hits;
    else
      ++io.stats.upper_misses;
    return out;
  };
  auto q = ArtUpper::route(raw);
  if (direct_active()) {
    auto h = io.perf.Measure(dmindex::perf::Metric::CacheLookup, [&] { return hint(q); });
    if (h) {
      if (h->terminal) {
        if (!strict && h->leaf.domain.contains(raw)) {
          ++leaf_hits_;
          co_return finish(h->leaf, 2);
        }
      } else {
        ++node_hits_;
        std::vector<std::pair<r_addr, uint64_t>> path;
        auto found =
            co_await seek(io, h->address, h->bytes, q, raw, h->depth, next, false, strict, path);
        if (found)
          co_return finish(found, 1);
      }
      ++fallbacks_;
    }
  }
  for (size_t tries = 0; tries < 10000000; ++tries) {
    auto b = co_await art_.read(io, art_.root_, true, sizeof(ArtUpper::Root));
    ArtUpper::Root r;
    std::memcpy(&r, b->data(), sizeof(r));
    std::vector<std::pair<r_addr, uint64_t>> path = {{art_.root_, r.version}};
    auto hit = co_await seek(io, addr_from_raw(r.tree), uint16_t(r.reserved[1]), q, raw, 0, next,
                             false, strict, path);
    if (!art_.frozen_.load()) {
      std::vector<uint64_t> versions(path.size());
      std::vector<ReadRequest> checks;
      for (size_t i = 0; i < path.size(); ++i)
        checks.push_back({path[i].first, &versions[i], 8, Purpose::Upper});
      co_await io.read_batch(std::move(checks));
      bool ok = true;
      for (size_t i = 0; i < path.size(); ++i)
        ok &= versions[i] == path[i].second;
      if (!ok) {
        co_await io.pause();
        continue;
      }
    }
    co_return finish(hit);
  }
  throw std::runtime_error("prefix upper stability retry bound");
}
task<std::optional<PrefixUpper::Owner>> PrefixUpper::locate(Io &io, std::string_view q,
                                                            bool deferred, bool bypass) {
  co_return co_await query(io, q, false, false, deferred, bypass);
}
task<std::optional<PrefixUpper::Owner>> PrefixUpper::successor(Io &io, std::string_view q,
                                                               bool strict, bool deferred,
                                                               bool bypass,
                                                               art8::ScanCursor *cursor) {
  co_return co_await query(io, q, true, strict, deferred, bypass, cursor);
}
task<bool> PrefixUpper::replace(Io &io, SourceArena &arena, const Owner &old,
                                std::vector<Owner> v) {
  if (topology8_) {
    std::vector<art8::BuildLeaf> leaves;
    for (auto &o : v) {
      require(old.domain.contains(o.domain.prefix) && (!old.domain.exact || o.domain.exact),
              "ART8 replacement widened owner");
      auto p = art8::encode_key(o.domain.prefix);
      if (!o.domain.exact)
        p.pop_back();
      leaves.push_back({std::move(p), slot8(o.ref)});
    }
    co_return co_await topology8_->replace_leaf(io, arena, old.domain.prefix, slot8(old.ref),
                                                std::move(leaves));
  }
  require(!art_.frozen_.load(), "prefix replace after read phase");
  require(!v.empty(), "empty prefix replacement");
  std::vector<prefix_leaf::Domain> domains;
  for (auto &o : v) {
    require(old.domain.contains(o.domain.prefix) && (!old.domain.exact || o.domain.exact),
            "prefix replacement widened ownership");
    require(o.ref.extent_addr != r_addr::Null(), "null prefix replacement");
    domains.push_back(o.domain);
  }
  prefix_leaf::validate_frontier(domains);
  std::sort(v.begin(), v.end(), [](auto &a, auto &b) { return a.domain.prefix < b.domain.prefix; });
  auto q = ArtUpper::route(old.domain.prefix);
  for (size_t tries = 0; tries < 10000000; ++tries) {
    auto rb = co_await art_.read(io, art_.root_, true, sizeof(ArtUpper::Root));
    ArtUpper::Root root;
    std::memcpy(&root, rb->data(), sizeof(root));
    r_addr a = addr_from_raw(root.tree), parent = art_.root_;
    bool parent_root = true;
    size_t depth = 0;
    uint16_t bytes = root.reserved[1];
    bool retry = false;
    while (a != r_addr::Null()) {
      auto p = co_await art_.node(io, a, true, bytes);
      Node n = *p;
      if (n.h.redirect) {
        retry = true;
        break;
      }
      if (!n.h.capacity) {
        auto got = owner(n);
        if (got.domain.prefix != old.domain.prefix || got.domain.exact != old.domain.exact ||
            got.ref != old.ref)
          co_return false;
        // Construction precedes the short publication lock. Losing versions retry; no reclamation yet.
        auto fresh = co_await build(io, arena, v, 0, v.size(), depth);
        auto guard = co_await art_.lock_parent(io, parent, parent_root, a);
        if (!guard) {
          retry = true;
          break;
        }
        if ((co_await io.cas(a, n.h.version, n.h.version + 1, Purpose::Upper)) != n.h.version) {
          co_await write_word(io, guard->parent, guard->version + 2, Purpose::Upper);
          retry = true;
          break;
        }
        co_await art_.publish_child(io, *guard, a, std::move(n), fresh);
        ++art_.stats_.splits;
        co_return true;
      }
      if (depth + n.prefix.size() >= q.size() || q.compare(depth, n.prefix.size(), n.prefix) != 0)
        co_return false;
      depth += n.prefix.size();
      auto it = std::lower_bound(n.children.begin(), n.children.end(), uint8_t(q[depth]),
                                 [](auto &e, uint8_t c) { return e.first < c; });
      if (it == n.children.end() || it->first != uint8_t(q[depth]))
        co_return false;
      parent = a;
      parent_root = false;
      a = it->second;
      bytes = it->bytes;
      ++depth;
    }
    if (!retry)
      co_return false;
    co_await io.pause();
  }
  throw std::runtime_error("prefix replace retry bound");
}
namespace {
prefix_leaf::Domain raw_domain_at(std::string_view raw, size_t encoded_count) {
  size_t encoded = 0;
  for (size_t i = 0; i < raw.size(); ++i) {
    encoded += uint8_t(raw[i]) <= 1 ? 2 : 1;
    if (encoded >= encoded_count)
      return {std::string(raw.substr(0, i + 1)), false};
  }
  return {std::string(raw), true};
}
} // namespace
task<PrefixUpper::Owner> PrefixUpper::ensure(Io &io, SourceArena &arena, std::string_view raw,
                                             ExtentRef fresh_ref) {
  if (topology8_) {
    auto r = co_await topology8_->ensure(io, arena, raw, slot8(fresh_ref));
    co_return co_await owner8(io, std::move(r));
  }
  require(!art_.frozen_.load(), "prefix insertion after read phase");
  auto q = ArtUpper::route(raw);
  for (size_t tries = 0; tries < 10000000; ++tries) {
    auto rb = co_await art_.read(io, art_.root_, true, sizeof(ArtUpper::Root));
    ArtUpper::Root root;
    std::memcpy(&root, rb->data(), sizeof(root));
    r_addr a = addr_from_raw(root.tree), parent = art_.root_;
    bool parent_root = true;
    size_t depth = 0;
    uint16_t bytes = root.reserved[1];
    while (true) {
      require(a != r_addr::Null(), "prefix root missing");
      auto p = co_await art_.node(io, a, true, bytes);
      Node n = *p;
      if (n.h.redirect)
        break;
      size_t common = 0;
      if (!n.h.capacity) {
        auto old = owner(n);
        if (old.domain.contains(raw))
          co_return old;
        auto oldq = ArtUpper::route(n.key);
        while (depth + common < q.size() && depth + common < oldq.size() &&
               q[depth + common] == oldq[depth + common])
          ++common;
      } else {
        while (common < n.prefix.size() && depth + common < q.size() &&
               n.prefix[common] == q[depth + common])
          ++common;
        if (common == n.prefix.size()) {
          require(depth + common < q.size(), "prefix branch beyond query terminator");
          auto label = uint8_t(q[depth + common]);
          auto it = std::lower_bound(n.children.begin(), n.children.end(), label,
                                     [](auto &e, uint8_t c) { return e.first < c; });
          if (it != n.children.end() && it->first == label) {
            parent = a;
            parent_root = false;
            a = it->second;
            bytes = it->bytes;
            depth += common + 1;
            continue;
          }
        }
      }
      Owner fresh{raw_domain_at(raw, depth + common + 1), fresh_ref};
      const bool structural =
          !n.h.capacity || common < n.prefix.size() || n.children.size() == n.h.capacity;
      std::optional<ArtUpper::ParentGuard> guard;
      if (structural) {
        guard = co_await art_.lock_parent(io, parent, parent_root, a);
        if (!guard)
          break;
      }
      if ((co_await io.cas(a, n.h.version, n.h.version + 1, Purpose::Upper)) != n.h.version) {
        if (guard)
          co_await write_word(io, guard->parent, guard->version + 2, Purpose::Upper);
        break;
      }
      if (!n.h.capacity) {
        std::vector<Owner> v = {owner(n), fresh};
        std::sort(v.begin(), v.end(),
                  [](auto &x, auto &y) { return x.domain.prefix < y.domain.prefix; });
        auto branch = co_await build(io, arena, v, 0, v.size(), depth);
        co_await art_.publish_child(io, *guard, a, std::move(n), branch);
        co_return fresh;
      }
      Node leaf;
      leaf.key = fresh.domain.prefix;
      leaf.h.ref = fresh.ref;
      leaf.h.reserved = fresh.domain.exact ? Exact : 0;
      auto fresh_addr = co_await art_.create(io, arena, std::move(leaf));
      if (common < n.prefix.size()) {
        Node child = n;
        auto label = uint8_t(child.prefix[common]);
        child.prefix = child.prefix.substr(common + 1);
        auto oldchild = co_await art_.create(io, arena, std::move(child));
        Node branch;
        branch.h.capacity = 4;
        branch.prefix = n.prefix.substr(0, common);
        branch.children = {{label, oldchild}, {uint8_t(q[depth + common]), fresh_addr}};
        std::sort(branch.children.begin(), branch.children.end(),
                  [](auto &x, auto &y) { return x.first < y.first; });
        auto address = co_await art_.create(io, arena, std::move(branch));
        co_await art_.publish_child(io, *guard, a, std::move(n), address);
        co_return fresh;
      }
      Node updated = n;
      auto label = uint8_t(q[depth + common]);
      auto it = std::lower_bound(updated.children.begin(), updated.children.end(), label,
                                 [](auto &e, uint8_t c) { return e.first < c; });
      updated.children.insert(it, {label, fresh_addr});
      if (updated.children.size() > updated.h.capacity) {
        updated.h.capacity = ArtUpper::capacity(updated.children.size());
        auto grown = co_await art_.create(io, arena, std::move(updated));
        co_await art_.publish_child(io, *guard, a, std::move(n), grown);
      } else
        co_await art_.release_node(io, a, std::move(updated));
      co_return fresh;
    }
    co_await io.pause();
  }
  throw std::runtime_error("prefix ensure retry bound");
}
task<> PrefixUpper::audit_live(Io &io, const IndexLayoutConfig &cfg, uint32_t fixed_record_bytes) {
  if (topology8_) {
    co_await audit8(io);
    co_return;
  }
  std::cout << "prefix_live_audit stage=begin timed=0" << std::endl;
  require(art_.frozen_.load(), "prefix live audit requires joined writers");
  ArtUpper::Root root;
  co_await io.read(art_.root_, &root, sizeof(root), Purpose::Upper);
  struct Totals {
    uint64_t nodes = 0, internal = 0, terminal = 0, upper_bytes = 0, upper_headers = 0,
             upper_strings = 0, valid_slots = 0, empty_slots = 0, upper_padding = 0, leaves = 0,
             allocation = 0, index_bytes = 0, groups = 0, base_bytes = 0, base_records = 0,
             delta_used = 0, delta_reserved = 0, empty_base = 0, internal_bytes = 0,
             terminal_bytes = 0, direct_content = 64;
  };
  Totals t;
  t.upper_bytes = sizeof(root);
  t.upper_headers = sizeof(root);
  std::array<uint64_t, 9> base_hist{}, delta_hist{}, total_hist{};
  const std::array<uint64_t, 8> records_bounds = {0, 1, 10, 25, 50, 100, 250, 500};
  const std::array<uint64_t, 8> bytes_bounds = {0, 256, 512, 1024, 2048, 3072, 3584, 4096};
  auto hist_add = [](auto &hist, const auto &bounds, uint64_t x) {
    size_t i = 0;
    while (i < bounds.size() && x > bounds[i])
      ++i;
    ++hist[i];
  };
  std::vector<size_t> depths = {0};
  std::vector<SizedAddress> queue = {{addr_from_raw(root.tree), uint16_t(root.reserved[1])}};
  for (size_t cursor = 0; cursor < queue.size();) {
    size_t end = std::min(cursor + 256, queue.size());
    std::vector<Bytes> wire(end - cursor);
    std::vector<ReadRequest> reads;
    for (size_t i = cursor; i < end; ++i) {
      wire[i - cursor].resize(queue[i].bytes);
      reads.push_back({queue[i].addr, wire[i - cursor].data(), queue[i].bytes, Purpose::Upper});
    }
    co_await io.read_batch(std::move(reads));
    std::vector<ExtentRef> refs;
    size_t node_index = cursor;
    for (auto &b : wire) {
      auto depth = depths[node_index++];
      auto n = ArtUpper::decode(b);
      require(!n.h.redirect && !(n.h.version & 1), "live ART contains redirect/lock");
      ++t.nodes;
      t.upper_bytes += b.size();
      t.upper_headers += sizeof(ArtUpper::Header);
      if (n.h.capacity) {
        ++t.internal;
        t.internal_bytes += b.size();
        t.direct_content += sizeof(Direct) + depth + n.prefix.size();
        t.upper_strings += n.prefix.size();
        const size_t slot_bytes = n.h.magic == ArtUpper::Magic ? ArtChildSlot::WireBytes : 11;
        t.valid_slots += slot_bytes * n.children.size();
        t.empty_slots += slot_bytes * (n.h.capacity - n.children.size());
        t.upper_padding +=
            b.size() - sizeof(ArtUpper::Header) - n.prefix.size() - slot_bytes * n.h.capacity;
        for (auto &e : n.children) {
          queue.push_back({e.second, e.bytes});
          depths.push_back(depth + n.prefix.size() + 1);
        }
      } else {
        ++t.terminal;
        t.terminal_bytes += b.size();
        t.direct_content += sizeof(Direct) + ArtUpper::route(n.key).size() -
                            (!(n.h.reserved & Exact)) + n.key.size();
        t.upper_strings += n.key.size();
        t.upper_padding += b.size() - sizeof(ArtUpper::Header) - n.key.size();
        refs.push_back(n.h.ref);
      }
    }
    std::vector<Bytes> indices(refs.size());
    reads.clear();
    for (size_t i = 0; i < refs.size(); ++i) {
      indices[i].resize(refs[i].index_bytes());
      reads.push_back({refs[i].extent_addr, indices[i].data(), uint32_t(indices[i].size()),
                       Purpose::Directory});
    }
    if (!reads.empty())
      co_await io.read_batch(std::move(reads));
    for (size_t i = 0; i < refs.size(); ++i) {
      auto h = decode_extent_header(indices[i], cfg);
      require(Control::state(h.reserve_control) == ExtentState::Open &&
                  Control::generation(h.reserve_control) == refs[i].generation,
              "live leaf not Open/current");
      require(!h.low_fence.bytes && !h.high_fence.bytes, "prefix leaf stored fences");
      auto idx = decode_extent_index(indices[i], refs[i].extent_addr, cfg);
      ++t.leaves;
      t.allocation += refs[i].allocation_bytes(cfg.extent_bytes);
      t.index_bytes += h.index_bytes;
      t.groups += h.group_count;
      t.base_bytes += h.base_bytes;
      t.delta_used += extent_tail(h);
      t.delta_reserved += cfg.delta_capacity;
      t.empty_base += h.base_bytes == 0;
      uint64_t nr = 0;
      for (auto &g : idx.groups)
        nr += g.record_count;
      t.base_records += nr;
      hist_add(base_hist, records_bounds, nr);
      hist_add(delta_hist, bytes_bounds, extent_tail(h));
      if (fixed_record_bytes) {
        require(h.base_bytes == nr * fixed_record_bytes && extent_tail(h) % fixed_record_bytes == 0,
                "fixed-width occupancy assertion");
        hist_add(total_hist, records_bounds, nr + extent_tail(h) / fixed_record_bytes);
      }
    }
    if (cursor / 1000000 != end / 1000000)
      std::cout << "prefix_live_audit stage=progress nodes=" << end
                << " pending=" << queue.size() - end << " leaves=" << t.leaves << std::endl;
    cursor = end;
  }
  require(t.upper_bytes ==
              t.upper_headers + t.upper_strings + t.valid_slots + t.empty_slots + t.upper_padding,
          "prefix Upper live accounting");
  require(t.index_bytes + t.base_bytes + t.delta_reserved == t.allocation,
          "prefix leaf live accounting");
  std::cout << "prefix_live_space scope=MN_combined_reachable timed=0 upper_nodes=" << t.nodes
            << " upper_internal=" << t.internal << " upper_terminal=" << t.terminal
            << " upper_internal_bytes=" << t.internal_bytes
            << " upper_terminal_bytes=" << t.terminal_bytes
            << " direct_full_content_required=" << t.direct_content
            << " direct_full_entries=" << t.nodes
            << " direct_full_is_capacity_not_hit_guarantee=1 upper_bytes=" << t.upper_bytes
            << " upper_header_bytes=" << t.upper_headers
            << " upper_path_key_bytes=" << t.upper_strings
            << " upper_valid_slot_bytes=" << t.valid_slots
            << " upper_empty_slot_bytes=" << t.empty_slots << " upper_padding=" << t.upper_padding
            << " leaves=" << t.leaves << " allocation_bytes=" << t.allocation
            << " leaf_header_bytes=" << t.leaves * 64 << " index_bytes=" << t.index_bytes
            << " groups=" << t.groups << " fixed_group_bytes=" << t.groups * 10
            << " locator_string_padding_bytes=" << t.index_bytes - t.leaves * 64 - t.groups * 10
            << " base_bytes=" << t.base_bytes << " base_records=" << t.base_records
            << " delta_used=" << t.delta_used << " delta_reserved=" << t.delta_reserved
            << " empty_base_leaves=" << t.empty_base << "\n";
  auto print_hist = [&](const char *name, const auto &bounds, const auto &hist) {
    std::cout << "prefix_live_hist field=" << name << " bins_le=";
    for (size_t i = 0; i < bounds.size(); ++i)
      std::cout << (i ? "," : "") << bounds[i];
    std::cout << ",inf counts=";
    for (size_t i = 0; i < hist.size(); ++i)
      std::cout << (i ? "," : "") << hist[i];
    std::cout << " fixed_record_bytes=" << fixed_record_bytes << "\n";
  };
  print_hist("base_records", records_bounds, base_hist);
  print_hist("delta_bytes", bytes_bounds, delta_hist);
  if (fixed_record_bytes)
    print_hist("total_records_derived_fixed_wire", records_bounds, total_hist);
}

task<std::optional<std::string>> PrefixUpper::witness8(Io &io, art8::ChildSlot e) {
  auto a = art8::remote(e.address());
  Bytes b(64);
  co_await io.read(a, b.data(), 64, Purpose::Header);
  ++io.stats.art8.proof_header_reads;
  io.stats.art8.proof_header_bytes += 64;
  auto h = decode_extent_header(b, cfg8_);
  if (Control::state(h.reserve_control) != ExtentState::Open ||
      extent_tail(h) > cfg8_.delta_capacity) {
    ++io.stats.art8.proof_stale;
    co_return std::nullopt;
  }
  require(h.index_bytes <= e.read_bytes() && e.read_bytes() <= extent_allocation_bytes(h, cfg8_),
          "witness meta bound");
  const bool base = h.base_bytes != 0;
  const uint32_t available = base ? h.base_bytes : extent_tail(h);
  if (!available) {
    ++io.stats.art8.proof_empty;
    co_return std::nullopt;
  }
  auto at = add(a, base ? h.base_offset : extent_delta_offset(h, cfg8_));
  RecordHeader record;
  const auto purpose = base ? Purpose::Base : Purpose::Delta;
  if (available < sizeof(record)) {
    ++io.stats.art8.proof_incomplete;
    co_return std::nullopt;
  }
  co_await io.read(at, &record, sizeof(record), purpose);
  if (base) {
    ++io.stats.art8.proof_base_reads;
    io.stats.art8.proof_base_bytes += sizeof(record);
  } else {
    ++io.stats.art8.proof_delta_reads;
    io.stats.art8.proof_delta_bytes += sizeof(record);
  }
  if (!valid_record_size(record, available)) {
    ++io.stats.art8.proof_incomplete;
    co_return std::nullopt;
  }
  Bytes body(record.total_bytes);
  co_await io.read(at, body.data(), body.size(), purpose);
  if (base) {
    ++io.stats.art8.proof_base_reads;
    io.stats.art8.proof_base_bytes += body.size();
  } else {
    ++io.stats.art8.proof_delta_reads;
    io.stats.art8.proof_delta_bytes += body.size();
  }
  auto decoded =
      io.perf.Measure(dmindex::perf::Metric::RecordValidate, [&] { return decode_record(body); });
  if (!decoded) {
    ++io.stats.art8.proof_incomplete;
    co_return std::nullopt;
  }
  auto now = co_await read_word(io, a, Purpose::Header);
  ++io.stats.art8.proof_header_reads;
  io.stats.art8.proof_header_bytes += 8;
  if (Control::state(now) != ExtentState::Open ||
      Control::generation(now) != Control::generation(h.reserve_control)) {
    ++io.stats.art8.proof_stale;
    co_return std::nullopt;
  }
  io.stats.art8.proof_record_bytes += body.size() + sizeof(record);
  co_return decoded->key;
}
task<PrefixUpper::Owner> PrefixUpper::owner8(Io &, art8::LeafRoute r) {
  // Source-local provisional descriptor only. Generation0 means Header has not
  // been read; encoded_layout carries the slot read upper bound (not an ExtentRef
  // wire object). context() resolves it before applying generation checks.
  ExtentRef pending{art8::remote(r.leaf.address()), 0, uint32_t(r.leaf.read_bytes())};
  co_return Owner{{r.domain.prefix, r.domain.exact},
                  pending,
                  r.ownership_pending,
                  r.internal_hint_pending,
                  std::move(r.deferred_hints)};
}
task<PrefixUpper::Owner> PrefixUpper::resolve_owner(Io &io, Owner o) {
  require(!o.ownership_pending, "write cannot use unproven owner");
  if (!topology8_ || o.ref.generation)
    co_return o;
  Bytes b(64);
  co_await io.read(o.ref.extent_addr, b.data(), 64, Purpose::Header);
  auto h = decode_extent_header(b, cfg8_);
  require(h.index_bytes <= o.ref.index_bytes() &&
              o.ref.index_bytes() <= extent_allocation_bytes(h, cfg8_),
          "ART8 meta bound");
  auto gen = Control::generation(h.reserve_control);
  o.ref = cfg8_.compact_split_only
              ? ExtentRef::compact(o.ref.extent_addr, gen, h.index_bytes, h.allocation_bytes)
              : ExtentRef::fixed(o.ref.extent_addr, gen, h.index_bytes);
  co_return o;
}
task<PrefixUpper::Walk8Stats>
PrefixUpper::walk8(Io &io, const std::function<task<>(const art8::HintProof &)> &visit) {
  require(art_.frozen_.load(), "ART8 prewarm needs joined writers");
  Walk8Stats stats;
  auto root = topology8_->root();
  auto n =
      co_await art8::read_node(io, art8::ChildSlot::internal(root, art8::NodeType::Internal4, 0));
  std::vector<art8::HintProof> todo;
  if (!n.children[0].empty())
    todo.push_back(
        {"", addr_raw(art8::slot_address(root, 0)), n.children[0], art8::NodeType::Internal4, 0});
  while (!todo.empty()) {
    uint64_t temp = todo.capacity() * sizeof(art8::HintProof);
    for (auto &w : todo)
      temp += w.path.capacity() + 1;
    stats.temporary_peak_estimate = std::max(stats.temporary_peak_estimate, temp);
    auto w = std::move(todo.back());
    todo.pop_back();
    require(!w.value.frozen(), "prewarm live frozen slot");
    ++stats.entries;
    co_await visit(w);
    if (w.value.is_leaf()) {
      ++stats.leaves;
      (void)art8::decode_domain(w.path);
      continue;
    }
    auto node = co_await art8::read_node(io, w.value);
    auto path = w.path;
    path.append(reinterpret_cast<const char *>(node.header.partial), node.header.partial_length());
    std::array<bool, 256> labels{};
    for (size_t i = 0; i < node.children.size(); ++i) {
      auto c = node.children[i];
      require(!c.frozen(), "prewarm frozen child");
      if (c.empty())
        continue;
      require(!labels[c.label()], "prewarm duplicate label");
      labels[c.label()] = true;
      todo.push_back({path + char(c.label()), addr_raw(art8::slot_address(w.value.address(), i)), c,
                      w.value.type(), uint8_t(i)});
    }
  }
  co_return stats;
}
task<> PrefixUpper::prewarm_direct8(Io &io) {
  require(nav8_ && nav8_->capacity_bytes(), "Direct disabled");
  nav8_->clear_quiescent();
  auto fill = [&](const art8::HintProof &w) -> task<> {
    require(w.path.size() <= 65535, "full Direct depth cannot be represented");
    io.perf.Measure(dmindex::perf::Metric::CacheFill, [&] {
      nav8_->record(art8::prefix_tag(w.path), uint16_t(w.path.size()), w.slot, w.value,
                    w.owner_type, w.owner_index);
    });
    co_return;
  };
  auto stats = co_await walk8(io, fill);
  uint64_t covered = 0;
  auto verify = [&](const art8::HintProof &w) -> task<> {
    art8::NavigationHint hint;
    if (nav8_->hint(art8::prefix_tag(w.path), uint16_t(w.path.size()), hint) &&
        art8::matches_verified_path(hint, w.slot, w.value, uint16_t(w.path.size())))
      ++covered;
    co_return;
  };
  co_await walk8(io, verify);
  std::cout << "art8_direct_prewarm visited=" << stats.entries << " retrievable=" << covered
            << " content_required=" << stats.entries * 16
            << " content_resident=" << nav8_->content_bytes()
            << " physical_table_bytes=" << nav8_->physical_bytes()
            << " temporary_peak_estimate=" << stats.temporary_peak_estimate
            << " policy=unchanged_direct_map timed=0\n";
  require(covered == stats.entries, "full Direct residency rejected: capacity or direct-map "
                                    "collisions; no silent policy/budget change");
}
task<> PrefixUpper::prewarm_meta8(Io &io, const IndexLayoutConfig &cfg, SharedCache &cache) {
  cache.clear_quiescent();
  auto before = cache.counters();
  auto start = std::chrono::steady_clock::now();
  auto io_before = io.stats;
  uint64_t required = 0;
  auto fill = [&](const art8::HintProof &w) -> task<> {
    if (!w.value.is_leaf())
      co_return;
    Bytes b(w.value.read_bytes());
    auto a = art8::remote(w.value.address());
    co_await io.read(a, b.data(), b.size(), Purpose::Directory);
    auto h = decode_extent_header(b, cfg);
    require(Control::state(h.reserve_control) == ExtentState::Open &&
                w.value.read_bytes() <= extent_allocation_bytes(h, cfg),
            "full meta live leaf");
    auto idx = decode_extent_index(b, a, cfg);
    auto gen = idx.ref.generation;
    required += 16 + h.index_bytes;
    auto handle = io.perf.Measure(dmindex::perf::Metric::CacheFill, [&] {
      return cache.fill_directory(std::move(idx), DirectoryUse::Get);
    });
    require(handle.entry_guard && handle.value->version == gen, "full meta admission");
    co_return;
  };
  auto stats = co_await walk8(io, fill);
  auto after = cache.counters();
  uint64_t reads = 0, bytes = 0;
  for (size_t i = 0; i < size_t(Purpose::Count); ++i) {
    reads += io.stats.by[i].reads - io_before.by[i].reads;
    bytes += io.stats.by[i].read_bytes - io_before.by[i].read_bytes;
  }
  std::cout << "base_meta_full_prewarm leaves=" << stats.leaves
            << " resident_entries=" << after.hash_nodes << " content_bytes=" << required
            << " read_bytes=" << bytes << " READ=" << reads << " wall_seconds="
            << std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count()
            << " timed=0 temporary_peak_estimate=" << stats.temporary_peak_estimate << "\n";
  require(after.hash_nodes == stats.leaves && after.directory_live_bytes == required &&
              after.directory_evictions == before.directory_evictions,
          "full meta not completely resident");
}
task<> PrefixUpper::audit8(Io &io) {
  if (range_node::enabled()) {
    auto cfg = cfg8_;
    cfg.prefix_owned = false;
    cfg.art_upper = false;
    cfg.art8_mode = 0;
    uint64_t words[2];
    co_await io.read(art8::remote(topology8_->root()), words, 16, Purpose::Upper);
    require(words[0] == 1, "range root audit");
    LiveMetaAudit meta;
    uint64_t nodes = 0, total_bytes = 16, valid = 0, empty = 0, bound_bytes = 0;
    uint64_t raw_meta = 0, li_leaves = 0, raw_charge = 0, g5_charge = 0;
    uint64_t compact_records = 0, compact_nonempty = 0, compact_empty = 0, compact_max_n = 0,
             compact_raw_fallback = 0, compact_delta_bytes = 0;
    compact_native::SpaceParts space_sum;
    space_sum.outer_header = 0;
    const char *export_path = std::getenv("DMINDEX_AC_EXPORT_FILE");
    SnapshotExport exporter(export_path ? export_path : "", std::span<const uint64_t, 2>(words));
    std::vector<range_entry::RangeWalkEntry> todo{{art8::ChildSlot{words[1]}, "", "", {}}};
    while (!todo.empty()) {
      auto frame = std::move(todo.back());
      auto e = frame.token;
      todo.pop_back();
      if (e.is_leaf()) {
        ++meta.references;
        auto a = art8::remote(e.address());
        if (meta.seen.count(addr_raw(a)))
          continue;
        --meta.references;
        Bytes bytes(extent_header_bytes(cfg));
        co_await io.read(a, bytes.data(), bytes.size(), Purpose::Header);
        auto h = decode_extent_header(bytes, cfg);
        meta.observe(a, h, e.read_bytes(), extent_allocation_bytes(h, cfg));
        if (exporter.enabled()) {
          Bytes full(extent_allocation_bytes(h, cfg));
          co_await io.read(a, full.data(), full.size(), Purpose::Base);
          uint64_t token;
          std::memcpy(&token, &e, 8);
          exporter.extent(a, token, h, full, cfg,
                          std::pair<Bound, Bound>{Bound(frame.lower), frame.upper});
        }
        if (compact_native::enabled()) {
          unsigned n = 0;
          compact_native::SpaceParts parts;
          if (compact_native::flagged(h)) {
            require(h.reserved == uint16_t(compact_native::kind()), "selected codec tag mismatch");
            uint8_t fields[26]{};
            unsigned bytes = (h.reserved == 3 || h.reserved == uint16_t(compact_codec::Kind::Span))
                                 ? 26
                             : (h.reserved == uint16_t(compact_codec::Kind::DirectGrouped) ||
                                h.reserved == uint16_t(compact_codec::Kind::SpanGrouped) ||
                                h.reserved == uint16_t(compact_codec::Kind::ShortSep) ||
                                h.reserved == uint16_t(compact_codec::Kind::FixedRankShortSep5))
                                 ? 20
                             : h.reserved == uint16_t(compact_codec::Kind::ColumnarAC) ? 18
                                                                                       : 12;
            co_await io.read(a + h.group_dir_offset, fields, bytes, Purpose::Header);
            auto codec_prefix = std::span<const uint8_t>(fields).subspan(8, bytes - 8);
            n = compact_codec::count(compact_codec::Kind(h.reserved), codec_prefix);
            parts = compact_native::encoded_space_parts(
                h, n, compact_native::word(std::span<const uint8_t>(fields), 0, 4),
                compact_codec::fixed_envelope_bytes(compact_codec::Kind(h.reserved), codec_prefix));
          } else {
            ++compact_raw_fallback;
            std::vector<GroupDirEntry> entries(h.group_count);
            if (!entries.empty())
              co_await io.read(a + h.group_dir_offset, entries.data(),
                               entries.size() * sizeof(GroupDirEntry), Purpose::Directory);
            for (auto &g : entries)
              n += g.record_count;
            require(n < 2, "native G1 cannot fall back to a coarse Raw group");
            parts = compact_native::raw_space_parts(h, entries);
          }
          space_sum.outer_header += parts.outer_header;
          space_sum.owner += parts.owner;
          space_sum.wrapper += parts.wrapper;
          space_sum.locator += parts.locator;
          space_sum.positions += parts.positions;
          space_sum.padding += parts.padding;
          space_sum.locator_fixed += parts.locator_fixed;
          space_sum.ds_reserved += parts.ds_reserved;
          space_sum.ds_context += parts.ds_context;
          space_sum.ds_bound_subset += parts.ds_bound_subset;
          compact_records += n;
          compact_nonempty += n > 0;
          compact_empty += n == 0;
          compact_max_n = std::max<uint64_t>(compact_max_n, n);
          compact_delta_bytes += extent_tail(h);
        }
        if (cfg.group_target_records == 1) {
          Bytes base(h.base_bytes);
          if (!base.empty())
            co_await io.read(a + h.base_offset, base.data(), base.size(), Purpose::Base);
          auto ref = li_native::raw_g5_index_bytes(h, base);
          g5_charge += sizeof(TightMetaBlob) + align_up(ref, 64) + 32;
        }
        if (h.reserved == li_native::Flag || compact_native::flagged(h)) {
          uint16_t old_size = 0;
          auto counter_offset = compact_native::flagged(h) ? 4 : 18;
          co_await io.read(a + h.group_dir_offset + counter_offset, &old_size, 2, Purpose::Header);
          require(old_size >= 64 && (compact_native::flagged(h) || old_size >= h.index_bytes),
                  "counterfactual Raw metadata bound");
          raw_meta += old_size;
          raw_charge += sizeof(TightMetaBlob) + align_up(old_size, 64) + 32;
          ++li_leaves;
        } else {
          raw_meta += h.index_bytes;
          raw_charge += sizeof(TightMetaBlob) + e.read_bytes() + 32;
        }
        continue;
      }
      auto n = co_await index_bench::range_entry::read_node(io, e);
      ++nodes;
      auto cap = index_bench::range_entry::token_capacity(e);
      if (exporter.enabled()) {
        Bytes raw(index_bench::range_entry::bytes(cap));
        auto a = art8::remote(e.address());
        co_await io.read(a, raw.data(), raw.size(), Purpose::Upper);
        exporter.node(a, raw);
      }
      total_bytes += index_bench::range_entry::bytes(cap);
      valid += n.entries.size();
      empty += cap - n.entries.size();
      bound_bytes += cap;
      for (auto &entry : range_entry::range_walk_children(frame, n))
        todo.push_back(std::move(entry));
    }
    exporter.finish(meta.extents);
    meta.print(std::cout);
    if (compact_native::enabled())
      std::cout << "compact_live_census codec=" << compact_native::name()
                << " base_records=" << compact_records << " nonempty_bases=" << compact_nonempty
                << " empty_bases=" << compact_empty << " max_records_base=" << compact_max_n
                << " raw_fallback_extents=" << compact_raw_fallback
                << " delta_bytes=" << compact_delta_bytes
                << " metadata_bytes=" << meta.mn_index_bytes << " scope=global_unique_post_join\n";
    if (compact_native::enabled()) {
      require(space_sum.total() == meta.mn_index_bytes, "native full metadata component sum");
      std::cout << "compact_space_parts codec=" << compact_native::name()
                << " locator_bytes=" << space_sum.locator
                << " locator_fixed_envelope_bytes=" << space_sum.locator_fixed
                << " outer_Header_bytes=" << space_sum.outer_header
                << " owner_bytes=" << space_sum.owner << " wrapper_bytes=" << space_sum.wrapper
                << " POS_bytes=" << space_sum.positions << " padding_bytes=" << space_sum.padding
                << " DS_reserved_bytes=" << space_sum.ds_reserved
                << " DS_context_bytes=" << space_sum.ds_context
                << " DS_bound_bytes_subset=" << space_sum.ds_bound_subset
                << " full_meta_bytes=" << space_sum.total()
                << " scope=global_unique_all_extents_N0_N1_Raw_included" << std::endl;
    }

    li_native::calibration_g5_charge = g5_charge;
    li_native::calibration_raw = raw_meta;
    li_native::calibration_wire = meta.mn_index_bytes;
    li_native::calibration_count = meta.extents;
    li_native::calibration_li = li_leaves;
    li_native::calibration_raw_charge = raw_charge;
    li_native::calibration_wire_charge = meta.cache_object_charge;
    std::cout << "li_layout_audit raw_meta_bytes=" << raw_meta
              << " actual_meta_bytes=" << meta.mn_index_bytes << " extents=" << meta.extents
              << " li_extents=" << li_leaves << "\n";
    std::cout << "art8_live_space variant=range_entry_compact_v2 internal_nodes=" << nodes
              << " leaves=" << meta.extents << " range_leaf_references=" << meta.references
              << " internal_bytes=" << total_bytes << " header_bytes=" << 16 + 16 * nodes
              << " valid_slot_bytes=" << valid * 8 << " empty_slot_bytes=" << empty * 8
              << " boundary_array_bytes=" << bound_bytes << " alignment_padding_bytes="
              << (total_bytes - 16 - 16 * nodes - 8 * (valid + empty) - bound_bytes)
              << " leaf_allocation_bytes=" << meta.leaf_allocation_bytes
              << " scope=unique_reachable_excludes_retired\n";
    co_return;
  }
  if (sibling_range::enabled()) {
    auto cfg = cfg8_;
    cfg.prefix_owned = false;
    cfg.art_upper = false;
    cfg.art8_mode = 0;
    LiveMetaAudit meta;
    uint64_t internal = 0, node_bytes = 0, valid = 0, empty = 0;
    std::vector<art8::ChildSlot> todo{
        art8::ChildSlot::internal(topology8_->root(), art8::NodeType::Internal4, 0)};
    while (!todo.empty()) {
      auto e = todo.back();
      todo.pop_back();
      if (e.is_leaf()) {
        ++meta.references;
        auto a = art8::remote(e.address());
        if (meta.seen.count(addr_raw(a)))
          continue;
        --meta.references;
        Bytes b(64);
        co_await io.read(a, b.data(), 64, Purpose::Header);
        auto h = decode_extent_header(b, cfg);
        meta.observe(a, h, e.read_bytes(), extent_allocation_bytes(h, cfg));
        continue;
      }
      auto node = co_await art8::read_node(io, e);
      ++internal;
      node_bytes += e.read_bytes();
      for (auto c : node.children) {
        require(!c.frozen(), "sibling live frozen child");
        if (c.empty())
          ++empty;
        else {
          ++valid;
          todo.push_back(c);
        }
      }
    }
    meta.print(std::cout);
    std::cout << "art8_live_space variant=sibling_range internal_nodes=" << internal
              << " leaves=" << meta.extents << " alias_leaf_references=" << meta.references
              << " internal_bytes=" << node_bytes << " header_bytes=" << internal * 8
              << " valid_slot_bytes=" << valid * 8 << " empty_slot_bytes=" << empty * 8
              << " leaf_allocation_bytes=" << meta.leaf_allocation_bytes
              << " scope=unique_reachable_excludes_retired\n";
    co_return;
  }

  uint64_t internal = 0, leaves = 0, bytes = 0, valid = 0, empty = 0, leaf_bytes = 0;
  std::vector<art8::ChildSlot> pending = {
      art8::ChildSlot::internal(topology8_->root(), art8::NodeType::Internal4, 0)};
  while (!pending.empty()) {
    auto e = pending.back();
    pending.pop_back();
    if (e.is_leaf()) {
      Bytes b(64);
      co_await io.read(art8::remote(e.address()), b.data(), 64, Purpose::Header);
      auto h = decode_extent_header(b, cfg8_);
      require(e.read_bytes() <= extent_allocation_bytes(h, cfg8_), "ART8 audit meta bounds");
      ++leaves;
      leaf_bytes += extent_allocation_bytes(h, cfg8_);
      continue;
    }
    auto n = co_await art8::read_node(io, e);
    ++internal;
    bytes += e.read_bytes();
    for (auto c : n.children) {
      require(!c.frozen(), "ART8 live frozen slot");
      if (c.empty())
        ++empty;
      else {
        ++valid;
        pending.push_back(c);
      }
    }
  }
  require(bytes == internal * 8 + (valid + empty) * 8, "ART8 node accounting");
  std::cout << "art8_live_space internal_nodes=" << internal << " leaves=" << leaves
            << " terminal_objects=0 internal_bytes=" << bytes << " header_bytes=" << internal * 8
            << " valid_slot_bytes=" << valid * 8 << " empty_slot_bytes=" << empty * 8
            << " leaf_allocation_bytes=" << leaf_bytes
            << " scope=reachable_excludes_arena_gaps_and_retired\n";
}

} // namespace index_bench::tree_extent
