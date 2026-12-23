#include "routing/range_entry_client.h"
static_assert(index_bench::range_entry::WireKind == 2);
#include "routing/sibling_range_index.h"
#include "delta/scan_vector_merge.h"
namespace index_bench::tree_extent {
void Client::set_load_flat_trie(bool enabled) {
  require(!index_.read_phase(), "Load flat Trie after read phase");
  range_entry_client().set_load_flat_trie(enabled);
}
void Client::set_load_rebuild_views(bool enabled) {
  require(!index_.read_phase(), "Load rebuild views after read phase");
  range_entry_client().set_load_rebuild_views(enabled);
}
void Client::set_load_write_context_cache(bool enabled, uint32_t sources) {
  require(!index_.read_phase(), "write context cache after readonly phase");
  range_entry_client().set_load_write_context_cache(enabled, sources);
}
void Client::set_load_owner_prefix(bool enabled) {
  require(!index_.read_phase(), "Load owner policy after read phase");
  range_entry_client().set_load_owner_prefix(enabled);
}
void Client::set_load_cache_repair(bool enabled) {
  require(!index_.read_phase(), "Load cache policy after read phase");
  range_entry_client().set_load_cache_repair(enabled);
}
void Client::set_rebuild_optimized(bool enabled) {
  require(!index_.read_phase(), "rebuild policy after readonly phase");
  range_entry_client().set_rebuild_optimized(enabled);
}
size_t Client::prepare_query_workspace() { return range_entry_client().query_workspace_bytes(); }
range_node::EntryClient &Client::range_entry_client() {
  if (!entry_client_)
    entry_client_ = std::make_shared<range_node::EntryClient>(
        io_, arena_, index_.options.layout, art8::local(index_.upper.root()),
        index_.upper.prefix_backend().navigation_cache_for_model(), index_.direct_meta.get(),
        &stats, index_.upper.prefix_backend().node_array_cache_for_model());
  if (index_.read_phase()) {
    if (!entry_read_cache_bound_) {
      entry_client_->bind_read_cache_after_join(
          index_.upper.prefix_backend().navigation_cache_for_model(),
          index_.upper.prefix_backend().node_array_cache_for_model());
      entry_read_cache_bound_ = true;
    }
    entry_client_->read_phase(range_node::immutable_upper_opt_in());
  }
  return *entry_client_;
}
sibling_range::RangeClient &Client::sibling_client() {
  if (!range_client_)
    range_client_ = std::make_shared<sibling_range::RangeClient>(
        io_, arena_, index_.options.layout, art8::local(index_.upper.root()),
        index_.options.layout.art8_mode == 1 ? art8::UpdateMode::Locked
                                             : art8::UpdateMode::EntryFreeze,
        index_.upper.prefix_backend().navigation_cache_for_model(), index_.direct_meta.get(),
        &stats);
  if (index_.read_phase())
    range_client_->read_phase();
  return *range_client_;
}

task<> Client::prefix_rebuild(PrefixUpper::Owner owner) {
  ++stats.rebuilds;
  const auto &cfg = index_.options.layout;
  auto ref = owner.ref;
  auto a = ref.extent_addr;
  auto gen = ref.generation;
  Bytes old(ref.allocation_bytes(cfg.extent_bytes));
  co_await io_.read(a, old.data(), old.size(), Purpose::Publication);
  auto h = decode_extent_header(old, cfg);
  require(Control::state(h.reserve_control) == ExtentState::Sealed &&
              Control::generation(h.reserve_control) == gen &&
              h.sealed_reservation_end <= cfg.delta_capacity,
          "prefix rebuild unsealed");
  auto base = parse_records(std::span(old).subspan(h.base_offset, h.base_bytes));
  auto offset = extent_delta_offset(h, cfg);
  auto delta =
      co_await wait_delta(a, offset, h.sealed_reservation_end,
                          std::span<const uint8_t>(old).subspan(offset, h.sealed_reservation_end));
  std::map<std::string, std::string> merged;
  for (auto &r : base) {
    require(owner.domain.contains(r.key), "prefix Base owner mismatch");
    merged[r.key] = r.value;
  }
  for (auto &r : delta) {
    require(owner.domain.contains(r.key), "prefix Delta owner mismatch");
    merged[r.key] = r.value;
  }
  std::vector<Record> records;
  std::vector<std::string> keys;
  for (auto &[k, v] : merged) {
    records.push_back({k, v});
    keys.push_back(k);
  }
  require(gen < Control::kMaxGeneration, "prefix generation exhausted");
  auto fits = [&](const prefix_leaf::Domain &d, size_t lo, size_t hi) {
    return bool(encode_prefix_extent(std::span(records).subspan(lo, hi - lo), d.prefix, d.exact, a,
                                     gen + 1, cfg));
  };
  auto parts = prefix_leaf::partition(keys, owner.domain, fits);
  std::vector<PrefixUpper::Owner> fresh;
  for (auto &p : parts) {
    auto span = std::span(records).subspan(p.begin, p.end - p.begin);
    auto probe = encode_prefix_extent(span, p.owner.prefix, p.owner.exact, a, gen + 1, cfg);
    require(bool(probe), "prefix partition fit");
    auto address =
        arena_.allocate(probe->bytes.size(), cfg.art8_mode ? 64 : ExtentRef::kAllocationUnit);
    auto image = encode_prefix_extent(span, p.owner.prefix, p.owner.exact, address, gen + 1, cfg);
    require(bool(image), "prefix addressed fit");
    co_await write_fresh(address, *image);
    fresh.push_back({p.owner, image->index.ref});
    ++stats.local_index_rewrites;
    stats.local_index_write_bytes += image->index.ref.index_bytes();
  }
  // All children remain BUILDING through publication. Rejected reservations
  // on BUILDING are discarded by the existing first-OPEN CAS.
  require(co_await index_.upper.prefix_backend().replace(io_, arena_, owner, fresh),
          "prefix sealed owner replacement conflict");
  ++stats.extent_reference_updates;
  // Redirect here is a reroute marker, not a chain to one arbitrarily chosen child.
  auto started = std::chrono::steady_clock::now();
  for (;;) {
    auto c = co_await read_word(io_, a);
    require(Control::state(c) == ExtentState::Sealed && Control::generation(c) == gen,
            "prefix redirect state");
    if ((co_await io_.cas(a, c, Control::make(gen, ExtentState::Redirect, Control::tail(c)),
                          Purpose::Publication)) == c)
      break;
    check_deadline(started, "prefix redirect timeout");
    co_await io_.pause();
  }
  index_.cache.invalidate(index_.cache.directory(a, gen));
  for (auto &o : fresh)
    co_await open_fresh(o.ref.extent_addr, o.ref.generation);
  if (parts.size() > 1)
    ++stats.extent_splits;
  else
    ++stats.ordinary_rebuilds;
}
task<> Client::prefix_put(std::string key, std::string value) {
  if (range_node::enabled()) {
    ++stats.puts;
    co_await range_entry_client().put(std::move(key), std::move(value));
    co_return;
  }
  if (sibling_range::enabled()) {
    ++stats.puts;
    co_await sibling_client().put(std::move(key), std::move(value));
    co_return;
  }
  require(!index_.read_phase(), "prefix Put after barrier");
  ++stats.puts;
  const auto &cfg = index_.options.layout;
  auto wire = encode_record({key, value}, cfg);
  require(wire.size() <= cfg.delta_capacity, "prefix record exceeds Delta");
  for (size_t attempt = 0; attempt < 100000; ++attempt) {
    auto found = co_await index_.upper.prefix_backend().locate(io_, key);
    if (!found) {
      auto probe = encode_prefix_extent({}, "", false, address(0, 8), 1, cfg);
      require(bool(probe), "prefix empty layout");
      auto addr =
          arena_.allocate(probe->bytes.size(), cfg.art8_mode ? 64 : ExtentRef::kAllocationUnit);
      auto image = encode_prefix_extent({}, "", false, addr, 1, cfg);
      co_await write_fresh(addr, *image);
      co_await open_fresh(addr, 1);
      found = co_await index_.upper.prefix_backend().ensure(io_, arena_, key, image->index.ref);
    }
    auto owner = co_await index_.upper.prefix_backend().resolve_owner(io_, *found);
    auto a = owner.ref.extent_addr;
    ++stats.reservations;
    auto old = co_await io_.reserve(a, wire.size());
    if (Control::accepts(old, owner.ref.generation, wire.size(), cfg.delta_capacity)) {
      co_await io_.write(add(a, owner.ref.allocation_bytes(cfg.extent_bytes) - cfg.delta_capacity +
                                    Control::tail(old)),
                         wire.data(), wire.size(), Purpose::Delta);
      co_return;
    }
    ++stats.failed_reservations;
    require(Control::generation(old) == owner.ref.generation, "prefix generation drift");
    if (Control::first_overflow(old, owner.ref.generation, wire.size(), cfg.delta_capacity)) {
      ++stats.first_overflow;
      if (co_await seal(a, owner.ref.generation, Control::tail(old), false))
        co_await prefix_rebuild(owner);
    }
    auto start = std::chrono::steady_clock::now();
    for (;;) {
      auto c = co_await read_word(io_, a);
      auto state = Control::state(c);
      if (state == ExtentState::Redirect ||
          (state == ExtentState::Open && Control::tail(c) <= cfg.delta_capacity))
        break;
      check_deadline(start, "prefix owner did not progress");
      ++stats.state_waits;
      co_await io_.pause();
    }
  }
  throw std::runtime_error("prefix put retry bound");
}
// Read-only phase only. No redirect following is needed or allowed here: all
// writers and publications have joined. Directory stores suffix pivots, not P.
task<Client::Context> Client::tight_context(r_addr a, ExtentRef expected) {
  const auto &cfg = index_.options.layout;
  auto token = io_.perf.Start(dmindex::perf::Metric::CacheAddressLookup);
  auto hint = index_.direct_meta->lookup(a, expected.generation);
  io_.perf.Stop(token, bool(hint));
  io_.perf.Outcome(dmindex::perf::Metric::CacheAddressLookup, bool(hint));
  bool whole = !hint && expected.index_bytes();
  Bytes b(whole ? expected.index_bytes() : sizeof(ExtentHeader));
  co_await io_.read(a, b.data(), b.size(), whole ? Purpose::Directory : Purpose::Header);
  auto h = decode_extent_header(b, cfg);
  auto gen = Control::generation(h.reserve_control);
  if (Control::state(h.reserve_control) != ExtentState::Open ||
      Control::tail(h.reserve_control) > cfg.delta_capacity)
    throw art8::RetryRoute{};
  if (expected.generation && expected.generation != gen)
    throw art8::RetryRoute{};
  require(h.index_bytes <= extent_allocation_bytes(h, cfg), "tight meta allocation bounds");
  if (expected.index_bytes())
    require(h.index_bytes <= expected.index_bytes() &&
                expected.index_bytes() <= extent_allocation_bytes(h, cfg),
            "tight slot read bounds");
  if (hint && hint->generation == gen) {
    require(hint->geometry.index_bytes == h.index_bytes &&
                hint->geometry.group_count == h.group_count &&
                hint->geometry.base_offset == h.base_offset &&
                hint->geometry.base_bytes == h.base_bytes,
            "tight immutable geometry");
    co_return Context{a, h, {}, std::move(hint), true};
  }
  if (hint)
    index_.direct_meta->invalidate(hint);
  if (!whole) {
    require(h.index_bytes >= sizeof(ExtentHeader), "tight short meta");
    b.resize(h.index_bytes);
    if (h.index_bytes > sizeof(ExtentHeader))
      co_await io_.read(add(a, sizeof(ExtentHeader)), b.data() + sizeof(ExtentHeader),
                        h.index_bytes - sizeof(ExtentHeader), Purpose::Directory);
  }
  ++stats.local_index_loads;
  stats.directory_decode_wire_bytes += b.size();
  stats.directory_decode_wire_peak =
      std::max<uint64_t>(stats.directory_decode_wire_peak, b.capacity());
  b.resize(h.index_bytes);
  require(h.index_bytes >= 64 + uint64_t(h.group_count) * sizeof(GroupDirEntry),
          "tight descriptor array bounds");
  auto blob = io_.perf.Measure(dmindex::perf::Metric::MetaConstruct,
                               [&] { return std::make_shared<TightMetaBlob>(a, h, std::move(b)); });
  if (index_.meta_validate_diagnostic)
    io_.perf.Measure(dmindex::perf::Metric::MetaValidate, [&] { blob->validate(); });
  co_return Context{a, h, {}, std::move(blob), false};
}
task<std::vector<Record>> Client::prefix_read(PrefixUpper::Owner owner, std::string_view query,
                                              size_t limit, ScanMode mode, bool exact) {
  struct ProofGuard {
    PrefixUpper &upper;
    Io &io;
    const PrefixUpper::Owner &owner;
    bool pending, done = false;
    int reason = 0;
    ~ProofGuard() {
      if (pending && !done) {
        upper.deferred_result(false);
        if (reason == 1)
          ++io.stats.art8.proof_mismatch;
        else if (reason == 2)
          ++io.stats.art8.proof_empty;
        else
          ++io.stats.art8.proof_stale;
      }
    }
    void accept() {
      if (pending && !done) {
        upper.deferred_result(true);
        if (owner.internal_hint_pending)
          ++io.stats.art8.fast_internal;
        else
          ++io.stats.art8.fast_leaf;
        upper.admit_deferred(io, owner);
        done = true;
      }
    }
  } proof{index_.upper.prefix_backend(), io_, owner, owner.ownership_pending};
  bool witness_seen = false;
  auto check_domain = [&](const Record &r) {
    if (!owner.domain.contains(r.key)) {
      if (owner.ownership_pending) {
        proof.reason = 1;
        throw art8::RetryRoute{};
      }
      require(false, "authoritative owner mismatch");
    }
    witness_seen = true;
  };
  const auto &cfg = index_.options.layout;
  auto io_before = io_.stats;
  const bool fine = io_.fine_active;
  ContextDiagnostic diagnostic;
  diagnostic.measure_time = fine;
  auto c = co_await context(owner.ref.extent_addr, owner.ref, {}, fine ? &diagnostic : nullptr);
  auto &cost = stats.prefix_meta_access[c.meta_hit() ? 1 : 0];
  ++cost.accesses;
  if (fine) {
    ++cost.sampled_accesses;
    cost.meta_lookup_elapsed_ns += diagnostic.directory_lookup_ns;
    cost.meta_lookup_wall_ns += diagnostic.directory_lookup_wall_ns;
    cost.meta_decode_wall_ns += diagnostic.directory_decode_wall_ns;
  }
  require(c.addr == owner.ref.extent_addr, "prefix read followed obsolete owner");
  auto meta_use_begin = fine ? tree_group::perf_wall_ns() : 0;
  if (!(c.tight && c.tight_hit))
    io_.perf.Measure(
        c.meta_hit() ? dmindex::perf::Metric::MetaCacheHitMaintain
                     : dmindex::perf::Metric::MetaCacheMissAdmit,
        [&] { use_directory(c, exact ? DirectoryUse::Get : DirectoryUse::ScanStart); });
  if (fine)
    cost.meta_use_wall_ns += tree_group::perf_wall_ns() - meta_use_begin;
  const auto dir = c.directory_view();
  auto suffix = query.starts_with(owner.domain.prefix) ? query.substr(owner.domain.prefix.size())
                                                       : std::string_view{};
  size_t g = dir.groups.empty() ? 0 : dir.predecessor(suffix);
  std::vector<Record> base;
  std::vector<ScanDeltaRecord> delta;
  Bytes dw(Control::tail(c.header.reserve_control));
  bool first = true;
  size_t remaining = limit;
  for (;;) {
    size_t end = g;
    uint64_t planned = 0;
    while (end < dir.groups.size() &&
           (end == g || (!exact && mode == ScanMode::CountPlanned && planned < remaining))) {
      planned += dir.groups[end].record_count;
      ++end;
    }
    uint32_t off = g < dir.groups.size() ? dir.groups[g].payload_offset : 0;
    uint32_t bytes =
        end > g ? dir.groups[end - 1].payload_offset + dir.groups[end - 1].payload_bytes - off : 0;
    if (bytes)
      require(off >= c.header.base_offset &&
                  uint64_t(off) + bytes <= uint64_t(c.header.base_offset) + c.header.base_bytes,
              "selected Base read bounds");
    Bytes bw(bytes);
    std::vector<ReadRequest> reads;
    if (bytes)
      reads.push_back({add(c.addr, off), bw.data(), bytes, Purpose::Base});
    if (first && !dw.empty())
      reads.push_back({add(c.addr, extent_delta_offset(c.header, cfg)), dw.data(),
                       uint32_t(dw.size()), Purpose::Delta});
    if (first && bytes && !dw.empty() &&
        add(c.addr, off + bytes) == add(c.addr, extent_delta_offset(c.header, cfg))) {
      Bytes payload(bytes + dw.size());
      co_await io_.read(add(c.addr, off), payload.data(), payload.size(),
                        Purpose::CoalescedPayload);
      std::memcpy(bw.data(), payload.data(), bytes);
      std::memcpy(dw.data(), payload.data() + bytes, dw.size());
      if (!exact) {
        ++stats.scan_contiguous_base_delta_reads;
        stats.scan_contiguous_base_bytes += bytes;
        stats.scan_contiguous_delta_bytes += dw.size();
        ++stats.scan_contiguous_wqe_savings;
      }
    } else if (!reads.empty()) {
      if (!exact && reads.size() == 2) {
        ++stats.scan_delta_first_base_combined_batches;
        stats.scan_delta_first_base_combined_wqes += 2;
        stats.scan_delta_first_base_combined_bytes += bytes + dw.size();
        ++stats.scan_delta_first_base_stage_savings;
      }
      co_await io_.read_batch(std::move(reads));
    }
    stats.base_groups += end - g;
    if (!exact && bytes) {
      if (first) {
        ++stats.scan_first_base_reads;
        stats.scan_first_base_bytes += bytes;
      } else
        ++stats.scan_followup_base_reads;
    }
    auto cpu = fine ? tree_group::perf_wall_ns() : 0;
    auto base_rows = parse_records(bw);
    if (fine) {
      cost.base_parse_wall_ns += tree_group::perf_wall_ns() - cpu;
      cost.sampled_base_candidates += base_rows.size();
      cpu = tree_group::perf_wall_ns();
    }
    cost.base_candidates += base_rows.size();
    for (auto &r : base_rows)
      check_domain(r);
    base.insert(base.end(), std::make_move_iterator(base_rows.begin()),
                std::make_move_iterator(base_rows.end()));
    if (fine)
      cost.merge_wall_ns += tree_group::perf_wall_ns() - cpu;
    if (first) {
      cpu = fine ? tree_group::perf_wall_ns() : 0;
      auto delta_rows = (cfg.art8_mode && !index_.read_phase())
                            ? (co_await wait_delta(c.addr, extent_delta_offset(c.header, cfg),
                                                   uint32_t(dw.size()), dw))
                            : parse_records(dw);
      if (fine) {
        cost.delta_parse_wall_ns += tree_group::perf_wall_ns() - cpu;
        cost.sampled_delta_candidates += delta_rows.size();
        cpu = tree_group::perf_wall_ns();
      }
      cost.delta_candidates += delta_rows.size();
      uint32_t position = 0;
      for (auto &r : delta_rows) {
        check_domain(r);
        auto next = position + align_up(sizeof(RecordHeader) + r.key.size() + r.value.size(), 8);
        delta.push_back({position, std::move(r)});
        position = next;
      }
      reduce_scan_delta(delta);
      if (fine)
        cost.merge_wall_ns += tree_group::perf_wall_ns() - cpu;
      ++stats.delta_passes;
      first = false;
    }
    cpu = fine ? tree_group::perf_wall_ns() : 0;
    auto out = merge_scan_vectors(base, delta, query, limit, exact);
    if (fine)
      cost.merge_wall_ns += tree_group::perf_wall_ns() - cpu;
    // A Delta key beyond the last fetched Base group cannot terminate Scan yet.
    // Require L selected keys to precede the first unread Base pivot.
    bool covered = end == dir.groups.size();
    if (!covered && out.size() == limit) {
      auto pivot = owner.domain.prefix + std::string(*dir.groups[end].pivot);
      covered = out.back().key < pivot;
    }
    if (exact || covered) {
      if (cfg.art8_mode && !index_.read_phase()) {
        auto control = co_await read_word(io_, c.addr);
        if (Control::state(control) != ExtentState::Open ||
            Control::generation(control) != Control::generation(c.header.reserve_control))
          throw art8::RetryRoute{};
      }
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        auto &a = io_.stats.by[p];
        auto &b = io_before.by[p];
        auto &z = cost.by[p];
        z.reads += a.reads - b.reads;
        z.read_bytes += a.read_bytes - b.read_bytes;
        z.writes += a.writes - b.writes;
        z.write_bytes += a.write_bytes - b.write_bytes;
        z.atomics += a.atomics - b.atomics;
        z.stages += a.stages - b.stages;
        z.completions += a.completions - b.completions;
      }
      if (proof.pending && !witness_seen) {
        proof.reason = 2;
        throw art8::RetryRoute{};
      }
      proof.accept();
      co_return out;
    }
    auto boundary = owner.domain.prefix + std::string(*dir.groups[end].pivot);
    size_t certified = 0;
    for (const auto &r : out)
      if (r.key < boundary)
        ++certified;
    remaining = limit - certified;
    require(remaining > 0, "covered prefix did not terminate");
    g = end;
  }
}
task<std::optional<std::string>> Client::prefix_get(std::string key) {
  if (range_node::enabled()) {
    ++stats.gets;
    co_return co_await range_entry_client().get(std::move(key));
  }
  if (sibling_range::enabled()) {
    ++stats.gets;
    co_return co_await sibling_client().get(std::move(key));
  }
  require(index_.read_phase() || index_.options.layout.art8_mode, "prefix Get before barrier");
  ++stats.gets;
  bool force_root = false;
  for (size_t attempt = 0; attempt < 100000; ++attempt) {
    try {
      auto owner = co_await index_.upper.prefix_backend().locate(io_, key, true, force_root);
      if (!owner)
        co_return std::nullopt;
      auto rows = co_await prefix_read(*owner, key, 1, ScanMode::CountPlanned, true);
      if (rows.empty())
        co_return std::nullopt;
      co_return rows.front().value;
    } catch (const art8::RetryRoute &) {
      force_root = true;
    }
    co_await io_.pause();
  }
  throw std::runtime_error("ART8 Get retry bound");
}
task<std::vector<Record>> Client::prefix_scan(std::string key, size_t count, ScanMode mode) {
  if (range_node::enabled()) {
    ++stats.scans;
    auto rows = co_await range_entry_client().scan(std::move(key), count);
    stats.returned_records += rows.size();
    co_return rows;
  }
  if (sibling_range::enabled()) {
    ++stats.scans;
    auto rows = co_await sibling_client().scan(std::move(key), count);
    stats.returned_records += rows.size();
    co_return rows;
  }
  require(index_.read_phase() || index_.options.layout.art8_mode, "prefix Scan before barrier");
  ++stats.scans;
  bool force_root = false;
  for (size_t attempt = 0; attempt < 100000; ++attempt) {
    std::vector<Record> out;
    art8::ScanCursor cursor;
    auto *reuse = (count > 1 && index_.options.layout.art8_mode && index_.read_phase() &&
                   art8::scan_cursor_enabled())
                      ? &cursor
                      : nullptr;
    try {
      if (!count)
        co_return out;
      auto owner = co_await index_.upper.prefix_backend().successor(io_, key, false, true,
                                                                    force_root, reuse);
      while (owner && out.size() < count) {
        auto rows = co_await prefix_read(*owner, key, count - out.size(), mode, false);
        out.insert(out.end(), rows.begin(), rows.end());
        if (out.size() == count)
          break;
        auto next = owner->domain.after();
        if (!next)
          break;
        owner.reset();
        if (reuse && !cursor.empty())
          owner = co_await index_.upper.prefix_backend().scan_continue(io_, cursor, *next);
        if (!owner)
          owner = co_await index_.upper.prefix_backend().successor(io_, *next, false, true,
                                                                   force_root, reuse);
      }
      stats.returned_records += out.size();
      co_return out;
    } catch (const art8::RetryRoute &) {
      force_root = true;
    }
    co_await io_.pause();
  }
  throw std::runtime_error("ART8 Scan retry bound");
}
} // namespace index_bench::tree_extent
