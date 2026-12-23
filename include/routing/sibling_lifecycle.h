#pragma once
#include "sibling_range_client.h"
#include <map>
#include "storage/query_record_scratch.h"
#include "extent/tree_extent_index.h"
namespace index_bench::tree_extent::sibling_range {
struct OverflowReservation {
  uint64_t before;
  uint32_t bytes;
  uint64_t after(const IndexLayoutConfig &cfg) const {
    return cfg.delta_ds12
               ? ds12::Control::after(before, bytes)
               : ((before & ~Control::kTailMask) | uint32_t(Control::tail(before) + bytes));
  }
};
// Controls let the small C++ benchmark call the real rebuild path with one
// change at a time. Existing production callers retain their current policy.
struct RebuildControls {
  bool verify_base_crc = true;
  bool cached_owner_bounds = false;
  bool ordered_merge = false;
  bool reuse_record_wire = false;
  bool linear_wire_patch = false;
  bool move_group_keys = false;
  bool omit_native_groups = false;
  bool record_views = false;
  bool patch_updates_only = false;
  bool single_pass_base = false;
  bool endpoint_owner = false;
  bool unified_delta = false;
  bool rebuild_from_wire_views = false;
  bool linear_pos_validation = false;
  bool flat_trie_builder = false;
  bool reuse_control_words = false;
  bool reuse_observed_header = false;
  static RebuildControls optimized_geometry_reuse() {
    RebuildControls c;
    c.verify_base_crc = false;
    c.cached_owner_bounds = true;
    c.ordered_merge = true;
    c.reuse_record_wire = true;
    c.linear_wire_patch = true;
    c.move_group_keys = true;
    c.omit_native_groups = true;
    c.record_views = true;
    c.patch_updates_only = true;
    c.single_pass_base = false;
    c.endpoint_owner = true;
    c.unified_delta = true;
    return c;
  }
};

// The input spans have already passed Base geometry/owner checks or Delta CRC.
// Emit the same native G1 wire directly, without a Raw directory or per-record
// temporary encoding. Required locator/POS construction and validation remain.
inline ExtentImage encode_wire_views(std::span<const tree_group::WireRecordView> rows,
                                     const Owner &owner, r_addr address, uint32_t generation,
                                     const IndexLayoutConfig &cfg,
                                     bool linear_pos_validation = false,
                                     bool flat_trie_builder = false,
                                     rebuild_profile::Clock *phase_trace = nullptr) {
  if (extent_hot_layout(cfg)) {
    auto legacy = cfg;
    legacy.upper_range_hot = false;
    legacy.cold_owner_hot = false;
    auto image = encode_wire_views(rows, owner, address, generation, legacy, linear_pos_validation,
                                   flat_trie_builder, phase_trace);
    require(pack_upper_range_image(image, cfg), "Upper-range wire-view capacity");
    return image;
  }
  if (phase_trace)
    phase_trace->stage(rebuild_profile::Stage::Prepare);
  cfg.validate();
  require(rows.size() >= 2 && rows.size() <= 2048 && cfg.compact_split_only &&
              cfg.group_target_records == 1 &&
              (compact_native::kind() == compact_native::Kind::Direct ||
               compact_native::kind() == compact_native::Kind::ShortSep),
          "wire-view encoder scope");
  auto lo = owner.lower(), hi = owner.upper();
  uint64_t payload = 0, raw_keys = (lo ? lo->size() : 0) + (hi ? hi->size() : 0);
  auto start = std::chrono::steady_clock::now();
  std::vector<std::string> keys;
  std::vector<std::string_view> key_views;
  const bool view_keys =
      flat_trie_builder || compact_native::kind() == compact_native::Kind::ShortSep;
  if (view_keys)
    key_views.reserve(rows.size());
  else
    keys.reserve(rows.size());
  require((!lo || rows.front().key >= *lo) && (!hi || rows.back().key < *hi),
          "wire-view owner endpoints");
  for (size_t i = 0; i < rows.size(); ++i) {
    auto &r = rows[i];
    if (compact_native::kind() != compact_native::Kind::ShortSep)
      require(!i || rows[i - 1].key < r.key, "ordered wire-view owner");
    RecordHeader h{};
    require(r.wire.size() >= sizeof(h), "wire-view record header");
    std::memcpy(&h, r.wire.data(), sizeof(h));
    require(valid_record_size(h, r.wire.size()) && h.total_bytes == r.wire.size() &&
                h.key_len == r.key.size() && h.value_len == r.value.size() &&
                r.key.data() == reinterpret_cast<const char *>(r.wire.data() + sizeof(h)) &&
                r.value.data() == r.key.data() + r.key.size(),
            "validated wire-view geometry");
    payload += r.wire.size();
    if (i)
      raw_keys += r.key.size();
    if (view_keys)
      key_views.push_back(r.key);
    else
      keys.emplace_back(r.key);
  }
  const auto raw_bytes = align_up(64 + rows.size() * sizeof(GroupDirEntry) + raw_keys, 8);
  require(raw_bytes <= 65535 && payload <= cfg.base_capacity_bytes, "wire-view raw geometry");
  auto canonical = canonical_owner(owner);
  if (phase_trace)
    phase_trace->stage(rebuild_profile::Stage::Locator);
  auto blob = compact_native::kind() == compact_native::Kind::ShortSep
                  ? compact_codec::build_shortsep_views(key_views, canonical.prefix)
              : flat_trie_builder
                  ? compact_codec::build_direct_flat_views(key_views, canonical.prefix)
                  : compact_codec::build(compact_native::kind(), keys, canonical.prefix);
  if (phase_trace)
    phase_trace->stage(rebuild_profile::Stage::Assemble);
  Bytes w(64, 0);
  auto bound = [&](const Bound &b) {
    KeyRef ref{};
    if (b) {
      require(w.size() + b->size() <= 65535, "wire-view owner bounds");
      ref = {uint16_t(w.size()), uint16_t(b->size())};
      w.insert(w.end(), b->begin(), b->end());
    }
    return ref;
  };
  auto low = bound(lo), high = bound(hi);
  const auto frame = w.size();
  w.resize(frame + 8, 0);
  compact_native::field(w, frame, blob.size(), 4);
  compact_native::field(w, frame + 4, raw_bytes, 2);
  w.insert(w.end(), blob.begin(), blob.end());
  if (phase_trace)
    phase_trace->stage(rebuild_profile::Stage::POS);
  const auto bitmap = w.size();
  w.resize(bitmap + (payload / 8 + 7) / 8, 0);
  Bytes anchors;
  uint64_t offset = 0;
  for (size_t i = 0; i < rows.size(); ++i) {
    auto unit = offset / 8;
    require(offset % 8 == 0 && unit < payload / 8, "wire-view POS");
    w[bitmap + unit / 8] |= uint8_t(1U << (unit % 8));
    if (i && i % 32 == 0) {
      anchors.push_back(unit);
      anchors.push_back(unit >> 8);
    }
    offset += rows[i].wire.size();
  }
  require(offset == payload, "wire-view payload sum");
  w.insert(w.end(), anchors.begin(), anchors.end());
  w.resize(align_up(w.size(), 8), 0);
  ++compact_native::builds;
  compact_native::build_ns.fetch_add(
      std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start)
          .count(),
      std::memory_order_relaxed);
  if (phase_trace)
    phase_trace->stage(rebuild_profile::Stage::Assemble);
  const auto index_bytes = w.size(), allocation = index_bytes + payload + cfg.delta_capacity;
  require(cfg.fits_capacity(index_bytes, payload, allocation), "wire-view output capacity");
  ExtentHeader h{};
  h.reserve_control = Control::make(generation, ExtentState::Building);
  h.base_offset = h.index_bytes = index_bytes;
  h.base_bytes = payload;
  h.allocation_bytes = allocation;
  h.group_count = rows.size();
  h.format = cfg.wire_version();
  h.reserved = uint16_t(compact_native::kind());
  h.group_dir_offset = frame;
  h.low_fence = low;
  h.high_fence = high;
  w.reserve(allocation);
  std::memcpy(w.data(), &h, 64);
  // Append immutable record wires directly; zero only the new Delta region.
  for (auto &r : rows)
    w.insert(w.end(), r.wire.begin(), r.wire.end());
  require(w.size() == index_bytes + payload, "wire-view assembly size");
  w.resize(allocation, 0);
  ExtentImage out;
  out.header = h;
  out.bytes = std::move(w);
  out.index.low = lo;
  out.index.high = hi;
  out.index.ref = ExtentRef::compact(address, generation, index_bytes, allocation);
  if (phase_trace && compact_native::debug_validate_new_images())
    phase_trace->stage(rebuild_profile::Stage::Validate);
  compact_native::validate_built_image(h, out.bytes, linear_pos_validation);
  if (cfg.delta_ds12)
    ds12::attach(out, rows, lo, hi, cfg);
  if (phase_trace)
    phase_trace->stage(rebuild_profile::Stage::Assemble);
  ++compact_native::converted;
  return out;
}

struct Fresh {
  Owner owner;
  r_addr address;
  ExtentImage image;
};
inline task<bool> rebuild(Io &io, r_addr old, uint32_t gen, const Owner &owner,
                          IndexLayoutConfig cfg, std::function<r_addr(size_t)> allocate,
                          std::function<task<bool>(const std::vector<Fresh> &)> publish,
                          std::optional<OverflowReservation> overflow = {},
                          ClientStats *stats = nullptr, RebuildControls controls = {},
                          std::optional<ExtentHeader> observed_header = {}) {
  struct RebuildWall {
    using Clock = std::chrono::steady_clock;
    ClientStats *stats;
    Clock::time_point begin{}, sealed{};
    bool owner = false, complete = false;
    unsigned output_kind = 0;
    rebuild_profile::Clock phases;
    explicit RebuildWall(ClientStats *s, Io &io) : stats(s) {
      if (stats) {
        begin = Clock::now();
        ++stats->rebuild_wall.attempts;
        phases.start(
            &stats->rebuild_phases, &io.stats,
            std::chrono::duration_cast<std::chrono::nanoseconds>(begin.time_since_epoch()).count());
      }
    }
    void won() {
      owner = true;
      if (stats)
        sealed = Clock::now();
    }
    ~RebuildWall() {
      if (!stats || !owner) {
        phases.finish(0, false, 0);
        return;
      }
      auto &v = stats->rebuild_wall;
      if (!complete) {
        ++v.failed;
        phases.finish(0, false, 0);
        return;
      }
      const auto end = Clock::now();
      auto full = std::chrono::duration_cast<std::chrono::nanoseconds>(end - begin).count();
      ++v.completed;
      v.total_ns += full;
      v.post_seal_ns += std::chrono::duration_cast<std::chrono::nanoseconds>(end - sealed).count();
      v.min_ns = std::min<uint64_t>(v.min_ns, full);
      v.max_ns = std::max<uint64_t>(v.max_ns, full);
      phases.finish(
          std::chrono::duration_cast<std::chrono::nanoseconds>(end.time_since_epoch()).count(),
          true, output_kind);
    }
  } wall(stats, io);
  auto &phase_clock = wall.phases;
  using RS = rebuild_profile::Stage;
  cfg.prefix_owned = false;
  cfg.art_upper = false;
  cfg.art8_mode = 0;
  require(gen < Control::kMaxGeneration, "range generation exhausted");
  if (controls.reuse_observed_header && observed_header)
    require(Control::generation(observed_header->reserve_control) == gen,
            "observed Header generation mismatch");
  if (overflow)
    require(extent_first_overflow(cfg, overflow->before, gen, overflow->bytes),
            "not first overflow reservation");
  using AD = tree_group::ARouteDiagnostics;
  auto diag_seal = io.a_diag.scope(io, AD::Part::SealClaim, AD::Reason::Any);
  uint32_t end = 0;
  uint64_t sealed_control = 0;
  std::optional<uint64_t> seal_expected;
  if (controls.reuse_control_words && overflow)
    seal_expected = overflow->after(cfg);
  for (size_t retry = 0;; ++retry) {
    require(retry < 100000, "range seal retry");
    uint64_t word = 0;
    if (controls.reuse_control_words && seal_expected)
      word = *seal_expected;
    else {
      phase_clock.before_wait();
      word = co_await tree_group::read_word(io, old, Purpose::Publication);
      phase_clock.after_wait();
    }
    if (Control::generation(word) != gen || Control::state(word) != ExtentState::Open) {
      io.a_diag.maintenance(false);
      co_return false;
    }
    if (overflow) {
      end = extent_control_tail(cfg, overflow->before);
      require(extent_control_tail(cfg, word) > cfg.delta_capacity, "overflow did not reserve");
    } else {
      if (extent_control_tail(cfg, word) > cfg.delta_capacity)
        co_return false;
      end = extent_control_tail(cfg, word);
    }
    auto desired =
        extent_control_make(cfg, gen, ExtentState::Sealed, extent_control_tail(cfg, word),
                            cfg.delta_ds12 ? ds12::Control::count(word) : 0);
    phase_clock.before_wait();
    auto observed = co_await io.cas(old, word, desired, Purpose::Publication);
    phase_clock.after_wait();
    if (observed == word) {
      sealed_control = desired;
      break;
    }
    if (controls.reuse_control_words)
      seal_expected = observed;
    phase_clock.before_wait();
    co_await io.pause();
    phase_clock.after_wait();
  }
  wall.won();
  diag_seal.finish();
  io.a_diag.maintenance(true);
  auto diag_maint = io.a_diag.scope(io, AD::Part::Maintenance, AD::Reason::Any);
  if (stats) {
    ++stats->rebuilds;
    if (!overflow)
      ++stats->early_seals;
  }
  phase_clock.stage(RS::ReadOld);
  uint64_t sealed_end = end;
  phase_clock.before_wait();
  co_await io.write(old + extent_sealed_end_offset(cfg), &sealed_end, 8, Purpose::Publication);
  phase_clock.after_wait();
  const bool use_observed_header = controls.reuse_observed_header && observed_header.has_value();
  ExtentHeader hdr{};
  if (use_observed_header)
    hdr = *observed_header;
  else {
    Bytes head(extent_header_bytes(cfg));
    phase_clock.before_wait();
    co_await io.read(old, head.data(), head.size(), Purpose::Publication);
    phase_clock.after_wait();
    hdr = decode_extent_header(head, cfg);
  }
  auto allocation = extent_allocation_bytes(hdr, cfg);
  Bytes wire(allocation);
  phase_clock.before_wait();
  co_await io.read(old, wire.data(), wire.size(), Purpose::Publication);
  phase_clock.after_wait();
  if (use_observed_header) {
    auto actual =
        decode_extent_header(std::span<const uint8_t>(wire).first(extent_header_bytes(cfg)), cfg);
    require(extent_allocation_bytes(actual, cfg) == allocation &&
                Control::generation(actual.reserve_control) == gen &&
                Control::state(actual.reserve_control) == ExtentState::Sealed,
            "observed Header layout/epoch changed");
    hdr = actual;
  }
  phase_clock.stage(RS::ParseBase);
  std::map<std::string, std::string> merged;
  std::vector<Record> base_rows;
  std::vector<QueryRecordView> base_views;
  const bool view_mode =
      controls.record_views && controls.omit_native_groups && controls.ordered_merge &&
      controls.linear_wire_patch && controls.reuse_record_wire && cfg.group_target_records == 1 &&
      compact_native::flagged(hdr) && hdr.reserved == uint16_t(compact_native::kind());
  std::vector<std::span<const uint8_t>> base_wire;
  std::map<std::string_view, std::span<const uint8_t>> delta_wire;
  const bool unified = controls.unified_delta && view_mode;
  std::map<std::string_view, tree_group::WireRecordView> delta_records;

  if (controls.ordered_merge && !view_mode)
    base_rows.reserve(hdr.group_count);
  if (controls.reuse_record_wire)
    base_wire.reserve(hdr.group_count);
  auto owner_low = controls.cached_owner_bounds ? owner.lower() : Bound{};
  auto owner_high = controls.cached_owner_bounds ? owner.upper() : Bound{};
  auto contains = [&](std::string_view key) {
    return controls.cached_owner_bounds
               ? ((!owner_low || key >= *owner_low) && (!owner_high || key < *owner_high))
               : owner.contains(key);
  };

  auto parse = [&](std::span<const uint8_t> data) {
    for (size_t pos = 0; pos < data.size();) {
      require(data.size() - pos >= sizeof(RecordHeader), "range base header");
      RecordHeader r;
      std::memcpy(&r, data.data() + pos, sizeof(r));
      require(valid_record_size(r, data.size() - pos), "range base length");
      auto raw = data.subspan(pos, r.total_bytes);
      auto record = decode_record(raw, controls.verify_base_crc);
      require(bool(record) && contains(record->key), "range base CRC/owner");
      if (controls.ordered_merge) {
        require(base_rows.empty() || base_rows.back().key < record->key, "ordered immutable Base");
        base_rows.push_back(std::move(*record));
      } else
        merged[record->key] = record->value;
      if (controls.reuse_record_wire)
        base_wire.push_back(raw);
      pos += r.total_bytes;
    }
  };
  if (view_mode) {
    base_views.reserve(hdr.group_count);
    auto check = [&](std::span<const uint8_t> raw, uint32_t crc) {
      return !controls.verify_base_crc || tree_group::crc32c(raw, 8) == crc;
    };
    if (controls.single_pass_base) {
      QueryRecordScratch::visit(
          std::span(wire).subspan(hdr.base_offset, hdr.base_bytes), check,
          [&](QueryRecordView v, std::span<const uint8_t> raw, const RecordHeader &) {
            require(base_views.empty() || base_views.back().key < v.key, "ordered Base view");
            if (!controls.endpoint_owner)
              require(contains(v.key), "Base view owner");
            require(base_views.size() < base_views.capacity(), "Base view capacity");
            base_views.push_back(v);
            base_wire.push_back(raw);
          });
    } else {
      QueryRecordScratch::parse(std::span(wire).subspan(hdr.base_offset, hdr.base_bytes),
                                base_views, check);
      for (size_t i = 0; i < base_views.size(); ++i) {
        auto &v = base_views[i];
        require(!i || base_views[i - 1].key < v.key, "ordered Base view");
        if (!controls.endpoint_owner)
          require(contains(v.key), "Base view owner");
        const auto *raw = reinterpret_cast<const uint8_t *>(v.key.data()) - sizeof(RecordHeader);
        RecordHeader h{};
        std::memcpy(&h, raw, sizeof(h));
        base_wire.emplace_back(raw, h.total_bytes);
      }
    }
    // Strict ordering plus endpoints implies the owner bound for every record.
    if (controls.endpoint_owner && !base_views.empty())
      require(contains(base_views.front().key) && contains(base_views.back().key),
              "Base endpoint owner");
  } else
    parse(std::span(wire).subspan(hdr.base_offset, hdr.base_bytes));
  const size_t base_count = view_mode ? base_views.size() : base_rows.size();
  auto base_key = [&](size_t i) -> std::string_view {
    return view_mode ? base_views[i].key : std::string_view(base_rows[i].key);
  };
  auto base_value_size = [&](size_t i) {
    return view_mode ? base_views[i].value.size() : base_rows[i].value.size();
  };
  phase_clock.base(view_mode ? base_views.size()
                             : (controls.ordered_merge ? base_rows.size() : merged.size()),
                   hdr.base_bytes, end);
  phase_clock.stage(RS::ParseDelta);
  auto remember_delta = [&](std::span<const uint8_t> raw) {
    if (!controls.reuse_record_wire)
      return;
    RecordHeader h{};
    std::memcpy(&h, raw.data(), sizeof(h));
    std::string_view key(reinterpret_cast<const char *>(raw.data() + sizeof(h)), h.key_len);
    // The input image and targeted retry storage both outlive image assembly.
    delta_wire[key] = raw;
  };
  std::vector<Bytes> completed_delta;
  if (controls.reuse_record_wire)
    completed_delta.reserve(64);
  auto accept_delta = [&](std::span<const uint8_t> raw, const char *message) {
    if (unified) {
      auto v = tree_group::decode_record_view(raw);
      if (!v)
        return false;
      require(contains(v->key), message);
      delta_records[v->key] = *v;
    } else {
      auto record = decode_record(raw);
      if (!record)
        return false;
      require(contains(record->key), message);
      merged[record->key] = record->value;
      remember_delta(raw);
    }
    phase_clock.delta();
    return true;
  };
  // A reservation is not a completed WRITE. Only CRC-valid complete records
  // enter either Delta representation; retries retain their owning buffers.
  auto delta_offset = extent_delta_offset(hdr, cfg);
  for (uint32_t pos = 0; pos < end;) {
    auto snapshot = std::span(wire).subspan(delta_offset + pos, end - pos);
    RecordHeader initial{};
    if (snapshot.size() >= sizeof(initial))
      std::memcpy(&initial, snapshot.data(), sizeof(initial));
    if (valid_record_size(initial, snapshot.size()) &&
        accept_delta(snapshot.subspan(0, initial.total_bytes), "snapshot range owner")) {
      if (stats) {
        ++stats->rebuild_snapshot_accepted_records;
        stats->rebuild_snapshot_accepted_bytes += initial.total_bytes;
      }
      pos += initial.total_bytes;
      continue;
    }
    if (stats) {
      ++stats->rebuild_snapshot_invalid_positions;
      ++stats->rebuild_targeted_unique_records;
    }
    bool ready = false;
    auto diag_delta_wait = io.a_diag.scope(io, AD::Part::RebuildDeltaWait, AD::Reason::Any);
    for (size_t retry = 0; retry < 100000 && !ready; ++retry) {
      RecordHeader r{};
      phase_clock.before_wait();
      co_await io.read(old + delta_offset + pos, &r, sizeof(r), Purpose::Delta);
      phase_clock.after_wait();
      if (stats) {
        ++stats->rebuild_targeted_header_reads;
        stats->rebuild_targeted_header_read_bytes += sizeof(r);
      }
      if (valid_record_size(r, end - pos)) {
        Bytes b(r.total_bytes);
        phase_clock.before_wait();
        co_await io.read(old + delta_offset + pos, b.data(), b.size(), Purpose::Delta);
        phase_clock.after_wait();
        if (stats) {
          ++stats->rebuild_targeted_full_reads;
          stats->rebuild_targeted_full_read_bytes += b.size();
        }
        bool accepted = false;
        if (controls.reuse_record_wire) {
          completed_delta.push_back(std::move(b));
          accepted = accept_delta(completed_delta.back(), "range Delta owner");
          if (!accepted)
            completed_delta.pop_back();
        } else
          accepted = accept_delta(b, "range Delta owner");
        if (accepted) {
          pos += r.total_bytes;
          ready = true;
          break;
        }
      }
      if (stats) {
        ++stats->rebuild_targeted_retry_rounds;
        ++stats->rebuild_targeted_crc_waits;
        ++stats->crc_waits;
      }
      phase_clock.before_wait();
      co_await io.pause();
      phase_clock.after_wait();
    }
    require(ready, "range reservation never completed");
  }
  phase_clock.stage(RS::ReuseCheck);
  const size_t delta_count = unified ? delta_records.size() : merged.size();
  std::vector<Fresh> fresh;
  bool reused = false;
  std::vector<std::pair<size_t, std::span<const uint8_t>>> patches;
  if (controls.patch_updates_only)
    patches.reserve(delta_count);
  // This fast path changes neither key order nor record geometry. The existing
  // locator/POS and complete CRC-bearing record wires therefore remain valid.
  if (controls.ordered_merge && controls.reuse_record_wire && cfg.compact_split_only &&
      cfg.group_target_records == 1 && compact_native::flagged(hdr) &&
      hdr.reserved == uint16_t(compact_native::kind()) && hdr.group_count == base_count &&
      base_count > 0) {
    bool eligible = true;
    size_t matched = 0;
    if (unified) {
      auto it = delta_records.begin();
      for (size_t i = 0; i < base_count && it != delta_records.end(); ++i) {
        if (it->first < base_key(i)) {
          eligible = false;
          break;
        }
        if (it->first != base_key(i))
          continue;
        auto raw = it->second.wire;
        if (raw.size() != base_wire[i].size() || it->second.value.size() != base_value_size(i)) {
          eligible = false;
          break;
        }
        if (controls.patch_updates_only)
          patches.push_back({size_t(base_wire[i].data() - wire.data()), raw});
        base_wire[i] = raw;
        ++matched;
        ++it;
      }
      if (it != delta_records.end())
        eligible = false;
    } else if (controls.linear_wire_patch) {
      auto it = merged.begin();
      for (size_t i = 0; i < base_count && it != merged.end(); ++i) {
        if (it->first < base_key(i)) {
          eligible = false;
          break;
        }
        if (it->first != base_key(i))
          continue;
        auto raw = delta_wire.find(it->first);
        if (raw == delta_wire.end() || raw->second.size() != base_wire[i].size() ||
            it->second.size() != base_value_size(i)) {
          eligible = false;
          break;
        }
        if (controls.patch_updates_only)
          patches.push_back({size_t(base_wire[i].data() - wire.data()), raw->second});
        base_wire[i] = raw->second;
        ++matched;
        ++it;
      }
      if (it != merged.end())
        eligible = false;
    } else {
      for (size_t i = 0; i < base_count; ++i) {
        auto it = merged.find(base_rows[i].key);
        if (it == merged.end())
          continue;
        ++matched;
        auto raw = delta_wire.find(it->first);
        if (raw == delta_wire.end() || raw->second.size() != base_wire[i].size() ||
            it->second.size() != base_value_size(i)) {
          eligible = false;
          break;
        }
      }
    }
    if (eligible && matched == delta_count) {
      phase_clock.stage(RS::Assemble);
      ExtentImage image;
      image.bytes = wire;
      image.header = hdr;
      image.header.reserve_control = Control::make(gen + 1, ExtentState::Building);
      image.header.next_or_redirect = {};
      image.header.sealed_reservation_end = UINT64_MAX;
      std::memcpy(image.bytes.data(), &image.header.reserve_control, 8);
      std::memcpy(image.bytes.data() + extent_redirect_offset(cfg), &image.header.next_or_redirect,
                  8);
      std::memcpy(image.bytes.data() + extent_sealed_end_offset(cfg),
                  &image.header.sealed_reservation_end, 8);
      std::fill(image.bytes.begin() + delta_offset, image.bytes.end(), 0);
      if (cfg.delta_ds12)
        ds12::reset(image, gen + 1, cfg);
      image.index.low = owner.lower();
      image.index.high = owner.upper();
      if (controls.patch_updates_only && controls.omit_native_groups &&
          controls.linear_wire_patch) {
        // image.bytes already contains the unchanged Base bytes.
        for (auto &[offset, bytes] : patches)
          std::memcpy(image.bytes.data() + offset, bytes.data(), bytes.size());
      } else {
        if (!controls.omit_native_groups)
          image.index.groups.reserve(base_count);
        size_t offset = hdr.base_offset;
        for (size_t i = 0; i < base_count; ++i) {
          auto bytes = base_wire[i];
          if (!controls.linear_wire_patch) {
            auto it = delta_wire.find(base_key(i));
            if (it != delta_wire.end())
              bytes = it->second;
          }
          std::memcpy(image.bytes.data() + offset, bytes.data(), bytes.size());
          if (!controls.omit_native_groups) {
            Bound pivot = i ? (controls.move_group_keys ? Bound(std::move(base_rows[i].key))
                                                        : Bound(base_rows[i].key))
                            : owner.lower();
            image.index.groups.push_back(
                {std::move(pivot), uint16_t(offset), uint16_t(bytes.size()), 1});
          }
          offset += bytes.size();
        }
        require(offset == hdr.base_offset + hdr.base_bytes, "reused Base geometry");
      }
      phase_clock.stage(RS::WriteNew);
      auto addr = allocate(image.bytes.size());
      image.index.ref = ExtentRef::compact(addr, gen + 1, hdr.index_bytes, image.bytes.size());
      phase_clock.before_wait();
      co_await io.write(addr, image.bytes.data(), image.bytes.size(), Purpose::Publication);
      phase_clock.after_wait();
      if (stats)
        stats->range_rebuild_image_write_bytes += image.bytes.size();
      fresh.push_back({owner, addr, std::move(image)});
      phase_clock.output(base_count, fresh.back().image.bytes.size());
      phase_clock.reuse();
      reused = true;
      if (stats)
        ++stats->rebuild_geometry_reuses;
    }
  }
  if (!reused && controls.rebuild_from_wire_views && view_mode && unified &&
      (compact_native::kind() == compact_native::Kind::Direct ||
       compact_native::kind() == compact_native::Kind::ShortSep)) {
    phase_clock.stage(RS::Merge);
    std::vector<tree_group::WireRecordView> rows;
    rows.reserve(base_views.size() + delta_records.size());
    auto it = delta_records.begin();
    for (size_t i = 0; i < base_views.size(); ++i) {
      while (it != delta_records.end() && it->first < base_views[i].key) {
        rows.push_back(it->second);
        ++it;
      }
      if (it != delta_records.end() && it->first == base_views[i].key) {
        rows.push_back(it->second);
        ++it;
      } else
        rows.push_back({base_views[i].key, base_views[i].value, base_wire[i]});
    }
    for (; it != delta_records.end(); ++it)
      rows.push_back(it->second);
    require(!rows.empty(), "empty wire-view rebuild");
    phase_clock.stage(RS::Plan);
    auto parts =
        plan_rows(std::span<const tree_group::WireRecordView>(rows), owner, old, gen + 1, cfg);
    for (auto &p : parts) {
      auto part =
          std::span<const tree_group::WireRecordView>(rows).subspan(p.begin, p.end - p.begin);
      ExtentImage image;
      if (part.size() >= 2) {
        image = encode_wire_views(part, p.owner, old, gen + 1, cfg, controls.linear_pos_validation,
                                  controls.flat_trie_builder,
                                  phase_clock.active() ? &phase_clock : nullptr);
        if (stats) {
          ++stats->rebuild_wire_view_builds;
          stats->rebuild_wire_view_records += part.size();
          if (controls.flat_trie_builder)
            ++stats->rebuild_flat_trie_builds;
        }
      } else {
        phase_clock.stage(RS::Prepare);
        std::vector<Record> small;
        for (auto &r : part)
          small.push_back({std::string(r.key), std::string(r.value)});
        auto legacy = encode(small, p.owner, old, gen + 1, cfg);
        require(bool(legacy), "wire-view singleton fallback");
        image = std::move(*legacy);
      }
      phase_clock.stage(RS::WriteNew);
      auto addr = allocate(image.bytes.size());
      image.index.ref =
          ExtentRef::compact(addr, gen + 1, image.header.index_bytes, image.bytes.size());
      if (stats)
        stats->range_rebuild_image_write_bytes += image.bytes.size();
      fresh.push_back({p.owner, addr, std::move(image)});
      phase_clock.output(part.size(), fresh.back().image.bytes.size());
    }
    phase_clock.stage(RS::WriteNew);
    std::vector<tree_group::WriteRequest> writes;
    writes.reserve(fresh.size());
    for (auto &f : fresh)
      writes.push_back(
          {f.address, f.image.bytes.data(), uint32_t(f.image.bytes.size()), Purpose::Publication});
    phase_clock.before_wait();
    co_await io.write_batch(std::move(writes));
    phase_clock.after_wait();
    reused = true; // Wires reused, but geometry was rebuilt; keep its counter separate.
  }
  if (!reused) {
    phase_clock.stage(RS::Merge);
    if (unified)
      for (auto &[key, v] : delta_records)
        merged.emplace(std::string(key), std::string(v.value));
    // Materialize owning records only when geometry-changing fallback needs them.
    if (view_mode) {
      base_rows.reserve(base_views.size());
      for (auto &v : base_views)
        base_rows.push_back({std::string(v.key), std::string(v.value)});
    }
    std::vector<Record> rows;
    if (controls.ordered_merge)
      rows.reserve(base_rows.size() + merged.size());
    if (controls.ordered_merge) {
      auto it = merged.begin();
      for (auto &r : base_rows) {
        while (it != merged.end() && it->first < r.key) {
          rows.push_back({it->first, it->second});
          ++it;
        }
        if (it != merged.end() && it->first == r.key) {
          rows.push_back({it->first, it->second});
          ++it;
        } else
          rows.push_back(std::move(r));
      }
      for (; it != merged.end(); ++it)
        rows.push_back({it->first, it->second});
    } else
      for (auto &[k, v] : merged)
        rows.push_back({k, v});
    require(!rows.empty(), "empty range rebuild");
    phase_clock.stage(RS::Plan);
    auto parts = plan(rows, owner, old, gen + 1, cfg);
    for (auto &p : parts) {
      phase_clock.stage(RS::Prepare);
      auto image =
          encode(std::span(rows).subspan(p.begin, p.end - p.begin), p.owner, old, gen + 1, cfg);
      require(bool(image), "planned range fit");
      phase_clock.stage(RS::WriteNew);
      auto addr = allocate(image->bytes.size());
      image->index.ref =
          cfg.compact_split_only
              ? ExtentRef::compact(addr, gen + 1, image->header.index_bytes, image->bytes.size())
              : ExtentRef::fixed(addr, gen + 1, image->header.index_bytes);
      phase_clock.before_wait();
      co_await io.write(addr, image->bytes.data(), image->bytes.size(), Purpose::Publication);
      phase_clock.after_wait();
      if (stats)
        stats->range_rebuild_image_write_bytes += image->bytes.size();
      fresh.push_back({p.owner, addr, std::move(*image)});
      phase_clock.output(p.end - p.begin, fresh.back().image.bytes.size());
    }
  }
  if (stats && cfg.delta_ds12)
    for (auto &f : fresh) {
      auto ctx = ds12::context(f.image.header, f.image.bytes, cfg);
      auto &v = stats->ds.v;
      ++v[ClientStats::DSStats::Builds];
      v[ClientStats::DSStats::BuildReservedBytes] += ds12::reserved_bytes(cfg.delta_capacity);
      v[ClientStats::DSStats::BuildContextBytes] +=
          ds12::context_bytes(ctx.n, ctx.project.prefix.size(), ctx.project.bits);
      v[ClientStats::DSStats::BuildBoundBytes] += ds12::bound_bytes(ctx.n, ctx.project.bits);
      v[ClientStats::DSStats::BuildNs] += f.image.ds_build_ns;
    }
  if (stats) {
    stats->local_index_rewrites += fresh.size();
    for (auto &f : fresh)
      stats->local_index_write_bytes += f.image.header.index_bytes;
  }
  phase_clock.stage(RS::Publish);
  wall.output_kind = fresh.size() > 1;
  for (size_t retry = 0;; ++retry) {
    phase_clock.before_wait();
    auto published = co_await publish(fresh);
    phase_clock.after_wait();
    if (published)
      break;
    require(retry < 100000, "range publication rebase bound");
    phase_clock.before_wait();
    co_await io.pause();
    phase_clock.after_wait();
  }
  phase_clock.stage(RS::Open);
  uint64_t redirect_expected = sealed_control;
  for (size_t retry = 0;; ++retry) {
    require(retry < 100000, "range redirect retry");
    auto word = redirect_expected;
    if (!controls.reuse_control_words) {
      phase_clock.before_wait();
      word = co_await tree_group::read_word(io, old, Purpose::Publication);
      phase_clock.after_wait();
    }
    require(Control::generation(word) == gen && Control::state(word) == ExtentState::Sealed,
            "range old state");
    phase_clock.before_wait();
    auto observed = co_await io.cas(
        old, word,
        extent_control_make(cfg, gen, ExtentState::Redirect, extent_control_tail(cfg, word),
                            cfg.delta_ds12 ? ds12::Control::count(word) : 0),
        Purpose::Publication);
    phase_clock.after_wait();
    if (observed == word)
      break;
    redirect_expected = observed; // A failed full-word CAS is also a fresh observation.
  }
  for (auto &f : fresh) {
    uint64_t open_expected = f.image.header.reserve_control;
    for (size_t retry = 0;; ++retry) {
      require(retry < 100000, "range open retry");
      auto word = open_expected;
      if (!controls.reuse_control_words) {
        phase_clock.before_wait();
        word = co_await tree_group::read_word(io, f.address, Purpose::Publication);
        phase_clock.after_wait();
      }
      require(Control::generation(word) == gen + 1 && Control::state(word) == ExtentState::Building,
              "range fresh state");
      // Reservations against BUILDING were rejected; clear their tail.
      phase_clock.before_wait();
      auto observed =
          co_await io.cas(f.address, word, extent_control_make(cfg, gen + 1, ExtentState::Open),
                          Purpose::Publication);
      phase_clock.after_wait();
      if (observed == word)
        break;
      open_expected = observed;
    }
  }
  if (stats) {
    ++stats->extent_reference_updates;
    if (fresh.size() > 1)
      ++stats->extent_splits;
    else
      ++stats->ordinary_rebuilds;
  }
  phase_clock.stage(RS::Cleanup);
  wall.complete = true;
  co_return true;
}
} // namespace index_bench::tree_extent::sibling_range
