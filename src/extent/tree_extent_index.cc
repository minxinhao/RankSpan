#include "routing/range_entry_client.h"
static_assert(index_bench::range_entry::WireKind == 2);
#include "extent/tree_extent_index.h"
#include "replica/dpu_scan_corpus.h"
#include "routing/sibling_range_index.h"
#include <algorithm>
#include <chrono>
#include <functional>
#include <set>

namespace index_bench::tree_extent {
namespace {
size_t prefix_group(const std::vector<LocalGroup> &groups, uint32_t offset) {
  auto it = std::upper_bound(groups.begin(), groups.end(), offset,
                             [](uint32_t p, const LocalGroup &g) { return p < g.payload_offset; });
  require(it != groups.begin(), "prefix anchor before Base");
  return size_t(it - groups.begin() - 1);
}
using DiagnosticClock = std::chrono::steady_clock;
uint64_t diagnostic_elapsed_ns(DiagnosticClock::time_point begin) {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(DiagnosticClock::now() - begin)
      .count();
}
uint64_t diagnostic_mix(uint64_t value) {
  value += 0x9e3779b97f4a7c15ULL;
  value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9ULL;
  value = (value ^ (value >> 27)) * 0x94d049bb133111ebULL;
  return value ^ (value >> 31);
}
void record_control_delta(ClientStats &stats, ControlReason reason, const IoStats &before,
                          const IoStats &after) {
  auto &cost = stats.control_reason[size_t(reason)];
  ++cost.events;
  for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
    auto &dst = cost.by_purpose[p];
    const auto &a = after.by[p], &b = before.by[p];
    dst.reads += a.reads - b.reads;
    dst.writes += a.writes - b.writes;
    dst.atomics += a.atomics - b.atomics;
    dst.read_bytes += a.read_bytes - b.read_bytes;
    dst.write_bytes += a.write_bytes - b.write_bytes;
    dst.completions += a.completions - b.completions;
    dst.stages += a.stages - b.stages;
  }
}
} // namespace
Index::Index(Options o, std::vector<std::vector<ArenaRegion>> regions)
    : options([&] {
        if (o.layout.art8_mode)
          o.bounded_base_meta = true;
        return o;
      }()),
      cache(o.upper_cache_content_bytes, o.directory_cache_content_bytes, o.layout.upper_page_bytes,
            o.cache_upper, o.cache_directory, nullptr, o.upper_admission_policy,
            o.bounded_base_meta || o.layout.art8_mode),
      upper(o.layout, cache, !o.art_ra && o.cache_upper ? o.upper_cache_content_bytes : 0,
            o.art_ra ? RouteCacheMode::PrefixSlot : o.route_cache_mode),
      source_regions(std::move(regions)) {
  options.layout.validate();
  require(o.art_ra || o.route_cache_mode == RouteCacheMode::PrefixSlot ||
              (o.layout.art8_mode && o.layout.prefix_owned && std::getenv("DMINDEX_RANGE_ENTRY") &&
               std::string_view(std::getenv("DMINDEX_RANGE_ENTRY")) == "1"),
          "prefix-slot-array requires ART-RBD range entry");
  if (const char *e = std::getenv("DMINDEX_META_VALIDATE"))
    meta_validate_diagnostic = std::string_view(e) == "1";
  if (!o.art_ra && o.layout.art8_mode) {
    const char *e = std::getenv("DMINDEX_BASE_META_DIRECT");
    if (e && std::string_view(e) == "1") {
      uint64_t estimated = 2368;
      if (const char *v = std::getenv("DMINDEX_META_ESTIMATED_OBJECT_BYTES")) {
        char *end = nullptr;
        auto parsed = std::strtoull(v, &end, 10);
        require(*v && end && !*end && parsed > 0 && parsed <= (1ULL << 30),
                "invalid meta object estimate");
        estimated = parsed;
      }
      direct_meta = std::make_unique<DirectMetaCache>(
          o.cache_directory ? o.directory_cache_content_bytes : 0, estimated);
    }
  }

  require(o.layout.art8_mode <= 2 &&
              (!o.layout.art8_mode || (o.layout.prefix_owned && o.layout.art_upper)),
          "ART8 mode/config");
  require(
      ((std::getenv("DMINDEX_CACHE_CAPACITY_DIAG") && o.cache_content_bytes <= (8ULL << 30)) ||
       o.cache_content_bytes == (100ULL << 20) ||
       (o.layout.prefix_owned &&
        (o.cache_content_bytes == (200ULL << 20) || o.cache_content_bytes == (300ULL << 20)))) &&
          o.upper_cache_content_bytes > 0 && o.upper_cache_content_bytes <= o.cache_content_bytes &&
          o.directory_cache_content_bytes <= o.cache_content_bytes &&
          o.upper_cache_content_bytes + o.directory_cache_content_bytes == o.cache_content_bytes &&
          o.upper_admission_policy == UpperAdmissionPolicy::All &&
          o.delta_read_mode == DeltaReadMode::Exact,
      "Tree-Extent C100 or prefix C200/C300 Upper+Directory/Exact profile");
  require(!source_regions.empty() && options.wait_timeout_ms, "invalid source/timeout");
  require((!options.diagnostic_timing || options.diagnostic_branches) &&
              options.diagnostic_sample_log2 <= 20,
          "invalid diagnostic configuration");
  std::map<uint8_t, std::vector<std::pair<uint64_t, uint64_t>>> intervals;
  for (const auto &source : source_regions) {
    require(!source.empty(), "empty source arena");
    for (auto &r : source) {
      require(r.begin.p_addr % (options.layout.compact_split_only ? ExtentRef::kAllocationUnit
                                                                  : options.layout.extent_bytes) ==
                      0 &&
                  r.bytes >= options.layout.extent_bytes + options.layout.upper_page_bytes,
              "source arena alignment/capacity");
      auto end = add(r.begin, r.bytes);
      intervals[r.begin.mem_id].push_back({uint64_t(r.begin.p_addr), uint64_t(end.p_addr)});
      auto [it, inserted] = arena_bases_.emplace(uint8_t(r.begin.mem_id), uint64_t(r.begin.p_addr));
      if (!inserted)
        it->second = std::min(it->second, uint64_t(r.begin.p_addr));
    }
    arenas.push_back(std::make_unique<SourceArena>(source));
  }
  for (auto &[mn, ranges] : intervals) {
    (void)mn;
    std::sort(ranges.begin(), ranges.end());
    for (size_t i = 1; i < ranges.size(); ++i)
      require(ranges[i - 1].second <= ranges[i].first, "overlapping source arenas");
  }
  if (options.art_ra) {
    const auto layout = ra_layout();
    layout.validate();
    require(options.layout.base_capacity_bytes && options.layout.group_target_records == 1,
            "ART-RA requires explicit Base capacity and G1");
    const auto route = options.cache_upper ? options.upper_cache_content_bytes : 0;
    auto meta = options.cache_directory ? options.directory_cache_content_bytes : 0;
    if (std::getenv("DMINDEX_ART_RA_DPU_BASE_RANK_CREDIT")) {
      constexpr auto charge = DpaRankCreditReserveBytes;
      require(meta > charge, "Rank credit must fit in the ART-RA Meta budget");
      meta -= charge;
      std::cout << "art_ra_rank_credit_budget reserved_B=" << charge << " meta_B=" << meta << '\n';
    }
    const char *reclaim = std::getenv("DMINDEX_ART_RA_META_RECLAIM");
    require(!reclaim || std::string_view(reclaim) == "0" || std::string_view(reclaim) == "1",
            "ART-RA Meta reclaim option");
    const char *reuse = std::getenv("DMINDEX_ART_RA_REUSE_BUILT_META");
    require(!reuse || std::string_view(reuse) == "0" || std::string_view(reuse) == "1",
            "ART-RA generated Meta option");
    const char *refine = std::getenv("DMINDEX_ART_RA_DS_READ_REFINE");
    require(!refine || std::string_view(refine) == "0" || std::string_view(refine) == "1",
            "ART-RA read refinement option");
    const bool read_refine = refine && std::string_view(refine) == "1";
    require(!read_refine || (layout.ds && !layout.base_relative_ds && !layout.calibrated_ds),
            "ART-RA read refinement needs global DS");
    ra_cache = std::make_unique<art_ra::ReadCaches>(
        route / 64, route, meta / 480, meta, layout.codec,
        (!reclaim || std::string_view(reclaim) == "1"), (!reuse || std::string_view(reuse) == "1"),
        read_refine, options.art_ra_meta_ways);
    if (const char *cap = std::getenv("DMINDEX_ART_RA_D2_TOTAL_MIB")) {
      const auto m = std::stoul(cap);
      require(m > 0 && m <= 8192 && options.layout.delta_ds12 &&
                  options.art_ra_ds_entry_bytes == 2 && options.cache_directory && !read_refine &&
                  std::getenv("DMINDEX_ART_RA_DS_PREFIX_CACHE") &&
                  std::string_view(std::getenv("DMINDEX_ART_RA_DS_PREFIX_CACHE")) == "1",
              "D2 CN budget contract");
      ra_cache->enable_d2_budget(m << 20);
    }
  }
  require(source_regions.size() * uint64_t(options.layout.delta_capacity) <
              UINT32_MAX - options.layout.delta_capacity,
          "open-tail in-flight bound");
}
void Index::prepare_extent_ownership_index_quiescent() {
  if (!options.layout.compact_split_only || compact_extent_ownership_ready_)
    return;
  require(read_phase(), "compact ownership index requires joined read-only phase");
  compact_extent_intervals_.clear();
  compact_extent_ownership_entries_ = 0;
  for (const auto &arena : arenas)
    for (const auto &record : arena->manifest())
      if (record.kind == AllocationKind::Extent) {
        require(record.addr.p_addr <= UINT64_MAX - record.bytes,
                "compact Extent manifest interval overflow");
        compact_extent_intervals_[record.addr.mem_id].push_back(
            {record.addr.p_addr, record.addr.p_addr + record.bytes});
        ++compact_extent_ownership_entries_;
      }
  require(compact_extent_ownership_entries_ > 0, "empty compact Extent ownership index");
  for (auto &[mn, intervals] : compact_extent_intervals_) {
    (void)mn;
    std::sort(intervals.begin(), intervals.end());
    for (size_t i = 1; i < intervals.size(); ++i)
      require(intervals[i - 1].second <= intervals[i].first,
              "overlapping compact Extent allocations");
  }
  compact_extent_ownership_ready_ = true;
}
r_addr Index::extent_of(r_addr a) const {
  if (options.layout.compact_split_only) {
    require(compact_extent_ownership_ready_, "compact Extent ownership index not prepared");
    auto found = compact_extent_intervals_.find(a.mem_id);
    require(found != compact_extent_intervals_.end(),
            "compact Extent MN absent from ownership index");
    const auto &intervals = found->second;
    auto it = std::upper_bound(
        intervals.begin(), intervals.end(), uint64_t(a.p_addr),
        [](uint64_t address, const auto &interval) { return address < interval.first; });
    require(it != intervals.begin(), "address precedes compact Extent ownership index");
    --it;
    require(a.p_addr >= it->first && a.p_addr < it->second,
            "address outside compact Extent ownership intervals");
    return address(a.mem_id, it->first);
  }
  auto it = arena_bases_.find(a.mem_id);
  require(it != arena_bases_.end() && a.p_addr >= it->second, "unknown Group MN/arena");
  auto base = address(a.mem_id, it->second + (a.p_addr - it->second) / options.layout.extent_bytes *
                                                 options.layout.extent_bytes);
  bool owned = false;
  for (auto &source : source_regions)
    for (auto &r : source)
      if (r.begin.mem_id == base.mem_id && base.p_addr >= r.begin.p_addr &&
          base.p_addr - r.begin.p_addr <= r.bytes &&
          options.layout.extent_bytes <= r.bytes - (base.p_addr - r.begin.p_addr))
        owned = true;
  require(owned, "Group points outside complete arena Extent");
  return base;
}
art_ra::ExtentLayout Index::ra_layout() const {
  static const std::string configured_mode = [] {
    const char *p = std::getenv("DMINDEX_ART_RA_DS_COORDINATE");
    const std::string value = p ? p : "";
    require(value.empty() || value == "global" || value == "base-relative" ||
                value == "base-calibrated" || value == "base-cell",
            "ART-RA DS coordinate mode");
    return value;
  }();
  const auto entry_bytes = options.art_ra_ds_entry_bytes ? options.art_ra_ds_entry_bytes : 2U;
  const std::string_view mode =
      configured_mode.empty()
          ? (options.layout.delta_ds12 && entry_bytes == 2 ? "base-relative" : "global")
          : std::string_view(configured_mode);
  enum class DsTagFormat { None, Fingerprint, NewKeyBit };
  static const auto tag_format = [] {
    const auto *flag = std::getenv("DMINDEX_ART_RA_DS_FINGERPRINT");
    if (!flag)
      return DsTagFormat::None;
    const std::string_view value(flag);
    require(value == "write" || value == "clip" || value == "new-key-bit",
            "ART-RA DS membership tag mode");
    const auto *prefix = std::getenv("DMINDEX_ART_RA_DS_PREFIX_CACHE");
    const auto *dpu = std::getenv("DMINDEX_ART_RA_DPU_HOST");
    const auto env_is = [](const char *name, std::string_view expected) {
      const auto *actual = std::getenv(name);
      return actual && actual == expected;
    };
    const bool ordered_sidecar = value == "new-key-bit" &&
                                 env_is("DMINDEX_ART_RA_DPU_ORDERED_DELTA", "1") &&
                                 env_is("DMINDEX_ART_RA_DPU_ORDERED_DELTA_DS", "live") &&
                                 env_is("DMINDEX_ART_RA_DPU_ORDERED_DELTA_ARM_DDR", "1");
    // A compressed Base-only view never supplies Delta descriptors or record bodies.
    const bool base_only = value == "new-key-bit" && env_is("DMINDEX_ART_RA_DPU_BASE_VIEW", "1") &&
                           env_is("DMINDEX_ART_RA_DPU_LZ4_BASE", "1") &&
                           !std::getenv("DMINDEX_ART_RA_DPU_PREFILL") &&
                           !std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA") &&
                           !std::getenv("DMINDEX_ART_RA_DPU_DELTA_MIN_SAVING");
    const bool checked_cache = prefix && std::string_view(prefix) == "1" &&
                               value == "new-key-bit" &&
                               std::getenv("DMINDEX_ART_RA_D2_TOTAL_MIB") &&
                               !std::getenv("DMINDEX_ART_RA_DPU_OVERLAP_CONTROL");
    require(prefix && (std::string_view(prefix) == "0" || checked_cache) &&
                ((!dpu || !*dpu) || base_only || ordered_sidecar),
            "ART-RA DS membership tags require live MN descriptors or a tagged ordered sidecar");
    return value == "new-key-bit" ? DsTagFormat::NewKeyBit : DsTagFormat::Fingerprint;
  }();
  return {options.layout.delta_capacity,
          options.layout.delta_ds12,
          compact_native::kind(),
          uint32_t(source_regions.size()),
          mode == "base-relative" || mode == "base-cell",
          mode == "base-calibrated",
          mode == "base-cell",
          options.layout.delta_ds12 && entry_bytes == 2,
          options.art_ra_residual_pos,
          tag_format == DsTagFormat::Fingerprint,
          tag_format == DsTagFormat::NewKeyBit};
}

void Index::attach_existing_root(r_addr root) {
  bool owned = false;
  for (const auto &source : source_regions)
    for (const auto &region : source)
      if (region.begin.mem_id == root.mem_id && root.p_addr >= region.begin.p_addr &&
          root.p_addr - region.begin.p_addr <= region.bytes &&
          (options.art_ra ? 8 : options.layout.upper_page_bytes) <=
              region.bytes - (root.p_addr - region.begin.p_addr))
        owned = true;
  require(owned && !read_phase(), "published Upper root outside source plan/phase");
  if (options.art_ra) {
    require(ra_root_ == r_addr::Null() && root != r_addr::Null() && root.p_addr % 8 == 0,
            "invalid ART-RA root");
    ra_root_ = root;
  } else {
    upper.attach_existing_root(root);
  }
}

task<> Index::validate_attached_root(Io &io) {
  if (!options.art_ra) {
    co_await upper.validate_attached_root(io);
    co_return;
  }
  const art_ra::Slot root{co_await tree_group::read_word(io, ra_root_, Purpose::Upper)};
  require(root.raw && !root.frozen() && !root.is_extent(), "invalid published ART-RA root");
}

task<> Index::initialize(Io &io) {
  require(root() == r_addr::Null(), "Index already initialized/attached");
  if (options.art_ra) {
    auto &arena = *arenas.front();
    const auto at = arena.allocate(8, 8, tree_group::AllocationKind::UpperPage);
    co_await tree_group::write_word(io, at, 0, Purpose::Upper);
    art_ra::Writer writer(io, arena, at, ra_layout(), options.layout.base_capacity_bytes);
    co_await writer.initialize();
    attach_existing_root(at);
    co_return;
  }
  if (range_node::enabled()) {
    require(options.layout.art8_mode == 1 && options.layout.prefix_owned,
            "range-entry currently Locked ART facade only");
    auto root = co_await range_node::EntryClient::initialize(io, *arenas.front(), options.layout);
    upper.attach_existing_root(art8::remote(root));
    co_return;
  }
  if (sibling_range::enabled()) {
    require(options.layout.art8_mode && options.layout.prefix_owned,
            "sibling variant requires ART8 facade");
    auto root = co_await sibling_range::RangeClient::initialize(
        io, *arenas.front(), options.layout,
        options.layout.art8_mode == 1 ? art8::UpdateMode::Locked : art8::UpdateMode::EntryFreeze);
    upper.attach_existing_root(art8::remote(root));
    co_return;
  }

  uint64_t allocation_bytes = options.layout.extent_bytes;
  if (options.layout.compact_split_only) {
    auto probe =
        options.layout.prefix_owned
            ? encode_prefix_extent({}, "", false, address(0, 8), 1, options.layout)
            : encode_extent({}, std::nullopt, std::nullopt, address(0, 8), {}, 1, options.layout);
    require(bool(probe), "empty compact seed layout probe");
    allocation_bytes = probe->bytes.size();
  }
  auto a = arenas.front()->allocate(allocation_bytes, options.layout.art8_mode ? 64
                                                      : options.layout.compact_split_only
                                                          ? ExtentRef::kAllocationUnit
                                                          : options.layout.extent_bytes);
  auto image = options.layout.prefix_owned
                   ? encode_prefix_extent({}, "", false, a, 1, options.layout)
                   : encode_extent({}, std::nullopt, std::nullopt, a, {}, 1, options.layout);
  require(bool(image), "empty seed layout");
  co_await io.write(a, image->bytes.data(), image->bytes.size(), Purpose::Publication);
  co_await upper.initialize(io, *arenas.front(), image->index.ref);
  auto expected = Control::make(1, ExtentState::Building);
  auto observed =
      co_await io.cas(a, expected, Control::make(1, ExtentState::Open), Purpose::Publication);
  require(observed == expected, "seed first OPEN failed");
  (void)cache.fill_directory(std::move(image->index), DirectoryUse::Rebuild);
}
void Client::check_deadline(std::chrono::steady_clock::time_point begin, const char *reason) {
  require(std::chrono::steady_clock::now() - begin <
              std::chrono::milliseconds(index_.options.wait_timeout_ms),
          reason);
}
task<std::shared_ptr<const base_route::Packed>> Client::packed_locator(const Context &c) {
  require(index_.read_phase() && index_.options.base_route_kind,
          "packed locator requires a frozen Base and selected codec");
  const auto id = std::make_pair(addr_raw(c.addr), Control::generation(c.header.reserve_control));
  std::shared_ptr<const base_route::Packed> table;
  {
    std::lock_guard lock(index_.prefix_mutex);
    auto it = index_.base_tables.find(id);
    if (it != index_.base_tables.end())
      table = it->second;
  }
  if (!table) {
    Bytes wire(c.header.base_bytes);
    if (!wire.empty())
      co_await io_.read(add(c.addr, c.header.base_offset), wire.data(), wire.size(), Purpose::Base);
    auto start = DiagnosticClock::now();
    auto records = parse_records(wire);
    std::vector<prefix_hash::Input> input;
    uint32_t offset = c.header.base_offset;
    for (const auto &r : records) {
      input.push_back({r.key, offset});
      RecordHeader h;
      std::memcpy(&h, wire.data() + offset - c.header.base_offset, sizeof(h));
      offset += h.total_bytes;
    }
    auto built = std::make_shared<base_route::Packed>(
        input, c.header.base_offset + c.header.base_bytes, *index_.options.base_route_kind);
    ++prefix_stats.builds;
    prefix_stats.build_bytes += wire.size();
    prefix_stats.build_ns += diagnostic_elapsed_ns(start);
    std::lock_guard lock(index_.prefix_mutex);
    table = index_.base_tables.emplace(id, std::move(built)).first->second;
  }
  co_return table;
}
task<prefix_hash::Anchor> Client::prefix_anchor(const Context &c, std::string_view key) {
  require(index_.read_phase(), "prefix cache requires joined read-only phase");
  if (index_.options.base_route_kind) {
    auto table = co_await packed_locator(c);
    auto r = table->route(key);
    ++prefix_stats.calls;
    prefix_stats.probes += r.probes;
    co_return prefix_hash::Anchor{r.byte_lo, 0, r.probes};
  }
  const auto id = std::make_pair(addr_raw(c.addr), Control::generation(c.header.reserve_control));
  std::shared_ptr<const prefix_hash::RouteVariants> table;
  {
    std::lock_guard lock(index_.prefix_mutex);
    auto it = index_.prefix_tables.find(id);
    if (it != index_.prefix_tables.end())
      table = it->second;
  }
  if (!table) {
    // Demand build from actual remote Base, charged to actual Base I/O.
    // The temporary records and byte buffer are released before routing.
    Bytes wire(c.header.base_bytes);
    if (!wire.empty())
      co_await io_.read(add(c.addr, c.header.base_offset), wire.data(), wire.size(), Purpose::Base);
    auto begin = DiagnosticClock::now();
    auto records = parse_records(wire);
    std::vector<prefix_hash::Input> input;
    uint32_t offset = c.header.base_offset;
    for (const auto &r : records) {
      input.push_back({r.key, offset});
      RecordHeader h;
      std::memcpy(&h, wire.data() + offset - c.header.base_offset, sizeof(h));
      offset += h.total_bytes;
    }
    auto built = std::make_shared<prefix_hash::RouteVariants>(
        input, c.header.base_offset + c.header.base_bytes, index_.options.prefix_route_kind);
    ++prefix_stats.builds;
    prefix_stats.build_bytes += wire.size();
    prefix_stats.build_ns += diagnostic_elapsed_ns(begin);
    std::lock_guard lock(index_.prefix_mutex);
    table = index_.prefix_tables.emplace(id, std::move(built)).first->second;
  }
  auto anchor = table->route(key);
  ++prefix_stats.calls;
  prefix_stats.probes += anchor.probes;
  co_return anchor;
}
std::vector<Record> Client::parse_records(std::span<const uint8_t> bytes, uint32_t expected) {
  std::vector<Record> out;
  size_t offset = 0;
  while (offset < bytes.size()) {
    require(bytes.size() - offset >= 12, "record prefix truncated");
    RecordHeader h;
    std::memcpy(&h, bytes.data() + offset, 12);
    require(valid_record_size(h, bytes.size() - offset), "record length invalid");
    auto r = decode_record(bytes.subspan(offset, h.total_bytes));
    require(bool(r), "record CRC invalid");
    out.push_back(std::move(*r));
    offset += h.total_bytes;
  }
  require(expected == UINT32_MAX || out.size() == expected, "Base record count mismatch");
  return out;
}
task<> Client::wait_state(r_addr a, uint32_t gen) {
  auto begin = std::chrono::steady_clock::now();
  for (;;) {
    auto c = co_await read_word(io_, a);
    require(Control::generation(c) == gen, "same-address generation drift");
    if (Control::state(c) == ExtentState::Open || Control::state(c) == ExtentState::Redirect)
      co_return;
    ++stats.state_waits;
    check_deadline(begin, "waiting for Extent state timed out");
    co_await io_.pause();
  }
}
task<bool> Client::seal(r_addr a, uint32_t gen, uint32_t T, bool early) {
  const bool diagnostic = index_.options.diagnostic_branches;
  auto begin = std::chrono::steady_clock::now();
  for (;;) {
    IoStats read_before{};
    if (diagnostic)
      read_before = io_.stats;
    auto old = co_await read_word(io_, a);
    if (diagnostic)
      record_control_delta(stats, ControlReason::SealRead, read_before, io_.stats);
    require(Control::generation(old) == gen, "seal generation mismatch");
    if (Control::state(old) != ExtentState::Open)
      co_return false;
    if (early) {
      if (Control::tail(old) > index_.options.layout.delta_capacity)
        co_return false;
      T = Control::tail(old);
    }
    require(T <= index_.options.layout.delta_capacity, "seal T out of range");
    auto desired = Control::make(gen, ExtentState::Sealed, Control::tail(old));
    IoStats cas_before{};
    if (diagnostic)
      cas_before = io_.stats;
    const auto observed = co_await io_.cas(a, old, desired, Purpose::Publication);
    if (diagnostic)
      record_control_delta(stats, ControlReason::SealCas, cas_before, io_.stats);
    if (observed == old) {
      // Only this CAS winner publishes T. Sentinel remains until this write
      // completes; T denotes reservations, never implies their writes
      // completed.
      IoStats boundary_before{};
      if (diagnostic)
        boundary_before = io_.stats;
      co_await write_word(io_, add(a, offsetof(ExtentHeader, sealed_reservation_end)), T);
      if (diagnostic)
        record_control_delta(stats, ControlReason::SealBoundaryWrite, boundary_before, io_.stats);
      if (early)
        ++stats.early_seals;
      co_return true;
    }
    check_deadline(begin, "seal CAS timed out");
    co_await io_.pause();
  }
}
task<std::vector<Record>> Client::wait_delta(r_addr a, uint32_t delta_offset, uint32_t T,
                                             std::span<const uint8_t> snapshot) {
  require(snapshot.size() == T, "Delta snapshot/T mismatch");
  std::vector<Record> out;
  uint32_t cursor = 0;
  auto begin = std::chrono::steady_clock::now();
  while (cursor < T) {
    require(T - cursor >= 12, "sealed T cuts record header");
    RecordHeader snapshot_header{};
    std::memcpy(&snapshot_header, snapshot.data() + cursor, sizeof(snapshot_header));
    if (valid_record_size(snapshot_header, T - cursor)) {
      auto bytes = snapshot.subspan(cursor, snapshot_header.total_bytes);
      auto record = decode_record(bytes);
      if (record) {
        ++stats.rebuild_snapshot_accepted_records;
        stats.rebuild_snapshot_accepted_bytes += bytes.size();
        out.push_back(std::move(*record));
        cursor += bytes.size();
        continue;
      }
    }
    ++stats.rebuild_snapshot_invalid_positions;
    ++stats.rebuild_targeted_unique_records;
    auto addr = add(a, delta_offset + cursor);
    for (;;) {
      RecordHeader h{};
      co_await io_.read(addr, &h, sizeof(h), Purpose::Delta);
      ++stats.rebuild_targeted_header_reads;
      stats.rebuild_targeted_header_read_bytes += sizeof(h);
      if (valid_record_size(h, T - cursor)) {
        Bytes bytes(h.total_bytes);
        co_await io_.read(addr, bytes.data(), bytes.size(), Purpose::Delta);
        ++stats.rebuild_targeted_full_reads;
        stats.rebuild_targeted_full_read_bytes += bytes.size();
        // The complete targeted image remains authoritative. Never combine
        // fields from its earlier 12-byte probe with this later DMA image.
        auto r = decode_record(bytes);
        if (r) {
          out.push_back(std::move(*r));
          cursor += bytes.size();
          break;
        }
      }
      ++stats.rebuild_targeted_retry_rounds;
      ++stats.rebuild_targeted_crc_waits;
      ++stats.crc_waits;
      check_deadline(begin, "record at sealed reservation prefix never completed");
      co_await io_.pause();
    }
  }
  require(cursor == T, "Delta cursor did not end at T");
  co_return out;
}
task<> Client::write_fresh(r_addr a, const ExtentImage &p) {
  co_await io_.write(a, p.bytes.data(), p.bytes.size(), Purpose::Publication);
  // WRITE completion is the publication prerequisite. Full readback is an
  // optional test diagnostic, not part of normal Load/rebuild performance.
  if (index_.options.verify_fresh_extent_readback) {
    Bytes verify(p.bytes.size());
    co_await io_.read(a, verify.data(), verify.size(), Purpose::Publication);
    require(verify == p.bytes, "fresh Extent readback differs");
    ++stats.fresh_readbacks;
    stats.fresh_readback_bytes += p.bytes.size();
  }
}
task<> Client::open_fresh(r_addr a, uint32_t gen) {
  const bool diagnostic = index_.options.diagnostic_branches;
  auto begin = std::chrono::steady_clock::now();
  for (;;) {
    IoStats read_before{};
    if (diagnostic)
      read_before = io_.stats;
    auto old = co_await read_word(io_, a);
    if (diagnostic)
      record_control_delta(stats, ControlReason::OpenFreshRead, read_before, io_.stats);
    require(Control::generation(old) == gen && Control::state(old) == ExtentState::Building,
            "not unique first OPEN");
    // A racing BUILDING MFAA can have incremented tail without a WRITE.
    // Full-word CAS orders with it, discards only BUILDING fake reservations,
    // and is the ONLY operation that initializes this object's OPEN tail.
    IoStats cas_before{};
    if (diagnostic)
      cas_before = io_.stats;
    const auto observed =
        co_await io_.cas(a, old, Control::make(gen, ExtentState::Open, 0), Purpose::Publication);
    if (diagnostic)
      record_control_delta(stats, ControlReason::OpenFreshCas, cas_before, io_.stats);
    if (observed == old)
      co_return;
    check_deadline(begin, "first OPEN CAS timed out");
    co_await io_.pause();
  }
}
task<> Client::rebuild(ExtentRef old_ref) {
  ++stats.rebuilds;
  const r_addr old_addr = old_ref.extent_addr;
  const uint32_t gen = old_ref.generation;
  const bool diagnostic = index_.options.diagnostic_branches;
  const uint64_t event_sequence = diagnostic ? diagnostic_rebuild_sequence_++ : 0;
  const uint64_t sample_mask = (uint64_t{1} << index_.options.diagnostic_sample_log2) - 1;
  const bool sampled = index_.options.diagnostic_timing &&
                       !(diagnostic_mix(index_.options.diagnostic_seed ^ 0x72656275696c64ULL ^
                                        (uint64_t(source_) << 32) ^ event_sequence) &
                         sample_mask);
  if (diagnostic)
    ++stats.diagnostic_rebuild_events;
  if (sampled)
    ++stats.diagnostic_rebuild_samples;
  const auto event_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
  IoStats io_before{};
  if (diagnostic)
    io_before = io_.stats;
  const uint64_t arena_bytes_before = arena_.allocated_bytes;
  const uint64_t arena_allocations_before = arena_.allocations;
  uint64_t wait_delta_await_ns = 0, local_merge_partition_ns = 0, write_fresh_await_ns = 0,
           upper_publish_await_ns = 0;
  const auto &cfg = index_.options.layout;
  Bytes old(old_ref.allocation_bytes(cfg.extent_bytes));
  co_await io_.read(old_addr, old.data(), old.size(), Purpose::Publication);
  auto header = decode_extent_header(old, cfg);
  require(Control::state(header.reserve_control) == ExtentState::Sealed &&
              Control::generation(header.reserve_control) == gen &&
              header.sealed_reservation_end <= cfg.delta_capacity &&
              old_ref.index_bytes() == header.index_bytes &&
              old_ref.allocation_bytes(cfg.extent_bytes) == extent_allocation_bytes(header, cfg),
          "rebuild without published T");
  Bound low = decode_bound(old, header.low_fence, 64 + sizeof(GroupDirEntry) * header.group_count),
        high =
            decode_bound(old, header.high_fence, 64 + sizeof(GroupDirEntry) * header.group_count);
  auto base = parse_records(std::span(old).subspan(header.base_offset, header.base_bytes));
  const auto delta_offset = extent_delta_offset(header, cfg);
  const auto wait_delta_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
  auto delta = co_await wait_delta(
      old_addr, delta_offset, header.sealed_reservation_end,
      std::span<const uint8_t>(old).subspan(delta_offset, header.sealed_reservation_end));
  if (sampled)
    wait_delta_await_ns = diagnostic_elapsed_ns(wait_delta_begin);
  const auto local_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
  std::map<std::string, std::string> merged;
  for (auto &r : base)
    merged[r.key] = r.value;
  for (auto &r : delta) {
    require(at_or_after(r.key, low) && below(r.key, high), "Delta key outside owner");
    merged[r.key] = r.value;
  }
  std::vector<Record> records;
  for (auto &[k, v] : merged)
    records.push_back({k, v});
  auto old_index = decode_extent_index(old, old_addr, cfg);
  require(gen < Control::kMaxGeneration, "generation exhausted");
  struct Part {
    size_t begin, end;
    Bound low, high;
    r_addr addr;
    uint32_t allocation_bytes = 0;
  };
  std::vector<Part> parts;
  std::function<void(size_t, size_t, Bound, Bound, bool)> partition =
      [&](size_t b, size_t e, Bound l, Bound h, bool force_split) {
        auto image =
            encode_extent(std::span(records).subspan(b, e - b), l, h, old_addr, {}, gen + 1, cfg);
        if (image && !force_split) {
          parts.push_back({b, e, std::move(l), std::move(h), {}, uint32_t(image->bytes.size())});
          return;
        }
        require(e - b > 1, force_split ? "split-only maintenance needs two distinct keys"
                                       : "single record cannot fit Base/fences");
        size_t m = b + (e - b) / 2;
        Bound mid = records[m].key;
        partition(b, m, l, mid, false);
        partition(m, e, mid, h, false);
      };
  partition(0, records.size(), low, high, cfg.compact_split_only && !cfg.compact_allow_rebuild);
  if (sampled)
    local_merge_partition_ns = diagnostic_elapsed_ns(local_begin);
  if (parts.size() > 1)
    ++stats.extent_splits;
  else
    ++stats.ordinary_rebuilds;
  require(!cfg.compact_split_only || cfg.compact_allow_rebuild || parts.size() > 1,
          "compact maintenance produced an ordinary replacement");
  for (auto &p : parts)
    p.addr = arena_.allocate(p.allocation_bytes, cfg.compact_split_only ? ExtentRef::kAllocationUnit
                                                                        : cfg.extent_bytes);
  std::vector<UpperEntry> fresh;
  for (size_t i = 0; i < parts.size(); ++i) {
    auto &p = parts[i];
    auto image = encode_extent(
        std::span(records).subspan(p.begin, p.end - p.begin), p.low, p.high, p.addr,
        i + 1 < parts.size() ? parts[i + 1].addr : header.next_or_redirect, gen + 1, cfg);
    require(bool(image), "rebuild partition no longer fits");
    const auto write_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
    co_await write_fresh(p.addr, *image);
    if (sampled)
      write_fresh_await_ns += diagnostic_elapsed_ns(write_begin);
    fresh.push_back({p.low, image->index.ref, {}});
    ++stats.local_index_rewrites;
    require(image->bytes.size() == p.allocation_bytes,
            "partition allocation geometry changed after addressing");
    stats.local_index_write_bytes += image->index.ref.index_bytes();
  }
  // One Upper entry per Extent, never per Group. Publish split boundaries
  // right-to-left before replacing the old lower-pivot reference. A normal
  // rebuild has one part and performs exactly one conditional replacement.
  // All fresh objects stay BUILDING until every boundary and old redirect is
  // visible: delayed old/new writer tokens cannot reserve outside their owner.
  require(!fresh.empty() && fresh.front().pivot == low, "Extent lower boundary changed");
  for (size_t i = 1; i < fresh.size(); ++i)
    require(less(fresh[i - 1].pivot, fresh[i].pivot),
            "fresh pivot publication order is not strict");
  for (auto cursor = fresh.rbegin(); cursor != fresh.rend(); ++cursor) {
    const auto &e = *cursor;
    const auto upper_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
    require(co_await index_.upper.upsert(
                io_, arena_, e.pivot, e.ref,
                e.pivot == low ? std::optional(old_index.ref) : std::nullopt, fresh.size() == 1),
            "conditional pivot upsert conflict");
    if (sampled)
      upper_publish_await_ns += diagnostic_elapsed_ns(upper_begin);
    ++stats.extent_reference_updates;
  }
  co_await write_word(io_, add(old_addr, 8), addr_raw(parts.front().addr));
  auto begin = std::chrono::steady_clock::now();
  for (;;) {
    IoStats read_before{};
    if (diagnostic)
      read_before = io_.stats;
    auto old_control = co_await read_word(io_, old_addr);
    if (diagnostic)
      record_control_delta(stats, ControlReason::RedirectControlRead, read_before, io_.stats);
    require(Control::state(old_control) == ExtentState::Sealed &&
                Control::generation(old_control) == gen,
            "redirect owner changed");
    IoStats cas_before{};
    if (diagnostic)
      cas_before = io_.stats;
    const auto observed =
        co_await io_.cas(old_addr, old_control,
                         Control::make(gen, ExtentState::Redirect, Control::tail(old_control)),
                         Purpose::Publication);
    if (diagnostic)
      record_control_delta(stats, ControlReason::RedirectControlCas, cas_before, io_.stats);
    if (observed == old_control)
      break;
    check_deadline(begin, "redirect CAS timeout");
    co_await io_.pause();
  }
  index_.cache.invalidate(index_.cache.directory(old_addr, gen));
  for (size_t i = 0; i < parts.size(); ++i) {
    co_await open_fresh(parts[i].addr, gen + 1);
  }
  if (diagnostic) {
    const RebuildClass event_class =
        parts.size() == 1 ? RebuildClass::Ordinary : RebuildClass::Split;
    auto &cost = stats.rebuild_event[size_t(event_class)];
    ++cost.events;
    cost.input_base_records += base.size();
    cost.input_base_bytes += header.base_bytes;
    cost.input_delta_records += delta.size();
    cost.input_delta_bytes += header.sealed_reservation_end;
    const uint64_t index_header_bytes = header.group_dir_offset;
    const uint64_t fixed_group_dir_entry_bytes =
        uint64_t(header.group_count) * sizeof(GroupDirEntry);
    uint64_t group_pivot_bytes = 0;
    for (size_t group = 1; group < old_index.groups.size(); ++group)
      group_pivot_bytes += old_index.groups[group].pivot->size();
    const uint64_t low_fence_bytes = low ? low->size() : 0;
    const uint64_t high_fence_bytes = high ? high->size() : 0;
    const uint64_t described_index_bytes = index_header_bytes + fixed_group_dir_entry_bytes +
                                           group_pivot_bytes + low_fence_bytes + high_fence_bytes;
    require(described_index_bytes <= header.index_bytes,
            "rebuild index byte components exceed index prefix");
    const uint64_t index_padding_bytes = header.index_bytes - described_index_bytes;
    cost.input_index_bytes += header.index_bytes;
    cost.input_index_header_bytes += index_header_bytes;
    cost.input_fixed_group_dir_entry_bytes += fixed_group_dir_entry_bytes;
    cost.input_group_pivot_bytes += group_pivot_bytes;
    cost.input_low_fence_bytes += low_fence_bytes;
    cost.input_high_fence_bytes += high_fence_bytes;
    cost.input_index_padding_bytes += index_padding_bytes;
    cost.output_extents += parts.size();
    uint64_t event_output_bytes = 0;
    for (const auto &part : parts)
      event_output_bytes += part.allocation_bytes;
    cost.output_extent_bytes += event_output_bytes;
    cost.extent_ref_updates += fresh.size();
    cost.arena_allocations += arena_.allocations - arena_allocations_before;
    cost.arena_allocation_bytes += arena_.allocated_bytes - arena_bytes_before;
    std::array<IoCounters, size_t(Purpose::Count)> event_io{};
    for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
      const auto &after = io_.stats.by[p];
      const auto &before = io_before.by[p];
      auto &x = event_io[p];
      x.reads = after.reads - before.reads;
      x.writes = after.writes - before.writes;
      x.atomics = after.atomics - before.atomics;
      x.read_bytes = after.read_bytes - before.read_bytes;
      x.write_bytes = after.write_bytes - before.write_bytes;
      x.completions = after.completions - before.completions;
      x.stages = after.stages - before.stages;
      cost.by_purpose[p].reads += x.reads;
      cost.by_purpose[p].writes += x.writes;
      cost.by_purpose[p].atomics += x.atomics;
      cost.by_purpose[p].read_bytes += x.read_bytes;
      cost.by_purpose[p].write_bytes += x.write_bytes;
      cost.by_purpose[p].completions += x.completions;
      cost.by_purpose[p].stages += x.stages;
    }
    if (sampled)
      stats.rebuild_event_samples.push_back({source_,
                                             event_sequence,
                                             event_class,
                                             uint32_t(base.size()),
                                             uint32_t(delta.size()),
                                             header.base_bytes,
                                             uint32_t(header.sealed_reservation_end),
                                             header.index_bytes,
                                             uint32_t(index_header_bytes),
                                             uint32_t(fixed_group_dir_entry_bytes),
                                             uint32_t(group_pivot_bytes),
                                             uint32_t(low_fence_bytes),
                                             uint32_t(high_fence_bytes),
                                             uint32_t(index_padding_bytes),
                                             uint32_t(parts.size()),
                                             uint32_t(fresh.size()),
                                             event_output_bytes,
                                             arena_.allocations - arena_allocations_before,
                                             arena_.allocated_bytes - arena_bytes_before,
                                             diagnostic_elapsed_ns(event_begin),
                                             wait_delta_await_ns,
                                             local_merge_partition_ns,
                                             write_fresh_await_ns,
                                             upper_publish_await_ns,
                                             event_io});
  }
}
task<> Client::put(std::string key, std::string value) {
  if (index_.options.art_ra) {
    require(!index_.read_phase(), "ART-RA Put after read-only barrier");
    ++stats.puts;
    const bool recording = stats.dynamic_witness.enabled;
    ra_coverage.witness.enabled = recording;
    if (recording)
      ra_coverage.witness.valid = false;
    if (!ra_writer_)
      ra_writer_.emplace(io_, arena_, index_.root(), index_.ra_layout(),
                         index_.options.layout.base_capacity_bytes, &ra_coverage,
                         index_.ra_cache.get(), index_.options.art_ra_direct_put_faa,
                         index_.options.art_ra_rebuild_tail_write, source_);
    Record row{std::move(key), std::move(value)};
    co_await ra_writer_->put(std::move(row));
    if (recording) {
      require(ra_coverage.witness.valid, "ART-RA Put witness missing");
      stats.dynamic_witness.valid = true;
      stats.dynamic_witness.generation = ra_coverage.witness.generation;
      stats.dynamic_witness.position = ra_coverage.witness.position;
    }
    co_return;
  }
  if (index_.options.layout.prefix_owned) {
    co_await prefix_put(std::move(key), std::move(value));
    co_return;
  }
  require(!index_.read_phase(), "Put after read-only barrier");
  ++stats.puts;
  const auto &cfg = index_.options.layout;
  auto wire = encode_record({key, value}, cfg);
  const bool diagnostic = index_.options.diagnostic_branches;
  const uint64_t sequence = diagnostic ? diagnostic_put_sequence_++ : 0;
  const uint64_t sample_mask = (uint64_t{1} << index_.options.diagnostic_sample_log2) - 1;
  const bool sampled = index_.options.diagnostic_timing &&
                       !(diagnostic_mix(index_.options.diagnostic_seed ^ 0x707574ULL ^
                                        (uint64_t(source_) << 32) ^ sequence) &
                         sample_mask);
  if (diagnostic)
    ++stats.diagnostic_put_requests;
  if (sampled)
    ++stats.diagnostic_put_samples;
  const auto e2e_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
  IoStats io_before{};
  if (diagnostic)
    io_before = io_.stats;
  const uint64_t failed_before = stats.failed_reservations;
  const uint64_t waits_before = stats.state_waits;
  bool executed_maintenance = false;
  uint64_t upper_await_ns = 0, reserve_await_ns = 0, record_write_await_ns = 0,
           maintenance_await_ns = 0, wait_progress_await_ns = 0;
  auto record_diagnostic = [&](size_t attempt) {
    if (!diagnostic)
      return;
    const PutBranchClass branch_class = executed_maintenance ? PutBranchClass::MaintenanceExecutor
                                        : attempt            ? PutBranchClass::MaintenanceWaiter
                                                             : PutBranchClass::Ordinary;
    auto &branch = stats.put_branch[size_t(branch_class)];
    ++branch.operations;
    branch.attempts += attempt + 1;
    branch.failed_reservations += stats.failed_reservations - failed_before;
    branch.state_waits += stats.state_waits - waits_before;
    branch.record_bytes += wire.size();
    for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
      const auto &after = io_.stats.by[p];
      const auto &before = io_before.by[p];
      auto &dst = branch.by_purpose[p];
      dst.reads += after.reads - before.reads;
      dst.writes += after.writes - before.writes;
      dst.atomics += after.atomics - before.atomics;
      dst.read_bytes += after.read_bytes - before.read_bytes;
      dst.write_bytes += after.write_bytes - before.write_bytes;
      dst.completions += after.completions - before.completions;
      dst.stages += after.stages - before.stages;
    }
    if (sampled)
      stats.put_latency_samples.push_back({source_, sequence, branch_class, uint32_t(attempt + 1),
                                           uint32_t(wire.size()), diagnostic_elapsed_ns(e2e_begin),
                                           upper_await_ns, reserve_await_ns, record_write_await_ns,
                                           maintenance_await_ns, wait_progress_await_ns});
  };
  require(align_up(64 + 2ULL * cfg.max_key_bytes + sizeof(GroupDirEntry), 8) + wire.size() <=
              cfg.extent_bytes - cfg.delta_capacity,
          "record/fences cannot fit a Base");
  for (size_t attempt = 0; attempt < 100000; ++attempt) {
    const auto upper_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
    auto token = co_await index_.upper.lookup(io_, key);
    if (sampled)
      upper_await_ns += diagnostic_elapsed_ns(upper_begin);
    observe_lookup(token);
    require(token.ref.is_compact() == cfg.compact_split_only &&
                token.ref.allocation_bytes(cfg.extent_bytes) >=
                    cfg.delta_capacity + token.ref.index_bytes(),
            "Put ExtentRef compact/allocation geometry");
    auto extent = token.ref.extent_addr;
    ++stats.reservations;
    const auto reserve_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
    IoStats reserve_io_before{};
    if (diagnostic)
      reserve_io_before = io_.stats;
    auto old = co_await io_.reserve(extent, wire.size());
    if (sampled)
      reserve_await_ns += diagnostic_elapsed_ns(reserve_begin);
    const bool accepted =
        Control::accepts(old, token.ref.generation, wire.size(), cfg.delta_capacity);
    if (diagnostic)
      record_control_delta(stats,
                           accepted ? ControlReason::MfaaAccepted : ControlReason::MfaaRejected,
                           reserve_io_before, io_.stats);
    if (accepted) {
      const auto write_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
      co_await io_.write(add(extent, token.ref.allocation_bytes(cfg.extent_bytes) -
                                         cfg.delta_capacity + Control::tail(old)),
                         wire.data(), wire.size(), Purpose::Delta);
      if (sampled)
        record_write_await_ns += diagnostic_elapsed_ns(write_begin);
      record_diagnostic(attempt);
      co_return;
    }
    ++stats.failed_reservations;
    require(Control::generation(old) == token.ref.generation,
            "non-reused address generation mismatch");
    if (Control::first_overflow(old, token.ref.generation, wire.size(), cfg.delta_capacity)) {
      ++stats.first_overflow;
      const auto maintenance_begin =
          sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
      if (co_await seal(extent, token.ref.generation, Control::tail(old), false)) {
        executed_maintenance = true;
        co_await rebuild(token.ref);
      }
      if (sampled)
        maintenance_await_ns += diagnostic_elapsed_ns(maintenance_begin);
    }
    // No more MFAA on this non-OPEN/overflowed object until state progresses.
    // OPEN+overflow waits for its unique first-overflow publisher as well.
    auto start = std::chrono::steady_clock::now();
    const auto wait_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
    for (;;) {
      IoStats wait_read_before{};
      if (diagnostic)
        wait_read_before = io_.stats;
      auto now = co_await read_word(io_, extent);
      if (diagnostic)
        record_control_delta(stats, ControlReason::WaitProgressRead, wait_read_before, io_.stats);
      require(Control::generation(now) == token.ref.generation, "owner generation drift");
      if (Control::state(now) == ExtentState::Redirect ||
          (Control::state(now) == ExtentState::Open && Control::tail(now) <= cfg.delta_capacity))
        break;
      check_deadline(start, "overflow/closed owner never progressed");
      ++stats.state_waits;
      co_await io_.pause();
    }
    if (sampled)
      wait_progress_await_ns += diagnostic_elapsed_ns(wait_begin);
    index_.cache.invalidate(token.cached);
  }
  throw std::runtime_error("Put retry bound");
}
task<bool> Client::force_rebuild(std::string key) {
  if (index_.options.layout.prefix_owned) {
    auto o = co_await index_.upper.prefix_backend().locate(io_, key);
    if (!o)
      co_return false;
    *o = co_await index_.upper.prefix_backend().resolve_owner(io_, *o);
    if (!(co_await seal(o->ref.extent_addr, o->ref.generation, 0, true)))
      co_return false;
    co_await prefix_rebuild(*o);
    co_return true;
  }
  require(!index_.read_phase(), "early rebuild after barrier");
  auto t = co_await index_.upper.lookup(io_, key);
  observe_lookup(t);
  auto a = t.ref.extent_addr;
  if (!(co_await seal(a, t.ref.generation, 0, true)))
    co_return false;
  co_await rebuild(t.ref);
  co_return true;
}

task<Client::Context> Client::context(r_addr a, ExtentRef expected, SharedCache::Handle hint,
                                      ContextDiagnostic *diagnostic) {
  if (index_.direct_meta)
    co_return co_await tight_context(a, expected);
  const auto &cfg = index_.options.layout;
  if (diagnostic)
    diagnostic->initial_known_index_bytes = expected.index_bytes() != 0;
  auto start = std::chrono::steady_clock::now();
  for (size_t hop = 0; hop < 100000; ++hop) {
    if (!hint || !hint.value->directory() || hint.value->address != a) {
      SharedCache::LookupProbe probe;
      probe.measure_time = diagnostic && diagnostic->measure_time && !io_.perf.config().enabled;
      hint = io_.perf.Measure(dmindex::perf::Metric::CacheAddressLookup, [&] {
        return index_.cache.directory(a, expected.generation, &probe);
      });
      if (diagnostic && diagnostic->measure_time)
        diagnostic->directory_lookup_wall_ns += probe.lookup_ns;
      if (diagnostic) {
        ++diagnostic->directory_probes;
        diagnostic->directory_hits += bool(hint.entry);
        diagnostic->directory_lookup_ns += probe.lookup_ns;
      }
    }
    // A terminal ExtentRef already supplies the prefix length. On a cold miss
    // fetch that prefix once, not Header followed by another directory READ.
    // An unknown continuation address still needs its first Header read.
    bool prefix = !hint && expected.index_bytes();
    Bytes b(prefix ? expected.index_bytes() : sizeof(ExtentHeader));
    co_await io_.read(a, b.data(), b.size(), prefix ? Purpose::Directory : Purpose::Header);
    if (diagnostic)
      prefix ? ++diagnostic->directory_reads : ++diagnostic->header_reads;
    auto h = decode_extent_header(b, cfg);
    auto gen = Control::generation(h.reserve_control);
    if (cfg.art8_mode && expected.extent_addr != r_addr::Null() && !expected.generation) {
      require(h.index_bytes <= expected.index_bytes() &&
                  expected.index_bytes() <= extent_allocation_bytes(h, cfg),
              "ART8 slot metadata read bounds");
      expected = cfg.compact_split_only
                     ? ExtentRef::compact(a, gen, h.index_bytes, h.allocation_bytes)
                     : ExtentRef::fixed(a, gen, h.index_bytes);
    }
    if (expected.extent_addr != r_addr::Null())
      require(expected.extent_addr == a && expected.generation == gen &&
                  expected.is_compact() == cfg.compact_split_only &&
                  expected.index_bytes() == h.index_bytes &&
                  expected.allocation_bytes(cfg.extent_bytes) == extent_allocation_bytes(h, cfg),
              "non-reused ExtentRef mismatch");
    auto state = Control::state(h.reserve_control);
    if (state == ExtentState::Redirect) {
      if (cfg.art8_mode)
        throw art8::RetryRoute{};
      index_.cache.invalidate(hint);
      require(h.next_or_redirect != r_addr::Null() && h.next_or_redirect != a, "bad redirect");
      a = h.next_or_redirect;
      expected = {};
      hint = {};
      ++stats.redirects;
      if (diagnostic)
        ++diagnostic->redirects;
      continue;
    }
    if (state != ExtentState::Open) {
      ++stats.state_waits;
      if (diagnostic)
        ++diagnostic->state_retries;
      check_deadline(start, "read phase incomplete rebuild");
      co_await io_.pause();
      continue;
    }
    if (cfg.art8_mode && Control::tail(h.reserve_control) > cfg.delta_capacity)
      throw art8::RetryRoute{};
    require(Control::tail(h.reserve_control) <= cfg.delta_capacity, "over-reserved OPEN read");
    if (hint) {
      require(hint.value->version == gen && hint.value->extent.ref.index_bytes() == h.index_bytes &&
                  hint.value->extent.groups.size() == h.group_count,
              "immutable cached index geometry changed");
      if (diagnostic)
        diagnostic->final_directory_hit = bool(hint.entry);
      co_return Context{a, h, std::move(hint)};
    }
    if (!prefix) {
      require(h.index_bytes >= sizeof(ExtentHeader), "index prefix shorter than Header");
      b.resize(h.index_bytes);
      uint32_t tail = h.index_bytes - sizeof(ExtentHeader);
      if (tail) {
        co_await io_.read(add(a, sizeof(ExtentHeader)), b.data() + sizeof(ExtentHeader), tail,
                          Purpose::Directory);
        if (diagnostic)
          ++diagnostic->directory_reads;
        ++stats.continuation_tail_prefix_reads;
        stats.continuation_tail_prefix_bytes += tail;
        stats.avoided_header_reread_bytes += sizeof(ExtentHeader);
      }
      // Get/Scan are admitted only after every Load coroutine has joined.
      // The first Header read above is therefore the authoritative remote
      // state/redirect/tail check; the completed prefix is fully decoded
      // below, without pretending the same local Header bytes are a reread.
    }
    ++stats.local_index_loads;
    stats.directory_decode_wire_bytes += b.size();
    stats.directory_decode_wire_peak =
        std::max<uint64_t>(stats.directory_decode_wire_peak, b.capacity());
    const auto decode_cpu_begin =
        diagnostic && diagnostic->measure_time && !io_.perf.config().enabled
            ? tree_group::perf_wall_ns()
            : 0;
    auto view = io_.perf.Measure(dmindex::perf::Metric::MetaDecode, [&] {
      return index_.cache.make_directory_view(decode_extent_index(b, a, cfg));
    });
    if (diagnostic && diagnostic->measure_time && !io_.perf.config().enabled)
      diagnostic->directory_decode_wall_ns += tree_group::perf_wall_ns() - decode_cpu_begin;
    if (diagnostic)
      diagnostic->final_directory_hit = false;
    co_return Context{a, h, std::move(view)};
  }
  throw std::runtime_error("redirect hop bound");
}
void Client::use_directory(Context &c, DirectoryUse intent) {
  if (c.tight) {
    auto &u = stats.directory[size_t(intent)];
    ++u.uses;
    if (c.tight_hit) {
      ++u.hits;
      ++stats.local_index_cache_hits;
    } else
      c.tight = index_.direct_meta->publish(std::move(c.tight));
    return;
  }

  auto &use = stats.directory[size_t(intent)];
  ++use.uses;
  if (c.index.entry) {
    ++use.hits;
    ++stats.local_index_cache_hits;
  }
  c.index = index_.cache.use_directory(std::move(c.index), intent, &use.effects);
}
task<Bytes> Client::read_delta(const Context &c) {
  auto &cfg = index_.options.layout;
  Bytes b(Control::tail(c.header.reserve_control));
  if (!b.empty())
    co_await io_.read(add(c.addr, extent_delta_offset(c.header, cfg)), b.data(), b.size(),
                      Purpose::Delta);
  ++stats.delta_passes;
  co_return b;
}
task<std::optional<std::string>> Client::get(std::string key) {
  if (index_.options.art_ra) {
    ++stats.gets;
    const bool recording = stats.dynamic_witness.enabled;
    ra_coverage.witness.enabled = recording;
    if (recording)
      ra_coverage.witness.valid = false;
    art_ra::Reader reader(io_, index_.root(), index_.ra_layout(), index_.ra_cache.get(),
                          &ra_coverage);
    auto result = co_await reader.get(key);
    if (recording) {
      require(ra_coverage.witness.valid, "ART-RA Get witness missing");
      stats.dynamic_witness.valid = true;
      stats.dynamic_witness.generation = ra_coverage.witness.generation;
      stats.dynamic_witness.position = ra_coverage.witness.position;
    }
    co_return result;
  }
  if (index_.options.layout.prefix_owned)
    co_return co_await prefix_get(std::move(key));
  require(index_.read_phase(), "Get requires joined Load/barrier");
  ++stats.gets;
  const auto &cfg = index_.options.layout;
  const bool diagnostic = index_.options.diagnostic_branches;
  const uint64_t sequence = diagnostic ? diagnostic_sequence_++ : 0;
  const uint64_t mask = (uint64_t{1} << index_.options.diagnostic_sample_log2) - 1;
  const bool sampled =
      index_.options.diagnostic_timing &&
      !(diagnostic_mix(index_.options.diagnostic_seed ^ (uint64_t(source_) << 32) ^ sequence) &
        mask);
  if (diagnostic)
    ++stats.diagnostic_get_requests;
  if (sampled)
    ++stats.diagnostic_get_samples;
  const auto e2e_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
  IoStats io_before{};
  if (diagnostic)
    io_before = io_.stats;
  const uint64_t redirects_before = stats.redirects;
  const uint64_t state_waits_before = stats.state_waits;
  GetRouteClass first_route = GetRouteClass::Miss;
  RangeMissReason first_miss_reason = RangeMissReason::None;
  AddressOutcome first_address = AddressOutcome::NotProbed;
  bool first_route_set = false, first_directory_set = false;
  bool first_directory_hit = false;
  uint64_t stale_events = 0, upper_await_ns = 0, range_lookup_ns = 0, address_lookup_ns = 0,
           context_await_ns = 0, directory_lookup_ns = 0, payload_await_ns = 0, local_parse_ns = 0;
  uint64_t first_range_candidates = 0, first_range_invalid = 0, first_range_rejected = 0,
           first_address_probes = 0, first_address_hits = 0;
  uint32_t final_base_bytes = 0, final_delta_bytes = 0;
  auto add_io = [&](std::array<IoCounters, size_t(Purpose::Count)> &dst) {
    for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
      const auto &after = io_.stats.by[p];
      const auto &before = io_before.by[p];
      dst[p].reads += after.reads - before.reads;
      dst[p].writes += after.writes - before.writes;
      dst[p].atomics += after.atomics - before.atomics;
      dst[p].read_bytes += after.read_bytes - before.read_bytes;
      dst[p].write_bytes += after.write_bytes - before.write_bytes;
      dst[p].completions += after.completions - before.completions;
      dst[p].stages += after.stages - before.stages;
    }
  };
  auto record_diagnostic = [&](size_t attempt, bool found) {
    if (!diagnostic)
      return;
    require(first_route_set && first_directory_set, "Get diagnostic classification incomplete");
    const uint64_t control_retries =
        (stats.redirects - redirects_before) + (stats.state_waits - state_waits_before);
    auto &joint = stats.get_joint[get_joint_index(first_route, first_directory_hit)];
    ++joint.operations;
    joint.retry_attempts += attempt;
    joint.stale_events += stale_events + control_retries;
    if (attempt || stale_events || control_retries)
      ++joint.retry_operations;
    add_io(joint.by_purpose);
    auto &branch = stats.get_branch[get_branch_index(first_route, first_miss_reason, first_address,
                                                     first_directory_hit, final_delta_bytes != 0)];
    ++branch.operations;
    found ? ++branch.successes : ++branch.absent;
    branch.retry_attempts += attempt;
    branch.stale_events += stale_events + control_retries;
    if (attempt || stale_events || control_retries)
      ++branch.retry_operations;
    branch.base_bytes += final_base_bytes;
    branch.delta_bytes += final_delta_bytes;
    branch.address_probes += first_address_probes;
    branch.address_hits += first_address_hits;
    branch.range_candidates += first_range_candidates;
    branch.range_invalid_candidates += first_range_invalid;
    branch.range_rejected_candidates += first_range_rejected;
    add_io(branch.by_purpose);
    if (sampled) {
      stats.get_latency_samples.push_back(
          {source_, sequence, first_route, first_miss_reason, first_address, first_directory_hit,
           final_delta_bytes != 0, found, uint32_t(attempt + 1), final_base_bytes,
           final_delta_bytes, diagnostic_elapsed_ns(e2e_begin), upper_await_ns, range_lookup_ns,
           address_lookup_ns, context_await_ns, directory_lookup_ns, payload_await_ns,
           local_parse_ns});
    }
  };
  bool allow_hint = true;
  for (size_t attempt = 0; attempt < 1024; ++attempt) {
    const auto upper_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
    auto token = co_await index_.upper.lookup(io_, key, allow_hint, sampled);
    if (sampled) {
      upper_await_ns += diagnostic_elapsed_ns(upper_begin);
      range_lookup_ns += token.metrics.range_lookup_ns;
      address_lookup_ns += token.metrics.address_lookup_ns;
    }
    observe_lookup(token);
    if (!first_route_set) {
      if (token.metrics.range_terminal_hits)
        first_route = GetRouteClass::Terminal;
      else if (token.metrics.range_internal_hits)
        first_route = GetRouteClass::Internal;
      else
        first_route = GetRouteClass::Miss;
      if (token.metrics.range_miss_candidate_limit)
        first_miss_reason = RangeMissReason::CandidateLimit;
      else if (token.metrics.range_miss_no_entry)
        first_miss_reason = RangeMissReason::NoEntry;
      else if (token.metrics.range_miss_rejected_candidate)
        first_miss_reason = RangeMissReason::RejectedCandidate;
      first_address = !token.metrics.address_probes ? AddressOutcome::NotProbed
                      : token.metrics.address_hits  ? AddressOutcome::Hit
                                                    : AddressOutcome::Miss;
      first_range_candidates =
          token.metrics.range_invalid_candidates + token.metrics.range_rejected_candidates +
          token.metrics.range_terminal_hits + token.metrics.range_internal_hits;
      first_range_invalid = token.metrics.range_invalid_candidates;
      first_range_rejected = token.metrics.range_rejected_candidates;
      first_address_probes = token.metrics.address_probes;
      first_address_hits = token.metrics.address_hits;
      first_route_set = true;
    }
    stale_events += token.metrics.rejected_address_hints;
    const auto context_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
    ContextDiagnostic context_diagnostic;
    context_diagnostic.measure_time = sampled;
    auto c = co_await context(token.ref.extent_addr, token.ref, {},
                              diagnostic ? &context_diagnostic : nullptr);
    if (sampled) {
      context_await_ns += diagnostic_elapsed_ns(context_begin);
      directory_lookup_ns += context_diagnostic.directory_lookup_ns;
    }
    if (!first_directory_set) {
      first_directory_hit = bool(c.index.entry);
      first_directory_set = true;
    }
    const auto &candidate = c.index.value->extent;
    if (!at_or_after(key, candidate.low) || !below(key, candidate.high)) {
      index_.cache.invalidate(token.cached);
      index_.cache.invalidate(c.index);
      allow_hint = false; // do not repeatedly select a wrong cached direction
      ++stale_events;
      continue;
    }
    use_directory(c, DirectoryUse::Get);
    const auto &local = c.index.value->extent;
    const bool prefix = index_.options.prefix_hash_forward;
    size_t group = 0;
    uint32_t entry = 0;
    if (prefix) {
      entry = (co_await prefix_anchor(c, key)).offset;
      group = prefix_group(local.groups, entry);
    } else {
      group = local.predecessor(key);
      entry = local.groups[group].payload_offset;
    }
    auto d = local.groups[group];
    d.payload_bytes -= entry - d.payload_offset;
    d.payload_offset = entry;
    Bytes base(d.payload_bytes), delta(Control::tail(c.header.reserve_control));
    final_base_bytes = base.size();
    final_delta_bytes = delta.size();
    const auto payload_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
    const auto base_addr = add(c.addr, d.payload_offset);
    const auto delta_addr = add(c.addr, extent_delta_offset(c.header, cfg));
    if (!base.empty() && !delta.empty() && add(base_addr, base.size()) == delta_addr) {
      Bytes payload(base.size() + delta.size());
      co_await io_.read(base_addr, payload.data(), payload.size(), Purpose::CoalescedPayload);
      std::memcpy(base.data(), payload.data(), base.size());
      std::memcpy(delta.data(), payload.data() + base.size(), delta.size());
      ++stats.get_contiguous_base_delta_reads;
      stats.get_contiguous_base_bytes += base.size();
      stats.get_contiguous_delta_bytes += delta.size();
      ++stats.get_contiguous_wqe_savings;
    } else {
      std::vector<ReadRequest> requests;
      if (!base.empty())
        requests.push_back({base_addr, base.data(), uint32_t(base.size()), Purpose::Base});
      if (!delta.empty())
        requests.push_back({delta_addr, delta.data(), uint32_t(delta.size()), Purpose::Delta});
      if (!requests.empty())
        co_await io_.read_batch(std::move(requests));
    }
    if (sampled)
      payload_await_ns += diagnostic_elapsed_ns(payload_begin);
    ++stats.delta_passes;
    ++stats.base_groups;
    std::optional<std::string> result;
    const auto parse_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
    for (;;) {
      bool reached = false;
      for (auto &r : parse_records(base, prefix ? UINT32_MAX : d.record_count)) {
        require(at_or_after(r.key, local.low) && below(r.key, local.high), "Base owner");
        if (prefix && r.key < key) {
          ++prefix_stats.left_records;
          prefix_stats.left_bytes +=
              align_up(sizeof(RecordHeader) + r.key.size() + r.value.size(), 8);
        }
        if (r.key == key)
          result = r.value;
        if (r.key >= key)
          reached = true;
      }
      if (!prefix || reached || ++group >= local.groups.size())
        break;
      d = local.groups[group];
      base.resize(d.payload_bytes);
      if (!base.empty())
        co_await io_.read(add(c.addr, d.payload_offset), base.data(), base.size(), Purpose::Base);
      final_base_bytes += base.size();
      ++stats.base_groups;
    }
    for (auto &r : parse_records(delta)) {
      require(at_or_after(r.key, local.low) && below(r.key, local.high), "Delta owner");
      if (r.key == key)
        result = r.value;
    }
    if (sampled)
      local_parse_ns += diagnostic_elapsed_ns(parse_begin);
    if (result)
      ++stats.returned_records;
    record_diagnostic(attempt, bool(result));
    co_return result;
  }
  throw std::runtime_error("Get stale route bound");
}
task<std::vector<Record>> Client::scan(std::string begin, size_t count, ScanMode mode) {
  if (index_.options.art_ra) {
    ++stats.scans;
    art_ra::Reader reader(io_, index_.root(), index_.ra_layout(), index_.ra_cache.get(),
                          &ra_coverage);
    std::vector<Record> rows;
    if (io_.bypass_scan_replicas(count)) {
      rows = co_await reader.scan(begin, count);
    } else if (io_.local_scan_replies && count == DpaScanCorpusLength) {
      const auto &cache = *io_.local_scan_replies;
      const auto frame = cache.keys.find(begin);
      if (!frame)
        rows = co_await reader.scan(begin, count);
      else {
        rows = cache.frame(frame, count);
        ++io_.stats.local_scan_reply_hits;
      }
    } else if (io_.dpu_hot_scan_mode || io_.dpu_learned_base[0]) {
      const auto *table = io_.dpu_learned_scans
                              ? io_.dpu_learned_scans->load(std::memory_order_acquire)
                              : io_.dpu_hot_scans.get();
      if (table && count == DpaScanCorpusLength) {
        const auto frame = table->keys.find(begin);
        if (frame)
          rows = co_await io_.scan_on_dpu(index_.root(), begin, count, index_.ra_layout().sources,
                                          ra_coverage.crossed_extents, frame, table);
      }
      if (rows.empty()) {
        const auto base_uses = io_.stats.dpu_base_reads + io_.stats.dpu_base_reuse_hits;
        rows = co_await reader.scan(begin, count);
        if (io_.stats.dpu_base_reads + io_.stats.dpu_base_reuse_hits != base_uses)
          ++io_.stats.dpu_base_queries;
      }
    } else {
      rows = io_.dpu_full_scan_enabled
                 ? co_await io_.scan_on_dpu(index_.root(), begin, count, index_.ra_layout().sources,
                                            ra_coverage.crossed_extents)
                 : co_await reader.scan(begin, count);
    }
    stats.returned_records += rows.size();
    co_return rows;
  }
  if (index_.options.layout.prefix_owned)
    co_return co_await prefix_scan(std::move(begin), count, mode);
  require(index_.read_phase(), "Scan requires joined Load/barrier");
  ++stats.scans;
  std::vector<Record> out;
  if (!count)
    co_return out;
  const bool diagnostic = index_.options.diagnostic_branches;
  const uint64_t sequence = diagnostic ? diagnostic_scan_sequence_++ : 0;
  const uint64_t sample_mask = (uint64_t{1} << index_.options.diagnostic_sample_log2) - 1;
  const bool sampled = index_.options.diagnostic_timing &&
                       !(diagnostic_mix(index_.options.diagnostic_seed ^ 0x7363616eULL ^
                                        (uint64_t(source_) << 32) ^ sequence) &
                         sample_mask);
  if (diagnostic)
    ++stats.diagnostic_scan_requests;
  if (sampled)
    ++stats.diagnostic_scan_samples;
  const auto e2e_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
  IoStats request_io_before{};
  if (diagnostic)
    request_io_before = io_.stats;
  uint64_t upper_await_ns = 0, range_lookup_ns = 0, address_lookup_ns = 0,
           context_and_payload_await_ns = 0, local_merge_ns = 0, first_result_ns = 0;
  uint64_t request_contexts = 0, request_consumed = 0, request_skipped = 0, request_restarts = 0,
           request_redirects = 0, request_state_retries = 0, request_base_segments = 0,
           request_candidates = 0, request_filtered = 0, request_base_bytes = 0,
           request_delta_bytes = 0, request_combined = 0;
  const auto upper_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
  auto token = co_await index_.upper.lookup(io_, begin, true, sampled);
  if (sampled) {
    upper_await_ns += diagnostic_elapsed_ns(upper_begin);
    range_lookup_ns += token.metrics.range_lookup_ns;
    address_lookup_ns += token.metrics.address_lookup_ns;
  }
  observe_lookup(token);
  const GetRouteClass first_route = token.metrics.range_terminal_hits   ? GetRouteClass::Terminal
                                    : token.metrics.range_internal_hits ? GetRouteClass::Internal
                                                                        : GetRouteClass::Miss;
  const AddressOutcome first_address = !token.metrics.address_probes ? AddressOutcome::NotProbed
                                       : token.metrics.address_hits  ? AddressOutcome::Hit
                                                                     : AddressOutcome::Miss;
  r_addr addr = token.ref.extent_addr;
  SharedCache::Handle hint; // continuation only: Directory Hash by address
  ExtentRef expected = token.ref;
  std::set<uint64_t> visited;
  bool start_pending = true, authority_restart = false;
  while (addr != r_addr::Null() && out.size() < count) {
    const bool context_start = start_pending;
    IoStats context_io_before{};
    if (diagnostic)
      context_io_before = io_.stats;
    ContextDiagnostic context_diagnostic;
    context_diagnostic.measure_time = sampled;
    const auto context_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
    auto c = co_await context(addr, expected, std::move(hint),
                              diagnostic ? &context_diagnostic : nullptr);
    if (sampled)
      context_and_payload_await_ns += diagnostic_elapsed_ns(context_begin);
    ++request_contexts;
    request_redirects += context_diagnostic.redirects;
    request_state_retries += context_diagnostic.state_retries;
    expected = {};
    require(visited.insert(addr_raw(c.addr)).second, "Extent successor cycle");
    const auto &candidate = c.index.value->extent;
    addr = c.header.next_or_redirect;
    const std::string &cursor = out.empty() ? begin : out.back().key;
    auto record_context = [&](ScanContextReason reason, uint64_t base_segments, uint64_t candidates,
                              uint64_t filtered, uint64_t returned, uint64_t base_bytes,
                              uint64_t delta_bytes, uint64_t combined) {
      if (!diagnostic)
        return;
      auto &cost = stats.scan_context[scan_context_index(
          context_start, context_diagnostic.final_directory_hit,
          context_diagnostic.initial_known_index_bytes, reason)];
      ++cost.contexts;
      cost.redirects += context_diagnostic.redirects;
      cost.state_retries += context_diagnostic.state_retries;
      cost.directory_probes += context_diagnostic.directory_probes;
      cost.directory_hits += context_diagnostic.directory_hits;
      cost.header_reads += context_diagnostic.header_reads;
      cost.directory_reads += context_diagnostic.directory_reads;
      cost.base_segments += base_segments;
      cost.candidate_records += candidates;
      cost.filtered_or_duplicate_records += filtered;
      cost.returned_records += returned;
      cost.base_bytes += base_bytes;
      cost.delta_bytes += delta_bytes;
      cost.combined_first_batches += combined;
      for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
        const auto &after = io_.stats.by[p];
        const auto &before = context_io_before.by[p];
        auto &dst = cost.by_purpose[p];
        dst.reads += after.reads - before.reads;
        dst.writes += after.writes - before.writes;
        dst.atomics += after.atomics - before.atomics;
        dst.read_bytes += after.read_bytes - before.read_bytes;
        dst.write_bytes += after.write_bytes - before.write_bytes;
        dst.completions += after.completions - before.completions;
        dst.stages += after.stages - before.stages;
      }
    };
    if (start_pending && !at_or_after(begin, candidate.low)) {
      index_.cache.invalidate(token.cached);
      index_.cache.invalidate(c.index);
      require(!authority_restart, "authoritative Scan owner starts after query");
      authority_restart = true;
      ++request_restarts;
      record_context(ScanContextReason::AuthorityRestart, 0, 0, 0, 0, 0, 0, 0);
      const auto restart_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
      token = co_await index_.upper.lookup(io_, begin, false, sampled);
      if (sampled)
        upper_await_ns += diagnostic_elapsed_ns(restart_begin);
      observe_lookup(token);
      addr = token.ref.extent_addr;
      expected = token.ref;
      hint = {};
      visited.clear();
      continue;
    }
    if (candidate.high && cursor >= *candidate.high) {
      ++request_skipped;
      record_context(ScanContextReason::RangeSkipped, 0, 0, 0, 0, 0, 0, 0);
      continue; // not used, no heat/admission
    }
    ++request_consumed;
    use_directory(c, start_pending ? DirectoryUse::ScanStart : DirectoryUse::ScanContinuation);
    start_pending = false;
    const auto &local = c.index.value->extent; // guard pinned across all reads
    const auto &dirs = local.groups;
    const bool prefix = index_.options.prefix_hash_forward;
    uint32_t skip = 0;
    size_t g;
    const bool known_base_begin = cursor.empty() || (local.low && cursor <= *local.low);
    std::shared_ptr<const base_route::Packed> packed;
    base_route::Range range{};
    if (prefix) {
      uint32_t entry;
      if (index_.options.base_route_kind) {
        packed = co_await packed_locator(c);
        range = known_base_begin
                    ? base_route::Range{0, 0, c.header.base_offset, c.header.base_offset, 0}
                    : packed->route(cursor);
        ++prefix_stats.calls;
        prefix_stats.probes += range.probes;
        entry = range.byte_lo;
      } else
        entry = (co_await prefix_anchor(c, cursor)).offset;
      g = prefix_group(dirs, entry);
      skip = entry - dirs[g].payload_offset;
    } else {
      g = local.low && cursor < *local.low ? 0 : local.predecessor(cursor);
    }
    struct Span {
      size_t end;
      uint64_t planned;
      uint32_t bytes;
    };
    auto plan_span = [&](size_t start, bool first_span) {
      require(start < dirs.size(), "Scan first Group missing");
      size_t end = start + 1;
      uint64_t planned = dirs[start].record_count;
      uint64_t target = count - out.size();
      if (first_span && index_.options.scan_cover_uncertainty && !prefix && !known_base_begin)
        target += dirs[start].record_count;
      if (mode == ScanMode::CountPlanned)
        while (end < dirs.size() && planned < target) {
          planned += dirs[end].record_count;
          ++end;
        }
      uint32_t bytes =
          dirs[end - 1].payload_offset + dirs[end - 1].payload_bytes - dirs[start].payload_offset;
      return Span{end, planned, bytes};
    };
    auto span = plan_span(g, true);
    if (packed && index_.options.scan_cover_uncertainty && mode == ScanMode::CountPlanned) {
      const uint64_t desired = uint64_t(range.hi) + (count - out.size());
      const uint32_t cover = packed->cover(uint32_t(std::min<uint64_t>(UINT32_MAX, desired)));
      size_t last = g;
      while (last + 1 < dirs.size() &&
             uint32_t(dirs[last].payload_offset) + dirs[last].payload_bytes < cover)
        ++last;
      span = {last + 1, UINT32_MAX,
              uint32_t(dirs[last].payload_offset) + dirs[last].payload_bytes -
                  dirs[g].payload_offset};
    }
    span.bytes -= skip;
    if (prefix)
      span.planned = UINT32_MAX;
    Bytes delta(Control::tail(c.header.reserve_control)), wire(span.bytes);
    uint64_t context_base_segments = 0, context_candidates = 0, context_filtered = 0,
             context_base_bytes = wire.size(), context_delta_bytes = delta.size(),
             context_combined = 0;
    const size_t out_before = out.size();
    const auto first_read_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
    const auto base_addr = add(c.addr, dirs[g].payload_offset + skip);
    const auto delta_addr = add(c.addr, extent_delta_offset(c.header, index_.options.layout));
    if (!wire.empty() && !delta.empty() && add(base_addr, wire.size()) == delta_addr) {
      Bytes payload(wire.size() + delta.size());
      co_await io_.read(base_addr, payload.data(), payload.size(), Purpose::CoalescedPayload);
      std::memcpy(wire.data(), payload.data(), wire.size());
      std::memcpy(delta.data(), payload.data() + wire.size(), delta.size());
      context_combined = 1;
      ++stats.scan_contiguous_base_delta_reads;
      stats.scan_contiguous_base_bytes += wire.size();
      stats.scan_contiguous_delta_bytes += delta.size();
      ++stats.scan_contiguous_wqe_savings;
    } else {
      std::vector<ReadRequest> first;
      if (!delta.empty())
        first.push_back({delta_addr, delta.data(), uint32_t(delta.size()), Purpose::Delta});
      if (!wire.empty())
        first.push_back({base_addr, wire.data(), uint32_t(wire.size()), Purpose::Base});
      if (first.size() == 2) {
        co_await io_.read_batch(std::move(first));
        context_combined = 1;
        ++stats.scan_delta_first_base_combined_batches;
        stats.scan_delta_first_base_combined_wqes += 2;
        stats.scan_delta_first_base_combined_bytes += delta.size() + wire.size();
        ++stats.scan_delta_first_base_stage_savings;
      } else if (!first.empty()) {
        auto &r = first.front();
        co_await io_.read(r.addr, r.dst, r.bytes, r.purpose);
      }
    }
    if (sampled)
      context_and_payload_await_ns += diagnostic_elapsed_ns(first_read_begin);
    ++stats.delta_passes;
    if (!wire.empty()) {
      ++stats.scan_first_base_reads;
      stats.scan_first_base_bytes += wire.size();
    }
    std::map<std::string, std::string> merged;
    std::set<std::string> delta_keys;
    auto wanted = [&](const std::string &k) {
      return k >= begin && (out.empty() || k > out.back().key);
    };
    const auto delta_parse_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
    auto delta_records = parse_records(delta);
    context_candidates += delta_records.size();
    for (auto &r : delta_records) {
      require(at_or_after(r.key, local.low) && below(r.key, local.high), "Delta outside owner");
      if (wanted(r.key)) {
        context_filtered += merged.contains(r.key);
        merged[r.key] = r.value;
        delta_keys.insert(r.key);
      } else
        ++context_filtered;
    }
    if (sampled)
      local_merge_ns += diagnostic_elapsed_ns(delta_parse_begin);
    std::string last_base;
    bool saw_base = false;
    auto consume = [&](Bytes &input, uint64_t planned) {
      const auto consume_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
      auto records = parse_records(input, planned);
      ++context_base_segments;
      context_candidates += records.size();
      for (auto &r : records) {
        require(at_or_after(r.key, local.low) && below(r.key, local.high), "Base outside owner");
        if (saw_base)
          require(last_base < r.key, "Base order");
        last_base = r.key;
        saw_base = true;
        if (prefix && r.key < cursor) {
          ++prefix_stats.left_records;
          prefix_stats.left_bytes +=
              align_up(sizeof(RecordHeader) + r.key.size() + r.value.size(), 8);
        }
        if (wanted(r.key) && !delta_keys.contains(r.key))
          merged[r.key] = r.value;
        else
          ++context_filtered;
      }
      if (sampled)
        local_merge_ns += diagnostic_elapsed_ns(consume_begin);
    };
    auto enough = [&]() {
      if (merged.size() < count - out.size() || !saw_base)
        return false;
      auto kth = merged.begin();
      std::advance(kth, count - out.size() - 1);
      return kth->first <= last_base;
    };
    for (;;) {
      consume(wire, span.planned);
      stats.base_groups += span.end - g;
      g = span.end;
      if (enough() || g >= dirs.size())
        break;
      span = plan_span(g, false);
      wire.assign(span.bytes, 0);
      context_base_bytes += wire.size();
      if (!wire.empty()) {
        const auto followup_begin =
            sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
        co_await io_.read(add(c.addr, dirs[g].payload_offset), wire.data(), wire.size(),
                          Purpose::Base);
        if (sampled)
          context_and_payload_await_ns += diagnostic_elapsed_ns(followup_begin);
        ++stats.scan_followup_base_reads;
      }
    }
    const auto output_begin = sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{};
    for (auto &[k, v] : merged) {
      if (out.size() == count)
        break;
      out.push_back({k, v});
    }
    if (sampled) {
      local_merge_ns += diagnostic_elapsed_ns(output_begin);
      if (!first_result_ns && !out.empty())
        first_result_ns = diagnostic_elapsed_ns(e2e_begin);
    }
    const uint64_t context_returned = out.size() - out_before;
    record_context(ScanContextReason::Consumed, context_base_segments, context_candidates,
                   context_filtered, context_returned, context_base_bytes, context_delta_bytes,
                   context_combined);
    request_base_segments += context_base_segments;
    request_candidates += context_candidates;
    request_filtered += context_filtered;
    request_base_bytes += context_base_bytes;
    request_delta_bytes += context_delta_bytes;
    request_combined += context_combined;
    // Continuation is an address lookup into the same snapshot, never a new
    // Upper search.
    if (addr != r_addr::Null() && out.size() < count)
      hint = index_.cache.directory(addr);
  }
  stats.returned_records += out.size();
  if (diagnostic) {
    auto &cost = stats.scan_request[scan_request_index(first_route, first_address)];
    ++cost.operations;
    cost.short_returns += out.size() < count;
    cost.returned_records += out.size();
    cost.contexts += request_contexts;
    cost.consumed_contexts += request_consumed;
    cost.skipped_contexts += request_skipped;
    cost.authority_restarts += request_restarts;
    cost.redirects += request_redirects;
    cost.state_retries += request_state_retries;
    cost.base_segments += request_base_segments;
    cost.candidate_records += request_candidates;
    cost.filtered_or_duplicate_records += request_filtered;
    cost.base_bytes += request_base_bytes;
    cost.delta_bytes += request_delta_bytes;
    cost.combined_first_batches += request_combined;
    for (size_t p = 0; p < size_t(Purpose::Count); ++p) {
      const auto &after = io_.stats.by[p];
      const auto &before = request_io_before.by[p];
      auto &dst = cost.by_purpose[p];
      dst.reads += after.reads - before.reads;
      dst.writes += after.writes - before.writes;
      dst.atomics += after.atomics - before.atomics;
      dst.read_bytes += after.read_bytes - before.read_bytes;
      dst.write_bytes += after.write_bytes - before.write_bytes;
      dst.completions += after.completions - before.completions;
      dst.stages += after.stages - before.stages;
    }
    if (sampled)
      stats.scan_latency_samples.push_back(
          {source_, uint32_t(count), sequence, first_route, first_address, uint32_t(out.size()),
           uint32_t(request_contexts), uint32_t(request_base_segments),
           diagnostic_elapsed_ns(e2e_begin), first_result_ns, upper_await_ns, range_lookup_ns,
           address_lookup_ns, context_and_payload_await_ns, local_merge_ns});
  }
  co_return out;
}
} // namespace index_bench::tree_extent
