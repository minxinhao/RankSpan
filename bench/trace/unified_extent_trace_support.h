#pragma once
#include "extent/tree_extent_index.h"
#include "tree_group_trace_support.h"
#include "unified_trace_input.h"
#include <string_view>

// Reuse the real trace reader/codec/oracles. Only the new wire walker differs.
namespace index_bench::tree_extent::unified_trace_test {
namespace input = index_bench::tree_group::unified_trace_test;
using input::configure_input;
namespace shared = index_bench::tree_group::trace_test;
inline constexpr bool is_scan_phase(std::string_view phase) noexcept {
  return phase == "scan" || phase == "verify_scan";
}
inline constexpr bool is_get_diagnostic_phase(
    std::string_view phase) noexcept {
  return phase == "verify_all" || phase == "get" ||
         phase == "verify_get";
}
inline constexpr bool q1_scan_counters_valid(std::string_view phase,
                                              bool any_nonzero) noexcept {
  return !any_nonzero || is_scan_phase(phase);
}
inline constexpr bool q1_prefix_counters_valid(std::string_view phase,
                                              bool any_nonzero) noexcept {
  // Client::context completes a missing prefix for cold Get as well as Scan.
  return !any_nonzero || is_scan_phase(phase) || is_get_diagnostic_phase(phase);
}
using input::key27;
using input::input_official_e;
using input::kind_name;
using input::owned;
using input::prepare_trace;
using input::trace_key;
using input::trace_value;
using input::TraceKind;
using input::TracePhase;
using input::TraceStream;
using input::verify_get;
using input::verify_scan;
struct StructureStats : shared::StructureStats {
  uint64_t group_pivot_bytes = 0, full_extent_index_content_bytes = 0,
           full_internal_upper_content_bytes = 0;
};
inline task<StructureStats> audit_structure(Index &index, Io &io,
                                            uint32_t record_bytes = 168,
                                            bool progress = false,
                                            bool verify_exact_ownership = false) {
  require(index.read_phase(), "structure audit requires joined Load");
  const auto &cfg = index.options.layout;
  StructureStats out;
  std::deque<std::pair<r_addr, int>> upper_queue{{index.upper.root(), -1}};
  std::unordered_set<uint64_t> upper_seen, extent_seen;
  std::deque<r_addr> extent_queue;
  std::map<uint64_t, std::pair<ExtentRef, Bound>> terminal_refs;
  auto add_extent = [&](r_addr a) {
    if (a != r_addr::Null() && extent_seen.insert(addr_raw(a)).second)
      extent_queue.push_back(a);
  };
  while (!upper_queue.empty()) {
    auto [a, expected_level] = upper_queue.front();
    upper_queue.pop_front();
    if (!upper_seen.insert(addr_raw(a)).second)
      continue;
    Bytes b(cfg.upper_page_bytes);
    co_await io.read(a, b.data(), b.size(), Purpose::Upper);
    auto p = decode_upper(b, cfg.upper_page_bytes);
    require(!(p.version_lock & 1) &&
                (expected_level < 0 || p.level == expected_level),
            "quiescent Upper level/lock");
    ++out.upper_pages;
    ++out.upper_by_level[p.level];
    out.upper_bytes += cfg.upper_page_bytes;
    if (p.level) {
      ++out.upper_internal;
      out.full_internal_upper_content_bytes += cfg.upper_page_bytes;
    } else {
      ++out.upper_terminal;
      out.upper_empty_terminal += p.entries.empty();
      out.terminal_descs += p.entries.size();
    }
    if (p.right != r_addr::Null())
      upper_queue.push_back({p.right, p.level});
    for (const auto &e : p.entries) {
      if (p.level)
        upper_queue.push_back({e.child, p.level - 1});
      else {
        if (verify_exact_ownership)
          require(index.extent_of(e.ref.extent_addr) == e.ref.extent_addr,
                  "Upper Extent alignment/ownership");
        require(terminal_refs
                    .emplace(addr_raw(e.ref.extent_addr),
                             std::make_pair(e.ref, e.pivot))
                    .second,
                "multiple Upper entries for one Extent");
        add_extent(e.ref.extent_addr);
      }
    }
  }
  while (!extent_queue.empty()) {
    auto a = extent_queue.front();
    extent_queue.pop_front();
    if (verify_exact_ownership)
      require(index.extent_of(a) == a, "audit Extent outside arena");
    Bytes header(sizeof(ExtentHeader));
    co_await io.read(a, header.data(), header.size(), Purpose::Header);
    const auto h = decode_extent_header(header, cfg);
    auto known = terminal_refs.find(addr_raw(a));
    if (Control::state(h.reserve_control) == ExtentState::Redirect) {
      require(known == terminal_refs.end(),
              "joined Upper still references redirected Extent");
      ++out.redirected_references;
      require(h.next_or_redirect != r_addr::Null(), "null redirect");
      add_extent(h.next_or_redirect);
      continue;
    }
    require(Control::state(h.reserve_control) == ExtentState::Open &&
                Control::tail(h.reserve_control) <= cfg.delta_capacity,
            "quiescent Extent state/tail");
    add_extent(h.next_or_redirect);
    Bytes prefix(h.index_bytes);
    std::memcpy(prefix.data(), header.data(), header.size());
    if (prefix.size() > header.size())
      co_await io.read(add(a, header.size()), prefix.data() + header.size(),
                       prefix.size() - header.size(), Purpose::Directory);
    const auto local = decode_extent_index(prefix, a, cfg);
    require(known != terminal_refs.end() && known->second.first == local.ref &&
                known->second.second == local.low,
            "live Extent must have one matching Upper lower pivot/ref");
    const uint64_t fences = h.low_fence.bytes + h.high_fence.bytes;
    const uint64_t dirs = uint64_t(h.group_count) * sizeof(GroupDirEntry);
    uint64_t pivots = 0, count = 0;
    for (size_t g = 0; g < local.groups.size(); ++g) {
      const auto &d = local.groups[g];
      require(d.record_count <= cfg.group_target_records &&
                  (!record_bytes || d.payload_bytes == uint64_t(d.record_count) * record_bytes),
              "Group fixed-record accounting");
      if (g && d.pivot)
        pivots +=
            d.pivot->size(); // Group0 aliases owner low, not another copy.
      count += d.record_count;
      ++out.group_records_histogram[d.record_count];
      out.empty_groups += d.record_count == 0;
      out.partial_groups +=
          d.record_count > 0 && d.record_count < cfg.group_target_records;
    }
    require(h.index_bytes >= sizeof(ExtentHeader) + fences + dirs + pivots &&
                (!record_bytes || Control::tail(h.reserve_control) % record_bytes == 0),
            "local metadata/delta accounting");
    ++out.extents;
    out.extent_bytes += extent_allocation_bytes(h, cfg);
    out.groups += h.group_count;
    out.directory_bytes += dirs;
    out.header_bytes += sizeof(ExtentHeader);
    out.fence_bytes += fences;
    out.group_pivot_bytes += pivots;
    out.metadata_padding_bytes +=
        h.index_bytes - sizeof(ExtentHeader) - fences - dirs - pivots;
    out.base_bytes += h.base_bytes;
    out.base_capacity += extent_delta_offset(h, cfg) - h.base_offset;
    out.base_records += count;
    out.delta_bytes += Control::tail(h.reserve_control);
    out.delta_capacity += cfg.delta_capacity;
    if(record_bytes) out.delta_records_derived += Control::tail(h.reserve_control)/record_bytes;
    else {
      Bytes delta(Control::tail(h.reserve_control));
      if(!delta.empty()) co_await io.read(add(a,extent_delta_offset(h,cfg)),delta.data(),delta.size(),Purpose::Delta);
      size_t off=0; while(off<delta.size()) {
        require(delta.size()-off>=sizeof(tree_group::RecordHeader),"delta header framing");
        tree_group::RecordHeader rh;std::memcpy(&rh,delta.data()+off,sizeof(rh));
        require(tree_group::valid_record_size(rh,delta.size()-off),"delta record framing");
        require(bool(decode_record(std::span<const uint8_t>(delta).subspan(off,rh.total_bytes))),"delta record checksum");
        off+=rh.total_bytes;++out.delta_records_derived;
      }
    }
    out.full_extent_index_content_bytes += sizeof(ExtentRef) + h.index_bytes;
    ++out.delta_used_histogram[Control::tail(h.reserve_control)];
    if (progress && out.extents % 100000 == 0)
      std::cerr << "structure_progress live_extents=" << out.extents << "\n"
                << std::flush;
  }
  require(out.extent_bytes ==
                  out.header_bytes + out.fence_bytes + out.group_pivot_bytes +
                      out.metadata_padding_bytes + out.directory_bytes +
                      out.base_capacity + out.delta_capacity &&
              out.terminal_descs == out.extents,
          "disjoint Extent accounting/Upper cardinality");
  co_return out;
}
} // namespace index_bench::tree_extent::trace_test
