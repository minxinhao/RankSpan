#include "storage/cn_read_proxy.h"
#include "locator/b_get_mode.h"
#pragma once
#include <iostream>
#include <syncstream>
#include "range_entry_topology.h"
#include "range_entry_direct.h"
#include "range_entry_array_cache.h"
#include "sibling_lifecycle.h"
#include "delta/scan_vector_merge.h"
#include "storage/query_record_scratch.h"
namespace index_bench::tree_extent::range_node {
namespace re = index_bench::range_entry;
namespace sr = sibling_range;
using sr::Fresh;
using sr::Owner;
inline bool enabled() {
  static bool v = [] {
    auto *p = std::getenv("DMINDEX_RANGE_ENTRY");
    return p && std::string_view(p) == "1";
  }();
  return v;
}
inline bool immutable_upper_opt_in() {
  static bool enabled = [] {
    const char *p = std::getenv("DMINDEX_IMMUTABLE_UPPER");
    return p && std::string_view(p) == "1";
  }();
  return enabled;
}
class EntryClient {
  bool load_cache_repair_ = false, load_owner_prefix_ = false;
  bool load_write_context_cache_ = false;
  uint32_t write_context_sources_ = 0;
  bool load_put_batch_opt_ = [] {
    auto *p = std::getenv("DMINDEX_LOAD_PUT_BATCH");
    return p && std::string_view(p) == "1";
  }();
  bool load_parent_hint_opt_ = [] {
    auto *p = std::getenv("DMINDEX_LOAD_PARENT_HINT_FIX");
    return p && std::string_view(p) == "1";
  }();
  bool put_batch_active() const { return load_put_batch_opt_ && load_owner_prefix_; }
  bool load_node_reuse_opt_ = [] {
    auto *p = std::getenv("DMINDEX_LOAD_CACHE_NODE_REUSE");
    return p && std::string_view(p) == "1";
  }();
  bool node_reuse_active() const {
    return load_node_reuse_opt_ && load_cache_repair_ && !read_phase_ && navigation_;
  }
  void remember_retired_node(re::ChildSlot node) {
    if (node_reuse_active() && !re::cache_node_retired(*navigation_, node)) {
      re::cache_record_retired_node(*navigation_, node);
      if (stats_)
        ++stats_->put_batch.v[ClientStats::PutBatchStats::RetiredNodeMarks];
    }
  }
  bool load_publish_reuse_opt_ = [] {
    auto *p = std::getenv("DMINDEX_LOAD_CACHE_PUBLISH_REUSE");
    return p && std::string_view(p) == "1";
  }();
  bool publish_reuse_active() const {
    return load_publish_reuse_opt_ && load_cache_repair_ && load_owner_prefix_ && !read_phase_ &&
           navigation_;
  }
  bool load_walk_batch_opt_ = [] {
    auto *p = std::getenv("DMINDEX_LOAD_CACHE_WALK_BATCH");
    return p && std::string_view(p) == "1";
  }();
  bool walk_batch_active() const {
    return load_walk_batch_opt_ && load_cache_repair_ && load_owner_prefix_ && !read_phase_;
  }
  bool load_sibling_warm_opt_ = [] {
    auto *p = std::getenv("DMINDEX_LOAD_CACHE_SIBLING_WARM");
    return p && std::string_view(p) == "1";
  }();
  bool sibling_warm_active() const {
    return load_sibling_warm_opt_ && node_reuse_active() && load_owner_prefix_;
  }
  bool load_control_reuse_opt_ = [] {
    auto *p = std::getenv("DMINDEX_LOAD_REBUILD_CONTROL_REUSE");
    return p && std::string_view(p) == "1";
  }();
  bool load_sibling_repair_only_opt_ = [] {
    auto *p = std::getenv("DMINDEX_LOAD_CACHE_SIBLING_REPAIR_ONLY");
    return p && std::string_view(p) == "1";
  }();
  bool load_header_reuse_opt_ = [] {
    auto *p = std::getenv("DMINDEX_LOAD_REBUILD_HEADER_REUSE");
    return p && std::string_view(p) == "1";
  }();
  bool ds_publish_batch_opt_ = [] {
    auto *p = std::getenv("DMINDEX_DELTA_DS_WRITE_PUBLISH_BATCH");
    return p && std::string_view(p) == "1";
  }();
  unsigned ds_max_spans_ = [] {
    auto *p = std::getenv("DMINDEX_DELTA_DS_MAX_SPANS");
    auto n = p ? std::strtoul(p, nullptr, 10) : 1;
    require(n == 1 || n == 2, "DS max spans");
    return unsigned(n);
  }();
  bool parent_hint_active() const { return load_parent_hint_opt_ && load_cache_repair_; }

  bool busy_cache_retry_ = [] {
    auto *p = std::getenv("DMINDEX_BUSY_CACHE_RETRY");
    return p && std::string_view(p) == "1";
  }();
  bool read_sealed_prefix_ = [] {
    auto *p = std::getenv("DMINDEX_READ_SEALED_PREFIX");
    return p && std::string_view(p) == "1";
  }();
  bool refresh_cached_leaf_ = [] {
    auto *p = std::getenv("DMINDEX_REFRESH_CACHED_LEAF");
    return p && std::string_view(p) == "1";
  }();
  bool scan_two_batch_ = [] {
    auto *p = std::getenv("DMINDEX_SCAN_TWO_BATCH");
    return p && std::string_view(p) == "1";
  }();
  using AD = tree_group::ARouteDiagnostics;
  Io &io_;
  SourceArena &arena_;
  IndexLayoutConfig cfg_;
  re::Topology topology_;
  QueryRecordScratch query_scratch_;
  art8::DirectCache *navigation_;
  DirectMetaCache *meta_cache_;
  bool read_phase_ = false, immutable_upper_ = false;
  ClientStats *stats_;
  re::SlotArrayCache *array_cache_ = nullptr;
  // Diagnostic-only joined-phase binding; never used by normal Get/Scan.
  re::SlotArrayCache *diagnostic_phase_cache_ = nullptr;
  uint64_t diagnostic_phase_epoch_ = 0;
  // A cache epoch enables navigation; it does not promise remote immutability.
  bool cache_read_epoch() const { return read_phase_ && (!array_cache_ || array_cache_->active()); }
  bool frozen_read() const { return immutable_upper_ && cache_read_epoch(); }
  bool immutable_upper_nodes() const { return frozen_read(); }
  r_addr alloc(size_t n) { return arena_.allocate(n, 64); }
  static Bound copy(std::optional<std::string_view> x) {
    return x ? Bound(std::string(*x)) : Bound{};
  }
  static art8::ChildSlot slot(r_addr a, const ExtentImage &i) {
    return art8::ChildSlot::leaf(art8::local(a), i.header.index_bytes, i.bytes.size(), 0);
  }
  struct Lookup {
    re::Route route;
    bool cached = false;
    bool internal_hint = false;
    std::vector<re::HintRecord> deferred;
    bool admitted = false;
    re::SnapshotPtr array_source{};
    bool deferred_scan_batch = false;
    std::optional<re::CachedHint> pending_put_hint{};
    std::optional<re::ReadProof> pending_walk_proof{};
    std::shared_ptr<re::WarmNodeImage> warm_image{};
    std::optional<re::SameOwnerCandidate> pending_same_owner{};
    std::optional<Owner> range_authority{};
    uint32_t authority_generation = 0;
    uint8_t authority_origin = 0;
  };
  struct ProxyExtentScope {
    Io &io;
    r_addr previous;
    bool known;
    std::shared_ptr<cn_read_proxy::Lease> previous_round;
    ProxyExtentScope(Io &v, r_addr a, std::shared_ptr<cn_read_proxy::Lease> round = {})
        : io(v), previous(v.proxy_extent), known(v.proxy_extent_known),
          previous_round(v.proxy_round) {
      io.proxy_extent = a;
      io.proxy_extent_known = true;
      io.proxy_round = std::move(round);
    }
    ~ProxyExtentScope() {
      io.proxy_extent = previous;
      io.proxy_extent_known = known;
      io.proxy_round = std::move(previous_round);
    }
  };
  struct Context {
    Lookup lookup;
    ExtentHeader header;
    r_addr addr;
    std::shared_ptr<const TightMetaBlob> meta;
    Owner owner;
    std::shared_ptr<cn_read_proxy::Lease> round;
    bool scan_two_batch = false, sealed_snapshot = false;
    Bytes ds_wire{};
    uint32_t ds_delta_start = 0;
    std::array<ds12::Span, 2> ds_spans{};
    uint8_t ds_span_count = 0;
  };
  bool valid_post_control(const Context &c, uint64_t word) {
    if (Control::generation(word) != Control::generation(c.header.reserve_control))
      return false;
    auto state = Control::state(word);
    if (!c.sealed_snapshot)
      return state == ExtentState::Open;
    if (state == ExtentState::Redirect) {
      if (stats_)
        ++stats_->sealed_get.post_redirect;
      return true;
    }
    return state == ExtentState::Sealed;
  }
  struct RetryBusyCachedLeaf : re::RetryNode {};
  struct PutContextFailure {
    enum class Kind : uint8_t { None, Header, BusyLeaf, Unavailable, SameOwnerMiss };
    std::optional<re::CachedHint> hint{};
    std::optional<re::CachedHeaderProof> refresh_header{};
    bool retired = false;
    Kind kind = Kind::None;
  };
  void retry_busy_cached_leaf(bool &bypass, uint32_t &used) {
    io_.a_diag.fallback_retry(true);
    if (used < 4) {
      ++used;
      bypass = false;
      if (stats_)
        ++stats_->busy_cache.cache_retries;
    } else {
      bypass = true;
      if (stats_)
        ++stats_->busy_cache.budget_fallbacks;
    }
  }
  struct DeltaNotReady {};
  uint32_t read_retry_budget_ = 100000, maintenance_poll_budget_ = 100000;
  sr::RebuildControls rebuild_controls_{};
  uint64_t incomplete_delta_headers_ = 0;
  [[noreturn]] void record_size_failure(std::span<const uint8_t> bytes, size_t offset,
                                        RecordHeader h, bool delta, const Context *context,
                                        bool short_header = false) {
    // FAA advances the reservation tail BEFORE its owner posts the record body.
    // A mutable reader must retry the entire header/payload/validation sequence;
    // no partial record, guessed length, or unchecked CRC may be returned.
    const bool retry =
        delta && (!read_phase_ || cfg_.delta_ds12 || (context && context->scan_two_batch));
    if (retry) {
      ++incomplete_delta_headers_;
      if (stats_)
        ++stats_->delta_incomplete_header_retries;
    }
    if (!retry || incomplete_delta_headers_ <= 4 ||
        (incomplete_delta_headers_ & (incomplete_delta_headers_ - 1)) == 0) {
      std::osyncstream out(std::cerr);
      out << "range_record_size_event domain=" << (delta ? "Delta" : "Base")
          << " mutable=" << !read_phase_ << " action=" << (retry ? "retry" : "fatal")
          << " count=" << incomplete_delta_headers_ << " record_offset=" << offset
          << " remaining=" << bytes.size() - offset << " total_bytes=" << h.total_bytes
          << " key_len=" << h.key_len << " value_len=" << h.value_len;
      if (context)
        out << " extent_mn=" << unsigned(context->addr.mem_id)
            << " extent_addr=" << context->addr.p_addr
            << " generation=" << Control::generation(context->header.reserve_control)
            << " tail=" << extent_tail(context->header);
      out << "\n";
    }
    if (retry)
      throw DeltaNotReady{};
    if (short_header)
      throw std::runtime_error("range payload header");
    throw QueryRecordSizeError(offset, bytes.size() - offset, h);
  }

  template <class Parse> task<> retry_delta(Context &c, std::span<uint8_t> delta, Parse &parse) {
    require((!read_phase_ || c.scan_two_batch || cfg_.delta_ds12) && !delta.empty(),
            "local Delta retry phase/range");
    // Keep the original generation, tail and Base. Only this bounded Delta
    // snapshot is reread; a proxy's completed copy must not satisfy the retry.
    for (;;) {
      require(read_retry_budget_ > 1, "range entry Delta retry budget exhausted");
      --read_retry_budget_;
      if (stats_)
        ++stats_->delta_local_rereads;
      co_await io_.pause();
      if (stats_) {
        stats_->last_compact_query.logical_delta_bytes += delta.size();
        ++stats_->last_compact_query.payload_stages;
      }
      {
        tree_group::DetailedIoReasonScope reason(io_, tree_group::DetailedIoReason::Payload);
        ProxyExtentScope fresh(io_, c.addr, {});
        if (c.ds_span_count == 2) {
          std::vector<ReadRequest> req;
          size_t packed = 0;
          for (unsigned i = 0; i < c.ds_span_count; ++i) {
            auto s = c.ds_spans[i];
            req.push_back({c.addr + extent_delta_offset(c.header, cfg_) + s.begin,
                           delta.data() + packed, s.bytes, Purpose::Delta});
            packed += s.bytes;
          }
          require(packed == delta.size(), "DS retry packed range");
          co_await io_.read_batch(std::move(req));
        } else
          co_await io_.read(c.addr + extent_delta_offset(c.header, cfg_) + c.ds_delta_start,
                            delta.data(), delta.size(), Purpose::Delta);
      }
      bool again = false;
      try {
        parse();
      } catch (const DeltaNotReady &) {
        again = true;
      }
      if (!again)
        co_return;
    }
  }
  bool fill_one_hint(const re::HintRecord &h, bool repair_only = false,
                     bool mutable_snapshot = false) {
    if (!navigation_)
      return false;
    auto encoded = art8::encode_key(h.prefix);
    if (!h.exact)
      encoded.pop_back();
    if (encoded.size() > 65535)
      return false;
    auto tag = art8::prefix_tag(encoded);
    auto depth = uint16_t(encoded.size());
    // h.prefix came from the validated walk/warmed image. Its final byte is
    // only the selected edge alias; the preceding bytes prove the node prefix.
    const std::optional<std::string_view> prefix =
        (!read_phase_ && load_owner_prefix_)
            ? std::optional<std::string_view>(std::string_view(h.prefix).substr(
                  0, h.prefix.size() - (!h.exact && !h.root_parent)))
            : std::nullopt;
    if (repair_only) {
      if (h.root_parent)
        return false;
      auto previous = re::cache_hint(*navigation_, tag, depth);
      if (!previous || previous->root_owner)
        return false;
      const bool retired = re::cache_node_retired(*navigation_, previous->parent);
      const bool live_changed =
          !retired && mutable_snapshot && re::changed_same_parent_relation(*previous, h);
      if (!retired && !live_changed)
        return false;
      auto repaired = io_.perf.Measure(dmindex::perf::Metric::CacheFill, [&] {
        return re::cache_record(*navigation_, tag, depth, h.parent, h.index, h.value, h.range,
                                previous->cache_state, prefix);
      });
      if (repaired && live_changed && stats_)
        ++stats_->put_batch.v[ClientStats::PutBatchStats::WarmLiveRepairs];
      return repaired;
    }
    io_.perf.Measure(dmindex::perf::Metric::CacheFill, [&] {
      if (h.root_parent)
        re::cache_record_root(*navigation_, tag, depth, topology_.root_address() + 8, h.value,
                              prefix);
      else
        re::cache_record(*navigation_, tag, depth, h.parent, h.index, h.value, h.range, 0, prefix);
    });
    return true;
  }
  void fill_hints(const std::vector<re::HintRecord> &items) {
    for (auto &h : items)
      fill_one_hint(h);
  }
  void warm_cached_siblings(const re::WarmNodeImage &image) {
    if (!sibling_warm_active())
      return;
    if (re::cache_node_warmed(*navigation_, image.node, image.image.h)) {
      if (stats_)
        ++stats_->put_batch.v[ClientStats::PutBatchStats::WarmAlready];
      return;
    }
    uint64_t records = 0, scanned = 0;
    auto learn = [&](const re::HintRecord &h) {
      ++scanned;
      if (fill_one_hint(h, load_sibling_repair_only_opt_, image.image.h.kind == re::AppendWireKind))
        ++records;
    };
    for (size_t i = 0; i < image.image.entries.size(); ++i) {
      auto &e = image.image.entries[i];
      re::HintRecord hint{image.node,        e.ordinal, e.token, image.prefix,
                          e.bounds.low == 0, false,     e.bounds};
      if (e.bounds.low == 0) {
        learn(hint);
      } else {
        hint.prefix.push_back(0);
        for (uint16_t symbol = e.bounds.low; symbol <= e.bounds.high; ++symbol) {
          hint.prefix.back() = char(symbol - 1);
          learn(hint);
        }
      }
    }
    re::cache_record_warmed_node(*navigation_, image.node, image.image.h);
    if (stats_) {
      ++stats_->put_batch.v[ClientStats::PutBatchStats::WarmNodes];
      stats_->put_batch.v[ClientStats::PutBatchStats::WarmHints] += records;
      stats_->put_batch.v[ClientStats::PutBatchStats::WarmScanned] += scanned;
    }
  }
  // A busy Extent is not an invalid ART path. Poll only its control word;
  // after publication, use the unchanged route, generation and owner checks.
  task<uint64_t> wait_for_maintenance(r_addr a, uint64_t control) {
    const auto generation = Control::generation(control);
    io_.a_diag.maintenance_wait();
    // An old address need not announce every routing change promptly. Bound
    // each local wait, then let the existing caller refresh the ART route.
    // The original outer Get/Put/Scan retry bounds remain authoritative.
    for (uint32_t poll = 0; poll < 16 && maintenance_poll_budget_; ++poll) {
      const auto state = Control::state(control);
      const bool busy =
          state == ExtentState::Building || state == ExtentState::Sealed ||
          (state == ExtentState::Open && extent_control_tail(cfg_, control) > cfg_.delta_capacity);
      if (Control::generation(control) != generation || !busy)
        co_return control;
      --maintenance_poll_budget_;
      co_await io_.pause();
      // Do not reuse a coalesced Header image for a fresh state poll.
      ProxyExtentScope fresh(io_, a, {});
      control = co_await tree_group::read_word(io_, a, Purpose::Header);
      io_.a_diag.maintenance_poll();
      if (stats_) {
        ++stats_->state_waits;
        ++stats_->extent_control_polls;
      }
    }
    co_return control;
  }

  task<std::optional<Lookup>> locate(std::string key, bool scan, bool bypass = false,
                                     re::Cursor *cursor = nullptr, bool allow_scan_batch = false,
                                     size_t cache_depth_limit = 65535, unsigned repair_left = 3,
                                     bool put_defer = false,
                                     const re::CachedHeaderProof *prior_header = nullptr) {
    io_.a_diag.lookup(bypass);
    auto diag_lookup = io_.a_diag.scope(io_, AD::Part::Lookup);
    AD::Reason root_reason = bypass ? io_.a_diag.attempt : AD::Reason::NoHint;
    auto t = io_.perf.Start(dmindex::perf::Metric::Navigation);
    try {
      ++io_.stats.art8.lookups;
      std::optional<re::CachedHint> hit;
      std::optional<art8::Domain> hit_domain;
      bool skipped_retired = false;
      if (cursor) {
        cursor->clear();
        cursor->array_mode = array_cache_ && cache_read_epoch();
      }
      if (array_cache_ && cache_read_epoch() && !bypass) {
        auto lookup = io_.perf.Start(dmindex::perf::Metric::CacheLookup);
        auto image = array_cache_->longest(key, topology_.root_address());
        io_.perf.Stop(lookup, bool(image));
        io_.perf.Outcome(dmindex::perf::Metric::CacheLookup, bool(image));
        if (image) {
          ++io_.stats.art8.hints;
          ++io_.stats.art8.proof_attempts;
          auto validate = io_.perf.Start(dmindex::perf::Metric::NavigationValidate);
          try {
            re::ArrayRoute result;
            bool defer_scan_batch = false;
            if (auto ready = re::cached_array_leaf(*array_cache_, image, key, scan, cursor, &io_)) {
              result = std::move(*ready);
              defer_scan_batch = scan_two_batch_ && scan && allow_scan_batch &&
                                 key >= result.route->lower &&
                                 (!result.route->upper || key < *result.route->upper);
              if (defer_scan_batch) {
                if (stats_)
                  ++stats_->scan_two_batch.cached_candidates;
              } else
                co_await re::validate_cached_snapshot_edge(io_, *array_cache_, image,
                                                           result.route->index, result.route->leaf,
                                                           immutable_upper_nodes());
            } else
              result = co_await re::route_array_hit(io_, *array_cache_, image, key, scan, cursor,
                                                    immutable_upper_nodes());
            io_.perf.Stop(validate, bool(result.route));
            if (result.route) {
              io_.perf.Stop(t);
              co_return Lookup{std::move(*result.route),
                               true,
                               result.internal_start,
                               {},
                               false,
                               std::move(result.source),
                               defer_scan_batch};
            }
          } catch (re::RetryNode &) {
            array_cache_->invalidate(image);
            ++io_.stats.art8.proof_stale;
            io_.perf.Stop(validate, false);
          } catch (...) {
            validate.Failed();
            io_.perf.Stop(validate);
            throw;
          }
          if (cursor)
            cursor->clear();
          ++io_.stats.art8.fallbacks;
        }
      }
      auto encoded = navigation_ ? art8::encode_key(key) : std::string{};
      if (navigation_ && !bypass) {
        auto c = io_.perf.Start(dmindex::perf::Metric::CacheLookup);
        try {
          std::array<uint64_t, 256> short_tags;
          std::vector<uint64_t> long_tags;
          if (encoded.size() + 1 > short_tags.size())
            long_tags.resize(encoded.size() + 1);
          auto *tags = long_tags.empty() ? short_tags.data() : long_tags.data();
          tags[0] = 14695981039346656037ULL;
          for (size_t i = 0; i < encoded.size(); ++i)
            tags[i + 1] = (tags[i] ^ uint8_t(encoded[i])) * 1099511628211ULL;
          for (size_t n = std::min<size_t>(encoded.size(), cache_depth_limit) + 1;
               !hit && n-- > 0;) {
            hit = re::cache_hint(*navigation_, tags[n], uint16_t(n));
            if (hit) {
              try {
                hit_domain = art8::decode_domain(std::string_view(encoded).substr(0, n));
                if (stats_ && !read_phase_) {
                  ++stats_->put_batch.v[ClientStats::PutBatchStats::PrefixChecks];
                  if (!hit->bound_prefix())
                    ++stats_->put_batch.v[ClientStats::PutBatchStats::PrefixUnbound];
                }
                if (!re::cached_prefix_matches(*navigation_, *hit, *hit_domain,
                                               !read_phase_ && load_owner_prefix_)) {
                  if (stats_ && !read_phase_)
                    ++stats_->put_batch.v[ClientStats::PutBatchStats::PrefixRejected];
                  hit.reset();
                  hit_domain.reset();
                }
              } catch (const std::invalid_argument &) {
                hit.reset();
                hit_domain.reset();
              }
            }
            if (hit && node_reuse_active() && !hit->root_owner) {
              if (stats_)
                ++stats_->put_batch.v[ClientStats::PutBatchStats::RetiredNodeChecks];
              if (re::cache_node_retired(*navigation_, hit->parent)) {
                if (stats_)
                  ++stats_->put_batch.v[ClientStats::PutBatchStats::RetiredNodeSkips];
                navigation_->invalidate_observed(tags[n], uint16_t(n), hit->cache_state);
                hit.reset();
                skipped_retired = true;
              }
            }
          }
        } catch (...) {
          c.Failed();
          io_.perf.Stop(c);
          throw;
        }
        io_.perf.Stop(c, bool(hit));
        io_.perf.Outcome(dmindex::perf::Metric::CacheLookup, bool(hit));
      }
      if (hit && put_defer && put_batch_active() && !scan && !read_phase_ && !hit->root_owner &&
          hit->token.is_leaf()) {
        try {
          if (auto route = re::hint_route(*hit, *hit_domain)) {
            if (stats_)
              ++stats_->put_batch.v[ClientStats::PutBatchStats::Candidates];
            io_.perf.Stop(t);
            Lookup candidate{std::move(*route), true, false, {}};
            candidate.pending_put_hint = *hit;
            co_return candidate;
          }
        } catch (const std::invalid_argument &) {
        }
      }
      std::optional<size_t> repair_depth;
      bool erase_failed_hint = false;
      std::optional<re::Header> proved_header;
      if (hit) {
        if (!immutable_upper_nodes())
          try {
            auto diag_proof = io_.a_diag.scope(io_, AD::Part::CachedProof, AD::Reason::Any);
            if (refresh_cached_leaf_) {
              if (prior_header && re::cached_header_matches(*hit, *prior_header)) {
                if (stats_)
                  ++stats_->put_batch.v[ClientStats::PutBatchStats::SameOwnerSlotReads];
                uint64_t word = 0;
                {
                  re::UpperValidationScope accounting(io_);
                  co_await io_.read(re::token_address(hit->parent, hit->index), &word, 8,
                                    Purpose::Upper);
                }
                art8::ChildSlot current{word};
                if (!current.empty() && !current.frozen() && current.is_leaf() &&
                    current.label() == hit->token.label() && current.raw != hit->token.raw) {
                  auto candidate = *hit;
                  candidate.token = current;
                  if (auto route = re::hint_route(candidate, *hit_domain)) {
                    Lookup out{std::move(*route), true, false, {}};
                    out.pending_same_owner =
                        re::SameOwnerCandidate{*hit, prior_header->header, current};
                    if (stats_)
                      ++stats_->put_batch.v[ClientStats::PutBatchStats::SameOwnerCandidates];
                    io_.perf.Stop(t);
                    co_return out;
                  }
                }
                if (stats_) {
                  ++stats_->put_batch.v[ClientStats::PutBatchStats::SameOwnerSlotMiss];
                  ++stats_->put_batch.v[ClientStats::PutBatchStats::SameOwnerFullProofFallback];
                }
              }
              if (stats_)
                ++stats_->cached_leaf_refresh.attempts;
              auto proof =
                  co_await re::read_live_cached_hint(io_, *hit, node_reuse_active(), prior_header);
              proved_header = proof.header;
              if (stats_) {
                auto &v = stats_->cached_leaf_refresh;
                v.header_reuse_attempts += proof.header_reuse_attempted;
                v.header_reused += proof.header_reused;
                v.header_reuse_fallbacks += proof.header_reuse_attempted && !proof.header_reused;
                v.header_reuse_same +=
                    proof.header_reused && proof.status == re::LiveHintStatus::Same;
                v.header_reuse_changed +=
                    proof.header_reused && proof.status == re::LiveHintStatus::Replacement;
              }
              if (proof.status == re::LiveHintStatus::OwnerUnavailable) {
                erase_failed_hint = proof.owner_invalid;
                if (proof.owner_invalid)
                  remember_retired_node(hit->parent);
                if (stats_) {
                  ++stats_->cached_leaf_refresh.owner_unavailable;
                  stats_->cached_leaf_refresh.owner_locked += proof.owner_locked;
                  stats_->cached_leaf_refresh.owner_invalid += proof.owner_invalid;
                }
                throw re::RetryNode{};
              }
              if (proof.status == re::LiveHintStatus::Unrefreshable) {
                erase_failed_hint = true;
                if (stats_)
                  ++stats_->cached_leaf_refresh.unrefreshable;
                throw re::RetryNode{};
              }
              if (proof.status == re::LiveHintStatus::Replacement) {
                if (stats_)
                  ++stats_->cached_leaf_refresh.refreshed;
                if (!hit->token.is_leaf() && stats_)
                  ++stats_->put_batch.v[ClientStats::PutBatchStats::InternalRefreshes];
                hit->token = proof.current;
                if (proof.end_char)
                  hit->end_char = *proof.end_char;
                if (proof.end_char && !re::hint_route(*hit, *hit_domain)) {
                  // The current slot no longer owns this cached prefix. Erase just this
                  // relation and reuse the existing shallower-hint repair path.
                  erase_failed_hint = true;
                  throw re::RetryNode{};
                }
                auto range =
                    hit->kind == re::HintKind::Eos
                        ? re::Bounds{0, 0}
                        : re::Bounds{uint16_t(hit->token.label() + 1), uint16_t(hit->end_char + 1)};
                if (hit->root_owner)
                  re::cache_record_root(
                      *navigation_,
                      art8::prefix_tag(std::string_view(encoded).substr(0, hit->depth)), 0,
                      tree_group::addr_from_raw(hit->slot_addr), hit->token, hit->bound_prefix());
                else
                  re::cache_record(
                      *navigation_,
                      art8::prefix_tag(std::string_view(encoded).substr(0, hit->depth)), hit->depth,
                      hit->parent, hit->index, hit->token, range, hit->cache_state,
                      hit->bound_prefix());
              } else if (stats_)
                ++stats_->cached_leaf_refresh.unchanged;
            } else
              co_await re::validate_cached_hint(io_, *hit);
          } catch (re::RetryNode &) {
            root_reason = AD::Reason::CacheProof;
            io_.a_diag.proof_failed();
            navigation_->validation(false);
            ++io_.stats.art8.proof_stale;
            ++io_.stats.art8.fallbacks;
            if (load_cache_repair_) {
              if (stats_)
                ++stats_->load_cache_repair.failed_proofs;
              if (erase_failed_hint) {
                const auto tag = art8::prefix_tag(std::string_view(encoded).substr(0, hit->depth));
                bool erased = navigation_->invalidate_observed(tag, hit->depth, hit->cache_state);
                if (stats_) {
                  if (erased)
                    ++stats_->load_cache_repair.erased;
                  else
                    ++stats_->load_cache_repair.erase_races;
                }
              }
              if (hit->depth && repair_left) {
                repair_depth = hit->depth - 1;
                if (stats_)
                  ++stats_->load_cache_repair.shallower_steps;
              } else if (stats_)
                ++stats_->load_cache_repair.exhausted;
            }
            hit.reset();
          }
      }
      if (repair_depth) {
        io_.perf.Stop(t);
        co_return co_await locate(key, scan, false, cursor, allow_scan_batch, *repair_depth,
                                  repair_left - 1, put_defer);
      }
      if (hit) {
        ++io_.stats.art8.hints;
        ++io_.stats.art8.proof_attempts;
        auto domain = std::move(hit_domain);
        if (domain && hit->token.is_leaf()) {
          if (auto route = re::hint_route(*hit, *domain)) {
            route->node_header = proved_header;
            if (load_cache_repair_ && (cache_depth_limit < 65535 || skipped_retired) && stats_)
              ++stats_->load_cache_repair.ancestor_hits;
            io_.perf.Stop(t);
            co_return Lookup{std::move(*route), true, false, {}};
          }
        }
        if (!hit->token.is_leaf()) {
          auto diag_cached = io_.a_diag.scope(io_, AD::Part::CachedWalk, AD::Reason::Any);
          auto timing = io_.perf.Start(dmindex::perf::Metric::NavigationValidate);
          re::Trace trace;
          std::optional<re::Route> candidate;
          std::optional<re::ReadProof> walk_proof;
          try {
            if (domain && !domain->exact) {
              if (sibling_warm_active() && put_defer) {
                if (stats_)
                  ++stats_->put_batch.v[ClientStats::PutBatchStats::WarmChecks];
                if (!re::slot_cas_token(hit->token) &&
                    re::cache_node_warmed(*navigation_, hit->token)) {
                  if (stats_)
                    ++stats_->put_batch.v[ClientStats::PutBatchStats::WarmAlready];
                } else
                  trace.warm_first = true;
              }
              candidate =
                  co_await re::seek(io_, hit->token, domain->prefix, key, scan, cursor, &trace);
              if (walk_batch_active() && put_defer && candidate && trace.nodes.size() == 1 &&
                  !candidate->node.empty() &&
                  re::retired_node_identity(candidate->node).raw ==
                      re::retired_node_identity(trace.nodes[0].node).raw)
                walk_proof = trace.nodes[0];
              else
                co_await re::validate_trace(io_, trace, {}, immutable_upper_nodes());
            }
          } catch (re::RetryNode &) {
            candidate.reset();
            ++io_.stats.art8.proof_stale;
          } catch (...) {
            timing.Failed();
            io_.perf.Stop(timing);
            throw;
          }
          io_.perf.Stop(timing, bool(candidate));
          io_.perf.Outcome(dmindex::perf::Metric::NavigationValidate, bool(candidate));
          if (candidate) {
            if (load_cache_repair_ && (cache_depth_limit < 65535 || skipped_retired) && stats_)
              ++stats_->load_cache_repair.ancestor_hits;
            io_.perf.Stop(t);
            Lookup result{std::move(*candidate), true, true, std::move(trace.hints)};
            result.pending_walk_proof = walk_proof;
            result.warm_image = std::move(trace.warm_image);
            if (result.warm_image && stats_) {
              auto &i = *result.warm_image;
              auto logical = sizeof(re::WarmNodeImage) +
                             i.image.entries.capacity() * sizeof(re::Entry) +
                             i.image.partial.capacity() + i.prefix.capacity();
              auto &peak = stats_->put_batch.v[ClientStats::PutBatchStats::WarmTempPeak];
              peak = std::max<uint64_t>(peak, logical);
            }
            co_return result;
          }
        }
        if (root_reason != AD::Reason::CacheProof)
          root_reason = AD::Reason::HintUnusable;
        if (cursor)
          cursor->clear();
        navigation_->validation(false);
        ++io_.stats.art8.fallbacks;
      }
      ++io_.stats.art8.root_routes;
      io_.a_diag.root_segment();
      auto fallback = io_.perf.Start(dmindex::perf::Metric::NavigationFallback);
      try {
        for (size_t retry = 0; retry < 100000; ++retry) {
          auto diag_root = io_.a_diag.scope(io_, AD::Part::RootRound, root_reason);
          re::Trace trace;
          std::optional<re::Route> r;
          if (array_cache_ && cache_read_epoch())
            trace = re::array_trace(*array_cache_, topology_.root_address());
          bool again = false;
          try {
            if (cursor) {
              cursor->clear();
              cursor->array_mode = bool(trace.capture);
            }
            r = co_await topology_.locate(key, scan, cursor, &trace);
            io_.a_diag.root_path(trace.nodes.size());
            co_await re::validate_trace(io_, trace, topology_.root_address(),
                                        immutable_upper_nodes());
            if (trace.capture) {
              re::publish_array_trace(*array_cache_, trace);
              if (cursor) {
                cursor->arrays_validated = true;
                array_cache_->observe_cursor(*cursor);
              }
            }
          } catch (re::RetryNode &) {
            again = true;
            io_.a_diag.root_retry();
          }
          if (again) {
            co_await io_.pause();
            continue;
          }
          io_.perf.Stop(fallback);
          if (r) {
            auto source = re::array_source(*r, trace);
            fill_hints(trace.hints);
            io_.perf.Stop(t);
            Lookup out{std::move(*r), false, false, {}, true, std::move(source)};
            if (cfg_.upper_range_hot) {
              out.range_authority = sr::canonical_owner(Bound(out.route.lower), out.route.upper);
              out.authority_origin = 1;
              remember_node_authority(out.route, 1);
            }
            co_return out;
          }
          fill_hints(trace.hints);
          io_.perf.Stop(t);
          co_return std::nullopt;
        }
        throw std::runtime_error("range root route retry bound");
      } catch (...) {
        fallback.Failed();
        io_.perf.Stop(fallback);
        throw;
      }
    } catch (...) {
      t.Failed();
      io_.perf.Stop(t);
      throw;
    }
  }
  void remember_node_authority(const re::Route &r, uint8_t origin) {
    if (!cfg_.upper_range_hot || !meta_cache_ || r.node.empty() || !r.node_header)
      return;
    auto prefix = r.lower;
    const auto h = *r.node_header;
    if (!((h.flags & re::HasEOS) && r.index == 0)) {
      if (prefix.empty())
        return;
      prefix.pop_back();
    }
    if (meta_cache_->admit_node_authority(art8::remote(r.node.address()),
                                          re::retired_node_identity(r.node).raw, std::move(prefix),
                                          origin) &&
        stats_)
      ++stats_->put_batch.v[ClientStats::PutBatchStats::RangeNodeAdmit];
  }
  task<Lookup> range_binding(Lookup value, const std::string &key, bool scan) {
    if (!cfg_.upper_range_hot || value.range_authority)
      co_return value;
    auto source = value.array_source;
    if (source && array_cache_ && array_cache_->usable(source->epoch) &&
        source->root_address == topology_.root_address() &&
        source->node.raw == value.route.node.raw) {
      bool edge = false;
      for (const auto &s : source->slots)
        edge |= s.ordinal == value.route.index && s.token.raw == value.route.leaf.raw;
      if (edge) {
        value.range_authority = sr::canonical_owner(Bound(value.route.lower), value.route.upper);
        value.authority_origin = 2;
        if (meta_cache_ &&
            meta_cache_->admit_node_authority(art8::remote(source->node.address()),
                                              re::retired_node_identity(source->node).raw,
                                              source->prefix, 2) &&
            stats_)
          ++stats_->put_batch.v[ClientStats::PutBatchStats::RangeNodeAdmit];
        if (stats_)
          ++stats_->put_batch.v[ClientStats::PutBatchStats::RangeAuthoritySnapshot];
        co_return value;
      }
    }
    auto a = art8::remote(value.route.leaf.address());
    auto bound = meta_cache_ ? meta_cache_->lookup_authority(a) : nullptr;
    if (bound && bound->range_owner()->contains(key) &&
        align_up(bound->geometry.index_bytes, 64) == value.route.leaf.read_bytes() &&
        (!value.pending_same_owner || (bound->range_owner()->lower() == Bound(value.route.lower) &&
                                       bound->range_owner()->upper() == value.route.upper))) {
      value.range_authority = *bound->range_owner();
      value.authority_generation = bound->generation;
      value.authority_origin = bound->authority_origin();
      value.route.lower = *bound->range_owner()->lower();
      value.route.upper = bound->range_owner()->upper();
      // The range comes from a previously verified object, never from this query
      // or the hash hint's depth/end-char. A fresh Extent generation is checked below.
      if (stats_)
        ++stats_->put_batch.v[ClientStats::PutBatchStats::RangeAuthorityCache];
      co_return value;
    }
    if (meta_cache_ && !value.route.node.empty()) {
      if (stats_)
        ++stats_->put_batch.v[ClientStats::PutBatchStats::RangeNodeLookup];
      auto cert =
          meta_cache_->lookup_node_authority(art8::remote(value.route.node.address()),
                                             re::retired_node_identity(value.route.node).raw);
      if (cert && key.starts_with(cert->range_owner()->prefix)) {
        auto proof = co_await re::read_certified_slot(io_, value.route.node, value.route.index,
                                                      cert->range_owner()->prefix);
        if (proof && cert->authority_epoch() == meta_cache_->table_epoch()) {
          auto owner = sr::canonical_owner(Bound(proof->route.lower), proof->route.upper);
          if (owner.contains(key)) {
            value.route = std::move(proof->route);
            value.cached = true;
            value.internal_hint = false;
            value.admitted = false;
            value.array_source = {};
            value.deferred_scan_batch = false;
            value.pending_put_hint.reset();
            value.pending_walk_proof.reset();
            value.pending_same_owner.reset();
            value.warm_image.reset();
            value.deferred.clear();
            auto prefix = cert->range_owner()->prefix;
            if (!proof->exact)
              prefix += char(value.route.leaf.label());
            value.deferred.push_back({value.route.node, value.route.index, value.route.leaf,
                                      std::move(prefix), proof->exact, false, proof->range});
            value.range_authority = std::move(owner);
            value.authority_generation = 0;
            value.authority_origin = 4;
            if (stats_)
              ++stats_->put_batch.v[ClientStats::PutBatchStats::RangeNodeHit];
            co_return value;
          } else if (stats_)
            ++stats_->put_batch.v[ClientStats::PutBatchStats::RangeNodeOutside];
        } else if (stats_)
          ++stats_->put_batch.v[ClientStats::PutBatchStats::RangeNodeVerifyFail];
      } else if (stats_)
        ++stats_->put_batch.v[ClientStats::PutBatchStats::RangeNodeCold];
    }
    if (stats_)
      ++stats_->put_batch.v[ClientStats::PutBatchStats::RangeAuthorityRoot];
    auto actual = co_await locate(key, scan, true);
    if (!actual || !actual->range_authority)
      throw re::RetryNode{};
    co_return std::move(*actual);
  }
  task<Context> context(Lookup lookup, const std::string &key, bool scan, bool put = false,
                        PutContextFailure *put_failure = nullptr,
                        const DirectMetaCache::WriteObservation *write_observation = nullptr) {
    auto diag_context = io_.a_diag.scope(io_, AD::Part::Context);
    if (cfg_.upper_range_hot)
      lookup = co_await range_binding(std::move(lookup), key, scan);
    const bool owner_only = put && load_owner_prefix_;
    auto source = lookup.array_source;
    const bool phase_sample = stats_ && stats_->compact_route_sample;
    const uint64_t context_mark = phase_sample ? tree_group::perf_wall_ns() : 0;
    try {
      if (source && (!array_cache_ || !array_cache_->usable(source->epoch)))
        throw re::RetryNode{};
      if (stats_ && put)
        ++stats_->put_directory_lookups;
      auto a = art8::remote(lookup.route.leaf.address());
      auto round = cn_read_proxy::enabled.load() ? cn_read_proxy::registry.join(a.mem_id, a.p_addr)
                                                 : nullptr;
      ProxyExtentScope proxy_scope(io_, a, round);
      auto t = io_.perf.Start(dmindex::perf::Metric::CacheAddressLookup);
      auto hit = !owner_only && meta_cache_ ? meta_cache_->lookup(a) : nullptr;
      io_.perf.Stop(t, bool(hit));
      io_.perf.Outcome(dmindex::perf::Metric::CacheAddressLookup, bool(hit));
      if (stats_ && !put) {
        auto &o = stats_->last_compact_query;
        if (hit)
          ++o.meta_hits;
        else
          ++o.meta_misses;
      }
      const bool cached = bool(hit);
      if (stats_ && put && !cached)
        ++stats_->put_directory_reads;
      const auto owner_hint =
          cfg_.upper_range_hot ? extent_header_bytes(cfg_)
          : cfg_.cold_owner_hot
              ? align_up(extent_header_bytes(cfg_) + lookup.route.lower.size() +
                             (lookup.route.upper ? lookup.route.upper->size() : 0),
                         8)
          : owner_only
              ? align_up(64 + (cfg_.delta_ds12 ? ds12::reserved_bytes(cfg_.delta_capacity) : 0) +
                             2 * sizeof(GroupDirEntry) + lookup.route.lower.size() +
                             (lookup.route.upper ? lookup.route.upper->size() : 0),
                         8)
              : 0;
      Bytes bytes(hit          ? ((extent_hot_layout(cfg_) ? 8 : 64) +
                         (cfg_.delta_ds12 && (scan || io_.audit_ds)
                                       ? ds12::reserved_bytes(cfg_.delta_capacity)
                                       : 0))
                  : owner_only ? std::min<uint64_t>(lookup.route.leaf.read_bytes(), owner_hint)
                               : lookup.route.leaf.read_bytes());
      if (owner_only && stats_) {
        ++stats_->load_owner_prefix.requests;
        stats_->load_owner_prefix.initial_bytes += bytes.size();
      }

      const uint64_t context_read_mark = phase_sample ? tree_group::perf_wall_ns() : 0;
      bool two_batch = false;
      Bytes live_ds;
      try {
        if (lookup.pending_same_owner) {
          require(put && owner_only && put_failure && !lookup.pending_put_hint &&
                      !lookup.pending_walk_proof,
                  "same-owner recovery Context scope");
          auto candidate = *lookup.pending_same_owner;
          uint64_t word = 0;
          require(lookup.route.leaf.raw == candidate.current.raw,
                  "same-owner candidate slot identity");
          re::UpperValidationScope accounting(io_);
          // The slot READ has completed before this phase. Both addresses are now
          // known, so the node tail proof and bounded new-Extent owner prefix can
          // execute together without an internal fenced READ chain.
          std::vector<ReadRequest> req{
              {art8::remote(candidate.previous.parent.address()), &word, 8, Purpose::Upper},
              {a, bytes.data(), uint32_t(bytes.size()), Purpose::Directory}};
          co_await io_.read_batch(std::move(req));
          if (!re::valid_live_node_word(candidate.previous.parent, word, candidate.header)) {
            if (stats_)
              ++stats_->put_batch.v[ClientStats::PutBatchStats::SameOwnerHeaderMiss];
            put_failure->kind = PutContextFailure::Kind::SameOwnerMiss;
            cn_read_proxy::registry.header_done(round);
            co_return Context{};
          }
          lookup.route.node_header = candidate.header;
        } else if (lookup.pending_walk_proof) {
          require(put && walk_batch_active() && owner_only && !lookup.pending_put_hint,
                  "single-node Put walk proof");
          auto p = *lookup.pending_walk_proof;
          uint64_t word = 0;
          re::UpperValidationScope accounting(io_);
          if (stats_)
            ++stats_->put_batch.v[ClientStats::PutBatchStats::WalkHeaderBatches];
          std::vector<ReadRequest> requests{
              {art8::remote(p.node.address()), &word, 8, Purpose::Upper},
              {a, bytes.data(), uint32_t(bytes.size()), Purpose::Directory}};
          co_await io_.read_batch(std::move(requests));
          if (!re::valid_live_node_word(p.node, word, p.header)) {
            if (stats_)
              ++stats_->put_batch.v[ClientStats::PutBatchStats::WalkHeaderFailures];
            if (!(std::bit_cast<re::Header>(word).flags & 1))
              remember_retired_node(p.node);
            ++io_.stats.art8.proof_stale;
            ++io_.stats.art8.fallbacks;
            if (navigation_)
              navigation_->validation(false);
            require(put_failure, "Put walk failure result");
            put_failure->kind = PutContextFailure::Kind::Unavailable;
            cn_read_proxy::registry.header_done(round);
            co_return Context{};
          }
          lookup.route.node_header = std::bit_cast<re::Header>(word);
        } else if (lookup.pending_put_hint) {
          require(put && put_batch_active() && owner_only, "Put batch policy scope");
          auto hint = *lookup.pending_put_hint;
          uint64_t word = 0;
          re::UpperValidationScope accounting(io_);
          std::vector<ReadRequest> req{
              {art8::remote(hint.parent.address()), &word, 8, Purpose::Upper},
              {a, bytes.data(), uint32_t(bytes.size()), Purpose::Directory}};
          if (stats_)
            ++stats_->put_batch.v[ClientStats::PutBatchStats::HeaderBatches];
          co_await io_.read_batch(std::move(req));
          auto h = std::bit_cast<re::Header>(word);
          if (!re::range_kind(h.kind) || h.capacity != re::token_capacity(hint.parent) ||
              hint.index >= h.count || !(h.flags & 1) || (h.flags & 2)) {
            if (stats_)
              ++stats_->put_batch.v[(h.flags & 2) ? ClientStats::PutBatchStats::HeaderLocked
                                                  : ClientStats::PutBatchStats::HeaderInvalid];
            require(put_failure, "Put Header failure result");
            if (!(h.flags & 1))
              remember_retired_node(hint.parent);
            put_failure->kind = PutContextFailure::Kind::Header;
            put_failure->hint = hint;
            put_failure->retired = !(h.flags & 1) || !re::range_kind(h.kind) ||
                                   h.capacity != re::token_capacity(hint.parent) ||
                                   hint.index >= h.count;
            // Both reads have completed. Return the failed proof; do not decode or write.
            cn_read_proxy::registry.header_done(round);
            co_return Context{};
          }
          lookup.route.node_header = h;
          if (stats_)
            ++stats_->put_batch.v[ClientStats::PutBatchStats::HeaderValid];
        } else if (lookup.deferred_scan_batch &&
                   !(hit && hit->is_compact_native() &&
                     (hit->geometry.reserved == uint16_t(compact_codec::Kind::Direct) ||
                      hit->geometry.reserved == uint16_t(compact_codec::Kind::ShortSep)))) {
          if (stats_)
            ++stats_->scan_two_batch.meta_fallbacks;
          co_await re::validate_cached_snapshot_edge(io_, *array_cache_, source, lookup.route.index,
                                                     lookup.route.leaf);
          lookup.deferred_scan_batch = false;
        }
        if (lookup.deferred_scan_batch) {
          require(scan && source && array_cache_ && hit, "Scan batch source/meta");
          uint64_t owner_word = 0;
          re::UpperValidationScope accounting(io_);
          std::vector<tree_group::ReadRequest> reads{
              {art8::remote(source->node.address()), &owner_word, 8, Purpose::Upper},
              {a, bytes.data(), uint32_t(bytes.size()), Purpose::Header}};
          if (stats_)
            ++stats_->scan_two_batch.header_batches;
          co_await io_.read_batch(std::move(reads));
          auto node_header = std::bit_cast<re::Header>(owner_word);
          if (!array_cache_->usable(source->epoch) || !re::range_kind(node_header.kind) ||
              node_header.capacity != re::token_capacity(source->node) ||
              !(node_header.flags & 1) || (node_header.flags & 2) ||
              owner_word != std::bit_cast<uint64_t>(source->header)) {
            if (stats_)
              ++stats_->scan_two_batch.header_failures;
            array_cache_->invalidate(source);
            throw re::RetryNode{};
          }
          two_batch = true;
        } else if (!lookup.pending_put_hint && !lookup.pending_walk_proof &&
                   !lookup.pending_same_owner)
          co_await io_.read(a, bytes.data(), bytes.size(),
                            hit ? Purpose::Header : Purpose::Directory);
      } catch (...) {
        cn_read_proxy::registry.header_done(round);
        throw;
      }
      if (cfg_.delta_ds12 && (scan || io_.audit_ds)) {
        auto n = ds12::reserved_bytes(cfg_.delta_capacity);
        auto at = extent_ds_offset(cfg_);
        require(bytes.size() >= at + n, "DS live Header coverage");
        live_ds.assign(bytes.begin() + at, bytes.begin() + at + n);
      }
      if (phase_sample)
        stats_->last_compact_query.diagnostic_context_read_wait_ns +=
            tree_group::perf_wall_ns() - context_read_mark;
      // Covers allocation/budget bypass too: completion handling freezes admission,
      // while original header/generation/owner validation below remains mandatory.
      cn_read_proxy::registry.header_done(round);
      ExtentHeader h{};
      uint32_t gen = 0;
      bool unavailable = false, sealed_snapshot = false;
      auto header_token = io_.detailed_perf
                              ? io_.perf.Start(dmindex::perf::Metric::DHeaderDecodeCheck)
                              : dmindex::perf::Perf::Token{};
      try {
        if (extent_hot_layout(cfg_) && hit) {
          h = hit->geometry;
          std::memcpy(&h.reserve_control, bytes.data(), 8);
          h.next_or_redirect = {};
          h.sealed_reservation_end = UINT64_MAX;
          if (read_sealed_prefix_ && !scan && !put &&
              Control::state(h.reserve_control) == ExtentState::Sealed)
            co_await io_.read(a + extent_sealed_end_offset(cfg_), &h.sealed_reservation_end, 8,
                              Purpose::Header);
        } else
          h = decode_extent_header(bytes, cfg_);
        if (cfg_.upper_range_hot && lookup.authority_generation &&
            lookup.authority_generation != Control::generation(h.reserve_control)) {
          if (meta_cache_ && hit)
            meta_cache_->invalidate(hit);
          throw re::RetryNode{};
        }
        if (read_sealed_prefix_ && !scan && !put &&
            Control::state(h.reserve_control) == ExtentState::Sealed) {
          if (h.sealed_reservation_end != UINT64_MAX) {
            require(h.sealed_reservation_end <= cfg_.delta_capacity &&
                        h.sealed_reservation_end <= extent_tail(h) &&
                        h.sealed_reservation_end % 8 == 0,
                    "invalid sealed reservation boundary");
            h.reserve_control =
                Control::make(Control::generation(h.reserve_control), ExtentState::Sealed,
                              uint32_t(h.sealed_reservation_end));
            sealed_snapshot = true;
            if (stats_)
              ++stats_->sealed_get.ready;
          } else if (stats_)
            ++stats_->sealed_get.not_ready;
        }
        if ((Control::state(h.reserve_control) != ExtentState::Open && !sealed_snapshot) ||
            extent_tail(h) > cfg_.delta_capacity) {
          auto st = Control::state(h.reserve_control);
          auto why = st == ExtentState::Open       ? AD::Reason::TailOverflow
                     : st == ExtentState::Building ? AD::Reason::ExtentBuilding
                     : st == ExtentState::Sealed   ? AD::Reason::ExtentSealed
                     : st == ExtentState::Redirect ? AD::Reason::ExtentRedirect
                                                   : AD::Reason::ExtentOther;
          io_.a_diag.failure(why);
          io_.a_diag.busy_seen(io_, why, a.p_addr, Control::generation(h.reserve_control));
          if (lookup.cached) {
            ++io_.stats.art8.proof_stale;
            ++io_.stats.art8.fallbacks;
            if (navigation_)
              navigation_->validation(false);
          }
          unavailable = true;
        }
        gen = Control::generation(h.reserve_control);
        if (!unavailable && hit && hit->generation != gen) {
          io_.a_diag.failure(AD::Reason::MetaGeneration);
          meta_cache_->invalidate(hit);
          throw re::RetryNode{};
        }
      } catch (...) {
        if (header_token) {
          header_token.Failed();
          io_.perf.Stop(header_token);
        }
        throw;
      }
      io_.perf.Stop(header_token);
      if (unavailable) {
        if (put && stats_ && stats_->put_api_profile.active && lookup.cached)
          stats_->put_api_profile.recovery = true;
        if (lookup.pending_put_hint && stats_)
          ++stats_->put_batch.v[ClientStats::PutBatchStats::ExtentUnavailable];
        const auto state = Control::state(h.reserve_control);
        uint64_t observed = h.reserve_control;
        bool waited = false;
        if (!read_phase_ &&
            (state == ExtentState::Sealed || state == ExtentState::Building ||
             (state == ExtentState::Open && extent_tail(h) > cfg_.delta_capacity))) {
          observed = co_await wait_for_maintenance(a, h.reserve_control);
          waited = true;
        }
        if (put_failure && lookup.pending_put_hint && lookup.route.node_header &&
            lookup.route.node_header->kind == re::AppendWireKind &&
            Control::generation(observed) == Control::generation(h.reserve_control) &&
            Control::state(observed) == ExtentState::Redirect) {
          put_failure->refresh_header =
              re::CachedHeaderProof{*lookup.pending_put_hint, *lookup.route.node_header};
          if (stats_) {
            ++stats_->put_batch.v[ClientStats::PutBatchStats::RefreshHeaderSaved];
            stats_->put_batch.v[ClientStats::PutBatchStats::RefreshHeaderAfterWait] += waited;
          }
        }
        if (put_failure && lookup.pending_same_owner) {
          if (stats_)
            ++stats_->put_batch.v[ClientStats::PutBatchStats::SameOwnerUnavailable];
          put_failure->kind = PutContextFailure::Kind::SameOwnerMiss;
          co_return Context{};
        }
        // Only a previously proved cached leaf may retry through the cache.
        // Owner/proof errors keep their original root fallback; each request has
        // at most four such retries before restoring the existing root path.
        if (!scan && busy_cache_retry_ && navigation_ && lookup.cached && !lookup.internal_hint) {
          if (stats_)
            ++stats_->busy_cache.contexts;
          if (put_failure) {
            put_failure->kind = PutContextFailure::Kind::BusyLeaf;
            co_return Context{};
          }
          throw RetryBusyCachedLeaf{};
        }
        if (put_failure) {
          put_failure->kind = PutContextFailure::Kind::Unavailable;
          co_return Context{};
        }
        throw re::RetryNode{};
      }
      if (owner_only) {
        const bool encoded = compact_native::flagged(h) || h.reserved == li_native::Flag;
        const size_t begin = extent_hot_layout(cfg_) ? extent_header_bytes(cfg_)
                             : encoded               ? 64
                                       : 64 + sizeof(GroupDirEntry) * size_t(h.group_count);
        size_t needed = extent_hot_layout(cfg_) ? extent_header_bytes(cfg_) : 64;
        for (auto ref : {h.low_fence, h.high_fence}) {
          if (!ref.offset) {
            require(!ref.bytes, "tight null key ref");
            continue;
          }
          const size_t end = size_t(ref.offset) + ref.bytes;
          require(ref.offset >= begin && end <= h.index_bytes &&
                      (!encoded || end <= h.group_dir_offset),
                  "Put owner ref outside metadata");
          needed = std::max(needed, end);
        }
        if (needed > bytes.size()) {
          const auto old = bytes.size();
          bytes.resize(needed);
          if (stats_) {
            ++stats_->load_owner_prefix.fallbacks;
            stats_->load_owner_prefix.fallback_bytes += needed - old;
          }
          co_await io_.read(a + old, bytes.data() + old, needed - old, Purpose::Directory);
        }
        auto bound = [&](KeyRef ref) -> std::optional<std::string_view> {
          if (!ref.offset)
            return {};
          return std::string_view(reinterpret_cast<const char *>(bytes.data() + ref.offset),
                                  ref.bytes);
        };
        const std::optional<std::string_view> expected_low{lookup.route.lower};
        const std::optional<std::string_view> expected_high =
            lookup.route.upper ? std::optional<std::string_view>(*lookup.route.upper)
                               : std::nullopt;
        auto owner = cfg_.upper_range_hot
                         ? *lookup.range_authority
                         : sr::canonical_owner(Bound(lookup.route.lower), lookup.route.upper);
        if ((!cfg_.upper_range_hot &&
             (bound(h.low_fence) != expected_low || bound(h.high_fence) != expected_high)) ||
            !owner.contains(key)) {
          if (lookup.pending_same_owner && put_failure) {
            if (stats_)
              ++stats_->put_batch.v[ClientStats::PutBatchStats::SameOwnerOwnerMiss];
            put_failure->kind = PutContextFailure::Kind::SameOwnerMiss;
            co_return Context{};
          }
          if (lookup.pending_put_hint && stats_)
            ++stats_->put_batch.v[ClientStats::PutBatchStats::OwnerMismatch];
          io_.a_diag.failure(AD::Reason::OwnerBounds);
          ++io_.stats.art8.proof_mismatch;
          if (navigation_)
            navigation_->validation(false);
          throw re::RetryNode{};
        }
        if (lookup.pending_same_owner) {
          const auto &candidate = *lookup.pending_same_owner;
          const auto &previous = candidate.previous;
          auto encoded = art8::encode_key(key);
          auto tag = art8::prefix_tag(std::string_view(encoded).substr(0, previous.depth));
          bool filled =
              navigation_ && re::cache_record(*navigation_, tag, previous.depth, previous.parent,
                                              previous.index, candidate.current,
                                              {uint16_t(previous.token.label() + 1),
                                               uint16_t(previous.end_char + 1)},
                                              previous.cache_state, previous.bound_prefix());
          if (stats_) {
            ++stats_->put_batch.v[ClientStats::PutBatchStats::SameOwnerAccepted];
            stats_->put_batch.v[ClientStats::PutBatchStats::SameOwnerCacheRaces] += !filled;
          }
        }
        if (lookup.cached && navigation_)
          navigation_->validation(true);
        if (!lookup.deferred.empty())
          fill_hints(lookup.deferred);
        if (lookup.warm_image)
          warm_cached_siblings(*lookup.warm_image);
        if (stats_)
          ++stats_->load_owner_prefix.validated;
        if (lookup.pending_put_hint && stats_)
          ++stats_->put_batch.v[ClientStats::PutBatchStats::ContextValid];
        // Put uses Header/owner/leaf only; rebuild independently reads the old image.
        // No partial TightMetaBlob is constructed or published to the query cache.
        std::shared_ptr<const TightMetaBlob> write_meta;
        if (load_write_context_cache_ && meta_cache_ && write_observation)
          write_meta = meta_cache_->make_write(a, h, std::move(bytes), *write_observation,
                                               lookup.range_authority, lookup.authority_origin);
        co_return Context{std::move(lookup), h,     a,    std::move(write_meta), std::move(owner),
                          std::move(round),  false, false};
      }
      if (!hit) {
        bytes.resize(h.index_bytes);
        hit = io_.perf.Measure(dmindex::perf::Metric::MetaConstruct, [&] {
          return TightMetaBlob::create(a, h, std::move(bytes), lookup.range_authority,
                                       meta_cache_ ? meta_cache_->table_epoch() : 0,
                                       lookup.authority_origin);
        });
      }
      auto owner = [&] {
        if (cfg_.upper_range_hot) {
          require(hit->range_owner().has_value(), "Upper-range full metadata authority");
          return *hit->range_owner();
        }
        Bound low, high;
        auto copy_token = io_.detailed_perf
                              ? io_.perf.Start(dmindex::perf::Metric::DOwnerBoundsCopy)
                              : dmindex::perf::Perf::Token{};
        try {
          low = copy(hit->bound(h.low_fence));
          high = copy(hit->bound(h.high_fence));
        } catch (...) {
          if (copy_token) {
            copy_token.Failed();
            io_.perf.Stop(copy_token);
          }
          throw;
        }
        io_.perf.Stop(copy_token);
        auto decode_token = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DOwnerDecode)
                                              : dmindex::perf::Perf::Token{};
        try {
          auto decoded = sr::decode_owner(low, high);
          io_.perf.Stop(decode_token);
          return decoded;
        } catch (...) {
          if (decode_token) {
            decode_token.Failed();
            io_.perf.Stop(decode_token);
          }
          throw;
        }
      }();
      auto range_token = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DOwnerRangeCheck)
                                           : dmindex::perf::Perf::Token{};
      try {
        bool mismatch =
            !owner.contains(key) && (!scan || (lookup.cached && !lookup.internal_hint && !source));
        // Hash hits are hints, never ownership proofs. Keep the MN owner check
        // for leaf hits too, before using the recovered Upper range for LI prefix.
        bool key_mismatch = mismatch;
        mismatch = mismatch || owner.lower() != Bound(lookup.route.lower) ||
                   owner.upper() != lookup.route.upper;
        if (two_batch && !owner.contains(key))
          mismatch = true;
        if (mismatch && lookup.pending_put_hint && stats_)
          ++stats_->put_batch.v[ClientStats::PutBatchStats::OwnerMismatch];
        if (mismatch) {
          io_.a_diag.failure(key_mismatch ? AD::Reason::OwnerKey : AD::Reason::OwnerBounds);
          ++io_.stats.art8.proof_mismatch;
          if (lookup.cached)
            ++io_.stats.art8.fallbacks;
          if (navigation_)
            navigation_->validation(false);
          throw re::RetryNode{};
        }
      } catch (...) {
        if (range_token) {
          range_token.Failed();
          io_.perf.Stop(range_token);
        }
        throw;
      }
      io_.perf.Stop(range_token);
      if (stats_ && put && meta_cache_ && !cached)
        ++stats_->put_directory_admissions;
      if (meta_cache_ && !cached)
        hit = io_.perf.Measure(dmindex::perf::Metric::MetaCacheMissAdmit,
                               [&] { return meta_cache_->publish(std::move(hit)); });
      if (lookup.cached) {
        if (lookup.internal_hint)
          ++io_.stats.art8.fast_internal;
        else
          ++io_.stats.art8.fast_leaf;
        if (navigation_)
          navigation_->validation(true);
      }
      if (!lookup.deferred.empty())
        fill_hints(lookup.deferred);
      if (lookup.warm_image)
        warm_cached_siblings(*lookup.warm_image);
      // Admit only authoritative trace entries carrying their original bounds;
      // never manufacture an entry range from a canonicalized owner.
      owner = [&] {
        Bound low;
        auto copy_token = io_.detailed_perf
                              ? io_.perf.Start(dmindex::perf::Metric::DOwnerBoundsCopy)
                              : dmindex::perf::Perf::Token{};
        try {
          low = Bound(lookup.route.lower);
        } catch (...) {
          if (copy_token) {
            copy_token.Failed();
            io_.perf.Stop(copy_token);
          }
          throw;
        }
        io_.perf.Stop(copy_token);
        auto canonical_token = io_.detailed_perf
                                   ? io_.perf.Start(dmindex::perf::Metric::DOwnerCanonical)
                                   : dmindex::perf::Perf::Token{};
        try {
          auto decoded = sr::canonical_owner(low, lookup.route.upper);
          io_.perf.Stop(canonical_token);
          return decoded;
        } catch (...) {
          if (canonical_token) {
            canonical_token.Failed();
            io_.perf.Stop(canonical_token);
          }
          throw;
        }
      }();
      if (source && !array_cache_->usable(source->epoch))
        throw re::RetryNode{};
      if (phase_sample)
        stats_->last_compact_query.diagnostic_context_ns +=
            tree_group::perf_wall_ns() - context_mark;
      io_.a_diag.end_busy(io_, a.p_addr, gen);
      if (lookup.pending_put_hint && stats_)
        ++stats_->put_batch.v[ClientStats::PutBatchStats::ContextValid];
      Context result{
          std::move(lookup), h, a, std::move(hit), std::move(owner), std::move(round), two_batch,
          sealed_snapshot};
      if (cfg_.delta_ds12 && (scan || io_.audit_ds)) {
        const auto n = ds12::reserved_bytes(cfg_.delta_capacity);
        result.ds_wire = std::move(live_ds);
        if (stats_) {
          ++stats_->ds.v[ClientStats::DSStats::HeaderBatches];
          stats_->ds.v[ClientStats::DSStats::RemoteBytes] += n;
        }
      }
      co_return result;
    } catch (re::RetryNode &) {
      if (source && array_cache_)
        array_cache_->invalidate(source);
      throw;
    }
  }
  std::vector<Record> parse(std::span<const uint8_t> b, bool delta = false,
                            bool force_base_crc = false, const Context *context = nullptr) {
    std::vector<Record> out;
    for (size_t p = 0; p < b.size();) {
      RecordHeader h{};
      if (b.size() - p < sizeof(h))
        record_size_failure(b, p, h, delta, context, true);
      std::memcpy(&h, b.data() + p, sizeof(h));
      if (!valid_record_size(h, b.size() - p))
        record_size_failure(b, p, h, delta, context);
      auto wire = b.subspan(p, h.total_bytes);
      auto &policy = io_.stats.query_crc_policy;
      if (delta) {
        ++policy.Delta_records;
        ++policy.Delta_checked;
      } else
        ++policy.Base_records;
      const bool check_crc = delta || force_base_crc || io_.validate_query_base_crc;
      if (check_crc) {
        if (!delta)
          ++policy.Base_checked;
        auto row = decode_record(wire);
        if (!row) {
          if (delta && !read_phase_)
            throw DeltaNotReady{};
          throw art8::RetryRoute{};
        }
        out.push_back(std::move(*row));
      } else {
        ++policy.Base_skipped;
        for (size_t i = 12ULL + h.key_len + h.value_len; i < wire.size(); ++i)
          if (wire[i])
            throw art8::RetryRoute{};
        auto *bytes = reinterpret_cast<const char *>(wire.data() + 12);
        out.push_back({std::string(bytes, h.key_len), std::string(bytes + h.key_len, h.value_len)});
      }
      p += h.total_bytes;
    }
    return out;
  }

  task<std::vector<Record>> read_li(Context &c, std::string_view query, size_t limit, bool exact) {
    require(c.meta->is_li(), "LI reader format");
    li_native::View view(c.meta->geometry, c.meta->wire);
    auto span = io_.perf.Measure(dmindex::perf::Metric::CandidateSelect, [&] {
      auto q = view.query(query, c.owner.prefix);
      return std::pair(view.pos(q.first),
                       view.pos(std::min<uint64_t>(view.n, uint64_t(q.second) + limit)));
    });
    require(span.first <= span.second && span.second <= c.header.base_bytes, "LI query byte range");
    Bytes b(span.second - span.first), d(extent_tail(c.header));
    auto offset = c.header.base_offset + span.first;
    if (stats_) {
      auto &o = stats_->last_compact_query;
      o.logical_base_bytes += b.size();
      o.logical_delta_bytes += d.size();
      if (!b.empty() || !d.empty())
        ++o.payload_stages;
    }
    if (!b.empty() && !d.empty() && offset + b.size() == extent_delta_offset(c.header, cfg_)) {
      if (stats_ && !exact) {
        ++stats_->scan_contiguous_base_delta_reads;
        stats_->scan_contiguous_base_bytes += b.size();
        stats_->scan_contiguous_delta_bytes += d.size();
        ++stats_->scan_contiguous_wqe_savings;
      }
      auto prepare_join = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DPayloadPrepare)
                                            : dmindex::perf::Perf::Token{};
      try {
        Bytes joined(b.size() + d.size());
        io_.perf.Stop(prepare_join);
        auto payload = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DPayloadCall)
                                         : dmindex::perf::Perf::Token{};
        try {
          co_await io_.read(c.addr + offset, joined.data(), joined.size(),
                            Purpose::CoalescedPayload);
        } catch (...) {
          payload.Failed();
          io_.perf.Stop(payload);
          throw;
        }
        io_.perf.Stop(payload);
        auto copy = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DJoinedCopy)
                                      : dmindex::perf::Perf::Token{};
        std::memcpy(b.data(), joined.data(), b.size());
        std::memcpy(d.data(), joined.data() + b.size(), d.size());
        io_.perf.Stop(copy);
      } catch (...) {
        if (prepare_join) {
          prepare_join.Failed();
          io_.perf.Stop(prepare_join);
        }
        throw;
      }
    } else {
      auto prepare_requests = io_.detailed_perf
                                  ? io_.perf.Start(dmindex::perf::Metric::DPayloadPrepare)
                                  : dmindex::perf::Perf::Token{};
      try {
        std::vector<ReadRequest> req;
        if (!b.empty())
          req.push_back({c.addr + offset, b.data(), uint32_t(b.size()), Purpose::Base});
        if (!d.empty())
          req.push_back({c.addr + extent_delta_offset(c.header, cfg_), d.data(), uint32_t(d.size()),
                         Purpose::Delta});
        if (stats_ && !exact && req.size() == 2) {
          ++stats_->scan_delta_first_base_combined_batches;
          stats_->scan_delta_first_base_combined_wqes += 2;
          stats_->scan_delta_first_base_combined_bytes += b.size() + d.size();
          ++stats_->scan_delta_first_base_stage_savings;
        }
        io_.perf.Stop(prepare_requests);
        if (!req.empty()) {
          auto payload = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DPayloadCall)
                                           : dmindex::perf::Perf::Token{};
          try {
            co_await io_.read_batch(std::move(req));
          } catch (...) {
            payload.Failed();
            io_.perf.Stop(payload);
            throw;
          }
          io_.perf.Stop(payload);
        }
      } catch (...) {
        if (prepare_requests) {
          prepare_requests.Failed();
          io_.perf.Stop(prepare_requests);
        }
        throw;
      }
    }
    if (stats_ && !exact && !b.empty()) {
      ++stats_->scan_first_base_reads;
      stats_->scan_first_base_bytes += b.size();
    }
    auto base = io_.perf.Measure(io_.detailed_perf ? dmindex::perf::Metric::DBaseParse
                                                   : dmindex::perf::Metric::RecordParse,
                                 [&] { return parse(b, false, false, &c); });
    if (io_.detailed_perf) {
      io_.detailed_base_records += base.size();
      io_.detailed_base_parse_bytes += b.size();
    }
    std::vector<ScanDeltaRecord> delta;
    std::vector<Record> ds;
    auto parse_delta = [&] {
      ds = io_.measure_delta_parse([&] { return parse(d, true, false, &c); });
    };
    bool pending_delta = false;
    try {
      parse_delta();
    } catch (const DeltaNotReady &) {
      pending_delta = true;
    }
    if (pending_delta)
      co_await retry_delta(c, d, parse_delta);
    if (io_.detailed_perf) {
      io_.detailed_delta_records += ds.size();
      io_.detailed_delta_parse_bytes += d.size();
    }
    classify_query(query, base, ds);
    uint32_t pos = 0;
    for (auto &r : base)
      require(c.owner.contains(r.key), "LI Base owner");
    delta.reserve(ds.size());
    for (auto &r : ds) {
      require(c.owner.contains(r.key), "LI Delta owner");
      auto step = align_up(12 + r.key.size() + r.value.size(), 8);
      delta.push_back({pos, std::move(r)});
      pos += step;
    }
    io_.perf.Measure(io_.detailed_perf ? dmindex::perf::Metric::DDeltaReduce
                                       : dmindex::perf::Metric::SortMerge,
                     [&] { reduce_scan_delta(delta); });
    if (stats_)
      ++stats_->delta_passes;
    auto out = io_.perf.Measure(
        io_.detailed_perf ? dmindex::perf::Metric::DResultMerge : dmindex::perf::Metric::SortMerge,
        [&] { return merge_scan_vectors(base, delta, query, limit, exact); });
    if (!frozen_read()) {
      tree_group::DetailedIoReasonScope reason(io_, tree_group::DetailedIoReason::ExtentPost);
      auto post = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DPostCheck)
                                    : dmindex::perf::Perf::Token{};
      try {
        auto control = co_await tree_group::read_word(io_, c.addr);
        if (!valid_post_control(c, control)) {
          io_.a_diag.failure(Control::generation(control) !=
                                     Control::generation(c.header.reserve_control)
                                 ? AD::Reason::PostGeneration
                                 : AD::Reason::PostState);
          throw art8::RetryRoute{};
        }
      } catch (...) {
        post.Failed();
        io_.perf.Stop(post);
        throw;
      }
      io_.perf.Stop(post);
    }
    co_return out;
  }
  template <class B, class D>
  void classify_query(std::string_view key, const std::vector<B> &base,
                      const std::vector<D> &delta) {
    if (!stats_ || stats_->last_compact_query.classified)
      return;
    auto &o = stats_->last_compact_query;
    o.classified = true;
    bool b = std::any_of(base.begin(), base.end(), [&](auto &r) { return r.key == key; });
    bool d = std::any_of(delta.begin(), delta.end(), [&](auto &r) { return r.key == key; });
    o.query_class = b   ? CompactQueryClass::BaseMember
                    : d ? CompactQueryClass::DeltaOnly
                        : CompactQueryClass::GlobalAbsent;
  }
  void first_plan(unsigned lo, unsigned hi, bool spec, uint64_t bytes) {
    if (!stats_ || stats_->last_compact_query.first_read)
      return;
    auto &o = stats_->last_compact_query;
    o.first_read = true;
    o.first_lo = lo;
    o.first_hi = hi;
    o.speculative = spec;
    o.first_base_bytes = bytes;
  }
  task<std::vector<Record>> read_compact(Context &c, std::string_view query, size_t limit,
                                         bool exact) {
    auto view_token = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DView)
                                        : dmindex::perf::Perf::Token{};
    try {
      require(c.meta->is_compact_native(), "compact reader format");
      compact_native::View view(c.meta->geometry, c.meta->wire);
      unsigned ds_rank_hi = view.n, ds_rank_lo = view.n;
      io_.perf.Stop(view_token);
      auto span = io_.perf.Measure(dmindex::perf::Metric::CandidateSelect, [&] {
        auto query_token = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DCodecQuery)
                                             : dmindex::perf::Perf::Token{};
        try {
          auto q = view.query(query, c.owner.prefix);
          ds_rank_hi = q.hi;
          ds_rank_lo = q.lo;
          io_.perf.Stop(query_token);
          auto range_token = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DRangePlan)
                                               : dmindex::perf::Perf::Token{};
          try {
            require(q.kind != compact_codec::ResultKind::SpeculativeCandidate,
                    "safe codec returned speculative");
            unsigned lo = q.lo, hi = q.hi;
            if (exact) {
              if (q.proven_absent || lo == view.n)
                lo = hi = 0;
              else if (c.meta->geometry.reserved == uint16_t(compact_codec::Kind::DirectGrouped) ||
                       c.meta->geometry.reserved == uint16_t(compact_codec::Kind::SpanGrouped) ||
                       c.meta->geometry.reserved == uint16_t(compact_codec::Kind::ShortSep) ||
                       c.meta->geometry.reserved ==
                           uint16_t(compact_codec::Kind::FixedRankShortSep5))
                hi = std::min<uint64_t>(view.n, std::max<uint64_t>(uint64_t(lo) + 1, q.hi));
              else
                hi = lo + 1;
            } else
              hi = std::min<uint64_t>(view.n, uint64_t(hi) + limit);
            io_.perf.Stop(range_token);
            auto pos_token = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DPos)
                                               : dmindex::perf::Perf::Token{};
            try {
              auto a = view.pos(lo), b = view.pos(hi);
              io_.perf.Stop(pos_token);
              auto plan_token = io_.detailed_perf
                                    ? io_.perf.Start(dmindex::perf::Metric::DRangePlan)
                                    : dmindex::perf::Perf::Token{};
              try {
                first_plan(lo, hi, false, b - a);
              } catch (...) {
                plan_token.Failed();
                io_.perf.Stop(plan_token);
                throw;
              }
              io_.perf.Stop(plan_token);
              return std::pair(a, b);
            } catch (...) {
              if (pos_token) {
                pos_token.Failed();
                io_.perf.Stop(pos_token);
              }
              throw;
            }
          } catch (...) {
            if (range_token) {
              range_token.Failed();
              io_.perf.Stop(range_token);
            }
            throw;
          }
        } catch (...) {
          if (query_token) {
            query_token.Failed();
            io_.perf.Stop(query_token);
          }
          throw;
        }
      });
      require(span.first <= span.second && span.second <= c.header.base_bytes,
              "compact query byte range");
      auto buffer_token = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DPayloadPrepare)
                                            : dmindex::perf::Perf::Token{};
      try {
        QueryRecordScratch::Lease scratch_lease(query_scratch_);
        const size_t base_size = span.second - span.first;
        size_t delta_size = extent_tail(c.header);
        c.ds_delta_start = 0;
        c.ds_spans = {};
        c.ds_span_count = delta_size ? 1 : 0;
        c.ds_spans[0] = {0, uint32_t(delta_size), 0};
        if (cfg_.delta_ds12 && !exact) {
          auto decision = io_.perf.Measure(dmindex::perf::Metric::DDSPlan, [&] {
            auto ctx = ds12::context(c.meta->geometry, c.meta->wire, cfg_);
            return ds12::plan(ctx, c.header.reserve_control, c.ds_wire, query, ds_rank_hi, limit,
                              cfg_.delta_capacity, ds_max_spans_);
          });
          if (stats_) {
            auto &v = stats_->ds.v;
            ++v[ClientStats::DSStats::PlanCalls];
            v[ClientStats::DSStats::ReadEntries] += ds12::Control::count(c.header.reserve_control);
            if (decision.fallback == ds12::Fallback::NotReady)
              ++v[ClientStats::DSStats::FallbackNotReady];
            if (decision.fallback == ds12::Fallback::Capacity)
              ++v[ClientStats::DSStats::FallbackCapacity];
            if (decision.fallback == ds12::Fallback::Generation)
              ++v[ClientStats::DSStats::FallbackGeneration];
          }
          if (decision.fallback == ds12::Fallback::None) {
            c.ds_delta_start = decision.begin;
            delta_size = decision.bytes;
            c.ds_spans = decision.spans;
            c.ds_span_count = decision.span_count;
            if (stats_ && decision.span_count == 2)
              ++stats_->ds.v[ClientStats::DSStats::TwoSpanReads];
            if (stats_) {
              auto &v = stats_->ds.v;
              v[ClientStats::DSStats::Candidates] += decision.candidates;
              v[ClientStats::DSStats::SpanRecords] += decision.span_records;
              v[ClientStats::DSStats::SpanBytes] += decision.bytes;
              if (!decision.bytes)
                ++v[ClientStats::DSStats::SkipDelta];
            }
          }
        }
        query_scratch_.prepare(base_size, delta_size);
        auto b = std::span<uint8_t>(query_scratch_.payload).first(base_size);
        auto d = std::span<uint8_t>(query_scratch_.payload).subspan(base_size, delta_size);
        auto offset = c.header.base_offset + span.first;
        io_.perf.Stop(buffer_token);
        if (stats_) {
          auto &o = stats_->last_compact_query;
          o.logical_base_bytes += b.size();
          o.logical_delta_bytes += d.size();
          if (!b.empty() || !d.empty())
            ++o.payload_stages;
        }
        auto safe_payload_mark = tree_group::perf_wall_ns();
        if (!b.empty() && !d.empty() &&
            offset + b.size() == extent_delta_offset(c.header, cfg_) + c.ds_delta_start) {
          if (stats_ && !exact) {
            ++stats_->scan_contiguous_base_delta_reads;
            stats_->scan_contiguous_base_bytes += b.size();
            stats_->scan_contiguous_delta_bytes += c.ds_spans[0].bytes;
            ++stats_->scan_contiguous_wqe_savings;
          }
          auto prepare_join = io_.detailed_perf
                                  ? io_.perf.Start(dmindex::perf::Metric::DPayloadPrepare)
                                  : dmindex::perf::Perf::Token{};
          try {
            auto joined =
                std::span<uint8_t>(query_scratch_.payload).first(b.size() + c.ds_spans[0].bytes);
            io_.perf.Stop(prepare_join);
            auto payload = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DPayloadCall)
                                             : dmindex::perf::Perf::Token{};
            try {
              if (c.ds_span_count < 2)
                co_await io_.read(c.addr + offset, joined.data(), joined.size(),
                                  Purpose::CoalescedPayload);
              else {
                std::vector<ReadRequest> req{
                    {c.addr + offset, joined.data(), uint32_t(joined.size()),
                     Purpose::CoalescedPayload},
                    {c.addr + extent_delta_offset(c.header, cfg_) + c.ds_spans[1].begin,
                     d.data() + c.ds_spans[0].bytes, c.ds_spans[1].bytes, Purpose::Delta}};
                co_await io_.read_batch(std::move(req));
              }
            } catch (...) {
              payload.Failed();
              io_.perf.Stop(payload);
              throw;
            }
            io_.perf.Stop(payload);
            // b/d are views into the joined payload; no split copy and no empty timer.
          } catch (...) {
            if (prepare_join) {
              prepare_join.Failed();
              io_.perf.Stop(prepare_join);
            }
            throw;
          }
        } else {
          auto prepare_requests = io_.detailed_perf
                                      ? io_.perf.Start(dmindex::perf::Metric::DPayloadPrepare)
                                      : dmindex::perf::Perf::Token{};
          try {
            std::vector<ReadRequest> req;
            if (!b.empty())
              req.push_back({c.addr + offset, b.data(), uint32_t(b.size()), Purpose::Base});
            size_t packed = 0;
            for (unsigned i = 0; i < c.ds_span_count; ++i) {
              auto s = c.ds_spans[i];
              req.push_back({c.addr + extent_delta_offset(c.header, cfg_) + s.begin,
                             d.data() + packed, s.bytes, Purpose::Delta});
              packed += s.bytes;
            }
            require(packed == d.size(), "DS payload packed range");
            if (stats_ && !exact && !b.empty() && !d.empty()) {
              ++stats_->scan_delta_first_base_combined_batches;
              stats_->scan_delta_first_base_combined_wqes += req.size();
              stats_->scan_delta_first_extra_delta_wqes += req.size() - 2;
              stats_->scan_delta_first_base_combined_bytes += b.size() + d.size();
              ++stats_->scan_delta_first_base_stage_savings;
            }
            io_.perf.Stop(prepare_requests);
            if (!req.empty()) {
              auto payload = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DPayloadCall)
                                               : dmindex::perf::Perf::Token{};
              try {
                co_await io_.read_batch(std::move(req));
              } catch (...) {
                payload.Failed();
                io_.perf.Stop(payload);
                throw;
              }
              io_.perf.Stop(payload);
            }
          } catch (...) {
            if (prepare_requests) {
              prepare_requests.Failed();
              io_.perf.Stop(prepare_requests);
            }
            throw;
          }
        }
        if (stats_ && (!b.empty() || !d.empty()))
          stats_->last_compact_query.first_payload_wait_ns +=
              tree_group::perf_wall_ns() - safe_payload_mark;
        if (stats_ && !exact && !b.empty()) {
          ++stats_->scan_first_base_reads;
          stats_->scan_first_base_bytes += b.size();
        }
        auto parse_views = [&](std::span<const uint8_t> bytes, auto &rows, bool is_delta,
                               bool append = false) {
          try {
            QueryRecordScratch::parse(
                bytes, rows,
                [&](auto record, uint32_t expected) {
                  auto &policy = io_.stats.query_crc_policy;
                  if (is_delta) {
                    ++policy.Delta_records;
                    ++policy.Delta_checked;
                  } else {
                    ++policy.Base_records;
                    if (!io_.validate_query_base_crc) {
                      ++policy.Base_skipped;
                      return true;
                    }
                    ++policy.Base_checked;
                  }
                  auto metric =
                      is_delta ? dmindex::perf::Metric::DDeltaCRC : dmindex::perf::Metric::DBaseCRC;
                  auto crc_token =
                      io_.detailed_perf ? io_.perf.Start(metric) : dmindex::perf::Perf::Token{};
                  const bool paired = is_delta && io_.crc_pair_active;
                  const uint64_t pair_begin = paired ? tree_group::perf_wall_ns() : 0;
                  auto actual = tree_group::crc32c(record, 8);
                  if (is_delta && io_.observation_enabled) {
                    ++io_.crc_pairs.total_crc_calls;
                    io_.crc_pairs.total_crc_bytes += record.size();
                    if (paired) {
                      ++io_.crc_pairs.crc_calls;
                      io_.crc_pairs.crc_bytes += record.size();
                      io_.crc_pairs.crc_wall_ns += tree_group::perf_wall_ns() - pair_begin;
                    }
                  }
                  if (io_.detailed_perf) {
                    auto &counts = io_.stats.query_crc[is_delta ? 1 : 0];
                    ++counts.calls;
                    counts.bytes += record.size();
                  }
                  io_.perf.Stop(crc_token, actual == expected);
                  return actual == expected;
                },
                append);
          } catch (const QueryRecordSizeError &e) {
            record_size_failure(bytes, e.offset, e.header, is_delta, &c, e.short_header);
          } catch (const std::runtime_error &e) {
            if (is_delta && (!read_phase_ || c.scan_two_batch || cfg_.delta_ds12) &&
                (std::string_view(e.what()) == "query record CRC mismatch" ||
                 std::string_view(e.what()) == "query record padding mismatch"))
              throw DeltaNotReady{};
            throw;
          }
        };
        auto &base = query_scratch_.base;
        auto &ds = query_scratch_.delta_rows;
        auto &delta = query_scratch_.delta;
        try {
          io_.perf.Measure(io_.detailed_perf ? dmindex::perf::Metric::DBaseParse
                                             : dmindex::perf::Metric::RecordParse,
                           [&] { parse_views(b, base, false); });
          auto parse_delta = [&] {
            io_.measure_delta_parse([&] {
              ds.clear();
              size_t packed = 0;
              for (unsigned i = 0; i < c.ds_span_count; ++i) {
                auto size = c.ds_spans[i].bytes;
                parse_views(d.subspan(packed, size), ds, true, true);
                packed += size;
              }
              require(packed == d.size(), "DS parse packed range");
            });
          };
          bool pending_delta = false;
          try {
            parse_delta();
          } catch (const DeltaNotReady &) {
            pending_delta = true;
          }
          if (pending_delta)
            co_await retry_delta(c, d, parse_delta);
        } catch (const std::runtime_error &e) {
          // Size failures keep their original require exceptions; CRC/padding are retryable.
          if (std::string_view(e.what()) == "query record CRC mismatch" ||
              std::string_view(e.what()) == "query record padding mismatch") {
            io_.a_diag.failure(AD::Reason::BaseValidation);
            throw art8::RetryRoute{};
          }
          throw;
        }
        if (io_.detailed_perf) {
          io_.detailed_base_records += base.size();
          io_.detailed_base_parse_bytes += b.size();
          io_.detailed_delta_records += ds.size();
          io_.detailed_delta_parse_bytes += d.size();
        }
        // Sampled plans use captured g/N/T and already-read Base; no extra remote/key oracle.
        if (cfg_.delta_ds12 && !exact && stats_ && stats_->ds_sample &&
            cfg_.delta_ds_code_bits == 16) {
          using D = ClientStats::DSStats;
          auto &v = stats_->ds.v;
          auto ctx = ds12::context(c.meta->geometry, c.meta->wire, cfg_);
          ++v[D::ShadowExtentSamples];
          auto plan = [&](unsigned spans, bool old = false, std::optional<int> upper = {}) {
            return ds12::plan(ctx, c.header.reserve_control, c.ds_wire, query, ds_rank_hi, limit,
                              cfg_.delta_capacity, spans, old, upper);
          };
          auto one = plan(1), two = plan(2), old = plan(1, true);
          auto requests = [&](const ds12::Plan &p, bool all = false) {
            uint64_t n = uint64_t(!b.empty()) + (all ? p.candidate_runs : p.span_count);
            if (!b.empty() && p.candidates &&
                offset + b.size() == extent_delta_offset(c.header, cfg_) + p.begin)
              --n;
            return n;
          };
          if (one.fallback != ds12::Fallback::None)
            ++v[D::ShadowFallback];
          else {
            ++v[D::ShadowReady];
            v[D::Shadow12Candidates] += old.candidates;
            v[D::Shadow16Candidates] += one.candidates;
            v[D::Shadow12CandidateBytes] += old.candidate_bytes;
            v[D::Shadow16CandidateBytes] += one.candidate_bytes;
            v[D::Shadow12SingleBytes] += old.bytes;
            v[D::Shadow16SingleBytes] += one.bytes;
            v[D::Shadow16TwoBytes] += two.bytes;
            v[D::Shadow16Runs] += one.candidate_runs;
            v[D::Shadow16RunBytes] += one.candidate_bytes;
            v[D::ShadowBaseBytes] += b.size();
            v[D::Shadow12SingleRequests] += requests(old);
            v[D::Shadow16SingleRequests] += requests(one);
            v[D::Shadow16TwoRequests] += requests(two);
            v[D::Shadow16RunRequests] += requests(one, true);
            if (ds_rank_hi >= view.n || limit > view.n - ds_rank_hi)
              ++v[D::BaseEndpointOwnerEnd];
            else {
              auto j = ds_rank_hi + limit - 1;
              if (j < ds_rank_lo || j - ds_rank_lo >= base.size())
                ++v[D::BaseEndpointMissing];
              else {
                auto fine = ctx.project.code(base[j - ds_rank_lo].key),
                     coarse = ctx.upper(ds_rank_hi, limit);
                require(fine >= 0 && fine <= coarse, "DS sampled Base bound order");
                ++v[D::BaseEndpointCovered];
                v[D::BaseEndpointCoarseCandidates] += one.candidates;
                v[D::BaseEndpointCoarseCandidateBytes] += one.candidate_bytes;
                v[D::BaseEndpointCoarseSingleBytes] += one.bytes;
                v[D::BaseEndpointCoarseTwoBytes] += two.bytes;
                v[D::BaseEndpointCoarseSingleRequests] += requests(one);
                v[D::BaseEndpointCoarseTwoRequests] += requests(two);
                v[D::BaseEndpointSame] += fine == coarse;
                v[D::BaseEndpointCoarseCode] += coarse;
                v[D::BaseEndpointFineCode] += fine;
                auto fone = plan(1, false, fine), ftwo = plan(2, false, fine);
                v[D::BaseEndpointFineCandidates] += fone.candidates;
                v[D::BaseEndpointFineCandidateBytes] += fone.candidate_bytes;
                v[D::BaseEndpointFineSingleBytes] += fone.bytes;
                v[D::BaseEndpointFineTwoBytes] += ftwo.bytes;
                v[D::BaseEndpointFineSingleRequests] += requests(fone);
                v[D::BaseEndpointFineTwoRequests] += requests(ftwo);
                v[D::BaseEndpointFineSkipped] += !fone.bytes;
              }
            }
          }
        }
        auto classify = io_.detailed_perf
                            ? io_.perf.Start(dmindex::perf::Metric::DClassifyOwnerDeltaBuild)
                            : dmindex::perf::Perf::Token{};
        try {
          classify_query(query, base, ds);
          uint32_t pos = 0;
          for (auto &r : base)
            require(c.owner.contains(r.key), "compact Base owner");
          for (auto &r : ds) {
            require(c.owner.contains(r.key), "compact Delta owner");
            auto step = align_up(12 + r.key.size() + r.value.size(), 8);
            require(delta.size() < delta.capacity(), "scratch Delta capacity");
            auto packed = uint32_t(reinterpret_cast<const uint8_t *>(r.key.data()) - d.data() - 12);
            auto physical = c.ds_span_count == 2 && packed >= c.ds_spans[0].bytes
                                ? c.ds_spans[1].begin + packed - c.ds_spans[0].bytes
                                : c.ds_delta_start + packed;
            require(physical + step <= extent_tail(c.header), "DS record physical offset");
            delta.push_back({physical, r});
            pos += step;
          }
        } catch (...) {
          classify.Failed();
          io_.perf.Stop(classify);
          throw;
        }
        io_.perf.Stop(classify);
        io_.perf.Measure(io_.detailed_perf ? dmindex::perf::Metric::DDeltaReduce
                                           : dmindex::perf::Metric::SortMerge,
                         [&] { reduce_scan_delta_views(delta); });
        if (stats_)
          ++stats_->delta_passes;
        auto out =
            io_.perf.Measure(io_.detailed_perf ? dmindex::perf::Metric::DResultMerge
                                               : dmindex::perf::Metric::SortMerge,
                             [&] { return merge_scan_views(base, delta, query, limit, exact); });
        if (cfg_.delta_ds12 && io_.audit_ds && exact) {
          auto ctx = ds12::context(c.meta->geometry, c.meta->wire, cfg_);
          auto n = ds12::audit(ctx, c.header.reserve_control, c.ds_wire, d, cfg_.delta_capacity);
          if (stats_) {
            stats_->ds.v[ClientStats::DSStats::AuditRecords] += n;
            ++stats_->ds.v[ClientStats::DSStats::AuditExtents];
          }
          if (ds_rank_lo < view.n && (ds_rank_lo % 5 == 4 || ds_rank_lo + 1 == view.n) &&
              !base.empty() && base.front().key == query)
            require(ds12::packed(ctx.bounds, ds_rank_lo / 5, ctx.project.bits) ==
                        unsigned(ctx.project.code(query)),
                    "DS audit Base upper-code table");
        }
        const bool complete_captured_view =
            c.scan_two_batch && !exact && c.owner.contains(query) && out.size() == limit;
        if (stats_ && c.scan_two_batch) {
          if (complete_captured_view)
            ++stats_->scan_two_batch.completed;
          else
            ++stats_->scan_two_batch.payload_fallbacks;
        }
        // The captured generation/T prefix and Base are append-stable and addresses
        // are never reused. A later Seal/Redirect cannot change this completed view.
        // Incomplete/cross-Extent results retain the original post-control check.
        if (!frozen_read() && !complete_captured_view) {
          tree_group::DetailedIoReasonScope reason(io_, tree_group::DetailedIoReason::ExtentPost);
          auto post = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DPostCheck)
                                        : dmindex::perf::Perf::Token{};
          try {
            auto control = co_await tree_group::read_word(io_, c.addr);
            if (!valid_post_control(c, control)) {
              io_.a_diag.failure(Control::generation(control) !=
                                         Control::generation(c.header.reserve_control)
                                     ? AD::Reason::PostGeneration
                                     : AD::Reason::PostState);
              throw art8::RetryRoute{};
            }
          } catch (...) {
            post.Failed();
            io_.perf.Stop(post);
            throw;
          }
          io_.perf.Stop(post);
        }
        co_return out;
      } catch (...) {
        if (buffer_token) {
          buffer_token.Failed();
          io_.perf.Stop(buffer_token);
        }
        throw;
      }
    } catch (...) {
      if (view_token) {
        view_token.Failed();
        io_.perf.Stop(view_token);
      }
      throw;
    }
  }
  task<std::vector<Record>> read_blind(Context &c, std::string_view query, size_t limit,
                                       bool exact) {
    auto view_token = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DView)
                                        : dmindex::perf::Perf::Token{};
    try {
      require(c.meta->is_compact_native(), "compact reader format");
      compact_native::View view(c.meta->geometry, c.meta->wire);
      unsigned ds_rank_hi = view.n, ds_rank_lo = view.n;
      io_.perf.Stop(view_token);
      auto selection = io_.perf.Measure(io_.detailed_perf ? dmindex::perf::Metric::DCodecQuery
                                                          : dmindex::perf::Metric::CandidateSelect,
                                        [&] { return view.query(query, c.owner.prefix); });
      auto range_token = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DRangePlan)
                                           : dmindex::perf::Perf::Token{};
      try {
        require(selection.lo <= selection.hi && selection.hi <= view.n &&
                    selection.hi - selection.lo <= 1,
                "B typed bounds");
        bool speculative = selection.kind == compact_codec::ResultKind::SpeculativeCandidate;
        if (speculative)
          require(selection.lo < view.n && selection.hi == selection.lo + 1 &&
                      !selection.proven_absent,
                  "B speculative contract");
        unsigned initial_begin = selection.lo;
        unsigned initial_end =
            exact ? ((selection.proven_absent || initial_begin == view.n) ? initial_begin
                                                                          : initial_begin + 1)
                  : std::min<uint64_t>(view.n, uint64_t(selection.hi) + limit);
        io_.perf.Stop(range_token);
        auto pos_token = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DPos)
                                           : dmindex::perf::Perf::Token{};
        try {
          auto span = std::pair(view.pos(initial_begin), view.pos(initial_end));
          io_.perf.Stop(pos_token);
          const bool observe_first = stats_ && !stats_->last_compact_query.first_read;
          auto plan_token = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DRangePlan)
                                              : dmindex::perf::Perf::Token{};
          try {
            first_plan(initial_begin, initial_end, speculative, span.second - span.first);
          } catch (...) {
            plan_token.Failed();
            io_.perf.Stop(plan_token);
            throw;
          }
          io_.perf.Stop(plan_token);
          require(span.first <= span.second && span.second <= c.header.base_bytes,
                  "compact query byte range");
          auto buffer_token = io_.detailed_perf
                                  ? io_.perf.Start(dmindex::perf::Metric::DPayloadPrepare)
                                  : dmindex::perf::Perf::Token{};
          try {
            Bytes b(span.second - span.first), d(extent_tail(c.header));
            auto offset = c.header.base_offset + span.first;
            io_.perf.Stop(buffer_token);
            if (stats_) {
              auto &o = stats_->last_compact_query;
              o.logical_base_bytes += b.size();
              o.logical_delta_bytes += d.size();
              if (!b.empty() || !d.empty())
                ++o.payload_stages;
            }
            auto first_wait_mark = tree_group::perf_wall_ns();
            if (!b.empty() && !d.empty() &&
                offset + b.size() == extent_delta_offset(c.header, cfg_)) {
              if (stats_ && !exact) {
                ++stats_->scan_contiguous_base_delta_reads;
                stats_->scan_contiguous_base_bytes += b.size();
                stats_->scan_contiguous_delta_bytes += d.size();
                ++stats_->scan_contiguous_wqe_savings;
              }
              auto prepare_join = io_.detailed_perf
                                      ? io_.perf.Start(dmindex::perf::Metric::DPayloadPrepare)
                                      : dmindex::perf::Perf::Token{};
              try {
                Bytes joined(b.size() + d.size());
                io_.perf.Stop(prepare_join);
                auto payload = io_.detailed_perf
                                   ? io_.perf.Start(dmindex::perf::Metric::DPayloadCall)
                                   : dmindex::perf::Perf::Token{};
                try {
                  co_await io_.read(c.addr + offset, joined.data(), joined.size(),
                                    Purpose::CoalescedPayload);
                } catch (...) {
                  payload.Failed();
                  io_.perf.Stop(payload);
                  throw;
                }
                io_.perf.Stop(payload);
                auto copy = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DJoinedCopy)
                                              : dmindex::perf::Perf::Token{};
                std::memcpy(b.data(), joined.data(), b.size());
                std::memcpy(d.data(), joined.data() + b.size(), d.size());
                io_.perf.Stop(copy);
              } catch (...) {
                if (prepare_join) {
                  prepare_join.Failed();
                  io_.perf.Stop(prepare_join);
                }
                throw;
              }
            } else {
              auto prepare_requests = io_.detailed_perf
                                          ? io_.perf.Start(dmindex::perf::Metric::DPayloadPrepare)
                                          : dmindex::perf::Perf::Token{};
              try {
                std::vector<ReadRequest> req;
                if (!b.empty())
                  req.push_back({c.addr + offset, b.data(), uint32_t(b.size()), Purpose::Base});
                if (!d.empty())
                  req.push_back({c.addr + extent_delta_offset(c.header, cfg_), d.data(),
                                 uint32_t(d.size()), Purpose::Delta});
                if (stats_ && !exact && req.size() == 2) {
                  ++stats_->scan_delta_first_base_combined_batches;
                  stats_->scan_delta_first_base_combined_wqes += 2;
                  stats_->scan_delta_first_base_combined_bytes += b.size() + d.size();
                  ++stats_->scan_delta_first_base_stage_savings;
                }
                io_.perf.Stop(prepare_requests);
                if (!req.empty()) {
                  auto payload = io_.detailed_perf
                                     ? io_.perf.Start(dmindex::perf::Metric::DPayloadCall)
                                     : dmindex::perf::Perf::Token{};
                  try {
                    co_await io_.read_batch(std::move(req));
                  } catch (...) {
                    payload.Failed();
                    io_.perf.Stop(payload);
                    throw;
                  }
                  io_.perf.Stop(payload);
                }
              } catch (...) {
                if (prepare_requests) {
                  prepare_requests.Failed();
                  io_.perf.Stop(prepare_requests);
                }
                throw;
              }
            }
            if (stats_ && (!b.empty() || !d.empty()))
              stats_->last_compact_query.first_payload_wait_ns +=
                  tree_group::perf_wall_ns() - first_wait_mark;
            if (stats_ && !exact && !b.empty()) {
              ++stats_->scan_first_base_reads;
              stats_->scan_first_base_bytes += b.size();
            }
            auto base = io_.perf.Measure(io_.detailed_perf ? dmindex::perf::Metric::DBaseParse
                                                           : dmindex::perf::Metric::RecordParse,
                                         [&] { return parse(b, false, false, &c); });
            if (io_.detailed_perf) {
              io_.detailed_base_records += base.size();
              io_.detailed_base_parse_bytes += b.size();
            }
            std::vector<ScanDeltaRecord> delta;
            std::vector<Record> ds;
            auto parse_delta = [&] {
              ds = io_.measure_delta_parse([&] { return parse(d, true, false, &c); });
            };
            bool pending_delta = false;
            try {
              parse_delta();
            } catch (const DeltaNotReady &) {
              pending_delta = true;
            }
            if (pending_delta)
              co_await retry_delta(c, d, parse_delta);
            if (io_.detailed_perf) {
              io_.detailed_delta_records += ds.size();
              io_.detailed_delta_parse_bytes += d.size();
            }
            uint32_t pos = 0;
            auto witness_owner = io_.detailed_perf
                                     ? io_.perf.Start(dmindex::perf::Metric::DWitnessLocal)
                                     : dmindex::perf::Perf::Token{};
            try {
              for (auto &r : base)
                require(c.owner.contains(r.key), "compact Base owner");
              require(base.size() == initial_end - initial_begin, "B first READ record count");
            } catch (...) {
              witness_owner.Failed();
              io_.perf.Stop(witness_owner);
              throw;
            }
            io_.perf.Stop(witness_owner);
            unsigned rank = initial_begin;
            bool rank_known = true;
            if (speculative) {
              require(!base.empty(), "B completed READ witness required");
              const auto witness_begin = exact && stats_ ? tree_group::perf_wall_ns() : 0;
              if (exact && blind_get::witness_only()) {
                // Get needs candidate key equality, not an ordered insertion rank.
                // The witness is the completed Base READ; Delta merge remains unchanged.
                const bool equal =
                    io_.perf.Measure(io_.detailed_perf ? dmindex::perf::Metric::DWitnessLocal
                                                       : dmindex::perf::Metric::CandidateSelect,
                                     [&] { return base.front().key == query; });
                rank_known = equal;
                if (!equal)
                  base.clear();
              } else {
                rank = io_.perf.Measure(io_.detailed_perf ? dmindex::perf::Metric::DWitnessLocal
                                                          : dmindex::perf::Metric::CandidateSelect,
                                        [&] {
                                          return view.refine(query, c.owner.prefix, selection,
                                                             base.front().key);
                                        });
                if (exact && stats_)
                  ++stats_->last_compact_query.b_get_rank_calls;
              }
              if (exact && stats_) {
                auto &o = stats_->last_compact_query;
                ++o.b_get_key_checks;
                o.b_get_processing_ns += tree_group::perf_wall_ns() - witness_begin;
              }
            }
            if (observe_first) {
              auto &o = stats_->last_compact_query;
              o.rank_observed = rank_known;
              o.refined_rank = rank_known ? rank : ~uint32_t(0);
              o.candidate_deviated = speculative && rank_known && rank != initial_begin;
            }
            if (!exact) {
              auto witness_plan = io_.detailed_perf
                                      ? io_.perf.Start(dmindex::perf::Metric::DWitnessLocal)
                                      : dmindex::perf::Perf::Token{};
              try {
                unsigned target_end = std::min<uint64_t>(view.n, uint64_t(rank) + limit);
                unsigned repair_lo = rank, repair_hi = rank;
                if (rank < initial_begin)
                  repair_hi = std::min(initial_begin, target_end);
                else if (target_end > initial_end) {
                  repair_lo = std::max(rank, initial_end);
                  repair_hi = target_end;
                }
                std::vector<Record> repaired;
                io_.perf.Stop(witness_plan);
                if (repair_lo < repair_hi) {
                  auto repair_pos = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DPos)
                                                      : dmindex::perf::Perf::Token{};
                  unsigned a = 0, z = 0;
                  try {
                    a = view.pos(repair_lo);
                    z = view.pos(repair_hi);
                  } catch (...) {
                    repair_pos.Failed();
                    io_.perf.Stop(repair_pos);
                    throw;
                  }
                  io_.perf.Stop(repair_pos);
                  auto repair_prepare = io_.detailed_perf
                                            ? io_.perf.Start(dmindex::perf::Metric::DPayloadPrepare)
                                            : dmindex::perf::Perf::Token{};
                  try {
                    Bytes bytes(z - a);
                    io_.perf.Stop(repair_prepare);
                    auto mark = tree_group::perf_wall_ns();
                    {
                      tree_group::DetailedIoReasonScope repair_reason(
                          io_, tree_group::DetailedIoReason::Repair);
                      auto transfer = io_.detailed_perf
                                          ? io_.perf.Start(dmindex::perf::Metric::DRepairPayload)
                                          : dmindex::perf::Perf::Token{};
                      try {
                        co_await io_.read(c.addr + c.header.base_offset + a, bytes.data(),
                                          bytes.size(), Purpose::Base);
                      } catch (...) {
                        transfer.Failed();
                        io_.perf.Stop(transfer);
                        throw;
                      }
                      io_.perf.Stop(transfer);
                    }
                    if (stats_) {
                      auto &o = stats_->last_compact_query;
                      ++o.repair_stages;
                      ++o.payload_stages;
                      o.logical_base_bytes += bytes.size();
                      o.repair_bytes += bytes.size();
                      o.repair_wait_ns += tree_group::perf_wall_ns() - mark;
                      o.repair_left |= repair_lo < initial_begin;
                      o.repair_right |= repair_lo >= initial_end;
                      ++stats_->scan_followup_base_reads;
                    }
                    repaired =
                        io_.perf.Measure(io_.detailed_perf ? dmindex::perf::Metric::DBaseParse
                                                           : dmindex::perf::Metric::RecordParse,
                                         [&] { return parse(bytes, false, false, &c); });
                    if (io_.detailed_perf) {
                      io_.detailed_base_records += repaired.size();
                      io_.detailed_base_parse_bytes += bytes.size();
                    }
                    require(repaired.size() == repair_hi - repair_lo, "B repair READ record count");
                    for (auto &r : repaired)
                      require(c.owner.contains(r.key), "B repaired owner");
                  } catch (...) {
                    if (repair_prepare) {
                      repair_prepare.Failed();
                      io_.perf.Stop(repair_prepare);
                    }
                    throw;
                  }
                }
                auto rebuild = io_.detailed_perf
                                   ? io_.perf.Start(dmindex::perf::Metric::DWitnessLocal)
                                   : dmindex::perf::Perf::Token{};
                try {
                  auto first = std::move(base);
                  base.clear();
                  base.reserve(target_end - rank);
                  for (unsigned i = rank; i < target_end; ++i) {
                    if (i >= initial_begin && i < initial_end)
                      base.push_back(std::move(first[i - initial_begin]));
                    else {
                      require(i >= repair_lo && i < repair_hi, "B rank not covered by actual READ");
                      base.push_back(std::move(repaired[i - repair_lo]));
                    }
                  }

                  io_.perf.Stop(rebuild);
                } catch (...) {
                  if (rebuild) {
                    rebuild.Failed();
                    io_.perf.Stop(rebuild);
                  }
                  throw;
                }
              } catch (...) {
                if (witness_plan) {
                  witness_plan.Failed();
                  io_.perf.Stop(witness_plan);
                }
                throw;
              }
            }
            auto classify = io_.detailed_perf
                                ? io_.perf.Start(dmindex::perf::Metric::DClassifyOwnerDeltaBuild)
                                : dmindex::perf::Perf::Token{};
            try {
              classify_query(query, base, ds);

              delta.reserve(ds.size());
              for (auto &r : ds) {
                require(c.owner.contains(r.key), "compact Delta owner");
                auto step = align_up(12 + r.key.size() + r.value.size(), 8);
                delta.push_back({pos, std::move(r)});
                pos += step;
              }
            } catch (...) {
              classify.Failed();
              io_.perf.Stop(classify);
              throw;
            }
            io_.perf.Stop(classify);
            io_.perf.Measure(io_.detailed_perf ? dmindex::perf::Metric::DDeltaReduce
                                               : dmindex::perf::Metric::SortMerge,
                             [&] { reduce_scan_delta(delta); });
            if (stats_)
              ++stats_->delta_passes;
            auto out = io_.perf.Measure(
                io_.detailed_perf ? dmindex::perf::Metric::DResultMerge
                                  : dmindex::perf::Metric::SortMerge,
                [&] { return merge_scan_vectors(base, delta, query, limit, exact); });
            if (!frozen_read()) {
              tree_group::DetailedIoReasonScope reason(io_,
                                                       tree_group::DetailedIoReason::ExtentPost);
              auto post = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DPostCheck)
                                            : dmindex::perf::Perf::Token{};
              try {
                auto control = co_await tree_group::read_word(io_, c.addr);
                if (!valid_post_control(c, control)) {
                  io_.a_diag.failure(Control::generation(control) !=
                                             Control::generation(c.header.reserve_control)
                                         ? AD::Reason::PostGeneration
                                         : AD::Reason::PostState);
                  throw art8::RetryRoute{};
                }
              } catch (...) {
                post.Failed();
                io_.perf.Stop(post);
                throw;
              }
              io_.perf.Stop(post);
            }
            co_return out;
          } catch (...) {
            if (buffer_token) {
              buffer_token.Failed();
              io_.perf.Stop(buffer_token);
            }
            throw;
          }
        } catch (...) {
          if (pos_token) {
            pos_token.Failed();
            io_.perf.Stop(pos_token);
          }
          throw;
        }
      } catch (...) {
        if (range_token) {
          range_token.Failed();
          io_.perf.Stop(range_token);
        }
        throw;
      }
    } catch (...) {
      if (view_token) {
        view_token.Failed();
        io_.perf.Stop(view_token);
      }
      throw;
    }
  }

  task<std::vector<Record>> read(Context &c, std::string_view query, size_t limit, bool exact) {
    if (!c.round && cn_read_proxy::enabled.load())
      c.round = cn_read_proxy::registry.join(c.addr.mem_id, c.addr.p_addr);
    ProxyExtentScope proxy_scope(io_, c.addr, c.round);
    auto clipped = query;
    auto low = c.owner.lower();
    if (low && clipped < *low)
      clipped = *low;
    if (auto high = c.owner.upper(); high && clipped >= *high)
      co_return std::vector<Record>{};
    if (stats_ && !stats_->last_compact_query.classified && !c.owner.contains(query)) {
      stats_->last_compact_query.classified = true;
      stats_->last_compact_query.query_class = CompactQueryClass::GlobalAbsent;
    }
    if (cfg_.delta_ds12 && !exact && !c.meta->is_compact_native() && stats_)
      ++stats_->ds.v[ClientStats::DSStats::FallbackFormat];
    if (c.meta->is_compact_native()) {
      if (c.meta->geometry.reserved == uint16_t(compact_codec::Kind::Blind))
        co_return co_await read_blind(c, clipped, limit, exact);
      co_return co_await read_compact(c, clipped, limit, exact);
    }
    if (c.meta->is_li())
      co_return co_await read_li(c, clipped, limit, exact);
    size_t group = c.meta->predecessor(clipped), remaining = limit;
    bool first = true;
    std::vector<Record> base;
    std::vector<ScanDeltaRecord> delta;
    for (;;) {
      size_t end = group;
      uint64_t count = 0;
      // First-group records before the query cannot count toward Scan-L.
      // If its fence is below the query, its usable count is unknown: count
      // only subsequent groups. This trades bounded over-read for one-shot
      // coverage; keep the existing exact merge/certification fallback.
      auto first_pivot = c.meta->group(group).pivot;
      const bool uncertain_first = first && !exact && (!first_pivot || clipped > *first_pivot);
      while (end < c.meta->geometry.group_count &&
             (end == group || (!exact && count < remaining))) {
        if (end != group || !uncertain_first)
          count += c.meta->group(end).record_count;
        ++end;
      }
      auto first_group = c.meta->group(group), last_group = c.meta->group(end - 1);
      uint32_t offset = first_group.payload_offset,
               n = last_group.payload_offset + last_group.payload_bytes - offset;
      Bytes b(n), d(first ? extent_tail(c.header) : 0);
      if (stats_) {
        auto &o = stats_->last_compact_query;
        o.logical_base_bytes += b.size();
        o.logical_delta_bytes += d.size();
        if (!b.empty() || !d.empty())
          ++o.payload_stages;
      }
      auto raw_payload_mark = tree_group::perf_wall_ns();
      if (n && d.size() && offset + n == extent_delta_offset(c.header, cfg_)) {
        if (stats_ && !exact) {
          ++stats_->scan_contiguous_base_delta_reads;
          stats_->scan_contiguous_base_bytes += n;
          stats_->scan_contiguous_delta_bytes += d.size();
          ++stats_->scan_contiguous_wqe_savings;
        }
        Bytes joined(n + d.size());
        co_await io_.read(c.addr + offset, joined.data(), joined.size(), Purpose::CoalescedPayload);
        std::memcpy(b.data(), joined.data(), n);
        std::memcpy(d.data(), joined.data() + n, d.size());
      } else {
        std::vector<ReadRequest> reads;
        if (n)
          reads.push_back({c.addr + offset, b.data(), n, Purpose::Base});
        if (!d.empty())
          reads.push_back({c.addr + extent_delta_offset(c.header, cfg_), d.data(),
                           uint32_t(d.size()), Purpose::Delta});
        if (!reads.empty()) {
          if (stats_ && !exact && reads.size() == 2) {
            ++stats_->scan_delta_first_base_combined_batches;
            stats_->scan_delta_first_base_combined_wqes += 2;
            stats_->scan_delta_first_base_combined_bytes += n + d.size();
            ++stats_->scan_delta_first_base_stage_savings;
          }
          co_await io_.read_batch(std::move(reads));
        }
      }
      if (stats_ && (n || !d.empty()))
        stats_->last_compact_query.first_payload_wait_ns +=
            tree_group::perf_wall_ns() - raw_payload_mark;
      if (stats_) {
        stats_->base_groups += end - group;
        if (!exact && n) {
          if (first) {
            ++stats_->scan_first_base_reads;
            stats_->scan_first_base_bytes += n;
          } else
            ++stats_->scan_followup_base_reads;
        }
      }
      auto rows = io_.perf.Measure(io_.detailed_perf ? dmindex::perf::Metric::DBaseParse
                                                     : dmindex::perf::Metric::RecordParse,
                                   [&] { return parse(b, false, false, &c); });
      if (io_.detailed_perf) {
        io_.detailed_base_records += rows.size();
        io_.detailed_base_parse_bytes += b.size();
      }
      for (auto &r : rows) {
        require(c.owner.contains(r.key), "Base owner mismatch");
        base.push_back(std::move(r));
      }
      if (first) {
        std::vector<Record> ds;
        auto parse_delta = [&] {
          ds = io_.measure_delta_parse([&] { return parse(d, true, false, &c); });
        };
        bool pending_delta = false;
        try {
          parse_delta();
        } catch (const DeltaNotReady &) {
          pending_delta = true;
        }
        if (pending_delta)
          co_await retry_delta(c, d, parse_delta);
        if (io_.detailed_perf) {
          io_.detailed_delta_records += ds.size();
          io_.detailed_delta_parse_bytes += d.size();
        }
        classify_query(query, base, ds);
        uint32_t pos = 0;
        delta.reserve(ds.size());
        for (auto &r : ds) {
          require(c.owner.contains(r.key), "Delta owner mismatch");
          auto step = align_up(12 + r.key.size() + r.value.size(), 8);
          delta.push_back({pos, std::move(r)});
          pos += step;
        }
        io_.perf.Measure(io_.detailed_perf ? dmindex::perf::Metric::DDeltaReduce
                                           : dmindex::perf::Metric::SortMerge,
                         [&] { reduce_scan_delta(delta); });
        if (stats_)
          ++stats_->delta_passes;
        first = false;
      }
      auto out =
          io_.perf.Measure(io_.detailed_perf ? dmindex::perf::Metric::DResultMerge
                                             : dmindex::perf::Metric::SortMerge,
                           [&] { return merge_scan_vectors(base, delta, query, limit, exact); });
      bool covered = end == c.meta->geometry.group_count;
      if (!covered && out.size() == limit)
        covered = out.back().key < *c.meta->group(end).pivot;
      if (exact || covered) {
        if (!frozen_read()) {
          tree_group::DetailedIoReasonScope reason(io_, tree_group::DetailedIoReason::ExtentPost);
          auto post = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DPostCheck)
                                        : dmindex::perf::Perf::Token{};
          try {
            auto control = co_await tree_group::read_word(io_, c.addr);
            if (!valid_post_control(c, control)) {
              io_.a_diag.failure(Control::generation(control) !=
                                         Control::generation(c.header.reserve_control)
                                     ? AD::Reason::PostGeneration
                                     : AD::Reason::PostState);
              throw art8::RetryRoute{};
            }
          } catch (...) {
            post.Failed();
            io_.perf.Stop(post);
            throw;
          }
          io_.perf.Stop(post);
        }
        co_return out;
      }
      auto boundary = *c.meta->group(end).pivot;
      size_t certified = 0;
      for (auto &r : out)
        certified += r.key < boundary;
      remaining = limit - certified;
      group = end;
    }
  }

  // CN-only publication hint. No new route-cache fields or remote reads.
  // Exact parent-cache lookup is just a hint: mutate still locks that parent,
  // checks its incoming token, locks the child, then checks the old leaf.
  std::optional<re::Location> publication_location(const re::Route &r) {
    if (r.node.empty()) {
      if (parent_hint_active())
        io_.publish_count(re::PC::ParentRoot);
      return re::Location{{}, 0, r.leaf, "", true, {}, 0, true, {}};
    }
    if (!r.node_header) {
      if (parent_hint_active())
        io_.publish_count(re::PC::ParentNoContext);
      return {};
    }
    auto h = *r.node_header;
    std::string before = r.lower;
    const bool eos = (h.flags & re::HasEOS) && r.index == 0;
    if (!eos) {
      if (before.empty())
        return {};
      before.pop_back();
    }
    if (before.size() < h.prefix_length) {
      if (parent_hint_active())
        io_.publish_count(re::PC::ParentBadPrefix);
      return {};
    }
    before.resize(before.size() - h.prefix_length);
    if (before.empty()) {
      if (parent_hint_active())
        io_.publish_count(re::PC::ParentRoot);
      return re::Location{r.node, r.index, r.leaf, "", false, {}, 0, true, h};
    }
    if (!navigation_) {
      if (parent_hint_active())
        io_.publish_count(re::PC::ParentNoNav);
      return {};
    }
    auto encoded = art8::encode_key(before);
    encoded.pop_back();
    if (encoded.size() > 65535)
      return {};
    auto parent = re::cache_hint(*navigation_, art8::prefix_tag(encoded), uint16_t(encoded.size()));
    if (parent && load_owner_prefix_ &&
        !re::cached_prefix_matches(*navigation_, *parent, art8::decode_domain(encoded), true))
      parent.reset();
    if (!parent) {
      if (parent_hint_active())
        io_.publish_count(re::PC::ParentCacheMiss);
      return {};
    }
    if (!parent_hint_active()) {
      if (parent->root_owner || parent->token.raw != r.node.raw)
        return {};
      return re::Location{r.node,        r.index, r.leaf, std::move(before), false, parent->parent,
                          parent->index, false,   h};
    }
    if (parent->root_owner || parent->token.is_leaf() ||
        parent->token.label() != uint8_t(before.back())) {
      io_.publish_count(re::PC::ParentKindMismatch);
      return {};
    }
    if (re::slot_cas_token(parent->token) != re::slot_cas_token(r.node)) {
      io_.publish_count(re::PC::ParentKindMismatch);
      return {};
    }
    const bool same = parent->token.address() == r.node.address() &&
                      re::token_capacity(parent->token) == re::token_capacity(r.node);
    if (same && parent->token.label() != r.node.label())
      io_.publish_count(re::PC::ParentLabelOnly);
    if (!same)
      io_.publish_count(re::PC::ParentStaleChild);
    auto expected = re::with_label(r.node, parent->token.label());
    return re::Location{expected,      r.index, r.leaf, std::move(before), false, parent->parent,
                        parent->index, false,   h};
  }
  void fill_publication_hint(const re::PublicationHint &hint) {
    if (!parent_hint_active() || !navigation_ || !hint.resolved ||
        (!hint.published && !hint.from_root))
      return;
    auto &w = hint.where;
    auto token = hint.current;
    if (w.top || w.root_leaf)
      re::cache_record_root(*navigation_, art8::prefix_tag(""), 0, topology_.root_address() + 8,
                            token, std::string_view{});
    else {
      auto path = art8::encode_key(w.prefix);
      path.pop_back();
      if (path.size() > 65535)
        return;
      re::cache_record(*navigation_, art8::prefix_tag(path), uint16_t(path.size()), w.parent,
                       w.parent_index, token,
                       {uint16_t(token.label() + 1), uint16_t(token.label() + 1)}, 0,
                       std::string_view(w.prefix).substr(0, w.prefix.size() - 1));
    }
    io_.publish_count(re::PC::ParentBackfill);
  }
  task<bool> publish(const Owner &owner, const re::Route &initial_route,
                     const std::vector<Fresh> &fresh, std::optional<re::CachedHint> hint = {},
                     std::string_view key = {}, bool *cache_updated = nullptr) {
    auto route = initial_route;
    auto old = route.leaf;
    struct PublishCounter {
      Io &io;
      ClientStats *stats;
      tree_group::IoCounters before;
      re::PC detail{};
      re::PC *previous;
      size_t kind;
      PublishCounter(Io &v, ClientStats *s, size_t k)
          : io(v), stats(s), before(v.stats.by[0]), previous(v.range_publish), kind(k) {
        io.range_publish = &detail;
        ++detail.values[re::PC::Attempts];
      }
      ~PublishCounter() {
        io.range_publish = previous;
        if (stats) {
          auto &a = io.stats.by[0];
          auto &b = stats->publish_upper_io;
          ++b.attempts;
          b.reads += a.reads - before.reads;
          b.read_bytes += a.read_bytes - before.read_bytes;
          b.stages += a.stages - before.stages;
          b.atomics += a.atomics - before.atomics;
          auto &v = detail.values;
          v[re::PC::Reads] = a.reads - before.reads;
          v[re::PC::ReadBytes] = a.read_bytes - before.read_bytes;
          v[re::PC::Writes] = a.writes - before.writes;
          v[re::PC::WriteBytes] = a.write_bytes - before.write_bytes;
          v[re::PC::Atomics] = a.atomics - before.atomics;
          v[re::PC::Stages] = a.stages - before.stages;
          stats->publish_upper_detail[kind].add(detail);
        }
      }
    } count(io_, stats_, fresh.size() > 1);
    auto diag_publish = io_.a_diag.scope(io_, AD::Part::Publish, AD::Reason::Any);
    auto t = io_.perf.Start(dmindex::perf::Metric::UpperLeafPublish);
    try {
      bool ok;
      if (fresh.size() == 1 && fresh[0].owner.lower() == owner.lower() &&
          fresh[0].owner.upper() == owner.upper()) {
        io_.publish_count(re::PC::HintTry);
        ok = co_await topology_.replace_same_at(route.node, route.index, old,
                                                slot(fresh[0].address, fresh[0].image),
                                                route.node_header);
        if (ok) {
          io_.publish_count(re::PC::HintSuccess);
          if (cache_updated && publish_reuse_active() && hint && !hint->root_owner &&
              hint->index == route.index && hint->token.raw == old.raw &&
              re::retired_node_identity(hint->parent).raw ==
                  re::retired_node_identity(route.node).raw) {
            auto encoded = art8::encode_key(key);
            if (hint->depth <= encoded.size()) {
              auto tag = art8::prefix_tag(std::string_view(encoded).substr(0, hint->depth));
              auto replacement =
                  re::with_label(slot(fresh[0].address, fresh[0].image), old.label());
              auto range =
                  hint->kind == re::HintKind::Eos
                      ? re::Bounds{0, 0}
                      : re::Bounds{uint16_t(replacement.label() + 1), uint16_t(hint->end_char + 1)};
              re::cache_record(*navigation_, tag, hint->depth, hint->parent, hint->index,
                               replacement, range, hint->cache_state, hint->bound_prefix());
              auto recorded = re::cache_hint(*navigation_, tag, hint->depth);
              if (recorded && recorded->token.raw == replacement.raw &&
                  recorded->index == hint->index &&
                  re::retired_node_identity(recorded->parent).raw ==
                      re::retired_node_identity(hint->parent).raw) {
                *cache_updated = true;
                if (stats_)
                  ++stats_->put_batch.v[ClientStats::PutBatchStats::OwnPublishFills];
              }
            }
          }
        } else {
          io_.publish_count(re::PC::HintFallback);
          ok = co_await topology_.replace_same(*owner.lower(), old,
                                               slot(fresh[0].address, fresh[0].image));
        }
      } else {
        std::vector<re::Owned> parts;
        for (auto &f : fresh)
          parts.push_back({f.owner, slot(f.address, f.image)});
        // A write-context hit intentionally avoided ordinary Header READs.
        // Recover the local parent proof only now, after this request sealed the
        // old Extent and actually needs structural publication. replace_at still
        // locks/verifies incoming identity, revision and the expected old token.
        if (!route.node.empty() && !route.node_header) {
          if (stats_)
            ++stats_->put_batch.v[ClientStats::PutBatchStats::MaintenanceParentReads];
          uint64_t word = 0;
          co_await io_.read(art8::remote(route.node.address()), &word, 8, Purpose::Upper);
          auto h = std::bit_cast<re::Header>(word);
          if (re::valid_live_node_word(route.node, word) && route.index < h.count) {
            route.node_header = h;
            if (stats_)
              ++stats_->put_batch.v[ClientStats::PutBatchStats::MaintenanceParentValid];
          } else if (stats_)
            ++stats_->put_batch.v[ClientStats::PutBatchStats::MaintenanceParentRejected];
        }
        ok = false;
        auto at = publication_location(route);
        re::PublicationHint position;
        auto output = parent_hint_active() ? &position : nullptr;
        if (at) {
          io_.publish_count(re::PC::SplitHintTry);
          ok = co_await topology_.replace_at(std::move(*at), old, parts, output);
          if (ok)
            io_.publish_count(re::PC::SplitHintSuccess);
          else
            io_.publish_count(re::PC::SplitHintFail);
        } else
          io_.publish_count(re::PC::SplitHintMiss);
        if (!ok)
          ok = co_await topology_.replace(*owner.lower(), old, std::move(parts), output);
        if (output)
          fill_publication_hint(position);
      }
      if (ok)
        io_.publish_count(re::PC::Success);
      if (ok && cfg_.upper_range_hot && meta_cache_)
        for (const auto &f : fresh)
          if (meta_cache_->inherit_range(f.address, f.image.header, f.owner) && stats_)
            ++stats_->put_batch.v[ClientStats::PutBatchStats::RangeAuthorityInherited];
      io_.perf.Stop(t, ok);
      co_return ok;
    } catch (re::RetryNode &) {
      t.Failed();
      io_.perf.Stop(t);
      co_return false;
    }
  }

public:
  task<re::UpperStructure> upper_structure_stats() {
    co_return co_await topology_.structure_stats();
  }
  size_t query_workspace_bytes() const { return query_scratch_.reserved_bytes(); }

  struct DiagnosticPlan {
    std::string key;
    size_t count;
    std::vector<Context> extents;
    std::vector<Record> expected;
  };
  task<DiagnosticPlan> diagnostic_prepare(std::string key, size_t count) {
    require(frozen_read(), "Base-only requires frozen tree");
    DiagnosticPlan p{key, count, {}, {}};
    auto next = co_await locate(key, true);
    std::string seek = key;
    while (next && p.expected.size() < count) {
      auto c = co_await context(std::move(*next), seek, true);
      Bytes payload(c.header.base_bytes);
      if (!payload.empty())
        co_await io_.read(c.addr + c.header.base_offset, payload.data(), payload.size(),
                          Purpose::Base);
      auto full = parse(payload, false, true);
      for (auto &r : full)
        if (r.key >= key && p.expected.size() < count)
          p.expected.push_back(r);
      auto after = c.owner.upper();
      c.lookup = {};
      p.extents.push_back(std::move(c));
      if (p.expected.size() == count || !after)
        break;
      require(*after > seek, "Base-only successor fails progress");
      seek = *after;
      next = co_await locate(seek, true);
    }
    co_return p;
  }
  static std::unique_ptr<DirectMetaCache>
  diagnostic_fixture(const std::vector<DiagnosticPlan> &plans) {
    std::vector<std::shared_ptr<const TightMetaBlob>> unique;
    for (auto &p : plans)
      for (auto &c : p.extents)
        unique.push_back(c.meta);
    std::sort(unique.begin(), unique.end(),
              [](auto &a, auto &b) { return addr_raw(a->address) < addr_raw(b->address); });
    unique.erase(std::unique(unique.begin(), unique.end(),
                             [](auto &a, auto &b) { return a->address == b->address; }),
                 unique.end());
    // Original fixed hash implementation; collision-free preparation only.
    size_t count =
        std::max<size_t>(1024, std::min<size_t>(1 << 21, unique.size() * unique.size() + 1));
    for (unsigned attempt = 0; attempt < 32; ++attempt, count += 2) {
      auto cache = std::make_unique<DirectMetaCache>(count * 832, 832, true);
      for (auto &m : unique)
        cache->publish(m);
      bool good = true;
      for (auto &m : unique)
        if (cache->lookup(m->address) != m) {
          good = false;
          break;
        }
      if (good)
        return cache;
    }
    throw std::runtime_error("diagnostic fixture collisions: reduce batch; no silent misses");
  }
  struct DiagnosticTiming {
    uint64_t lookup_ns = 0, wire_alloc_ns = 0, meta_wait_ns = 0, meta_build_ns = 0, publish_ns = 0,
             context_ns = 0, read_ns = 0;
  };
  task<std::vector<Record>> diagnostic_execute(const DiagnosticPlan &p, DirectMetaCache &cache,
                                               bool hit_mode, uint64_t &calls, bool limited = false,
                                               uint64_t *hits = nullptr,
                                               uint64_t *empty_skips = nullptr,
                                               DiagnosticTiming *timing = nullptr) {
    std::vector<Record> out;
    for (auto &prepared : p.extents) {
      // In capacity mode Header/owner are supplied outside this Base-only timer.
      // A known empty Base has no locator or payload to read; Delta is excluded.
      if (limited && !prepared.header.base_bytes) {
        if (empty_skips)
          ++*empty_skips;
        continue;
      }
      auto tick = [&]() { return timing ? tree_group::perf_wall_ns() : uint64_t(0); };
      uint64_t mark = tick();
      ++calls;
      auto t = io_.perf.Start(dmindex::perf::Metric::CacheAddressLookup);
      auto meta = cache.lookup(prepared.addr);
      io_.perf.Stop(t, bool(meta));
      io_.perf.Outcome(dmindex::perf::Metric::CacheAddressLookup, bool(meta));
      if (timing)
        timing->lookup_ns += tick() - mark;
      if (meta && hits)
        ++*hits;
      if (!limited)
        require(bool(meta) == hit_mode, "Base-only forced cache outcome mismatch");
      if (!meta) {
        mark = tick();
        Bytes bytes(prepared.header.index_bytes);
        if (timing)
          timing->wire_alloc_ns += tick() - mark;
        std::memcpy(bytes.data(), prepared.meta->wire.data(), 64);
        mark = tick();
        co_await io_.read(prepared.addr + 64, bytes.data() + 64, bytes.size() - 64,
                          Purpose::Directory);
        if (timing)
          timing->meta_wait_ns += tick() - mark;
        mark = tick();
        meta = io_.perf.Measure(dmindex::perf::Metric::MetaConstruct, [&] {
          return std::make_shared<TightMetaBlob>(prepared.addr, prepared.header, std::move(bytes));
        });
        if (timing)
          timing->meta_build_ns += tick() - mark;
        mark = tick();
        if (limited)
          meta = cache.publish(std::move(meta));
        if (timing)
          timing->publish_ns += tick() - mark;
        // The original forced-miss fixture still never admits.
      }
      auto header = prepared.header;
      header.reserve_control =
          Control::make(Control::generation(header.reserve_control), ExtentState::Open);
      mark = tick();
      Context c{{}, header, prepared.addr, std::move(meta), prepared.owner};
      if (timing)
        timing->context_ns += tick() - mark;
      mark = tick();
      auto rows = co_await read(c, p.key, p.count - out.size(), false);
      if (timing)
        timing->read_ns += tick() - mark;
      out.insert(out.end(), std::make_move_iterator(rows.begin()),
                 std::make_move_iterator(rows.end()));
      if (out.size() == p.count)
        break;
    }
    co_return out;
  }
  static void diagnostic_verify(const DiagnosticPlan &p, const std::vector<Record> &a,
                                const std::vector<Record> &b) {
    require(a.size() == p.expected.size() && b.size() == a.size(), "Base-only result count");
    for (size_t i = 0; i < a.size(); ++i)
      require(a[i].key == p.expected[i].key && a[i].value == p.expected[i].value &&
                  b[i].key == a[i].key && b[i].value == a[i].value,
              "Base-only exact record mismatch");
  }

  EntryClient(Io &io, SourceArena &arena, IndexLayoutConfig cfg, art8::Address root,
              art8::DirectCache *nav = nullptr, DirectMetaCache *meta = nullptr,
              ClientStats *stats = nullptr, re::SlotArrayCache *arrays = nullptr)
      : io_(io), arena_(arena), cfg_(cfg),
        topology_(io, art8::remote(root),
                  [&arena](size_t n) {
                    return art8::local(arena.allocate(n, 8, tree_group::AllocationKind::UpperPage));
                  }),
        query_scratch_(cfg.extent_bytes, cfg.delta_capacity), navigation_(nav), meta_cache_(meta),
        stats_(stats), array_cache_(arrays) {
    require(!nav || !arrays, "select one route cache");
    cfg_.prefix_owned = false;
    cfg_.art_upper = false;
    cfg_.art8_mode = 0;
  }
  // immutable_upper=true is a caller promise: EVERY writer has joined.
  // Index supplies it only after its shared read barrier; default mutable models
  // and independently constructed clients keep their original node rechecks.
  // Driver calls this only after all Load workers have joined, before A.
  void set_load_flat_trie(bool enabled) {
    require(!read_phase_, "Load flat Trie after read phase");
    require(!enabled || (rebuild_controls_.rebuild_from_wire_views &&
                         compact_native::kind() == compact_native::Kind::Direct),
            "flat Trie requires Load wire views");
    rebuild_controls_.flat_trie_builder = enabled;
  }
  void set_load_rebuild_views(bool enabled) {
    require(!read_phase_, "Load wire-view policy after read phase");
    require(!enabled || (rebuild_controls_.record_views && rebuild_controls_.unified_delta &&
                         cfg_.group_target_records == 1 &&
                         (compact_native::kind() == compact_native::Kind::Direct ||
                          compact_native::kind() == compact_native::Kind::ShortSep)),
            "Load wire-view policy prerequisites");
    rebuild_controls_.rebuild_from_wire_views = enabled;
    rebuild_controls_.linear_pos_validation = enabled;
  }
  void set_load_write_context_cache(bool enabled, uint32_t sources = 0) {
    require(!read_phase_, "write context cache after readonly barrier");
    if (enabled) {
      require(load_owner_prefix_ && meta_cache_ && !meta_cache_->full_resident(),
              "write context cache needs Load Owner and limited meta cache");
      (void)validate_write_reserve_bound(sources, cfg_.delta_capacity, cfg_.delta_capacity,
                                         cfg_.delta_ds12);
      meta_cache_->enable_write_contexts_quiescent();
      write_context_sources_ = sources;
    }
    load_write_context_cache_ = enabled;
  }
  void set_load_put_batch(bool enabled) {
    require(!read_phase_, "Put batch after read phase");
    load_put_batch_opt_ = enabled;
  }
  void set_load_rebuild_header_reuse(bool enabled) {
    require(!read_phase_, "rebuild Header reuse after read phase");
    load_header_reuse_opt_ = enabled;
  }
  void set_load_cache_sibling_repair_only(bool enabled) {
    require(!read_phase_, "sibling repair after read phase");
    load_sibling_repair_only_opt_ = enabled;
  }
  void set_load_rebuild_control_reuse(bool enabled) {
    require(!read_phase_, "rebuild control policy after read phase");
    load_control_reuse_opt_ = enabled;
  }
  void set_load_cache_sibling_warm(bool enabled) {
    require(!read_phase_, "sibling warm after read phase");
    load_sibling_warm_opt_ = enabled;
  }
  void set_load_cache_walk_batch(bool enabled) {
    require(!read_phase_, "walk batch policy after read phase");
    load_walk_batch_opt_ = enabled;
  }
  void set_load_cache_publish_reuse(bool enabled) {
    require(!read_phase_, "publication cache policy after read phase");
    load_publish_reuse_opt_ = enabled;
  }
  void set_load_cache_node_reuse(bool enabled) {
    require(!read_phase_, "node cache policy after read phase");
    load_node_reuse_opt_ = enabled;
  }
  void set_load_parent_hint_fix(bool enabled) {
    require(!read_phase_, "parent hint fix after read phase");
    load_parent_hint_opt_ = enabled;
  }
  void set_load_owner_prefix(bool enabled) {
    require(!read_phase_, "Load owner policy after read phase");
    load_owner_prefix_ = enabled;
  }
  void set_load_cache_repair(bool enabled) {
    require(!read_phase_, "Load cache repair after read phase");
    load_cache_repair_ = enabled;
  }
  void set_busy_cache_retry(bool enabled) {
    require(!read_phase_, "busy cache policy frozen before read phase");
    busy_cache_retry_ = enabled;
  }
  void set_read_sealed_prefix(bool enabled) {
    require(!read_phase_, "sealed Get policy frozen before read phase");
    read_sealed_prefix_ = enabled;
  }
  void set_cached_leaf_refresh(bool enabled) {
    require(!read_phase_, "cache refresh policy frozen before read phase");
    refresh_cached_leaf_ = enabled;
  }
  void set_scan_two_batch(bool enabled) {
    require(!read_phase_, "Scan policy frozen before read phase");
    scan_two_batch_ = enabled;
  }
  void set_rebuild_optimized(bool enabled) {
    require(!read_phase_, "rebuild policy requires writable phase");
    rebuild_controls_ =
        enabled ? sr::RebuildControls::optimized_geometry_reuse() : sr::RebuildControls{};
  }
  void bind_read_cache_after_join(art8::DirectCache *nav, re::SlotArrayCache *arrays) {
    require(!nav || !arrays, "select one read route cache");
    navigation_ = nav;
    array_cache_ = arrays;
  }
  void read_phase(bool immutable_upper = false) {
    read_phase_ = true;
    immutable_upper_ = immutable_upper;
  }
  // Only the Base-only driver may bind this immutable contract, after all
  // writers/readers join and before launching a diagnostic query phase. Its
  // prepared plans already own owner/header/meta; no routing uses this pointer.
  // Keep frozen_read() unchanged so the checked arm has its original hot path.
  void diagnostic_begin_frozen_after_join() {
    require(read_phase_ && array_cache_ && !diagnostic_phase_cache_,
            "diagnostic frozen phase binding");
    require(array_cache_->active(), "diagnostic frozen phase requires active cache");
    diagnostic_phase_epoch_ = array_cache_->epoch();
    diagnostic_phase_cache_ = array_cache_;
    array_cache_ = nullptr;
  }
  void diagnostic_end_frozen_after_join() {
    require(!array_cache_ && diagnostic_phase_cache_, "diagnostic frozen phase restore");
    require(diagnostic_phase_cache_->usable(diagnostic_phase_epoch_),
            "diagnostic frozen phase changed epoch/state");
    array_cache_ = diagnostic_phase_cache_;
    diagnostic_phase_cache_ = nullptr;
  }
  static task<art8::Address> initialize(Io &io, SourceArena &arena, IndexLayoutConfig cfg) {
    cfg.prefix_owned = false;
    cfg.art_upper = false;
    cfg.art8_mode = 0;
    Owner owner{"", 0, 256, false, true};
    auto image = sr::encode({}, owner, address(0, 64), 1, cfg);
    auto a = arena.allocate(image->bytes.size(), 64);
    auto word = Control::make(1, ExtentState::Open);
    std::memcpy(image->bytes.data(), &word, 8);
    co_await io.write(a, image->bytes.data(), image->bytes.size(), Purpose::Publication);
    auto root = arena.allocate(16, 8, tree_group::AllocationKind::UpperPage);
    co_await re::Topology::initialize(io, root, slot(a, *image));
    co_return art8::local(root);
  }
  task<> put(std::string key, std::string value) {
    require(!read_phase_, "range Put after read barrier");
    using PP = ClientStats::PutApiProfile;
    PP::Guard put_profile(stats_ ? &stats_->put_api_profile : nullptr,
                          stats_ ? &stats_->rebuilds : nullptr);
    if (array_cache_)
      array_cache_->disable_for_mutation();
    auto bytes = encode_record({key, value}, cfg_);
    if (load_write_context_cache_)
      require(bytes.size() && bytes.size() % 8 == 0 && bytes.size() <= cfg_.delta_capacity,
              "write context record bound before any FAA");
    bool write_fast_allowed = load_write_context_cache_;
    maintenance_poll_budget_ = 100000;
    bool bypass = false, force_refresh = false;
    uint32_t cached_busy_retries = 0;
    size_t put_cache_limit = 65535;
    unsigned put_repair_left = 3;
    std::optional<re::CachedHeaderProof> refresh_header;
    for (size_t retry = 0; retry < 100000; ++retry) {
      bool deferred_attempt = false;
      try {
        auto prior_header = std::move(refresh_header);
        refresh_header.reset();
        put_profile.phase(PP::Locate);
        auto r =
            co_await locate(key, false, bypass, nullptr, false, put_cache_limit, put_repair_left,
                            !force_refresh, prior_header ? &*prior_header : nullptr);
        put_profile.phase(PP::Other);
        force_refresh = false;
        put_cache_limit = 65535;
        if (!r) {
          auto diag_ensure = io_.a_diag.scope(io_, AD::Part::Ensure, AD::Reason::Any);
          co_await topology_.ensure(key, [&](Owner owner) -> task<art8::ChildSlot> {
            auto image = sr::encode({}, owner, address(0, 64), 1, cfg_);
            require(bool(image), "new leaf fits");
            auto a = alloc(image->bytes.size());
            auto word = Control::make(1, ExtentState::Open);
            std::memcpy(image->bytes.data(), &word, 8);
            co_await io_.write(a, image->bytes.data(), image->bytes.size(), Purpose::Publication);
            co_return slot(a, *image);
          });
          diag_ensure.finish();
          io_.a_diag.failure(AD::Reason::ExplicitBypass);
          r = co_await locate(key, false, true);
          if (!r)
            throw re::RetryNode{};
        }
        if (cfg_.upper_range_hot)
          *r = co_await range_binding(std::move(*r), key, false);
        deferred_attempt = bool(r->pending_put_hint);
        PutContextFailure put_failure;
        Context c;
        bool write_hit = false;
        DirectMetaCache::WriteObservation write_observation{};
        put_profile.phase(PP::Context);
        if (write_fast_allowed && r->cached && !r->internal_hint) {
          if (stats_)
            ++stats_->write_context.v[ClientStats::WriteContextStats::Lookups];
          auto addr = art8::remote(r->route.leaf.address());
          auto p = meta_cache_->lookup_write(addr);
          if (p && meta_cache_->write_epoch_valid(p) && p->address == addr) {
            const auto &g = p->geometry;
            const auto allocation = extent_allocation_bytes(g, cfg_);
            const bool geometry =
                g.magic == kWireMagic &&
                g.index_bytes >= (extent_hot_layout(cfg_) ? extent_header_bytes(cfg_) : 64) &&
                g.index_bytes <= g.base_offset && allocation >= cfg_.delta_capacity &&
                uint64_t(g.base_offset) + g.base_bytes <= allocation - cfg_.delta_capacity &&
                align_up(g.index_bytes, 64) == r->route.leaf.read_bytes() &&
                extent_has_ds12(g) == cfg_.delta_ds12 &&
                (!cfg_.delta_ds12 || extent_ds_code_bits(g) == cfg_.delta_ds_code_bits);
            auto low = p->bound(g.low_fence), high = p->bound(g.high_fence);
            const std::optional<std::string_view> expected_low{r->route.lower};
            const auto expected_high =
                r->route.upper ? std::optional<std::string_view>(*r->route.upper) : std::nullopt;
            auto owner = sr::canonical_owner(Bound(r->route.lower), r->route.upper);
            if (geometry && p->generation &&
                ((cfg_.upper_range_hot && p->range_owner() && r->range_authority &&
                  p->range_owner()->lower() == r->range_authority->lower() &&
                  p->range_owner()->upper() == r->range_authority->upper()) ||
                 (!cfg_.upper_range_hot && low == expected_low && high == expected_high)) &&
                owner.contains(key)) {
              c = Context{std::move(*r), g, addr, p, std::move(owner), {}, false, false};
              write_hit = true;
              deferred_attempt = false;
              if (stats_)
                ++stats_->write_context.v[ClientStats::WriteContextStats::Hits];
            } else if (stats_)
              ++stats_->write_context.v[ClientStats::WriteContextStats::LocalMiss];
          }
        }
        if (!write_hit) {
          if (load_write_context_cache_) {
            write_observation = meta_cache_->observe_write(art8::remote(r->route.leaf.address()));
            if (stats_) {
              ++stats_->write_context.v[ClientStats::WriteContextStats::Observations];
              stats_->write_context.v[ClientStats::WriteContextStats::ObservationUnavailable] +=
                  !write_observation.valid;
            }
          }
          c = co_await context(std::move(*r), key, false, true, &put_failure,
                               load_write_context_cache_ ? &write_observation : nullptr);
          if (load_write_context_cache_ && put_failure.kind == PutContextFailure::Kind::None) {
            if (c.meta && c.meta->write_only()) {
              auto admitted = meta_cache_->publish_write(c.meta);
              if (stats_)
                ++stats_->write_context
                      .v[admitted ? ClientStats::WriteContextStats::Admitted
                                  : ClientStats::WriteContextStats::AdmissionVersionMiss];
            } else if (stats_)
              ++stats_->write_context.v[ClientStats::WriteContextStats::Uncacheable];
          }
        }
        put_profile.phase(PP::Other);
        if (put_failure.kind == PutContextFailure::Kind::Header) {
          require(put_failure.hint.has_value(), "failed Header proof is present");
          // Reuse the failed Header proof for the original erase/shallower recovery.
          // Never refetch the same Header/slot just to rediscover retirement.
          io_.a_diag.proof_failed();
          if (navigation_)
            navigation_->validation(false);
          force_refresh = true;
          if (load_cache_repair_ && navigation_) {
            if (stats_)
              ++stats_->load_cache_repair.failed_proofs;
            if (put_failure.retired) {
              auto path = art8::encode_key(key);
              auto tag =
                  art8::prefix_tag(std::string_view(path).substr(0, put_failure.hint->depth));
              bool erased = navigation_->invalidate_observed(tag, put_failure.hint->depth,
                                                             put_failure.hint->cache_state);
              if (stats_) {
                if (erased)
                  ++stats_->load_cache_repair.erased;
                else
                  ++stats_->load_cache_repair.erase_races;
              }
            }
            if (put_failure.hint->depth && put_repair_left) {
              put_cache_limit = put_failure.hint->depth - 1;
              --put_repair_left;
              bypass = false;
              if (stats_)
                ++stats_->load_cache_repair.shallower_steps;
            } else {
              bypass = true;
              if (stats_)
                ++stats_->load_cache_repair.exhausted;
            }
          } else
            bypass = true;
        } else if (put_failure.kind == PutContextFailure::Kind::SameOwnerMiss) {
          refresh_header.reset();
          force_refresh = true;
          bypass = false;
          io_.a_diag.fallback_retry(true);
          if (stats_)
            ++stats_->put_batch.v[ClientStats::PutBatchStats::SameOwnerFullProofFallback];
        } else if (put_failure.kind == PutContextFailure::Kind::BusyLeaf) {
          refresh_header = std::move(put_failure.refresh_header);
          force_refresh = true;
          retry_busy_cached_leaf(bypass, cached_busy_retries);
        } else if (put_failure.kind == PutContextFailure::Kind::Unavailable) {
          refresh_header = std::move(put_failure.refresh_header);
          force_refresh = true;
          io_.a_diag.fallback_retry(true);
          bypass = !deferred_attempt;
        } else {
          auto gen = write_hit ? c.meta->generation : Control::generation(c.header.reserve_control);
          put_profile.phase(PP::Reserve);
          if (stats_)
            ++stats_->reservations;
          uint64_t before = 0;
          {
            auto diag_reserve = io_.a_diag.scope(io_, AD::Part::Reserve, AD::Reason::Any);
            if (cfg_.delta_ds12) {
              if (stats_)
                ++stats_->ds.v[ClientStats::DSStats::JointReservations];
              before = co_await io_.reserve_ds(c.addr, bytes.size());
            } else
              before = co_await io_.reserve(c.addr, bytes.size());
          }
          io_.a_diag.reservation(!extent_accepts(cfg_, before, gen, bytes.size()));
          put_profile.phase(PP::Other);
          if (write_hit)
            c.header.reserve_control = before; // fresh remote word, never cached Open
          if (load_write_context_cache_) {
            if (!extent_accepts(cfg_, before, gen, bytes.size())) {
              write_fast_allowed = false;
              auto invalidated = meta_cache_->reject_write(c.addr, gen, meta_cache_->table_epoch());
              if (stats_) {
                ++stats_->write_context.v[ClientStats::WriteContextStats::RejectedFAA];
                stats_->write_context.v[ClientStats::WriteContextStats::IdentityRemoved] +=
                    invalidated.removed;
                stats_->write_context.v[ClientStats::WriteContextStats::CollisionPreserved] +=
                    invalidated.collision_preserved;
              }
            } else if (write_hit && stats_)
              ++stats_->write_context.v[ClientStats::WriteContextStats::AcceptedFAA];
          }
          if (stats_ && stats_->put_api_profile.active &&
              (Control::generation(before) != gen || Control::state(before) != ExtentState::Open))
            stats_->put_api_profile.recovery = true;
          if (extent_accepts(cfg_, before, gen, bytes.size())) {
            put_profile.phase(PP::AppendPublish);
            auto diag_append = io_.a_diag.scope(io_, AD::Part::Append, AD::Reason::Any);
            auto destination =
                c.addr + extent_delta_offset(c.header, cfg_) + extent_control_tail(cfg_, before);
            if (cfg_.delta_ds12) {
              const auto index = ds12::Control::count(before);
              require(index < ds12::slots(cfg_.delta_capacity), "DS accepted slot index");
              auto p = ds12::projection(c.owner.lower(), c.owner.upper(), cfg_.delta_ds_code_bits);
              int code = p.code(key);
              require(code >= 0 && code < int(p.scale()), "DS append key projection");
              const uint64_t shift = (index & 1) * 32, mask = uint64_t(UINT32_MAX) << shift,
                             word = uint64_t(ds12::descriptor(
                                        code, extent_control_tail(cfg_, before), bytes.size(),
                                        cfg_.delta_capacity, cfg_.delta_ds_code_bits))
                                    << shift;
              uint64_t old = 0;
              if (ds_publish_batch_opt_) {
                old = co_await io_.write_publish(destination, bytes.data(), bytes.size(),
                                                 c.addr + extent_ds_offset(cfg_) + (index / 2) * 8,
                                                 0, word, mask, Purpose::Delta);
                if (stats_)
                  ++stats_->ds.v[ClientStats::DSStats::CombinedPublishes];
              } else {
                co_await io_.write(destination, bytes.data(), bytes.size(), Purpose::Delta);
                old = co_await io_.cas_field(c.addr + extent_ds_offset(cfg_) + (index / 2) * 8, 0,
                                             word, mask, Purpose::Delta);
              }
              if (stats_) {
                auto &v = stats_->ds.v;
                ++v[ClientStats::DSStats::PublishedSlots];
                v[ClientStats::DSStats::PublishSlotBytes] += 4;
                v[ClientStats::DSStats::PublishAtomicWidthBytes] += 8;
                if (old & mask)
                  ++v[ClientStats::DSStats::PublicationFailures];
              }
              require(!(old & mask), "DS slot already published");
            } else
              co_await io_.write(destination, bytes.data(), bytes.size(), Purpose::Delta);
            if (deferred_attempt && stats_)
              ++stats_->put_batch.v[ClientStats::PutBatchStats::Completed];
            if (stats_ && stats_->dynamic_witness.enabled) {
              auto diag_witness = io_.a_diag.scope(io_, AD::Part::Witness, AD::Reason::Any);
              auto &w = stats_->dynamic_witness;
              w.valid = true;
              w.generation = gen;
              w.position = extent_control_tail(cfg_, before);
            }
            put_profile.success = true;
            co_return;
          }
          if (stats_)
            ++stats_->failed_reservations;
          force_refresh = true;
          if (deferred_attempt && stats_)
            ++stats_->put_batch.v[ClientStats::PutBatchStats::FaaRejected];
          io_.a_diag.failure(AD::Reason::ReservationFailed);
          if (extent_first_overflow(cfg_, before, gen, bytes.size())) {
            if (stats_)
              ++stats_->first_overflow;
            bool cache_updated = false;
            auto rebuild_controls = rebuild_controls_;
            rebuild_controls.reuse_control_words = load_control_reuse_opt_ && load_cache_repair_;
            rebuild_controls.reuse_observed_header = load_header_reuse_opt_ && load_cache_repair_;
            put_profile.phase(PP::Maintenance);
            auto rebuilt = co_await sr::rebuild(
                io_, c.addr, gen, c.owner, cfg_, [this](size_t n) { return alloc(n); },
                [this, owner = c.owner, route = c.lookup.route, hint = c.lookup.pending_put_hint,
                 &key, &cache_updated](const std::vector<Fresh> &fresh) {
                  return publish(owner, route, fresh, hint, key, &cache_updated);
                },
                sr::OverflowReservation{before, uint32_t(bytes.size())}, stats_, rebuild_controls,
                rebuild_controls.reuse_observed_header ? std::optional<ExtentHeader>(c.header)
                                                       : std::nullopt);
            put_profile.phase(PP::Other);
            if (rebuilt) {
              io_.a_diag.failure(AD::Reason::AfterMaintenance);
              if (cache_updated) {
                force_refresh = false;
                if (stats_)
                  ++stats_->put_batch.v[ClientStats::PutBatchStats::OwnRebuildReuses];
              }
            }
          } else {
            io_.a_diag.busy_seen(io_, AD::Reason::ReservationFailed, c.addr.p_addr, gen);
          }
        }
      } catch (RetryBusyCachedLeaf &) {
        force_refresh = true;
        retry_busy_cached_leaf(bypass, cached_busy_retries);
      } catch (re::RetryNode &) {
        force_refresh = true;
        io_.a_diag.fallback_retry(true);
        bypass = !deferred_attempt;
      } catch (art8::RetryRoute &) {
        force_refresh = true;
        io_.a_diag.fallback_retry(false);
        bypass = true;
      }
      put_profile.phase(PP::Other);
      if (force_refresh && put_batch_active() && stats_)
        ++stats_->put_batch.v[ClientStats::PutBatchStats::ForcedRefresh];
      co_await io_.pause();
    }
    throw std::runtime_error("range entry Put retries");
  }
  task<std::optional<std::string>> get(std::string key) {
    if (stats_)
      stats_->last_compact_query = {};
    read_retry_budget_ = 100000;
    maintenance_poll_budget_ = 100000;
    bool bypass = false;
    uint32_t cached_busy_retries = 0;
    for (size_t retry = 0; read_retry_budget_; ++retry, --read_retry_budget_) {
      try {
        auto r = co_await locate(key, false, bypass);
        if (!r) {
          if (stats_) {
            stats_->last_compact_query.classified = true;
            stats_->last_compact_query.query_class = CompactQueryClass::GlobalAbsent;
          }
          co_return std::nullopt;
        }
        auto c = co_await context(std::move(*r), key, false);
        auto out = co_await read(c, key, 1, true);
        if (stats_ && c.sealed_snapshot)
          ++stats_->sealed_get.completed;
        if (stats_ && stats_->dynamic_witness.enabled) {
          auto diag_witness = io_.a_diag.scope(io_, AD::Part::Witness, AD::Reason::Any);
          auto &w = stats_->dynamic_witness;
          w.valid = true;
          w.generation = Control::generation(c.header.reserve_control);
          w.position = extent_tail(c.header);
        }
        if (out.empty())
          co_return std::nullopt;
        co_return out.front().value;
      } catch (RetryBusyCachedLeaf &) {
        retry_busy_cached_leaf(bypass, cached_busy_retries);
      } catch (re::RetryNode &) {
        io_.a_diag.fallback_retry(true);
        bypass = true;
      } catch (art8::RetryRoute &) {
        io_.a_diag.fallback_retry(false);
        bypass = true;
      }
      co_await io_.pause();
    }
    throw std::runtime_error("range entry Get retries");
  }
  task<std::vector<Record>> scan(std::string key, size_t count) {
    bool crossed = false;
    if (scan_two_batch_ && stats_ && count)
      ++stats_->scan_two_batch.queries;
    if (stats_)
      stats_->last_compact_query = {};
    if (!count)
      co_return std::vector<Record>{};
    maintenance_poll_budget_ = 100000;
    bool bypass = false;
    read_retry_budget_ = 100000;
    for (size_t retry = 0; read_retry_budget_; ++retry, --read_retry_budget_) {
      try {
        auto setup = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DScanControl)
                                       : dmindex::perf::Perf::Token{};
        try {
          std::vector<Record> out;
          re::Cursor cursor;
          cursor.defer_ancestors = count == 1;
          auto *reuse = cache_read_epoch() && (count > 1 || array_cache_) ? &cursor : nullptr;
          std::string seek_key = key;
          const bool route_sample = stats_ && stats_->compact_route_sample;
          io_.perf.Stop(setup);
          const uint64_t route_begin = route_sample ? tree_group::perf_wall_ns() : 0;
          auto route = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DRouteCall)
                                         : dmindex::perf::Perf::Token{};
          std::optional<Lookup> r;
          try {
            r = co_await locate(seek_key, true, bypass, reuse, true);
          } catch (...) {
            route.Failed();
            io_.perf.Stop(route);
            throw;
          }
          io_.perf.Stop(route);
          if (route_sample) {
            auto &o = stats_->last_compact_query;
            if (!o.initial_route_class)
              o.initial_route_class = r && r->cached ? (r->internal_hint ? 2 : 1) : 3;
            o.initial_route_attempts = retry + 1;
            o.initial_route_ns += tree_group::perf_wall_ns() - route_begin;
          }
          while (r && out.size() < count) {
            auto context_token = io_.detailed_perf ? io_.perf.Start(dmindex::perf::Metric::DContext)
                                                   : dmindex::perf::Perf::Token{};
            try {
              auto c = co_await context(std::move(*r), seek_key, true);
              io_.perf.Stop(context_token);
              auto read_token = io_.detailed_perf
                                    ? io_.perf.Start(dmindex::perf::Metric::DExtentProcess)
                                    : dmindex::perf::Perf::Token{};
              try {
                auto rows = co_await read(c, key, count - out.size(), false);
                io_.perf.Stop(read_token);
                auto control = io_.detailed_perf
                                   ? io_.perf.Start(dmindex::perf::Metric::DScanControl)
                                   : dmindex::perf::Perf::Token{};
                try {
                  out.insert(out.end(), rows.begin(), rows.end());
                  if (out.size() == count) {
                    io_.perf.Stop(control);
                    break;
                  }
                  auto after = c.owner.upper();
                  if (!after) {
                    io_.perf.Stop(control);
                    break;
                  }
                  if (scan_two_batch_ && stats_) {
                    ++stats_->scan_two_batch.next_extent_attempts;
                    if (!crossed) {
                      ++stats_->scan_two_batch.cross_extent_queries;
                      crossed = true;
                    }
                  }
                  seek_key = *after;
                  r.reset();
                  io_.perf.Stop(control);
                  auto next_token = io_.detailed_perf
                                        ? io_.perf.Start(dmindex::perf::Metric::DRouteNext)
                                        : dmindex::perf::Perf::Token{};
                  try {
                    if (reuse && cache_read_epoch() &&
                        (!cursor.pending.empty() || !cursor.arrays.empty() ||
                         cursor.deferred_ancestors)) {
                      auto t = io_.perf.Start(dmindex::perf::Metric::NavigationContinue);
                      try {
                        if (cursor.array_mode) {
                          auto next = co_await re::next_array(io_, *array_cache_, cursor, *after,
                                                              immutable_upper_nodes());
                          if (next.route)
                            r = Lookup{std::move(*next.route), true, next.internal_start, {}, false,
                                       std::move(next.source)};
                        } else {
                          auto next =
                              co_await re::next(io_, cursor, *after, immutable_upper_nodes());
                          if (next)
                            r = Lookup{std::move(*next), false};
                        }
                        io_.perf.Stop(t);
                      } catch (...) {
                        t.Failed();
                        io_.perf.Stop(t);
                        throw;
                      }
                    }
                    if (!r)
                      r = co_await locate(*after, true, bypass, reuse);
                  } catch (...) {
                    next_token.Failed();
                    io_.perf.Stop(next_token);
                    throw;
                  }
                  io_.perf.Stop(next_token);
                } catch (...) {
                  if (control) {
                    control.Failed();
                    io_.perf.Stop(control);
                  }
                  throw;
                }
              } catch (...) {
                if (read_token) {
                  read_token.Failed();
                  io_.perf.Stop(read_token);
                }
                throw;
              }
            } catch (...) {
              if (context_token) {
                context_token.Failed();
                io_.perf.Stop(context_token);
              }
              throw;
            }
          }
          co_return out;
        } catch (...) {
          if (setup) {
            setup.Failed();
            io_.perf.Stop(setup);
          }
          throw;
        }
      } catch (re::RetryNode &) {
        io_.a_diag.fallback_retry(true);
        bypass = true;
      } catch (art8::RetryRoute &) {
        io_.a_diag.fallback_retry(false);
        bypass = true;
      }
      co_await io_.pause();
    }
    throw std::runtime_error("range entry Scan retries");
  }
};
} // namespace index_bench::tree_extent::range_node
