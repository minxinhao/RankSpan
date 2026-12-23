#pragma once
#include "art8_range_topology.h"
#include "sibling_cover_publication.h"
#include "sibling_lifecycle.h"
#include "delta/scan_vector_merge.h"
namespace index_bench::tree_extent::sibling_range {
#ifdef DMINDEX_RANGE_TEST_PUBLISH_RETRY
inline uint64_t test_prepared_count = 0, test_forced_retries = 0, test_reused_count = 0;
#endif
class RangeClient {
  Io &io_;
  SourceArena &arena_;
  IndexLayoutConfig cfg_;
  art8::RangeTopology topology_;
  art8::DirectCache *navigation_;
  DirectMetaCache *meta_cache_;
  bool read_phase_ = false;
  ClientStats *stats_ = nullptr;
  r_addr alloc(size_t n) { return arena_.allocate(n, 64); }
  art8::ChildSlot slot(r_addr a, const ExtentImage &i) {
    return art8::ChildSlot::leaf(art8::local(a), i.header.index_bytes, i.bytes.size(), 0);
  }
  static Bound copy(std::optional<std::string_view> x) {
    return x ? Bound(std::string(*x)) : Bound{};
  }
  struct Context {
    art8::LeafRoute route;
    ExtentHeader header;
    r_addr addr;
    std::shared_ptr<const TightMetaBlob> meta;
    Owner owner;
  };
  task<Context> context(art8::LeafRoute route, bool put = false) {
    if (stats_ && put)
      ++stats_->put_directory_lookups;
    auto a = art8::remote(route.leaf.address());
    auto t = io_.perf.Start(dmindex::perf::Metric::CacheAddressLookup);
    auto hit = meta_cache_ ? meta_cache_->lookup(a) : nullptr;
    io_.perf.Stop(t, bool(hit));
    io_.perf.Outcome(dmindex::perf::Metric::CacheAddressLookup, bool(hit));
    const bool cached = bool(hit);
    if (stats_ && put && !cached)
      ++stats_->put_directory_reads;
    Bytes bytes(hit ? 64 : route.leaf.read_bytes());
    co_await io_.read(a, bytes.data(), bytes.size(), hit ? Purpose::Header : Purpose::Directory);
    auto h = decode_extent_header(bytes, cfg_);
    if (Control::state(h.reserve_control) != ExtentState::Open ||
        Control::tail(h.reserve_control) > cfg_.delta_capacity)
      throw art8::RetryRoute{};
    auto gen = Control::generation(h.reserve_control);
    if (hit && hit->generation != gen) {
      meta_cache_->invalidate(hit);
      throw art8::RetryRoute{};
    }
    if (!hit) {
      bytes.resize(h.index_bytes);
      hit = io_.perf.Measure(dmindex::perf::Metric::MetaConstruct, [&] {
        return std::make_shared<TightMetaBlob>(a, h, std::move(bytes));
      });
    }
    ReadView view(hit, route.encoded_path, gen);
    auto owner = decode_owner(copy(hit->bound(h.low_fence)), copy(hit->bound(h.high_fence)));
    if (stats_ && put && meta_cache_ && !cached)
      ++stats_->put_directory_admissions;
    if (meta_cache_ && !cached)
      hit = io_.perf.Measure(dmindex::perf::Metric::MetaCacheMissAdmit,
                             [&] { return meta_cache_->publish(hit); });
    if (route.ownership_pending) {
      if (navigation_)
        navigation_->validation(true);
      if (route.internal_hint_pending)
        ++io_.stats.art8.fast_internal;
      else
        ++io_.stats.art8.fast_leaf;
      art8::fill_hints(io_, navigation_, route.deferred_hints);
    }
    co_return Context{std::move(route), h, a, std::move(hit), std::move(owner)};
  }
  task<std::optional<art8::LeafRoute>> locate(std::string_view key, bool scan, bool bypass = false,
                                              art8::ScanCursor *cursor = nullptr) {
    auto t = io_.perf.Start(dmindex::perf::Metric::Navigation);
    try {
      auto r = co_await art8::route(io_, topology_.root(), key, scan, navigation_, {}, true, bypass,
                                    cursor);
      io_.perf.Stop(t);
      co_return r;
    } catch (...) {
      t.Failed();
      io_.perf.Stop(t);
      throw;
    }
  }
  static std::vector<Record> parse(std::span<const uint8_t> b) {
    std::vector<Record> out;
    for (size_t p = 0; p < b.size();) {
      RecordHeader h{};
      require(b.size() - p >= sizeof(h), "range payload header");
      std::memcpy(&h, b.data() + p, sizeof(h));
      require(valid_record_size(h, b.size() - p), "range payload size");
      auto r = decode_record(b.subspan(p, h.total_bytes));
      if (!r)
        throw art8::RetryRoute{};
      out.push_back(std::move(*r));
      p += h.total_bytes;
    }
    return out;
  }
  task<std::vector<Record>> read(Context &c, std::string_view query, size_t limit, bool exact) {
    auto clipped = query;
    auto low = c.owner.lower();
    if (low && clipped < *low)
      clipped = *low;
    if (auto high = c.owner.upper(); high && clipped >= *high)
      co_return std::vector<Record>{};
    size_t group = c.meta->predecessor(clipped), remaining = limit;
    bool first = true;
    std::vector<Record> base;
    std::vector<ScanDeltaRecord> delta;
    for (;;) {
      size_t end = group;
      uint64_t count = 0;
      while (end < c.meta->geometry.group_count &&
             (end == group || (!exact && count < remaining))) {
        count += c.meta->group(end).record_count;
        ++end;
      }
      auto first_group = c.meta->group(group), last_group = c.meta->group(end - 1);
      uint32_t offset = first_group.payload_offset,
               n = last_group.payload_offset + last_group.payload_bytes - offset;
      Bytes b(n), d(first ? Control::tail(c.header.reserve_control) : 0);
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
      auto rows = io_.perf.Measure(dmindex::perf::Metric::RecordParse, [&] { return parse(b); });
      for (auto &r : rows) {
        require(c.owner.contains(r.key), "Base owner mismatch");
        base.push_back(std::move(r));
      }
      if (first) {
        auto ds = io_.perf.Measure(dmindex::perf::Metric::RecordParse, [&] { return parse(d); });
        uint32_t pos = 0;
        for (auto &r : ds) {
          require(c.owner.contains(r.key), "Delta owner mismatch");
          auto step = align_up(12 + r.key.size() + r.value.size(), 8);
          delta.push_back({pos, std::move(r)});
          pos += step;
        }
        io_.perf.Measure(dmindex::perf::Metric::SortMerge, [&] { reduce_scan_delta(delta); });
        if (stats_)
          ++stats_->delta_passes;
        first = false;
      }
      auto out = io_.perf.Measure(dmindex::perf::Metric::SortMerge, [&] {
        return merge_scan_vectors(base, delta, query, limit, exact);
      });
      bool covered = end == c.meta->geometry.group_count;
      if (!covered && out.size() == limit)
        covered = out.back().key < *c.meta->group(end).pivot;
      if (exact || covered) {
        if (!read_phase_) {
          auto control = co_await tree_group::read_word(io_, c.addr);
          if (Control::state(control) != ExtentState::Open ||
              Control::generation(control) != Control::generation(c.header.reserve_control))
            throw art8::RetryRoute{};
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
  task<> open(r_addr a, uint32_t gen) {
    for (size_t n = 0; n < 100000; ++n) {
      auto w = co_await tree_group::read_word(io_, a, Purpose::Publication);
      require(Control::state(w) == ExtentState::Building && Control::generation(w) == gen,
              "fresh range OPEN");
      if ((co_await io_.cas(a, w, Control::make(gen, ExtentState::Open), Purpose::Publication)) ==
          w)
        co_return;
    }
    throw std::runtime_error("range OPEN retry");
  }
  task<art8::LeafRoute> ensure(std::string_view key) {
    std::vector<r_addr> prepared;
    auto r =
        co_await topology_.ensure(io_, arena_, key, [&](art8::Domain d) -> task<art8::ChildSlot> {
          Owner o{std::move(d.prefix), 0, 256, d.exact, !d.exact};
          auto probe = encode({}, o, address(0, 64), 1, cfg_);
          require(bool(probe), "empty owner fits");
          auto a = alloc(probe->bytes.size());
          auto image = encode({}, o, a, 1, cfg_);
          co_await io_.write(a, image->bytes.data(), image->bytes.size(), Purpose::Publication);
          prepared.push_back(a);
          co_return slot(a, *image);
        });
    auto a = art8::remote(r.leaf.address());
    if (std::find(prepared.begin(), prepared.end(), a) != prepared.end())
      co_await open(a, 1);
    co_return r;
  }
  struct PreparedReplacement {
    bool ready = false;
    std::map<std::string, art8::ChildSlot> slots;
  };
  task<bool> publish(const Owner &owner, art8::ChildSlot old, const std::vector<Fresh> &fresh,
                     PreparedReplacement &prepared) {
    // The original single-alias topology already times UpperLeafPublish.
    // Only instrument the previously unmeasured multi-alias cover path here.
    if (aliases(owner, old).size() == 1)
      co_return co_await publish_impl(owner, old, fresh, prepared);
    auto t = io_.perf.Start(dmindex::perf::Metric::UpperLeafPublish);
    try {
      auto ok = co_await publish_impl(owner, old, fresh, prepared);
      io_.perf.Stop(t, ok);
      co_return ok;
    } catch (...) {
      t.Failed();
      io_.perf.Stop(t);
      throw;
    }
  }
  task<bool> publish_impl(const Owner &owner, art8::ChildSlot old, const std::vector<Fresh> &fresh,
                          PreparedReplacement &prepared) {
    auto old_aliases = aliases(owner, old);
    std::vector<art8::BuildLeaf> next;
    for (auto &f : fresh) {
      auto a = aliases(f.owner, slot(f.address, f.image));
      next.insert(next.end(), a.begin(), a.end());
    }
    if (old_aliases.size() == 1)
      co_return co_await topology_.replace_leaf(io_, arena_, *owner.lower(), old, std::move(next));
    auto &replacement = prepared.slots;
    if (!prepared.ready) {
      for (auto &a : old_aliases) {
        std::vector<art8::BuildLeaf> inside;
        for (auto &b : next)
          if (b.encoded_path.starts_with(a.encoded_path))
            inside.push_back(b);
        if (inside.empty()) {
          replacement[a.encoded_path] = {};
          continue;
        }
        auto tree = art8::build_frontier(inside, a.encoded_path.size(), [&](size_t n) {
          return art8::local(arena_.allocate(n, 8, tree_group::AllocationKind::UpperPage));
        });
        for (auto &n : tree.nodes)
          co_await io_.write(art8::remote(n.address), n.wire.data(), n.wire.size(), Purpose::Upper);
        replacement[a.encoded_path] = tree.root;
      }
      prepared.ready = true;
#ifdef DMINDEX_RANGE_TEST_PUBLISH_RETRY
      ++test_prepared_count;
      ++test_forced_retries;
      co_return false;
#endif
    }
#ifdef DMINDEX_RANGE_TEST_PUBLISH_RETRY
    ++test_reused_count;
#endif
    try {
      auto parent = topology_.root();
      auto parent_type = art8::NodeType::Internal4;
      size_t index = 0;
      std::string path;
      auto root = co_await art8::read_node(io_, art8::ChildSlot::internal(parent, parent_type, 0));
      auto entry = root.children[0];
      for (size_t steps = 0; steps < 10000; ++steps) {
        require(!entry.empty() && !entry.is_leaf(), "range cover missing");
        auto n = co_await art8::read_node(io_, entry);
        auto consumed = path + std::string(reinterpret_cast<const char *>(n.header.partial),
                                           n.header.partial_length());
        int label = -1;
        bool one = true;
        for (auto &a : old_aliases) {
          if (!a.encoded_path.starts_with(consumed) || a.encoded_path.size() <= consumed.size()) {
            one = false;
            break;
          }
          int c = uint8_t(a.encoded_path[consumed.size()]);
          if (label < 0)
            label = c;
          else if (label != c) {
            one = false;
            break;
          }
        }
        if (!one)
          co_return co_await art8::replace_alias_cover(
              io_, parent, parent_type, index, entry, path, owner, old, replacement, mode_,
              [&](size_t bytes) {
                return art8::local(
                    arena_.allocate(bytes, 8, tree_group::AllocationKind::UpperPage));
              });
        size_t child = n.children.size();
        for (size_t i = 0; i < n.children.size(); ++i)
          if (!n.children[i].empty() && n.children[i].label() == label) {
            child = i;
            break;
          }
        if (child == n.children.size())
          co_return false;
        parent = entry.address();
        parent_type = entry.type();
        index = child;
        entry = n.children[child];
        path = consumed + char(label);
      }
    } catch (const art8::RetryRoute &) {
      co_return false;
    }
    throw std::runtime_error("range cover depth");
  }
  art8::UpdateMode mode_;

public:
  RangeClient(Io &io, SourceArena &arena, IndexLayoutConfig cfg, art8::Address root,
              art8::UpdateMode mode, art8::DirectCache *nav = nullptr,
              DirectMetaCache *meta = nullptr, ClientStats *stats = nullptr)
      : io_(io), arena_(arena), cfg_(cfg), topology_(mode), navigation_(nav), meta_cache_(meta),
        mode_(mode) {
    stats_ = stats;
    cfg_.prefix_owned = false;
    cfg_.art_upper = false;
    cfg_.art8_mode = 0;
    topology_.attach(root);
  }
  void read_phase() { read_phase_ = true; }
  static task<art8::Address> initialize(Io &io, SourceArena &arena, IndexLayoutConfig cfg,
                                        art8::UpdateMode mode) {
    cfg.prefix_owned = false;
    cfg.art_upper = false;
    cfg.art8_mode = 0;
    Owner o{"", 0, 256, false, true};
    auto probe = encode({}, o, address(0, 64), 1, cfg);
    auto a = arena.allocate(probe->bytes.size(), 64);
    auto image = encode({}, o, a, 1, cfg);
    auto word = Control::make(1, ExtentState::Open);
    std::memcpy(image->bytes.data(), &word, 8);
    co_await io.write(a, image->bytes.data(), image->bytes.size(), Purpose::Publication);
    art8::RangeTopology t(mode);
    co_await t.initialize(
        io, arena,
        art8::ChildSlot::leaf(art8::local(a), image->header.index_bytes, image->bytes.size(), 0));
    co_return t.root();
  }
  task<> put(std::string key, std::string value) {
    require(!read_phase_, "range Put after read barrier");
    auto bytes = encode_record({key, value}, cfg_);
    bool bypass = false;
    for (size_t retry = 0; retry < 100000; ++retry) {
      try {
        auto r = co_await locate(key, false, bypass);
        if (!r)
          r = co_await ensure(key);
        auto c = co_await context(std::move(*r), true);
        auto gen = Control::generation(c.header.reserve_control);
        if (stats_)
          ++stats_->reservations;
        auto before = co_await io_.reserve(c.addr, bytes.size());
        if (Control::accepts(before, gen, bytes.size(), cfg_.delta_capacity)) {
          co_await io_.write(c.addr + extent_delta_offset(c.header, cfg_) + Control::tail(before),
                             bytes.data(), bytes.size(), Purpose::Delta);
          co_return;
        }
        if (stats_)
          ++stats_->failed_reservations;
        if (Control::first_overflow(before, gen, bytes.size(), cfg_.delta_capacity)) {
          if (stats_)
            ++stats_->first_overflow;
          co_await sibling_range::rebuild(
              io_, c.addr, gen, c.owner, cfg_, [this](size_t n) { return alloc(n); },
              [this, owner = c.owner, old = c.route.leaf,
               prepared = std::make_shared<PreparedReplacement>()](const std::vector<Fresh> &f) {
                return publish(owner, old, f, *prepared);
              },
              OverflowReservation{before, uint32_t(bytes.size())}, stats_);
        }
      } catch (const art8::RetryRoute &) {
        bypass = true;
      }
      co_await io_.pause();
    }
    throw std::runtime_error("range Put retry");
  }
  task<std::optional<std::string>> get(std::string key) {
    bool bypass = false;
    for (size_t n = 0; n < 100000; ++n) {
      try {
        auto r = co_await locate(key, false, bypass);
        if (!r)
          co_return std::nullopt;
        auto c = co_await context(std::move(*r));
        auto rows = co_await read(c, key, 1, true);
        if (rows.empty())
          co_return std::nullopt;
        co_return rows[0].value;
      } catch (const art8::RetryRoute &) {
        bypass = true;
      }
      co_await io_.pause();
    }
    throw std::runtime_error("range Get retry");
  }
  task<std::vector<Record>> scan(std::string key, size_t count) {
    if (!count)
      co_return std::vector<Record>{};
    bool bypass = false;
    for (size_t retry = 0; retry < 100000; ++retry) {
      try {
        std::vector<Record> out;
        art8::ScanCursor cursor;
        auto *reuse = read_phase_ ? &cursor : nullptr;
        auto r = co_await locate(key, true, bypass, reuse);
        while (r && out.size() < count) {
          auto c = co_await context(std::move(*r));
          auto rows = co_await read(c, key, count - out.size(), false);
          out.insert(out.end(), rows.begin(), rows.end());
          if (out.size() == count)
            break;
          auto after = c.owner.upper();
          if (!after)
            break;
          r.reset();
          if (reuse && !cursor.empty()) {
            auto t = io_.perf.Start(dmindex::perf::Metric::NavigationContinue);
            try {
              r = co_await art8::continue_scan(io_, cursor, *after);
              io_.perf.Stop(t);
            } catch (...) {
              t.Failed();
              io_.perf.Stop(t);
              throw;
            }
          }
          if (!r)
            r = co_await locate(*after, true, bypass, reuse);
        }
        co_return out;
      } catch (const art8::RetryRoute &) {
        bypass = true;
      }
      co_await io_.pause();
    }
    throw std::runtime_error("range Scan retry");
  }
};
} // namespace index_bench::tree_extent::sibling_range
