// Exercise the real write, stale-reader recovery, and scan paths on an isolated
// small dataset. Never include this work in throughput or latency measurements.
void verify_updates(Driver &d, index_bench::bltree::BlTreeRdmaCluster &cluster, Index &index) {
  const auto &c = d.cfg;
  // Use the normal entry points. Repeated writes to one loaded key force
  // a same-range replacement while its old Upper/Meta remain cached.
  auto verify_refresh = [&]() -> task<> {
    auto &client = *d.clients[0];
    const auto &row = d.rows.front();
    // Retain an independent reader snapshot across the Writer's cache
    // invalidation, as another CN can do during a replacement.
    index_bench::art_ra::ReadCaches reader_cache(64, 4096, 64, 4096, index.ra_layout().codec);
    index_bench::art_ra::Reader reader(*d.ios[0], index.root(), index.ra_layout(),
                                       &reader_cache, &client.ra_coverage);
    require((co_await reader.get(row.key)) == row.value, "ART-RA cache prime");
    const auto first_redirects = client.ra_coverage.redirects;
    auto changed = row.value;
    changed[0] ^= 1;
    const size_t attempts =
        4 + 3 * c.options.layout.delta_capacity / (8 + row.key.size() + row.value.size());
    for (size_t i = 0; i < attempts && client.ra_coverage.redirects == first_redirects; ++i) {
      co_await client.put(row.key, changed);
      require((co_await reader.get(row.key)) == changed, "ART-RA writable cached Get");
    }
    require(client.ra_coverage.redirects > first_redirects, "ART-RA refresh not exercised");
    co_await client.put(row.key, row.value);
    require((co_await reader.get(row.key)) == row.value, "ART-RA restored value");
    if (index.ra_layout().ds) {
      namespace ra = index_bench::art_ra;
      auto &io = *d.ios[0];
      const auto scratch = index.arenas.at(0)->allocate(
          8, 8, index_bench::tree_group::AllocationKind::UpperPage);
      if (!ra::bi_delta::enabled()) {
        const auto before = ra::Control::Packed::make(77, ra::ExtentState::Redirect,
                                                      ra::Control::Packed::kTailMask - 7,
                                                      ra::Control::Packed::kCountMask);
        co_await index_bench::tree_group::write_word(io, scratch, before, Purpose::Publication);
        const auto observed = co_await io.reserve_ds(scratch, 24);
        const auto after =
            co_await index_bench::tree_group::read_word(io, scratch, Purpose::Header);
        require(observed == before && after == ra::Control::Packed::after(before, 24),
                "native retired MFAA field wrap");
        require(ra::Control::Legacy::state(after) == ra::ExtentState::Redirect &&
                    ra::Control::Legacy::generation(after) == 77 &&
                    ra::Control::Packed::tail(after) == 16 &&
                    ra::Control::Packed::count(after) == 0,
                "native masked FAA preserves terminal state/generation");
        require(ra::Control::admit(after, 77, 24, index.ra_layout()) ==
                    ra::Control::Admission::Retry,
                "retired fields wrapping never accepts a write");
        std::cout << "art_ra_retired_faa_wrap status=PASS\n";
      }
      if (ra::bi_delta::enabled()) {
        namespace dual = ra::bi_delta;
        auto prior = ra::Control::Legacy::make(78, ra::ExtentState::Open, 0);
        co_await index_bench::tree_group::write_word(io, scratch, prior, Purpose::Publication);
        for (const auto request :
             {dual::request(40, true), dual::request(24, false), dual::request(48, true)}) {
          const auto old = co_await io.reserve_ds(scratch, request);
          const auto next =
              co_await index_bench::tree_group::read_word(io, scratch, Purpose::Header);
          require(old == prior && next == dual::after(prior, request),
                  "Bi-Delta native packed FAA");
          prior = next;
        }
        require(dual::left(prior) == 24 && dual::right_begin(prior) == dual::Capacity - 88 &&
                    dual::count(prior) == 3 && ra::Control::Legacy::generation(prior) == 78,
                "Bi-Delta native reservation boundaries");
        const auto retired = ra::Control::Legacy::make(79, ra::ExtentState::Redirect, 0) |
                             dual::TotalMask | (uint64_t(dual::LeftMask) << dual::TotalBits) |
                             (uint64_t(dual::SlotMask) << dual::SlotShift);
        co_await index_bench::tree_group::write_word(io, scratch, retired,
                                                     Purpose::Publication);
        const auto request = dual::request(48, false);
        const auto old = co_await io.reserve_ds(scratch, request);
        const auto next =
            co_await index_bench::tree_group::read_word(io, scratch, Purpose::Header);
        require(old == retired && next == dual::after(retired, request) &&
                    (next & dual::UpperMask) == (retired & dual::UpperMask) &&
                    ra::Control::admit(next, 79, 48, index.ra_layout()) ==
                        ra::Control::Admission::Retry,
                "Bi-Delta retired wrap must preserve state");
        std::cout << "art_ra_bi_delta_masked_faa status=PASS\n";
        std::cout << "art_ra_retired_faa_wrap status=PASS\n";

        bool latest_right = false;
        for (size_t i = 0; i < 64 && !latest_right; ++i) {
          const auto &target = d.rows[i * d.rows.size() / 64];
          auto first = target.value;
          auto second = target.value;
          first[0] ^= 1;
          second[0] ^= 2;
          const auto before_right = dual::activity.right_appends;
          const auto before_cow = client.ra_coverage.redirects;
          co_await client.put(target.key, first);
          require((co_await reader.get(target.key)) == first, "Bi-Delta first update");
          co_await client.put(target.key, second);
          require((co_await reader.get(target.key)) == second, "Bi-Delta latest update");
          latest_right = dual::activity.right_appends == before_right + 2 &&
                         client.ra_coverage.redirects == before_cow;
          co_await client.put(target.key, target.value);
        }
        require(latest_right,
                "Bi-Delta fixture did not exercise two same-generation right writes");
        std::cout << "art_ra_bi_delta_right_latest status=PASS\n";
      }
    }
    std::cout << "art_ra_refresh status=PASS\n";
  };
  cluster.rdma_context(0, 0)->client()->run(verify_refresh());
  if (index.ra_layout().ds) {
    const auto stats = cluster.rdma_context(0, 0)->client()->run(
        index_bench::art_ra::append_same_value_reference(
            *d.ios[0], *index.arenas[0], index.root(), index.ra_layout(),
            c.options.layout.base_capacity_bytes, 90, index.ra_cache.get()));
    require(stats.appended > 0, "native same-value append gate exercised no writes");
    std::cout << "art_ra_same_value_gate status=PASS appended=" << stats.appended
              << " skipped_full=" << stats.skipped_full << "\n";
  }

  index.begin_read_phase_after_join();
  phase(d, cluster, "verify_all", ScanMode::Sequential, 0, c.records, false);
  index.clear_cache_after_join();
  phase(d, cluster, "get", ScanMode::Sequential, 0, c.queries, false);
  for (auto length : c.lengths)
    phase(d, cluster, "scan", ScanMode::CountPlanned, length, c.queries, false);

  index_bench::art_ra::Coverage n;
  for (const auto &client : d.clients) {
    const auto &v = client->ra_coverage;
    n.appends += v.appends;
    n.ds_published += v.ds_published;
    n.ordinary += v.ordinary;
    n.ordinary_write_bytes += v.ordinary_write_bytes;
    n.ordinary_omitted_zero_bytes += v.ordinary_omitted_zero_bytes;
    n.ordinary_zero_checks += v.ordinary_zero_checks;
    n.split_extent_writes += v.split_extent_writes;
    n.split_write_bytes += v.split_write_bytes;
    n.split_omitted_zero_bytes += v.split_omitted_zero_bytes;
    n.split_zero_checks += v.split_zero_checks;
    n.splits += v.splits;
    n.migrations += v.migrations;
    n.double_hits += v.double_hits;
    n.redirects += v.redirects;
    n.crossed_extents += v.crossed_extents;
    n.cached_puts += v.cached_puts;
    n.cached_internal_reads += v.cached_internal_reads;
    n.cursor_reads += v.cursor_reads;
  }
  std::cout << "art_ra_coverage cn=" << c.cn_id << " appends=" << n.appends
            << " ds_published=" << n.ds_published << " ordinary=" << n.ordinary
            << " splits=" << n.splits << " migrations=" << n.migrations
            << " double_hits=" << n.double_hits << " redirects=" << n.redirects
            << " crossed_extents=" << n.crossed_extents << " cached_puts=" << n.cached_puts
            << " cached_internal_reads=" << n.cached_internal_reads
            << " cursor_reads=" << n.cursor_reads << " ds_bits=" << (c.art_ra_ds ? 22 : 0)
            << " codec=" << compact_native::name() << " status=PASS" << std::endl;
  std::cout << "art_ra_ordinary_write cn=" << c.cn_id << " events=" << n.ordinary
            << " posted_bytes=" << n.ordinary_write_bytes
            << " omitted_zero_bytes=" << n.ordinary_omitted_zero_bytes
            << " zero_checks=" << n.ordinary_zero_checks << '\n';
  std::cout << "art_ra_split_write cn=" << c.cn_id << " extents=" << n.split_extent_writes
            << " posted_bytes=" << n.split_write_bytes
            << " omitted_zero_bytes=" << n.split_omitted_zero_bytes
            << " zero_checks=" << n.split_zero_checks << '\n';
  std::cout << "compact_baseline_complete status=PASS scope=correctness_canary performance_eligible=0"
            << std::endl;
}
