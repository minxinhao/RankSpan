#include <bit>

#include "storage/tree_group_io.h"
#include "delta/delta_ds12_control.h"
#include "extent/art_ra_wire.h"
#include "delta/bi_delta_live.h"
#include "storage/tree_group_wait_observer.h"
#include "storage/cn_read_proxy.h"
#include "replica/dpu_delta_client.h"

void rdma_set_auxiliary_progress(void (*poll)(), void (*resume)());

namespace index_bench::tree_group {
std::vector<Record> decode_scan_reply_records(const uint8_t *data, size_t bytes, uint32_t count) {
  std::vector<Record> records;
  records.reserve(count);
  size_t offset = 0;
  for (uint32_t i = 0; i < count; ++i) {
    uint16_t lengths[2];
    require(bytes - offset >= sizeof(lengths), "Scan reply record header");
    std::memcpy(lengths, data + offset, sizeof(lengths));
    offset += sizeof(lengths);
    const auto [key, value] = lengths;
    require(bytes - offset >= size_t(key) + value, "Scan reply record bytes");
    const auto *begin = reinterpret_cast<const char *>(data + offset);
    records.push_back({std::string(begin, key), std::string(begin + key, value)});
    offset += size_t(key) + value;
  }
  require(offset == bytes, "Scan reply record closure");
  return records;
}

std::string_view ScanReplyDirectory::key(const Entry &entry) const {
  if (!entry.length)
    return {};
  return {bytes_.data() + entry.offset, entry.length};
}

void ScanReplyDirectory::add(std::string_view key, uint32_t id) {
  require(id && key.size() <= UINT32_MAX - bytes_.size(), "Scan reply directory key size");
  entries_.push_back({static_cast<uint32_t>(bytes_.size()), static_cast<uint32_t>(key.size()), id});
  bytes_.insert(bytes_.end(), key.begin(), key.end());
}

void ScanReplyDirectory::finish() {
  std::sort(entries_.begin(), entries_.end(),
            [this](const Entry &a, const Entry &b) { return key(a) < key(b); });
  require(std::adjacent_find(entries_.begin(), entries_.end(),
                             [this](const Entry &a, const Entry &b) { return key(a) == key(b); }) ==
              entries_.end(),
          "Scan reply directory duplicate key");
  entries_.shrink_to_fit();
  bytes_.shrink_to_fit();
}

uint32_t ScanReplyDirectory::find(std::string_view wanted) const {
  const auto it = std::lower_bound(
      entries_.begin(), entries_.end(), wanted,
      [this](const Entry &entry, std::string_view wanted) { return key(entry) < wanted; });
  return it != entries_.end() && key(*it) == wanted ? it->id : 0;
}

std::vector<Record> LocalScanReplies::frame(uint32_t id, uint32_t limit) const {
  require(id && id <= keys.size() && id <= DpaScanCorpusMaxFrames &&
              dpa_scan_corpus_directory_bytes(id) <= image.size(),
          "CN local Scan corpus frame id");
  DpaScanCorpusFrame frame;
  const auto offset = sizeof(DpaScanCorpusHeader) + (id - 1) * sizeof(frame);
  std::memcpy(&frame, image.data() + offset, sizeof(frame));
  dpu_delta::Response reply;
  require(frame.offset <= image.size() && frame.bytes <= image.size() - frame.offset &&
              frame.bytes >= sizeof(reply),
          "CN local Scan frame bounds");
  const auto *data = image.data() + frame.offset;
  std::memcpy(&reply, data, sizeof(reply));
  require(reply.magic == dpu_delta::ReplyMagic && reply.sequence == id && !reply.error &&
              reply.bytes == frame.bytes && reply.count && reply.count <= limit,
          "CN local Scan reply identity");
  return decode_scan_reply_records(data + sizeof(reply), reply.bytes - sizeof(reply), reply.count);
}

void NativeIo::register_dpu_delta() {
  for (unsigned mn = 0; mn < dpu_mn_count; ++mn) {
    auto &client = dpu_delta_clients_[mn];
    if (!client)
      client = std::make_shared<DpuNativeClient>(ctx_, *this, mn);
    client->register_source();
  }
}
void NativeIo::connect_dpu_delta() {
  for (unsigned mn = 0; mn < dpu_mn_count; ++mn) {
    require(bool(dpu_delta_clients_[mn]), "DPU source registration");
    dpu_delta_clients_[mn]->connect_group();
  }
}
task<> NativeIo::prepare_dpu_delta() {
  register_dpu_delta();
  for (unsigned mn = 0; mn < dpu_mn_count; ++mn)
    co_await dpu_delta_clients_[mn]->prepare();
}
task<> NativeIo::reset_dpu_delta(uint64_t epoch, uint64_t window, unsigned cn, unsigned count) {
  co_await prepare_dpu_delta();
  for (unsigned mn = 0; mn < dpu_mn_count; ++mn)
    co_await dpu_delta_clients_[mn]->reset(epoch, window, cn, count);
}
task<> NativeIo::prefill_dpu_delta(r_addr addr, uint64_t control, uint32_t offset,
                                   uint32_t base_bytes) {
  require(addr.mem_id < dpu_mn_count && base_bytes <= 32768 && base_bytes <= offset,
          "DPU prefill extent layout");
  co_await prepare_dpu_delta();
  dpu_delta::Header h;
  h.flags = dpu_delta::Prefill;
  h.extent = addr.p_addr;
  h.control = control;
  h.generation = Control::generation(control);
  h.delta_offset = offset;
  // In a Prefill message count carries the Base bytes preceding the Delta.
  h.count = static_cast<uint16_t>(base_bytes);
  co_await dpu_delta_clients_[addr.mem_id]->prefill_request(h);
}
task<> NativeIo::prefill_dpu_delta_batch(unsigned mn,
                                         std::span<const dpu_delta::PrefillItem> items) {
  require(mn < dpu_mn_count && dpu_delta_batch_prefill, "DPU prefill batch MN");
  co_await prepare_dpu_delta();
  co_await dpu_delta_clients_[mn]->prefill_batch(items);
}
task<> NativeIo::finish_dpu_delta_prefill(unsigned mn, uint64_t extents, uint64_t bytes) {
  require(mn < dpu_mn_count, "DPU Delta prefill MN");
  co_await prepare_dpu_delta();
  dpu_delta::Header h;
  h.flags = dpu_delta::PrefillDone;
  h.extent = extents;
  h.control = bytes;
  co_await dpu_delta_clients_[mn]->prefill_request(h);
}
void NativeIo::bind_dpu_scan_scratch(r_addr address, uint32_t capacity) {
  const auto mn = address.mem_id;
  require((dpu_hot_scan_mode || dpu_scan_read) && mn < dpu_mn_count &&
              !dpu_scan_scratch_capacity_[mn] && capacity,
          "DPU Scan scratch binding");
  check(address, capacity);
  dpu_scan_scratch_[mn] = address;
  dpu_scan_scratch_capacity_[mn] = capacity;
}
task<> NativeIo::stage_dpu_scan_data(const void *data, uint32_t length, unsigned mn) {
  require(mn < dpu_mn_count && length && length <= dpu_scan_scratch_capacity_[mn],
          "DPU Scan scratch bounds");
  const auto *bytes = static_cast<const uint8_t *>(data);
  for (uint32_t offset = 0; offset < length;) {
    const auto count = std::min(4096u, length - offset);
    co_await write(dpu_scan_scratch_[mn] + offset, bytes + offset, count, Purpose::Publication);
    ++stats.dpu_scan_scratch_writes;
    stats.dpu_scan_scratch_bytes += count;
    offset += count;
  }
}
task<std::vector<uint64_t>> NativeIo::dpu_scan_control(dpu_delta::Header request, unsigned mn) {
  require(mn < dpu_mn_count, "DPU Scan directory MN");
  co_await prepare_dpu_delta();
  co_return co_await dpu_delta_clients_[mn]->scan_control(request);
}
task<std::vector<DpaScanCorpusFrame>> NativeIo::read_dpu_scan_directory(uint32_t count,
                                                                        uint64_t epoch, bool base,
                                                                        unsigned mn,
                                                                        uint32_t offset) {
  require(mn < dpu_mn_count, "DPU Scan directory MN");
  co_await prepare_dpu_delta();
  co_return co_await dpu_delta_clients_[mn]->read_scan_directory(count, epoch, base, offset);
}
task<std::vector<uint8_t>> NativeIo::read_dpu_scan_blob(uint32_t offset, uint32_t bytes,
                                                        unsigned mn, bool delta) {
  require(mn < dpu_mn_count, "DPU Scan directory MN");
  co_await prepare_dpu_delta();
  co_return co_await dpu_delta_clients_[mn]->read_scan_blob(offset, bytes, delta);
}
uint32_t NativeIo::dpu_scan_corpus_capacity(unsigned mn, bool delta) const {
  require(mn < dpu_mn_count && bool(dpu_delta_clients_[mn]), "DPU Scan corpus connection");
  return dpu_delta_clients_[mn]->scan_corpus_capacity(delta);
}
task<> NativeIo::publish_dpu_scan_corpus(r_addr address, uint32_t bytes, uint64_t epoch) {
  check(address, bytes);
  require(dpu_hot_scan_mode && address.mem_id == 0, "DPU Scan corpus placement");
  co_await prepare_dpu_delta();
  dpu_delta::Header request;
  request.flags = DpaScanCorpusPublish;
  request.extent = address.p_addr;
  request.control = bytes;
  request.reserved = epoch;
  co_await dpu_delta_clients_[0]->prefill_request(request);
}
task<std::vector<Record>> NativeIo::scan_on_dpu(r_addr root, std::string_view begin, uint32_t count,
                                                uint32_t sources, uint64_t &crossed, uint32_t frame,
                                                const DpuHotScanTable *table) {
  co_await prepare_dpu_delta();
  co_return co_await dpu_delta_clients_[0]->full_scan(root, begin, count, sources, crossed, frame,
                                                      table);
}
task<> NativeIo::close_dpu_delta() {
  co_await discard_base_prefetch();
  for (auto &client : dpu_delta_clients_) {
    if (!client)
      continue;
    co_await client->close();
    client.reset();
  }
}
void NativeIo::set_dpu_reply_progress(bool enabled) {
  const auto *mode = std::getenv("DMINDEX_ART_RA_DPU_DELTA_REPLY_EVENTS");
  const bool immediate = enabled && mode && std::string_view(mode) == "immediate";
  auto poll =
      immediate ? &DpuNativeClient::poll_and_resume_replies : &DpuNativeClient::poll_replies;
  rdma_set_auxiliary_progress(enabled ? poll : nullptr,
                              enabled && !immediate ? &DpuNativeClient::resume_replies : nullptr);
}
bool NativeIo::try_acquire_dpu_delta_credit(unsigned mn) {
  require(mn < dpu_mn_count && bool(dpu_delta_clients_[mn]),
          "DPU credit requires a registered source");
  bool recovered = false;
  if (dpu_delta_clients_[mn]->try_payload_credit(recovered)) {
    stats.dpu_credit_recovered += recovered;
    return true;
  }
  ++stats.dpu_credit_bypassed;
  return false;
}
void NativeIo::release_dpu_delta_credit(unsigned mn) noexcept {
  dpu_delta_clients_[mn]->release_payload_credit();
}
bool NativeIo::start_base_prefetch(r_addr extent, uint32_t generation, const ReadRequest &request) {
  if (extent.mem_id >= dpu_mn_count || dpu_renewed_base[extent.mem_id])
    return false;
  const auto *published = dpu_learned_base[extent.mem_id];
  const auto *view = published ? published->load(std::memory_order_acquire) : nullptr;
  const auto *entry = view && view->lz4 ? view->find(extent.p_addr) : nullptr;
  if (!entry || entry->generation != generation)
    return false;
  const auto raw = extent.p_addr + entry->meta_bytes;
  if (request.addr.mem_id != extent.mem_id || request.addr.p_addr < raw ||
      request.addr.p_addr - raw > entry->base_bytes ||
      request.bytes > entry->base_bytes - (request.addr.p_addr - raw))
    return false;
  const auto read = lz4_base_read(*view, *entry, request);
  if (!read)
    return false;
  require(!base_prefetch_, "DPU Base prefetch already in flight");
  dpu_delta_clients_[extent.mem_id]->post_base_frames(read->offset, read->bytes);
  base_prefetch_ = BasePrefetch{extent, read->epoch, generation, read->offset, read->bytes};
  ++stats.base_prefetch_reads;
  return true;
}

task<> NativeIo::discard_base_prefetch() {
  if (!base_prefetch_)
    co_return;
  const auto prefetched = *base_prefetch_;
  base_prefetch_.reset();
  co_await dpu_delta_clients_[prefetched.extent.mem_id]->discard_base_read();
  stats.base_prefetch_discarded_bytes += prefetched.bytes;
}

task<> NativeIo::read_extent_payload(r_addr extent, uint64_t control, BasePayloadGeometry geometry,
                                     std::vector<ReadRequest> requests,
                                     const DpuOrderedDeltaRead *ordered) {
  capture_base_view(extent, control, geometry, requests);
  base_rank_record::Directory directory;
  static const uint32_t mix_min_saving = [] {
    const auto *value = std::getenv("DMINDEX_ART_RA_DPU_BASE_HOT_SPAN_MIX_MIN_SAVING");
    if (!value)
      return uint32_t{0};
    const std::string_view text(value);
    require(!text.empty() && text.find_first_not_of("0123456789") == text.npos,
            "DPU Base mixed-read saving threshold");
    const auto bytes = std::stoul(value);
    require(bytes > 0 && bytes <= 32768, "DPU Base mixed-read saving threshold bounds");
    return uint32_t(bytes);
  }();
  auto base =
      select_base_view(extent, control, geometry, requests, directory, mix_min_saving, ordered);
  if (observe_pair_demand && (base || ordered) && (++pair_demand_sequence & 31u) == 1) {
    const auto generation = art_ra::Control::Legacy::generation(control);
    const auto *published = dpu_learned_base[extent.mem_id];
    const auto *bv = published ? published->load(std::memory_order_acquire) : nullptr;
    const auto *be = bv ? bv->find(extent.p_addr) : nullptr;
    const auto *ov = dpu_learned_ordered_delta
                         ? dpu_learned_ordered_delta->load(std::memory_order_acquire)
                         : nullptr;
    bool overlap = false;
    if (be && be->generation == generation && ov) {
      const auto match =
          std::lower_bound(ov->begin(), ov->end(), extent.p_addr,
                           [](const auto &x, uint64_t address) { return x.extent < address; });
      overlap = match != ov->end() && match->extent == extent.p_addr &&
                match->generation == generation && !(match->reserved & DpaOrderedDeltaDsOnly);
    }
    pair_demand_samples.push_back({extent.p_addr, dmindex::rdma_observation::now_ns(), generation,
                                   base ? base->bytes : 0, ordered ? ordered->bytes : 0,
                                   geometry.last_rank - geometry.first_rank, overlap});
  }
  bool base_posted = false;
  if (base_prefetch_) {
    const auto &prefetched = *base_prefetch_;
    if (base && prefetched.extent.mem_id == extent.mem_id &&
        prefetched.extent.p_addr == extent.p_addr &&
        prefetched.generation == art_ra::Control::Legacy::generation(control) &&
        prefetched.epoch == base->epoch && prefetched.offset == base->offset &&
        prefetched.bytes == base->bytes) {
      base_prefetch_.reset();
      base_posted = true;
      ++stats.base_prefetch_used;
    } else {
      co_await discard_base_prefetch();
    }
  }
  std::optional<BaseBodyCacheKey> body_key;
  void *body_destination = nullptr;
  bool local_base = false;
  if ((dpu_base_body_cache_ || shared_base_body_cache || wide_base_body_cache) &&
      (!base_body_all_origins_ || geometry.allow_local_body) && !base_posted &&
      !base_access_audit && !native_payload_arrival && !payload_arrival && !pair_extent_payload) {
    auto raw = requests.end();
    const ReadRequest *original = nullptr;
    if (base && base->raw_size && !base->mn_remainder) {
      original = &base->original;
    } else if (!base && base_body_all_origins_) {
      const auto is_base = [](const ReadRequest &request) { return request.is_base_payload(); };
      raw = std::find_if(requests.begin(), requests.end(), is_base);
      if (raw != requests.end() && std::none_of(std::next(raw), requests.end(), is_base))
        original = &*raw;
    }
    const auto max_body =
        wide_base_body_cache ? WideBaseBodyCache::PayloadBytes : DpuBaseBodyCache::PayloadBytes;
    if (original && original->dst && original->bytes) {
      ++stats.local_base_body_candidates;
      stats.local_base_body_oversize += original->bytes > max_body;
    }
    if (original && original->dst && original->bytes && original->bytes <= max_body) {
      body_key.emplace(BaseBodyCacheKey{extent.p_addr, art_ra::Control::Legacy::generation(control),
                                        uint32_t(original->addr.p_addr - extent.p_addr),
                                        original->bytes, extent.mem_id});
      body_destination = original->dst;
      if (wide_base_body_cache) {
        local_base =
            wide_base_body_cache->reuse(*body_key, body_destination, &stats.base_body_reuse_busy);
        stats.local_base_body_wide_hits +=
            local_base && original->bytes > DpuBaseBodyCache::PayloadBytes;
      } else if (shared_base_body_cache) {
        local_base =
            shared_base_body_cache->reuse(*body_key, body_destination, &stats.base_body_reuse_busy);
      } else {
        local_base = dpu_base_body_cache_->reuse(*body_key, body_destination);
      }
      if (local_base && base) {
        ++stats.dpu_base_reuse_hits;
        stats.dpu_base_reuse_saved_bytes += base->bytes;
      } else if (local_base) {
        ++stats.mn_base_reuse_hits;
        stats.mn_base_reuse_saved_bytes += original->bytes;
        requests.erase(raw);
      }
    }
  }
  // The caller supplied a live generation and an exact immutable Base byte slice.
  // A shared lock is held only for the synchronous local copy.
  const auto remember_base = [&] {
    if (body_key && !local_base) {
      if (wide_base_body_cache)
        wide_base_body_cache->remember(*body_key, body_destination, &stats.base_body_reuse_busy);
      else if (shared_base_body_cache)
        shared_base_body_cache->remember(*body_key, body_destination, &stats.base_body_reuse_busy);
      else
        dpu_base_body_cache_->remember(*body_key, body_destination);
    }
  };
  if (!base && !ordered) {
    if (!requests.empty())
      co_await read_batch(std::move(requests));
    remember_base();
    co_return;
  }
  auto &client = *dpu_delta_clients_[extent.mem_id];
  const bool paired = base && base->packed.combined_bytes && !base_posted && !local_base && ordered;
  if (paired) {
    base->offset = base->packed.combined_offset;
    base->bytes = base->packed.combined_bytes;
    base->packed.delta = ordered;
    base->packed.wire_offset = base->offset;
  }
  bool delta_posted = false;
  static const bool base_first = std::getenv("DMINDEX_ART_RA_DPU_ORDERED_BASE_FIRST") != nullptr;
  const auto post_delta = [&] {
    client.post_ordered_delta(*ordered);
    delta_posted = true;
  };
  std::exception_ptr failure;
  try {
    if (ordered && !paired && (!base_first || !base))
      post_delta();
    if (base) {
      if (base->mn_remainder) {
        const auto raw = std::find_if(requests.begin(), requests.end(),
                                      [](const auto &read) { return read.is_base_payload(); });
        require(raw != requests.end(), "DPU Base mixed-read MN fragment");
        *raw = *base->mn_remainder;
      } else {
        std::erase_if(requests, [](const auto &request) { return request.is_base_payload(); });
      }
      if (!base_posted && !local_base) {
        client.post_base_frames(base->offset, base->bytes);
        base_posted = true;
      }
    }
    if (ordered && !paired && !delta_posted)
      post_delta();
    if (dpu_overlap_base_decode && base_posted && base->mn_remainder && !native_payload_arrival &&
        !payload_arrival && !cn_read_proxy::enabled.load(std::memory_order_acquire)) {
      MixedBaseDecode early{client.complete_base_view(
                                directory, geometry.first_rank, geometry.last_rank, base->bytes,
                                base->original, base->raw_skip, base->raw_size, pair_extent_payload,
                                base->packed.view ? &base->packed : nullptr),
                            base_posted};
      co_await read_batch_unshared(std::move(requests), &early);
    } else if (!requests.empty()) {
      co_await read_batch(std::move(requests));
    }
  } catch (...) {
    failure = std::current_exception();
  }
  if (base_posted) {
    try {
      // Scan consumes the frame-verified KV. The paired payload diagnostic also
      // compares the original record bytes, including the deterministic CRC.
      co_await client.complete_base_view(directory, geometry.first_rank, geometry.last_rank,
                                         base->bytes, base->original, base->raw_skip,
                                         base->raw_size, pair_extent_payload,
                                         base->packed.view ? &base->packed : nullptr);
    } catch (...) {
      if (!failure)
        failure = std::current_exception();
    }
  }
  if (!failure)
    remember_base();
  if (!failure && base && base->mn_remainder) {
    ++stats.dpu_base_mixed_reads;
    stats.dpu_base_mixed_mn_bytes += base->mn_remainder->bytes;
    stats.dpu_base_mixed_saved_bytes += base->original.bytes - base->bytes;
  }
  if (delta_posted) {
    try {
      co_await client.complete_ordered_delta(*ordered);
    } catch (...) {
      if (!failure)
        failure = std::current_exception();
    }
  }
  if (failure)
    std::rethrow_exception(failure);
}

void NativeIo::capture_base_view(r_addr extent, uint64_t control, BasePayloadGeometry geometry,
                                 const std::vector<ReadRequest> &requests) {
  const auto meta_bytes = geometry.meta_bytes, base_bytes = geometry.base_bytes;
  if (extent.mem_id < dpu_mn_count && dpu_base_capture[extent.mem_id]) {
    const auto base = std::find_if(requests.begin(), requests.end(),
                                   [](const auto &r) { return r.is_base_payload(); });
    if (base != requests.end() && std::none_of(requests.begin(), requests.end(), [](const auto &r) {
          return r.fence_after_previous_reads;
        })) {
      auto &sample = *dpu_base_capture[extent.mem_id];
      if (sample.only_missing) {
        const auto *published = dpu_learned_base[extent.mem_id];
        const auto *view = published ? published->load(std::memory_order_acquire) : nullptr;
        if (!view)
          return;
        ++stats.scan_replica.base_catalog_queries;
        const auto *resident = view->find(extent.p_addr);
        if (resident && resident->generation == art_ra::Control::Legacy::generation(control))
          return;
      }
      const auto raw_address = extent.p_addr + meta_bytes;
      require(base->addr.mem_id == extent.mem_id && base->addr.p_addr >= raw_address &&
                  base->addr.p_addr - raw_address <= base_bytes &&
                  base->bytes <= base_bytes - (base->addr.p_addr - raw_address),
              "Online Base sample bounds");
      const auto begin = uint32_t(base->addr.p_addr - raw_address);
      sample.append({extent.p_addr, control, meta_bytes, base_bytes, begin, begin + base->bytes});
      ++stats.scan_replica.heat_samples;
    }
  }
}

std::optional<NativeIo::BaseViewRead>
NativeIo::lz4_base_read(const DpuBaseView &view, const DpaBaseExtent &entry,
                        const ReadRequest &base, uint32_t *uncovered, uint32_t min_mixed_saving,
                        const DpuOrderedDeltaRead *ordered) {
  const auto begin = uint32_t(base.addr.p_addr - (entry.address + entry.meta_bytes));
  const auto end = begin + base.bytes;
  const auto starts = view.raw_ends.begin() + entry.first_frame;
  const auto ends = starts + entry.frame_count;
  const uint32_t span_begin =
      view.raw_begins.empty() ? 0 : view.raw_begins[&entry - view.extents.data()];
  const auto lo = std::max(begin, span_begin);
  const bool packed = view.packed_delta && dpa_packed_delta_end(ends[-1]) != 0;
  const auto raw_end = [&](uint32_t word) { return packed ? dpa_base_raw_end(word) : word; };
  const auto hi = std::min(end, raw_end(ends[-1]));
  const bool mixed = lo != begin || hi != end;
  if (mixed) {
    if (uncovered)
      *uncovered = base.bytes - (lo < hi ? hi - lo : 0);
    // Keep the mixed path to one MN fragment and one compressed READ.
    if (!min_mixed_saving || lo >= hi || (lo > begin && hi < end))
      return std::nullopt;
  }
  const auto first = packed
                         ? std::upper_bound(starts, ends, lo,
                                            [](auto k, auto w) { return k < dpa_base_raw_end(w); })
                         : std::upper_bound(starts, ends, lo);
  const auto last = packed
                        ? std::lower_bound(first, ends, hi,
                                           [](auto w, auto k) { return dpa_base_raw_end(w) < k; })
                        : std::lower_bound(first, ends, hi);
  require(first != ends && last != ends, "DPU Base LZ4 frame coverage");
  const unsigned fi = first - view.raw_ends.begin(), li = last - view.raw_ends.begin();
  const auto &head = view.frames[fi];
  const auto &tail = view.frames[li];
  const auto raw_begin = first == starts ? span_begin : raw_end(first[-1]);
  const auto overlap = hi - lo;
  BaseViewRead read{base,       head.offset,    tail.offset + tail.bytes - head.offset,
                    view.epoch, lo - raw_begin, raw_end(*last) - raw_begin};
  if (packed) {
    auto &layout = read.packed;
    layout.view = &view;
    layout.extent_first = entry.first_frame;
    layout.base_first = fi;
    layout.base_stop = li + 1;
    layout.wire_offset = head.offset;
    // A Base-only READ may end immediately after the last compressed frame.
    const uint32_t base_end = tail.offset + layout.base_bytes(li);
    read.bytes = base_end - head.offset;
    const auto cut = dpa_packed_delta_end(ends[-1]);
    // For the same generation an append-only prefix has strictly increasing byte cuts.
    // A newer sorted catalog can change byte ranks; a different cut uses its separate READ.
    if (ordered && ordered->bytes && ordered->cut_bytes == cut &&
        uint64_t(ordered->before) + ordered->bytes <= cut) {
      const auto d0 = ordered->before, d1 = d0 + ordered->bytes;
      const auto delta_first = std::upper_bound(
          starts, ends, d0, [](auto k, auto w) { return k < dpa_packed_delta_end(w); });
      const auto delta_last = std::lower_bound(
          delta_first, ends, d1, [](auto w, auto k) { return dpa_packed_delta_end(w) < k; });
      require(delta_first != ends && delta_last != ends, "packed Delta directory coverage");
      layout.delta_first = delta_first - view.raw_ends.begin();
      layout.delta_stop = delta_last - view.raw_ends.begin() + 1;
      const auto begin_wire = std::min(head.offset, layout.delta_address(layout.delta_first, d0));
      const auto end_wire = std::max(base_end, layout.delta_address(layout.delta_stop - 1, d1));
      const auto combined = end_wire - begin_wire;
      // Compare both components, including the exact uncompressed MN Base alternative.
      if (combined <= std::min(overlap, read.bytes) + ordered->bytes &&
          combined <= dpu_delta::MaxScanReply) {
        layout.combined_offset = begin_wire;
        layout.combined_bytes = combined;
        const auto independent =
            read.bytes - (layout.delta_before(li) - layout.delta_before(fi)) + ordered->bytes;
        require(combined >= independent, "packed envelope vs independent payloads");
        layout.extra_bytes = combined - independent;
      }
    }
  }
  if (!read.packed.combined_bytes &&
      (read.bytes >= overlap || (mixed && overlap - read.bytes < min_mixed_saving)))
    return std::nullopt;
  if (mixed) {
    const auto fragment = [&](uint32_t offset, uint32_t length) {
      auto part = base;
      part.addr = part.addr + offset;
      part.dst = static_cast<uint8_t *>(part.dst) + offset;
      part.bytes = length;
      return part;
    };
    read.original = fragment(lo - begin, overlap);
    read.mn_remainder = lo > begin ? fragment(0, lo - begin) : fragment(hi - begin, end - hi);
  }
  return read;
}

std::optional<NativeIo::BaseViewRead>
NativeIo::select_base_view(r_addr extent, uint64_t control, BasePayloadGeometry geometry,
                           const std::vector<ReadRequest> &requests,
                           base_rank_record::Directory &directory, uint32_t min_mixed_saving,
                           const DpuOrderedDeltaRead *ordered) {
  const auto *published = extent.mem_id < dpu_mn_count ? dpu_learned_base[extent.mem_id] : nullptr;
  if (published)
    ++stats.scan_replica.base_catalog_queries;
  const auto *view = published ? published->load(std::memory_order_acquire) : nullptr;
  if (!view)
    return std::nullopt;
  const auto base = std::find_if(requests.begin(), requests.end(),
                                 [](const auto &r) { return r.is_base_payload(); });
  if (base == requests.end()) {
    return std::nullopt;
  }
  if (std::any_of(requests.begin(), requests.end(),
                  [](const auto &r) { return r.fence_after_previous_reads; })) {
    ++stats.dpu_base_ineligible;
    return std::nullopt;
  }
  ++stats.dpu_base_candidates;
  const auto generation = art_ra::Control::Legacy::generation(control);
  const auto *renewal = dpu_renewed_base[extent.mem_id];
  const auto *renewed_view = renewal ? renewal->load(std::memory_order_acquire) : nullptr;
  const auto *replacement = renewed_view ? renewed_view->find(extent.p_addr) : nullptr;
  const bool renewed = replacement && replacement->generation == generation;
  const auto *it = renewed ? replacement : view->find(extent.p_addr);
  if (!it) {
    ++stats.dpu_base_no_copy;
    return std::nullopt;
  }
  if (it->generation != generation) {
    ++stats.dpu_base_stale_copy;
    return std::nullopt;
  }
  if (renewed) {
    view = renewed_view;
    ++stats.dpu_base_renew_matches;
  }
  const auto raw_address = extent.p_addr + it->meta_bytes;
  require(base->addr.mem_id == extent.mem_id && base->addr.p_addr >= raw_address &&
              base->addr.p_addr - raw_address <= it->base_bytes &&
              base->bytes <= it->base_bytes - (base->addr.p_addr - raw_address),
          "DPU Base selected range");
  if (view->lz4) {
    const bool extra = uint64_t(it->first_frame) + it->frame_count > DpaScanCorpusMaxFrames;
    stats.dpu_base_extra_matches += extra;
    uint32_t uncovered = 0;
    const bool single_base = min_mixed_saving && !view->raw_begins.empty() &&
                             std::none_of(std::next(base), requests.end(),
                                          [](const auto &r) { return r.is_base_payload(); });
    auto read =
        lz4_base_read(*view, *it, *base, &uncovered, single_base ? min_mixed_saving : 0, ordered);
    if (!read) {
      ++stats.dpu_base_no_saving;
      if (uncovered && !view->raw_begins.empty()) {
        ++stats.dpu_base_span_outside;
        stats.dpu_base_span_near += uncovered < base->bytes && uncovered <= 1024;
      }
      return std::nullopt;
    }
    stats.dpu_base_extra_selected += extra;
    stats.dpu_base_renew_selected += renewed;
    return read;
  }
  const auto i = it - view->extents.data();
  const auto context = std::string_view(view->contexts)
                           .substr(view->context_offsets[i],
                                   view->context_offsets[i + 1] - view->context_offsets[i]);
  const auto &frame = view->frames[it->first_frame];
  const auto rank_directory =
      base_rank_record::parse(context, frame.bytes - sizeof(DpaBaseFrameHeader));
  require(rank_directory && geometry.first_rank < geometry.last_rank &&
              geometry.last_rank <= rank_directory->header.records,
          "DPU Base rank range");
  const auto first = rank_directory->position(geometry.first_rank);
  const auto last = rank_directory->position(geometry.last_rank);
  require(first < last && last <= rank_directory->bytes, "DPU Base rank offset");
  const uint32_t offset = frame.offset + sizeof(DpaBaseFrameHeader) + first, bytes = last - first;
  if (bytes >= base->bytes) {
    ++stats.dpu_base_no_saving;
    return std::nullopt;
  }
  directory = *rank_directory;
  return BaseViewRead{*base, offset, bytes, view->epoch};
}

task<bool> NativeIo::read_delta_batch(r_addr extent, uint64_t control, BasePayloadGeometry geometry,
                                      std::vector<ReadRequest> requests) {
  if (std::none_of(requests.begin(), requests.end(),
                   [](const auto &r) { return r.purpose == Purpose::Delta; })) {
    co_await read_extent_payload(extent, control, geometry, std::move(requests));
    co_return true;
  }
  capture_base_view(extent, control, geometry, requests);
  require(dpu_delta_enabled && extent.mem_id < dpu_mn_count && !cn_read_proxy::enabled.load(),
          "DPU Delta backend/proxy mode");
  for (const auto &request : requests)
    check(request.addr, request.bytes);
  auto token = perf.Start(dmindex::perf::Metric::ReadBatch);
  base_rank_record::Directory directory;
  bool received = false;
  std::optional<BaseViewRead> base;
  std::optional<DpuNativeClient::PendingBaseRead> pending_base;
  auto &client = *dpu_delta_clients_[extent.mem_id];
  const auto prepare_base = [&](const std::vector<ReadRequest> &incoming,
                                bool defer) -> DpuNativeClient::PendingBaseRead * {
    base = select_base_view(extent, control, geometry, incoming, directory);
    if (!base)
      return nullptr;
    if (!defer)
      client.post_base_frames(base->offset, base->bytes);
    return &pending_base.emplace(DpuNativeClient::PendingBaseRead{
        directory,
        geometry,
        base->original,
        {base->offset, base->bytes, uint32_t(base->epoch), uint32_t(base->epoch >> 32)},
        !defer,
        base->raw_skip,
        base->raw_size});
  };
  std::exception_ptr failure;
  try {
    received = co_await client.read(extent, control, geometry.meta_bytes + geometry.base_bytes,
                                    std::move(requests), prepare_base);
  } catch (...) {
    failure = std::current_exception();
  }
  if (pending_base && pending_base->pending) {
    try {
      co_await client.complete_base_view(
          directory, geometry.first_rank, geometry.last_rank, base->bytes, base->original,
          base->raw_skip, base->raw_size, true, base->packed.view ? &base->packed : nullptr);
    } catch (...) {
      if (!failure)
        failure = std::current_exception();
    }
  }
  if (failure) {
    token.Failed();
    perf.Stop(token);
    std::rethrow_exception(failure);
  }
  perf.Stop(token);
  co_return received;
}

task<> NativeIo::pause() {
  require(!cancel_ || !cancel_->load(), "campaign aborted");
  auto f = ctx_->client()->yield();
  co_await ObservedFuture<decltype(f)>{f, fine_active ? &stats.waits[4] : nullptr,
                                       (fine_active || detailed_perf) ? this : nullptr,
                                       DetailedIoReason::Other};
}
void NativeIo::check(r_addr a, uint32_t n) const {
  require(!cancel_ || !cancel_->load(), "campaign aborted");
  const auto &regions = ctx_->remote_segments();
  require(a.mem_id < regions.size(), "RDMA MN bounds");
  const auto &r = regions[a.mem_id];
  require(a.p_addr >= r.base && a.p_addr - r.base <= r.len && n <= r.len - (a.p_addr - r.base),
          "RDMA address bounds");
}
task<> NativeIo::read_unshared(r_addr a, void *dst, uint32_t n, Purpose p) {
  if (!n)
    co_return;
  auto prep =
      detailed_perf ? perf.Start(dmindex::perf::Metric::DIoPrepare) : dmindex::perf::Perf::Token{};
  try {
    check(a, n);
    auto *pool = ctx_->buffer_alloc();
    pool->ReSet(0);
    auto *b = pool->alloc<char>(n, true);
    require(b, "read scratch exhausted");
    perf.Stop(prep);
    auto token = perf.Start(detailed_read_metric(*this, p, false));
    int ok = 0;
    try {
      auto f = observed_submit([&] { return ctx_->raw_ctx()->read(a, b, n); });
      ok = co_await observe_future(f, *this, p);
    } catch (...) {
      token.Failed();
      perf.Stop(token);
      throw;
    }
    perf.Stop(token);
    require(ok, "RDMA READ failed");
    auto copy =
        detailed_perf ? perf.Start(dmindex::perf::Metric::DIoCopy) : dmindex::perf::Perf::Token{};
    std::memcpy(dst, b, n);
    perf.Stop(copy);
    auto &s = stats.by[size_t(p)];
    ++s.reads;
    s.read_bytes += n;
    ++s.completions;
    ++s.stages;
    require(a.mem_id < stats.by_mn.size(), "read MN id");
    auto &mn = stats.by_mn[a.mem_id];
    ++mn.reads;
    mn.read_bytes += n;
    ++mn.completions;
    ++mn.stages;
    if (detailed_perf) {
      auto &d = stats.detailed_io[size_t(resolve_detailed_reason(*this, p))];
      ++d.reads;
      d.bytes += n;
      ++d.batches;
    }
  } catch (...) {
    if (prep) {
      prep.Failed();
      perf.Stop(prep);
    }
    throw;
  }
}

struct ProxyObservedWait {
  cn_read_proxy::Registry::Awaiter future;
  Io *io;
  bool sampled;
  bool suspended = false;
  uint64_t begin = 0;
  bool await_ready() {
    if (sampled)
      ++io->stats.proxy_wait.awaits;
    return future.await_ready();
  }
  bool await_suspend(std::coroutine_handle<> h) {
    if (sampled || io->fine_active)
      begin = perf_wall_ns();
    suspended = future.await_suspend(h);
    if (suspended) {
      if (sampled)
        ++io->stats.proxy_wait.suspends;
      if (io->fine_active)
        io->fine_wall_accum += begin - io->fine_wall_mark;
    }
    return suspended;
  }
  void await_resume() {
    if (suspended) {
      if (sampled)
        io->stats.proxy_wait.wait_ns += perf_wall_ns() - begin;
      if (io->fine_active)
        io->fine_wall_mark = perf_wall_ns();
    }
    future.await_resume();
  }
};
static bool proxy_purpose(Purpose p) {
  return p == Purpose::Header || p == Purpose::Directory || p == Purpose::Base ||
         p == Purpose::Delta || p == Purpose::CoalescedPayload;
}
task<> NativeIo::read(r_addr a, void *dst, uint32_t n, Purpose p) {
  if (!cn_read_proxy::enabled.load(std::memory_order_acquire) || !n || !proxy_purpose(p) ||
      !proxy_extent_known || !proxy_round) {
    co_await read_unshared(a, dst, n, p);
    co_return;
  }
  check(a, n);
  auto t = cn_read_proxy::registry.acquire(a.mem_id, a.p_addr, n, size_t(p), p == Purpose::Base,
                                           proxy_extent.p_addr, proxy_round);
  if (!t.entry) {
    co_await read_unshared(a, dst, n, p);
    co_return;
  }
  if (t.leader) {
    try {
      co_await read_unshared(a, t.entry->bytes.data(), n, p);
      cn_read_proxy::registry.complete(t);
    } catch (...) {
      cn_read_proxy::registry.complete(t, std::current_exception());
      throw;
    }
  }
  if (!cn_read_proxy::Registry::ready(t)) {
    if (!proxy_queue_) {
      auto [conn, back, rkey] = ctx_->raw_ctx()->get_conn(a.mem_id);
      proxy_queue_ = proxy_ready::for_worker(conn->get_worker());
    }
    co_await ProxyObservedWait{cn_read_proxy::Registry::wait(t, proxy_queue_), this,
                               (proxy_wait_sequence_++ % 1024) == 0};
  }
  cn_read_proxy::Registry::copy(t, dst, n);
}
task<> NativeIo::read_batch(std::vector<ReadRequest> req) {
  if (!cn_read_proxy::enabled.load(std::memory_order_acquire) ||
      std::any_of(req.begin(), req.end(), [](auto &r) { return r.fence_after_previous_reads; })) {
    co_await read_batch_unshared(std::move(req));
    co_return;
  }
  std::vector<cn_read_proxy::Ticket> tickets;
  std::vector<ReadRequest> physical;
  tickets.reserve(req.size());
  physical.reserve(req.size());
  try {
    for (auto &r : req) {
      check(r.addr, r.bytes);
      cn_read_proxy::Ticket t;
      if (proxy_extent_known && proxy_round && proxy_purpose(r.purpose))
        t = cn_read_proxy::registry.acquire(r.addr.mem_id, r.addr.p_addr, r.bytes,
                                            size_t(r.purpose), r.purpose == Purpose::Base,
                                            proxy_extent.p_addr, proxy_round);
      if (!t.entry)
        physical.push_back(r);
      else if (t.leader) {
        auto q = r;
        q.dst = t.entry->bytes.data();
        physical.push_back(q);
      }
      tickets.push_back(std::move(t));
    }
    // Complete all locally owned reads before awaiting foreign owners: no wait cycle.
    if (!physical.empty())
      co_await read_batch_unshared(std::move(physical));
    for (auto &t : tickets)
      if (t.entry && t.leader)
        cn_read_proxy::registry.complete(t);
  } catch (...) {
    for (auto &t : tickets)
      if (t.entry && t.leader && !cn_read_proxy::Registry::ready(t))
        cn_read_proxy::registry.complete(t, std::current_exception());
    throw;
  }
  for (size_t i = 0; i < tickets.size(); ++i)
    if (tickets[i].entry) {
      if (!cn_read_proxy::Registry::ready(tickets[i])) {
        if (!proxy_queue_) {
          auto [conn, back, rkey] = ctx_->raw_ctx()->get_conn(req[i].addr.mem_id);
          proxy_queue_ = proxy_ready::for_worker(conn->get_worker());
        }
        co_await ProxyObservedWait{cn_read_proxy::Registry::wait(tickets[i], proxy_queue_), this,
                                   (proxy_wait_sequence_++ % 1024) == 0};
      }
      cn_read_proxy::Registry::copy(tickets[i], req[i].dst, req[i].bytes);
    }
}
task<> NativeIo::write(r_addr a, const void *src, uint32_t n, Purpose p) {
  require(!cn_read_proxy::enabled.load(), "proxy epoch forbids mutation");
  if (!n)
    co_return;
  check(a, n);
  auto *pool = ctx_->buffer_alloc();
  pool->ReSet(0);
  auto *b = pool->alloc<char>(n, true);
  require(b, "write scratch exhausted");
  std::memcpy(b, src, n);
  auto perf_token = perf.Start(dmindex::perf::Metric::Write);
  auto f = observed_submit([&] { return ctx_->raw_ctx()->write(a, b, n); });
  int ok = co_await observe_future(f, *this, p);
  perf.Stop(perf_token);
  require(ok, "RDMA WRITE failed");
  auto &s = stats.by[size_t(p)];
  ++s.writes;
  s.write_bytes += n;
  ++s.completions;
  ++s.stages;
}
// Own disjoint registered buffers until the same-QP chain tail completes.
// Different MNs/chunks each have their own completion; never reuse early.
task<> NativeIo::write_batch(std::vector<WriteRequest> requests) {
  if (requests.size() == 1) {
    auto &r = requests.front();
    co_await write(r.addr, r.src, r.bytes, r.purpose);
    co_return;
  }
  require(!cn_read_proxy::enabled.load(), "proxy epoch forbids mutation");
  for (size_t start = 0; start < requests.size();) {
    size_t end = start + 1;
    while (end < requests.size() && end - start < 8 &&
           requests[end].addr.mem_id == requests[start].addr.mem_id)
      ++end;
    auto *pool = ctx_->buffer_alloc();
    pool->ReSet(0);
    std::vector<ibv_send_wr> wr(end - start);
    std::vector<ibv_sge> sge(end - start);
    auto [conn, back, rkey] = ctx_->raw_ctx()->get_conn(requests[start].addr.mem_id);
    (void)back;
    for (size_t i = start; i < end; ++i) {
      auto &r = requests[i];
      check(r.addr, r.bytes);
      require(r.bytes && r.src, "invalid batch WRITE");
      auto *b = pool->alloc<char>(r.bytes, true);
      require(b, "batch WRITE scratch exhausted");
      std::memcpy(b, r.src, r.bytes);
      auto j = i - start;
      sge[j].addr = reinterpret_cast<uint64_t>(b);
      sge[j].length = r.bytes;
      sge[j].lkey = ctx_->lkey();
      wr[j].opcode = IBV_WR_RDMA_WRITE;
      wr[j].sg_list = &sge[j];
      wr[j].num_sge = 1;
      wr[j].wr.rdma.remote_addr = r.addr.p_addr;
      wr[j].wr.rdma.rkey = rkey;
      wr[j].next = i + 1 < end ? &wr[j + 1] : nullptr;
    }
    auto token = perf.Start(dmindex::perf::Metric::Write);
    int ok = 0;
    try {
      auto f = observed_submit([&] { return conn->do_send(wr.data(), &wr.back()); });
      ok = co_await observe_future(f, *this, requests[end - 1].purpose);
    } catch (...) {
      token.Failed();
      perf.Stop(token);
      throw;
    }
    perf.Stop(token);
    require(ok, "RDMA batch WRITE failed");
    ++stats.batches;
    for (size_t i = start; i < end; ++i) {
      auto &r = requests[i];
      auto &v = stats.by[size_t(r.purpose)];
      ++v.writes;
      v.write_bytes += r.bytes;
    }
    auto &last = stats.by[size_t(requests[end - 1].purpose)];
    ++last.completions;
    ++last.stages;
    start = end;
  }
}
// Same-QP atomic chain, disjoint registered return words, one tail completion.
// Results remain live until the entire chain completes; retry policy is caller-owned.
task<> NativeIo::cas_batch(std::vector<CasRequest> requests) {
  require(!cn_read_proxy::enabled.load(), "proxy epoch forbids mutation");
  for (size_t first = 0; first < requests.size();) {
    size_t end = first + 1;
    while (end < requests.size() && end - first < 8 &&
           requests[end].addr.mem_id == requests[first].addr.mem_id)
      ++end;
    auto *pool = ctx_->buffer_alloc();
    pool->ReSet(0);
    std::vector<uint64_t *> values;
    values.reserve(end - first);
    std::vector<ibv_send_wr> wr(end - first);
    std::vector<ibv_sge> sge(end - first);
    auto [conn, back, rkey] = ctx_->raw_ctx()->get_conn(requests[first].addr.mem_id);
    (void)back;
    for (size_t i = first; i < end; ++i) {
      auto &r = requests[i];
      check(r.addr, 8);
      require(r.addr.p_addr % 8 == 0 && r.observed, "batch CAS alignment/result");
      auto *b = pool->alloc<uint64_t>(1, true);
      require(b, "batch CAS scratch exhausted");
      values.push_back(b);
      auto j = i - first;
      sge[j].addr = reinterpret_cast<uint64_t>(b);
      sge[j].length = 8;
      sge[j].lkey = ctx_->lkey();
      wr[j].opcode = IBV_WR_ATOMIC_CMP_AND_SWP;
      wr[j].sg_list = &sge[j];
      wr[j].num_sge = 1;
      wr[j].wr.atomic.remote_addr = r.addr.p_addr;
      wr[j].wr.atomic.rkey = rkey;
      wr[j].wr.atomic.compare_add = r.expected;
      wr[j].wr.atomic.swap = r.desired;
      wr[j].next = i + 1 < end ? &wr[j + 1] : nullptr;
    }
    auto token = perf.Start(dmindex::perf::Metric::Atomic);
    int ok = 0;
    try {
      auto f = observed_submit([&] { return conn->do_send(wr.data(), &wr.back()); });
      ok = co_await observe_future(f, *this, requests[end - 1].purpose, &stats.cas_batch_suspends);
      require(f.cor && !(f.cor->coro_state & coro_state_error), "batch CAS completion state");
    } catch (...) {
      token.Failed();
      perf.Stop(token);
      throw;
    }
    perf.Stop(token);
    require(ok, "RDMA batch CAS failed");
    for (size_t i = first; i < end; ++i) {
      *requests[i].observed = *values[i - first];
      ++stats.by[size_t(requests[i].purpose)].atomics;
    }
    auto &last = stats.by[size_t(requests[end - 1].purpose)];
    ++last.completions;
    ++last.stages;
    ++stats.cas_batches;
    first = end;
  }
}
task<uint64_t> NativeIo::cas(r_addr a, uint64_t expected, uint64_t desired, Purpose p) {
  require(!cn_read_proxy::enabled.load(), "proxy epoch forbids mutation");
  check(a, 8);
  require(a.p_addr % 8 == 0, "unaligned CAS");
  auto perf_token = perf.Start(dmindex::perf::Metric::Atomic);
  auto f = observed_submit([&] { return ctx_->raw_ctx()->cas(a, expected, desired); });
  (void)co_await observe_future(f, *this, p);
  perf.Stop(perf_token);
  // The current low-level await_resume frees the coroutine slot, but explicitly
  // guarantees its status remains valid on this worker until the next
  // operation. Inspect immediately: CAS mismatch/old=0 must not be confused
  // with CQ error.
  require(f.cor && !(f.cor->coro_state & coro_state_error), "RDMA CAS completion failed");
  auto &s = stats.by[size_t(p)];
  ++s.atomics;
  ++s.completions;
  ++s.stages;
  co_return expected;
}
task<uint64_t> NativeIo::reserve(r_addr a, uint32_t n) {
  require(!cn_read_proxy::enabled.load(), "proxy epoch forbids mutation");
  check(a, 8);
  require(a.p_addr % 8 == 0 && n && n % 8 == 0, "MFAA alignment/increment");
  uint64_t old = 0;
  auto perf_token = perf.Start(dmindex::perf::Metric::Atomic);
  auto f = observed_submit(
      [&] { return ctx_->raw_ctx()->dev_faa_mask(a, old, n, Control::kFaaBoundaryMask); });
  (void)co_await observe_future(f, *this, Purpose::Delta);
  perf.Stop(perf_token);
  require(f.cor && !(f.cor->coro_state & coro_state_error), "MFAA completion failed");
  require(Control::tail(old) <= UINT32_MAX - n, "MFAA tail overflow; stop index");
  auto &s = stats.by[size_t(Purpose::Delta)];
  ++s.atomics;
  ++s.completions;
  ++s.stages;
  co_return old;
}
task<uint64_t> NativeIo::reserve_ds(r_addr a, uint32_t n) {
  require(!cn_read_proxy::enabled.load(), "DS mutation in proxy epoch");
  check(a, 8);
  require(a.p_addr % 8 == 0, "DS FAA alignment");
  using DC = tree_extent::ds12::Control;
  namespace dual = art_ra::bi_delta;
  const bool bidirectional = dual::tagged(n);
  if (bidirectional)
    require(dual::enabled() && dual::valid_size(dual::slot_bytes(n)), "Bi-Delta FAA request");
  const auto increment = bidirectional ? dual::increment(n) : DC::increment(n);
  const auto mask = bidirectional ? dual::BoundaryMask : DC::kFaaBoundaryMask;
  uint64_t old = 0;
  auto t = perf.Start(dmindex::perf::Metric::Atomic);
  auto f = observed_submit([&] { return ctx_->raw_ctx()->dev_faa_mask(a, old, increment, mask); });
  (void)co_await observe_future(f, *this, Purpose::Delta);
  perf.Stop(t);
  require(f.cor && !(f.cor->coro_state & coro_state_error), "DS MFAA completion failed");
  if (bidirectional) {
    if (Control::state(old) != ExtentState::Redirect)
      require(dual::reservation_fields_safe(old, dual::slot_bytes(n)),
              "Bi-Delta FAA field exhaustion");
  } else {
    (void)DC::after(old, n);
  }
  auto &s = stats.by[size_t(Purpose::Delta)];
  ++s.atomics;
  ++s.completions;
  ++s.stages;
  co_return old;
}
namespace {
struct CheckedMaskedFaa {
  rdma_faa_mask_future &future;

  bool await_ready() noexcept { return future.await_ready(); }
  void await_suspend(std::coroutine_handle<> caller) { future.await_suspend(caller); }
  bool await_resume() {
    // Snapshot transport status before await_resume returns the CQ slot to its pool.
    const bool ok = future.cor && !(future.cor->coro_state & coro_state_error);
    (void)future.await_resume(); // Copies the remote word and retires the future.
    return ok;
  }
};
} // namespace

task<uint64_t> NativeIo::reserve_ds_witness(r_addr address, uint32_t request, r_addr row,
                                            void *witness, uint32_t bytes,
                                            BiDeltaReservationTiming *timing) {
  require(!cn_read_proxy::enabled.load() && address.mem_id == row.mem_id &&
              address.p_addr % 8 == 0 && bytes,
          "Bi-Delta paired FAA and witness geometry");
  check(address, 8);
  check(row, bytes);
  auto *pool = ctx_->buffer_alloc();
  pool->ReSet(0);
  auto *buffer = pool->alloc<char>(bytes, true);
  require(buffer, "Bi-Delta witness scratch exhausted");
  namespace dual = art_ra::bi_delta;
  require(dual::enabled() && dual::tagged(request) && dual::valid_size(dual::slot_bytes(request)),
          "Bi-Delta paired FAA request");
  uint64_t old = 0;
  auto token = perf.Start(dmindex::perf::Metric::Atomic);
  static const bool read_before_faa =
      std::getenv("DMINDEX_ART_RA_BIDELTA_READ_BEFORE_FAA_POST") != nullptr;
  auto submit_faa = [&] {
    if (timing)
      timing->faa_post = dmindex::rdma_observation::now_ns();
    auto future = observed_submit([&] {
      return ctx_->raw_ctx()->dev_faa_mask(address, old, dual::increment(request),
                                           dual::BoundaryMask);
    });
    if (timing)
      future.conn->sample_send_completion(future, timing->faa_complete);
    return future;
  };
  auto submit_read = [&] {
    if (timing)
      timing->read_post = dmindex::rdma_observation::now_ns();
    auto future = observed_submit([&] { return ctx_->raw_ctx()->read(row, buffer, bytes); });
    if (timing)
      future.conn->sample_send_completion(future, timing->read_complete);
    return future;
  };
  auto [grant, probe] = [&] {
    if (read_before_faa) {
      auto read = submit_read();
      auto faa = submit_faa();
      return std::pair{std::move(faa), std::move(read)};
    }
    auto faa = submit_faa();
    auto read = submit_read();
    return std::pair{std::move(faa), std::move(read)};
  }();
  static const bool read_first = [] {
    const auto *flag = std::getenv("DMINDEX_ART_RA_BIDELTA_READ_FIRST_WAIT");
    return flag && std::string_view(flag) == "1";
  }();
  CheckedMaskedFaa completion{grant};
  auto &counts = stats.bi_append;
  bool faa_ok, read_ok;
  if (read_first && !read_before_faa) {
    // A CQ poll may dispatch the FAA completion before it reaches the READ
    // completion from the same poll. Keep the FAA state alive and await both.
    read_ok = co_await observe_future(probe, *this, Purpose::Base, &counts.read_suspends);
    faa_ok = co_await observe_future(completion, *this, Purpose::Delta, &counts.faa_suspends);
  } else {
    faa_ok = co_await observe_future(completion, *this, Purpose::Delta, &counts.faa_suspends);
    read_ok = co_await observe_future(probe, *this, Purpose::Base, &counts.read_suspends);
  }
  perf.Stop(token);
  require(faa_ok && read_ok, "Bi-Delta paired reservation failed");
  if (timing)
    require(timing->faa_complete >= timing->faa_post && timing->read_complete >= timing->read_post,
            "Bi-Delta paired CQ timestamps");
  if (Control::state(old) != ExtentState::Redirect)
    require(dual::reservation_fields_safe(old, dual::slot_bytes(request)),
            "Bi-Delta paired FAA field exhaustion");
  std::memcpy(witness, buffer, bytes);
  auto &atomic = stats.by[size_t(Purpose::Delta)];
  ++atomic.atomics;
  ++atomic.completions;
  ++atomic.stages;
  auto &read = stats.by[size_t(Purpose::Base)];
  ++read.reads;
  read.read_bytes += bytes;
  ++read.completions;
  auto &mn = stats.by_mn[row.mem_id];
  ++mn.reads;
  mn.read_bytes += bytes;
  ++mn.completions;
  ++mn.stages;
  co_return old;
}

task<uint64_t> NativeIo::cas_field(r_addr a, uint64_t expected, uint64_t desired, uint64_t mask,
                                   Purpose p) {
  require(!cn_read_proxy::enabled.load(), "DS publication in proxy epoch");
  check(a, 8);
  require(a.p_addr % 8 == 0 && mask, "DS publication alignment/mask");
  auto t = perf.Start(dmindex::perf::Metric::Atomic);
  auto f =
      observed_submit([&] { return ctx_->raw_ctx()->dev_cas_mask(a, expected, desired, mask); });
  (void)co_await observe_future(f, *this, p);
  perf.Stop(t);
  require(f.cor && !(f.cor->coro_state & coro_state_error), "DS MCAS completion failed");
  auto &s = stats.by[size_t(p)];
  ++s.atomics;
  ++s.completions;
  ++s.stages;
  co_return expected;
}
task<uint64_t> NativeIo::write_publish(r_addr a, const void *src, uint32_t n, r_addr publish,
                                       uint64_t expected, uint64_t desired, uint64_t mask,
                                       Purpose p) {
  require(!cn_read_proxy::enabled.load(), "DS mutation in proxy epoch");
  require(n && a.mem_id == publish.mem_id && publish.p_addr % 8 == 0 && mask,
          "DS same-QP publication");
  check(a, n);
  check(publish, 8);
  auto *pool = ctx_->buffer_alloc();
  pool->ReSet(0);
  auto *buffer = pool->alloc<char>(n, true);
  require(buffer, "DS write scratch exhausted");
  std::memcpy(buffer, src, n);
  char *descriptor = nullptr;
  uint32_t descriptor_bytes = 0;
  auto descriptor_addr = publish;
  if (plain_ds_publish_during_load) {
    // FAA grants a disjoint slot. Load joins before directory readers start.
    const unsigned shift = std::countr_zero(mask);
    const uint64_t lane_mask = mask >> shift;
    require(expected == 0 && (lane_mask == UINT16_MAX || lane_mask == UINT32_MAX) &&
                !(desired & ~mask),
            "Load-only DS WRITE needs one fresh slot");
    descriptor_bytes = lane_mask == UINT16_MAX ? sizeof(uint16_t) : sizeof(uint32_t);
    require(shift % (8 * descriptor_bytes) == 0, "Load-only DS WRITE slot alignment");
    descriptor = pool->alloc<char>(descriptor_bytes, true);
    require(descriptor, "DS descriptor scratch exhausted");
    descriptor_addr = publish + shift / 8;
    if (descriptor_bytes == sizeof(uint16_t)) {
      const auto value = uint16_t(desired >> shift);
      std::memcpy(descriptor, &value, sizeof(value));
    } else {
      const auto value = uint32_t(desired >> shift);
      std::memcpy(descriptor, &value, sizeof(value));
    }
  }
  auto write_token = perf.Start(dmindex::perf::Metric::Write);
  observed_submit([&] { ctx_->raw_ctx()->pure_write(a, buffer, n); });
  perf.Stop(write_token);
  if (descriptor) {
    auto token = perf.Start(dmindex::perf::Metric::Write);
    auto f = observed_submit(
        [&] { return ctx_->raw_ctx()->write(descriptor_addr, descriptor, descriptor_bytes); });
    const int ok = co_await observe_future(f, *this, p);
    perf.Stop(token);
    require(ok && f.cor && !(f.cor->coro_state & coro_state_error), "DS WRITE publication failed");
    auto &s = stats.by[size_t(p)];
    s.writes += 2;
    s.write_bytes += n + descriptor_bytes;
    ++s.completions;
    ++s.stages;
    co_return expected;
  }
  // dev_cas_mask uses the worker's own result allocator; it does not reset
  // the caller's payload buffer. Both operations use the same foreground QP.
  auto token = perf.Start(dmindex::perf::Metric::Atomic);
  auto f = observed_submit(
      [&] { return ctx_->raw_ctx()->dev_cas_mask(publish, expected, desired, mask); });
  (void)co_await observe_future(f, *this, p);
  perf.Stop(token);
  require(f.cor && !(f.cor->coro_state & coro_state_error), "DS WRITE/MCAS completion failed");
  auto &s = stats.by[size_t(p)];
  ++s.writes;
  s.write_bytes += n;
  ++s.atomics;
  ++s.completions;
  ++s.stages;
  co_return expected;
}
task<> NativeIo::read_batch_unshared(std::vector<ReadRequest> requests,
                                     MixedBaseDecode *early_base) {
  static const bool stack_batch = std::getenv("DMINDEX_ART_RA_READ_BATCH_STACK") != nullptr;
  constexpr size_t MaxReads = 8;
  for (size_t start = 0; start < requests.size();) {
    auto prep = detailed_perf ? perf.Start(dmindex::perf::Metric::DIoPrepare)
                              : dmindex::perf::Perf::Token{};
    try {
      size_t end = start;
      // v1 admits <=4 coroutines/worker. Eight WQEs per outstanding batch keeps
      // aggregate source demand below the shared runtime's 64-send-WR QP.
      while (end < requests.size() && end - start < MaxReads &&
             requests[end].addr.mem_id == requests[start].addr.mem_id)
        ++end;
      auto *pool = ctx_->buffer_alloc();
      pool->ReSet(0);
      const auto count = end - start;
      std::array<char *, MaxReads> local_buffers;
      std::array<ibv_send_wr, MaxReads> local_wr;
      std::array<ibv_sge, MaxReads> local_sge;
      std::vector<char *> heap_buffers;
      std::vector<ibv_send_wr> heap_wr;
      std::vector<ibv_sge> heap_sge;
      auto *buffers = local_buffers.data();
      auto *wr = local_wr.data();
      auto *sge = local_sge.data();
      if (stack_batch) {
        std::fill_n(wr, count, ibv_send_wr{});
        std::fill_n(sge, count, ibv_sge{});
        ++stats.stack_read_batches;
      } else {
        heap_buffers.resize(count);
        heap_wr.resize(count);
        heap_sge.resize(count);
        buffers = heap_buffers.data();
        wr = heap_wr.data();
        sge = heap_sge.data();
      }
      auto *last_wr = &wr[count - 1];
      auto [conn, back, rkey] = ctx_->raw_ctx()->get_conn(requests[start].addr.mem_id);
      (void)back;
      for (size_t i = start; i < end; ++i) {
        auto &r = requests[i];
        check(r.addr, r.bytes);
        require(r.bytes, "zero-sized batch READ");
        auto *b = pool->alloc<char>(r.bytes, true);
        require(b, "batch scratch exhausted");
        size_t j = i - start;
        buffers[j] = b;
        sge[j].addr = reinterpret_cast<uint64_t>(b);
        sge[j].length = r.bytes;
        sge[j].lkey = ctx_->lkey();
        wr[j].opcode = IBV_WR_RDMA_READ;
        wr[j].sg_list = &sge[j];
        wr[j].num_sge = 1;
        wr[j].wr.rdma.remote_addr = r.addr.p_addr;
        wr[j].wr.rdma.rkey = rkey;
        wr[j].send_flags = r.fence_after_previous_reads ? IBV_SEND_FENCE : 0;
        wr[j].next = i + 1 < end ? &wr[j + 1] : nullptr;
      }
      perf.Stop(prep);
      auto perf_token = perf.Start(detailed_read_metric(*this, requests[end - 1].purpose, true));
      DeltaReadBatchTiming *timing = nullptr;
      uint32_t delta_bytes = 0, base_bytes = 0;
      if (sample_delta_read_batches_ && dpu_request_phase == 0xd300 &&
          (++delta_read_batch_seq_ & 1023u) == 0) {
        unsigned delta_reads = 0;
        for (size_t i = start; i < end; ++i) {
          const auto &request = requests[i];
          if (request.purpose == Purpose::Delta) {
            ++delta_reads;
            delta_bytes += request.bytes;
          } else if (request.purpose == Purpose::Base) {
            base_bytes += request.bytes;
          }
        }
        if (delta_reads && delta_reads <= 2)
          timing = &stats.delta_read_batches[delta_reads][base_bytes != 0];
      }
      const auto submitted =
          timing ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
      int ok = 0;
      try {
        if (auto *native = native_payload_arrival) {
          for (size_t i = start; i < end; ++i) {
            const auto &request = requests[i];
            if (request.purpose == Purpose::Base)
              native->mn_base_bytes += request.bytes;
            if (request.purpose == Purpose::Delta)
              native->mn_delta_bytes += request.bytes;
          }
          native->mn_wqes += end - start;
          if (!native->mn_submit_ns)
            native->mn_submit_ns = dmindex::rdma_observation::now_ns();
          auto f = observed_submit([&] { return conn->do_send(wr, last_wr, &native->mn_ns); });
          if (native->base_bytes || native->ordered_bytes) {
            auto &client = *dpu_delta_clients_[requests[start].addr.mem_id];
            while (!f.await_ready()) {
              client.progress_payload();
              co_await conn->get_worker()->yield();
            }
          }
          ok = co_await observe_future(f, *this, requests[end - 1].purpose);
        } else if (auto *sample = payload_arrival) {
          require(start == 0 && end == requests.size() && requests.back().purpose == Purpose::Delta,
                  "Sampled direct payload must end with one Delta READ batch");
          const bool mn_base = requests.front().purpose == Purpose::Base;
          require(mn_base != sample->hot_base, "Sampled direct Base source");
          if (mn_base)
            sample->base_bytes = requests.front().bytes;
          for (const auto &request : requests)
            if (request.purpose == Purpose::Delta)
              sample->delta_bytes += request.bytes;
          if (!sample->submit_ns)
            sample->submit_ns = dmindex::rdma_observation::now_ns();
          auto f = conn->do_send(wr, last_wr, &sample->delta_ns, mn_base ? wr : nullptr,
                                 mn_base ? &sample->base_ns : nullptr);
          if (sample->hot_base) {
            auto &client = *dpu_delta_clients_[requests.front().addr.mem_id];
            while (!f.await_ready()) {
              client.progress_payload();
              co_await conn->get_worker()->yield();
            }
          }
          ok = co_await f;
        } else {
          auto f = observed_submit([&] { return conn->do_send(wr, last_wr); });
          std::exception_ptr decode_failure;
          if (early_base && start == 0 && !f.await_ready()) {
            // Both reads are already posted and their destination ranges are disjoint.
            // Even a failed decode must leave the MN completion consumed.
            early_base->pending = false;
            try {
              co_await early_base->work;
              ++stats.dpu_base_mixed_decode_reordered;
              stats.dpu_base_mixed_mn_pending += !f.await_ready();
            } catch (...) {
              decode_failure = std::current_exception();
            }
          }
          ok = co_await observe_future(f, *this, requests[end - 1].purpose);
          if (decode_failure)
            std::rethrow_exception(decode_failure);
        }
      } catch (...) {
        perf_token.Failed();
        perf.Stop(perf_token);
        throw;
      }
      if (timing && ok) {
        timing->submit_to_completion_ns += std::chrono::duration_cast<std::chrono::nanoseconds>(
                                               std::chrono::steady_clock::now() - submitted)
                                               .count();
        ++timing->samples;
        timing->delta_bytes += delta_bytes;
        timing->base_bytes += base_bytes;
        timing->total_wqes += end - start;
      }
      perf.Stop(perf_token);
      require(ok, "RDMA batch failed");
      ++stats.batches;
      auto &mn_batch = stats.by_mn[requests[start].addr.mem_id];
      ++mn_batch.completions;
      ++mn_batch.stages;
      auto copy =
          detailed_perf ? perf.Start(dmindex::perf::Metric::DIoCopy) : dmindex::perf::Perf::Token{};
      for (size_t i = start; i < end; ++i) {
        auto &r = requests[i];
        std::memcpy(r.dst, buffers[i - start], r.bytes);
        auto &s = stats.by[size_t(r.purpose)];
        ++s.reads;
        s.read_bytes += r.bytes;
        require(r.addr.mem_id < stats.by_mn.size(), "batch MN id");
        auto &mn = stats.by_mn[r.addr.mem_id];
        ++mn.reads;
        mn.read_bytes += r.bytes;
        if (detailed_perf)
          stats.detailed_io[size_t(resolve_detailed_reason(*this, requests[end - 1].purpose))]
              .bytes += r.bytes;
      }
      // One actual completion/stage, attributed to the final operation. Per-read
      // purposes retain exact WQE/bytes; summing purposes does not double-count.
      auto &last = stats.by[size_t(requests[end - 1].purpose)];
      ++last.completions;
      ++last.stages;
      perf.Stop(copy);
      if (detailed_perf) {
        auto &d =
            stats.detailed_io[size_t(resolve_detailed_reason(*this, requests[end - 1].purpose))];
        d.reads += end - start;
        ++d.batches;
      }
      start = end;
    } catch (...) {
      if (prep) {
        prep.Failed();
        perf.Stop(prep);
      }
      throw;
    }
  }
}
r_addr SourceArena::allocate(uint64_t bytes, uint64_t alignment, AllocationKind kind) {
  return allocate_in(bytes, alignment, kind, std::nullopt);
}
r_addr SourceArena::allocate_on_mn(unsigned mn, uint64_t bytes, uint64_t alignment,
                                   AllocationKind kind) {
  return allocate_in(bytes, alignment, kind, mn);
}
r_addr SourceArena::allocate_in(uint64_t bytes, uint64_t alignment, AllocationKind kind,
                                std::optional<unsigned> mn) {
  require(bytes, "zero allocation");
  for (size_t attempt = 0; attempt < regions_.size(); ++attempt) {
    size_t i = (cursor_ + attempt) % regions_.size();
    auto &r = regions_[i];
    if (mn && r.begin.mem_id != *mn)
      continue;
    require(r.begin.p_addr <= UINT64_MAX - next_[i], "arena overflow");
    uint64_t p = align_up(r.begin.p_addr + next_[i], alignment), offset = p - r.begin.p_addr;
    if (offset > r.bytes || bytes > r.bytes - offset)
      continue;
    auto result = address(r.begin.mem_id, p);
    (void)add(result, bytes - 1);
    alignment_padding_bytes += offset - next_[i];
    next_[i] = offset + bytes;
    allocated_bytes += bytes;
    ++allocations;
    if (!mn)
      cursor_ = (i + 1) % regions_.size();
    manifest_.push_back({result, bytes, alignment, kind});
    return result;
  }
  std::string detail =
      "per-source remote arena exhausted (no reuse) request_bytes=" + std::to_string(bytes) +
      " alignment=" + std::to_string(alignment) +
      " allocated_bytes=" + std::to_string(allocated_bytes) +
      " padding_bytes=" + std::to_string(alignment_padding_bytes) +
      " allocations=" + std::to_string(allocations);
  for (size_t i = 0; i < regions_.size(); ++i)
    detail += " region" + std::to_string(i) + "_used=" + std::to_string(next_[i]) +
              "_capacity=" + std::to_string(regions_[i].bytes);
  uint64_t extent_count = 0, extent_bytes = 0, upper_count = 0, upper_bytes = 0;
  for (const auto &a : manifest_) {
    if (a.kind == AllocationKind::Extent) {
      ++extent_count;
      extent_bytes += a.bytes;
    } else {
      ++upper_count;
      upper_bytes += a.bytes;
    }
  }
  detail += " extent_allocations=" + std::to_string(extent_count) +
            " extent_bytes=" + std::to_string(extent_bytes) +
            " other_allocations=" + std::to_string(upper_count) +
            " other_bytes=" + std::to_string(upper_bytes);
  throw std::runtime_error(detail);
}
} // namespace index_bench::tree_group
