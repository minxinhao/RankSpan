#pragma once
#include "base_rank_record.h"
#include "storage/tree_group_io.h"
#include "storage/tree_group_wire.h"
#include "dpu_delta_protocol.h"
#include "dpu_shared_endpoint.h"
#include "delta/delta_ds12_control.h"
#include <algorithm>
#include <optional>
#include <coroutine>
#include <dlfcn.h>
#include <cstdlib>
#include <cstring>
#include <string>
#include <chrono>
namespace index_bench::tree_group {
class DpuNativeClient {
public:
  struct PendingBaseRead {
    const base_rank_record::Directory &directory;
    const BasePayloadGeometry &geometry;
    const ReadRequest &request;
    DpaDeltaBaseSlice slice;
    bool pending;
    uint32_t raw_skip = 0, raw_size = 0;
    std::chrono::steady_clock::time_point decode_start{};
    uint64_t decode_ns = 0;
  };

private:
  bltree::BlTreeRdmaCtx *ctx_;
  Io &io_;
  const unsigned mn_;
  std::shared_ptr<DpuSharedEndpoint> endpoint_;
  rdma_worker *source_worker_ = nullptr;
  unsigned slot_ = 0;
  bool registered_ = false;
  ibv_mr *mr_ = nullptr;
  uint8_t *local_ = nullptr;
  uint64_t sequence_ = 0;
  bool ready_ = false;
  uint32_t timing_rng_ = 1;
  using Clock = std::chrono::steady_clock;
  static constexpr unsigned BaseReplyAt = dpu_delta::LocalBytes - dpu_delta::MaxScanReply;
  static_assert(BaseReplyAt >= dpu_delta::ReadAt + 4096);
  using Decode = int (*)(const char *, char *, int, int);
  Decode decode_ = nullptr;
  std::vector<uint8_t> scan_decoded_;
  uint8_t *at(unsigned n) { return local_ + n; }

  static constexpr unsigned MaxPendingReplies = 4;
  struct ReplyCompletion;
  inline static thread_local std::array<ReplyCompletion *, MaxPendingReplies> pending_replies_{};

  struct ReplyCompletion {
    DpuNativeClient &client;
    const uint64_t sequence;
    DpuSharedEndpoint::ReplyObservation *observation;
    const Clock::time_point begin = Clock::now();
    std::coroutine_handle<> continuation{};
    std::exception_ptr failure;
    uint64_t polls = 0;
    bool ready = false;

    ReplyCompletion(DpuNativeClient &c, uint64_t s, DpuSharedEndpoint::ReplyObservation *observed)
        : client(c), sequence(s), observation(observed) {}
    ~ReplyCompletion() {
      for (auto &pending : pending_replies_)
        if (pending == this)
          pending = nullptr;
    }
    bool await_ready() { return client.endpoint_->take_reply(client.slot_, sequence, observation); }
    void await_suspend(std::coroutine_handle<> h) {
      auto slot = std::find(pending_replies_.begin(), pending_replies_.end(), nullptr);
      require(slot != pending_replies_.end(), "DPU reply waiter capacity");
      continuation = h;
      *slot = this;
      ++client.io_.stats.dpu_reply_waiters;
    }
    uint64_t await_resume() {
      if (failure)
        std::rethrow_exception(failure);
      dpu_delta::from_device();
      return polls;
    }
    void poll() {
      try {
        ready = client.endpoint_->take_reply(client.slot_, sequence, observation);
        if (!ready && (++polls & 4095) == 0)
          require(Clock::now() - begin < std::chrono::seconds(30), "DPU reply deadline");
      } catch (...) {
        failure = std::current_exception();
        ready = true;
      }
    }
  };

  task<uint64_t> wait(uint64_t value, DpuSharedEndpoint::ReplyObservation *observed = nullptr,
                      PendingBaseRead *base = nullptr) {
    const auto begin = Clock::now();
    uint64_t spins = 0;
    const bool immediate = endpoint_->immediate();
    std::exception_ptr decode_error;
    for (;;) {
      bool base_ready = false;
      const bool reply_ready =
          immediate
              ? endpoint_->take_reply(slot_, value, observed,
                                      base && base->pending ? &base_ready : nullptr)
              : *reinterpret_cast<const volatile uint64_t *>(at(dpu_delta::ReplyCommit)) == value;
      if (reply_ready)
        break;
      if (base_ready) {
        base->pending = false;
        dpu_delta::from_device();
        base->decode_start = Clock::now();
        try {
          base->decode_ns =
              decode_base_view(base->directory, base->geometry.first_rank, base->geometry.last_rank,
                               base->slice.bytes, base->request, base->decode_start, nullptr,
                               base->raw_skip, base->raw_size);
          ++io_.stats.dpu_base_decode_first;
          io_.stats.dpu_base_decode_first_ns += base->decode_ns;
        } catch (...) {
          // The Base READ completed. Drain the outstanding Delta reply before
          // propagating a decode failure to the caller.
          decode_error = std::current_exception();
        }
        continue;
      }
      if ((++spins & 4095) == 0)
        require(Clock::now() - begin < std::chrono::seconds(30), "DPU reply deadline");
      if (!immediate)
        endpoint_->progress();
      co_await source_worker_->yield();
    }
    dpu_delta::from_device();
    if (decode_error)
      std::rethrow_exception(decode_error);
    co_return spins;
  }
  task<uint64_t> wait_shared_scan_read(bool delta = false) {
    const auto start = std::chrono::steady_clock::now();
    uint64_t spins = 0;
    while (!endpoint_->take_scan_read(slot_, delta)) {
      if ((++spins & 4095) == 0)
        require(std::chrono::steady_clock::now() - start < std::chrono::seconds(30),
                "DPU frame READ deadline");
      co_await source_worker_->yield();
    }
    dpu_delta::from_device();
    co_return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now() - start)
        .count();
  }
  void post_shared_scan_read(uint32_t offset, uint32_t bytes) {
    require(bytes <= dpu_delta::MaxScanReply, "DPU frame destination capacity");
    endpoint_->post_scan_read(slot_, at(dpu_delta::ReplyAt), bytes, offset, mr_->lkey);
  }
  task<uint64_t> read_shared_scan_bytes(uint32_t offset, uint32_t bytes) {
    post_shared_scan_read(offset, bytes);
    co_return co_await wait_shared_scan_read();
  }
  task<> initialize(rdma_conn *) {
    require(registered_ && ready_, "DPU transport must be prepared before Load/query");
    co_return;
  }

public:
  DpuNativeClient(bltree::BlTreeRdmaCtx *c, Io &io, unsigned mn = 0)
      : ctx_(c), io_(io), mn_(mn), timing_rng_(1 + io.dpu_source) {}
  void register_source() {
    if (registered_)
      return;
    auto [host, back, rkey] = ctx_->raw_ctx()->get_conn(mn_);
    (void)back;
    (void)rkey;
    source_worker_ = host->get_worker();
    void *b = nullptr;
    require(posix_memalign(&b, 4096, dpu_delta::LocalBytes) == 0, "DPU source buffer");
    local_ = static_cast<uint8_t *>(b);
    std::memset(local_, 0, dpu_delta::LocalBytes);
    mr_ = ibv_reg_mr(host->get_qp()->pd, local_, dpu_delta::LocalBytes,
                     IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
    require(mr_, "DPU grouped source MR");
    const unsigned group = io_.dpu_source / io_.dpu_group_size;
    slot_ = io_.dpu_source % io_.dpu_group_size;
    const unsigned slots =
        std::min(io_.dpu_group_size, io_.dpu_local_sources - group * io_.dpu_group_size);
    if (io_.dpu_full_scan_enabled) {
      scan_decoded_.resize(dpu_delta::MaxScanReply);
      const auto *format = std::getenv("DMINDEX_ART_RA_DPU_FULL_SCAN");
      if (io_.dpu_hot_scan_mode || (format && std::strcmp(format, "lz4") == 0) ||
          std::getenv("DMINDEX_ART_RA_DPU_LZ4_BASE")) {
        static auto decode = [] {
          void *library = dlopen("liblz4.so.1", RTLD_NOW | RTLD_LOCAL);
          require(library, "DPU full Scan LZ4 runtime");
          auto *symbol = dlsym(library, "LZ4_decompress_safe");
          require(symbol, "DPU full Scan LZ4 entry");
          return reinterpret_cast<Decode>(symbol);
        }();
        decode_ = decode;
      }
    }
    endpoint_ = DpuSharedEndpoint::get(host, group, slots, mn_);
    endpoint_->bind(slot_, local_, mr_);
    registered_ = true;
  }
  void connect_group() {
    require(registered_, "DPU group registration");
    endpoint_->connect(mn_);
    require(!io_.dpu_scan_read || endpoint_->scan_corpus_read_supported(),
            "DPU Scan corpus READ capability");
    require(!io_.dpu_hot_scan_mode || endpoint_->scan_corpus_supported(),
            "DPU Scan corpus capability");
    require(!io_.dpu_base_delta_reply || (io_.dpu_scan_read && endpoint_->immediate() &&
                                          endpoint_->base_delta_reply_supported()),
            "DPU joint Base/Delta reply capability");
    require(io_.dpu_ordered_delta == endpoint_->ordered_delta_read_supported(),
            "DPU ordered Delta capability");
    ready_ = true;
  }
  task<> prepare() {
    require(registered_ && ready_, "DPU grouped setup not complete");
    co_return;
  }
  bool try_payload_credit(bool &recovered) {
    require(ready_ && endpoint_, "DPU credit requires a connected endpoint");
    return endpoint_->try_payload_credit(slot_, recovered);
  }
  void release_payload_credit() noexcept { endpoint_->release_payload_credit(slot_); }
  task<> reset(uint64_t epoch, uint64_t window, unsigned cn, unsigned cn_count) {
    co_await prepare();
    if (!endpoint_->reset_supported())
      co_return;
    dpu_delta::Header h;
    h.sequence = ++sequence_;
    h.flags = dpu_delta::Reset;
    h.extent = epoch;
    h.reserved = window;
    h.control = cn_count;
    h.generation = cn;
    std::memcpy(at(0), &h, sizeof(h));
    std::memcpy(at(dpu_delta::RequestCommitSource), &h.sequence, 8);
    dpu_delta::to_device();
    endpoint_->post(slot_, at(0), sizeof(h), at(dpu_delta::RequestCommitSource), mr_->lkey);
    co_await wait(h.sequence);
    dpu_delta::Response response;
    std::memcpy(&response, at(dpu_delta::ReplyAt), sizeof(response));
    require(response.magic == dpu_delta::ReplyMagic && response.sequence == h.sequence &&
                !(response.error & dpu_delta::StatusMask) && response.bytes == sizeof(response),
            "DPU reset acknowledgement");
    co_return;
  }
  task<std::vector<uint64_t>> scan_control(dpu_delta::Header h) {
    co_await prepare();
    require(endpoint_->immediate(), "DPU prefill immediate transport");
    h.sequence = ++sequence_;
    std::memcpy(at(0), &h, sizeof(h));
    std::memcpy(at(dpu_delta::RequestCommitSource), &h.sequence, 8);
    endpoint_->post(slot_, at(0), sizeof(h), at(dpu_delta::RequestCommitSource), mr_->lkey);
    co_await wait(h.sequence);
    dpu_delta::Response ack;
    std::memcpy(&ack, at(dpu_delta::ReplyAt), sizeof(ack));
    const bool directory = h.flags == DpaHotScanPlanQuery || h.flags == DpaHotScanReadyQuery;
    require(ack.magic == dpu_delta::ReplyMagic && ack.sequence == h.sequence && !ack.error &&
                ack.count <= (directory ? DpaScanCorpusFrames : 0) &&
                ack.bytes == sizeof(ack) + ack.count * sizeof(uint64_t),
            "DPU Scan control acknowledgement");
    std::vector<uint64_t> keys(ack.count);
    if (ack.count)
      std::memcpy(keys.data(), at(dpu_delta::ReplyAt) + sizeof(ack), ack.count * sizeof(uint64_t));
    co_return keys;
  }
  task<> prefill_request(dpu_delta::Header h) { co_await scan_control(h); }
  task<> prefill_batch(std::span<const dpu_delta::PrefillItem> items) {
    co_await prepare();
    require(endpoint_->immediate() && !items.empty() && items.size() <= dpu_delta::MaxPrefillBatch,
            "DPU prefill batch geometry");
    dpu_delta::Header h;
    h.sequence = ++sequence_;
    h.flags = dpu_delta::PrefillBatch;
    h.count = items.size();
    std::memcpy(at(0), &h, sizeof(h));
    std::memcpy(at(sizeof(h)), items.data(), items.size_bytes());
    endpoint_->post(slot_, at(0), sizeof(h) + items.size_bytes(),
                    at(dpu_delta::RequestCommitSource), mr_->lkey);
    co_await wait(h.sequence);
    dpu_delta::Response ack;
    std::memcpy(&ack, at(dpu_delta::ReplyAt), sizeof(ack));
    require(ack.magic == dpu_delta::ReplyMagic && ack.sequence == h.sequence && !ack.error &&
                !ack.count && ack.bytes == sizeof(ack),
            "DPU prefill batch acknowledgement");
  }
  task<> close() {
    if (!ready_)
      co_return;
    dpu_delta::Header h;
    h.sequence = ++sequence_;
    h.flags = dpu_delta::End;
    std::memcpy(at(0), &h, sizeof(h));
    std::memcpy(at(dpu_delta::RequestCommitSource), &h.sequence, 8);
    dpu_delta::to_device();
    endpoint_->post(slot_, at(0), sizeof(h), at(dpu_delta::RequestCommitSource), mr_->lkey);
    co_await wait(h.sequence);
    dpu_delta::Response response;
    std::memcpy(&response, at(dpu_delta::ReplyAt), sizeof(response));
    require(response.magic == dpu_delta::ReplyMagic && response.sequence == h.sequence &&
                !(response.error & dpu_delta::StatusMask) && response.bytes == sizeof(response),
            "DPU shutdown acknowledgement");
    require(ibv_dereg_mr(mr_) == 0, "DPU MR deregistration");
    mr_ = nullptr;
    std::free(local_);
    local_ = nullptr;
    ready_ = false;
    registered_ = false;
    endpoint_.reset();
    co_return;
  }
  ~DpuNativeClient() {
    if (mr_)
      ibv_dereg_mr(mr_);
    std::free(local_);
  }
  uint32_t scan_corpus_capacity(bool delta = false) const {
    return delta ? endpoint_->ordered_delta_capacity() : endpoint_->scan_corpus_capacity();
  }

  task<std::vector<uint8_t>> read_scan_blob(uint32_t begin, uint32_t length, bool delta = false) {
    co_await prepare();
    const uint32_t capacity = scan_corpus_capacity(delta);
    require(io_.dpu_scan_read && begin <= capacity && length <= capacity - begin,
            "DPU READ blob bounds");
    std::vector<uint8_t> wire(length);
    for (uint32_t offset = 0; offset < length;) {
      const uint32_t bytes = std::min(dpu_delta::MaxScanReply, length - offset);
      endpoint_->post_scan_read(slot_, at(dpu_delta::ReplyAt), bytes, begin + offset, mr_->lkey,
                                nullptr, delta);
      co_await wait_shared_scan_read(delta);
      std::memcpy(wire.data() + offset, at(dpu_delta::ReplyAt), bytes);
      offset += bytes;
    }
    co_return wire;
  }

  task<std::vector<DpaScanCorpusFrame>> read_scan_directory(uint32_t count, uint64_t epoch,
                                                            bool base = false,
                                                            uint32_t image_offset = 0) {
    const auto capacity = scan_corpus_capacity();
    const auto base_frame_limit =
        capacity > DpaScanCorpusMaxCapacity ? DpaOnlineBaseMaxFrames : DpaBaseViewMaxFrames;
    const auto frame_limit = base ? base_frame_limit : uint32_t(DpaScanCorpusMaxFrames);
    require(count && count <= frame_limit && image_offset <= capacity &&
                dpa_scan_corpus_directory_bytes(count) <= capacity - image_offset,
            "DPU READ directory count");
    const auto length = dpa_scan_corpus_directory_bytes(count);
    auto wire = co_await read_scan_blob(image_offset, length);
    DpaScanCorpusHeader header;
    std::memcpy(&header, wire.data(), sizeof(header));
    require(header.epoch == epoch && header.count == count && header.bytes >= length &&
                header.bytes <= capacity - image_offset,
            "DPU READ directory publication");
    std::vector<DpaScanCorpusFrame> frames(count);
    std::memcpy(frames.data(), wire.data() + sizeof(header), count * sizeof(DpaScanCorpusFrame));
    uint32_t offset = length;
    for (uint32_t i = 0; i < count; ++i) {
      auto &frame = frames[i];
      require(frame.offset == offset &&
                  frame.bytes > (base ? sizeof(DpaBaseFrameHeader) : sizeof(dpu_delta::Response)) &&
                  ((base && i == 0) || frame.bytes <= dpu_delta::MaxScanReply) &&
                  frame.bytes <= header.bytes - offset,
              "DPU READ frame descriptor");
      offset += frame.bytes;
      frame.offset += image_offset;
    }
    require(offset == header.bytes, "DPU READ corpus closure");
    co_return frames;
  }

  static void poll_replies() {
    for (auto *pending : pending_replies_)
      if (pending && !pending->ready)
        pending->poll();
  }

  static void resume_replies() {
    std::array<std::coroutine_handle<>, MaxPendingReplies> ready{};
    unsigned count = 0;
    for (auto &pending : pending_replies_) {
      if (pending && pending->ready) {
        ready[count++] = pending->continuation;
        pending = nullptr;
      }
    }
    for (unsigned i = 0; i < count; ++i)
      ready[i].resume();
  }

  static void poll_and_resume_replies() {
    static thread_local bool dispatching = false;
    if (dispatching)
      return;
    struct Reset {
      bool &dispatching;
      ~Reset() { dispatching = false; }
    } reset{dispatching};
    dispatching = true;
    poll_replies();
    resume_replies();
  }

  void progress_payload() { endpoint_->progress(); }

  void post_base_frames(uint32_t offset, uint32_t bytes) {
    require(bytes <= dpu_delta::MaxScanReply, "DPU Base destination capacity");
    auto *sample = io_.payload_arrival;
    if (sample) {
      sample->hot_base = true;
      sample->base_bytes = bytes;
      sample->base_submit_ns = dmindex::rdma_observation::now_ns();
      if (!sample->submit_ns)
        sample->submit_ns = sample->base_submit_ns;
    }
    auto *native = io_.native_payload_arrival;
    uint64_t *completion = sample ? &sample->base_ns : nullptr;
    if (native) {
      native->base_bytes = bytes;
      native->base_submit_ns = dmindex::rdma_observation::now_ns();
      completion = &native->base_ns;
    }
    endpoint_->post_scan_read(slot_, at(BaseReplyAt), bytes, offset, mr_->lkey, completion);
  }

  void post_ordered_delta(const DpuOrderedDeltaRead &read) {
    require(read.bytes <= dpu_delta::DeltaCapacity, "DPU ordered Delta destination capacity");
    auto *native = io_.native_payload_arrival;
    if (native) {
      native->ordered_bytes = read.bytes;
      native->ordered_submit_ns = dmindex::rdma_observation::now_ns();
    }
    endpoint_->post_scan_read(slot_, at(dpu_delta::ReadAt), read.bytes, read.offset, mr_->lkey,
                              native ? &native->ordered_ns : nullptr, true);
  }

  task<> complete_ordered_delta(const DpuOrderedDeltaRead &read) {
    io_.stats.dpu_ordered_delta_wait_ns += co_await wait_shared_scan_read(true);
    std::memcpy(read.destination, at(dpu_delta::ReadAt), read.bytes);
    ++io_.stats.dpu_ordered_delta_reads;
    io_.stats.dpu_ordered_delta_bytes += read.bytes;
  }

  task<> discard_base_read() { co_await wait_shared_scan_read(); }

  task<> complete_base_view(const base_rank_record::Directory &dir, unsigned first, unsigned last,
                            uint32_t bytes, const ReadRequest &request, uint32_t raw_skip,
                            uint32_t raw_size, bool restore_record_crcs = true,
                            const DpuPackedPayload *packed = nullptr) {
    io_.stats.dpu_base_wait_ns += co_await wait_shared_scan_read();
    decode_base_view(dir, first, last, bytes, request, Clock::now(), nullptr, raw_skip, raw_size,
                     restore_record_crcs, packed);
  }

private:
  void restore_base_checksums(std::span<uint8_t> frame) {
    while (!frame.empty()) {
      require(frame.size() >= 8, "DPU Base record header");
      uint16_t key = 0, value = 0;
      std::memcpy(&key, frame.data(), sizeof(key));
      std::memcpy(&value, frame.data() + sizeof(key), sizeof(value));
      const size_t record = (8u + key + value + 7u) & ~size_t(7);
      require(record <= frame.size(), "DPU Base record bounds");
      const auto checksum = crc32c(frame.first(record), 4);
      std::memcpy(frame.data() + 4, &checksum, sizeof(checksum));
      frame = frame.subspan(record);
    }
  }

  uint64_t decode_base_view(const base_rank_record::Directory &dir, unsigned first, unsigned last,
                            uint32_t bytes, const ReadRequest &request, Clock::time_point start,
                            const uint8_t *joint_payload, uint32_t raw_skip, uint32_t raw_size,
                            bool restore_record_crcs = true,
                            const DpuPackedPayload *packed = nullptr) {
    const auto *encoded = joint_payload ? joint_payload : at(BaseReplyAt);
    unsigned frames = 1;
    if (raw_size) {
      require(decode_ && raw_size <= scan_decoded_.size() && raw_skip <= raw_size &&
                  request.bytes <= raw_size - raw_skip,
              "DPU Base LZ4 output bounds");
      unsigned input = 0, output = 0;
      frames = 0;
      for (uint32_t ordinal = packed ? packed->base_first : 0;
           packed ? ordinal < packed->base_stop : input < bytes; ++ordinal) {
        uint32_t limit = bytes;
        if (packed) {
          const auto at = packed->view->frames[ordinal].offset;
          require(at >= packed->wire_offset && at - packed->wire_offset <= bytes,
                  "packed Base start");
          input = at - packed->wire_offset;
          const auto n = packed->base_bytes(ordinal);
          require(n <= bytes - input, "packed Base end");
          limit = input + n;
        }
        DpaBaseFrameHeader h;
        require(limit - input >= sizeof(h), "DPU Base LZ4 header bounds");
        std::memcpy(&h, encoded + input, sizeof(h));
        input += sizeof(h);
        uint32_t checksum = 0;
        const bool frame_crc = h.compressed_bytes & DpaBaseFrameChecksum;
        if (frame_crc) {
          h.compressed_bytes &= ~uint32_t(DpaBaseFrameChecksum);
          require(limit - input >= sizeof(checksum), "DPU Base LZ4 checksum bounds");
          std::memcpy(&checksum, encoded + input, sizeof(checksum));
          input += sizeof(checksum);
        }
        require(h.raw_bytes && h.raw_bytes <= raw_size - output && h.compressed_bytes &&
                    h.compressed_bytes <= limit - input &&
                    (!packed || h.compressed_bytes == limit - input),
                "DPU Base LZ4 frame bounds");
        auto frame = std::span<uint8_t>(scan_decoded_).subspan(output, h.raw_bytes);
        const auto decoded =
            decode_(reinterpret_cast<const char *>(encoded + input),
                    reinterpret_cast<char *>(frame.data()), h.compressed_bytes, h.raw_bytes);
        require(decoded == int(h.raw_bytes), "DPU Base LZ4 decode");
        if (frame_crc) {
          require(crc32c(frame, size_t(-1)) == checksum, "DPU Base frame checksum mismatch");
          if (restore_record_crcs)
            restore_base_checksums(frame);
        }
        input += h.compressed_bytes;
        output += h.raw_bytes;
        ++frames;
      }
      require(output == raw_size, "DPU Base LZ4 decoded range closure");
      if (packed && packed->delta) {
        const auto &wanted = *packed->delta;
        uint32_t copied = 0;
        for (unsigned f = packed->delta_first; f < packed->delta_stop; ++f) {
          const auto lo = std::max(wanted.before, packed->delta_before(f));
          const auto hi = std::min(wanted.before + wanted.bytes,
                                   dpa_packed_delta_end(packed->view->raw_ends[f]));
          if (hi == lo)
            continue;
          const auto at = packed->delta_address(f, lo);
          require(hi > lo && lo - wanted.before == copied && at >= packed->wire_offset &&
                      uint64_t(at - packed->wire_offset) + hi - lo <= bytes,
                  "packed Delta copy bounds");
          std::memcpy(wanted.destination + copied, encoded + (at - packed->wire_offset), hi - lo);
          copied += hi - lo;
        }
        require(copied == wanted.bytes, "packed Delta byte closure");
        ++io_.stats.dpu_packed_delta_reads;
        io_.stats.dpu_packed_delta_bytes += copied;
        io_.stats.dpu_packed_edge_bytes += packed->extra_bytes;
      }
      std::memcpy(request.dst, scan_decoded_.data() + raw_skip, request.bytes);
    } else {
      require(base_rank_record::restore(dir, {reinterpret_cast<const char *>(encoded), bytes},
                                        first, last,
                                        {static_cast<char *>(request.dst), request.bytes}),
              "DPU Base rank record decode");
    }
    const auto ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
    io_.stats.dpu_base_decode_ns += ns;
    ++io_.stats.dpu_base_reads;
    io_.stats.dpu_base_original_bytes += request.bytes;
    if (joint_payload) {
      ++io_.stats.dpu_base_joint_replies;
      io_.stats.dpu_base_joint_bytes += bytes;
    } else {
      io_.stats.dpu_base_read_bytes += bytes;
    }
    io_.stats.dpu_base_decoded_bytes += raw_size ? raw_size : request.bytes;
    io_.stats.dpu_base_frames += frames;
    return ns;
  }

public:
  task<std::vector<Record>> full_scan(r_addr root, std::string_view begin, uint32_t count,
                                      uint32_t sources, uint64_t &crossed, uint32_t frame_id,
                                      const DpuHotScanTable *table) {
    if (!count)
      co_return std::vector<Record>{};
    co_await prepare();
    require(endpoint_->immediate() && root.mem_id == 0 && count <= 200 && begin.size() <= 288,
            "DPU full Scan request geometry");
    const bool direct = io_.dpu_scan_read;
    dpu_delta::Header request;
    uint32_t sent = 0, expected_bytes = 0;
    uint64_t spins = 0, elapsed = 0;
    if (direct) {
      require(table && frame_id && frame_id <= table->remote_frames.size() &&
                  count == DpaScanCorpusLength,
              "DPU shared frame lookup");
      const auto frame = table->remote_frames[frame_id - 1];
      expected_bytes = frame.bytes;
      elapsed = co_await read_shared_scan_bytes(frame.offset, frame.bytes);
    } else {
      request.flags = dpu_delta::FullScan;
      request.sequence = ++sequence_;
      request.extent = root.p_addr;
      request.control = count;
      request.generation = sources;
      request.count = begin.size();
      request.bytes = begin.size();
      request.reserved = io_.dpu_request_phase;
      if (frame_id) {
        require(table && count == DpaScanCorpusLength, "DPU Scan corpus request");
        request.flags = DpaScanCorpusQuery;
        request.extent = frame_id;
        request.count = request.bytes = 0;
        request.reserved = table->epoch;
        request.generation = table->round;
      }
      std::memcpy(at(0), &request, sizeof(request));
      if (request.bytes)
        std::memcpy(at(sizeof(request)), begin.data(), request.bytes);
      std::memcpy(at(dpu_delta::RequestCommitSource), &request.sequence, 8);
      sent = sizeof(request) + request.bytes;
      endpoint_->post(slot_, at(0), sent, at(dpu_delta::RequestCommitSource), mr_->lkey);
      const auto wait_begin = std::chrono::steady_clock::now();
      spins = co_await wait(request.sequence);
      elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - wait_begin)
                    .count();
    }

    dpu_delta::Response header;
    const uint8_t *frame = at(dpu_delta::ReplyAt);
    std::memcpy(&header, frame, sizeof(header));
    const auto wire_bytes = header.bytes;
    if (!direct && frame_id && header.magic == dpu_delta::ReplyMagic &&
        header.error == DpaScanCorpusMiss) {
      require(header.sequence == request.sequence && !header.count && wire_bytes == sizeof(header),
              "DPU Scan corpus miss response");
      auto &v = io_.stats.dpu_delta;
      ++v[0];
      ++v[1];
      v[2] += sent;
      v[3] += wire_bytes;
      v[5] += spins;
      v[6] += elapsed;
      ++v[9];
      co_return std::vector<Record>{};
    }
    require(
        header.sequence == (frame_id ? frame_id : request.sequence) &&
            (!frame_id || header.magic == (io_.dpu_scan_raw ? dpu_delta::ReplyMagic
                                                            : dpu_delta::CompressedReplyMagic)) &&
            (!direct || header.bytes == expected_bytes) &&
            !(header.error & dpu_delta::StatusMask) && header.count <= count &&
            header.bytes >= sizeof(header) && header.bytes <= dpu_delta::MaxScanReply,
        "DPU full Scan reply identity");
    if (header.magic == dpu_delta::CompressedReplyMagic) {
      uint32_t original = 0;
      require(decode_ && header.bytes > sizeof(header) + sizeof(original),
              "DPU compressed Scan header");
      std::memcpy(&original, frame + sizeof(header), sizeof(original));
      require(original && original <= dpu_delta::MaxScanReply - sizeof(header),
              "DPU decoded Scan bound");
      const auto begin_decode = std::chrono::steady_clock::now();
      const auto decoded =
          decode_(reinterpret_cast<const char *>(frame + sizeof(header) + sizeof(original)),
                  reinterpret_cast<char *>(scan_decoded_.data()),
                  header.bytes - sizeof(header) - sizeof(original), original);
      io_.stats.dpu_scan_decode_ns += std::chrono::duration_cast<std::chrono::nanoseconds>(
                                          std::chrono::steady_clock::now() - begin_decode)
                                          .count();
      require(decoded == int(original), "DPU full Scan LZ4 decode");
      frame = scan_decoded_.data();
      header.bytes = original + sizeof(header);
    } else {
      require(header.magic == dpu_delta::ReplyMagic, "DPU full Scan reply magic");
      frame += sizeof(header);
    }
    const size_t payload = header.bytes - sizeof(header);
    auto result = decode_scan_reply_records(frame, payload, header.count);
    crossed += header.error >> dpu_delta::ScanCrossedShift;
    if (direct) {
      ++io_.stats.dpu_scan_read_hits;
      io_.stats.dpu_scan_read_bytes += wire_bytes;
      io_.stats.dpu_scan_read_wait_ns += elapsed;
    } else {
      auto &v = io_.stats.dpu_delta;
      ++v[0];
      ++v[1];
      v[2] += sent;
      v[3] += wire_bytes;
      v[4] += payload;
      v[5] += spins;
      v[6] += elapsed;
      ++v[7];
    }
    co_return result;
  }
  template <class PrepareBase>
  task<bool> read(r_addr extent, uint64_t control, uint32_t delta_offset,
                  std::vector<ReadRequest> requests, PrepareBase prepare_base) {
    require(extent.mem_id == mn_, "DPU Delta endpoint must match the Extent MN");
    const bool delta_first = io_.dpu_delta_first;
    const bool defer_base = io_.dpu_base_delta_reply && !io_.payload_arrival;
    auto *base = delta_first ? nullptr : prepare_base(requests, defer_base);
    bool measure = false;
    if (io_.dpu_delta_timing && io_.dpu_request_phase == dpu_delta::Query) {
      timing_rng_ ^= timing_rng_ << 13;
      timing_rng_ ^= timing_rng_ >> 17;
      timing_rng_ ^= timing_rng_ << 5;
      measure = (timing_rng_ & 127) == 0;
    }
    const auto prepare_begin = measure ? Clock::now() : Clock::time_point{};
    auto [host, back, rkey] = ctx_->raw_ctx()->get_conn(extent.mem_id);
    (void)back;
    co_await initialize(host);
    dpu_delta::Header header;
    header.flags = io_.dpu_request_phase;
    header.sequence = ++sequence_;
    header.extent = extent.p_addr;
    header.control = control;
    header.generation = Control::generation(control);
    header.delta_offset = delta_offset;
    using DC = tree_extent::ds12::Control;
    const auto tail = DC::tail(control);
    require(Control::state(control) == ExtentState::Open && tail <= dpu_delta::DeltaCapacity,
            "DPU captured view");
    std::vector<dpu_delta::Chunk> chunks;
    std::vector<ReadRequest> payload, ordinary;
    chunks.reserve(requests.size());
    payload.reserve(requests.size());
    ordinary.reserve(requests.size());
    std::vector<uint8_t *> targets;
    targets.reserve(requests.size());
    std::vector<ibv_send_wr> wr;
    std::vector<ibv_sge> sge;
    for (auto &q : requests) {
      require(q.addr.mem_id == extent.mem_id, "DPU mixed MN batch");
      if (q.purpose == Purpose::Delta) {
        require(q.addr.p_addr >= extent.p_addr + delta_offset, "DPU Delta offset");
        auto offset = q.addr.p_addr - extent.p_addr - delta_offset;
        require(q.bytes && q.bytes % 8 == 0 && offset % 8 == 0 && offset + q.bytes <= tail,
                "DPU Delta range");
        chunks.push_back({uint16_t(offset), uint16_t(q.bytes)});
        payload.push_back(q);
        header.bytes += q.bytes;
      } else if (!base || q.purpose != Purpose::Base)
        ordinary.push_back(q);
    }
    require(!chunks.empty() && chunks.size() <= dpu_delta::MaxChunks &&
                header.bytes <= dpu_delta::DeltaCapacity,
            "DPU candidate geometry");
    header.count = chunks.size();
    unsigned timing_mode = chunks.size() <= dpu_delta::GatherPayloadLimit
                               ? dpu_delta::TimingOriginalGather
                               : dpu_delta::TimingSoftwareCopy;
    if (measure && io_.dpu_delta_source_compare && header.count <= dpu_delta::GatherPayloadLimit &&
        ((timing_rng_ >> 7) & 1u))
      timing_mode = dpu_delta::TimingContiguousSource;
    if (measure && io_.dpu_delta_gather_compare && header.count > 15 &&
        header.count <= dpu_delta::GatherPayloadLimit && ((timing_rng_ >> 7) & 1u))
      timing_mode = dpu_delta::TimingSoftwareCopy;
    if (measure && io_.dpu_delta_raw_compare && timing_mode == dpu_delta::TimingOriginalGather &&
        ((timing_rng_ >> 7) & 1u))
      timing_mode = dpu_delta::TimingRawGather;
    if (measure)
      header.reserved = dpu_delta::TimingTag + timing_mode;
    const bool join_base = base && !base->pending && ordinary.empty() &&
                           chunks.size() < dpu_delta::GatherPayloadLimit &&
                           timing_mode == dpu_delta::TimingOriginalGather &&
                           sizeof(dpu_delta::Response) + base->slice.bytes + header.bytes <=
                               dpu_delta::ReplyCommit - dpu_delta::ReplyAt;
    const auto post_base = [&] {
      post_base_frames(base->slice.offset, base->slice.bytes);
      base->pending = true;
    };
    if (base && !base->pending && !join_base)
      post_base();
    unsigned request_bytes = sizeof(header) + chunks.size() * sizeof(chunks[0]);
    std::memcpy(at(0), &header, sizeof(header));
    std::memcpy(at(sizeof(header)), chunks.data(), chunks.size() * sizeof(chunks[0]));
    if (join_base) {
      static_assert(sizeof(DpaDeltaBaseSlice) == 16);
      std::memcpy(at(request_bytes), &base->slice, sizeof(base->slice));
      request_bytes += sizeof(base->slice);
      ++io_.stats.dpu_base_joint_attempts;
    }
    std::memcpy(at(dpu_delta::RequestCommitSource), &header.sequence, 8);
    dpu_delta::to_device();
    auto *sample = io_.payload_arrival;
    std::optional<rdma_future> reads;
    const auto submit_base = [&] {
      if (delta_first) {
        base = prepare_base(requests, false);
        if (base)
          std::erase_if(ordinary,
                        [](const auto &request) { return request.purpose == Purpose::Base; });
      }
      if (ordinary.empty())
        return;
      const unsigned staging_end = io_.dpu_scan_read ? BaseReplyAt : dpu_delta::LocalBytes;
      unsigned used = dpu_delta::ReadAt;
      wr.resize(ordinary.size());
      sge.resize(ordinary.size());
      for (unsigned i = 0; i < ordinary.size(); ++i) {
        const auto &request = ordinary[i];
        require(request.bytes <= staging_end - used, "DPU ordinary staging capacity");
        auto *target = at(used);
        targets.push_back(target);
        used += request.bytes;
        sge[i] = {reinterpret_cast<uint64_t>(target), request.bytes, mr_->lkey};
        wr[i].opcode = IBV_WR_RDMA_READ;
        wr[i].sg_list = &sge[i];
        wr[i].num_sge = 1;
        wr[i].wr.rdma.remote_addr = request.addr.p_addr;
        wr[i].wr.rdma.rkey = rkey;
        wr[i].next = i + 1 < wr.size() ? &wr[i + 1] : nullptr;
      }
      if (sample) {
        require(!base && ordinary.size() == 1 && ordinary.front().purpose == Purpose::Base,
                "Sampled Delta RPC expects a single MN Base READ");
        sample->base_bytes = ordinary.front().bytes;
        sample->base_submit_ns = dmindex::rdma_observation::now_ns();
        if (!sample->submit_ns)
          sample->submit_ns = sample->base_submit_ns;
      }
      reads.emplace(host->do_send(wr.data(), &wr.back(), sample ? &sample->base_ns : nullptr));
    };
    if (!delta_first)
      submit_base();
    if (sample) {
      sample->delta_bytes = header.bytes;
      sample->delta_submit_ns = dmindex::rdma_observation::now_ns();
      if (!sample->submit_ns)
        sample->submit_ns = sample->delta_submit_ns;
    }
    const auto submit_begin = measure ? Clock::now() : Clock::time_point{};
    endpoint_->post(slot_, at(0), request_bytes, at(dpu_delta::RequestCommitSource), mr_->lkey,
                    sample ? &sample->delta_ns : nullptr);
    const auto submit_end = measure ? Clock::now() : Clock::time_point{};
    std::exception_ptr base_failure;
    if (delta_first) {
      try {
        submit_base();
      } catch (...) {
        base_failure = std::current_exception();
      }
    }
    if (reads) {
      if (sample) {
        while (!reads->await_ready()) {
          endpoint_->progress();
          co_await source_worker_->yield();
        }
      }
      const bool read_ok = co_await *reads;
      if (!read_ok)
        base_failure =
            std::make_exception_ptr(std::runtime_error("DPU parallel ordinary READ failed"));
    }
    const auto begin = Clock::now();
    DpuSharedEndpoint::ReplyObservation reply_observed;
    io_.stats.dpu_base_delta_joint += base != nullptr;
    auto *observed = measure ? &reply_observed : nullptr;
    uint64_t spins;
    if (io_.dpu_delta_reply_events)
      spins = co_await ReplyCompletion{*this, header.sequence, observed};
    else
      spins =
          co_await wait(header.sequence, observed, io_.dpu_overlap_base_decode ? base : nullptr);
    const auto wait_end = Clock::now();
    if (base_failure)
      std::rethrow_exception(base_failure);
    const uint64_t elapsed =
        std::chrono::duration_cast<std::chrono::nanoseconds>(wait_end - begin).count();
    const uint64_t decode_ns = base ? base->decode_ns : 0;
    // Keep the Delta wait counter comparable with the serialized path.
    const auto reply_wait_ns = elapsed - decode_ns;
    dpu_delta::Response response;
    std::memcpy(&response, at(dpu_delta::ReplyAt), sizeof(response));
    require(response.magic == dpu_delta::ReplyMagic && response.sequence == header.sequence &&
                !(response.error & dpu_delta::StatusMask),
            "DPU reply identity/status");
    const bool miss = (response.error & dpu_delta::CacheMiss) && !response.count &&
                      response.bytes == sizeof(response);
    const bool joined = (response.error & dpu_delta::BaseSliceReply) != 0;
    require(!joined || (join_base && !miss), "DPU joint Base/Delta reply status");
    const unsigned base_bytes = joined ? base->slice.bytes : 0;
    require(miss || (response.count == header.count &&
                     response.bytes == sizeof(response) + base_bytes + header.bytes),
            "DPU reply payload size");
    if (join_base && !joined)
      post_base();
    const bool source_fixture = (response.error & dpu_delta::TimingSourceFixture) != 0;
    const bool expect_fixture = measure && timing_mode == dpu_delta::TimingContiguousSource;
    require(source_fixture == (expect_fixture && !miss), "DPU source fixture reply status");
    if (source_fixture) {
      unsigned position = dpu_delta::ReplyAt + sizeof(response);
      for (const auto &q : payload) {
        require(position + q.bytes <= dpu_delta::ReplyCommit, "DPU source fixture reply bounds");
        for (unsigned i = 0; i < q.bytes; ++i)
          require(at(position)[i] == uint8_t(0xa5), "DPU source fixture payload");
        position += q.bytes;
      }
    } else if (!miss) {
      unsigned position = dpu_delta::ReplyAt + sizeof(response);
      for (auto &q : payload) {
        std::memcpy(q.dst, at(position), q.bytes);
        position += q.bytes;
      }
      if (joined)
        decode_base_view(base->directory, base->geometry.first_rank, base->geometry.last_rank,
                         base_bytes, base->request, Clock::now(), at(position), base->raw_skip,
                         base->raw_size);
    }
    for (unsigned i = 0; i < ordinary.size(); ++i) {
      auto &q = ordinary[i];
      std::memcpy(q.dst, targets[i], q.bytes);
      auto &s = io_.stats.by[size_t(q.purpose)];
      ++s.reads;
      s.read_bytes += q.bytes;
      auto &m = io_.stats.by_mn[q.addr.mem_id];
      ++m.reads;
      m.read_bytes += q.bytes;
    }
    if (!ordinary.empty()) {
      auto &s = io_.stats.by[size_t(ordinary.back().purpose)];
      ++s.completions;
      ++s.stages;
      auto &m = io_.stats.by_mn[extent.mem_id];
      ++m.completions;
      ++m.stages;
    }
    if (measure && !miss) {
      const auto ns = [](Clock::duration t) {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(t).count();
      };
      auto &sample = io_.stats.dpu_delta_timing.at(timing_mode);
      ++sample.samples;
      sample.bytes += header.bytes;
      sample.ranges += header.count;
      if (header.count > 15)
        sample.over15.add(header.bytes, header.count, ns(reply_observed.seen - submit_begin),
                          reply_wait_ns);
      sample.prep_ns += ns(submit_begin - prepare_begin);
      sample.post_ns += ns(submit_end - submit_begin);
      sample.rtt_ns += ns(reply_observed.seen - submit_begin);
      sample.mn_ns += ns(begin - submit_end);
      sample.exposed_ns += reply_wait_ns;
      sample.unpack_ns += ns(Clock::now() - wait_end);
      sample.mn_reads += !ordinary.empty();
      sample.observed_to_use_ns += ns(wait_end - reply_observed.seen);
      sample.exposed_after_observed_ns += ns(wait_end - std::max(begin, reply_observed.seen));
      if (const auto age = endpoint_->completion_age(reply_observed)) {
        ++sample.cqe_age_count;
        sample.cqe_age_lo_ns += age->lower_ns;
        sample.cqe_age_hi_ns += age->upper_ns;
        if (decode_ns) {
          const auto to_seen = ns(reply_observed.seen - base->decode_start);
          const auto hidden = [&](uint64_t age_ns) {
            return std::clamp(to_seen - int64_t(age_ns), int64_t(0), int64_t(decode_ns));
          };
          ++sample.early_decode_samples;
          sample.early_decode_wall_ns += decode_ns;
          sample.hidden_decode_lo_ns += hidden(age->upper_ns);
          sample.hidden_decode_hi_ns += hidden(age->lower_ns);
        }
      } else {
        ++sample.cqe_clock_bad;
      }
    }
    if (source_fixture) {
      // Preserve exact Scan semantics without adding the reference read
      // to the measured RPC. Delta remains the original immutable image.
      co_await io_.read_batch(std::move(payload));
      ++io_.stats.dpu_source_fixture_checks;
    }
    // Query transport is not a write to the index. Keep its physical counters explicit.
    auto &s = io_.stats.by[size_t(Purpose::Delta)];
    ++s.completions;
    ++s.stages;
    ++io_.stats.batches;
    auto &v = io_.stats.dpu_delta;
    ++v[0];
    v[1] += endpoint_->immediate() ? 1 : 2;
    const unsigned commit_bytes = endpoint_->immediate() ? 0 : 8;
    v[2] += request_bytes + commit_bytes;
    v[3] += response.bytes + commit_bytes;
    v[4] += miss ? 0 : header.bytes;
    v[5] += spins;
    v[6] += reply_wait_ns;
    ++v[7];
    v[8] += bool(response.error & dpu_delta::CacheHit);
    v[9] += bool(response.error & dpu_delta::CacheMiss);
    co_return !miss;
  }
};
} // namespace index_bench::tree_group
