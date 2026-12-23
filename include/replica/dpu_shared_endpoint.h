#pragma once
#include "dpu_delta_protocol.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <arpa/inet.h>
#include <map>
#include <tuple>
#include <memory>
#include <mutex>
#include <optional>
#include <cstring>
#include <chrono>
#include <cerrno>
#include <cstdlib>
#include <string>
namespace index_bench::tree_group {
class DpuSharedEndpoint {
public:
  using Clock = std::chrono::steady_clock;
  struct ReplyObservation {
    Clock::time_point seen{};
    uint64_t cqe_tick = 0;
  };
  struct CompletionAge {
    uint64_t lower_ns, upper_ns;
  };

private:
  struct Binding {
    uint8_t *local = nullptr;
    ibv_mr *mr = nullptr;
    dpu_delta::BootstrapRequest peer;
  };
  const bool immediate_ = [] {
    const auto *mode = std::getenv("DMINDEX_ART_RA_DPU_IMM");
    return mode && std::strcmp(mode, "1") == 0;
  }();
  std::array<Binding, 4> bindings_{};
  unsigned slots_;
  std::mutex mutex_;
  std::unique_ptr<rdma_worker> worker_;
  rdma_conn *connection_ = nullptr;
  dpu_delta::BootstrapReply remote_{};
  bool ready_ = false;
  DpaScanCorpusRemote scan_corpus_{}, ordered_delta_{};
  unsigned payload_limit_ = 1;
  std::atomic<unsigned> payload_inflight_{0};
  enum class PayloadCredit : uint8_t { Free, Reserved, WaitingReply };
  const bool release_credit_on_reply_ =
      std::getenv("DMINDEX_ART_RA_DPU_DELTA_CREDIT_CQE") != nullptr;
  std::array<PayloadCredit, 4> credit_{};
  std::array<uint64_t, 4> expected_{}, expected_frame_{};
  std::array<bool, 4> reply_ready_{}, ending_{}, time_reply_{};
  const bool timestamp_cq_ = std::getenv("DMINDEX_ART_RA_DPU_DELTA_TIMING") != nullptr;
  uint64_t clock_mask_ = 0, clock_khz_ = 0;
  std::array<ReplyObservation, 4> reply_observed_{};
  static constexpr uint64_t read_wr_id = 1ULL << 32;
  static constexpr uint64_t request_wr_id = 1ULL << 33;
  static std::string failed_request(uint64_t id) {
    if (!(id & request_wr_id))
      return {};
    return " request_flags=" + std::to_string(uint16_t(id >> 2)) +
           " request_slot=" + std::to_string(id & 3u);
  }
  static constexpr unsigned ReadsPerKind = 4;
  std::array<bool, 2 * ReadsPerKind> read_pending_{}, read_ready_{};
  std::array<uint64_t *, 2 * ReadsPerKind> sampled_read_ns_{};
  struct PendingScanRead {
    uint8_t *local = nullptr;
    uint32_t bytes = 0, offset = 0, lkey = 0;
  };
  std::array<PendingScanRead, 2 * ReadsPerKind> deferred_reads_{};
  bool shared_read_active_ = false;
  unsigned next_read_ = 0;

  void submit_scan_read_locked(unsigned read, const PendingScanRead &pending) {
    const auto &region = read < ReadsPerKind ? scan_corpus_ : ordered_delta_;
    ibv_sge sge{reinterpret_cast<uint64_t>(pending.local), pending.bytes, pending.lkey};
    ibv_send_wr wr{};
    wr.wr_id = read_wr_id + read;
    wr.opcode = IBV_WR_RDMA_READ;
    wr.sg_list = &sge;
    wr.num_sge = 1;
    wr.send_flags = IBV_SEND_SIGNALED;
    wr.wr.rdma.remote_addr = region.address + pending.offset;
    wr.wr.rdma.rkey = region.rkey;
    ibv_send_wr *bad = nullptr;
    require(ibv_post_send(connection_->get_qp(), &wr, &bad) == 0, "DPU shared frame READ");
  }

  void advance_shared_read_locked() {
    shared_read_active_ = false;
    // Each slot has at most one outstanding Base READ and one Delta READ.
    // Rotate across slots to let other coroutines use the responder in turn.
    for (unsigned i = 0; i < deferred_reads_.size(); ++i) {
      const auto read = (next_read_ + i) % deferred_reads_.size();
      auto &pending = deferred_reads_[read];
      if (!pending.bytes)
        continue;
      submit_scan_read_locked(read, pending);
      pending = {};
      shared_read_active_ = true;
      next_read_ = (read + 1) % deferred_reads_.size();
      return;
    }
  }

  std::array<uint64_t *, 4> sampled_reply_ns_{};
  bool reserve_payload_count() {
    auto in_flight = payload_inflight_.load(std::memory_order_relaxed);
    while (in_flight < payload_limit_) {
      if (payload_inflight_.compare_exchange_weak(
              in_flight, in_flight + 1, std::memory_order_acquire, std::memory_order_relaxed))
        return true;
    }
    return false;
  }
  void return_payload_count() noexcept {
    payload_inflight_.fetch_sub(1, std::memory_order_release);
  }
  bool take_scan_read_locked(unsigned slot, bool delta = false) {
    const auto read = slot + (delta ? ReadsPerKind : 0);
    require(slot < slots_ && read_pending_[read], "DPU READ expected");
    if (!read_ready_[read])
      return false;
    read_pending_[read] = read_ready_[read] = false;
    return true;
  }
  void post_reply_receive_locked() {
    ibv_recv_wr wr{};
    wr.wr_id = wr_wo_await;
    ibv_recv_wr *bad = nullptr;
    require(ibv_post_recv(connection_->get_qp(), &wr, &bad) == 0, "DPU reply notification receive");
  }
  void handle_completion_locked(uint64_t id, ibv_wc_opcode opcode, unsigned flags, uint32_t imm,
                                uint64_t cqe_tick) {
    if (opcode == IBV_WC_RDMA_READ) {
      require(id >= read_wr_id && id - read_wr_id < read_pending_.size() &&
                  (id - read_wr_id) % ReadsPerKind < slots_,
              "DPU READ completion id");
      const unsigned read = id - read_wr_id;
      require(read_pending_[read] && !read_ready_[read], "DPU READ completion state");
      if (auto *ns = std::exchange(sampled_read_ns_[read], nullptr))
        *ns = dmindex::rdma_observation::now_ns();
      read_ready_[read] = true;
      if (slots_ > 1)
        advance_shared_read_locked();
    } else if (opcode == IBV_WC_RECV_RDMA_WITH_IMM) {
      require(immediate_ && (flags & IBV_WC_WITH_IMM), "DPU reply notification opcode");
      const uint32_t notification = ntohl(imm);
      const unsigned slot = notification & 3u;
      require(slot < slots_ && expected_[slot] && !reply_ready_[slot],
              "DPU reply notification slot");
      if (auto *ns = std::exchange(sampled_reply_ns_[slot], nullptr))
        *ns = dmindex::rdma_observation::now_ns();
      dpu_delta::from_device();
      dpu_delta::Response reply;
      std::memcpy(&reply, bindings_[slot].local + dpu_delta::ReplyAt, sizeof(reply));
      if (expected_frame_[slot]) {
        const uint64_t reply_id = reply.magic == dpu_delta::CompressedReplyMagic
                                      ? expected_frame_[slot]
                                      : expected_[slot];
        require(notification == dpa_scan_corpus_notification(expected_[slot], slot) &&
                    (reply.magic == dpu_delta::CompressedReplyMagic ||
                     (reply.magic == dpu_delta::ReplyMagic && reply.error == DpaScanCorpusMiss)) &&
                    reply.sequence == reply_id,
                "DPU Scan corpus reply identity");
      } else {
        require(notification == slot &&
                    (reply.magic == dpu_delta::ReplyMagic ||
                     reply.magic == dpu_delta::CompressedReplyMagic) &&
                    reply.sequence == expected_[slot],
                "DPU reply notification sequence");
      }
      if (time_reply_[slot])
        reply_observed_[slot] = {Clock::now(), cqe_tick};
      reply_ready_[slot] = true;
      if (credit_[slot] == PayloadCredit::WaitingReply) {
        credit_[slot] = PayloadCredit::Free;
        return_payload_count();
      }
      if (!ending_[slot])
        post_reply_receive_locked();
    }
  }
  void drain_locked() {
    dmindex::rdma_observation::note_dpu_cq_drain();
    if (auto *cq = worker_->get_cq_ex()) {
      ibv_poll_cq_attr attr{};
      int rc = ibv_start_poll(cq, &attr);
      if (rc == ENOENT)
        return;
      require(!rc, "DPU timestamp CQ start poll");
      try {
        do {
          if (cq->status != IBV_WC_SUCCESS)
            throw std::runtime_error(
                std::string("DPU timestamp CQ completion ") + ibv_wc_status_str(cq->status) +
                " status=" + std::to_string(cq->status) +
                " vendor_err=" + std::to_string(ibv_wc_read_vendor_err(cq)) +
                " qp=" + std::to_string(connection_->get_qp()->qp_num) +
                " wr_id=" + std::to_string(cq->wr_id) + failed_request(cq->wr_id));
          const auto opcode = ibv_wc_read_opcode(cq);
          const bool reply = opcode == IBV_WC_RECV_RDMA_WITH_IMM;
          const auto imm = reply ? ibv_wc_read_imm_data(cq) : 0;
          const auto stamp =
              reply && time_reply_[ntohl(imm) & 3u] ? ibv_wc_read_completion_ts(cq) : 0;
          handle_completion_locked(cq->wr_id, opcode, reply ? ibv_wc_read_wc_flags(cq) : 0, imm,
                                   stamp);
        } while (!(rc = ibv_next_poll(cq)));
      } catch (...) {
        ibv_end_poll(cq);
        throw;
      }
      ibv_end_poll(cq);
      require(rc == ENOENT, "DPU timestamp CQ next poll");
      return;
    }
    ibv_wc wc[32];
    int n;
    do {
      n = ibv_poll_cq(worker_->get_cq(), 32, wc);
      require(n >= 0, "DPU shared CQ poll");
      for (int i = 0; i < n; ++i) {
        if (wc[i].status != IBV_WC_SUCCESS)
          throw std::runtime_error(
              std::string("DPU shared completion ") + ibv_wc_status_str(wc[i].status) + " status=" +
              std::to_string(wc[i].status) + " vendor_err=" + std::to_string(wc[i].vendor_err) +
              " qp=" + std::to_string(wc[i].qp_num) + " wr_id=" + std::to_string(wc[i].wr_id) +
              failed_request(wc[i].wr_id));
        const bool reply = wc[i].opcode == IBV_WC_RECV_RDMA_WITH_IMM;
        handle_completion_locked(wc[i].wr_id, wc[i].opcode, reply ? wc[i].wc_flags : 0,
                                 reply ? wc[i].imm_data : 0, 0);
      }
    } while (n > 0);
  }
  task<> bootstrap() {
    auto &first = bindings_[0];
    dpu_delta::Header h;
    h.flags = dpu_delta::Bootstrap;
    h.reserved = immediate_ ? 2 : 1;
    h.count = slots_;
    std::memcpy(first.local, &h, sizeof(h));
    for (unsigned i = 0; i < slots_; ++i) {
      auto &b = bindings_[i];
      std::memset(b.local + dpu_delta::ReplyCommit, 0, 8);
      std::memcpy(first.local + sizeof(h) + i * sizeof(b.peer), &b.peer, sizeof(b.peer));
    }
    ibv_sge sge{reinterpret_cast<uint64_t>(first.local),
                static_cast<uint32_t>(sizeof(h) + slots_ * sizeof(dpu_delta::BootstrapRequest)),
                first.mr->lkey};
    ibv_send_wr wr{};
    wr.opcode = IBV_WR_SEND;
    wr.sg_list = &sge;
    wr.num_sge = 1;
    require(co_await connection_->do_send(&wr, &wr), "DPU grouped bootstrap");
    auto begin = std::chrono::steady_clock::now();
    while (*reinterpret_cast<const volatile uint64_t *>(first.local + dpu_delta::ReplyCommit) !=
           dpu_delta::BootstrapMagic) {
      require(std::chrono::steady_clock::now() - begin < std::chrono::seconds(30),
              "DPU grouped bootstrap deadline");
      co_await connection_->yield();
    }
    dpu_delta::from_device();
    std::memcpy(&remote_, first.local + dpu_delta::ReplyAt, sizeof(remote_));
    require(remote_.magic == dpu_delta::BootstrapMagic &&
                remote_.capacity >= sizeof(h) + 170 * sizeof(dpu_delta::Chunk),
            "DPU grouped capability");
    require(slots_ == 1 || (remote_.capacity & (1u << 30)),
            "DPU service has no grouped mailbox capability");
    require(!immediate_ || (remote_.capacity & dpu_delta::ImmediateCapability),
            "DPU immediate capability");
    if (remote_.capacity & DpaScanCorpusReadCapability) {
      std::memcpy(&scan_corpus_, first.local + dpu_delta::ReplyAt + sizeof(remote_),
                  sizeof(scan_corpus_));
      require(scan_corpus_.address && scan_corpus_.rkey && scan_corpus_.capacity &&
                  scan_corpus_.capacity <= DpaOnlineBaseMaxCapacity &&
                  scan_corpus_.address <= UINT64_MAX - scan_corpus_.capacity,
              "DPU READ corpus descriptor");
    }
    if (remote_.capacity & DpaOrderedDeltaReadCapability) {
      const auto *wire =
          first.local + dpu_delta::ReplyAt + sizeof(remote_) +
          ((remote_.capacity & DpaScanCorpusReadCapability) ? sizeof(scan_corpus_) : 0);
      std::memcpy(&ordered_delta_, wire, sizeof(ordered_delta_));
      require(ordered_delta_.address && ordered_delta_.rkey && ordered_delta_.capacity &&
                  ordered_delta_.address <= UINT64_MAX - ordered_delta_.capacity,
              "DPU ordered Delta descriptor");
    }
    std::memset(first.local + dpu_delta::ReplyCommit, 0, 8);
    co_return;
  }

public:
  DpuSharedEndpoint(rdma_dev &d, unsigned slots) : slots_(slots) {
    require(slots && slots <= 4, "DPU grouped slot count");
    const uint64_t flags =
        timestamp_cq_ ? IBV_WC_EX_WITH_IMM | IBV_WC_EX_WITH_COMPLETION_TIMESTAMP : 0;
    worker_ =
        std::make_unique<rdma_worker>(d, immediate_ ? sr_qp_cap : so_qp_cap, 0, 16, 256, flags);
    if (timestamp_cq_) {
      ibv_device_attr_ex caps{};
      require(immediate_ && !ibv_query_device_ex(worker_->get_cq()->context, nullptr, &caps) &&
                  caps.hca_core_clock && caps.completion_timestamp_mask,
              "DPU reply timestamp capability");
      clock_khz_ = caps.hca_core_clock;
      clock_mask_ = caps.completion_timestamp_mask;
    }
    if (const auto *value = std::getenv("DMINDEX_ART_RA_DPU_INFLIGHT_PER_RC")) {
      require(immediate_ && value[0] >= '1' && value[0] <= '4' && value[1] == '\0' &&
                  unsigned(value[0] - '0') <= slots_,
              "DPU IMM in-flight credit per RC");
      payload_limit_ = unsigned(value[0] - '0');
    }
  }
  ~DpuSharedEndpoint() {
    if (connection_) {
      try {
        progress();
      } catch (...) {
      }
      delete connection_;
    }
    worker_.reset();
  }
  static std::shared_ptr<DpuSharedEndpoint> get(rdma_conn *host, unsigned group, unsigned slots,
                                                unsigned mn = 0) {
    static std::mutex registry_mutex;
    static std::map<std::tuple<uintptr_t, unsigned, unsigned>, std::weak_ptr<DpuSharedEndpoint>>
        registry;
    std::lock_guard lock(registry_mutex);
    auto key = std::make_tuple(reinterpret_cast<uintptr_t>(host->get_qp()->pd), mn, group);
    auto endpoint = registry[key].lock();
    if (!endpoint) {
      endpoint = std::make_shared<DpuSharedEndpoint>(host->get_worker()->device(), slots);
      registry[key] = endpoint;
    }
    require(endpoint->slots_ == slots, "DPU group agreement");
    return endpoint;
  }
  void bind(unsigned slot, uint8_t *local, ibv_mr *mr) {
    std::lock_guard lock(mutex_);
    require(slot < slots_ && !ready_ && !bindings_[slot].local, "DPU source registration");
    auto &b = bindings_[slot];
    b.local = local;
    b.mr = mr;
    b.peer.reply = reinterpret_cast<uint64_t>(local + dpu_delta::ReplyAt);
    b.peer.commit = reinterpret_cast<uint64_t>(local + dpu_delta::ReplyCommit);
    b.peer.rkey = mr->rkey;
    b.peer.capacity = 65536;
  }
  void connect(unsigned mn = 0) {
    std::lock_guard lock(mutex_);
    if (ready_)
      return;
    for (unsigned i = 0; i < slots_; ++i)
      require(bindings_[i].local, "DPU group missing source registration");
    const char *host =
                   std::getenv(mn == 0 ? "DMINDEX_ART_RA_DPU_HOST" : "DMINDEX_ART_RA_DPU_HOST_1"),
               *port = std::getenv("DMINDEX_ART_RA_DPU_PORT");
    require(host && port, "DPU grouped endpoint configuration");
    ibv_mtu mtu = IBV_MTU_512;
    if (const auto *value = std::getenv("DMINDEX_ART_RA_DPU_PATH_MTU")) {
      require(std::strcmp(value, "1024") == 0, "DPU path MTU value");
      mtu = IBV_MTU_1024;
      ibv_port_attr port_attr{};
      require(ibv_query_port(worker_->get_cq()->context, 1, &port_attr) == 0 &&
                  port_attr.active_mtu >= mtu,
              "DPU CN active MTU");
    }
    connection_ = worker_->connect(host, std::stoi(port), false, mtu);
    require(connection_, "DPU grouped connection");
    worker_->run(bootstrap());
    if (mtu == IBV_MTU_1024) {
      ibv_qp_attr configured{};
      ibv_qp_init_attr initial{};
      require(ibv_query_qp(connection_->get_qp(), &configured, IBV_QP_PATH_MTU, &initial) == 0 &&
                  configured.path_mtu == mtu,
              "DPU QP active MTU");
    }
    if (immediate_)
      for (unsigned i = 0; i < slots_; ++i)
        post_reply_receive_locked();
    ready_ = true;
  }
  bool immediate() const { return immediate_; }
  bool try_payload_credit(unsigned slot, bool &recovered) {
    if (!release_credit_on_reply_)
      return reserve_payload_count();
    std::lock_guard lock(mutex_);
    require(slot < slots_ && !expected_[slot] && credit_[slot] == PayloadCredit::Free,
            "DPU payload credit source is free");
    if (!reserve_payload_count()) {
      // Another slot's reply may already be in the shared CQ.
      drain_locked();
      if (!reserve_payload_count())
        return false;
      recovered = true;
    }
    credit_[slot] = PayloadCredit::Reserved;
    return true;
  }
  void release_payload_credit(unsigned slot) noexcept {
    if (!release_credit_on_reply_) {
      return_payload_count();
      return;
    }
    std::lock_guard lock(mutex_);
    // A posted request owns the credit until its reply notification is validated.
    if (credit_[slot] == PayloadCredit::Reserved) {
      credit_[slot] = PayloadCredit::Free;
      return_payload_count();
    }
  }
  bool take_reply(unsigned slot, uint64_t sequence, ReplyObservation *observed = nullptr,
                  bool *base_ready = nullptr) {
    std::lock_guard lock(mutex_);
    drain_locked();
    require(slot < slots_ && expected_[slot] == sequence, "DPU expected reply");
    if (!reply_ready_[slot]) {
      if (base_ready)
        *base_ready = take_scan_read_locked(slot);
      return false;
    }
    if (observed) {
      require(time_reply_[slot], "DPU reply timestamp was not requested");
      *observed = reply_observed_[slot];
    }
    time_reply_[slot] = false;
    reply_ready_[slot] = false;
    expected_[slot] = 0;
    expected_frame_[slot] = 0;
    return true;
  }
  std::optional<CompletionAge> completion_age(ReplyObservation observed) const {
    if (!observed.cqe_tick)
      return std::nullopt;
    ibv_values_ex clock{};
    clock.comp_mask = IBV_VALUES_MASK_RAW_CLOCK;
    const auto before = Clock::now();
    const auto rc = ibv_query_rt_values_ex(worker_->get_cq()->context, &clock);
    const auto after = Clock::now();
    if (rc || !(clock.comp_mask & IBV_VALUES_MASK_RAW_CLOCK) || clock.raw_clock.tv_sec)
      return std::nullopt;
    // The mlx5 provider returns raw cycles in tv_nsec. Bracket that MMIO read
    // between the two local CPU timestamps, then project back to CQ polling.
    const auto ticks = (uint64_t(clock.raw_clock.tv_nsec) - observed.cqe_tick) & clock_mask_;
    if (ticks > clock_khz_ * 1000)
      return std::nullopt;
    const int64_t age_ns = ticks * 1000000 / clock_khz_;
    const auto lo =
        age_ns -
        std::chrono::duration_cast<std::chrono::nanoseconds>(after - observed.seen).count();
    const auto hi =
        age_ns -
        std::chrono::duration_cast<std::chrono::nanoseconds>(before - observed.seen).count();
    if (hi < -64)
      return std::nullopt;
    return CompletionAge{uint64_t(std::max<int64_t>(0, lo)), uint64_t(std::max<int64_t>(0, hi))};
  }
  bool scan_corpus_read_supported() const { return scan_corpus_.capacity != 0; }
  bool base_delta_reply_supported() const { return remote_.capacity & DpaBaseDeltaReplyCapability; }
  uint32_t scan_corpus_capacity() const { return scan_corpus_.capacity; }
  uint32_t ordered_delta_capacity() const { return ordered_delta_.capacity; }
  bool ordered_delta_read_supported() const { return ordered_delta_.capacity != 0; }
  void post_scan_read(unsigned slot, uint8_t *local, uint32_t bytes, uint32_t offset, uint32_t lkey,
                      uint64_t *completion_ns = nullptr, bool delta = false) {
    std::lock_guard lock(mutex_);
    const auto &region = delta ? ordered_delta_ : scan_corpus_;
    require(ready_ && slot < slots_ && region.capacity && bytes && offset <= region.capacity &&
                bytes <= region.capacity - offset,
            "DPU shared READ bounds");
    drain_locked();
    const auto read = slot + (delta ? ReadsPerKind : 0);
    require(!read_pending_[read], "DPU shared READ in flight");
    const PendingScanRead pending{local, bytes, offset, lkey};
    if (slots_ > 1 && shared_read_active_) {
      deferred_reads_[read] = pending;
    } else {
      submit_scan_read_locked(read, pending);
      shared_read_active_ = slots_ > 1;
    }
    // CQ handling takes the same lock, including after an immediate completion.
    read_pending_[read] = true;
    sampled_read_ns_[read] = completion_ns;
  }
  bool take_scan_read(unsigned slot, bool delta = false) {
    std::lock_guard lock(mutex_);
    drain_locked();
    return take_scan_read_locked(slot, delta);
  }
  bool scan_corpus_supported() const { return remote_.capacity & DpaScanCorpusCapability; }
  bool reset_supported() const { return remote_.capacity & dpu_delta::ResetCapability; }
  void progress() {
    std::lock_guard lock(mutex_);
    if (ready_)
      drain_locked();
  }
  void post(unsigned slot, uint8_t *payload, uint32_t bytes, uint8_t *sequence, uint32_t lkey,
            uint64_t *completion_ns = nullptr) {
    std::lock_guard lock(mutex_);
    require(ready_ && slot < slots_, "DPU grouped post state");
    drain_locked();
    dpu_delta::to_device();
    ibv_sge sg[2]{};
    ibv_send_wr wr[2]{};
    sg[0] = {reinterpret_cast<uint64_t>(payload), bytes, lkey};
    sg[1] = {reinterpret_cast<uint64_t>(sequence), 8, lkey};
    for (unsigned i = 0; i < 2; ++i) {
      wr[i].wr_id = wr_wo_await;
      wr[i].opcode = IBV_WR_RDMA_WRITE;
      wr[i].sg_list = &sg[i];
      wr[i].num_sge = 1;
      wr[i].wr.rdma.rkey = remote_.rkey;
      if (sg[i].length <= 256)
        wr[i].send_flags |= IBV_SEND_INLINE;
    }
    wr[0].wr.rdma.remote_addr = remote_.request + uint64_t(slot) * 4096;
    wr[1].wr.rdma.remote_addr = remote_.commit + uint64_t(slot) * 4096;
    wr[0].next = &wr[1];
    wr[1].send_flags |= IBV_SEND_SIGNALED;
    bool consumes_payload_credit = false;
    if (immediate_) {
      require(!expected_[slot], "DPU source has an outstanding request");
      dpu_delta::Header h;
      std::memcpy(&h, payload, sizeof(h));
      consumes_payload_credit = release_credit_on_reply_ &&
                                (h.flags == dpu_delta::Query || h.flags == dpu_delta::Verification);
      if (consumes_payload_credit)
        require(credit_[slot] == PayloadCredit::Reserved,
                "DPU request has reserved payload credit");
      expected_[slot] = h.sequence;
      sampled_reply_ns_[slot] = completion_ns;
      expected_frame_[slot] = h.flags == DpaScanCorpusQuery ? h.extent : 0;
      ending_[slot] = h.flags == dpu_delta::End;
      time_reply_[slot] = h.flags == dpu_delta::Query && h.reserved >= dpu_delta::TimingTag &&
                          h.reserved < dpu_delta::TimingTag + dpu_delta::TimingModes;
      wr[0].opcode = IBV_WR_RDMA_WRITE_WITH_IMM;
      wr[0].wr_id = request_wr_id | (uint64_t(h.flags) << 2) | slot;
      wr[0].imm_data = htonl(slot);
      wr[0].next = nullptr;
      wr[0].send_flags |= IBV_SEND_SIGNALED;
    }
    ibv_send_wr *bad = nullptr;
    require(ibv_post_send(connection_->get_qp(), wr, &bad) == 0, "DPU grouped request WRITE");
    if (consumes_payload_credit)
      credit_[slot] = PayloadCredit::WaitingReply;
  }
};
} // namespace index_bench::tree_group
