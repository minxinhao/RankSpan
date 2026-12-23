#include "dart/dart_rdma_ctx.h"

#include "dmindex/runtime/backends/dwtree/cluster_info.h"
#include "dart/dart_client.h"
#include "dart/dart_types.h"

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>

namespace index_bench {
namespace dart {

DartRdmaCtx::DartRdmaCtx(rdma_client* client, rdma_ctx* ctx, BufferAlloc* alloc)
    : client_(client),
      ctx_(ctx),
      alloc_(alloc),
      cas_buf_(nullptr),
      faa_buf_(nullptr) {
  if (!client || !ctx || !alloc) {
    throw std::invalid_argument("DartRdmaCtx: null client/ctx/alloc");
  }
  // Allocate an MR-registered 8-byte buffer for CAS compare/result.
  // Stack memory must never be passed to RDMA CAS.
  cas_buf_ = alloc_->alloc<uint64_t>(1, true);
  faa_buf_ = alloc_->alloc<uint64_t>(1, true);
}

void DartRdmaCtx::init_remote_slice(uint32_t mem_id, uint64_t remote_base,
                                    uint64_t remote_len,
                                    uint32_t thread_index,
                                    uint32_t thread_per_compute) {
  if (remote_bases_.size() <= mem_id) {
    remote_bases_.resize(mem_id + 1, 0);
  }
  remote_bases_[mem_id] = remote_base;

  // Full MR bounds for read/write/cas validation.
  if (mr_bounds_.size() <= mem_id) {
    mr_bounds_.resize(mem_id + 1);
  }
  mr_bounds_[mem_id] = {mem_id, remote_base, remote_base + remote_len,
                        remote_base};

  // Per-thread/coro allocator partition.
  if (slices_.size() <= mem_id) {
    slices_.resize(mem_id + 1);
  }
  uint64_t per_thread = remote_len / thread_per_compute;
  per_thread = (per_thread + 63) & ~63ULL; // 64-byte align

  uint64_t start = remote_base + thread_index * per_thread;
  uint64_t end = start + per_thread;
  if (end > remote_base + remote_len) {
    end = remote_base + remote_len;
  }
  slices_[mem_id] = {mem_id, start, end, start};
}

void DartRdmaCtx::set_alloc_start_offset(uint64_t fptr) {
  uint32_t mem_id = fptr_mem_id(fptr);
  uint64_t offset = fptr_offset(fptr);
  if (mem_id >= slices_.size()) {
    return;
  }
  // Move the bump pointer forward so allocations do not overlap with
  // reserved regions (root, skip table) at the start of the remote MR.
  slices_[mem_id].now = slices_[mem_id].start + offset;
}

bool DartRdmaCtx::malloc_remote(uint32_t size, uint64_t& out_fptr,
                                DartRemoteAllocKind kind) {
  if (size == 0) return false;
  uint32_t aligned = (size + 63) & ~63U;
  for (size_t i = 0; i < slices_.size(); ++i) {
    auto& slice = slices_[(preferred_mem_id_ + i) % slices_.size()];
    if (slice.now + aligned <= slice.end) {
      uint64_t abs_addr = slice.now;
      slice.now += aligned;
      // fptr is always mem_id + global offset within the remote MR.
      uint64_t global_offset = abs_addr - remote_bases_[slice.mem_id];
      out_fptr = encode_fptr(slice.mem_id, global_offset);
      ++stats_.remote_alloc_ops;
      stats_.remote_alloc_requested_bytes += size;
      stats_.remote_alloc_aligned_bytes += aligned;
      ++stats_.remote_alloc_ops_by_mem[slice.mem_id];
      stats_.remote_alloc_aligned_bytes_by_mem[slice.mem_id] += aligned;
      if (kind == DartRemoteAllocKind::InternalNode) {
        ++stats_.internal_alloc_ops;
        stats_.internal_alloc_requested_bytes += size;
        stats_.internal_alloc_aligned_bytes += aligned;
      } else if (kind == DartRemoteAllocKind::LeafRecord) {
        ++stats_.leaf_alloc_ops;
        stats_.leaf_alloc_requested_bytes += size;
        stats_.leaf_alloc_aligned_bytes += aligned;
      }
      return true;
    }
  }
  return false;
}

r_addr DartRdmaCtx::make_raddr(uint64_t fptr) const noexcept {
  uint32_t mem_id = fptr_mem_id(fptr);
  uint64_t offset = fptr_offset(fptr);
  r_addr addr;
  addr.mem_id = mem_id;
  if (remote_bases_.empty()) {
    addr.p_addr = offset;
  } else {
    // fptr encodes mem_id + global offset within the remote MR.
    addr.p_addr = remote_bases_[mem_id] + offset;
  }
  return addr;
}

// ---------------------------------------------------------------------------
// Coroutine RDMA primitives
// ---------------------------------------------------------------------------

namespace {
// Debug helper: verify a local buffer is inside the registered business MR.
// All RDMA read/write local addresses must satisfy this; otherwise the RNIC
// raises IBV_WC_LOC_PROT_ERR.
inline bool check_laddr_in_mr(const char* op, BufferAlloc* alloc, const void* lbuf,
                              uint32_t len, uint32_t lkey) {
  if (!alloc) return true;  // cannot validate
  const void* mr_base = alloc->base();
  size_t mr_len = alloc->capacity();
  const char* laddr = static_cast<const char*>(lbuf);
  bool ok = (laddr >= static_cast<const char*>(mr_base)) &&
            (laddr + len <= static_cast<const char*>(mr_base) + mr_len);
  if (!ok) {
    std::fprintf(stderr,
                 "[DART RDMA PROT] %s laddr=%p len=%u outside MR [%p, %p) "
                 "lkey=%u\n",
                 op, lbuf, len, mr_base,
                 static_cast<const void*>(
                     static_cast<const char*>(mr_base) + mr_len),
                 lkey);
    std::fflush(stderr);
  }
  return ok;
}
} // namespace

void DartRdmaCtx::check_raddr_in_mr(const char* op, uint64_t fptr,
                                    uint32_t len) const {
  const uint32_t mem_id = fptr_mem_id(fptr);
  const uint64_t offset = fptr_offset(fptr);
  if (mem_id >= mr_bounds_.size() ||
      offset + len < offset ||
      offset + len >
          (mr_bounds_[mem_id].end - remote_bases_[mem_id])) {
    std::fprintf(stderr,
                 "[DART RDMA] out-of-bounds %s: fptr=0x%lx mem_id=%u "
                 "offset=%lu len=%u\n",
                 op, fptr, mem_id, offset, len);
    std::fflush(stderr);
    std::abort();
  }
}

task<> DartRdmaCtx::read(uint64_t fptr, void* lbuf, uint32_t len,
                         DartRdmaPurpose purpose) {
  auto prepare_scope=scan_trace.enter(ScanPart::IoPrepare);
  count_observed_read(purpose,len);
  if (!check_laddr_in_mr("read", alloc_, lbuf, len,
                         client_ ? client_->lkey() : 0)) {
    std::abort();
  }
  uint32_t mem_id = fptr_mem_id(fptr);
  check_raddr_in_mr("read", fptr, len);
  ++stats_.read_ops;
  stats_.read_bytes += len;
  ++stats_.read_ops_by_mem[mem_id];
  stats_.read_bytes_by_mem[mem_id] += len;
  if (purpose == DartRdmaPurpose::InternalNode) {
    ++stats_.internal_read_ops;
    stats_.internal_read_bytes += len;
  } else if (purpose == DartRdmaPurpose::LeafRecord) {
    ++stats_.leaf_record_read_ops;
    stats_.leaf_record_read_bytes += len;
  } else if (purpose == DartRdmaPurpose::ParentSlot) {
    ++stats_.parent_slot_read_ops;
  }
  dart_record_dependent_address_stage(stats_);
  auto rdma_perf_0 = perf.Start(dmindex::perf::Metric::Read);
  const unsigned category=read_purpose(purpose);
  const auto observed_before=observation.counts.futures[0];
  {
    auto io_scope=scan_trace.enter(io_part(category));
    co_await observe_submit([&]{return dmindex::rdma::Transport(*ctx_).read(make_raddr(fptr), lbuf, len);});
  }
  if(observation_enabled) {
    ++io_purposes[category].single_groups;
    io_purposes[category].waits+=dmindex::rdma_observation::difference(
        observation.counts.futures[0],observed_before);
  }
  perf.Stop(rdma_perf_0);
}

task<> DartRdmaCtx::read_batch(std::span<const DartRemoteRead> reads,
                               DartRdmaPurpose purpose) {
  auto prepare_scope=scan_trace.enter(ScanPart::IoPrepare);
  constexpr size_t kMaxDoorbellReads = kDmindexMaxDoorbellWqes;
  size_t logical_reads = 0;
  for (const auto& request : reads) {
    if (request.len == 0) continue;
    ++logical_reads;
    if (!check_laddr_in_mr("read_batch", alloc_, request.local, request.len,
                           client_ ? client_->lkey() : 0)) {
      std::abort();
    }
    check_raddr_in_mr("read_batch", request.fptr, request.len);
    const DartRdmaPurpose request_purpose =
        request.purpose == DartRdmaPurpose::Other ? purpose
                                                  : request.purpose;
    count_observed_read(request_purpose,request.len);
    ++stats_.read_ops;
    stats_.read_bytes += request.len;
    const uint32_t request_mem_id = fptr_mem_id(request.fptr);
    ++stats_.read_ops_by_mem[request_mem_id];
    stats_.read_bytes_by_mem[request_mem_id] += request.len;
    if (request_purpose == DartRdmaPurpose::InternalNode) {
      ++stats_.internal_read_ops;
      stats_.internal_read_bytes += request.len;
    } else if (request_purpose == DartRdmaPurpose::LeafRecord) {
      ++stats_.leaf_record_read_ops;
      stats_.leaf_record_read_bytes += request.len;
    } else if (request_purpose == DartRdmaPurpose::ParentSlot) {
      ++stats_.parent_slot_read_ops;
    }
    ++stats_.doorbell_read_ops;
    if (request_purpose == DartRdmaPurpose::InternalNode) {
      ++stats_.doorbell_internal_read_ops;
    } else if (request_purpose == DartRdmaPurpose::LeafRecord) {
      ++stats_.doorbell_leaf_record_read_ops;
    } else if (request_purpose == DartRdmaPurpose::ParentSlot) {
      ++stats_.doorbell_parent_slot_read_ops;
    } else {
      ++stats_.doorbell_other_read_ops;
    }
  }
  dart_record_dependent_address_stage(stats_, logical_reads);
  for (uint32_t mem_id = 0; mem_id < mr_bounds_.size(); ++mem_id) {
    std::vector<SingleRead> group;
    std::array<bool, 4> group_purposes{};
    group.reserve(std::min(reads.size(), kMaxDoorbellReads));
    auto record_group_purpose = [&]() {
      const size_t categories =
          static_cast<size_t>(group_purposes[0]) +
          static_cast<size_t>(group_purposes[1]) +
          static_cast<size_t>(group_purposes[2]) +
          static_cast<size_t>(group_purposes[3]);
      if (categories != 1) {
        ++stats_.doorbell_mixed_batches;
      } else if (group_purposes[0]) {
        ++stats_.doorbell_internal_only_batches;
      } else if (group_purposes[1]) {
        ++stats_.doorbell_leaf_only_batches;
      } else if (group_purposes[2]) {
        ++stats_.doorbell_parent_slot_only_batches;
      } else {
        ++stats_.doorbell_other_only_batches;
      }
      group_purposes = {};
    };
    for (const auto& request : reads) {
      if (request.len == 0 || fptr_mem_id(request.fptr) != mem_id) continue;
      const DartRdmaPurpose request_purpose =
          request.purpose == DartRdmaPurpose::Other ? purpose
                                                    : request.purpose;
      if (request_purpose == DartRdmaPurpose::InternalNode) {
        group_purposes[0] = true;
      } else if (request_purpose == DartRdmaPurpose::LeafRecord) {
        group_purposes[1] = true;
      } else if (request_purpose == DartRdmaPurpose::ParentSlot) {
        group_purposes[2] = true;
      } else {
        group_purposes[3] = true;
      }
      group.emplace_back(make_raddr(request.fptr), request.local, request.len);
      if (group.size() == kMaxDoorbellReads) {
        auto rdma_perf_1 = perf.Start(dmindex::perf::Metric::ReadBatch);
        const unsigned category=batch_purpose(group_purposes);
      const auto observed_before=observation.counts.futures[0];
      {
        auto io_scope=scan_trace.enter(io_part(category));
        co_await observe_submit([&]{return dmindex::rdma::Transport(*ctx_).read_batch(group);});
      }
      if(observation_enabled) {
        auto &x=io_purposes[category];++x.batch_groups;x.batch_wr+=group.size();
        x.waits+=dmindex::rdma_observation::difference(
            observation.counts.futures[0],observed_before);
      }
        perf.Stop(rdma_perf_1);
        ++stats_.doorbell_read_batches;
        record_group_purpose();
        group.clear();
      }
    }
    if (!group.empty()) {
      auto rdma_perf_2 = perf.Start(dmindex::perf::Metric::ReadBatch);
      const unsigned category=batch_purpose(group_purposes);
      const auto observed_before=observation.counts.futures[0];
      {
        auto io_scope=scan_trace.enter(io_part(category));
        co_await observe_submit([&]{return dmindex::rdma::Transport(*ctx_).read_batch(group);});
      }
      if(observation_enabled) {
        auto &x=io_purposes[category];++x.batch_groups;x.batch_wr+=group.size();
        x.waits+=dmindex::rdma_observation::difference(
            observation.counts.futures[0],observed_before);
      }
      perf.Stop(rdma_perf_2);
      ++stats_.doorbell_read_batches;
      record_group_purpose();
    }
  }
}

task<> DartRdmaCtx::write(uint64_t fptr, void* lbuf, uint32_t len,
                          DartRdmaPurpose purpose) {
  if (!check_laddr_in_mr("write", alloc_, lbuf, len,
                          client_ ? client_->lkey() : 0)) {
    std::abort();
  }
  uint32_t mem_id = fptr_mem_id(fptr);
  check_raddr_in_mr("write", fptr, len);
  ++stats_.write_ops;
  stats_.write_bytes += len;
  ++stats_.write_ops_by_mem[mem_id];
  stats_.write_bytes_by_mem[mem_id] += len;
  if (purpose == DartRdmaPurpose::InternalNode) {
    ++stats_.internal_write_ops;
    stats_.internal_write_bytes += len;
  } else if (purpose == DartRdmaPurpose::RecordPublish) {
    ++stats_.record_write_ops;
    stats_.record_write_bytes += len;
  }
  auto rdma_perf_3 = perf.Start(dmindex::perf::Metric::Write);
  auto io_scope=scan_trace.enter(ScanPart::Write);
  co_await observe_submit([&]{return ctx_->write(make_raddr(fptr), lbuf, len);});
  perf.Stop(rdma_perf_3);
}

task<bool> DartRdmaCtx::cas(uint64_t fptr, uint64_t& cmp, uint64_t swap,
                            DartRdmaPurpose purpose) {
  // CAS requires a registered local buffer.  Copy compare value into the
  // pre-allocated MR buffer, run CAS, then copy the returned old value back.
  if (!cas_buf_) {
    std::fprintf(stderr, "[DART RDMA] cas called without registered cas_buf\n");
    std::fflush(stderr);
    std::abort();
  }
  *cas_buf_ = cmp;
  auto rdma_perf_4 = perf.Start(dmindex::perf::Metric::Atomic);
  auto io_scope=scan_trace.enter(ScanPart::Atomic);
  bool ok = co_await observe_submit([&]{return ctx_->cas(make_raddr(fptr), *cas_buf_, swap);});
  perf.Stop(rdma_perf_4);
  ++stats_.cas_ops;
  if (purpose == DartRdmaPurpose::MutationLock)
    ++stats_.lock_cas_ops;
  else if (purpose == DartRdmaPurpose::RecordPublish)
    ++stats_.publish_cas_ops;
  if (ok) {
    ++stats_.cas_success;
  } else {
    ++stats_.cas_fail;
  }
  cmp = *cas_buf_;
  co_return ok;
}

task<uint64_t> DartRdmaCtx::faa(uint64_t fptr, uint64_t add) {
  if (!faa_buf_) {
    std::fprintf(stderr, "[DART RDMA] faa called without registered faa_buf\n");
    std::fflush(stderr);
    std::abort();
  }
  check_raddr_in_mr("faa", fptr, sizeof(uint64_t));
  auto rdma_perf_5 = perf.Start(dmindex::perf::Metric::Atomic);
  auto io_scope=scan_trace.enter(ScanPart::Atomic);
  uint64_t old = co_await observe_submit([&]{return ctx_->faa(make_raddr(fptr), add);});
  perf.Stop(rdma_perf_5);
  ++stats_.faa_ops;
  *faa_buf_ = old;
  co_return *faa_buf_;
}

// ---------------------------------------------------------------------------
// DartRdmaCluster
// ---------------------------------------------------------------------------


} // namespace dart
} // namespace index_bench
