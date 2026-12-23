#include "deft/deft_rdma_ctx.h"

#include "deft/deft_node.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <stdexcept>

namespace index_bench::deft {
namespace {

uint64_t align_up_u64(uint64_t value, uint64_t align) {
  if (align == 0) return value;
  const uint64_t rem = value % align;
  if (rem == 0) return value;
  return value + (align - rem);
}

uint64_t align_down_u64(uint64_t value, uint64_t align) {
  if (align == 0) return value;
  return value - (value % align);
}

}  // namespace

DeftRdmaCtx::DeftRdmaCtx(rdma_client* client, rdma_ctx* ctx,
                         BufferAlloc* alloc,
                         std::vector<DeftRemoteRegion> remote_regions,
                         uint8_t preferred_mem_id)
    : client_(client),
      ctx_(ctx),
      alloc_(alloc),
      remote_regions_(std::move(remote_regions)),
      next_alloc_mem_id_(preferred_mem_id) {
  if (!client_ || !ctx_ || !alloc_) {
    throw std::invalid_argument("DeftRdmaCtx: null client/ctx/alloc");
  }
  if (remote_regions_.empty() ||
      remote_regions_.size() > DeftRdmaStats::kMaxMemoryNodes) {
    throw std::invalid_argument("DeftRdmaCtx: invalid remote region count");
  }
  if (next_alloc_mem_id_ >= remote_regions_.size()) {
    throw std::invalid_argument("DeftRdmaCtx: invalid preferred MN");
  }
  for (const auto& region : remote_regions_) {
    if (region.base == 0 || region.len == 0) {
      throw std::invalid_argument("DeftRdmaCtx: invalid remote region");
    }
  }
}

void DeftRdmaCtx::init_remote_page_slices(uint64_t alloc_start_offset,
                                          uint64_t page_size,
                                          uint32_t global_coro_id,
                                          uint32_t total_coros) {
  if (page_size == 0 || total_coros == 0 ||
      global_coro_id >= total_coros) {
    throw std::invalid_argument("DeftRdmaCtx: invalid remote page slice");
  }

  alloc_slices_.clear();
  alloc_slices_.reserve(remote_regions_.size());
  for (const auto& region : remote_regions_) {
    if (alloc_start_offset >= region.len) {
      throw std::invalid_argument("DeftRdmaCtx: page pool exceeds remote MR");
    }
    const uint64_t pool_start =
        align_up_u64(alloc_start_offset, page_size);
    if (pool_start >= region.len) {
      throw std::runtime_error("DeftRdmaCtx: remote page pool is empty");
    }
    const uint64_t pool_len = region.len - pool_start;
    uint64_t per_coro = pool_len / total_coros;
    per_coro = align_down_u64(per_coro, page_size);
    if (per_coro < page_size) {
      throw std::runtime_error("DeftRdmaCtx: remote page slice too small");
    }

    const uint64_t slice_start =
        pool_start + static_cast<uint64_t>(global_coro_id) * per_coro;
    const uint64_t slice_end =
        (global_coro_id + 1 == total_coros) ? region.len
                                            : slice_start + per_coro;

    RemoteAllocSlice slice;
    slice.start = align_up_u64(slice_start, page_size);
    slice.end = align_down_u64(slice_end, page_size);
    slice.now = slice.start;
    if (slice.start + page_size > slice.end ||
        slice.start + page_size < slice.start) {
      throw std::runtime_error(
          "DeftRdmaCtx: invalid remote page slice bounds");
    }
    alloc_slices_.push_back(slice);
  }
}

bool DeftRdmaCtx::allocate_remote_bytes(uint64_t bytes, uint64_t alignment,
                                        uint64_t& out_offset) noexcept {
  if (bytes == 0 || alloc_slices_.empty()) return false;
  if (alignment == 0) alignment = 1;
  for (size_t attempt = 0; attempt < alloc_slices_.size(); ++attempt) {
    const uint8_t mem_id = static_cast<uint8_t>(
        (next_alloc_mem_id_ + attempt) % alloc_slices_.size());
    auto& slice = alloc_slices_[mem_id];
    const uint64_t next = align_up_u64(slice.now, alignment);
    if (next + bytes > slice.end || next + bytes < next) continue;

    out_offset = deft_addr_make(mem_id, next);
    slice.now = next + bytes;
    next_alloc_mem_id_ =
        static_cast<uint8_t>((mem_id + 1) % alloc_slices_.size());
    ++stats_.remote_alloc_ops;
    stats_.remote_alloc_bytes += bytes;
    ++stats_.remote_alloc_ops_by_mn[mem_id];
    stats_.remote_alloc_bytes_by_mn[mem_id] += bytes;
    return true;
  }
  return false;
}

bool DeftRdmaCtx::allocate_remote_page(uint64_t page_size,
                                       uint64_t& out_offset) noexcept {
  if (!allocate_remote_bytes(page_size, page_size, out_offset)) return false;
  ++stats_.page_alloc_ops;
  stats_.page_alloc_bytes += page_size;
  return true;
}

r_addr DeftRdmaCtx::make_raddr(uint64_t offset) const noexcept {
  r_addr addr;
  addr.mem_id = deft_addr_mem_id(offset);
  addr.p_addr =
      remote_regions_[addr.mem_id].base + deft_raddr_remote_offset(offset);
  return addr;
}

void DeftRdmaCtx::check_remote_bounds(const char* op, uint64_t offset,
                                      uint32_t len) const {
  const uint8_t mem_id = deft_addr_mem_id(offset);
  const uint64_t remote_offset = deft_raddr_remote_offset(offset);
  if (mem_id >= remote_regions_.size() ||
      remote_offset + len > remote_regions_[mem_id].len ||
      remote_offset + len < remote_offset) {
    std::fprintf(stderr,
                 "[Deft RDMA] %s out of remote bounds mem_id=%u "
                 "offset=%lu len=%u remote_len=%lu\n",
                 op, static_cast<unsigned>(mem_id), remote_offset, len,
                 mem_id < remote_regions_.size()
                     ? remote_regions_[mem_id].len
                     : 0);
    std::fflush(stderr);
    std::abort();
  }
}

void DeftRdmaCtx::check_local_bounds(const char* op, const void* lbuf,
                                     uint32_t len) const {
  const char* base = static_cast<const char*>(alloc_->base());
  const char* ptr = static_cast<const char*>(lbuf);
  const size_t cap = alloc_->capacity();
  if (ptr < base || ptr + len > base + cap || ptr + len < ptr) {
    std::fprintf(stderr,
                 "[Deft RDMA] %s local buffer outside MR lbuf=%p len=%u "
                 "mr=[%p,%p)\n",
                 op, lbuf, len, static_cast<const void*>(base),
                 static_cast<const void*>(base + cap));
    std::fflush(stderr);
    std::abort();
  }
}

task<> DeftRdmaCtx::read(uint64_t offset, void* lbuf, uint32_t len,
                         DeftRdmaPurpose purpose) {
  check_remote_bounds("read", offset, len);
  check_local_bounds("read", lbuf, len);
  ++stats_.read_ops;
  stats_.read_bytes += len;
  ++stats_.read_ops_by_mn[deft_addr_mem_id(offset)];
  stats_.read_bytes_by_mn[deft_addr_mem_id(offset)] += len;
  record_read_purpose(purpose, 1, len);
  ++stats_.read_completion_groups;
  deft_record_dependent_address_stage(stats_);
  auto rdma_perf_0 = perf.Start(dmindex::perf::Metric::Read);
  co_await dmindex::rdma::Transport(*ctx_).read(make_raddr(offset), lbuf, len);
  perf.Stop(rdma_perf_0);
}

task<> DeftRdmaCtx::read_batch(const std::vector<DeftRemoteRead>& reads,
                               DeftRdmaPurpose purpose) {
  constexpr size_t kMaxDoorbellReads = kDmindexMaxDoorbellWqes;
  std::array<std::vector<const DeftRemoteRead*>,
             DeftRdmaStats::kMaxMemoryNodes>
      reads_by_mn;
  size_t logical_reads = 0;
  for (const auto& read_req : reads) {
    if (read_req.len == 0) continue;
    ++logical_reads;
    const uint8_t mem_id = deft_addr_mem_id(read_req.offset);
    check_remote_bounds("read_batch", read_req.offset, read_req.len);
    check_local_bounds("read_batch", read_req.local, read_req.len);
    reads_by_mn[mem_id].push_back(&read_req);
  }
  deft_record_dependent_address_stage(stats_, logical_reads);

  for (uint8_t mem_id = 0; mem_id < remote_regions_.size(); ++mem_id) {
    const auto& grouped = reads_by_mn[mem_id];
    for (size_t begin = 0; begin < grouped.size();
         begin += kMaxDoorbellReads) {
      const size_t end =
          std::min(grouped.size(), begin + kMaxDoorbellReads);
      std::vector<SingleRead> batch;
      batch.reserve(end - begin);
      uint64_t batch_bytes = 0;
      for (size_t i = begin; i < end; ++i) {
        const auto& read_req = *grouped[i];
        batch.emplace_back(make_raddr(read_req.offset), read_req.local,
                           read_req.len);
        batch_bytes += read_req.len;
      }
      if (batch.empty()) continue;
      ++stats_.read_doorbell_batches;
      stats_.read_doorbell_wqes += batch.size();
      stats_.read_doorbell_bytes += batch_bytes;
      stats_.read_ops += batch.size();
      stats_.read_bytes += batch_bytes;
      stats_.read_ops_by_mn[mem_id] += batch.size();
      stats_.read_bytes_by_mn[mem_id] += batch_bytes;
      for (size_t i = begin; i < end; ++i) {
        const DeftRemoteRead& read_req = *grouped[i];
        record_read_purpose(deft_effective_read_purpose(read_req, purpose),
                            1, read_req.len);
      }
      ++stats_.read_completion_groups;
      auto rdma_perf_1 = perf.Start(dmindex::perf::Metric::ReadBatch);
      co_await dmindex::rdma::Transport(*ctx_).read_batch(batch);
      perf.Stop(rdma_perf_1);
    }
  }
}

void DeftRdmaCtx::read_no_wait(uint64_t offset, void* lbuf, uint32_t len,
                               DeftRdmaPurpose purpose) {
  check_remote_bounds("read_no_wait", offset, len);
  check_local_bounds("read_no_wait", lbuf, len);
  ++stats_.pure_read_ops;
  ++stats_.read_ops;
  stats_.read_bytes += len;
  ++stats_.read_ops_by_mn[deft_addr_mem_id(offset)];
  stats_.read_bytes_by_mn[deft_addr_mem_id(offset)] += len;
  record_read_purpose(purpose, 1, len);
  auto submit_perf_0 = perf.Start(dmindex::perf::Metric::ReadSubmit);
  ctx_->pure_read(make_raddr(offset), lbuf, len);
  perf.Stop(submit_perf_0);
}

task<> DeftRdmaCtx::write(uint64_t offset, const void* lbuf, uint32_t len,
                          DeftRdmaPurpose purpose) {
  check_remote_bounds("write", offset, len);
  check_local_bounds("write", lbuf, len);
  ++stats_.write_ops;
  stats_.write_bytes += len;
  ++stats_.write_ops_by_mn[deft_addr_mem_id(offset)];
  stats_.write_bytes_by_mn[deft_addr_mem_id(offset)] += len;
  record_write_purpose(purpose, 1, len);
  ++stats_.write_completion_groups;
  auto rdma_perf_2 = perf.Start(dmindex::perf::Metric::Write);
  co_await ctx_->write(make_raddr(offset), const_cast<void*>(lbuf), len);
  perf.Stop(rdma_perf_2);
}

void DeftRdmaCtx::write_no_wait(uint64_t offset, const void* lbuf,
                                uint32_t len, DeftRdmaPurpose purpose) {
  check_remote_bounds("write_no_wait", offset, len);
  check_local_bounds("write_no_wait", lbuf, len);
  ++stats_.pure_write_ops;
  ++stats_.write_ops;
  stats_.write_bytes += len;
  ++stats_.write_ops_by_mn[deft_addr_mem_id(offset)];
  stats_.write_bytes_by_mn[deft_addr_mem_id(offset)] += len;
  record_write_purpose(purpose, 1, len);
  auto submit_perf_1 = perf.Start(dmindex::perf::Metric::WriteSubmit);
  ctx_->pure_write(make_raddr(offset), const_cast<void*>(lbuf), len);
  perf.Stop(submit_perf_1);
}

task<bool> DeftRdmaCtx::cas(uint64_t offset, uint64_t& cmp, uint64_t swap,
                            DeftRdmaPurpose purpose) {
  check_remote_bounds("cas", offset, sizeof(uint64_t));
  ++stats_.cas_ops;
  ++stats_.atomic_ops_by_mn[deft_addr_mem_id(offset)];
  record_atomic_purpose(purpose);
  ++stats_.atomic_completion_groups;
  auto rdma_perf_3 = perf.Start(dmindex::perf::Metric::Atomic);
  auto rdma_result = co_await ctx_->cas(make_raddr(offset), cmp, swap);
  perf.Stop(rdma_perf_3);
  co_return rdma_result;
}

void DeftRdmaCtx::cas_mask_no_wait(uint64_t offset, uint64_t* cmp,
                                   uint64_t swap, uint64_t mask,
                                   DeftRdmaPurpose purpose) {
  check_remote_bounds("cas_mask_no_wait", offset, sizeof(uint64_t));
  check_local_bounds("cas_mask_no_wait", cmp, sizeof(uint64_t));
  ++stats_.cas_mask_ops;
  ++stats_.atomic_ops_by_mn[deft_addr_mem_id(offset)];
  record_atomic_purpose(purpose);
  auto submit_perf_2 = perf.Start(dmindex::perf::Metric::AtomicSubmit);
  ctx_->pure_dev_cas_mask(make_raddr(offset), cmp, swap, mask);
  perf.Stop(submit_perf_2);
}

task<uint64_t> DeftRdmaCtx::faa(uint64_t offset, uint64_t add,
                                DeftRdmaPurpose purpose) {
  check_remote_bounds("faa", offset, sizeof(uint64_t));
  ++stats_.faa_ops;
  ++stats_.atomic_ops_by_mn[deft_addr_mem_id(offset)];
  record_atomic_purpose(purpose);
  ++stats_.atomic_completion_groups;
  auto rdma_perf_4 = perf.Start(dmindex::perf::Metric::Atomic);
  auto rdma_result = co_await ctx_->faa(make_raddr(offset), add);
  perf.Stop(rdma_perf_4);
  co_return rdma_result;
}

task<uint64_t> DeftRdmaCtx::faa_mask(uint64_t offset, uint64_t add,
                                     uint64_t mask,
                                     DeftRdmaPurpose purpose) {
  check_remote_bounds("faa_mask", offset, sizeof(uint64_t));
  ++stats_.faa_mask_ops;
  ++stats_.atomic_ops_by_mn[deft_addr_mem_id(offset)];
  record_atomic_purpose(purpose);
  ++stats_.atomic_completion_groups;
  uint64_t old = 0;
  auto rdma_perf_5 = perf.Start(dmindex::perf::Metric::Atomic);
  (void)co_await ctx_->dev_faa_mask(make_raddr(offset), old, add, mask);
  perf.Stop(rdma_perf_5);
  co_return old;
}

task<uint64_t> DeftRdmaCtx::faa_mask_then_read(
    uint64_t faa_offset, uint64_t add, uint64_t mask, uint64_t* old,
    uint64_t read_offset, void* read_buf, uint32_t read_len,
    DeftRdmaPurpose faa_purpose, DeftRdmaPurpose read_purpose) {
  check_remote_bounds("faa_mask_then_read.faa", faa_offset,
                      sizeof(uint64_t));
  check_local_bounds("faa_mask_then_read.old", old, sizeof(uint64_t));
  check_remote_bounds("faa_mask_then_read.read", read_offset, read_len);
  check_local_bounds("faa_mask_then_read.read_buf", read_buf, read_len);

  if (deft_addr_mem_id(faa_offset) != deft_addr_mem_id(read_offset)) {
    throw std::invalid_argument(
        "DeftRdmaCtx: FAA/read doorbell crosses memory nodes");
  }

  ++stats_.faa_mask_ops;
  ++stats_.atomic_ops_by_mn[deft_addr_mem_id(faa_offset)];
  record_atomic_purpose(faa_purpose);
  ++stats_.read_ops;
  stats_.read_bytes += read_len;
  ++stats_.read_ops_by_mn[deft_addr_mem_id(read_offset)];
  stats_.read_bytes_by_mn[deft_addr_mem_id(read_offset)] += read_len;
  record_read_purpose(read_purpose, 1, read_len);
  ++stats_.faa_read_batches;
  stats_.faa_read_wqes += 2;
  ++stats_.read_completion_groups;
  deft_record_dependent_address_stage(stats_);

  // Both WQEs use the coroutine's QP. The signaled read completion therefore
  // also guarantees completion of the preceding unsignaled masked FAA.
  auto rdma_perf_6 = perf.Start(dmindex::perf::Metric::AtomicBatch);
  ctx_->pure_dev_faa_mask(make_raddr(faa_offset), old, add, mask);
  co_await dmindex::rdma::Transport(*ctx_).read(make_raddr(read_offset), read_buf, read_len);
  perf.Stop(rdma_perf_6);
  co_return *old;
}

void DeftRdmaCtx::faa_mask_no_wait(uint64_t offset, uint64_t add,
                                   uint64_t mask, uint64_t* old,
                                   DeftRdmaPurpose purpose) {
  check_remote_bounds("faa_mask_no_wait", offset, sizeof(uint64_t));
  check_local_bounds("faa_mask_no_wait", old, sizeof(uint64_t));
  ++stats_.faa_mask_ops;
  ++stats_.atomic_ops_by_mn[deft_addr_mem_id(offset)];
  record_atomic_purpose(purpose);
  auto submit_perf_4 = perf.Start(dmindex::perf::Metric::AtomicSubmit);
  ctx_->pure_dev_faa_mask(make_raddr(offset), old, add, mask);
  perf.Stop(submit_perf_4);
}

void DeftRdmaCtx::record_read_purpose(DeftRdmaPurpose purpose, uint64_t ops,
                                      uint64_t bytes) noexcept {
  switch (purpose) {
    case DeftRdmaPurpose::Metadata:
      stats_.metadata_read_ops += ops;
      stats_.metadata_read_bytes += bytes;
      break;
    case DeftRdmaPurpose::Page:
      stats_.page_read_ops += ops;
      stats_.page_read_bytes += bytes;
      break;
    case DeftRdmaPurpose::Record:
      stats_.record_read_ops += ops;
      stats_.record_read_bytes += bytes;
      break;
    default:
      break;
  }
}

void DeftRdmaCtx::record_write_purpose(DeftRdmaPurpose purpose, uint64_t ops,
                                       uint64_t bytes) noexcept {
  switch (purpose) {
    case DeftRdmaPurpose::Metadata:
      stats_.metadata_write_ops += ops;
      stats_.metadata_write_bytes += bytes;
      break;
    case DeftRdmaPurpose::Page:
      stats_.page_write_ops += ops;
      stats_.page_write_bytes += bytes;
      break;
    case DeftRdmaPurpose::Record:
      stats_.record_write_ops += ops;
      stats_.record_write_bytes += bytes;
      break;
    default:
      break;
  }
}

void DeftRdmaCtx::record_atomic_purpose(DeftRdmaPurpose purpose) noexcept {
  switch (purpose) {
    case DeftRdmaPurpose::Lock:
      ++stats_.lock_atomic_ops;
      break;
    case DeftRdmaPurpose::Publish:
      ++stats_.publish_atomic_ops;
      break;
    default:
      ++stats_.other_atomic_ops;
      break;
  }
}


} // namespace index_bench::deft
