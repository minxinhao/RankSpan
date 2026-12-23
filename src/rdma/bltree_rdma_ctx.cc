#include "rdma/bltree_rdma_ctx.h"

#include <cstdio>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace index_bench::bltree {

namespace {


}  // namespace

BlTreeRdmaCtx::BlTreeRdmaCtx(rdma_client* client, rdma_ctx* ctx,
                             BufferAlloc* alloc,
                             std::vector<BlTreeRemoteSegment> remote_segments)
    : client_(client),
      ctx_(ctx),
      alloc_(alloc),
      remote_segments_(std::move(remote_segments)) {
  if (!client_ || !ctx_ || !alloc_) {
    throw std::invalid_argument("BlTreeRdmaCtx: null client/ctx/alloc");
  }
  if (remote_segments_.empty()) {
    throw std::invalid_argument("BlTreeRdmaCtx: no remote segment");
  }
  remote_rkey_ = remote_segments_.front().rkey;
  remote_base_ = remote_segments_.front().base;
  remote_len_ = 0;
  for (const auto& segment : remote_segments_) {
    if (segment.len == 0) {
      throw std::invalid_argument("BlTreeRdmaCtx: zero-sized remote segment");
    }
    if (remote_len_ + segment.len < remote_len_) {
      throw std::invalid_argument("BlTreeRdmaCtx: remote segment length overflow");
    }
    remote_len_ += segment.len;
  }
}

rdma_conn* BlTreeRdmaCtx::conn() const noexcept {
  auto [conn, back_conn, rkey] = ctx_->get_conn(0);
  (void)back_conn;
  (void)rkey;
  return conn;
}

uint32_t BlTreeRdmaCtx::lkey() const noexcept {
  return ctx_->get_lkey();
}

r_addr BlTreeRdmaCtx::make_raddr(uint64_t offset) const noexcept {
  return map_offset(offset).first;
}

std::pair<r_addr, uint64_t> BlTreeRdmaCtx::map_offset(uint64_t offset) const {
  uint64_t logical_begin = 0;
  for (uint32_t m = 0; m < remote_segments_.size(); ++m) {
    const auto& segment = remote_segments_[m];
    const uint64_t logical_end = logical_begin + segment.len;
    if (offset < logical_end) {
      const uint64_t in_segment = offset - logical_begin;
      return {r_addr(m, segment.base + in_segment), logical_end - offset};
    }
    logical_begin = logical_end;
  }
  throw std::out_of_range("BL-Tree logical remote offset outside segments");
}

void BlTreeRdmaCtx::check_remote_bounds(const char* op, uint64_t offset,
                                        uint32_t len) const {
  if (offset + len > remote_len_ || offset + len < offset) {
    std::fprintf(stderr,
                 "[BL-Tree RDMA] %s out of remote bounds offset=%lu len=%u "
                 "remote_len=%lu\n",
                 op, offset, len, remote_len_);
    std::fflush(stderr);
    std::abort();
  }
}

void BlTreeRdmaCtx::check_local_bounds(const char* op, const void* lbuf,
                                       uint32_t len) const {
  const char* base = static_cast<const char*>(alloc_->base());
  const char* ptr = static_cast<const char*>(lbuf);
  const size_t cap = alloc_->capacity();
  if (ptr < base || ptr + len > base + cap || ptr + len < ptr) {
    std::fprintf(stderr,
                 "[BL-Tree RDMA] %s local buffer outside MR lbuf=%p len=%u "
                 "mr=[%p,%p)\n",
                 op, lbuf, len, static_cast<const void*>(base),
                 static_cast<const void*>(base + cap));
    std::fflush(stderr);
    std::abort();
  }
}

task<> BlTreeRdmaCtx::read(uint64_t offset, void* lbuf, uint32_t len) {
  check_remote_bounds("read", offset, len);
  check_local_bounds("read", lbuf, len);
  char* local = static_cast<char*>(lbuf);
  uint64_t cursor = offset;
  uint32_t remaining = len;
  while (remaining != 0) {
    const auto [addr, segment_remaining] = map_offset(cursor);
    const uint32_t chunk = static_cast<uint32_t>(
        std::min<uint64_t>(segment_remaining, remaining));
    co_await ctx_->read(addr, local, chunk);
    cursor += chunk;
    local += chunk;
    remaining -= chunk;
  }
}

task<bool> BlTreeRdmaCtx::try_doorbell_read_same_mn(
    const std::vector<BlTreeRdmaReadReq>& reads) {
  if (reads.empty()) {
    co_return true;
  }
  if (reads.size() > kMaxDoorbellReadBatch) {
    co_return false;
  }

  std::vector<SingleRead> inner;
  inner.reserve(reads.size());
  std::optional<uint32_t> mem_id;
  for (const auto& read_req : reads) {
    if (read_req.len == 0) {
      continue;
    }
    check_remote_bounds("doorbell_read", read_req.offset, read_req.len);
    check_local_bounds("doorbell_read", read_req.local, read_req.len);
    const auto [addr, segment_remaining] = map_offset(read_req.offset);
    if (segment_remaining < read_req.len) {
      co_return false;
    }
    if (!mem_id.has_value()) {
      mem_id = addr.mem_id;
    } else if (*mem_id != addr.mem_id) {
      co_return false;
    }
    inner.emplace_back(addr, read_req.local, read_req.len);
  }
  if (inner.empty()) {
    co_return true;
  }

  co_await ctx_->doorbell_read(inner);
  co_return true;
}

task<> BlTreeRdmaCtx::write(uint64_t offset, const void* lbuf, uint32_t len) {
  check_remote_bounds("write", offset, len);
  check_local_bounds("write", lbuf, len);
  const char* local = static_cast<const char*>(lbuf);
  uint64_t cursor = offset;
  uint32_t remaining = len;
  while (remaining != 0) {
    const auto [addr, segment_remaining] = map_offset(cursor);
    const uint32_t chunk = static_cast<uint32_t>(
        std::min<uint64_t>(segment_remaining, remaining));
    co_await ctx_->write(addr, const_cast<char*>(local), chunk);
    cursor += chunk;
    local += chunk;
    remaining -= chunk;
  }
}

task<bool> BlTreeRdmaCtx::try_doorbell_write_same_mn(
    const std::vector<BlTreeRdmaWriteReq>& writes) {
  if (writes.empty()) {
    co_return true;
  }
  if (writes.size() > kMaxDoorbellReadBatch) {
    co_return false;
  }

  std::vector<SingleWrite> inner;
  inner.reserve(writes.size());
  std::optional<uint32_t> mem_id;
  for (const auto& write_req : writes) {
    if (write_req.len == 0) {
      continue;
    }
    check_remote_bounds("doorbell_write", write_req.offset, write_req.len);
    check_local_bounds("doorbell_write", write_req.local, write_req.len);
    const auto [addr, segment_remaining] = map_offset(write_req.offset);
    if (segment_remaining < write_req.len) {
      co_return false;
    }
    if (!mem_id.has_value()) {
      mem_id = addr.mem_id;
    } else if (*mem_id != addr.mem_id) {
      co_return false;
    }
    inner.emplace_back(addr, const_cast<void*>(write_req.local),
                       write_req.len);
  }
  if (inner.empty()) {
    co_return true;
  }

  co_await ctx_->doorbell_write(inner);
  co_return true;
}

task<uint64_t> BlTreeRdmaCtx::faa(uint64_t offset, uint64_t add) {
  check_remote_bounds("faa", offset, sizeof(uint64_t));
  co_return co_await ctx_->faa(make_raddr(offset), add);
}

task<bool> BlTreeRdmaCtx::cas_n(uint64_t offset, uint64_t cmp, uint64_t swap) {
  check_remote_bounds("cas_n", offset, sizeof(uint64_t));
  co_return co_await ctx_->cas_n(make_raddr(offset), cmp, swap);
}


} // namespace index_bench::bltree
