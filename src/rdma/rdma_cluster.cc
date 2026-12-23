#include "rdma/rdma_cluster.h"
#include "rdma/hosts.h"
#include "rdma/bltree_rdma_ctx.h"
#include <limits>
#include <stdexcept>

namespace index_bench::bltree {
using runtime_detail::split_hosts;
BlTreeRdmaCluster::BlTreeRdmaCluster(
    const std::string& dev_name, int ib_port, int gid_idx,
    uint32_t thread_per_compute, uint32_t coro_per_thread,
    uint32_t num_mem_machine, const std::string& host, int port,
    uint32_t mr_id, uint64_t tempmp_size, uint64_t buf_per_coro_mb,
    int max_coro, int cq_size)
    : thread_per_compute_(thread_per_compute),
      coro_per_thread_(coro_per_thread) {
  dev_.reset(new rdma_dev(dev_name.empty() ? nullptr : dev_name.c_str(),
                          ib_port, gid_idx));

  const std::vector<std::string> hosts = split_hosts(host);
  if (hosts.size() > 1) {
    num_mem_machine = static_cast<uint32_t>(hosts.size());
  }

  clients_.resize(thread_per_compute_);
  thread_conns_.resize(thread_per_compute_);
  for (uint32_t t = 0; t < thread_per_compute_; ++t) {
    clients_[t].reset(new rdma_client(
        *dev_, so_qp_cap, static_cast<int>(tempmp_size), max_coro, cq_size));
    thread_conns_[t].resize(num_mem_machine);
    for (uint32_t m = 0; m < num_mem_machine; ++m) {
      const std::string& target_host =
          hosts.size() == 1 ? hosts.front() : hosts.at(m);
      thread_conns_[t][m] = clients_[t]->connect(target_host.c_str(), port);
    }
  }

  rmrs_.resize(num_mem_machine);
  for (uint32_t m = 0; m < num_mem_machine; ++m) {
    rmrs_[m] = clients_[0]->run(thread_conns_[0][m]->query_remote_mr(mr_id));
  }
  if (rmrs_.empty()) {
    throw std::runtime_error("BlTreeRdmaCluster: no remote MR");
  }

  const uint64_t per_coro_size = buf_per_coro_mb * kBytesPerMB;
  const uint32_t local_coros = thread_per_compute_ * coro_per_thread_;
  local_mrs_.resize(thread_per_compute_, nullptr);
  ctxs_.resize(local_coros);
  allocs_.resize(local_coros);
  bltree_ctxs_.resize(local_coros);

  for (uint32_t t = 0; t < thread_per_compute_; ++t) {
    const uint64_t per_thread_size = per_coro_size * coro_per_thread_;
    if (per_thread_size == 0 ||
        per_thread_size > std::numeric_limits<size_t>::max()) {
      throw std::runtime_error("BlTreeRdmaCluster: invalid local MR size");
    }
    local_mrs_[t] =
        dev_->create_mr(static_cast<size_t>(per_thread_size), nullptr);
    if (!local_mrs_[t]) {
      throw std::runtime_error("BlTreeRdmaCluster: create_mr failed");
    }

    char* mr_base = static_cast<char*>(local_mrs_[t]->addr);
    for (uint32_t c = 0; c < coro_per_thread_; ++c) {
      const size_t idx = static_cast<size_t>(t) * coro_per_thread_ + c;
      char* cbase = mr_base + static_cast<size_t>(c) * per_coro_size;
      allocs_[idx].reset(new BufferAlloc(cbase, per_coro_size));
      ctxs_[idx].reset(new rdma_ctx(local_mrs_[t]->lkey, false));
      for (uint32_t m = 0; m < num_mem_machine; ++m) {
        ctxs_[idx]->add_rkey_conn(thread_conns_[t][m], thread_conns_[t][m],
                                  rmrs_[m].rkey);
      }
      std::vector<BlTreeRemoteSegment> segments;
      segments.reserve(rmrs_.size());
      for (const auto& rmr : rmrs_) {
        segments.push_back(
            BlTreeRemoteSegment{rmr.raddr, rmr.rlen, rmr.rkey});
      }
      bltree_ctxs_[idx].reset(new BlTreeRdmaCtx(
          clients_[t].get(), ctxs_[idx].get(), allocs_[idx].get(),
          std::move(segments)));
    }
  }
}

BlTreeRdmaCluster::~BlTreeRdmaCluster() {
  bltree_ctxs_.clear();
  allocs_.clear();
  ctxs_.clear();

  for (auto& conns : thread_conns_) {
    for (rdma_conn*& conn : conns) {
      if (conn) {
        delete conn;
        conn = nullptr;
      }
    }
  }
  thread_conns_.clear();

  for (ibv_mr* mr : local_mrs_) {
    if (mr) {
      rdma_free_mr(mr, true);
    }
  }
  local_mrs_.clear();
  clients_.clear();
}

BlTreeRdmaCtx* BlTreeRdmaCluster::rdma_context(uint32_t thread_id,
                                               uint32_t coro_id) noexcept {
  if (thread_id >= thread_per_compute_ || coro_id >= coro_per_thread_) {
    return nullptr;
  }
  const size_t idx = static_cast<size_t>(thread_id) * coro_per_thread_ + coro_id;
  return bltree_ctxs_[idx].get();
}

void* BlTreeRdmaCluster::local_buf(uint32_t thread_id,
                                   uint32_t coro_id) noexcept {
  if (thread_id >= thread_per_compute_ || coro_id >= coro_per_thread_) {
    return nullptr;
  }
  const size_t idx = static_cast<size_t>(thread_id) * coro_per_thread_ + coro_id;
  return allocs_[idx] == nullptr ? nullptr : allocs_[idx]->base();
}

uint64_t BlTreeRdmaCluster::local_buf_size(uint32_t thread_id,
                                           uint32_t coro_id) const noexcept {
  if (thread_id >= thread_per_compute_ || coro_id >= coro_per_thread_) {
    return 0;
  }
  const size_t idx = static_cast<size_t>(thread_id) * coro_per_thread_ + coro_id;
  return allocs_[idx] == nullptr ? 0 : allocs_[idx]->capacity();
}
}  // namespace index_bench::bltree
