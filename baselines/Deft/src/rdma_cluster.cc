#include "dmindex/runtime/adapters/deft/rdma_cluster.h"
#include "deft/deft_rdma_ctx.h"
#include "deft/deft_node.h"
#include <limits>
#include <stdexcept>

namespace index_bench::deft {

DeftRdmaCluster::DeftRdmaCluster(
    const std::string& dev_name, int ib_port, int gid_idx,
    uint32_t thread_per_compute, uint32_t coro_per_thread,
    uint32_t num_comp_node, uint32_t machine_id,
    const std::vector<std::string>& hosts, const std::vector<int>& ports,
    uint32_t mr_id, uint64_t tempmp_size, uint64_t buf_per_coro_mb,
    int max_coro, int cq_size, uint64_t page_pool_override)
    : thread_per_compute_(thread_per_compute),
      coro_per_thread_(coro_per_thread) {
  if (hosts.empty() || hosts.size() > DeftRdmaStats::kMaxMemoryNodes ||
      ports.size() != hosts.size()) {
    throw std::invalid_argument(
        "DeftRdmaCluster: invalid memory host/port list");
  }
  const uint32_t num_mem_machine = static_cast<uint32_t>(hosts.size());
  dev_.reset(new rdma_dev(dev_name.empty() ? nullptr : dev_name.c_str(),
                          ib_port, gid_idx));

  clients_.resize(thread_per_compute_);
  thread_conns_.resize(thread_per_compute_);
  for (uint32_t t = 0; t < thread_per_compute_; ++t) {
    clients_[t].reset(new rdma_client(
        *dev_, so_qp_cap, static_cast<int>(tempmp_size), max_coro, cq_size));
    thread_conns_[t].resize(num_mem_machine);
    for (uint32_t m = 0; m < num_mem_machine; ++m) {
      thread_conns_[t][m] =
          clients_[t]->connect(hosts[m].c_str(), ports[m]);
      if (thread_conns_[t][m] == nullptr) {
        throw std::runtime_error(
            "DeftRdmaCluster: failed to connect to memory node " +
            hosts[m] + ":" + std::to_string(ports[m]));
      }
    }
  }

  rmrs_.resize(num_mem_machine);
  for (uint32_t m = 0; m < num_mem_machine; ++m) {
    rmrs_[m] = clients_[0]->run(thread_conns_[0][m]->query_remote_mr(mr_id));
  }
  if (rmrs_.empty()) {
    throw std::runtime_error("DeftRdmaCluster: no remote MR");
  }

  const uint64_t per_coro_size = buf_per_coro_mb * kBytesPerMB;
  const uint32_t local_coros = thread_per_compute_ * coro_per_thread_;
  if (local_coros == 0 || num_comp_node == 0 ||
      machine_id >= num_comp_node) {
    throw std::invalid_argument("DeftRdmaCluster: invalid CN/coroutine layout");
  }
  const uint32_t total_coros = num_comp_node * local_coros;
  const uint32_t compute_start_coro_id = machine_id * local_coros;
  const DeftRemoteLayout remote_layout;
  const uint64_t page_pool_start = page_pool_override ? page_pool_override : remote_layout.page_pool_offset();
  std::vector<DeftRemoteRegion> remote_regions;
  remote_regions.reserve(rmrs_.size());
  for (const auto& rmr : rmrs_) {
    remote_regions.push_back(DeftRemoteRegion{rmr.raddr, rmr.rlen});
  }
  local_mrs_.resize(thread_per_compute_, nullptr);
  ctxs_.resize(local_coros);
  allocs_.resize(local_coros);
  deft_ctxs_.resize(local_coros);
  deft_clients_.resize(local_coros);

  for (uint32_t t = 0; t < thread_per_compute_; ++t) {
    const uint64_t per_thread_size = per_coro_size * coro_per_thread_;
    if (per_thread_size == 0 ||
        per_thread_size > std::numeric_limits<size_t>::max()) {
      throw std::runtime_error("DeftRdmaCluster: invalid local MR size");
    }
    local_mrs_[t] =
        dev_->create_mr(static_cast<size_t>(per_thread_size), nullptr);
    if (!local_mrs_[t]) {
      throw std::runtime_error("DeftRdmaCluster: create_mr failed");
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
      deft_ctxs_[idx].reset(new DeftRdmaCtx(
          clients_[t].get(), ctxs_[idx].get(), allocs_[idx].get(),
          remote_regions,
          static_cast<uint8_t>((compute_start_coro_id + idx) %
                               num_mem_machine)));
      deft_ctxs_[idx]->init_remote_page_slices(
          page_pool_start, kPageSize,
          compute_start_coro_id + static_cast<uint32_t>(idx), total_coros);
      deft_clients_[idx].reset(
          new DeftClient(deft_ctxs_[idx].get(), cbase, per_coro_size));
    }
  }
}

DeftRdmaCluster::~DeftRdmaCluster() {
  deft_clients_.clear();
  deft_ctxs_.clear();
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

rdma_client* DeftRdmaCluster::client(uint32_t thread_id) noexcept {
  if (thread_id >= clients_.size()) return nullptr;
  return clients_[thread_id].get();
}

DeftClient* DeftRdmaCluster::deft_client(uint32_t thread_id,
                                         uint32_t coro_id) noexcept {
  if (thread_id >= thread_per_compute_ || coro_id >= coro_per_thread_) {
    return nullptr;
  }
  const size_t idx = static_cast<size_t>(thread_id) * coro_per_thread_ + coro_id;
  return deft_clients_[idx].get();
}

}  // namespace index_bench::deft
