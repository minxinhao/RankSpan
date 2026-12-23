#include "dmindex/runtime/adapters/dart/rdma_cluster.h"
#include "dart/dart_rdma_ctx.h"
#include "dart/dart_client.h"
#include <limits>
#include <stdexcept>

namespace index_bench::dart {

DartRdmaCluster::DartRdmaCluster(const std::string& dev_name, int ib_port,
                                 int gid_idx, uint32_t thread_per_compute,
                                 uint32_t coro_per_thread,
                                 uint32_t num_comp_node, uint32_t machine_id,
                                 const std::vector<std::string>& hosts,
                                 const std::vector<int>& ports,
                                 uint32_t mr_id, uint64_t tempmp_size,
                                 uint64_t buf_per_coro_mb, int max_coro,
                                 int cq_size)
    : thread_per_compute_(thread_per_compute),
      coro_per_thread_(coro_per_thread),
      num_comp_node_(num_comp_node),
      machine_id_(machine_id),
      num_mem_machine_(static_cast<uint32_t>(hosts.size())) {
  if (hosts.empty() || ports.empty() || hosts.size() != ports.size()) {
    throw std::invalid_argument(
        "DartRdmaCluster: memory host/port lists must be non-empty and equal");
  }
  if (hosts.size() > DartRdmaStats::kMaxMemoryNodes) {
    throw std::invalid_argument(
        "DartRdmaCluster: fptr encoding supports at most 16 memory nodes");
  }
  const uint32_t num_mem_machine = num_mem_machine_;
  dev_.reset(new rdma_dev(dev_name.empty() ? nullptr : dev_name.c_str(),
                          ib_port, gid_idx));

  clients_.resize(thread_per_compute);
  thread_conns_.resize(thread_per_compute);

  // 1. Create one rdma_client per worker thread and connect to all memory nodes.
  for (uint32_t t = 0; t < thread_per_compute; ++t) {
    clients_[t].reset(new rdma_client(
        *dev_, so_qp_cap, static_cast<int>(tempmp_size), max_coro, cq_size));
    thread_conns_[t].resize(num_mem_machine);
    for (uint32_t m = 0; m < num_mem_machine; ++m) {
      thread_conns_[t][m] =
          clients_[t]->connect(hosts[m].c_str(), ports[m]);
    }
  }

  // 2. Query remote MRs once (any connection can answer for a given mr_id).
  rmrs_.resize(num_mem_machine);
  for (uint32_t m = 0; m < num_mem_machine; ++m) {
    rmrs_[m] = clients_[0]->run(thread_conns_[0][m]->query_remote_mr(mr_id));
  }

  // 3. Allocate one independent registered MR per thread and partition it into
  // per-coroutine BufferAllocs.  This keeps business buffers out of tempmp.
  const uint64_t per_coro_size = buf_per_coro_mb * kBytesPerMB;
  const uint32_t local_coros = thread_per_compute * coro_per_thread;
  const uint32_t total_coros = num_comp_node_ * local_coros;
  const uint32_t compute_start_coro_id = machine_id_ * local_coros;

  local_mrs_.resize(thread_per_compute, nullptr);
  ctxs_.resize(local_coros);
  allocs_.resize(local_coros);
  dart_ctxs_.resize(local_coros);
  dart_clients_.resize(local_coros);

  for (uint32_t t = 0; t < thread_per_compute; ++t) {
    const uint64_t per_thread_size = per_coro_size * coro_per_thread;
    if (per_thread_size == 0 || per_thread_size > std::numeric_limits<size_t>::max()) {
      throw std::runtime_error("DartRdmaCluster: invalid per-thread buffer size");
    }
    local_mrs_[t] = dev_->create_mr(static_cast<size_t>(per_thread_size), nullptr);
    if (!local_mrs_[t]) {
      throw std::runtime_error("DartRdmaCluster: failed to create per-thread MR");
    }

    char* mr_base = static_cast<char*>(local_mrs_[t]->addr);
    for (uint32_t c = 0; c < coro_per_thread; ++c) {
      const size_t idx = static_cast<size_t>(t) * coro_per_thread + c;
      char* cbase = mr_base + static_cast<size_t>(c) * per_coro_size;
      allocs_[idx].reset(new BufferAlloc(cbase, per_coro_size));
      ctxs_[idx].reset(new rdma_ctx(local_mrs_[t]->lkey, false));
      dart_ctxs_[idx].reset(
          new DartRdmaCtx(clients_[t].get(), ctxs_[idx].get(), allocs_[idx].get()));
      dart_clients_[idx].reset(
          new DartClient(dart_ctxs_[idx].get(), cbase, per_coro_size));

      for (uint32_t m = 0; m < num_mem_machine; ++m) {
        ctxs_[idx]->add_rkey_conn(thread_conns_[t][m], thread_conns_[t][m],
                                  rmrs_[m].rkey);
        // Each coroutine owns a private sub-slice of the remote MR so that the
        // per-coroutine remote allocator needs no synchronization.
        const uint32_t global_coro_id = compute_start_coro_id +
                                        static_cast<uint32_t>(idx);
        dart_ctxs_[idx]->set_preferred_mem_id(
            global_coro_id % num_mem_machine);
        dart_ctxs_[idx]->init_remote_slice(
            m, rmrs_[m].raddr, rmrs_[m].rlen, global_coro_id,
            total_coros);
      }
    }
  }
}

DartRdmaCluster::~DartRdmaCluster() {
  // Tear down per-coroutine resources before connections/clients.
  dart_clients_.clear();
  dart_ctxs_.clear();
  allocs_.clear();
  ctxs_.clear();

  // Each rdma_client::connect() returns a heap-allocated rdma_conn whose QP
  // references the worker CQ. Delete conns before destroying workers so CQ/PD
  // teardown does not fail with lingering QP references.
  for (auto& conns : thread_conns_) {
    for (rdma_conn*& conn : conns) {
      if (conn) {
        delete conn;
        conn = nullptr;
      }
    }
  }

  for (ibv_mr* mr : local_mrs_) {
    if (mr) {
      rdma_free_mr(mr, true);
    }
  }
  local_mrs_.clear();

  // Connections are owned by rdma_client instances.
  thread_conns_.clear();
  clients_.clear();
}

DartRdmaCtx* DartRdmaCluster::ctx(uint32_t thread_id,
                                  uint32_t coro_id) noexcept {
  if (thread_id >= thread_per_compute_ || coro_id >= coro_per_thread_) {
    return nullptr;
  }
  const size_t idx = static_cast<size_t>(thread_id) * coro_per_thread_ + coro_id;
  return dart_ctxs_[idx].get();
}

rdma_client* DartRdmaCluster::client(uint32_t thread_id) noexcept {
  if (thread_id >= clients_.size()) return nullptr;
  return clients_[thread_id].get();
}

DartClient* DartRdmaCluster::dart_client(uint32_t thread_id,
                                         uint32_t coro_id) noexcept {
  if (thread_id >= thread_per_compute_ || coro_id >= coro_per_thread_) {
    return nullptr;
  }
  const size_t idx = static_cast<size_t>(thread_id) * coro_per_thread_ + coro_id;
  return dart_clients_[idx].get();
}

}  // namespace index_bench::dart
