#pragma once
#include "dmindex/runtime/backends/mart/rdma_cluster_config.h"

#include "aiordma.h"
#include "buffer_alloc.h"
#include "r_addr.h"
#include "r_alloc.h"
#include "rdma_ctx.h"
#include "util.h"

#include <cassert>
#include <cstdint>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace mart_rdma {



class RdmaClusterClient {
public:
  RdmaClusterClient(RdmaClusterConfig config, RdmaIndexKind index_kind)
      : config_(std::move(config)),
        dev_(config_.client_device.empty() ? nullptr
                                           : config_.client_device.c_str(),
             1, config_.gid_idx),
        index_kind_(index_kind) {
    if (config_.memory_hosts.empty()) {
      throw std::invalid_argument("memory_hosts must not be empty");
    }
    if (config_.threads == 0 || config_.coros_per_thread == 0 ||
        config_.num_compute == 0) {
      throw std::invalid_argument("threads/coros/num_compute must be positive");
    }
    if (config_.memory_hosts.size() > std::size(REGION_BASE_PTR)) {
      throw std::invalid_argument("too many memory hosts for REGION_BASE_PTR");
    }
    if (!config_.memory_ports.empty() &&
        config_.memory_ports.size() != config_.memory_hosts.size()) {
      throw std::invalid_argument(
          "memory_ports must be empty or match memory_hosts size");
    }
    if (config_.server_port <= 0 || config_.server_port > 65535) {
      throw std::invalid_argument("server_port must be in 1..65535");
    }
    if (config_.remote_allocator_overflow_percent >= 100) {
      throw std::invalid_argument(
          "remote allocator overflow percent must be below 100");
    }
    if (config_.remote_allocator_overflow_percent != 0 &&
        config_.remote_allocator_overflow_chunk_bytes == 0) {
      throw std::invalid_argument(
          "remote allocator overflow chunk bytes must be positive");
    }
    for (int port : config_.memory_ports) {
      if (port <= 0 || port > 65535) {
        throw std::invalid_argument("memory port must be in 1..65535");
      }
    }

    init_local_memory();
    init_connections();
    init_remote_allocators();
  }

  ~RdmaClusterClient() {
    thread_remote_allocs_.clear();
    remote_allocs_.clear();
    remote_overflow_pool_.reset();
    buffer_allocs_.clear();
    contexts_.clear();
    workers_.clear();
    if (local_mr_ != nullptr) {
      rdma_free_mr(local_mr_);
      local_mr_ = nullptr;
    }
  }

  const RdmaClusterConfig &config() const { return config_; }

  uint64_t total_coro() const { return config_.total_coro(); }

  uint64_t source_id(uint64_t thread_id, uint64_t coro_id) const {
    return thread_id * config_.coros_per_thread + coro_id;
  }

  RdmaCoroId coro_id(uint64_t thread_id, uint64_t coro_id) const {
    RdmaCoroId id;
    id.machine_id = config_.machine_id;
    id.thread_id = thread_id;
    id.coro_id = coro_id;
    id.source_id = source_id(thread_id, coro_id);
    id.global_id = config_.compute_start_coro_id() + id.source_id;
    id.total_coro = config_.total_coro();
    id.coro_per_thread = config_.coros_per_thread;
    return id;
  }

  rdma_client *worker(uint64_t thread_id) const {
    return workers_.at(thread_id).get();
  }

  rdma_ctx *context(uint64_t thread_id) const {
    const uint64_t index = config_.rdma_context_per_coro
                               ? source_id(thread_id, 0)
                               : thread_id;
    return contexts_.at(index).get();
  }

  rdma_ctx *context(uint64_t thread_id, uint64_t coro_id) const {
    const uint64_t index = config_.rdma_context_per_coro
                               ? source_id(thread_id, coro_id)
                               : thread_id;
    return contexts_.at(index).get();
  }

  BufferAlloc *buffer_alloc(uint64_t source_id) const {
    return buffer_allocs_.at(source_id).get();
  }

  RAlloc *remote_alloc(uint64_t source_id) const {
    if (config_.share_remote_allocator_per_thread) {
      return thread_remote_allocs_.at(
          source_id / config_.coros_per_thread).get();
    }
    return remote_allocs_.at(source_id).get();
  }

  const std::vector<rdma_rmr> &remote_regions() const { return remote_regions_; }

  RAllocOverflowPool::Snapshot remote_overflow_pool_snapshot() const {
    if (remote_overflow_pool_ == nullptr) {
      return {};
    }
    return remote_overflow_pool_->snapshot();
  }

private:
  void init_local_memory() {
    local_mr_ = dev_.create_mr(config_.local_buffer_bytes());
    if (local_mr_ == nullptr) {
      throw std::runtime_error("failed to allocate local RDMA buffer");
    }

    auto *buf_ptr = static_cast<char *>(local_mr_->addr);
    for (uint64_t thread_id = 0; thread_id < config_.threads; ++thread_id) {
      for (uint64_t coro_id = 0; coro_id < config_.coros_per_thread;
           ++coro_id) {
        buffer_allocs_.emplace_back(std::make_unique<BufferAlloc>(
            buf_ptr, config_.buffer_mb_per_coro * MB));
        buf_ptr += config_.buffer_mb_per_coro * MB;
      }
    }
  }

  void init_connections() {
    for (uint64_t thread_id = 0; thread_id < config_.threads; ++thread_id) {
      workers_.emplace_back(std::make_unique<rdma_client>(
          dev_, so_qp_cap, rdma_default_tempmp_size, config_.max_coro,
          config_.cq_size));
    }
    const uint64_t context_count = config_.rdma_context_per_coro
                                       ? config_.source_count()
                                       : config_.threads;
    contexts_.reserve(context_count);
    for (uint64_t context_id = 0; context_id < context_count; ++context_id) {
      contexts_.emplace_back(std::make_unique<rdma_ctx>(local_mr_->lkey));
    }

    for (uint64_t host_index = 0; host_index < config_.memory_hosts.size();
         ++host_index) {
      const std::string &host = config_.memory_hosts[host_index];
      const int port = config_.memory_port(host_index);
      std::vector<rdma_conn *> conns;
      conns.reserve(context_count);
      for (uint64_t context_id = 0; context_id < context_count; ++context_id) {
        const uint64_t thread_id = config_.rdma_context_per_coro
                                       ? context_id /
                                             config_.coros_per_thread
                                       : context_id;
        rdma_conn *conn = workers_[thread_id]->connect(host.c_str(), port);
        if (conn == nullptr) {
          throw std::runtime_error("failed to connect to memory host " + host +
                                   ":" + std::to_string(port));
        }
        conns.emplace_back(conn);
      }

      rdma_rmr rmr =
          workers_[0]->run(conns[0]->query_remote_mr(config_.remote_mr_id));
      remote_regions_.push_back(rmr);
      for (uint64_t context_id = 0; context_id < context_count; ++context_id) {
        const uint64_t thread_id = config_.rdma_context_per_coro
                                       ? context_id /
                                             config_.coros_per_thread
                                       : context_id;
        rdma_conn *back_conn = conns[context_id];
        if (config_.use_back_conn) {
          back_conn = workers_[thread_id]->connect(host.c_str(), port);
          if (back_conn == nullptr) {
            throw std::runtime_error("failed to connect back_conn to memory host " +
                                     host + ":" + std::to_string(port));
          }
        }
        contexts_[context_id]->add_rkey_conn(conns[context_id], back_conn,
                                             rmr.rkey);
      }
    }
  }

  uint64_t remote_header_reserved() const {
    switch (index_kind_) {
    case RdmaIndexKind::Mart:
      return 2 * sizeof(uint64_t);
    case RdmaIndexKind::Dart:
      return 256 * sizeof(uint64_t);
    case RdmaIndexKind::Smart:
    case RdmaIndexKind::Chime:
      return sizeof(uint64_t);
    }
    return sizeof(uint64_t);
  }

  void init_remote_allocators() {
    const uint64_t total_coro = config_.total_coro();
    const uint64_t compute_start = config_.compute_start_coro_id();
    const uint64_t header_reserved = remote_header_reserved();

    if (config_.remote_allocator_overflow_percent != 0) {
      remote_overflow_pool_ = std::make_unique<RAllocOverflowPool>();
    }

    if (config_.share_remote_allocator_per_thread) {
      for (uint64_t thread = 0; thread < config_.threads; ++thread) {
        thread_remote_allocs_.emplace_back(std::make_unique<RAlloc>(
            static_cast<int>(thread), 0, &remote_regions_));
        thread_remote_allocs_.back()->SetOverflowPool(
            remote_overflow_pool_.get(),
            config_.remote_allocator_overflow_chunk_bytes);
      }
    } else {
      for (uint64_t source = 0; source < config_.source_count(); ++source) {
        remote_allocs_.emplace_back(std::make_unique<RAlloc>(
            static_cast<int>(source / config_.coros_per_thread),
            static_cast<int>(source % config_.coros_per_thread),
            &remote_regions_));
        remote_allocs_.back()->SetOverflowPool(
            remote_overflow_pool_.get(),
            config_.remote_allocator_overflow_chunk_bytes);
      }
    }

    for (uint64_t mem_id = 0; mem_id < remote_regions_.size(); ++mem_id) {
      const rdma_rmr &rmr = remote_regions_[mem_id];
      const uint64_t usable =
          rmr.rlen - header_reserved - config_.remote_tail_reserved;
      const uint64_t overflow_total =
          usable * config_.remote_allocator_overflow_percent / 100;
      const uint64_t local_total = usable - overflow_total;
      const uint64_t bytes_per_coro = local_total / total_coro;
      r_addr start_addr(static_cast<uint32_t>(mem_id),
                        rmr.raddr + header_reserved);
      start_addr += bytes_per_coro * compute_start;

      for (uint64_t source = 0; source < config_.source_count(); ++source) {
        remote_alloc(source)->AddRRegion(start_addr, bytes_per_coro);
        start_addr += bytes_per_coro;
      }
      if (remote_overflow_pool_ != nullptr) {
        const uint64_t overflow_per_compute =
            overflow_total / config_.num_compute;
        r_addr overflow_start(static_cast<uint32_t>(mem_id),
                              rmr.raddr + header_reserved + local_total);
        overflow_start += overflow_per_compute * config_.machine_id;
        remote_overflow_pool_->AddRRegion(overflow_start,
                                          overflow_per_compute);
      }
    }

    const rdma_rmr &first = remote_regions_.front();
    // Tail coordination words:
    //   [0] phase barrier counter
    //   [1] ready epoch
    //   [2] failure epoch
    //   [3] failure detail (machine/stage)
    // The complete 1 MiB tail is excluded from every remote allocator, so
    // growing this header does not overlap index data.
    START_PTR = r_addr(0, first.raddr + first.rlen - 4 * sizeof(uint64_t));
    START_PTR.p_addr = (START_PTR.p_addr + 7) & (~7ULL);

    DEV_CAS_PTR = r_addr(0, first.raddr);
    SMART_ROOT_PTR = r_addr(0, first.raddr);
    CHIME_ROOT_PTR = r_addr(0, first.raddr);
    MART_Root_PTR = r_addr(0, first.raddr);
    DART_RACE_DIR_PTR = r_addr(0, first.raddr);
    DART_Trie_Root_PTR = r_addr(0, first.raddr);

    for (uint64_t mem_id = 0; mem_id < remote_regions_.size(); ++mem_id) {
      REGION_BASE_PTR[mem_id] =
          r_addr(static_cast<uint32_t>(mem_id), remote_regions_[mem_id].raddr);
    }

    LSM_LEVEL_META_AND_LOCK_PTR = r_addr(0, first.raddr);
    LSM_EDIT_LIST_HEAD_PTR = LSM_LEVEL_META_AND_LOCK_PTR + 10 * sizeof(r_addr);
  }

  RdmaClusterConfig config_;
  rdma_dev dev_;
  RdmaIndexKind index_kind_;
  ibv_mr *local_mr_ = nullptr;
  std::vector<std::unique_ptr<rdma_client>> workers_;
  std::vector<std::unique_ptr<rdma_ctx>> contexts_;
  std::vector<rdma_rmr> remote_regions_;
  std::vector<std::unique_ptr<BufferAlloc>> buffer_allocs_;
  std::vector<std::unique_ptr<RAlloc>> remote_allocs_;
  std::vector<std::unique_ptr<RAlloc>> thread_remote_allocs_;
  std::unique_ptr<RAllocOverflowPool> remote_overflow_pool_;
};

} // namespace mart_rdma
