#pragma once
#include "config.h"
#include "r_addr.h"
#include "r_alloc.h"
#include "rdma_ctx.h"
#include "util.h"
#include <cassert>
#include <cstdint>
#include <stdint.h>

struct ClustID {
  uint64_t machine_id;
  uint64_t thread_id;
  uint64_t coro_id;
  uint64_t global_id;
  uint64_t source_id;
  uint64_t total_coro;
  uint64_t coro_per_thread;

  uint64_t num_mem;

  ClustID(Config &config, uint64_t thread_id, uint64_t coro_id) {
    this->num_mem = config.num_mem_machine;
    this->machine_id = config.machine_id;
    this->thread_id = thread_id;
    this->coro_id = coro_id;
    auto compute_start_coro_id =
        machine_id * config.thread_per_compute * config.coro_per_thread;
    this->global_id =
        compute_start_coro_id + thread_id * config.coro_per_thread + coro_id;
    this->source_id = thread_id * config.coro_per_thread + coro_id;
    this->total_coro = config.num_comp_machine * config.thread_per_compute *
                       config.coro_per_thread;
    this->coro_per_thread = config.coro_per_thread;
  }

  ClustID() = default;
  ClustID(const ClustID &other) = default;
  ClustID &operator=(const ClustID &other) = default;
};

enum class IndexName { CHIME, LearnedTable, Smart, BPTrie, DART };

// 保存集群信息和每个Client频繁使用的一些id信息
class ClusterInfo {
public:
  uint64_t num_mem_machine;
  uint64_t num_comp_machine;

  // num_comp_machine * thread_per_compute * coro_per_thread;
  uint64_t total_coro;
  uint64_t thread_per_compute;
  uint64_t coro_per_thread;
  // 本compute node上第一个coro的id
  uint64_t compute_start_coro_id;

  // config.num_load / total_coro
  uint64_t load_per_coro;
  // config.num_run / total_coro
  uint64_t run_per_coro;

  IndexName index_name;

private:
  // rdma utils
  rdma_dev cli_dev;
  ibv_mr *lmr;
  std::vector<rdma_client *> rdma_clients;
  std::vector<rdma_ctx *> ctxs;
  std::vector<BufferAlloc *> buffer_allocs;
  std::vector<RAlloc *> r_allocs;
  std::vector<rdma_rmr> rmrs;

  // 创建给每个thread的rmda_client 和 ctx，对每个mem按照thread顺序创建conn
  void init_cli_and_conn(Config &config) {

    // 1. init rdma client & ctx
    for (uint64_t i = 0; i < thread_per_compute; i++) {
      rdma_clients.emplace_back(
          new rdma_client(cli_dev, so_qp_cap, rdma_default_tempmp_size,
                          config.max_coro, config.cq_size));
      ctxs.emplace_back(new rdma_ctx(lmr->lkey));
    }

    // 2. create conn
    // 需要保证不同thread的qp随doorbell register顺序分布。
    // 对每个mem，按照thread顺序建立连接
    auto create_conn = [&](uint64_t mem_id, std::vector<rdma_conn *> &res) {
      for (uint64_t cli_id = 0; cli_id < thread_per_compute; cli_id++) {
        auto conn =
            rdma_clients[cli_id]->connect(config.mem_ip[mem_id].c_str());
        assert(conn != nullptr);
        res.emplace_back(conn);
      }
    };

    // 3. 将conn加入到ctx，同时查询rmr
    bool create_back_conn = false;
    for (int mem_id = 0; mem_id < config.num_mem_machine; mem_id++) {
      std::vector<rdma_conn *> conns;
      std::vector<rdma_conn *> back_conns;

      create_conn(mem_id, conns);
      if (create_back_conn)
        create_conn(mem_id, back_conns);

      auto rmr = rdma_clients[0]->run(conns[0]->query_remote_mr(233));
      rmrs.push_back(rmr);
      for (int cli_id = 0; cli_id < thread_per_compute; cli_id++) {
        if (create_back_conn)
          ctxs[cli_id]->add_rkey_conn(conns[cli_id], back_conns[cli_id],
                                      rmr.rkey);
        else
          ctxs[cli_id]->add_rkey_conn(conns[cli_id], conns[cli_id], rmr.rkey);
      }
    }
  }

  // 创建lmr和给每个coro的buffer_alloc
  void init_lmr_and_buf(Config &config) {
    // 1. init lmr
    uint64_t lmr_size =
        thread_per_compute * coro_per_thread * config.buf_per_coro * MB;
    lmr = cli_dev.reg_mr(100, lmr_size);
    char *buf_ptr = (char *)lmr->addr;

    // 2. init buffer alloc
    for (uint64_t i = 0; i < thread_per_compute; i++) {
      for (uint64_t coro_id = 0; coro_id < coro_per_thread; coro_id++) {
        buffer_allocs.emplace_back(
            new BufferAlloc(buf_ptr, config.buf_per_coro * MB));
        buf_ptr += config.buf_per_coro * MB;
      }
    }
  }

  // 为每个coro创建r_alloc，对每个rmr，均分其空间到每个coro的r_alloc中
  void init_r_alloc() {
    // 1. init r_alloc
    for (uint64_t i = 0; i < thread_per_compute; i++)
      for (uint64_t coro_id = 0; coro_id < coro_per_thread; coro_id++)
        r_allocs.emplace_back(new RAlloc(i, coro_id, &rmrs));

    // 2. 根据rmr来设置r_alloc的信息
    for (int mem_id = 0; mem_id < num_mem_machine; mem_id++) {
      auto rmr = rmrs[mem_id];
      r_addr mr_start_addr(mem_id, rmr.raddr);

      // 2.1 预留头部空间
      uint64_t left_header_size = sizeof(uint64_t); // 留给头部的root entryy
      if (index_name == IndexName::BPTrie)
        // bptrie 的 root_entry为 16，不同于其他的 index
        left_header_size += sizeof(uint64_t);
      if (index_name == IndexName::DART)
        // bptrie 的 root_entry为 16，不同于其他的 index
        left_header_size = 256 * 8;

      uint64_t left_tail_size = 1llu * MB; // 留给尾部的start cnt
      uint64_t mr_size_pre_coro =
          (rmr.rlen - left_header_size - left_tail_size) / total_coro;

      r_addr start_addr = mr_start_addr + left_header_size;
      start_addr += mr_size_pre_coro * compute_start_coro_id;

      // 2.2 给每个r_alloc分配空间
      for (auto &r_alloc : r_allocs) {
        r_alloc->AddRRegion(start_addr, mr_size_pre_coro);
        start_addr += mr_size_pre_coro;
      }
    }

    // 3. set global ptrs
    {
      auto fir_rmr = rmrs[0];
      START_PTR.p_addr = fir_rmr.raddr + fir_rmr.rlen;
      START_PTR.p_addr -= 3 * sizeof(uint64_t);
      START_PTR.p_addr = (START_PTR.p_addr + 7) & (~7);

      DEV_CAS_PTR.p_addr = fir_rmr.raddr;
      SMART_ROOT_PTR.p_addr = fir_rmr.raddr;
      CHIME_ROOT_PTR.p_addr = fir_rmr.raddr;
      BPTrie_Root_PTR.p_addr = fir_rmr.raddr;
      DART_Trie_Root_PTR.p_addr = fir_rmr.raddr;

      for (int mem_id = 0; mem_id < num_mem_machine; mem_id++) {
        REGION_BASE_PTR[mem_id].mem_id = mem_id;
        REGION_BASE_PTR[mem_id].p_addr = rmrs[mem_id].raddr;
      }

      LSM_LEVEL_META_AND_LOCK_PTR.p_addr = fir_rmr.raddr;
      LSM_LEVEL_META_AND_LOCK_PTR.mem_id = 0;

      LSM_EDIT_LIST_HEAD_PTR =
          LSM_LEVEL_META_AND_LOCK_PTR + 10 * sizeof(r_addr);
    }
  }

public:
  ClusterInfo(Config &config, IndexName _index_name = IndexName::CHIME)
      : cli_dev("mlx5_0", 1, config.gid_idx), index_name(_index_name) {
    num_mem_machine = config.num_mem_machine;
    num_comp_machine = config.num_comp_machine;

    thread_per_compute = config.thread_per_compute;
    coro_per_thread = config.coro_per_thread;
    total_coro = num_comp_machine * thread_per_compute * coro_per_thread;
    compute_start_coro_id =
        config.machine_id * thread_per_compute * config.coro_per_thread;

    load_per_coro = config.num_load / total_coro;
    run_per_coro = config.num_run / total_coro;

    // 1. init lmr and buffer alloc
    init_lmr_and_buf(config);

    // 2. init rdma client & ctx
    init_cli_and_conn(config);

    // 3. init r_alloc
    init_r_alloc();
  }

  auto get_utils() {
    assert(rdma_clients.size() == thread_per_compute);
    assert(ctxs.size() == thread_per_compute);
    assert(buffer_allocs.size() == thread_per_compute * coro_per_thread);
    assert(r_allocs.size() == thread_per_compute * coro_per_thread);

    // rdma_client *_cli, rdma_ctx *_ctx, BufferAlloc *_buf_alloc, RAlloc
    // *_alloc
    return std::make_tuple(&rdma_clients, &ctxs, &buffer_allocs, &r_allocs);
  }

  ~ClusterInfo() {
    rdma_free_mr(lmr);
    for (uint64_t i = 0; i < thread_per_compute; i++) {
      for (uint64_t j = 0; j < coro_per_thread; j++) {
        delete r_allocs[i * coro_per_thread + j];
        delete buffer_allocs[i * coro_per_thread + j];
      }
      delete ctxs[i];
      delete rdma_clients[i];
    }
  }
};

template <> struct std::formatter<ClustID> {
  // 解析格式说明符
  constexpr auto parse(std::format_parse_context &ctx) { return ctx.begin(); }

  // 定义格式化逻辑
  auto format(const ClustID &clust_id, std::format_context &ctx) const {
    return std::format_to(ctx.out(), "global_id:{}", clust_id.global_id);
  }
};
