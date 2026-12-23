#pragma once
#include "dmindex/runtime/backends/dwtree/cluster_info.h"
#include "config.h"
#include "log_file.h"
#include "perf.h"
#include "r_addr.h"
#include "r_alloc.h"
#include "rdma_ctx.h"
#include <cstdint>
#include <tuple>
#include <variant>

namespace RDMA_USE {

using Key = uint64_t;
using Value = uint64_t;

class Server {
public:
  Server(Config &config);
  ~Server();

private:
  rdma_dev dev;
  rdma_server ser;
  ibv_mr *chime_mr;
};

class Client {
public:
  Client(ClustID _clust_id, rdma_client *_cli, rdma_ctx *_ctx,
         BufferAlloc *_buf_alloc, RAlloc *_alloc, Perf *_perf);

  // 存放的集群信息和自身标识等
  ClustID clust_id;
  bool is_first_coro() { return clust_id.global_id == 0; }

  // 展示了基本的read/write/cas/cas_mask等接口，
  // 以及signal 和 no signal两种使用方式。
  task<> test_rdma_pure(const Key &key);

  // 基于zipfian分布的cas和write性能对比测试
  task<> test_zipfian_cas_vs_write(Key key);

  // 以后实现索引时的主要入口; 相关的 search/range等接口暂时省略。
  task<> insert(const Key &key, Value val);
  task<bool> search(const Key &key, Value val);
  task<bool> range_query(const Key &from, const Key &to,
                         std::map<Key, Value> &ret);

  // 打印索引结构和空间开销等统计信息，分别用于 debug 和 性能分析
  task<> log_tree(bool log_tree_in_depth = true, bool log_util = false);

  // 用于不同 client 之间，建立同步的 barrier
  task<> start();
  task<> stop();

private:
  task<> init();

public:
private:
  // 性能统计
  Perf *perf;

  // RDMA 通信
  rdma_client *cli;
  rdma_ctx *ctx;

  // Alloc
  BufferAlloc *buffer_alloc;
  RAlloc *r_alloc;
};

} // namespace RDMA_USE
