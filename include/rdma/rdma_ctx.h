#pragma once
#include <cstdint>
#include <stdexcept>
#include <tuple>
#include <vector>

#include <aiordma.h>  // The target supplies its own RDMA transport.
#include "buffer_alloc.h"
#include "util.h"

// read_write_para
// bool : true: write, false: read,
// r_addr :remote addr,
// void * :local_buffer,
// uin64_t :read/write size
enum class OpType : bool { READ = true, WRITE = false };
using read_write_para = std::tuple<OpType, r_addr, void *, uint64_t>;

//  nomarl_conn, back_conn,r_key
using conn_type = std::tuple<rdma_conn *, rdma_conn *, uint32_t>;

inline constexpr uint32_t kDmindexDwTreeRdmaCtxAbi = 2;
inline constexpr size_t kDmindexMaxDoorbellWqes = 64;

// raddr, laddr, len
using SingleWrite = std::tuple<r_addr, void *, uint32_t>;
using SingleRead = std::tuple<r_addr, void *, uint32_t>;
// raddr, cmp&, swap
using SingleCAS = std::tuple<r_addr, uint64_t &, uint64_t>;
using SingleFaa = std::tuple<r_addr, uint64_t>;

class rdma_ctx {
private:
  std::vector<conn_type> rkey_conn;
  uint32_t lkey;
  bool owns_conns = true;

  conn_type &conn_at(uint64_t mem_id) {
    if (mem_id >= rkey_conn.size())
      throw std::out_of_range("rdma_ctx memory-node id out of range");
    return rkey_conn[mem_id];
  }

  static void require_same_mn(uint64_t expected, uint64_t actual) {
    if (expected != actual)
      throw std::invalid_argument("RDMA doorbell spans memory nodes");
  }

public:
  rdma_ctx(uint32_t lkey) : rdma_ctx(lkey, true) {}

  rdma_ctx(uint32_t lkey, bool owns_conns)
      : rkey_conn(), lkey(lkey), owns_conns(owns_conns) {}

  ~rdma_ctx() {
    if (!owns_conns) {
      return;
    }
    for (auto [conn, back_conn, rkey] : rkey_conn) {
      if (back_conn != conn)
        delete back_conn;
      delete conn;
    }
  }
  void add_rkey_conn(rdma_conn *conn, rdma_conn *back_conn, uint32_t rkey) {
    rkey_conn.emplace_back(conn, back_conn, rkey);
  }

  conn_type get_conn(uint64_t mem_id) { return conn_at(mem_id); }

  uint32_t get_lkey() { return lkey; }

  rdma_future read(r_addr raddr, void *laddr, uint32_t len,
                   bool use_back = false) {
    auto [conn, back_conn, rkey] = conn_at(raddr.mem_id);
    if (use_back)
      return back_conn->read(raddr.p_addr, rkey, laddr, len, lkey);
    else
      return conn->read(raddr.p_addr, rkey, laddr, len, lkey);
  }
  rdma_future write(r_addr raddr, void *laddr, uint32_t len,
                    bool use_back = false) {
    auto [conn, back_conn, rkey] = conn_at(raddr.mem_id);
    if (use_back)
      return back_conn->write(raddr.p_addr, rkey, laddr, len, lkey);
    else
      return conn->write(raddr.p_addr, rkey, laddr, len, lkey);
  }

  task<> write_inner(r_addr raddr, void *laddr, uint32_t len) {
    auto [conn, back_conn, rkey] = conn_at(raddr.mem_id);
    int mem_id = raddr.mem_id;
    uint64_t addr = raddr.p_addr;
    PRINTLN("mem_id:{}, addr:{:x}, conn:{:x}, rkey:{}", mem_id,
            (uint64_t)(void *)addr, (uint64_t)(void *)conn, rkey);
    co_await conn->write(raddr.p_addr, rkey, laddr, len, lkey);
  }

  void pure_write(r_addr raddr, void *laddr, uint32_t len,
                  bool use_back = false) {
    auto [conn, back_conn, rkey] = conn_at(raddr.mem_id);
    if (use_back)
      return back_conn->pure_write(raddr.p_addr, rkey, laddr, len, lkey);
    else
      return conn->pure_write(raddr.p_addr, rkey, laddr, len, lkey);
  }

  void pure_read(r_addr raddr, void *laddr, uint32_t len,
                 bool use_back = false) {
    auto [conn, back_conn, rkey] = conn_at(raddr.mem_id);
    if (use_back)
      return back_conn->pure_read(raddr.p_addr, rkey, laddr, len, lkey);
    else
      return conn->pure_read(raddr.p_addr, rkey, laddr, len, lkey);
  }

  task<> doorbell_write(std::vector<SingleWrite> &writes) {
    return doorbell_write_observed(writes, dmindex::rdma_observation::active.observer);
  }
  task<> doorbell_write_observed(std::vector<SingleWrite> &writes,
      dmindex::rdma_observation::Observer *observer) {
    // 检查writes的目标属于同一个memory_id
    if (writes.empty() || writes.size() > kDmindexMaxDoorbellWqes)
      throw std::invalid_argument("invalid RDMA doorbell write count");
    auto [r_ptr_0, x, y] = writes[0];
    std::vector<InnerSingleWrite> inner_writes;
    for (auto [r_ptr, x, y] : writes) {
      require_same_mn(r_ptr_0.mem_id, r_ptr.mem_id);
      uint64_t ptr = r_ptr.p_addr;
      inner_writes.emplace_back(ptr, x, y);
    }
    auto [conn, back_conn, rkey] = conn_at(r_ptr_0.mem_id);
    auto pending=[&] {
      dmindex::rdma_observation::Scope binding(observer);
      return conn->doorbell_write(inner_writes, rkey, lkey);
    }();
    co_await pending;
  }

  task<> doorbell_write(const SingleWrite *writes, size_t count) {
    return doorbell_write_observed(writes, count, dmindex::rdma_observation::active.observer);
  }
  task<> doorbell_write_observed(const SingleWrite *writes, size_t count,
      dmindex::rdma_observation::Observer *observer) {
    if (writes == nullptr || count == 0 ||
        count > kDmindexMaxDoorbellWqes)
      throw std::invalid_argument("invalid RDMA doorbell write span");
    auto [r_ptr_0, x, y] = writes[0];
    InnerSingleWrite inner_writes[100];
    for (size_t i = 0; i < count; ++i) {
      auto [r_ptr, laddr, len] = writes[i];
      require_same_mn(r_ptr_0.mem_id, r_ptr.mem_id);
      const uint64_t remote_addr = r_ptr.p_addr;
      inner_writes[i] = InnerSingleWrite(remote_addr, laddr, len);
    }
    auto [conn, back_conn, rkey] = conn_at(r_ptr_0.mem_id);
    auto pending=[&] {
      dmindex::rdma_observation::Scope binding(observer);
      return conn->doorbell_write(inner_writes, count, rkey, lkey);
    }();
    co_await pending;
  }

  task<> doorbell_read(std::vector<SingleRead> &reads) {
    return doorbell_read_observed(reads, dmindex::rdma_observation::active.observer);
  }
  task<> doorbell_read_observed(std::vector<SingleRead> &reads,
      dmindex::rdma_observation::Observer *observer) {
    // 检查reads的目标属于同一个memory_id
    if (reads.empty() || reads.size() > kDmindexMaxDoorbellWqes)
      throw std::invalid_argument("invalid RDMA doorbell read count");
    auto [r_ptr_0, x, y] = reads[0];
    std::vector<InnerSingleRead> inner_reads;
    for (auto [r_ptr, x, y] : reads) {
      require_same_mn(r_ptr_0.mem_id, r_ptr.mem_id);
      uint64_t ptr = r_ptr.p_addr;
      inner_reads.emplace_back(ptr, x, y);
    }
    auto [conn, back_conn, rkey] = conn_at(r_ptr_0.mem_id);
    auto pending=[&] {
      dmindex::rdma_observation::Scope binding(observer);
      return conn->doorbell_read(inner_reads, rkey, lkey);
    }();
    co_await pending;
  }

  rdma_cas_future fetch_add(r_addr raddr, uint64_t &fetch, uint64_t addval,
                            bool use_back = false) {
    auto [conn, back_conn, rkey] = conn_at(raddr.mem_id);
    if (use_back)
      return back_conn->fetch_add(raddr.p_addr, rkey, fetch, addval);
    else
      return conn->fetch_add(raddr.p_addr, rkey, fetch, addval);
  }

  rdma_cas_future cas(r_addr raddr, uint64_t &cmpval, uint64_t swapval,
                      bool use_back = false) {
    auto [conn, back_conn, rkey] = conn_at(raddr.mem_id);
    if (use_back)
      return back_conn->cas(raddr.p_addr, rkey, cmpval, swapval);
    else
      return conn->cas(raddr.p_addr, rkey, cmpval, swapval);
  }

  rdma_cas_mask_future dev_cas_mask(r_addr raddr, uint64_t &cmpval,
                                    uint64_t swapval, uint64_t mask,
                                    bool use_back = false) {
    auto [conn, back_conn, rkey] = conn_at(raddr.mem_id);
    if (use_back)
      return back_conn->dev_cas_mask(raddr.p_addr, rkey, cmpval, swapval, mask);
    else
      return conn->dev_cas_mask(raddr.p_addr, rkey, cmpval, swapval, mask);
  }

  void pure_dev_cas_mask(r_addr raddr, uint64_t *cmpval_buf, uint64_t swapval,
                         uint64_t mask, bool use_back = false) {
    auto [conn, back_conn, rkey] = conn_at(raddr.mem_id);
    if (use_back)
      return back_conn->pure_dev_cas_mask(raddr.p_addr, rkey, cmpval_buf, lkey,
                                          swapval, mask);
    else
      return conn->pure_dev_cas_mask(raddr.p_addr, rkey, cmpval_buf, lkey,
                                     swapval, mask);
  }

  rdma_faa_mask_future dev_faa_mask(r_addr raddr, uint64_t &remote_val,
                                    uint64_t add_val, uint64_t mask,
                                    bool use_back = false) {
    auto [conn, back_conn, rkey] = conn_at(raddr.mem_id);
    if (use_back)
      return back_conn->dev_faa_mask(raddr.p_addr, rkey, remote_val, add_val,
                                     mask);
    else
      return conn->dev_faa_mask(raddr.p_addr, rkey, remote_val, add_val, mask);
  }

  void pure_dev_faa_mask(r_addr raddr, uint64_t *remote_val_buf,
                         uint64_t add_val, uint64_t mask,
                         bool use_back = false) {
    auto [conn, back_conn, rkey] = conn_at(raddr.mem_id);
    if (use_back)
      return back_conn->pure_dev_faa_mask(raddr.p_addr, rkey, remote_val_buf,
                                          lkey, add_val, mask);
    else
      return conn->pure_dev_faa_mask(raddr.p_addr, rkey, remote_val_buf, lkey,
                                     add_val, mask);
  }

  rdma_cas_n_future cas_n(r_addr raddr, uint64_t cmpval, uint64_t swapval,
                          bool use_back = false) {
    auto [conn, back_conn, rkey] = conn_at(raddr.mem_id);
    if (use_back)
      return back_conn->cas_n(raddr.p_addr, rkey, cmpval, swapval);
    else
      return conn->cas_n(raddr.p_addr, rkey, cmpval, swapval);
  }

  rdma_faa_future faa(r_addr raddr, uint64_t addval, bool use_back = false) {
    auto [conn, back_conn, rkey] = conn_at(raddr.mem_id);
    if (use_back)
      return back_conn->faa(raddr.p_addr, rkey, addval);
    else
      return conn->faa(raddr.p_addr, rkey, addval);
  }

  rdma_cas_2_future cas_2(SingleCAS cas_1, SingleCAS cas_2,
                          bool use_back = false) {
    auto [ptr_1, cmp_1, val_1] = cas_1;
    auto [ptr_2, cmp_2, val_2] = cas_2;
    require_same_mn(ptr_1.mem_id, ptr_2.mem_id);

    auto [conn, back_conn, rkey] = conn_at(ptr_1.mem_id);
    uint64_t p_addr_1 = ptr_1.p_addr;
    uint64_t p_addr_2 = ptr_2.p_addr;
    InnerSingleCAS inner_cas_1(p_addr_1, cmp_1, val_1);
    InnerSingleCAS inner_cas_2(p_addr_2, cmp_2, val_2);
    if (use_back)
      return back_conn->cas_2(inner_cas_1, inner_cas_2, rkey);
    else
      return conn->cas_2(inner_cas_1, inner_cas_2, rkey);
  }

  rdma_faa_2_future faa_2(SingleFaa faa_1, SingleFaa faa_2,
                          bool use_back = false) {
    auto [ptr_1, addval_1] = faa_1;
    auto [ptr_2, addval_2] = faa_2;
    require_same_mn(ptr_1.mem_id, ptr_2.mem_id);

    auto [conn, back_conn, rkey] = conn_at(ptr_1.mem_id);
    uint64_t p_addr_1 = ptr_1.p_addr;
    uint64_t p_addr_2 = ptr_2.p_addr;
    InnerSingleFaa inner_faa_1(p_addr_1, addval_1);
    InnerSingleFaa inner_faa_2(p_addr_2, addval_2);
    if (use_back)
      return back_conn->faa_2(inner_faa_1, inner_faa_2, rkey);
    else
      return conn->faa_2(inner_faa_1, inner_faa_2, rkey);
  }

  rdma_future doorbell_write_and_read(std::vector<read_write_para> &para,
                                      BufferAlloc *buffer_alloc,
                                      bool use_back = false) {
    uint64_t op_num = para.size();
    if (op_num == 0 || op_num > kDmindexMaxDoorbellWqes ||
        buffer_alloc == nullptr)
      throw std::invalid_argument("invalid mixed RDMA doorbell request");
    PRINTLN("op_num:{}", op_num);
    ibv_send_wr *wr_buffer = buffer_alloc->alloc<ibv_send_wr>(op_num);
    ibv_sge *sge_buffer = buffer_alloc->alloc<ibv_sge>(op_num);

    // 逐个匹配para中的op_type和构造fill_rw_wr
    uint8_t fir_mem_id;

    rdma_conn *conn = nullptr;
    rdma_conn *back_conn = nullptr;
    uint64_t rkey = 0;
    for (uint64_t i = 0; i < op_num; i++) {
      auto [op_type, ptr, buf, buf_len] = para[i];
      // dbg(op_type, ptr, buf, buf_len);
      if (i == 0) {
        fir_mem_id = ptr.mem_id;
        std::tie(conn, back_conn, rkey) = conn_at(fir_mem_id);
      } else {
        require_same_mn(fir_mem_id, ptr.mem_id);
      }
      if (op_type == OpType::READ)
        fill_rw_wr<IBV_WR_RDMA_READ>(wr_buffer + i, sge_buffer + i, ptr.p_addr,
                                     rkey, buf, buf_len, lkey);
      else
        fill_rw_wr<IBV_WR_RDMA_WRITE>(wr_buffer + i, sge_buffer + i, ptr.p_addr,
                                      rkey, buf, buf_len, lkey);
      if (i != op_num - 1)
        wr_buffer[i].next = wr_buffer + i + 1;
    }
    if (conn == nullptr || back_conn == nullptr)
      throw std::logic_error("mixed RDMA doorbell lost connection");
    if (use_back)
      return back_conn->do_send(wr_buffer, wr_buffer + op_num - 1);
    else
      return conn->do_send(wr_buffer, wr_buffer + op_num - 1);
  }
};
