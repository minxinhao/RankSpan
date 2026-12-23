#pragma once

#include "util.h"
#include <cstdint>
#include <infiniband/mlx5dv.h>
#include <infiniband/verbs.h>
#include <linux/types.h>
#include <tuple>

template <typename T = void>
constexpr T *ptr_add(const void *ptr, int offset = 0) {
  return (T *)((uint8_t *)ptr + offset);
}

constexpr uint64_t upper_div(uint64_t val, uint64_t align) noexcept {
  return (val + align - 1) / align;
}

constexpr uint64_t send_wqe_seg_size = 16;
constexpr uint64_t send_wqe_align_size = 64;

// clang-format off

/* struct mlx5_bf
struct mlx5_bf {
  void *reg;
  int need_lock;
  struct mlx5_spinlock lock;
  unsigned offset;
  unsigned buf_size;
  ...
};
*/
// void* reg;
constexpr auto get_bf_reg(const struct mlx5_bf *bf) { return *ptr_add<void *>(bf); }
// int need_lock;
constexpr auto get_bf_need_lock(const struct mlx5_bf *bf) { return *ptr_add<int>(bf, 8); }
// unsigned offset;
constexpr auto *get_bf_off_ptr(const struct mlx5_bf *bf) { return ptr_add<uint32_t>(bf, 24); }
constexpr auto get_bf_off(const struct mlx5_bf *bf) { return *get_bf_off_ptr(bf); }
// unsigned buf_size;
constexpr auto get_bf_size(const struct mlx5_bf *bf) { return *ptr_add<uint32_t>(bf, 28); }

/* struct ibv_td
struct mlx5_td {
  struct ibv_td   ibv_td;
  struct mlx5_bf  *bf;
  atomic_int      refcount;
};
*/
constexpr auto get_bf(const struct ibv_td *td) { return *ptr_add<struct mlx5_bf *>(td, 8); }
constexpr auto get_refcnt(const struct ibv_td *td) { return *ptr_add<int>(td, 16); }

/* struct ibv_pd|ibv_parent_domain
struct mlx5_pd {
  struct ibv_pd   ibv_pd;
  uint32_t        pdn;
  atomic_int      refcount;
  struct mlx5_pd  *mprotection_domain;
  ...
};
struct mlx5_parent_domain {
  struct mlx5_pd  mpd;
  struct mlx5_td  *mtd;
  void            *pd_context;
};
*/
constexpr auto get_pdn(const struct ibv_pd *pd) { return *ptr_add<int>(pd, 16); }
constexpr auto get_refcnt(const struct ibv_pd *pd) { return *ptr_add<int>(pd, 20); }
constexpr auto get_td(const struct ibv_pd *pd) { return *ptr_add<struct ibv_td *>(pd, 88); }
constexpr auto get_pd_context_ptr(const struct ibv_pd *pd) { return ptr_add<void *>(pd, 112); }
constexpr auto get_pd_context(const struct ibv_pd *pd) { return *get_pd_context_ptr(pd); }

/* struct ibv_dm
struct mlx5_dm {
 struct verbs_dm  verbs_dm;
 size_t           length;
 void             *mmap_va;
 void             *start_va;
 uint64_t         remote_va;
};
*/
constexpr auto get_length(const struct ibv_dm *dm) { return *ptr_add<uint64_t>(dm, 40); }

/* struct ibv_mr
struct mlx5_mr {
  struct verbs_mr  vmr;
  // pad 4bytes
  uint32_t         alloc_flags;
};
*/
constexpr auto get_pad_ptr(const struct ibv_mr *mr) { return ptr_add<uint32_t>(mr, 44); }

// struct ibv_context
constexpr auto get_pad_ptr(const struct ibv_context *ctx) { return ptr_add<uint32_t>(ctx, 276); }
constexpr auto get_uidx_table(const struct ibv_context *ctx) { return ptr_add<void>(ctx, 131520); }
constexpr auto query_uidx_table(const ibv_context *ctx, uint32_t uidx) {
  int tind = uidx >> 12;
  auto *table = get_uidx_table(ctx);
  auto subtable = *ptr_add<void *>(table, tind * 16);
  auto resource = *ptr_add<void *>(subtable, (uidx & 0xfff) * 8);
  return ptr_add<void>(resource, 8);
}

// struct ibv_qp
// uint32_t rsc.rsn;
constexpr auto get_rsn(const struct ibv_qp *qp) { return *ptr_add<uint32_t>(qp, -4); }
// __be32 *db;
constexpr auto get_db(const struct ibv_qp *qp) { return *ptr_add<__be32 *>(qp, 792); }
// void *sq_start;
constexpr auto get_sq_buf(const struct ibv_qp *qp) { return *ptr_add<void *>(qp, 704); }

// struct mlx5_wq sq; &sq
constexpr auto get_sq_ptr(const struct ibv_qp *qp) { return *ptr_add<void *>(qp, 712); }
// uint64_t *sq.wrid;
constexpr auto get_wrid_map(const struct ibv_qp *qp) { return *ptr_add<uint64_t *>(qp, 712); }
// unsigned *sq.wqe_head;
constexpr auto get_wqe_head(const struct ibv_qp *qp) { return *ptr_add<uint32_t *>(qp, 720); }
// unsigned sq.wqe_cnt;
constexpr auto get_sq_size(const struct ibv_qp *qp) { return *ptr_add<uint32_t>(qp, 740); }
// unsigned sq.head;
constexpr auto get_sqhead_ptr(const struct ibv_qp *qp) { return ptr_add<uint32_t>(qp, 748); }
constexpr auto& get_sqhead(const struct ibv_qp *qp) { return *get_sqhead_ptr(qp); }

constexpr auto get_sqend(const struct ibv_qp *qp) { return *ptr_add<void *>(qp, 776); }
// unsigned sq.tail;
constexpr auto get_sqtail_ptr(const struct ibv_qp *qp) { return ptr_add<uint32_t>(qp, 752); }
constexpr auto& get_sqtail(const struct ibv_qp *qp) { return *get_sqtail_ptr(qp); }
// unsigned sq.cur_post;
constexpr auto get_sq_pos_ptr(const struct ibv_qp *qp) { return ptr_add<uint32_t>(qp, 756); }
constexpr auto& get_sq_pos(const struct ibv_qp *qp) { return *get_sq_pos_ptr(qp); }


// struct mlx5_bf *bf;
constexpr auto get_bf(const struct ibv_qp *qp) { return *ptr_add<struct mlx5_bf *>(qp, 632); }
constexpr auto get_bf_reg(const struct ibv_qp *qp) { return get_bf_reg(get_bf(qp)); }
constexpr auto get_bf_off_ptr(const struct ibv_qp *qp) { return get_bf_off_ptr(get_bf(qp)); }
constexpr auto& get_bf_off(const struct ibv_qp *qp) { return *get_bf_off_ptr(get_bf(qp)); }
constexpr auto get_bf_size(const struct ibv_qp *qp) { return get_bf_size(get_bf(qp)); }

// int max_inline_data;
constexpr auto get_max_inline(const struct ibv_qp *qp) { return *ptr_add<uint32_t>(qp, 552); }
// constexpr auto get_post_timing(const struct ibv_qp *qp) { return ptr_add<uint64_t>(qp, 960); }

// struct ibv_cq
constexpr auto get_db(const struct ibv_cq *cq) { return *ptr_add<__be32 *>(cq, 464); }
constexpr auto get_active_buf(const struct ibv_cq *cq) { return *ptr_add<void *>(cq, 416); }
constexpr auto get_cq_buf(const struct ibv_cq *cq){ return *ptr_add<struct mlx5_cqe64 *>(get_active_buf(cq), 0); }
constexpr auto get_cq_pos_ptr(const struct ibv_cq *cq) { return ptr_add<uint32_t>(cq, 456); }
constexpr auto get_poll_timing(const struct ibv_cq *cq) { return ptr_add<uint64_t>(cq, 592); }

// clang-format on

inline mlx5_wqe_ctrl_seg *append_ctrl_seg(void *cur_seg, uint32_t mlx5_opcode,
                                          uint32_t sq_pos, uint32_t imm,
                                          uint32_t send_flags,
                                          uint32_t opmod = 0) {
  auto ctrl_seg = (mlx5_wqe_ctrl_seg *)cur_seg;
  // htobe32(((cur_post & 0xffff) << 8) | mlx5_opcode | (opmod << 24));
  ctrl_seg->opmod_idx_opcode =
      htobe32(((sq_pos & 0xffff) << 8) | mlx5_opcode | (opmod << 24));
  ctrl_seg->signature = 0;             // enable if env: MLX5_QP_SIGNATURE=1
  ctrl_seg->dci_stream_channel_id = 0; // enable if DCT
  ctrl_seg->fm_ce_se = send_flags;
  ctrl_seg->imm = imm;
  return ctrl_seg;
}

inline mlx5_wqe_raddr_seg *append_raddr_seg(void *cur_seg, uint64_t raddr,
                                            __be32 rkey_be32) {
  auto raddr_seg = (mlx5_wqe_raddr_seg *)cur_seg;
  raddr_seg->raddr = htobe64(raddr);
  raddr_seg->rkey = rkey_be32;
  raddr_seg->reserved = 0;
  return raddr_seg;
}

inline mlx5_wqe_atomic_seg *append_atomic_seg(void *cur_seg, uint64_t cmp,
                                              uint64_t swap_add) {
  auto atomic_seg = (mlx5_wqe_atomic_seg *)cur_seg;
  atomic_seg->swap_add = htobe64(swap_add);
  atomic_seg->compare = htobe64(cmp);
  return atomic_seg;
}

struct mlx5_wqe_masked_atomic_seg {
  __be64 swap_add;
  __be64 compare;
  __be64 swap_add_mask;
  __be64 compare_mask;
};

inline mlx5_wqe_masked_atomic_seg *
append_masked_atomic_seg(void *cur_seg, uint64_t cmp, uint64_t swap_add,
                         uint64_t cmp_mask, uint64_t swap_add_mask) {
  auto masked_atomic_seg = (mlx5_wqe_masked_atomic_seg *)cur_seg;
  masked_atomic_seg->swap_add = htobe64(swap_add);
  masked_atomic_seg->compare = htobe64(cmp);
  masked_atomic_seg->swap_add_mask = htobe64(swap_add_mask);
  masked_atomic_seg->compare_mask = htobe64(cmp_mask);
  return masked_atomic_seg;
}

struct mlx5_wqe_masked_faa_atomic_seg {
  __be64 swap_add;
  __be64 swap_add_mask;
};

inline mlx5_wqe_masked_faa_atomic_seg *
append_masked_faa_atomic_seg(void *cur_seg, uint64_t swap_add,
                             uint64_t swap_add_mask) {
  auto masked_atomic_seg = (mlx5_wqe_masked_faa_atomic_seg *)cur_seg;
  masked_atomic_seg->swap_add = htobe64(swap_add);
  masked_atomic_seg->swap_add_mask = htobe64(swap_add_mask);
  return masked_atomic_seg;
}

inline void memcpy_to_ring(void *ring_buf, size_t ring_size, void *dst,
                           void *src, size_t len) {
  auto ring_end = (uint8_t *)ring_buf + ring_size;
  auto dst_u8 = (uint8_t *)dst;
  if (dst_u8 + len <= ring_end)
    memcpy(dst, src, len);
  else {
    auto len1 = ring_end - dst_u8;
    memcpy(dst, src, len1);
    memcpy(ring_buf, (uint8_t *)src + len1, len - len1);
  }
}

inline uint32_t append_data_seg(void *cur_seg, void *ring_buf, size_t ring_size,
                                void *laddr, __be32 lkey_be32, uint32_t len,
                                bool inline_flag) {
  uint32_t nseg16 = 0;
  if (inline_flag) {
    auto inl_seg = (mlx5_wqe_inl_data_seg *)cur_seg;
    cur_seg = inl_seg + 1;
    memcpy_to_ring(ring_buf, ring_size, cur_seg, laddr, len);
    inl_seg->byte_count = htobe32(len | MLX5_INLINE_SEG);
    nseg16 = upper_div(len + sizeof(mlx5_wqe_inl_data_seg), send_wqe_seg_size);
  } else {
    auto data_seg = (mlx5_wqe_data_seg *)cur_seg;
    data_seg->byte_count = htobe32(len);
    data_seg->lkey = lkey_be32;
    data_seg->addr = htobe64((uint64_t)laddr);
    nseg16 = upper_div(sizeof(mlx5_wqe_data_seg), send_wqe_seg_size);
  }
  return nseg16;
}

inline auto do_masked_atomic_op(ibv_qp *qp, uint64_t wrid, uint64_t mlx5_opcode,
                                uint64_t raddr, __be32 rkey, void *laddr,
                                __be32 lkey, uint64_t cmp, uint64_t swap_add,
                                uint64_t cmp_mask, uint64_t swap_add_mask,
                                bool signal = true) {
  auto idx = get_sq_pos(qp) & (get_sq_size(qp) - 1);
  auto cur_seg = (uint8_t *)get_sq_buf(qp) + idx * send_wqe_align_size;

  uint32_t send_flags = signal ? MLX5_WQE_CTRL_CQ_UPDATE : 0;
  auto ctrl_seg =
      append_ctrl_seg(cur_seg, mlx5_opcode, get_sq_pos(qp), 0, send_flags, 9);
  //   mlx5_qp->sq.wr_data[idx] = 0;
  auto raddr_seg = append_raddr_seg(ctrl_seg + 1, raddr, htobe32(rkey));
  auto masked_atomic_seg = append_masked_atomic_seg(
      raddr_seg + 1, cmp, swap_add, cmp_mask, swap_add_mask);

  auto data_seg = (mlx5_wqe_data_seg *)(masked_atomic_seg + 1);
  if ((void *)data_seg == get_sqend(qp))
    data_seg = (mlx5_wqe_data_seg *)get_sq_buf(qp);
  data_seg->byte_count = htobe32(8);
  data_seg->lkey = htobe32(lkey);
  data_seg->addr = htobe64((uint64_t)laddr);
  uint32_t nseg16 = 5;

  ctrl_seg->qpn_ds = htobe32(nseg16 | (qp->qp_num << 8));

  get_wrid_map(qp)[idx] = wrid;
  get_wqe_head(qp)[idx] = get_sqhead(qp)++;

  get_sq_pos(qp) += upper_div(nseg16 * 16, send_wqe_align_size);
  return std::make_tuple(ctrl_seg, nseg16);
}

inline auto do_masked_atomic_faa_op(ibv_qp *qp, uint64_t wrid,
                                    uint64_t mlx5_opcode, uint64_t raddr,
                                    __be32 rkey, void *laddr, __be32 lkey,
                                    uint64_t swap_add, uint64_t swap_add_mask,
                                    bool signal = true) {
  auto idx = get_sq_pos(qp) & (get_sq_size(qp) - 1);
  auto cur_seg = (uint8_t *)get_sq_buf(qp) + idx * send_wqe_align_size;

  // 这里MLX5_WQE_CTRL_CQ_UPDATE就是设置signal，填0就是no signal
  uint32_t send_flags = signal ? MLX5_WQE_CTRL_CQ_UPDATE : 0;
  auto ctrl_seg =
      append_ctrl_seg(cur_seg, mlx5_opcode, get_sq_pos(qp), 0, send_flags, 9);

  //   mlx5_qp->sq.wr_data[idx] = 0;
  auto raddr_seg = append_raddr_seg(ctrl_seg + 1, raddr, htobe32(rkey));
  auto masked_atomic_seg =
      append_masked_faa_atomic_seg(raddr_seg + 1, swap_add, swap_add_mask);

  auto data_seg = (mlx5_wqe_data_seg *)(masked_atomic_seg + 1);
  if ((void *)data_seg == get_sqend(qp))
    data_seg = (mlx5_wqe_data_seg *)get_sq_buf(qp);
  data_seg->byte_count = htobe32(8);
  data_seg->lkey = htobe32(lkey);
  data_seg->addr = htobe64((uint64_t)laddr);
  uint32_t nseg16 = 4;

  ctrl_seg->qpn_ds = htobe32(nseg16 | (qp->qp_num << 8));

  get_wrid_map(qp)[idx] = wrid;
  get_wqe_head(qp)[idx] = get_sqhead(qp)++;

  get_sq_pos(qp) += upper_div(nseg16 * 16, send_wqe_align_size);
  return std::make_tuple(ctrl_seg, nseg16);
}