#pragma once
#include <aiordma.h>  // The target supplies its own RDMA transport.
#include "r_addr.h"
#include "util.h"

#include <cassert>
#include <cstdint>
#include <stdint.h>
#include <vector>

// 根据LearnPiece中的计算，加上ROLEX论文的数据进行修正：
// 对于1亿KV(8 bytes key, 8 bytes val)，一个Leaf 16个KV，对应于16*16 = 256;
// 如果超出了256bytes，则减少几个KV。
// 平均一个model中1465个KV，也就是1465/16 = 91个Leaf
// 考虑leaf中没有被填满，则接近91*2=182个Leaf。
// 一共需要100000000/1465 = 68300个Learned Piece.
// 一共68300～68300*2=136600个Learned Piece。
// 一个model也就是一个learned piece为52bytes的数据开销，
// 总共的开销为68300*52 = 3.40MB,考虑范围和持续插入，大概开销为3.40MB~20MB。
// 如果缓存全部页表的开销为: 100000000/16 = 6,250,000个页表
// 只考虑缓存指针需要6,250,000*8=47.6MB
// 考虑rolex的SLT开销，为47.6*(1+256/91) = 181MB
// 对更小的LT，如25，缓存开销为47.6*(1+256/25) = 535MB
constexpr uint64_t UPPER_REGION_SIZE = (1 << 20) * 200; // 200 MB

struct r_alloc_region {
  r_addr s_addr;
  uint64_t total_len;
  uint64_t offset;

  r_alloc_region() : r_alloc_region(r_addr(0, 0), 0, 0) {}

  r_alloc_region(r_addr s, uint64_t len, uint64_t off)
      : s_addr(s), total_len(len), offset(off) {}
};

class RAlloc {
public:
  std::vector<rdma_rmr> *rmrs;
  std::vector<r_alloc_region> regions;
  uint8_t last_region;
  int num_region;
  int cli_id;
  int coro_id;

public:
  RAlloc(int _cli_id = 0, int _coro_id = 0,
         std::vector<rdma_rmr> *rmrs = nullptr)
      : rmrs(rmrs), regions(0), last_region(0), num_region(0),
        cli_id(_cli_id), coro_id(_coro_id) {}

  void AddRRegion(r_addr s, uint64_t len) {
    regions.emplace_back(s, len, 0);
    num_region++;
  }

  // 在所有mem-node之间round-bin的方式进行分配
  r_addr round_alloc(uint64_t size, bool align = false) {
    last_region = (last_region + 1) % num_region;
    return alloc(last_region, size, align);
  }

  // SMART要求地址的低8bits为0，额外为其定义一个接口
  r_addr round_alloc_align(uint64_t size) {
    last_region = (last_region + 1) % num_region;
    return alloc_align(last_region, size);
  }

  r_addr round_alloc_align(uint64_t size, uint32_t align_bits) {
    last_region = (last_region + 1) % num_region;
    return alloc_align(last_region, size, align_bits);
  }
  r_addr alloc(uint8_t mem_id, uint64_t size, bool align = false) {
    auto &target_region = regions[mem_id];
    r_addr res(target_region.s_addr);
    res.p_addr += target_region.offset;
    if (align)
      res.p_addr = (res.p_addr + 7) & (~7llu); // 按八字节对齐

    target_region.offset = res.p_addr - target_region.s_addr.p_addr + size;

    if (target_region.offset >= target_region.total_len)
      PRINTLN("no more free space in remote region");

    return res;
  }

  // SMART要求地址的低8bits为0，额外为其定义一个接口
  // 不得不说，8bits为0对应着按照256bytes对齐来分配空间，这个空间开销太大了吧
  // Leaf本身大小为34 bytes, 这会导致巨大的空间浪费。
  // InternalNode是更大(8 + 8 + 256*8)，用在internal_page上勉强可以接受。
  // 对SMART较小的Leaf这个空间浪费也比较严重
  // 我们测试规模是最多8台MN，将mem_id使用3bits，这样对齐减小到8bytes，勉强可以接受。
  r_addr alloc_align(uint8_t mem_id, uint64_t size, uint32_t align_bits) {
    assert(align_bits < 63);
    auto &target_region = regions[mem_id];
    r_addr res(target_region.s_addr);
    res.p_addr += target_region.offset;
    const uint64_t align = (1ULL << align_bits) - 1;
    res.p_addr = (res.p_addr + align) & (~align);
    target_region.offset = res.p_addr - target_region.s_addr.p_addr + size;
    if (target_region.offset >= target_region.total_len) {
      PRINTLN("no more free space in remote region");
      return r_addr::Null();
    }
    return res;
  }

  r_addr alloc_align(uint8_t mem_id, uint64_t size) {
    auto &target_region = regions[mem_id];
    r_addr res(target_region.s_addr);
    res.p_addr += target_region.offset;
    uint64_t align = (1 << ALLOC_ALLIGN_BIT) - 1;
    res.p_addr = (res.p_addr + align) & (~align);

    target_region.offset = res.p_addr - target_region.s_addr.p_addr + size;

    if (target_region.offset >= target_region.total_len) {
      PRINTLN("no more free space in remote region");
      return r_addr::Null();
    }

    return res;
  }

  // 返回下一次分配将要返回的地址，但不进行分配
  r_addr next_avail_addr(bool align = true) {
    uint8_t mem_id = (last_region + 1) % num_region;
    auto &target_region = regions[mem_id];
    r_addr res(target_region.s_addr);
    res.p_addr += target_region.offset;
    if (align) {
      uint64_t align = (1 << ALLOC_ALLIGN_BIT) - 1;
      res.p_addr = (res.p_addr + align) & (~align);
    }
    return res;
  }


  // 返回下一次分配将要返回的地址，但不进行分配
  r_addr next_avail_addr_at(uint8_t mem_id, bool align = true) {
    auto &target_region = regions[mem_id];
    r_addr res(target_region.s_addr);
    res.p_addr += target_region.offset;
    if (align) {
      uint64_t align = (1 << ALLOC_ALLIGN_BIT) - 1;
      res.p_addr = (res.p_addr + align) & (~align);
    }
    return res;
  }
};
