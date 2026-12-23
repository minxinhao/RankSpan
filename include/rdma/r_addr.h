#pragma once
#include "remote_address.h"
#include "util.h"
#include <cassert>
#include <cstdint>
#include <format>
#include <stdint.h>


constexpr uint32_t ALLOC_ALLIGN_BIT = 3;

// 48-bit, used by SMART/CHIME node addr/leaf addr (not entry addr)
// SMART和CHIME这样的做法，实际上造成了一定程度的空间浪费
// 比如SMART和CHIME原代码中，ALLOC_ALLIGN_BIT= 8, 这实际上造成了巨大的空间浪费
// 我采用3bit的分配粒度，尽量减少空间浪费。
struct PackedGAddr {
  uint64_t mn_id : ALLOC_ALLIGN_BIT;
  uint64_t offset : 48 - ALLOC_ALLIGN_BIT;

  PackedGAddr() : mn_id(0), offset(0) {}

  PackedGAddr(r_addr addr) {
    assert(addr.p_addr % (1 << ALLOC_ALLIGN_BIT) == 0);
    mn_id = addr.mem_id;
    offset = addr.p_addr >> ALLOC_ALLIGN_BIT;
  }

  r_addr to_r_addr() const { return r_addr(mn_id, offset << ALLOC_ALLIGN_BIT); }

} __attribute__((packed));

static_assert(sizeof(PackedGAddr) == 6, "PackedGAddr size must be 6 bytes");

// 自定义 std::formatter
template <> struct std::formatter<r_addr> {
  // 解析格式说明符
  constexpr auto parse(std::format_parse_context &ctx) { return ctx.begin(); }

  // 定义格式化逻辑
  auto format(const r_addr &addr, std::format_context &ctx) const {
    return std::format_to(ctx.out(), "mem_id: {:#04x}, p_addr: {:#014x}",
                          static_cast<int>(addr.mem_id), addr.p_addr);
  }
};

inline r_addr START_PTR;

inline r_addr DEV_CAS_PTR;

inline r_addr SMART_ROOT_PTR;

inline r_addr CHIME_ROOT_PTR;

inline r_addr BPTrie_Root_PTR;

inline r_addr DART_RACE_DIR_PTR;

inline r_addr DART_Trie_Root_PTR;

inline r_addr REGION_BASE_PTR[10];

// 从此处开始，存放着每一层的LevelMeta和对应的修改Lock
// 因为单机版的RocksDB中，修改元数据时实际上也是进行上锁
inline r_addr LSM_LEVEL_META_AND_LOCK_PTR;

inline r_addr LSM_EDIT_LIST_HEAD_PTR;

inline const r_addr zero_r_addr = r_addr::Null();
