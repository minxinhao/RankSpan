#pragma once
#include <cassert>
#include <cstdint>
#include <stdint.h>

struct r_addr {
  uint8_t mem_id : 8;
  uint64_t p_addr : 56;
  r_addr() : r_addr(0, 0) {}

  static r_addr Null() {
    static r_addr zero;
    return zero;
  };

  static r_addr Widest() {
    static r_addr widest(~0ULL);
    return widest;
  };

  r_addr(uint32_t id, uint64_t addr) : mem_id(id), p_addr(addr) {}
  r_addr(uint64_t val) { from_u64(val); }
  // 拷贝构造
  r_addr(const r_addr &other) {
    mem_id = other.mem_id;
    p_addr = other.p_addr;
  }

  // 拷贝赋值
  r_addr &operator=(const r_addr &other) {
    mem_id = other.mem_id;
    p_addr = other.p_addr;
    return *this;
  }

  // 移动构造
  r_addr(r_addr &&other) noexcept {
    mem_id = other.mem_id;
    p_addr = other.p_addr;
  }

  // 移动赋值
  r_addr &operator=(r_addr &&other) noexcept {
    mem_id = other.mem_id;
    p_addr = other.p_addr;
    return *this;
  }

  r_addr operator+(const uint64_t offset) const {
    return r_addr(mem_id, p_addr + offset);
  }

  // operator +=
  r_addr &operator+=(const uint64_t offset) {
    p_addr += offset;
    return *this;
  }

  // operator -
  r_addr operator-(const uint64_t offset) const {
    assert(p_addr >= offset);
    return r_addr(mem_id, p_addr - offset);
  }

  bool operator==(const r_addr &other) const {
    return mem_id == other.mem_id && p_addr == other.p_addr;
  }

  bool operator!=(const r_addr &other) const {
    return mem_id != other.mem_id || p_addr != other.p_addr;
  }

  // operator <
  bool operator<(const r_addr &other) const {
    return mem_id < other.mem_id ||
           (mem_id == other.mem_id && p_addr < other.p_addr);
  }

  // operator <=
  bool operator<=(const r_addr &other) const {
    return mem_id < other.mem_id ||
           (mem_id == other.mem_id && p_addr <= other.p_addr);
  }

  uint64_t to_u64() const { return *(uint64_t *)(this); }

  void from_u64(uint64_t val) { *(uint64_t *)(this) = val; }

  // 按 4KB 向上对齐的函数
  void align_4kb_up() {
    // 4KB 对齐的掩码
    const uintptr_t alignment_mask = ~(4096 - 1);
    // 先加 4095 再按位与掩码
    this->p_addr = (this->p_addr + 4095) & alignment_mask;
  }

  // 向下对齐到8bytes, 并返回原始地址的uint8_t在对齐之后的8bytes中的mask
  uint64_t align_8b_down() {
    uint64_t old_addr = this->p_addr;
    this->p_addr = this->p_addr & ~(8 - 1);
    uint64_t shift = old_addr - this->p_addr;
    // 第mask个byte设置为FF
    uint64_t mask = 0xFFllu << (shift * 8);
    return mask;
  }
};
