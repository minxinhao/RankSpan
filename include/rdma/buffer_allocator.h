#pragma once
#include <atomic>
#include <cstdint>
#include <format>
#include <limits>
#include <stdexcept>
#include <string>
#include <type_traits>

class BufferAlloc {
  char *start;
  uint64_t offset;
  uint64_t buf_size;

public:
  //   每个client独占，不考虑并发访问
  BufferAlloc() : start(nullptr), offset(0), buf_size(0) {}

  BufferAlloc(void *_start, uint64_t _size)
      : start((char *)_start), offset(0), buf_size(_size) {
    // PRINTLN("start: {}, offset:{} size: {}\n", (uint64_t)start, offset,
    //         buf_size);
  }

  std::string info() {
    return std::format("start: {:x}, offset:{} end: {:x}\n", (uint64_t)start,
                       offset, (uint64_t)start + buf_size);
  }

  // 为了兼容rmda，buffer_alloc的析构函数不负责释放内存
  ~BufferAlloc() {}

  uint64_t memory_cost() {
    return std::atomic_ref<uint64_t>(offset).load(std::memory_order_acquire);
  }

  char *base() { return start; }

  uint64_t capacity() const { return buf_size; }

  uint64_t cur_off() { return offset; }

  void set(void *_start, uint64_t _size) {
    start = reinterpret_cast<char *>(_start);
    buf_size = _size;
    offset = 0;
  }

  void ReSet(uint64_t _start) {
    if (_start > buf_size)
      throw std::out_of_range("BufferAlloc reset outside capacity");
    offset = _start;
  }

  // 从前往后分配
  template <typename T>
  std::remove_cvref_t<T> *alloc(uint64_t num, bool align = false) {
    using target_type = std::remove_cvref_t<T>;
    if (num > std::numeric_limits<uint64_t>::max() / sizeof(target_type))
      throw std::overflow_error("BufferAlloc request size overflow");
    const uint64_t bytes = num * sizeof(target_type);
    if (offset > buf_size)
      throw std::overflow_error("BufferAlloc offset outside capacity");
    uint64_t aligned_offset = offset;
    if (align) {
      const uintptr_t raw = reinterpret_cast<uintptr_t>(start) + offset;
      const uint64_t padding = (8 - (raw & 7U)) & 7U;
      if (padding > buf_size - offset)
        throw std::overflow_error("BufferAlloc alignment exceeds capacity");
      aligned_offset += padding;
    }
    if (bytes > buf_size - aligned_offset)
      throw std::overflow_error("BufferAlloc exhausted");
    char *res = start + aligned_offset;
    offset = aligned_offset + bytes;
    return reinterpret_cast<target_type *>(res);
  }

  // 不考虑并发，简单释放空间，调用的地址很少
  void free(uint64_t size) {
    if (size > offset)
      throw std::underflow_error("BufferAlloc free underflow");
    offset -= size;
  }

  // 从前往后分配
  // 使用CAS更新offset以支持并发访问
  // 默认start为8 bytes对齐,分配地址也按8bytes对齐
  // 只允许并发的atomic_alloc调用。
  // 测试了一下，在这个atomic_alloc上的竞争十分激烈，转用每个thread单独一个buffer_alloc
  char *atomic_alloc(uint64_t alloc_size) {
    if (alloc_size > std::numeric_limits<uint64_t>::max() - 7)
      throw std::overflow_error("BufferAlloc atomic request overflow");
    alloc_size = (alloc_size + 7) & (~7llu);
    std::atomic_ref<uint64_t> offset_ref(offset);
    uint64_t old_offset = offset_ref.load(std::memory_order_acquire);
    for (;;) {
      if (old_offset > buf_size || alloc_size > buf_size - old_offset)
        throw std::overflow_error("BufferAlloc atomic allocation exhausted");
      if (offset_ref.compare_exchange_weak(
              old_offset, old_offset + alloc_size, std::memory_order_acq_rel,
              std::memory_order_acquire))
        return start + old_offset;
    }
  }
};
