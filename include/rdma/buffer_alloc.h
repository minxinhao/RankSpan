#pragma once
#include "buffer_allocator.h"
#include <cstdint>
#include <stdint.h>

#include <atomic>
#include <cassert>
#include <format>
#include <limits>
#include <list>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <type_traits>

#include "util.h"

// class AtomicCacheAlloc {
//   // 释放的空间不会被reset 0 而释放
//   // 允许并发访问,内部使用atomic实现并发
//   // start对应的空间需要来自lmr，以支持cache从远端同步数据
//   // 还是按照固定大小的slot_size管理空间，减少性能的影响
//   // 整个start空间按照slot_size_一个slot组织为数组
//   // free_slot存储释放的slot，分配时优先分配free_slot的空间

//   char *slot_;
//   uint64_t slot_size_;
//   uint64_t num_slot_;

//   std::atomic_uint64_t first_slot_;
//   std::atomic_uint64_t num_free_slot;
//   std::atomic_uintptr_t *free_slot_;

//  public:
//   AtomicCacheAlloc(char *slot, uint64_t slot_size, uint64_t num_slot)
//       : slot_(slot),
//         slot_size_(slot_size),
//         num_slot_(num_slot),
//         first_slot_(0),
//         num_free_slot(0),
//         free_slot_(new std::atomic_uintptr_t[num_slot]) {
//     assert(slot_ != nullptr);
//     assert(slot_size_ < 100 * 1024 * 1024);
//     assert(num_slot > 0);
//     memset(free_slot_, 0, sizeof(std::atomic_uintptr_t) * num_slot);
//   }

//   ~AtomicCacheAlloc() {
//     delete[] free_slot_;
//     PRINTLN("~AtomicCacheAlloc");
//   }

//   char *alloc() {
//     while (true) {
//       uint64_t old_free = num_free_slot.load();
//       if (old_free == 0 || old_free > num_slot_) {
//         uint64_t old_first = first_slot_.fetch_add(1);
//         if (old_first >= num_slot_) {
//           PRINTLN("No more free slot for alloc:{}", slot_size_);
//           crack();
//         }
//         char *res = slot_ + old_first * slot_size_;
//         // PRINTLN("first alloc ptr:{}", (void *)res);
//         return res;
//       }
//       old_free = num_free_slot.fetch_sub(1);
//       if (old_free == 0 || old_free > num_slot_) {
//         // num_free_slot被多个线程同时fetch_sub，而导致溢出
//         num_free_slot.fetch_add(1);
//         continue;
//       }

//       uintptr_t cur_slot = free_slot_[old_free - 1].load();
//       if (!free_slot_[old_free - 1].compare_exchange_strong(cur_slot, 0)) {
//         crack();
//       }
//       char *res = (char *)cur_slot;
//       {
//         auto thread_id = std::this_thread::get_id();
//         uint64_t thread_id_as_uint64 =
//         std::hash<std::thread::id>{}(thread_id); PRINTLN(
//             "Alloc:{} thread : {} alloc old free : {} old_free - 1 : {} ptr "
//             ":{} ",
//             (void *)(this), thread_id_as_uint64, old_free, old_free - 1,
//             (void *)res);
//       }
//       return res;
//     }
//   }

//   void free(char *slot) {
//     while (true) {
//       //
//       为了避免更新num_free_slot，但是对应的free_slot还没有被更新，导致的错误
//       uint64_t old_free = num_free_slot.load();
//       if (old_free >= num_slot_) {
//         // 并发的alloc使得num_free_slot小于0
//         PRINTLN("==========");
//         continue;
//       }

//       // 为了避免并发冲突，只能将num_free_slot中没用到的部分设置为0
//       uintptr_t old_slot = 0;
//       if (!free_slot_[old_free].compare_exchange_strong(old_slot,
//                                                         (uintptr_t)slot)) {
//         // cas失败代表其他thread插入成功
//         PRINTLN("========== old_free:{} old_slot:{}", old_free, old_slot);
//         continue;
//       }
//       {
//         auto thread_id = std::this_thread::get_id();
//         uint64_t thread_id_as_uint64 =
//         std::hash<std::thread::id>{}(thread_id); PRINTLN("Alloc:{} thread:{}
//         add free : {} ptr: {} ", (void *)this,
//                 thread_id_as_uint64, old_free, (void *)slot);
//       }
//       num_free_slot.fetch_add(1);
//       break;
//     }
//   }

//   uint64_t slot_size() { return slot_size_; }
// };

class AtomicCacheAlloc {
  // 上面的atomic cache alloc存在bug，换成lock的进行测试。
  // start对应的空间需要来自lmr，以支持cache从远端同步数据
  // 还是按照固定大小的slot_size管理空间，减少性能的影响
  // 整个start空间按照slot_size_一个slot组织为数组
  // free_slot存储释放的slot，分配时优先分配free_slot的空间

  char *slot_;
  uint64_t slot_size_;
  uint64_t num_slot_;

  uint64_t first_slot_;
  uint64_t num_free_slot;
  uintptr_t *free_slot_;
  std::mutex mtx;

public:
  AtomicCacheAlloc(char *slot, uint64_t slot_size, uint64_t num_slot)
      : slot_(slot), slot_size_(slot_size), num_slot_(num_slot),
        first_slot_(0), num_free_slot(0), free_slot_(new uint64_t[num_slot]),
        mtx() {
    assert(slot_ != nullptr);
    assert(slot_size_ < 100 * 1024 * 1024);
    assert(num_slot > 0);
  }

  ~AtomicCacheAlloc() {
    delete[] free_slot_;
    PRINTLN("~AtomicCacheAlloc");
  }

  char *alloc() {
    std::unique_lock<std::mutex> lock(mtx);
    if (num_free_slot == 0) {
      if (first_slot_ >= num_slot_) {
        PRINTLN("No more free slot for alloc:{}", slot_size_);
        crack();
      }
      char *res = slot_ + first_slot_ * slot_size_;
      first_slot_++;
      // PRINTLN("first alloc ptr:{}", (void *)res);
      return res;
    }
    char *res = (char *)free_slot_[num_free_slot - 1];
    {
      // auto thread_id = std::this_thread::get_id();
      // uint64_t thread_id_as_uint64 =
      // std::hash<std::thread::id>{}(thread_id);
      // PRINTLN("Alloc:{} thread:{} alloc old free:{} old_free-1:{} ptr:{}",
      //         (void *)(this), thread_id_as_uint64, num_free_slot,
      //         num_free_slot - 1, (void *)res);
    }
    num_free_slot--;
    return res;
  }

  void free(char *slot) {
    std::unique_lock<std::mutex> lock(mtx);

    free_slot_[num_free_slot] = (uintptr_t)slot;
    {
      //  auto thread_id = std::this_thread::get_id();
      // uint64_t thread_id_as_uint64 =
      // std::hash<std::thread::id>{}(thread_id);
      // PRINTLN("Alloc:{} thread:{} add free:{} ptr:{}", (void *)this,
      //         thread_id_as_uint64, num_free_slot, (void *)slot);
    }
    num_free_slot++;
  }

  uint64_t slot_size() { return slot_size_; }
};

class CacheAlloc {
  // 释放的空间不会被reset 0 而释放
  // 每个client独占,不允许并发访问
  // start对应的空间需要来自lmr，以支持cache从远端同步数据
  // 还是按照固定大小的slot_size管理空间，减少性能的影响
  // 整个start空间按照slot_size_一个slot组织为数组
  // free_slot存储释放的slot，分配时优先分配free_slot的空间

  char *slot_;
  uint64_t slot_size_;
  uint64_t num_slot_;

  uint64_t first_slot_;
  // 不在初始化时就全部使用free_slot_存储所有的指针，是为了避免这个list或者vector也好消耗太大的空间
  // 选用list也是因为动态插入删除数据不会有太大的空间抖动和移动开销
  std::list<char *> free_slot_;

public:
  CacheAlloc(char *slot, uint64_t slot_size, uint64_t num_slot)
      : slot_(slot), slot_size_(slot_size), num_slot_(num_slot),
        first_slot_(0), free_slot_() {
    assert(slot_ != nullptr);
    assert(slot_size_ < 100 * 1024 * 1024);
    assert(num_slot > 0);
  }

  ~CacheAlloc() { PRINTLN("~CacheAlloc"); }

  char *alloc() {
    if (free_slot_.empty()) {
      if (first_slot_ >= num_slot_) {
        PRINTLN("No more free slot for alloc:{}", slot_size_);
        crack();
      }
      char *res = slot_ + first_slot_ * slot_size_;
      first_slot_++;
      return res;
    }
    char *res = free_slot_.back();
    free_slot_.pop_back();
    return res;
  }

  void free(char *slot) { free_slot_.push_back(slot); }
};
