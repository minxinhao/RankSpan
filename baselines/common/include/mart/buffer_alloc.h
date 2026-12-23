#pragma once
#include "rdma/buffer_allocator.h"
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












































































































class AtomicCacheAlloc {






  char *slot_;
  uint64_t slot_size_;
  uint64_t num_slot_;

  std::mutex mtx;
  uint64_t first_slot_;
  uint64_t num_free_slot;
  uintptr_t *free_slot_;

public:
  AtomicCacheAlloc(char *slot, uint64_t slot_size, uint64_t num_slot)
      : slot_(slot), slot_size_(slot_size), num_slot_(num_slot), mtx(),
        first_slot_(0), num_free_slot(0), free_slot_(new uint64_t[num_slot]) {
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

      return res;
    }
    char *res = (char *)free_slot_[num_free_slot - 1];
    {






    }
    num_free_slot--;
    return res;
  }

  void free(char *slot) {
    std::unique_lock<std::mutex> lock(mtx);

    free_slot_[num_free_slot] = (uintptr_t)slot;
    {





    }
    num_free_slot++;
  }

  uint64_t slot_size() { return slot_size_; }
};

class CacheAlloc {







  char *slot_;
  uint64_t slot_size_;
  uint64_t num_slot_;

  uint64_t first_slot_;


  std::list<char *> free_slot_;

public:
  CacheAlloc(char *slot, uint64_t slot_size, uint64_t num_slot)
      : slot_(slot), slot_size_(slot_size), num_slot_(num_slot), first_slot_(0),
        free_slot_() {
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
