//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
// Adapted for Vernier. See LICENSES for the upstream notices.
#pragma once
#include <stdint.h>
#include <string.h>

#include <algorithm>
#include <random>
#include <thread>
#include <utility>

namespace SkipList {



class Random {
 private:
  enum : uint32_t {
    M = 2147483647L
  };
  enum : uint64_t {
    A = 16807
  };

  uint32_t seed_;

  static uint32_t GoodSeed(uint32_t s) { return (s & M) != 0 ? (s & M) : 1; }

 public:

  enum : uint32_t { kMaxNext = M };

  explicit Random(uint32_t s) : seed_(GoodSeed(s)) {}

  void Reset(uint32_t s) { seed_ = GoodSeed(s); }

  uint32_t Next() {






    uint64_t product = seed_ * A;


    seed_ = static_cast<uint32_t>((product >> 31) + (product & M));



    if (seed_ > M) {
      seed_ -= M;
    }
    return seed_;
  }



  uint32_t Uniform(int n) { return Next() % n; }



  bool OneIn(int n) { return Uniform(n) == 0; }



  bool OneInOpt(int n) { return n > 0 && OneIn(n); }




  bool PercentTrue(int percentage) {
    return static_cast<int>(Uniform(100)) < percentage;
  }




  uint32_t Skewed(int max_log) { return Uniform(1 << Uniform(max_log + 1)); }



  static Random *GetTLSInstance() {
    thread_local Random *tls_instance;
    thread_local std::aligned_storage<sizeof(Random)>::type tls_instance_bytes;

    auto rv = tls_instance;
    if (rv == nullptr) {
      size_t seed = std::hash<std::thread::id>()(std::this_thread::get_id());
      rv = new (&tls_instance_bytes) Random((uint32_t)seed);
      tls_instance = rv;
    }
    return rv;
  }
};




class Random32 {
 private:
  std::mt19937 generator_;

 public:
  explicit Random32(uint32_t s) : generator_(s) {}


  uint32_t Next() { return static_cast<uint32_t>(generator_()); }



  uint32_t Uniform(uint32_t n) {
    return static_cast<uint32_t>(
        std::uniform_int_distribution<std::mt19937::result_type>(
            0, n - 1)(generator_));
  }




  uint32_t Uniformish(uint32_t n) {

    return static_cast<uint32_t>((uint64_t(generator_()) * uint64_t(n)) >> 32);
  }



  bool OneIn(uint32_t n) { return Uniform(n) == 0; }




  uint32_t Skewed(int max_log) {
    return Uniform(uint32_t{1} << Uniform(max_log + 1));
  }


  void Seed(uint32_t new_seed) { generator_.seed(new_seed); }
};


class Random64 {
 private:
  std::mt19937_64 generator_;

 public:
  explicit Random64(uint64_t s) : generator_(s) {}


  uint64_t Next() { return generator_(); }



  uint64_t Uniform(uint64_t n) {
    return std::uniform_int_distribution<uint64_t>(0, n - 1)(generator_);
  }



  bool OneIn(uint64_t n) { return Uniform(n) == 0; }




  uint64_t Skewed(int max_log) {
    return Uniform(uint64_t(1) << Uniform(max_log + 1));
  }
};


template <class RandomIt>
void RandomShuffle(RandomIt first, RandomIt last, uint32_t seed) {
  std::mt19937 rng(seed);
  std::shuffle(first, last, rng);
}


template <class RandomIt>
void RandomShuffle(RandomIt first, RandomIt last) {
  RandomShuffle(first, last, std::random_device{}());
}
}