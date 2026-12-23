#pragma once
// 定义一些通用的结构体
#include "setting.h"
#include <chrono>
#include <cstdint>
#include <map>
#include <stdint.h>
#include <string>
#include <unordered_map>

struct Perf {
  // 用于性能统计
  std::unordered_map<std::string, uint64_t> cnts;
  std::unordered_map<std::string, double> perfs;
  // Perfs

  std::chrono::_V2::steady_clock::time_point start =
      std::chrono::steady_clock::time_point{};
  std::chrono::_V2::steady_clock::time_point end;

  void clear() {
    for (auto &c : cnts)
      c.second = 0;
    for (auto &p : perfs)
      p.second = 0;
  }

  void StartPerf() {
    if constexpr (!use_perf)
      return;

    // 如果start != 0，说明start没有被重置
    if (start != std::chrono::steady_clock::time_point{}) {
      PRINTLN("Perf start not reset");
      crack();
    }

    start = std::chrono::steady_clock::now();
  }

  double AddPerf(std::string &&perf) {
    if constexpr (!use_perf)
      return 0.0;

    end = std::chrono::steady_clock::now();
    double duration =
        std::chrono::duration<double, std::micro>(end - start).count();
    if (perfs.count(perf) == 0) {
      perfs[perf] = duration;
    } else {
      perfs[perf] += duration;
    }
    // 将start设置为0时刻
    start = std::chrono::steady_clock::time_point{};
    return duration;
  }

  void AddCnt(std::string &&cnt, int add_cnt = 1) {
    if constexpr (!use_perf)
      return;

    if (cnts.count(cnt) == 0) {
      cnts[cnt] = add_cnt;
    } else {
      cnts[cnt] += add_cnt;
    }
  }

  void Print() {
    if constexpr (!use_perf)
      return;

    for (auto i : perfs)
      printf("%s cost:%lf us\n", i.first.c_str(), i.second);
  }
};