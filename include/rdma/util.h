#pragma once
#include <cstdint>
#include <numa.h>
#include <sched.h>
#include <stdint.h>

#include <cstddef>
#include <format>
#include <iostream>
#include <sstream>
#include <string>

constexpr uint64_t KB = 1024llu;
constexpr uint64_t MB = 1024llu * KB;
constexpr uint64_t GB = 1024llu * MB;

struct Slice {
  uint64_t len;
  char *data;
};

// cli_id + coro_id
using CallerID = std::tuple<uint64_t, uint64_t>;

template <> struct std::formatter<CallerID> {
  // 解析格式说明符
  constexpr auto parse(std::format_parse_context &ctx) { return ctx.begin(); }

  // 定义格式化逻辑
  auto format(const CallerID &id, std::format_context &ctx) const {
    auto [cli_id, coro_id] = id;
    std::format_to(ctx.out(), "[{}:{}] ", cli_id, coro_id);
    return ctx.out();
  }
};

inline std::string split_line(int len) { return std::string(len, '='); }

void println_with_macro(const char *file, int line, std::string_view fmt,
                        auto &&...args) {
  auto location_info =
      std::vformat("{}:{}: ", std::make_format_args(file, line));
  // auto formatted_message = std::vformat(
  //     fmt, std::make_format_args(std::forward<decltype(args)>(args)...));
  auto formatted_message = std::vformat(fmt, std::make_format_args(args...));

  std::cerr << location_info + formatted_message << std::endl;
}

#define PRINTLN(fmt, ...)                                                      \
  println_with_macro(__FILE__, __LINE__, fmt __VA_OPT__(, ) __VA_ARGS__)

// 整合后的模板函数
template <typename T> std::string formatNumber(T num, bool isHex = false) {
  std::stringstream ss;
  std::string numStr;

  if (isHex) {
    ss << std::hex << num;
    numStr = ss.str();
  } else {
    numStr = std::to_string(num);
  }

  std::string formatted;
  for (size_t i = 0; i < numStr.length(); ++i) {
    if (i > 0 && (numStr.length() - i) % 4 == 0) {
      formatted += '\'';
    }
    formatted += numStr[i];
  }

  return formatted;
}

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#endif
inline std::string int128_str(__int128 value) {
  if (value == 0)
    return "0";
  bool negative = false;
  if (value < 0) {
    negative = true;
    value = -value;
  }
  std::string result;
  while (value != 0) {
    int digit = value % 10;
    result = static_cast<char>('0' + digit) + result;
    value /= 10;
  }

  return (negative) ? ("-" + result) : result;
}
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

// 用于强行segment fault
inline void crack() {
  int *nullPointer = nullptr;
  *nullPointer = 10; // 访问空指针的内存地址
}

inline std::string print_cpu_info() {
  // 获取线程的CPU ID
  int cpuId = sched_getcpu();
  auto info = std::format("Thread CPU ID: {}", cpuId);

  // 获取CPU ID所属的NUMA节点
  int numaNode = numa_node_of_cpu(cpuId);
  info += std::format("NUMA Node: {}", numaNode);
  return info;
}

inline void bind_core(int core_id) {
  cpu_set_t cpuset;
  CPU_ZERO(&cpuset);
  CPU_SET(core_id, &cpuset);
  (void)pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
}

__uint128_t hash(const void *key, const int len,
                 const uint32_t seed = 0) noexcept;
