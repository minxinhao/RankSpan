#pragma once
#include "util.h"
#include <cstdint>
#include <stdint.h>
// 负责设置各个系统中可以配置的选项

// 测试
// 是否进行load阶段
constexpr bool test_load = true;
constexpr bool test_run = false;
constexpr bool use_crack_flag = false;

// perf
constexpr bool use_perf = false;
constexpr bool collect_insert_lat = false;

// generator
constexpr bool use_hash_key = true;
constexpr bool fixed_zipfian_num = true;

// local_table
// 经过我的测试，一个cli上，16-4下lock_table有14%的命中率。
// 但是由于follower本身的等待开销，其对性能是负优化。
// 在zipfian对相同leaf大量lock的情况下，lock-table能提升性能
constexpr bool use_lock_table = false;
// 这个大小对应的lock_table为768MB，开销巨大，后面需要测试调小
constexpr uint64_t kLocalLockNum = 4llu * 1024 * 1024;

// 各个索引复用
constexpr bool init_remote_tree = false;
constexpr bool pre_load = false;
constexpr bool collect_lock_wait = false;
constexpr bool use_dev_cas = true;
