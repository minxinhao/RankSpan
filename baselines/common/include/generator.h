#pragma once
#include "config.h"
#include "setting.h"
#include "util.h"

#include <cmath>
#include <cstdint>
#include <random>
#include <stdint.h>

const uint64_t kFNVOffsetBasis64 = 0xCBF29CE484222325;
const uint64_t kFNVPrime64 = 1099511628211;

inline uint64_t FNVHash64(uint64_t val) {
  uint64_t hash = kFNVOffsetBasis64;

  for (int i = 0; i < 8; i++) {
    uint64_t octet = val & 0x00ff;
    val = val >> 8;

    hash = hash ^ octet;
    hash = hash * kFNVPrime64;
  }
  return hash;
}

class Generator {
public:
  virtual uint64_t next(double u) = 0;
  virtual ~Generator() = default;
};

inline uint64_t rotl(const uint64_t x, int k) {
  return (x << k) | (x >> (64 - k));
}

class splitmix64 {
  uint64_t state;

public:
  splitmix64(uint64_t seed = 536873221) : state(seed) {}
  inline uint64_t operator()() {
    uint64_t z = (state += UINT64_C(0x9E3779B97F4A7C15));
    z = (z ^ (z >> 30)) * UINT64_C(0xBF58476D1CE4E5B9);
    z = (z ^ (z >> 27)) * UINT64_C(0x94D049BB133111EB);
    return z ^ (z >> 31);
  }
};

/// @brief Random Generator
class xoshiro256pp {
  uint64_t state[4];

public:
  const uint64_t jump128[4] = {0x180ec6d33cfd0aba, 0xd5a61266f0c9392c,
                               0xa9582618e03fc9aa, 0x39abdc4529b1661c};
  const uint64_t jump192[4] = {0x76e15d3efefdcbbf, 0xc5004e441c522fb3,
                               0x77710069854ee241, 0x39109bb02acbe635};
  xoshiro256pp(uint64_t seed = 536873221) {
    splitmix64 gen(seed);
    for (int i = 0; i < 4; ++i)
      state[i] = gen();
  }
  inline void next_state() {
    uint64_t t = state[1] << 17;
    state[2] ^= state[0];
    state[3] ^= state[1];
    state[1] ^= state[2];
    state[0] ^= state[3];
    state[2] ^= t;
    state[3] = rotl(state[3], 45);
  }
  inline uint64_t u64() {
    uint64_t result = rotl(state[0] + state[3], 23) + state[0];
    next_state();
    return result;
  }
  /// @brief return random float between [0,1.0]
  /// @return
  inline double f64() { return (u64() >> 11) * 0x1.0p-53; }
  inline double next() { return f64(); }
  void jump(const uint64_t *jmp_array = nullptr) {
    if (!jmp_array)
      jmp_array = jump128;
    uint64_t new_state[4] = {0};
    for (int i = 0; i < 4; ++i)
      for (int b = 0; b < 64; ++b) {
        if (jmp_array[i] & UINT64_C(1) << b)
          for (int j = 0; j < 4; ++j)
            new_state[j] ^= state[j];
        next_state();
      }
  }
};

class uniform : public Generator {
  std::mt19937_64 gen;
  std::uniform_int_distribution<uint64_t> dist;
  uint64_t max_item;

public:
  uniform(uint64_t _max_item, uint64_t seed)
      : max_item(_max_item), gen(seed), dist(1, _max_item) {}
  uint64_t next(double u) {
    if constexpr (use_hash_key) {
      // 使用hash函数，将key映射到[1,max_item-1]
      uint64_t hash_res = FNVHash64(dist(gen)) % (max_item - 1);
      return hash_res + 1;
    }
    return dist(gen);
  }
};

class seq_gen : public Generator {
  uint64_t items;
  uint64_t cur;

public:
  seq_gen(uint64_t start, uint64_t _items) : items{_items}, cur{start} {}
  uint64_t next(double u) { return cur++; }
};

// 修改seq负载，在协程线程间均匀分配整个key-space
// 每个线程生成start+gap,start+gap*2,start+gap*3....
class gap_seq_gen : public Generator {
  uint64_t items;
  uint64_t cur;
  uint64_t gap;

public:
  gap_seq_gen(uint64_t start, uint64_t _gap, uint64_t _items)
      : items{_items}, cur{start}, gap(_gap) {}
  uint64_t next(double u) {
    cur += gap;
    return cur;
  }
};

class zipf99 : public Generator {
  const double theta = .99;
  const double alpha = 1. / (1. - theta);
  const double zeta2theta = zeta(2);
  uint64_t items;
  uint64_t max_iterm;
  double ratio;
  double zetan;
  double eta;
  double zeta(uint32_t n) {
    double ans = 0.;
    for (uint32_t i = 1; i <= n; ++i)
      ans += pow(1. / i, theta);
    return ans;
  }

public:
  zipf99(uint64_t num_items, uint64_t _max_iterm)
      : items(num_items), max_iterm(_max_iterm), zetan(zeta(items)) {
    assert(num_items <= max_iterm);
    ratio = (1.0 * max_iterm) / (1.0 * num_items);
    eta = (1 - pow(2. / items, 1 - theta)) / (1 - zeta2theta / zetan);
  }
  uint64_t next(double u) {
    double uz = u * zetan;
    if (uz < 1.) {
      if constexpr (use_hash_key)
        return FNVHash64(1) % (max_iterm - 1) + 1;
      return 1;
    }
    if (uz < 1. + pow(.5, theta)) {
      if constexpr (use_hash_key)
        return FNVHash64(2) % (max_iterm - 1) + 1;
      return 2;
    }
    // return 1 + items * pow(eta * u - eta + 1, alpha) * ratio;
    uint64_t res = items * pow(eta * u - eta + 1, alpha);
    res = res * ratio;
    res = res + 1;
    if constexpr (use_hash_key)
      return FNVHash64(res) % (max_iterm - 1) + 1;
    return res;
  }
};

class SkewedLatestGenerator : public Generator {
public:
  SkewedLatestGenerator(uint64_t num_iterm, uint64_t _max_iterm)
      : max_iterm(_max_iterm), zipfian_(num_iterm, _max_iterm) {}

  uint64_t next(double u) {
    // if constexpr (use_hash_key)
    //   return FNVHash64(max_iterm - zipfian_.next(u)) % (max_iterm - 1) + 1;
    return max_iterm - zipfian_.next(u) + 1;
  }

private:
  uint64_t max_iterm;
  zipf99 zipfian_;
};

// 按照论文的描述，key-range接近一个SST的大小，也就是64MB
// 这里使用8bytes+8bytes的key+val进行估计
static constexpr uint64_t gen_sst_size = 64llu * MB;
// static constexpr uint64_t gen_sst_size = 32llu * MB;
// static constexpr uint64_t gen_sst_size = 16llu * MB;
// static constexpr uint64_t gen_sst_size = 8llu * MB;
// static constexpr uint64_t gen_sst_size = 4llu * MB;
// static constexpr uint64_t gen_sst_size = 2llu * MB;
// static constexpr uint64_t gen_sst_size = 1llu * MB;
// static constexpr uint64_t gen_sst_size = 512llu * KB;
// static constexpr uint64_t gen_sst_size = 256llu * KB;
// static constexpr uint64_t gen_sst_size = 128llu * KB;
// static constexpr uint64_t gen_sst_size = 64llu * KB;
// static constexpr uint64_t gen_sst_size = 16llu * KB;
static constexpr uint64_t gen_range_size = gen_sst_size / 16;

/// @brief 根据论文Characterizing, Modeling, and Benchmarking RocksDB Key-Value
/// Workloads at Facebook 中描述的负载特征进行实现
// 1. 维护若干个key-range
// 2. 每次生成的key，使用Zipf分布选择一个key-range
// 2. 在该范围内随机选择(uniform)一个 key
// 同时，需要提供配套的Merge/read-modify-write操作（占比95%）,
// 也就是对同一个key进行先read再write的操作
class ZipStripRandGen : public Generator {

  uint64_t num_iterm;
  uint64_t max_iterm;

  // num_range = _max_iterm/range_size
  uint64_t num_range;

  // 用于挑选对应的key-range，[0,num_range)
  zipf99 zipfian_;

  // 用于挑选key-range中的key, [0,range_size)
  uniform uniform_;

public:
  ZipStripRandGen(uint64_t _num_iterm, uint64_t _max_iterm, uint64_t seed)
      : num_iterm(_num_iterm), max_iterm(_max_iterm),
        num_range(_max_iterm / gen_range_size), zipfian_(num_range, num_range),
        uniform_(gen_range_size, seed) {}

  uint64_t next(double u) {
    uint64_t range_id = zipfian_.next(u);
    uint64_t key_id = uniform_.next(u);
    uint64_t start_key = range_id * gen_range_size;
    if constexpr (use_hash_key)
      // 因为要保持在一个key-range内，所以hash start_key，而不是最终的key
      start_key = FNVHash64(start_key) % (max_iterm - gen_range_size) + 1;
    uint64_t key = start_key + key_id;
    return key;
  }
};

/// @brief 根据论文Characterizing, Modeling, and Benchmarking RocksDB Key-Value
/// Workloads at Facebook 中描述的负载特征进行实现
// 1. 维护若干个key-range
// 2. 每次生成的key，使用Zipf分布选择一个key-range
// 2. 在该范围内Zipf选择一个 key
// 同时，需要提供配套的Merge/read-modify-write操作（占比95%）,
// 也就是对同一个key进行先read再write的操作
class ZipStripDistGen : public Generator {

  uint64_t num_iterm;
  uint64_t max_iterm;

  // num_range = _max_iterm/range_size
  uint64_t num_range;

  // 用于挑选对应的key-range，[0,num_range)
  zipf99 zipfian_range_id;

  // 用于挑选key-range中的key, [0,range_size)
  zipf99 zipfian_key_id;
  // 额外保留一个uniform生成器，用于挑选key-range中的key
  // 不然和range_id使用同一个生成器，会存在一定的相关性
  xoshiro256pp key_uniform;

public:
  ZipStripDistGen(uint64_t _num_iterm, uint64_t _max_iterm, uint64_t seed)
      : num_iterm(_num_iterm), max_iterm(_max_iterm),
        num_range(_max_iterm / gen_range_size),
        zipfian_range_id(num_range, num_range),
        zipfian_key_id(gen_range_size, gen_range_size), key_uniform(seed) {}

  uint64_t next(double u) {
    uint64_t range_id = zipfian_range_id.next(u);
    double key_u = key_uniform.next();
    uint64_t key_id = zipfian_key_id.next(key_u);
    // key_id = 0;
    uint64_t start_key = range_id * gen_range_size;
    if constexpr (use_hash_key)
      // 因为要保持在一个key-range内，所以hash start_key，而不是最终的key
      start_key = FNVHash64(start_key) % (max_iterm - gen_range_size) + 1;
    uint64_t key = start_key + key_id;
    return key;
  }
};

enum class PatternType : uint64_t {
  // 0: seq, 1: uniform, 2: zipfian, 3: latest
  Seq = 0,
  Uniform = 1,
  Zipfian = 2,
  Latest = 3,
  ZipStripDist = 4,
  ZipStripRand = 5,
};

// generator和key_chooser的pair
using GenChooser = std::tuple<Generator *, xoshiro256pp *>;
inline uint64_t MAX_KEY = 10'0000'0000;

// @brief create generators for each coroutine
inline std::vector<GenChooser> create_gens_chooser(Config &config,
                                                   bool is_load) {
  std::vector<GenChooser> gens_and_choosers;
  PatternType pattern_type;
  if (is_load)
    pattern_type = static_cast<PatternType>(config.load_type);
  else
    pattern_type = static_cast<PatternType>(config.run_type);

  uint64_t max_item = MAX_KEY;
  // uint64_t max_item = UINT64_MAX;
  uint64_t total_coro = config.num_comp_machine * config.thread_per_compute *
                        config.coro_per_thread;
  uint64_t item_per_coro;
  if constexpr (fixed_zipfian_num) {
    uint64_t split_num = 16 * 4;
    // split_num = config.num_load / 300; // for 16.8 delegate
    item_per_coro = config.num_load / split_num;
  } else {
    if (is_load)
      item_per_coro = config.num_load / total_coro;
    else
      item_per_coro = config.num_run / total_coro;
  }

  auto create_one = [&](uint64_t global_id) {
    xoshiro256pp *cur_chooser;
    if (is_load)
      cur_chooser = new xoshiro256pp(FNVHash64(global_id + 1));
    else
      cur_chooser = new xoshiro256pp(FNVHash64(global_id + 10000));

    Generator *cur_gen;
    uint64_t seed = global_id + 1013;
    if (!is_load)
      seed += 9991;
    seed = FNVHash64(seed);
    if (pattern_type == PatternType::Seq) {
      uint64_t start_key = 1 + global_id * item_per_coro;
      cur_gen = new seq_gen(start_key, item_per_coro);
    } else if (pattern_type == PatternType::Uniform) {
      cur_gen = new uniform(max_item, seed);
    } else if (pattern_type == PatternType::Zipfian) {
      cur_gen = new zipf99(item_per_coro, max_item);
    } else if (pattern_type == PatternType::Latest) {
      cur_gen = new SkewedLatestGenerator(item_per_coro, max_item);
    } else if (pattern_type == PatternType::ZipStripDist) {
      cur_gen = new ZipStripDistGen(item_per_coro, max_item, seed);
    } else if (pattern_type == PatternType::ZipStripRand) {
      cur_gen = new ZipStripRandGen(item_per_coro, max_item, seed);
    } else {
      assert(false);
    }
    gens_and_choosers.emplace_back(cur_gen, cur_chooser);
  };

  // start_coro_id at this compute
  uint64_t global_id =
      config.machine_id * config.thread_per_compute * config.coro_per_thread;

  for (uint64_t thread_id = 0; thread_id < config.thread_per_compute;
       thread_id++)
    for (uint64_t coro_id = 0; coro_id < config.coro_per_thread; coro_id++) {
      create_one(global_id);
      global_id++;
    }

  return gens_and_choosers;
}

inline void free_gens_choosers(std::vector<GenChooser> &gens_and_choosers) {
  for (auto &[gen, chooser] : gens_and_choosers) {
    delete gen;
    delete chooser;
  }
}

template <typename T>
concept ValidKeyType = std::same_as<T, uint64_t> || std::same_as<T, int64_t>;

// num_region只有rolex需要使用，其他的索引num_region都为1
template <ValidKeyType Key, ValidKeyType Value>
std::tuple<std::vector<Key>, std::vector<Value>>
gen_region_init_keys(uint64_t num_region, uint64_t region_idx) {
  Key MAX_TEST_KEY = MAX_KEY;
  uint64_t num_key = 40'0000 / num_region;
  Key key_per_region = MAX_TEST_KEY / num_region;
  Key region_min_key = key_per_region * region_idx;
  Key region_max_key = region_min_key + key_per_region;
  PRINTLN("num_region: {} region_idx: {}", num_region, region_idx);
  PRINTLN("region_min_key: {}", formatNumber(region_min_key));
  PRINTLN("region_max_key: {}", formatNumber(region_max_key));
  PRINTLN("num_key:{} ", formatNumber(num_key));
  PRINTLN("key_per_region: {}", formatNumber(key_per_region));
  assert(region_min_key < region_max_key);

  // region_min_key～region_max_key之间均匀分配的num个key
  std::vector<Key> keys;
  keys.reserve(num_key);
  xoshiro256pp key_chooser;
  auto gen = uniform(key_per_region, 3001);
  for (uint64_t i = 0; i < num_key; i++) {
    auto cur_rand = key_chooser.next();
    uint64_t rand_result = gen.next(cur_rand);
    if constexpr (std::is_same_v<Key, int64_t>) {
      if (rand_result >
          static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        std::cerr
            << "Error: Generated uint64_t value cannot be converted to int64_t."
            << std::endl;
        // 可以根据需要进行其他处理，这里简单终止程序
        std::abort();
      }
    }

    Key cur_key = static_cast<Key>(rand_result);
    keys.push_back(region_min_key + cur_key);
  }

  // sort && deduplicate
  std::sort(keys.begin(), keys.end());
  auto it = std::unique(keys.begin(), keys.end());
  keys.erase(it, keys.end());

  return std::make_tuple(keys, keys);
}

// 生成一个0到max-1之间的随机整数
[[nodiscard]] inline int rand_between(int max) {
  // 使用当前时间作为种子，确保每次运行结果不同
  std::srand(std::time(nullptr));
  // 生成0到max-1的随机数
  return std::rand() % max;
}