#include "trace/generator.h"

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <numeric>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace fs = std::filesystem;
using namespace ycsb_trace;

namespace {

struct Args {
  std::string command;
  std::unordered_map<std::string, std::string> values;
  std::unordered_set<std::string> flags;

  bool has(const std::string &key) const { return values.count(key) || flags.count(key); }

  std::string get(const std::string &key, std::string fallback = "") const {
    auto it = values.find(key);
    if (it == values.end())
      return fallback;
    return it->second;
  }

  uint64_t get_u64(const std::string &key, uint64_t fallback) const {
    auto it = values.find(key);
    if (it == values.end())
      return fallback;
    return static_cast<uint64_t>(std::stoull(it->second));
  }

  uint32_t get_u32(const std::string &key, uint32_t fallback) const {
    return static_cast<uint32_t>(get_u64(key, fallback));
  }

  double get_double(const std::string &key, double fallback) const {
    auto it = values.find(key);
    if (it == values.end())
      return fallback;
    return std::stod(it->second);
  }
};

Args parse_args(int argc, char **argv) {
  Args args;
  if (argc >= 2)
    args.command = argv[1];
  for (int i = 2; i < argc; ++i) {
    std::string token = argv[i];
    if (token.rfind("--", 0) != 0)
      continue;
    token = token.substr(2);
    auto eq = token.find('=');
    if (eq != std::string::npos) {
      args.values[token.substr(0, eq)] = token.substr(eq + 1);
    } else if (i + 1 < argc && std::string(argv[i + 1]).rfind("--", 0) != 0) {
      args.values[token] = argv[++i];
    } else {
      args.flags.insert(token);
    }
  }
  return args;
}

struct ToolOptions {
  fs::path output = "workloads/sample";
  fs::path input;
  fs::path key_dictionary;
  uint64_t key_dictionary_count = 0;
  Workload workload = Workload::A;
  Phase phase = Phase::Run;
  uint64_t record_count = 10000;
  uint64_t operation_count = 10000;
  uint64_t insert_start = 0;
  uint64_t insert_count = 10000;
  uint32_t num_cn = 2;
  uint32_t threads_per_cn = 2;
  uint32_t coro_per_thread = 2;
  KeyspacePolicy keyspace_policy = KeyspacePolicy::Global;
  RequestDistribution request_distribution = RequestDistribution::Zipfian;
  ScanLengthDistribution scan_length_distribution = ScanLengthDistribution::Uniform;
  WorkloadFractions fractions;
  double zipfian_theta = 0.99;
  uint32_t max_scan_len = 100;
  uint32_t default_scan_len = 100;
  uint32_t value_len = 8;
  uint32_t value_len_min = 8;
  uint32_t value_len_max = 8;
  LoadPattern load_pattern = LoadPattern::Sequential;
  enum class LoadStreamPolicy : uint32_t {
    RoundRobin = 1,
    Contiguous = 2,
  };
  LoadStreamPolicy load_stream_policy = LoadStreamPolicy::RoundRobin;
  double load_hotspot_data_fraction = 0.2;
  double load_hotspot_op_fraction = 0.8;
  uint32_t fast20_keyrange_num = 30;
  double fast20_keyrange_dist_a = 14.18;
  double fast20_keyrange_dist_b = -2.917;
  double fast20_keyrange_dist_c = 0.0164;
  double fast20_keyrange_dist_d = -0.08082;
  double fast20_key_dist_a = 0.002312;
  double fast20_key_dist_b = 0.3467;
  uint64_t unique_draw_limit = 0;
  uint64_t seed = 2333;
  bool phase_both = true;
  bool zipfian_scramble = true;
  bool official_ycsb = false;
  bool prebound_point = false;
};

uint32_t streams_per_cn(const ToolOptions &opt) { return opt.threads_per_cn * opt.coro_per_thread; }

uint32_t total_streams(const ToolOptions &opt) { return opt.num_cn * streams_per_cn(opt); }

uint32_t cn_id_of_stream(const ToolOptions &opt, uint32_t stream_id) {
  return stream_id / streams_per_cn(opt);
}

uint32_t local_stream_id_of_stream(const ToolOptions &opt, uint32_t stream_id) {
  return stream_id % streams_per_cn(opt);
}

uint32_t stream_for_op(const ToolOptions &opt, uint64_t op_index, uint64_t op_count) {
  (void)op_count;
  uint32_t total = total_streams(opt);
  return static_cast<uint32_t>(op_index % total);
}

uint32_t contiguous_stream_for_op(const ToolOptions &opt, uint64_t op_index, uint64_t op_count) {
  uint32_t total = total_streams(opt);
  uint64_t base = op_count / total;
  uint64_t rem = op_count % total;
  uint64_t large_total = (base + 1) * rem;
  if (op_index < large_total)
    return static_cast<uint32_t>(op_index / (base + 1));
  if (base == 0)
    return total - 1;
  uint64_t stream = rem + (op_index - large_total) / base;
  if (stream >= total)
    stream = total - 1;
  return static_cast<uint32_t>(stream);
}

uint32_t load_stream_for_op(const ToolOptions &opt, uint64_t op_index) {
  if (opt.load_stream_policy == ToolOptions::LoadStreamPolicy::Contiguous)
    return contiguous_stream_for_op(opt, op_index, opt.insert_count);

  if (opt.keyspace_policy == KeyspacePolicy::Global)
    return stream_for_op(opt, op_index, opt.insert_count);

  uint64_t base = opt.insert_count / opt.num_cn;
  uint64_t rem = opt.insert_count % opt.num_cn;
  uint32_t cn = 0;
  uint64_t local_index = 0;
  uint64_t large_total = (base + 1) * rem;
  if (op_index < large_total) {
    cn = static_cast<uint32_t>(op_index / (base + 1));
    local_index = op_index % (base + 1);
  } else {
    cn = static_cast<uint32_t>(rem + (op_index - large_total) / std::max<uint64_t>(base, 1));
    local_index = base == 0 ? 0 : (op_index - large_total) % base;
  }
  if (cn >= opt.num_cn)
    cn = opt.num_cn - 1;
  return cn * streams_per_cn(opt) + static_cast<uint32_t>(local_index % streams_per_cn(opt));
}

const char *to_string(ToolOptions::LoadStreamPolicy policy) {
  switch (policy) {
  case ToolOptions::LoadStreamPolicy::RoundRobin:
    return "round_robin";
  case ToolOptions::LoadStreamPolicy::Contiguous:
    return "contiguous";
  }
  return "round_robin";
}

ToolOptions::LoadStreamPolicy parse_load_stream_policy(std::string value) {
  std::transform(value.begin(), value.end(), value.begin(),
                 [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  if (value == "round_robin" || value == "round-robin" || value == "rr")
    return ToolOptions::LoadStreamPolicy::RoundRobin;
  if (value == "contiguous" || value == "range" || value == "range_by_stream")
    return ToolOptions::LoadStreamPolicy::Contiguous;
  throw std::runtime_error("unknown load_stream_policy: " + value);
}

struct KeyRange {
  uint64_t start = 0;
  uint64_t count = 0;
};

KeyRange range_for_partition(uint64_t start, uint64_t count, uint32_t part, uint32_t num_parts) {
  uint64_t base = count / num_parts;
  uint64_t rem = count % num_parts;
  uint64_t off = part * base + std::min<uint64_t>(part, rem);
  uint64_t len = base + (part < rem ? 1 : 0);
  return {start + off, len};
}

KeyRange key_range_for_stream(const ToolOptions &opt, uint32_t stream_id) {
  if (opt.keyspace_policy == KeyspacePolicy::Global)
    return {opt.insert_start, opt.record_count};
  if (opt.keyspace_policy == KeyspacePolicy::PartitionByCn) {
    return range_for_partition(opt.insert_start, opt.record_count, cn_id_of_stream(opt, stream_id),
                               opt.num_cn);
  }
  return {opt.insert_start, opt.record_count};
}

KeyRange insert_range_for_stream(const ToolOptions &opt, uint32_t stream_id) {
  if (opt.keyspace_policy == KeyspacePolicy::Global)
    return {opt.insert_start, opt.insert_count};
  if (opt.keyspace_policy == KeyspacePolicy::PartitionByCn) {
    return range_for_partition(opt.insert_start, opt.insert_count, cn_id_of_stream(opt, stream_id),
                               opt.num_cn);
  }
  return {opt.insert_start, opt.insert_count};
}

class XorShift64 {
public:
  explicit XorShift64(uint64_t seed = 1) : state_(seed ? seed : 1) {}

  uint64_t next_u64() {
    uint64_t x = state_;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    state_ = x;
    return x;
  }

  double next_double() { return (next_u64() >> 11) * 0x1.0p-53; }

  uint64_t next_bounded(uint64_t n) {
    if (n == 0)
      return 0;
    return next_u64() % n;
  }

private:
  uint64_t state_;
};

class ZipfianGenerator {
public:
  ZipfianGenerator(uint64_t items, double theta) { reset(items, theta); }

  void reset(uint64_t items, double theta) {
    items_ = std::max<uint64_t>(items, 1);
    eta_base_items_ = items_;
    theta_ = theta;
    alpha_ = 1.0 / (1.0 - theta_);
    zeta2theta_ = zeta(2);
    zetan_ = zeta(items_);
    eta_ =
        (1 - std::pow(2.0 / static_cast<double>(items_), 1 - theta_)) / (1 - zeta2theta_ / zetan_);
  }

  uint64_t next(double u) const {
    double uz = u * zetan_;
    if (uz < 1.0)
      return 0;
    if (uz < 1.0 + std::pow(0.5, theta_))
      return std::min<uint64_t>(1, items_ - 1);
    uint64_t ret =
        static_cast<uint64_t>(static_cast<double>(items_) * std::pow(eta_ * u - eta_ + 1, alpha_));
    if (ret >= items_)
      ret = items_ - 1;
    return ret;
  }

  // YCSB's SkewedLatestGenerator passes the current item count to its
  // ZipfianGenerator on every request.  Workload D grows that count as inserts
  // complete, so keeping the constructor-time item count forever silently
  // drops the oldest keys from the support of our reversed "latest" mapping.
  // Extend zeta incrementally, matching YCSB's nextLong(itemcount) behavior.
  uint64_t next(double u, uint64_t items) {
    items = std::max<uint64_t>(items, 1);
    if (items < items_) {
      reset(items, theta_);
    } else if (items > items_) {
      for (uint64_t i = items_; i < items; ++i) {
        zetan_ += 1.0 / std::pow(static_cast<double>(i + 1), theta_);
      }
      items_ = items;
      eta_ = (1 - std::pow(2.0 / static_cast<double>(eta_base_items_), 1 - theta_)) /
             (1 - zeta2theta_ / zetan_);
    }
    return next(u);
  }

  [[nodiscard]] uint64_t item_count() const noexcept { return items_; }

private:
  double zeta(uint64_t n) const {
    double sum = 0.0;
    for (uint64_t i = 1; i <= n; ++i)
      sum += 1.0 / std::pow(static_cast<double>(i), theta_);
    return sum;
  }

  uint64_t items_ = 1;
  uint64_t eta_base_items_ = 1;
  double theta_ = 0.99;
  double alpha_ = 100.0;
  double zeta2theta_ = 0.0;
  double zetan_ = 0.0;
  double eta_ = 0.0;
};

// Reproduces the key-selection portion of RocksDB db_bench mixgraph's
// Prefix_dist model. Ranges follow a two-term exponential hotness model; the
// selected key within a range follows the fitted power model. Production
// traces were not released, so these are the published ZippyDB parameters,
// not a replay of Facebook's private trace.
class Fast20PrefixDistGenerator {
public:
  void reset(uint64_t total_keys, uint32_t keyrange_num, double range_a, double range_b,
             double range_c, double range_d, double key_a, double key_b) {
    if (total_keys == 0 || keyrange_num == 0 || total_keys < keyrange_num)
      throw std::invalid_argument("FAST20 Prefix_dist requires total_keys >= keyrange_num > 0");
    keyrange_num_ = keyrange_num;
    keyrange_size_ = total_keys / keyrange_num_;
    key_a_ = key_a;
    key_b_ = key_b;
    ranges_.clear();
    ranges_.reserve(keyrange_num_);

    uint64_t amplify = 0;
    for (uint32_t prefix = keyrange_num_; prefix >= 1; --prefix) {
      double probability =
          range_a * std::exp(range_b * prefix) + range_c * std::exp(range_d * prefix);
      if (probability < 1e-16)
        probability = 0.0;
      if (amplify == 0 && probability > 0.0)
        amplify = static_cast<uint64_t>(std::floor(1.0 / probability)) + 1;
      const uint64_t weight =
          probability <= 0.0 ? 0 : static_cast<uint64_t>(std::floor(amplify * probability));
      ranges_.push_back({0, weight});
    }
    if (amplify == 0)
      throw std::invalid_argument("FAST20 Prefix_dist range parameters produce no reachable range");

    // Match db_bench: deterministic shuffle seeded by the sum of integer
    // range weights, then rebuild cumulative starts in shuffled order.
    uint64_t weight_sum = 0;
    for (const auto &range : ranges_)
      weight_sum += range.weight;
    std::mt19937_64 shuffle_rng(weight_sum);
    for (uint32_t idx = 0; idx < keyrange_num_; ++idx) {
      const uint32_t pos = static_cast<uint32_t>(shuffle_rng() % keyrange_num_);
      std::swap(ranges_[idx], ranges_[pos]);
    }
    keyrange_rand_max_ = 0;
    for (auto &range : ranges_) {
      range.start = keyrange_rand_max_;
      keyrange_rand_max_ += range.weight;
    }
    if (keyrange_rand_max_ == 0)
      throw std::invalid_argument("FAST20 Prefix_dist has zero total weight");
  }

  uint64_t choose(uint64_t random_value) const {
    const uint64_t range_random = random_value % keyrange_rand_max_;
    size_t begin = 0;
    size_t end = ranges_.size();
    while (begin + 1 < end) {
      const size_t mid = begin + (end - begin) / 2;
      if (range_random < ranges_[mid].start)
        end = mid;
      else
        begin = mid;
    }

    uint64_t key_offset = random_value % keyrange_size_;
    if (key_a_ != 0.0 && key_b_ != 0.0) {
      const double u =
          static_cast<double>(random_value % keyrange_size_) / static_cast<double>(keyrange_size_);
      const uint64_t key_seed =
          static_cast<uint64_t>(std::ceil(std::pow(u / key_a_, 1.0 / key_b_)));
      std::mt19937_64 key_rng(key_seed);
      key_offset = key_rng() % keyrange_size_;
    }
    return static_cast<uint64_t>(begin) * keyrange_size_ + key_offset;
  }

private:
  struct Range {
    uint64_t start;
    uint64_t weight;
  };

  uint64_t keyrange_size_ = 1;
  uint64_t keyrange_rand_max_ = 1;
  uint32_t keyrange_num_ = 1;
  double key_a_ = 0.0;
  double key_b_ = 0.0;
  std::vector<Range> ranges_;
};

struct LoadState {
  KeyRange range;
  uint64_t sequence_index = 0;
  uint64_t permutation_seed = 0;
  XorShift64 rng;
  XorShift64 value_rng;
  ZipfianGenerator zipf;
  Fast20PrefixDistGenerator fast20_prefix_dist;

  LoadState(uint64_t seed, double zipfian_theta)
      : rng(seed), value_rng(seed ^ 0xa0761d6478bd642full), zipf(1, zipfian_theta) {}
};

uint32_t bounded_permutation_bits(uint64_t count) {
  if (count <= 1)
    return 1;
  uint32_t bits = 0;
  uint64_t top = count - 1;
  while (top != 0) {
    ++bits;
    top >>= 1;
  }
  return bits;
}

uint64_t permute_power_of_two(uint64_t value, uint32_t bits, uint64_t seed) {
  const uint64_t mask =
      bits == 64 ? std::numeric_limits<uint64_t>::max() : ((uint64_t{1} << bits) - 1);
  const uint32_t shift1 = std::max<uint32_t>(1, bits / 2);
  const uint32_t shift2 = std::max<uint32_t>(1, bits / 3);

  // Every step is invertible over Z/(2^bits): addition, xor-right-shift and
  // multiplication by an odd number.  Their composition is therefore a true
  // permutation rather than the constant-stride walk used by the old affine
  // implementation.
  uint64_t x = (value + (ycsb_hash(seed) & mask)) & mask;
  x ^= x >> shift1;
  x = (x * ((ycsb_hash(seed ^ 0x9e3779b97f4a7c15ull) | 1ull) & mask)) & mask;
  x ^= x >> shift2;
  x = (x * ((ycsb_hash(seed ^ 0xd1b54a32d192ed03ull) | 1ull) & mask)) & mask;
  x ^= x >> shift1;
  return x & mask;
}

uint64_t permute_bounded(uint64_t value, uint64_t count, uint64_t seed) {
  if (count <= 1)
    return 0;
  const uint32_t bits = bounded_permutation_bits(count);
  uint64_t candidate = value;
  do {
    candidate = permute_power_of_two(candidate, bits, seed);
  } while (candidate >= count);
  return candidate;
}

std::vector<LoadState> make_load_states(const ToolOptions &opt) {
  std::vector<LoadState> states;
  states.reserve(total_streams(opt));
  for (uint32_t stream = 0; stream < total_streams(opt); ++stream) {
    uint64_t state_seed =
        opt.seed ^ 0x517cc1b727220a95ull ^ static_cast<uint64_t>(stream) * 0x9e3779b97f4a7c15ull;
    states.emplace_back(state_seed, opt.zipfian_theta);
    // Global uses state 0; partition_by_cn uses the first local stream of
    // each CN. Other entries only preserve the existing state-index layout
    // and are never referenced, so do not recompute zeta(range.count) for
    // them. This is especially important for 100M-key, 512-stream traces.
    const bool state_is_used = opt.keyspace_policy == KeyspacePolicy::Global
                                   ? stream == 0
                                   : local_stream_id_of_stream(opt, stream) == 0;
    if (!state_is_used)
      continue;
    states.back().range = insert_range_for_stream(opt, stream);
    uint64_t count = std::max<uint64_t>(states.back().range.count, 1);
    states.back().permutation_seed = states.back().rng.next_u64();
    states.back().zipf.reset(count, opt.zipfian_theta);
    if (opt.load_pattern == LoadPattern::Fast20PrefixDistOverwrite ||
        opt.load_pattern == LoadPattern::Fast20PrefixDistUnique) {
      // Unlike ordinary load generators, Prefix_dist has a fixed preloaded
      // universe (FLAGS_num in db_bench). insert_count is the number of draws,
      // not the key-domain size.
      states.back().fast20_prefix_dist.reset(opt.record_count, opt.fast20_keyrange_num,
                                             opt.fast20_keyrange_dist_a, opt.fast20_keyrange_dist_b,
                                             opt.fast20_keyrange_dist_c, opt.fast20_keyrange_dist_d,
                                             opt.fast20_key_dist_a, opt.fast20_key_dist_b);
    }
  }
  return states;
}

struct PartitionState {
  KeyRange base_range;
  uint64_t base_visible_count = 0;
  uint64_t inserted_count = 0;
  uint64_t next_insert_key = 0;
  uint64_t insert_key_lane = 0;
  uint64_t insert_key_stride = 1;
  uint64_t zipfian_item_count = 1;
  ZipfianGenerator zipf;

  PartitionState() : zipf(1, 0.99) {}
};

std::vector<PartitionState> make_partition_states(const ToolOptions &opt) {
  std::vector<PartitionState> states(total_streams(opt));
  const bool stream_local_latest_ack =
      opt.workload == Workload::D && opt.keyspace_policy == KeyspacePolicy::Global;
  // Match YCSB CoreWorkload's stable Scrambled-Zipfian universe when a run
  // also inserts keys: reserve twice the expected inserts, then reject sampled
  // keys that have not been inserted yet.  This keeps hot-key identities from
  // shifting as the visible key count grows.
  const uint64_t expected_new_keys = static_cast<uint64_t>(
      std::ceil(static_cast<double>(opt.operation_count) * opt.fractions.insert * 2.0));
  for (uint32_t stream = 0; stream < total_streams(opt); ++stream) {
    const bool state_is_used = stream_local_latest_ack ? true
                               : opt.keyspace_policy == KeyspacePolicy::Global
                                   ? stream == 0
                                   : local_stream_id_of_stream(opt, stream) == 0;
    if (!state_is_used)
      continue;
    auto base = key_range_for_stream(opt, stream);
    states[stream].base_range = base;
    states[stream].base_visible_count = base.count;
    states[stream].inserted_count = base.count;
    states[stream].insert_key_lane = stream_local_latest_ack ? stream : 0;
    states[stream].insert_key_stride = stream_local_latest_ack ? total_streams(opt) : 1;
    states[stream].next_insert_key = base.start + base.count + states[stream].insert_key_lane;
    states[stream].zipfian_item_count = std::max<uint64_t>(
        base.count +
            (opt.request_distribution == RequestDistribution::Zipfian ? expected_new_keys : 0),
        1);
    if (opt.official_ycsb) {
      states[stream].zipfian_item_count = dmindex::replay::official_ycsb::predicted_items(
          base.count, opt.operation_count, opt.fractions.insert);
      continue;
    }
    if (stream_local_latest_ack && stream > 0) {
      // Every stream starts from the same base Latest distribution, but then
      // grows independently as its own INSERT records become replay-visible.
      // Copying avoids recomputing zeta(recordcount) once per stream.
      states[stream].zipf = states[0].zipf;
    } else {
      states[stream].zipf.reset(states[stream].zipfian_item_count, opt.zipfian_theta);
    }
  }
  return states;
}

uint32_t partition_state_index(const ToolOptions &opt, uint32_t stream_id) {
  if (opt.keyspace_policy == KeyspacePolicy::PartitionByCn) {
    uint32_t cn = cn_id_of_stream(opt, stream_id);
    return cn * streams_per_cn(opt);
  }
  if (opt.keyspace_policy == KeyspacePolicy::Global && opt.workload == Workload::D)
    return stream_id;
  if (opt.keyspace_policy == KeyspacePolicy::Global)
    return 0;
  uint32_t cn = cn_id_of_stream(opt, stream_id);
  return cn * streams_per_cn(opt);
}

uint64_t bounded_zipfian_offset(const ToolOptions &opt, uint64_t rank, uint64_t count) {
  if (count <= 1)
    return 0;
  if (rank >= count)
    rank = count - 1;
  if (!opt.zipfian_scramble)
    return rank;
  return ycsb_hash(rank) % count;
}

bool phase_uses_scrambled_zipfian(const ToolOptions &opt, Phase phase) {
  if (!opt.zipfian_scramble)
    return false;
  if (phase == Phase::Load)
    return opt.load_pattern == LoadPattern::ZipfianOverwrite;
  return opt.request_distribution == RequestDistribution::Zipfian;
}

uint64_t choose_existing_key(const ToolOptions &opt, PartitionState &state, XorShift64 &rng) {
  uint64_t available = std::max<uint64_t>(state.inserted_count, 1);
  uint64_t offset = 0;
  switch (opt.request_distribution) {
  case RequestDistribution::Uniform:
    offset = rng.next_bounded(available);
    break;
  case RequestDistribution::Latest: {
    // Latest is modelled as a Zipfian distance from the newest inserted key.
    uint64_t distance = state.zipf.next(rng.next_double(), available);
    if (distance >= available)
      distance = available - 1;
    offset = available - 1 - distance;
    break;
  }
  case RequestDistribution::Hotspot: {
    uint64_t hot_count = static_cast<uint64_t>(
        std::ceil(static_cast<double>(available) * opt.load_hotspot_data_fraction));
    hot_count = std::clamp<uint64_t>(hot_count, 1, available);
    const bool choose_hot = rng.next_double() < opt.load_hotspot_op_fraction;
    if (choose_hot || hot_count == available) {
      offset = rng.next_bounded(hot_count);
    } else {
      offset = hot_count + rng.next_bounded(available - hot_count);
    }
    break;
  }
  case RequestDistribution::Zipfian:
    // The generator uses a fixed predicted universe.  Like official YCSB,
    // retry candidates that are not yet visible rather than changing the
    // modulo and moving the workload's hot keys after every insert.
    do {
      offset = opt.official_ycsb ? dmindex::replay::official_ycsb::scrambled_candidate(
                                       rng.next_double(), state.zipfian_item_count)
                                 : bounded_zipfian_offset(opt, state.zipf.next(rng.next_double()),
                                                          state.zipfian_item_count);
    } while (offset >= available);
    break;
  }
  if (state.insert_key_stride > 1 && offset >= state.base_visible_count) {
    const uint64_t local_insert = offset - state.base_visible_count;
    return state.base_range.start + state.base_visible_count + state.insert_key_lane +
           local_insert * state.insert_key_stride;
  }
  return state.base_range.start + offset;
}

uint64_t choose_load_key(const ToolOptions &opt, LoadState &state) {
  uint64_t count = std::max<uint64_t>(state.range.count, 1);
  uint64_t offset = 0;
  switch (opt.load_pattern) {
  case LoadPattern::Sequential:
    offset = state.sequence_index % count;
    ++state.sequence_index;
    break;
  case LoadPattern::Reverse:
    offset = count - 1 - (state.sequence_index % count);
    ++state.sequence_index;
    break;
  case LoadPattern::Permuted: {
    uint64_t pos = state.sequence_index % count;
    offset = permute_bounded(pos, count, state.permutation_seed);
    ++state.sequence_index;
    break;
  }
  case LoadPattern::UniformUniqueSample: {
    offset = permute_bounded(state.sequence_index, opt.record_count, state.permutation_seed);
    ++state.sequence_index;
    break;
  }
  case LoadPattern::UniformOverwrite:
    offset = state.rng.next_bounded(count);
    break;
  case LoadPattern::ZipfianOverwrite:
    offset = bounded_zipfian_offset(opt, state.zipf.next(state.rng.next_double()), count);
    break;
  case LoadPattern::HotspotOverwrite: {
    uint64_t hot_count = static_cast<uint64_t>(
        std::ceil(static_cast<double>(count) * opt.load_hotspot_data_fraction));
    hot_count = std::clamp<uint64_t>(hot_count, 1, count);
    bool choose_hot = state.rng.next_double() < opt.load_hotspot_op_fraction;
    if (choose_hot || hot_count == count) {
      offset = state.rng.next_bounded(hot_count);
    } else {
      offset = hot_count + state.rng.next_bounded(count - hot_count);
    }
    break;
  }
  case LoadPattern::Fast20PrefixDistOverwrite:
  case LoadPattern::Fast20PrefixDistUnique:
    // db_bench first maps its RNG output into [0, FLAGS_num), then passes
    // that value to DistGetKeyID(). Preserve that domain reduction here.
    offset = state.fast20_prefix_dist.choose(state.rng.next_bounded(opt.record_count));
    break;
  }
  return state.range.start + offset;
}

OpType choose_op(const WorkloadFractions &f, XorShift64 &rng) {
  double x = rng.next_double();
  double cur = f.insert;
  if (x < cur)
    return OpType::Insert;
  cur += f.read;
  if (x < cur)
    return OpType::Read;
  cur += f.update;
  if (x < cur)
    return OpType::Update;
  cur += f.remove;
  if (x < cur)
    return OpType::Delete;
  cur += f.merge;
  if (x < cur)
    return OpType::Merge;
  return OpType::Scan;
}

uint16_t choose_scan_len(const ToolOptions &opt, XorShift64 &rng) {
  if (opt.scan_length_distribution == ScanLengthDistribution::Constant)
    return static_cast<uint16_t>(opt.default_scan_len);
  uint32_t max_len = std::max<uint32_t>(opt.max_scan_len, 1);
  return static_cast<uint16_t>(1 + rng.next_bounded(max_len));
}

uint16_t choose_value_len(const ToolOptions &opt, XorShift64 &rng) {
  if (opt.value_len_min == opt.value_len_max)
    return static_cast<uint16_t>(opt.value_len_min);
  const uint32_t span = opt.value_len_max - opt.value_len_min + 1;
  return static_cast<uint16_t>(opt.value_len_min + rng.next_bounded(span));
}

struct StreamWriter {
  fs::path path;
  TraceFileHeader header;
  std::ofstream out;
  uint64_t count = 0;
};

TraceFileHeader make_header(const ToolOptions &opt, Phase phase, uint32_t stream_id,
                            uint64_t phase_op_count) {
  TraceFileHeader header;
  header.record_count = opt.record_count;
  header.operation_count = phase_op_count;
  header.local_op_count = 0;
  header.insert_start = opt.insert_start;
  header.insert_count = opt.insert_count;
  header.num_cn = opt.num_cn;
  header.threads_per_cn = opt.threads_per_cn;
  header.coro_per_thread = opt.coro_per_thread;
  header.total_streams = total_streams(opt);
  header.cn_id = cn_id_of_stream(opt, stream_id);
  header.local_stream_id = local_stream_id_of_stream(opt, stream_id);
  header.global_stream_id = stream_id;
  header.phase = static_cast<uint32_t>(phase);
  header.keyspace_policy = static_cast<uint32_t>(opt.keyspace_policy);
  header.request_distribution = static_cast<uint32_t>(opt.request_distribution);
  header.workload = static_cast<uint32_t>(opt.workload);
  header.default_value_len = opt.value_len;
  header.default_scan_len = opt.default_scan_len;
  header.max_scan_len = opt.max_scan_len;
  header.scan_length_distribution = static_cast<uint32_t>(opt.scan_length_distribution);
  header.load_pattern = static_cast<uint32_t>(opt.load_pattern);
  header.zipfian_theta = opt.zipfian_theta;
  header.load_hotspot_data_fraction = opt.load_hotspot_data_fraction;
  header.load_hotspot_op_fraction = opt.load_hotspot_op_fraction;
  header.insert_frac = opt.fractions.insert;
  header.read_frac = opt.fractions.read;
  header.update_frac = opt.fractions.update;
  header.delete_frac = opt.fractions.remove;
  header.merge_frac = opt.fractions.merge;
  header.scan_frac = opt.fractions.scan;
  header.seed = opt.seed;
  if (opt.official_ycsb)
    header.flags |= kTraceFlagOfficialYcsb;
  if (phase_uses_scrambled_zipfian(opt, phase))
    header.flags |= kTraceFlagZipfianScrambled;
  return header;
}

std::vector<StreamWriter> open_streams(const ToolOptions &opt, Phase phase,
                                       uint64_t phase_op_count) {
  std::vector<StreamWriter> streams(total_streams(opt));
  for (uint32_t stream_id = 0; stream_id < total_streams(opt); ++stream_id) {
    uint32_t cn = cn_id_of_stream(opt, stream_id);
    uint32_t local = local_stream_id_of_stream(opt, stream_id);
    fs::path dir = opt.output / ("cn_" + std::to_string(cn));
    fs::create_directories(dir);
    auto &writer = streams[stream_id];
    writer.path = dir / ("stream_" + std::to_string(local) + ".bin");
    writer.header = make_header(opt, phase, stream_id, phase_op_count);
    writer.out.open(writer.path, std::ios::binary | std::ios::trunc);
    if (!writer.out.is_open())
      throw std::runtime_error("failed to open output trace: " + writer.path.string());
    writer.out.write(reinterpret_cast<const char *>(&writer.header), sizeof(writer.header));
  }
  return streams;
}

void close_streams(std::vector<StreamWriter> &streams) {
  for (auto &writer : streams) {
    writer.header.local_op_count = writer.count;
    writer.out.seekp(0);
    writer.out.write(reinterpret_cast<const char *>(&writer.header), sizeof(writer.header));
    writer.out.close();
    if (!writer.out) throw std::runtime_error("failed to write " + writer.path.string());
  }
}

void write_record(StreamWriter &writer, const TraceRecord &record) {
  writer.out.write(reinterpret_cast<const char *>(&record), sizeof(record));
  ++writer.count;
}

uint64_t effective_unique_draw_limit(const ToolOptions &opt) {
  if (opt.unique_draw_limit != 0)
    return opt.unique_draw_limit;
  return opt.insert_count > std::numeric_limits<uint64_t>::max() / 100
             ? std::numeric_limits<uint64_t>::max()
             : opt.insert_count * 100;
}

void write_manifest(const ToolOptions &opt) {
  fs::create_directories(opt.output);
  std::ofstream out(opt.output / "manifest.txt", std::ios::trunc);
  if (opt.official_ycsb)
    out << "official_ycsb_reference=0.17.0\nkey_mode=official_ycsb_string\nkeynum_semantics="
           "logical_id\ninsertorder=hashed\nzeropadding=1\nfieldcount=1\nfieldlength="
        << opt.value_len << "\nreplay_visibility=actual_acknowledged_prefix_required\n";
  out << "recordcount=" << opt.record_count << "\n";
  out << "operationcount=" << opt.operation_count << "\n";
  out << "insertstart=" << opt.insert_start << "\n";
  out << "insertcount=" << opt.insert_count << "\n";
  out << "num_cn=" << opt.num_cn << "\n";
  out << "threads_per_cn=" << opt.threads_per_cn << "\n";
  out << "coro_per_thread=" << opt.coro_per_thread << "\n";
  out << "total_streams=" << total_streams(opt) << "\n";
  out << "workload=" << to_string(opt.workload) << "\n";
  out << "keyspace_policy=" << to_string(opt.keyspace_policy) << "\n";
  out << "load_pattern=" << to_string(opt.load_pattern) << "\n";
  if (opt.workload == Workload::Load) {
    const bool samples_with_replacement =
        opt.load_pattern == LoadPattern::UniformOverwrite ||
        opt.load_pattern == LoadPattern::ZipfianOverwrite ||
        opt.load_pattern == LoadPattern::HotspotOverwrite ||
        opt.load_pattern == LoadPattern::Fast20PrefixDistOverwrite;
    out << "load_key_sampling="
        << (samples_with_replacement ? "with_replacement" : "without_replacement") << "\n";
    if (opt.load_pattern == LoadPattern::UniformOverwrite) {
      const double domain = static_cast<double>(opt.record_count);
      const double draws = static_cast<double>(opt.insert_count);
      const uint64_t expected_unique =
          opt.record_count == 0 ? 0
                                : static_cast<uint64_t>(std::llround(
                                      domain * (1.0 - std::pow(1.0 - 1.0 / domain, draws))));
      out << "uniform_expected_unique_keys=" << expected_unique << "\n";
    }
    if (opt.load_pattern == LoadPattern::Fast20PrefixDistOverwrite) {
      out << "workload_model=fast20_mixgraph_prefix_dist_put_only\n";
      out << "workload_model_note=key_selection_matches_published_prefix_dist;_"
             "operation_mix_is_put_only\n";
      out << "fast20_original_get_put_seek=0.83,0.14,0.03\n";
      out << "fast20_keyrange_num=" << opt.fast20_keyrange_num << "\n";
      out << "fast20_keyrange_dist_a=" << opt.fast20_keyrange_dist_a << "\n";
      out << "fast20_keyrange_dist_b=" << opt.fast20_keyrange_dist_b << "\n";
      out << "fast20_keyrange_dist_c=" << opt.fast20_keyrange_dist_c << "\n";
      out << "fast20_keyrange_dist_d=" << opt.fast20_keyrange_dist_d << "\n";
      out << "fast20_key_dist_a=" << opt.fast20_key_dist_a << "\n";
      out << "fast20_key_dist_b=" << opt.fast20_key_dist_b << "\n";
    }
    if (opt.load_pattern == LoadPattern::Fast20PrefixDistUnique) {
      out << "workload_model=fast20_mixgraph_prefix_dist_first_unique_put_only\n";
      out << "workload_model_note=first_unique_keys_from_prefix_dist_sampling;"
             "_fixed_cardinality_no_overwrites\n";
      out << "fast20_keyrange_num=" << opt.fast20_keyrange_num << "\n";
      out << "fast20_keyrange_dist_a=" << opt.fast20_keyrange_dist_a << "\n";
      out << "fast20_keyrange_dist_b=" << opt.fast20_keyrange_dist_b << "\n";
      out << "fast20_keyrange_dist_c=" << opt.fast20_keyrange_dist_c << "\n";
      out << "fast20_keyrange_dist_d=" << opt.fast20_keyrange_dist_d << "\n";
      out << "fast20_key_dist_a=" << opt.fast20_key_dist_a << "\n";
      out << "fast20_key_dist_b=" << opt.fast20_key_dist_b << "\n";
      out << "unique_draw_limit_configured=" << opt.unique_draw_limit << "\n";
      out << "unique_draw_limit_effective=" << effective_unique_draw_limit(opt) << "\n";
    }
    if (opt.load_pattern == LoadPattern::UniformUniqueSample) {
      out << "workload_model=uniform_unique_sample_without_replacement\n";
      out << "workload_model_note=first_insertcount_positions_of_a_"
             "recordcount_permutation\n";
    }
  }
  out << "load_stream_policy=" << to_string(opt.load_stream_policy) << "\n";
  out << "load_hotspot_data_fraction=" << opt.load_hotspot_data_fraction << "\n";
  out << "load_hotspot_op_fraction=" << opt.load_hotspot_op_fraction << "\n";
  out << "requestdistribution=" << to_string(opt.request_distribution) << "\n";
  out << "zipfian_scramble_option=" << (opt.zipfian_scramble ? 1 : 0) << "\n";
  out << "zipfian_scrambled="
      << (phase_uses_scrambled_zipfian(opt,
                                       opt.workload == Workload::Load ? Phase::Load : Phase::Run)
              ? 1
              : 0)
      << "\n";
  out << "value_len=" << opt.value_len << "\n";
  out << "value_len_min=" << opt.value_len_min << "\n";
  out << "value_len_max=" << opt.value_len_max << "\n";
  out << "seed=" << opt.seed << "\n";
  if (!opt.key_dictionary.empty()) {
    out << "key_mode=key_dictionary\n";
    out << "key_dictionary=" << fs::absolute(opt.key_dictionary).string() << "\n";
    out << "key_dictionary_count=" << opt.key_dictionary_count << "\n";
  }
  out << "insert_frac=" << opt.fractions.insert << "\n";
  out << "read_frac=" << opt.fractions.read << "\n";
  out << "update_frac=" << opt.fractions.update << "\n";
  out << "delete_frac=" << opt.fractions.remove << "\n";
  out << "merge_frac=" << opt.fractions.merge << "\n";
  out << "scan_frac=" << opt.fractions.scan << "\n";
  if (opt.workload == Workload::D && opt.keyspace_policy == KeyspacePolicy::Global) {
    out << "latest_insert_visibility=stream_local_ack\n";
  }
}

void generate_load(const ToolOptions &opt) {
  auto streams = open_streams(opt, Phase::Load, opt.insert_count);
  auto states = make_load_states(opt);

  if (opt.load_pattern == LoadPattern::Fast20PrefixDistUnique) {
    std::unordered_set<uint64_t> seen;
    seen.reserve(static_cast<size_t>(opt.insert_count * 1.2));
    const uint64_t draw_limit = effective_unique_draw_limit(opt);
    uint64_t draws = 0;
    uint64_t accepted = 0;
    while (accepted < opt.insert_count && draws < draw_limit) {
      ++draws;
      const uint64_t key = choose_load_key(opt, states[0]);
      if (!seen.insert(key).second)
        continue;

      const uint32_t stream_id = load_stream_for_op(opt, accepted);
      TraceRecord record;
      record.keynum = key;
      record.op_type = static_cast<uint8_t>(OpType::Insert);
      record.value_len = choose_value_len(opt, states[0].value_rng);
      write_record(streams[stream_id], record);
      ++accepted;
    }
    if (accepted != opt.insert_count) {
      throw std::runtime_error("FAST20 Prefix_dist unique sampling exhausted --unique_draw_limit "
                               "after " +
                               std::to_string(draws) + " draws; accepted " +
                               std::to_string(accepted) + " unique keys");
    }
    close_streams(streams);
    std::ofstream manifest(opt.output / "manifest.txt", std::ios::app);
    manifest << "unique_candidate_draws=" << draws << "\n";
    manifest << "unique_accepted_keys=" << accepted << "\n";
    std::cout << "FAST20 Prefix_dist unique sampling: accepted=" << accepted
              << " candidate_draws=" << draws << "\n";
    return;
  }

  for (uint64_t i = 0; i < opt.insert_count; ++i) {
    uint32_t stream_id = load_stream_for_op(opt, i);
    uint32_t state_id = partition_state_index(opt, stream_id);

    TraceRecord record;
    record.keynum = choose_load_key(opt, states[state_id]);
    if (!opt.key_dictionary.empty() && record.keynum >= opt.key_dictionary_count) {
      throw std::runtime_error("generated load key ID exceeds key dictionary");
    }
    record.op_type = static_cast<uint8_t>(OpType::Insert);
    record.value_len = choose_value_len(opt, states[state_id].value_rng);
    write_record(streams[stream_id], record);
  }
  close_streams(streams);
}

// The point replayer verifies a dense range of keys after the timed run.
// Workload D issues interleaved IDs per stream. Compact the gaps left by
// unequal insert counts, preserving read-after-insert dependencies.
void bind_point_streams(const ToolOptions &opt, const std::vector<StreamWriter> &streams,
                        std::vector<uint64_t> &inserts) {
  std::sort(inserts.begin(), inserts.end());
  if (std::adjacent_find(inserts.begin(), inserts.end()) != inserts.end())
    throw std::runtime_error("duplicate insert ID in point trace");
  for (const auto &stream : streams) {
    auto h = stream.header;
    h.flags |= kTraceFlagOfficialYcsb | kTraceFlagOfficialEFixedKeys;
    h.insert_start = opt.record_count;
    h.insert_count = inserts.size();
    std::fstream file(stream.path, std::ios::binary | std::ios::in | std::ios::out);
    file.exceptions(std::ios::failbit | std::ios::badbit);
    std::vector<TraceRecord> rows;
    if (opt.workload == Workload::D) {
      rows.resize(h.local_op_count);
      file.seekg(sizeof(h));
      file.read(reinterpret_cast<char *>(rows.data()), rows.size() * sizeof(TraceRecord));
      uint64_t committed = 0;
      for (auto &row : rows) {
        const bool is_insert = row.op_type == static_cast<uint8_t>(OpType::Insert);
        if (row.keynum < h.record_count) {
          if (is_insert) throw std::runtime_error("D insert overlaps initial keys");
          continue;
        }
        const uint64_t id = row.keynum - h.record_count;
        const auto ordinal = id / h.total_streams;
        if (id % h.total_streams != h.global_stream_id ||
            (is_insert ? ordinal != committed : ordinal >= committed))
          throw std::runtime_error("invalid stream-local insert order");
        committed += is_insert;
        const auto it = std::lower_bound(inserts.begin(), inserts.end(), row.keynum);
        if (it == inserts.end() || *it != row.keynum)
          throw std::runtime_error("unbound D read");
        row.keynum = h.record_count + static_cast<uint64_t>(it - inserts.begin());
      }
    }
    file.seekp(0);
    file.write(reinterpret_cast<const char *>(&h), sizeof(h));
    if (!rows.empty())
      file.write(reinterpret_cast<const char *>(rows.data()), rows.size() * sizeof(TraceRecord));
    file.close();
  }
}

void generate_run(const ToolOptions &opt) {
  auto streams = open_streams(opt, Phase::Run, opt.operation_count);
  std::vector<uint64_t> point_inserts;
  auto states = make_partition_states(opt);
  XorShift64 rng(opt.seed ^ 0x9e3779b97f4a7c15ull ^
                 static_cast<uint64_t>(opt.workload) * 0x100000001b3ull);
  XorShift64 value_rng(opt.seed ^ 0xa0761d6478bd642full ^
                       static_cast<uint64_t>(opt.workload) * 0xe7037ed1a0b428dbull);

  for (uint64_t i = 0; i < opt.operation_count; ++i) {
    uint32_t stream_id = stream_for_op(opt, i, opt.operation_count);
    uint32_t state_id = partition_state_index(opt, stream_id);
    auto &state = states[state_id];
    OpType op = choose_op(opt.fractions, rng);

    TraceRecord record;
    record.op_type = static_cast<uint8_t>(op);
    record.value_len = choose_value_len(opt, value_rng);

    if (op == OpType::Insert) {
      record.keynum = state.next_insert_key;
      state.next_insert_key += state.insert_key_stride;
      ++state.inserted_count;
    } else {
      record.keynum = choose_existing_key(opt, state, rng);
    }
    if (!opt.key_dictionary.empty() && record.keynum >= opt.key_dictionary_count) {
      throw std::runtime_error("generated run key ID exceeds key dictionary");
    }
    if (op == OpType::Scan)
      record.scan_len = choose_scan_len(opt, rng);
    if (opt.prebound_point) {
      if (op == OpType::Insert && opt.workload == Workload::D)
        point_inserts.push_back(record.keynum);
      else if ((op != OpType::Read && op != OpType::Update) ||
               (opt.workload != Workload::D && record.keynum >= opt.record_count))
        throw std::runtime_error("invalid point workload operation or key");
    }
    write_record(streams[stream_id], record);
  }
  close_streams(streams);
  if (opt.prebound_point)
    bind_point_streams(opt, streams, point_inserts);
}

void generate(const ToolOptions &opt) {
  if (opt.workload != Workload::Load && opt.keyspace_policy == KeyspacePolicy::PartitionByCn &&
      opt.fractions.insert > 0.0) {
    throw std::runtime_error("partition_by_cn run workloads with INSERT are not supported: "
                             "extending each contiguous CN range would overlap the next CN range; "
                             "use global for workload D/E or generate a jointly reserved keyspace");
  }
  if (fs::exists(opt.output))
    throw std::runtime_error("choose a new trace output directory");
  fs::create_directories(opt.output);
  if (!opt.key_dictionary.empty()) {
    fs::create_symlink(fs::absolute(opt.key_dictionary), opt.output / "keys.dict");
  }
  write_manifest(opt);
  if (opt.workload == Workload::Load)
    generate_load(opt);
  else
    generate_run(opt);
}

void write_stats_file(const fs::path &root, Phase phase, const PhaseStats &stats) {
  fs::path path = root / (phase == Phase::Load ? "stats_load.txt" : "stats_run.txt");
  std::ofstream out(path, std::ios::trunc);
  out << stats_to_string(stats, 10);
}

void print_stats(const fs::path &root, Phase phase) {
  auto stats = collect_stats(root, phase);
  std::cout << "== " << root << " " << (phase == Phase::Load ? "load" : "run") << " ==\n";
  std::cout << stats_to_string(stats, 10);
  write_stats_file(root, phase, stats);
}

ToolOptions options_from_args(const Args &args) {
  ToolOptions opt;
  opt.official_ycsb = args.has("official_ycsb");
  opt.prebound_point = args.has("prebound_point");
  opt.output = args.get("output", opt.output.string());
  opt.input = args.get("input", "");
  opt.key_dictionary = args.get("key_dictionary", "");
  opt.workload = parse_workload(args.get("workload", to_string(opt.workload)));
  opt.record_count = args.get_u64("recordcount", opt.record_count);
  opt.operation_count = args.get_u64("operationcount", opt.operation_count);
  opt.insert_start = args.get_u64("insertstart", opt.insert_start);
  opt.insert_count = args.get_u64("insertcount", opt.record_count);
  opt.num_cn = args.get_u32("num_cn", opt.num_cn);
  opt.threads_per_cn = args.get_u32("threads_per_cn", opt.threads_per_cn);
  opt.coro_per_thread = args.get_u32("coro_per_thread", opt.coro_per_thread);
  opt.keyspace_policy = parse_keyspace_policy(args.get("keyspace_policy", "global"));
  opt.request_distribution = parse_request_distribution(
      args.get("requestdistribution", to_string(default_distribution_for_workload(opt.workload))));
  opt.scan_length_distribution =
      parse_scan_length_distribution(args.get("scan_length_distribution", "uniform"));
  opt.zipfian_theta = args.get_double("zipfian_theta", opt.zipfian_theta);
  opt.zipfian_scramble = args.get_u32("zipfian_scramble", opt.zipfian_scramble ? 1 : 0) != 0;
  if (args.has("head_hot_zipfian") || args.has("no_zipfian_scramble"))
    opt.zipfian_scramble = false;
  opt.max_scan_len = args.get_u32("max_scan_len", opt.max_scan_len);
  opt.default_scan_len = args.get_u32("default_scan_len", opt.default_scan_len);
  opt.value_len = args.get_u32("value_len", opt.value_len);
  opt.value_len_min = args.get_u32("value_len_min", opt.value_len);
  opt.value_len_max = args.get_u32("value_len_max", opt.value_len);
  opt.load_pattern = parse_load_pattern(args.get("load_pattern", to_string(opt.load_pattern)));
  opt.load_stream_policy =
      parse_load_stream_policy(args.get("load_stream_policy", to_string(opt.load_stream_policy)));
  opt.load_hotspot_data_fraction =
      args.get_double("load_hotspot_data_fraction",
                      args.get_double("hotspot_data_fraction", opt.load_hotspot_data_fraction));
  opt.load_hotspot_op_fraction =
      args.get_double("load_hotspot_op_fraction",
                      args.get_double("hotspot_op_fraction", opt.load_hotspot_op_fraction));
  opt.fast20_keyrange_num = args.get_u32("keyrange_num", opt.fast20_keyrange_num);
  opt.fast20_keyrange_dist_a = args.get_double("keyrange_dist_a", opt.fast20_keyrange_dist_a);
  opt.fast20_keyrange_dist_b = args.get_double("keyrange_dist_b", opt.fast20_keyrange_dist_b);
  opt.fast20_keyrange_dist_c = args.get_double("keyrange_dist_c", opt.fast20_keyrange_dist_c);
  opt.fast20_keyrange_dist_d = args.get_double("keyrange_dist_d", opt.fast20_keyrange_dist_d);
  opt.fast20_key_dist_a = args.get_double("key_dist_a", opt.fast20_key_dist_a);
  opt.fast20_key_dist_b = args.get_double("key_dist_b", opt.fast20_key_dist_b);
  opt.unique_draw_limit = args.get_u64("unique_draw_limit", opt.unique_draw_limit);
  opt.seed = args.get_u64("seed", opt.seed);
  opt.fractions = fractions_for_workload(opt.workload);
  if (args.has("insert_frac"))
    opt.fractions.insert = args.get_double("insert_frac", opt.fractions.insert);
  if (args.has("read_frac"))
    opt.fractions.read = args.get_double("read_frac", opt.fractions.read);
  if (args.has("update_frac"))
    opt.fractions.update = args.get_double("update_frac", opt.fractions.update);
  if (args.has("delete_frac"))
    opt.fractions.remove = args.get_double("delete_frac", opt.fractions.remove);
  if (args.has("merge_frac"))
    opt.fractions.merge = args.get_double("merge_frac", opt.fractions.merge);
  if (args.has("scan_frac"))
    opt.fractions.scan = args.get_double("scan_frac", opt.fractions.scan);
  double sum = fraction_sum(opt.fractions);
  if (std::abs(sum - 1.0) > 0.000001 && opt.workload != Workload::Load)
    throw std::runtime_error("operation fractions must sum to 1.0");
  if (opt.num_cn == 0 || opt.threads_per_cn == 0 || opt.coro_per_thread == 0)
    throw std::runtime_error("num_cn, threads_per_cn and coro_per_thread must be positive");
  if (opt.load_hotspot_data_fraction <= 0.0 || opt.load_hotspot_data_fraction > 1.0)
    throw std::runtime_error("load_hotspot_data_fraction must be in (0, 1]");
  if (opt.load_hotspot_op_fraction < 0.0 || opt.load_hotspot_op_fraction > 1.0)
    throw std::runtime_error("load_hotspot_op_fraction must be in [0, 1]");
  if (opt.load_pattern == LoadPattern::Fast20PrefixDistOverwrite ||
      opt.load_pattern == LoadPattern::Fast20PrefixDistUnique) {
    if (opt.keyspace_policy != KeyspacePolicy::Global) {
      throw std::runtime_error(
          "FAST20 Prefix_dist load patterns currently require global keyspace");
    }
    if (opt.fast20_keyrange_num == 0 || opt.record_count < opt.fast20_keyrange_num) {
      throw std::runtime_error("FAST20 Prefix_dist requires recordcount >= keyrange_num > 0");
    }
    if (opt.fast20_key_dist_a <= 0.0 || opt.fast20_key_dist_b <= 0.0) {
      throw std::runtime_error("FAST20 key_dist_a/key_dist_b must be positive");
    }
  }
  if (opt.load_pattern == LoadPattern::Fast20PrefixDistUnique ||
      opt.load_pattern == LoadPattern::UniformUniqueSample) {
    if (opt.keyspace_policy != KeyspacePolicy::Global) {
      throw std::runtime_error(
          "fixed-cardinality unique sampling currently requires global keyspace");
    }
    if (opt.insert_count > opt.record_count) {
      throw std::runtime_error(
          "fixed-cardinality unique sampling requires insertcount <= recordcount");
    }
  }
  if (opt.zipfian_theta < 0.0 || opt.zipfian_theta >= 1.0)
    throw std::runtime_error("zipfian_theta must be in [0, 1)");
  if (opt.value_len_min == 0 || opt.value_len_max == 0)
    throw std::runtime_error("value_len_min/value_len_max must be positive");
  if (opt.value_len_min > opt.value_len_max)
    throw std::runtime_error("value_len_min must be <= value_len_max");
  if (opt.value_len_max > std::numeric_limits<uint16_t>::max())
    throw std::runtime_error("value_len_max exceeds uint16 trace record limit");
  if (!opt.key_dictionary.empty()) {
    MappedKeyDictionary dictionary;
    std::string error;
    if (!dictionary.open(opt.key_dictionary, &error))
      throw std::runtime_error(error);
    opt.key_dictionary_count = dictionary.size();
    if (opt.insert_start > opt.key_dictionary_count ||
        opt.record_count > opt.key_dictionary_count - opt.insert_start) {
      throw std::runtime_error("record key range exceeds key dictionary; reduce "
                               "--recordcount or --insertstart");
    }
    if (opt.workload == Workload::Load &&
        (opt.insert_start > opt.key_dictionary_count ||
         opt.insert_count > opt.key_dictionary_count - opt.insert_start)) {
      throw std::runtime_error("load key range exceeds key dictionary; reduce --insertcount");
    }
  }
  if (opt.prebound_point &&
      (opt.official_ycsb || !opt.key_dictionary.empty() ||
       (opt.workload != Workload::A && opt.workload != Workload::B &&
        opt.workload != Workload::C && opt.workload != Workload::D) ||
       opt.value_len_min != 8 || opt.value_len_max != 8 || opt.value_len != 8 ||
       opt.insert_start != 0 || opt.keyspace_policy != KeyspacePolicy::Global))
    throw std::invalid_argument("prebound_point requires A-D, global keys and 8-byte values");
  if (opt.official_ycsb &&
      (opt.keyspace_policy != KeyspacePolicy::Global || opt.insert_start != 0 ||
       opt.insert_count != opt.record_count || !opt.key_dictionary.empty() ||
       opt.load_pattern != LoadPattern::Sequential ||
       opt.request_distribution != RequestDistribution::Zipfian || opt.zipfian_theta != .99 ||
       opt.scan_length_distribution != ScanLengthDistribution::Uniform ||
       opt.max_scan_len != 100 || opt.value_len != 8 || opt.value_len_min != 8 ||
       opt.value_len_max != 8))
    throw std::invalid_argument(
        "official E requires global sequential logical Load, Zipfian .99, uniform Scan1-100, "
        "fieldcount1/fieldlength8, no external dictionary");
  if (opt.official_ycsb && opt.workload != Workload::E && opt.workload != Workload::Load)
    throw std::invalid_argument("official mode currently covers Load/E only");
  return opt;
}

void project_scans(const Args &args);

void self_test() {
  auto pattern = (fs::temp_directory_path() / "vernier-traces-XXXXXX").string();
  if (!::mkdtemp(pattern.data()))
    throw std::runtime_error("cannot create private temporary trace directory");
  const fs::path root(pattern);
  Args load_args;
  load_args.values["output"] = (root / "load").string();
  load_args.values["recordcount"] = "1024";
  load_args.values["operationcount"] = "2048";
  load_args.values["num_cn"] = "2";
  load_args.values["threads_per_cn"] = "2";
  load_args.values["coro_per_thread"] = "2";
  load_args.values["workload"] = "load";
  ToolOptions load_opt = options_from_args(load_args);
  generate(load_opt);

  Args run_args = load_args;
  run_args.values["output"] = (root / "f").string();
  run_args.values["workload"] = "f";
  ToolOptions run_opt = options_from_args(run_args);
  generate(run_opt);
  {
    std::ifstream manifest(run_opt.output / "manifest.txt");
    std::string text((std::istreambuf_iterator<char>(manifest)), std::istreambuf_iterator<char>());
    if (text.find("zipfian_scramble_option=1\n") == std::string::npos ||
        text.find("zipfian_scrambled=1\n") == std::string::npos) {
      throw std::runtime_error("self-test failed: manifest omitted Zipfian scrambling state");
    }
  }

  auto load_stats = collect_stats(load_opt.output, Phase::Load);
  auto run_stats = collect_stats(run_opt.output, Phase::Run);
  if (load_stats.total_ops != load_opt.insert_count)
    throw std::runtime_error("self-test failed: load count mismatch");
  if (load_stats.unique_keys.size() != load_opt.insert_count)
    throw std::runtime_error("self-test failed: default load should be unique");

  // Global sequential load is generated once in key order and distributed
  // round-robin across every CN/thread/coroutine.  Each stream must therefore
  // see a monotonic stride sequence: global_stream_id + n * total_streams.
  // Keep this invariant explicit so a future distribution rewrite cannot turn
  // "sequential" into overlapping per-stream sequences.
  for (uint32_t cn = 0; cn < load_opt.num_cn; ++cn) {
    for (uint32_t thread = 0; thread < load_opt.threads_per_cn; ++thread) {
      for (uint32_t coro = 0; coro < load_opt.coro_per_thread; ++coro) {
        GeneratorConfig config;
        config.trace_root = load_opt.output;
        config.cn_id = cn;
        config.thread_id = thread;
        config.coro_id = coro;
        config.coro_per_thread = load_opt.coro_per_thread;
        TraceGenerator generator;
        std::string error;
        if (!generator.open(config, &error)) {
          throw std::runtime_error("self-test failed: " + error);
        }
        const uint64_t global_stream = static_cast<uint64_t>(cn) * streams_per_cn(load_opt) +
                                       static_cast<uint64_t>(thread) * load_opt.coro_per_thread +
                                       coro;
        uint64_t expected = load_opt.insert_start + global_stream;
        YCSBOp op;
        while (generator.next(op)) {
          if (op.op_type != OpType::Insert || op.keynum != expected) {
            throw std::runtime_error("self-test failed: global sequential stream distribution");
          }
          expected += total_streams(load_opt);
        }
      }
    }
  }

  std::vector<std::pair<std::string, bool>> load_patterns = {
      {"sequential", true},
      {"reverse", true},
      {"permuted", true},
      {"uniform_overwrite", false},
      {"zipfian_overwrite", false},
      {"hotspot_overwrite", false},
      {"fast20_prefix_dist_overwrite", false},
      {"fast20_prefix_dist_unique", true},
      {"uniform_unique_sample", true},
  };
  for (const auto &[pattern, expect_unique] : load_patterns) {
    Args pattern_args = load_args;
    pattern_args.values["output"] = (root / ("load_" + pattern)).string();
    pattern_args.values["recordcount"] = "2048";
    pattern_args.values["insertcount"] =
        pattern == "fast20_prefix_dist_overwrite"
            ? "4096"
            : (pattern == "fast20_prefix_dist_unique" ? "128" : "2048");
    pattern_args.values["load_pattern"] = pattern;
    ToolOptions pattern_opt = options_from_args(pattern_args);
    generate(pattern_opt);
    auto stats = collect_stats(pattern_opt.output, Phase::Load);
    if (stats.total_ops != pattern_opt.insert_count)
      throw std::runtime_error("self-test failed: load pattern count mismatch");
    if (expect_unique && stats.unique_keys.size() != pattern_opt.insert_count)
      throw std::runtime_error("self-test failed: unique load pattern duplicated keys");
    if (!expect_unique && stats.unique_keys.size() >= pattern_opt.insert_count)
      throw std::runtime_error("self-test failed: overwrite load pattern had no duplicates");
    if (pattern == "fast20_prefix_dist_overwrite") {
      for (uint64_t key : stats.unique_keys) {
        if (key < pattern_opt.insert_start ||
            key >= pattern_opt.insert_start + pattern_opt.record_count) {
          throw std::runtime_error("self-test failed: FAST20 Prefix_dist key escaped its fixed "
                                   "recordcount universe");
        }
      }
    }
  }

  // RequestDistribution::Hotspot is a run-phase distribution. Keep it
  // separate from hotspot_overwrite, which only controls load generation.
  // With a 10% hot range and 90% hot-operation probability, a sufficiently
  // large deterministic sample should place approximately 90% of existing-key
  // operations in the head 10% of the visible key range.
  {
    Args hotspot_args = load_args;
    hotspot_args.values["output"] = (root / "hotspot_run").string();
    hotspot_args.values["recordcount"] = "1000";
    hotspot_args.values["operationcount"] = "20000";
    hotspot_args.values["workload"] = "custom";
    hotspot_args.values["requestdistribution"] = "hotspot";
    hotspot_args.values["load_hotspot_data_fraction"] = "0.1";
    hotspot_args.values["load_hotspot_op_fraction"] = "0.9";
    hotspot_args.values["update_frac"] = "1.0";
    ToolOptions hotspot_opt = options_from_args(hotspot_args);
    generate(hotspot_opt);

    uint64_t total = 0;
    uint64_t hot = 0;
    for (uint32_t cn = 0; cn < hotspot_opt.num_cn; ++cn) {
      for (uint32_t thread = 0; thread < hotspot_opt.threads_per_cn; ++thread) {
        for (uint32_t coro = 0; coro < hotspot_opt.coro_per_thread; ++coro) {
          GeneratorConfig config;
          config.trace_root = hotspot_opt.output;
          config.cn_id = cn;
          config.thread_id = thread;
          config.coro_id = coro;
          config.coro_per_thread = hotspot_opt.coro_per_thread;
          TraceGenerator generator;
          std::string error;
          if (!generator.open(config, &error))
            throw std::runtime_error("self-test failed: " + error);
          YCSBOp op;
          while (generator.next(op)) {
            if (op.op_type != OpType::Update || op.keynum >= 1000) {
              throw std::runtime_error("self-test failed: invalid hotspot run record");
            }
            ++total;
            hot += op.keynum < 100;
          }
        }
      }
    }
    const double observed = total == 0 ? 0.0 : static_cast<double>(hot) / total;
    if (total != hotspot_opt.operation_count || observed < 0.85 || observed > 0.95) {
      throw std::runtime_error("self-test failed: hotspot request distribution mismatch");
    }
  }

  // Uniform overwrite is sampling with replacement.  Check its cardinality
  // against the occupancy expectation so a future change cannot silently turn
  // it into a unique permutation or a skewed workload.  A 3% tolerance is far
  // wider than the deterministic sample's normal variance but still separates
  // the intended distribution from either failure mode.
  {
    constexpr uint64_t kDomain = 65536;
    constexpr uint64_t kDraws = 65536;
    Args uniform_args = load_args;
    uniform_args.values["output"] = (root / "load_uniform_stat").string();
    uniform_args.values["recordcount"] = std::to_string(kDomain);
    uniform_args.values["insertcount"] = std::to_string(kDraws);
    uniform_args.values["load_pattern"] = "uniform_overwrite";
    ToolOptions uniform_opt = options_from_args(uniform_args);
    generate(uniform_opt);
    const auto stats = collect_stats(uniform_opt.output, Phase::Load);
    const double expected =
        static_cast<double>(kDomain) *
        (1.0 - std::pow(1.0 - 1.0 / static_cast<double>(kDomain), static_cast<double>(kDraws)));
    const double relative_error =
        std::abs(static_cast<double>(stats.unique_keys.size()) - expected) / expected;
    if (relative_error > 0.03) {
      throw std::runtime_error("self-test failed: uniform_overwrite cardinality is inconsistent "
                               "with sampling with replacement");
    }
    for (uint64_t key : stats.unique_keys) {
      if (key < uniform_opt.insert_start || key >= uniform_opt.insert_start + kDomain) {
        throw std::runtime_error("self-test failed: uniform_overwrite key escaped its domain");
      }
    }
  }

  bool rejected_ambiguous_uniform = false;
  try {
    (void)parse_load_pattern("uniform");
  } catch (const std::invalid_argument &) {
    rejected_ambiguous_uniform = true;
  }
  if (!rejected_ambiguous_uniform) {
    throw std::runtime_error("self-test failed: ambiguous 'uniform' load pattern was accepted");
  }

  // A unique load must also avoid the old affine pattern where every adjacent
  // key differs by one constant stride.  Verify both bijection and visible
  // delta diversity on a non-power-of-two range (which exercises cycle walk).
  {
    constexpr uint64_t kCount = 4093;
    constexpr uint64_t kSeed = 0x123456789abcdef0ull;
    std::unordered_set<uint64_t> values;
    std::unordered_set<uint64_t> deltas;
    uint64_t previous = permute_bounded(0, kCount, kSeed);
    values.insert(previous);
    for (uint64_t i = 1; i < kCount; ++i) {
      const uint64_t current = permute_bounded(i, kCount, kSeed);
      values.insert(current);
      deltas.insert((current + kCount - previous) % kCount);
      previous = current;
    }
    if (values.size() != kCount || deltas.size() < 32) {
      throw std::runtime_error("self-test failed: permuted load is not a well-scrambled bijection");
    }
  }

  if (run_stats.total_ops != run_opt.operation_count)
    throw std::runtime_error("self-test failed: run count mismatch");
  if (run_stats.read_ops == 0 || run_stats.merge_ops == 0)
    throw std::runtime_error("self-test failed: workload F missing READ/MERGE");

  ZipfianGenerator latest_zipf(16, 0.99);
  (void)latest_zipf.next(0.5, 24);
  if (latest_zipf.item_count() != 24)
    throw std::runtime_error("self-test failed: latest Zipfian did not grow");

  // Offline streams cannot share YCSB's runtime AcknowledgedCounterGenerator.
  // Verify the schedule-independent replacement: each stream owns a strided
  // set of new keys and may read one only after its own preceding INSERT.
  Args latest_args = load_args;
  latest_args.values["output"] = (root / "latest_d").string();
  latest_args.values["workload"] = "d";
  latest_args.values["recordcount"] = "2048";
  latest_args.values["operationcount"] = "8192";
  latest_args.values["keyspace_policy"] = "global";
  ToolOptions latest_opt = options_from_args(latest_args);
  generate(latest_opt);
  std::unordered_set<uint64_t> all_new_keys;
  const uint64_t first_new_key = latest_opt.insert_start + latest_opt.record_count;
  for (uint32_t cn = 0; cn < latest_opt.num_cn; ++cn) {
    for (uint32_t thread = 0; thread < latest_opt.threads_per_cn; ++thread) {
      for (uint32_t coro = 0; coro < latest_opt.coro_per_thread; ++coro) {
        GeneratorConfig latest_config;
        latest_config.trace_root = latest_opt.output;
        latest_config.cn_id = cn;
        latest_config.thread_id = thread;
        latest_config.coro_id = coro;
        latest_config.coro_per_thread = latest_opt.coro_per_thread;
        TraceGenerator latest_generator;
        std::string latest_error;
        if (!latest_generator.open(latest_config, &latest_error)) {
          throw std::runtime_error("self-test failed: " + latest_error);
        }
        const uint64_t global_stream = static_cast<uint64_t>(cn) * streams_per_cn(latest_opt) +
                                       static_cast<uint64_t>(thread) * latest_opt.coro_per_thread +
                                       coro;
        std::unordered_set<uint64_t> locally_acknowledged;
        YCSBOp latest_op;
        while (latest_generator.next(latest_op)) {
          if (latest_op.op_type == OpType::Insert) {
            if (latest_op.keynum < first_new_key ||
                (latest_op.keynum - first_new_key) % total_streams(latest_opt) != global_stream ||
                !all_new_keys.insert(latest_op.keynum).second) {
              throw std::runtime_error("self-test failed: Workload D insert lane overlap");
            }
            locally_acknowledged.insert(latest_op.keynum);
          } else if (latest_op.op_type == OpType::Read && latest_op.keynum >= first_new_key &&
                     !locally_acknowledged.contains(latest_op.keynum)) {
            throw std::runtime_error("self-test failed: Workload D read precedes local insert");
          }
        }
      }
    }
  }

  Args invalid_pbcn_args = load_args;
  invalid_pbcn_args.values["output"] = (root / "invalid_pbcn_d").string();
  invalid_pbcn_args.values["workload"] = "d";
  invalid_pbcn_args.values["keyspace_policy"] = "partition_by_cn";
  bool rejected_pbcn_insert = false;
  try {
    generate(options_from_args(invalid_pbcn_args));
  } catch (const std::runtime_error &) {
    rejected_pbcn_insert = true;
  }
  if (!rejected_pbcn_insert)
    throw std::runtime_error("self-test failed: pbcn run INSERT key-range overlap was accepted");

  TraceGenerator gen;
  std::string error;
  GeneratorConfig config;
  config.trace_root = run_opt.output;
  config.cn_id = 0;
  config.thread_id = 0;
  config.coro_id = 0;
  config.coro_per_thread = run_opt.coro_per_thread;
  config.key_mode = KeyMode::LogicalU64;
  if (!gen.open(config, &error))
    throw std::runtime_error(error);
  YCSBOp op;
  if (!gen.next(op) || op.keynum != gen.records().front().keynum)
    throw std::runtime_error("self-test failed: replay changed the materialized trace keynum");
  gen.reset();
  size_t replayed = 0;
  while (gen.next(op))
    ++replayed;
  if (replayed != gen.size())
    throw std::runtime_error("self-test failed: replay mismatch");
  if (make_ycsb_string_key(123, 8, "user") != "user00000123")
    throw std::runtime_error("self-test failed: YCSB string key encoding");
  std::array<char, 27> binary_key{};
  if (make_u64_be_key(0x0102030405060708ULL, binary_key.data(), binary_key.size(),
                      binary_key.size()) != binary_key.size() ||
      static_cast<uint8_t>(binary_key[0]) != 0x01 || static_cast<uint8_t>(binary_key[7]) != 0x08 ||
      std::any_of(binary_key.begin() + 8, binary_key.end(), [](char byte) { return byte != 0; })) {
    throw std::runtime_error("self-test failed: binary BE key encoding");
  }
  binary_key.fill(static_cast<char>(0xff));
  if (make_u64_be_tail_key(0x0102030405060708ULL, binary_key.data(), binary_key.size(),
                           binary_key.size()) != binary_key.size() ||
      std::any_of(binary_key.begin(), binary_key.end() - 8, [](char byte) { return byte != 0; }) ||
      static_cast<uint8_t>(binary_key[19]) != 0x01 ||
      static_cast<uint8_t>(binary_key[26]) != 0x08) {
    throw std::runtime_error("self-test failed: binary BE-tail key encoding");
  }
  binary_key.fill(0);
  if (make_u64_le_key(0x0102030405060708ULL, binary_key.data(), binary_key.size(),
                      binary_key.size()) != binary_key.size() ||
      static_cast<uint8_t>(binary_key[0]) != 0x08 || static_cast<uint8_t>(binary_key[7]) != 0x01 ||
      std::any_of(binary_key.begin() + 8, binary_key.end(), [](char byte) { return byte != 0; })) {
    throw std::runtime_error("self-test failed: binary LE key encoding");
  }
  bool rejected_double_hash = false;
  try {
    (void)parse_key_mode("hashed_u64");
  } catch (const std::invalid_argument &) {
    rejected_double_hash = true;
  }
  if (!rejected_double_hash)
    throw std::runtime_error("self-test failed: removed hashed_u64 mode was accepted");

  // Projecting out inserts must preserve each worker's ordered scan starts.
  Args e = load_args;
  e.flags.insert("official_ycsb");
  e.flags.insert("keep_inserts");
  e.values["workload"] = "e";
  e.values["length"] = "50";
  e.values["insertcount"] = e.values["recordcount"];
  e.values["output"] = (root / "e50").string();
  project_scans(e);
  e.flags.erase("keep_inserts");
  e.values["length"] = "10";
  e.values["output"] = (root / "scan10").string();
  project_scans(e);
  const auto read_stream = [&](const char *name, unsigned stream) {
    auto dir = root / name / ("cn_" + std::to_string(stream / 4));
    std::ifstream f(dir / ("stream_" + std::to_string(stream % 4) + ".bin"), std::ios::binary);
    TraceFileHeader h;
    if (!f.read(reinterpret_cast<char *>(&h), sizeof(h)) || h.global_stream_id != stream ||
        !(h.flags & kTraceFlagOfficialEFixedKeys) || h.local_op_count > 2048)
      throw std::runtime_error("invalid projected header");
    std::vector<TraceRecord> rows(h.local_op_count);
    if (!f.read(reinterpret_cast<char *>(rows.data()), rows.size() * sizeof(TraceRecord)) ||
        f.peek() != std::char_traits<char>::eof())
      throw std::runtime_error("invalid projected stream length");
    return rows;
  };
  std::vector<std::vector<TraceRecord>> mixed_rows, pure_rows;
  for (unsigned lane = 0; lane < 8; ++lane) {
    mixed_rows.push_back(read_stream("e50", lane));
    pure_rows.push_back(read_stream("scan10", lane));
  }
  unsigned per_worker[4]{}, inserted = 0;
  for (unsigned i = 0; i < 2048; ++i) {
    const auto &row = mixed_rows.at(i % 8).at(i / 8);
    if (row.op_type == static_cast<uint8_t>(OpType::Insert)) {
      if (row.keynum != 1024 + inserted++)
        throw std::runtime_error("invalid E50 insert order");
      continue;
    }
    const auto worker = i % 4;
    const auto index = per_worker[worker]++;
    const auto &scan = pure_rows.at(worker * 2 + index % 2).at(index / 2);
    if (row.scan_len != 50 || scan.scan_len != 10 || row.keynum != scan.keynum ||
        scan.keynum >= 1024 || scan.op_type != static_cast<uint8_t>(OpType::Scan))
      throw std::runtime_error("scan projection changed a starting key");
  }
  size_t total = inserted;
  for (const auto &rows : pure_rows)
    total += rows.size();
  if (!inserted || total != 2048)
    throw std::runtime_error("projected operation count mismatch");

  fs::remove_all(root);
  std::cout << "self-test ok\n";
}

// All scan lengths replay the same operation stream. Dropping inserts must
// not change the RNG sequence, the scan starts or their original CN/thread.
void project_scans(const Args &args) {
  const auto source = options_from_args(args);
  const unsigned length = args.get_u32("length", 0);
  const bool mixed = args.has("keep_inserts");
  if (!source.official_ycsb || source.workload != Workload::E ||
      source.fractions.insert != 0.05 || source.fractions.scan != 0.95 ||
      !length || length > 100 || !args.has("output") || fs::exists(source.output))
    throw std::invalid_argument("project requires the official E mix, a new output and length 1..100");

  auto out = source;
  out.default_scan_len = out.max_scan_len = length;
  out.scan_length_distribution = ScanLengthDistribution::Constant;
  if (!mixed) {
    out.fractions.insert = 0;
    out.fractions.scan = 1;
  }
  fs::create_directories(out.output);
  auto streams = open_streams(out, Phase::Run, out.operation_count);
  const auto universe = dmindex::replay::official_ycsb::predicted_items(
      source.record_count, source.operation_count, source.fractions.insert);
  XorShift64 rng(source.seed ^ 0x9e3779b97f4a7c15ull ^
                 static_cast<uint64_t>(Workload::E) * 0x100000001b3ull);
  const auto workers = out.num_cn * out.threads_per_cn;
  std::vector<uint64_t> next(workers);
  uint64_t inserts = 0, scans = 0;
  for (uint64_t i = 0; i < source.operation_count; ++i) {
    const auto op = choose_op(source.fractions, rng);
    TraceRecord row{};
    row.value_len = source.value_len;
    row.op_type = static_cast<uint8_t>(op);
    if (op == OpType::Insert) {
      if (!mixed)
        continue;
      row.keynum = source.record_count + inserts++;
    } else {
      row.keynum = dmindex::replay::official_ycsb::scan_start(
          rng.next_u64(), source.record_count, universe);
      (void)choose_scan_len(source, rng);  // Consume the original length draw.
      row.scan_len = length;
      ++scans;
    }
    const auto worker = i % workers;
    const auto lane = mixed ? i % streams.size()
                            : worker * out.coro_per_thread + next[worker]++ % out.coro_per_thread;
    write_record(streams[lane], row);
  }

  out.operation_count = scans + inserts;
  out.insert_start = out.record_count;
  out.insert_count = inserts;
  std::ofstream counts(out.output / "source-counts.txt");
  for (auto &writer : streams) {
    auto &h = writer.header;
    h.flags |= kTraceFlagOfficialEFixedKeys;
    h.insert_start = out.insert_start;
    h.insert_count = inserts;
    h.operation_count = out.operation_count;
    counts << (h.global_stream_id ? "," : "") << writer.count;
  }
  counts << '\n';
  counts.close();
  if (!counts)
    throw std::runtime_error("cannot save source counts");
  close_streams(streams);
  write_manifest(out);
  print_stats(out.output, Phase::Run);
}

void usage() {
  std::cout << "Run ./run.sh traces for the standard workload. The trace commands are\\n"
            << "  gen --output DIR --workload load|a|b|c|d [--prebound_point] [options]\\n"
            << "  project --output DIR --workload e --official_ycsb --length N [--keep_inserts]\\n"
            << "  stat --input DIR --phase load|run|both\\n"
            << "  self-test\\n";
}

} // namespace

int main(int argc, char **argv) {
  try {
    Args args = parse_args(argc, argv);
    if (args.command.empty() || args.command == "help" || args.command == "--help") {
      usage();
      return 0;
    }

    if (args.command == "project") {
      project_scans(args);
      return 0;
    }

    if (args.command == "gen") {
      ToolOptions opt = options_from_args(args);
      generate(opt);
      print_stats(opt.output, opt.workload == Workload::Load ? Phase::Load : Phase::Run);
      return 0;
    }

    if (args.command == "stat") {
      fs::path input = args.get("input", "");
      std::string phase = lowercase(args.get("phase", "both"));
      if (input.empty())
        throw std::runtime_error("--input is required");
      if (phase == "load" || phase == "both")
        print_stats(input, Phase::Load);
      if (phase == "run" || phase == "both")
        print_stats(input, Phase::Run);
      return 0;
    }

    if (args.command == "self-test") {
      self_test();
      return 0;
    }

    usage();
    return 1;
  } catch (const std::exception &e) {
    std::cerr << "error: " << e.what() << "\n";
    return 1;
  }
}
