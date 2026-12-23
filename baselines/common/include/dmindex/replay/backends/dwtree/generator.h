#pragma once

#include "trace/trace_record.h"
#include "trace/official_ycsb.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <cerrno>
#include <cctype>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <ios>
#include <limits>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace ycsb_trace {

inline constexpr uint64_t kMagic = 0x3143525442534359ull; // "YCSBTRC1" little-endian
inline constexpr uint32_t kVersion = 3;
inline constexpr uint32_t kTraceFlagZipfianScrambled = 1u << 0;
inline constexpr uint32_t kTraceFlagOfficialYcsb = 1u << 1;
inline constexpr uint32_t kTraceFlagOfficialEFixedKeys = 1u << 2;
inline constexpr uint64_t kKeyDictionaryMagic =
    0x3154434944424b59ull; // "YKBDICT1" little-endian
inline constexpr uint32_t kKeyDictionaryVersion = 1;

enum class OpType : uint8_t {
  Insert = 1,
  Read = 2,
  Update = 3,
  Delete = 4,
  Merge = 5,
  Scan = 6,
};

enum class Phase : uint32_t {
  Load = 1,
  Run = 2,
};

enum class Workload : uint32_t {
  Load = 0,
  A = 1,
  B = 2,
  C = 3,
  D = 4,
  E = 5,
  F = 6,
  Custom = 100,
};

enum class KeyspacePolicy : uint32_t {
  Global = 1,
  PartitionByCn = 2,
};

enum class KeyMode : uint32_t {
  // Historical CLI spelling: "logical_u64". This controls only the byte
  // encoding used by replay; the trace key has already been selected (and,
  // for Scrambled Zipfian, hashed) by the generator.
  LogicalU64 = 1,
  // Big-endian binary encoding of the final trace key.  Replay may extend
  // this 8-byte prefix to a fixed variable-KV benchmark width with zero
  // suffix bytes.  The bytewise order remains the trace-key numeric order,
  // while the leading bytes expose close to the full ART fanout.
  LogicalU64BE = 2,
  YcsbString = 3,
  // TraceRecord::keynum is an ID into an immutable mmap-backed byte-key
  // dictionary. The dictionary contains the exact key bytes consumed by the
  // index, including embedded NUL bytes when present.
  KeyDictionary = 4,
  // Historical structural-sensitivity encoding: little-endian final trace
  // keynum followed by deterministic zero bytes. Formal benchmarks use
  // LogicalU64BE for both BE8 and wider suffix-padded keys; this mode remains
  // only for reproducing older experiments.
  BinaryU64LE = 5,
  // Structural-sensitivity encoding for a wide, bytewise ordered key:
  // deterministic zero prefix followed by the 8-byte big-endian trace key.
  // For a 27-byte key this is [19B zero][8B BE]. It preserves numeric order,
  // but deliberately moves ART fanout behind a long common prefix.
  LogicalU64BETail = 6,
  OfficialYcsbString = 7, // logical ID -> official Utils.hash -> user+decimal
};

enum class RequestDistribution : uint32_t {
  Uniform = 1,
  Zipfian = 2,
  Latest = 3,
  Hotspot = 4,
};

enum class ScanLengthDistribution : uint32_t {
  Uniform = 1,
  Constant = 2,
};

enum class LoadPattern : uint32_t {
  Sequential = 1,
  Reverse = 2,
  Permuted = 3,
  UniformOverwrite = 4,
  ZipfianOverwrite = 5,
  HotspotOverwrite = 6,
  // Put-only adaptation of FAST'20 RocksDB mixgraph Prefix_dist. The full
  // benchmark is a mixed run workload; this load pattern intentionally keeps
  // only its two-level key-range/key hotness model for write-path studies.
  Fast20PrefixDistOverwrite = 7,
  // First N unique keys observed from Prefix_dist sampling. This preserves
  // the sparse/hot range placement while fixing the unique cardinality and
  // removing overwrite ratio as a confounding variable.
  Fast20PrefixDistUnique = 8,
  // First N positions of a permutation over recordcount. Unlike Permuted,
  // insertcount may be smaller than recordcount, yielding an exact-size
  // uniform unique sample from a larger key domain.
  UniformUniqueSample = 9,
};

struct WorkloadFractions {
  double insert = 0.0;
  double read = 0.0;
  double update = 0.0;
  double remove = 0.0;
  double merge = 0.0;
  double scan = 0.0;
};

struct TraceFileHeader {
  uint64_t magic = kMagic;
  uint32_t version = kVersion;
  uint32_t header_size = sizeof(TraceFileHeader);
  uint32_t record_size = 16;
  uint32_t flags = 0;

  uint64_t record_count = 0;
  uint64_t operation_count = 0;
  uint64_t local_op_count = 0;
  uint64_t insert_start = 0;
  uint64_t insert_count = 0;

  uint32_t num_cn = 1;
  uint32_t threads_per_cn = 1;
  uint32_t coro_per_thread = 1;
  uint32_t total_streams = 1;
  uint32_t cn_id = 0;
  uint32_t local_stream_id = 0;
  uint32_t global_stream_id = 0;
  uint32_t phase = static_cast<uint32_t>(Phase::Run);

  uint32_t keyspace_policy = static_cast<uint32_t>(KeyspacePolicy::Global);
  uint32_t request_distribution = static_cast<uint32_t>(RequestDistribution::Zipfian);
  uint32_t workload = static_cast<uint32_t>(Workload::Custom);
  uint32_t default_value_len = 8;
  uint32_t default_scan_len = 0;
  uint32_t max_scan_len = 100;
  uint32_t scan_length_distribution = static_cast<uint32_t>(ScanLengthDistribution::Uniform);
  uint32_t load_pattern = static_cast<uint32_t>(LoadPattern::Sequential);

  double zipfian_theta = 0.99;
  double load_hotspot_data_fraction = 0.2;
  double load_hotspot_op_fraction = 0.8;
  double insert_frac = 0.0;
  double read_frac = 0.0;
  double update_frac = 0.0;
  double delete_frac = 0.0;
  double merge_frac = 0.0;
  double scan_frac = 0.0;

  uint64_t seed = 0;
  uint64_t reserved[8] = {0};
};

static_assert(sizeof(TraceRecord) == 16, "TraceRecord must stay 16 bytes");
static_assert(static_cast<uint8_t>(OpType::Read) == TraceRecord{}.op_type,
              "shared TraceRecord default opcode drift");

struct YCSBOp {
  OpType op_type = OpType::Read;
  // Copied verbatim from TraceRecord::keynum. Replay must not hash it again.
  uint64_t keynum = 0;
  uint32_t scan_len = 0;
  uint32_t value_len = 8;
};

struct GeneratorConfig {
  std::filesystem::path trace_root;
  uint32_t cn_id = 0;
  uint32_t thread_id = 0;
  uint32_t coro_id = 0;
  uint32_t coro_per_thread = 1;
  KeyMode key_mode = KeyMode::LogicalU64;
  // Zero means the key mode's natural width. Fixed binary modes accept widths
  // >= 8. LogicalU64BE places zeros after keynum; LogicalU64BETail places
  // zeros before it.
  uint32_t fixed_key_size = 0;
  uint32_t zeropadding = 8;
  std::string key_prefix = "user";
  // Empty means <trace_root>/keys.dict. A phase directory normally contains
  // a symlink to the common dictionary shared by load and run traces.
  std::filesystem::path key_dictionary_path;

  uint32_t local_stream_id() const {
    return dmindex::replay::local_stream_id(thread_id, coro_id, coro_per_thread);
  }

  std::filesystem::path trace_path() const {
    return trace_root / ("cn_" + std::to_string(cn_id)) /
           ("stream_" + std::to_string(local_stream_id()) + ".bin");
  }
};

struct KeyDictionaryHeader {
  uint64_t magic = kKeyDictionaryMagic;
  uint32_t version = kKeyDictionaryVersion;
  uint32_t header_size = sizeof(KeyDictionaryHeader);
  uint64_t key_count = 0;
  uint64_t data_offset = sizeof(KeyDictionaryHeader);
  uint64_t data_bytes = 0;
  uint64_t offsets_offset = 0;
  uint64_t file_size = 0;
  uint64_t reserved[1] = {0};
};

static_assert(sizeof(KeyDictionaryHeader) == 64,
              "KeyDictionaryHeader must stay 64 bytes");

class MappedKeyDictionary {
public:
  MappedKeyDictionary() = default;
  ~MappedKeyDictionary() { close(); }

  MappedKeyDictionary(const MappedKeyDictionary &) = delete;
  MappedKeyDictionary &operator=(const MappedKeyDictionary &) = delete;

  bool open(const std::filesystem::path &path, std::string *error = nullptr) {
    close();
    fd_ = ::open(path.c_str(), O_RDONLY);
    if (fd_ < 0)
      return fail(error, "failed to open key dictionary " + path.string());

    struct stat st {};
    if (::fstat(fd_, &st) != 0 || st.st_size < 0) {
      const bool result =
          fail(error, "failed to stat key dictionary " + path.string());
      close();
      return result;
    }
    mapped_bytes_ = static_cast<size_t>(st.st_size);
    if (mapped_bytes_ < sizeof(KeyDictionaryHeader)) {
      if (error)
        *error = "key dictionary is smaller than its header: " + path.string();
      close();
      return false;
    }

    mapping_ = ::mmap(nullptr, mapped_bytes_, PROT_READ, MAP_SHARED, fd_, 0);
    if (mapping_ == MAP_FAILED) {
      mapping_ = nullptr;
      const bool result =
          fail(error, "failed to mmap key dictionary " + path.string());
      close();
      return result;
    }

    header_ = static_cast<const KeyDictionaryHeader *>(mapping_);
    if (!validate_header(path, error)) {
      close();
      return false;
    }
    data_ = static_cast<const char *>(mapping_) + header_->data_offset;
    offsets_ = reinterpret_cast<const uint64_t *>(
        static_cast<const char *>(mapping_) + header_->offsets_offset);
    path_ = path;
    return true;
  }

  void close() {
    if (mapping_ != nullptr)
      ::munmap(mapping_, mapped_bytes_);
    if (fd_ >= 0)
      ::close(fd_);
    fd_ = -1;
    mapping_ = nullptr;
    mapped_bytes_ = 0;
    header_ = nullptr;
    data_ = nullptr;
    offsets_ = nullptr;
    path_.clear();
  }

  [[nodiscard]] bool is_open() const { return mapping_ != nullptr; }
  [[nodiscard]] uint64_t size() const {
    return header_ == nullptr ? 0 : header_->key_count;
  }
  [[nodiscard]] size_t mapped_bytes() const { return mapped_bytes_; }
  [[nodiscard]] uint64_t data_bytes() const {
    return header_ == nullptr ? 0 : header_->data_bytes;
  }
  [[nodiscard]] const std::filesystem::path &path() const { return path_; }

  [[nodiscard]] std::string_view key(uint64_t id) const {
    if (header_ == nullptr || id >= header_->key_count)
      throw std::out_of_range("key dictionary ID is out of range");
    const uint64_t begin = offsets_[id];
    const uint64_t end = offsets_[id + 1];
    if (begin > end || end > header_->data_bytes)
      throw std::runtime_error("corrupt key dictionary offsets");
    return std::string_view(data_ + begin, static_cast<size_t>(end - begin));
  }

  // Dictionary-backed scan traces use dictionaries that have passed
  // `dict-stat --require_sorted_unique`. Binary search gives the reverse
  // key-to-ID lookup needed by correctness-only value verification without
  // allocating a second hash index proportional to the key set.
  [[nodiscard]] std::optional<uint64_t>
  find_sorted_key_id(std::string_view target) const {
    uint64_t first = 0;
    uint64_t count = size();
    while (count != 0) {
      const uint64_t step = count / 2;
      const uint64_t candidate = first + step;
      if (key(candidate) < target) {
        first = candidate + 1;
        count -= step + 1;
      } else {
        count = step;
      }
    }
    if (first < size() && key(first) == target) {
      return first;
    }
    return std::nullopt;
  }

private:
  bool fail(std::string *error, const std::string &prefix) const {
    if (error)
      *error = prefix + ": " + std::strerror(errno);
    return false;
  }

  bool validate_header(const std::filesystem::path &path,
                       std::string *error) const {
    const auto fail_header = [&](const std::string &reason) {
      if (error)
        *error = "invalid key dictionary " + path.string() + ": " + reason;
      return false;
    };
    if (header_->magic != kKeyDictionaryMagic ||
        header_->version != kKeyDictionaryVersion ||
        header_->header_size != sizeof(KeyDictionaryHeader)) {
      return fail_header("unsupported header");
    }
    if (header_->file_size != mapped_bytes_ ||
        header_->data_offset < sizeof(KeyDictionaryHeader) ||
        header_->data_offset > mapped_bytes_ ||
        header_->data_bytes > mapped_bytes_ - header_->data_offset ||
        header_->offsets_offset > mapped_bytes_ ||
        header_->data_offset + header_->data_bytes >
            header_->offsets_offset ||
        (header_->offsets_offset % alignof(uint64_t)) != 0) {
      return fail_header("section bounds exceed file size");
    }
    if (header_->key_count == std::numeric_limits<uint64_t>::max())
      return fail_header("key count overflows the terminal offset");
    const uint64_t offset_count = header_->key_count + 1;
    if (offset_count >
        (mapped_bytes_ - header_->offsets_offset) / sizeof(uint64_t)) {
      return fail_header("offset table exceeds file size");
    }
    const auto *offsets = reinterpret_cast<const uint64_t *>(
        static_cast<const char *>(mapping_) + header_->offsets_offset);
    if (offsets[0] != 0 || offsets[header_->key_count] != header_->data_bytes)
      return fail_header("terminal offsets do not match the data section");
    return true;
  }

  int fd_ = -1;
  void *mapping_ = nullptr;
  size_t mapped_bytes_ = 0;
  const KeyDictionaryHeader *header_ = nullptr;
  const char *data_ = nullptr;
  const uint64_t *offsets_ = nullptr;
  std::filesystem::path path_;
};

inline const char *to_string(OpType op) {
  switch (op) {
  case OpType::Insert:
    return "INSERT";
  case OpType::Read:
    return "READ";
  case OpType::Update:
    return "UPDATE";
  case OpType::Delete:
    return "DELETE";
  case OpType::Merge:
    return "MERGE";
  case OpType::Scan:
    return "SCAN";
  }
  return "UNKNOWN";
}

inline const char *to_string(Workload workload) {
  switch (workload) {
  case Workload::Load:
    return "load";
  case Workload::A:
    return "a";
  case Workload::B:
    return "b";
  case Workload::C:
    return "c";
  case Workload::D:
    return "d";
  case Workload::E:
    return "e";
  case Workload::F:
    return "f";
  case Workload::Custom:
    return "custom";
  }
  return "custom";
}

inline const char *to_string(KeyMode mode) {
  switch (mode) {
  case KeyMode::LogicalU64:
    return "logical_u64";
  case KeyMode::LogicalU64BE:
    return "logical_u64_be";
  case KeyMode::OfficialYcsbString:
    return "official_ycsb_string";
  case KeyMode::YcsbString:
    return "ycsb_string";
  case KeyMode::KeyDictionary:
    return "key_dictionary";
  case KeyMode::BinaryU64LE:
    return "binary_u64_le";
  case KeyMode::LogicalU64BETail:
    return "logical_u64_be_tail";
  }
  return "unknown";
}

inline const char *to_string(KeyspacePolicy policy) {
  switch (policy) {
  case KeyspacePolicy::Global:
    return "global";
  case KeyspacePolicy::PartitionByCn:
    return "partition_by_cn";
  }
  return "unknown";
}

inline const char *to_string(RequestDistribution dist) {
  switch (dist) {
  case RequestDistribution::Uniform:
    return "uniform";
  case RequestDistribution::Zipfian:
    return "zipfian";
  case RequestDistribution::Latest:
    return "latest";
  case RequestDistribution::Hotspot:
    return "hotspot";
  }
  return "unknown";
}

inline const char *to_string(LoadPattern pattern) {
  switch (pattern) {
  case LoadPattern::Sequential:
    return "sequential";
  case LoadPattern::Reverse:
    return "reverse";
  case LoadPattern::Permuted:
    return "permuted";
  case LoadPattern::UniformOverwrite:
    return "uniform_overwrite";
  case LoadPattern::ZipfianOverwrite:
    return "zipfian_overwrite";
  case LoadPattern::HotspotOverwrite:
    return "hotspot_overwrite";
  case LoadPattern::Fast20PrefixDistOverwrite:
    return "fast20_prefix_dist_overwrite";
  case LoadPattern::Fast20PrefixDistUnique:
    return "fast20_prefix_dist_unique";
  case LoadPattern::UniformUniqueSample:
    return "uniform_unique_sample";
  }
  return "unknown";
}

inline std::string lowercase(std::string s) {
  std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) {
    return static_cast<char>(std::tolower(c));
  });
  return s;
}

inline Workload parse_workload(std::string value) {
  value = lowercase(value);
  if (value == "load")
    return Workload::Load;
  if (value == "a" || value == "workloada")
    return Workload::A;
  if (value == "b" || value == "workloadb")
    return Workload::B;
  if (value == "c" || value == "workloadc")
    return Workload::C;
  if (value == "d" || value == "workloadd")
    return Workload::D;
  if (value == "e" || value == "workloade")
    return Workload::E;
  if (value == "f" || value == "workloadf")
    return Workload::F;
  return Workload::Custom;
}

inline KeyspacePolicy parse_keyspace_policy(std::string value) {
  value = lowercase(value);
  if (value == "partition_by_cn")
    return KeyspacePolicy::PartitionByCn;
  return KeyspacePolicy::Global;
}

inline KeyMode parse_key_mode(std::string value) {
  value = lowercase(value);
  if (value == "logical_u64" || value == "u64")
    return KeyMode::LogicalU64;
  if (value == "logical_u64_be" || value == "logical_u64_big_endian" ||
      value == "binary_u64_be")
    return KeyMode::LogicalU64BE;
  if (value == "official_ycsb_string")
    return KeyMode::OfficialYcsbString;
  if (value == "ycsb_string")
    return KeyMode::YcsbString;
  if (value == "key_dictionary" || value == "dictionary" ||
      value == "email_dictionary" || value == "email")
    return KeyMode::KeyDictionary;
  if (value == "binary_u64_le" || value == "fanout256")
    return KeyMode::BinaryU64LE;
  if (value == "logical_u64_be_tail" || value == "binary_u64_be_tail")
    return KeyMode::LogicalU64BETail;
  if (value == "hashed_u64" || value == "fnv_u64" ||
      value == "ycsb_string_hashed") {
    throw std::invalid_argument(
        "hashed_u64 was removed: trace keynum is already the final workload "
        "key; use logical_u64 to avoid double hashing");
  }
  throw std::invalid_argument("unknown key mode: " + value);
}

inline RequestDistribution parse_request_distribution(std::string value) {
  value = lowercase(value);
  if (value == "uniform")
    return RequestDistribution::Uniform;
  if (value == "latest")
    return RequestDistribution::Latest;
  if (value == "hotspot")
    return RequestDistribution::Hotspot;
  return RequestDistribution::Zipfian;
}

inline LoadPattern parse_load_pattern(std::string value) {
  value = lowercase(value);
  if (value == "reverse")
    return LoadPattern::Reverse;
  if (value == "permuted" || value == "random_unique")
    return LoadPattern::Permuted;
  if (value == "uniform") {
    throw std::invalid_argument(
        "ambiguous load pattern 'uniform': use uniform_overwrite for "
        "sampling with replacement, or permuted for a complete unique key "
        "set in randomized order");
  }
  if (value == "uniform_overwrite")
    return LoadPattern::UniformOverwrite;
  if (value == "zipfian_overwrite" || value == "zipfian")
    return LoadPattern::ZipfianOverwrite;
  if (value == "hotspot_overwrite" || value == "hotspot")
    return LoadPattern::HotspotOverwrite;
  if (value == "fast20_prefix_dist_overwrite" ||
      value == "prefix_dist_overwrite")
    return LoadPattern::Fast20PrefixDistOverwrite;
  if (value == "fast20_prefix_dist_unique" ||
      value == "prefix_dist_unique")
    return LoadPattern::Fast20PrefixDistUnique;
  if (value == "uniform_unique_sample" ||
      value == "permuted_domain_sample")
    return LoadPattern::UniformUniqueSample;
  return LoadPattern::Sequential;
}

inline ScanLengthDistribution parse_scan_length_distribution(std::string value) {
  value = lowercase(value);
  if (value == "constant")
    return ScanLengthDistribution::Constant;
  return ScanLengthDistribution::Uniform;
}

inline WorkloadFractions fractions_for_workload(Workload workload) {
  WorkloadFractions f;
  switch (workload) {
  case Workload::Load:
    f.insert = 1.0;
    break;
  case Workload::A:
    f.read = 0.5;
    f.update = 0.5;
    break;
  case Workload::B:
    f.read = 0.95;
    f.update = 0.05;
    break;
  case Workload::C:
    f.read = 1.0;
    break;
  case Workload::D:
    f.read = 0.95;
    f.insert = 0.05;
    break;
  case Workload::E:
    f.scan = 0.95;
    f.insert = 0.05;
    break;
  case Workload::F:
    f.read = 0.5;
    f.merge = 0.5;
    break;
  case Workload::Custom:
    break;
  }
  return f;
}

inline RequestDistribution default_distribution_for_workload(Workload workload) {
  if (workload == Workload::D)
    return RequestDistribution::Latest;
  return RequestDistribution::Zipfian;
}

inline double fraction_sum(const WorkloadFractions &f) {
  return f.insert + f.read + f.update + f.remove + f.merge + f.scan;
}

inline uint64_t ycsb_hash(uint64_t val) {
  constexpr uint64_t kFNVOffsetBasis64 = 0xCBF29CE484222325ull;
  constexpr uint64_t kFNVPrime64 = 1099511628211ull;
  uint64_t hash = kFNVOffsetBasis64;
  for (int i = 0; i < 8; ++i) {
    uint64_t octet = val & 0x00ffull;
    val >>= 8;
    hash ^= octet;
    hash *= kFNVPrime64;
  }
  return hash & 0x7fffffffffffffffull;
}

inline bool is_u64_key_mode(KeyMode key_mode) {
  return key_mode == KeyMode::LogicalU64 ||
         key_mode == KeyMode::LogicalU64BE ||
         key_mode == KeyMode::BinaryU64LE ||
         key_mode == KeyMode::LogicalU64BETail;
}

inline bool is_big_endian_u64_key_mode(KeyMode key_mode) {
  return key_mode == KeyMode::LogicalU64BE;
}

inline bool is_big_endian_u64_tail_key_mode(KeyMode key_mode) {
  return key_mode == KeyMode::LogicalU64BETail;
}

inline bool is_binary_u64_le_key_mode(KeyMode key_mode) {
  return key_mode == KeyMode::BinaryU64LE;
}

inline bool is_fixed_width_binary_u64_key_mode(KeyMode key_mode) {
  return is_big_endian_u64_key_mode(key_mode) ||
         is_big_endian_u64_tail_key_mode(key_mode) ||
         is_binary_u64_le_key_mode(key_mode);
}

inline bool is_dictionary_key_mode(KeyMode key_mode) {
  return key_mode == KeyMode::KeyDictionary;
}

inline uint64_t make_u64_key(uint64_t keynum) { return keynum; }

inline size_t make_u64_be_key(uint64_t keynum, char *dst, size_t dst_cap,
                              size_t key_size = sizeof(uint64_t)) {
  if (key_size < sizeof(uint64_t)) {
    throw std::invalid_argument("logical_u64_be key size must be at least 8");
  }
  if (dst_cap < key_size)
    return key_size;
  for (size_t idx = 0; idx < sizeof(keynum); ++idx) {
    const uint32_t shift =
        static_cast<uint32_t>((sizeof(keynum) - 1 - idx) * 8);
    dst[idx] = static_cast<char>((keynum >> shift) & 0xffU);
  }
  std::memset(dst + sizeof(keynum), 0, key_size - sizeof(keynum));
  return key_size;
}

inline size_t make_u64_be_tail_key(uint64_t keynum, char *dst, size_t dst_cap,
                                   size_t key_size = sizeof(uint64_t)) {
  if (key_size < sizeof(uint64_t)) {
    throw std::invalid_argument(
        "logical_u64_be_tail key size must be at least 8");
  }
  if (dst_cap < key_size)
    return key_size;
  const size_t key_offset = key_size - sizeof(keynum);
  std::memset(dst, 0, key_offset);
  for (size_t idx = 0; idx < sizeof(keynum); ++idx) {
    const uint32_t shift =
        static_cast<uint32_t>((sizeof(keynum) - 1 - idx) * 8);
    dst[key_offset + idx] =
        static_cast<char>((keynum >> shift) & 0xffU);
  }
  return key_size;
}

inline size_t make_u64_le_key(uint64_t keynum, char *dst, size_t dst_cap,
                              size_t key_size = sizeof(uint64_t)) {
  if (key_size < sizeof(uint64_t)) {
    throw std::invalid_argument("binary_u64_le key size must be at least 8");
  }
  if (dst_cap < key_size)
    return key_size;
  std::memcpy(dst, &keynum, sizeof(keynum));
  std::memset(dst + sizeof(keynum), 0, key_size - sizeof(keynum));
  return key_size;
}

inline std::string make_ycsb_string_key(uint64_t keynum,
                                        uint32_t zeropadding = 8,
                                        std::string_view prefix = "user") {
  std::string digits = std::to_string(keynum);
  std::string result(prefix);
  if (zeropadding > digits.size())
    result.append(zeropadding - digits.size(), '0');
  result += digits;
  return result;
}

inline size_t make_ycsb_string_key(uint64_t keynum,
                                   char *dst, size_t dst_cap,
                                   uint32_t zeropadding = 8,
                                   std::string_view prefix = "user") {
  std::string key = make_ycsb_string_key(keynum, zeropadding, prefix);
  if (dst_cap < key.size())
    return key.size();
  std::memcpy(dst, key.data(), key.size());
  return key.size();
}

inline uint64_t make_u64_value(const YCSBOp &op) {
  return op.keynum;
}

inline uint64_t splitmix64(uint64_t x) {
  x += 0x9e3779b97f4a7c15ull;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ull;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebull;
  return x ^ (x >> 31);
}

inline void fill_deterministic_value(const YCSBOp &op, char *dst, size_t len,
                                     uint64_t seed = 0) {
  uint64_t x = splitmix64(op.keynum ^ seed);
  size_t offset = 0;
  while (offset < len) {
    uint64_t block = splitmix64(x + offset);
    size_t n = std::min(sizeof(block), len - offset);
    std::memcpy(dst + offset, &block, n);
    offset += n;
  }
}

class TraceGenerator {
public:
  bool open(const GeneratorConfig &config, std::string *error = nullptr) {
    dictionary_.close();
    config_ = config;
    if (config_.key_mode == KeyMode::OfficialYcsbString)
      config_.zeropadding = 1;
    if (!load(config.trace_path(), error))
      return false;
    if (bool(header_.flags & kTraceFlagOfficialYcsb) !=
        (config.key_mode == KeyMode::OfficialYcsbString)) {
      if(error)*error="official trace/key representation mismatch";records_.clear();return false;
    }
    if (!is_dictionary_key_mode(config.key_mode))
      return true;

    const std::filesystem::path dictionary_path =
        config.key_dictionary_path.empty()
            ? config.trace_root / "keys.dict"
            : config.key_dictionary_path;
    if (!dictionary_.open(dictionary_path, error)) {
      records_.clear();
      return false;
    }
    for (const auto &record : records_) {
      if (record.keynum >= dictionary_.size()) {
        if (error) {
          *error = "trace key ID " + std::to_string(record.keynum) +
                   " exceeds dictionary key count " +
                   std::to_string(dictionary_.size()) + ": " + path_.string();
        }
        records_.clear();
        dictionary_.close();
        return false;
      }
    }
    return true;
  }

  bool load(const std::filesystem::path &path, std::string *error = nullptr) {
    reset();
    std::ifstream in(path, std::ios::binary);
    if (!in.is_open()) {
      if (error)
        *error = "failed to open trace: " + path.string();
      return false;
    }

    in.read(reinterpret_cast<char *>(&header_), sizeof(header_));
    if (!in) {
      if (error)
        *error = "failed to read trace header: " + path.string();
      return false;
    }
    if (header_.magic != kMagic || header_.version != kVersion ||
        header_.record_size != sizeof(TraceRecord) ||
        header_.header_size != sizeof(TraceFileHeader)) {
      if (error) {
        *error = "invalid trace header: " + path.string();
      }
      return false;
    }

    records_.resize(static_cast<size_t>(header_.local_op_count));
    if (!records_.empty()) {
      in.read(reinterpret_cast<char *>(records_.data()),
              static_cast<std::streamsize>(records_.size() * sizeof(TraceRecord)));
      if (!in) {
        if (error)
          *error = "failed to read trace records: " + path.string();
        records_.clear();
        return false;
      }
    }
    path_ = path;
    cursor_ = 0;
    return true;
  }

  bool next(YCSBOp &op) {
    if (cursor_ >= records_.size())
      return false;
    const auto &record = records_[cursor_++];
    op.op_type = static_cast<OpType>(record.op_type);
    op.keynum = record.keynum;
    op.scan_len = record.scan_len;
    op.value_len = record.value_len;
    return true;
  }

  size_t make_key_string(const YCSBOp &op, char *dst, size_t dst_cap) const {
    if(config_.key_mode==KeyMode::OfficialYcsbString){auto key=dmindex::replay::official_ycsb::key(op.keynum,config_.zeropadding);if(dst_cap<key.size())throw std::runtime_error("official key buffer");std::memcpy(dst,key.data(),key.size());return key.size();}
    return ycsb_trace::make_ycsb_string_key(op.keynum, dst, dst_cap,
                                            config_.zeropadding,
                                            config_.key_prefix);
  }

  std::string make_key_string(const YCSBOp &op) const {
    if(config_.key_mode==KeyMode::OfficialYcsbString)return dmindex::replay::official_ycsb::key(op.keynum,config_.zeropadding);
    return ycsb_trace::make_ycsb_string_key(
        op.keynum, config_.zeropadding, config_.key_prefix);
  }

  std::string_view make_dictionary_key(const YCSBOp &op) const {
    if (!is_dictionary_key_mode(config_.key_mode))
      throw std::logic_error("trace generator is not using a key dictionary");
    return dictionary_.key(op.keynum);
  }

  std::string_view dictionary_key(uint64_t id) const {
    if (!is_dictionary_key_mode(config_.key_mode))
      throw std::logic_error("trace generator is not using a key dictionary");
    return dictionary_.key(id);
  }

  std::optional<uint64_t>
  find_dictionary_key_id(std::string_view key) const {
    if (!is_dictionary_key_mode(config_.key_mode))
      throw std::logic_error("trace generator is not using a key dictionary");
    return dictionary_.find_sorted_key_id(key);
  }

  void reset() { cursor_ = 0; }
  size_t size() const { return records_.size(); }
  size_t cursor() const { return cursor_; }
  size_t memory_bytes() const { return sizeof(*this) + records_.size() * sizeof(TraceRecord); }
  size_t dictionary_mapped_bytes() const { return dictionary_.mapped_bytes(); }
  uint64_t dictionary_key_count() const { return dictionary_.size(); }
  const TraceFileHeader &header() const { return header_; }
  const GeneratorConfig &config() const { return config_; }
  const std::vector<TraceRecord> &records() const { return records_; }
  const std::filesystem::path &path() const { return path_; }

private:
  TraceFileHeader header_{};
  GeneratorConfig config_{};
  std::vector<TraceRecord> records_;
  std::filesystem::path path_;
  size_t cursor_ = 0;
  MappedKeyDictionary dictionary_;
};

inline bool validate_no_delete_operations(
    const TraceGenerator& generator, std::string* error = nullptr) {
  const auto& records = generator.records();
  for (size_t i = 0; i < records.size(); ++i) {
    if (static_cast<OpType>(records[i].op_type) != OpType::Delete) {
      continue;
    }
    if (error != nullptr) {
      *error = "unsupported Delete operation at record " +
               std::to_string(i) + " in " + generator.path().string() +
               "; the four-index benchmark requires fail-fast because "
               "SMART, DART, and CHIME do not implement equivalent delete "
               "semantics";
    }
    return false;
  }
  return true;
}

struct PhaseStats {
  uint64_t total_ops = 0;
  uint64_t insert_ops = 0;
  uint64_t read_ops = 0;
  uint64_t update_ops = 0;
  uint64_t delete_ops = 0;
  uint64_t merge_ops = 0;
  uint64_t scan_ops = 0;
  uint64_t min_scan_len = std::numeric_limits<uint64_t>::max();
  uint64_t max_scan_len = 0;
  uint64_t sum_scan_len = 0;
  uint64_t min_value_len = std::numeric_limits<uint64_t>::max();
  uint64_t max_value_len = 0;
  uint64_t sum_value_len = 0;
  std::unordered_set<uint64_t> unique_keys;
  std::unordered_map<uint64_t, uint64_t> key_frequency;
  std::unordered_map<uint32_t, uint64_t> cn_ops;
  std::unordered_map<uint32_t, uint64_t> stream_ops;

  void add(const TraceFileHeader &header, const TraceRecord &record) {
    ++total_ops;
    min_value_len = std::min<uint64_t>(min_value_len, record.value_len);
    max_value_len = std::max<uint64_t>(max_value_len, record.value_len);
    sum_value_len += record.value_len;
    OpType op = static_cast<OpType>(record.op_type);
    switch (op) {
    case OpType::Insert:
      ++insert_ops;
      break;
    case OpType::Read:
      ++read_ops;
      break;
    case OpType::Update:
      ++update_ops;
      break;
    case OpType::Delete:
      ++delete_ops;
      break;
    case OpType::Merge:
      ++merge_ops;
      break;
    case OpType::Scan:
      ++scan_ops;
      min_scan_len = std::min<uint64_t>(min_scan_len, record.scan_len);
      max_scan_len = std::max<uint64_t>(max_scan_len, record.scan_len);
      sum_scan_len += record.scan_len;
      break;
    }
    unique_keys.insert(record.keynum);
    ++key_frequency[record.keynum];
    ++cn_ops[header.cn_id];
    ++stream_ops[header.global_stream_id];
  }

  std::vector<std::pair<uint64_t, uint64_t>> top_keys(size_t n) const {
    std::vector<std::pair<uint64_t, uint64_t>> items;
    items.reserve(key_frequency.size());
    for (const auto &entry : key_frequency)
      items.push_back(entry);
    std::partial_sort(items.begin(), items.begin() + std::min(n, items.size()),
                      items.end(), [](const auto &a, const auto &b) {
                        if (a.second != b.second)
                          return a.second > b.second;
                        return a.first < b.first;
                      });
    if (items.size() > n)
      items.resize(n);
    return items;
  }
};

inline bool read_header(const std::filesystem::path &path, TraceFileHeader &header,
                        std::string *error = nullptr);

inline std::vector<std::filesystem::path>
list_trace_files(const std::filesystem::path &root, Phase phase) {
  std::vector<std::filesystem::path> files;
  if (!std::filesystem::exists(root))
    return files;
  for (const auto &entry : std::filesystem::recursive_directory_iterator(root)) {
    if (!entry.is_regular_file() || entry.path().extension() != ".bin")
      continue;
    TraceFileHeader header;
    if (!read_header(entry.path(), header))
      continue;
    if (header.phase == static_cast<uint32_t>(phase))
      files.push_back(entry.path());
  }
  std::sort(files.begin(), files.end());
  return files;
}

inline bool read_header(const std::filesystem::path &path, TraceFileHeader &header,
                        std::string *error) {
  std::ifstream in(path, std::ios::binary);
  if (!in.is_open()) {
    if (error)
      *error = "failed to open trace: " + path.string();
    return false;
  }
  in.read(reinterpret_cast<char *>(&header), sizeof(header));
  if (!in || header.magic != kMagic || header.version != kVersion ||
      header.record_size != sizeof(TraceRecord) ||
      header.header_size != sizeof(TraceFileHeader)) {
    if (error)
      *error = "invalid trace header: " + path.string();
    return false;
  }
  return true;
}

inline PhaseStats collect_stats(const std::filesystem::path &root,
                                Phase phase) {
  PhaseStats stats;
  auto files = list_trace_files(root, phase);
  for (const auto &file : files) {
    TraceGenerator gen;
    std::string error;
    if (!gen.load(file, &error))
      throw std::runtime_error(error);
    for (const auto &record : gen.records())
      stats.add(gen.header(), record);
  }
  if (stats.scan_ops == 0)
    stats.min_scan_len = 0;
  if (stats.total_ops == 0)
    stats.min_value_len = 0;
  return stats;
}

inline std::string stats_to_string(const PhaseStats &stats, size_t topk = 10) {
  std::ostringstream out;
  out << "total_ops=" << stats.total_ops << "\n";
  out << "insert_ops=" << stats.insert_ops << "\n";
  out << "read_ops=" << stats.read_ops << "\n";
  out << "update_ops=" << stats.update_ops << "\n";
  out << "delete_ops=" << stats.delete_ops << "\n";
  out << "merge_ops=" << stats.merge_ops << "\n";
  out << "scan_ops=" << stats.scan_ops << "\n";
  out << "unique_keys=" << stats.unique_keys.size() << "\n";
  out << "value_len_min=" << stats.min_value_len << "\n";
  out << "value_len_max=" << stats.max_value_len << "\n";
  out << "value_len_avg="
      << std::fixed << std::setprecision(2)
      << (stats.total_ops == 0
              ? 0.0
              : static_cast<double>(stats.sum_value_len) / stats.total_ops)
      << "\n";
  if (stats.scan_ops > 0) {
    out << "scan_len_min=" << stats.min_scan_len << "\n";
    out << "scan_len_max=" << stats.max_scan_len << "\n";
    out << "scan_len_avg="
        << std::fixed << std::setprecision(2)
        << (static_cast<double>(stats.sum_scan_len) / stats.scan_ops) << "\n";
  }
  out << "cn_ops=";
  bool first = true;
  for (const auto &entry : stats.cn_ops) {
    if (!first)
      out << ",";
    first = false;
    out << entry.first << ":" << entry.second;
  }
  out << "\n";
  out << "stream_ops=";
  first = true;
  for (const auto &entry : stats.stream_ops) {
    if (!first)
      out << ",";
    first = false;
    out << entry.first << ":" << entry.second;
  }
  out << "\n";
  out << "top_keys=";
  first = true;
  for (const auto &[key, count] : stats.top_keys(topk)) {
    if (!first)
      out << ",";
    first = false;
    out << key << ":" << count;
  }
  out << "\n";
  return out.str();
}

} // namespace ycsb_trace
