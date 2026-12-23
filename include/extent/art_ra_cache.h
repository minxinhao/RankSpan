#pragma once

#include "art_ra_wire.h"

#include <atomic>
#include <array>
#include <memory>
#include <mutex>

namespace index_bench::art_ra {

// One pinned cache object owns these facts for one non-reused Extent address.
// Publishing a newer full-key-equal record is the only source of a dead bit.
struct alignas(8) ObsoleteProof {
  static constexpr unsigned MaxRecords = 192;
  std::atomic<uint32_t> required_count{0};
  uint32_t reserved = 0;
  std::array<std::atomic<uint64_t>, 3> dead{};

  std::array<uint64_t, 3> snapshot(unsigned count) const {
    std::array<uint64_t, 3> out;
    for (unsigned i = 0; i < 3; ++i)
      out[i] = dead[i].load(std::memory_order_acquire);
    if (required_count.load(std::memory_order_acquire) > count)
      out.fill(0);
    return out;
  }
  bool publish(unsigned older, unsigned witness) {
    art8::check(older < witness && witness < MaxRecords, "ART-RA obsolete proof witness");
    const auto bit = uint64_t(1) << (older % 64);
    if (dead[older / 64].load(std::memory_order_relaxed) & bit)
      return false;
    unsigned old = required_count.load(std::memory_order_acquire);
    while (old < witness + 1 &&
           !required_count.compare_exchange_weak(old, witness + 1, std::memory_order_acq_rel,
                                                 std::memory_order_acquire)) {
    }
    return !(dead[older / 64].fetch_or(bit, std::memory_order_release) & bit);
  }
};
static_assert(sizeof(ObsoleteProof) == 32);

struct CachedUpperNode {
  uint64_t remote_address;
  UpperHeader header;
  uint16_t prefix_len;

  Address address() const;
  std::string_view prefix() const;
  UpperSlot slot(size_t ordinal) const;
  size_t charge() const { return 34 + 9 * header.count + prefix_len; }

  static std::shared_ptr<const CachedUpperNode> make(Address, const UpperNode &,
                                                     std::string_view full_prefix);
};

struct CachedBaseMeta {
  uint16_t M, B, locator_bytes;
  uint16_t ds_count = 0; // uses former padding; immutable published descriptor prefix

  // Full meta is bounded by the Extent slot length code (at most 8KiB).
  static constexpr uint16_t GeometryOnly = UINT16_MAX;
  bool write_only() const { return locator_bytes == GeometryOnly; }
  static constexpr uint16_t CalibrationFlag = 0x8000;
  static constexpr uint16_t SnapshotFlag = 0x0800, LengthFlag = 0x1000, ProofFlag = 0x2000,
                            RefineFlag = 0x4000;
  bool has_obsolete_proof() const { return ds_count & ProofFlag; }
  bool length_ds() const { return ds_count & LengthFlag; }
  size_t entry_bytes() const { return length_ds() ? 2 : 4; }
  size_t snapshot_bytes() const { return ds_count & SnapshotFlag ? sizeof(uint64_t) : 0; }
  uint64_t observed_control() const;
  uint8_t *payload_data() { return reinterpret_cast<uint8_t *>(this + 1) + snapshot_bytes(); }
  const uint8_t *payload_data() const {
    return reinterpret_cast<const uint8_t *>(this + 1) + snapshot_bytes();
  }
  static constexpr unsigned FineBase = (1U << 22) - 2049;
  static unsigned coarse_code(unsigned code) { return uint64_t(code) * FineBase / (1U << 22); }
  bool refined() const { return ds_count & RefineFlag; }
  bool calibrated() const { return ds_count & CalibrationFlag; }
  unsigned descriptor_count() const {
    return ds_count & ~(CalibrationFlag | RefineFlag | LengthFlag | ProofFlag | SnapshotFlag);
  }
  std::span<const uint8_t> calibration(Kind) const;

  ExtentMeta view(uint64_t control, std::span<const uint8_t> ds, Range, Kind) const;
  size_t charge(Kind) const;
  static DsEntry entry(const ExtentMeta &, unsigned);
  static size_t payload_bytes(const ExtentMeta &, bool cache_ds_prefix, bool refine,
                              bool proof = false, bool cache_control = false);
  static unsigned published_ds_entries(const ExtentMeta &);
  static std::shared_ptr<const CachedBaseMeta> make(const ExtentMeta &,
                                                    bool cache_ds_prefix = false,
                                                    bool refine = false, bool proof = false,
                                                    bool cache_control = false);
};

static_assert(sizeof(CachedBaseMeta) == 8);

class ReadCaches {
public:
  using UpperPtr = std::shared_ptr<const CachedUpperNode>;
  using MetaPtr = std::shared_ptr<const CachedBaseMeta>;

  // A hint names a previously checked record, never its value. All lookups
  // validate the live Control and the full record before returning a value.
  struct Position {
    uint64_t extent = 0, control = 0;
    uint16_t offset = 0, bytes = 0, origin = 0;
    uint16_t code : 9 = 0, mn : 3 = 0, delta : 1 = 0, watch : 1 = 0, from_write : 1 = 0;
    static Position make(Address a, uint64_t ctrl, unsigned off, unsigned length,
                         unsigned begin = 0, unsigned rank = 0, bool moving = false,
                         bool writer = false) {
      if (off > UINT16_MAX || length > UINT16_MAX || begin > UINT16_MAX || rank >= 512 || a.mn >= 8)
        return {};
      Position r{};
      r.extent = a.byte;
      r.control = ctrl;
      r.offset = off;
      r.bytes = length;
      r.origin = begin;
      r.code = rank;
      r.mn = a.mn;
      r.delta = begin != 0;
      r.watch = moving;
      r.from_write = writer;
      return r;
    }
  };
  Position position(std::string_view);
  void remember_position(std::string_view, Position);
  bool recent_growth(Address) const;
  void observe_growth(Address, bool);
  size_t position_bytes() const { return position_sets_ * sizeof(PositionSet); }
  size_t longest_prefix() const { return longest_.load(std::memory_order_relaxed); }

  struct MetaLookupStats {
    uint64_t lookups = 0, hits = 0, empty = 0, conflict = 0, busy = 0, geometry = 0;
    uint64_t probes = 0, lookup_samples = 0, lookup_ns = 0;
    uint64_t navigation_lookups = 0, navigation_hits = 0;
    MetaLookupStats &operator+=(const MetaLookupStats &x) {
      lookups += x.lookups;
      hits += x.hits;
      empty += x.empty;
      conflict += x.conflict;
      busy += x.busy;
      geometry += x.geometry;
      probes += x.probes;
      lookup_samples += x.lookup_samples;
      lookup_ns += x.lookup_ns;
      navigation_lookups += x.navigation_lookups;
      navigation_hits += x.navigation_hits;
      return *this;
    }
  };
  struct MetaFillStats {
    size_t attempts = 0, allocations = 0, admitted = 0;
    size_t budget_rejects = 0, busy = 0, duplicates = 0, already_present = 0;
    size_t copied_bytes = 0, discarded_bytes = 0;
    size_t reclaim_calls = 0, reclaim_probes = 0, evicted_objects = 0, evicted_bytes = 0;
  };
  struct UpperMemory {
    size_t objects = 0, child_slots = 0, prefix_bytes = 0;
    size_t resident_charge = 0, table_bytes = 0;
  };
  struct MetaMemoryFields {
    size_t objects = 0, full_objects = 0, geometry_objects = 0, charge = 0;
    size_t object_header = 0, tag_and_reference = 0, locator = 0;
    size_t bitmap = 0, anchors = 0, ds = 0, calibration = 0, obsolete_proof = 0, padding = 0;
  };

  ReadCaches(size_t upper_slots, size_t upper_bytes, size_t meta_slots, size_t meta_bytes,
             Kind codec, bool reclaim = false, bool reuse_built_meta = false,
             bool read_refine = false, unsigned meta_ways = 1);

  UpperPtr upper(std::string_view prefix) const;
  void fill_upper(UpperPtr);
  void invalidate_upper(const UpperPtr &);
  UpperPtr refresh_upper_slot(const UpperPtr &, size_t ordinal, Slot);
  MetaPtr meta(Address, MetaLookupStats * = nullptr) const;
  void configure_meta_ways_quiescent(unsigned);
  unsigned meta_ways() const { return meta_ways_; }
  size_t meta_table_bytes() const;
  void fill_meta(Address, const ExtentMeta &, MetaFillStats * = nullptr);
  MetaPtr write_geometry(Address, MetaLookupStats * = nullptr) const;
  bool reuse_built_meta() const { return reuse_built_meta_; }
  void fill_built_meta(Address, MetaPtr, MetaFillStats * = nullptr);
  void fill_write_geometry(Address, uint16_t M, uint16_t B, uint64_t control,
                           std::span<const uint8_t> calibration = {});
  size_t erase_retired_meta(Address address);
  void clear_quiescent();
  // Same-tree timing control. Call only after clearing, before any query workers run.
  void configure_meta_counter_control(bool enabled);
  void configure_meta_admission_control(bool deferred);
  void configure_ds_prefix_cache(bool enabled, bool cache_control = false);
  bool ds_prefix_cache() const { return ds_prefix_cache_; }
  void configure_partial_ds_prefix_quiescent(bool enabled) {
    art8::check(ds_prefix_cache_, "partial DS planning requires cached published prefixes");
    partial_ds_prefix_ = enabled;
  }
  bool partial_ds_prefix() const { return partial_ds_prefix_; }
  // Diagnostic only: an immutable, collision-resolved full table. Prepare while
  // quiescent, then publish to workers. Uses the existing slots and real objects.
  void begin_full_meta_preload();
  void configure_obsolete_proof_preload(bool enabled) {
    art8::check(!full_meta_resident_ && !meta_charge(), "ART-RA proof setup requires empty cache");
    obsolete_proof_preload_ = enabled;
  }
  void preload_meta(Address, const ExtentMeta &);
  bool full_meta_resident() const { return full_meta_resident_; }
  size_t full_meta_control_bytes() const { return full_meta_control_bytes_; }
  UpperMemory audit_upper_quiescent() const;
  std::pair<size_t, size_t> audit_meta_quiescent() const; // resident objects, charge
  MetaMemoryFields audit_meta_fields_quiescent() const;
  size_t meta_slots() const { return meta_slots_; }
  bool d2() const { return d2_limit_ != 0 && ds_prefix_cache_; }
  void enable_d2_budget(size_t bytes);
  void account_directory(unsigned slot, size_t bytes);
  void refresh_prefix(Address, const CachedBaseMeta *, const ExtentMeta &);
  size_t d2_limit() const { return d2_limit_; }
  size_t d2_total() const { return d2_used_.load(); }
  size_t d2_peak() const { return d2_peak_.load(); }
  size_t d2_reserved(unsigned slot) const { return d2_directories_.at(slot); }
  size_t meta_limit() const { return meta_limit_; }
  size_t upper_charge() const { return upper_used_.load(std::memory_order_relaxed); }
  size_t meta_charge() const { return meta_used_.load(std::memory_order_relaxed); }

private:
  // One cache line per pair. The last write gets preference over an
  // unrelated read fill. With no writes, both ways follow recency.
  struct alignas(64) PositionSet {
    static constexpr unsigned None = 2;
    Position value[2]{};
    uint32_t tag[2]{};
    std::atomic<uint16_t> growth[2]{}; // Independent DS prefetch hints only.
    std::atomic_flag busy{};
    uint8_t victim = 0, recent_write = None;

    unsigned find(uint32_t key_tag) const {
      for (unsigned i = 0; i < 2; ++i)
        if (value[i].bytes && tag[i] == key_tag)
          return i;
      return None;
    }
  };
  static_assert(sizeof(PositionSet) == 64);
  std::unique_ptr<PositionSet[]> positions_;
  size_t position_sets_ = 0;
  void ensure_positions();
  std::once_flag point_init_;
  std::atomic<size_t> longest_{0};
  using UpperBucket = std::atomic<UpperPtr>;
  struct BaseBucket {
    std::atomic<uint64_t> tag{0};
    std::atomic<MetaPtr> value;
    std::atomic<uint64_t> version{0};
  };
  static_assert(sizeof(UpperBucket) == 16 && sizeof(BaseBucket) == 32);
  static_assert(sizeof(std::atomic_flag) == 1, "Meta set-lock memory accounting");

  // Eight 7-bit tags share a single word. Tags only skip impossible
  // matches; every returned node must also have the exact prefix.
  std::unique_ptr<std::atomic<uint64_t>[]> upper_tags_;
  size_t upper_table_bytes() const {
    return upper_slots_ * sizeof(UpperBucket) +
           (upper_tags_ ? upper_slots_ / 8 * sizeof(std::atomic<uint64_t>) : 0);
  }
  size_t upper_index(std::string_view) const;
  size_t meta_index(uint64_t) const;
  void install_meta(Address, MetaPtr, const ExtentMeta *pending = nullptr,
                    MetaFillStats *stats = nullptr, size_t payload_bytes = 0,
                    const CachedBaseMeta *replace = nullptr);

  const size_t upper_slots_, upper_limit_, meta_slots_;
  size_t meta_limit_;
  bool meta_counter_control_ = false, skip_meta_counter_ = false;
  bool defer_meta_allocation_ = false;
  bool ds_prefix_cache_ = false, cache_control_ = false;
  bool partial_ds_prefix_ = false;
  bool full_meta_resident_ = false;
  bool obsolete_proof_preload_ = false;
  size_t full_meta_control_bytes_ = ControlBytes;
  const Kind codec_;
  const bool meta_reclaim_;
  const bool reuse_built_meta_;
  const bool ds_read_refine_;
  std::atomic<size_t> meta_reclaim_cursor_{0};
  bool reclaim_meta(size_t protected_index, size_t before, size_t after, MetaFillStats *,
                    bool directory = false);
  size_t d2_limit_ = 0;
  std::array<size_t, 3> d2_directories_{}; // Base, both rolling Delta banks
  std::atomic<size_t> d2_used_{0}, d2_peak_{0};
  bool reserve_total(size_t extra);
  bool charge_object(std::atomic<size_t> &counter, size_t limit, size_t before, size_t after);
  void release_object(std::atomic<size_t> &counter, size_t before, size_t after);
  std::unique_ptr<UpperBucket[]> upper_;
  std::unique_ptr<BaseBucket[]> meta_;
  std::unique_ptr<std::atomic_flag[]> meta_set_locks_;
  std::unique_ptr<std::atomic<uint8_t>[]> meta_references_;
  unsigned meta_ways_ = 1;
  std::atomic<size_t> upper_used_{0}, meta_used_{0};
};

} // namespace index_bench::art_ra
