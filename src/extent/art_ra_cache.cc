#include <chrono>
#include "extent/art_ra_cache.h"

#include <functional>
#include <cstdlib>
#include <algorithm>
#include <new>

namespace index_bench::art_ra {
namespace {
uint64_t address_key(Address address) { return (uint64_t(address.mn) << 48) | address.byte; }

template <class T> std::shared_ptr<T> allocate_object(size_t trailing) {
  auto raw = std::make_unique<uint8_t[]>(sizeof(T) + trailing);
  auto *object = std::construct_at(reinterpret_cast<T *>(raw.get()));
  raw.release();
  return {object, [](T *p) {
            std::destroy_at(p);
            delete[] reinterpret_cast<uint8_t *>(p);
          }};
}

bool charge(std::atomic<size_t> &used, size_t limit, size_t before, size_t after) {
  if (after <= before)
    return true;
  const auto extra = after - before;
  auto current = used.load(std::memory_order_relaxed);
  while (current <= limit && extra <= limit - current) {
    if (used.compare_exchange_weak(current, current + extra, std::memory_order_relaxed))
      return true;
  }
  return false;
}

void release(std::atomic<size_t> &used, size_t before, size_t after) {
  if (before > after)
    used.fetch_sub(before - after, std::memory_order_relaxed);
}
} // namespace

Address CachedUpperNode::address() const {
  return {uint8_t(remote_address >> 48), remote_address & ((1ULL << 48) - 1)};
}

std::string_view CachedUpperNode::prefix() const {
  return {reinterpret_cast<const char *>(this + 1) + 9 * header.count, prefix_len};
}

UpperSlot CachedUpperNode::slot(size_t i) const {
  art8::check(i < header.count, "ART-RA cached Upper ordinal");
  const auto *data = reinterpret_cast<const uint8_t *>(this + 1);
  UpperSlot value;
  std::memcpy(&value.slot, data + 8 * i, 8);
  value.end_char = data[8 * header.count + i];
  return value;
}

std::shared_ptr<const CachedUpperNode>
CachedUpperNode::make(Address address, const UpperNode &image, std::string_view prefix) {
  const auto n = image.header.count;
  art8::check(n == image.slots.size() && prefix.size() <= UINT16_MAX,
              "ART-RA cache snapshot geometry");
  auto out = allocate_object<CachedUpperNode>(9 * n + prefix.size());
  out->remote_address = address_key(address);
  out->header = image.header;
  out->prefix_len = prefix.size();
  auto *data = reinterpret_cast<uint8_t *>(out.get() + 1);
  for (unsigned i = 0; i < n; ++i) {
    std::memcpy(data + 8 * i, &image.slots[i].slot, 8);
    data[8 * n + i] = image.slots[i].end_char;
  }
  if (!prefix.empty())
    std::memcpy(data + 9 * n, prefix.data(), prefix.size());
  return out;
}

uint64_t CachedBaseMeta::observed_control() const {
  uint64_t value = 0;
  if (snapshot_bytes())
    std::memcpy(&value, this + 1, sizeof(value));
  return value;
}

ExtentMeta CachedBaseMeta::view(uint64_t control, std::span<const uint8_t> ds, Range range,
                                Kind codec) const {
  art8::check(!write_only(), "ART-RA write geometry cannot serve locator");
  const bool residual = locator_bytes & ResidualPosFlag;
  const size_t extra = residual ? 2 : 0, length = locator_bytes & LocatorLengthMask;
  uint16_t stride = 0;
  if (residual)
    std::memcpy(&stride, payload_data(), sizeof(stride));
  const auto *data = payload_data() + extra;
  const std::span<const uint8_t> locator(data, length);
  const unsigned n = locator.empty() ? unsigned(B != 0) : compact_codec::count(codec, locator);
  art8::check(n * unsigned(stride) <= B, "ART-RA cached residual POS geometry");
  const size_t bitmap = n >= 2 ? (B - n * stride + 63) / 64 : 0;
  const size_t anchors = n >= 2 ? 2 * ((n - 1) / 32) : 0;
  const bool mixed = ds.empty() && refined();
  const size_t prefix_bytes = extra + length + bitmap + anchors;
  const size_t at = refined() ? (prefix_bytes + 3) & ~size_t(3) : prefix_bytes;
  if (ds.empty() && (descriptor_count() || calibrated()))
    ds = {payload_data() + at,
          size_t(descriptor_count()) * entry_bytes() + (calibrated() ? DsCalibrationBytes : 0)};
  const size_t stored =
      at + descriptor_count() * entry_bytes() + (calibrated() ? DsCalibrationBytes : 0);
  auto *proof =
      has_obsolete_proof()
          ? reinterpret_cast<ObsoleteProof *>(const_cast<uint8_t *>(payload_data()) +
                                              ((sizeof(CachedBaseMeta) + stored + 7) & ~size_t(7)) -
                                              sizeof(CachedBaseMeta))
          : nullptr;
  return {control,
          ds,
          M,
          B,
          range,
          locator,
          {data + length, bitmap},
          {data + length + bitmap, anchors},
          n,
          calibrated(),
          mixed,
          length_ds(),
          proof,
          stride};
}

std::span<const uint8_t> CachedBaseMeta::calibration(Kind codec) const {
  if (!calibrated())
    return {};
  if (write_only())
    return {payload_data(), DsCalibrationBytes};
  return ds_calibration(view(0, {}, {}, codec));
}

size_t CachedBaseMeta::charge(Kind codec) const {
  constexpr size_t fixed = 24 + sizeof(CachedBaseMeta);
  if (write_only())
    return fixed + (calibrated() ? DsCalibrationBytes : 0);
  const auto meta = view(0, {}, {}, codec);
  const size_t prefix = meta.locator.size() + meta.pos_bytes();
  const size_t body = (refined() ? ((prefix + 3) & ~size_t(3)) : prefix) +
                      descriptor_count() * entry_bytes() + (calibrated() ? DsCalibrationBytes : 0);
  return has_obsolete_proof()
             ? 24 + ((sizeof(CachedBaseMeta) + body + 7) & ~size_t(7)) + sizeof(ObsoleteProof)
             : fixed + body + snapshot_bytes();
}

DsEntry CachedBaseMeta::entry(const ExtentMeta &meta, unsigned index) {
  const auto bytes = ds_directory(meta);
  art8::check(!meta.length_ds, "ART-RA offset accessor cannot decode length DS");
  art8::check(size_t(index + 1) * sizeof(DsEntry) <= bytes.size(), "ART-RA DS descriptor index");
  const auto *word = bytes.data() + index * sizeof(DsEntry);
  DsEntry out;
  if (meta.refined_ds) {
    art8::check(reinterpret_cast<uintptr_t>(word) % alignof(uint32_t) == 0,
                "ART-RA learned DS alignment");
    out.raw = std::atomic_ref<uint32_t>(*reinterpret_cast<uint32_t *>(const_cast<uint8_t *>(word)))
                  .load(std::memory_order_relaxed);
  } else
    std::memcpy(&out, word, sizeof(out));
  return out;
}

static bool can_cache_control(const ExtentMeta &meta, unsigned count, bool enabled) {
  return enabled && meta.length_ds && !meta.calibrated_ds &&
         Control::Legacy::state(meta.control) == ExtentState::Open &&
         Control::Legacy::generation(meta.control) != 0 &&
         (count == Control::Packed::count(meta.control) ||
          (count && std::getenv("DMINDEX_ART_RA_D2_TOTAL_MIB")));
}

size_t CachedBaseMeta::payload_bytes(const ExtentMeta &meta, bool cache_ds_prefix, bool refine,
                                     bool proof, bool cache_control) {
  const auto count = cache_ds_prefix ? published_ds_entries(meta) : 0;
  size_t bytes = meta.locator.size() + meta.pos_bytes();
  if (can_cache_control(meta, count, cache_control && cache_ds_prefix && !proof && !refine))
    bytes += sizeof(uint64_t);
  if (refine && count)
    bytes = (bytes + 3) & ~size_t(3);
  bytes += count * (meta.length_ds ? sizeof(LengthDsEntry) : sizeof(DsEntry)) +
           ds_calibration(meta).size();
  return proof ? ((sizeof(CachedBaseMeta) + bytes + 7) & ~size_t(7)) - sizeof(CachedBaseMeta) +
                     sizeof(ObsoleteProof)
               : bytes;
}

unsigned CachedBaseMeta::published_ds_entries(const ExtentMeta &meta) {
  const auto directory = ds_directory(meta);
  if (directory.empty())
    return 0;
  const auto count = Control::Packed::count(meta.control), tail = Control::tail(meta.control, true);
  if (meta.length_ds) {
    static const bool marked = [] {
      const char *x = std::getenv("DMINDEX_ART_RA_DS_FINGERPRINT");
      return x && std::string_view(x) == "new-key-bit";
    }();
    const bool side = bi_delta::side_tagged();
    const unsigned available = std::min<size_t>(count, directory.size() / sizeof(LengthDsEntry));
    unsigned offset = 0, left = 0, i = 0;
    const unsigned held = side ? bi_delta::left(meta.control) : 0;
    if (side && held > tail)
      return 0;
    for (; i < available; ++i) {
      LengthDsEntry d;
      std::memcpy(&d, directory.data() + i * sizeof(d), sizeof(d));
      const auto bytes = side ? d.side_record_bytes() : d.record_bytes(marked);
      if (!d.published(side) || bytes < Control::Packed::kMinRecordBytes || offset > tail ||
          bytes > tail - offset || (side && !bi_delta::valid_size(bytes)))
        break;
      if (side) {
        if (d.right()) {
          if (offset - left + bytes > tail - held)
            break;
        } else {
          if (left + bytes > held)
            break;
          left += bytes;
        }
      }
      offset += bytes;
    }
    if (i == count && (offset != tail || (side && left != held)))
      return 0;
    return i;
  }
  if (count > directory.size() / sizeof(DsEntry))
    return 0;
  unsigned previous = 0, i = 0;
  for (; i < count; ++i) {
    const auto entry = CachedBaseMeta::entry(meta, i);
    const auto offset = entry.offset();
    if (!entry.published() || offset + Control::Packed::kMinRecordBytes > tail ||
        (!i && offset != 0) || (i && offset < previous + Control::Packed::kMinRecordBytes))
      break;
    previous = offset;
  }
  return i;
}

std::shared_ptr<const CachedBaseMeta> CachedBaseMeta::make(const ExtentMeta &meta,
                                                           bool cache_ds_prefix, bool refine,
                                                           bool proof, bool cache_control) {
  art8::check(!proof || (!cache_ds_prefix && !refine && !meta.calibrated_ds && meta.length_ds),
              "ART-RA obsolete proof prototype requires fresh length directory");
  const unsigned ds_count = cache_ds_prefix ? published_ds_entries(meta) : 0;
  const bool mixed = refine && ds_count;
  art8::check(!mixed || (!meta.calibrated_ds && !meta.length_ds),
              "ART-RA learned labels require global projection");
  art8::check(!meta.refined_ds || mixed, "ART-RA learned labels cannot be decoded as raw MN words");
  const auto prefix = ds_directory(meta).first(
      ds_count * (meta.length_ds ? sizeof(LengthDsEntry) : sizeof(DsEntry)));
  const auto context = ds_calibration(meta);
  const bool snapshot =
      can_cache_control(meta, ds_count, cache_control && cache_ds_prefix && !proof && !refine);
  const auto size = payload_bytes(meta, cache_ds_prefix, refine, proof, cache_control);
  auto out = allocate_object<CachedBaseMeta>(size);
  out->M = meta.M;
  out->B = meta.B;
  out->locator_bytes = meta.locator.size() | (meta.pos_stride ? ResidualPosFlag : 0);
  out->ds_count = ds_count | (meta.calibrated_ds ? CalibrationFlag : 0) | (mixed ? RefineFlag : 0) |
                  (meta.length_ds ? LengthFlag : 0) | (proof ? ProofFlag : 0);
  if (snapshot) {
    std::memcpy(out->payload_data(), &meta.control, sizeof(meta.control));
    out->ds_count |= SnapshotFlag;
  }
  auto *next = out->payload_data();
  if (meta.pos_stride) {
    std::memcpy(next, &meta.pos_stride, 2);
    next += 2;
  }
  for (const auto bytes : {meta.locator, meta.bitmap, meta.anchors}) {
    if (!bytes.empty())
      std::memcpy(next, bytes.data(), bytes.size());
    next += bytes.size();
  }
  if (mixed) {
    const auto padding = (4 - (reinterpret_cast<uintptr_t>(next) % 4)) % 4;
    std::memset(next, 0, padding);
    next += padding;
    for (unsigned i = 0; i < ds_count; ++i) {
      const auto old = CachedBaseMeta::entry(meta, i);
      const uint32_t raw =
          meta.refined_ds ? old.raw : (old.raw & ~DsEntry::CodeMask) | coarse_code(old.code());
      std::construct_at(reinterpret_cast<uint32_t *>(next), raw);
      next += 4;
    }
  } else {
    if (!prefix.empty())
      std::memcpy(next, prefix.data(), prefix.size());
    next += prefix.size();
  }
  if (!context.empty())
    std::memcpy(next, context.data(), context.size());
  next += context.size();
  if (proof) {
    const size_t padding = (8 - reinterpret_cast<uintptr_t>(next) % 8) % 8;
    std::memset(next, 0, padding);
    next += padding;
    std::construct_at(reinterpret_cast<ObsoleteProof *>(next));
  }
  return out;
}

ReadCaches::ReadCaches(size_t upper_slots, size_t upper_bytes, size_t meta_slots, size_t meta_bytes,
                       Kind codec, bool reclaim, bool reuse_built_meta, bool read_refine,
                       unsigned meta_ways)
    : upper_slots_(upper_slots), upper_limit_(upper_bytes), meta_slots_(meta_slots),
      meta_limit_(meta_bytes), codec_(codec), meta_reclaim_(reclaim),
      reuse_built_meta_(reuse_built_meta), ds_read_refine_(read_refine),
      upper_(std::make_unique<UpperBucket[]>(upper_slots)),
      meta_(std::make_unique<BaseBucket[]>(meta_slots)),
      meta_set_locks_(std::make_unique<std::atomic_flag[]>((meta_slots + 7) / 8)) {
  for (size_t i = 0; i < (meta_slots + 7) / 8; ++i)
    meta_set_locks_[i].clear(std::memory_order_relaxed);
  configure_meta_ways_quiescent(meta_ways);
  if (meta_slots_ && meta_ways_ == 8 && std::getenv("DMINDEX_ART_RA_META_SECOND_CHANCE")) {
    const auto sets = (meta_slots_ + 7) / 8;
    const auto charge = sets * sizeof(std::atomic<uint8_t>);
    art8::check(meta_limit_ >= charge, "ART-RA second-chance metadata budget");
    meta_references_ = std::make_unique<std::atomic<uint8_t>[]>(sets);
    meta_limit_ -= charge;
  }
}
void ReadCaches::enable_d2_budget(size_t bytes) {
  art8::check(!d2_limit_ && !meta_charge() && !upper_charge() && !skip_meta_counter_ &&
                  !full_meta_resident_ && meta_slots_,
              "D2 requires cold budgeted cache");
  const auto bare = upper_table_bytes() + meta_table_bytes();
  if (upper_slots_ >= 8 && upper_slots_ % 8 == 0 &&
      bare + upper_slots_ / 8 * sizeof(std::atomic<uint64_t>) < bytes)
    upper_tags_ = std::make_unique<std::atomic<uint64_t>[]>(upper_slots_ / 8);
  const size_t fixed = upper_table_bytes() + meta_table_bytes();
  art8::check(fixed < bytes, "cache tables exceed CN budget");
  d2_limit_ = bytes;
  d2_used_.store(fixed);
  d2_peak_.store(fixed);
}

bool ReadCaches::reserve_total(size_t extra) {
  if (!extra || !d2_limit_)
    return true;
  auto n = d2_used_.load(std::memory_order_relaxed);
  do {
    if (n > d2_limit_ || extra > d2_limit_ - n)
      return false;
  } while (!d2_used_.compare_exchange_weak(n, n + extra, std::memory_order_relaxed));
  auto peak = d2_peak_.load(std::memory_order_relaxed);
  while (n + extra > peak &&
         !d2_peak_.compare_exchange_weak(peak, n + extra, std::memory_order_relaxed)) {
  }
  return true;
}

bool ReadCaches::charge_object(std::atomic<size_t> &used, size_t limit, size_t before,
                               size_t after) {
  if (before >= after)
    return true;
  if (!charge(used, limit, before, after))
    return false;
  if (reserve_total(after - before))
    return true;
  release(used, after, before);
  return false;
}
void ReadCaches::release_object(std::atomic<size_t> &used, size_t before, size_t after) {
  release(used, before, after);
  if (d2_limit_ && before > after)
    d2_used_.fetch_sub(before - after, std::memory_order_relaxed);
}

// One publisher per directory. Charge before visibility; retain the maximum
// allocated capacity of each bank until readers have left both revisions.
void ReadCaches::account_directory(unsigned slot, size_t bytes) {
  if (!d2_limit_)
    return;
  auto &prior = d2_directories_.at(slot);
  if (bytes <= prior)
    return;
  const size_t delta = bytes - prior;
  bool ok = reserve_total(delta);
  for (size_t pass = 0; !ok && pass < 4 * meta_slots_; pass += 32)
    ok = reclaim_meta(meta_slots_, 0, delta, nullptr, true) || reserve_total(delta);
  art8::check(ok, "D2 directory outside shared CN budget");
  prior = bytes;
}

void ReadCaches::refresh_prefix(Address a, const CachedBaseMeta *previous, const ExtentMeta &m) {
  if (!d2() || !previous || previous->write_only())
    return;
  auto fresh = CachedBaseMeta::make(m, true, false, false, true);
  if (fresh->descriptor_count() == previous->descriptor_count())
    return;
  install_meta(a, std::move(fresh), nullptr, nullptr, 0, previous);
}

void ReadCaches::configure_meta_ways_quiescent(unsigned ways) {
  art8::check((ways == 1 || ways == 8) && meta_charge() == 0 && !full_meta_resident_,
              "Meta ways require an empty quiescent cache");
  meta_ways_ = ways;
}
size_t ReadCaches::meta_table_bytes() const {
  const auto sets = (meta_slots_ + 7) / 8;
  return meta_slots_ * sizeof(BaseBucket) +
         sets * (sizeof(std::atomic_flag) + (meta_references_ ? sizeof(std::atomic<uint8_t>) : 0));
}

size_t ReadCaches::upper_index(std::string_view prefix) const {
  return std::hash<std::string_view>{}(prefix) % upper_slots_;
}

size_t ReadCaches::meta_index(uint64_t tag) const {
  return (tag ^ (tag >> 6) ^ (tag >> 23)) % meta_slots_;
}

void ReadCaches::ensure_positions() {
  if (!d2_limit_ || !ds_prefix_cache_ || !upper_slots_)
    return;
  // Only use spare capacity after accounting for the full route and Meta
  // budgets and their tables. Capacity never depends on the input keys.
  std::call_once(point_init_, [&] {
    const size_t fixed = upper_table_bytes() + meta_table_bytes();
    const size_t reserved = fixed + upper_limit_ + meta_limit_;
    if (reserved >= d2_limit_)
      return;
    const size_t sets = std::min(upper_slots_ / 2, (d2_limit_ - reserved) / sizeof(PositionSet));
    if (!sets)
      return;
    auto table = std::make_unique<PositionSet[]>(sets);
    if (!reserve_total(sets * sizeof(PositionSet)))
      return;
    positions_ = std::move(table);
    position_sets_ = sets;
  });
}
ReadCaches::Position ReadCaches::position(std::string_view key) {
  ensure_positions();
  if (!position_sets_)
    return {};
  const auto hash = std::hash<std::string_view>{}(key);
  auto &set = positions_[hash % position_sets_];
  if (set.busy.test_and_set(std::memory_order_acquire))
    return {};
  const auto way = set.find(uint32_t(hash >> 32));
  Position result{};
  if (way != PositionSet::None) {
    result = set.value[way];
    set.victim = way ^ 1u;
  }
  set.busy.clear(std::memory_order_release);
  return result;
}

void ReadCaches::remember_position(std::string_view key, Position value) {
  ensure_positions();
  if (!position_sets_)
    return;
  const auto hash = std::hash<std::string_view>{}(key);
  auto &set = positions_[hash % position_sets_];
  if (set.busy.test_and_set(std::memory_order_acquire))
    return;
  const auto tag = uint32_t(hash >> 32);
  auto way = set.find(tag);
  if (!value.bytes) {
    // Never evict a neighbour when an earlier hint has already been replaced.
    if (way != PositionSet::None) {
      set.value[way] = {};
      if (way == set.recent_write)
        set.recent_write = PositionSet::None;
    }
  } else {
    if (way == PositionSet::None) {
      if (!set.value[0].bytes)
        way = 0;
      else if (!set.value[1].bytes)
        way = 1;
      else if (!value.from_write && set.recent_write != PositionSet::None)
        way = set.recent_write ^ 1u;
      else
        way = set.victim;
    }
    set.value[way] = value;
    set.tag[way] = tag;
    set.victim = way ^ 1u;
    // A validated write loses from_write, not its replacement priority.
    if (value.from_write)
      set.recent_write = way;
  }
  set.busy.clear(std::memory_order_release);
}

bool ReadCaches::recent_growth(Address a) const {
  if (!position_sets_)
    return false;
  const auto h = (address_key(a) >> 6) * 0x9e3779b97f4a7c15ULL;
  return positions_[(h >> 33) % position_sets_].growth[(h >> 32) & 1].load(
             std::memory_order_relaxed) == uint16_t(h | 1);
}
void ReadCaches::observe_growth(Address a, bool active) {
  if (!position_sets_)
    return;
  const auto h = (address_key(a) >> 6) * 0x9e3779b97f4a7c15ULL;
  auto &flag = positions_[(h >> 33) % position_sets_].growth[(h >> 32) & 1];
  const auto tag = uint16_t(h | 1);
  const auto prior = flag.load(std::memory_order_relaxed);
  if (active && prior != tag)
    flag.store(tag, std::memory_order_relaxed);
  if (!active && prior == tag)
    flag.store(0, std::memory_order_relaxed);
}

namespace {
constexpr uint64_t UpperBusy = uint64_t(1) << 63;
unsigned route_tag(size_t hash) { return unsigned(1 + (hash >> 48) % 127); }
unsigned route_byte(uint64_t tags, unsigned i) { return unsigned(tags >> (8 * i)) & 127u; }
// A contended fill can be skipped. No guard or reference is held across I/O.
struct UpperUpdate {
  std::atomic<uint64_t> *set;
  uint64_t tags;
  explicit UpperUpdate(std::atomic<uint64_t> *s)
      : set(s), tags(s ? s->fetch_or(UpperBusy, std::memory_order_acq_rel) : 0) {}
  bool busy() const { return tags & UpperBusy; }
  void replace(unsigned i, unsigned tag) {
    tags = (tags & ~(uint64_t(127) << (i * 8))) | (uint64_t(tag) << (i * 8));
  }
  ~UpperUpdate() {
    if (set && !busy())
      set->store(tags, std::memory_order_release);
  }
};
} // namespace
ReadCaches::UpperPtr ReadCaches::upper(std::string_view prefix) const {
  if (!upper_slots_)
    return {};
  if (!upper_tags_) {
    auto value = upper_[upper_index(prefix)].load(std::memory_order_acquire);
    return value && value->prefix() == prefix ? value : UpperPtr{};
  }
  const auto hash = std::hash<std::string_view>{}(prefix);
  const auto base = (hash % upper_slots_) & ~size_t(7);
  const auto tags = upper_tags_[base / 8].load(std::memory_order_acquire);
  const auto tag = route_tag(hash);
  for (unsigned i = 0; i < 8; ++i) {
    if (route_byte(tags, i) != tag)
      continue;
    auto node = upper_[base + i].load(std::memory_order_acquire);
    if (node && node->prefix() == prefix)
      return node;
  }
  return {};
}

void ReadCaches::fill_upper(UpperPtr value) {
  if (!upper_slots_)
    return;
  const auto hash = std::hash<std::string_view>{}(value->prefix());
  const auto home = hash % upper_slots_, base = home & ~size_t(7);
  UpperUpdate update(upper_tags_ ? upper_tags_.get() + base / 8 : nullptr);
  if (update.busy())
    return;
  const auto tag = route_tag(hash);
  auto target = home;
  if (upper_tags_) {
    for (unsigned i = 0; i < 8; ++i) {
      const auto t = route_byte(update.tags, i);
      if (!t)
        target = base + i;
      if (t == tag) {
        auto existing = upper_[base + i].load(std::memory_order_acquire);
        if (existing && existing->prefix() == value->prefix())
          return;
      }
    }
  }
  auto &bucket = upper_[target];
  auto previous = bucket.load(std::memory_order_acquire);
  if (previous && previous->prefix() == value->prefix())
    return;
  const auto before = previous ? previous->charge() : 0;
  const auto after = value->charge();
  if (!charge_object(upper_used_, upper_limit_, before, after))
    return;
  auto longest = longest_.load(std::memory_order_relaxed);
  while (longest < value->prefix_len &&
         !longest_.compare_exchange_weak(longest, value->prefix_len, std::memory_order_relaxed)) {
  }
  if (bucket.compare_exchange_strong(previous, std::move(value), std::memory_order_acq_rel)) {
    update.replace(target - base, tag);
    release_object(upper_used_, before, after);
  } else
    release_object(upper_used_, after, before);
}

void ReadCaches::invalidate_upper(const UpperPtr &value) {
  if (!upper_slots_)
    return;
  const auto home = upper_index(value->prefix());
  const auto base = upper_tags_ ? home & ~size_t(7) : home;
  UpperUpdate update(upper_tags_ ? upper_tags_.get() + base / 8 : nullptr);
  if (update.busy())
    return;
  for (unsigned i = 0; i < (upper_tags_ ? 8u : 1u); ++i) {
    if (upper_[base + i].load(std::memory_order_acquire) != value)
      continue;
    auto expected = value;
    if (upper_[base + i].compare_exchange_strong(expected, {}, std::memory_order_acq_rel)) {
      update.replace(i, 0);
      release_object(upper_used_, value->charge(), 0);
    }
    return;
  }
}

ReadCaches::UpperPtr ReadCaches::refresh_upper_slot(const UpperPtr &value, size_t ordinal,
                                                    Slot slot) {
  if (!upper_slots_)
    return {};
  const auto home = upper_index(value->prefix());
  const auto base = upper_tags_ ? home & ~size_t(7) : home;
  const auto end = base + (upper_tags_ ? 8u : 1u);
  size_t index = base;
  while (index < end && upper_[index].load(std::memory_order_acquire) != value)
    ++index;
  if (index == end)
    return {};
  auto &bucket = upper_[index];
  const auto trailing = 9 * value->header.count + value->prefix_len;
  auto next = allocate_object<CachedUpperNode>(trailing);
  std::memcpy(next.get(), value.get(), sizeof(CachedUpperNode) + trailing);
  std::memcpy(reinterpret_cast<uint8_t *>(next.get() + 1) + 8 * ordinal, &slot, sizeof(slot));
  auto expected = value;
  if (bucket.compare_exchange_strong(expected, next, std::memory_order_acq_rel))
    return next;
  return {};
}

ReadCaches::MetaPtr ReadCaches::meta(Address address, MetaLookupStats *stats) const {
  auto value = write_geometry(address, stats);
  return value && !value->write_only() ? value : MetaPtr{};
}

ReadCaches::MetaPtr ReadCaches::write_geometry(Address address, MetaLookupStats *stats) const {
  using Clock = std::chrono::steady_clock;
  const bool sampled = stats && ((stats->lookups++ & 1023) == 0);
  const auto began = sampled ? Clock::now() : Clock::time_point{};
  const auto finish = [&](MetaPtr value, unsigned miss = 0) {
    if (stats) {
      if (sampled) {
        ++stats->lookup_samples;
        stats->lookup_ns +=
            std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - began).count();
      }
      if (value) {
        if (value->write_only())
          ++stats->geometry;
        else
          ++stats->hits;
      } else if (miss == 1)
        ++stats->conflict;
      else if (miss == 2)
        ++stats->busy;
      else
        ++stats->empty;
    }
    return value;
  };
  if (!meta_slots_)
    return finish({});
  const auto tag = address_key(address);
  if (full_meta_resident_) {
    auto index = meta_index(tag);
    for (size_t probe = 0; probe < meta_slots_; ++probe) {
      const auto &bucket = meta_[index];
      if (stats)
        ++stats->probes;
      const auto actual = bucket.tag.load(std::memory_order_relaxed);
      if (actual == tag)
        return finish(bucket.value.load(std::memory_order_acquire));
      if (!actual)
        return finish({});
      if (++index == meta_slots_)
        index = 0;
    }
    return finish({}, 1);
  }
  const auto home = meta_index(tag), base = (home / meta_ways_) * meta_ways_;
  const auto ways = std::min<size_t>(meta_ways_, meta_slots_ - base);
  bool empty = false, busy = false;
  for (size_t probe = 0; probe < ways; ++probe) {
    const auto index = base + (home - base + probe) % ways;
    const auto &bucket = meta_[index];
    if (stats)
      ++stats->probes;
    const auto v = bucket.version.load(std::memory_order_acquire);
    if (v & 1) {
      busy = true;
      continue;
    }
    const auto actual = bucket.tag.load(std::memory_order_acquire);
    if (actual != tag) {
      if (bucket.version.load(std::memory_order_acquire) != v)
        busy = true;
      else
        empty |= !actual;
      continue;
    }
    auto value = bucket.value.load(std::memory_order_acquire);
    if (bucket.version.load(std::memory_order_acquire) != v) {
      busy = true;
      continue;
    }
    if (meta_references_ && value && !value->write_only()) {
      auto &reference = meta_references_[index / 8];
      const auto bit = uint8_t(1u << (index % 8));
      if (!(reference.load(std::memory_order_relaxed) & bit))
        reference.fetch_or(bit, std::memory_order_relaxed);
    }
    return finish(std::move(value));
  }
  return finish({}, busy ? 2 : empty ? 0 : 1);
}

void ReadCaches::fill_meta(Address address, const ExtentMeta &meta, MetaFillStats *stats) {
  if (!meta_slots_)
    return;
  if (this->meta(address)) {
    if (stats)
      ++stats->already_present;
    return;
  }
  art8::check(!full_meta_resident_, "ART-RA full resident Meta missing during query");
  const auto payload =
      CachedBaseMeta::payload_bytes(meta, ds_prefix_cache_, ds_read_refine_, false, cache_control_);
  if (stats)
    ++stats->attempts;
  if (defer_meta_allocation_) {
    install_meta(address, {}, &meta, stats, payload);
    return;
  }
  auto fresh = CachedBaseMeta::make(meta, ds_prefix_cache_, ds_read_refine_, false, cache_control_);
  if (stats) {
    ++stats->allocations;
    stats->copied_bytes += payload;
  }
  install_meta(address, std::move(fresh), nullptr, stats, payload);
}

void ReadCaches::fill_built_meta(Address address, MetaPtr value, MetaFillStats *stats) {
  art8::check(value && !value->write_only(), "ART-RA generated full Meta");
  const auto bytes = value->charge(codec_) - 24 - sizeof(CachedBaseMeta);
  if (stats) {
    ++stats->attempts;
    ++stats->allocations;
    stats->copied_bytes += bytes;
  }
  install_meta(address, std::move(value), nullptr, stats, bytes);
}

void ReadCaches::fill_write_geometry(Address address, uint16_t M, uint16_t B, uint64_t control,
                                     std::span<const uint8_t> context) {
  art8::check(context.empty() || context.size() == DsCalibrationBytes,
              "ART-RA write calibration size");
  if (!meta_slots_)
    return;
  const auto previous = write_geometry(address);
  if (previous && (context.empty() || previous->calibrated()))
    return;
  auto meta = context.empty() ? std::make_shared<CachedBaseMeta>()
                              : allocate_object<CachedBaseMeta>(context.size());
  meta->M = M;
  meta->B = B;
  meta->locator_bytes = CachedBaseMeta::GeometryOnly;
  if (!context.empty()) {
    meta->ds_count |= CachedBaseMeta::CalibrationFlag;
    std::memcpy(meta->payload_data(), context.data(), context.size());
  }
  (void)control; // Geometry is immutable at this address; admission uses the live control.
  install_meta(address, std::move(meta));
}

size_t ReadCaches::erase_retired_meta(Address address) {
  if (!meta_slots_)
    return 0;
  const auto tag = address_key(address);
  const auto home = meta_index(tag);
  const auto base = (home / meta_ways_) * meta_ways_;
  const auto ways = std::min<size_t>(meta_ways_, meta_slots_ - base);
  for (size_t i = base; i < base + ways; ++i) {
    auto &slot = meta_[i];
    if (slot.tag.load(std::memory_order_acquire) != tag)
      continue;
    auto version = slot.version.load(std::memory_order_acquire);
    if ((version & 1) ||
        !slot.version.compare_exchange_strong(version, version + 1, std::memory_order_acq_rel))
      continue;
    size_t bytes = 0;
    if (slot.tag.load(std::memory_order_relaxed) == tag) {
      if (auto value = slot.value.exchange({}, std::memory_order_acq_rel)) {
        bytes = value->charge(codec_);
        if (!skip_meta_counter_)
          release_object(meta_used_, bytes, 0);
      }
      slot.tag.store(0, std::memory_order_release);
    }
    slot.version.store(version + 2, std::memory_order_release);
    if (bytes)
      return bytes;
  }
  return 0;
}

bool ReadCaches::reclaim_meta(size_t protected_index, size_t before, size_t after,
                              MetaFillStats *stats, bool directory) {
  // Cache eviction changes residency only. Existing readers retain shared_ptrs.
  // Never wait for a second bucket while holding the install bucket.
  if ((!directory && after > meta_limit_) || meta_slots_ < 2)
    return false;
  constexpr size_t ProbeLimit = 32;
  if (stats)
    ++stats->reclaim_calls;
  const auto start = meta_reclaim_cursor_.fetch_add(ProbeLimit, std::memory_order_relaxed);
  for (size_t probe = 0; probe < std::min(ProbeLimit, meta_slots_); ++probe) {
    const auto index = (start + probe) % meta_slots_;
    if (index == protected_index)
      continue;
    if (stats)
      ++stats->reclaim_probes;
    auto &victim = meta_[index];
    auto v = victim.version.load(std::memory_order_acquire);
    if (v & 1)
      continue;
    auto value = victim.value.load(std::memory_order_acquire);
    if (!value || value->write_only())
      continue;
    if (meta_references_) {
      auto &reference = meta_references_[index / 8];
      const auto bit = uint8_t(1u << (index % 8));
      if (reference.load(std::memory_order_relaxed) & bit) {
        reference.fetch_and(uint8_t(~bit), std::memory_order_relaxed);
        continue;
      }
    }
    if (!victim.version.compare_exchange_strong(v, v + 1, std::memory_order_acq_rel))
      continue;
    const auto bytes = value->charge(codec_);
    victim.value.store({}, std::memory_order_release);
    victim.tag.store(0, std::memory_order_release);
    release_object(meta_used_, bytes, 0);
    victim.version.store(v + 2, std::memory_order_release);
    if (stats) {
      ++stats->evicted_objects;
      stats->evicted_bytes += bytes;
    }
    if (directory ? reserve_total(after - before)
                  : charge_object(meta_used_, meta_limit_, before, after))
      return true;
  }
  return false;
}

void ReadCaches::install_meta(Address address, MetaPtr fresh, const ExtentMeta *pending,
                              MetaFillStats *stats, size_t payload_bytes,
                              const CachedBaseMeta *replace) {
  const auto tag = address_key(address);
  const auto home = meta_index(tag), base = (home / meta_ways_) * meta_ways_;
  const auto ways = std::min<size_t>(meta_ways_, meta_slots_ - base);
  struct SetGuard {
    std::atomic_flag *flag = nullptr;
    ~SetGuard() {
      if (flag)
        flag->clear(std::memory_order_release);
    }
  } guard;
  if (meta_ways_ > 1) {
    auto &lock = meta_set_locks_[base / 8];
    if (lock.test_and_set(std::memory_order_acquire)) {
      if (stats) {
        ++stats->busy;
        stats->discarded_bytes += fresh ? payload_bytes : 0;
      }
      return;
    }
    guard.flag = &lock;
  }
  size_t index = home, free_index = meta_slots_;
  bool matched = false;
  for (size_t probe = 0; probe < ways; ++probe) {
    const auto i = base + (home - base + probe) % ways;
    const auto &candidate = meta_[i];
    if (candidate.version.load(std::memory_order_acquire) & 1)
      continue;
    const auto actual = candidate.tag.load(std::memory_order_acquire);
    if (actual == tag) {
      index = i;
      matched = true;
      break;
    }
    if (!actual && free_index == meta_slots_)
      free_index = i;
  }
  if (replace && !matched)
    return;
  if (!matched && free_index < meta_slots_) {
    index = free_index;
  } else if (!matched && meta_references_ && meta_ways_ == 8) {
    auto &reference = meta_references_[base / 8];
    const auto mask = uint8_t((1u << ways) - 1);
    const auto bits = reference.load(std::memory_order_relaxed);
    const auto candidates = uint8_t(~bits & mask);
    if (candidates) {
      for (size_t i = 0; i < ways; ++i)
        if (candidates & (1u << i)) {
          index = base + i;
          break;
        }
    } else {
      reference.fetch_and(uint8_t(~mask), std::memory_order_relaxed);
    }
  }
  auto &bucket = meta_[index];
  auto v = bucket.version.load(std::memory_order_relaxed);
  if ((v & 1) || !bucket.version.compare_exchange_strong(v, v + 1, std::memory_order_acq_rel)) {
    if (stats) {
      ++stats->busy;
      stats->discarded_bytes += fresh ? payload_bytes : 0;
    }
    return;
  }

  const auto previous = bucket.value.load(std::memory_order_relaxed);
  if (replace && (previous.get() != replace || bucket.tag.load(std::memory_order_relaxed) != tag)) {
    bucket.version.store(v + 2, std::memory_order_release);
    return;
  }
  if (!replace && previous && bucket.tag.load(std::memory_order_relaxed) == tag &&
      (!previous->write_only() ||
       (fresh && fresh->write_only() && (!fresh->calibrated() || previous->calibrated())))) {
    if (stats) {
      ++stats->duplicates;
      stats->discarded_bytes += fresh ? payload_bytes : 0;
    }
    bucket.version.store(v + 2, std::memory_order_release);
    return;
  }
  const auto before = previous ? previous->charge(codec_) : 0;
  const auto after = pending ? 24 + sizeof(CachedBaseMeta) + payload_bytes : fresh->charge(codec_);
  // Both diagnostic modes compute the same object charges.
  if (meta_counter_control_)
    asm volatile("" : : "r"(before), "r"(after));
  bool admitted = skip_meta_counter_ || charge_object(meta_used_, meta_limit_, before, after);
  if (!admitted && meta_reclaim_ && (pending || !fresh->write_only()))
    admitted = reclaim_meta(index, before, after, stats);
  if (admitted) {
    if (pending) {
      try {
        fresh = CachedBaseMeta::make(*pending, ds_prefix_cache_, ds_read_refine_, false,
                                     cache_control_);
      } catch (...) {
        release_object(meta_used_, after, before);
        bucket.version.store(v + 2, std::memory_order_release);
        throw;
      }
      if (stats) {
        ++stats->allocations;
        stats->copied_bytes += payload_bytes;
      }
    }
    if (meta_references_ && !matched)
      meta_references_[index / 8].fetch_and(uint8_t(~(1u << (index % 8))),
                                            std::memory_order_relaxed);
    bucket.tag.store(tag, std::memory_order_release);
    bucket.value.store(std::move(fresh), std::memory_order_release);
    if (!skip_meta_counter_)
      release_object(meta_used_, before, after);
    if (stats)
      ++stats->admitted;
  } else if (stats) {
    ++stats->budget_rejects;
    stats->discarded_bytes += fresh ? payload_bytes : 0;
  }
  bucket.version.store(v + 2, std::memory_order_release);
  art8::check(!meta_counter_control_ || admitted, "ART-RA counter control capacity reject");
}

void ReadCaches::configure_meta_counter_control(bool enabled) {
  art8::check(meta_slots_ == 65536 && meta_charge() == 0,
              "ART-RA counter control requires the original empty 65536-slot table");
  // The slot code bounds wire Meta at 8KiB. A cache object owns a subset
  // of those bytes, plus the object itself and its control-block allowance.
  meta_limit_ = meta_slots_ * (8192 + sizeof(CachedBaseMeta) + 24);
  meta_counter_control_ = true;
  skip_meta_counter_ = !enabled;
}

void ReadCaches::configure_ds_prefix_cache(bool enabled, bool cache_control) {
  art8::check(meta_charge() == 0 && !full_meta_resident_,
              "ART-RA DS prefix policy requires quiescent empty cache");
  art8::check(!cache_control || enabled, "ART-RA Control observation requires a DS prefix cache");
  ds_prefix_cache_ = enabled;
  cache_control_ = cache_control || (enabled && d2_limit_);
}

void ReadCaches::configure_meta_admission_control(bool deferred) {
  art8::check(!meta_counter_control_ && meta_charge() == 0,
              "ART-RA admission control requires empty budgeted Meta cache");
  defer_meta_allocation_ = deferred;
}

void ReadCaches::begin_full_meta_preload() {
  art8::check(meta_slots_ && !meta_counter_control_ && meta_charge() == 0,
              "ART-RA full Meta preload requires an empty normal slot table");
  full_meta_resident_ = true;
}

void ReadCaches::preload_meta(Address address, const ExtentMeta &meta) {
  art8::check(full_meta_resident_, "ART-RA full Meta preload is not enabled");
  full_meta_control_bytes_ = ControlBytes + (ds_prefix_cache_ ? 0 : meta.ds.size());
  const auto tag = address_key(address);
  art8::check(tag != 0, "ART-RA preload zero address");
  auto index = meta_index(tag);
  for (size_t probe = 0; probe < meta_slots_; ++probe) {
    auto &bucket = meta_[index];
    const auto actual = bucket.tag.load(std::memory_order_relaxed);
    art8::check(actual != tag, "ART-RA preload repeated address");
    if (!actual) {
      auto value =
          CachedBaseMeta::make(meta, ds_prefix_cache_, ds_read_refine_, obsolete_proof_preload_);
      meta_used_.fetch_add(value->charge(codec_), std::memory_order_relaxed);
      bucket.value.store(std::move(value), std::memory_order_relaxed);
      bucket.tag.store(tag, std::memory_order_release);
      return;
    }
    if (++index == meta_slots_)
      index = 0;
  }
  throw std::runtime_error("ART-RA full Meta preload slot table is full");
}

ReadCaches::UpperMemory ReadCaches::audit_upper_quiescent() const {
  UpperMemory result;
  result.table_bytes = upper_table_bytes();
  for (size_t i = 0; i < upper_slots_; ++i) {
    if (auto value = upper_[i].load(std::memory_order_relaxed)) {
      ++result.objects;
      result.child_slots += value->header.count;
      result.prefix_bytes += value->prefix_len;
      result.resident_charge += value->charge();
    }
  }
  return result;
}

std::pair<size_t, size_t> ReadCaches::audit_meta_quiescent() const {
  size_t count = 0, bytes = 0;
  for (size_t i = 0; i < meta_slots_; ++i) {
    if (auto value = meta_[i].value.load(std::memory_order_relaxed)) {
      ++count;
      bytes += value->charge(codec_);
    }
  }
  return {count, bytes};
}

ReadCaches::MetaMemoryFields ReadCaches::audit_meta_fields_quiescent() const {
  MetaMemoryFields out;
  for (size_t i = 0; i < meta_slots_; ++i)
    if (auto value = meta_[i].value.load(std::memory_order_relaxed)) {
      ++out.objects;
      out.object_header += sizeof(CachedBaseMeta) + value->snapshot_bytes();
      out.tag_and_reference += 24;
      out.calibration += value->calibrated() ? DsCalibrationBytes : 0;
      out.obsolete_proof += value->has_obsolete_proof() ? sizeof(ObsoleteProof) : 0;
      if (value->write_only())
        ++out.geometry_objects;
      else {
        ++out.full_objects;
        const auto meta = value->view(0, {}, {}, codec_);
        out.locator += meta.locator.size();
        out.bitmap += meta.bitmap.size();
        out.anchors += meta.anchors.size();
        out.ds += value->descriptor_count() * value->entry_bytes();
      }
      out.charge += value->charge(codec_);
    }
  const auto fields = out.object_header + out.tag_and_reference + out.calibration + out.locator +
                      out.bitmap + out.anchors + out.ds + out.obsolete_proof;
  art8::check(fields <= out.charge, "ART-RA Meta field charges exceed resident total");
  out.padding = out.charge - fields;
  return out;
}

void ReadCaches::clear_quiescent() {
  if (upper_tags_)
    for (size_t i = 0; i < upper_slots_ / 8; ++i)
      upper_tags_[i].store(0, std::memory_order_relaxed);
  longest_.store(0, std::memory_order_relaxed);
  for (size_t i = 0; i < position_sets_; ++i) {
    auto &set = positions_[i];
    for (unsigned way = 0; way < 2; ++way) {
      set.value[way] = {};
      set.growth[way].store(0, std::memory_order_relaxed);
    }
    set.victim = 0;
    set.recent_write = PositionSet::None;
  }
  for (size_t i = 0; i < upper_slots_; ++i)
    upper_[i].store({}, std::memory_order_relaxed);
  for (size_t i = 0; i < meta_slots_; ++i) {
    meta_[i].value.store({}, std::memory_order_relaxed);
    meta_[i].tag.store(0, std::memory_order_relaxed);
    meta_[i].version.store(0, std::memory_order_relaxed);
  }
  if (meta_references_)
    for (size_t i = 0; i < (meta_slots_ + 7) / 8; ++i)
      meta_references_[i].store(0, std::memory_order_relaxed);
  full_meta_resident_ = false;
  if (d2_limit_)
    d2_used_.store(position_bytes() + upper_table_bytes() + meta_table_bytes() +
                   d2_directories_[0] + d2_directories_[1] + d2_directories_[2]);
  upper_used_.store(0, std::memory_order_relaxed);
  meta_used_.store(0, std::memory_order_relaxed);
  meta_reclaim_cursor_.store(0, std::memory_order_relaxed);
}

} // namespace index_bench::art_ra
