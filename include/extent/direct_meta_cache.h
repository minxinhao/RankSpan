#pragma once
#include "tree_extent_wire.h"
#include "locator/li_native.h"
#include "locator/compact_native.h"
#include "routing/owner_range.h"
#include <atomic>
#include <memory>
#include <thread>
#include <ostream>
#include <unordered_map>
namespace index_bench::tree_extent {
struct TightGroup {
  std::optional<std::string_view> pivot;
  uint16_t payload_offset, payload_bytes, record_count;
};
// Own the unchanged MN directory bytes. No vector<LocalGroup> or per-pivot strings.
struct AuthorityMetaBlob;
struct TightMetaBlob {
  r_addr address;
  uint32_t generation;
  ExtentHeader geometry;
  Bytes wire;
  enum class Kind : uint8_t { FullMeta, WriteContext, RangeAuthority, UpperNodeAuthority };
  Kind kind = Kind::FullMeta;
  bool has_authority = false;
  uint64_t write_epoch = 0, write_version = 0;
  bool full_meta() const noexcept { return kind == Kind::FullMeta; }
  bool write_only() const noexcept { return kind == Kind::WriteContext; }
  const std::optional<sibling_range::Owner> &range_owner() const noexcept;
  uint64_t authority_epoch() const noexcept;
  uint8_t authority_origin() const noexcept;
  size_t authority_heap_bytes() const noexcept;
  size_t object_bytes() const noexcept;
  static TightMetaBlob *create_raw(r_addr, const ExtentHeader &, Bytes,
                                   std::optional<sibling_range::Owner> = {}, uint64_t = 0,
                                   uint8_t = 0);
  static std::shared_ptr<TightMetaBlob> create(r_addr, const ExtentHeader &, Bytes,
                                               std::optional<sibling_range::Owner> = {},
                                               uint64_t = 0, uint8_t = 0);
  static void destroy(const TightMetaBlob *) noexcept;
  TightMetaBlob(r_addr a, const ExtentHeader &h, Bytes b)
      : address(a), generation(Control::generation(h.reserve_control)), geometry(h),
        wire(std::move(b)) {}
  bool is_li() const { return geometry.reserved == li_native::Flag; }
  bool is_compact_native() const { return compact_native::flagged(geometry); }
  bool is_encoded() const { return is_li() || is_compact_native(); }
  size_t charge() const {
    return object_bytes() + wire.capacity() + authority_heap_bytes() + (write_only() ? 96 : 32);
  } // requested bytes + conservative shared_ptr control allowance
  std::optional<std::string_view> bound(KeyRef r) const {
    if (!r.offset) {
      require(!r.bytes, "tight null key ref");
      return std::nullopt;
    }
    if (write_only()) {
      KeyRef local{};
      if (r.offset == geometry.low_fence.offset && r.bytes == geometry.low_fence.bytes)
        std::memcpy(&local, wire.data(), sizeof(local));
      else {
        require(r.offset == geometry.high_fence.offset && r.bytes == geometry.high_fence.bytes,
                "write owner KeyRef identity");
        std::memcpy(&local, wire.data() + sizeof(KeyRef), sizeof(local));
      }
      require(local.offset >= 2 * sizeof(KeyRef) && local.offset <= wire.size() &&
                  local.bytes <= wire.size() - local.offset,
              "write owner local bounds");
      return std::string_view(reinterpret_cast<const char *>(wire.data() + local.offset),
                              local.bytes);
    }
    const size_t begin = extent_cold_owner(geometry) ? 48
                         : is_encoded()              ? 64
                                                     : geometry.group_dir_offset +
                                              sizeof(GroupDirEntry) * size_t(geometry.group_count);
    require(r.offset >= begin && r.offset <= wire.size() && r.bytes <= wire.size() - r.offset &&
                (!is_encoded() || r.offset + r.bytes <= geometry.group_dir_offset),
            "tight pivot bounds");
    return std::string_view(reinterpret_cast<const char *>(wire.data() + r.offset), r.bytes);
  }
  TightGroup group(size_t i) const {
    require(full_meta(), "partial context is not query metadata");
    require(!is_encoded(), "encoded locator cannot use raw group view");
    require(i < geometry.group_count, "tight group index");
    GroupDirEntry d;
    std::memcpy(&d, wire.data() + geometry.group_dir_offset + i * sizeof(d), sizeof(d));
    return {bound(d.pivot), d.payload_offset, d.payload_bytes, d.record_count};
  }
  size_t predecessor(std::string_view key) const {
    require(full_meta(), "partial context has no query locator");
    if (extent_upper_range_hot(geometry)) {
      require(range_owner() && range_owner()->contains(key) && geometry.group_count == 1,
              "Upper-range tiny predecessor authority");
      return 0;
    }
    auto lo = bound(geometry.low_fence), hi = bound(geometry.high_fence);
    require(geometry.group_count && (!lo || key >= *lo) && (!hi || key < *hi),
            "tight predecessor outside owner");
    size_t l = 0, r = geometry.group_count;
    while (l < r) {
      auto m = l + (r - l) / 2;
      auto p = group(m).pivot;
      if (p && key < *p)
        r = m;
      else
        l = m + 1;
    }
    require(l > 0, "tight predecessor missing");
    return l - 1;
  }
  void validate() const {
    require(full_meta(), "partial context is not full query metadata");
    if (is_compact_native()) {
      compact_native::View(geometry, wire).validate();
      return;
    }
    if (is_li()) {
      li_native::View(geometry, wire).validate();
      return;
    }
    require(wire.size() >= geometry.index_bytes &&
                geometry.index_bytes >= extent_fixed_header_bytes(geometry) +
                                            uint64_t(geometry.group_count) * sizeof(GroupDirEntry),
            "tight directory bounds");
    auto low = bound(geometry.low_fence), high = bound(geometry.high_fence), prev = low;
    require(!low || !high || *low < *high, "tight owner order");
    uint64_t cursor = geometry.base_offset;
    for (size_t i = 0; i < geometry.group_count; ++i) {
      auto g = group(i);
      require(i ? (g.pivot && (!prev || *prev < *g.pivot)) : g.pivot == low, "tight pivot order");
      require(!g.pivot || !high || *g.pivot < *high, "tight owner high");
      require(g.payload_offset == cursor && cursor % 8 == 0 && g.payload_bytes % 8 == 0 &&
                  bool(g.record_count) == bool(g.payload_bytes) &&
                  uint64_t(g.record_count) * 16 <= g.payload_bytes &&
                  (g.record_count || (geometry.group_count == 1 && !geometry.base_bytes)),
              "tight group geometry");
      cursor += g.payload_bytes;
      require(cursor <= uint64_t(geometry.base_offset) + geometry.base_bytes, "tight Base bounds");
      prev = g.pivot;
    }
    require(cursor == uint64_t(geometry.base_offset) + geometry.base_bytes, "tight Base coverage");
  }
};
// Owner-free experiments carry their authority in a distinct allocation.
// Normal cold-Owner metadata has no extension pointer or virtual destructor.
struct AuthorityMetaBlob final : TightMetaBlob {
  std::optional<sibling_range::Owner> owner;
  uint64_t epoch;
  uint8_t origin;
  AuthorityMetaBlob(r_addr a, const ExtentHeader &h, Bytes b, sibling_range::Owner o, uint64_t e,
                    uint8_t v)
      : TightMetaBlob(a, h, std::move(b)), owner(std::move(o)), epoch(e), origin(v) {
    require(v >= 1 && v <= 4, "range authority source");
    has_authority = true;
  }
};
static_assert(sizeof(TightMetaBlob) == 128, "ordinary metadata object size");
inline const std::optional<sibling_range::Owner> &TightMetaBlob::range_owner() const noexcept {
  static const std::optional<sibling_range::Owner> none;
  return has_authority ? static_cast<const AuthorityMetaBlob *>(this)->owner : none;
}
inline uint64_t TightMetaBlob::authority_epoch() const noexcept {
  return has_authority ? static_cast<const AuthorityMetaBlob *>(this)->epoch : 0;
}
inline uint8_t TightMetaBlob::authority_origin() const noexcept {
  return has_authority ? static_cast<const AuthorityMetaBlob *>(this)->origin : 0;
}
inline size_t TightMetaBlob::object_bytes() const noexcept {
  return has_authority ? sizeof(AuthorityMetaBlob) : sizeof(TightMetaBlob);
}
inline size_t TightMetaBlob::authority_heap_bytes() const noexcept {
  if (!range_owner())
    return 0;
  auto &v = range_owner()->prefix;
  auto p = reinterpret_cast<uintptr_t>(v.data()), b = reinterpret_cast<uintptr_t>(&v);
  return p >= b && p < b + sizeof(v) ? 0 : v.capacity() + 1;
}
inline TightMetaBlob *TightMetaBlob::create_raw(r_addr a, const ExtentHeader &h, Bytes b,
                                                std::optional<sibling_range::Owner> o, uint64_t e,
                                                uint8_t v) {
  if (o)
    return new AuthorityMetaBlob(a, h, std::move(b), std::move(*o), e, v);
  return new TightMetaBlob(a, h, std::move(b));
}
inline std::shared_ptr<TightMetaBlob> TightMetaBlob::create(r_addr a, const ExtentHeader &h,
                                                            Bytes b,
                                                            std::optional<sibling_range::Owner> o,
                                                            uint64_t e, uint8_t v) {
  if (o)
    return std::make_shared<AuthorityMetaBlob>(a, h, std::move(b), std::move(*o), e, v);
  return std::make_shared<TightMetaBlob>(a, h, std::move(b));
}
inline void TightMetaBlob::destroy(const TightMetaBlob *p) noexcept {
  if (p->has_authority)
    delete static_cast<const AuthorityMetaBlob *>(p);
  else
    delete p;
}
struct MetaGroupsView {
  const ExtentIndex *expanded = nullptr;
  const TightMetaBlob *tight = nullptr;
  size_t size() const { return tight ? tight->geometry.group_count : expanded->groups.size(); }
  bool empty() const { return size() == 0; }
  TightGroup operator[](size_t i) const {
    if (tight)
      return tight->group(i);
    auto &g = expanded->groups[i];
    return {g.pivot ? std::optional<std::string_view>(*g.pivot) : std::nullopt, g.payload_offset,
            g.payload_bytes, g.record_count};
  }
};
struct MetaDirectoryView {
  MetaGroupsView groups;
  size_t predecessor(std::string_view key) const {
    return groups.tight ? groups.tight->predecessor(key) : groups.expanded->predecessor(key);
  }
};
// The source bound includes the first overflow and original in-flight
// Header-based reservations; it is not an additional cache-sized allowance.
struct WriteReserveBound {
  uint64_t tail_max = 0, count_max = 0;
};
inline WriteReserveBound validate_write_reserve_bound(uint32_t sources, uint32_t record_max,
                                                      uint32_t capacity, bool ds) {
  require(sources && sources <= ds12::Control::kMaxSources && record_max && record_max % 8 == 0 &&
              record_max <= capacity && capacity <= 4096,
          "write context source/record/capacity bound");
  WriteReserveBound b{uint64_t(capacity) + uint64_t(sources) * record_max,
                      uint64_t(capacity) / ds12::Control::kMinRecordBytes + sources};
  require(b.tail_max <= (ds ? ds12::Control::kTailMask : Control::kTailMask),
          "write context rejected FAA tail bound");
  if (ds) {
    require(record_max >= ds12::Control::kMinRecordBytes &&
                b.count_max <= ds12::Control::kCountMask,
            "write context rejected FAA count bound");
  }
  return b;
}
// Two logical sizing parameters: budget / estimated meta bytes determines slots.
// Slots, heap overhead, retained readers and RDMA workspace are outside this
// logical budget. Variable wire sizes do not imply a physical memory hard cap.
class DirectMetaCache {
  using Ptr = std::shared_ptr<const TightMetaBlob>;
  struct Slot {
    std::atomic<uint64_t> tag{0};
    std::atomic<Ptr> blob;
    std::atomic<uint64_t> version{0};
  };
  static_assert(sizeof(Slot) == 32, "meta slot charge must remain explicit");
  struct WriteAccounting {
    std::atomic<uint64_t> live_bytes{0}, live_objects{0};
  };
  static inline std::atomic<uint64_t> next_epoch_id_{1};
  static uint64_t fresh_epoch_id() {
    auto e = next_epoch_id_.load(std::memory_order_relaxed);
    for (;;) {
      auto next = checked_epoch_next(e);
      if (next_epoch_id_.compare_exchange_weak(e, next, std::memory_order_relaxed))
        return e;
    }
  }
  std::shared_ptr<WriteAccounting> write_account_{};
  std::atomic<uint64_t> epoch_{fresh_epoch_id()};
  struct FullState {
    std::unordered_map<uint64_t, Ptr> entries;
    bool sealed = false;
  };
  std::unique_ptr<FullState> full_;
  uint64_t nominal_hint_ = 0, estimate_ = 0, count_ = 0;
  bool logical_ = true;
  std::unique_ptr<Slot[]> slots_;
  std::atomic<uint64_t> collision_evictions_{0};
  std::array<std::atomic<uint64_t>, 4> evicted_kind_{};
  static uint64_t mix(uint64_t x) {
    x ^= x >> 30;
    x *= 0xbf58476d1ce4e5b9ULL;
    x ^= x >> 27;
    x *= 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
  }
  // Compatibility for historical model fixtures without a size estimate.
  static uint64_t legacy_count(uint64_t hint) {
    constexpr uint64_t legacy_object_bytes = 72;
    if (hint < legacy_object_bytes + sizeof(Slot) * 4 + 256)
      return 0;
    return std::bit_floor((hint - legacy_object_bytes) / (sizeof(Slot) * 4));
  }
  static uint64_t estimated_count(uint64_t budget, uint64_t estimate) {
    require(estimate <= UINT64_MAX - sizeof(Slot), "meta estimate overflow");
    return budget <= sizeof(DirectMetaCache)
               ? 0
               : (budget - sizeof(DirectMetaCache)) / (sizeof(Slot) + estimate);
  }
  size_t slot_index(uint64_t tag) const {
    return estimate_ ? mix(tag) % count_ : mix(tag) & (count_ - 1);
  }
  static uint64_t lock(Slot &s) {
    auto v = s.version.load(std::memory_order_acquire);
    for (;;) {
      if (v & 1) {
        std::this_thread::yield();
        v = s.version.load(std::memory_order_acquire);
        continue;
      }
      checked_version_next(v);
      if (s.version.compare_exchange_weak(v, v | 1, std::memory_order_acquire,
                                          std::memory_order_relaxed))
        return v;
    }
  }
  static void unlock(Slot &s, uint64_t v) { s.version.store(v + 2, std::memory_order_release); }
  void next_epoch_quiescent() { epoch_.store(fresh_epoch_id(), std::memory_order_release); }

public:
  // Trailing arguments retain source compatibility with retired quota fixtures;
  // concurrency/read sizes no longer affect logical cache capacity.
  explicit DirectMetaCache(uint64_t budget, uint64_t estimated_meta_bytes = 0,
                           bool logical_budget = true, uint64_t = 64, uint64_t = 32768)
      : nominal_hint_(budget), estimate_(estimated_meta_bytes),
        count_(estimate_
                   ? (logical_budget ? budget / estimate_ : estimated_count(budget, estimate_))
                   : legacy_count(budget)),
        logical_(logical_budget) {
    require(count_ <= SIZE_MAX / sizeof(Slot), "meta slot table overflow");
    slots_ = count_ ? std::make_unique<Slot[]>(count_) : nullptr;
  }
  bool full_resident() const noexcept { return bool(full_); }
  void begin_full_quiescent(size_t reserve = 0) {
    clear_quiescent();
    slots_.reset();
    count_ = 0;
    full_ = std::make_unique<FullState>();
    full_->entries.reserve(reserve);
  }
  void seal_full_quiescent() {
    require(bool(full_), "full meta mode");
    full_->sealed = true;
  }
  size_t full_size() const noexcept { return full_ ? full_->entries.size() : 0; }
  bool full_sealed() const noexcept { return full_ && full_->sealed; }
  Ptr lookup(r_addr a, uint32_t gen = 0) const noexcept {
    if (full_) {
      auto i = full_->entries.find(addr_raw(a));
      if (i == full_->entries.end() || (gen && i->second->generation != gen))
        return {};
      return i->second;
    }
    if (!count_)
      return {};
    auto tag = addr_raw(a);
    auto &s = slots_[slot_index(tag)];
    if (s.tag.load(std::memory_order_acquire) != tag)
      return {};
    auto p = s.blob.load(std::memory_order_acquire);
    if (!p || !p->full_meta() || p->address != a || (gen && p->generation != gen))
      return {};
    return p;
  }
  Ptr publish(Ptr p) {
    require(!p || p->full_meta(), "partial context requires typed admission");
    if (full_) {
      require(bool(p), "full meta null");
      auto tag = addr_raw(p->address);
      auto i = full_->entries.find(tag);
      if (i != full_->entries.end() && i->second->generation == p->generation)
        return i->second;
      require(!full_->sealed, "full resident miss/new generation during sealed phase");
      full_->entries[tag] = p;
      return p;
    }
    if (!p || !count_)
      return p;
    auto tag = addr_raw(p->address);
    auto &s = slots_[slot_index(tag)];
    auto version = lock(s);
    auto old = s.blob.load(std::memory_order_acquire);
    if (old && old->full_meta() && old->address == p->address && old->generation >= p->generation) {
      unlock(s, version);
      return old->generation == p->generation ? old : p;
    }
    s.blob.store(p, std::memory_order_release);
    s.tag.store(tag, std::memory_order_release);
    unlock(s, version);
    if (old && old != p) {
      collision_evictions_.fetch_add(1, std::memory_order_relaxed);
      evicted_kind_[size_t(old->kind)].fetch_add(1, std::memory_order_relaxed);
    }
    return p;
  }
  void invalidate(const Ptr &p) {
    if (full_) {
      require(!full_->sealed, "full resident invalidation during immutable phase");
      auto i = full_->entries.find(addr_raw(p->address));
      if (i != full_->entries.end() && i->second == p)
        full_->entries.erase(i);
      return;
    }
    if (!p || !count_)
      return;
    auto &s = slots_[slot_index(addr_raw(p->address))];
    auto version = lock(s);
    auto old = s.blob.load(std::memory_order_acquire);
    if (old == p) {
      s.blob.store({}, std::memory_order_release);
      s.tag.store(0, std::memory_order_release);
    }
    unlock(s, version);
  }
  void clear_quiescent() {
    next_epoch_quiescent();
    if (full_) {
      full_->entries.clear();
      full_->sealed = false;
      return;
    }
    for (size_t i = 0; i < count_; ++i) {
      slots_[i].blob.store({}, std::memory_order_relaxed);
      slots_[i].tag.store(0, std::memory_order_relaxed);
      slots_[i].version.store(0, std::memory_order_relaxed);
    }
  }
  uint64_t estimated_reserved_bytes() const {
    return logical_ && estimate_ ? count_ * estimate_
                                 : sizeof(*this) + count_ * (sizeof(Slot) + estimate_);
  }
  void reconfigure_quiescent(uint64_t estimate) {
    require(!full_, "full resident cache has no slot calibration");
    require(logical_ && estimate > 0, "cache calibration policy");
    auto count = nominal_hint_ / estimate;
    require(count <= SIZE_MAX / sizeof(Slot), "meta slot table overflow");
    auto slots = count ? std::make_unique<Slot[]>(count) : nullptr;
    next_epoch_quiescent();
    slots_.swap(slots);
    estimate_ = estimate;
    count_ = count;
  }
  struct WriteObservation {
    r_addr address{};
    uint64_t epoch = 0, version = 0;
    bool valid = false;
  };
  struct WriteReject {
    bool epoch_valid = false, removed = false, collision_preserved = false;
  };
  static uint64_t checked_version_next(uint64_t v) {
    require(!(v & 1) && v <= UINT64_MAX - 3, "meta slot version exhaustion");
    return v + 2;
  }
  static uint64_t checked_epoch_next(uint64_t e) {
    require(e != UINT64_MAX, "meta table epoch exhaustion");
    return e + 1;
  }
  static constexpr size_t slot_size_bytes() { return sizeof(Slot); }
  uint64_t table_epoch() const noexcept { return epoch_.load(std::memory_order_acquire); }
  void enable_write_contexts_quiescent() {
    require(!full_, "write contexts require writable fixed-slot cache");
    if (!write_account_)
      write_account_ = std::make_shared<WriteAccounting>();
  }
  uint64_t write_account_bytes() const noexcept {
    return write_account_ ? sizeof(WriteAccounting) + 32 : 0;
  }
  uint64_t write_charge_limit() const noexcept {
    if (!write_account_ || !count_ || nominal_hint_ <= write_account_bytes())
      return 0;
    auto limit = (nominal_hint_ - write_account_bytes()) / count_;
    return estimate_ ? std::min<uint64_t>(estimate_, limit) : limit;
  }
  WriteObservation observe_write(r_addr a) const noexcept {
    if (full_ || !count_ || !write_account_)
      return {};
    auto e = table_epoch();
    auto &s = slots_[slot_index(addr_raw(a))];
    auto v = s.version.load(std::memory_order_acquire);
    if ((v & 1) || e != table_epoch())
      return {};
    return {a, e, v, true};
  }
  Ptr lookup_write(r_addr a) const noexcept {
    if (full_ || !count_ || !write_account_)
      return {};
    auto e = table_epoch();
    auto &s = slots_[slot_index(addr_raw(a))];
    auto v = s.version.load(std::memory_order_acquire);
    if (v & 1)
      return {};
    if (s.tag.load(std::memory_order_acquire) != addr_raw(a))
      return {};
    auto p = s.blob.load(std::memory_order_acquire);
    if (s.version.load(std::memory_order_acquire) != v || e != table_epoch() || !p ||
        !p->write_only() || p->write_epoch != e || p->address != a)
      return {};
    return p;
  }
  Ptr lookup_authority(r_addr a) const noexcept {
    const auto e = table_epoch();
    Ptr p;
    if (full_) {
      auto i = full_->entries.find(addr_raw(a));
      if (i != full_->entries.end())
        p = i->second;
    } else if (count_) {
      auto &s = slots_[slot_index(addr_raw(a))];
      auto v = s.version.load(std::memory_order_acquire);
      if (v & 1)
        return {};
      if (s.tag.load(std::memory_order_acquire) != addr_raw(a))
        return {};
      p = s.blob.load(std::memory_order_acquire);
      if (s.version.load(std::memory_order_acquire) != v)
        return {};
    }
    if (!p || p->kind == TightMetaBlob::Kind::UpperNodeAuthority || p->address != a ||
        !p->range_owner() || p->authority_origin() < 1 || p->authority_origin() > 4 ||
        p->authority_epoch() != e || table_epoch() != e)
      return {};
    return p;
  }
  Ptr lookup_node_authority(r_addr a, uint64_t identity) const noexcept {
    if (full_ || !count_)
      return {};
    const auto e = table_epoch();
    auto &s = slots_[slot_index(addr_raw(a))];
    auto v = s.version.load(std::memory_order_acquire);
    if (v & 1 || s.tag.load(std::memory_order_acquire) != addr_raw(a))
      return {};
    auto p = s.blob.load(std::memory_order_acquire);
    if (s.version.load(std::memory_order_acquire) != v || e != table_epoch() || !p ||
        p->kind != TightMetaBlob::Kind::UpperNodeAuthority || p->address != a ||
        p->write_version != identity || p->authority_epoch() != e || !p->range_owner())
      return {};
    return p;
  }
  bool admit_node_authority(r_addr a, uint64_t identity, std::string prefix, uint8_t origin) {
    require(origin == 1 || origin == 2, "Upper prefix certificate source");
    if (full_ || !count_)
      return false;
    // Existing Upper writers allocate a fresh address whenever partial/prefix
    // changes (Topology::mutate); in-place append touches slots/count/revision only.
    // Retirement is permanent and is checked on every local certificate use.
    ExtentHeader h;
    auto p = TightMetaBlob::create(a, h, Bytes{},
                                   sibling_range::Owner{std::move(prefix), 0, 256, false, true},
                                   table_epoch(), origin);
    p->kind = TightMetaBlob::Kind::UpperNodeAuthority;
    p->write_version = identity; // typed union: node identity, never a write-admission version
    if (p->charge() > (estimate_ ? estimate_ : nominal_hint_ / count_))
      return false;
    auto &s = slots_[slot_index(addr_raw(a))];
    auto v = lock(s);
    if (p->authority_epoch() != table_epoch()) {
      unlock(s, v);
      return false;
    }
    auto old = s.blob.load(std::memory_order_acquire);
    if (old && old->kind == p->kind && old->address == a && old->write_version == identity &&
        old->authority_epoch() == p->authority_epoch() &&
        old->range_owner()->prefix == p->range_owner()->prefix) {
      unlock(s, v);
      return true;
    }
    s.blob.store(p, std::memory_order_release);
    s.tag.store(addr_raw(a), std::memory_order_release);
    unlock(s, v);
    if (old) {
      collision_evictions_.fetch_add(1, std::memory_order_relaxed);
      evicted_kind_[size_t(old->kind)].fetch_add(1, std::memory_order_relaxed);
    }
    return true;
  }
  bool inherit_range(r_addr a, const ExtentHeader &h, const sibling_range::Owner &o) {
    if (full_ || !count_ || !extent_upper_range_hot(h))
      return false;
    o.validate();
    auto p = TightMetaBlob::create(a, h, Bytes{}, o, table_epoch(), 3);
    p->kind = TightMetaBlob::Kind::RangeAuthority;
    p->geometry.reserve_control = 0;
    p->geometry.next_or_redirect = {};
    p->geometry.sealed_reservation_end = UINT64_MAX;
    if (p->charge() > (estimate_ ? estimate_ : nominal_hint_ / count_))
      return false;
    auto &s = slots_[slot_index(addr_raw(a))];
    auto v = lock(s);
    if (p->authority_epoch() != table_epoch()) {
      unlock(s, v);
      return false;
    }
    auto old = s.blob.load(std::memory_order_acquire);
    if (old && old->address == a && old->generation >= p->generation) {
      unlock(s, v);
      return true;
    }
    s.blob.store(p, std::memory_order_release);
    s.tag.store(addr_raw(a), std::memory_order_release);
    unlock(s, v);
    if (old) {
      collision_evictions_.fetch_add(1, std::memory_order_relaxed);
      evicted_kind_[size_t(old->kind)].fetch_add(1, std::memory_order_relaxed);
    }
    return true;
  }
  bool write_epoch_valid(const Ptr &p) const noexcept {
    return p && p->write_only() && p->write_epoch == table_epoch();
  }
  Ptr make_write(r_addr a, const ExtentHeader &h, Bytes prefix, const WriteObservation &observed,
                 const std::optional<sibling_range::Owner> &range = {}, uint8_t origin = 0) {
    if (!observed.valid || observed.address != a || observed.epoch != table_epoch() ||
        !write_account_)
      return {};
    require(Control::generation(h.reserve_control) &&
                Control::state(h.reserve_control) == ExtentState::Open &&
                prefix.size() >= extent_fixed_header_bytes(h),
            "write context fresh Open Header admission");
    const uint64_t owner_bytes = uint64_t(h.low_fence.bytes) + h.high_fence.bytes;
    if (owner_bytes + 2 * sizeof(KeyRef) > UINT16_MAX)
      return {};
    require(!extent_upper_range_hot(h) || (range && origin >= 1 && origin <= 4),
            "Owner-free write authority");
    Bytes owner;
    owner.reserve(2 * sizeof(KeyRef) + owner_bytes);
    owner.resize(2 * sizeof(KeyRef));
    KeyRef local[2]{};
    unsigned which = 0;
    for (auto ref : {h.low_fence, h.high_fence}) {
      if (ref.offset) {
        require(ref.offset <= prefix.size() && ref.bytes <= prefix.size() - ref.offset,
                "fresh write Owner prefix coverage");
        local[which] = {uint16_t(owner.size()), ref.bytes};
        owner.insert(owner.end(), prefix.begin() + ref.offset,
                     prefix.begin() + ref.offset + ref.bytes);
      } else
        require(!ref.bytes, "fresh write null Owner");
      ++which;
    }
    std::memcpy(owner.data(), local, sizeof(local));
    auto raw = TightMetaBlob::create_raw(a, h, std::move(owner), range, observed.epoch, origin);
    raw->kind = TightMetaBlob::Kind::WriteContext;
    raw->write_epoch = observed.epoch;
    raw->write_version = observed.version;
    raw->geometry.reserve_control = 0;
    raw->geometry.next_or_redirect = {};
    raw->geometry.sealed_reservation_end = UINT64_MAX;
    // Only immutable Owner bytes are retained: no live Header, DS array,
    // reservation state/tail/count, or sealed cutoff snapshot in the payload.
    const auto charge = raw->charge();
    if (charge > write_charge_limit()) {
      TightMetaBlob::destroy(raw);
      return {};
    }
    auto account = write_account_;
    account->live_bytes.fetch_add(charge, std::memory_order_relaxed);
    account->live_objects.fetch_add(1, std::memory_order_relaxed);
    return Ptr(raw, [account, charge](const TightMetaBlob *p) {
      TightMetaBlob::destroy(p);
      account->live_bytes.fetch_sub(charge, std::memory_order_relaxed);
      account->live_objects.fetch_sub(1, std::memory_order_relaxed);
    });
  }
  bool publish_write(const Ptr &p) {
    if (!p || !p->write_only() || !write_epoch_valid(p) || full_ || !count_)
      return false;
    auto &s = slots_[slot_index(addr_raw(p->address))];
    auto v = lock(s);
    if (p->write_epoch != table_epoch() || p->write_version != v) {
      unlock(s, v);
      return false;
    }
    auto old = s.blob.load(std::memory_order_acquire);
    s.blob.store(p, std::memory_order_release);
    s.tag.store(addr_raw(p->address), std::memory_order_release);
    unlock(s, v);
    if (old && old != p) {
      collision_evictions_.fetch_add(1, std::memory_order_relaxed);
      evicted_kind_[size_t(old->kind)].fetch_add(1, std::memory_order_relaxed);
    }
    return true;
  }
  WriteReject reject_write(r_addr a, uint32_t generation, uint64_t epoch) {
    if (full_ || !count_ || epoch != table_epoch())
      return {};
    auto &s = slots_[slot_index(addr_raw(a))];
    auto v = lock(s);
    if (epoch != table_epoch()) {
      unlock(s, v);
      return {};
    }
    auto old = s.blob.load(std::memory_order_acquire);
    bool same = old && old->write_only() && old->address == a && old->generation == generation;
    if (same) {
      s.blob.store({}, std::memory_order_release);
      s.tag.store(0, std::memory_order_release);
    }
    unlock(s, v);
    // Advancing the slot is mandatory even when B evicted A: old Open
    // observations of A must not publish across this rejected reservation.
    return {true, same, bool(old && !same)};
  }
  struct WriteMemory {
    uint64_t entries = 0, resident_charge = 0, owner_bytes = 0, wire_capacity = 0, live_charge = 0,
             live_objects = 0, retained_charge = 0;
  };
  WriteMemory write_memory() const {
    WriteMemory m;
    if (!write_account_)
      return m;
    for (size_t i = 0; i < count_; ++i) {
      auto p = slots_[i].blob.load(std::memory_order_relaxed);
      if (p && p->write_only()) {
        ++m.entries;
        m.resident_charge += p->charge();
        m.owner_bytes += p->geometry.low_fence.bytes + p->geometry.high_fence.bytes;
        m.wire_capacity += p->wire.capacity();
      }
    }
    m.live_charge = write_account_->live_bytes.load(std::memory_order_relaxed);
    m.live_objects = write_account_->live_objects.load(std::memory_order_relaxed);
    m.retained_charge = m.live_charge > m.resident_charge ? m.live_charge - m.resident_charge : 0;
    return m;
  }
  // Compatibility queries: lifetime quota admission is no longer an active policy.
  bool byte_limited() const { return false; }
  void set_admission_quiescent(bool) { require(false, "retired meta quota admission"); }
  const char *admission_name() const { return "not_applicable"; }
  uint64_t max_entries() const { return count_; }
  uint64_t budget() const { return nominal_hint_; }
  uint64_t estimated_object_bytes() const { return estimate_; }
  uint64_t slots_bytes() const { return count_ * sizeof(Slot) + sizeof(*this); }
  uint64_t resident_charge() const {
    uint64_t n = 0;
    if (full_) {
      for (auto &kv : full_->entries)
        n += kv.second->charge();
      return n;
    }
    for (size_t i = 0; i < count_; ++i) {
      auto p = slots_[i].blob.load(std::memory_order_relaxed);
      if (p)
        n += p->charge();
    }
    return n;
  }
  uint64_t resident_wire_bytes() const {
    uint64_t n = 0;
    if (full_) {
      for (auto &kv : full_->entries)
        n += kv.second->wire.size();
      return n;
    }
    for (size_t i = 0; i < count_; ++i) {
      auto p = slots_[i].blob.load(std::memory_order_relaxed);
      if (p)
        n += p->wire.size();
    }
    return n;
  }
  uint64_t charged_live_bytes() const {
    return slots_bytes() + resident_charge() + write_account_bytes();
  }
  // Legacy accessor, only a current snapshot; not a lifetime or RSS peak.
  uint64_t charged_peak_bound() const { return charged_live_bytes(); }
  uint64_t retained_charge() const { return 0; } // outside logical budget; not tracked
  void print(std::ostream &o, std::string_view phase, size_t L) const {
    if (full_) {
      uint64_t objects = 0;
      for (auto &[_, p] : full_->entries)
        objects += p->object_bytes() + 32;
      uint64_t wire = resident_wire_bytes(), charge = resident_charge(),
               table = full_->entries.bucket_count() * sizeof(void *) +
                       full_->entries.size() * sizeof(decltype(full_->entries)::value_type);
      o << "direct_meta_cache phase=" << phase << " L=" << L
        << " full_resident=1 sealed=" << full_->sealed << " entries=" << full_->entries.size()
        << " slots=0 budget=" << nominal_hint_ << " resident_wire_bytes=" << wire
        << " resident_charge=" << charge << " resident_capacity_bytes=" << (charge - objects)
        << " object_and_control_allowance_bytes=" << objects
        << " dictionary_payload_lower_bound=" << table
        << " actual_accounted_bytes=" << charge + table + sizeof(*this) + sizeof(FullState)
        << " actual_logical_bytes=" << wire
        << " accounting_is_lower_bound=1 no_capacity_evictions=1 no_query_admission=1 "
           "capacity_policy=full_resident_immutable_map strict_RSS_limit=0\n";
      return;
    }
    uint64_t n = 0, bytes = 0, wire = 0, logical_bytes = 0;
    for (size_t i = 0; i < count_; ++i) {
      auto p = slots_[i].blob.load(std::memory_order_relaxed);
      if (p) {
        ++n;
        bytes += p->charge();
        wire += p->wire.size();
        logical_bytes += p->write_only() ? p->wire.size() : p->geometry.index_bytes;
      }
    }
    o << "direct_meta_cache phase=" << phase << " L=" << L << " budget=" << nominal_hint_
      << " slot_bytes=" << count_ * sizeof(Slot) << " object_bytes=" << sizeof(*this)
      << " resident_charge=" << bytes << " entries=" << n << " slots=" << count_
      << " publication_fills_disabled=1 capacity_evictions_including_prewarm="
      << collision_evictions_.load() << " rejects_including_prewarm=0"
      << " retained_read_handles_extra=1 estimated_object_bytes=" << estimate_
      << " estimated_reserved_bytes=" << estimated_reserved_bytes()
      << " actual_accounted_bytes=" << slots_bytes() + bytes + write_account_bytes()
      << " actual_logical_bytes=" << logical_bytes << " resident_wire_bytes=" << wire
      << " budget_basis="
      << (logical_ && estimate_ ? "logical_budget_div_estimated_meta_bytes" : "legacy_estimate")
      << " capacity_policy="
      << (logical_ && estimate_ ? "logical_estimated_fixed_slots"
          : estimate_           ? "estimated_object_fixed_slots"
                                : "legacy_fixed_slots")
      << " strict_byte_limit=0 strict_RSS_limit=0 accounted_limit_enforced=0"
      << " nominal_bytes_per_slot=" << (count_ ? nominal_hint_ / count_ : 0)
      << " snapshot_after_join=1"
      << " reserved_read_buffers=0 transient_object_limit=0 retained_bytes_tracked=0 "
         "quota_admission_disabled=1";
    std::array<uint64_t, 4> kinds{};
    for (size_t i = 0; i < count_; ++i) {
      auto p = slots_[i].blob.load(std::memory_order_relaxed);
      if (p)
        ++kinds[size_t(p->kind)];
    }
    o << " meta_kind_full=" << kinds[0] << " meta_kind_write=" << kinds[1]
      << " meta_kind_range=" << kinds[2] << " meta_kind_node=" << kinds[3];
    for (size_t k = 0; k < 4; ++k)
      o << " evicted_kind" << k << "=" << evicted_kind_[k].load(std::memory_order_relaxed);
    uint64_t authority_entries = 0, authority_prefix = 0, authority_heap = 0;
    for (size_t i = 0; i < count_; ++i) {
      auto p = slots_[i].blob.load(std::memory_order_relaxed);
      if (p && p->range_owner()) {
        ++authority_entries;
        authority_prefix += p->range_owner()->prefix.size();
        authority_heap += p->authority_heap_bytes();
      }
    }
    o << " range_authority_entries=" << authority_entries
      << " range_authority_prefix_bytes=" << authority_prefix
      << " range_authority_heap_request=" << authority_heap;
    auto w = write_memory();
    o << " meta_slot_size=" << sizeof(Slot) << " meta_blob_size=" << sizeof(TightMetaBlob)
      << " meta_authority_blob_size=" << sizeof(AuthorityMetaBlob) << " write_entries=" << w.entries
      << " write_resident_charge=" << w.resident_charge << " write_owner_bytes=" << w.owner_bytes
      << " write_wire_capacity=" << w.wire_capacity
      << " write_object_control_bytes=" << w.resident_charge - w.wire_capacity
      << " write_live_charge=" << w.live_charge
      << " write_retained_inflight_charge=" << w.retained_charge
      << " write_live_objects=" << w.live_objects
      << " write_account_bytes=" << write_account_bytes()
      << " write_charge_limit=" << write_charge_limit()
      << " write_control_allowance=96 write_retained_bytes_tracked=1 meta_table_epoch="
      << table_epoch() << "\n";
  }
};
} // namespace index_bench::tree_extent
