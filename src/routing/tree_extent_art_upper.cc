#include "routing/tree_extent_art_upper.h"
#include <cstring>
#include <algorithm>
namespace index_bench::tree_extent {
std::string ArtUpper::route(std::string_view key) {
  std::span<const uint8_t> bytes(reinterpret_cast<const uint8_t *>(key.data()), key.size());
  std::string out;
  out.reserve(dart::dart_routing_key_len(bytes) + 1);
  for (uint8_t c : bytes) {
    if (c <= 1) {
      out.push_back(1);
      out.push_back(c + 1);
    } else
      out.push_back(c);
  }
  out.push_back(0);
  return out;
}
size_t ArtUpper::capacity(size_t n) {
  for (size_t c : {4, 8, 16, 32, 64, 128, 256})
    if (n <= c)
      return c;
  throw std::runtime_error("ART child alphabet overflow");
}
Bytes ArtUpper::encode(const Node &n) {
  Header h = n.h;
  if (h.magic != LegacyMagic)
    h.magic = Magic;
  for (auto &e : n.children)
    if (!ArtChildSlot::supports(e.second, e.bytes))
      h.magic = LegacyMagic;
  h.count = n.children.size();
  h.prefix_bytes = n.prefix.size();
  h.key_bytes = n.key.size();
  const size_t raw = h.capacity ? align_up(sizeof(Header) + n.prefix.size() + h.capacity, 8) +
                                      (h.magic == Magic ? 9 : 10) * h.capacity
                                : sizeof(Header) + n.key.size();
  h.bytes = align_up(raw, 8);
  Bytes b(h.bytes);
  std::memcpy(b.data(), &h, sizeof(h));
  if (!h.capacity) {
    std::memcpy(b.data() + sizeof(h), n.key.data(), n.key.size());
    return b;
  }
  require(h.count <= h.capacity, "ART capacity");
  std::memcpy(b.data() + sizeof(h), n.prefix.data(), n.prefix.size());
  const size_t pos = sizeof(h) + n.prefix.size();
  for (size_t i = 0; i < n.children.size(); ++i) {
    auto &e = n.children[i];
    b[pos + i] = e.first;
    auto base = align_up(pos + h.capacity, 8);
    require(e.bytes >= sizeof(Header) && e.bytes <= 8192, "ART child read length");
    auto a = h.magic == Magic ? ArtChildSlot::word(e.second, e.bytes) : addr_raw(e.second);
    std::memcpy(b.data() + base + i * 8, &a, 8);
    if (h.magic == Magic) {
      auto tail = ArtChildSlot::tail(e.bytes);
      std::memcpy(b.data() + base + 8 * h.capacity + i, &tail, 1);
    } else
      std::memcpy(b.data() + base + 8 * h.capacity + i * 2, &e.bytes, 2);
  }
  return b;
}
ArtUpper::Node ArtUpper::decode(const Bytes &b) {
  require(b.size() >= sizeof(Header), "ART header size");
  Node n;
  std::memcpy(&n.h, b.data(), sizeof(Header));
  require((n.h.magic == Magic || n.h.magic == LegacyMagic) && n.h.bytes == b.size() &&
              n.h.bytes <= 8192 && n.h.count <= n.h.capacity,
          "ART node framing");
  if (!n.h.capacity) {
    require(sizeof(Header) + n.h.key_bytes <= b.size(), "ART leaf bounds");
    n.key.assign(reinterpret_cast<const char *>(b.data() + sizeof(Header)), n.h.key_bytes);
    return n;
  }
  const size_t pos = sizeof(Header) + n.h.prefix_bytes;
  require(align_up(pos + n.h.capacity, 8) + (n.h.magic == Magic ? 9 : 10) * n.h.capacity <=
              b.size(),
          "ART body bounds");
  n.prefix.assign(reinterpret_cast<const char *>(b.data() + sizeof(Header)), n.h.prefix_bytes);
  for (size_t i = 0; i < n.h.count; ++i) {
    auto base = align_up(pos + n.h.capacity, 8);
    uint64_t a;
    std::memcpy(&a, b.data() + base + i * 8, 8);
    uint16_t len;
    if (n.h.magic == Magic) {
      uint8_t tail = b[base + 8 * n.h.capacity + i];
      len = ArtChildSlot::bytes(a, tail);
      n.children.push_back({b[pos + i], ArtChildSlot::address(a), len});
    } else {
      std::memcpy(&len, b.data() + base + 8 * n.h.capacity + i * 2, 2);
      require(len >= sizeof(Header) && len <= 8192, "ART legacy child length");
      n.children.push_back({b[pos + i], addr_from_raw(a), len});
    }
  }
  return n;
}
void ArtUpper::clear() {
  if (prefix_slots_) {
    for (size_t i = 0; i < PrefixSlots; ++i)
      prefix_slots_[i].store(nullptr);
    for (auto &d : prefix_depths_)
      d.store(false);
  }
  for (auto &s : cache_) {
    std::lock_guard l(s.mutex);
    s.values.clear();
    s.fifo.clear();
    s.bytes = 0;
  }
}
ArtUpper::CacheStats ArtUpper::phase_stats() const {
  CacheStats s;
  s.hits = hits_;
  s.misses = misses_;
  s.prefix_calls = prefix_calls_;
  s.prefix_hits = prefix_hits_;
  s.prefix_probes = prefix_probes_;
  s.prefix_fallbacks = prefix_fallbacks_;
  return s;
}
ArtUpper::CacheStats ArtUpper::cache_stats() const {
  CacheStats out;
  auto strbytes = [](const std::string &s) {
    auto a = reinterpret_cast<uintptr_t>(&s), b = reinterpret_cast<uintptr_t>(s.data());
    return b >= a && b < a + sizeof(s) ? size_t(0) : s.capacity() + 1;
  };
  for (auto &s : cache_) {
    std::lock_guard l(s.mutex);
    out.bytes += s.bytes;
    out.entries += s.values.size();
    out.used_shards += !s.values.empty();
    out.structure_estimate +=
        s.values.bucket_count() * sizeof(void *) +
        s.values.size() * (sizeof(std::pair<const uint64_t, std::shared_ptr<const CacheValue>>) +
                           3 * sizeof(void *)) +
        s.fifo.size() * sizeof(uint64_t);
    for (auto &[k, v] : s.values) {
      (void)k;
      out.objects_estimate += sizeof(CacheValue) + 2 * sizeof(void *);
      if (v->wire)
        out.objects_estimate += sizeof(Bytes) + v->wire->capacity() + 2 * sizeof(void *);
      if (v->decoded) {
        auto &n = *v->decoded;
        out.objects_estimate += sizeof(Node) + strbytes(n.prefix) + strbytes(n.key) +
                                n.children.capacity() * sizeof(n.children[0]) + 2 * sizeof(void *);
      }
    }
  }
  out.hits = hits_;
  out.misses = misses_;
  out.prefix_calls = prefix_calls_;
  out.prefix_hits = prefix_hits_;
  out.prefix_probes = prefix_probes_;
  out.prefix_fallbacks = prefix_fallbacks_;
  if (prefix_slots_) {
    out.prefix_bytes = PrefixSlots * sizeof(prefix_slots_[0]) + sizeof(prefix_depths_);
    for (size_t i = 0; i < PrefixSlots; ++i) {
      auto v = prefix_slots_[i].load();
      if (v) {
        ++out.prefix_entries;
        out.prefix_bytes += sizeof(PrefixHint) + strbytes(v->prefix) + 2 * sizeof(void *);
      }
    }
  }
  return out;
}
std::shared_ptr<const ArtUpper::PrefixHint> ArtUpper::prefix_lookup(const std::string &q) {
  ++prefix_calls_;
  std::array<uint64_t, PrefixMax> hashes;
  hashes[0] = 14695981039346656037ULL;
  const auto n = std::min(q.size(), PrefixMax - 1);
  for (size_t i = 0; i < n; ++i)
    hashes[i + 1] = (hashes[i] ^ uint8_t(q[i])) * 1099511628211ULL;
  for (size_t len = n; len; --len) {
    if (!prefix_depths_[len].load(std::memory_order_relaxed))
      continue;
    ++prefix_probes_;
    auto hint = prefix_slots_[cdrc::utils::hash64_2(hashes[len]) % PrefixSlots].load(
        std::memory_order_acquire);
    if (hint && hint->hash == hashes[len] && hint->prefix.size() == len &&
        q.compare(0, len, hint->prefix) == 0) {
      ++prefix_hits_;
      return hint;
    }
  }
  return {};
}
void ArtUpper::prefix_admit(std::shared_ptr<const PrefixHint> hint) {
  if (!hint || hint->prefix.empty() || hint->prefix.size() >= PrefixMax)
    return;
  auto &slot = prefix_slots_[cdrc::utils::hash64_2(hint->hash) % PrefixSlots];
  auto old = slot.load();
  if (old && old->hash == hint->hash && old->prefix == hint->prefix &&
      old->address == hint->address && old->depth == hint->depth && old->version == hint->version)
    return;
  prefix_depths_[hint->prefix.size()].store(true, std::memory_order_relaxed);
  slot.store(std::move(hint), std::memory_order_release);
}
void ArtUpper::admit(uint64_t k, std::shared_ptr<const CacheValue> v) {
  if (v->charge > budget_ / 64)
    return;
  auto &s = cache_[cdrc::utils::hash64_2(k) % cache_.size()];
  std::lock_guard l(s.mutex);
  auto old = s.values.find(k);
  if (old != s.values.end()) {
    require(old->second->charge == v->charge, "ART immutable allocation size changed");
    old->second = std::move(v);
    return;
  }
  while (s.bytes + v->charge > budget_ / 64 && !s.fifo.empty()) {
    auto x = s.fifo.front();
    s.fifo.pop_front();
    auto i = s.values.find(x);
    if (i != s.values.end()) {
      s.bytes -= i->second->charge;
      s.values.erase(i);
    }
  }
  s.bytes += v->charge;
  s.values[k] = std::move(v);
  s.fifo.push_back(k);
}
task<std::shared_ptr<const Bytes>> ArtUpper::read(Io &io, r_addr a, bool cache, uint32_t fixed) {
  const uint64_t k = addr_raw(a);
  auto &s = cache_[cdrc::utils::hash64_2(k) % cache_.size()];
  for (size_t retry = 0; retry < 10000000; ++retry) {
    std::shared_ptr<const CacheValue> cached;
    if (cache) {
      std::lock_guard l(s.mutex);
      auto i = s.values.find(k);
      if (i != s.values.end())
        cached = i->second;
    }
    if (cached && cached->wire &&
        (frozen_.load() || (co_await read_word(io, a, Purpose::Upper)) == cached->version)) {
      ++hits_;
      co_return cached->wire;
    }
    ++misses_;
    Bytes bytes;
    uint64_t before = 0;
    if (fixed) {
      bytes.resize(fixed);
      co_await io.read(a, bytes.data(), fixed, Purpose::Upper);
      std::memcpy(&before, bytes.data(), 8);
    } else {
      Header h;
      co_await io.read(a, &h, sizeof(h), Purpose::Upper);
      before = h.version;
      if (before & 1) {
        co_await io.pause();
        continue;
      }
      require((h.magic == Magic || h.magic == LegacyMagic) && h.bytes >= sizeof(h) &&
                  h.bytes <= 8192,
              "ART invalid remote header");
      bytes.resize(h.bytes);
      std::memcpy(bytes.data(), &h, sizeof(h));
      if (bytes.size() > sizeof(h))
        co_await io.read(add(a, sizeof(h)), bytes.data() + sizeof(h), bytes.size() - sizeof(h),
                         Purpose::Upper);
    }
    if (before & 1 || (!frozen_.load() && (co_await read_word(io, a, Purpose::Upper)) != before)) {
      co_await io.pause();
      continue;
    }
    auto out = std::make_shared<const Bytes>(std::move(bytes));
    if (cache) {
      auto v = std::make_shared<CacheValue>();
      v->wire = out;
      v->charge = out->size();
      v->version = before;
      admit(k, v);
    }
    co_return out;
  }
  throw std::runtime_error("ART stable node retry bound");
}
task<std::shared_ptr<const ArtUpper::Node>> ArtUpper::node(Io &io, r_addr a, bool cache,
                                                           uint16_t known_bytes) {
  const auto k = addr_raw(a);
  auto &s = cache_[cdrc::utils::hash64_2(k) % cache_.size()];
  std::shared_ptr<const CacheValue> cached;
  if (cache) {
    std::lock_guard l(s.mutex);
    auto i = s.values.find(k);
    if (i != s.values.end())
      cached = i->second;
  }
  if (cached && cached->decoded &&
      (frozen_.load() || (co_await read_word(io, a, Purpose::Upper)) == cached->version)) {
    ++hits_;
    co_return cached->decoded;
  }
  auto bytes = co_await read(io, a, false, known_bytes);
  auto parsed = std::make_shared<const Node>(decode(*bytes));
  if (cache) {
    auto v = std::make_shared<CacheValue>();
    v->decoded = parsed;
    v->charge = parsed->h.bytes;
    v->version = parsed->h.version;
    admit(k, v);
  }
  co_return parsed;
}
task<ArtUpper::SizedAddress> ArtUpper::create(Io &io, SourceArena &arena, Node n) {
  n.h.version = 0;
  n.h.redirect = 0;
  auto b = encode(n);
  auto a = arena.allocate(b.size(), 64, AllocationKind::UpperPage);
  co_await io.write(a, b.data(), b.size(), Purpose::Upper);
  co_return SizedAddress{a, uint16_t(b.size())};
}
task<> ArtUpper::rewrite(Io &io, r_addr a, const Node &n) {
  auto b = encode(n);
  co_await io.write(a, b.data(), b.size(), Purpose::Upper);
}
task<> ArtUpper::initialize(Io &io, SourceArena &arena, ExtentRef seed) {
  root_ = arena.allocate(sizeof(Root), 4096, AllocationKind::UpperPage);
  Root r;
  r.floor = seed;
  r.reserved[0] = LegacyMagic;
  co_await io.write(root_, &r, sizeof(r), Purpose::Upper);
}
task<> ArtUpper::validate_root(Io &io) {
  Root r;
  co_await io.read(root_, &r, sizeof(r), Purpose::Upper);
  require((r.reserved[0] == Magic || r.reserved[0] == LegacyMagic) && !(r.version & 1) &&
              r.floor.extent_addr != r_addr::Null() && r.floor.generation,
          "published ART root invalid");
}
task<ArtUpper::Root> ArtUpper::lock(Io &io) {
  require(!frozen_.load(), "ART mutation after read phase");
  for (size_t i = 0; i < 10000000; ++i) {
    Root r;
    co_await io.read(root_, &r, sizeof(r), Purpose::Upper);
    if (!(r.version & 1) &&
        (co_await io.cas(root_, r.version, r.version + 1, Purpose::Upper)) == r.version)
      co_return r;
    ++stats_.cas_retries;
    co_await io.pause();
  }
  throw std::runtime_error("ART root writer lock bound");
}
task<> ArtUpper::unlock(Io &io, Root r) {
  const auto v = r.version;
  r.version = v + 1;
  co_await io.write(add(root_, 8), reinterpret_cast<const uint8_t *>(&r) + 8, sizeof(r) - 8,
                    Purpose::Upper);
  co_await write_word(io, root_, v + 2, Purpose::Upper);
}
task<std::optional<Upper::Lookup>> ArtUpper::floor(Io &io, r_addr a, const std::string &q,
                                                   std::string_view raw, size_t depth, bool maximum,
                                                   bool cache, uint64_t version,
                                                   std::vector<std::pair<r_addr, uint64_t>> &path,
                                                   uint16_t known_bytes,
                                                   std::shared_ptr<const PrefixHint> &candidate) {
  if (a == r_addr::Null())
    co_return std::nullopt;
  auto snapshot = co_await node(io, a, cache, known_bytes);
  const auto &n = *snapshot;
  if (!frozen_.load())
    path.push_back({a, n.h.version});
  if (n.h.redirect)
    co_return co_await floor(io, addr_from_raw(n.h.redirect), q, raw, depth, maximum, cache,
                             version, path, uint16_t(n.h.reserved), candidate);
  if (!n.h.capacity) {
    if (n.h.ref.extent_addr == r_addr::Null() || (!maximum && raw < n.key))
      co_return std::nullopt;
    Upper::Lookup out;
    out.pivot = n.key;
    out.ref = n.h.ref;
    co_return out;
  }
  if (!maximum) {
    for (size_t i = 0; i < n.prefix.size(); ++i) {
      if (depth + i >= q.size())
        co_return std::nullopt;
      auto a = uint8_t(n.prefix[i]), b = uint8_t(q[depth + i]);
      if (a > b)
        co_return std::nullopt;
      if (a < b) {
        maximum = true;
        break;
      }
    }
  }
  if (prefix_enabled_ && cache && frozen_.load() && !maximum && depth + n.prefix.size() > 0 &&
      depth + n.prefix.size() < PrefixMax) {
    const auto len = depth + n.prefix.size();
    if (!candidate || candidate->prefix.size() < len) {
      auto hint = std::make_shared<PrefixHint>();
      hint->prefix = q.substr(0, len);
      hint->hash = 14695981039346656037ULL;
      for (uint8_t c : hint->prefix)
        hint->hash = (hint->hash ^ c) * 1099511628211ULL;
      hint->address = a;
      hint->bytes = n.h.bytes;
      hint->depth = depth;
      hint->version = n.h.version;
      candidate = std::move(hint);
    }
  }
  depth += n.prefix.size();
  for (size_t i = n.children.size(); i > 0; --i) {
    auto edge = n.children[i - 1];
    auto label = edge.first;
    auto child = edge.second;
    bool mx = maximum;
    if (!mx) {
      if (depth >= q.size() || label > uint8_t(q[depth]))
        continue;
      mx = label < uint8_t(q[depth]);
    }
    auto result = co_await floor(io, child, q, raw, depth + 1, mx, cache, version, path, edge.bytes,
                                 candidate);
    if (result)
      co_return result;
  }
  co_return std::nullopt;
}
task<std::optional<Upper::Lookup>> ArtUpper::exact(Io &io, r_addr a, const std::string &q,
                                                   std::string_view raw, size_t depth) {
  if (a == r_addr::Null())
    co_return std::nullopt;
  auto snapshot = co_await node(io, a, false);
  const auto &n = *snapshot;
  if (!n.h.capacity) {
    if (n.key != raw || n.h.ref.extent_addr == r_addr::Null())
      co_return std::nullopt;
    Upper::Lookup out;
    out.pivot = n.key;
    out.ref = n.h.ref;
    co_return out;
  }
  if (depth + n.prefix.size() >= q.size() || q.compare(depth, n.prefix.size(), n.prefix) != 0)
    co_return std::nullopt;
  depth += n.prefix.size();
  for (auto edge : n.children)
    if (edge.first == uint8_t(q[depth]))
      co_return co_await exact(io, edge.second, q, raw, depth + 1);
  co_return std::nullopt;
}
task<> ArtUpper::release_node(Io &io, r_addr a, Node n) {
  const auto old = n.h.version;
  n.h.version = old + 1;
  co_await rewrite(io, a, n);
  co_await write_word(io, a, old + 2, Purpose::Upper);
}
task<> ArtUpper::redirect_node(Io &io, r_addr a, Node n, SizedAddress next) {
  const auto old = n.h.version;
  n.h.version = old + 1;
  n.h.redirect = addr_raw(next.addr);
  n.h.reserved = next.bytes;
  co_await io.write(a, &n.h, sizeof(n.h), Purpose::Upper);
  co_await write_word(io, a, old + 2, Purpose::Upper);
}
task<std::optional<ArtUpper::ParentGuard>> ArtUpper::lock_parent(Io &io, r_addr parent,
                                                                 bool is_root, r_addr child) {
  uint64_t version, expected_word = addr_raw(child);
  bool packed = false;
  r_addr slot, length_slot;
  if (is_root) {
    auto bytes = co_await read(io, parent, true, sizeof(Root));
    Root r;
    std::memcpy(&r, bytes->data(), sizeof(r));
    if (r.tree != addr_raw(child))
      co_return std::nullopt;
    version = r.version;
    slot = add(parent, 8);
    length_slot = add(parent, 40);
  } else {
    auto snapshot = co_await node(io, parent, true);
    const auto &n = *snapshot;
    if (n.h.redirect || !n.h.capacity)
      co_return std::nullopt;
    size_t i = 0;
    while (i < n.children.size() && n.children[i].second != child)
      ++i;
    if (i == n.children.size())
      co_return std::nullopt;
    version = n.h.version;
    slot = add(parent, align_up(sizeof(Header) + n.prefix.size() + n.h.capacity, 8) + 8 * i);
    packed = n.h.magic == Magic;
    expected_word = packed ? ArtChildSlot::word(child, n.children[i].bytes) : addr_raw(child);
    length_slot = add(parent, align_up(sizeof(Header) + n.prefix.size() + n.h.capacity, 8) +
                                  8 * n.h.capacity + (packed ? i : 2 * i));
  }
  if ((co_await io.cas(parent, version, version + 1, Purpose::Upper)) != version)
    co_return std::nullopt;
  co_return ParentGuard{parent, slot, length_slot, version, expected_word, packed};
}
task<> ArtUpper::publish_child(Io &io, const ParentGuard &guard, r_addr old, Node n,
                               SizedAddress fresh) {
  const auto fresh_word =
      guard.packed ? ArtChildSlot::word(fresh.addr, fresh.bytes) : addr_raw(fresh.addr);
  if (guard.packed) {
    auto tail = ArtChildSlot::tail(fresh.bytes);
    co_await io.write(guard.length_slot, &tail, 1, Purpose::Upper);
  } else
    co_await io.write(guard.length_slot, &fresh.bytes, sizeof(fresh.bytes), Purpose::Upper);
  require((co_await io.cas(guard.slot, guard.expected_word, fresh_word, Purpose::Upper)) ==
              guard.expected_word,
          "ART guarded parent slot changed");
  // Old addresses remain readable for stale readers, but the live parent no longer points there.
  co_await redirect_node(io, old, std::move(n), fresh);
  co_await write_word(io, guard.parent, guard.version + 2, Purpose::Upper);
}
task<bool> ArtUpper::insert(Io &io, SourceArena &arena, r_addr a, const std::string &q,
                            std::string_view raw, ExtentRef ref, std::optional<ExtentRef> expected,
                            size_t depth) {
  r_addr parent = root_;
  bool parent_root = true;
  for (size_t retry = 0; retry < 10000000; ++retry) {
    auto snapshot = co_await node(io, a, true);
    Node n = *snapshot;
    if (n.h.redirect) {
      auto rb = co_await read(io, root_, true, sizeof(Root));
      Root r;
      std::memcpy(&r, rb->data(), sizeof(r));
      a = addr_from_raw(r.tree);
      depth = 0;
      parent = root_;
      parent_root = true;
      continue;
    }
    if (n.h.capacity && depth + n.prefix.size() < q.size() &&
        q.compare(depth, n.prefix.size(), n.prefix) == 0) {
      const auto label = uint8_t(q[depth + n.prefix.size()]);
      auto it = std::lower_bound(n.children.begin(), n.children.end(), label,
                                 [](auto &x, uint8_t k) { return x.first < k; });
      if (it != n.children.end() && it->first == label) {
        parent = a;
        parent_root = false;
        a = it->second;
        depth += n.prefix.size() + 1;
        continue;
      }
    }
    const bool matching_leaf = !n.h.capacity && n.key == raw;
    const bool same_prefix = n.h.capacity && depth + n.prefix.size() < q.size() &&
                             q.compare(depth, n.prefix.size(), n.prefix) == 0;
    const bool structural = !expected && !matching_leaf &&
                            (!n.h.capacity || !same_prefix || n.children.size() == n.h.capacity);
    std::optional<ParentGuard> guard;
    if (structural) {
      guard = co_await lock_parent(io, parent, parent_root, a);
      if (!guard) {
        auto rb = co_await read(io, root_, true, sizeof(Root));
        Root r;
        std::memcpy(&r, rb->data(), sizeof(r));
        a = addr_from_raw(r.tree);
        depth = 0;
        parent = root_;
        parent_root = true;
        ++stats_.structural_waits;
        co_await io.pause();
        continue;
      }
    }
    if ((co_await io.cas(a, n.h.version, n.h.version + 1, Purpose::Upper)) != n.h.version) {
      if (guard)
        co_await write_word(io, guard->parent, guard->version + 2, Purpose::Upper);
      ++stats_.cas_retries;
      co_await io.pause();
      continue;
    }
    if (!n.h.capacity && n.key == raw) {
      const bool exists = n.h.ref.extent_addr != r_addr::Null();
      const bool ok = exists ? (n.h.ref == ref || (expected && n.h.ref == *expected)) : !expected;
      if (ok)
        n.h.ref = ref;
      co_await release_node(io, a, std::move(n));
      co_return ok;
    }
    if (expected) {
      co_await write_word(io, a, n.h.version + 2, Purpose::Upper);
      co_return false;
    }
    if (!n.h.capacity) {
      auto oldroute = route(n.key);
      size_t common = 0;
      while (depth + common < q.size() && depth + common < oldroute.size() &&
             q[depth + common] == oldroute[depth + common])
        ++common;
      require(depth + common < q.size() && depth + common < oldroute.size(),
              "ART terminal collision");
      auto oldchild = co_await create(io, arena, n);
      Node leaf;
      leaf.key = raw;
      leaf.h.ref = ref;
      auto fresh = co_await create(io, arena, std::move(leaf));
      Node parent;
      parent.h.capacity = 4;
      parent.prefix = q.substr(depth, common);
      parent.children = {{uint8_t(oldroute[depth + common]), oldchild},
                         {uint8_t(q[depth + common]), fresh}};
      std::sort(parent.children.begin(), parent.children.end(),
                [](auto &a, auto &b) { return a.first < b.first; });
      auto branch = co_await create(io, arena, std::move(parent));
      require(bool(guard), "ART structural parent guard");
      co_await publish_child(io, *guard, a, std::move(n), branch);
      ++stats_.splits;
      co_return true;
    }
    size_t common = 0;
    while (common < n.prefix.size() && depth + common < q.size() &&
           n.prefix[common] == q[depth + common])
      ++common;
    if (common < n.prefix.size()) {
      require(depth + common < q.size(), "ART short escaped query");
      auto child = n;
      auto label = uint8_t(child.prefix[common]);
      child.prefix = child.prefix.substr(common + 1);
      auto oldchild = co_await create(io, arena, std::move(child));
      Node leaf;
      leaf.key = raw;
      leaf.h.ref = ref;
      auto fresh = co_await create(io, arena, std::move(leaf));
      Node parent;
      parent.h.capacity = 4;
      parent.prefix = n.prefix.substr(0, common);
      parent.children = {{label, oldchild}, {uint8_t(q[depth + common]), fresh}};
      std::sort(parent.children.begin(), parent.children.end(),
                [](auto &a, auto &b) { return a.first < b.first; });
      auto branch = co_await create(io, arena, std::move(parent));
      require(bool(guard), "ART structural parent guard");
      co_await publish_child(io, *guard, a, std::move(n), branch);
      ++stats_.splits;
      co_return true;
    }
    const auto label = uint8_t(q[depth + n.prefix.size()]);
    Node leaf;
    leaf.key = raw;
    leaf.h.ref = ref;
    auto fresh = co_await create(io, arena, std::move(leaf));
    auto updated = n;
    auto it = std::lower_bound(updated.children.begin(), updated.children.end(), label,
                               [](auto &x, uint8_t k) { return x.first < k; });
    require(it == updated.children.end() || it->first != label, "ART locked duplicate child");
    updated.children.insert(it, {label, fresh});
    if (updated.children.size() > updated.h.capacity) {
      updated.h.capacity = capacity(updated.children.size());
      auto grown = co_await create(io, arena, std::move(updated));
      require(bool(guard), "ART grow parent guard");
      co_await publish_child(io, *guard, a, std::move(n), grown);
      ++stats_.splits;
    } else
      co_await release_node(io, a, std::move(updated));
    co_return true;
  }
  throw std::runtime_error("ART node writer retry bound");
}
task<bool> ArtUpper::remove(Io &io, r_addr a, const std::string &q, std::string_view raw,
                            ExtentRef expected, size_t depth) {
  for (size_t retry = 0; retry < 10000000; ++retry) {
    if (a == r_addr::Null())
      co_return false;
    auto snapshot = co_await node(io, a, true);
    Node n = *snapshot;
    if (n.h.redirect) {
      a = addr_from_raw(n.h.redirect);
      continue;
    }
    if (!n.h.capacity) {
      if (n.key != raw || n.h.ref != expected)
        co_return false;
      if ((co_await io.cas(a, n.h.version, n.h.version + 1, Purpose::Upper)) != n.h.version)
        continue;
      n.h.ref = {};
      co_await release_node(io, a, std::move(n));
      co_return true;
    }
    if (depth + n.prefix.size() >= q.size() || q.compare(depth, n.prefix.size(), n.prefix) != 0)
      co_return false;
    depth += n.prefix.size();
    bool found = false;
    for (auto edge : n.children)
      if (edge.first == uint8_t(q[depth])) {
        a = edge.second;
        found = true;
        break;
      }
    if (!found)
      co_return false;
    ++depth;
  }
  throw std::runtime_error("ART remove retry bound");
}
task<Upper::Lookup> ArtUpper::lookup(Io &io, std::string_view key, bool admit_cache) {
  ++io.stats.upper_lookup_attempts;
  if (admit_cache)
    ++io.stats.upper_probe_calls;
  auto q = route(key);
  const bool cache = admit_cache;
  for (size_t tries = 0; tries < 10000000; ++tries) {
    const auto before = io.stats.by[size_t(Purpose::Upper)].reads;
    std::vector<std::pair<r_addr, uint64_t>> path;
    std::shared_ptr<const PrefixHint> candidate;
    std::optional<Upper::Lookup> found;
    if (prefix_enabled_ && cache && frozen_.load()) {
      auto hint = prefix_lookup(q);
      if (hint) {
        candidate = hint;
        found = co_await floor(io, hint->address, q, key, hint->depth, false, cache, 0, path,
                               hint->bytes, candidate);
        if (!found) {
          ++prefix_fallbacks_;
          path.clear();
          candidate.reset();
        }
      }
    }
    Root r;
    bool root_remote = false;
    if (!found) {
      auto root_before = io.stats.by[size_t(Purpose::Upper)].reads;
      auto bytes = co_await read(io, root_, cache, sizeof(Root));
      root_remote = io.stats.by[size_t(Purpose::Upper)].reads != root_before;
      std::memcpy(&r, bytes->data(), sizeof(r));
      if (r.version & 1) {
        co_await io.pause();
        continue;
      }
      found = co_await floor(io, addr_from_raw(r.tree), q, key, 0, false, cache, r.version, path,
                             uint16_t(r.reserved[1]), candidate);
    }
    if (!frozen_.load()) {
      path.push_back({root_, r.version});
      std::vector<uint64_t> versions(path.size());
      std::vector<ReadRequest> checks;
      checks.reserve(path.size());
      for (size_t i = 0; i < path.size(); ++i)
        checks.push_back({path[i].first, &versions[i], 8, Purpose::Upper});
      co_await io.read_batch(std::move(checks));
      bool stable = true;
      for (size_t i = 0; i < path.size(); ++i)
        stable = stable && versions[i] == path[i].second;
      if (!stable) {
        ++stats_.structural_waits;
        co_await io.pause();
        continue;
      }
    }
    if (prefix_enabled_ && cache && frozen_.load())
      prefix_admit(candidate);
    Upper::Lookup out;
    if (found)
      out = std::move(*found);
    else {
      out.ref = r.floor;
      out.pivot = std::nullopt;
    }
    const bool hit = cache && before == io.stats.by[size_t(Purpose::Upper)].reads;
    if (!admit_cache)
      ++io.stats.upper_bypasses;
    else if (hit) {
      ++io.stats.upper_terminal_hits;
      out.metrics.range_terminal_hits = 1;
    } else {
      ++io.stats.upper_misses;
      out.metrics.root_remote_lookups = root_remote;
    }
    co_return out;
  }
  throw std::runtime_error("ART read stability bound");
}
task<bool> ArtUpper::upsert(Io &io, SourceArena &arena, const Bound &pivot, ExtentRef desired,
                            std::optional<ExtentRef> expected) {
  require(!frozen_.load(), "ART mutation after joined Load");
  ++stats_.upserts;
  if (!pivot) {
    auto r = co_await lock(io);
    bool ok = r.floor == desired || (expected && r.floor == *expected);
    if (ok)
      r.floor = desired;
    co_await unlock(io, r);
    co_return ok;
  }
  auto q = route(*pivot);
  auto bytes = co_await read(io, root_, true, sizeof(Root));
  Root r;
  std::memcpy(&r, bytes->data(), sizeof(r));
  if (!r.tree) {
    r = co_await lock(io);
    if (!r.tree) {
      if (expected) {
        co_await unlock(io, r);
        co_return false;
      }
      Node leaf;
      leaf.key = *pivot;
      leaf.h.ref = desired;
      auto first = co_await create(io, arena, std::move(leaf));
      r.tree = addr_raw(first.addr);
      r.reserved[1] = first.bytes;
      co_await unlock(io, r);
      co_return true;
    }
    co_await unlock(io, r);
  }
  co_return co_await insert(io, arena, addr_from_raw(r.tree), q, *pivot, desired, expected, 0);
}
task<bool> ArtUpper::erase(Io &io, const Bound &pivot, ExtentRef expected) {
  require(bool(pivot) && !frozen_.load(), "ART erase phase/floor");
  ++stats_.erases;
  auto bytes = co_await read(io, root_, true, sizeof(Root));
  Root r;
  std::memcpy(&r, bytes->data(), sizeof(r));
  auto q = route(*pivot);
  co_return co_await remove(io, addr_from_raw(r.tree), q, *pivot, expected, 0);
}
} // namespace index_bench::tree_extent
