#include "extent/art_ra_reader.h"
#include "delta/spans.h"
#include "replica/dpu_delta_protocol.h"
#include "routing/art8_update.h"
#include "delta/delta_ds12.h"
#include "delta/bi_delta_live.h"
#include "delta/bi_delta_replica.h"

#include <algorithm>
#include <iterator>
#include <numeric>

namespace index_bench::art_ra {

namespace {
using art8::check;
using art8::remote;
using tree_group::Io;
using tree_group::Purpose;
using tree_group::read_word;
using tree_group::ReadRequest;

constexpr unsigned RetryLimit = 10000;
constexpr unsigned MinDeltaRpcBytes =
    sizeof(tree_group::dpu_delta::Header) + sizeof(tree_group::dpu_delta::Response) +
    sizeof(tree_group::dpu_delta::Chunk) + Control::Packed::kMinRecordBytes;
struct RetryRoute {};

using ScanCursor = std::vector<ReadCaches::UpperPtr>;

struct NodeProof {
  r_addr address;
  uint64_t header;
  ReadCaches::UpperPtr snapshot;
};

struct Incoming {
  r_addr address;
  Slot owner;
  UpperHeader header;
  bool known = false;
};

struct ExtentRead {
  Slot slot;
  Bytes meta;
  Incoming incoming, parent_incoming;
  size_t ordinal = 0;
  ReadCaches::UpperPtr snapshot;
  std::optional<std::string> put_prefix;
  uint8_t put_end = 0;
  ReadCaches::MetaPtr cached_meta;
};

ExtentMeta decoded_read_meta(const ExtentRead &read, const ExtentLayout &layout) {
  if (!read.cached_meta)
    return decode_extent_meta(read.meta, layout);
  check(bool(read.put_prefix), "ART-RA resident Meta needs its proven Upper range");
  uint64_t control;
  std::memcpy(&control, read.meta.data(), ControlBytes);
  return read.cached_meta->view(control, std::span<const uint8_t>(read.meta).subspan(ControlBytes),
                                {*read.put_prefix, read.slot.start(), read.put_end}, layout.codec);
}

task<> check_node(Io &io, r_addr address, uint64_t expected) {
  if (co_await read_word(io, address, Purpose::Upper) != expected)
    throw RetryRoute{};
}

task<> check_path(Io &io, const std::vector<NodeProof> &nodes,
                  std::optional<NodeProof> root = std::nullopt) {
  static const bool batch = std::getenv("DMINDEX_ART_RA_BATCH_ROUTE_PROOFS") != nullptr;
  const size_t count = nodes.size() + root.has_value();
  if (!batch || count < 2) {
    if (root)
      co_await check_node(io, root->address, root->header);
    for (const auto &node : nodes)
      co_await check_node(io, node.address, node.header);
    co_return;
  }
  std::vector<uint64_t> observed(count);
  std::vector<ReadRequest> reads;
  reads.reserve(count);
  if (root)
    reads.push_back({root->address, observed.data(), ControlBytes, Purpose::Upper});
  for (const auto &node : nodes)
    reads.push_back({node.address, observed.data() + reads.size(), ControlBytes, Purpose::Upper});
  co_await io.read_batch(std::move(reads));
  ++io.stats.route_check_batches;
  io.stats.route_check_words += count;
  size_t next = 0;
  if (root && observed[next++] != root->header)
    throw RetryRoute{};
  for (const auto &node : nodes)
    if (observed[next++] != node.header)
      throw RetryRoute{};
}

struct MetaReadAccess {
  size_t bytes = 0;
  ReadCaches::MetaLookupStats *stats = nullptr;
};
MetaReadAccess meta_read_access(const ExtentLayout &layout, ReadCaches *cache, Coverage *coverage) {
  return {cache ? ControlBytes + (cache->ds_prefix_cache() ? 0 : layout.ds_bytes()) : 0,
          coverage && coverage->sample_query_local ? &coverage->query_local.meta_lookup : nullptr};
}
ReadCaches::MetaPtr navigation_meta(ReadCaches *cache, Slot slot, size_t put_probe,
                                    MetaReadAccess access) {
  if (!cache || put_probe || !slot.is_extent() || (!access.bytes && !cache->full_meta_resident()))
    return {};
  if (access.stats)
    ++access.stats->navigation_lookups;
  auto value = cache->meta(slot.address(), access.stats);
  if (value && access.stats)
    ++access.stats->navigation_hits;
  return value;
}
size_t navigation_meta_bytes(ReadCaches *cache, MetaReadAccess access) {
  return cache->full_meta_resident() ? cache->full_meta_control_bytes() : access.bytes;
}

task<std::optional<ExtentRead>> seek(Io &io, Slot slot, Bytes wire, std::string prefix,
                                     std::string_view key, bool scan, bool inherited_eos,
                                     Incoming incoming, std::vector<NodeProof> &trace,
                                     ReadCaches *caches, bool retain_path, size_t put_probe = 0,
                                     MetaReadAccess access = {}) {
  if (slot.frozen())
    throw RetryRoute{};
  if (slot.is_extent())
    co_return ExtentRead{slot, std::move(wire), incoming, {}, 0, {}, {}, 0};

  const auto address = remote(slot.address());
  UpperHeader header;
  std::memcpy(&header, wire.data(), sizeof(header));
  if (!header.readable())
    throw RetryRoute{};

  std::optional<UpperNode> node;
  try {
    node = decode_upper(wire, slot.capacity());
  } catch (const std::invalid_argument &) {
    // A writer can lock the node and modify slots after the first word of
    // the bulk READ. Only a stable malformed image is a format error.
  }
  if (!node) {
    co_await check_node(io, address, header.word());
    throw std::runtime_error("ART-RA stable malformed Upper node");
  }
  prefix.append(node->partial);
  ReadCaches::UpperPtr snapshot;
  if (retain_path && caches) {
    snapshot = caches->upper(prefix);
    if (!snapshot || snapshot->address() != slot.address() ||
        snapshot->header.word() != header.word())
      snapshot = CachedUpperNode::make(slot.address(), *node, prefix);
  }
  trace.push_back({address, header.word(), snapshot});

  const bool matching_prefix = key.starts_with(prefix);
  const bool eos = key == prefix || (inherited_eos && prefix.starts_with(key));
  if (!matching_prefix && !eos && (!scan || key > prefix)) {
    co_await check_node(io, address, header.word());
    co_return std::nullopt;
  }

  const int symbol =
      matching_prefix && key.size() > prefix.size() ? uint8_t(key[prefix.size()]) : -1;
  const auto &slots = node->slots;
  std::array<uint16_t, 256> order;
  std::iota(order.begin(), order.begin() + slots.size(), uint16_t(0));
  std::sort(order.begin(), order.begin() + slots.size(),
            [&](unsigned a, unsigned b) { return slots[a].slot.start() < slots[b].slot.start(); });
  bool validated = false;
  for (size_t i = 0; i < slots.size(); ++i) {
    const auto ordinal = order[i];
    const auto &child = slots[ordinal];
    if (symbol > child.end_char)
      continue;
    if (!scan && (symbol >= 0 ? symbol < child.slot.start() : i != 0))
      break;

    uint64_t current = 0;
    const bool probe = put_probe && child.slot.is_extent();
    auto cached_meta = navigation_meta(caches, child.slot, put_probe, access);
    check(!(caches && caches->full_meta_resident() && !put_probe && child.slot.is_extent()) ||
              bool(cached_meta),
          "ART-RA full Meta missing on cold Upper descent");
    const size_t bytes = cached_meta ? navigation_meta_bytes(caches, access)
                         : probe     ? std::min(child.slot.read_bytes(), put_probe + prefix.size())
                                     : child.slot.read_bytes();
    Bytes next(bytes);
    std::vector<ReadRequest> reads{{address, &current, 8, Purpose::Upper},
                                   {remote(child.slot.address()), next.data(),
                                    uint32_t(next.size()),
                                    cached_meta              ? Purpose::Header
                                    : child.slot.is_extent() ? Purpose::Directory
                                                             : Purpose::Upper}};
    co_await io.read_batch(std::move(reads));
    if (current != header.word())
      throw RetryRoute{};
    validated = true;

    auto next_prefix = prefix;
    if (!child.slot.is_extent())
      next_prefix += char(child.slot.start());
    auto result = co_await seek(io, child.slot, std::move(next), std::move(next_prefix), key, scan,
                                i == 0 && eos, {address + slot_offset(ordinal), slot, header, true},
                                trace, caches, retain_path, put_probe, access);
    if (result && child.slot.is_extent()) {
      result->parent_incoming = incoming;
      result->ordinal = ordinal;
      if (snapshot)
        result->snapshot = snapshot;
      else if (caches && !caches->upper(prefix))
        result->snapshot = CachedUpperNode::make(slot.address(), *node, prefix);
      if (probe || cached_meta) {
        result->put_prefix = std::move(prefix);
        result->put_end = child.end_char;
        result->cached_meta = std::move(cached_meta);
      }
    }
    if (result || !scan)
      co_return result;
  }
  if (!validated)
    co_await check_node(io, address, header.word());
  co_return std::nullopt;
}

// Only publish snapshots after check_path has validated the traversal.
void cache_verified_path(ReadCaches &caches, const std::vector<NodeProof> &trace) {
  for (const auto &proof : trace)
    caches.fill_upper(proof.snapshot);
}

void remember_path(ReadCaches &caches, ScanCursor &cursor, const std::vector<NodeProof> &trace,
                   const ReadCaches::UpperPtr &parent) {
  if (!parent)
    return;
  const auto prefix = parent->prefix();
  std::erase_if(cursor, [&](const auto &node) { return !prefix.starts_with(node->prefix()); });
  for (const auto &proof : trace) {
    if (!proof.snapshot || !prefix.starts_with(proof.snapshot->prefix()))
      continue;
    caches.fill_upper(proof.snapshot);
    auto it =
        std::lower_bound(cursor.begin(), cursor.end(), proof.snapshot->prefix_len,
                         [](const auto &node, auto length) { return node->prefix_len < length; });
    if (it != cursor.end() && (*it)->prefix_len == proof.snapshot->prefix_len)
      *it = proof.snapshot;
    else
      cursor.insert(it, proof.snapshot);
  }
}

task<std::optional<ExtentRead>> locate(Io &io, r_addr root, std::string_view key, bool scan,
                                       ReadCaches *caches = nullptr, ScanCursor *cursor = nullptr,
                                       size_t put_probe = 0, ReadCaches::UpperPtr start = {},
                                       MetaReadAccess access = {}) {
  const Slot entry = start ? Slot::internal(start->address(), start->header.capacity, 0)
                           : Slot{co_await read_word(io, root, Purpose::Upper)};
  if (entry.frozen())
    throw RetryRoute{};
  if (!entry.raw) {
    co_await check_node(io, root, 0);
    co_return std::nullopt;
  }

  auto cached_meta = navigation_meta(caches, entry, put_probe, access);
  Bytes wire(cached_meta ? navigation_meta_bytes(caches, access) : entry.read_bytes());
  co_await io.read(remote(entry.address()), wire.data(), wire.size(),
                   cached_meta         ? Purpose::Header
                   : entry.is_extent() ? Purpose::Directory
                                       : Purpose::Upper);
  std::string prefix;
  if (start) {
    uint64_t observed;
    std::memcpy(&observed, wire.data(), sizeof(observed));
    if (observed != start->header.word())
      throw RetryRoute{};
    prefix = start->prefix().substr(0, start->prefix_len - start->header.partial_len);
  }
  std::vector<NodeProof> trace;
  auto result =
      co_await seek(io, entry, std::move(wire), std::move(prefix), key, scan, false,
                    {root, {}, {}, !start}, trace, caches, cursor || put_probe || !scan, put_probe,
                    access);
  if (result && cached_meta) {
    result->cached_meta = std::move(cached_meta);
    result->put_prefix = "";
    result->put_end = 255;
  }
  co_await check_path(
      io, trace, start ? std::nullopt : std::optional<NodeProof>{NodeProof{root, entry.raw, {}}});
  if (result && result->snapshot) {
    if (cursor)
      remember_path(*caches, *cursor, trace, result->snapshot);
    else if (put_probe || !scan)
      cache_verified_path(*caches, trace);
    else
      caches->fill_upper(result->snapshot);
  }
  co_return result;
}

task<ExtentRead> locate_closed(Io &io, r_addr root, std::string_view key, Address address,
                               uint64_t *walks = nullptr) {
  for (unsigned retry = 0; retry < RetryLimit; ++retry) {
    if (walks)
      ++*walks;
    try {
      auto source = co_await locate(io, root, key, false, nullptr, nullptr, ControlBytes);
      if (source) {
        check(source->slot.address() == address, "ART-RA cached overflow lost its Extent");
        co_return std::move(*source);
      }
    } catch (const RetryRoute &) {
    }
    co_await io.pause();
  }
  throw std::runtime_error("ART-RA cached overflow could not locate its Extent");
}

class ScopedNanoseconds {
  using Clock = std::chrono::steady_clock;
  uint64_t *output_;
  Clock::time_point start_{};

public:
  explicit ScopedNanoseconds(uint64_t *output) : output_(output) {
    if (output_)
      start_ = Clock::now();
  }
  ScopedNanoseconds(MaintenanceSample *sample, MaintenancePart part)
      : ScopedNanoseconds(sample ? &sample->ns[size_t(part)] : nullptr) {}
  ~ScopedNanoseconds() {
    if (output_)
      *output_ +=
          std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start_).count();
  }
};

bool parse_views(std::span<const uint8_t> bytes, bool crc, std::vector<RecordView> &rows,
                 bool marked_delta = false) {
  while (!bytes.empty()) {
    const auto row = read_record(bytes, crc);
    if (!row)
      return false;
    const size_t slot = marked_delta ? marked_delta_slot_bytes(row->bytes) : row->bytes;
    if (slot > bytes.size())
      return false;
    if (slot != row->bytes && !std::all_of(bytes.begin() + row->bytes, bytes.begin() + slot,
                                           [](uint8_t byte) { return byte == 0; }))
      return false;
    rows.push_back(*row);
    bytes = bytes.subspan(slot);
  }
  return true;
}

bool parse_bi_delta_payload(std::span<const uint8_t> bytes, const DeltaReadPlan &plan,
                            uint64_t control, std::vector<RecordView> &rows) {
  const auto left = bi_delta::left(control);
  const auto right = bi_delta::right_begin(control);
  check(left <= right && right <= bi_delta::Capacity, "Bi-Delta payload bounds");
  size_t cursor = 0;
  std::optional<size_t> first_right;
  for (unsigned i = 0; i < plan.size; ++i) {
    const auto [lo, hi] = plan.part(i);
    const auto left_end = std::min(hi, left);
    if (lo < left_end && !parse_views(bytes.subspan(cursor, left_end - lo), true, rows, true))
      return false;
    const auto right_start = std::max(lo, right);
    if (right_start < hi) {
      if (!first_right)
        first_right = rows.size();
      if (!parse_views(bytes.subspan(cursor + right_start - lo, hi - right_start), true, rows,
                       true))
        return false;
    }
    cursor += hi - lo;
  }
  check(cursor == bytes.size(), "Bi-Delta payload size");
  // A key has one side within a generation. Reverse the right region so that
  // lookup and stable last-write sorting keep the newest version on both sides.
  if (first_right)
    std::reverse(rows.begin() + *first_right, rows.end());
  return true;
}

} // namespace

static auto checked_record(std::span<const uint8_t> slot) -> std::optional<RecordView> {
  const auto row = read_record(slot, true);
  if (!row || marked_delta_slot_bytes(row->bytes) != slot.size() ||
      !std::all_of(slot.begin() + row->bytes, slot.end(), [](uint8_t byte) { return !byte; }))
    return std::nullopt;
  return row;
}

// Published slot order is independent of the placement chosen before witnessing.
// A length overflow is decoded only from a fully read physical region.
bool parse_side_bi_delta_payload(std::span<const uint8_t> bytes, const DeltaReadPlan &plan,
                                 uint64_t control, std::span<const uint8_t> directory,
                                 std::vector<RecordView> &rows, bool *pending_tag,
                                 bool *full_needed) {
  if (bytes.empty())
    return true;
  const auto count = bi_delta::count(control);
  const auto tail = bi_delta::tail(control);
  if (directory.size() < count * sizeof(LengthDsEntry))
    return false;
  const auto descriptor = [&](unsigned i) {
    LengthDsEntry entry;
    std::memcpy(&entry, directory.data() + i * sizeof(entry), sizeof(entry));
    return entry;
  };
  bi_delta::Placements positions;
  for (unsigned i = 0; i < count; ++i) {
    const auto entry = descriptor(i);
    if (!entry.published(true)) {
      if (pending_tag)
        *pending_tag = true;
      return false;
    }
    if (entry.side_length_overflow()) {
      // The planner falls back to both used ends when it cannot decode Len.
      if (bytes.size() != tail) {
        if (full_needed)
          *full_needed = true;
        return false;
      }
      std::vector<RecordView> physical;
      if (!parse_bi_delta_payload(bytes, plan, control, physical) || physical.size() != count)
        return false;
      unsigned left_count = 0, left_bytes = 0;
      while (left_bytes < bi_delta::left(control) && left_count < physical.size())
        left_bytes += marked_delta_slot_bytes(physical[left_count++].bytes);
      if (left_bytes != bi_delta::left(control))
        return false;
      unsigned left_index = 0, right_index = left_count;
      rows.clear();
      for (unsigned j = 0; j < count; ++j) {
        const auto tag = descriptor(j);
        auto &at = tag.right() ? right_index : left_index;
        if (!tag.published(true)) {
          if (pending_tag)
            *pending_tag = true;
          return false;
        }
        if (at >= (tag.right() ? count : left_count))
          return false;
        const auto &row = physical[at++];
        const auto length = marked_delta_slot_bytes(row.bytes);
        if (tag.side_length_overflow() ? encode_marked_ds_len(length) != 0
                                       : tag.side_record_bytes() != length)
          return false;
        rows.push_back(row);
      }
      return left_index == left_count && right_index == count;
    }
    const auto length = entry.side_record_bytes();
    if (!length || positions.left_head + length > positions.right_head)
      return false;
    const auto offset = positions.append(length, entry.right());
    size_t packed = 0;
    for (unsigned part = 0; part < plan.size; ++part) {
      const auto [begin, end] = plan.part(part);
      if (offset >= begin && offset + length <= end) {
        const auto at = packed + offset - begin;
        if (at + length > bytes.size())
          return false;
        const auto row = checked_record(bytes.subspan(at, length));
        if (!row)
          return false;
        rows.push_back(*row);
        break;
      }
      packed += end - begin;
    }
  }
  return positions.matches(control);
}

bool parse_side_ordered_and_tail(std::span<const uint8_t> prefix, std::span<const uint8_t> tail,
                                 const DeltaReadPlan &plan, uint64_t control,
                                 std::span<const uint8_t> directory, std::vector<RecordView> &rows,
                                 bool *pending_tag, bool *full_needed) {
  return parse_views(prefix, true, rows, true) &&
         parse_side_bi_delta_payload(tail, plan, control, directory, rows, pending_tag,
                                     full_needed);
}

namespace {

bool record_key_less(const RecordView &a, const RecordView &b) { return a.key < b.key; }

void sort_delta_last_write(std::vector<RecordView> &rows, const uint8_t *prefix_end = nullptr,
                           tree_group::IoStats *stats = nullptr) {
  auto tail = rows.begin();
  if (prefix_end && rows.size() > 1) {
    tail =
        std::lower_bound(rows.begin(), rows.end(), prefix_end,
                         [](const RecordView &row, const uint8_t *end) { return row.wire < end; });
    if (tail != rows.begin() && !std::is_sorted(rows.begin(), tail, record_key_less)) {
      ++stats->delta_prefix_sort_fallback;
      tail = rows.begin();
    }
  }
  std::stable_sort(tail, rows.end(), record_key_less);
  if (tail != rows.begin()) {
    ++stats->delta_prefix_sort_reused;
    if (tail != rows.end() && record_key_less(*tail, *std::prev(tail))) {
      std::inplace_merge(rows.begin(), tail, rows.end(), record_key_less);
      ++stats->delta_prefix_sort_merged;
    }
  }
  size_t kept = 0;
  for (size_t i = 0; i < rows.size(); ++i)
    if (i + 1 == rows.size() || rows[i].key != rows[i + 1].key)
      rows[kept++] = rows[i];
  rows.resize(kept);
}

// Reuse the Scan's existing stable key sort. Full keys, not DS labels, prove
// obsolescence. Fresh length descriptors identify the physical record ordinal.
uint64_t sort_delta_with_obsolete_proof(std::vector<RecordView> &rows, const ExtentMeta &meta,
                                        const DeltaReadPlan &plan, const Bytes &payload) {
  const unsigned count = Control::Packed::count(meta.control);
  const auto directory = ds_directory(meta);
  if (!meta.length_ds || count > ObsoleteProof::MaxRecords ||
      directory.size() < count * sizeof(LengthDsEntry)) {
    sort_delta_last_write(rows);
    return 0;
  }
  std::array<unsigned, ObsoleteProof::MaxRecords + 1> offsets{};
  for (unsigned i = 0; i < count; ++i) {
    LengthDsEntry entry;
    std::memcpy(&entry, directory.data() + i * sizeof(entry), sizeof(entry));
    if (!entry.published() || entry.record_bytes() < Control::Packed::kMinRecordBytes) {
      sort_delta_last_write(rows);
      return 0;
    }
    offsets[i + 1] = offsets[i] + entry.record_bytes();
  }
  if (offsets[count] != Control::tail(meta.control, true)) {
    sort_delta_last_write(rows);
    return 0;
  }
  const auto ordinal = [&](const RecordView &row) {
    const unsigned local = row.wire - payload.data();
    unsigned position = 0, physical = UINT32_MAX;
    for (unsigned i = 0; i < plan.size; ++i) {
      const auto [lo, hi] = plan.part(i);
      if (local >= position && local < position + hi - lo) {
        physical = lo + local - position;
        break;
      }
      position += hi - lo;
    }
    const auto end = offsets.begin() + count;
    const auto at = std::lower_bound(offsets.begin(), end, physical);
    check(at != end && *at == physical, "ART-RA observed proof record ordinal");
    return unsigned(at - offsets.begin());
  };
  std::stable_sort(rows.begin(), rows.end(), record_key_less);
  size_t kept = 0;
  uint64_t learned = 0;
  for (size_t i = 0; i < rows.size(); ++i) {
    if (i + 1 < rows.size() && rows[i].key == rows[i + 1].key)
      learned += meta.obsolete->publish(ordinal(rows[i]), ordinal(rows[i + 1]));
    else
      rows[kept++] = rows[i];
  }
  rows.resize(kept);
  return learned;
}

void sample_query_meta(Coverage *coverage, const ExtentMeta &meta, size_t bytes) {
  if (!coverage || !coverage->sample_query_local)
    return;
  auto &s = coverage->query_local;
  if (s.meta_seen++ % 1024)
    return;
  ++s.meta_samples;
  s.meta_wire_bytes += bytes;
  s.meta_records += meta.N;
  s.locator_bytes += meta.locator.size();
  s.pos_bytes += meta.pos_bytes();
  s.range_prefix_bytes += meta.range.prefix.size();
  s.ds_bytes += meta.ds.size();
}

unsigned end_rank(unsigned first, size_t count, unsigned n) {
  return first + std::min<size_t>(count, n - first);
}

int project(Range range, std::string_view key) {
  auto projection = tree_extent::ds12::projection(range.lower_bound(), range.upper_bound(), 16);
  projection.bits = 22;
  return projection.code(key);
}

struct DeltaSpan {
  unsigned begin, end;
};

DeltaSpan plan_delta(const ExtentMeta &meta, bool ds, std::string_view key, bool exact) {
  const auto tail = Control::tail(meta.control, ds);
  if (!ds || !tail)
    return {0, tail};

  const unsigned count = Control::Packed::count(meta.control);
  if (!count || count > meta.ds.size() / sizeof(DsEntry))
    return {0, tail};
  const int code = project(meta.range, key);
  unsigned first = tail, end = 0, previous = 0;
  bool previous_selected = false;
  for (unsigned i = 0; i < count; ++i) {
    DsEntry entry;
    std::memcpy(&entry, meta.ds.data() + i * sizeof(entry), sizeof(entry));
    const auto offset = entry.offset();
    if (!entry.published() || offset >= tail || (i == 0 && offset != 0) ||
        (i && offset < previous + Control::Packed::kMinRecordBytes))
      return {0, tail};
    if (previous_selected)
      end = offset;
    previous_selected = exact ? int(entry.code()) == code : int(entry.code()) >= code;
    if (previous_selected)
      first = std::min(first, offset);
    previous = offset;
  }
  if (tail < previous + Control::Packed::kMinRecordBytes)
    return {0, tail};
  if (previous_selected)
    end = tail;
  return first < end ? DeltaSpan{first, end} : DeltaSpan{0, 0};
}

struct PrefetchedExtent {
  ReadCaches::UpperPtr parent;
  UpperSlot child;
  ReadCaches::MetaPtr cached;
  Bytes wire;
  uint64_t upper_word = 0;
  bool issued = false;
};

void discard_prefetch(std::optional<PrefetchedExtent> &pending, Coverage &coverage) {
  if (pending && pending->issued) {
    ++coverage.prefetch.unused;
    coverage.prefetch.unused_bytes += ControlBytes + pending->wire.size();
  }
  pending.reset();
}

bool second_delta_catalog(const Io &io, const tree_group::DpuOrderedDeltaView &view) {
  return (view.reserved & tree_group::DpuOrderedDeltaSecondCatalog) ||
         view.offset >= io.dpu_ordered_refresh_region;
}

const tree_group::DpuOrderedDeltaView *find_ordered_delta(Io &io, uint64_t extent) {
  ++io.stats.scan_replica.delta_catalog_queries;
  const auto *views = io.dpu_learned_ordered_delta
                          ? io.dpu_learned_ordered_delta->load(std::memory_order_acquire)
                          : io.dpu_ordered_delta_views;
  if (!views)
    return nullptr;
  const auto &table = *views;
  const auto found =
      std::lower_bound(table.begin(), table.end(), extent,
                       [](const auto &view, uint64_t at) { return view.extent < at; });
  return found != table.end() && found->extent == extent ? &*found : nullptr;
}

unsigned tighten_with_rank_credit(Io &io, r_addr address, const ExtentMeta &meta,
                                  const tree_group::DpuOrderedDeltaView &delta, unsigned first,
                                  unsigned last, size_t limit) {
  const auto *directory = io.dpu_rank_credit->load(std::memory_order_acquire);
  if (!directory)
    return last;
  const auto *base = io.dpu_learned_base[address.mem_id]->load(std::memory_order_acquire);
  const auto *entry = base ? base->find(address.p_addr) : nullptr;
  if (!entry || entry->generation != delta.generation || entry->meta_bytes != meta.M ||
      entry->base_bytes != meta.B)
    return last;
  const auto ordinal = entry - base->extents.data();
  uint32_t cut;
  std::memcpy(&cut, directory->data() + sizeof(DpaRankCreditHeader) + ordinal * sizeof(cut),
              sizeof(cut));
  // Append-only refresh preserves all distinct keys in the certified cut.
  // COW changes the Base identity and is rejected above.
  if (!cut || (cut >> 16) > delta.records || uint16_t(cut) > delta.bytes)
    return last;

  constexpr unsigned group = DpaRankCreditGroup;
  auto *counts = directory->data() + sizeof(DpaRankCreditHeader) +
                 base->extents.size() * sizeof(cut) + entry->first_frame;
  const unsigned lower = (first + group - 1) / group;
  if (lower + 1 >= (last - 1) / group + 1)
    return last;
  const unsigned before = lower ? counts[lower - 1] : 0;
  for (unsigned g = lower + 1; g * group < last - 1; ++g) {
    const unsigned added = counts[g - 1] - before;
    if (!added)
      continue;
    const unsigned candidate =
        std::max<size_t>(g * group + 1, first + (limit > added ? limit - added : 0));
    if (candidate < last && candidate - 1 < (g + 1) * group) {
      ++io.rank_credit_clipped;
      io.rank_credit_rows += last - candidate;
      return candidate;
    }
  }
  return last;
}

struct BatchedBlindWitness {
  compact_codec::Result candidate;
  Bytes bytes;
  uint32_t cached_generation = 0;
};

struct ExtentControlRead {
  const tree_group::DpuOrderedDeltaView *replica;
  uint64_t observed = 0;
  bool allow_delta_reuse = false;
  unsigned grown_tail_bytes = 0;
  std::optional<BatchedBlindWitness> witness{};
  bool rank_mismatch = false;
  bool used_ordered_prefix = false;
};

// Only an open, same-generation append preserves the previously captured cut.
unsigned appended_delta_bytes(uint64_t captured, uint64_t observed, const ExtentLayout &layout) {
  if (!Control::readable(observed, layout) ||
      Control::Legacy::state(observed) != ExtentState::Open ||
      Control::Legacy::generation(observed) != Control::Legacy::generation(captured))
    return 0;
  const auto old_tail = Control::Packed::tail(captured);
  const auto new_tail = Control::Packed::tail(observed);
  const auto old_count = Control::Packed::count(captured);
  const auto new_count = Control::Packed::count(observed);
  if (new_tail <= old_tail || new_count <= old_count ||
      new_tail - old_tail < (new_count - old_count) * Control::Packed::kMinRecordBytes)
    return 0;
  return new_tail - old_tail;
}

task<Bytes> read_blind_witness(Io &io, r_addr address, const ExtentMeta &meta, unsigned rank) {
  check(rank < meta.N, "ART-RA B witness rank");
  const auto begin = meta.pos(rank);
  Bytes bytes(meta.pos(rank + 1) - begin);
  co_await io.read(address + meta.M + begin, bytes.data(), bytes.size(), Purpose::Base);
  co_return bytes;
}

compact_codec::Result prove_blind_rank(const ExtentMeta &meta, std::string_view key,
                                       const compact_codec::Result &selection,
                                       std::span<const uint8_t> witness, bool verify_crc,
                                       bool *absent_from_base = nullptr) {
  const auto row = read_record(witness, verify_crc);
  check(row && row->bytes == witness.size(), "ART-RA B witness/POS disagreement");
  if (absent_from_base)
    *absent_from_base = row->key != key;
  const auto rank = compact_codec::refine_from_witness(
      Kind::Blind, meta.locator, key, meta.range.locator_prefix(), selection, row->key);
  check(rank <= meta.N, "ART-RA B witnessed rank");
  return {compact_codec::ResultKind::ExactRank, rank, rank, false};
}

struct BiAppendProbe {
  unsigned bytes;
  unsigned code = 512;
  std::optional<uint64_t> reservation;
  tree_group::BiDeltaReservationTiming timing;
};

task<Bytes> read_append_witness(Io &io, r_addr address, r_addr row, unsigned length,
                                BiAppendProbe *probe) {
  Bytes bytes(length);
  auto *native = probe && bi_delta::side_tagged() && !bi_delta::exact_side_serial()
                     ? dynamic_cast<tree_group::NativeIo *>(&io)
                     : nullptr;
  if (native) {
    const auto request = bi_delta::request(probe->bytes, probe->code >= bi_delta::split_code(0));
    static const bool diagnostics = std::getenv("DMINDEX_ART_RA_BIDELTA_POST_DIAG") != nullptr;
    auto *sample = diagnostics && ((io.stats.bi_append.paired + io.observation.offset) &
                                   io.observation.mask) == 0
                       ? &probe->timing
                       : nullptr;
    probe->reservation =
        co_await native->reserve_ds_witness(address, request, row, bytes.data(), length, sample);
    ++io.stats.bi_append.paired;
  } else {
    co_await io.read(row, bytes.data(), length, Purpose::Base);
  }
  co_return bytes;
}

task<unsigned> witnessed_append_code(Io &io, r_addr address, const ExtentMeta &meta,
                                     const ExtentLayout &layout, std::string_view key,
                                     Coverage *coverage, bool *absent_from_base,
                                     BiAppendProbe *probe) {
  auto selection =
      compact_codec::query(Kind::Blind, meta.locator, key, meta.range.locator_prefix());
  if (probe) {
    check(selection.lo <= meta.N, "ART-RA Bi-Delta candidate rank");
    probe->code = 512u * selection.lo / (meta.N + 1);
  }
  if (absent_from_base)
    *absent_from_base = selection.proven_absent;
  if (selection.kind == compact_codec::ResultKind::SpeculativeCandidate) {
    const auto rank = selection.lo;
    check(rank < meta.N, "ART-RA Put witness rank");
    const auto generation = Control::Legacy::generation(meta.control);
    const auto length = meta.pos(rank + 1) - meta.pos(rank);
    const bool can_cache = io.put_witness_reuse && generation != 0;
    const auto *cached = can_cache ? io.blind_witness_cache->find(address, rank, length) : nullptr;
    if (cached && cached->generation == generation) {
      selection =
          prove_blind_rank(meta, key, selection, std::span(cached->record.data(), cached->bytes),
                           io.validate_query_base_crc, absent_from_base);
      ++io.stats.put_witness_cache_hits;
      io.stats.put_witness_cache_bytes += cached->bytes;
    } else {
      const auto witness = co_await read_append_witness(
          io, address, address + meta.M + meta.pos(rank), length, probe);
      selection = prove_blind_rank(meta, key, selection, witness, io.validate_query_base_crc,
                                   absent_from_base);
      if (can_cache)
        io.blind_witness_cache->remember(address, generation, rank, witness);
      if (coverage) {
        ++coverage->put_rank_witness_reads;
        coverage->put_rank_witness_bytes += witness.size();
      }
    }
  }
  co_return base_relative_delta_code(meta, layout, key,
                                     compact_codec::rank_cell_hint(Kind::Blind, selection, meta.N));
}

static std::array<uint64_t, 6> base_access_counts(const tree_group::IoStats &stats) {
  return {stats.dpu_base_reads,     stats.dpu_base_no_copy,    stats.dpu_base_stale_copy,
          stats.dpu_base_no_saving, stats.dpu_base_ineligible, stats.dpu_base_read_bytes};
}

// This decision is made from the requested length and survives Extent crossings.
struct ScanReplicaRoute {
  bool delta_eligible = true;
  bool direct_only = false;
};

task<std::vector<Record>>
read_rows(Io &io, r_addr address, ExtentMeta meta, const ExtentLayout &layout, std::string_view key,
          size_t count, bool exact, Coverage *coverage, PrefetchedExtent *next = nullptr,
          bool partial_prefix = false, ScanReplicaRoute replicas = {},
          ExtentControlRead *control_read = nullptr,
          const tree_group::DpuOrderedDeltaView *replica_ds = nullptr,
          BatchedBlindWitness *batched_witness = nullptr, ReadCaches *cache = nullptr,
          const CachedBaseMeta *held = nullptr, size_t header_read = 0) {
  if (!Control::readable(meta.control, layout))
    throw RetryRoute{};
  const bool bidirectional = bi_delta::enabled();
  if (bidirectional) {
    const bool hot_base_only = bi_delta::side_tagged() && io.dpu_hot_scan_mode &&
                               io.dpu_full_scan_enabled && !io.dpu_ordered_delta &&
                               !io.dpu_online_ordered_delta;
    const bool direct_or_ordered =
        (!io.dpu_delta_enabled || (io.dpu_ordered_delta && io.dpu_online_ordered_delta)) &&
        (!io.dpu_full_scan_enabled || io.dpu_online_ordered_delta) && !io.dpu_hot_scan_mode;
    check((hot_base_only || direct_or_ordered) && !control_read && !io.dpu_delta_body_cache &&
              !io.dpu_rank_credit,
          "Bi-Delta requires Direct, Base-only Hot, or live ordered Delta under captured Control");
  }
  // The caller pins held and the DPU revision until this traversal finishes.
  // The local descriptors are never authoritative for a newer generation.
  const bool d2 = cache && cache->d2() && layout.length_ds && layout.base_relative_ds;
  const tree_group::DpuOrderedDeltaView *live_view = nullptr;
  bool from_sidecar = false;
  Bytes joined_ds;
  if (d2) {
    check(!control_read && !replica_ds && !meta.refined_ds && !meta.calibrated_ds,
          "D2 prefix incompatible reader mode");
    const auto slots = Control::Packed::count(meta.control);
    const auto bytes = Control::tail(meta.control, true);
    const auto generation = Control::Legacy::generation(meta.control);
    auto &observations = io.stats.prefix_metrics;
    constexpr size_t stride = sizeof(LengthDsEntry);
    const size_t needed = slots * stride;
    check(needed <= layout.ds_bytes() && (!slots == !bytes), "D2 Control coverage");
    if (!exact && replicas.delta_eligible && io.dpu_ordered_delta) {
      live_view = find_ordered_delta(io, address.p_addr);
      if (live_view && live_view->reserved && io.dpu_ordered_delta_ds &&
          live_view->generation == generation && live_view->records <= slots &&
          live_view->records && live_view->bytes <= bytes) {
        const auto &view = *live_view;
        const auto *tags =
            second_delta_catalog(io, view) ? io.dpu_ordered_refresh_ds : io.dpu_ordered_delta_ds;
        const auto start =
            dpa_ordered_delta_ds_start(view.reserved & ~tree_group::DpuOrderedDeltaSecondCatalog);
        const size_t offset = stride * size_t(start - 1), length = stride * size_t(view.records);
        check(start && tags && offset <= tags->size() && length <= tags->size() - offset,
              "D2 sidecar bounds");
        const auto ds = std::span<const uint8_t>(*tags).subspan(offset, length);
        const auto cut = bi_delta::published_cut(ds.data(), view.records, view.bytes);
        from_sidecar = cut.records == view.records && cut.bytes == view.bytes &&
                       (!bidirectional || bi_delta::cut_fits_control(cut, meta.control)) &&
                       (slots != view.records || bytes == view.bytes);
        if (!from_sidecar) {
          ++observations.sidecar_rejected;
          live_view = nullptr;
        } else if (held) {
          meta.ds = ds;
          ++io.stats.scan_replica.delta_sidecars;
          io.stats.dpu_delta_ds_only_uses += bool(view.reserved & DpaOrderedDeltaDsOnly);
        }
      }
    }
    if (!held) {
      ++observations.cold;
      ExtentMeta store = meta;
      if (from_sidecar)
        store.ds = {};
      cache->fill_meta(art8::local(address), store,
                       coverage ? coverage->meta_admission_sample() : nullptr);
    } else {
      const bool ahead = header_read > ControlBytes;
      check(header_read == ControlBytes || (exact && bi_delta::side_tagged() &&
                                            header_read == ControlBytes + layout.ds_bytes() &&
                                            meta.ds.size() == layout.ds_bytes()),
            "D2 header must contain a live Control and, only for point reads, optionally its full "
            "DS");
      ++observations.hits;
      observations.control_B += ControlBytes;
      const auto prior = held->observed_control();
      if (prior && Control::Legacy::generation(prior) != generation) {
        ++observations.generation_retries;
        cache->erase_retired_meta(art8::local(address));
        throw RetryRoute{};
      }
      if (exact && bi_delta::side_tagged()) {
        const bool grew = slots > held->descriptor_count();
        cache->observe_growth(art8::local(address), grew);
        if (ahead && coverage) {
          ++coverage->ds_ahead;
          coverage->ds_ahead_bytes += header_read - ControlBytes;
        }
      }
      if (ahead) {
        // A contiguous READ is not a snapshot. Accept only published slots
        // through the captured count. Holes still go through the suffix loop.
        meta.ds = meta.ds.first(needed);
        const auto published = CachedBaseMeta::published_ds_entries(meta);
        check(published <= slots, "DS prefetch overrun");
        meta.ds = meta.ds.first(published * stride);
        if (published == slots && slots > held->descriptor_count()) {
          if (coverage)
            ++coverage->ds_ahead_used;
          cache->refresh_prefix(art8::local(address), held, meta);
        }
      } else if (from_sidecar) {
        // A catalog that arrived after the cache fill supersedes the private
        // DS copy. Keep its locator and POS, dropping DS on the first revisit.
        if (held->descriptor_count()) {
          ExtentMeta strip = meta;
          strip.ds = {};
          cache->refresh_prefix(art8::local(address), held, strip);
          ++observations.detached;
        }
      } else if (!prior || !Control::readable(prior, layout) ||
                 Control::Packed::count(prior) > slots || Control::tail(prior, true) > bytes ||
                 (bidirectional &&
                  (bi_delta::left(prior) > bi_delta::left(meta.control) ||
                   bi_delta::right_begin(prior) < bi_delta::right_begin(meta.control)))) {
        // A concurrent refill can be newer than this scan. The captured
        // control still governs the operation. Never substitute a newer cut.
        meta.ds = {};
      }
      check(meta.ds.size() <= needed && meta.ds.size() % stride == 0, "D2 cached descriptor span");
      const size_t already = meta.ds.size();
      observations.known_B += already;
      if (!needed)
        ++observations.empty;
      else if (needed == already) {
        if (from_sidecar)
          ++observations.live;
        else
          ++observations.local;
      } else {
        ++observations.partial;
        observations.shortened += already != 0;
        joined_ds.resize(needed);
        if (already)
          std::memcpy(joined_ds.data(), meta.ds.data(), already);
        // Control and a suffix after a cached prefix are non-contiguous.
        // Do not touch the unused part of the DS, or slots after this capture.
        size_t at = already;
        for (unsigned attempt = 0;; ++attempt) {
          ++observations.suffix_reads;
          observations.suffix_B += needed - at;
          co_await io.read(address + ControlBytes + at, joined_ds.data() + at, needed - at,
                           Purpose::Header);
          meta.ds = joined_ds;
          const unsigned seen = CachedBaseMeta::published_ds_entries(meta);
          if (seen == slots)
            break;
          LengthDsEntry next{};
          std::memcpy(&next, joined_ds.data() + stride * seen, sizeof(next));
          if (next.published(bi_delta::side_tagged())) {
            // Unrepresentable lengths: fall back through the original
            // complete-body path and its CRC/slot-order checks.
            ++observations.invalid;
            break;
          }
          check(attempt < RetryLimit, "D2 captured reservation did not publish");
          ++observations.pending;
          at = stride * seen;
          co_await io.pause();
        }
        if (!from_sidecar && CachedBaseMeta::published_ds_entries(meta) == slots)
          cache->refresh_prefix(art8::local(address), held, meta);
      }
    }
  }
  auto *audit = exact ? nullptr : io.base_access_audit;
  const auto before_audit = audit ? base_access_counts(io.stats) : std::array<uint64_t, 6>{};
  auto *observation =
      coverage && coverage->sample_query_local && coverage->query_local.local_seen++ % 1024 == 0
          ? &coverage->query_local
          : nullptr;
  auto *local_ns = observation ? &observation->local_ns : nullptr;
  if (observation)
    ++observation->local_samples;

  // The old address and the captured prefix stay readable after replacement.
  // A reservation visible in control may still be completing its record WRITE.
  compact_codec::Result selection{compact_codec::ResultKind::ExactRank, 0, 0, false};
  if (batched_witness) {
    if (coverage && coverage->sample_query_local)
      ++coverage->query_local.locator_calls;
    selection = batched_witness->candidate;
  } else if (!meta.locator.empty()) {
    if (coverage && coverage->sample_query_local)
      ++coverage->query_local.locator_calls;
    if (observation)
      ++observation->locator_samples;
    ScopedNanoseconds timer(observation ? &observation->locator_ns : nullptr);
    selection = compact_codec::query(layout.codec, meta.locator, key, meta.range.locator_prefix());
  }
  check(selection.lo <= selection.hi && selection.hi <= meta.N, "ART-RA locator rank bound");
  Bytes witness;
  unsigned witness_rank = meta.N;
  if (layout.base_relative_ds && layout.codec == Kind::Blind &&
      selection.kind == compact_codec::ResultKind::SpeculativeCandidate) {
    witness_rank = selection.lo;
    if (control_read && io.dpu_overlap_grown_tail) {
      check(!batched_witness && witness_rank < meta.N, "ART-RA overlapped B witness geometry");
      const auto bytes = meta.pos(witness_rank + 1) - meta.pos(witness_rank);
      control_read->witness.emplace(BatchedBlindWitness{selection, Bytes(bytes)});
      // Plan from this rank provisionally. The witness and live Control
      // must both validate the plan before any of the bytes can be used.
      selection = {compact_codec::ResultKind::ExactRank, witness_rank, witness_rank, false};
    } else {
      if (batched_witness)
        witness = std::move(batched_witness->bytes);
      else
        witness = co_await read_blind_witness(io, address, meta, witness_rank);
      selection = prove_blind_rank(meta, key, selection, witness, io.validate_query_base_crc);
      const bool from_cache = batched_witness && batched_witness->cached_generation;
      io.stats.batched_blind_used += batched_witness && !from_cache;
      if (from_cache) {
        ++io.stats.blind_witness_cache_hits;
        io.stats.blind_witness_cache_bytes += witness.size();
      } else {
        if (io.scan_witness_reuse && !exact && !control_read)
          io.blind_witness_cache->remember(address, Control::Legacy::generation(meta.control),
                                           witness_rank, witness);
        if (coverage && coverage->sample_query_local) {
          ++coverage->query_local.rank_witness_reads;
          coverage->query_local.rank_witness_bytes += witness.size();
        }
      }
    }
  }
  const bool speculative = selection.kind == compact_codec::ResultKind::SpeculativeCandidate;
  const unsigned first = selection.lo;
  unsigned last = exact && selection.proven_absent ? first : end_rank(selection.hi, count, meta.N);
  const auto trim_base = [&](unsigned end) {
    if (end < last) {
      ++io.stats.ds_fp_clipped;
      io.stats.ds_fp_rows += last - end;
      io.stats.ds_fp_saved_bytes += meta.pos(last) - meta.pos(end);
      last = end;
    }
  };
  if (layout.fingerprint_ds && !exact && selection.lo == selection.hi && meta.N >= 2) {
    static const bool clip = [] {
      const auto *flag = std::getenv("DMINDEX_ART_RA_DS_FINGERPRINT");
      return flag && std::string_view(flag) == "clip";
    }();
    if (clip)
      trim_base(fingerprint_scan_end(meta, first, last, count));
  }
  unsigned first_pos;
  {
    ScopedNanoseconds timer(observation ? &observation->pos_ns : nullptr);
    first_pos = meta.pos(first);
  }
  constexpr unsigned LowerBoundOnly = 4;
  static const unsigned ds_plan_mode = [] {
    const char *raw = std::getenv("DMINDEX_ART_RA_DS_PLAN");
    if (!raw)
      return 2U;
    if (std::string_view(raw) == "legacy")
      return 0U;
    if (std::string_view(raw) == "base-bound-1")
      return 1U;
    if (std::string_view(raw) == "base-bound-2")
      return 2U;
    if (std::string_view(raw) == "full-used")
      return 3U;
    if (std::string_view(raw) == "lower-bound-1")
      return LowerBoundOnly;
    throw std::runtime_error("ART-RA unknown DS plan mode");
  }();
  OrderedDeltaStats *ordered_stats = nullptr;
  const OrderedDeltaView *prefix_view = nullptr;
  const tree_group::DpuOrderedDeltaView *dpu_prefix = nullptr;
  OrderedDeltaSelection prefix_selection;
  static const bool audit_ordered = [] {
    const auto *mode = std::getenv("DMINDEX_ART_RA_DPU_ORDERED_AUDIT");
    return mode && std::string_view(mode) == "1";
  }();
  auto *ordered_audit = !exact && !replicas.direct_only && io.dpu_ordered_delta && audit_ordered
                            ? &io.stats.ordered_delta_audit
                            : nullptr;
  const bool audit_sample = ordered_audit && ((ordered_audit->visits++ & 127u) == 1);
  bool audit_has_copy = false;
  unsigned exact_candidate_bytes = 0;
  if (!replicas.direct_only && coverage && coverage->ordered_delta_views) {
    ordered_stats = &coverage->ordered_delta_stats.at(coverage->ordered_delta_interval);
    const bool sample = (ordered_stats->visits++ & 1023) == 0;
    if (sample)
      ++ordered_stats->lookup_samples;
    ScopedNanoseconds timer(sample ? &ordered_stats->lookup_ns : nullptr);
    const auto &table = *coverage->ordered_delta_views;
    const auto found =
        std::lower_bound(table.begin(), table.end(), uint64_t(address.p_addr),
                         [](const auto &view, uint64_t at) { return view.extent < at; });
    const auto count = Control::Packed::count(meta.control);
    const auto tail = Control::tail(meta.control, true);
    if (found != table.end() && found->extent == address.p_addr &&
        found->generation == Control::Legacy::generation(meta.control) && found->count <= count &&
        found->bytes <= tail) {
      ++ordered_stats->matched;
      ordered_stats->grown += tail > found->bytes;
      prefix_view = &*found;
      prefix_selection.count = found->count;
      prefix_selection.bytes = found->bytes;
    }
  }
  if (!exact && replicas.delta_eligible && io.dpu_ordered_delta) {
    const auto *found = d2           ? live_view
                        : replica_ds ? replica_ds
                                     : (control_read ? control_read->replica
                                                     : find_ordered_delta(io, address.p_addr));
    audit_has_copy = found && !(found->reserved & DpaOrderedDeltaDsOnly);
    if (audit_has_copy && found->generation == Control::Legacy::generation(meta.control) &&
        found->records <= Control::Packed::count(meta.control) &&
        found->bytes <= Control::tail(meta.control, true)) {
      dpu_prefix = &*found;
      prefix_selection.count = found->records;
      prefix_selection.bytes = found->bytes;
    }
  }
  if (dpu_prefix && !exact && last > first &&
      selection.kind == compact_codec::ResultKind::ExactRank && selection.lo == selection.hi &&
      address.mem_id < io.dpu_mn_count && io.dpu_rank_credit && io.dpu_learned_base[address.mem_id])
    last = tighten_with_rank_credit(io, address, meta, *dpu_prefix, first, last, count);
  if (replica_ds && !dpu_prefix) {
    prefix_selection.count = replica_ds->records;
    prefix_selection.bytes = replica_ds->bytes;
  }
  auto *reuse_probe = coverage && exact ? coverage->delta_prefix_probe : nullptr;
  if (reuse_probe) {
    check(!prefix_view && !io.dpu_delta_enabled && layout.length_ds && layout.base_relative_ds &&
              ds_plan_mode == 2,
          "Delta prefix probe layout");
    prefix_selection.count = Control::Packed::count(meta.control);
    prefix_selection.bytes = Control::tail(meta.control, true);
  }
  constexpr auto span_saving = [](const char *flag) {
    const auto *raw = std::getenv(flag);
    if (!raw)
      return 0u;
    const std::string_view text(raw);
    check(!text.empty() && text.find_first_not_of("0123456789") == text.npos,
          "Delta miss span byte threshold");
    const auto bytes = std::stoul(raw);
    check(bytes && bytes <= 4096, "Delta miss span byte threshold bounds");
    return unsigned(bytes);
  };
  static const unsigned miss_span_saving = span_saving("DMINDEX_ART_RA_DPU_DELTA_MISS_SPAN_SAVING");
  static const unsigned miss_third_saving =
      span_saving("DMINDEX_ART_RA_DPU_DELTA_MISS_THIRD_SAVING");
  const bool split_on_miss = miss_span_saving && ds_plan_mode == 1 && !exact && !dpu_prefix &&
                             !prefix_view && !control_read;
  std::pair<unsigned, unsigned> next_gap{};
  DeltaReadPlan planned;
  std::vector<std::pair<unsigned, unsigned>> selected_parts;
  unsigned selected_bytes = 0;
  bool merge_adjacent = false;
  std::function<void(unsigned, unsigned)> selected;
  const bool dpu_candidate = replicas.delta_eligible && io.dpu_delta_enabled &&
                             !io.dpu_delta_prefill_empty && !io.dpu_hot_scan_mode &&
                             !io.dpu_ordered_delta && (!io.dpu_scan_credit || !exact);
  // Even reading all of Delta cannot be worth an RPC below this byte bound.
  const bool short_rpc_tail =
      dpu_candidate && io.dpu_delta_skip_short_plan &&
      Control::tail(meta.control, layout.ds) < *io.dpu_delta_min_saving + MinDeltaRpcBytes;
  if ((dpu_candidate && !short_rpc_tail) || reuse_probe) {
    selected_parts.reserve(Control::Packed::count(meta.control));
    merge_adjacent = dpu_candidate && !reuse_probe && io.dpu_delta_min_saving;
    selected = [&](unsigned a, unsigned b) {
      selected_bytes += b - a;
      if (merge_adjacent && !selected_parts.empty() && selected_parts.back().second == a)
        selected_parts.back().second = b;
      else
        selected_parts.emplace_back(a, b);
    };
  }
  if (audit_sample) {
    check(!selected, "ordered Delta audit cannot share the RPC candidate collector");
    selected = [&](unsigned begin, unsigned end) { exact_candidate_bytes += end - begin; };
  }
  {
    ScopedNanoseconds timer(observation ? &observation->ds_plan_ns : nullptr);
    const bool rank_tag_scan =
        layout.new_key_bit_ds && !exact && selection.lo == selection.hi && meta.N >= 2;
    const bool sampled_tag = rank_tag_scan && ((++io.stats.ds_tag_plan_seen & 1023u) == 1);
    io.stats.ds_tag_plan_samples += sampled_tag;
    ScopedNanoseconds tag_timer(sampled_tag ? &io.stats.ds_tag_plan_ns : nullptr);

    bool tag_planned = false;
    if (rank_tag_scan) {
      const auto reserved = Control::Packed::count(meta.control);
      unsigned end = last;
      enum class TagPlan { Fused, PartialPrefix, Legacy };
      static const auto tag_mode = [] {
        const auto *flag = std::getenv("DMINDEX_ART_RA_DS_TAG_PLAN");
        if (!flag || std::string_view(flag) == "fused")
          return TagPlan::Fused;
        if (std::string_view(flag) == "partial-prefix")
          return TagPlan::PartialPrefix;
        return TagPlan::Legacy;
      }();
      if (tag_mode != TagPlan::Legacy && ds_plan_mode == 1 &&
          selection.kind == compact_codec::ResultKind::ExactRank &&
          (!split_on_miss || !miss_third_saving) && !prefix_view && !dpu_prefix && !replica_ds &&
          !control_read && !reuse_probe && !selected && !meta.obsolete && !meta.refined_ds) {
        const bool truncated = reserved > ds_directory(meta).size() / sizeof(LengthDsEntry);
        if ((tag_mode == TagPlan::Fused && !truncated) ||
            (tag_mode == TagPlan::PartialPrefix && truncated && !split_on_miss)) {
          tag_planned =
              plan_rank_tagged_scan(meta, first, end, count, truncated, split_on_miss, planned);
          if (tag_planned) {
            if (truncated) {
              ++io.stats.ds_tag_partial;
              io.stats.ds_tag_partial_saved_bytes +=
                  Control::Packed::tail(meta.control) - planned.bytes;
              io.stats.ds_tag_partial_unknown_bytes += planned.unknown_bytes;
            } else {
              ++io.stats.ds_tag_fused;
            }
          }
        }
      }
      if (!tag_planned) {
        // A sidecar certifies only its same-generation published prefix.
        // The live Control can include a newer suffix with unknown tags.
        end = rank_tag_scan_end(meta, first, last, count,
                                replica_ds ? replica_ds->records : reserved);
        io.stats.ds_fp_sidecar_clipped += replica_ds && end < last;
      }
      trim_base(end);
    }
    if (!tag_planned) {
      const bool partial_missing =
          partial_prefix && layout.ds && !meta.length_ds &&
          Control::Packed::count(meta.control) > ds_directory(meta).size() / sizeof(DsEntry);
      if (meta.refined_ds || layout.base_relative_ds || layout.calibrated_ds ||
          (ds_plan_mode && layout.ds && (!exact || partial_missing))) {
        auto planned_meta = meta;
        bi_delta::PublishedCut bi_cut{};
        if (replica_ds) {
          if (bidirectional) {
            const auto directory = ds_directory(meta);
            check(directory.size() >= 2 * replica_ds->records, "Bi-Delta sidecar descriptor span");
            bi_cut =
                bi_delta::published_cut(directory.data(), replica_ds->records, replica_ds->bytes);
            check(bi_cut.records == replica_ds->records && bi_cut.bytes == replica_ds->bytes &&
                      bi_delta::cut_fits_control(bi_cut, meta.control),
                  "Bi-Delta sidecar published cut");
            planned_meta.control = bi_delta::make(replica_ds->generation, 1, bi_cut.bytes,
                                                  bi_cut.records, bi_cut.left_bytes);
          } else {
            planned_meta.control = Control::Packed::make(replica_ds->generation, ExtentState::Open,
                                                         replica_ds->bytes, replica_ds->records);
          }
        }
        const unsigned spans = ds_plan_mode == 2 || ds_plan_mode == 3 || split_on_miss ||
                                       (bidirectional && miss_span_saving)
                                   ? 2U
                                   : 1U;
        planned = plan_delta_read(
            planned_meta, layout, key, exact, last, ds_plan_mode != LowerBoundOnly, spans,
            meta.N >= 2 && (layout.base_relative_ds || meta.refined_ds)
                ? std::optional(compact_codec::rank_cell_hint(layout.codec, selection, meta.N))
                : std::nullopt,
            partial_prefix, ds_plan_mode == 3, selected,
            (prefix_view || dpu_prefix || replica_ds || reuse_probe) ? &prefix_selection : nullptr,
            split_on_miss && miss_third_saving ? &next_gap : nullptr);
        if (replica_ds) {
          const auto tail = Control::Packed::tail(meta.control);
          const auto count = Control::Packed::count(meta.control);
          if (planned.fallback || !prefix_selection.cut_verified) {
            dpu_prefix = nullptr;
            planned = {};
            if (bidirectional) {
              planned = bi_delta_full(meta.control, true);
            } else if (tail) {
              planned.spans[0] = {0, tail};
              planned.bytes = tail;
              planned.size = 1;
            }
            planned.fallback = true;
          } else if (bidirectional && tail > replica_ds->bytes) {
            const auto extra = bi_delta_tail(meta.control, bi_cut);
            remember_bi_tail(prefix_selection, extra);
            merge_bi_tail(planned, extra);
            planned.partial = true;
            planned.unknown_bytes = extra.bytes;
            planned.candidates += count - replica_ds->records;
          } else if (tail > replica_ds->bytes) {
            // The catalog certifies only the captured prefix. The current suffix
            // may contain any rank code, including another write of an old key.
            prefix_selection.tail_begin = replica_ds->bytes;
            prefix_selection.tail_end = tail;
            if (!planned.size) {
              planned.spans[0] = {replica_ds->bytes, replica_ds->bytes};
              planned.size = 1;
            }
            auto &end = planned.spans[planned.size - 1].second;
            planned.bytes += tail - end;
            end = tail;
            planned.partial = true;
            planned.unknown_bytes = tail - replica_ds->bytes;
            planned.candidates += count - replica_ds->records;
          }
        }
      } else {
        const auto span = plan_delta(meta, layout.ds, key, exact);
        if (span.begin < span.end) {
          planned.spans[0] = {span.begin, span.end};
          planned.size = 1;
          planned.bytes = span.end - span.begin;
        }
      }
    }
  }
  if ((split_on_miss || (bidirectional && miss_span_saving)) && planned.size == 2) {
    const auto gap = planned.spans[1].first - planned.spans[0].second;
    if (gap < miss_span_saving) {
      planned.spans[0].second = planned.spans[1].second;
      planned.bytes += gap;
      planned.size = 1;
    } else {
      ++io.stats.dpu_delta_miss_split_reads;
      io.stats.dpu_delta_miss_split_saved_bytes += gap;
      const auto extra = next_gap.second - next_gap.first;
      if (miss_third_saving && extra >= miss_third_saving && !planned.partial &&
          !planned.fallback) {
        for (const auto &[begin, end] : planned.spans) {
          if (begin < next_gap.first && next_gap.second < end) {
            planned.payload_parts.emplace_back(begin, next_gap.first);
            planned.payload_parts.emplace_back(next_gap.second, end);
          } else {
            planned.payload_parts.emplace_back(begin, end);
          }
        }
        check(planned.payload_parts.size() == 3, "Third Delta read must skip one interior gap");
        planned.size = 3;
        planned.bytes -= extra;
        ++io.stats.dpu_delta_miss_third_reads;
        io.stats.dpu_delta_miss_third_saved_bytes += extra;
      }
    }
  }
  // Physical order is different on the two ends. The last qualifying
  // descriptor in reservation order is the only candidate that, on a
  // full-key match, can settle the search before reading older records.
  if (exact && d2 && bi_delta::side_tagged() && planned.candidates > 1 && !planned.fallback &&
      !planned.partial && planned.newest.second && !reuse_probe && !control_read) {
    const auto [offset, bytes] = planned.newest;
    const auto location = meta.M + meta.B + offset;
    Bytes slot(bytes);
    co_await io.read(address + location, slot.data(), bytes, Purpose::Delta);
    auto row = checked_record(slot);
    if (row && row->key == key) {
      if (layout.codec == Kind::Blind) {
        cache->remember_position(
            key, ReadCaches::Position::make(art8::local(address), meta.control, location, bytes,
                                            meta.M + meta.B, planned.point_code,
                                            !held || held->observed_control() != meta.control));
      }
      if (coverage) {
        ++coverage->newest_ok;
        auto &plans = coverage->delta_plans;
        ++plans.calls;
        plans.bytes += bytes;
        plans.candidates += planned.candidates;
        coverage->witness.note(meta.control, Control::tail(meta.control, layout.ds));
      }
      std::vector<Record> out;
      out.push_back({std::string(row->key), std::string(row->value)});
      co_return out;
    }
    // An equal rank code is not an equal key. Retain the original plan.
    if (coverage)
      ++coverage->newest_miss;
  }
  if (coverage && layout.ds) {
    auto &stats = coverage->delta_plans;
    ++stats.calls;
    stats.bounded += planned.bounded;
    stats.fallback += planned.fallback;
    stats.zero += planned.size == 0;
    stats.two += planned.size == 2;
    stats.bytes += planned.bytes;
    stats.candidates += planned.candidates;
    stats.obsolete_skipped += planned.obsolete_skipped;
    stats.partial += planned.partial;
    stats.unknown_bytes += planned.unknown_bytes;
  }
  if (reuse_probe) {
    const auto observe = [&](unsigned kind, const DeltaReadPlan &p,
                             const OrderedDeltaSelection &full) {
      auto &totals = reuse_probe->counts[kind];
      ++totals.visits;
      totals.original_bytes += p.bytes;
      totals.original_reads += p.size;
      if (p.fallback || p.partial || !full.cut_verified)
        return;
      ++totals.complete;
      if (!full.selected || !p.size || (p.bytes == full.selected && p.size == 1))
        return;
      check(p.size <= 2 && full.selected <= p.bytes && selected_parts.size() == p.candidates &&
                selected_parts.size() <= 170,
            "Delta prefix probe candidate contract");
      const DeltaPrefixEvent event{
          address.p_addr,       uint16_t(Control::Legacy::generation(meta.control)),
          uint16_t(full.bytes), uint16_t(p.bytes),
          uint8_t(p.size),      uint8_t(selected_parts.size()),
          uint8_t(kind)};
      auto &bytes = reuse_probe->events;
      const auto offset = bytes.size();
      bytes.resize(offset + sizeof(event) + selected_parts.size() * sizeof(uint32_t));
      auto *out = bytes.data() + offset;
      std::memcpy(out, &event, sizeof(event));
      out += sizeof(event);
      unsigned selected_bytes = 0;
      for (auto [lo, hi] : selected_parts) {
        check(lo < hi && hi <= full.bytes, "Delta prefix probe offset bounds");
        const uint32_t piece = lo | (hi << 16);
        std::memcpy(out, &piece, sizeof(piece));
        out += sizeof(piece);
        selected_bytes += hi - lo;
      }
      check(selected_bytes == full.selected, "Delta prefix probe selected bytes");
      ++totals.favorable;
      totals.saved_bytes += p.bytes - full.selected;
      totals.saved_reads += p.size - 1;
    };
    observe(0, planned, prefix_selection);
    // Stable sampling by physical Extent keeps all visits to each sampled version.
    uint64_t hash = address.p_addr;
    hash = (hash ^ (hash >> 30)) * 0xbf58476d1ce4e5b9ULL;
    hash = (hash ^ (hash >> 27)) * 0x94d049bb133111ebULL;
    if (((hash ^ (hash >> 31)) & 15) == 0) {
      selected_parts.clear();
      selected_bytes = 0;
      OrderedDeltaSelection full;
      full.count = prefix_selection.count;
      full.bytes = prefix_selection.bytes;
      const auto hypothetical = plan_delta_read(
          meta, layout, key, false, end_rank(selection.hi, 50, meta.N), true, 2,
          meta.N >= 2
              ? std::optional(compact_codec::rank_cell_hint(layout.codec, selection, meta.N))
              : std::nullopt,
          false, false, selected, &full);
      observe(1, hypothetical, full);
    }
  }
  struct DeltaCredit {
    Io *owner = nullptr;
    unsigned mn = 0;
    void release() noexcept {
      if (owner) {
        owner->release_dpu_delta_credit(mn);
        owner = nullptr;
      }
    }
    ~DeltaCredit() { release(); }
  } credit;
  namespace delta_rpc = tree_group::dpu_delta;
  const bool have_candidates = !planned.fallback && !planned.partial && !selected_parts.empty() &&
                               selected_parts.size() <= delta_rpc::MaxChunks;
  bool offload_delta = dpu_candidate && !short_rpc_tail;
  if (short_rpc_tail && planned.bytes)
    ++io.stats.dpu_short_plan_skips;
  if (offload_delta && planned.bytes && io.dpu_delta_min_saving) {
    // An explicit zero retains exact merged candidates and removes the byte gate.
    const auto request_cost = sizeof(delta_rpc::Header) + sizeof(delta_rpc::Response) +
                              selected_parts.size() * sizeof(delta_rpc::Chunk);
    const auto minimum = *io.dpu_delta_min_saving;
    const bool below_threshold = minimum && planned.bytes < selected_bytes + request_cost + minimum;
    offload_delta = have_candidates && !below_threshold;
    io.stats.dpu_saving_bypassed += minimum && !offload_delta;
  }
  if (offload_delta && planned.bytes && io.dpu_delta_resident) {
    check(have_candidates, "Delta resident lookup requires exact candidate ranges");
    const auto &resident = *io.dpu_delta_resident;
    const auto found =
        std::lower_bound(resident.begin(), resident.end(), uint64_t(address.p_addr),
                         [](const auto &entry, uint64_t extent) { return entry.extent < extent; });
    if (found == resident.end() || found->extent != address.p_addr ||
        found->generation != Control::Legacy::generation(meta.control) ||
        selected_parts.back().second > found->bytes) {
      offload_delta = false;
      ++io.stats.dpu_membership_bypassed;
    }
  }
  if (offload_delta && io.dpu_scan_credit && planned.bytes) {
    credit.mn = address.mem_id;
    offload_delta = io.try_acquire_dpu_delta_credit(credit.mn);
    if (offload_delta)
      credit.owner = &io;
  }
  auto payload_plan = planned;
  if (offload_delta && have_candidates) {
    check(merge_adjacent ? selected_parts.size() <= planned.candidates
                         : selected_parts.size() == planned.candidates,
          "DPU selected record count");
    payload_plan.size = selected_parts.size();
    payload_plan.payload_parts = std::move(selected_parts);
    payload_plan.bytes = selected_bytes;
  }
  const unsigned tail_bytes = prefix_selection.tail_end - prefix_selection.tail_begin;
  const unsigned prefix_read_bytes = prefix_selection.selected + tail_bytes;
  const unsigned prefix_reads =
      1 + (bidirectional ? prefix_selection.bi_tail_count : unsigned(tail_bytes != 0));
  // One additional same-batch READ is worthwhile only for a large
  // reduction relative to the available MN prefix+suffix plan.
  const bool reads_fit = prefix_reads <= planned.size ||
                         ((replica_ds || from_sidecar) &&
                          prefix_read_bytes + io.dpu_ordered_tail_min_saving <= planned.bytes);
  const bool prefix_candidate = (prefix_view || dpu_prefix) && !planned.fallback &&
                                prefix_selection.cut_verified && prefix_selection.selected &&
                                prefix_read_bytes <= planned.bytes;
  bool use_prefix = prefix_candidate && reads_fit &&
                    (prefix_reads < planned.size || prefix_read_bytes < planned.bytes);
  Bytes base(meta.pos(last) - first_pos),
      delta(use_prefix ? prefix_read_bytes : payload_plan.bytes);
  tree_group::DpuDeltaBodyCache::Key reuse_key;
  tree_group::DpuDeltaBodyCache::Hit reused;
  auto *reuse = prefix_candidate && dpu_prefix && !offload_delta &&
                        (!control_read || control_read->allow_delta_reuse)
                    ? io.dpu_delta_body_cache
                    : nullptr;
  // A local hit can cover the extra segment that otherwise makes this
  // ordered plan costlier in remote READs. Keep the original byte bound.
  const bool cache_can_cover_extra = !reads_fit && planned.size + 1 == prefix_reads;
  if (reuse && (use_prefix || cache_can_cover_extra)) {
    reuse_key = {
        address.p_addr, meta.control,      uint32_t(meta.M + meta.B + prefix_selection.tail_begin),
        address.mem_id, dpu_prefix->bytes, dpu_prefix->generation};
    auto body = std::span(delta).first(prefix_read_bytes);
    reused =
        reuse->reuse(reuse_key, prefix_selection.before, body.first(prefix_selection.selected),
                     body.subspan(prefix_selection.selected, tail_bytes), io.stats.dpu_delta_reuse);
    if (!use_prefix && (reused.ordered || reused.tail)) {
      use_prefix = true;
      delta.resize(prefix_read_bytes);
      ++io.stats.dpu_delta_reuse.admitted;
    }
  }
  if (!use_prefix)
    reuse = nullptr;
  if (audit_sample && planned.bytes) {
    using Audit = tree_group::OrderedDeltaAudit;
    const bool known = layout.length_ds && layout.base_relative_ds && !meta.obsolete &&
                       !meta.refined_ds && !planned.fallback && !planned.partial &&
                       (!replica_ds || prefix_selection.cut_verified);
    auto outcome = Audit::Adopted;
    if (use_prefix)
      outcome = Audit::Adopted;
    else if (!replicas.delta_eligible)
      outcome = Audit::Ineligible;
    else if (!audit_has_copy)
      outcome = Audit::Missing;
    else if (!dpu_prefix)
      outcome = Audit::InvalidCopy;
    else if (!known || !prefix_selection.cut_verified)
      outcome = Audit::Unverified;
    else if (!prefix_selection.selected || prefix_read_bytes >= planned.bytes)
      outcome = Audit::NoSaving;
    else
      outcome = Audit::ExtraRead;
    auto &row = ordered_audit->outcomes[outcome];
    ++row.samples;
    row.planned_bytes += planned.bytes;
    row.remaining_mn_bytes += use_prefix ? tail_bytes : planned.bytes;
    if (known) {
      check(exact_candidate_bytes <= planned.bytes, "ordered Delta audit candidate bytes");
      ++row.known;
      row.ideal_saved_bytes += planned.bytes - exact_candidate_bytes;
    }
    if (use_prefix)
      row.prefix_saved_bytes += planned.bytes - prefix_read_bytes;
    if (auto *demand = io.ordered_delta_demand) {
      using Demand = tree_group::OrderedDeltaDemandAudit;
      const bool ready = io.dpu_learned_ordered_delta &&
                         io.dpu_learned_ordered_delta->load(std::memory_order_acquire);
      const auto plan_bytes = use_prefix ? prefix_read_bytes -
                                               (reused.ordered ? prefix_selection.selected : 0) -
                                               (reused.tail ? tail_bytes : 0)
                                         : planned.bytes;
      const auto plan_reads = use_prefix
                                  ? unsigned(!reused.ordered) + unsigned(tail_bytes && !reused.tail)
                                  : planned.size;
      check(planned.bytes <= 4096 && plan_bytes <= 4096 && exact_candidate_bytes <= 4096,
            "Ordered Delta demand record bounds");
      demand->visits.push_back(
          {address.p_addr, meta.control, demand->operation, uint16_t(planned.bytes),
           uint16_t(known ? exact_candidate_bytes : 0),
           uint16_t(dpu_prefix ? dpu_prefix->bytes : 0), uint16_t(plan_bytes), uint8_t(outcome),
           uint8_t((known ? Demand::Exact : 0) | (ready ? Demand::DirectoryReady : 0)),
           uint8_t(planned.size), uint8_t(plan_reads)});
    }
    if (dpu_prefix) {
      const auto growth = Control::Packed::tail(meta.control) - dpu_prefix->bytes;
      row.grown += growth != 0;
      row.growth_bytes += growth;
      row.tail_bytes += tail_bytes;
    }
  }
  if (use_prefix) {
    check(!offload_delta && !meta.obsolete && !meta.refined_ds &&
              prefix_selection.before + prefix_selection.selected <= prefix_selection.bytes,
          "ordered Delta prefix read bounds");
    if (dpu_prefix) {
      io.stats.dpu_ordered_delta_saved_bytes += planned.bytes - prefix_read_bytes;
      if (prefix_reads > planned.size && !reused.ordered && !reused.tail &&
          planned.bytes - prefix_read_bytes < tree_group::DpuOrderedTailSavingDefault) {
        ++io.stats.dpu_ordered_delta_extra_tail;
        io.stats.dpu_ordered_delta_extra_saved_bytes += planned.bytes - prefix_read_bytes;
      }
      io.stats.dpu_ordered_refresh_reads += second_delta_catalog(io, *dpu_prefix);
    } else {
      ++ordered_stats->used;
      ordered_stats->with_tail += tail_bytes != 0;
      ordered_stats->prefix_bytes += prefix_selection.selected;
      ordered_stats->tail_bytes += tail_bytes;
      ordered_stats->saved_bytes += planned.bytes - prefix_read_bytes;
      ordered_stats->saved_reads += planned.size - prefix_reads;
    }
  }
  const uint32_t ordered_offset =
      use_prefix && dpu_prefix ? dpu_prefix->offset + prefix_selection.before : 0;
  if (use_prefix && dpu_prefix)
    io.stats.dpu_ordered_delta_tail_reads +=
        !reused.tail ? (bidirectional ? prefix_selection.bi_tail_count : unsigned(tail_bytes != 0))
                     : 0;
  unsigned grown_tail = 0;
  const auto grown_tail_read = [&] {
    return ReadRequest{address + meta.M + meta.B + Control::Packed::tail(meta.control),
                       delta.data() + delta.size() - grown_tail, grown_tail, Purpose::Delta};
  };
  const bool side_tagged = bi_delta::side_tagged();
  const size_t side_ds_bytes =
      side_tagged ? Control::Packed::count(meta.control) * sizeof(LengthDsEntry) : 0;
  Bytes side_ds;
  enum class SideTagRead { Prefix, Pending, Other };
  auto side_tag_reason = SideTagRead::Prefix;
  if (side_ds_bytes && payload_plan.bytes && ds_directory(meta).size() < side_ds_bytes)
    side_ds.resize(side_ds_bytes);
  auto add_delta_reads = [&](std::vector<ReadRequest> &requests) {
    if (!side_ds.empty()) {
      requests.push_back(
          {address + ControlBytes, side_ds.data(), uint32_t(side_ds.size()), Purpose::Header});
      auto &counts = io.stats.bi_append;
      ++counts.scan_tag_reads;
      counts.scan_tag_bytes += side_ds.size();
      switch (side_tag_reason) {
      case SideTagRead::Prefix:
        ++counts.scan_prefix_reads;
        counts.scan_prefix_bytes += side_ds.size();
        break;
      case SideTagRead::Pending:
        ++counts.scan_pending_reads;
        counts.scan_pending_bytes += side_ds.size();
        break;
      case SideTagRead::Other:
        ++counts.scan_other_retry_reads;
        counts.scan_other_retry_bytes += side_ds.size();
        break;
      }
    }
    if (use_prefix) {
      if (prefix_view) {
        const r_addr image{address.mem_id, prefix_view->image};
        requests.push_back({image + prefix_selection.before, delta.data(),
                            prefix_selection.selected, Purpose::Delta});
      }
      if (bidirectional && tail_bytes) {
        unsigned at = prefix_selection.selected;
        for (unsigned i = 0; i < prefix_selection.bi_tail_count; ++i) {
          const auto [begin, end] = prefix_selection.bi_tail[i];
          requests.push_back(
              {address + meta.M + meta.B + begin, delta.data() + at, end - begin, Purpose::Delta});
          at += end - begin;
        }
      } else if (tail_bytes && !reused.tail)
        requests.push_back({address + meta.M + meta.B + prefix_selection.tail_begin,
                            delta.data() + prefix_selection.selected, tail_bytes, Purpose::Delta});
    } else {
      unsigned position = 0;
      for (unsigned i = 0; i < payload_plan.size; ++i) {
        const auto [lo, hi] = payload_plan.part(i);
        requests.push_back(
            {address + meta.M + meta.B + lo, delta.data() + position, hi - lo, Purpose::Delta});
        position += hi - lo;
      }
    }
    if (grown_tail)
      requests.push_back(grown_tail_read());
  };
  const auto use_mn_delta = [&] {
    credit.release();
    offload_delta = false;
    payload_plan = planned;
    delta.resize(planned.bytes);
  };
  std::optional<tree_group::NativePayloadArrival> native_sample;
  if (io.observe_native_payload && !exact && !offload_delta && !control_read &&
      (++io.native_payload_sequence & 1023u) == 1) {
    native_sample.emplace();
    if (use_prefix && dpu_prefix)
      native_sample->tail_bytes = tail_bytes;
  }
  auto read_payload = [&](std::vector<ReadRequest> requests) -> task<> {
    if (!offload_delta) {
      tree_group::DpuOrderedDeltaRead ordered{};
      if (use_prefix && dpu_prefix && !reused.ordered)
        ordered = {ordered_offset, prefix_selection.selected, delta.data(), prefix_selection.before,
                   dpu_prefix->bytes};
      struct ResetNativeArrival {
        Io &io;
        bool armed;
        ~ResetNativeArrival() {
          if (armed)
            io.native_payload_arrival = nullptr;
        }
      } reset{io, bool(native_sample)};
      if (native_sample) {
        check(!io.native_payload_arrival && !io.payload_arrival, "nested payload observation");
        io.native_payload_arrival = &*native_sample;
        native_sample->start_ns = dmindex::rdma_observation::now_ns();
      }
      if (replicas.direct_only)
        co_await io.read_batch(std::move(requests));
      else
        co_await io.read_extent_payload(address, meta.control,
                                        {meta.M, meta.B, first, last, !exact && !control_read},
                                        std::move(requests), ordered.bytes ? &ordered : nullptr);
      if (native_sample)
        native_sample->ready_ns = dmindex::rdma_observation::now_ns();
      co_return;
    }
    if (co_await io.read_delta_batch(address, meta.control, {meta.M, meta.B, first, last},
                                     std::move(requests)))
      co_return;

    use_mn_delta();
    std::vector<ReadRequest> delta_reads;
    add_delta_reads(delta_reads);
    co_await io.read_extent_payload(address, meta.control, {meta.M, meta.B, first, last},
                                    std::move(delta_reads));
  };
  std::vector<ReadRequest> reads;
  if (control_read)
    reads.push_back({address, &control_read->observed, ControlBytes, Purpose::Header});
  size_t witnessed = 0;
  auto *pending_witness = control_read && control_read->witness ? &*control_read->witness : nullptr;
  if (pending_witness) {
    auto &bytes = pending_witness->bytes;
    reads.push_back({.addr = address + meta.M + meta.pos(witness_rank),
                     .dst = bytes.data(),
                     .bytes = uint32_t(bytes.size()),
                     .purpose = Purpose::Base,
                     .base_witness = true});
    if (!base.empty()) {
      check(witness_rank == first && bytes.size() <= base.size(),
            "ART-RA overlapped B witness/POS");
      witnessed = bytes.size();
    }
  } else if (!witness.empty() && witness_rank == first && !base.empty()) {
    check(witness.size() <= base.size(), "ART-RA B witness exceeds Base read");
    std::copy(witness.begin(), witness.end(), base.begin());
    witnessed = witness.size();
    if (coverage && coverage->sample_query_local)
      ++coverage->query_local.rank_witness_reused;
  }
  if (witnessed < base.size())
    reads.push_back({address + meta.M + first_pos + witnessed, base.data() + witnessed,
                     uint32_t(base.size() - witnessed), Purpose::Base});
  add_delta_reads(reads);
  if (!reads.empty() || (use_prefix && dpu_prefix)) {
    if (next) {
      const auto parent = remote(next->parent->address());
      const auto extent = remote(next->child.slot.address());
      check(parent.mem_id == address.mem_id && extent.mem_id == address.mem_id,
            "ART-RA prefetch must share the current READ batch's MN");
      reads.insert(reads.begin(), {{parent, &next->upper_word, ControlBytes, Purpose::Upper},
                                   {extent, next->wire.data(), uint32_t(next->wire.size()),
                                    next->cached ? Purpose::Header : Purpose::Directory}});
    }
    bool sample_pair = false;
    if (io.pair_extent_payload && io.dpu_request_phase == delta_rpc::Query && offload_delta &&
        have_candidates && !next && !base.empty() && planned.size &&
        io.dpu_learned_base[address.mem_id] &&
        io.dpu_learned_base[address.mem_id]->load(std::memory_order_acquire)) {
      auto &random = io.pair_random;
      if (!random)
        random = 1 + io.dpu_source;
      random ^= random << 13;
      random ^= random >> 17;
      random ^= random << 5;
      sample_pair = (random & 4095) == 0;
    }
    if (sample_pair && io.pair_delta_order) {
      tree_group::ExtentPayloadPair pair{.rpc_first = bool((io.pair_random >> 12) & 1),
                                         .delta_spans = planned.size,
                                         .rpc_parts = payload_plan.size};
      Bytes other_base(base.size()), other_delta(delta.size());
      auto other = reads;
      unsigned position = 0;
      for (auto &read : other) {
        if (read.purpose == Purpose::Base) {
          read.dst = other_base.data();
        } else {
          check(read.purpose == Purpose::Delta && read.bytes <= other_delta.size() - position,
                "Paired order payload bounds");
          read.dst = other_delta.data() + position;
          position += read.bytes;
        }
      }
      check(position == other_delta.size(), "Paired order Delta byte closure");
      const tree_group::BasePayloadGeometry geometry{meta.M, meta.B, first, last};
      const auto probe = [&](bool delta_first) -> task<> {
        auto &sample = delta_first ? pair.rpc : pair.direct;
        struct Reset {
          Io &io;
          bool original;
          ~Reset() {
            io.payload_arrival = nullptr;
            io.dpu_delta_first = original;
          }
        } reset{io, io.dpu_delta_first};
        io.payload_arrival = &sample;
        io.dpu_delta_first = delta_first;
        sample.start_ns = dmindex::rdma_observation::now_ns();
        check(co_await io.read_delta_batch(address, meta.control, geometry,
                                           delta_first ? std::move(other) : std::move(reads)),
              "Paired order resident Delta must hit");
        sample.ready_ns = dmindex::rdma_observation::now_ns();
        check(sample.start_ns <= sample.submit_ns &&
                  sample.submit_ns == std::min(sample.base_submit_ns, sample.delta_submit_ns) &&
                  sample.base_submit_ns <= sample.base_ns &&
                  sample.delta_submit_ns <= sample.delta_ns &&
                  std::max(sample.base_ns, sample.delta_ns) <= sample.ready_ns &&
                  (sample.delta_submit_ns < sample.base_submit_ns) == delta_first,
              "Paired order submission and completion sequence");
      };
      co_await probe(pair.rpc_first);
      co_await probe(!pair.rpc_first);
      check(pair.direct.hot_base == pair.rpc.hot_base &&
                pair.direct.base_bytes == pair.rpc.base_bytes &&
                pair.direct.delta_bytes == pair.rpc.delta_bytes && base == other_base &&
                delta == other_delta,
            "Paired order layout or record mismatch");
      io.payload_pairs.push_back(pair);
    } else if (sample_pair) {
      tree_group::ExtentPayloadPair pair{.rpc_first = bool((io.pair_random >> 12) & 1),
                                         .delta_spans = planned.size,
                                         .rpc_parts = payload_plan.size};
      Bytes direct_base(base.size()), direct_delta(planned.bytes);
      std::vector<ReadRequest> direct{{address + meta.M + first_pos, direct_base.data(),
                                       uint32_t(direct_base.size()), Purpose::Base}};
      unsigned offset = 0;
      for (unsigned i = 0; i < planned.size; ++i) {
        const auto [lo, hi] = planned.part(i);
        direct.push_back({address + meta.M + meta.B + lo, direct_delta.data() + offset, hi - lo,
                          Purpose::Delta});
        offset += hi - lo;
      }
      const tree_group::BasePayloadGeometry geometry{meta.M, meta.B, first, last};
      auto probe = [&](bool rpc) -> task<> {
        auto &p = rpc ? pair.rpc : pair.direct;
        struct Reset {
          Io &io;
          ~Reset() { io.payload_arrival = nullptr; }
        } reset{io};
        io.payload_arrival = &p;
        p.start_ns = dmindex::rdma_observation::now_ns();
        if (rpc) {
          check(co_await io.read_delta_batch(address, meta.control, geometry, std::move(reads)),
                "Sampled resident Delta must hit");
        } else {
          co_await io.read_extent_payload(address, meta.control, geometry, std::move(direct));
        }
        p.ready_ns = dmindex::rdma_observation::now_ns();
        check(p.start_ns <= p.submit_ns && p.submit_ns <= std::min(p.base_ns, p.delta_ns) &&
                  std::max(p.base_ns, p.delta_ns) <= p.ready_ns,
              "Sampled payload completion order");
      };
      co_await probe(pair.rpc_first);
      co_await probe(!pair.rpc_first);
      check(pair.rpc.hot_base == pair.direct.hot_base &&
                pair.rpc.base_bytes == pair.direct.base_bytes &&
                pair.rpc.delta_bytes == delta.size() &&
                pair.direct.delta_bytes == direct_delta.size() && base == direct_base,
            "Paired Base, Delta geometry or Base contents mismatch");
      unsigned packed = 0;
      for (unsigned i = 0; i < payload_plan.size; ++i) {
        const auto [lo, hi] = payload_plan.part(i);
        unsigned source_offset = 0;
        bool matched = false;
        for (unsigned span = 0; span < planned.size; ++span) {
          const auto [begin, end] = planned.part(span);
          if (lo >= begin && hi <= end) {
            matched = std::memcmp(direct_delta.data() + source_offset + lo - begin,
                                  delta.data() + packed, hi - lo) == 0;
            break;
          }
          source_offset += end - begin;
        }
        check(matched, "Paired direct and DPA record bytes differ");
        packed += hi - lo;
      }
      io.payload_pairs.push_back(pair);
    } else {
      co_await read_payload(std::move(reads));
    }
    if (next) {
      next->issued = true;
      ++coverage->prefetch.issued;
      coverage->prefetch.bytes += ControlBytes + next->wire.size();
    }
  }

  if (control_read && io.dpu_overlap_grown_tail && replica_ds &&
      control_read->replica == replica_ds && !offload_delta)
    grown_tail = appended_delta_bytes(meta.control, control_read->observed, layout);
  bool abandoned = control_read && control_read->observed != meta.control && !grown_tail;
  if (pending_witness) {
    ++io.stats.batched_blind_reads;
    ++io.stats.dpu_control_witness_reads;
    if (!abandoned) {
      const auto proved = prove_blind_rank(meta, key, pending_witness->candidate,
                                           pending_witness->bytes, io.validate_query_base_crc);
      control_read->rank_mismatch = proved.lo != first;
      abandoned = control_read->rank_mismatch;
      if (!abandoned) {
        ++io.stats.batched_blind_used;
        if (witnessed) {
          std::copy(pending_witness->bytes.begin(), pending_witness->bytes.end(), base.begin());
          if (coverage && coverage->sample_query_local)
            ++coverage->query_local.rank_witness_reused;
        }
      }
    }
  }
  if (audit) {
    using Audit = tree_group::BaseAccessAudit;
    const auto after = base_access_counts(io.stats);
    auto outcome = witnessed == base.size() ? Audit::NoBase : Audit::BeforeDirectory;
    constexpr std::array decisions{Audit::Used, Audit::NoCopy, Audit::StaleCopy, Audit::NoSaving,
                                   Audit::Ineligible};
    unsigned classified = 0;
    for (size_t i = 0; i < decisions.size(); ++i)
      if (after[i] != before_audit[i]) {
        check(after[i] - before_audit[i] == 1, "Base audit multiple decisions in one visit");
        outcome = decisions[i];
        ++classified;
      }
    const auto replica_bytes = after.back() - before_audit.back();
    check(address.mem_id == 0 && audit->scan_len && classified <= 1 &&
              replica_bytes <= UINT16_MAX && first_pos + base.size() <= meta.B,
          "Base audit visit geometry");
    audit->visits.push_back(
        {address.p_addr, audit->operation, audit->key, Control::Legacy::generation(meta.control),
         meta.M, meta.B, uint16_t(first_pos + witnessed), uint16_t(first_pos + base.size()),
         uint16_t(replica_bytes), uint8_t(outcome | (abandoned ? 0x80 : 0)), audit->scan_len});
  }
  if (abandoned)
    co_return std::vector<Record>{};
  if (grown_tail) {
    // Inserts and overwrites preserve the old Base bound. Include every
    // record in the unseen suffix, after the captured Delta candidates.
    delta.resize(delta.size() + grown_tail);
    const auto read = grown_tail_read();
    co_await io.read(read.addr, read.dst, read.bytes, read.purpose);
    control_read->grown_tail_bytes = grown_tail;
    control_read->used_ordered_prefix = use_prefix && dpu_prefix;
    io.stats.dpu_ordered_delta_tail_reads += control_read->used_ordered_prefix;
  }

  static const bool demand_refresh =
      std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_DEMAND_REFRESH") != nullptr;
  if (demand_refresh && io.dpu_delta_successors && dpu_prefix && planned.bytes &&
      Control::Packed::tail(meta.control) > dpu_prefix->bytes &&
      (++io.dpu_delta_demand_sequence & 7u) == 1) {
    io.dpu_delta_successors->append(
        {address.p_addr, meta.control, meta.M, meta.B, DpaOrderedDeltaDemandHint, 0});
  }

  const bool verify_refresh =
      use_prefix && dpu_prefix && io.dpu_ordered_refresh_region != UINT32_MAX;
  const auto prove_ordered_payload = [&]() -> task<> {
    Bytes authority(dpu_prefix->bytes);
    if (bidirectional) {
      const auto ds = ds_directory(meta);
      const auto cut = bi_delta::published_cut(ds.data(), dpu_prefix->records, dpu_prefix->bytes);
      check(cut.records == dpu_prefix->records && cut.bytes == dpu_prefix->bytes,
            "Bi-Delta ordered proof cut");
      std::vector<ReadRequest> reads;
      if (cut.left_bytes)
        reads.push_back(
            {address + meta.M + meta.B, authority.data(), cut.left_bytes, Purpose::Delta});
      if (cut.right_bytes())
        reads.push_back({address + meta.M + meta.B + bi_delta::Capacity - cut.right_bytes(),
                         authority.data() + cut.left_bytes, cut.right_bytes(), Purpose::Delta});
      co_await io.read_batch(std::move(reads));
      check(bi_delta::restore_slot_order(authority.data(), ds.data(), cut),
            "Bi-Delta ordered proof ordinal restoration");
    } else {
      co_await io.read(address + meta.M + meta.B, authority.data(), authority.size(),
                       Purpose::Delta);
    }
    struct Part {
      unsigned offset, length, code;
      std::string_view key;
    };
    static const bool key_order = [] {
      const char *mode = std::getenv("DMINDEX_ART_RA_DPU_DELTA_KEY_ORDER");
      return mode && std::string_view(mode) == "1";
    }();
    std::vector<Part> order;
    unsigned end = 0;
    const auto descriptors = ds_directory(meta);
    check(dpu_prefix->records <= descriptors.size() / sizeof(LengthDsEntry),
          "ordered refresh proof DS count");
    for (unsigned i = 0; i < dpu_prefix->records; ++i) {
      LengthDsEntry item;
      std::memcpy(&item, descriptors.data() + i * sizeof(item), sizeof(item));
      const auto length =
          side_tagged ? item.side_record_bytes() : item.record_bytes(layout.new_key_bit_ds);
      check(item.published(side_tagged) && length && length <= authority.size() - end,
            "ordered refresh proof DS lengths");
      std::string_view key;
      if (key_order) {
        const auto record = read_record(std::span(authority).subspan(end, length), false);
        check(record && (layout.new_key_bit_ds ? marked_delta_slot_bytes(record->bytes)
                                               : record->bytes) == length,
              "ordered refresh key verification");
        key = record->key;
      }
      order.push_back({end, length, item.code(), key});
      end += length;
    }
    check(end == authority.size(), "ordered refresh proof physical cut");
    std::stable_sort(order.begin(), order.end(), [&](const auto &a, const auto &b) {
      return a.code == b.code ? key_order && a.key < b.key : a.code < b.code;
    });
    Bytes sorted(authority.size());
    end = 0;
    for (const auto &part : order) {
      std::memcpy(sorted.data() + end, authority.data() + part.offset, part.length);
      end += part.length;
    }
    check(prefix_selection.before + prefix_selection.selected <= sorted.size(),
          "ordered refresh proof requested slice");
    if (std::memcmp(delta.data(), sorted.data() + prefix_selection.before,
                    prefix_selection.selected)) {
      std::cerr << "art_ra_ordered_delta_proof_mismatch extent=" << address.p_addr
                << " generation=" << dpu_prefix->generation << " dpu_offset=" << ordered_offset
                << " version_offset=" << dpu_prefix->offset
                << " version_records=" << dpu_prefix->records << " version_B=" << dpu_prefix->bytes
                << " selected_B=" << prefix_selection.selected
                << " before_B=" << prefix_selection.before
                << " refreshed=" << second_delta_catalog(io, *dpu_prefix) << '\n';
      check(false, "ordered Delta payload differs from captured MN bytes");
    }
  };
  static const bool sample_refresh_proof =
      std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_REFRESH_PROOF");
  static const bool rolling_proof = std::getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_ROLLING");
  if (sample_refresh_proof && verify_refresh &&
      (rolling_proof || (dpu_prefix->offset >= io.dpu_ordered_refresh_region &&
                         (io.stats.dpu_ordered_refresh_reads % 1024) == 1)))
    co_await prove_ordered_payload();

  std::vector<RecordView> base_rows, delta_rows;
  {
    ScopedNanoseconds timer(local_ns);
    base_rows.reserve(last - first);
    check(parse_views(base, false, base_rows) && base_rows.size() == last - first,
          "ART-RA Base record/POS disagreement");
  }
  for (unsigned retry = 0;; ++retry) {
    bool pending_tag = false, full_needed = false;
    {
      ScopedNanoseconds timer(local_ns);
      delta_rows.clear();
      bool parsed;
      if (side_tagged && use_prefix) {
        DeltaReadPlan tail_plan;
        tail_plan.spans = prefix_selection.bi_tail;
        tail_plan.size = prefix_selection.bi_tail_count;
        tail_plan.bytes = tail_bytes;
        const auto directory =
            side_ds.empty() ? ds_directory(meta) : std::span<const uint8_t>(side_ds);
        parsed = parse_side_ordered_and_tail(std::span(delta).first(prefix_selection.selected),
                                             std::span(delta).subspan(prefix_selection.selected),
                                             tail_plan, meta.control, directory, delta_rows,
                                             &pending_tag, &full_needed);
      } else if (side_tagged) {
        parsed = parse_side_bi_delta_payload(delta, payload_plan, meta.control,
                                             side_ds.empty() ? ds_directory(meta)
                                                             : std::span<const uint8_t>(side_ds),
                                             delta_rows, &pending_tag);
      } else if (bidirectional && use_prefix) {
        DeltaReadPlan tail_plan;
        tail_plan.spans = prefix_selection.bi_tail;
        tail_plan.size = prefix_selection.bi_tail_count;
        tail_plan.bytes = tail_bytes;
        parsed = parse_views(std::span(delta).first(prefix_selection.selected), true, delta_rows,
                             true) &&
                 parse_bi_delta_payload(std::span(delta).subspan(prefix_selection.selected),
                                        tail_plan, meta.control, delta_rows);
      } else {
        parsed = bidirectional
                     ? parse_bi_delta_payload(delta, payload_plan, meta.control, delta_rows)
                     : parse_views(delta, true, delta_rows, layout.new_key_bit_ds);
      }
      if (parsed) {
        if (side_tagged && use_prefix && dpu_prefix) {
          auto &stats = io.stats.bi_append;
          ++stats.replica_prefix_uses;
          stats.replica_tail_uses += tail_bytes != 0;
          bool left = false, right = false;
          for (unsigned i = 0; i < prefix_selection.bi_tail_count; ++i) {
            const auto [lo, hi] = prefix_selection.bi_tail[i];
            left |= lo < bi_delta::left(meta.control);
            right |= hi > bi_delta::right_begin(meta.control);
          }
          stats.replica_dual_tail_uses += left && right;
        }
        break;
      }
    }
    if (retry == 0 && verify_refresh)
      co_await prove_ordered_payload();
    if (full_needed) {
      check(side_tagged && use_prefix, "Side overflow requires a captured MN body");
      use_prefix = false;
      reuse = nullptr;
      payload_plan = bi_delta_full(meta.control, true);
      delta.resize(payload_plan.bytes);
    }
    check(retry < RetryLimit, "ART-RA captured Delta did not finish publishing");
    if (offload_delta && io.dpu_delta_credit_on_reply)
      use_mn_delta();
    co_await io.pause();
    std::vector<ReadRequest> retry_reads;
    if (side_tagged) {
      side_tag_reason = pending_tag ? SideTagRead::Pending : SideTagRead::Other;
      if (side_ds.empty())
        side_ds.resize(side_ds_bytes);
    }
    add_delta_reads(retry_reads);
    co_await read_payload(std::move(retry_reads));
  }
  credit.release();
  // Do not admit an in-flight append. The same CRC / record parser must
  // have validated both pieces before they can avoid a later READ.
  if (reuse && (!reused.ordered || (tail_bytes && !reused.tail))) {
    const auto body = std::span(delta);
    reuse->remember(reuse_key, prefix_selection.before, body.first(prefix_selection.selected),
                    body.subspan(prefix_selection.selected, tail_bytes));
  }

  if (meta.refined_ds && planned.learn_index != UINT32_MAX) {
    const auto index = planned.learn_index;
    auto old = CachedBaseMeta::entry(meta, index);
    if (old.code() < CachedBaseMeta::FineBase) {
      unsigned local = 0;
      const uint8_t *payload = nullptr;
      for (unsigned i = 0; i < payload_plan.size; ++i) {
        auto [lo, hi] = payload_plan.part(i);
        if (old.offset() >= lo && old.offset() < hi) {
          payload = delta.data() + local + old.offset() - lo;
          break;
        }
        local += hi - lo;
      }
      check(payload, "ART-RA learned label requires payload already read");
      auto row =
          std::lower_bound(delta_rows.begin(), delta_rows.end(), payload,
                           [](const RecordView &row, const uint8_t *p) { return row.wire < p; });
      check(row != delta_rows.end() && row->wire == payload,
            "ART-RA learned descriptor/record boundary");
      const auto cell =
          compact_codec::query(layout.codec, meta.locator, row->key, meta.range.locator_prefix())
              .hi;
      check(cell <= meta.N && meta.N < 2049, "ART-RA learned cell range");
      const uint32_t next = (old.raw & ~DsEntry::CodeMask) | (CachedBaseMeta::FineBase + cell);
      const auto directory = ds_directory(meta);
      auto &word = *reinterpret_cast<uint32_t *>(
          const_cast<uint8_t *>(directory.data() + index * sizeof(DsEntry)));
      const bool changed = std::atomic_ref<uint32_t>(word).compare_exchange_strong(
          old.raw, next, std::memory_order_relaxed);
      if (coverage) {
        ++coverage->delta_plans.refine_attempts;
        coverage->delta_plans.refined += changed;
      }
    }
  }

  if (coverage && coverage->capture_base_frames && !exact && first < last &&
      (coverage->base_frame_visits++ & 65535) == 0) {
    BaseFrameSample sample{
        address.p_addr, Control::Legacy::generation(meta.control), first, last, {}, {}};
    sample.full_base.resize(meta.B);
    co_await io.read(address + meta.M, sample.full_base.data(), sample.full_base.size(),
                     Purpose::Base);
    sample.positions.reserve(meta.N + 1);
    for (unsigned rank = 0; rank <= meta.N; ++rank)
      sample.positions.push_back(meta.pos(rank));
    check(sample.positions.front() == 0 && sample.positions.back() == meta.B &&
              sample.positions[first] == first_pos &&
              sample.positions[last] - first_pos == base.size() &&
              std::equal(base.begin(), base.end(), sample.full_base.begin() + first_pos),
          "Base frame sample reproduces selected raw interval");
    coverage->base_frame_samples.push_back(std::move(sample));
  }

  if (coverage && coverage->capture_plans && (coverage->plan_seen++ & 127) == 0 &&
      coverage->plan_samples.size() < 16) {
    check(!layout.ds && layout.codec == Kind::ShortSep && !exact,
          "ART-RA plan samples require DS-off ShortSep Scan");
    QueryPlanSample sample{meta.control,
                           coverage->plan_seen - 1,
                           meta.M,
                           meta.B,
                           meta.N,
                           first,
                           last,
                           uint32_t(count),
                           meta.range.start,
                           meta.range.end,
                           std::string(key),
                           std::string(meta.range.prefix),
                           Bytes(meta.locator.begin(), meta.locator.end()),
                           Bytes(meta.bitmap.begin(), meta.bitmap.end()),
                           Bytes(meta.anchors.begin(), meta.anchors.end()),
                           base,
                           delta};
    const char *full_capture = std::getenv("DMINDEX_ART_RA_CAPTURE_FULL_BASE");
    if (full_capture && std::string_view(full_capture) == "1" && meta.B) {
      sample.full_base.resize(meta.B);
      co_await io.read(address + meta.M, sample.full_base.data(), sample.full_base.size(),
                       Purpose::Base);
    }
    coverage->plan_samples.push_back(std::move(sample));
  }

  // Views into the repair buffer must survive until the results are materialized.
  Bytes repair;
  if (speculative && !exact) {
    check(!base_rows.empty(), "ART-RA B witness missing");
    const auto rank = compact_codec::refine_from_witness(layout.codec, meta.locator, key,
                                                         meta.range.locator_prefix(), selection,
                                                         base_rows.front().key);
    const auto end = end_rank(rank, count, meta.N);
    unsigned lo = rank, hi = rank;
    if (rank < first)
      hi = std::min(first, end);
    else if (last < end) {
      lo = last;
      hi = end;
    }
    if (lo < hi) {
      const auto pos = meta.pos(lo);
      repair.resize(meta.pos(hi) - pos);
      co_await io.read(address + meta.M + pos, repair.data(), repair.size(), Purpose::Base);
      ScopedNanoseconds timer(local_ns);
      std::vector<RecordView> repaired;
      repaired.reserve(hi - lo);
      check(parse_views(repair, false, repaired) && repaired.size() == hi - lo,
            "ART-RA B repair/POS disagreement");
      base_rows.insert(lo < first ? base_rows.begin() : base_rows.end(), repaired.begin(),
                       repaired.end());
    }
  }

  ScopedNanoseconds timer(local_ns);
  std::vector<Record> out;
  const auto materialize = [&](const RecordView &row) {
    out.push_back({std::string(row.key), std::string(row.value)});
  };
  auto b = std::lower_bound(
      base_rows.begin(), base_rows.end(), key,
      [](const RecordView &row, std::string_view needle) { return row.key < needle; });
  if (exact) {
    const auto hit = std::find_if(delta_rows.rbegin(), delta_rows.rend(),
                                  [&](const RecordView &row) { return row.key == key; });
    const bool in_delta = hit != delta_rows.rend();
    const RecordView *found = in_delta                                ? &*hit
                              : b != base_rows.end() && b->key == key ? &*b
                                                                      : nullptr;
    if (found) {
      materialize(*found);
      const bool stable = held && held->observed_control() == meta.control &&
                          held->descriptor_count() == Control::Packed::count(meta.control);
      if (d2 && held && (stable || in_delta) && side_tagged && !use_prefix && !offload_delta &&
          !payload_plan.fallback && !payload_plan.partial && layout.codec == Kind::Blind) {
        const auto remember = [&](unsigned offset) {
          cache->remember_position(
              key, ReadCaches::Position::make(art8::local(address), meta.control, offset,
                                              in_delta ? marked_delta_slot_bytes(found->bytes)
                                                       : found->bytes,
                                              in_delta ? meta.M + meta.B : 0,
                                              payload_plan.point_code, in_delta && !stable));
        };
        if (!in_delta && found->wire == base.data()) {
          remember(meta.M + first_pos);
        } else if (in_delta) {
          size_t at = found->wire - delta.data();
          for (unsigned i = 0; i < payload_plan.size; ++i) {
            const auto [lo, hi] = payload_plan.part(i);
            if (at + found->bytes <= hi - lo) {
              remember(meta.M + meta.B + lo + at);
              break;
            }
            if (at < hi - lo)
              break;
            at -= hi - lo;
          }
        }
      }
    }
    if (coverage)
      coverage->witness.note(meta.control, Control::tail(meta.control, layout.ds));
    co_return out;
  }

  std::erase_if(delta_rows, [&](const RecordView &row) { return row.key < key; });
  if (meta.obsolete) {
    const auto learned = sort_delta_with_obsolete_proof(delta_rows, meta, payload_plan, delta);
    if (coverage)
      coverage->delta_plans.obsolete_learned += learned;
  } else {
    static const bool reuse_delta_order =
        std::getenv("DMINDEX_ART_RA_DPU_DELTA_PREFIX_SORT") != nullptr;
    const bool reuse_prefix = reuse_delta_order && use_prefix && dpu_prefix && !offload_delta;
    sort_delta_last_write(
        delta_rows, reuse_prefix ? delta.data() + prefix_selection.selected : nullptr, &io.stats);
  }
  auto d = delta_rows.begin();
  out.reserve(std::min(count, size_t(base_rows.end() - b) + delta_rows.size()));
  while (out.size() < count && (b != base_rows.end() || d != delta_rows.end())) {
    if (d == delta_rows.end() || (b != base_rows.end() && b->key < d->key)) {
      materialize(*b++);
    } else {
      if (b != base_rows.end() && b->key == d->key)
        ++b;
      if (native_sample && native_sample->tail_bytes &&
          d->wire >= delta.data() + prefix_selection.selected)
        ++native_sample->returned_tail_records;
      materialize(*d++);
    }
  }
  if (native_sample && native_sample->ready_ns)
    io.native_payload_samples.push_back(*native_sample);
  co_return out;
}

struct AppendTag {
  unsigned code;
  unsigned midpoint_code;
  bool absent_from_base;
  unsigned candidate_code = 512;
  std::optional<uint64_t> paired_old;
  tree_group::BiDeltaReservationTiming timing;

  bool logical_right() const { return code >= midpoint_code; }
  bool right() const {
    return bi_delta::side_tagged() && !bi_delta::exact_side_serial() && candidate_code < 512
               ? candidate_code >= midpoint_code
               : logical_right();
  }
};

task<AppendTag> prepare_append_tag(Io &io, r_addr address, const ExtentProbe &meta,
                                   const ExtentLayout &layout, uint64_t old, std::string_view key,
                                   ReadCaches *caches, Coverage *coverage,
                                   std::span<uint8_t> prefetched_meta = {},
                                   unsigned append_bytes = 0) {
  BiAppendProbe probe{append_bytes};
  auto *candidate = append_bytes && bi_delta::enabled() ? &probe : nullptr;
  const auto original_code = project(meta.range, key);
  check(original_code >= 0 && unsigned(original_code) <= DsEntry::CodeMask,
        "ART-RA key outside DS projection");
  unsigned code = original_code;
  unsigned midpoint_code = bi_delta::split_code(0);
  bool absent_from_base = false;
  auto *membership = (layout.fingerprint_ds || layout.new_key_bit_ds) ? &absent_from_base : nullptr;
  if (layout.calibrated_ds) {
    const size_t locator_begin =
        (FixedExtentBytes + layout.ds_bytes() + meta.range.prefix.size() + 7) & ~size_t(7);
    if (meta.M == locator_begin) {
      if (coverage)
        ++coverage->put_coordinate_trivial;
    } else {
      auto context = meta.calibration;
      ReadCaches::MetaPtr held;
      Bytes fetched;
      if (!context.empty()) {
        if (coverage)
          ++coverage->put_coordinate_inline;
      } else if (caches && (held = caches->write_geometry(art8::local(address))) &&
                 held->calibrated()) {
        context = held->calibration(layout.codec);
        if (coverage)
          ++coverage->put_coordinate_hits;
      } else {
        fetched.resize(DsCalibrationBytes);
        co_await io.read(address + ControlBytes + layout.ds_bytes() - DsCalibrationBytes,
                         fetched.data(), fetched.size(), Purpose::Directory);
        context = fetched;
        if (coverage) {
          ++coverage->put_coordinate_misses;
          coverage->put_coordinate_bytes += fetched.size();
        }
        if (caches)
          caches->fill_write_geometry(art8::local(address), meta.M, meta.B, old, context);
      }
      const int mapped = calibrated_delta_code(meta.range, context, key);
      check(mapped >= 0 && unsigned(mapped) <= DsEntry::CodeMask,
            "ART-RA calibrated key outside range");
      code = mapped;
    }
  } else if (layout.base_relative_ds) {
    const size_t locator_begin =
        (FixedExtentBytes + layout.ds_bytes() + meta.range.prefix.size() + 7) & ~size_t(7);
    if (meta.M == locator_begin) {
      // The old format uses a uniform projection for the no-locator case.
      // With Side tags use the exact rank, including for zero- and one-row Base.
      if (bi_delta::side_tagged()) {
        code = 0;
        absent_from_base = true;
        if (meta.B) {
          probe.code = 0;
          const auto witness =
              co_await read_append_witness(io, address, address + meta.M, meta.B, candidate);
          const auto row = read_record(witness, io.validate_query_base_crc);
          check(row && row->bytes == meta.B, "ART-RA one-record Base witness");
          code = row->key < key ? 256 : 0;
          absent_from_base = row->key != key;
          if (coverage) {
            ++coverage->put_rank_witness_reads;
            coverage->put_rank_witness_bytes += witness.size();
          }
        }
      } else {
        code = unsigned(original_code) >> 13;
      }
      if (coverage)
        ++coverage->put_coordinate_trivial;
    } else {
      const auto entry =
          caches ? caches->write_geometry(art8::local(address)) : ReadCaches::MetaPtr{};
      const auto cached = entry && !entry->write_only() ? entry : ReadCaches::MetaPtr{};
      if (cached) {
        if (coverage)
          ++coverage->put_coordinate_hits;
        const auto decoded = cached->view(old, {}, meta.range, layout.codec);
        midpoint_code = bi_delta::split_code(decoded.N);
        if (layout.codec == Kind::Blind)
          code = co_await witnessed_append_code(io, address, decoded, layout, key, coverage,
                                                membership, candidate);
        else
          code = base_relative_delta_code(decoded, layout, key);
      } else {
        // Base metadata stays immutable at the COW address. Use the captured
        // Control and share the charged Meta cache across readers and writers.
        const unsigned begin = ControlBytes + layout.ds_bytes();
        check(meta.M > begin, "ART-RA relative DS immutable Meta geometry");
        Bytes fetched;
        if (prefetched_meta.empty()) {
          if (coverage) {
            ++coverage->put_coordinate_misses;
            coverage->put_coordinate_bytes += meta.M - begin;
            if (entry)
              ++coverage->put_coordinate_geometry_only;
            else
              ++coverage->put_coordinate_no_entry;
          }
          fetched.resize(meta.M, 0);
          co_await io.read(address + begin, fetched.data() + begin, meta.M - begin,
                           Purpose::Directory);
          prefetched_meta = fetched;
          if (coverage && coverage->audit_put_meta_reads) {
            const auto extent = art8::local(address);
            coverage->put_meta_read_addresses.push_back((uint64_t(extent.mn) << 48) | extent.byte);
          }
        } else if (coverage) {
          ++coverage->put_coordinate_prefetch_used;
          coverage->put_coordinate_prefetch_used_bytes += prefetched_meta.size() - begin;
        }
        check(prefetched_meta.size() >= meta.M, "ART-RA rank Meta probe too short");
        std::memcpy(prefetched_meta.data(), &old, ControlBytes);
        const auto decoded = decode_extent_meta(prefetched_meta.first(meta.M), layout);
        midpoint_code = bi_delta::split_code(decoded.N);
        check(decoded.M == meta.M && decoded.B == meta.B &&
                  decoded.range.prefix == meta.range.prefix &&
                  decoded.range.start == meta.range.start && decoded.range.end == meta.range.end,
              "ART-RA relative DS immutable Meta changed");
        if (layout.codec == Kind::Blind)
          code = co_await witnessed_append_code(io, address, decoded, layout, key, coverage,
                                                membership, candidate);
        else
          code = base_relative_delta_code(decoded, layout, key);
        if (caches) {
          ReadCaches::MetaFillStats filled;
          caches->fill_meta(art8::local(address), decoded, coverage ? &filled : nullptr);
          if (coverage) {
            coverage->put_coordinate_fill_attempts += filled.attempts;
            coverage->put_coordinate_fill_allocations += filled.allocations;
            coverage->put_coordinate_fill_admitted += filled.admitted;
            coverage->put_coordinate_fill_budget_rejects += filled.budget_rejects;
            coverage->put_coordinate_fill_busy += filled.busy;
            coverage->put_coordinate_fill_duplicates += filled.duplicates;
            coverage->put_coordinate_fill_copied_bytes += filled.copied_bytes;
            coverage->put_coordinate_fill_discarded_bytes += filled.discarded_bytes;
            coverage->put_coordinate_reclaim_calls += filled.reclaim_calls;
            coverage->put_coordinate_reclaim_probes += filled.reclaim_probes;
            coverage->put_coordinate_reclaim_objects += filled.evicted_objects;
            coverage->put_coordinate_reclaim_bytes += filled.evicted_bytes;
            if (filled.budget_rejects) {
              coverage->put_coordinate_reject_used_sum += caches->meta_charge();
              ++coverage->put_coordinate_reject_samples;
            }
          }
        }
      }
    }
  }
  co_return AppendTag{code,       midpoint_code,     absent_from_base,
                      probe.code, probe.reservation, probe.timing};
}

unsigned append_request(unsigned bytes, const std::optional<AppendTag> &tag) {
  return tag ? bi_delta::request(bytes, tag->right()) : bytes;
}

void note_paired_admission(Io &io, const std::optional<AppendTag> &tag,
                           Control::Admission admission) {
  if (tag && tag->paired_old) {
    io.stats.bi_append.paired_retry += admission == Control::Admission::Retry;
    io.stats.bi_append.paired_overflow += admission == Control::Admission::FirstOverflow;
  }
}

task<> complete_append(Io &io, r_addr address, const ExtentProbe &meta, const ExtentLayout &layout,
                       uint64_t old, const Bytes &record, std::string_view key, ReadCaches *caches,
                       Coverage *coverage, std::span<uint8_t> prefetched_meta = {},
                       std::optional<AppendTag> prepared = std::nullopt) {
  const auto tail = Control::tail(old, layout.ds);
  const auto offset =
      prepared ? bi_delta::record_offset(old, append_request(record.size(), prepared)) : tail;
  const auto at = address + meta.M + meta.B + offset;
  if (!layout.ds) {
    if (io.load_extra_write_target) {
      (void)co_await io.write_publish(at, record.data(), record.size(), *io.load_extra_write_target,
                                      0, 1, UINT16_MAX, Purpose::Delta);
    } else {
      co_await io.write(at, record.data(), record.size(), Purpose::Delta);
    }
    if (coverage)
      coverage->witness.note(old, tail);
    co_return;
  }
  check(prepared.has_value() == bi_delta::enabled(),
        "Bi-Delta append rank must precede reservation");
  const auto tag = prepared ? *prepared
                            : co_await prepare_append_tag(io, address, meta, layout, old, key,
                                                          caches, coverage, prefetched_meta);
  const auto code = tag.code;
  const bool absent_from_base = tag.absent_from_base;
  uint64_t raw =
      bi_delta::side_tagged()
          ? LengthDsEntry::make_side(record.size(), code, tag.right(), absent_from_base).raw
      : layout.length_ds ? LengthDsEntry::make(record.size(), code, layout.new_key_bit_ds).raw
                         : DsEntry::make(offset, code).raw;
  if (layout.new_key_bit_ds) {
    if (absent_from_base)
      raw |= LengthDsEntry::NewKeyBit;
  } else if (layout.fingerprint_ds && absent_from_base) {
    const auto hash =
        tree_group::crc32c({reinterpret_cast<const uint8_t *>(key.data()), key.size()});
    raw |= uint64_t(FingerprintedDsEntry::AbsentFromBase | (hash & 0x7fffu)) << 16;
  }
  if ((layout.fingerprint_ds || layout.new_key_bit_ds) && absent_from_base)
    ++io.stats.ds_fp_new;
  const unsigned ordinal = Control::Packed::count(old);
  const unsigned per_word = 8 / layout.ds_entry_bytes(), bits = 8 * layout.ds_entry_bytes();
  const auto word = address + ControlBytes + (ordinal / per_word) * 8;
  const unsigned shift = (ordinal % per_word) * bits;
  const uint64_t mask = (bits == 16 ? uint64_t(UINT16_MAX) : uint64_t(UINT32_MAX)) << shift;
  const auto issue = tag.timing.faa_post ? dmindex::rdma_observation::now_ns() : 0;
  const auto observed = co_await io.write_publish(at, record.data(), record.size(), word, 0,
                                                  uint64_t(raw) << shift, mask, Purpose::Delta);
  if (issue) {
    const auto finish = dmindex::rdma_observation::now_ns();
    const auto &t = tag.timing;
    check(issue >= t.faa_complete && issue >= t.read_complete,
          "Bi-Delta publish before sampled completion");
    auto &sums = io.stats.bi_append;
    ++sums.timing_samples;
    sums.faa_completion_ns += t.faa_complete - t.faa_post;
    sums.read_completion_ns += t.read_complete - t.read_post;
    sums.reserve_to_publish_ns += finish - t.faa_post;
    sums.faa_to_publish_issue_ns += issue - t.faa_complete;
    sums.publish_ns += finish - issue;
  }
  check((observed & mask) == 0, "ART-RA DS entry already published");
  // Provide only a location after publication. A later reader has to check
  // the entire captured prefix once, including earlier concurrent reservations.
  if (prepared && caches && caches->d2() && caches->ds_prefix_cache() && layout.base_relative_ds &&
      layout.length_ds && layout.codec == Kind::Blind && bi_delta::side_tagged() &&
      !io.dpu_delta_enabled && !io.dpu_full_scan_enabled) {
    const auto cut = bi_delta::after(old, append_request(record.size(), prepared));
    caches->remember_position(
        key, ReadCaches::Position::make(art8::local(address), cut, meta.M + meta.B + offset,
                                        record.size(), meta.M + meta.B, code, true, true));
  }
  if (prepared) {
    auto &counter =
        prepared->right() ? bi_delta::activity.right_appends : bi_delta::activity.left_appends;
    ++counter;
    auto &stat = io.stats.bi_append;
    ++stat.published;
    if (tag.candidate_code < 512) {
      ++stat.candidates;
      stat.cross += (tag.candidate_code >= tag.midpoint_code) != tag.logical_right();
    }
    stat.actual_cross += tag.right() != tag.logical_right();
    stat.paired_published += bool(tag.paired_old);
  }
  if (coverage)
    coverage->witness.note(old, tail);
}

struct RebuildRows {
  Bytes image;
  std::vector<RecordView> rows;
};

void add_extent_body_reads(std::vector<ReadRequest> &reads, r_addr start, std::span<uint8_t> body,
                           unsigned base_bytes, uint64_t control) {
  if (!bi_delta::enabled()) {
    if (!body.empty())
      reads.push_back({start, body.data(), uint32_t(body.size()), Purpose::Publication});
    return;
  }
  const auto left = bi_delta::left(control);
  const auto right = bi_delta::right_begin(control);
  check(left <= right && right <= bi_delta::Capacity &&
            body.size() == base_bytes + bi_delta::tail(control),
        "Bi-Delta captured body geometry");
  const auto contiguous = base_bytes + left;
  if (contiguous)
    reads.push_back({start, body.data(), uint32_t(contiguous), Purpose::Publication});
  if (right < bi_delta::Capacity)
    reads.push_back({start + base_bytes + right, body.data() + contiguous,
                     uint32_t(bi_delta::Capacity - right), Purpose::Publication});
}

bool parse_extent_delta(std::span<const uint8_t> bytes, uint64_t control, bool marked,
                        std::vector<RecordView> &rows, std::span<const uint8_t> directory = {},
                        bool *pending_tag = nullptr) {
  if (bi_delta::side_tagged())
    return parse_side_bi_delta_payload(bytes, bi_delta_full(control, false), control, directory,
                                       rows, pending_tag);
  if (!bi_delta::enabled())
    return parse_views(bytes, true, rows, marked);
  const auto left = bi_delta::left(control);
  check(left <= bytes.size(), "Bi-Delta packed capture split");
  if (!parse_views(bytes.first(left), true, rows, true))
    return false;
  const auto right_start = rows.size();
  if (!parse_views(bytes.subspan(left), true, rows, true))
    return false;
  std::reverse(rows.begin() + right_start, rows.end());
  return true;
}

// The old and appended records are views into the already read rebuild image.
void audit_base_cow_frames(Io &io, r_addr address, uint32_t generation, unsigned base_bytes,
                           const RebuildRows &rebuilt) {
  if (address.mem_id >= io.dpu_mn_count)
    return;
  const auto *published = io.dpu_learned_base[address.mem_id];
  const auto *view = published ? published->load(std::memory_order_acquire) : nullptr;
  const auto *prior = view && view->lz4 ? view->find(address.p_addr) : nullptr;
  if (!prior || prior->generation != generation)
    return;
  auto &stats = io.base_cow_frames;
  if ((stats.resident++ & 15u) != 0)
    return;
  check(prior->base_bytes == base_bytes && prior->frame_count &&
            prior->first_frame + prior->frame_count <= view->frames.size(),
        "Base COW audit replica geometry");
  ++stats.sampled;
  size_t row = 0, begin = 0;
  const auto offset = [&](const RecordView &record) {
    return size_t(record.wire - rebuilt.image.data());
  };
  for (unsigned frame = prior->first_frame; frame < prior->first_frame + prior->frame_count;
       ++frame) {
    const auto end = view->raw_ends[frame];
    check(end > begin && end <= base_bytes, "Base COW audit raw frame bounds");
    const auto wire = view->frames[frame].bytes;
    ++stats.frames;
    stats.raw_bytes += end - begin;
    stats.wire_bytes += wire;
    while (row < rebuilt.rows.size()) {
      const auto current = offset(rebuilt.rows[row]);
      if (current >= begin && current < base_bytes)
        break;
      ++row;
    }
    const auto first = row;
    auto next = begin;
    while (row < rebuilt.rows.size() && next < end) {
      const auto &record = rebuilt.rows[row];
      if (offset(record) != next || record.bytes > end - next)
        break;
      next += record.bytes;
      ++row;
    }
    if (next == end) {
      ++stats.stable_frames;
      stats.stable_wire_bytes += wire;
      if (first % 16 == 0 && (row - first == 16 || row == rebuilt.rows.size())) {
        ++stats.aligned_frames;
        stats.aligned_wire_bytes += wire;
      }
    }
    begin = end;
  }
  check(begin == base_bytes, "Base COW audit frame coverage");
}

task<RebuildRows> rebuild_rows(Io &io, r_addr address, const ExtentProbe &meta,
                               const ExtentLayout &layout, uint64_t overflow,
                               MaintenanceSample *sample) {
  const auto tail = Control::tail(overflow, layout.ds);
  bi_delta::rebuild_capacity.record(tail);
  Bytes image(meta.B + tail), head(rebuild_probe_bytes(meta, layout));
  std::vector<ReadRequest> reads{{address, head.data(), uint32_t(head.size()), Purpose::Directory}};
  add_extent_body_reads(reads, address + meta.M, image, meta.B, overflow);
  if (bi_delta::enabled() && bi_delta::left(overflow) && bi_delta::left(overflow) < tail)
    ++bi_delta::activity.two_sided_rebuilds;
  {
    ScopedNanoseconds timer(sample, MaintenancePart::Read);
    co_await io.read_batch(std::move(reads));
  }
  const std::span<const uint8_t> bytes(image);
  std::vector<RecordView> base, delta;
  {
    ScopedNanoseconds timer(sample, MaintenancePart::Merge);
    const auto n = decode_rebuild_count(head, layout, meta);
    base.reserve(n);
    check(parse_views(bytes.first(meta.B), false, base) && base.size() == n,
          "ART-RA rebuild Base/POS disagreement");
    for (size_t i = 1; i < base.size(); ++i)
      check(record_key_less(base[i - 1], base[i]), "ART-RA rebuild Base order");
    delta.reserve(tail / 8);
  }
  for (unsigned attempt = 0;; ++attempt) {
    bool pending_tag = false;
    {
      ScopedNanoseconds timer(sample, MaintenancePart::Merge);
      delta.clear();
      if (parse_extent_delta(bytes.subspan(meta.B), overflow, layout.new_key_bit_ds, delta,
                             std::span<const uint8_t>(head).subspan(ControlBytes), &pending_tag) &&
          (!layout.ds || delta.size() == Control::Packed::count(overflow)))
        break;
    }
    check(attempt < RetryLimit, "ART-RA rebuild prefix did not finish publishing");
    if (sample)
      ++sample->delta_retries;
    ScopedNanoseconds timer(sample, MaintenancePart::Retry);
    co_await io.pause();
    if (bi_delta::enabled()) {
      std::vector<ReadRequest> retry_reads;
      if (bi_delta::side_tagged()) {
        const uint32_t tag_bytes = Control::Packed::count(overflow) * sizeof(LengthDsEntry);
        retry_reads.push_back(
            {address + ControlBytes, head.data() + ControlBytes, tag_bytes, Purpose::Directory});
        ++io.stats.bi_append.rebuild_tag_reads;
        io.stats.bi_append.rebuild_tag_bytes += tag_bytes;
        io.stats.bi_append.rebuild_pending_reads += pending_tag;
      }
      add_extent_body_reads(retry_reads, address + meta.M + meta.B,
                            std::span(image).subspan(meta.B), 0, overflow);
      co_await io.read_batch(std::move(retry_reads));
    } else {
      co_await io.read(address + meta.M + meta.B, image.data() + meta.B, tail,
                       Purpose::Publication);
    }
  }

  ScopedNanoseconds timer(sample, MaintenancePart::Merge);
  sort_delta_last_write(delta);

  std::vector<RecordView> rows;
  rows.reserve(base.size() + delta.size());
  // set_union keeps the first range's row for equal keys, so Delta wins.
  std::set_union(delta.begin(), delta.end(), base.begin(), base.end(), std::back_inserter(rows),
                 record_key_less);
  co_return RebuildRows{std::move(image), std::move(rows)};
}

task<> redirect_closed(Io &io, r_addr address, uint64_t first_overflow, size_t requested,
                       const ExtentLayout &layout) {
  auto expected = bi_delta::tagged(requested)
                      ? bi_delta::after(first_overflow, requested)
                      : first_overflow + Control::increment(requested, layout.ds);
  const auto gen = Control::Legacy::generation(expected);
  for (unsigned attempt = 0; attempt < RetryLimit; ++attempt) {
    check(Control::Legacy::generation(expected) == gen &&
              Control::Legacy::state(expected) == ExtentState::Open &&
              Control::tail(expected, layout.ds) > layout.delta_capacity,
          "ART-RA rebuild lost closed Extent");
    const auto observed =
        co_await io.cas(address, expected, Control::redirect(expected), Purpose::Publication);
    if (observed == expected)
      co_return;
    // Other sources may already have submitted one FAA using the old Open view.
    expected = observed;
  }
  throw std::runtime_error("ART-RA Redirect CAS did not converge");
}

struct FreshExtent {
  r_addr address;
  Bytes image;
  Slot slot;
  uint16_t M, B;
  ReadCaches::MetaPtr built_meta;

  size_t write_bytes(RebuildTailWrite mode) const {
    return mode == RebuildTailWrite::Full ? image.size() : size_t(M) + B;
  }
};

task<> check_zero_tail(Io &io, const FreshExtent &fresh, RebuildTailWrite mode) {
  const auto bytes = fresh.write_bytes(mode);
  Bytes tail(fresh.image.size() - bytes);
  co_await io.read(fresh.address + bytes, tail.data(), tail.size(), Purpose::Publication);
  check(std::all_of(tail.begin(), tail.end(), [](uint8_t byte) { return byte == 0; }),
        "ART-RA fresh remote Delta is not zero");
}

void account_split_extent(const FreshExtent &fresh, RebuildTailWrite mode, Coverage *coverage) {
  if (!coverage)
    return;
  ++coverage->split_extent_writes;
  coverage->split_write_bytes += fresh.write_bytes(mode);
  coverage->split_omitted_zero_bytes += fresh.image.size() - fresh.write_bytes(mode);
  coverage->split_zero_checks += mode == RebuildTailWrite::CheckKnownZero;
}

FreshExtent make_fresh(tree_group::SourceArena &arena, std::span<const RecordView> rows,
                       Range range, uint32_t generation, const ExtentLayout &layout,
                       ReadCaches *caches = nullptr, tree_group::D1LocatorStats *stats = nullptr) {
  auto image = build_extent_views(rows, range, generation, layout);
  const auto meta = decode_extent_meta(image, layout);
  if (stats && layout.codec == Kind::Blind && !meta.locator.empty()) {
    const bool packed = compact_codec::is_blind_tree_bits(meta.locator);
    stats->packed_builds += packed;
    stats->fixed_builds += !packed;
    stats->fixed_over_eight += !packed && meta.N > 8;
    stats->locator_bytes += meta.locator.size();
    stats->locator_records += meta.N;
  }
  const auto address = arena.allocate(image.size(), 64, tree_group::AllocationKind::Extent);
  const auto slot = Slot::extent(art8::local(address), meta.M, image.size(), range.start);
  auto built = caches && caches->reuse_built_meta() && layout.base_relative_ds
                   ? CachedBaseMeta::make(meta, caches->ds_prefix_cache(), false)
                   : ReadCaches::MetaPtr{};
  return {address, std::move(image), slot, meta.M, meta.B, std::move(built)};
}

using BuiltMeta = std::pair<Address, ReadCaches::MetaPtr>;

void erase_retired_meta(ReadCaches *caches, Address address, Coverage *coverage) {
  if (!caches)
    return;
  const auto bytes = caches->erase_retired_meta(address);
  if (coverage && bytes) {
    ++coverage->retired_meta_entries;
    coverage->retired_meta_bytes += bytes;
  }
}

void install_built_meta(ReadCaches *caches, Address address, ReadCaches::MetaPtr meta,
                        Coverage *coverage) {
  if (!meta)
    return;
  ReadCaches::MetaFillStats stats;
  caches->fill_built_meta(address, std::move(meta), coverage ? &stats : nullptr);
  if (coverage) {
    coverage->put_built_meta_attempts += stats.attempts;
    coverage->put_built_meta_admitted += stats.admitted;
    coverage->put_built_meta_budget_rejects += stats.budget_rejects;
    coverage->put_built_meta_bytes += stats.copied_bytes;
  }
}

task<bool> publish_rebuild(Io &io, r_addr root, const ExtentRead &source, Slot fresh,
                           std::string_view key) {
  const auto old = source.slot.raw;
  auto address = source.incoming.address;
  for (unsigned attempt = 0; attempt < RetryLimit; ++attempt) {
    if (co_await io.cas(address, old, fresh.raw, Purpose::Upper) == old)
      co_return address == source.incoming.address;
    try {
      auto located = co_await locate(io, root, key, false, nullptr, nullptr, ControlBytes);
      check(located && located->slot.raw == old,
            "ART-RA ordinary rebuild lost unique publication ownership");
      address = located->incoming.address;
    } catch (const RetryRoute &) {
    }
    co_await io.pause();
  }
  throw std::runtime_error("ART-RA ordinary rebuild publication did not converge");
}

size_t split_rank(std::span<const RecordView> rows, Range range, size_t total, size_t cap) {
  size_t left = 0, best = 0;
  size_t best_peak = SIZE_MAX;
  const auto symbol = [&](const RecordView &row) { return range.symbol(row.key); };
  for (size_t i = 1; i < rows.size(); ++i) {
    left += rows[i - 1].bytes;
    const auto start = symbol(rows[i]);
    if (start <= range.start || start > range.end || start == symbol(rows[i - 1]))
      continue;
    const auto peak = std::max(left, total - left);
    if (peak <= cap && peak < best_peak) {
      best_peak = peak;
      best = i;
    }
  }
  return best;
}

struct SplitTrace {
  SplitPublicationStats stats;
  bool timed = false;
};

class SplitStepScope {
  Io &io_;
  SplitStepStats *step_;
  ScopedNanoseconds timer_;
  uint64_t reads_ = 0, wqe_ = 0;

  uint64_t wqe() const {
    uint64_t total = 0;
    for (auto p : {Purpose::Upper, Purpose::Directory, Purpose::Publication}) {
      const auto &c = io_.stats.by[size_t(p)];
      total += c.reads + c.writes + c.atomics;
    }
    return total;
  }

public:
  SplitStepScope(Io &io, SplitTrace *trace, SplitStep step)
      : io_(io), step_(trace ? &trace->stats.steps[size_t(step)] : nullptr),
        timer_(trace && trace->timed ? &step_->ns : nullptr) {
    if (step_) {
      ++step_->calls;
      reads_ = io_.stats.by[size_t(Purpose::Upper)].reads;
      wqe_ = wqe();
    }
  }
  ~SplitStepScope() {
    if (step_) {
      step_->upper_reads += io_.stats.by[size_t(Purpose::Upper)].reads - reads_;
      step_->wqe += wqe() - wqe_;
    }
  }
};

task<bool> lock_node(Io &io, Slot slot, UpperHeader header, SplitTrace *trace, SplitStep step) {
  SplitStepScope scope(io, trace, step);
  auto locked = header;
  locked.flags |= UpperHeader::Locked;
  const auto old =
      co_await io.cas(remote(slot.address()), header.word(), locked.word(), Purpose::Upper);
  if (trace && old != header.word()) {
    const auto observed = std::bit_cast<UpperHeader>(old);
    const unsigned reason = !(observed.flags & UpperHeader::Valid)   ? 2
                            : (observed.flags & UpperHeader::Locked) ? 0
                                                                     : 1;
    ++trace->stats.lock_failures[step == SplitStep::LockP][reason];
  }
  co_return old == header.word();
}

task<> finish_node(Io &io, Slot slot, UpperHeader captured, UpperHeader next) {
  auto locked = captured;
  locked.flags |= UpperHeader::Locked;
  const auto old =
      co_await io.cas(remote(slot.address()), locked.word(), next.word(), Purpose::Upper);
  check(old == locked.word(), "ART-RA Upper lock ownership lost");
}

task<> freeze_slots(Io &io, r_addr address, std::span<UpperSlot> slots) {
  std::vector<size_t> pending(slots.size());
  std::iota(pending.begin(), pending.end(), 0);
  std::vector<uint64_t> observed(slots.size());
  for (unsigned attempt = 0; !pending.empty(); ++attempt) {
    check(attempt < RetryLimit, "ART-RA Upper freeze did not converge");
    std::vector<tree_group::CasRequest> requests;
    requests.reserve(pending.size());
    for (auto i : pending) {
      const auto expected = slots[i].slot.raw;
      check(expected && !(expected & Slot::Frozen), "ART-RA duplicate Upper freeze");
      requests.push_back({address + slot_offset(i), expected, expected | Slot::Frozen, &observed[i],
                          Purpose::Upper});
    }
    co_await io.cas_batch(std::move(requests));
    std::erase_if(pending, [&](size_t i) {
      if (observed[i] == slots[i].slot.raw)
        return true;
      slots[i].slot.raw = observed[i];
      return false;
    });
  }
}

task<> install_split(Io &io, const ExtentRead &source, Slot left, Slot right, uint8_t end,
                     uint64_t overflow, size_t requested, const ExtentLayout &layout,
                     SplitTrace *trace) {
  const auto parent = source.incoming.owner;
  const auto address = remote(parent.address());
  const auto header = source.incoming.header;
  const uint8_t left_end = right.start() - 1;
  std::vector<tree_group::WriteRequest> writes{
      {address + end_char_offset(header.capacity, source.ordinal), &left_end, 1, Purpose::Upper},
      {address + end_char_offset(header.capacity, header.count), &end, 1, Purpose::Upper}};
  {
    SplitStepScope scope(io, trace, SplitStep::Install);
    co_await io.write_batch(std::move(writes));

    uint64_t got_left = 0, got_right = 0;
    std::vector<tree_group::CasRequest> slots{
        {source.incoming.address, source.slot.raw, left.raw, &got_left, Purpose::Upper},
        {address + slot_offset(header.count), 0, right.raw, &got_right, Purpose::Upper}};
    co_await io.cas_batch(std::move(slots));
    check(got_left == source.slot.raw && got_right == 0, "ART-RA split slot CAS ownership");
  }
  {
    SplitStepScope scope(io, trace, SplitStep::Redirect);
    co_await redirect_closed(io, remote(source.slot.address()), overflow, requested, layout);
  }

  SplitStepScope scope(io, trace, SplitStep::Commit);
  auto ready = header;
  ++ready.count;
  ++ready.revision;
  co_await finish_node(io, parent, header, ready);
}

task<> migrate_split(Io &io, tree_group::SourceArena &arena, const ExtentRead &source,
                     UpperNode &image, std::span<const UpperSlot> replacements, uint64_t overflow,
                     size_t requested, const ExtentLayout &layout, SplitTrace *trace) {
  const auto parent = source.incoming.owner;
  const auto address = remote(parent.address());
  const auto header = source.incoming.header;
  const size_t count = header.count + replacements.size() - 1;
  const size_t capacity = std::max<size_t>(header.capacity, std::bit_ceil(count));
  const auto fresh_addr =
      arena.allocate(upper_bytes(capacity), 8, tree_group::AllocationKind::UpperPage);
  const auto fresh = Slot::internal(art8::local(fresh_addr), capacity, parent.start());

  // Ordinary replacements of other Extents do not take P.Header. Freeze their
  // slots before copying; if a CAS won just before freeze, copy its new value.
  {
    SplitStepScope scope(io, trace, SplitStep::Freeze);
    co_await freeze_slots(io, address, image.slots);
  }
  check(image.slots[source.ordinal].slot.raw == source.slot.raw,
        "ART-RA migration lost target Extent");
  image.slots[source.ordinal] = replacements.front();
  image.slots.insert(image.slots.end(), replacements.begin() + 1, replacements.end());
  UpperHeader replacement;
  replacement.capacity = capacity;
  auto wire = encode_upper(replacement, image.partial, image.slots);
  {
    SplitStepScope scope(io, trace, SplitStep::WriteNode);
    co_await io.write(fresh_addr, wire.data(), wire.size(), Purpose::Upper);
  }
  {
    SplitStepScope scope(io, trace, SplitStep::Redirect);
    co_await redirect_closed(io, remote(source.slot.address()), overflow, requested, layout);
  }

  SplitStepScope scope(io, trace, SplitStep::Commit);
  auto retired = header;
  retired.flags = 0;
  co_await finish_node(io, parent, header, retired);
  const auto old =
      co_await io.cas(source.parent_incoming.address, parent.raw, fresh.raw, Purpose::Upper);
  check(old == parent.raw, "ART-RA migrated node lost incoming edge");
  if (source.parent_incoming.owner.raw)
    co_await finish_node(io, source.parent_incoming.owner, source.parent_incoming.header,
                         source.parent_incoming.header);
}

std::optional<size_t> split_parent_prefix(std::string_view prefix, UpperHeader header) {
  if (prefix.size() <= header.partial_len)
    return std::nullopt;
  return prefix.size() - header.partial_len - 1;
}

bool cached_split_edge(ReadCaches &cache, ExtentRead &source, std::string_view prefix) {
  const auto depth = split_parent_prefix(prefix, source.incoming.header);
  if (!depth)
    return false;
  const auto node = cache.upper(prefix.substr(0, *depth));
  if (!node)
    return false;

  const auto parent = source.incoming.owner;
  for (size_t i = 0; i < node->header.count; ++i) {
    const auto slot = node->slot(i).slot;
    if (slot.frozen() || slot.is_extent() || slot.start() != uint8_t(prefix[*depth]) ||
        slot.address() != parent.address() || slot.capacity() != parent.capacity())
      continue;

    // The cached Put supplies P's address; Q's slot supplies its real start byte.
    source.incoming.owner = slot;
    source.parent_incoming = {remote(node->address()) + slot_offset(i),
                              Slot::internal(node->address(), node->header.capacity, 0),
                              node->header, true};
    return true;
  }
  return false;
}

task<std::optional<ExtentRead>> cached_split_walk(Io &io, r_addr root, ReadCaches &cache,
                                                  const ExtentRead &source, std::string_view key,
                                                  std::string_view prefix) {
  const auto depth = split_parent_prefix(prefix, source.incoming.header);
  if (!depth)
    co_return std::nullopt;
  for (size_t n = std::min(*depth, key.size());; --n) {
    const auto anchor = prefix.substr(0, n);
    if (key.starts_with(anchor)) {
      if (auto node = cache.upper(anchor)) {
        try {
          auto result = co_await locate(io, root, key, false, nullptr, nullptr, ControlBytes, node);
          if (result && result->slot.raw == source.slot.raw && result->parent_incoming.known)
            co_return result;
        } catch (const RetryRoute &) {
        }
      }
    }
    if (!n)
      break;
  }
  co_return std::nullopt;
}

task<> publish_split(Io &io, tree_group::SourceArena &arena, r_addr root, ExtentRead source,
                     std::span<const UpperSlot> replacements, uint8_t end, std::string_view key,
                     std::string_view prefix, uint64_t overflow, size_t requested,
                     const ExtentLayout &layout, Coverage *coverage, ReadCaches *caches,
                     bool sampled) {
  SplitTrace observation{{}, sampled};
  auto *trace = coverage && coverage->sample_maintenance ? &observation : nullptr;
  const auto start =
      sampled ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
  const auto target = source.slot.raw;
  enum class ParentSource { Live, CachedEdge, CachedWalk };
  auto parent_source = ParentSource::Live;
  bool tried_edge = false, tried_walk = false;
  const auto recover_cached = [&]() -> task<bool> {
    if (!caches || tried_walk)
      co_return false;
    tried_walk = true;
    SplitStepScope scope(io, trace, SplitStep::CachedParent);
    auto fresh = co_await cached_split_walk(io, root, *caches, source, key, prefix);
    if (!fresh)
      co_return false;
    source = std::move(*fresh);
    parent_source = ParentSource::CachedWalk;
    co_return true;
  };
  for (unsigned attempt = 0; attempt < RetryLimit; ++attempt) {
    const auto parent = source.incoming.owner;
    const auto header = source.incoming.header;
    const auto q = source.parent_incoming;
    const bool local = replacements.size() == 2 && replacements[0].slot.is_extent() &&
                       replacements[1].slot.is_extent() && header.count < header.capacity &&
                       header.revision != UINT8_MAX;
    const bool migrate = !local;
    if (migrate && !q.known) {
      if (caches && !tried_edge) {
        tried_edge = true;
        SplitStepScope scope(io, trace, SplitStep::CachedParent);
        if (cached_split_edge(*caches, source, prefix)) {
          parent_source = ParentSource::CachedEdge;
          continue;
        }
      }
      if (co_await recover_cached())
        continue;
      parent_source = ParentSource::Live;
      SplitStepScope scope(io, trace, SplitStep::FindParent);
      source = co_await locate_closed(io, root, key, source.slot.address(),
                                      trace ? &trace->stats.find_parent_walks : nullptr);
      continue;
    }
    bool locked_q = false;
    if (migrate && q.owner.raw)
      locked_q = co_await lock_node(io, q.owner, q.header, trace, SplitStep::LockQ);
    const bool hinted_parent = migrate && parent_source != ParentSource::Live;
    bool edge_checked = false;
    if (hinted_parent && locked_q) {
      // Q stays locked through publication, so this internal slot cannot change.
      SplitStepScope scope(io, trace, SplitStep::ReadIncoming);
      edge_checked = (co_await read_word(io, q.address, Purpose::Upper)) == parent.raw;
    }
    const bool can_lock_p =
        !migrate || !q.owner.raw || (locked_q && (!hinted_parent || edge_checked));
    if (can_lock_p && co_await lock_node(io, parent, header, trace, SplitStep::LockP)) {
      const auto address = remote(parent.address());
      Bytes wire(upper_bytes(header.capacity));
      {
        SplitStepScope scope(io, trace, SplitStep::ReadP);
        co_await io.read(address, wire.data(), wire.size(), Purpose::Upper);
      }
      uint64_t live_header;
      std::memcpy(&live_header, wire.data(), 8);
      auto locked = header;
      locked.flags |= UpperHeader::Locked;
      check(live_header == locked.word(), "ART-RA split lost parent lock");
      std::memcpy(wire.data(), &header, 8);
      auto image = decode_upper(wire, header.capacity);
      const auto &old = image.slots.at(source.ordinal);
      check(old.slot.raw == target && old.end_char == end, "ART-RA split target changed");
      if (migrate) {
        // The locked Q owns the incoming edge, or it is the root word.
        if (!edge_checked) {
          SplitStepScope scope(io, trace, SplitStep::ReadIncoming);
          check(co_await read_word(io, q.address, Purpose::Upper) == parent.raw,
                "ART-RA migration incoming edge changed");
        }
        co_await migrate_split(io, arena, source, image, replacements, overflow, requested, layout,
                               trace);
      } else {
        uint64_t empty;
        std::memcpy(&empty, wire.data() + slot_offset(header.count), 8);
        check(!empty, "ART-RA uncommitted slot occupied");
        co_await install_split(io, source, replacements[0].slot, replacements[1].slot, end,
                               overflow, requested, layout, trace);
      }
      if (coverage) {
        ++coverage->splits;
        coverage->migrations += migrate;
      }
      if (trace) {
        trace->stats.events = 1;
        trace->stats.cached_parent_edge = migrate && parent_source == ParentSource::CachedEdge;
        trace->stats.cached_parent_walk = migrate && parent_source == ParentSource::CachedWalk;
        if (sampled) {
          trace->stats.samples = 1;
          trace->stats.total_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                      std::chrono::steady_clock::now() - start)
                                      .count();
        }
        coverage->split_publication[migrate] += trace->stats;
      }
      co_return;
    }
    if (locked_q) {
      SplitStepScope scope(io, trace, SplitStep::UnlockQForRetry);
      co_await finish_node(io, q.owner, q.header, q.header);
    }

    if (hinted_parent && co_await recover_cached())
      continue;
    parent_source = ParentSource::Live;
    {
      SplitStepScope scope(io, trace, SplitStep::RetryRoot);
      try {
        auto fresh = co_await locate(io, root, key, false, nullptr, nullptr, ControlBytes);
        check(fresh && fresh->slot.raw == target, "ART-RA split lost unique ownership");
        source = std::move(*fresh);
      } catch (const RetryRoute &) {
      }
    }
    SplitStepScope scope(io, trace, SplitStep::Pause);
    co_await io.pause();
  }
  throw std::runtime_error("ART-RA split publication did not converge");
}

// Build the additional path privately. Keeping zero in the first range
// gives EOS and byte-zero keys a common destination without an EOS slot.
task<> partition(Io &io, tree_group::SourceArena &arena, std::span<const RecordView> rows,
                 Range range, uint32_t generation, const ExtentLayout &layout,
                 uint32_t base_capacity, std::vector<UpperSlot> &slots, MaintenanceSample *sample,
                 RebuildTailWrite tail_write, Coverage *coverage, ReadCaches *caches,
                 std::vector<BuiltMeta> &built_meta) {
  const size_t total = std::accumulate(rows.begin(), rows.end(), size_t(0),
                                       [](size_t n, const RecordView &r) { return n + r.bytes; });
  if (total <= base_capacity) {
    std::optional<FreshExtent> fresh;
    try {
      ScopedNanoseconds timer(sample, MaintenancePart::Build);
      fresh = make_fresh(arena, rows, range, generation, layout, caches, &io.stats.d1);
    } catch (const std::length_error &) {
    }
    if (fresh) {
      {
        ScopedNanoseconds timer(sample, MaintenancePart::Write);
        co_await io.write(fresh->address, fresh->image.data(), fresh->write_bytes(tail_write),
                          Purpose::Publication);
      }
      if (tail_write == RebuildTailWrite::CheckKnownZero)
        co_await check_zero_tail(io, *fresh, tail_write);
      account_split_extent(*fresh, tail_write, coverage);
      if (fresh->built_meta)
        built_meta.emplace_back(art8::local(fresh->address), std::move(fresh->built_meta));
      slots.push_back({fresh->slot, range.end});
      co_return;
    }
  }

  check(rows.size() >= 2, "ART-RA single record exceeds Extent geometry");
  if (range.start == range.end) {
    std::string prefix(range.prefix);
    prefix += char(range.start);
    std::vector<UpperSlot> children;
    co_await partition(io, arena, rows, {prefix, 0, 255}, generation, layout, base_capacity,
                       children, sample, tail_write, coverage, caches, built_meta);
    UpperHeader header;
    header.capacity = std::max<size_t>(4, std::bit_ceil(children.size()));
    auto image = encode_upper(header, "", children);
    const auto address = arena.allocate(image.size(), 8, tree_group::AllocationKind::UpperPage);
    ScopedNanoseconds timer(sample, MaintenancePart::Write);
    co_await io.write(address, image.data(), image.size(), Purpose::Upper);
    slots.push_back(
        {Slot::internal(art8::local(address), header.capacity, range.start), range.end});
    co_return;
  }

  const auto pivot = std::clamp<unsigned>(range.symbol(rows[rows.size() / 2].key),
                                          unsigned(range.start) + 1, range.end);
  const auto middle =
      std::lower_bound(rows.begin(), rows.end(), pivot, [&](const RecordView &row, unsigned ch) {
        return range.symbol(row.key) < ch;
      });
  const auto cut = size_t(middle - rows.begin());
  co_await partition(io, arena, rows.first(cut), {range.prefix, range.start, uint8_t(pivot - 1)},
                     generation, layout, base_capacity, slots, sample, tail_write, coverage, caches,
                     built_meta);
  co_await partition(io, arena, rows.subspan(cut), {range.prefix, uint8_t(pivot), range.end},
                     generation, layout, base_capacity, slots, sample, tail_write, coverage, caches,
                     built_meta);
}

struct RebuildReplacement {
  Slot slot;
  uint16_t M, B;
  uint32_t generation;
  std::array<uint64_t, 8> calibration{};
};

task<std::optional<RebuildReplacement>>
maintain(Io &io, tree_group::SourceArena &arena, r_addr root, const ExtentRead &source,
         const ExtentProbe &meta, const ExtentLayout &layout, uint32_t base_capacity,
         std::string_view key, uint64_t overflow, size_t requested, Coverage *coverage,
         ReadCaches *caches, RebuildTailWrite tail_write) {
  MaintenanceSample timing{};
  const auto io_before = coverage ? io_total(io) : tree_group::IoCounters{};
  const auto migrations_before = coverage ? coverage->migrations : 0;
  tree_group::IoCounters publish_before{};
  auto *sample =
      coverage && coverage->sample_maintenance && (coverage->ordinary + coverage->splits) % 64 == 0
          ? &timing
          : nullptr;
  const auto start =
      sample ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
  const auto record_sample = [&](unsigned kind) {
    if (coverage) {
      const unsigned bucket = kind ? (coverage->migrations > migrations_before ? 2 : 1) : 0;
      auto &whole = coverage->maintenance_io[bucket];
      auto &publish = coverage->maintenance_publish_io[bucket];
      ++whole.events;
      ++publish.events;
      const auto now = io_total(io);
      add_io(whole.io, io_difference(now, io_before));
      add_io(publish.io, io_difference(now, publish_before));
    }
    if (!sample)
      return;
    auto &out = coverage->maintenance_samples[kind];
    ++out.samples;
    out.total_ns += std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now() - start)
                        .count();
    out.delta_retries += timing.delta_retries;
    for (size_t i = 0; i < out.ns.size(); ++i)
      out.ns[i] += timing.ns[i];
  };
  const auto rebuilt =
      co_await rebuild_rows(io, remote(source.slot.address()), meta, layout, overflow, sample);
  const std::span<const RecordView> rows(rebuilt.rows);
  const auto generation = Control::Legacy::generation(overflow);
  const auto next_generation = generation == Control::Legacy::kMaxGeneration ? 1 : generation + 1;
  const size_t total =
      std::accumulate(rows.begin(), rows.end(), size_t(0),
                      [](size_t bytes, const RecordView &row) { return bytes + row.bytes; });
  if (total <= base_capacity) {
    std::optional<FreshExtent> fresh;
    try {
      ScopedNanoseconds timer(sample, MaintenancePart::Build);
      fresh = make_fresh(arena, rows, meta.range, next_generation, layout, caches, &io.stats.d1);
    } catch (const std::length_error &) {
    }
    if (fresh) {
      const auto write_bytes = fresh->write_bytes(tail_write);
      {
        ScopedNanoseconds timer(sample, MaintenancePart::Write);
        co_await io.write(fresh->address, fresh->image.data(), write_bytes, Purpose::Publication);
      }
      if (tail_write == RebuildTailWrite::CheckKnownZero) {
        co_await check_zero_tail(io, *fresh, tail_write);
        if (coverage)
          ++coverage->ordinary_zero_checks;
      }
      const auto *delta_prior = io.dpu_delta_successors
                                    ? find_ordered_delta(io, remote(source.slot.address()).p_addr)
                                    : nullptr;
      const bool delta_hot = delta_prior && delta_prior->generation == generation;
      bool same_slot;
      {
        ScopedNanoseconds timer(sample, MaintenancePart::Publish);
        if (coverage)
          publish_before = io_total(io);
        co_await redirect_closed(io, remote(source.slot.address()), overflow, requested, layout);
        same_slot = co_await publish_rebuild(io, root, source, fresh->slot, key);
      }
      erase_retired_meta(caches, source.slot.address(), coverage);
      // Publish first: a generated cache entry must never expose a private Extent.
      install_built_meta(caches, art8::local(fresh->address), std::move(fresh->built_meta),
                         coverage);
      record_sample(0);
      static const bool audit_cow_frames = std::getenv("DMINDEX_ART_RA_DPU_BASE_COW_FRAME_AUDIT");
      if (audit_cow_frames)
        audit_base_cow_frames(io, remote(source.slot.address()), generation, meta.B, rebuilt);
      if (auto *audit = io.base_access_audit)
        audit->rebuilds.push_back({remote(source.slot.address()).p_addr, fresh->address.p_addr,
                                   generation, next_generation, audit->operation, 0});
      if (io.dpu_base_successors || io.dpu_base_retirements) {
        const auto old = remote(source.slot.address());
        const auto *published = io.dpu_learned_base[old.mem_id];
        const auto *view = published ? published->load(std::memory_order_acquire) : nullptr;
        const auto *prior = view ? view->find(old.p_addr) : nullptr;
        if (!prior && io.dpu_renewed_base[old.mem_id]) {
          const auto *renewal = io.dpu_renewed_base[old.mem_id]->load(std::memory_order_acquire);
          prior = renewal ? renewal->find(old.p_addr) : nullptr;
        }
        if (prior && prior->generation == generation) {
          if (io.dpu_base_retirements)
            io.dpu_base_retirements->append({old.p_addr, uint64_t(generation) << 32, 0, 0, 0, 0});
        }
        if (io.dpu_base_successors && prior && prior->generation == generation) {
          uint64_t fresh_control = 0;
          std::memcpy(&fresh_control, fresh->image.data(), sizeof(fresh_control));
          DpaBaseHotSample successor{
              fresh->address.p_addr, fresh_control, fresh->M, fresh->B, 0, 0};
          if (io.dpu_base_successors->record_predecessor) {
            successor.meta_bytes |= DPA_BASE_HOT_PREDECESSOR;
            successor.begin = uint32_t(old.p_addr);
            successor.end = uint32_t(old.p_addr >> 32);
          }
          io.dpu_base_successors->append(successor);
        }
      }
      if (delta_hot) {
        uint64_t fresh_control = 0;
        std::memcpy(&fresh_control, fresh->image.data(), sizeof(fresh_control));
        io.dpu_delta_successors->append(
            {fresh->address.p_addr, fresh_control, fresh->M, fresh->B, 0,
             uint32_t(bool(delta_prior->reserved & DpaOrderedDeltaDsOnly))});
      }
      if (coverage) {
        ++coverage->ordinary;
        coverage->ordinary_write_bytes += write_bytes;
        coverage->ordinary_omitted_zero_bytes += fresh->image.size() - write_bytes;
      }
      if (same_slot) {
        RebuildReplacement result{fresh->slot, fresh->M, fresh->B, next_generation};
        if (layout.calibrated_ds)
          std::memcpy(result.calibration.data(),
                      fresh->image.data() + ControlBytes + layout.ds_bytes() - DsCalibrationBytes,
                      DsCalibrationBytes);
        co_return result;
      }
      co_return std::nullopt;
    }
  }

  check(source.incoming.owner.raw, "ART-RA split requires an Upper root");
  const auto cut = split_rank(rows, meta.range, total, base_capacity);
  std::vector<UpperSlot> replacements;
  std::vector<BuiltMeta> built_meta;
  if (cut) {
    const auto pivot = meta.range.symbol(rows[cut].key);
    std::optional<FreshExtent> left, right;
    try {
      ScopedNanoseconds timer(sample, MaintenancePart::Build);
      left = make_fresh(arena, rows.first(cut),
                        {meta.range.prefix, meta.range.start, uint8_t(pivot - 1)}, next_generation,
                        layout, caches, &io.stats.d1);
      right = make_fresh(arena, rows.subspan(cut), {meta.range.prefix, pivot, meta.range.end},
                         next_generation, layout, caches, &io.stats.d1);
    } catch (const std::length_error &) {
    }
    if (left && right) {
      std::vector<tree_group::WriteRequest> writes{
          {left->address, left->image.data(), uint32_t(left->write_bytes(tail_write)),
           Purpose::Publication},
          {right->address, right->image.data(), uint32_t(right->write_bytes(tail_write)),
           Purpose::Publication}};
      {
        ScopedNanoseconds timer(sample, MaintenancePart::Write);
        co_await io.write_batch(std::move(writes));
      }
      if (tail_write == RebuildTailWrite::CheckKnownZero) {
        co_await check_zero_tail(io, *left, tail_write);
        co_await check_zero_tail(io, *right, tail_write);
      }
      account_split_extent(*left, tail_write, coverage);
      account_split_extent(*right, tail_write, coverage);
      for (auto *fresh : {&*left, &*right})
        if (fresh->built_meta)
          built_meta.emplace_back(art8::local(fresh->address), std::move(fresh->built_meta));
      replacements = {{left->slot, uint8_t(pivot - 1)}, {right->slot, meta.range.end}};
    }
  }
  if (replacements.empty())
    co_await partition(io, arena, rows, meta.range, next_generation, layout, base_capacity,
                       replacements, sample, tail_write, coverage, caches, built_meta);
  {
    ScopedNanoseconds timer(sample, MaintenancePart::Publish);
    if (coverage)
      publish_before = io_total(io);
    co_await publish_split(io, arena, root, source, replacements, meta.range.end, key,
                           meta.range.prefix, overflow, requested, layout, coverage, caches,
                           sample != nullptr);
  }
  erase_retired_meta(caches, source.slot.address(), coverage);
  for (auto &[address, meta] : built_meta)
    install_built_meta(caches, address, std::move(meta), coverage);
  record_sample(1);
  if (auto *audit = io.base_access_audit)
    for (const auto &replacement : replacements)
      audit->rebuilds.push_back({remote(source.slot.address()).p_addr,
                                 remote(replacement.slot.address()).p_addr, generation,
                                 next_generation, audit->operation, 1});
  co_return std::nullopt;
}

task<bool> maintain_and_append(Io &io, tree_group::SourceArena &arena, r_addr root,
                               ExtentRead source, ExtentProbe meta, const ExtentLayout &layout,
                               uint32_t base_capacity, std::string_view key, uint64_t overflow,
                               unsigned overflow_request, const Bytes &record, Coverage *coverage,
                               ReadCaches *caches, RebuildTailWrite tail_write) {
  for (unsigned attempt = 0; attempt < RetryLimit; ++attempt) {
    const auto fresh = co_await maintain(io, arena, root, source, meta, layout, base_capacity, key,
                                         overflow, overflow_request, coverage, caches, tail_write);
    if (!fresh)
      co_return false;
    const auto address = remote(fresh->slot.address());
    meta.control = Control::Legacy::make(fresh->generation, ExtentState::Open, 0);
    meta.M = fresh->M;
    meta.B = fresh->B;
    meta.calibration =
        layout.calibrated_ds
            ? std::span<const uint8_t>{reinterpret_cast<const uint8_t *>(fresh->calibration.data()),
                                       DsCalibrationBytes}
            : std::span<const uint8_t>{};
    std::optional<AppendTag> tag;
    if (bi_delta::enabled())
      tag = co_await prepare_append_tag(io, address, meta, layout, meta.control, key, caches,
                                        coverage, {}, record.size());
    const auto requested = append_request(record.size(), tag);
    const auto old = tag && tag->paired_old ? *tag->paired_old
                     : layout.ds            ? co_await io.reserve_ds(address, requested)
                                            : co_await io.reserve(address, record.size());
    const auto admission = Control::admit(old, fresh->generation, record.size(), layout);
    note_paired_admission(io, tag, admission);
    if (admission == Control::Admission::Retry)
      co_return false;
    if (caches && source.snapshot &&
        source.snapshot->slot(source.ordinal).slot.raw == source.slot.raw)
      source.snapshot = caches->refresh_upper_slot(source.snapshot, source.ordinal, fresh->slot);
    meta.control = old;
    if (admission == Control::Admission::Accepted) {
      if (caches)
        caches->fill_write_geometry(fresh->slot.address(), meta.M, meta.B, old, meta.calibration);
      co_await complete_append(io, address, meta, layout, old, record, key, caches, coverage, {},
                               tag);
      if (coverage) {
        ++coverage->appends;
        ++coverage->put_rebuild_reuse;
        coverage->ds_published += layout.ds;
      }
      co_return true;
    }

    // The first overflow on the replacement still owns its maintenance.
    source.slot = fresh->slot;
    meta.calibration = {};
    overflow = old;
    overflow_request = requested;
  }
  throw std::runtime_error("ART-RA replacement Put did not converge");
}

struct ReadResult {
  std::vector<Record> records;
  std::optional<std::string> next;
};

std::optional<UpperSlot> cached_child(const CachedUpperNode &node, std::string_view key, bool exact,
                                      int after = -1, size_t *ordinal = nullptr) {
  const auto prefix = node.prefix();
  if (!key.starts_with(prefix))
    return std::nullopt;
  const int symbol = key.size() == prefix.size() ? -1 : uint8_t(key[prefix.size()]);
  std::optional<UpperSlot> child;
  for (unsigned i = 0; i < node.header.count; ++i) {
    const auto value = node.slot(i);
    if (value.slot.start() <= after || symbol > value.end_char ||
        (exact && symbol >= 0 && symbol < value.slot.start()))
      continue;
    if (!child || child->slot.start() > value.slot.start()) {
      child = value;
      if (ordinal)
        *ordinal = i;
    }
  }
  return child;
}

// The winning append closes the old Extent before publishing its replacement.
// Wait on the incoming slot only. A split, a frozen slot or a bounded timeout
// leaves full route validation to the caller.
task<Slot> read_replacement_slot(Io &io, const CachedUpperNode &node, size_t ordinal, Slot old,
                                 bool closed) {
  const auto address = remote(node.address()) + slot_offset(ordinal);
  Slot slot{co_await read_word(io, address, Purpose::Upper)};
  if (io.pipelined_requests && closed && !old.frozen()) {
    constexpr unsigned max_polls = 32;
    for (unsigned poll = 0; poll < max_polls && slot.raw == old.raw; ++poll) {
      co_await io.pause();
      slot = Slot{co_await read_word(io, address, Purpose::Upper)};
    }
  }
  co_return slot;
}

task<std::optional<ReadResult>>
read_cached(Io &io, ReadCaches &cache, const ExtentLayout &layout, const ReadCaches::UpperPtr &node,
            std::string_view key, size_t count, bool exact, Coverage *coverage, ScanCursor *cursor,
            std::optional<PrefetchedExtent> *pending, bool successor, ScanReplicaRoute replicas) {
  int after = -1;
  for (;;) {
    size_t ordinal = 0;
    const auto child = cached_child(*node, key, exact, after, &ordinal);
    if (!child)
      co_return std::nullopt;
    const auto prefix = node->prefix();
    if (!child->slot.is_extent()) {
      if (pending)
        discard_prefetch(*pending, *coverage);
      const auto parent = remote(node->address());
      uint64_t current = 0;
      Bytes next(child->slot.read_bytes());
      std::vector<ReadRequest> reads{
          {parent, &current, 8, Purpose::Upper},
          {remote(child->slot.address()), next.data(), uint32_t(next.size()), Purpose::Upper}};
      co_await io.read_batch(std::move(reads));
      if (current == node->header.word()) {
        try {
          std::string child_prefix(prefix);
          child_prefix += char(child->slot.start());
          std::vector<NodeProof> trace{{parent, current, node}};
          auto e = co_await seek(io, child->slot, std::move(next), std::move(child_prefix), key,
                                 !exact, key == prefix, {}, trace, &cache, cursor || exact, 0,
                                 meta_read_access(layout, &cache, coverage));
          co_await check_path(io, trace);
          if (!e) {
            if (exact)
              co_return std::nullopt;
            after = child->slot.start();
            continue;
          }
          const auto meta = decoded_read_meta(*e, layout);
          if (Control::Legacy::state(meta.control) == ExtentState::Redirect)
            erase_retired_meta(&cache, e->slot.address(), coverage);
          if (!Control::readable(meta.control, layout))
            throw RetryRoute{};
          if (e->cached_meta && coverage)
            ++coverage->double_hits;
          else
            sample_query_meta(coverage, meta, e->meta.size());
          if (!e->cached_meta && !cache.d2())
            cache.fill_meta(e->slot.address(), meta,
                            coverage ? coverage->meta_admission_sample() : nullptr);
          if (e->snapshot) {
            if (cursor)
              remember_path(cache, *cursor, trace, e->snapshot);
            else if (exact)
              cache_verified_path(cache, trace);
            else
              cache.fill_upper(e->snapshot);
          }
          auto rows =
              co_await read_rows(io, remote(e->slot.address()), meta, layout, key, count, exact,
                                 coverage, nullptr, cache.partial_ds_prefix(), replicas, nullptr,
                                 nullptr, nullptr, &cache, e->cached_meta.get(), e->meta.size());
          if (coverage)
            ++coverage->cached_internal_reads;
          auto next_key = !exact && rows.size() < count ? meta.range.upper_bound() : std::nullopt;
          co_return ReadResult{std::move(rows), std::move(next_key)};
        } catch (const RetryRoute &) {
        }
      }
      cache.invalidate_upper(node);
      co_return std::nullopt;
    }

    const auto e = child->slot.address();
    ReadCaches::MetaPtr meta_ptr;
    Bytes wire;
    std::optional<BatchedBlindWitness> batched_witness;
    bool base_prefetched = false;
    // COW Extents come from a monotonic arena: range/geometry do not change
    // at this address, and replacement closes the old control first. Only a
    // containing-range entry uses control alone; successor route proofs stay.
    const Range range{prefix, child->slot.start(), child->end_char};
    const bool verify_upper =
        successor || after >= 0 || child->slot.frozen() || range.symbol(key) < range.start;
    uint64_t h1 = node->header.word();
    const auto finish = [&](std::vector<Record> rows) {
      if (cursor && rows.size() < count)
        remember_path(cache, *cursor, {{remote(node->address()), h1, node}}, node);
      auto next_key = !exact && rows.size() < count ? range.upper_bound() : std::nullopt;
      return ReadResult{std::move(rows), std::move(next_key)};
    };
    if (pending && *pending && (*pending)->issued &&
        (*pending)->parent->address() == node->address() &&
        (*pending)->parent->header.word() == node->header.word() &&
        (*pending)->parent->prefix() == prefix && (*pending)->child.slot.raw == child->slot.raw &&
        (*pending)->child.end_char == child->end_char &&
        (*pending)->upper_word == node->header.word()) {
      uint64_t captured;
      std::memcpy(&captured, (*pending)->wire.data(), ControlBytes);
      if (Control::readable(captured, layout)) {
        h1 = (*pending)->upper_word;
        meta_ptr = std::move((*pending)->cached);
        wire = std::move((*pending)->wire);
        pending->reset();
        ++coverage->prefetch.used;
      }
    }
    const tree_group::DpuOrderedDeltaView *replica_ds = nullptr;
    tree_group::VerifiedDeltaCuts::Entry *verified_cut = nullptr;
    uint64_t planned_cut = 0;
    unsigned ds_prefix_bytes = 0;
    const auto published_ds = [&](const tree_group::DpuOrderedDeltaView &view) {
      ++io.stats.scan_replica.delta_sidecars;
      const auto *sidecar =
          second_delta_catalog(io, view) ? io.dpu_ordered_refresh_ds : io.dpu_ordered_delta_ds;
      const auto ds_index =
          dpa_ordered_delta_ds_start(view.reserved & ~tree_group::DpuOrderedDeltaSecondCatalog);
      const size_t begin = 2 * size_t(ds_index - 1);
      const size_t length = 2 * size_t(view.records);
      check(ds_index && sidecar && begin <= sidecar->size() && length <= sidecar->size() - begin,
            "ART-RA ordered Delta DS sidecar bounds");
      return std::span<const uint8_t>(*sidecar).subspan(begin, length);
    };
    if (wire.empty()) {
      if (pending)
        discard_prefetch(*pending, *coverage);
      meta_ptr = cache.meta(e, meta_read_access(layout, &cache, coverage).stats);
      if (meta_ptr && !exact && replicas.delta_eligible && !cache.ds_prefix_cache() &&
          io.dpu_ordered_delta_ds) {
        const auto *view = find_ordered_delta(io, remote(e).p_addr);
        static const bool read_live_ds_only = std::getenv("DMINDEX_ART_RA_DPU_DS_ONLY_READ_MN");
        if (view && view->reserved) {
          if (read_live_ds_only && (view->reserved & DpaOrderedDeltaDsOnly))
            ++io.stats.dpu_ds_only_read_mn;
          else
            replica_ds = view;
        }
      }
      const bool use_sidecar = replica_ds && !(replica_ds->reserved & DpaOrderedDeltaDsOnly);
      if (io.dpu_overlap_control && replicas.delta_eligible && !exact && !verify_upper &&
          !pending && meta_ptr && layout.length_ds && layout.base_relative_ds &&
          (cache.ds_prefix_cache() || use_sidecar) && !meta_ptr->refined() &&
          !meta_ptr->has_obsolete_proof()) {
        const auto *replica = use_sidecar ? replica_ds : find_ordered_delta(io, remote(e).p_addr);
        uint64_t expected = 0;
        if (replica && (use_sidecar || meta_ptr->descriptor_count() >= replica->records))
          expected = Control::Packed::make(replica->generation, ExtentState::Open, replica->bytes,
                                           replica->records);
        else if (!replica && io.dpu_overlap_cached_control)
          expected = meta_ptr->observed_control();
        const auto extent_address = remote(e);
        if (expected && Control::readable(expected, layout) && io.dpu_verified_delta_cuts) {
          verified_cut = &io.dpu_verified_delta_cuts->slot(extent_address);
          planned_cut = expected;
          io.stats.dpu_control_unverified += !verified_cut->matches(extent_address, expected);
        }
        if (expected && Control::readable(expected, layout) &&
            (!verified_cut || verified_cut->matches(extent_address, expected))) {
          const auto ds = use_sidecar ? published_ds(*replica) : std::span<const uint8_t>{};
          const auto capture = meta_ptr->view(expected, ds, range, layout.codec);
          ExtentControlRead proof{replica, 0, verified_cut != nullptr || io.dpu_overlap_grown_tail};
          auto &stats = io.stats;
          const auto base_reads = stats.dpu_base_reads;
          const auto delta_reads = stats.dpu_ordered_delta_reads;
          auto rows = co_await read_rows(io, remote(e), capture, layout, key, count, false,
                                         coverage, nullptr, cache.partial_ds_prefix(), replicas,
                                         &proof, use_sidecar ? replica : nullptr);
          ++stats.dpu_control_reads;
          stats.dpu_control_meta_reads += !replica;
          const auto base = stats.dpu_base_reads - base_reads;
          const auto delta = stats.dpu_ordered_delta_reads - delta_reads;
          const bool match = proof.observed == expected && !proof.rank_mismatch;
          if (!match && verified_cut && verified_cut->matches(extent_address, expected))
            *verified_cut = {};
          if (match || proof.grown_tail_bytes) {
            stats.dpu_control_matches += match;
            stats.dpu_control_meta_matches += match && !replica;
            stats.dpu_control_grown += !match;
            stats.dpu_control_grown_reused += !match;
            stats.dpu_control_grown_tail_bytes += proof.grown_tail_bytes;
            stats.dpu_control_grown_ordered += proof.used_ordered_prefix;
            stats.dpu_control_both += base && delta;
            if (coverage)
              ++coverage->double_hits;
            co_return finish(std::move(rows));
          }
          if (proof.rank_mismatch) {
            ++stats.dpu_control_rank_misses;
            // The Control proved this same generation. Its witness can
            // serve the ordinary replan even though the rank prediction failed.
            batched_witness = std::move(proof.witness);
          }
          stats.dpu_control_discarded_base += base;
          stats.dpu_control_discarded_delta += delta;
          stats.dpu_control_grown +=
              Control::readable(proof.observed, layout) &&
              Control::Legacy::generation(proof.observed) ==
                  Control::Legacy::generation(expected) &&
              Control::Packed::tail(proof.observed) > Control::Packed::tail(expected);
          wire.resize(ControlBytes);
          std::memcpy(wire.data(), &proof.observed, ControlBytes);
        }
      }
    }
    if (wire.empty()) {
      // Predict only whether to fetch more bytes, never the number of live entries.
      auto ds_bytes = (cache.ds_prefix_cache() || replica_ds) ? 0 : layout.ds_bytes();
      if (exact && cache.d2() && meta_ptr && layout.base_relative_ds && layout.length_ds &&
          bi_delta::side_tagged() && cache.recent_growth(e))
        ds_bytes = layout.ds_bytes();
      static const auto read_prefix = [] {
        const auto *option = std::getenv("DMINDEX_ART_RA_DS_READ_PREFIX_BYTES");
        if (!option)
          return 0u;
        const std::string_view text(option);
        check(!text.empty() && text.find_first_not_of("0123456789") == text.npos,
              "ART-RA DS read prefix must be a byte count");
        const auto bytes = std::stoul(option);
        check(bytes >= 16 && bytes <= 384 && bytes % sizeof(LengthDsEntry) == 0,
              "ART-RA DS read prefix byte bounds");
        return unsigned(bytes);
      }();
      if (read_prefix && !exact && meta_ptr && layout.length_ds && layout.base_relative_ds &&
          !layout.calibrated_ds && read_prefix < ds_bytes) {
        ds_prefix_bytes = read_prefix;
        ++io.stats.ds_prefix_reads;
        io.stats.ds_prefix_saved_bytes += ds_bytes - read_prefix;
        ds_bytes = read_prefix;
      }
      wire.resize(meta_ptr ? ControlBytes + ds_bytes : child->slot.read_bytes());
      std::vector<ReadRequest> reads;
      if (verify_upper)
        reads.push_back({remote(node->address()), &h1, 8, Purpose::Upper});
      reads.push_back({remote(e), wire.data(), uint32_t(wire.size()),
                       meta_ptr ? Purpose::Header : Purpose::Directory});
      static const bool batch_blind = [] {
        const auto *flag = std::getenv("DMINDEX_ART_RA_BATCH_BLIND_WITNESS");
        return flag && std::string_view(flag) == "1";
      }();
      // GET can prove the candidate from the same batch as the live header.
      // The scan batching setting only controls range queries.
      if ((exact || batch_blind) && meta_ptr && layout.base_relative_ds &&
          layout.codec == Kind::Blind) {
        const auto immutable = meta_ptr->view(0, {}, range, layout.codec);
        if (!immutable.locator.empty()) {
          const auto candidate = compact_codec::query(Kind::Blind, immutable.locator, key,
                                                      immutable.range.locator_prefix());
          if (candidate.kind == compact_codec::ResultKind::SpeculativeCandidate) {
            check(candidate.lo < immutable.N, "ART-RA batched witness rank");
            const auto start = immutable.pos(candidate.lo);
            const auto bytes = immutable.pos(candidate.lo + 1) - start;
            // This read only uses immutable Base geometry. Route and Control
            // validation below still precede proof or use of the witness.
            const auto *saved = io.scan_witness_reuse
                                    ? io.blind_witness_cache->find(remote(e), candidate.lo, bytes)
                                    : nullptr;
            if (saved) {
              batched_witness.emplace(BatchedBlindWitness{
                  candidate, Bytes(saved->record.data(), saved->record.data() + bytes),
                  saved->generation});
            } else {
              batched_witness.emplace(BatchedBlindWitness{candidate, Bytes(bytes)});
              reads.push_back({remote(e) + immutable.M + start, batched_witness->bytes.data(),
                               bytes, Purpose::Base});
            }
            static const bool prefetch_base =
                std::getenv("DMINDEX_ART_RA_DPU_EARLY_BASE") != nullptr;
            if (prefetch_base && replica_ds && !verify_upper && (!pending || !*pending)) {
              const auto begin = immutable.pos(candidate.lo + 1);
              const auto end = immutable.pos(end_rank(candidate.lo, count, immutable.N));
              if (end > begin)
                base_prefetched = io.start_base_prefetch(remote(e), replica_ds->generation,
                                                         {remote(e) + immutable.M + begin, nullptr,
                                                          uint32_t(end - begin), Purpose::Base});
            }
          }
        }
      }
      co_await io.read_batch(std::move(reads));
      io.stats.batched_blind_reads += batched_witness && !batched_witness->cached_generation;
    }
    uint64_t control;
    std::memcpy(&control, wire.data(), ControlBytes);
    const auto state = Control::Legacy::state(control);
    const bool closing =
        state == ExtentState::Open && Control::tail(control, layout.ds) > layout.delta_capacity;
    if (io.pipelined_requests && exact && !verify_upper && !base_prefetched && cache.d2() &&
        (closing || state == ExtentState::Redirect)) {
      // Repeating the original GET here would refetch the same retired
      // header and Base witness. Only a same-range replacement is reusable.
      if (cache.upper(prefix) != node)
        throw RetryRoute{};
      const Slot next = co_await read_replacement_slot(io, *node, ordinal, child->slot, true);
      if (next.is_extent() && !next.frozen() && next.raw != child->slot.raw &&
          next.start() == child->slot.start() &&
          co_await read_word(io, remote(node->address()), Purpose::Upper) == node->header.word()) {
        erase_retired_meta(&cache, e, coverage);
        if (coverage)
          ++coverage->redirects;
        cache.refresh_upper_slot(node, ordinal, next);
        // Retry through the normal header, key and publication checks.
        throw RetryRoute{};
      }
    }
    if (state == ExtentState::Redirect) {
      if (base_prefetched)
        co_await io.discard_base_prefetch();
      erase_retired_meta(&cache, e, coverage);
      if (coverage)
        ++coverage->redirects;
      cache.invalidate_upper(node);
      co_return std::nullopt;
    }
    if (h1 != node->header.word()) {
      if (base_prefetched)
        co_await io.discard_base_prefetch();
      cache.invalidate_upper(node);
      co_return std::nullopt;
    }
    if (!Control::readable(control, layout)) {
      if (base_prefetched)
        co_await io.discard_base_prefetch();
      throw RetryRoute{};
    }

    if (verified_cut && control == planned_cut) {
      const auto extent_address = remote(e);
      *verified_cut = {extent_address.p_addr, control, extent_address.mem_id};
    }
    auto ds = std::span<const uint8_t>(wire).subspan(ControlBytes);
    if (ds_prefix_bytes) {
      // The length-DS planner uses the complete used Delta if the captured
      // count exceeds the descriptor span. The live Control still governs it.
      io.stats.ds_prefix_overflow +=
          Control::Packed::count(control) > ds_prefix_bytes / sizeof(LengthDsEntry);
    }
    if (replica_ds) {
      const unsigned tail = Control::Packed::tail(control), count = Control::Packed::count(control);
      if (Control::Legacy::generation(control) == replica_ds->generation &&
          tail >= replica_ds->bytes && count >= replica_ds->records) {
        ds = published_ds(*replica_ds);
        io.stats.dpu_delta_ds_only_uses += bool(replica_ds->reserved & DpaOrderedDeltaDsOnly);
      } else {
        replica_ds = nullptr;
      }
    }
    const auto meta =
        meta_ptr ? meta_ptr->view(control, ds, {prefix, child->slot.start(), child->end_char},
                                  layout.codec)
                 : decode_extent_meta(wire, layout);
    if (layout.codec == Kind::Blind && bi_delta::side_tagged()) {
      auto &d1 = io.stats.d1;
      d1.meta_hits += bool(meta_ptr);
      d1.meta_misses += !meta_ptr;
      if (!meta.locator.empty()) {
        const bool packed = compact_codec::is_blind_tree_bits(meta.locator);
        d1.packed_reads += packed;
        d1.fixed_reads += !packed;
      }
    }
    if (!meta_ptr) {
      check(meta.range.prefix == prefix && meta.range.start == child->slot.start() &&
                meta.range.end == child->end_char,
            "ART-RA cached slot/Extent range mismatch");
      sample_query_meta(coverage, meta, wire.size());
      if (!cache.d2())
        cache.fill_meta(e, meta, coverage ? coverage->meta_admission_sample() : nullptr);
    } else if (coverage) {
      ++coverage->double_hits;
    }
    // In the joined read-only trial, all Delta records meet the trace's
    // minimum wire size. Base N plus the maximum Delta count is an upper
    // bound on how many results this Extent can return.
    if (pending && child->end_char != 255 &&
        count > meta.N + Control::tail(meta.control, false) / coverage->prefetch_min_record_bytes) {
      if (auto boundary = meta.range.upper_bound()) {
        const auto next = cached_child(*node, *boundary, false, child->slot.start());
        if (next && next->slot.is_extent() && !next->slot.frozen() &&
            next->slot.start() == child->end_char + 1 && node->address().mn == e.mn &&
            next->slot.address().mn == e.mn) {
          auto cached = cache.meta(next->slot.address());
          Bytes next_wire(cached ? ControlBytes : next->slot.read_bytes());
          pending->emplace(PrefetchedExtent{node, *next, std::move(cached), std::move(next_wire)});
        }
      }
    }
    if (batched_witness && batched_witness->cached_generation &&
        batched_witness->cached_generation != Control::Legacy::generation(control))
      batched_witness.reset();
    auto rows = co_await read_rows(io, remote(e), meta, layout, key, count, exact, coverage,
                                   pending && *pending ? &**pending : nullptr,
                                   cache.partial_ds_prefix(), replicas, nullptr, replica_ds,
                                   batched_witness ? &*batched_witness : nullptr, &cache,
                                   meta_ptr.get(), wire.size());
    if (base_prefetched)
      co_await io.discard_base_prefetch();
    co_return finish(std::move(rows));
  }
}

task<ReadResult> read_extent(Io &io, r_addr root, const ExtentLayout &layout, std::string_view key,
                             size_t count, bool exact, ReadCaches *cache, Coverage *coverage,
                             ScanCursor *cursor = nullptr,
                             std::optional<PrefetchedExtent> *pending = nullptr,
                             bool successor = false, ScanReplicaRoute replicas = {}) {
  for (unsigned attempt = 0; attempt < RetryLimit; ++attempt) {
    try {
      if (cursor) {
        while (!cursor->empty()) {
          auto node = cursor->back();
          if (auto hit = co_await read_cached(io, *cache, layout, node, key, count, exact, coverage,
                                              cursor, pending, successor, replicas)) {
            if (coverage)
              ++coverage->cursor_reads;
            co_return std::move(*hit);
          }
          cursor->pop_back();
        }
      }
      if (cache) {
        const auto start = exact ? std::min(key.size(), cache->longest_prefix()) : key.size();
        for (size_t n = start;; --n) {
          if (auto node = cache->upper(key.substr(0, n))) {
            if (auto hit = co_await read_cached(io, *cache, layout, node, key, count, exact,
                                                coverage, cursor, pending, successor, replicas))
              co_return std::move(*hit);
          }
          if (!n)
            break;
        }
      }
      if (pending)
        discard_prefetch(*pending, *coverage);
      auto e = co_await locate(io, root, key, !exact, cache, cursor, 0, {},
                               meta_read_access(layout, cache, coverage));
      if (!e)
        co_return ReadResult{};
      const auto meta = decoded_read_meta(*e, layout);
      if (Control::Legacy::state(meta.control) == ExtentState::Redirect)
        erase_retired_meta(cache, e->slot.address(), coverage);
      if (Control::readable(meta.control, layout)) {
        if (e->cached_meta && coverage)
          ++coverage->double_hits;
        else
          sample_query_meta(coverage, meta, e->meta.size());
        if (cache && !e->cached_meta && !cache->d2())
          cache->fill_meta(e->slot.address(), meta,
                           coverage ? coverage->meta_admission_sample() : nullptr);
      }
      auto rows = co_await read_rows(io, remote(e->slot.address()), meta, layout, key, count, exact,
                                     coverage, nullptr, cache && cache->partial_ds_prefix(),
                                     replicas, nullptr, nullptr, nullptr, cache,
                                     e->cached_meta.get(), e->meta.size());
      auto next_key = !exact && rows.size() < count ? meta.range.upper_bound() : std::nullopt;
      co_return ReadResult{std::move(rows), std::move(next_key)};
    } catch (const RetryRoute &) {
      // Retry from the root if a captured route is no longer usable.
      if (pending)
        discard_prefetch(*pending, *coverage);
    }
    co_await io.pause();
  }
  throw std::runtime_error("ART-RA route did not stabilize");
}
} // namespace

task<SameValueAppendStats> append_same_value_reference(tree_group::Io &io,
                                                       tree_group::SourceArena &arena, r_addr root,
                                                       const ExtentLayout &layout,
                                                       uint32_t base_capacity,
                                                       unsigned fill_percent, ReadCaches *caches) {
  check(layout.ds && !layout.calibrated_ds && (fill_percent == 0 || fill_percent == 90),
        "same-value preparation requires DS and explicit one-update/90-percent mode");
  const auto root_entry = co_await read_word(io, root, Purpose::Upper);
  std::vector<Slot> todo{Slot{root_entry}};
  // Preparation reuses the supplied cache; the timed query policy is unchanged.
  Writer writer(io, arena, root, layout, base_capacity, nullptr, caches, caches != nullptr,
                RebuildTailWrite::Full, caches ? 0 : UINT32_MAX);
  SameValueAppendStats stats;
  while (!todo.empty()) {
    const auto slot = todo.back();
    todo.pop_back();
    check(slot.raw && !slot.frozen(), "same-value append live slot");
    const auto addr = remote(slot.address());
    Bytes wire(slot.read_bytes());
    co_await io.read(addr, wire.data(), wire.size(), Purpose::Directory);
    if (!slot.is_extent()) {
      const auto node = decode_upper(wire, slot.capacity());
      for (const auto &child : node.slots)
        todo.push_back(child.slot);
      continue;
    }
    ++stats.extents;
    const auto meta = decode_extent_meta(wire, layout);
    check(Control::Legacy::state(meta.control) == ExtentState::Open, "same-value append Open E");
    auto tail = Control::tail(meta.control, true);
    auto count = Control::Packed::count(meta.control);
    check(tail <= layout.delta_capacity, "same-value append bounded tail");
    stats.prior_delta_bytes += tail;
    stats.after_delta_bytes += tail;
    const unsigned target =
        fill_percent ? layout.delta_capacity * fill_percent / 100 : layout.delta_capacity;
    if (fill_percent && !tail) {
      ++stats.skipped_no_delta;
      continue;
    }
    if (fill_percent && tail >= target) {
      ++stats.skipped_full;
      continue;
    }
    const auto bytes = tail ? tail : meta.B;
    if (!bytes) {
      ++stats.skipped_empty;
      continue;
    }
    Bytes body(bytes);
    const auto start = addr + meta.M + (tail ? meta.B : 0);
    if (tail && bi_delta::enabled()) {
      std::vector<ReadRequest> reads;
      add_extent_body_reads(reads, start, body, 0, meta.control);
      co_await io.read_batch(std::move(reads));
    } else {
      co_await io.read(start, body.data(), body.size(), Purpose::Publication);
    }
    std::vector<RecordView> rows;
    const bool parsed = tail && bi_delta::enabled()
                            ? parse_extent_delta(body, meta.control, true, rows, ds_directory(meta))
                            : parse_views(body, true, rows, layout.new_key_bit_ds);
    check(parsed && !rows.empty(), "same-value append source CRC");
    std::vector<Record> pool;
    if (fill_percent) {
      std::vector<unsigned> latest;
      latest.reserve(rows.size());
      for (unsigned i = 0; i < rows.size(); ++i)
        latest.push_back(i);
      std::sort(latest.begin(), latest.end(), [&](unsigned a, unsigned b) {
        return rows[a].key == rows[b].key ? a < b : rows[a].key < rows[b].key;
      });
      for (unsigned i = 0; i < latest.size(); ++i)
        if (i + 1 == latest.size() || rows[latest[i]].key != rows[latest[i + 1]].key)
          pool.push_back({std::string(rows[latest[i]].key), std::string(rows[latest[i]].value)});
    } else {
      const auto &row = tail ? rows.back() : rows.front();
      pool.push_back({std::string(row.key), std::string(row.value)});
    }
    unsigned serial = 0;
    while (true) {
      const auto &row = pool[(uint64_t(serial) * 104729 + 2333) % pool.size()];
      Bytes encoded;
      append_record(encoded, row);
      const auto size =
          layout.new_key_bit_ds ? marked_delta_slot_bytes(encoded.size()) : encoded.size();
      if (size > target - tail)
        break;
      co_await writer.put(row);
      const auto after = co_await read_word(io, addr, Purpose::Header);
      check(Control::Legacy::state(after) == ExtentState::Open &&
                Control::Legacy::generation(after) == Control::Legacy::generation(meta.control) &&
                Control::tail(after, true) == tail + size &&
                Control::Packed::count(after) == count + 1,
            "same-value append unexpectedly rebuilt/replaced E");
      tail += size;
      ++count;
      ++stats.appended;
      stats.appended_bytes += size;
      stats.after_delta_bytes += size;
      ++serial;
      if (!fill_percent)
        break;
    }
    if (serial)
      ++stats.updated_extents;
    else
      ++stats.skipped_full;
  }
  check((co_await read_word(io, root, Purpose::Upper)) == root_entry,
        "same-value append changed root");
  check(stats.extents == stats.updated_extents + stats.skipped_empty + stats.skipped_full +
                             stats.skipped_no_delta &&
            stats.after_delta_bytes == stats.prior_delta_bytes + stats.appended_bytes,
        "same-value preparation event/byte closure");
  co_return stats;
}

#ifndef DMINDEX_ART_RA_READ_ONLY_SERVICE
struct QuiescentDeltaWalk {
  uint64_t root_word, navigation_bytes = 0, navigation_reads = 0, navigation_batches = 0,
                      navigation_read_ns = 0;
};

template <class Visit>
static task<QuiescentDeltaWalk>
walk_quiescent_delta_extents(Io &io, r_addr root, const ExtentLayout &layout, Visit visit,
                             bool single_mn = false, bool batch_reads = false) {
  check(root.mem_id == 0 && layout.length_ds && layout.base_relative_ds && !layout.calibrated_ds &&
            layout.delta_capacity == 4096,
        "quiescent Delta layout");
  struct Pending {
    Slot slot;
    std::string prefix;
    uint8_t end;
  };
  QuiescentDeltaWalk result{co_await read_word(io, root, Purpose::Upper)};
  std::vector<Pending> pending{{Slot{result.root_word}, {}, 255}};
  std::vector<uint64_t> visited;
  // Use the same per-QP batch bound as NativeIo.
  std::array<Pending, 8> nodes{};
  std::array<Bytes, nodes.size()> wire;
  std::array<ReadRequest, nodes.size()> reads{};
  while (!pending.empty()) {
    const auto count = std::min(pending.size(), batch_reads ? nodes.size() : size_t{1});
    for (size_t i = 0; i < count; ++i) {
      auto &next = nodes[i];
      next = std::move(pending.back());
      pending.pop_back();
      check(next.slot.raw && !next.slot.frozen(), "ordered Delta prefix requires a quiescent tree");
      const auto addr = remote(next.slot.address());
      if (single_mn || batch_reads)
        check(addr.mem_id == root.mem_id, "ordered Delta prefix requires one MN");
      visited.push_back(tree_group::addr_raw(addr));
      wire[i].resize(next.slot.read_bytes());
      const auto bytes = static_cast<uint32_t>(wire[i].size());
      reads[i] = {addr, wire[i].data(), bytes, Purpose::Directory};
      result.navigation_bytes += bytes;
    }
    {
      ScopedNanoseconds timer(&result.navigation_read_ns);
      if (count == 1) {
        const auto &read = reads.front();
        co_await io.read(read.addr, read.dst, read.bytes, read.purpose);
      } else {
        co_await io.read_batch(std::vector<ReadRequest>(reads.begin(), reads.begin() + count));
      }
    }
    result.navigation_reads += count;
    ++result.navigation_batches;
    for (size_t i = 0; i < count; ++i) {
      auto &next = nodes[i];
      if (!next.slot.is_extent()) {
        const auto node = decode_upper(wire[i], next.slot.capacity());
        next.prefix.append(node.partial);
        for (const auto &child : node.slots) {
          auto prefix = next.prefix;
          if (!child.slot.is_extent())
            prefix += char(child.slot.start());
          pending.push_back({child.slot, std::move(prefix), child.end_char});
        }
        continue;
      }
      const auto meta = decode_extent_meta(wire[i], layout);
      const auto tail = Control::tail(meta.control, true);
      const auto delta_count = Control::Packed::count(meta.control);
      check(Control::readable(meta.control, layout) && meta.range.prefix == next.prefix &&
                meta.range.start == next.slot.start() && meta.range.end == next.end,
            "ordered Delta prefix original range/state");
      if (!tail)
        check(!delta_count, "quiescent Delta empty count");
      else
        check(delta_count && delta_count <= ds_directory(meta).size() / sizeof(LengthDsEntry),
              "ordered Delta prefix directory bounds");
      co_await visit(reads[i].addr, meta, tail, delta_count);
    }
  }
  std::sort(visited.begin(), visited.end());
  check(std::adjacent_find(visited.begin(), visited.end()) == visited.end(),
        "ordered Delta prefix tree repeats an object");
  co_return result;
}

task<std::vector<QuiescentExtentRange>> quiescent_extent_ranges(Io &io, r_addr root,
                                                                const ExtentLayout &layout) {
  std::vector<QuiescentExtentRange> ranges;
  const auto walk = co_await walk_quiescent_delta_extents(
      io, root, layout,
      [&](r_addr address, const ExtentMeta &meta, uint32_t, uint32_t count) -> task<> {
        ranges.push_back({meta.range.lower_bound(), meta.range.upper_bound(), meta.N + count,
                          address, meta.control, meta.M, meta.B});
        co_return;
      });
  check((co_await read_word(io, root, Purpose::Upper)) == walk.root_word,
        "Extent rank snapshot root changed");
  co_return ranges;
}

task<DpuDeltaPrefill> prefill_dpu_delta(Io &io, r_addr root, const ExtentLayout &layout,
                                        bool include_base) {
  DpuDeltaPrefill result;
  std::array<uint64_t, 2> extents{}, bytes{};
  uint32_t ordered_offset = 0;
  if (io.dpu_ordered_delta)
    check(io.dpu_mn_count == 1 && !include_base && layout.length_ds && layout.base_relative_ds,
          "DPU ordered Delta needs the original signed snapshot with length DS");
  check(!io.dpu_delta_prune_prefill || (!include_base && io.dpu_delta_min_saving.value_or(0) > 0),
        "Short-tail prefill requires a fixed append Delta snapshot");
  namespace delta_rpc = tree_group::dpu_delta;
  const unsigned min_tail = io.dpu_delta_min_saving.value_or(0) + MinDeltaRpcBytes;
  check(!io.dpu_delta_batch_prefill || !include_base,
        "Batch Delta prefill contains original Delta only");
  struct PrefillCandidate {
    r_addr address;
    uint64_t control;
    uint32_t offset, tail;
  };
  std::vector<PrefillCandidate> candidates;
  std::array<std::vector<delta_rpc::PrefillItem>, 2> pending;
  const auto flush = [&](unsigned mn) -> task<> {
    auto &batch = pending[mn];
    if (batch.empty())
      co_return;
    co_await io.prefill_dpu_delta_batch(mn, batch);
    ++result.rpc;
    batch.clear();
  };
  const auto submit = [&](r_addr addr, uint64_t control, uint32_t offset, uint32_t base_bytes,
                          uint32_t tail) -> task<> {
    check(addr.mem_id < io.dpu_mn_count, "DPU Delta prefill owner MN");
    if (io.dpu_delta_batch_prefill) {
      auto &batch = pending[addr.mem_id];
      batch.push_back({addr.p_addr, control, offset});
      if (batch.size() == delta_rpc::MaxPrefillBatch)
        co_await flush(addr.mem_id);
    } else {
      co_await io.prefill_dpu_delta(addr, control, offset, base_bytes);
      ++result.rpc;
    }
    ++extents[addr.mem_id];
    bytes[addr.mem_id] += base_bytes + tail;
    ++result.extents;
    result.bytes += base_bytes + tail;
    result.base_bytes += base_bytes;
    if (io.dpu_delta_membership)
      result.resident.push_back({addr.p_addr, Control::Legacy::generation(control), tail});
    if (io.dpu_ordered_delta) {
      const auto count = Control::Packed::count(control);
      check(count && count <= 170 && tail && tail <= 4096 && ordered_offset <= UINT32_MAX - 4096,
            "DPU ordered Delta descriptor bounds");
      result.ordered.push_back({addr.p_addr, Control::Legacy::generation(control), ordered_offset,
                                uint16_t(count), uint16_t(tail)});
      ordered_offset += (tail + 63) & ~63u;
    }
  };
  const auto walk = co_await walk_quiescent_delta_extents(
      io, root, layout,
      [&](r_addr addr, const ExtentMeta &meta, uint32_t tail, uint32_t) -> task<> {
        const uint32_t base_bytes = include_base ? meta.B : 0;
        if (!tail && !base_bytes)
          co_return;
        if (io.dpu_delta_prune_prefill && tail < min_tail) {
          ++result.skipped_extents;
          result.skipped_bytes += tail;
          co_return;
        }
        const uint32_t offset = meta.M + meta.B;
        if (io.dpu_delta_prefill_limit_mib)
          candidates.push_back({addr, meta.control, offset, tail});
        else
          co_await submit(addr, meta.control, offset, base_bytes, tail);
      },
      false, io.dpu_delta_batch_walk);
  result.navigation_bytes = walk.navigation_bytes;
  result.navigation_reads = walk.navigation_reads;
  result.navigation_batches = walk.navigation_batches;
  result.navigation_read_ns = walk.navigation_read_ns;
  if (io.dpu_delta_prefill_limit_mib) {
    check(io.dpu_mn_count == 1 && !include_base, "Budgeted Delta prefill single MN");
    // These are the resident service's directory and payload costs.
    constexpr uint32_t table_entries = 131072, entry_bytes = 24, alignment = 64;
    uint64_t budget =
        (uint64_t(io.dpu_delta_prefill_limit_mib) << 20) - table_entries * entry_bytes - 64;
    std::sort(candidates.begin(), candidates.end(), [](const auto &a, const auto &b) {
      return a.tail != b.tail ? a.tail > b.tail : a.address.p_addr < b.address.p_addr;
    });
    for (const auto &c : candidates) {
      const auto padded = (c.tail + alignment - 1) & ~(alignment - 1);
      if (padded > budget || result.extents == table_entries / 2) {
        ++result.budget_skipped_extents;
        result.budget_skipped_bytes += c.tail;
        continue;
      }
      co_await submit(c.address, c.control, c.offset, 0, c.tail);
      budget -= padded;
    }
  }
  check((co_await read_word(io, root, Purpose::Upper)) == walk.root_word,
        "DPU Delta prefill root changed");
  for (unsigned mn = 0; mn < io.dpu_mn_count; ++mn) {
    co_await flush(mn);
    co_await io.finish_dpu_delta_prefill(mn, extents[mn], bytes[mn]);
    ++result.rpc;
  }
  const auto by_extent = [](const auto &a, const auto &b) { return a.extent < b.extent; };
  std::sort(result.resident.begin(), result.resident.end(), by_extent);
  std::sort(result.ordered.begin(), result.ordered.end(), by_extent);
  co_return result;
}

task<OrderedDeltaBuild> build_ordered_delta_prefix(Io &io, r_addr root, const ExtentLayout &layout,
                                                   tree_group::SourceArena &arena) {
  check(root.mem_id == 0 && layout.length_ds && layout.base_relative_ds && !layout.calibrated_ds &&
            layout.delta_capacity == 4096,
        "ordered Delta prefix layout");
  OrderedDeltaBuild result;
  Bytes slab;
  slab.reserve(OrderedDeltaBuild::TransferBytes);
  size_t slab_first = 0;
  auto copy_checked = [&](r_addr addr, std::span<const uint8_t> bytes) -> task<> {
    co_await io.write(addr, bytes.data(), bytes.size(), Purpose::Publication);
    Bytes echo(bytes.size());
    co_await io.read(addr, echo.data(), echo.size(), Purpose::Publication);
    check(std::equal(echo.begin(), echo.end(), bytes.begin()),
          "ordered Delta prefix copy verification");
    result.written_bytes += bytes.size();
    result.echo_bytes += echo.size();
  };
  auto flush = [&]() -> task<> {
    if (slab.empty())
      co_return;
    auto at = arena.allocate(slab.size(), 8, tree_group::AllocationKind::DeltaPrefix);
    check(at.mem_id == root.mem_id, "ordered Delta prefix placement");
    co_await copy_checked(at, slab);
    for (size_t i = slab_first; i < result.views.size(); ++i)
      result.views[i].image += at.p_addr;
    slab_first = result.views.size();
    slab.clear();
  };
  const auto walk = co_await walk_quiescent_delta_extents(
      io, root, layout,
      [&](r_addr addr, const ExtentMeta &meta, uint32_t tail, uint32_t count) -> task<> {
        ++result.extents;
        if (!tail)
          co_return;
        Bytes records(tail);
        co_await io.read(addr + meta.M + meta.B, records.data(), records.size(), Purpose::Delta);
        result.source_bytes += records.size();
        if (slab.size() + tail > OrderedDeltaBuild::TransferBytes)
          co_await flush();
        {
          ScopedNanoseconds timer(&result.materialize_ns);
          std::vector<RecordView> rows;
          rows.reserve(count);
          check(parse_views(records, true, rows, layout.new_key_bit_ds) && rows.size() == count,
                "ordered Delta prefix source CRC/count");
          std::array<unsigned, 512> position{};
          std::array<uint16_t, 4096 / Control::Packed::kMinRecordBytes> codes{};
          check(count <= codes.size(), "ordered Delta prefix record limit");
          const auto directory = ds_directory(meta);
          for (unsigned i = 0; i < count; ++i) {
            LengthDsEntry entry;
            std::memcpy(&entry, directory.data() + i * sizeof(entry), sizeof(entry));
            const auto slot =
                layout.new_key_bit_ds ? marked_delta_slot_bytes(rows[i].bytes) : rows[i].bytes;
            check(entry.published() && entry.record_bytes(layout.new_key_bit_ds) == slot,
                  "ordered Delta prefix published record length");
            codes[i] = entry.code();
            position[codes[i]] += slot;
          }
          const auto offset = slab.size();
          unsigned before = 0;
          for (auto &pos : position) {
            const auto n = pos;
            pos = before;
            before += n;
          }
          check(before == tail, "ordered Delta prefix size closure");
          slab.resize(offset + tail);
          // Stable within the code: all versions of a key use one code for this Base.
          for (unsigned i = 0; i < count; ++i) {
            auto &pos = position[codes[i]];
            const auto slot =
                layout.new_key_bit_ds ? marked_delta_slot_bytes(rows[i].bytes) : rows[i].bytes;
            std::memcpy(slab.data() + offset + pos, rows[i].wire, slot);
            pos += slot;
          }
          result.views.push_back({addr.p_addr, offset,
                                  uint16_t(Control::Legacy::generation(meta.control)),
                                  uint16_t(count), uint16_t(tail), 0});
        }
      },
      true);
  result.navigation_bytes = walk.navigation_bytes;
  co_await flush();
  check((co_await read_word(io, root, Purpose::Upper)) == walk.root_word,
        "ordered Delta prefix root changed");
  std::sort(result.views.begin(), result.views.end(),
            [](const auto &a, const auto &b) { return a.extent < b.extent; });
  const auto bytes = result.views.size() * sizeof(OrderedDeltaView);
  if (bytes) {
    result.catalog = arena.allocate(bytes, 8, tree_group::AllocationKind::DeltaPrefix);
    const auto *data = reinterpret_cast<const uint8_t *>(result.views.data());
    for (size_t offset = 0; offset < bytes; offset += OrderedDeltaBuild::TransferBytes)
      co_await copy_checked(
          result.catalog + offset,
          std::span(data + offset,
                    std::min<size_t>(OrderedDeltaBuild::TransferBytes, bytes - offset)));
  }
  check(result.source_bytes + bytes == result.written_bytes &&
            result.echo_bytes == result.written_bytes,
        "ordered Delta prefix transfer closure");
  co_return result;
}

task<BaseOnlyReferenceStats>
compact_base_only_reference(tree_group::Io &io, r_addr root, const ExtentLayout &layout,
                            std::span<tree_group::SourceArena *const> arenas) {
  check(!arenas.empty(), "ART-RA Base-only reference needs allocation arenas");
  struct Pending {
    Slot slot;
    r_addr incoming;
    std::string prefix;
    uint8_t end;
  };
  std::vector<Pending> todo{{Slot{co_await read_word(io, root, Purpose::Upper)}, root, {}, 255}};
  std::vector<uint64_t> visited;
  BaseOnlyReferenceStats stats;
  while (!todo.empty()) {
    auto pending = std::move(todo.back());
    todo.pop_back();
    check(pending.slot.raw && !pending.slot.frozen(), "ART-RA Base-only live entry");
    const auto addr = remote(pending.slot.address());
    const auto local_addr = pending.slot.address();
    const auto tag = (uint64_t(local_addr.mn) << 48) | local_addr.byte;
    visited.push_back(tag);
    Bytes wire(pending.slot.read_bytes());
    co_await io.read(addr, wire.data(), wire.size(), Purpose::Directory);
    if (!pending.slot.is_extent()) {
      const auto node = decode_upper(wire, pending.slot.capacity());
      check(node.header.readable(), "ART-RA Base-only live Upper");
      pending.prefix.append(node.partial);
      for (size_t i = 0; i < node.slots.size(); ++i) {
        const auto &child = node.slots[i];
        auto prefix = pending.prefix;
        if (!child.slot.is_extent())
          prefix += char(child.slot.start());
        todo.push_back({child.slot, addr + slot_offset(i), std::move(prefix), child.end_char});
      }
      continue;
    }
    const auto meta = decode_extent_meta(wire, layout);
    check(Control::Legacy::state(meta.control) == ExtentState::Open &&
              meta.range.prefix == pending.prefix && meta.range.start == pending.slot.start() &&
              meta.range.end == pending.end,
          "ART-RA Base-only range/state");
    const auto tail = Control::tail(meta.control, layout.ds);
    check(tail <= layout.delta_capacity, "ART-RA Base-only bounded Delta");
    Bytes body(meta.B + tail);
    if (!body.empty()) {
      std::vector<ReadRequest> reads;
      add_extent_body_reads(reads, addr + meta.M, body, meta.B, meta.control);
      co_await io.read_batch(std::move(reads));
    }
    std::vector<RecordView> base, delta, rows;
    check(parse_views(std::span<const uint8_t>(body).first(meta.B), true, base) &&
              base.size() == meta.N,
          "ART-RA Base-only Base CRC/count");
    check(parse_extent_delta(std::span<const uint8_t>(body).subspan(meta.B), meta.control,
                             layout.new_key_bit_ds, delta, ds_directory(meta)) &&
              (!layout.ds || delta.size() == Control::Packed::count(meta.control)),
          "ART-RA Base-only Delta CRC/count");
    check(std::is_sorted(base.begin(), base.end(), record_key_less),
          "ART-RA Base-only ordered Base");
    sort_delta_last_write(delta);
    std::set_union(delta.begin(), delta.end(), base.begin(), base.end(), std::back_inserter(rows),
                   record_key_less);
    const auto generation = Control::Legacy::generation(meta.control);
    auto fresh =
        make_fresh(*arenas[stats.extents % arenas.size()], rows, meta.range,
                   generation == Control::Legacy::kMaxGeneration ? 1 : generation + 1, layout);
    co_await io.write(fresh.address, fresh.image.data(), fresh.image.size(), Purpose::Publication);
    Bytes echo(fresh.image.size());
    co_await io.read(fresh.address, echo.data(), echo.size(), Purpose::Publication);
    check(echo == fresh.image, "ART-RA Base-only full image roundtrip");
    const auto after = decode_extent_meta(echo, layout);
    std::vector<RecordView> checked;
    check(
        Control::tail(after.control, layout.ds) == 0 && after.N == rows.size() &&
            parse_views(std::span<const uint8_t>(echo).subspan(after.M, after.B), true, checked) &&
            checked.size() == rows.size(),
        "ART-RA Base-only rebuilt rows");
    for (size_t i = 0; i < rows.size(); ++i)
      check(checked[i].key == rows[i].key && checked[i].value == rows[i].value,
            "ART-RA Base-only preserves last-write values");
    // Same publication order as maintenance; no writer may run in this diagnostic.
    check(co_await io.cas(addr, meta.control, Control::redirect(meta.control),
                          Purpose::Publication) == meta.control,
          "ART-RA Base-only old control changed");
    check(co_await io.cas(pending.incoming, pending.slot.raw, fresh.slot.raw, Purpose::Upper) ==
              pending.slot.raw,
          "ART-RA Base-only Upper changed");
    ++stats.extents;
    stats.records += rows.size();
    stats.old_base_bytes += meta.B;
    stats.old_delta_bytes += tail;
    stats.old_meta_bytes += meta.M;
    stats.new_base_bytes += after.B;
    stats.new_meta_bytes += after.M;
    stats.new_image_bytes += fresh.image.size();
    stats.retained_delta_bytes += layout.delta_capacity;
  }
  std::sort(visited.begin(), visited.end());
  check(std::adjacent_find(visited.begin(), visited.end()) == visited.end(),
        "ART-RA Base-only repeated physical object");
  co_return stats;
}

#endif

// Growth changes the visible update prefix, but never relocates an old
// record in the same open extent. Only a previously checked prefix may
// supply the two cursors. A writer's location must be checked from slot 0.
static bool advance_position(ReadCaches::Position &p, uint64_t current,
                             std::span<const uint8_t> descriptors) {
  using namespace bi_delta;
  const auto old_count = count(p.control), n = count(current);
  if (!old_count || n < old_count || n * sizeof(LengthDsEntry) > descriptors.size() ||
      generation(p.control) != generation(current) || left(current) > tail(current) ||
      left(p.control) > tail(p.control) || left(p.control) > left(current) ||
      right_begin(p.control) < right_begin(current))
    return false;
  Placements map;
  if (!p.from_write) {
    map.left_head = left(p.control);
    map.right_head = right_begin(p.control);
  }
  for (unsigned i = p.from_write ? 0 : old_count; i < n; ++i) {
    LengthDsEntry tag{};
    std::memcpy(&tag, descriptors.data() + i * sizeof(tag), sizeof(tag));
    const unsigned sz = tag.side_record_bytes();
    if (!tag.published(true) || tag.side_length_overflow() || !valid_size(sz) ||
        map.left_head + sz > map.right_head)
      return false;
    const auto at = p.origin + map.append(sz, tag.right());
    if (p.from_write && i + 1 == old_count &&
        (!map.matches(p.control) || at != p.offset || sz != p.bytes || tag.code() != p.code))
      return false;
    if (i >= old_count && tag.code() == p.code) {
      if (at > UINT16_MAX || sz > UINT16_MAX)
        return false;
      p.offset = at;
      p.bytes = sz;
    }
  }
  if (!map.matches(current))
    return false;
  p.control = current;
  p.from_write = false;
  return true;
}

task<std::optional<std::string>> Reader::get(std::string_view key) {
  if (caches_ && caches_->d2() && caches_->ds_prefix_cache() && layout_.base_relative_ds &&
      layout_.length_ds && layout_.codec == Kind::Blind && bi_delta::side_tagged() &&
      !io_.dpu_delta_enabled && !io_.dpu_full_scan_enabled) {
    auto pos = caches_->position(key);
    if (pos.bytes) {
      if (coverage_)
        ++coverage_->point_probe;
      const r_addr addr{pos.mn, pos.extent};
      uint64_t current = 0;
      Bytes header, bytes(pos.bytes);
      // Single-flight GET keeps its contiguous header read. A position from
      // a writer also needs the entire prefix until its first validation.
      const unsigned ds_bytes = pos.watch ? layout_.ds_bytes() : 0;
      const bool verified = io_.pipelined_requests && pos.watch && !pos.from_write;
      // Only a checked prefix supplies known cursors. Skip it when it spans
      // a cache line and prefetch up to 16 new tags alongside the record.
      constexpr unsigned lookahead = 16 * sizeof(LengthDsEntry);
      const unsigned prior = bi_delta::count(pos.control) * sizeof(LengthDsEntry);
      const bool split = verified && prior >= 64 && prior < ds_bytes;
      const unsigned end = verified ? std::min(ds_bytes, prior + lookahead) : ds_bytes;
      if (pos.watch)
        header.resize(ControlBytes + end);
      const unsigned head = split ? 0 : end;
      std::vector<ReadRequest> reads;
      reads.reserve(split ? 3 : 2);
      reads.push_back({addr, pos.watch ? static_cast<void *>(header.data()) : &current,
                       uint32_t(ControlBytes + head), Purpose::Header});
      reads.push_back(
          {addr + pos.offset, bytes.data(), pos.bytes, pos.delta ? Purpose::Delta : Purpose::Base});
      if (split)
        reads.push_back({addr + ControlBytes + prior, header.data() + ControlBytes + prior,
                         end - prior, Purpose::Header});
      co_await io_.read_batch(std::move(reads));
      if (pos.watch) {
        std::memcpy(&current, header.data(), ControlBytes);
        if (coverage_)
          ++coverage_->point_tracked;
        const unsigned needed = bi_delta::count(current) * sizeof(LengthDsEntry);
        if (verified && needed > end && needed <= ds_bytes && Control::readable(current, layout_) &&
            bi_delta::generation(current) == bi_delta::generation(pos.control)) {
          header.resize(ControlBytes + needed);
          co_await io_.read(addr + ControlBytes + end, header.data() + ControlBytes + end,
                            needed - end, Purpose::Header);
        }
      }
      const bool written = pos.from_write;
      const bool changed = current != pos.control;
      const auto old_offset = pos.offset;
      const bool recheck = written || changed;
      if (Control::readable(current, layout_) &&
          (!recheck || (pos.watch && advance_position(pos, current,
                                                      std::span<const uint8_t>(header).subspan(
                                                          ControlBytes))))) {
        const auto original = pos.delta ? checked_record(bytes) : read_record(bytes, true);
        if (original && original->key == key && (pos.delta || original->bytes == bytes.size())) {
          auto row = original;
          if (pos.offset != old_offset) {
            bytes.resize(pos.bytes);
            co_await io_.read(addr + pos.offset, bytes.data(), pos.bytes, Purpose::Delta);
            row = checked_record(bytes);
          }
          if (row && row->key == key) {
            if (recheck)
              caches_->remember_position(key, pos);
            if (coverage_) {
              coverage_->point_published += written;
              coverage_->point_advanced += changed;
              coverage_->point_redirected += pos.offset != old_offset;
              ++(pos.delta ? coverage_->point_delta : coverage_->point_base);
              coverage_->witness.note(current, Control::tail(current, layout_.ds));
            }
            co_return std::string(row->value);
          }
        }
      }
      if (coverage_)
        ++coverage_->point_stale;
      caches_->remember_position(key, {});
    }
  }
  auto result = co_await read_extent(io_, root_, layout_, key, 1, true, caches_, coverage_);
  if (result.records.empty())
    co_return std::nullopt;
  co_return std::move(result.records.front().value);
}

task<std::vector<Record>> Reader::scan(std::string_view begin, size_t count) {
  const ScanReplicaRoute replicas{count >= io_.dpu_min_scan_length,
                                  io_.bypass_scan_replicas(count)};
  std::string key(begin);
  std::vector<Record> rows;
  ScanCursor cursor;
  std::optional<PrefetchedExtent> pending;
  auto *prefetch =
      coverage_ && coverage_->prefetch_min_record_bytes && !layout_.ds ? &pending : nullptr;
  unsigned visited_extents = 0;
  while (rows.size() < count) {
    ++visited_extents;
    if (io_.dpu_early_direct && replicas.delta_eligible &&
        count - rows.size() < io_.dpu_min_scan_length)
      ++io_.stats.eligible_short_suffixes;
    auto result = co_await read_extent(io_, root_, layout_, key, count - rows.size(), false,
                                       caches_, coverage_, caches_ ? &cursor : nullptr, prefetch,
                                       visited_extents > 1, replicas);
    if (rows.empty())
      rows = std::move(result.records);
    else
      rows.insert(rows.end(), std::make_move_iterator(result.records.begin()),
                  std::make_move_iterator(result.records.end()));
    if (!result.next || rows.size() == count)
      break;
    if (coverage_)
      ++coverage_->crossed_extents;
    check(*result.next > key, "ART-RA Scan extent boundary did not advance");
    key = std::move(*result.next);
  }
  if (replicas.direct_only) {
    ++io_.stats.short_direct_scans;
    io_.stats.short_direct_crossings += visited_extents > 1;
  }
  if (prefetch)
    discard_prefetch(pending, *coverage_);
  if (coverage_ && coverage_->sample_query_local) {
    ++coverage_->query_local.scan_calls;
    coverage_->query_local.extent_visits += visited_extents;
    coverage_->query_local.crossed_queries += visited_extents > 1;
  }
  co_return rows;
}

task<> Writer::initialize() {
  const auto extent = make_fresh(arena_, {}, {"", 0, 255}, 1, layout_);
  co_await io_.write(extent.address, extent.image.data(), extent.image.size(),
                     Purpose::Publication);
  UpperHeader header;
  header.capacity = 4;
  const UpperSlot slots[] = {{extent.slot, 255}};
  const auto upper = encode_upper(header, "", slots);
  const auto at = arena_.allocate(upper.size(), 8, tree_group::AllocationKind::UpperPage);
  co_await io_.write(at, upper.data(), upper.size(), Purpose::Upper);
  const auto entry = Slot::internal(art8::local(at), header.capacity, 0);
  check(co_await io_.cas(root_, 0, entry.raw, Purpose::Upper) == 0,
        "ART-RA root already initialized");
}

task<> Writer::put(Record record) {
  Bytes wire;
  append_record(wire, record);
  if (layout_.new_key_bit_ds) {
    const auto slot = marked_delta_slot_bytes(wire.size());
    if (slot != wire.size())
      wire.resize(slot, 0);
  }
  check(wire.size() <= layout_.delta_capacity && wire.size() <= base_capacity_,
        "ART-RA Put record exceeds configured capacity");
  (void)Control::increment(wire.size(), layout_.ds);
  const auto read_counts = [&] {
    const auto &u = io_.stats.by[size_t(Purpose::Upper)];
    const auto &h = io_.stats.by[size_t(Purpose::Header)];
    const auto &m = io_.stats.by[size_t(Purpose::Directory)];
    return PutReads{1,       u.reads,      u.read_bytes, h.reads, h.read_bytes,
                    m.reads, m.read_bytes, io_total(io_)};
  };
  auto before_reads = coverage_ ? read_counts() : PutReads{};
  const auto account = [&](PutPart part) {
    if (!coverage_)
      return;
    const auto now = read_counts();
    auto &row = coverage_->put_reads[size_t(part)];
    ++row.calls;
    row.upper_reads += now.upper_reads - before_reads.upper_reads;
    row.upper_bytes += now.upper_bytes - before_reads.upper_bytes;
    row.header_reads += now.header_reads - before_reads.header_reads;
    row.header_bytes += now.header_bytes - before_reads.header_bytes;
    row.meta_reads += now.meta_reads - before_reads.meta_reads;
    row.meta_bytes += now.meta_bytes - before_reads.meta_bytes;
    add_io(row.io, io_difference(now.io, before_reads.io));
    before_reads = now;
  };
  bool found_route = false;
  if (caches_) {
    for (size_t n = record.key.size();; --n) {
      auto node = caches_->upper(std::string_view(record.key).substr(0, n));
      if (node) {
        size_t ordinal;
        auto child = cached_child(*node, record.key, true, -1, &ordinal);
        if (child && child->slot.is_extent()) {
          found_route = true;
          for (unsigned refresh = 0;; ++refresh) {
            const auto e = child->slot.address();
            const auto geometry = caches_->write_geometry(e);
            if (!geometry && coverage_)
              ++coverage_->put_geometry_miss;

            const auto address = remote(e);
            uint64_t header = 0;
            struct {
              uint64_t control;
              uint16_t M, B;
            } probe{0, uint16_t(geometry ? geometry->M : 0), uint16_t(geometry ? geometry->B : 0)};
            std::array<uint8_t, DsCalibrationBytes + 4> geometry_wire;
            Bytes prefetched_meta;
            auto context = layout_.calibrated_ds && geometry ? geometry->calibration(layout_.codec)
                                                             : std::span<const uint8_t>{};
            std::optional<uint64_t> reserved;
            std::optional<Control::Admission> direct_admission;
            std::optional<AppendTag> tag;
            bool closed = false, direct_attempted = false;
            uint32_t generation = 0;
            if (direct_put_faa_ && !refresh && geometry) {
              direct_attempted = true;
              if (coverage_ && layout_.ds)
                ++coverage_->put_ds_direct_attempts;
              if (bi_delta::enabled()) {
                // Published Base geometry stays immutable at the cached COW
                // address. Select a side without a Control precheck.
                const ExtentProbe place{0,
                                        probe.M,
                                        probe.B,
                                        {node->prefix(), child->slot.start(), child->end_char},
                                        context};
                tag = co_await prepare_append_tag(io_, address, place, layout_, 0, record.key,
                                                  caches_, coverage_, {}, wire.size());
              }
              const auto requested = append_request(wire.size(), tag);
              const auto old = tag && tag->paired_old ? *tag->paired_old
                               : layout_.ds           ? co_await io_.reserve_ds(address, requested)
                                                      : co_await io_.reserve(address, wire.size());
              const auto admission = Control::admit(old, wire.size(), layout_);
              note_paired_admission(io_, tag, admission);
              generation = Control::Legacy::generation(old);
              if (admission == Control::Admission::Accepted && coverage_ && layout_.ds)
                ++coverage_->put_ds_direct_accepted;
              if (admission != Control::Admission::Retry) {
                reserved = old;
                direct_admission = admission;
                probe.control = old;
              } else {
                tag.reset();
                const auto state = Control::Legacy::state(old);
                if (state == ExtentState::Redirect)
                  erase_retired_meta(caches_, e, coverage_);
                closed = state == ExtentState::Redirect ||
                         (state == ExtentState::Open &&
                          Control::tail(old, layout_.ds) > layout_.delta_capacity);
                if (coverage_) {
                  ++coverage_->put_cached_faa_reject;
                  coverage_->put_closed_refresh += closed;
                }
              }
            }
            if (!reserved && !closed) {
              const auto probe_before = coverage_ ? io_total(io_) : tree_group::IoCounters{};
              const auto reason = !direct_put_faa_   ? PutPrecheck::DirectDisabled
                                  : refresh          ? PutPrecheck::SlotRefresh
                                  : !geometry        ? PutPrecheck::GeometryMissing
                                  : direct_attempted ? PutPrecheck::FaaRejected
                                                     : PutPrecheck::Other;
              const auto ds_bytes = layout_.ds_bytes();
              constexpr uint32_t GeometryBytes = 2 * sizeof(uint16_t);
              std::vector<ReadRequest> reads{
                  {remote(node->address()), &header, 8, Purpose::Upper},
                  {address, &probe,
                   uint32_t(ControlBytes + (!geometry && !ds_bytes ? GeometryBytes : 0)),
                   Purpose::Header}};
              const bool fetch_context = layout_.calibrated_ds && context.empty();
              if (fetch_context) {
                reads.push_back({address + ControlBytes + ds_bytes - DsCalibrationBytes,
                                 geometry_wire.data(), uint32_t(geometry_wire.size()),
                                 Purpose::Header});
                if (coverage_)
                  coverage_->put_coordinate_inline_bytes += DsCalibrationBytes;
              } else if (!geometry && ds_bytes) {
                const size_t begin = ControlBytes + ds_bytes;
                const size_t limit = child->slot.read_bytes();
                if (layout_.base_relative_ds && limit >= begin + GeometryBytes) {
                  // The slot bounds the immutable Meta. Leave the Control and
                  // mutable DS prefix empty until the existing checks accept.
                  prefetched_meta.resize(limit, 0);
                  reads.push_back({address + begin, prefetched_meta.data() + begin,
                                   uint32_t(limit - begin), Purpose::Header});
                } else {
                  reads.push_back({address + begin, &probe.M, GeometryBytes, Purpose::Header});
                }
              }
              co_await io_.read_batch(std::move(reads));
              if (!prefetched_meta.empty()) {
                const auto *geometry = prefetched_meta.data() + ControlBytes + ds_bytes;
                std::memcpy(&probe.M, geometry, sizeof(probe.M));
                std::memcpy(&probe.B, geometry + sizeof(probe.M), sizeof(probe.B));
                if (coverage_) {
                  ++coverage_->put_coordinate_prefetch_reads;
                  coverage_->put_coordinate_prefetch_bytes +=
                      prefetched_meta.size() - ControlBytes - ds_bytes;
                }
              }
              if (coverage_) {
                auto &row = coverage_->put_prechecks[size_t(reason)];
                ++row.events;
                add_io(row.io, io_difference(io_total(io_), probe_before));
              }
              if (fetch_context) {
                uint16_t m, b;
                std::memcpy(&m, geometry_wire.data() + DsCalibrationBytes, 2);
                std::memcpy(&b, geometry_wire.data() + DsCalibrationBytes + 2, 2);
                check(!geometry || (m == geometry->M && b == geometry->B),
                      "ART-RA cached calibration geometry changed");
                probe.M = m;
                probe.B = b;
                context = {geometry_wire.data(), DsCalibrationBytes};
              }
              generation = Control::Legacy::generation(probe.control);
              if (Control::Legacy::state(probe.control) == ExtentState::Redirect)
                erase_retired_meta(caches_, e, coverage_);
            }
            if (reserved || (!closed && header == node->header.word() &&
                             Control::readable(probe.control, layout_))) {
              if (!geometry || (layout_.calibrated_ds && !geometry->calibrated())) {
                check(probe.M >= FixedExtentBytes + layout_.ds_bytes() + node->prefix_len &&
                          probe.M <= child->slot.read_bytes() && probe.M % 8 == 0 &&
                          probe.B <= base_capacity_ && probe.B % 8 == 0,
                      "ART-RA cached Put geometry");
                caches_->fill_write_geometry(e, probe.M, probe.B, probe.control, context);
              }
              const ExtentProbe meta{probe.control,
                                     probe.M,
                                     probe.B,
                                     {node->prefix(), child->slot.start(), child->end_char},
                                     context};
              if (bi_delta::enabled() && !tag)
                tag = co_await prepare_append_tag(io_, address, meta, layout_, meta.control,
                                                  record.key, caches_, coverage_, prefetched_meta,
                                                  wire.size());
              const auto requested = append_request(wire.size(), tag);
              const auto old = reserved                 ? *reserved
                               : tag && tag->paired_old ? *tag->paired_old
                               : layout_.ds ? co_await io_.reserve_ds(address, requested)
                                            : co_await io_.reserve(address, wire.size());
              const auto admission = direct_admission
                                         ? *direct_admission
                                         : Control::admit(old, generation, wire.size(), layout_);
              if (!direct_admission)
                note_paired_admission(io_, tag, admission);
              if (admission == Control::Admission::Accepted) {
                if (refresh && caches_->refresh_upper_slot(node, ordinal, child->slot)) {
                  const auto previous = node->slot(ordinal).slot;
                  // The retry validated the same parent, ordinal and range.
                  // Upper moves that retain the Extent address keep its Meta.
                  if (previous.is_extent() && previous.start() == child->slot.start() &&
                      previous.address() != e) {
                    const auto bytes = caches_->erase_retired_meta(previous.address());
                    if (coverage_) {
                      ++coverage_->slot_refresh_replacements;
                      if (bytes) {
                        ++coverage_->slot_refresh_meta_entries;
                        ++coverage_->retired_meta_entries;
                        coverage_->retired_meta_bytes += bytes;
                      }
                    }
                  }
                }
                co_await complete_append(io_, address, meta, layout_, old, wire, record.key,
                                         caches_, coverage_, prefetched_meta, tag);
                account(PutPart::CachedAccepted);
                if (coverage_) {
                  ++coverage_->appends;
                  ++coverage_->cached_puts;
                  coverage_->ds_published += layout_.ds;
                }
                co_return;
              }
              if (admission == Control::Admission::FirstOverflow) {
                account(PutPart::CachedFallback);
                const auto parent = Slot::internal(node->address(), node->header.capacity, 0);
                const auto slot_addr = remote(node->address()) + slot_offset(ordinal);
                ExtentRead source{child->slot,
                                  {},
                                  {slot_addr, parent, node->header, true},
                                  {},
                                  ordinal,
                                  node,
                                  {},
                                  child->end_char};
                const auto done = co_await maintain_and_append(
                    io_, arena_, root_, std::move(source), meta, layout_, base_capacity_,
                    record.key, old, requested, wire, coverage_, caches_, tail_write_);
                account(PutPart::Maintenance);
                if (done)
                  co_return;
                break;
              }
              if (coverage_)
                ++coverage_->put_cached_faa_reject;
            } else if (!closed && coverage_) {
              ++coverage_->put_precheck_reject;
            }

            if (refresh || (!closed && header != node->header.word())) {
              account(PutPart::CachedFallback);
              break;
            }
            const Slot current =
                co_await read_replacement_slot(io_, *node, ordinal, child->slot, closed);
            account(PutPart::CachedFallback);
            if (!current.is_extent() || current.frozen() || current.raw == child->slot.raw ||
                current.start() != child->slot.start())
              break;
            // Recheck P.Header after the slot READ before using its new Extent.
            child->slot = current;
          }
          caches_->invalidate_upper(node);
          break;
        }
      }
      if (!n)
        break;
    }
  }
  if (coverage_ && !found_route)
    ++coverage_->put_route_miss;
  for (unsigned attempt = 0; attempt < RetryLimit; ++attempt) {
    const auto probe_bytes = FixedExtentBytes + 2 + layout_.ds_bytes();
    std::optional<ExtentRead> source;
    if (!attempt && caches_) {
      const std::string_view key = record.key;
      for (size_t n = key.size();; --n) {
        if (auto node = caches_->upper(key.substr(0, n))) {
          const auto child = cached_child(*node, key, true);
          if (child && !child->slot.is_extent()) {
            try {
              source = co_await locate(io_, root_, key, false, caches_, nullptr, probe_bytes, node);
            } catch (const RetryRoute &) {
              caches_->invalidate_upper(node);
            }
            if (source)
              break;
            account(PutPart::CachedFallback);
          }
        }
        if (!n)
          break;
      }
    }
    const bool resumed = bool(source);
    if (!resumed) {
      try {
        source = co_await locate(io_, root_, record.key, false, caches_, nullptr, probe_bytes);
        check(bool(source), "ART-RA Put requires an existing covering range");
      } catch (const RetryRoute &) {
      }
      account(attempt ? PutPart::ColdRetry : PutPart::ColdFirst);
    }
    if (source) {
      const auto meta = decode_extent_probe(source->meta, layout_, source->slot.read_bytes());
      if (source->put_prefix)
        check(meta.range.prefix == *source->put_prefix &&
                  meta.range.start == source->slot.start() && meta.range.end == source->put_end,
              "ART-RA cold Put probe range mismatch");
      if (Control::Legacy::state(meta.control) == ExtentState::Redirect)
        erase_retired_meta(caches_, source->slot.address(), coverage_);
      if (Control::readable(meta.control, layout_)) {
        if (caches_)
          caches_->fill_write_geometry(source->slot.address(), meta.M, meta.B, meta.control,
                                       meta.calibration);
        const auto address = remote(source->slot.address());
        std::optional<AppendTag> tag;
        if (bi_delta::enabled())
          tag = co_await prepare_append_tag(io_, address, meta, layout_, meta.control, record.key,
                                            caches_, coverage_, {}, wire.size());
        const auto requested = append_request(wire.size(), tag);
        const auto old = tag && tag->paired_old ? *tag->paired_old
                         : layout_.ds           ? co_await io_.reserve_ds(address, requested)
                                                : co_await io_.reserve(address, wire.size());
        const auto generation = Control::Legacy::generation(meta.control);
        if (Control::Legacy::state(old) == ExtentState::Redirect)
          erase_retired_meta(caches_, source->slot.address(), coverage_);
        const auto admission = Control::admit(old, generation, wire.size(), layout_);
        note_paired_admission(io_, tag, admission);
        if (admission == Control::Admission::Accepted) {
          co_await complete_append(io_, address, meta, layout_, old, wire, record.key, caches_,
                                   coverage_, {}, tag);
          account(resumed ? PutPart::CachedAccepted : PutPart::ColdAppend);
          if (coverage_) {
            ++coverage_->appends;
            coverage_->cached_puts += resumed;
            coverage_->ds_published += layout_.ds;
          }
          co_return;
        }
        if (resumed)
          account(PutPart::CachedFallback);
        if (admission == Control::Admission::FirstOverflow) {
          if (!resumed)
            account(PutPart::ColdAppend);
          const auto done = co_await maintain_and_append(
              io_, arena_, root_, std::move(*source), meta, layout_, base_capacity_, record.key,
              old, requested, wire, coverage_, caches_, tail_write_);
          account(PutPart::Maintenance);
          if (done)
            co_return;
        } else if (coverage_) {
          if (resumed)
            ++coverage_->put_cached_faa_reject;
          else
            ++coverage_->put_cold_faa_reject;
        }
      } else if (resumed) {
        account(PutPart::CachedFallback);
        if (coverage_)
          ++coverage_->put_precheck_reject;
      } else if (coverage_) {
        ++coverage_->put_cold_closed;
      }
    } else if (coverage_) {
      ++coverage_->put_cold_route_retry;
    }
    account(PutPart::ColdAppend);
    co_await io_.pause();
  }
  throw std::runtime_error("ART-RA Put did not find an open Extent");
}

} // namespace index_bench::art_ra
