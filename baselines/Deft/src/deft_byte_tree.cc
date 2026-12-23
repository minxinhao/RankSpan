#include "deft/deft_byte_tree.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>

namespace index_bench::deft {
namespace {

constexpr uint64_t kInitStateEmpty = 0;
constexpr uint64_t kInitStateInProgress = 1;
constexpr uint64_t kInitStateDone = 2;
constexpr int kMaxRetries = 1 << 20;
constexpr int kMaxSxLockRetries = 5000000;
constexpr int kMaxSearchPageHops = 4096;

uint64_t sx_lock_warn_polls() noexcept {
  static const uint64_t value = [] {
    const char* raw = std::getenv("DEFT_SX_LOCK_WARN_POLLS");
    if (raw == nullptr || *raw == '\0') return uint64_t{0};
    char* end = nullptr;
    const unsigned long long parsed = std::strtoull(raw, &end, 10);
    return end != raw && *end == '\0' ? static_cast<uint64_t>(parsed)
                                      : uint64_t{0};
  }();
  return value;
}

uint64_t parent_ownership_progress_pages() noexcept {
  static const uint64_t value = [] {
    const char* raw = std::getenv("DEFT_PARENT_OWNERSHIP_PROGRESS_PAGES");
    if (raw == nullptr || *raw == '\0') return uint64_t{0};
    char* end = nullptr;
    const unsigned long long parsed = std::strtoull(raw, &end, 10);
    return end != raw && *end == '\0' ? static_cast<uint64_t>(parsed)
                                      : uint64_t{0};
  }();
  return value;
}

void maybe_warn_sx_lock(uint64_t polls, uint64_t lock_offset, bool shared,
                        uint16_t s_tic, uint16_t s_cnt, uint16_t x_tic,
                        uint16_t x_cnt) {
  const uint64_t interval = sx_lock_warn_polls();
  if (interval == 0 || polls % interval != 0) return;
  std::fprintf(stderr,
               "Deft SX wait polls=%lu offset=%lu mode=%c "
               "s_tic=%u s_cnt=%u x_tic=%u x_cnt=%u\n",
               static_cast<unsigned long>(polls),
               static_cast<unsigned long>(lock_offset),
               shared ? 'S' : 'X', static_cast<unsigned>(s_tic),
               static_cast<unsigned>(s_cnt), static_cast<unsigned>(x_tic),
               static_cast<unsigned>(x_cnt));
}

uint32_t normalized_high32(Slice key) noexcept {
  return static_cast<uint32_t>(normalize_deft_key(key) >> 32);
}

template <typename Page, typename Field>
size_t checked_page_offset(Page* page, Field* field, size_t bytes) {
  const auto* begin = reinterpret_cast<const char*>(page);
  const auto* ptr = reinterpret_cast<const char*>(field);
  if (ptr < begin || ptr + bytes > begin + sizeof(Page)) {
    throw std::runtime_error("DeftByteTree: field is outside page buffer");
  }
  return static_cast<size_t>(ptr - begin);
}

DeftAddr tagged_child(DeftAddr addr, const DeftByteHeader& hdr) noexcept {
  return deft_byte_child_addr_from_header(addr, hdr);
}

bool byte_bucket_has_installing(DeftByteLeafPage& page,
                                uint64_t hash) noexcept {
  const int bucket = deft_byte_hash_bucket(hash);
  DeftByteLeafEntry* main = deft_byte_main_bucket(page, bucket);
  DeftByteLeafEntry* overflow = deft_byte_overflow_bucket(page, bucket);
  for (uint32_t i = 0; i < kAssociativity; ++i) {
    if (main[i].installing() || overflow[i].installing()) return true;
  }
  return false;
}

std::string json_escape(std::string_view value) {
  std::string out;
  out.reserve(value.size());
  for (const char ch : value) {
    switch (ch) {
      case '\\':
        out += "\\\\";
        break;
      case '"':
        out += "\\\"";
        break;
      case '\n':
        out += "\\n";
        break;
      case '\r':
        out += "\\r";
        break;
      case '\t':
        out += "\\t";
        break;
      default:
        if (static_cast<unsigned char>(ch) < 0x20) {
          out += '?';
        } else {
          out += ch;
        }
    }
  }
  return out;
}

void append_addr_json(std::ostringstream& out, DeftAddr addr) {
  out << "{\"raw\":" << addr
      << ",\"physical\":" << deft_addr_offset(addr)
      << ",\"mem_id\":" << static_cast<unsigned>(deft_addr_mem_id(addr))
      << ",\"remote_offset\":" << deft_addr_remote_offset(addr)
      << ",\"node_version\":"
      << static_cast<unsigned>(deft_addr_node_version(addr))
      << ",\"read_gran_tag\":"
      << static_cast<unsigned>(deft_addr_read_gran_tag(addr)) << '}';
}

}  // namespace

DeftByteTree::DeftByteTree(DeftClient* client, DeftRemoteLayout layout,
                           DeftRecordStore* records,
                           DeftByteIndexCache* index_cache,
                           DeftFullKeyLeafCache* direct_leaf_cache,
                           dmindex::cache::LastLevelSlotSnapshotCache*
                               common_slot_cache,
                           bool inline_fixed_kv,
                           bool leaf_hash_filter,
                           DeftParentEdgeProofCache* parent_edge_proof_cache)
    : client_(client),
      layout_(layout),
      records_(records),
      index_cache_(index_cache),
      direct_leaf_cache_(direct_leaf_cache),
      common_slot_cache_(common_slot_cache),
      parent_edge_proof_cache_(parent_edge_proof_cache),
      inline_fixed_kv_(inline_fixed_kv),
      page_ops_(records, inline_fixed_kv, leaf_hash_filter) {
  if (client_ == nullptr || client_->rdma_ctx() == nullptr ||
      records_ == nullptr) {
    throw std::invalid_argument("DeftByteTree: null dependency");
  }
  if (client_->local_buf_size() < kRequiredLocalBytes) {
    throw std::invalid_argument("DeftByteTree: per-coro local buffer too small");
  }
  if (layout_.page_pool_offset() + kPageSize >
      client_->rdma_ctx()->remote_len()) {
    throw std::invalid_argument("DeftByteTree: remote MR too small");
  }
}

DeftByteTreeStats DeftByteTree::stats() const noexcept {
  DeftByteTreeStats out = stats_;
  out.leaf_hash_checks = page_ops_.leaf_hash_checks();
  out.leaf_hash_rejects = page_ops_.leaf_hash_rejects();
  return out;
}

void DeftByteTree::note_parent_return(const char* reason,
                                      bool completion_observed,
                                      bool publication_progress) noexcept {
  last_parent_return_reason_ = reason;
  ++stats_.parent_insert_returns;
  if (completion_observed) {
    ++stats_.parent_insert_completion_events;
  }
  if (publication_progress) {
    ++stats_.parent_publication_progress_events;
  }
  if (!completion_observed && !publication_progress) {
    ++stats_.parent_insert_no_progress_returns;
  }
}

char* DeftByteTree::local_base() const noexcept {
  return static_cast<char*>(client_->local_buf());
}

uint64_t* DeftByteTree::word_buf() const noexcept {
  return reinterpret_cast<uint64_t*>(local_base() + kWordBufOffset);
}

DeftByteLeafPage* DeftByteTree::leaf_buf0() const noexcept {
  return reinterpret_cast<DeftByteLeafPage*>(local_base() + kPageBuf0Offset);
}

DeftByteLeafPage* DeftByteTree::leaf_buf1() const noexcept {
  return reinterpret_cast<DeftByteLeafPage*>(local_base() + kPageBuf1Offset);
}

DeftByteLeafPage* DeftByteTree::leaf_buf2() const noexcept {
  return reinterpret_cast<DeftByteLeafPage*>(local_base() + kPageBuf2Offset);
}

DeftByteInternalPage* DeftByteTree::internal_buf0() const noexcept {
  return reinterpret_cast<DeftByteInternalPage*>(local_base() + kPageBuf0Offset);
}

DeftByteInternalPage* DeftByteTree::internal_buf1() const noexcept {
  return reinterpret_cast<DeftByteInternalPage*>(local_base() + kPageBuf1Offset);
}

DeftByteInternalPage* DeftByteTree::internal_buf2() const noexcept {
  return reinterpret_cast<DeftByteInternalPage*>(local_base() + kPageBuf2Offset);
}

task<uint64_t> DeftByteTree::read_u64(uint64_t offset) {
  co_await client_->rdma_ctx()->read(offset, word_buf(), sizeof(uint64_t),
                                     DeftRdmaPurpose::Metadata);
  co_return *word_buf();
}

task<> DeftByteTree::write_u64(uint64_t offset, uint64_t value) {
  *word_buf() = value;
  co_await client_->rdma_ctx()->write(offset, word_buf(), sizeof(uint64_t),
                                      DeftRdmaPurpose::Metadata);
}

task<uint64_t> DeftByteTree::sx_fetch_add(uint64_t lock_offset,
                                          uint64_t add) {
  co_return co_await client_->rdma_ctx()->faa_mask(lock_offset, add,
                                                   kDeftSxFaaMask,
                                                   DeftRdmaPurpose::Lock);
}

task<> DeftByteTree::acquire_sx_lock(uint64_t lock_offset, LockMode mode) {
  const bool shared = mode == LockMode::Shared;
  if (shared) {
    ++stats_.sx_shared_lock_acquires;
  } else {
    ++stats_.sx_exclusive_lock_acquires;
  }
  const uint64_t add = shared ? kDeftSxAddSLock : kDeftSxAddXLock;
  const uint64_t old = co_await sx_fetch_add(lock_offset, add);
  const uint16_t s_tic = deft_sx_field(old, 0);
  uint16_t s_cnt = deft_sx_field(old, 16);
  const uint16_t x_tic = deft_sx_field(old, 32);
  uint16_t x_cnt = deft_sx_field(old, 48);

  bool waited = false;
  for (int retry = 0; retry < kMaxSxLockRetries; ++retry) {
    if ((shared && x_cnt == x_tic) ||
        (!shared && x_cnt == x_tic && s_cnt == s_tic)) {
      co_return;
    }
    if (!waited) {
      if (shared) {
        ++stats_.sx_shared_lock_waits;
      } else {
        ++stats_.sx_exclusive_lock_waits;
      }
      waited = true;
    }
    ++stats_.sx_lock_wait_polls;
    const uint64_t word = co_await read_u64(lock_offset);
    s_cnt = deft_sx_field(word, 16);
    x_cnt = deft_sx_field(word, 48);
    maybe_warn_sx_lock(static_cast<uint64_t>(retry) + 1, lock_offset, shared,
                       s_tic, s_cnt, x_tic, x_cnt);
    if ((retry & 0xff) == 0xff) {
      co_await client_->rdma_ctx()->client()->yield();
    }
  }
  throw std::runtime_error(
      "DeftByteTree: remote SX lock timed out offset=" +
      std::to_string(lock_offset) +
      " mode=" + (shared ? std::string("S") : std::string("X")) +
      " s_tic=" + std::to_string(s_tic) +
      " s_cnt=" + std::to_string(s_cnt) +
      " x_tic=" + std::to_string(x_tic) +
      " x_cnt=" + std::to_string(x_cnt));
}

task<> DeftByteTree::release_sx_lock(uint64_t lock_offset, LockMode mode) {
  const uint64_t add =
      mode == LockMode::Shared ? kDeftSxAddSUnlock : kDeftSxAddXUnlock;
  (void)co_await sx_fetch_add(lock_offset, add);
}

task<> DeftByteTree::acquire_page_lock(DeftAddr page_addr, LockMode mode) {
  co_await acquire_sx_lock(deft_page_lock_offset(layout_, page_addr), mode);
}

task<> DeftByteTree::release_page_lock(DeftAddr page_addr, LockMode mode) {
  co_await release_sx_lock(deft_page_lock_offset(layout_, page_addr), mode);
}

task<> DeftByteTree::acquire_page_lock_and_read(DeftAddr page_addr,
                                                LockMode mode, void* page) {
  const bool shared = mode == LockMode::Shared;
  if (shared) {
    ++stats_.sx_shared_lock_acquires;
  } else {
    ++stats_.sx_exclusive_lock_acquires;
  }
  const uint64_t add = shared ? kDeftSxAddSLock : kDeftSxAddXLock;
  const uint64_t lock_offset = deft_page_lock_offset(layout_, page_addr);
  const uint64_t old = co_await client_->rdma_ctx()->faa_mask_then_read(
      lock_offset, add, kDeftSxFaaMask, word_buf(),
      deft_addr_offset(page_addr), page, kPageSize, DeftRdmaPurpose::Lock,
      DeftRdmaPurpose::Page);

  const uint16_t s_tic = deft_sx_field(old, 0);
  uint16_t s_cnt = deft_sx_field(old, 16);
  const uint16_t x_tic = deft_sx_field(old, 32);
  uint16_t x_cnt = deft_sx_field(old, 48);
  if ((shared && x_cnt == x_tic) ||
      (!shared && x_cnt == x_tic && s_cnt == s_tic)) {
    co_return;
  }
  if (shared) {
    ++stats_.sx_shared_lock_waits;
  } else {
    ++stats_.sx_exclusive_lock_waits;
  }

  // The speculative page read was ordered after our ticket FAA, but it may
  // have run before an earlier owner released the lock. Once our ticket is
  // served, reread the page so callers never consume that stale snapshot.
  for (int retry = 0; retry < kMaxSxLockRetries; ++retry) {
    ++stats_.sx_lock_wait_polls;
    const uint64_t word = co_await read_u64(lock_offset);
    s_cnt = deft_sx_field(word, 16);
    x_cnt = deft_sx_field(word, 48);
    maybe_warn_sx_lock(static_cast<uint64_t>(retry) + 1, lock_offset, shared,
                       s_tic, s_cnt, x_tic, x_cnt);
    if ((shared && x_cnt == x_tic) ||
        (!shared && x_cnt == x_tic && s_cnt == s_tic)) {
      co_await read_page(page_addr, page);
      co_return;
    }
    if ((retry & 0xff) == 0xff) {
      co_await client_->rdma_ctx()->client()->yield();
    }
  }
  throw std::runtime_error(
      "DeftByteTree: remote SX lock timed out page=" +
      std::to_string(deft_addr_offset(page_addr)) +
      " offset=" + std::to_string(lock_offset) +
      " mode=" + (shared ? std::string("S") : std::string("X")) +
      " s_tic=" + std::to_string(s_tic) +
      " s_cnt=" + std::to_string(s_cnt) +
      " x_tic=" + std::to_string(x_tic) +
      " x_cnt=" + std::to_string(x_cnt));
}

task<DeftAddr> DeftByteTree::allocate_page() {
  DeftAddr addr = kNullAddr;
  if (!client_->rdma_ctx()->allocate_remote_page(kPageSize, addr)) {
    throw std::runtime_error("DeftByteTree: remote page allocator exhausted");
  }
  co_return addr;
}

task<> DeftByteTree::read_page(DeftAddr addr, void* page) {
  co_await client_->rdma_ctx()->read(deft_addr_offset(addr), page, kPageSize,
                                     DeftRdmaPurpose::Page);
}

task<> DeftByteTree::read_leaf_hash_group(
    DeftAddr addr, uint64_t hash, DeftByteLeafPage* page) {
  if (page == nullptr) {
    throw std::invalid_argument(
        "DeftByteTree: null partial leaf destination");
  }

  // Point lookup needs the page routing/fence metadata and only the hash
  // group containing the target main/overflow buckets. Keep both pieces at
  // their native offsets in a zeroed page image so the existing OPDV and
  // bucket helpers can consume the partial snapshot without a second layout.
  std::memset(page, 0, sizeof(*page));
  const size_t group_offset = deft_byte_leaf_group_offset(hash);
  static_assert(sizeof(DeftByteHeader) == kHeaderSize);
  static_assert(offsetof(DeftByteLeafPage, groups) == kHeaderSize);
  if (group_offset + sizeof(DeftByteLeafEntryGroup) > sizeof(*page)) {
    throw std::runtime_error(
        "DeftByteTree: partial leaf group exceeds page");
  }

  const uint64_t page_offset = deft_addr_offset(addr);
  std::vector<DeftRemoteRead> reads;
  reads.reserve(2);
  reads.push_back(
      DeftRemoteRead{page_offset, &page->hdr, sizeof(page->hdr)});
  reads.push_back(DeftRemoteRead{
      page_offset + group_offset,
      reinterpret_cast<char*>(page) + group_offset,
      sizeof(DeftByteLeafEntryGroup)});

  ++stats_.point_leaf_partial_batches;
  stats_.point_leaf_partial_wqes += reads.size();
  stats_.point_leaf_partial_bytes +=
      sizeof(page->hdr) + sizeof(DeftByteLeafEntryGroup);
  co_await client_->rdma_ctx()->read_batch(reads, DeftRdmaPurpose::Page);
}

task<bool> DeftByteTree::validate_common_slot_snapshot(
    const DeftLastLevelSlotSnapshotAdapter::Hit& hit,
    DeftByteLeafEntry& current_entry, DeftByteHeader& current_header,
    uint8_t& current_marker) {
  const DeftLeafCachelineValidationPlan plan =
      deft_leaf_cacheline_validation_plan(hit.slot_index);
  if (!plan.valid) co_return false;

  std::memset(leaf_buf0(), 0, sizeof(DeftByteLeafPage));
  auto* cacheline = reinterpret_cast<char*>(leaf_buf0()) +
                    plan.cacheline_offset;
  auto* entry = reinterpret_cast<DeftByteLeafEntry*>(
      cacheline + plan.entry_offset_in_cacheline);
  const uint64_t page_offset = deft_addr_offset(hit.owner_raw);
  std::vector<DeftRemoteRead> reads;
  reads.reserve(2);
  reads.push_back(
      DeftRemoteRead{page_offset, &leaf_buf0()->hdr, sizeof(DeftByteHeader)});
  reads.push_back(DeftRemoteRead{page_offset + plan.cacheline_offset,
                                 cacheline, 64});
  stats_.common_slot_validation_wqes += reads.size();
  stats_.common_slot_validation_bytes += sizeof(DeftByteHeader) + 64;
  co_await client_->rdma_ctx()->read_batch(reads, DeftRdmaPurpose::Page);

  current_entry = *entry;
  current_header = leaf_buf0()->hdr;
  LeafValue marker;
  std::memcpy(&marker, cacheline, sizeof(marker));
  current_marker = static_cast<uint8_t>(marker.cl_ver);
  co_return true;
}

task<std::optional<KVSlice>>
DeftByteTree::read_common_slot_snapshot_same_mn(
    Slice key, const DeftLastLevelSlotSnapshotAdapter::Hit& hit,
    const DeftPreparedRecordRead& prepared) {
  const DeftLeafCachelineValidationPlan plan =
      deft_leaf_cacheline_validation_plan(hit.slot_index);
  if (!plan.valid) co_return std::nullopt;

  std::memset(leaf_buf0(), 0, sizeof(DeftByteLeafPage));
  auto* cacheline = reinterpret_cast<char*>(leaf_buf0()) +
                    plan.cacheline_offset;
  auto* entry = reinterpret_cast<DeftByteLeafEntry*>(
      cacheline + plan.entry_offset_in_cacheline);
  const uint64_t page_offset = deft_addr_offset(hit.owner_raw);
  std::vector<DeftRemoteRead> reads;
  reads.reserve(3);
  reads.push_back(DeftRemoteRead{prepared.remote_offset, prepared.local,
                                 prepared.bytes, DeftRdmaPurpose::Record});
  reads.push_back(DeftRemoteRead{page_offset, &leaf_buf0()->hdr,
                                 sizeof(DeftByteHeader),
                                 DeftRdmaPurpose::Page});
  reads.push_back(DeftRemoteRead{page_offset + plan.cacheline_offset,
                                 cacheline, 64,
                                 DeftRdmaPurpose::Page});
  stats_.common_slot_validation_wqes += 2;
  stats_.common_slot_validation_bytes += sizeof(DeftByteHeader) + 64;
  stats_.common_slot_same_mn_combined_wqes += reads.size();
  stats_.common_slot_same_mn_combined_bytes +=
      prepared.bytes + sizeof(DeftByteHeader) + 64;
  co_await client_->rdma_ctx()->read_batch(reads);

  KVSlice record = records_->finish_prepared_read(prepared);
  LeafValue marker;
  std::memcpy(&marker, cacheline, sizeof(marker));
  const bool full_key_matches = record.key() == key;
  const bool valid = DeftLastLevelSlotSnapshotAdapter::trailing_valid(
      hit, leaf_buf0()->hdr, static_cast<uint8_t>(marker.cl_ver), *entry,
      full_key_matches);
  if (!valid) co_return std::nullopt;
  ++stats_.common_slot_same_mn_combined_hits;
  co_return record;
}

task<> DeftByteTree::write_page(DeftAddr addr, const void* page) {
  const auto* header = static_cast<const DeftByteHeader*>(page);
  if (index_cache_ != nullptr && header->level > 0) {
    (void)client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(addr); });
  }
  co_await client_->rdma_ctx()->write(deft_addr_offset(addr), page, kPageSize,
                                      DeftRdmaPurpose::Page);
}

task<bool> DeftByteTree::install_root(DeftAddr expected, DeftAddr desired) {
  uint64_t observed = expected;
  const bool installed = co_await client_->rdma_ctx()->cas(
      layout_.root_ptr_offset(), observed, desired,
      DeftRdmaPurpose::Publish);
  if (installed) root_cache_ = desired;
  co_return installed;
}

task<bool> DeftByteTree::cas_leaf_record_and_unlock(
    DeftAddr leaf_addr, DeftByteLeafPage* page, DeftByteLeafEntry* entry,
    LeafValue desired, LockMode mode) {
  if (page == nullptr || entry == nullptr) {
    co_await release_page_lock(leaf_addr, mode);
    co_return false;
  }
  const size_t offset =
      checked_page_offset(page, &entry->record, sizeof(entry->record));
  const uint64_t expected = entry->record.raw;
  uint64_t* result = word_buf();
  *result = expected;
  client_->rdma_ctx()->cas_mask_no_wait(
      deft_addr_offset(leaf_addr) + offset, result, desired.raw, ~0ULL,
      DeftRdmaPurpose::Publish);
  co_await release_page_lock(leaf_addr, mode);
  const bool ok = *result == expected;
  ++stats_.exact_update_cas_attempts;
  if (ok) {
    ++stats_.exact_update_cas_successes;
  } else {
    ++stats_.exact_update_cas_failures;
  }
  entry->record.raw = ok ? desired.raw : *result;
  co_return ok;
}

task<bool> DeftByteTree::install_leaf_entry_and_unlock(
    DeftAddr leaf_addr, DeftByteLeafPage* page, DeftByteLeafEntry* entry,
    uint64_t key_or_hash, DeftValue payload, LockMode mode) {
  if (page == nullptr || entry == nullptr || !entry->empty()) {
    co_await release_page_lock(leaf_addr, mode);
    co_return false;
  }

  const size_t record_offset =
      checked_page_offset(page, &entry->record, sizeof(entry->record));
  uint64_t expected = entry->record.raw;
  const uint8_t version = static_cast<uint8_t>(entry->record.cl_ver);
  const LeafValue installing(version, kDeftValueInstalling);
  if (!co_await client_->rdma_ctx()->cas(
          deft_addr_offset(leaf_addr) + record_offset, expected,
          installing.raw, DeftRdmaPurpose::Publish)) {
    entry->record.raw = expected;
    co_await release_page_lock(leaf_addr, mode);
    co_return false;
  }

  entry->record = installing;
  entry->hash = key_or_hash;
  const size_t hash_offset =
      checked_page_offset(page, &entry->hash, sizeof(entry->hash));
  client_->rdma_ctx()->write_no_wait(deft_addr_offset(leaf_addr) + hash_offset,
                                     &entry->hash, sizeof(entry->hash),
                                     DeftRdmaPurpose::Page);

  const LeafValue desired(version, payload);
  uint64_t* result = word_buf();
  *result = installing.raw;
  client_->rdma_ctx()->cas_mask_no_wait(
      deft_addr_offset(leaf_addr) + record_offset, result, desired.raw, ~0ULL,
      DeftRdmaPurpose::Publish);
  co_await release_page_lock(leaf_addr, mode);
  if (*result != installing.raw) {
    throw std::runtime_error("DeftByteTree: failed to publish leaf record");
  }
  entry->record = desired;
  co_return true;
}

void DeftByteTree::init_leaf(DeftByteLeafPage& page, DeftAddr addr,
                             DeftRecordPtr lowest, DeftRecordPtr highest,
                             uint8_t is_root) noexcept {
  std::memset(&page, 0, sizeof(page));
  page.hdr.my_addr = deft_addr_offset(addr);
  page.hdr.lowest_key = lowest;
  page.hdr.highest_key = highest;
  page.hdr.level = 0;
  page.hdr.is_root = is_root;
  page.hdr.read_gran = kDeftReadGranFull;
  set_deft_byte_leaf_page_version(page, 0);
}

void DeftByteTree::init_internal(DeftByteInternalPage& page, DeftAddr addr,
                                 uint8_t level, DeftRecordPtr lowest,
                                 DeftRecordPtr highest,
                                 uint8_t is_root) noexcept {
  std::memset(&page, 0, sizeof(page));
  page.hdr.my_addr = deft_addr_offset(addr);
  page.hdr.lowest_key = lowest;
  page.hdr.highest_key = highest;
  page.hdr.level = level;
  page.hdr.is_root = is_root;
  page.hdr.read_gran = kDeftReadGranFull;
  set_deft_byte_internal_page_version(page, 0);
}

task<> DeftByteTree::initialize_remote() {
  bool initializer = false;
  for (int retry = 0; retry < kMaxRetries; ++retry) {
    uint64_t expected = kInitStateEmpty;
    if (co_await client_->rdma_ctx()->cas(layout_.init_state_offset(), expected,
                                         kInitStateInProgress,
                                         DeftRdmaPurpose::Lock)) {
      initializer = true;
      break;
    }
    if (expected == kInitStateDone) co_return;
    if (expected != kInitStateInProgress) {
      throw std::runtime_error("DeftByteTree: invalid init state");
    }
    co_await client_->rdma_ctx()->client()->yield();
  }
  if (!initializer) {
    throw std::runtime_error("DeftByteTree: init wait timed out");
  }

  co_await write_u64(layout_.root_ptr_offset(), kNullAddr);
  co_await write_u64(layout_.page_alloc_cursor_offset(), 0);
  co_await write_u64(layout_.smo_lock_offset(), 0);
  std::memset(leaf_buf0(), 0, kPageSize);
  for (uint64_t off = layout_.lock_region_offset();
       off < layout_.lock_region_offset() + kRemoteLockRegionBytes;
       off += kPageSize) {
    co_await client_->rdma_ctx()->write(off, leaf_buf0(), kPageSize,
                                        DeftRdmaPurpose::Metadata);
  }

  const DeftAddr root_addr = co_await allocate_page();
  init_leaf(*leaf_buf0(), root_addr, kDeftNullRecordPtr,
            kDeftNullRecordPtr, 1);
  co_await write_page(root_addr, leaf_buf0());
  if (!co_await install_root(kNullAddr, root_addr)) {
    throw std::runtime_error("DeftByteTree: initial root CAS failed");
  }
  co_await write_u64(layout_.init_state_offset(), kInitStateDone);
}

task<int> DeftByteTree::compare_record_key(DeftRecordPtr record, Slice key) {
  const std::string stored = co_await records_->read_key(record);
  co_return compare_deft_keys(Slice(stored), key);
}

task<bool> DeftByteTree::key_moves_right(const DeftByteHeader& hdr,
                                         Slice key) {
  if (hdr.highest_key == kDeftNullRecordPtr ||
      deft_addr_is_null(hdr.sibling_ptr)) {
    co_return false;
  }
  co_return co_await compare_record_key(hdr.highest_key, key) <= 0;
}

task<DeftByteTree::SearchResult> DeftByteTree::search_leaf(
    Slice key, SearchCachePolicy cache_policy) {
  const uint64_t hash = hash_deft_key(key);
  const bool use_index_cache =
      cache_policy != SearchCachePolicy::Bypass && index_cache_ != nullptr;
  const bool use_direct_cache =
      cache_policy == SearchCachePolicy::PointRead &&
      direct_leaf_cache_ != nullptr && direct_leaf_cache_->enabled();
  const char* last_retry_reason = "none";
  DeftAddr last_retry_addr = kNullAddr;
  uint8_t last_expected_version = 0;
  uint8_t last_actual_version = 0;
  uint8_t last_level = 0;
  for (int restart = 0; restart < kMaxRetries; ++restart) {
    SearchResult result;
    DeftAddr addr = kNullAddr;
    bool direct_leaf_from_range_cache = false;
    if (use_direct_cache) {
      const std::optional<DeftAddr> direct = client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheLookup, [&]() -> decltype(auto) { return direct_leaf_cache_->search(key); });
      if (direct.has_value()) {
        result.path.push_back(PathFrame{kNullAddr, 1});
        result.from_direct_cache = true;
        addr = *direct;
        direct_leaf_from_range_cache = true;
      }
    }
    if (deft_addr_is_null(addr) && use_index_cache) {
      const DeftByteRangeCacheHit hit = client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheLookup, [&]() -> decltype(auto) { return index_cache_->search(key); });
      if (hit.hit) {
        result.path.push_back(PathFrame{hit.parent_addr, 1});
        addr = hit.leaf_addr;
        direct_leaf_from_range_cache = true;
      }
    }
    if (deft_addr_is_null(addr)) {
      addr = root_cache_;
      if (deft_addr_is_null(addr)) {
        addr = co_await read_u64(layout_.root_ptr_offset());
        root_cache_ = addr;
      }
    }

    bool retry_from_root = false;
    int page_hops = 0;
    while (!deft_addr_is_null(addr)) {
      if (++page_hops > kMaxSearchPageHops) {
        throw std::runtime_error(
            "DeftByteTree: search exceeded page-hop limit addr=" +
            std::to_string(deft_addr_offset(addr)) +
            " mem_id=" + std::to_string(deft_addr_mem_id(addr)) +
            " path_depth=" + std::to_string(result.path.size()) +
            " direct_leaf_cache=" +
            std::to_string(direct_leaf_from_range_cache ? 1 : 0));
      }
      const DeftAddr tagged_addr = addr;
      const DeftAddr page_addr = deft_addr_offset(tagged_addr);
      const uint8_t expected_version = deft_addr_node_version(tagged_addr);
      const bool root_candidate = result.path.empty();
      const bool known_leaf =
          direct_leaf_from_range_cache ||
          (!result.path.empty() && result.path.back().level == 1);

      std::shared_ptr<const DeftCachedByteInternalPage> cached;
      if (use_index_cache && !known_leaf) {
        cached = client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheAddressLookup, [&]() -> decltype(auto) { return index_cache_->lookup(page_addr, expected_version); });
      }

      DeftByteInternalPage page;
      bool cache_fill_locked = false;
      if (cached) {
        page = cached->page;
      } else if (known_leaf) {
        co_await read_leaf_hash_group(page_addr, hash, leaf_buf0());
        page = *internal_buf0();
      } else {
        // Cache fill must be ordered with an X-latched parent update. Without
        // this S latch, a reader can fetch the old parent, lose a race with
        // the writer's invalidate(), and then resurrect that old snapshot in
        // the cache after invalidation. We can infer non-root child levels
        // from the preceding path frame and deliberately avoid this latch for
        // leaves, which are never inserted into the internal-page cache.
        const bool may_fill_internal_cache =
            use_index_cache && !direct_leaf_from_range_cache &&
            (root_candidate ||
             (!result.path.empty() && result.path.back().level > 1));
        if (may_fill_internal_cache) {
          co_await acquire_page_lock(page_addr, LockMode::Shared);
          cache_fill_locked = true;
        }
        // OPDV readers do not take a page latch.  The parent pointer supplies
        // expected_version; cache-line markers below detect a concurrent split
        // or page rewrite and force a restart. The exception is the cache-fill
        // latch above, which protects publication of a reusable snapshot.
        co_await read_page(page_addr, internal_buf0());
        page = *internal_buf0();
      }
      DeftByteHeader& hdr = page.hdr;

      if (root_candidate && hdr.is_root == 0) {
        const DeftAddr current_root =
            co_await read_u64(layout_.root_ptr_offset());
        if (deft_addr_is_null(current_root)) {
          throw std::runtime_error("DeftByteTree: remote root disappeared");
        }
        last_retry_reason = "stale-root";
        last_retry_addr = tagged_addr;
        last_expected_version = expected_version;
        last_actual_version = hdr.version & kDeftAddrClVerMask;
        last_level = hdr.level;
        if (cache_fill_locked) {
          co_await release_page_lock(page_addr, LockMode::Shared);
        }
        root_cache_ = current_root;
        retry_from_root = true;
        break;
      }

      if (hdr.level == 0) {
        // Preserve the B-link progress rule before rejecting an old page
        // version. A parent/cache entry can still point at the pre-split
        // leaf while its high fence and sibling link already direct this key
        // to the new right leaf. Restarting at the root before following that
        // link can repeatedly rediscover the same stale parent entry.
        if (co_await key_moves_right(hdr, key)) {
          ++stats_.leaf_right_link_follows;
          result.leaf_right_link_source_valid = true;
          result.leaf_right_link_source_addr =
              deft_byte_child_addr_from_header(page_addr, hdr);
          result.leaf_right_link_source_lowest = hdr.lowest_key;
          result.leaf_right_link_source_highest = hdr.highest_key;
          addr = hdr.sibling_ptr;
          if (cache_fill_locked) {
            co_await release_page_lock(page_addr, LockMode::Shared);
          }
          continue;
        }
        // A leaf is validated only for the bucket pair touched by this key,
        // matching Deft's original OPDV granularity.
        const auto& leaf = *reinterpret_cast<const DeftByteLeafPage*>(&page);
        const uint8_t observed_version =
            hdr.version & kDeftAddrClVerMask;
        // A B-link split rewrites the old left page before publishing its new
        // tagged pointer in the parent. During that window a reader may reach
        // a coherent v+1 page through a v parent pointer. Rejecting the newer
        // page makes parent recovery wait for the publication it is itself
        // responsible for. Rebase to the observed epoch when the touched
        // bucket pair is internally consistent; a torn rewrite still fails
        // the OPDV markers and restarts.
        if (!deft_byte_leaf_bucket_pair_consistent(leaf, hash,
                                                   observed_version)) {
          last_retry_reason = "leaf-opdv";
          last_retry_addr = tagged_addr;
          last_expected_version = expected_version;
          last_actual_version = observed_version;
          last_level = hdr.level;
          if (cache_fill_locked) {
            co_await release_page_lock(page_addr, LockMode::Shared);
          }
          retry_from_root = true;
          break;
        }
        *leaf_buf0() = leaf;
        result.leaf_addr =
            deft_byte_child_addr_from_header(page_addr, leaf.hdr);
        result.leaf = leaf_buf0();
        if (cache_fill_locked) {
          co_await release_page_lock(page_addr, LockMode::Shared);
        }
        co_return result;
      }

      std::optional<DeftMaterializedInternalPage> materialized;
      bool moves_right = false;
      if (cached) {
        moves_right = !cached->highest_unbounded &&
                      compare_deft_keys(Slice(cached->highest), key) <= 0 &&
                      !deft_addr_is_null(hdr.sibling_ptr);
      } else {
        // As for leaves, a stale parent can still point at the pre-split
        // internal page. Follow its B-link before rejecting the old OPDV.
        // Only after validation do we dereference all separators from this
        // snapshot; otherwise a torn page could submit mixed record pointers.
        moves_right = co_await key_moves_right(hdr, key);
      }
      if (moves_right) {
        ++stats_.internal_right_link_follows;
        addr = hdr.sibling_ptr;
        if (cache_fill_locked) {
          co_await release_page_lock(page_addr, LockMode::Shared);
        }
        continue;
      }

      const uint8_t observed_version =
          hdr.version & kDeftAddrClVerMask;
      if (!cached &&
          !deft_byte_internal_page_consistent(page, observed_version)) {
        last_retry_reason = "internal-opdv";
        last_retry_addr = tagged_addr;
        last_expected_version = expected_version;
        last_actual_version = observed_version;
        last_level = hdr.level;
        if (cache_fill_locked) {
          co_await release_page_lock(page_addr, LockMode::Shared);
        }
        retry_from_root = true;
        break;
      }
      if (!cached) {
        materialized.emplace(
            co_await page_ops_.materialize_internal_with_bounds(
                page, use_index_cache));
      }

      const uint8_t level = hdr.level;
      const DeftAddr validated_addr =
          cached ? tagged_addr
                 : deft_byte_child_addr_from_header(page_addr, page.hdr);
      result.path.push_back(PathFrame{validated_addr, level});
      DeftByteChildSearch child;
      if (cached) {
        child = DeftBytePageOps::find_child_materialized(
            cached->page, cached->entries, key);
      } else {
        child = DeftBytePageOps::find_child_materialized(
            page, materialized->entries, key);
        if (use_index_cache) {
          client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return index_cache_->insert(
              page_addr, page, std::move(materialized->entries),
              std::move(materialized->lowest),
              std::move(materialized->highest),
              materialized->lowest_unbounded,
              materialized->highest_unbounded); });
        }
      }
      addr = child.addr;
      if (cache_fill_locked) {
        co_await release_page_lock(page_addr, LockMode::Shared);
      }
    }

    if (!retry_from_root) co_return result;
    if (result.from_direct_cache && direct_leaf_cache_ != nullptr) {
      direct_leaf_cache_->note_stale();
      (void)client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return direct_leaf_cache_->invalidate(key); });
    }
    root_cache_ = co_await read_u64(layout_.root_ptr_offset());
    co_await client_->rdma_ctx()->client()->yield();
  }
  throw std::runtime_error(
      "DeftByteTree: OPDV search retry limit exceeded reason=" +
      std::string(last_retry_reason) +
      " addr=" + std::to_string(deft_addr_offset(last_retry_addr)) +
      " expected_version=" + std::to_string(last_expected_version) +
      " actual_version=" + std::to_string(last_actual_version) +
      " level=" + std::to_string(last_level));
}

task<bool> DeftByteTree::parent_owns_child(
    const std::vector<PathFrame>& path, DeftAddr child_addr) {
  ++stats_.parent_owns_child_checks;
  int parent_pos = -1;
  for (int i = static_cast<int>(path.size()) - 1; i >= 0; --i) {
    if (path[static_cast<size_t>(i)].level == 1) {
      parent_pos = i;
      break;
    }
  }
  if (parent_pos < 0) {
    ++stats_.parent_owns_child_false;
    ++stats_.parent_owns_child_no_parent;
    co_return false;
  }

  const DeftAddr parent_addr = path[static_cast<size_t>(parent_pos)].addr;
  co_await acquire_page_lock_and_read(parent_addr, LockMode::Shared,
                                      internal_buf0());
  const DeftAddr expected = deft_addr_child_ptr(child_addr);
  bool found = deft_addr_child_ptr(internal_buf0()->hdr.leftmost_ptr) ==
               expected;
  if (!found) {
    for (const DeftByteInternalEntry& entry : internal_buf0()->records) {
      if (!entry.empty() && deft_addr_child_ptr(entry.ptr) == expected) {
        found = true;
        break;
      }
    }
  }
  co_await release_page_lock(parent_addr, LockMode::Shared);
  if (found) {
    ++stats_.parent_owns_child_true;
  } else {
    ++stats_.parent_owns_child_false;
  }
  co_return found;
}

bool DeftByteTree::fill_leaf(
    DeftByteLeafPage& page,
    const std::vector<DeftMaterializedLeafEntry>& entries, size_t begin,
    size_t end) noexcept {
  for (size_t i = begin; i < end; ++i) {
    const uint64_t hash = hash_deft_key(Slice(entries[i].key));
    DeftByteLeafEntry* slot =
        find_deft_byte_leaf_empty(page, hash);
    if (slot == nullptr) return false;
    *slot = entries[i].entry;
  }
  return true;
}

std::optional<size_t> DeftByteTree::choose_leaf_split(
    const std::vector<DeftMaterializedLeafEntry>& entries) noexcept {
  if (entries.size() < 2) return std::nullopt;
  const size_t middle = entries.size() / 2;
  for (size_t distance = 0; distance < entries.size(); ++distance) {
    const size_t candidates[2] = {middle >= distance ? middle - distance : 0,
                                  middle + distance};
    for (size_t pos : candidates) {
      if (pos == 0 || pos >= entries.size()) continue;
      DeftByteLeafPage left;
      DeftByteLeafPage right;
      init_leaf(left, kPageSize, 0, 0, 0);
      init_leaf(right, kPageSize * 2, 0, 0, 0);
      if (fill_leaf(left, entries, 0, pos) &&
          fill_leaf(right, entries, pos, entries.size())) {
        return pos;
      }
    }
  }
  return std::nullopt;
}

void DeftByteTree::rebuild_internal(
    DeftByteInternalPage& page,
    const std::vector<DeftMaterializedInternalEntry>& entries) noexcept {
  const uint8_t version = page.hdr.version & kDeftAddrClVerMask;
  std::memset(page.records, 0, sizeof(page.records));
  for (size_t i = 0; i < entries.size() && i < kInternalCardinality; ++i) {
    page.records[i] = entries[i].entry;
  }
  page.hdr.read_gran = kDeftReadGranFull;
  set_deft_byte_internal_page_version(page, version);
}

task<DeftByteTree::SplitResult> DeftByteTree::split_leaf(
    DeftAddr leaf_addr, DeftByteLeafPage old_leaf,
    std::vector<PathFrame> /*path*/, DeftRecordPtr new_record, Slice new_key) {
  auto entries = co_await page_ops_.materialize_leaf(old_leaf);
  DeftByteLeafEntry pending;
  if (inline_fixed_kv_) {
    if (new_key.len != sizeof(pending.hash)) {
      throw std::invalid_argument(
          "DeftByteTree: inline split key must be exactly 8 bytes");
    }
    std::memcpy(&pending.hash, new_key.data, sizeof(pending.hash));
  } else {
    pending.hash = hash_deft_key(new_key);
  }
  pending.record = LeafValue(old_leaf.hdr.version, new_record);
  entries.push_back(DeftMaterializedLeafEntry{pending, new_key.to_string()});
  auto local_perf_0 = client_->rdma_ctx()->perf.Start(dmindex::perf::Metric::SortMerge);
  std::sort(entries.begin(), entries.end(), [](const auto& lhs, const auto& rhs) {
    return compare_deft_keys(Slice(lhs.key), Slice(rhs.key)) < 0;
  });
  client_->rdma_ctx()->perf.Stop(local_perf_0);
  const std::optional<size_t> split_pos = choose_leaf_split(entries);
  if (!split_pos.has_value()) {
    throw std::runtime_error("DeftByteTree: no hash-feasible leaf split");
  }

  const DeftAddr right_addr = co_await allocate_page();
  const DeftRecordPtr separator =
      inline_fixed_kv_
          ? co_await records_->write_key(Slice(entries[*split_pos].key))
          : entries[*split_pos].entry.record.val;
  init_leaf(*leaf_buf1(), leaf_addr, old_leaf.hdr.lowest_key, separator, 0);
  init_leaf(*leaf_buf2(), right_addr, separator, old_leaf.hdr.highest_key, 0);
  leaf_buf1()->hdr.lowest_norm = old_leaf.hdr.lowest_norm;
  leaf_buf1()->hdr.highest_norm =
      normalized_high32(Slice(entries[*split_pos].key));
  leaf_buf2()->hdr.lowest_norm = leaf_buf1()->hdr.highest_norm;
  leaf_buf2()->hdr.highest_norm = old_leaf.hdr.highest_norm;
  if (!fill_leaf(*leaf_buf1(), entries, 0, *split_pos) ||
      !fill_leaf(*leaf_buf2(), entries, *split_pos, entries.size())) {
    throw std::runtime_error("DeftByteTree: leaf split refill failed");
  }

  const uint8_t left_version =
      static_cast<uint8_t>((old_leaf.hdr.version + 1) & kDeftAddrClVerMask);
  set_deft_byte_leaf_page_version(*leaf_buf1(), left_version);
  // Original Deft assigns both split outputs the same new OPDV epoch.  The
  // right page is newly allocated, but using the shared epoch keeps parent and
  // sibling hints under the same split-version semantics as the paper path.
  set_deft_byte_leaf_page_version(*leaf_buf2(), left_version);
  const DeftAddr tagged_left = tagged_child(leaf_addr, leaf_buf1()->hdr);
  const DeftAddr tagged_right = tagged_child(right_addr, leaf_buf2()->hdr);
  leaf_buf1()->hdr.sibling_ptr = tagged_right;
  leaf_buf2()->hdr.sibling_ptr = old_leaf.hdr.sibling_ptr;

  co_await write_page(right_addr, leaf_buf2());
  co_await write_page(leaf_addr, leaf_buf1());
  co_await release_page_lock(leaf_addr, LockMode::Exclusive);
  ++stats_.leaf_splits;
  co_return SplitResult{separator,
                        old_leaf.hdr.lowest_key,
                        old_leaf.hdr.highest_key,
                        tagged_left,
                        tagged_right,
                        leaf_addr,
                        0,
                        old_leaf.hdr.is_root != 0};
}

task<DeftByteTree::SplitResult> DeftByteTree::split_internal(
    DeftAddr node_addr, DeftByteInternalPage old_node,
    std::vector<DeftMaterializedInternalEntry> entries) {
  auto local_perf_1 = client_->rdma_ctx()->perf.Start(dmindex::perf::Metric::SortMerge);
  std::sort(entries.begin(), entries.end(), [](const auto& lhs, const auto& rhs) {
    return compare_deft_keys(Slice(lhs.separator), Slice(rhs.separator)) < 0;
  });
  client_->rdma_ctx()->perf.Stop(local_perf_1);
  if (entries.size() != kInternalCardinality + 1) {
    throw std::runtime_error("DeftByteTree: invalid internal split size");
  }
  const size_t middle = entries.size() / 2;
  const auto promote = entries[middle];
  std::vector<DeftMaterializedInternalEntry> left_entries(
      entries.begin(), entries.begin() + static_cast<ptrdiff_t>(middle));
  std::vector<DeftMaterializedInternalEntry> right_entries(
      entries.begin() + static_cast<ptrdiff_t>(middle + 1), entries.end());

  const DeftAddr right_addr = co_await allocate_page();
  init_internal(*internal_buf1(), node_addr, old_node.hdr.level,
                old_node.hdr.lowest_key, promote.entry.separator, 0);
  init_internal(*internal_buf2(), right_addr, old_node.hdr.level,
                promote.entry.separator, old_node.hdr.highest_key, 0);
  internal_buf1()->hdr.leftmost_ptr = old_node.hdr.leftmost_ptr;
  internal_buf2()->hdr.leftmost_ptr = promote.entry.ptr;
  internal_buf1()->hdr.lowest_norm = old_node.hdr.lowest_norm;
  internal_buf1()->hdr.highest_norm = normalized_high32(Slice(promote.separator));
  internal_buf2()->hdr.lowest_norm = internal_buf1()->hdr.highest_norm;
  internal_buf2()->hdr.highest_norm = old_node.hdr.highest_norm;
  rebuild_internal(*internal_buf1(), left_entries);
  rebuild_internal(*internal_buf2(), right_entries);

  const uint8_t left_version =
      static_cast<uint8_t>((old_node.hdr.version + 1) & kDeftAddrClVerMask);
  set_deft_byte_internal_page_version(*internal_buf1(), left_version);
  set_deft_byte_internal_page_version(*internal_buf2(), left_version);
  const DeftAddr tagged_left = tagged_child(node_addr, internal_buf1()->hdr);
  const DeftAddr tagged_right = tagged_child(right_addr, internal_buf2()->hdr);
  internal_buf1()->hdr.sibling_ptr = tagged_right;
  internal_buf2()->hdr.sibling_ptr = old_node.hdr.sibling_ptr;

  co_await write_page(right_addr, internal_buf2());
  co_await write_page(node_addr, internal_buf1());
  co_await release_page_lock(node_addr, LockMode::Exclusive);
  ++stats_.internal_splits;
  co_return SplitResult{promote.entry.separator,
                        old_node.hdr.lowest_key,
                        old_node.hdr.highest_key,
                        tagged_left,
                        tagged_right,
                        node_addr,
                        old_node.hdr.level,
                        old_node.hdr.is_root != 0};
}

task<bool> DeftByteTree::create_new_root(const SplitResult& split) {
  const DeftAddr root_addr = co_await allocate_page();
  init_internal(*internal_buf0(), root_addr,
                static_cast<uint8_t>(split.child_level + 1), split.lowest,
                split.highest, 1);
  internal_buf0()->hdr.leftmost_ptr = split.left_addr;
  internal_buf0()->records[kInternalCardinality - 1] =
      DeftByteInternalEntry{split.right_addr, split.separator};
  set_deft_byte_internal_page_version(*internal_buf0(), 0);
  co_await write_page(root_addr, internal_buf0());
  const DeftAddr tagged_root = tagged_child(root_addr, internal_buf0()->hdr);
  if (!co_await install_root(split.root_expected, tagged_root)) {
    co_return false;
  }
  ++stats_.root_splits;
  co_return true;
}

task<std::vector<DeftByteTree::PathFrame>>
DeftByteTree::recover_parent_path(const SplitResult& split) {
  // Recover the parent that still owns the left split output.  Routing with
  // the separator is subtly wrong after a concurrent parent split: the
  // separator is the lower bound of the new right child and can therefore
  // route directly into the right parent, where split.left_addr can never be
  // found.  The original fixed-key path likewise recovers with the left
  // child's lower-bound key.  Only the global left edge has no materialized
  // lower bound, so it falls back to the separator.
  const DeftRecordPtr recovery_record =
      split.lowest != kDeftNullRecordPtr ? split.lowest : split.separator;
  const std::string recovery_key =
      co_await records_->read_key(recovery_record);
  SearchResult target =
      co_await search_leaf(Slice(recovery_key), SearchCachePolicy::Bypass);
  const uint8_t parent_level = static_cast<uint8_t>(split.child_level + 1);
  for (size_t i = target.path.size(); i > 0; --i) {
    if (target.path[i - 1].level == parent_level) {
      target.path.resize(i);
      co_return target.path;
    }
  }
  co_return std::vector<PathFrame>{};
}

task<bool> DeftByteTree::repair_missing_left_child_from_parent(
    const std::vector<PathFrame>& ancestors, DeftAddr parent_addr,
    const DeftByteInternalPage& parent, const SplitResult& split,
    int recovery_budget) {
  ++stats_.parent_missing_left_repair_entered;
  parent_repair_reason_ = "invalid-input";
  parent_repair_follows_ = 0;
  parent_repair_start_ = kNullAddr;
  parent_repair_last_ = kNullAddr;
  parent_repair_sibling_ = kNullAddr;
  parent_repair_target_ = split.left_addr;
  if (recovery_budget <= 0 ||
      split.lowest == kDeftNullRecordPtr ||
      parent.hdr.level != static_cast<uint8_t>(split.child_level + 1)) {
    ++stats_.parent_missing_left_repair_failed;
    co_return false;
  }

  // A B-link child becomes reachable through its predecessor before its
  // separator is installed in the parent. If that child fills and splits
  // again during this window, the parent cannot directly contain
  // split.left_addr yet. Recover the predecessor selected by split.left's
  // lower fence and publish the first missing sibling edge before retrying
  // the newer split.
  const std::string left_lower_key =
      co_await records_->read_key(split.lowest);
  const auto entries = co_await page_ops_.materialize_internal(parent);
  const DeftByteChildSearch predecessor =
      DeftBytePageOps::find_child_materialized(
          parent, entries, Slice(left_lower_key));
  parent_repair_start_ = predecessor.addr;
  if (deft_addr_is_null(predecessor.addr) ||
      deft_addr_offset(predecessor.addr) ==
          deft_addr_offset(split.left_addr)) {
    parent_repair_reason_ = deft_addr_is_null(predecessor.addr)
                                ? "null-route"
                                : "route-is-target";
    ++stats_.parent_missing_left_repair_failed;
    co_return false;
  }

  // Unlike an integer key, an arbitrary byte string has no finite immediate
  // predecessor that can be passed to the root search. Start from the child
  // selected by the stale parent and walk the B-link chain until the next
  // physical child is exactly split.left_addr. Publishing any earlier edge
  // does not prove that recovery made progress toward this split and can
  // repeatedly consume the recovery budget.
  DeftAddr predecessor_addr = predecessor.addr;
  DeftByteHeader predecessor_header{};
  bool found_direct_predecessor = false;
  constexpr size_t kMaxRepairSiblingFollows = 256;
  for (size_t follows = 0; follows < kMaxRepairSiblingFollows; ++follows) {
    parent_repair_follows_ = follows;
    parent_repair_last_ = predecessor_addr;
    co_await read_page(predecessor_addr, leaf_buf1());
    predecessor_header = leaf_buf1()->hdr;
    parent_repair_sibling_ = predecessor_header.sibling_ptr;
    if (predecessor_header.level != split.child_level ||
        predecessor_header.highest_key == kDeftNullRecordPtr ||
        deft_addr_is_null(predecessor_header.sibling_ptr)) {
      parent_repair_reason_ = "invalid-chain-page";
      ++stats_.parent_missing_left_repair_failed;
      co_return false;
    }
    if (deft_addr_offset(predecessor_header.sibling_ptr) ==
        deft_addr_offset(split.left_addr)) {
      found_direct_predecessor = true;
      break;
    }
    if (deft_addr_offset(predecessor_header.sibling_ptr) ==
        deft_addr_offset(predecessor_addr)) {
      parent_repair_reason_ = "self-sibling";
      ++stats_.parent_missing_left_repair_failed;
      co_return false;
    }
    predecessor_addr = predecessor_header.sibling_ptr;
  }
  if (!found_direct_predecessor) {
    parent_repair_reason_ = "chain-limit";
    ++stats_.parent_missing_left_repair_failed;
    co_return false;
  }
  if (co_await compare_record_key(predecessor_header.highest_key,
                                  Slice(left_lower_key)) != 0) {
    parent_repair_reason_ = "fence-mismatch";
    ++stats_.parent_missing_left_repair_failed;
    co_return false;
  }
  parent_repair_reason_ = "direct-predecessor";

  // Install the current post-split epoch of split.left directly. This both
  // repairs the previously missing parent separator and avoids publishing an
  // older tagged pointer that the original split would immediately replace.
  const SplitResult missing_link{
      split.lowest,
      predecessor_header.lowest_key,
      split.highest,
      deft_byte_child_addr_from_header(predecessor_addr, predecessor_header),
      split.left_addr,
      predecessor_addr,
      split.child_level,
      false};

  std::vector<PathFrame> repair_path = ancestors;
  repair_path.push_back(PathFrame{parent_addr, parent.hdr.level});
  if (split.child_level == 0) {
    ++stats_.leaf_parent_link_repairs;
  } else {
    ++stats_.internal_parent_link_repairs;
  }
  // Publishing a verified predecessor -> sibling edge is monotonic progress.
  // The outer retry charges this edge once; do not charge it a second time
  // while installing the helper publication itself.
  co_await insert_into_parent(std::move(repair_path), missing_link,
                              recovery_budget);
  ++stats_.parent_missing_left_repair_succeeded;
  co_return true;
}

task<DeftByteInternalPage>
DeftByteTree::read_internal_page_for_ownership_bypass(
    DeftAddr page_addr) {
  constexpr int kReadOnlySnapshotRetries = 8;
  for (int retry = 0; retry < kReadOnlySnapshotRetries; ++retry) {
    co_await read_page(page_addr, internal_buf0());
    const DeftByteInternalPage first = *internal_buf0();
    co_await read_page(page_addr, internal_buf1());
    const DeftByteInternalPage second = *internal_buf1();
    const uint8_t version =
        second.hdr.version & kDeftAddrClVerMask;
    if (std::memcmp(&first, &second, sizeof(first)) == 0 &&
        deft_byte_internal_page_consistent(second, version) &&
        deft_physical_page_identity(second.hdr.my_addr) ==
            deft_physical_page_identity(page_addr)) {
      co_return second;
    }
    co_await client_->rdma_ctx()->client()->yield();
  }
  throw std::runtime_error(
      "DeftByteTree: read-only ownership internal snapshot unstable");
}

task<DeftByteHeader>
DeftByteTree::read_child_header_for_ownership_bypass(
    DeftAddr page_addr) {
  constexpr int kReadOnlySnapshotRetries = 8;
  for (int retry = 0; retry < kReadOnlySnapshotRetries; ++retry) {
    co_await read_page(page_addr, leaf_buf0());
    const DeftByteHeader first = leaf_buf0()->hdr;
    co_await read_page(page_addr, leaf_buf1());
    const DeftByteHeader second = leaf_buf1()->hdr;
    if (std::memcmp(&first, &second, sizeof(first)) == 0 &&
        deft_physical_page_identity(second.my_addr) ==
            deft_physical_page_identity(page_addr)) {
      co_return second;
    }
    co_await client_->rdma_ctx()->client()->yield();
  }
  throw std::runtime_error(
      "DeftByteTree: read-only ownership child header unstable");
}

task<std::string> DeftByteTree::minimal_parent_failure_dump(
    const SplitResult& split, DeftAddr parent_addr) {
  const DeftAddr root = co_await read_u64(layout_.root_ptr_offset());
  std::ostringstream out;
  out << "{\"schema\":2,\"reason\":\"parent-repair-failed\""
      << ",\"root\":";
  append_addr_json(out, root);
  out << ",\"parent\":";
  append_addr_json(out, parent_addr);
  out << ",\"left\":";
  append_addr_json(out, split.left_addr);
  out << ",\"right\":";
  append_addr_json(out, split.right_addr);
  out << ",\"child_level\":"
      << static_cast<unsigned>(split.child_level)
      << ",\"repair_reason\":\"" << parent_repair_reason_ << "\""
      << ",\"repair_follows\":" << parent_repair_follows_
      << ",\"paired_root_retries\":"
      << current_parent_root_retries_ << '}';
  co_return out.str();
}

task<DeftParentEdgeProof> DeftByteTree::make_parent_edge_proof(
    const SplitResult& split) {
  co_return DeftParentEdgeProof{
      co_await read_u64(layout_.root_ptr_offset()),
      split.left_addr,
      split.right_addr,
      split.lowest,
      split.separator,
      split.highest};
}

task<DeftByteTree::ParentOwnershipPair>
DeftByteTree::locate_parent_ownership_pair_by_address_bypass(
    const SplitResult& split) {
  ++stats_.parent_authoritative_scans;
  ParentOwnershipPair result;
  if (split.lowest == kDeftNullRecordPtr ||
      split.separator == kDeftNullRecordPtr ||
      deft_physical_page_identity(split.left_addr) ==
          deft_physical_page_identity(split.right_addr)) {
    throw std::runtime_error(
        "DeftByteTree: paired ownership invalid split identity");
  }
  const std::string left_lower = co_await records_->read_key(split.lowest);
  const std::string right_lower =
      co_await records_->read_key(split.separator);
  if (compare_deft_keys(Slice(left_lower), Slice(right_lower)) >= 0) {
    throw std::runtime_error(
        "DeftByteTree: paired ownership invalid full-key order");
  }
  const uint8_t target_level =
      static_cast<uint8_t>(split.child_level + 1);
  const auto same_physical = [](DeftAddr lhs, DeftAddr rhs) noexcept {
    return deft_physical_page_identity(lhs) ==
           deft_physical_page_identity(rhs);
  };

  const DeftAddr root_begin =
      co_await read_u64(layout_.root_ptr_offset());
  result.root_before = root_begin;
  if (deft_addr_is_null(root_begin)) {
    throw std::runtime_error("DeftByteTree: paired ownership null root");
  }
  DeftAddr level_first = root_begin;
  std::unordered_set<DeftAddr> descent_visited;
  int descent_hops = 0;
  while (true) {
    if (++descent_hops > kMaxSearchPageHops ||
        !descent_visited.insert(
            deft_physical_page_identity(level_first)).second) {
      throw std::runtime_error(
          "DeftByteTree: paired ownership invalid root descent");
    }
    const DeftByteInternalPage page =
        co_await read_internal_page_for_ownership_bypass(level_first);
    if (page.hdr.level < target_level) {
      throw std::runtime_error(
          "DeftByteTree: paired ownership invalid descent page");
    }
    if (page.hdr.level == target_level) break;
    if (page.hdr.level == 0 || deft_addr_is_null(page.hdr.leftmost_ptr)) {
      throw std::runtime_error(
          "DeftByteTree: paired ownership incomplete descent");
    }
    level_first = page.hdr.leftmost_ptr;
  }

  std::unordered_set<DeftAddr> level_visited;
  size_t parent_page_budget = 0;
  const DeftRdmaCtx* const rdma = client_->rdma_ctx();
  for (uint32_t mem_id = 0; mem_id < rdma->num_memory_nodes(); ++mem_id) {
    const size_t pages = deft_parent_ownership_pages_in_region(
        rdma->remote_len(static_cast<uint8_t>(mem_id)), kPageSize);
    if (pages > std::numeric_limits<size_t>::max() - parent_page_budget) {
      parent_page_budget = std::numeric_limits<size_t>::max();
      break;
    }
    parent_page_budget += pages;
  }
  if (parent_page_budget == 0) {
    throw std::runtime_error(
        "DeftByteTree: paired ownership has no physical page budget");
  }
  const uint64_t ownership_progress_pages =
      parent_ownership_progress_pages();
  if (ownership_progress_pages != 0) {
    std::fprintf(
        stderr,
        "Deft parent ownership begin tree=%p target_level=%u "
        "root_raw=%lu page_budget=%zu left_raw=%lu right_raw=%lu\n",
        static_cast<void*>(this), static_cast<unsigned>(target_level),
        static_cast<unsigned long>(root_begin), parent_page_budget,
        static_cast<unsigned long>(split.left_addr),
        static_cast<unsigned long>(split.right_addr));
  }
  std::optional<std::string> previous_upper;
  bool first_parent = true;
  DeftAddr parent_addr = level_first;
  while (!deft_addr_is_null(parent_addr)) {
    const bool over_budget =
        ++result.parents_scanned > parent_page_budget;
    const bool repeated_parent =
        !level_visited.insert(
            deft_physical_page_identity(parent_addr)).second;
    if (over_budget || repeated_parent) {
      // The level walk is a read-only ownership proof.  A concurrent root
      // advance can legitimately replace the level while it is being
      // enumerated, so classify that observation before declaring the
      // sibling chain corrupt.  A stable root with the same incomplete walk
      // remains a hard failure and now carries enough physical identity to
      // diagnose the exact cycle/budget boundary.
      const DeftAddr root_end =
          co_await read_u64(layout_.root_ptr_offset());
      result.root_after = root_end;
      const DeftPairedRootAction action =
          deft_paired_root_action(root_begin, root_end, false);
      if (action == DeftPairedRootAction::RetryRootAdvanced) {
        result.retry_root_advanced = true;
        co_return result;
      }
      throw std::runtime_error(
          "DeftByteTree: paired ownership incomplete parent level reason=" +
          std::string(over_budget ? "budget" : "cycle") +
          " parents_scanned=" + std::to_string(result.parents_scanned) +
          " parent_raw=" + std::to_string(parent_addr) +
          " parent_physical=" +
          std::to_string(deft_physical_page_identity(parent_addr)) +
          " root_before_raw=" + std::to_string(root_begin) +
          " root_after_raw=" + std::to_string(root_end));
    }
    const DeftByteInternalPage parent =
        co_await read_internal_page_for_ownership_bypass(parent_addr);
    if (parent.hdr.level != target_level) {
      throw std::runtime_error(
          "DeftByteTree: paired ownership parent identity/level conflict");
    }

    std::optional<std::string> lower;
    std::optional<std::string> upper;
    if (parent.hdr.lowest_key != kDeftNullRecordPtr) {
      lower = co_await records_->read_key(parent.hdr.lowest_key);
    }
    if (parent.hdr.highest_key != kDeftNullRecordPtr) {
      upper = co_await records_->read_key(parent.hdr.highest_key);
    }
    if (first_parent) {
      if (lower.has_value()) {
        throw std::runtime_error(
            "DeftByteTree: paired ownership left edge is bounded");
      }
      first_parent = false;
    } else if (!previous_upper.has_value() || !lower.has_value() ||
               compare_deft_keys(Slice(*previous_upper), Slice(*lower)) != 0) {
      throw std::runtime_error(
          "DeftByteTree: paired ownership parent range discontinuity");
    }

    struct Slot {
      DeftAddr ptr = kNullAddr;
      std::optional<std::string> separator;
    };
    std::vector<Slot> slots;
    if (!deft_addr_is_null(parent.hdr.leftmost_ptr)) {
      slots.push_back(
          Slot{parent.hdr.leftmost_ptr, lower});
    }
    for (size_t i = 0; i < kInternalCardinality; ++i) {
      const DeftByteInternalEntry& entry = parent.records[i];
      if (entry.empty()) continue;
      slots.push_back(Slot{
          entry.ptr, co_await records_->read_key(entry.separator)});
    }
    std::vector<std::string> bounded_keys;
    for (const Slot& slot : slots) {
      if (!slot.separator.has_value()) continue;
      if ((lower.has_value() &&
           compare_deft_keys(Slice(*slot.separator), Slice(*lower)) < 0) ||
          (upper.has_value() &&
           compare_deft_keys(Slice(*slot.separator), Slice(*upper)) >= 0)) {
        throw std::runtime_error(
            "DeftByteTree: paired ownership separator outside parent range");
      }
      bounded_keys.push_back(*slot.separator);
    }
    auto local_perf_2 = client_->rdma_ctx()->perf.Start(dmindex::perf::Metric::SortMerge);
    std::sort(bounded_keys.begin(), bounded_keys.end(),
              [](const std::string& lhs, const std::string& rhs) {
                return compare_deft_keys(Slice(lhs), Slice(rhs)) < 0;
              });
    client_->rdma_ctx()->perf.Stop(local_perf_2);
    for (size_t i = 1; i < bounded_keys.size(); ++i) {
      if (compare_deft_keys(Slice(bounded_keys[i - 1]),
                            Slice(bounded_keys[i])) == 0) {
        throw std::runtime_error(
            "DeftByteTree: paired ownership duplicate full separator");
      }
    }

    const auto remember = [&](ParentOwnership& ownership,
                              const Slot& slot) {
      ++ownership.owner_count;
      if (ownership.owner_count != 1) return;
      ownership.parent_addr =
          deft_byte_child_addr_from_header(parent_addr, parent.hdr);
      ownership.observed_ptr = slot.ptr;
      ownership.separator_key = slot.separator.value_or(std::string());
    };
    for (const Slot& slot : slots) {
      const bool eq_left = same_physical(slot.ptr, split.left_addr);
      const bool eq_right = same_physical(slot.ptr, split.right_addr);
      if (eq_left) remember(result.left, slot);
      if (eq_right) remember(result.right, slot);
      if (slot.separator.has_value() &&
          compare_deft_keys(Slice(*slot.separator), Slice(left_lower)) == 0 &&
          !eq_left) {
        throw std::runtime_error(
            "DeftByteTree: paired ownership left separator address conflict");
      }
      if (slot.separator.has_value() &&
          compare_deft_keys(Slice(*slot.separator), Slice(right_lower)) == 0 &&
          !eq_right) {
        throw std::runtime_error(
            "DeftByteTree: paired ownership right separator address conflict");
      }
    }
    if (ownership_progress_pages != 0 &&
        result.parents_scanned % ownership_progress_pages == 0) {
      std::fprintf(
          stderr,
          "Deft parent ownership progress tree=%p target_level=%u "
          "parents_scanned=%zu page_budget=%zu parent_raw=%lu "
          "parent_physical=%lu sibling_raw=%lu slots=%zu "
          "left_owners=%zu right_owners=%zu root_raw=%lu\n",
          static_cast<void*>(this), static_cast<unsigned>(target_level),
          result.parents_scanned, parent_page_budget,
          static_cast<unsigned long>(parent_addr),
          static_cast<unsigned long>(
              deft_physical_page_identity(parent_addr)),
          static_cast<unsigned long>(parent.hdr.sibling_ptr), slots.size(),
          result.left.owner_count, result.right.owner_count,
          static_cast<unsigned long>(root_begin));
    }
    previous_upper = upper;
    parent_addr = parent.hdr.sibling_ptr;
    if (deft_addr_is_null(parent_addr) && upper.has_value()) {
      throw std::runtime_error(
          "DeftByteTree: paired ownership right edge remains bounded");
    }
  }

  const DeftAddr root_end = co_await read_u64(layout_.root_ptr_offset());
  result.root_after = root_end;
  const DeftPairedRootAction root_action =
      deft_paired_root_action(root_begin, root_end, true);
  if (root_action == DeftPairedRootAction::RetryRootAdvanced) {
    result.retry_root_advanced = true;
    co_return result;
  }
  if (root_action == DeftPairedRootAction::HardFailure) {
    throw std::runtime_error(
        "DeftByteTree: paired ownership root ABA/tag conflict");
  }
  if (result.left.owner_count != 1 || result.right.owner_count != 1) {
    throw std::runtime_error(
        "DeftByteTree: paired ownership owner cardinality conflict left=" +
        std::to_string(result.left.owner_count) + " right=" +
        std::to_string(result.right.owner_count));
  }

  const auto validate_child = [&](ParentOwnership& ownership,
                                  DeftAddr child_addr,
                                  const std::string& expected_lowest)
      -> task<> {
    const DeftByteHeader child =
        co_await read_child_header_for_ownership_bypass(child_addr);
    if (child.level != split.child_level ||
        child.lowest_key == kDeftNullRecordPtr) {
      throw std::runtime_error(
          "DeftByteTree: paired ownership child identity/level conflict");
    }
    const DeftAddr current_child =
        deft_byte_child_addr_from_header(child_addr, child);
    const std::string child_lowest_key =
        co_await records_->read_key(child.lowest_key);
    ownership.child_level = child.level;
    ownership.stable = true;
    if (!deft_authoritative_pointer_current(
            ownership.observed_ptr, current_child)) {
      ++result.tag_mismatches;
    }
    if (compare_deft_keys(Slice(ownership.separator_key),
                          Slice(expected_lowest)) != 0 ||
        compare_deft_keys(Slice(child_lowest_key),
                          Slice(expected_lowest)) != 0) {
      throw std::runtime_error(
          "DeftByteTree: paired ownership full fence conflict");
    }
    co_return;
  };
  co_await validate_child(result.left, split.left_addr, left_lower);
  co_await validate_child(result.right, split.right_addr, right_lower);
  stats_.parent_monotonic_tag_mismatches += result.tag_mismatches;
  result.enumeration_complete = true;
  co_return result;
}

task<> DeftByteTree::insert_into_parent(std::vector<PathFrame> path,
                                        SplitResult split,
                                        int recovery_budget) {
  if (recovery_budget <= 0) {
    throw std::runtime_error(
        "DeftByteTree: parent recovery exhausted reason=" +
        std::string(parent_recovery_reason_) +
        " child_level=" + std::to_string(split.child_level) +
        " left=" + std::to_string(deft_addr_offset(split.left_addr)) +
        " right=" + std::to_string(deft_addr_offset(split.right_addr)) +
        " repair_reason=" + std::string(parent_repair_reason_) +
        " repair_follows=" + std::to_string(parent_repair_follows_) +
        " repair_start=" +
        std::to_string(deft_addr_offset(parent_repair_start_)) +
        " repair_last=" +
        std::to_string(deft_addr_offset(parent_repair_last_)) +
        " repair_sibling=" +
        std::to_string(deft_addr_offset(parent_repair_sibling_)) +
        " repair_target=" +
        std::to_string(deft_addr_offset(parent_repair_target_)) +
        " paired_root_retries=" +
        std::to_string(current_parent_root_retries_) +
        " last_root_before_raw=" +
        std::to_string(last_parent_root_before_) +
        " last_root_after_raw=" +
        std::to_string(last_parent_root_after_));
  }
  if (split.split_root) {
    if (co_await create_new_root(split)) {
      ++stats_.parent_return_root_created;
      note_parent_return("root-created", true, true);
      co_return;
    }
    ++stats_.root_cas_recoveries;
    split.split_root = false;
  }

  const uint8_t parent_level = static_cast<uint8_t>(split.child_level + 1);
  int parent_pos = -1;
  for (int i = static_cast<int>(path.size()) - 1; i >= 0; --i) {
    if (path[static_cast<size_t>(i)].level == parent_level) {
      parent_pos = i;
      break;
    }
  }
  if (parent_pos < 0) {
    ++stats_.parent_recoveries;
    parent_recovery_reason_ = "missing-parent-level";
    path = co_await recover_parent_path(split);
    if (path.empty()) {
      throw std::runtime_error("DeftByteTree: parent path recovery failed");
    }
    co_await insert_into_parent(std::move(path), split, recovery_budget - 1);
    co_return;
  }

  DeftAddr parent_addr = path[static_cast<size_t>(parent_pos)].addr;
  path.resize(static_cast<size_t>(parent_pos));
  const std::string separator_key =
      co_await records_->read_key(split.separator);

  while (!deft_addr_is_null(parent_addr)) {
    co_await acquire_page_lock_and_read(parent_addr, LockMode::Exclusive,
                                        internal_buf0());
    DeftByteInternalPage old_parent = *internal_buf0();
    if (old_parent.hdr.level != parent_level) {
      co_await release_page_lock(parent_addr, LockMode::Exclusive);
      ++stats_.parent_recoveries;
      parent_recovery_reason_ = "parent-level-mismatch";
      auto recovered = co_await recover_parent_path(split);
      co_await insert_into_parent(std::move(recovered), split,
                                  recovery_budget - 1);
      co_return;
    }
    if ((old_parent.hdr.version & kDeftAddrClVerMask) !=
        deft_addr_node_version(parent_addr)) {
      // The page is protected by its X latch and remote pages are never
      // reclaimed or reused. A stale tagged parent pointer can therefore be
      // rebased to the coherent newer image at the same physical address.
      // Restarting from root here can repeatedly rediscover the same
      // unpublished parent epoch and exhaust recovery without making progress.
      parent_addr =
          deft_byte_child_addr_from_header(parent_addr, old_parent.hdr);
    }

    if (old_parent.hdr.highest_key != kDeftNullRecordPtr &&
        co_await compare_record_key(old_parent.hdr.highest_key,
                                    Slice(separator_key)) <= 0) {
      const DeftAddr sibling = old_parent.hdr.sibling_ptr;
      co_await release_page_lock(parent_addr, LockMode::Exclusive);
      if (deft_addr_is_null(sibling)) {
        ++stats_.parent_recoveries;
        parent_recovery_reason_ = "right-range-without-sibling";
        auto recovered = co_await recover_parent_path(split);
        co_await insert_into_parent(std::move(recovered), split,
                                    recovery_budget - 1);
        co_return;
      }
      ++stats_.parent_sibling_follows;
      parent_addr = sibling;
      continue;
    }
    if (old_parent.hdr.lowest_key != kDeftNullRecordPtr &&
        co_await compare_record_key(old_parent.hdr.lowest_key,
                                    Slice(separator_key)) > 0) {
      co_await release_page_lock(parent_addr, LockMode::Exclusive);
      ++stats_.parent_recoveries;
      parent_recovery_reason_ = "left-of-parent-range";
      auto recovered = co_await recover_parent_path(split);
      co_await insert_into_parent(std::move(recovered), split,
                                  recovery_budget - 1);
      co_return;
    }

    // A child split changes the old left page's node version.  Publish that
    // tagged pointer before making the right separator visible, otherwise
    // lock-free OPDV readers would keep descending with the stale version.
    DeftAddr* left_slot = nullptr;
    if (deft_addr_offset(old_parent.hdr.leftmost_ptr) ==
        deft_addr_offset(split.left_addr)) {
      left_slot = &old_parent.hdr.leftmost_ptr;
    } else {
      for (auto& record : old_parent.records) {
        if (!record.empty() &&
            deft_addr_offset(record.ptr) == deft_addr_offset(split.left_addr)) {
          left_slot = &record.ptr;
          break;
        }
      }
    }
    bool right_child_already_published =
        deft_addr_offset(old_parent.hdr.leftmost_ptr) ==
        deft_addr_offset(split.right_addr);
    if (!right_child_already_published) {
      for (const auto& record : old_parent.records) {
        if (!record.empty() &&
            deft_addr_offset(record.ptr) ==
                deft_addr_offset(split.right_addr)) {
          right_child_already_published = true;
          break;
        }
      }
    }
    if (left_slot != nullptr) {
      ++stats_.parent_left_slot_present;
    } else {
      ++stats_.parent_left_slot_missing;
    }
    if (right_child_already_published) {
      ++stats_.parent_right_child_published;
    } else {
      ++stats_.parent_right_child_missing;
    }
    const DeftParentLinkAction parent_link_action =
        deft_parent_link_action(left_slot != nullptr,
                                right_child_already_published);
    if (parent_link_action ==
        DeftParentLinkAction::CompletePublishedRight) {
      // Parent publication is idempotent. Another helper can complete the
      // right separator while this coroutine is recovering the same split.
      // This is complete only while the parent still owns the left split
      // output. A visible right child with no left slot is an orphan-chain
      // recovery case, not a successful idempotent return.
      if (left_slot == nullptr) {
        co_await release_page_lock(parent_addr, LockMode::Exclusive);
        throw std::logic_error(
            "DeftByteTree: parent-link decision lost left slot");
      }
      const size_t left_offset =
          checked_page_offset(&old_parent, left_slot, sizeof(*left_slot));
      uint64_t left_expected = *left_slot;
      const DeftAddr left_desired =
          left_slot == &old_parent.hdr.leftmost_ptr
              ? deft_addr_child_ptr(split.left_addr)
              : deft_addr_replace_child_ptr(*left_slot, split.left_addr);
      const bool left_publication_needed = left_expected != left_desired;
      const bool updated = co_await client_->rdma_ctx()->cas(
          deft_addr_offset(parent_addr) + left_offset, left_expected,
          left_desired, DeftRdmaPurpose::Publish);
      if (!updated &&
          deft_addr_offset(left_expected) !=
              deft_addr_offset(left_desired)) {
        co_await release_page_lock(parent_addr, LockMode::Exclusive);
        ++stats_.parent_recoveries;
        parent_recovery_reason_ = "duplicate-right-left-publish-race";
        auto recovered = co_await recover_parent_path(split);
        co_await insert_into_parent(std::move(recovered), split,
                                    recovery_budget - 1);
        co_return;
      }
      const bool left_publication_progress =
          updated && left_publication_needed;
      if (index_cache_ != nullptr) (void)client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(parent_addr); });
      co_await release_page_lock(parent_addr, LockMode::Exclusive);
      ++stats_.parent_return_right_existing_left_present;
      note_parent_return("right-existing-left-present", true,
                         left_publication_progress);
      co_return;
    }
    if (parent_link_action == DeftParentLinkAction::RepairMissingLeft) {
      if (left_slot != nullptr) {
        co_await release_page_lock(parent_addr, LockMode::Exclusive);
        throw std::logic_error(
            "DeftByteTree: parent-link repair retained left slot");
      }
      co_await release_page_lock(parent_addr, LockMode::Exclusive);
      if (right_child_already_published) {
        const ParentOwnershipPair ownership =
            co_await locate_parent_ownership_pair_by_address_bypass(split);
        if (ownership.retry_root_advanced) {
          for (const DeftAddr prior : parent_root_retry_history_) {
            if (deft_physical_page_identity(prior) ==
                deft_physical_page_identity(ownership.root_after)) {
              ++stats_.parent_authoritative_conflicts;
              throw std::runtime_error(
                  "DeftByteTree: paired ownership root ABA/address reuse");
            }
          }
          parent_root_retry_history_.push_back(ownership.root_before);
          ++stats_.parent_paired_root_retries;
          ++current_parent_root_retries_;
          last_parent_root_before_ = ownership.root_before;
          last_parent_root_after_ = ownership.root_after;
          std::fprintf(stderr,
                       "Deft paired root retry count=%lu before_raw=%lu "
                       "after_raw=%lu\n",
                       static_cast<unsigned long>(current_parent_root_retries_),
                       static_cast<unsigned long>(ownership.root_before),
                       static_cast<unsigned long>(ownership.root_after));
          parent_recovery_reason_ = "paired-root-advanced";
          auto recovered = co_await recover_parent_path(split);
          co_await insert_into_parent(std::move(recovered), split,
                                      recovery_budget - 1);
          co_return;
        }
        const bool physical_and_fences_valid =
            ownership.left.stable && ownership.right.stable &&
            ownership.left.child_level == split.child_level &&
            ownership.right.child_level == split.child_level;
        if (deft_read_only_monotonic_completion(
                ownership.left.owner_count, ownership.right.owner_count,
                physical_and_fences_valid,
                ownership.enumeration_complete)) {
          if (index_cache_ != nullptr) {
            (void)client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(ownership.left.parent_addr); });
            (void)client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(ownership.right.parent_addr); });
          }
          ++stats_.parent_cross_parent_owned_completions;
          if (current_parent_root_retries_ != 0) {
            std::fprintf(stderr,
                         "Deft paired root stable retries=%lu root_raw=%lu\n",
                         static_cast<unsigned long>(
                             current_parent_root_retries_),
                         static_cast<unsigned long>(ownership.root_after));
            current_parent_root_retries_ = 0;
          }
          note_parent_return("cross-parent-monotonic-owned-pair", true,
                             false);
          co_return;
        }
        ++stats_.parent_authoritative_conflicts;
        throw std::runtime_error(
            "DeftByteTree: monotonic ownership conflict left_owners=" +
            std::to_string(ownership.left.owner_count) +
            " right_owners=" +
            std::to_string(ownership.right.owner_count) +
            " left_stable=" +
            std::to_string(ownership.left.stable ? 1 : 0) +
            " right_stable=" +
            std::to_string(ownership.right.stable ? 1 : 0) +
            " enumeration_complete=" +
            std::to_string(ownership.enumeration_complete ? 1 : 0));
      }
      ++stats_.parent_recoveries;
      if (co_await repair_missing_left_child_from_parent(
              path, parent_addr, old_parent, split, recovery_budget)) {
        parent_recovery_reason_ = "repaired-missing-left-child";
        auto recovered = co_await recover_parent_path(split);
        co_await insert_into_parent(std::move(recovered), split,
                                    recovery_budget - 1);
        co_return;
      }
      if (parent_repair_reason_ == std::string_view("chain-limit") &&
          parent_ownership_dump_.empty()) {
        try {
          parent_ownership_dump_ =
              co_await minimal_parent_failure_dump(split, parent_addr);
        } catch (const std::exception& error) {
          parent_ownership_dump_ =
              "{\"schema\":1,\"status\":\"ERROR\",\"what\":\"" +
              json_escape(error.what()) + "\"}";
        }
        std::fprintf(stderr, "Deft parent ownership dump %s\n",
                     parent_ownership_dump_.c_str());
      }
      parent_recovery_reason_ = "missing-left-child-unrepaired";
      auto recovered = co_await recover_parent_path(split);
      co_await insert_into_parent(std::move(recovered), split,
                                  recovery_budget - 1);
      co_return;
    }
    const size_t left_offset =
        checked_page_offset(&old_parent, left_slot, sizeof(*left_slot));
    uint64_t left_expected = *left_slot;
    const DeftAddr left_desired =
        left_slot == &old_parent.hdr.leftmost_ptr
            ? deft_addr_child_ptr(split.left_addr)
            : deft_addr_replace_child_ptr(*left_slot, split.left_addr);
    if (!co_await client_->rdma_ctx()->cas(
            deft_addr_offset(parent_addr) + left_offset, left_expected,
            left_desired, DeftRdmaPurpose::Publish)) {
      // A concurrent helper may already have published this split, or even a
      // later OPDV epoch of the same physical child. Treat that state as
      // success and retain the newer tagged pointer. Replaying left_desired
      // would otherwise regress the child version; restarting from root would
      // repeatedly rediscover the same already-completed publication.
      if (deft_addr_offset(left_expected) !=
          deft_addr_offset(left_desired)) {
        co_await release_page_lock(parent_addr, LockMode::Exclusive);
        ++stats_.parent_recoveries;
        parent_recovery_reason_ = "left-child-publish-race";
        auto recovered = co_await recover_parent_path(split);
        co_await insert_into_parent(std::move(recovered), split,
                                    recovery_budget - 1);
        co_return;
      }
      *left_slot = left_expected;
    } else {
      *left_slot = left_desired;
    }
    if (index_cache_ != nullptr) (void)client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(parent_addr); });

    auto entries = co_await page_ops_.materialize_internal(old_parent);
    for (auto& entry : entries) {
      if (compare_deft_keys(Slice(entry.separator),
                            Slice(separator_key)) == 0) {
        DeftByteInternalEntry* slot = nullptr;
        for (auto& record : old_parent.records) {
          if (!record.empty() && record.separator == entry.entry.separator) {
            slot = &record;
            break;
          }
        }
        if (slot == nullptr) {
          co_await release_page_lock(parent_addr, LockMode::Exclusive);
          throw std::runtime_error(
              "DeftByteTree: duplicate separator slot disappeared");
        }
        const size_t ptr_offset = checked_page_offset(
            &old_parent, &slot->ptr, sizeof(slot->ptr));
        uint64_t expected = slot->ptr;
        const DeftAddr desired =
            deft_addr_replace_child_ptr(slot->ptr, split.right_addr);
        const bool publication_needed = expected != desired;
        const bool updated = co_await client_->rdma_ctx()->cas(
            deft_addr_offset(parent_addr) + ptr_offset, expected, desired,
            DeftRdmaPurpose::Publish);
        co_await release_page_lock(parent_addr, LockMode::Exclusive);
        if (updated ||
            deft_addr_offset(expected) == deft_addr_offset(desired)) {
          ++stats_.parent_return_duplicate_separator;
          note_parent_return("duplicate-separator", true,
                             updated && publication_needed);
          co_return;
        }
        ++stats_.parent_recoveries;
        parent_recovery_reason_ = "duplicate-separator-publish-race";
        auto recovered = co_await recover_parent_path(split);
        co_await insert_into_parent(std::move(recovered), split,
                                    recovery_budget - 1);
        co_return;
      }
    }
    entries.push_back(DeftMaterializedInternalEntry{
        DeftByteInternalEntry{split.right_addr, split.separator},
        separator_key});
    auto local_perf_3 = client_->rdma_ctx()->perf.Start(dmindex::perf::Metric::SortMerge);
    std::sort(entries.begin(), entries.end(),
              [](const auto& lhs, const auto& rhs) {
                return compare_deft_keys(Slice(lhs.separator),
                                         Slice(rhs.separator)) < 0;
              });
    client_->rdma_ctx()->perf.Stop(local_perf_3);

    if (entries.size() <= kInternalCardinality) {
      DeftByteInternalEntry* empty = nullptr;
      for (auto& record : old_parent.records) {
        if (record.empty()) {
          empty = &record;
          break;
        }
      }
      if (empty == nullptr) {
        co_await release_page_lock(parent_addr, LockMode::Exclusive);
        throw std::runtime_error("DeftByteTree: internal count/slot mismatch");
      }
      empty->separator = split.separator;
      const size_t separator_offset = checked_page_offset(
          &old_parent, &empty->separator, sizeof(empty->separator));
      auto* registered_separator = reinterpret_cast<DeftRecordPtr*>(
          reinterpret_cast<char*>(internal_buf0()) + separator_offset);
      *registered_separator = empty->separator;
      client_->rdma_ctx()->write_no_wait(
          deft_addr_offset(parent_addr) + separator_offset,
          registered_separator, sizeof(*registered_separator),
          DeftRdmaPurpose::Page);

      const size_t ptr_offset =
          checked_page_offset(&old_parent, &empty->ptr, sizeof(empty->ptr));
      uint64_t expected = empty->ptr;
      const DeftAddr desired =
          deft_addr_replace_child_ptr(empty->ptr, split.right_addr);
      const bool publication_needed = expected != desired;
      const bool published = co_await client_->rdma_ctx()->cas(
          deft_addr_offset(parent_addr) + ptr_offset, expected, desired,
          DeftRdmaPurpose::Publish);
      co_await release_page_lock(parent_addr, LockMode::Exclusive);
      if (published ||
          deft_addr_offset(expected) == deft_addr_offset(desired)) {
        ++stats_.parent_return_new_separator;
        note_parent_return("new-separator", true,
                           published && publication_needed);
        co_return;
      }
      ++stats_.parent_recoveries;
      parent_recovery_reason_ = "new-separator-publish-race";
      auto recovered = co_await recover_parent_path(split);
      co_await insert_into_parent(std::move(recovered), split,
                                  recovery_budget - 1);
      co_return;
    }

    SplitResult parent_split = co_await split_internal(
        parent_addr, old_parent, std::move(entries));
    parent_recovery_reason_ = "recursive-parent-split";
    co_await insert_into_parent(std::move(path), parent_split,
                                recovery_budget - 1);
    co_return;
  }

  throw std::runtime_error("DeftByteTree: parent sibling chain ended");
}

task<> DeftByteTree::put(Slice key, Slice value) {
  const uint64_t hash = hash_deft_key(key);
  DeftValue new_payload = kDeftValueNull;
  uint64_t key_or_hash = hash;
  // A cached level-1 entry is a routing hint, not proof that its copied
  // parent still owns the leaf.  OPDV makes that hint sufficient for a
  // non-structural upsert: the remote leaf read must match the VC carried by
  // the cached child pointer before the entry CAS can linearize the update.
  //
  // Once the leaf has no empty slot, however, this operation may split it and
  // publish a separator into its current parent.  From that point onward,
  // rebuild the path from the authoritative remote root and never return to
  // the cache during this put.  This keeps the common upsert fast path while
  // preventing a stale cached parent from entering SMO recovery.
  bool structural_path = false;
  const char* last_retry_reason = "none";
  DeftAddr last_retry_leaf = kNullAddr;
  uint64_t shared_epoch_retries = 0;
  uint64_t shared_range_retries = 0;
  uint64_t shared_update_cas_retries = 0;
  uint64_t installing_retries = 0;
  uint64_t shared_insert_cas_retries = 0;
  uint64_t pending_right_link_retries = 0;
  uint64_t pending_parent_link_retries = 0;
  uint64_t pending_parent_helper_progress_or_completion = 0;
  uint64_t pending_parent_helper_no_progress = 0;
  std::optional<DeftParentEdgeProof> local_parent_edge_proof;
  uint64_t exclusive_epoch_retries = 0;
  uint64_t exclusive_range_retries = 0;
  uint64_t exclusive_update_cas_retries = 0;
  uint64_t exclusive_insert_cas_retries = 0;
  if (inline_fixed_kv_) {
    if (key.len != sizeof(uint64_t) || value.len != sizeof(uint64_t)) {
      throw std::invalid_argument(
          "DeftByteTree: inline codec requires an exact 8B key/value");
    }
    std::memcpy(&key_or_hash, key.data, sizeof(key_or_hash));
    std::memcpy(&new_payload, value.data, sizeof(new_payload));
    new_payload = normalize_leaf_value(new_payload);
  } else {
    new_payload = co_await records_->write(key, value);
  }
  for (int retry = 0; retry < kMaxRetries; ++retry) {
    const SearchCachePolicy cache_policy =
        structural_path ? SearchCachePolicy::Bypass
                        : SearchCachePolicy::Full;
    SearchResult target = co_await search_leaf(key, cache_policy);
    if (target.leaf == nullptr) {
      throw std::runtime_error("DeftByteTree: put search found no leaf");
    }
    co_await acquire_page_lock_and_read(target.leaf_addr, LockMode::Shared,
                                        leaf_buf0());
    if ((leaf_buf0()->hdr.version & kDeftAddrClVerMask) !=
            deft_addr_node_version(target.leaf_addr) ||
        !deft_byte_leaf_bucket_pair_consistent(*leaf_buf0(), hash,
                                               leaf_buf0()->hdr.version)) {
      last_retry_reason = "shared-leaf-epoch";
      last_retry_leaf = target.leaf_addr;
      ++shared_epoch_retries;
      co_await release_page_lock(target.leaf_addr, LockMode::Shared);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }

    DeftByteLeafProbe probe =
        co_await page_ops_.probe_leaf(*leaf_buf0(), key, true, false);
    if (!probe.in_range) {
      last_retry_reason = "shared-leaf-range";
      last_retry_leaf = target.leaf_addr;
      ++shared_range_retries;
      co_await release_page_lock(target.leaf_addr, LockMode::Shared);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }
    if (DeftByteLeafEntry* existing = probe.entry) {
      const LeafValue desired(static_cast<uint8_t>(existing->record.cl_ver),
                              new_payload);
      if (co_await cas_leaf_record_and_unlock(
              target.leaf_addr, leaf_buf0(), existing, desired,
              LockMode::Shared)) {
        co_return;
      }
      last_retry_reason = "shared-update-cas";
      last_retry_leaf = target.leaf_addr;
      ++shared_update_cas_retries;
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }
    if (byte_bucket_has_installing(*leaf_buf0(), hash)) {
      last_retry_reason = "leaf-installing";
      last_retry_leaf = target.leaf_addr;
      ++installing_retries;
      co_await release_page_lock(target.leaf_addr, LockMode::Shared);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }
    if (DeftByteLeafEntry* empty =
            find_deft_byte_leaf_empty(*leaf_buf0(), hash)) {
      if (co_await install_leaf_entry_and_unlock(
              target.leaf_addr, leaf_buf0(), empty, key_or_hash, new_payload,
              LockMode::Shared)) {
        co_return;
      }
      last_retry_reason = "shared-insert-cas";
      last_retry_leaf = target.leaf_addr;
      ++shared_insert_cas_retries;
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }

    // Only the structural path upgrades to an exclusive page latch.  Release
    // the shared ticket before taking X, then recheck because another writer
    // may have installed a key or split this page in the gap.
    co_await release_page_lock(target.leaf_addr, LockMode::Shared);

    if (!structural_path) {
      // The cache-established leaf remains safe for the entry-level CASes
      // above, but its PathFrame may name a parent that has since split.
      // Re-enter through the remote root before inspecting or publishing any
      // parent link.  No additional data write is introduced; only an SMO
      // candidate pays the authoritative path reads.
      structural_path = true;
      last_retry_reason = "structural-path-refresh";
      last_retry_leaf = target.leaf_addr;
      continue;
    }

    // A B-link sibling is visible before its parent separator. Letting that
    // sibling split again creates an orphan chain whose parent publications
    // can overtake each other. Repair the predecessor -> current edge first.
    // This must run without a leaf latch: parent SMO takes locks top-down, so
    // acquiring a parent latch while holding leaf X would invert the order.
    if (target.leaf_right_link_source_valid) {
      last_retry_reason = "pending-right-link";
      last_retry_leaf = target.leaf_addr;
      ++pending_right_link_retries;
      const SplitResult pending{
          leaf_buf0()->hdr.lowest_key,
          target.leaf_right_link_source_lowest,
          target.leaf_right_link_source_highest,
          target.leaf_right_link_source_addr,
          target.leaf_addr,
          target.leaf_right_link_source_addr,
          0,
          false};
      const DeftParentEdgeProof proof =
          co_await make_parent_edge_proof(pending);
      const bool already_proven =
          (local_parent_edge_proof.has_value() &&
           local_parent_edge_proof->same_as(proof)) ||
          (parent_edge_proof_cache_ != nullptr &&
           parent_edge_proof_cache_->contains(proof));
      if (!already_proven) {
        const uint64_t completion_before =
            stats_.parent_insert_completion_events;
        const uint64_t progress_before =
            stats_.parent_publication_progress_events;
        co_await insert_into_parent(target.path, pending);
        const bool completed_or_progressed =
            stats_.parent_insert_completion_events > completion_before ||
            stats_.parent_publication_progress_events > progress_before;
        if (!completed_or_progressed) {
          throw std::runtime_error(
              "DeftByteTree: pending right-link helper returned without "
              "completion or publication progress");
        }
        DeftParentEdgeProof completed = proof;
        completed.root_raw = co_await read_u64(layout_.root_ptr_offset());
        if (completed.root_raw == proof.root_raw) {
          local_parent_edge_proof = completed;
          if (parent_edge_proof_cache_ != nullptr) {
            (void)parent_edge_proof_cache_->record(completed);
          }
        }
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
    }

    // The old left page is also rewritten before its parent pointer receives
    // the new OPDV epoch. Publish that pending edge before another split of
    // the same page. parent_owns_child() takes the parent latch, hence this
    // check deliberately remains between the leaf S unlock and leaf X lock.
    const DeftByteHeader pending_leaf_header = leaf_buf0()->hdr;
    if (pending_leaf_header.is_root == 0 &&
        !deft_addr_is_null(pending_leaf_header.sibling_ptr) &&
        pending_leaf_header.highest_key != kDeftNullRecordPtr) {
      // parent_owns_child() reuses page buffer 0 for the parent snapshot.
      // Preserve all leaf metadata before that call.
      const SplitResult pending{
          pending_leaf_header.highest_key,
          pending_leaf_header.lowest_key,
          pending_leaf_header.highest_key,
          target.leaf_addr,
          pending_leaf_header.sibling_ptr,
          target.leaf_addr,
          0,
          false};
      const DeftParentEdgeProof proof =
          co_await make_parent_edge_proof(pending);
      const bool already_proven =
          (local_parent_edge_proof.has_value() &&
           local_parent_edge_proof->same_as(proof)) ||
          (parent_edge_proof_cache_ != nullptr &&
           parent_edge_proof_cache_->contains(proof));
      if (!already_proven &&
          !(co_await parent_owns_child(target.path, target.leaf_addr))) {
        last_retry_reason = "pending-parent-link";
        last_retry_leaf = target.leaf_addr;
        ++pending_parent_link_retries;
        const uint64_t parent_completion_before =
            stats_.parent_insert_completion_events;
        const uint64_t parent_progress_before =
            stats_.parent_publication_progress_events;
        co_await insert_into_parent(target.path, pending);
        if (stats_.parent_insert_completion_events >
                parent_completion_before ||
            stats_.parent_publication_progress_events >
                parent_progress_before) {
          ++pending_parent_helper_progress_or_completion;
        } else {
          ++pending_parent_helper_no_progress;
          throw std::runtime_error(
              "DeftByteTree: pending parent-link helper returned without "
              "completion or publication progress");
        }
        DeftParentEdgeProof completed = proof;
        completed.root_raw = co_await read_u64(layout_.root_ptr_offset());
        if (completed.root_raw == proof.root_raw) {
          local_parent_edge_proof = completed;
          if (parent_edge_proof_cache_ != nullptr) {
            (void)parent_edge_proof_cache_->record(completed);
          }
        }
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
    }

    co_await acquire_page_lock_and_read(target.leaf_addr, LockMode::Exclusive,
                                        leaf_buf0());
    if ((leaf_buf0()->hdr.version & kDeftAddrClVerMask) !=
        deft_addr_node_version(target.leaf_addr)) {
      last_retry_reason = "exclusive-leaf-epoch";
      last_retry_leaf = target.leaf_addr;
      ++exclusive_epoch_retries;
      co_await release_page_lock(target.leaf_addr, LockMode::Exclusive);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }
    probe = co_await page_ops_.probe_leaf(*leaf_buf0(), key, true, false);
    if (!probe.in_range) {
      last_retry_reason = "exclusive-leaf-range";
      last_retry_leaf = target.leaf_addr;
      ++exclusive_range_retries;
      co_await release_page_lock(target.leaf_addr, LockMode::Exclusive);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }
    if (DeftByteLeafEntry* existing = probe.entry) {
      const LeafValue desired(static_cast<uint8_t>(existing->record.cl_ver),
                              new_payload);
      if (co_await cas_leaf_record_and_unlock(
              target.leaf_addr, leaf_buf0(), existing, desired,
              LockMode::Exclusive)) {
        co_return;
      }
      last_retry_reason = "exclusive-update-cas";
      last_retry_leaf = target.leaf_addr;
      ++exclusive_update_cas_retries;
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }
    if (DeftByteLeafEntry* empty =
            find_deft_byte_leaf_empty(*leaf_buf0(), hash)) {
      if (co_await install_leaf_entry_and_unlock(
              target.leaf_addr, leaf_buf0(), empty, key_or_hash, new_payload,
              LockMode::Exclusive)) {
        co_return;
      }
      last_retry_reason = "exclusive-insert-cas";
      last_retry_leaf = target.leaf_addr;
      ++exclusive_insert_cas_retries;
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }

    const DeftByteLeafPage old_leaf = *leaf_buf0();
    SplitResult split = co_await split_leaf(
        target.leaf_addr, old_leaf, target.path, new_payload, key);
    co_await insert_into_parent(std::move(target.path), split);
    co_return;
  }
  throw std::runtime_error(
      "DeftByteTree: put retry limit exceeded reason=" +
      std::string(last_retry_reason) +
      " leaf=" + std::to_string(deft_addr_offset(last_retry_leaf)) +
      " leaf_mem_id=" +
      std::to_string(deft_addr_mem_id(last_retry_leaf)) +
      " shared_epoch=" + std::to_string(shared_epoch_retries) +
      " shared_range=" + std::to_string(shared_range_retries) +
      " shared_update_cas=" +
      std::to_string(shared_update_cas_retries) +
      " installing=" + std::to_string(installing_retries) +
      " shared_insert_cas=" +
      std::to_string(shared_insert_cas_retries) +
      " pending_right_link=" +
      std::to_string(pending_right_link_retries) +
      " pending_parent_link=" +
      std::to_string(pending_parent_link_retries) +
      " pending_parent_helper_progress_or_completion=" +
      std::to_string(pending_parent_helper_progress_or_completion) +
      " pending_parent_helper_no_progress=" +
      std::to_string(pending_parent_helper_no_progress) +
      " parent_owns_child_checks=" +
      std::to_string(stats_.parent_owns_child_checks) +
      " parent_owns_child_true=" +
      std::to_string(stats_.parent_owns_child_true) +
      " parent_owns_child_false=" +
      std::to_string(stats_.parent_owns_child_false) +
      " parent_owns_child_no_parent=" +
      std::to_string(stats_.parent_owns_child_no_parent) +
      " parent_left_slot_present=" +
      std::to_string(stats_.parent_left_slot_present) +
      " parent_left_slot_missing=" +
      std::to_string(stats_.parent_left_slot_missing) +
      " parent_right_child_published=" +
      std::to_string(stats_.parent_right_child_published) +
      " parent_right_child_missing=" +
      std::to_string(stats_.parent_right_child_missing) +
      " parent_missing_left_repair_entered=" +
      std::to_string(stats_.parent_missing_left_repair_entered) +
      " parent_missing_left_repair_succeeded=" +
      std::to_string(stats_.parent_missing_left_repair_succeeded) +
      " parent_missing_left_repair_failed=" +
      std::to_string(stats_.parent_missing_left_repair_failed) +
      " parent_insert_returns=" +
      std::to_string(stats_.parent_insert_returns) +
      " parent_insert_completion_events=" +
      std::to_string(stats_.parent_insert_completion_events) +
      " parent_publication_progress_events=" +
      std::to_string(stats_.parent_publication_progress_events) +
      " parent_insert_no_progress_returns=" +
      std::to_string(stats_.parent_insert_no_progress_returns) +
      " parent_return_right_existing_left_present=" +
      std::to_string(stats_.parent_return_right_existing_left_present) +
      " last_parent_return_reason=" +
      std::string(last_parent_return_reason_) +
      " parent_recovery_reason=" +
      std::string(parent_recovery_reason_) +
      " parent_repair_reason=" + std::string(parent_repair_reason_) +
      " exclusive_epoch=" + std::to_string(exclusive_epoch_retries) +
      " exclusive_range=" + std::to_string(exclusive_range_retries) +
      " exclusive_update_cas=" +
      std::to_string(exclusive_update_cas_retries) +
      " exclusive_insert_cas=" +
      std::to_string(exclusive_insert_cas_retries));
}

task<bool> DeftByteTree::remove(Slice key) {
  for (int retry = 0; retry < kMaxRetries; ++retry) {
    SearchResult target =
        co_await search_leaf(key, SearchCachePolicy::Full);
    if (target.leaf == nullptr) co_return false;
    co_await acquire_page_lock_and_read(target.leaf_addr, LockMode::Shared,
                                        leaf_buf0());
    const uint64_t hash = hash_deft_key(key);
    if ((leaf_buf0()->hdr.version & kDeftAddrClVerMask) !=
            deft_addr_node_version(target.leaf_addr) ||
        !deft_byte_leaf_bucket_pair_consistent(*leaf_buf0(), hash,
                                               leaf_buf0()->hdr.version)) {
      co_await release_page_lock(target.leaf_addr, LockMode::Shared);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }
    DeftByteLeafProbe probe =
        co_await page_ops_.probe_leaf(*leaf_buf0(), key, true, false);
    if (!probe.in_range) {
      co_await release_page_lock(target.leaf_addr, LockMode::Shared);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }
    DeftByteLeafEntry* entry = probe.entry;
    if (entry == nullptr) {
      co_await release_page_lock(target.leaf_addr, LockMode::Shared);
      co_return false;
    }
    const LeafValue desired(static_cast<uint8_t>(entry->record.cl_ver),
                            kDeftValueNull);
    if (co_await cas_leaf_record_and_unlock(
            target.leaf_addr, leaf_buf0(), entry, desired,
            LockMode::Shared)) {
      co_return true;
    }
    co_await client_->rdma_ctx()->client()->yield();
  }
  throw std::runtime_error("DeftByteTree: remove retry limit exceeded");
}

task<std::optional<KVSlice>> DeftByteTree::get(Slice key) {
  if (common_slot_cache_ != nullptr && common_slot_cache_->enabled() &&
      !inline_fixed_kv_) {
    ++stats_.common_slot_searches;
    DeftLastLevelSlotSnapshotAdapter adapter(common_slot_cache_);
    const std::optional<DeftLastLevelSlotSnapshotAdapter::Hit> hit =
        adapter.find(key);
    if (!hit.has_value()) {
      ++stats_.common_slot_misses;
    } else {
      const std::optional<DeftLastLevelSlotSnapshotAdapter::Decoded> decoded =
          DeftLastLevelSlotSnapshotAdapter::decode(*hit);
      if (decoded.has_value()) {
        const uint8_t record_mem_id =
            deft_remote_record_mem_id(decoded->record_pointer);
        const uint8_t leaf_mem_id = deft_addr_mem_id(hit->owner_raw);
        const auto prepared =
            records_->prepare_known_length_read(decoded->record_pointer);
        const auto combined_plan = deft_same_mn_combined_read_plan(
            record_mem_id, leaf_mem_id,
            deft_remote_record_length(decoded->record_pointer));
        if (combined_plan.eligible && prepared.has_value()) {
          ++stats_.common_slot_same_mn_validations;
          ++stats_.common_slot_same_mn_combined_attempts;
          ++stats_.common_slot_speculative_record_reads;
          std::optional<KVSlice> combined =
              co_await read_common_slot_snapshot_same_mn(
                  key, *hit, *prepared);
          if (combined.has_value()) {
            ++stats_.common_slot_hits;
            co_return std::move(*combined);
          }
          // Fail closed through the existing explicit two-stage validator.
          // It owns the single stale/invalidation decision below.
        }

        ++stats_.common_slot_same_mn_combined_fallbacks;
        ++stats_.common_slot_speculative_record_reads;
        KVSlice record = co_await records_->read(decoded->record_pointer);
        if (DeftLastLevelSlotSnapshotAdapter::validation_stages(
                record_mem_id, leaf_mem_id) == 1) {
          ++stats_.common_slot_same_mn_validations;
        } else {
          ++stats_.common_slot_cross_mn_validations;
        }

        DeftByteLeafEntry current_entry;
        DeftByteHeader current_header;
        uint8_t current_marker = 0;
        const bool read_ok = co_await validate_common_slot_snapshot(
            *hit, current_entry, current_header, current_marker);
        const bool full_key_matches = record.key() == key;
        if (read_ok && DeftLastLevelSlotSnapshotAdapter::trailing_valid(
                           *hit, current_header, current_marker,
                           current_entry, full_key_matches)) {
          ++stats_.common_slot_hits;
          co_return record;
        }
      }

      ++stats_.common_slot_stale;
      if (adapter.invalidate(*hit)) {
        ++stats_.common_slot_invalidations;
      }
    }
  }

  SearchResult target =
      co_await search_leaf(key, SearchCachePolicy::PointRead);
  if (target.leaf == nullptr) co_return std::nullopt;
  DeftByteLeafProbe probe =
      co_await page_ops_.probe_leaf(*target.leaf, key, false, true);
  if ((!probe.in_range || probe.entry == nullptr || !probe.record.has_value()) &&
      target.from_direct_cache && direct_leaf_cache_ != nullptr) {
    direct_leaf_cache_->note_stale();
    (void)client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return direct_leaf_cache_->invalidate(key); });
    target = co_await search_leaf(key, SearchCachePolicy::Full);
    if (target.leaf == nullptr) co_return std::nullopt;
    probe = co_await page_ops_.probe_leaf(*target.leaf, key, false, true);
  }
  if (!probe.in_range || probe.entry == nullptr || !probe.record.has_value()) {
    co_return std::nullopt;
  }
  if (direct_leaf_cache_ != nullptr) {
    (void)client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return direct_leaf_cache_->add_or_update(key, target.leaf_addr); });
  }
  if (common_slot_cache_ != nullptr && common_slot_cache_->enabled() &&
      probe.slot_index != UINT8_MAX) {
    DeftLastLevelSlotSnapshotAdapter adapter(common_slot_cache_);
    if (adapter.record(key, target.leaf_addr, probe.slot_index,
                       *probe.entry)) {
      ++stats_.common_slot_fills;
    }
  }
  co_return std::move(probe.record);
}

task<std::vector<KVPair>> DeftByteTree::scan(Slice begin, size_t limit) {
  std::vector<KVPair> out;
  if (limit == 0) co_return out;
  SearchResult target = co_await search_leaf(begin, SearchCachePolicy::Full);
  DeftAddr leaf_addr = target.leaf_addr;
  while (!deft_addr_is_null(leaf_addr) && out.size() < limit) {
    co_await acquire_page_lock_and_read(leaf_addr, LockMode::Shared,
                                        leaf_buf0());
    ++stats_.scan_leaf_pages;
    const DeftAddr next = leaf_buf0()->hdr.sibling_ptr;
    const DeftByteLeafPage snapshot = *leaf_buf0();
    co_await release_page_lock(leaf_addr, LockMode::Shared);
    const auto entries =
        collect_deft_byte_leaf_entries(snapshot, inline_fixed_kv_);
    stats_.scan_leaf_candidate_records += entries.size();
    std::vector<KVSlice> records;
    records.reserve(entries.size());
    if (inline_fixed_kv_) {
      for (const auto& entry : entries) {
        const uint64_t value = entry.record.val;
        records.emplace_back(
            Slice(reinterpret_cast<const char*>(&entry.hash),
                  sizeof(entry.hash)),
            Slice(reinterpret_cast<const char*>(&value), sizeof(value)));
      }
    } else {
      std::vector<DeftValue> pointers;
      pointers.reserve(entries.size());
      for (const auto& entry : entries)
        pointers.push_back(entry.record.val);
      records = co_await records_->read_batch(pointers);
    }
    auto local_perf_4 = client_->rdma_ctx()->perf.Start(dmindex::perf::Metric::SortMerge);
    std::sort(records.begin(), records.end(), [](const KVSlice& lhs,
                                                  const KVSlice& rhs) {
      return compare_deft_keys(lhs.key(), rhs.key()) < 0;
    });
    client_->rdma_ctx()->perf.Stop(local_perf_4);
    auto local_perf_5 = client_->rdma_ctx()->perf.Start(dmindex::perf::Metric::CandidateSelect);
    for (auto& record : records) {
      if (compare_deft_keys(record.key(), begin) < 0) continue;
      out.push_back(KVPair{std::move(record)});
      if (out.size() >= limit) break;
    }
    client_->rdma_ctx()->perf.Stop(local_perf_5);
    leaf_addr = next;
  }
  co_return out;
}

task<DeftByteStructureStats> DeftByteTree::audit_structure() {
  DeftByteStructureStats out;
  const DeftAddr root = co_await read_u64(layout_.root_ptr_offset());
  if (deft_addr_is_null(root)) co_return out;

  std::deque<DeftAddr> pending;
  std::unordered_set<uint64_t> visited_pages;
  std::unordered_set<DeftRecordPtr> live_records;
  pending.push_back(root);

  auto remember_record = [&](DeftRecordPtr record) {
    if (!deft_value_is_remote_record(record) ||
        !live_records.insert(record).second) {
      return;
    }
    ++out.reachable_record_count;
    const uint64_t bytes = deft_remote_record_length(record);
    if (bytes == 0) {
      ++out.unknown_record_lengths;
    } else {
      out.reachable_record_bytes += bytes;
    }
  };
  auto enqueue_page = [&](DeftAddr page) {
    if (!deft_addr_is_null(page)) pending.push_back(page);
  };

  bool first_page = true;
  while (!pending.empty()) {
    const DeftAddr page_addr = pending.front();
    pending.pop_front();
    const uint64_t page_offset = deft_addr_offset(page_addr);
    if (!visited_pages.insert(page_offset).second) continue;

    co_await read_page(page_addr, leaf_buf0());
    const DeftByteHeader& hdr = leaf_buf0()->hdr;
    if (first_page) {
      out.root_level = hdr.level;
      first_page = false;
    }
    if (deft_addr_offset(hdr.my_addr) != page_offset) {
      ++out.invalid_pages;
      continue;
    }

    out.reachable_page_bytes += kPageSize;
    remember_record(hdr.lowest_key);
    remember_record(hdr.highest_key);
    enqueue_page(hdr.sibling_ptr);

    if (hdr.level == 0) {
      ++out.leaf_pages;
      out.leaf_capacity_entries += kLeafCardinality;
      const auto entries =
          collect_deft_byte_leaf_entries(*leaf_buf0(), inline_fixed_kv_);
      const size_t occupied = entries.size();
      out.leaf_occupied_entries += occupied;
      ++out.leaf_occupancy_hist[occupied];
      if (!inline_fixed_kv_) {
        for (const auto& entry : entries) remember_record(entry.record.val);
      }
      continue;
    }

    const DeftByteInternalPage& page = *internal_buf0();
    ++out.internal_pages;
    out.internal_capacity_entries += kInternalCardinality;
    uint64_t occupied = 0;
    enqueue_page(page.hdr.leftmost_ptr);
    for (const auto& entry : page.records) {
      if (entry.empty()) continue;
      ++occupied;
      enqueue_page(entry.ptr);
      remember_record(entry.separator);
    }
    out.internal_occupied_entries += occupied;
    ++out.internal_occupancy_hist[occupied];
  }

  co_return out;
}

}  // namespace index_bench::deft
