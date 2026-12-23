#include "deft/deft_tree.h"

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <stdexcept>
#include <string>

namespace index_bench::deft {

namespace {

constexpr uint64_t kInitStateEmpty = 0;
constexpr uint64_t kInitStateInProgress = 1;
constexpr uint64_t kInitStateDone = 2;
constexpr int kMaxLockRetries = 1 << 20;
constexpr int kMaxSxLockRetries = 5000000;
constexpr int kMaxCacheLeafRightLinkFollows = 8;

size_t checked_leaf_offset(const LeafPage* page, const void* ptr,
                           size_t len) {
  const char* base = reinterpret_cast<const char*>(page);
  const char* pos = reinterpret_cast<const char*>(ptr);
  if (pos < base || pos + len > base + kPageSize || pos + len < pos) {
    throw std::runtime_error("DeftTree: leaf pointer outside local page");
  }
  return static_cast<size_t>(pos - base);
}

size_t checked_internal_offset(const InternalPage* page, const void* ptr,
                               size_t len) {
  const char* base = reinterpret_cast<const char*>(page);
  const char* pos = reinterpret_cast<const char*>(ptr);
  if (pos < base || pos + len > base + kPageSize || pos + len < pos) {
    throw std::runtime_error("DeftTree: internal pointer outside local page");
  }
  return static_cast<size_t>(pos - base);
}

} // namespace

DeftTree::DeftTree(DeftClient* client, DeftRemoteLayout layout,
                   DeftOptions options,
                   DeftIndexCache* shared_index_cache)
    : client_(client), layout_(layout), options_(options) {
  if (!client_ || !client_->rdma_ctx()) {
    throw std::invalid_argument("DeftTree: null client");
  }
  if (client_->local_buf_size() < kRequiredLocalBytes) {
    throw std::invalid_argument("DeftTree: per-coro local buffer too small");
  }
  if (layout_.page_pool_offset() + kPageSize >
      client_->rdma_ctx()->remote_len()) {
    throw std::invalid_argument("DeftTree: remote MR too small");
  }
  if (options_.enable_cache) {
    if (shared_index_cache != nullptr) {
      index_cache_ = shared_index_cache;
    } else {
      owned_index_cache_ =
          std::make_unique<DeftIndexCache>(options_.cache_size_mb);
      index_cache_ = owned_index_cache_.get();
    }
  }
}

DeftIndexCacheStats DeftTree::cache_stats() const noexcept {
  if (!index_cache_) return {};
  return index_cache_->stats();
}

DeftTreeStats DeftTree::tree_stats() const noexcept {
  return stats_;
}

char* DeftTree::local_base() const noexcept {
  return static_cast<char*>(client_->local_buf());
}

void* DeftTree::local_at(size_t offset) const noexcept {
  return local_base() + offset;
}

uint64_t* DeftTree::word_buf() const noexcept {
  return reinterpret_cast<uint64_t*>(local_at(kWordBufOffset));
}

LeafPage* DeftTree::leaf_buf0() const noexcept {
  return reinterpret_cast<LeafPage*>(local_at(kPageBuf0Offset));
}

LeafPage* DeftTree::leaf_buf1() const noexcept {
  return reinterpret_cast<LeafPage*>(local_at(kPageBuf1Offset));
}

InternalPage* DeftTree::internal_buf0() const noexcept {
  return reinterpret_cast<InternalPage*>(local_at(kPageBuf0Offset));
}

InternalPage* DeftTree::internal_buf1() const noexcept {
  return reinterpret_cast<InternalPage*>(local_at(kPageBuf1Offset));
}

int DeftTree::path_pos_for_level(const std::vector<PathFrame>& path,
                                 uint8_t level) noexcept {
  for (int i = static_cast<int>(path.size()) - 1; i >= 0; --i) {
    if (path[static_cast<size_t>(i)].level == level) return i;
  }
  return -1;
}

task<uint64_t> DeftTree::read_u64(uint64_t offset) {
  co_await client_->rdma_ctx()->read(offset, word_buf(), sizeof(uint64_t),
                                     DeftRdmaPurpose::Metadata);
  co_return *word_buf();
}

task<> DeftTree::write_u64(uint64_t offset, uint64_t value) {
  *word_buf() = value;
  co_await client_->rdma_ctx()->write(offset, word_buf(), sizeof(uint64_t),
                                      DeftRdmaPurpose::Metadata);
}

uint64_t DeftTree::page_lock_offset(DeftAddr page_addr) const noexcept {
  return deft_page_lock_offset(layout_, page_addr);
}

task<uint64_t> DeftTree::sx_fetch_add(uint64_t lock_offset, uint64_t add) {
  co_return co_await client_->rdma_ctx()->faa_mask(lock_offset, add,
                                                   kDeftSxFaaMask,
                                                   DeftRdmaPurpose::Lock);
}

task<> DeftTree::acquire_sx_lock(uint64_t lock_offset, LockMode mode,
                                 bool upgrade_from_shared) {
  if (upgrade_from_shared && mode == LockMode::Shared) {
    throw std::invalid_argument("DeftTree: invalid SX lock upgrade");
  }

  const bool shared = mode == LockMode::Shared;
  if (shared) {
    ++stats_.sx_shared_lock_acquires;
  } else {
    ++stats_.sx_exclusive_lock_acquires;
  }
  const uint64_t add =
      shared ? kDeftSxAddSLock
             : (upgrade_from_shared ? (kDeftSxAddXLock | kDeftSxAddSUnlock)
                                    : kDeftSxAddXLock);
  const uint64_t old = co_await sx_fetch_add(lock_offset, add);
  const uint16_t s_tic = deft_sx_field(old, 0);
  uint16_t s_cnt = deft_sx_field(old, 16);
  const uint16_t x_tic = deft_sx_field(old, 32);
  uint16_t x_cnt = deft_sx_field(old, 48);
  if (upgrade_from_shared) {
    s_cnt = static_cast<uint16_t>(s_cnt + 1);
  }

  bool waited = false;
  for (int retry = 0; retry < kMaxSxLockRetries; ++retry) {
    if (shared) {
      if (x_cnt == x_tic) co_return;
    } else if (x_cnt == x_tic && s_cnt == s_tic) {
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
    if ((retry & 0xff) == 0xff) {
      co_await client_->rdma_ctx()->client()->yield();
    }
  }

  throw std::runtime_error(
      "DeftTree: remote SX lock wait timed out offset=" +
      std::to_string(lock_offset) +
      " mode=" + (shared ? std::string("S") : std::string("X")) +
      " s_tic=" + std::to_string(s_tic) +
      " s_cnt=" + std::to_string(s_cnt) +
      " x_tic=" + std::to_string(x_tic) +
      " x_cnt=" + std::to_string(x_cnt));
}

task<> DeftTree::release_sx_lock(uint64_t lock_offset, LockMode mode) {
  const uint64_t add =
      mode == LockMode::Shared ? kDeftSxAddSUnlock : kDeftSxAddXUnlock;
  (void)co_await sx_fetch_add(lock_offset, add);
}

task<> DeftTree::acquire_smo_lock() {
  if (!options_.serialize_smo) {
    co_return;
  }
  co_await acquire_sx_lock(layout_.smo_lock_offset(), LockMode::Exclusive);
}

task<> DeftTree::release_smo_lock() {
  if (!options_.serialize_smo) {
    co_return;
  }
  co_await release_sx_lock(layout_.smo_lock_offset(), LockMode::Exclusive);
}

task<> DeftTree::acquire_page_lock_and_read(
    DeftAddr page_addr, LockMode mode, bool upgrade_from_shared,
    uint64_t read_offset, void* read_buf, uint32_t read_len) {
  if (upgrade_from_shared && mode == LockMode::Shared) {
    throw std::invalid_argument("DeftTree: invalid SX lock upgrade");
  }

  const uint64_t lock_offset = page_lock_offset(page_addr);
  const bool shared = mode == LockMode::Shared;
  if (shared) {
    ++stats_.sx_shared_lock_acquires;
  } else {
    ++stats_.sx_exclusive_lock_acquires;
  }
  const uint64_t add =
      shared ? kDeftSxAddSLock
             : (upgrade_from_shared ? (kDeftSxAddXLock | kDeftSxAddSUnlock)
                                    : kDeftSxAddXLock);
  uint64_t* lock_buf = word_buf();
  client_->rdma_ctx()->faa_mask_no_wait(lock_offset, add, kDeftSxFaaMask,
                                        lock_buf, DeftRdmaPurpose::Lock);
  co_await client_->rdma_ctx()->read(read_offset, read_buf, read_len,
                                     DeftRdmaPurpose::Page);

  const uint64_t old = *lock_buf;
  const uint16_t s_tic = deft_sx_field(old, 0);
  uint16_t s_cnt = deft_sx_field(old, 16);
  const uint16_t x_tic = deft_sx_field(old, 32);
  uint16_t x_cnt = deft_sx_field(old, 48);
  if (upgrade_from_shared) {
    s_cnt = static_cast<uint16_t>(s_cnt + 1);
  }

  bool prefetched_under_lock = true;
  bool waited = false;
  for (int retry = 0; retry < kMaxSxLockRetries; ++retry) {
    if (shared) {
      if (x_cnt == x_tic) {
        if (!prefetched_under_lock) {
          co_await client_->rdma_ctx()->read(read_offset, read_buf, read_len,
                                             DeftRdmaPurpose::Page);
        }
        co_return;
      }
    } else if (x_cnt == x_tic && s_cnt == s_tic) {
      if (!prefetched_under_lock) {
        co_await client_->rdma_ctx()->read(read_offset, read_buf, read_len,
                                           DeftRdmaPurpose::Page);
      }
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
    prefetched_under_lock = false;
    ++stats_.sx_lock_wait_polls;
    const uint64_t word = co_await read_u64(lock_offset);
    s_cnt = deft_sx_field(word, 16);
    x_cnt = deft_sx_field(word, 48);
    if ((retry & 0xff) == 0xff) {
      co_await client_->rdma_ctx()->client()->yield();
    }
  }

  throw std::runtime_error(
      "DeftTree: remote SX lock wait timed out offset=" +
      std::to_string(lock_offset) +
      " mode=" + (shared ? std::string("S") : std::string("X")) +
      " s_tic=" + std::to_string(s_tic) +
      " s_cnt=" + std::to_string(s_cnt) +
      " x_tic=" + std::to_string(x_tic) +
      " x_cnt=" + std::to_string(x_cnt));
}

task<> DeftTree::acquire_page_lock(DeftAddr page_addr, LockMode mode,
                                   bool upgrade_from_shared) {
  co_await acquire_sx_lock(page_lock_offset(page_addr), mode,
                           upgrade_from_shared);
}

task<> DeftTree::release_page_lock(DeftAddr page_addr, LockMode mode) {
  co_await release_sx_lock(page_lock_offset(page_addr), mode);
}

task<DeftAddr> DeftTree::allocate_page() {
  DeftAddr addr = kNullAddr;
  if (!client_->rdma_ctx()->allocate_remote_page(kPageSize, addr)) {
    throw std::runtime_error("DeftTree: remote page allocator exhausted");
  }
  if (addr + kPageSize > client_->rdma_ctx()->remote_len()) {
    throw std::runtime_error("DeftTree: remote page pool exhausted");
  }
  co_return addr;
}

task<> DeftTree::write_page(DeftAddr addr, const void* page) {
  co_await client_->rdma_ctx()->write(deft_addr_offset(addr), page, kPageSize,
                                      DeftRdmaPurpose::Page);
}

task<> DeftTree::read_page(DeftAddr addr, void* page) {
  co_await client_->rdma_ctx()->read(deft_addr_offset(addr), page, kPageSize,
                                     DeftRdmaPurpose::Page);
}

task<> DeftTree::write_page_pair(DeftAddr first_addr, const void* first_page,
                                 DeftAddr second_addr,
                                 const void* second_page) {
  client_->rdma_ctx()->write_no_wait(deft_addr_offset(first_addr), first_page,
                                     kPageSize, DeftRdmaPurpose::Page);
  co_await client_->rdma_ctx()->write(deft_addr_offset(second_addr),
                                      second_page, kPageSize,
                                      DeftRdmaPurpose::Page);
}

task<> DeftTree::write_page_pair_and_unlock(
    DeftAddr first_addr, const void* first_page, DeftAddr second_addr,
    const void* second_page, DeftAddr locked_page_addr, LockMode mode) {
  co_await write_page_pair(first_addr, first_page, second_addr, second_page);
  co_await release_page_lock(locked_page_addr, mode);
}

task<bool> DeftTree::install_root_ptr(DeftAddr expected_old_root,
                                      DeftAddr new_root) {
  uint64_t expected = deft_addr_offset(expected_old_root);
  const uint64_t desired = deft_addr_offset(new_root);
  const bool installed =
      co_await client_->rdma_ctx()->cas(layout_.root_ptr_offset(), expected,
                                       desired, DeftRdmaPurpose::Publish);
  if (installed) {
    root_cache_ = desired;
  }
  co_return installed;
}

task<> DeftTree::initialize_remote() {
  bool initializer = false;
  for (int retry = 0; retry < kMaxLockRetries; ++retry) {
    uint64_t expected = kInitStateEmpty;
    const bool acquired = co_await client_->rdma_ctx()->cas(
        layout_.init_state_offset(), expected, kInitStateInProgress,
        DeftRdmaPurpose::Lock);
    if (acquired) {
      initializer = true;
      break;
    }
    if (expected == kInitStateDone) {
      co_return;
    }
    if (expected != kInitStateInProgress) {
      throw std::runtime_error("DeftTree: invalid remote init state");
    }
    co_await client_->rdma_ctx()->client()->yield();
  }

  if (!initializer) {
    if (co_await read_u64(layout_.init_state_offset()) == kInitStateDone) {
      co_return;
    }
    throw std::runtime_error("DeftTree: remote init wait timed out");
  }

  if (co_await read_u64(layout_.init_state_offset()) != kInitStateInProgress) {
    throw std::runtime_error("DeftTree: failed to acquire remote init state");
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

  DeftAddr root_addr = co_await allocate_page();
  LeafPage* root = leaf_buf0();
  init_leaf_page(*root, root_addr, kDeftMinKey, kDeftMaxKey, 1);
  co_await write_page(root_addr, root);
  if (!co_await install_root_ptr(kNullAddr, root_addr)) {
    throw std::runtime_error("DeftTree: failed to install initial root");
  }
  co_await write_u64(layout_.init_state_offset(), kInitStateDone);
}

task<> DeftTree::read_leaf_bucket_pair(DeftAddr leaf_addr, DeftKey key,
                                       LeafPage* page) {
  const int bucket = key_hash_bucket(key);
  const size_t offset = leaf_bucket_pair_offset(bucket);
  co_await client_->rdma_ctx()->read(deft_addr_offset(leaf_addr) + offset,
                                     reinterpret_cast<char*>(page) + offset,
                                     kReadBucketSize, DeftRdmaPurpose::Page);
}

task<> DeftTree::read_leaf_header_and_bucket_pair(DeftAddr leaf_addr,
                                                  DeftKey key,
                                                  LeafPage* page) {
  std::memset(page, 0, kPageSize);
  client_->rdma_ctx()->read_no_wait(deft_addr_offset(leaf_addr), page,
                                    sizeof(Header), DeftRdmaPurpose::Page);
  co_await read_leaf_bucket_pair(leaf_addr, key, page);
}

task<DeftTree::SearchResult> DeftTree::leaf_page_search_from(
    DeftAddr leaf_addr, std::vector<PathFrame> path, DeftKey key,
    LeafReadMode leaf_read_mode, int max_right_link_follows,
    LeafRightLinkSource right_link_source) {
  SearchResult result;
  result.path = std::move(path);
  result.leaf_right_link_source = right_link_source;
  DeftAddr page_addr = deft_addr_offset(leaf_addr);
  if (deft_addr_is_null(page_addr)) co_return result;
  if (leaf_read_mode == LeafReadMode::AddressOnly) {
    result.leaf_addr = leaf_addr;
    co_return result;
  }

  int right_link_follows = 0;
  for (int retry = 0; retry < kMaxLockRetries; ++retry) {
    std::memset(leaf_buf0(), 0, kPageSize);
    if (leaf_read_mode == LeafReadMode::FullPage) {
      co_await read_page(page_addr, leaf_buf0());
    } else if (leaf_read_mode == LeafReadMode::BucketPair) {
      co_await read_leaf_header_and_bucket_pair(page_addr, key, leaf_buf0());
    } else {
      co_await client_->rdma_ctx()->read(page_addr, leaf_buf0(),
                                         sizeof(Header),
                                         DeftRdmaPurpose::Page);
    }

    Header* hdr = reinterpret_cast<Header*>(leaf_buf0());
    if (key_moved_to_right_sibling(*hdr, key)) {
      if (max_right_link_follows >= 0 &&
          right_link_follows >= max_right_link_follows) {
        co_return result;
      }
      ++stats_.leaf_right_link_follows;
      ++right_link_follows;
      result.leaf_right_link_source =
          LeafRightLinkSource{true, child_addr_from_header(page_addr, *hdr),
                              hdr->lowest, hdr->highest};
      page_addr = deft_addr_offset(hdr->sibling_ptr);
      continue;
    }
    if (!key_in_page_range(*hdr, key)) co_return result;

    result.leaf_addr = child_addr_from_header(page_addr, *hdr);
    result.leaf = leaf_buf0();
    result.leaf_right_link_follows = right_link_follows;
    co_return result;
  }

  throw std::runtime_error("DeftTree: leaf right-link follow retry exceeded");
}

task<bool> DeftTree::repair_leaf_parent_link_from_right_link(
    const SearchResult& target) {
  if (!target.leaf_right_link_source.valid || target.leaf == nullptr ||
      target.leaf_addr == kNullAddr) {
    co_return false;
  }

  const LeafRightLinkSource& left = target.leaf_right_link_source;
  const DeftKey current_lowest = target.leaf->hdr.lowest;
  const DeftAddr current_child =
      child_addr_from_header(target.leaf_addr, target.leaf->hdr);
  if (deft_addr_is_null(left.child_addr) ||
      deft_addr_is_null(current_child) || current_lowest == kDeftMinKey) {
    co_return false;
  }

  ++stats_.leaf_parent_link_repairs;
  const int parent_pos = path_pos_for_level(target.path, 1);
  co_await insert_into_parent(target.path,
                              parent_pos >= 0
                                  ? parent_pos
                                  : static_cast<int>(target.path.size()) - 1,
                              0, current_lowest, current_child, left.lowest,
                              left.child_addr);
  co_return true;
}

task<bool> DeftTree::repair_internal_parent_link_from_right_link(
    const SearchResult& target) {
  const InternalRightLinkSource& source = target.internal_right_link_source;
  if (!source.valid || target.path.empty() ||
      deft_addr_is_null(source.left_child_addr) ||
      deft_addr_is_null(source.right_child_addr) ||
      source.right_lowest == kDeftMinKey) {
    co_return false;
  }

  ++stats_.internal_parent_link_repairs;
  const int parent_pos =
      path_pos_for_level(target.path,
                         static_cast<uint8_t>(source.child_level + 1));
  co_await insert_into_parent(target.path, parent_pos, source.child_level,
                              source.right_lowest, source.right_child_addr,
                              source.left_lowest, source.left_child_addr);
  co_return true;
}

task<bool> DeftTree::repair_missing_left_child_from_parent(
    DeftAddr parent_addr, InternalPage parent_snapshot,
    std::vector<PathFrame> path, int parent_pos, uint8_t child_level,
    DeftKey missing_child_key, DeftAddr missing_child_addr,
    int recovery_budget) {
  if (recovery_budget <= 0 || missing_child_key == kDeftMinKey ||
      deft_addr_is_null(missing_child_addr)) {
    co_return false;
  }

  InternalChildSearch predecessor = find_child_with_bounds(
      parent_snapshot, missing_child_key - 1, InternalReadSpan{});
  if (!deft_addr_is_null(predecessor.addr) &&
      deft_addr_offset(predecessor.addr) !=
          deft_addr_offset(missing_child_addr)) {
    co_await read_page(predecessor.addr, leaf_buf1());
    const Header* pred_hdr = reinterpret_cast<const Header*>(leaf_buf1());
    if (pred_hdr->level == child_level &&
        deft_addr_offset(pred_hdr->sibling_ptr) ==
            deft_addr_offset(missing_child_addr)) {
      const DeftAddr predecessor_child_addr =
          child_addr_from_header(predecessor.addr, *pred_hdr);
      if (child_level == 0) {
        ++stats_.leaf_parent_link_repairs;
      } else {
        ++stats_.internal_parent_link_repairs;
      }
      co_await insert_into_internal_or_split(
          parent_addr, std::move(path), parent_pos, child_level,
          missing_child_key, missing_child_addr, predecessor.lower,
          predecessor_child_addr, recovery_budget - 1);
      co_return true;
    }
  }

  std::vector<PathFrame> predecessor_path =
      co_await recover_parent_path(missing_child_key - 1, child_level,
                                   kNullAddr);
  const int predecessor_parent_pos = path_pos_for_level(
      predecessor_path, static_cast<uint8_t>(child_level + 1));
  if (predecessor_parent_pos < 0) {
    co_return false;
  }

  const DeftAddr predecessor_parent_addr =
      predecessor_path[static_cast<size_t>(predecessor_parent_pos)].addr;
  co_await read_page(predecessor_parent_addr, internal_buf1());
  InternalPage predecessor_parent = *internal_buf1();
  if (predecessor_parent.hdr.level !=
      static_cast<uint8_t>(child_level + 1)) {
    co_return false;
  }

  predecessor = find_child_with_bounds(
      predecessor_parent, missing_child_key - 1, InternalReadSpan{});
  if (deft_addr_is_null(predecessor.addr) ||
      deft_addr_offset(predecessor.addr) ==
          deft_addr_offset(missing_child_addr)) {
    co_return false;
  }

  co_await read_page(predecessor.addr, leaf_buf1());
  const Header* pred_hdr = reinterpret_cast<const Header*>(leaf_buf1());
  if (pred_hdr->level != child_level ||
      deft_addr_offset(pred_hdr->sibling_ptr) !=
          deft_addr_offset(missing_child_addr)) {
    co_return false;
  }

  const DeftAddr predecessor_child_addr =
      child_addr_from_header(predecessor.addr, *pred_hdr);
  if (child_level == 0) {
    ++stats_.leaf_parent_link_repairs;
  } else {
    ++stats_.internal_parent_link_repairs;
  }
  co_await insert_into_internal_or_split(
      predecessor_parent_addr, std::move(predecessor_path),
      predecessor_parent_pos, child_level, missing_child_key,
      missing_child_addr, predecessor.lower, predecessor_child_addr,
      recovery_budget - 1);
  co_return true;
}

task<DeftTree::SearchResult> DeftTree::search_leaf_with_cache(
    DeftKey key, LeafReadMode leaf_read_mode) {
  if (index_cache_) {
    const DeftIndexCacheHit hit = client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheLookup, [&]() -> decltype(auto) { return index_cache_->search(key); });
    if (hit.hit) {
      std::vector<PathFrame> path;
      if (!deft_addr_is_null(hit.parent_addr)) {
        path.push_back(PathFrame{hit.parent_addr, 1, hit.from, hit.to});
      }
      const bool unsafe_cache_address_only =
          leaf_read_mode == LeafReadMode::AddressOnly &&
          options_.unsafe_write_cache_fast_path;
      const LeafReadMode cache_leaf_read_mode =
          leaf_read_mode == LeafReadMode::AddressOnly &&
                  !unsafe_cache_address_only
              ? LeafReadMode::HeaderOnly
              : leaf_read_mode;
      SearchResult result =
          co_await leaf_page_search_from(hit.leaf_addr, std::move(path), key,
                                         cache_leaf_read_mode,
                                         kMaxCacheLeafRightLinkFollows, {});
      if (!deft_addr_is_null(result.leaf_addr)) {
        if (result.leaf_right_link_follows > 0) {
          const bool invalidated = client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(hit); });
          index_cache_->record_redirected_hit(invalidated);
          if (leaf_read_mode == LeafReadMode::AddressOnly) {
            co_return co_await page_search(key, leaf_read_mode);
          }
        }
        result.from_cache = true;
        result.cache_hit = hit;
        co_return result;
      }
      const bool invalidated = client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(hit); });
      index_cache_->record_stale_hit(invalidated);
    }
  }
  co_return co_await page_search(key, leaf_read_mode);
}

task<bool> DeftTree::parent_routes_to_leaf(const SearchResult& target,
                                           DeftKey key) {
  if (target.path.empty() || deft_addr_is_null(target.leaf_addr)) {
    co_return false;
  }

  const PathFrame& parent_frame = target.path.back();
  if (parent_frame.level != 1 || deft_addr_is_null(parent_frame.addr)) {
    co_return false;
  }

  const DeftAddr parent_addr = deft_addr_offset(parent_frame.addr);
  co_await acquire_page_lock_and_read(parent_addr, LockMode::Shared, false,
                                      parent_addr, internal_buf1(), kPageSize);
  co_await release_page_lock(parent_addr, LockMode::Shared);

  const InternalPage& parent = *internal_buf1();
  if (parent.hdr.level != 1 || !key_in_page_range(parent.hdr, key)) {
    co_return false;
  }

  const InternalChildSearch child =
      find_child_with_bounds(parent, key, InternalReadSpan{});
  co_return !deft_addr_is_null(child.addr) &&
            deft_addr_offset(child.addr) == deft_addr_offset(target.leaf_addr);
}

task<bool> DeftTree::cas_leaf_value_raw(DeftAddr leaf_addr, LeafPage* page,
                                        LeafEntry* entry,
                                        LeafValue desired) {
  if (entry == nullptr) co_return false;
  const size_t offset = checked_leaf_offset(page, &entry->lv, sizeof(LeafValue));
  uint64_t expected = entry->lv.raw;
  const bool ok =
      co_await client_->rdma_ctx()->cas(deft_addr_offset(leaf_addr) + offset,
                                       expected, desired.raw,
                                       DeftRdmaPurpose::Publish);
  if (!ok) {
    entry->lv.raw = expected;
  } else {
    entry->lv = desired;
  }
  co_return ok;
}

task<bool> DeftTree::cas_leaf_value(DeftAddr leaf_addr, LeafPage* page,
                                    LeafEntry* entry, DeftValue value) {
  if (entry == nullptr) co_return false;
  value = normalize_leaf_value(value);
  const LeafValue desired(static_cast<uint8_t>(entry->lv.cl_ver), value);
  co_return co_await cas_leaf_value_raw(leaf_addr, page, entry, desired);
}

task<bool> DeftTree::cas_leaf_value_raw_and_unlock(
    DeftAddr leaf_addr, LeafPage* page, LeafEntry* entry, LeafValue desired,
    LockMode mode) {
  if (entry == nullptr) {
    co_await release_page_lock(leaf_addr, mode);
    co_return false;
  }

  const size_t offset =
      checked_leaf_offset(page, &entry->lv, sizeof(LeafValue));
  const uint64_t expected = entry->lv.raw;
  uint64_t* cas_buf = word_buf();
  *cas_buf = expected;
  client_->rdma_ctx()->cas_mask_no_wait(deft_addr_offset(leaf_addr) + offset,
                                        cas_buf, desired.raw, ~0ULL,
                                        DeftRdmaPurpose::Publish);
  co_await release_page_lock(leaf_addr, mode);

  const uint64_t observed = *cas_buf;
  const bool ok = observed == expected;
  if (ok) {
    entry->lv = desired;
  } else {
    entry->lv.raw = observed;
  }
  co_return ok;
}

task<bool> DeftTree::cas_leaf_value_and_unlock(
    DeftAddr leaf_addr, LeafPage* page, LeafEntry* entry, DeftValue value,
    LockMode mode) {
  if (entry == nullptr) {
    co_await release_page_lock(leaf_addr, mode);
    co_return false;
  }
  value = normalize_leaf_value(value);
  const LeafValue desired(static_cast<uint8_t>(entry->lv.cl_ver), value);
  co_return co_await cas_leaf_value_raw_and_unlock(leaf_addr, page, entry,
                                                   desired, mode);
}

task<bool> DeftTree::install_leaf_entry(DeftAddr leaf_addr, LeafPage* page,
                                        LeafEntry* entry, DeftKey key,
                                        DeftValue value) {
  if (entry == nullptr || !entry->empty()) co_return false;
  value = normalize_leaf_value(value);

  // Use the paper's no-16B-CAS fallback even for 8-byte keys: claim the
  // value word, write the key, then publish the value with another 8B CAS.
  const size_t lv_offset =
      checked_leaf_offset(page, &entry->lv, sizeof(LeafValue));
  uint64_t expected = entry->lv.raw;
  const uint8_t version = static_cast<uint8_t>(entry->lv.cl_ver);
  const LeafValue installing(version, kDeftValueInstalling);
  const bool claimed = co_await client_->rdma_ctx()->cas(
      deft_addr_offset(leaf_addr) + lv_offset, expected, installing.raw,
      DeftRdmaPurpose::Publish);
  if (!claimed) {
    entry->lv.raw = expected;
    co_return false;
  }

  entry->key = key;
  const size_t key_offset = checked_leaf_offset(page, &entry->key, sizeof(key));
  co_await client_->rdma_ctx()->write(deft_addr_offset(leaf_addr) + key_offset,
                                      &entry->key, sizeof(entry->key),
                                      DeftRdmaPurpose::Page);

  uint64_t install_expected = installing.raw;
  const LeafValue desired(version, value);
  const bool published = co_await client_->rdma_ctx()->cas(
      deft_addr_offset(leaf_addr) + lv_offset, install_expected, desired.raw,
      DeftRdmaPurpose::Publish);
  if (!published) {
    throw std::runtime_error("DeftTree: failed to publish installed leaf entry");
  }

  entry->lv = desired;
  co_return true;
}

task<bool> DeftTree::install_leaf_entry_and_unlock(
    DeftAddr leaf_addr, LeafPage* page, LeafEntry* entry, DeftKey key,
    DeftValue value, LockMode mode) {
  if (entry == nullptr || !entry->empty()) {
    co_await release_page_lock(leaf_addr, mode);
    co_return false;
  }
  value = normalize_leaf_value(value);

  const size_t lv_offset =
      checked_leaf_offset(page, &entry->lv, sizeof(LeafValue));
  uint64_t expected = entry->lv.raw;
  const uint8_t version = static_cast<uint8_t>(entry->lv.cl_ver);
  const LeafValue installing(version, kDeftValueInstalling);
  const bool claimed = co_await client_->rdma_ctx()->cas(
      deft_addr_offset(leaf_addr) + lv_offset, expected, installing.raw,
      DeftRdmaPurpose::Publish);
  if (!claimed) {
    entry->lv.raw = expected;
    co_await release_page_lock(leaf_addr, mode);
    co_return false;
  }
  entry->lv = installing;

  entry->key = key;
  const size_t key_offset = checked_leaf_offset(page, &entry->key, sizeof(key));
  client_->rdma_ctx()->write_no_wait(deft_addr_offset(leaf_addr) + key_offset,
                                     &entry->key, sizeof(entry->key),
                                     DeftRdmaPurpose::Page);

  const LeafValue desired(version, value);
  uint64_t* cas_buf = word_buf();
  *cas_buf = installing.raw;
  client_->rdma_ctx()->cas_mask_no_wait(
      deft_addr_offset(leaf_addr) + lv_offset, cas_buf, desired.raw, ~0ULL,
      DeftRdmaPurpose::Publish);
  co_await release_page_lock(leaf_addr, mode);

  if (*cas_buf != installing.raw) {
    throw std::runtime_error("DeftTree: failed to publish installed leaf entry");
  }
  entry->lv = desired;
  co_return true;
}

task<DeftTree::SearchResult> DeftTree::page_search(
    DeftKey key, LeafReadMode leaf_read_mode) {
  SearchResult result;
  DeftAddr addr = root_cache_;
  if (addr == kNullAddr) {
    addr = co_await read_u64(layout_.root_ptr_offset());
    root_cache_ = addr;
  }
  if (addr == kNullAddr) co_return result;

  int level_hint = -1;
  DeftKey range_low = kDeftMinKey;
  DeftKey range_high = kDeftMaxKey;

  while (addr != kNullAddr) {
    const DeftAddr tagged_addr = addr;
    DeftAddr page_addr = deft_addr_offset(tagged_addr);
    const bool root_candidate = result.path.empty();

    const uint8_t hinted_read_gran = deft_addr_child_read_gran(tagged_addr);
    const uint8_t hinted_version = deft_addr_node_version(tagged_addr);
    const bool can_use_hint =
        (leaf_read_mode != LeafReadMode::AddressOnly ||
         options_.unsafe_write_partial_search) &&
        level_hint > 0 &&
        hinted_read_gran != kDeftReadGranFull;
    std::memset(leaf_buf0(), 0, kPageSize);
    Header* hdr = reinterpret_cast<Header*>(leaf_buf0());
    InternalReadSpan span;
    uint8_t expected_version = 0;
    uint8_t current_level = 0;
    bool has_header = false;
    bool full_page_loaded = false;

    if (can_use_hint) {
      hdr->version = hinted_version;
      hdr->read_gran = hinted_read_gran;
      hdr->level = static_cast<uint8_t>(level_hint);
      hdr->lowest = range_low;
      hdr->highest = range_high;
      span = internal_read_span(*hdr, key);
      const size_t offset = internal_read_span_offset(span);
      co_await client_->rdma_ctx()->read(
          page_addr + offset, reinterpret_cast<char*>(leaf_buf0()) + offset,
          internal_read_span_bytes(span), DeftRdmaPurpose::Page);
      expected_version = hinted_version;
      current_level = static_cast<uint8_t>(level_hint);
    } else if (leaf_read_mode == LeafReadMode::AddressOnly) {
      co_await acquire_page_lock(page_addr, LockMode::Shared);
      co_await client_->rdma_ctx()->read(page_addr, leaf_buf0(),
                                         sizeof(Header),
                                         DeftRdmaPurpose::Page);
      has_header = true;
      if (root_candidate && hdr->is_root == 0) {
        const DeftAddr current_root =
            co_await read_u64(layout_.root_ptr_offset());
        if (current_root != kNullAddr &&
            deft_addr_offset(current_root) != page_addr) {
          co_await release_page_lock(page_addr, LockMode::Shared);
          root_cache_ = current_root;
          addr = current_root;
          level_hint = -1;
          range_low = kDeftMinKey;
          range_high = kDeftMaxKey;
          continue;
        }
      }
      while (key_moved_to_right_sibling(*hdr, key)) {
        ++stats_.internal_right_link_follows;
        const Header left_hdr = *hdr;
        const DeftAddr left_addr = page_addr;
        const DeftAddr left_child_addr =
            child_addr_from_header(left_addr, left_hdr);
        addr = hdr->sibling_ptr;
        const DeftAddr sibling_addr = deft_addr_offset(addr);
        co_await release_page_lock(page_addr, LockMode::Shared);
        page_addr = sibling_addr;
        level_hint = static_cast<int>(hdr->level);
        range_low = hdr->highest;
        std::memset(leaf_buf0(), 0, kPageSize);
        co_await acquire_page_lock(page_addr, LockMode::Shared);
        co_await client_->rdma_ctx()->read(page_addr, leaf_buf0(),
                                           sizeof(Header),
                                           DeftRdmaPurpose::Page);
        hdr = reinterpret_cast<Header*>(leaf_buf0());
        if (!result.internal_right_link_source.valid && hdr->level > 0) {
          result.internal_right_link_source = InternalRightLinkSource{
              true,
              hdr->level,
              left_child_addr,
              left_hdr.lowest,
              child_addr_from_header(sibling_addr, *hdr),
              hdr->lowest};
        }
      }

      if (hdr->level == 0) {
        const DeftAddr leaf_addr = deft_addr_offset(hdr->my_addr);
        const DeftAddr resolved_addr =
            leaf_addr == kNullAddr ? deft_addr_offset(addr) : leaf_addr;
        const DeftAddr resolved_child =
            child_addr_from_header(resolved_addr, *hdr);
        co_await release_page_lock(page_addr, LockMode::Shared);
        result.leaf_addr = resolved_child;
        result.leaf = leaf_buf0();
        co_return result;
      }

      current_level = hdr->level;
      span = internal_read_span(*hdr, key);
      expected_version = hdr->version;
      if (span.read_gran == kDeftReadGranFull) {
        co_await client_->rdma_ctx()->read(page_addr, leaf_buf0(), kPageSize,
                                           DeftRdmaPurpose::Page);
        hdr = reinterpret_cast<Header*>(leaf_buf0());
        expected_version = hdr->version;
        full_page_loaded = true;
      } else {
        const size_t offset = internal_read_span_offset(span);
        co_await client_->rdma_ctx()->read(
            page_addr + offset, reinterpret_cast<char*>(leaf_buf0()) + offset,
            internal_read_span_bytes(span), DeftRdmaPurpose::Page);
      }
      co_await release_page_lock(page_addr, LockMode::Shared);
    } else {
      co_await acquire_page_lock_and_read(
          page_addr, LockMode::Shared, false, page_addr, leaf_buf0(),
          kPageSize);
      co_await release_page_lock(page_addr, LockMode::Shared);
      full_page_loaded = true;
      has_header = true;
      if (root_candidate && hdr->is_root == 0) {
        const DeftAddr current_root =
            co_await read_u64(layout_.root_ptr_offset());
        if (current_root != kNullAddr &&
            deft_addr_offset(current_root) != page_addr) {
          root_cache_ = current_root;
          addr = current_root;
          level_hint = -1;
          range_low = kDeftMinKey;
          range_high = kDeftMaxKey;
          continue;
        }
      }
      while (key_moved_to_right_sibling(*hdr, key)) {
        ++stats_.internal_right_link_follows;
        const Header left_hdr = *hdr;
        const DeftAddr left_addr = page_addr;
        const DeftAddr left_child_addr =
            child_addr_from_header(left_addr, left_hdr);
        addr = hdr->sibling_ptr;
        const DeftAddr sibling_addr = deft_addr_offset(addr);
        page_addr = sibling_addr;
        level_hint = static_cast<int>(hdr->level);
        range_low = hdr->highest;
        std::memset(leaf_buf0(), 0, kPageSize);
        co_await acquire_page_lock_and_read(
            sibling_addr, LockMode::Shared, false, sibling_addr, leaf_buf0(),
            kPageSize);
        co_await release_page_lock(sibling_addr, LockMode::Shared);
        full_page_loaded = true;
        hdr = reinterpret_cast<Header*>(leaf_buf0());
        if (!result.internal_right_link_source.valid && hdr->level > 0) {
          result.internal_right_link_source = InternalRightLinkSource{
              true,
              hdr->level,
              left_child_addr,
              left_hdr.lowest,
              child_addr_from_header(sibling_addr, *hdr),
              hdr->lowest};
        }
      }

      if (hdr->level == 0) {
        const DeftAddr leaf_addr = deft_addr_offset(hdr->my_addr);
        const DeftAddr resolved_addr =
            leaf_addr == kNullAddr ? deft_addr_offset(addr) : leaf_addr;
        DeftAddr resolved_child = child_addr_from_header(resolved_addr, *hdr);
        if (leaf_read_mode == LeafReadMode::FullPage && !full_page_loaded) {
          co_await read_page(resolved_addr, leaf_buf0());
          hdr = reinterpret_cast<Header*>(leaf_buf0());
          resolved_child = child_addr_from_header(resolved_addr, *hdr);
        } else if (leaf_read_mode == LeafReadMode::BucketPair &&
                   !full_page_loaded) {
          co_await read_leaf_bucket_pair(resolved_addr, key, leaf_buf0());
        }
        result.leaf_addr = resolved_child;
        result.leaf = leaf_buf0();
        co_return result;
      }

      current_level = hdr->level;
      span = internal_read_span(*hdr, key);
      expected_version = hdr->version;
      if (span.read_gran == kDeftReadGranFull && !full_page_loaded) {
        co_await read_page(page_addr, leaf_buf0());
        hdr = reinterpret_cast<Header*>(leaf_buf0());
        expected_version = hdr->version;
      } else {
        const size_t offset = internal_read_span_offset(span);
        co_await client_->rdma_ctx()->read(
            page_addr + offset, reinterpret_cast<char*>(leaf_buf0()) + offset,
            internal_read_span_bytes(span), DeftRdmaPurpose::Page);
      }
    }

    result.path.push_back(
        PathFrame{page_addr, current_level,
                  has_header ? hdr->lowest : range_low,
                  has_header ? hdr->highest : range_high});
    const InternalPage* internal =
        reinterpret_cast<const InternalPage*>(leaf_buf0());
    if (!internal_span_consistent(*internal, span, expected_version)) {
      co_await client_->rdma_ctx()->client()->yield();
      result.path.pop_back();
      addr = deft_addr_with_child_meta(page_addr, hinted_version,
                                       kDeftReadGranFull);
      continue;
    }

    if (has_header && !key_in_page_range(*hdr, key)) {
      co_await client_->rdma_ctx()->client()->yield();
      result.path.pop_back();
      addr = deft_addr_with_child_meta(page_addr, hdr->version,
                                       kDeftReadGranFull);
      continue;
    }

    InternalChildSearch child = find_child_with_bounds(*internal, key, span);
    if (deft_addr_is_null(child.addr) &&
        span.read_gran != kDeftReadGranFull) {
      co_await read_page(page_addr, leaf_buf0());
      hdr = reinterpret_cast<Header*>(leaf_buf0());
      span = InternalReadSpan{};
      expected_version = hdr->version;
      result.path.back() =
          PathFrame{page_addr, hdr->level, hdr->lowest, hdr->highest};
      internal = reinterpret_cast<const InternalPage*>(leaf_buf0());
      if (!internal_span_consistent(*internal, span, expected_version)) {
        co_await client_->rdma_ctx()->client()->yield();
        result.path.pop_back();
        addr = deft_addr_with_child_meta(page_addr, hdr->version,
                                         kDeftReadGranFull);
        continue;
      }
      child = find_child_with_bounds(*internal, key, span);
    }
    if (deft_addr_is_null(child.addr)) co_return result;
    // A level-1 page reached through an internal right-link may still be
    // invisible from its parent; cache it only after the write path repairs
    // and rediscovers it from the root.
    const bool allow_write_cache_fill =
        leaf_read_mode != LeafReadMode::AddressOnly ||
        options_.unsafe_write_cache_fast_path;
    if (index_cache_ && allow_write_cache_fill &&
        current_level == 1 &&
        !result.internal_right_link_source.valid) {
      if (span.read_gran == kDeftReadGranFull) {
        client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return index_cache_->add_to_cache(*internal, key); });
      } else {
        Header cache_hdr = *hdr;
        cache_hdr.my_addr = deft_addr_offset(page_addr);
        const int group =
            internal_key_group(key, cache_hdr.lowest, cache_hdr.highest);
        client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheFill, [&]() -> decltype(auto) { return index_cache_->add_sub_node(page_addr, cache_hdr, key, group, span,
                                   *internal); });
      }
    }
    if (!child.upper_known) {
      child.addr = deft_addr_with_child_meta(
          child.addr, deft_addr_node_version(child.addr), kDeftReadGranFull);
    }
    addr = child.addr;
    level_hint = static_cast<int>(current_level) - 1;
    range_low = child.lower;
    range_high = child.upper;

    if (level_hint == 0) {
      SearchResult leaf = co_await leaf_page_search_from(
          addr, result.path, key, leaf_read_mode, -1, {});
      if (!deft_addr_is_null(leaf.leaf_addr)) co_return leaf;

      co_await client_->rdma_ctx()->client()->yield();
      result.path.clear();
      addr = co_await read_u64(layout_.root_ptr_offset());
      root_cache_ = addr;
      level_hint = -1;
      range_low = kDeftMinKey;
      range_high = kDeftMaxKey;
      continue;
    }
  }

  co_return result;
}

task<std::vector<DeftTree::PathFrame>> DeftTree::recover_parent_path(
    DeftKey key, uint8_t child_level, DeftAddr child_addr) {
  std::vector<PathFrame> path;
  DeftAddr addr = co_await read_u64(layout_.root_ptr_offset());
  while (addr != kNullAddr) {
    DeftAddr page_addr = deft_addr_offset(addr);
    co_await read_page(page_addr, leaf_buf1());
    Header* hdr = reinterpret_cast<Header*>(leaf_buf1());
    while (key_moved_to_right_sibling(*hdr, key)) {
      ++stats_.internal_right_link_follows;
      addr = hdr->sibling_ptr;
      page_addr = deft_addr_offset(addr);
      co_await read_page(page_addr, leaf_buf1());
      hdr = reinterpret_cast<Header*>(leaf_buf1());
    }

    if (hdr->level == 0 || hdr->level <= child_level) {
      co_return std::vector<PathFrame>{};
    }

    path.push_back(PathFrame{page_addr, hdr->level, hdr->lowest,
                             hdr->highest});
    const InternalPage* internal =
        reinterpret_cast<const InternalPage*>(leaf_buf1());
    if (hdr->level == static_cast<uint8_t>(child_level + 1)) {
      if (!deft_addr_is_null(child_addr) &&
          !internal_page_has_child_addr(*internal, child_addr)) {
        co_return std::vector<PathFrame>{};
      }
      co_return path;
    }

    addr = find_child_addr_by_read_gran(*internal, key);
  }
  co_return std::vector<PathFrame>{};
}

task<DeftTree::SplitResult> DeftTree::split_leaf_and_insert(
    const SearchResult& target, DeftKey key, DeftValue value) {
  if (target.leaf == nullptr || target.leaf_addr == kNullAddr) {
    throw std::runtime_error("DeftTree: split_leaf called without a leaf");
  }
  ++stats_.leaf_splits;

  LeafPage old_leaf = *target.leaf;
  auto entries = build_leaf_split_entries(old_leaf, key, value);
  bool inserted = true;

  std::optional<size_t> split_pos =
      find_leaf_split_pos(entries, old_leaf.hdr.lowest, old_leaf.hdr.highest);
  if (!split_pos.has_value()) {
    entries = collect_leaf_entries(old_leaf);
    std::sort(entries.begin(), entries.end(),
              [](const LeafEntry& a, const LeafEntry& b) {
                return a.key < b.key;
              });
    split_pos =
        find_leaf_split_pos(entries, old_leaf.hdr.lowest, old_leaf.hdr.highest);
    if (!split_pos.has_value()) {
      throw std::runtime_error(
          "DeftTree: existing leaf has no hash-feasible split point");
    }
    inserted = false;
  }

  const DeftKey split_key = entries[*split_pos].key;
  const DeftAddr sibling_addr = co_await allocate_page();

  LeafPage* left = leaf_buf0();
  LeafPage* right = leaf_buf1();
  init_leaf_page(*left, target.leaf_addr, old_leaf.hdr.lowest, split_key, 0);
  init_leaf_page(*right, sibling_addr, split_key, old_leaf.hdr.highest, 0);
  right->hdr.sibling_ptr = old_leaf.hdr.sibling_ptr;
  left->hdr.sibling_ptr = sibling_addr;

  if (!fill_leaf_entries(*left, entries, 0, *split_pos) ||
      !fill_leaf_entries(*right, entries, *split_pos, entries.size())) {
    throw std::runtime_error("DeftTree: leaf bucket overflow on split");
  }
  if (!inserted) {
    // The 8-slot bucket layout can make the 61-entry "old leaf + new key" set
    // temporarily unsplittable even though the old 60-entry leaf can be split.
    // Do not publish a split that drops the triggering insert and relies on an
    // outer retry: concurrent writers may move the range again before that retry
    // lands.  After the old entries are divided, install the triggering key into
    // the child that owns its range.
    LeafEntry retry_entry =
        make_leaf_entry(key, normalize_leaf_value(value), old_leaf.hdr.version);
    LeafPage* owner = key < split_key ? left : right;
    if (!place_leaf_entry(*owner, retry_entry)) {
      throw std::runtime_error(
          "DeftTree: fallback leaf split still has no room for insert");
    }
    inserted = true;
  }

  const uint8_t next_version = static_cast<uint8_t>(old_leaf.hdr.version + 1);
  set_leaf_page_version(*left, next_version);
  set_leaf_page_version(*right, next_version);
  co_await write_page_pair_and_unlock(sibling_addr, right, target.leaf_addr,
                                      left, target.leaf_addr,
                                      LockMode::Exclusive);

  const DeftAddr left_child_addr =
      child_addr_from_header(target.leaf_addr, left->hdr);
  const DeftAddr right_child_addr =
      child_addr_from_header(sibling_addr, right->hdr);
  co_return SplitResult{split_key, left->hdr.lowest, left_child_addr,
                        right_child_addr, inserted};
}

task<> DeftTree::insert_into_parent(std::vector<PathFrame> path, int parent_pos,
                                    uint8_t child_level, DeftKey split_key,
                                    DeftAddr right_addr,
                                    DeftKey left_child_key,
                                    DeftAddr left_child_addr) {
  const int level_parent_pos =
      path_pos_for_level(path, static_cast<uint8_t>(child_level + 1));
  if (level_parent_pos >= 0) parent_pos = level_parent_pos;

  if (parent_pos < 0) {
    const DeftAddr old_root = co_await read_u64(layout_.root_ptr_offset());
    InternalPage* root = internal_buf0();
    DeftAddr left_addr = left_child_addr;

    if (old_root != kNullAddr) {
      co_await read_page(old_root, leaf_buf1());
      Header* old_hdr = reinterpret_cast<Header*>(leaf_buf1());
      if (old_hdr->level > child_level) {
        const DeftKey recovery_key =
            deft_addr_is_null(left_child_addr) ? split_key : left_child_key;
        if (co_await insert_into_recovered_parent(
                child_level, recovery_key, split_key, right_addr,
                left_child_key, left_child_addr,
                kDefaultParentRecoveryBudget)) {
          co_return;
        }
        throw std::runtime_error(
            "DeftTree: missing parent path for non-root split");
      }
      if (deft_addr_is_null(left_addr)) {
        left_addr = child_addr_from_header(old_root, *old_hdr);
      }
    }
    if (deft_addr_is_null(left_addr)) left_addr = old_root;

    const DeftAddr new_root_addr = co_await allocate_page();
    ++stats_.root_splits;
    init_internal_root_page(*root, new_root_addr,
                            static_cast<uint8_t>(child_level + 1), left_addr,
                            split_key, right_addr);
    co_await write_page(new_root_addr, root);
    if (co_await install_root_ptr(old_root, new_root_addr)) {
      co_return;
    }

    const DeftKey recovery_key =
        deft_addr_is_null(left_addr) ? split_key : left_child_key;
    if (co_await insert_into_recovered_parent(
            child_level, recovery_key, split_key, right_addr, left_child_key,
            left_addr, kDefaultParentRecoveryBudget)) {
      co_return;
    }
    throw std::runtime_error(
        "DeftTree: root CAS failed and parent recovery failed");
  }

  const DeftAddr parent_addr = path[static_cast<size_t>(parent_pos)].addr;
  co_await insert_into_internal_or_split(parent_addr, std::move(path),
                                         parent_pos, child_level, split_key,
                                         right_addr, left_child_key,
                                         left_child_addr);
}

task<bool> DeftTree::insert_into_recovered_parent(
    uint8_t child_level, DeftKey recovery_key, DeftKey split_key,
    DeftAddr right_addr, DeftKey left_child_key, DeftAddr left_child_addr,
    int recovery_budget) {
  if (recovery_budget <= 0) {
    ++stats_.parent_recovery_budget_exhausted;
    ++stats_.parent_recovery_failures;
    co_return false;
  }

  ++stats_.parent_recovery_attempts;
  std::vector<PathFrame> recovered_path =
      co_await recover_parent_path(recovery_key, child_level, left_child_addr);
  if (recovered_path.empty() && !deft_addr_is_null(left_child_addr)) {
    // The child can be the very right-link sibling that is still missing from
    // its parent.  In that case a strict child-address recovery cannot succeed
    // yet; recover the candidate parent by key and let the normal missing-child
    // repair path stitch the predecessor chain before retrying this insert.
    recovered_path =
        co_await recover_parent_path(recovery_key, child_level, kNullAddr);
  }
  if (recovered_path.empty()) {
    ++stats_.parent_recovery_failures;
    co_return false;
  }

  const int recovered_parent_pos =
      path_pos_for_level(recovered_path, static_cast<uint8_t>(child_level + 1));
  if (recovered_parent_pos < 0) {
    ++stats_.parent_recovery_failures;
    co_return false;
  }

  ++stats_.parent_recovery_successes;
  const DeftAddr parent_addr =
      recovered_path[static_cast<size_t>(recovered_parent_pos)].addr;
  co_await insert_into_internal_or_split(
      parent_addr, std::move(recovered_path), recovered_parent_pos,
      child_level, split_key, right_addr, left_child_key, left_child_addr,
      recovery_budget - 1);
  co_return true;
}

task<> DeftTree::insert_into_internal_or_split(
    DeftAddr parent_addr, std::vector<PathFrame> path, int parent_pos,
    uint8_t child_level, DeftKey split_key, DeftAddr right_addr,
    DeftKey left_child_key, DeftAddr left_child_addr, int recovery_budget,
    InternalRightLinkSource parent_link_source) {
  co_await acquire_page_lock_and_read(parent_addr, LockMode::Exclusive, false,
                                      deft_addr_offset(parent_addr),
                                      internal_buf0(), kPageSize);
  InternalPage& parent = *internal_buf0();
  const DeftKey recovery_key =
      deft_addr_is_null(left_child_addr) ? split_key : left_child_key;
  const uint8_t expected_level = static_cast<uint8_t>(child_level + 1);
  if (parent.hdr.level != expected_level) {
    ++stats_.stale_parent_retries;
    co_await release_page_lock(parent_addr, LockMode::Exclusive);
    if (recovery_budget > 0 &&
        co_await insert_into_recovered_parent(child_level, recovery_key,
                                              split_key, right_addr,
                                              left_child_key,
                                              left_child_addr,
                                              recovery_budget)) {
      co_return;
    }
    throw std::runtime_error("DeftTree: parent level mismatch");
  }

  if (parent_link_source.valid && recovery_budget > 0) {
    const DeftAddr current_child =
        child_addr_from_header(parent_addr, parent.hdr);
    if (!deft_addr_is_null(parent_link_source.left_child_addr) &&
        !deft_addr_is_null(current_child) &&
        parent.hdr.lowest != kDeftMinKey) {
      ++stats_.internal_parent_link_repairs;
      const int grandparent_pos = path_pos_for_level(
          path, static_cast<uint8_t>(parent.hdr.level + 1));
      co_await release_page_lock(parent_addr, LockMode::Exclusive);
      co_await insert_into_parent(
          path, grandparent_pos, parent.hdr.level, parent.hdr.lowest,
          current_child, parent_link_source.left_lowest,
          parent_link_source.left_child_addr);
      co_await insert_into_internal_or_split(
          parent_addr, std::move(path), parent_pos, child_level, split_key,
          right_addr, left_child_key, left_child_addr, recovery_budget - 1);
      co_return;
    }
  }

  if (parent_pos >= 0 && parent_pos < static_cast<int>(path.size())) {
    path[static_cast<size_t>(parent_pos)] =
        PathFrame{parent_addr, parent.hdr.level, parent.hdr.lowest,
                  parent.hdr.highest};
  }

  const auto current_as_right_link_source = [&]() {
    return InternalRightLinkSource{
        true,
        parent.hdr.level,
        child_addr_from_header(parent_addr, parent.hdr),
        parent.hdr.lowest,
        kNullAddr,
        kDeftMinKey};
  };

  if (!deft_addr_is_null(right_addr) &&
      internal_page_has_child_addr(parent, right_addr)) {
    if (!deft_addr_is_null(left_child_addr)) {
      DeftAddr* left_slot =
          find_internal_child_ptr(parent, left_child_key, left_child_addr);
      if (left_slot != nullptr) {
        const DeftAddr clean = deft_addr_child_ptr(left_child_addr);
        const DeftAddr desired =
            left_slot == &parent.hdr.leftmost_ptr
                ? clean
                : deft_addr_replace_child_ptr(*left_slot, clean);
        co_await cas_internal_ptr(parent_addr, &parent, left_slot, desired);
      }
    }
    ++stats_.parent_duplicate_inserts;
    co_await release_page_lock(parent_addr, LockMode::Exclusive);
    co_return;
  }

  const InternalParentRoute route = classify_internal_parent_route(
      parent.hdr, split_key, left_child_key, left_child_addr);
  if (!deft_addr_is_null(left_child_addr) &&
      route != InternalParentRoute::FollowSiblingWithLeftChild &&
      !internal_page_has_child_addr(parent, left_child_addr)) {
    if (!deft_addr_is_null(parent.hdr.sibling_ptr)) {
      const DeftAddr sibling_addr = deft_addr_offset(parent.hdr.sibling_ptr);
      ++stats_.parent_sibling_follows;
      const InternalRightLinkSource source = current_as_right_link_source();
      co_await release_page_lock(parent_addr, LockMode::Exclusive);
      co_await insert_into_internal_or_split(
          sibling_addr, std::move(path), parent_pos, child_level, split_key,
          right_addr, left_child_key, left_child_addr, recovery_budget,
          source);
      co_return;
    }
    InternalPage parent_snapshot = parent;
    ++stats_.stale_parent_retries;
    co_await release_page_lock(parent_addr, LockMode::Exclusive);
    if (co_await repair_missing_left_child_from_parent(
            parent_addr, parent_snapshot, path, parent_pos, child_level,
            left_child_key, left_child_addr, recovery_budget)) {
      if (recovery_budget > 0 &&
          co_await insert_into_recovered_parent(child_level, recovery_key,
                                                split_key, right_addr,
                                                left_child_key,
                                                left_child_addr,
                                                recovery_budget - 1)) {
        co_return;
      }
    }
    if (recovery_budget > 0 &&
        co_await insert_into_recovered_parent(child_level, recovery_key,
                                              split_key, right_addr,
                                              left_child_key,
                                              left_child_addr,
                                              recovery_budget)) {
      co_return;
    }
    throw std::runtime_error("DeftTree: parent does not own left child");
  }

  if (route == InternalParentRoute::FollowSiblingWithLeftChild) {
    if (deft_addr_is_null(parent.hdr.sibling_ptr)) {
      co_await release_page_lock(parent_addr, LockMode::Exclusive);
      if (recovery_budget > 0 &&
          co_await insert_into_recovered_parent(child_level, recovery_key,
                                                split_key, right_addr,
                                                left_child_key,
                                                left_child_addr,
                                                recovery_budget)) {
        co_return;
      }
      throw std::runtime_error(
          "DeftTree: parent left child update crossed range without sibling");
    }
    const DeftAddr sibling_addr = deft_addr_offset(parent.hdr.sibling_ptr);
    ++stats_.parent_sibling_follows;
    const InternalRightLinkSource source = current_as_right_link_source();
    co_await release_page_lock(parent_addr, LockMode::Exclusive);
    co_await insert_into_internal_or_split(
        sibling_addr, std::move(path), parent_pos, child_level, split_key,
        right_addr, left_child_key, left_child_addr, recovery_budget, source);
    co_return;
  }

  if (route == InternalParentRoute::FollowSiblingAfterLeftUpdate) {
    if (!deft_addr_is_null(left_child_addr)) {
      DeftAddr* left_slot =
          find_internal_child_ptr(parent, left_child_key, left_child_addr);
      if (left_slot != nullptr) {
        const DeftAddr clean = deft_addr_child_ptr(left_child_addr);
        const DeftAddr desired =
            left_slot == &parent.hdr.leftmost_ptr
                ? clean
                : deft_addr_replace_child_ptr(*left_slot, clean);
        co_await cas_internal_ptr(parent_addr, &parent, left_slot, desired);
      }
    }
    if (deft_addr_is_null(parent.hdr.sibling_ptr)) {
      co_await release_page_lock(parent_addr, LockMode::Exclusive);
      if (recovery_budget > 0 &&
          co_await insert_into_recovered_parent(child_level, recovery_key,
                                                split_key, right_addr,
                                                left_child_key,
                                                left_child_addr,
                                                recovery_budget)) {
        co_return;
      }
      throw std::runtime_error(
          "DeftTree: internal insert crossed range without sibling");
    }
    const DeftAddr sibling_addr = deft_addr_offset(parent.hdr.sibling_ptr);
    ++stats_.parent_sibling_follows;
    const InternalRightLinkSource source = current_as_right_link_source();
    co_await release_page_lock(parent_addr, LockMode::Exclusive);
    co_await insert_into_internal_or_split(
        sibling_addr, std::move(path), parent_pos, child_level, split_key,
        right_addr, kDeftMinKey, kNullAddr, recovery_budget, source);
    co_return;
  }

  if (route == InternalParentRoute::BelowRange) {
    ++stats_.stale_parent_retries;
    co_await release_page_lock(parent_addr, LockMode::Exclusive);
    if (recovery_budget > 0 &&
        co_await insert_into_recovered_parent(child_level, recovery_key,
                                              split_key, right_addr,
                                              left_child_key,
                                              left_child_addr,
                                              recovery_budget)) {
      co_return;
    }
    throw std::runtime_error("DeftTree: internal insert fell below parent");
  }

  if (internal_record_count(parent) < kInternalCardinality) {
    InternalInsertResult insert = co_await try_insert_internal_entry_cas8(
        parent, parent_addr, split_key, right_addr, left_child_key,
        left_child_addr);
    if (insert.stale_parent) {
      ++stats_.stale_parent_retries;
      co_await release_page_lock(parent_addr, LockMode::Exclusive);
      if (recovery_budget > 0 &&
          co_await insert_into_recovered_parent(child_level, recovery_key,
                                                split_key, right_addr,
                                                left_child_key,
                                                left_child_addr,
                                                recovery_budget)) {
        co_return;
      }
      throw std::runtime_error("DeftTree: parent left child pointer missing");
    }
    if (insert.inserted) {
      if (index_cache_ && parent.hdr.level == 1 &&
          !options_.unsafe_write_cache_fast_path) {
        client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(parent.hdr.lowest, parent.hdr.highest); });
      }
      co_await release_page_lock(parent_addr, LockMode::Exclusive);
      if (insert.refresh_ancestor) {
        co_await refresh_ancestor_child_hint(path, parent_pos, parent_addr,
                                             insert.child_hdr);
      }
      co_return;
    }
  }

  update_internal_child_ptr(parent, left_child_key, left_child_addr);
  auto entries = collect_internal_entries(parent);
  entries.push_back(InternalEntry{deft_addr_child_ptr(right_addr), split_key});
  std::sort(entries.begin(), entries.end(),
            [](const InternalEntry& a, const InternalEntry& b) {
              return a.key < b.key;
            });
  if (entries.size() != kInternalCardinality + 1) {
    co_await release_page_lock(parent_addr, LockMode::Exclusive);
    throw std::runtime_error(
        "DeftTree: internal split expected one overflow entry, got " +
        std::to_string(entries.size()));
  }

  co_await split_internal_and_propagate(parent, parent_addr, std::move(path),
                                        parent_pos, child_level,
                                        std::move(entries));
}

task<DeftTree::InternalInsertResult> DeftTree::try_insert_internal_entry_cas8(
    InternalPage& parent, DeftAddr parent_addr, DeftKey split_key,
    DeftAddr right_addr, DeftKey left_child_key, DeftAddr left_child_addr) {
  InternalInsertResult result;
  InternalInsertWindow window;
  if (!find_internal_insert_window(parent, split_key, window)) {
    co_return result;
  }

  DeftAddr* left_slot = nullptr;
  if (!deft_addr_is_null(left_child_addr)) {
    left_slot = find_internal_child_ptr(parent, left_child_key,
                                        left_child_addr);
    if (left_slot != nullptr) {
      const DeftAddr clean = deft_addr_child_ptr(left_child_addr);
      const DeftAddr desired =
          left_slot == &parent.hdr.leftmost_ptr
              ? clean
              : deft_addr_replace_child_ptr(*left_slot, clean);
      co_await cas_internal_ptr(parent_addr, &parent, left_slot, desired);
    }
  }

  int insert_idx = window.empty_idx;
  const int last_idx = window.begin + window.count - 1;
  if (last_idx < 0 || last_idx >= static_cast<int>(kInternalCardinality)) {
    throw std::runtime_error("DeftTree: invalid internal insert window");
  }

  if (!deft_addr_is_null(parent.records[last_idx].ptr) &&
      split_key > parent.records[last_idx].key) {
    const InternalEntry guard = parent.records[last_idx];
    co_await publish_internal_entry_cas8(parent_addr, &parent, insert_idx,
                                        guard.key, guard.ptr);
    insert_idx = last_idx;
  } else if (deft_addr_is_null(parent.records[last_idx].ptr) &&
             split_key > parent.records[last_idx].key) {
    insert_idx = last_idx;
  }

  co_await publish_internal_entry_cas8(parent_addr, &parent, insert_idx,
                                      split_key, right_addr);

  if (parent.hdr.read_gran != window.read_gran) {
    parent.hdr.read_gran = window.read_gran;
    co_await client_->rdma_ctx()->write(deft_addr_offset(parent_addr) +
                                            offsetof(InternalPage, hdr),
                                        &parent.hdr, sizeof(Header),
                                        DeftRdmaPurpose::Page);
    result.refresh_ancestor = true;
    result.child_hdr = parent.hdr;
  }

  result.inserted = true;
  co_return result;
}

task<> DeftTree::publish_internal_entry_cas8(
    DeftAddr parent_addr, InternalPage* page, int record_idx, DeftKey key,
    DeftAddr child_addr) {
  if (page == nullptr || record_idx < 0 ||
      record_idx >= static_cast<int>(kInternalCardinality)) {
    throw std::runtime_error("DeftTree: invalid internal publish slot");
  }

  InternalEntry* entry = &page->records[record_idx];
  InternalEntry placeholder;
  placeholder.ptr = internal_null_ptr_for_slot(page->hdr, record_idx);
  placeholder.key = key;
  const size_t entry_offset =
      checked_internal_offset(page, entry, sizeof(*entry));
  *entry = placeholder;
  co_await client_->rdma_ctx()->write(deft_addr_offset(parent_addr) +
                                          entry_offset,
                                      entry, sizeof(*entry),
                                      DeftRdmaPurpose::Page);

  const DeftAddr desired =
      internal_child_ptr_for_slot(page->hdr, record_idx, child_addr);
  uint64_t expected = placeholder.ptr;
  const bool ok = co_await client_->rdma_ctx()->cas(
      deft_addr_offset(parent_addr) + entry_offset +
          offsetof(InternalEntry, ptr),
      expected, desired, DeftRdmaPurpose::Publish);
  if (!internal_ptr_cas_published(ok, expected, desired)) {
    throw std::runtime_error(
        "DeftTree: failed to publish internal entry ptr expected=" +
        std::to_string(placeholder.ptr) +
        " observed=" + std::to_string(expected) +
        " desired=" + std::to_string(desired));
  }
  entry->ptr = desired;
}

task<> DeftTree::cas_internal_ptr(DeftAddr parent_addr, InternalPage* page,
                                  DeftAddr* slot, DeftAddr desired) {
  if (page == nullptr || slot == nullptr) co_return;
  if (*slot == desired) co_return;

  const size_t slot_offset =
      checked_internal_offset(page, slot, sizeof(*slot));
  uint64_t expected = *slot;
  const bool ok = co_await client_->rdma_ctx()->cas(
      deft_addr_offset(parent_addr) + slot_offset, expected, desired,
      DeftRdmaPurpose::Publish);
  if (!internal_ptr_cas_published(ok, expected, desired)) {
    throw std::runtime_error(
        "DeftTree: failed to update internal child ptr expected=" +
        std::to_string(*slot) + " observed=" + std::to_string(expected) +
        " desired=" + std::to_string(desired));
  }
  *slot = desired;
}

task<> DeftTree::refresh_ancestor_child_hint(
    const std::vector<PathFrame>& path, int child_pos, DeftAddr child_addr,
    const Header& child_hdr) {
  if (child_pos <= 0) co_return;
  DeftAddr target_addr =
      path[static_cast<size_t>(child_pos - 1)].addr;
  if (deft_addr_is_null(target_addr)) co_return;

  while (true) {
    co_await acquire_page_lock_and_read(target_addr, LockMode::Exclusive, false,
                                        deft_addr_offset(target_addr),
                                        internal_buf1(), kPageSize);
    InternalPage& ancestor = *internal_buf1();
    if (child_hdr.lowest >= ancestor.hdr.highest &&
        !deft_addr_is_null(ancestor.hdr.sibling_ptr)) {
      const DeftAddr sibling_addr = deft_addr_offset(ancestor.hdr.sibling_ptr);
      co_await release_page_lock(target_addr, LockMode::Exclusive);
      target_addr = sibling_addr;
      continue;
    }
    if (child_hdr.lowest < ancestor.hdr.lowest ||
        child_hdr.lowest >= ancestor.hdr.highest) {
      co_await release_page_lock(target_addr, LockMode::Exclusive);
      throw std::runtime_error("DeftTree: ancestor hint target outside range");
    }

    const DeftAddr child_hint = child_addr_from_header(child_addr, child_hdr);
    DeftAddr* child_slot =
        find_internal_child_ptr(ancestor, child_hdr.lowest, child_hint);
    if (child_slot == nullptr) {
      co_await release_page_lock(target_addr, LockMode::Exclusive);
      co_return;
    }
    const DeftAddr desired =
        child_slot == &ancestor.hdr.leftmost_ptr
            ? deft_addr_child_ptr(child_hint)
            : deft_addr_replace_child_ptr(*child_slot,
                                          deft_addr_child_ptr(child_hint));
    co_await cas_internal_ptr(target_addr, &ancestor, child_slot, desired);
    ++stats_.ancestor_hint_refreshes;
    co_await release_page_lock(target_addr, LockMode::Exclusive);
    co_return;
  }
}

task<> DeftTree::split_internal_and_propagate(
    InternalPage& node, DeftAddr node_addr, std::vector<PathFrame> path,
    int parent_pos, uint8_t child_level, std::vector<InternalEntry> entries) {
  ++stats_.internal_splits;
  const InternalSplitPlan split = plan_internal_split(entries);
  const InternalEntry promote = split.promote;
  const DeftAddr sibling_addr = co_await allocate_page();

  InternalPage* left = internal_buf0();
  InternalPage* right = internal_buf1();
  const Header old_hdr = node.hdr;
  if (index_cache_ && old_hdr.level == 1 &&
      !options_.unsafe_write_cache_fast_path) {
    client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(old_hdr.lowest, old_hdr.highest); });
  }
  const bool create_new_root = old_hdr.is_root != 0;
  init_internal_page(*left, node_addr, old_hdr.level, old_hdr.lowest,
                     promote.key, create_new_root ? 0 : old_hdr.is_root);
  init_internal_page(*right, sibling_addr, old_hdr.level, promote.key,
                     old_hdr.highest, 0);
  left->hdr.leftmost_ptr = deft_addr_child_ptr(old_hdr.leftmost_ptr);
  left->hdr.sibling_ptr = sibling_addr;
  right->hdr.leftmost_ptr = deft_addr_child_ptr(promote.ptr);
  right->hdr.sibling_ptr = old_hdr.sibling_ptr;

  rearrange_internal_split_records(*left, split.left_entries, old_hdr.lowest,
                                   promote.key);
  rearrange_internal_split_records(*right, split.right_entries, promote.key,
                                   old_hdr.highest);
  const uint8_t next_version = static_cast<uint8_t>(old_hdr.version + 1);
  set_internal_page_version(*left, next_version);
  set_internal_page_version(*right, next_version);
  const DeftAddr left_child_addr =
      child_addr_from_header(node_addr, left->hdr);
  const DeftAddr right_child_addr =
      child_addr_from_header(sibling_addr, right->hdr);

  co_await write_page_pair_and_unlock(sibling_addr, right, node_addr, left,
                                      node_addr, LockMode::Exclusive);

  if (create_new_root) {
    const DeftAddr new_root_addr = co_await allocate_page();
    ++stats_.root_splits;
    InternalPage* root =
        reinterpret_cast<InternalPage*>(local_at(kPageBuf2Offset));
    init_internal_root_page(*root, new_root_addr,
                            static_cast<uint8_t>(old_hdr.level + 1),
                            left_child_addr, promote.key, right_child_addr);
    co_await write_page(new_root_addr, root);
    if (co_await install_root_ptr(node_addr, new_root_addr)) {
      co_return;
    }

    if (co_await insert_into_recovered_parent(
            old_hdr.level, left->hdr.lowest, promote.key, right_child_addr,
            left->hdr.lowest, left_child_addr, kDefaultParentRecoveryBudget)) {
      co_return;
    }
    throw std::runtime_error(
        "DeftTree: internal root CAS failed and parent recovery failed");
  }

  int insert_parent_pos = parent_pos - 1;
  std::vector<PathFrame> recovered_path =
      co_await recover_parent_path(left->hdr.lowest, old_hdr.level,
                                   left_child_addr);
  if (!recovered_path.empty()) {
    path = std::move(recovered_path);
    insert_parent_pos = static_cast<int>(path.size()) - 1;
  }

  co_await insert_into_parent(std::move(path), insert_parent_pos,
                              static_cast<uint8_t>(child_level + 1),
                              promote.key, right_child_addr, left->hdr.lowest,
                              left_child_addr);
}

task<> DeftTree::put_u64(DeftKey key, DeftValue value) {
  value = normalize_leaf_value(value);
  co_await leaf_page_store(key, value);
}

task<> DeftTree::leaf_page_store(DeftKey key, DeftValue value) {
  std::string last_reason = "none";
  DeftAddr last_leaf_addr = kNullAddr;
  DeftKey last_leaf_low = 0;
  DeftKey last_leaf_high = 0;
  uint8_t last_leaf_version = 0;
  DeftAddr next_leaf_start = kNullAddr;
  std::vector<PathFrame> next_leaf_path;
  LeafRightLinkSource next_leaf_source;
  bool bypass_cache_once = false;
  DeftAddr repaired_split_leaf = kNullAddr;
  DeftAddr repaired_split_source = kNullAddr;
  DeftKey repaired_split_low = 0;
  DeftKey repaired_split_high = 0;
  const auto remember_retry = [&](const char* reason,
                                  const SearchResult& target) {
    last_reason = reason;
    last_leaf_addr = target.leaf_addr;
    if (target.leaf != nullptr) {
      last_leaf_low = target.leaf->hdr.lowest;
      last_leaf_high = target.leaf->hdr.highest;
      last_leaf_version = target.leaf->hdr.version;
    }
  };
  const LockMode leaf_fast_write_lock_mode =
      options_.leaf_fast_write_shared_lock ? LockMode::Shared
                                           : LockMode::Exclusive;
  const bool leaf_fast_write_holds_shared =
      leaf_fast_write_lock_mode == LockMode::Shared;

  for (int retry = 0; retry < kMaxLockRetries; ++retry) {
    const bool from_right_link = !deft_addr_is_null(next_leaf_start);
    SearchResult target =
        from_right_link
            ? co_await leaf_page_search_from(next_leaf_start,
                                             std::move(next_leaf_path), key,
                                             LeafReadMode::HeaderOnly, -1,
                                             next_leaf_source)
            : (!bypass_cache_once && options_.unsafe_write_cache_fast_path
                   ? co_await search_leaf_with_cache(
                         key, LeafReadMode::AddressOnly)
                   : co_await page_search(key, LeafReadMode::AddressOnly));
    next_leaf_start = kNullAddr;
    next_leaf_path.clear();
    next_leaf_source = {};
    bypass_cache_once = false;
    if (deft_addr_is_null(target.leaf_addr)) {
      if (from_right_link) {
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
      throw std::runtime_error("DeftTree::leaf_page_store: missing root leaf");
    }
    const auto invalidate_target_cache = [&](bool force_path_range = false) {
      if (!index_cache_) return;
      if (target.from_cache) {
        (void)client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(target.cache_hit); });
        return;
      }
      if (!target.path.empty() &&
          (force_path_range || !options_.unsafe_write_cache_fast_path)) {
        const PathFrame& frame = target.path.back();
        (void)client_->rdma_ctx()->perf.Measure(dmindex::perf::Metric::CacheInvalidate, [&]() -> decltype(auto) { return index_cache_->invalidate(frame.lowest, frame.highest); });
      }
    };
    bool target_has_header = target.leaf != nullptr;
    if (target.from_cache && target.leaf != nullptr) {
      const uint8_t cached_version =
          deft_addr_node_version(target.cache_hit.leaf_addr);
      if (!key_in_page_range(target.leaf->hdr, key) ||
          target.leaf->hdr.version != cached_version) {
        invalidate_target_cache();
        remember_retry("cache_header_version_mismatch", target);
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
    }

    std::memset(leaf_buf0(), 0, kPageSize);
    const size_t bucket_offset =
        leaf_bucket_pair_offset(key_hash_bucket(key));
    co_await acquire_page_lock_and_read(
        target.leaf_addr, leaf_fast_write_lock_mode, false,
        deft_addr_offset(target.leaf_addr) + bucket_offset,
        reinterpret_cast<char*>(leaf_buf0()) + bucket_offset, kReadBucketSize);
    target.leaf = leaf_buf0();
    target_has_header = false;
    LeafSlotLookup lookup;
    if (leaf_bucket_pair_consistent(*target.leaf, key,
                                    deft_addr_node_version(target.leaf_addr))) {
      lookup = find_leaf_slot_for_write(*target.leaf, key);
      if (lookup.match != nullptr) {
        const bool ok =
            co_await cas_leaf_value_and_unlock(target.leaf_addr, target.leaf,
                                               lookup.match, value,
                                               leaf_fast_write_lock_mode);
        if (ok) co_return;
        remember_retry("fast_cas_failed", target);
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
      if (lookup.busy) {
        co_await release_page_lock(target.leaf_addr, leaf_fast_write_lock_mode);
        remember_retry("fast_install_in_progress", target);
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
      if (lookup.empty != nullptr) {
        if (target.from_cache && !options_.unsafe_write_cache_fast_path) {
          invalidate_target_cache();
          co_await release_page_lock(target.leaf_addr,
                                     leaf_fast_write_lock_mode);
          remember_retry("cache_insert_refresh_path", target);
          co_await client_->rdma_ctx()->client()->yield();
          continue;
        }
        const bool ok =
            co_await install_leaf_entry_and_unlock(
                target.leaf_addr, target.leaf, lookup.empty, key, value,
                leaf_fast_write_lock_mode);
        if (ok) co_return;
        remember_retry("fast_insert_cas_failed", target);
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
    } else {
      if (target.from_cache) {
        invalidate_target_cache();
        co_await release_page_lock(target.leaf_addr, leaf_fast_write_lock_mode);
        remember_retry("cache_bucket_version_mismatch", target);
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
      co_await read_leaf_header_and_bucket_pair(target.leaf_addr, key,
                                                leaf_buf0());
      target.leaf = leaf_buf0();
      target_has_header = true;
      target.leaf_addr = child_addr_from_header(target.leaf_addr,
                                                target.leaf->hdr);
      if (!key_in_page_range(target.leaf->hdr, key)) {
        const bool moved_right =
            key_moved_to_right_sibling(target.leaf->hdr, key);
        if (moved_right) {
          ++stats_.leaf_right_link_follows;
          next_leaf_start = target.leaf->hdr.sibling_ptr;
          next_leaf_path = target.path;
          next_leaf_source = LeafRightLinkSource{
              true, child_addr_from_header(target.leaf_addr, target.leaf->hdr),
              target.leaf->hdr.lowest, target.leaf->hdr.highest};
        }
        invalidate_target_cache();
        co_await release_page_lock(target.leaf_addr, leaf_fast_write_lock_mode);
        remember_retry(moved_right ? "fast_range_moved_right"
                                    : "fast_range_mismatch",
                       target);
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
      if (!leaf_bucket_pair_consistent(*target.leaf, key,
                                       target.leaf->hdr.version)) {
        invalidate_target_cache();
        co_await release_page_lock(target.leaf_addr, leaf_fast_write_lock_mode);
        remember_retry("fast_bucket_version_mismatch", target);
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }

      lookup = find_leaf_slot_for_write(*target.leaf, key);
      if (lookup.match != nullptr) {
        const bool ok =
            co_await cas_leaf_value_and_unlock(target.leaf_addr, target.leaf,
                                               lookup.match, value,
                                               leaf_fast_write_lock_mode);
        if (ok) co_return;
        remember_retry("fast_header_cas_failed", target);
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
      if (lookup.busy) {
        co_await release_page_lock(target.leaf_addr, leaf_fast_write_lock_mode);
        remember_retry("fast_header_install_in_progress", target);
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
      if (lookup.empty != nullptr) {
        if (target.from_cache) {
          invalidate_target_cache();
          co_await release_page_lock(target.leaf_addr, leaf_fast_write_lock_mode);
          remember_retry("cache_header_insert_refresh_path", target);
          co_await client_->rdma_ctx()->client()->yield();
          continue;
        }
        const bool ok =
            co_await install_leaf_entry_and_unlock(
                target.leaf_addr, target.leaf, lookup.empty, key, value,
                leaf_fast_write_lock_mode);
        if (ok) co_return;
        remember_retry("fast_header_insert_cas_failed", target);
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
    }
    if (!target_has_header) {
      co_await read_leaf_header_and_bucket_pair(target.leaf_addr, key,
                                                leaf_buf0());
      target.leaf = leaf_buf0();
      target_has_header = true;
      target.leaf_addr = child_addr_from_header(target.leaf_addr,
                                                target.leaf->hdr);
      if (!key_in_page_range(target.leaf->hdr, key)) {
        const bool moved_right =
            key_moved_to_right_sibling(target.leaf->hdr, key);
        if (moved_right) {
          ++stats_.leaf_right_link_follows;
          next_leaf_start = target.leaf->hdr.sibling_ptr;
          next_leaf_path = target.path;
          next_leaf_source = LeafRightLinkSource{
              true, child_addr_from_header(target.leaf_addr, target.leaf->hdr),
              target.leaf->hdr.lowest, target.leaf->hdr.highest};
        }
        invalidate_target_cache();
        co_await release_page_lock(target.leaf_addr, leaf_fast_write_lock_mode);
        remember_retry(moved_right ? "fast_full_range_moved_right"
                                    : "fast_full_range_mismatch",
                       target);
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
      if (!leaf_bucket_pair_consistent(*target.leaf, key,
                                       target.leaf->hdr.version)) {
        invalidate_target_cache();
        co_await release_page_lock(target.leaf_addr, leaf_fast_write_lock_mode);
        remember_retry("fast_full_bucket_version_mismatch", target);
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }

      lookup = find_leaf_slot_for_write(*target.leaf, key);
      if (lookup.match != nullptr) {
        const bool ok =
            co_await cas_leaf_value_and_unlock(target.leaf_addr, target.leaf,
                                               lookup.match, value,
                                               leaf_fast_write_lock_mode);
        if (ok) co_return;
        remember_retry("fast_full_cas_failed", target);
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
      if (lookup.busy) {
        co_await release_page_lock(target.leaf_addr, leaf_fast_write_lock_mode);
        remember_retry("fast_full_install_in_progress", target);
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
      if (lookup.empty != nullptr) {
        if (target.from_cache) {
          invalidate_target_cache();
          co_await release_page_lock(target.leaf_addr, leaf_fast_write_lock_mode);
          remember_retry("cache_full_insert_refresh_path", target);
          co_await client_->rdma_ctx()->client()->yield();
          continue;
        }
        const bool ok =
            co_await install_leaf_entry_and_unlock(
                target.leaf_addr, target.leaf, lookup.empty, key, value,
                leaf_fast_write_lock_mode);
        if (ok) co_return;
        remember_retry("fast_full_insert_cas_failed", target);
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
    }
    if (target.from_cache) {
      invalidate_target_cache();
      co_await release_page_lock(target.leaf_addr, leaf_fast_write_lock_mode);
      remember_retry("cache_full_refresh_path", target);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }
    if (target.internal_right_link_source.valid) {
      co_await release_page_lock(target.leaf_addr, leaf_fast_write_lock_mode);
      const bool repaired =
          co_await repair_internal_parent_link_from_right_link(target);
      invalidate_target_cache(true);
      bypass_cache_once = true;
      remember_retry(repaired ? "internal_right_link_parent_repaired_before_split"
                              : "internal_right_link_parent_repair_skipped",
                     target);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }
    if (target.leaf_right_link_source.valid && target_has_header &&
        target.leaf->hdr.lowest != kDeftMinKey) {
      // A leaf reached through a right-link may still be invisible from its
      // parent: the splitting writer publishes the sibling link before it
      // finishes installing the parent separator.  Updating or inserting inside
      // that leaf is safe; only splitting it again can create an orphan chain.
      // If the parent already routes to the leaf, the right-link observation is
      // stale and splitting is safe.  Otherwise repair the parent edge before
      // retrying from the root/path cache.
      if (co_await parent_routes_to_leaf(target, key)) {
        repaired_split_leaf = kNullAddr;
        repaired_split_source = kNullAddr;
      } else {
        const bool already_repaired =
            deft_addr_offset(repaired_split_leaf) ==
                deft_addr_offset(target.leaf_addr) &&
            deft_addr_offset(repaired_split_source) ==
                deft_addr_offset(target.leaf_right_link_source.child_addr) &&
            repaired_split_low == target.leaf->hdr.lowest &&
            repaired_split_high == target.leaf->hdr.highest;
        if (!already_repaired) {
          const DeftAddr repair_leaf = target.leaf_addr;
          const DeftAddr repair_source =
              target.leaf_right_link_source.child_addr;
          const DeftKey repair_low = target.leaf->hdr.lowest;
          const DeftKey repair_high = target.leaf->hdr.highest;
          co_await release_page_lock(target.leaf_addr,
                                     leaf_fast_write_lock_mode);
          const bool repaired =
              co_await repair_leaf_parent_link_from_right_link(target);
          invalidate_target_cache(true);
          bypass_cache_once = true;
          if (repaired) {
            repaired_split_leaf = repair_leaf;
            repaired_split_source = repair_source;
            repaired_split_low = repair_low;
            repaired_split_high = repair_high;
          }
          remember_retry(repaired ? "right_link_parent_repaired_before_split"
                                  : "right_link_parent_repair_skipped",
                         target);
          co_await client_->rdma_ctx()->client()->yield();
          continue;
        }
        // The repair call is synchronous, but the path attached to this retry
        // can still name the stale predecessor parent.  Recover the current
        // parent path by child address before allowing the structural change.
        std::vector<PathFrame> recovered_path =
            co_await recover_parent_path(key, 0, target.leaf_addr);
        if (recovered_path.empty()) {
          invalidate_target_cache(true);
          bypass_cache_once = true;
          remember_retry("right_link_parent_repair_recover_path_failed",
                         target);
          co_await release_page_lock(target.leaf_addr,
                                     leaf_fast_write_lock_mode);
          co_await client_->rdma_ctx()->client()->yield();
          continue;
        }
        target.path = std::move(recovered_path);
        remember_retry("right_link_parent_repair_path_recovered", target);
      }
      repaired_split_leaf = kNullAddr;
      repaired_split_source = kNullAddr;
    }

    if (target_has_header && target.leaf != nullptr &&
        target.leaf->hdr.is_root == 0) {
      std::vector<PathFrame> recovered_path =
          co_await recover_parent_path(key, 0, target.leaf_addr);
      if (recovered_path.empty()) {
        invalidate_target_cache(true);
        bypass_cache_once = true;
        remember_retry("split_parent_path_recover_failed", target);
        co_await release_page_lock(target.leaf_addr,
                                   leaf_fast_write_lock_mode);
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
      target.path = std::move(recovered_path);
    }

    if (leaf_fast_write_holds_shared) {
      co_await acquire_page_lock_and_read(
          target.leaf_addr, LockMode::Exclusive, true,
          deft_addr_offset(target.leaf_addr), leaf_buf0(), kPageSize);
    } else {
      co_await client_->rdma_ctx()->read(deft_addr_offset(target.leaf_addr),
                                         leaf_buf0(), kPageSize,
                                         DeftRdmaPurpose::Page);
    }
    target.leaf = leaf_buf0();
    target.leaf_addr = child_addr_from_header(target.leaf_addr,
                                              target.leaf->hdr);
    if (!key_in_page_range(target.leaf->hdr, key)) {
      const bool moved_right = key_moved_to_right_sibling(target.leaf->hdr, key);
      if (moved_right) {
        ++stats_.leaf_right_link_follows;
        next_leaf_start = target.leaf->hdr.sibling_ptr;
        next_leaf_path = target.path;
        next_leaf_source = LeafRightLinkSource{
            true, child_addr_from_header(target.leaf_addr, target.leaf->hdr),
            target.leaf->hdr.lowest, target.leaf->hdr.highest};
      }
      co_await release_page_lock(target.leaf_addr, LockMode::Exclusive);
      remember_retry(moved_right ? "exclusive_range_moved_right"
                                  : "exclusive_range_mismatch",
                     target);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }

    lookup = find_leaf_slot_for_write(*target.leaf, key);
    if (lookup.match != nullptr) {
      const bool ok =
          co_await cas_leaf_value_and_unlock(target.leaf_addr, target.leaf,
                                             lookup.match, value,
                                             LockMode::Exclusive);
      if (ok) co_return;
      remember_retry("exclusive_cas_failed", target);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }

    if (lookup.busy) {
      co_await release_page_lock(target.leaf_addr, LockMode::Exclusive);
      remember_retry("exclusive_install_in_progress", target);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }

    if (LeafEntry* empty = lookup.empty) {
      const bool ok =
          co_await install_leaf_entry_and_unlock(
              target.leaf_addr, target.leaf, empty, key, value,
              LockMode::Exclusive);
      if (ok) co_return;
      remember_retry("exclusive_insert_cas_failed", target);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }

    // Optional diagnostic serialization.  The normal path keeps this no-op and
    // relies on per-page locks plus right-link parent repair.  If the fallback is
    // enabled, release the leaf X lock before waiting for the global word so
    // split contenders do not park while holding page locks.
    co_await release_page_lock(target.leaf_addr, LockMode::Exclusive);
    co_await acquire_smo_lock();
    co_await acquire_page_lock_and_read(
        target.leaf_addr, LockMode::Exclusive, false,
        deft_addr_offset(target.leaf_addr), leaf_buf0(), kPageSize);
    target.leaf = leaf_buf0();
    target.leaf_addr = child_addr_from_header(target.leaf_addr,
                                              target.leaf->hdr);
    if (!key_in_page_range(target.leaf->hdr, key)) {
      const bool moved_right = key_moved_to_right_sibling(target.leaf->hdr, key);
      if (moved_right) {
        ++stats_.leaf_right_link_follows;
        next_leaf_start = target.leaf->hdr.sibling_ptr;
        next_leaf_path = target.path;
        next_leaf_source = LeafRightLinkSource{
            true, child_addr_from_header(target.leaf_addr, target.leaf->hdr),
            target.leaf->hdr.lowest, target.leaf->hdr.highest};
      }
      co_await release_page_lock(target.leaf_addr, LockMode::Exclusive);
      co_await release_smo_lock();
      remember_retry(moved_right ? "smo_range_moved_right"
                                  : "smo_range_mismatch",
                     target);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }

    lookup = find_leaf_slot_for_write(*target.leaf, key);
    if (lookup.match != nullptr) {
      const bool ok =
          co_await cas_leaf_value_and_unlock(target.leaf_addr, target.leaf,
                                             lookup.match, value,
                                             LockMode::Exclusive);
      co_await release_smo_lock();
      if (ok) co_return;
      remember_retry("smo_cas_failed", target);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }
    if (lookup.busy) {
      co_await release_page_lock(target.leaf_addr, LockMode::Exclusive);
      co_await release_smo_lock();
      remember_retry("smo_install_in_progress", target);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }
    if (LeafEntry* empty = lookup.empty) {
      const bool ok =
          co_await install_leaf_entry_and_unlock(
              target.leaf_addr, target.leaf, empty, key, value,
              LockMode::Exclusive);
      co_await release_smo_lock();
      if (ok) co_return;
      remember_retry("smo_insert_cas_failed", target);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }

    SplitResult split = co_await split_leaf_and_insert(target, key, value);
    const int parent_pos = static_cast<int>(target.path.size()) - 1;
    co_await insert_into_parent(std::move(target.path), parent_pos, 0,
                                split.split_key, split.right_child_addr,
                                split.left_child_key, split.left_child_addr);
    co_await release_smo_lock();
    if (split.inserted) {
      co_return;
    }
    remember_retry("split_published_without_insert", target);
    co_await client_->rdma_ctx()->client()->yield();
    continue;
  }

  throw std::runtime_error(
      "DeftTree::leaf_page_store: retry limit exceeded key=" +
      std::to_string(key) + " reason=" + last_reason + " leaf_addr=" +
      std::to_string(deft_addr_offset(last_leaf_addr)) + " leaf_low=" +
      std::to_string(last_leaf_low) + " leaf_high=" +
      std::to_string(last_leaf_high) + " leaf_version=" +
      std::to_string(last_leaf_version));
}

task<bool> DeftTree::remove_u64(DeftKey key) {
  co_return co_await leaf_page_del(key);
}

task<bool> DeftTree::leaf_page_del(DeftKey key) {
  DeftAddr next_leaf_start = kNullAddr;
  for (int retry = 0; retry < kMaxLockRetries; ++retry) {
    const bool from_right_link = !deft_addr_is_null(next_leaf_start);
    SearchResult target =
        from_right_link
            ? co_await leaf_page_search_from(next_leaf_start, {}, key,
                                             LeafReadMode::HeaderOnly, -1, {})
            : co_await search_leaf_with_cache(key, LeafReadMode::HeaderOnly);
    next_leaf_start = kNullAddr;
    if (target.leaf == nullptr) {
      if (from_right_link) {
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
      co_return false;
    }

    co_await acquire_page_lock_and_read(
        target.leaf_addr, LockMode::Exclusive, false,
        deft_addr_offset(target.leaf_addr), leaf_buf0(), kPageSize);
    target.leaf = leaf_buf0();
    if (!key_in_page_range(target.leaf->hdr, key)) {
      if (key_moved_to_right_sibling(target.leaf->hdr, key)) {
        ++stats_.leaf_right_link_follows;
        next_leaf_start = target.leaf->hdr.sibling_ptr;
      }
      co_await release_page_lock(target.leaf_addr, LockMode::Exclusive);
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }

    LeafSlotLookup lookup = find_leaf_slot_for_write(*target.leaf, key);
    LeafEntry* entry = lookup.match;
    if (entry == nullptr) {
      co_await release_page_lock(target.leaf_addr, LockMode::Exclusive);
      co_return false;
    }
    const bool ok = co_await cas_leaf_value_raw_and_unlock(
        target.leaf_addr, target.leaf, entry,
        LeafValue(static_cast<uint8_t>(entry->lv.cl_ver), kDeftValueNull),
        LockMode::Exclusive);
    if (ok) co_return true;
    co_await client_->rdma_ctx()->client()->yield();
    continue;
  }

  throw std::runtime_error("DeftTree::leaf_page_del: retry limit exceeded");
}

task<std::optional<DeftValue>> DeftTree::get_u64(DeftKey key) {
  DeftAddr next_leaf_start = kNullAddr;
  for (int retry = 0; retry < kMaxLockRetries; ++retry) {
    const bool from_right_link = !deft_addr_is_null(next_leaf_start);
    SearchResult target =
        from_right_link
            ? co_await leaf_page_search_from(next_leaf_start, {}, key,
                                             LeafReadMode::HeaderOnly, -1, {})
            : co_await search_leaf_with_cache(key, LeafReadMode::HeaderOnly);
    next_leaf_start = kNullAddr;
    if (target.leaf == nullptr) {
      if (from_right_link) {
        co_await client_->rdma_ctx()->client()->yield();
        continue;
      }
      co_return std::nullopt;
    }

    std::memset(leaf_buf0(), 0, kPageSize);
    co_await read_leaf_bucket_pair(target.leaf_addr, key, leaf_buf0());
    target.leaf = leaf_buf0();

    const uint8_t hinted_version = deft_addr_node_version(target.leaf_addr);
    if (leaf_bucket_pair_consistent(*target.leaf, key, hinted_version)) {
      co_return find_leaf_value(*target.leaf, key);
    }

    co_await read_leaf_header_and_bucket_pair(target.leaf_addr, key,
                                              leaf_buf0());
    target.leaf = leaf_buf0();
    if (!key_in_page_range(target.leaf->hdr, key)) {
      if (key_moved_to_right_sibling(target.leaf->hdr, key)) {
        ++stats_.leaf_right_link_follows;
        next_leaf_start = target.leaf->hdr.sibling_ptr;
      }
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }
    if (!leaf_bucket_pair_consistent(*target.leaf, key,
                                     target.leaf->hdr.version)) {
      co_await client_->rdma_ctx()->client()->yield();
      continue;
    }

    co_return find_leaf_value(*target.leaf, key);
  }

  throw std::runtime_error("DeftTree::get_u64: retry limit exceeded");
}

task<std::vector<std::pair<DeftKey, DeftValue>>> DeftTree::scan_u64(
    DeftKey begin, size_t limit) {
  std::vector<std::pair<DeftKey, DeftValue>> out;
  if (limit == 0) co_return out;

  SearchResult target = co_await search_leaf_with_cache(
      begin, LeafReadMode::HeaderOnly);
  DeftAddr leaf_addr = target.leaf_addr;
  while (leaf_addr != kNullAddr && out.size() < limit) {
    co_await acquire_page_lock_and_read(leaf_addr, LockMode::Shared, false,
                                        deft_addr_offset(leaf_addr),
                                        leaf_buf0(), kPageSize);
    const DeftAddr next_addr = leaf_buf0()->hdr.sibling_ptr;
    auto entries = collect_leaf_entries(*leaf_buf0());
    co_await release_page_lock(leaf_addr, LockMode::Shared);

    std::sort(entries.begin(), entries.end(),
              [](const LeafEntry& a, const LeafEntry& b) {
                return a.key < b.key;
              });
    for (const auto& entry : entries) {
      if (entry.key < begin || !entry.valid()) continue;
      out.emplace_back(entry.key, entry.lv.val);
      if (out.size() >= limit) break;
    }
    leaf_addr = next_addr;
  }
  co_return out;
}

} // namespace index_bench::deft
