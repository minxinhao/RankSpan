#include "deft/deft_index.h"

#include <cstddef>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string>

namespace index_bench::deft {

namespace {

index_bench::Slice u64_slice(uint64_t& value) {
  return index_bench::Slice(reinterpret_cast<const char*>(&value),
                            sizeof(value));
}

uint64_t parse_ycsb_string_key(const Slice& slice, const char* what) {
  constexpr std::string_view kPrefix = "user";
  if (slice.len <= kPrefix.size() || slice.data == nullptr ||
      std::memcmp(slice.data, kPrefix.data(), kPrefix.size()) != 0) {
    throw std::invalid_argument(std::string("DeftIndex: ") + what +
                                " must be an 8B u64 or YCSB user... key");
  }

  uint64_t value = 0;
  for (uint64_t i = kPrefix.size(); i < slice.len; ++i) {
    const unsigned char ch = static_cast<unsigned char>(slice.data[i]);
    if (ch < '0' || ch > '9') {
      throw std::invalid_argument(std::string("DeftIndex: ") + what +
                                  " has non-decimal YCSB key bytes");
    }
    const uint64_t digit = static_cast<uint64_t>(ch - '0');
    if (value > (std::numeric_limits<uint64_t>::max() - digit) / 10) {
      throw std::invalid_argument(std::string("DeftIndex: ") + what +
                                  " overflows uint64_t");
    }
    value = value * 10 + digit;
  }
  return value;
}

} // namespace

DeftIndex::DeftIndex(DeftClient* client, DeftRemoteLayout layout,
                     DeftOptions options,
                     DeftLocalLockTable* local_lock_table,
                     DeftIndexCache* shared_index_cache,
                     DeftByteIndexCache* shared_byte_index_cache,
                     DeftFullKeyLeafCache* shared_full_key_leaf_cache,
                     DeftByteLocalLockTable* byte_local_lock_table,
                     dmindex::cache::LastLevelSlotSnapshotCache*
                         shared_common_slot_cache,
                     DeftParentEdgeProofCache*
                         shared_parent_edge_proof_cache)
    : client_(client),
      local_lock_table_(local_lock_table),
      byte_local_lock_table_(byte_local_lock_table),
      record_store_(client, options.record_batch_max_reads),
      native_byte_keys_(!options.legacy_fixed_tree) {
  if (native_byte_keys_) {
    if (local_lock_table_ != nullptr) {
      throw std::invalid_argument(
          "DeftIndex: u64 local lock table cannot serve byte keys");
    }
    byte_tree_ = std::make_unique<DeftByteTree>(
        client, layout, &record_store_, shared_byte_index_cache,
        shared_full_key_leaf_cache, shared_common_slot_cache,
        options.inline_fixed_kv, options.leaf_hash_filter,
        shared_parent_edge_proof_cache);
  } else {
    if (options.inline_fixed_kv) {
      throw std::invalid_argument(
          "DeftIndex: inline byte codec is incompatible with legacy tree");
    }
    tree_ = std::make_unique<DeftTree>(client, layout, options,
                                      shared_index_cache);
  }
}

DeftIndexCacheStats DeftIndex::cache_stats() const noexcept {
  if (tree_) return tree_->cache_stats();
  if (byte_tree_) return byte_tree_->cache_stats();
  return {};
}

DeftTreeStats DeftIndex::tree_stats() const noexcept {
  if (tree_) return tree_->tree_stats();
  DeftTreeStats out;
  if (byte_tree_) {
    const DeftByteTreeStats stats = byte_tree_->stats();
    out.leaf_splits = stats.leaf_splits;
    out.internal_splits = stats.internal_splits;
    out.root_splits = stats.root_splits;
    out.leaf_right_link_follows = stats.leaf_right_link_follows;
    out.internal_right_link_follows = stats.internal_right_link_follows;
    out.parent_sibling_follows = stats.parent_sibling_follows;
    out.parent_recovery_attempts = stats.parent_recoveries;
    out.parent_recovery_successes = stats.parent_recoveries;
    out.leaf_parent_link_repairs = stats.leaf_parent_link_repairs;
    out.internal_parent_link_repairs = stats.internal_parent_link_repairs;
    out.parent_owns_child_checks = stats.parent_owns_child_checks;
    out.parent_owns_child_true = stats.parent_owns_child_true;
    out.parent_owns_child_false = stats.parent_owns_child_false;
    out.parent_owns_child_no_parent = stats.parent_owns_child_no_parent;
    out.parent_left_slot_present = stats.parent_left_slot_present;
    out.parent_left_slot_missing = stats.parent_left_slot_missing;
    out.parent_right_child_published = stats.parent_right_child_published;
    out.parent_right_child_missing = stats.parent_right_child_missing;
    out.parent_missing_left_repair_entered =
        stats.parent_missing_left_repair_entered;
    out.parent_missing_left_repair_succeeded =
        stats.parent_missing_left_repair_succeeded;
    out.parent_missing_left_repair_failed =
        stats.parent_missing_left_repair_failed;
    out.parent_insert_returns = stats.parent_insert_returns;
    out.parent_insert_completion_events =
        stats.parent_insert_completion_events;
    out.parent_publication_progress_events =
        stats.parent_publication_progress_events;
    out.parent_insert_no_progress_returns =
        stats.parent_insert_no_progress_returns;
    out.parent_return_root_created = stats.parent_return_root_created;
    out.parent_return_right_existing_left_present =
        stats.parent_return_right_existing_left_present;
    out.parent_return_duplicate_separator =
        stats.parent_return_duplicate_separator;
    out.parent_return_new_separator = stats.parent_return_new_separator;
    out.parent_authoritative_scans = stats.parent_authoritative_scans;
    out.parent_cross_parent_owned_completions =
        stats.parent_cross_parent_owned_completions;
    out.parent_authoritative_conflicts =
        stats.parent_authoritative_conflicts;
    out.parent_monotonic_tag_mismatches =
        stats.parent_monotonic_tag_mismatches;
    out.parent_paired_root_retries = stats.parent_paired_root_retries;
    out.stale_parent_retries = stats.root_cas_recoveries;
    out.exact_update_cas_attempts = stats.exact_update_cas_attempts;
    out.exact_update_cas_successes = stats.exact_update_cas_successes;
    out.exact_update_cas_failures = stats.exact_update_cas_failures;
    out.sx_shared_lock_acquires = stats.sx_shared_lock_acquires;
    out.sx_exclusive_lock_acquires = stats.sx_exclusive_lock_acquires;
    out.sx_shared_lock_waits = stats.sx_shared_lock_waits;
    out.sx_exclusive_lock_waits = stats.sx_exclusive_lock_waits;
    out.sx_lock_wait_polls = stats.sx_lock_wait_polls;
    out.point_leaf_partial_batches = stats.point_leaf_partial_batches;
    out.point_leaf_partial_wqes = stats.point_leaf_partial_wqes;
    out.point_leaf_partial_bytes = stats.point_leaf_partial_bytes;
    out.scan_leaf_pages = stats.scan_leaf_pages;
    out.scan_leaf_candidate_records = stats.scan_leaf_candidate_records;
    out.leaf_hash_checks = stats.leaf_hash_checks;
    out.leaf_hash_rejects = stats.leaf_hash_rejects;
    out.common_slot_searches = stats.common_slot_searches;
    out.common_slot_hits = stats.common_slot_hits;
    out.common_slot_misses = stats.common_slot_misses;
    out.common_slot_stale = stats.common_slot_stale;
    out.common_slot_fills = stats.common_slot_fills;
    out.common_slot_invalidations = stats.common_slot_invalidations;
    out.common_slot_speculative_record_reads =
        stats.common_slot_speculative_record_reads;
    out.common_slot_same_mn_validations =
        stats.common_slot_same_mn_validations;
    out.common_slot_cross_mn_validations =
        stats.common_slot_cross_mn_validations;
    out.common_slot_validation_wqes = stats.common_slot_validation_wqes;
    out.common_slot_validation_bytes = stats.common_slot_validation_bytes;
    out.common_slot_same_mn_combined_attempts =
        stats.common_slot_same_mn_combined_attempts;
    out.common_slot_same_mn_combined_hits =
        stats.common_slot_same_mn_combined_hits;
    out.common_slot_same_mn_combined_fallbacks =
        stats.common_slot_same_mn_combined_fallbacks;
    out.common_slot_same_mn_combined_wqes =
        stats.common_slot_same_mn_combined_wqes;
    out.common_slot_same_mn_combined_bytes =
        stats.common_slot_same_mn_combined_bytes;
  }
  return out;
}

DeftLocalLockStats DeftIndex::local_lock_stats() const noexcept {
  if (local_lock_table_) return local_lock_table_->stats();
  if (byte_local_lock_table_) return byte_local_lock_stats_;
  return {};
}

DeftRecordStoreStats DeftIndex::record_store_stats() const noexcept {
  return record_store_.stats();
}

task<DeftByteStructureStats> DeftIndex::audit_byte_structure() {
  if (!byte_tree_) {
    throw std::logic_error(
        "DeftIndex::audit_byte_structure requires native byte keys");
  }
  co_return co_await byte_tree_->audit_structure();
}

uint64_t DeftIndex::read_u64_slice(const Slice& slice, const char* what) {
  if (slice.len != sizeof(uint64_t)) {
    throw std::invalid_argument(std::string("DeftIndex: ") + what +
                                " must be exactly 8 bytes in this stage");
  }
  uint64_t value = 0;
  std::memcpy(&value, slice.data, sizeof(value));
  return value;
}

uint64_t DeftIndex::tree_key_from_slice(const Slice& slice, const char* what) {
  if (slice.len == sizeof(uint64_t)) {
    return read_u64_slice(slice, what);
  }
  // Current variable-KV Deft path is intentionally scoped to the shared
  // YCSB string format produced by make_ycsb_string_key(): "user" +
  // zero-padded decimal physical key.  That encoding is order preserving, so
  // the decoded integer can safely reuse the existing u64 Deft tree logic.
  return parse_ycsb_string_key(slice, what);
}

bool DeftIndex::needs_remote_kv_record(const Slice& key, const Slice& value) {
  return key.len != sizeof(uint64_t) || value.len != sizeof(uint64_t);
}

task<> DeftIndex::initialize_remote() {
  if (native_byte_keys_) {
    co_await byte_tree_->initialize_remote();
  } else {
    co_await tree_->initialize_remote();
  }
}

task<> DeftIndex::put(const ByteKey& key, const ByteValue& value) {
  if (native_byte_keys_) {
    if (byte_local_lock_table_ == nullptr) {
      co_await byte_tree_->put(key, value);
      co_return;
    }

    DeftByteLocalLockTicket ticket =
        co_await byte_local_lock_table_->acquire(
            key, value, client_->rdma_ctx()->client());
    ++byte_local_lock_stats_.write_acquires;
    byte_local_lock_stats_.write_hash_conflicts += ticket.conflict;
    if (ticket.waited) {
      ++byte_local_lock_stats_.write_conflicts;
    }
    if (!ticket.should_publish) {
      ++byte_local_lock_stats_.write_delegations;
      ++byte_local_lock_stats_.write_combines;
      byte_local_lock_table_->release(ticket, true);
      co_return;
    }
    const Slice combined_value(ticket.publish_value.data(),
                               ticket.publish_value.size());
    try {
      co_await byte_tree_->put(key, combined_value);
    } catch (...) {
      byte_local_lock_table_->release(ticket, false);
      throw;
    }
    byte_local_lock_table_->release(ticket, true);
    co_return;
  }
  const uint64_t key_u64 = tree_key_from_slice(key, "key");
  uint64_t value_u64 = 0;
  const bool remote_kv = needs_remote_kv_record(key, value);
  if (remote_kv) {
    if (local_lock_table_ != nullptr) {
      throw std::runtime_error(
          "DeftIndex: local lock table does not support remote KV records");
    }
    value_u64 = co_await record_store_.write(key, value);
  } else {
    value_u64 = read_u64_slice(value, "value");
    if ((value_u64 & ~kDeftInlineValueMask) != 0) {
      throw std::invalid_argument(
          "DeftIndex: inline value exceeds the tagged 59-bit payload");
    }
  }
  if (value_u64 == kDeftValueNull) value_u64 = 1;
  if (!local_lock_table_) {
    co_await tree_->put_u64(key_u64, value_u64);
    co_return;
  }

  auto lock_ret = co_await local_lock_table_->acquire_local_write_lock(
      key_u64, value_u64, client_->rdma_ctx()->client());
  const auto [is_delegated, is_conflict] = lock_ret;
  if (is_delegated && !is_conflict) {
    local_lock_table_->release_local_write_lock(key_u64, lock_ret);
    co_return;
  }

  if (!is_conflict) {
    (void)local_lock_table_->get_combining_value(key_u64, value_u64);
  }
  try {
    co_await tree_->put_u64(key_u64, value_u64);
  } catch (...) {
    local_lock_table_->release_local_write_lock(key_u64, lock_ret);
    throw;
  }
  local_lock_table_->release_local_write_lock(key_u64, lock_ret);
}

task<> DeftIndex::remove(const ByteKey& key) {
  if (native_byte_keys_) {
    (void)co_await byte_tree_->remove(key);
    co_return;
  }
  const uint64_t key_u64 = tree_key_from_slice(key, "key");
  (void)co_await tree_->remove_u64(key_u64);
}

task<std::optional<KVSlice>> DeftIndex::get(const ByteKey& key) {
  if (native_byte_keys_) {
    co_return co_await byte_tree_->get(key);
  }
  const uint64_t key_u64 = tree_key_from_slice(key, "key");
  std::optional<DeftValue> value;
  if (!local_lock_table_) {
    value = co_await tree_->get_u64(key_u64);
  } else {
    auto lock_ret = co_await local_lock_table_->acquire_local_read_lock(
        key_u64, client_->rdma_ctx()->client());
    const auto [is_delegated, is_conflict] = lock_ret;
    if (is_delegated && !is_conflict) {
      local_lock_table_->release_local_read_lock(key_u64, lock_ret, value);
    } else {
      try {
        value = co_await tree_->get_u64(key_u64);
      } catch (...) {
        local_lock_table_->release_local_read_lock(key_u64, lock_ret, value);
        throw;
      }
      local_lock_table_->release_local_read_lock(key_u64, lock_ret, value);
    }
  }
  if (!value.has_value()) co_return std::nullopt;
  if (deft_value_is_remote_record(*value)) {
    co_return co_await record_store_.read(*value);
  }
  uint64_t value_u64 = *value;
  co_return KVSlice(key, u64_slice(value_u64));
}

task<std::vector<KVPair>> DeftIndex::scan(const ByteKey& begin, size_t limit) {
  if (native_byte_keys_) {
    co_return co_await byte_tree_->scan(begin, limit);
  }
  std::vector<KVPair> out;
  if (limit == 0) co_return out;
  const uint64_t begin_u64 = tree_key_from_slice(begin, "scan begin key");
  auto rows = co_await tree_->scan_u64(begin_u64, limit);
  out.reserve(rows.size());
  for (auto& [key_u64, value_u64] : rows) {
    if (deft_value_is_remote_record(value_u64)) {
      out.push_back(KVPair{co_await record_store_.read(value_u64)});
    } else {
      out.push_back(KVPair{KVSlice(u64_slice(key_u64), u64_slice(value_u64))});
    }
  }
  co_return out;
}

} // namespace index_bench::deft
