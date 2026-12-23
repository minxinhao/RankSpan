#include "deft/deft_record_store.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <stdexcept>

namespace index_bench::deft {

DeftRecordStore::DeftRecordStore(DeftClient* client,
                                 uint32_t batch_max_reads)
    : client_(client), batch_max_reads_(std::max(1U, batch_max_reads)) {
  if (client_ == nullptr || client_->rdma_ctx() == nullptr) {
    throw std::invalid_argument("DeftRecordStore: null client");
  }
  if (client_->local_buf_size() <= kScratchOffset) {
    throw std::invalid_argument(
        "DeftRecordStore: local buffer has no record scratch");
  }
}

uint64_t DeftRecordStore::aligned_record_size(uint64_t logical_size) noexcept {
  return (logical_size + kDeftRemoteOffsetUnit - 1) &
         ~(kDeftRemoteOffsetUnit - 1);
}

char* DeftRecordStore::scratch() const noexcept {
  return static_cast<char*>(client_->local_buf()) + kScratchOffset;
}

uint64_t DeftRecordStore::scratch_capacity() const noexcept {
  return client_->local_buf_size() - kScratchOffset;
}

task<DeftValue> DeftRecordStore::write(const Slice& key,
                                       const Slice& value) {
  if (key.len > std::numeric_limits<uint32_t>::max() ||
      value.len > std::numeric_limits<uint32_t>::max()) {
    throw std::invalid_argument("DeftRecordStore: remote record too large");
  }

  const uint64_t logical_total =
      sizeof(DeftRemoteKvRecordHeader) + key.len + value.len;
  const uint64_t aligned_total = aligned_record_size(logical_total);
  if (aligned_total > scratch_capacity() ||
      aligned_total > std::numeric_limits<uint32_t>::max()) {
    throw std::runtime_error("DeftRecordStore: record exceeds local scratch");
  }

  uint64_t remote_addr = 0;
  if (!client_->rdma_ctx()->allocate_remote_bytes(
          aligned_total, kDeftRemoteOffsetUnit, remote_addr)) {
    throw std::runtime_error("DeftRecordStore: remote allocator exhausted");
  }

  char* buf = scratch();
  std::memset(buf, 0, static_cast<size_t>(aligned_total));
  auto* header = reinterpret_cast<DeftRemoteKvRecordHeader*>(buf);
  header->key_len = static_cast<uint32_t>(key.len);
  header->value_len = static_cast<uint32_t>(value.len);
  if (key.len != 0) {
    std::memcpy(buf + sizeof(*header), key.data, static_cast<size_t>(key.len));
  }
  if (value.len != 0) {
    std::memcpy(buf + sizeof(*header) + key.len, value.data,
                static_cast<size_t>(value.len));
  }

  co_await client_->rdma_ctx()->write(
      remote_addr, buf, static_cast<uint32_t>(aligned_total),
      DeftRdmaPurpose::Record);
  ++stats_.records_written;
  stats_.record_bytes_written += aligned_total;
  co_return deft_pack_remote_record(
      deft_raddr_remote_offset(remote_addr), aligned_total,
      deft_addr_mem_id(remote_addr));
}

task<DeftValue> DeftRecordStore::write_key(const Slice& key) {
  co_return co_await write(key, Slice{});
}

std::optional<DeftPreparedRecordRead>
DeftRecordStore::prepare_known_length_read(DeftValue ptr) noexcept {
  if (!deft_value_is_remote_record(ptr)) return std::nullopt;
  const uint64_t bytes = deft_remote_record_length(ptr);
  if (bytes == 0 || bytes > scratch_capacity() ||
      bytes > std::numeric_limits<uint32_t>::max()) {
    return std::nullopt;
  }
  return DeftPreparedRecordRead{
      ptr,
      deft_addr_make(deft_remote_record_mem_id(ptr),
                     deft_remote_record_offset(ptr)),
      scratch(), static_cast<uint32_t>(bytes)};
}

KVSlice DeftRecordStore::finish_prepared_read(
    const DeftPreparedRecordRead& prepared) {
  if (!deft_value_is_remote_record(prepared.pointer) ||
      prepared.local != scratch() || prepared.bytes == 0 ||
      prepared.bytes != deft_remote_record_length(prepared.pointer)) {
    throw std::runtime_error(
        "DeftRecordStore: invalid prepared record read");
  }
  const auto* header =
      reinterpret_cast<const DeftRemoteKvRecordHeader*>(prepared.local);
  if (!deft_prepared_record_header_matches(prepared, *header)) {
    throw std::runtime_error(
        "DeftRecordStore: prepared pointer/header length mismatch");
  }
  ++stats_.records_read;
  stats_.record_bytes_read += prepared.bytes;
  return KVSlice(
      Slice(prepared.local + sizeof(*header), header->key_len),
      Slice(prepared.local + sizeof(*header) + header->key_len,
            header->value_len));
}

task<uint64_t> DeftRecordStore::read_record_into_scratch(DeftValue ptr) {
  if (!deft_value_is_remote_record(ptr)) {
    throw std::runtime_error("DeftRecordStore: invalid remote record pointer");
  }
  const uint64_t remote_offset = deft_addr_make(
      deft_remote_record_mem_id(ptr), deft_remote_record_offset(ptr));
  const uint64_t hinted_total = deft_remote_record_length(ptr);
  char* buf = scratch();
  if (hinted_total != 0) {
    const auto prepared = prepare_known_length_read(ptr);
    if (!prepared.has_value()) {
      throw std::runtime_error("DeftRecordStore: packed length exceeds scratch");
    }
    co_await client_->rdma_ctx()->read(
        prepared->remote_offset, prepared->local, prepared->bytes,
        DeftRdmaPurpose::Record);
    (void)finish_prepared_read(*prepared);
    co_return hinted_total;
  } else {
    co_await client_->rdma_ctx()->read(
        remote_offset, buf, sizeof(DeftRemoteKvRecordHeader),
        DeftRdmaPurpose::Record);
    stats_.record_bytes_read += sizeof(DeftRemoteKvRecordHeader);
    ++stats_.header_probes;
  }

  const auto* header =
      reinterpret_cast<const DeftRemoteKvRecordHeader*>(buf);
  const uint64_t logical_total = sizeof(*header) + header->key_len +
                                 static_cast<uint64_t>(header->value_len);
  const uint64_t aligned_total = aligned_record_size(logical_total);
  if (aligned_total > scratch_capacity() ||
      aligned_total > std::numeric_limits<uint32_t>::max()) {
    throw std::runtime_error("DeftRecordStore: decoded record exceeds scratch");
  }
  if (hinted_total != 0 && hinted_total != aligned_total) {
    throw std::runtime_error("DeftRecordStore: pointer/header length mismatch");
  }
  if (hinted_total == 0 && aligned_total > sizeof(*header)) {
    const uint64_t tail_len = aligned_total - sizeof(*header);
    co_await client_->rdma_ctx()->read(
        remote_offset + sizeof(*header), buf + sizeof(*header),
        static_cast<uint32_t>(tail_len), DeftRdmaPurpose::Record);
    stats_.record_bytes_read += tail_len;
    ++stats_.tail_reads;
  }
  ++stats_.records_read;
  co_return aligned_total;
}

task<KVSlice> DeftRecordStore::read(DeftValue ptr) {
  (void)co_await read_record_into_scratch(ptr);
  const char* buf = scratch();
  const auto* header =
      reinterpret_cast<const DeftRemoteKvRecordHeader*>(buf);
  const Slice key(buf + sizeof(*header), header->key_len);
  const Slice value(buf + sizeof(*header) + header->key_len,
                    header->value_len);
  co_return KVSlice(key, value);
}

task<std::string> DeftRecordStore::read_key(DeftValue ptr) {
  std::vector<DeftValue> pointers{ptr};
  std::vector<std::string> keys = co_await read_keys_batch(pointers);
  co_return std::move(keys.front());
}

task<std::vector<KVSlice>> DeftRecordStore::read_batch(
    const std::vector<DeftValue>& pointers) {
  std::vector<KVSlice> result(pointers.size());
  if (pointers.empty()) co_return result;

  ++stats_.record_batch_calls;
  stats_.record_batch_records += pointers.size();
  size_t next = 0;
  while (next < pointers.size()) {
    std::vector<DeftRemoteRead> reads;
    std::vector<size_t> indices;
    reads.reserve(batch_max_reads_);
    indices.reserve(batch_max_reads_);
    uint64_t cursor = 0;

    while (next < pointers.size() && reads.size() < batch_max_reads_) {
      const DeftValue ptr = pointers[next];
      if (!deft_value_is_remote_record(ptr)) {
        throw std::runtime_error(
            "DeftRecordStore: invalid record pointer in batch");
      }
      const uint64_t bytes = deft_remote_record_length(ptr);
      if (bytes == 0) {
        // Overflow-length records need a header probe before their size is
        // known. Preserve the general fallback without delaying ordinary
        // records in the same leaf.
        result[next] = co_await read(ptr);
        ++next;
        continue;
      }
      if (bytes > scratch_capacity() ||
          bytes > std::numeric_limits<uint32_t>::max()) {
        throw std::runtime_error(
            "DeftRecordStore: batched record exceeds local scratch");
      }
      if (cursor + bytes > scratch_capacity()) {
        if (reads.empty()) {
          throw std::runtime_error(
              "DeftRecordStore: batched record cannot fit scratch");
        }
        break;
      }
      reads.push_back(DeftRemoteRead{
          deft_addr_make(deft_remote_record_mem_id(ptr),
                         deft_remote_record_offset(ptr)),
          scratch() + cursor,
          static_cast<uint32_t>(bytes)});
      indices.push_back(next);
      cursor += bytes;
      ++next;
    }

    if (reads.empty()) continue;
    co_await client_->rdma_ctx()->read_batch(reads, DeftRdmaPurpose::Record);
    ++stats_.record_batch_doorbells;
    auto local_perf_0 = client_->rdma_ctx()->perf.Start(dmindex::perf::Metric::RecordParse);
    for (size_t i = 0; i < reads.size(); ++i) {
      const char* bytes = static_cast<const char*>(reads[i].local);
      const auto* header =
          reinterpret_cast<const DeftRemoteKvRecordHeader*>(bytes);
      const uint64_t logical_total = sizeof(*header) + header->key_len +
                                     static_cast<uint64_t>(header->value_len);
      const uint64_t aligned_total = aligned_record_size(logical_total);
      if (aligned_total != reads[i].len) {
        throw std::runtime_error(
            "DeftRecordStore: batched pointer/header length mismatch");
      }
      result[indices[i]] = KVSlice(
          Slice(bytes + sizeof(*header), header->key_len),
          Slice(bytes + sizeof(*header) + header->key_len,
                header->value_len));
      ++stats_.records_read;
      stats_.record_bytes_read += reads[i].len;
    }
    client_->rdma_ctx()->perf.Stop(local_perf_0);
  }
  co_return result;
}

task<std::vector<std::string>> DeftRecordStore::read_keys_batch(
    const std::vector<DeftValue>& pointers) {
  std::vector<std::string> keys(pointers.size());
  if (pointers.empty()) co_return keys;

  ++stats_.record_batch_calls;
  stats_.record_batch_records += pointers.size();

  struct PrefixProbe {
    size_t index = 0;
    DeftValue pointer = 0;
    uint64_t remote_offset = 0;
    uint32_t bytes = 0;
    uint64_t scratch_offset = 0;
  };
  struct KeyTail {
    size_t index = 0;
    uint64_t remote_addr = 0;
    uint32_t bytes = 0;
  };

  std::vector<KeyTail> tails;
  tails.reserve(pointers.size());
  size_t next = 0;
  while (next < pointers.size()) {
    std::vector<PrefixProbe> probes;
    std::vector<DeftRemoteRead> reads;
    probes.reserve(batch_max_reads_);
    reads.reserve(batch_max_reads_);
    uint64_t cursor = 0;

    while (next < pointers.size() && reads.size() < batch_max_reads_) {
      const DeftValue pointer = pointers[next];
      if (!deft_value_is_remote_record(pointer)) {
        throw std::runtime_error(
            "DeftRecordStore: invalid record pointer in key batch");
      }
      const uint64_t hinted = deft_remote_record_length(pointer);
      const uint32_t bytes = static_cast<uint32_t>(
          hinted == 0
              ? sizeof(DeftRemoteKvRecordHeader)
              : std::min<uint64_t>(hinted, kKeyPrefixBytes));
      if (bytes < sizeof(DeftRemoteKvRecordHeader)) {
        throw std::runtime_error(
            "DeftRecordStore: record pointer is shorter than header");
      }
      if (cursor + bytes > scratch_capacity()) {
        if (reads.empty()) {
          throw std::runtime_error(
              "DeftRecordStore: key prefix cannot fit scratch");
        }
        break;
      }
      const uint64_t remote_addr = deft_addr_make(
          deft_remote_record_mem_id(pointer),
          deft_remote_record_offset(pointer));
      probes.push_back(
          PrefixProbe{next, pointer, remote_addr, bytes, cursor});
      reads.push_back(DeftRemoteRead{
          remote_addr, scratch() + cursor, bytes});
      cursor += bytes;
      ++next;
    }

    co_await client_->rdma_ctx()->read_batch(reads, DeftRdmaPurpose::Record);
    ++stats_.record_batch_doorbells;
    stats_.key_prefix_reads += reads.size();
    for (const DeftRemoteRead& read : reads) {
      stats_.key_prefix_bytes += read.len;
      stats_.record_bytes_read += read.len;
    }

    for (const PrefixProbe& probe : probes) {
      const char* prefix = scratch() + probe.scratch_offset;
      const auto* header =
          reinterpret_cast<const DeftRemoteKvRecordHeader*>(prefix);
      const uint64_t logical_total = sizeof(*header) + header->key_len +
                                     static_cast<uint64_t>(header->value_len);
      const uint64_t aligned_total = aligned_record_size(logical_total);
      const uint64_t hinted = deft_remote_record_length(probe.pointer);
      if (hinted != 0 && hinted != aligned_total) {
        throw std::runtime_error(
            "DeftRecordStore: key prefix pointer/header length mismatch");
      }
      const uint32_t available = static_cast<uint32_t>(
          std::min<uint64_t>(header->key_len,
                             probe.bytes - sizeof(*header)));
      keys[probe.index].assign(prefix + sizeof(*header), available);
      if (available < header->key_len) {
        tails.push_back(KeyTail{
            probe.index,
            probe.remote_offset + sizeof(*header) + available,
            header->key_len - available});
      }
      ++stats_.records_read;
    }
  }

  // Prefix bytes are already copied into the owning output strings, so the
  // registered scratch region can be reused for arbitrarily long key tails.
  size_t tail_next = 0;
  while (tail_next < tails.size()) {
    std::vector<DeftRemoteRead> reads;
    std::vector<size_t> tail_indices;
    reads.reserve(batch_max_reads_);
    tail_indices.reserve(batch_max_reads_);
    uint64_t cursor = 0;
    while (tail_next < tails.size() && reads.size() < batch_max_reads_) {
      const KeyTail& tail = tails[tail_next];
      if (tail.bytes > scratch_capacity()) {
        throw std::runtime_error("DeftRecordStore: key tail exceeds scratch");
      }
      if (cursor + tail.bytes > scratch_capacity()) break;
      reads.push_back(DeftRemoteRead{tail.remote_addr, scratch() + cursor,
                                     tail.bytes});
      tail_indices.push_back(tail_next);
      cursor += tail.bytes;
      ++tail_next;
    }
    co_await client_->rdma_ctx()->read_batch(reads, DeftRdmaPurpose::Record);
    ++stats_.record_batch_doorbells;
    stats_.key_tail_reads += reads.size();
    auto local_perf_1 = client_->rdma_ctx()->perf.Start(dmindex::perf::Metric::RecordParse);
    for (size_t i = 0; i < reads.size(); ++i) {
      const KeyTail& tail = tails[tail_indices[i]];
      keys[tail.index].append(static_cast<const char*>(reads[i].local),
                              reads[i].len);
      stats_.key_tail_bytes += reads[i].len;
      stats_.record_bytes_read += reads[i].len;
    }
    client_->rdma_ctx()->perf.Stop(local_perf_1);
  }
  co_return keys;
}

}  // namespace index_bench::deft
