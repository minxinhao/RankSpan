#include "mart_common/record_store.h"

#include <cassert>
#include <cstring>
#include <limits>

namespace mart {

namespace {

constexpr uint64_t kPackedAddressMax = (1ULL << 48) - 1;

} // namespace

KVRecordStore::KVRecordStore(uint8_t mem_id, uint64_t base_addr)
    : mem_id_(mem_id), base_addr_(base_addr), arena_(8, '\0') {
  assert(mem_id_ < 8);
  assert(base_addr_ <= kPackedAddressMax);
  assert(base_addr_ % 8 == 0);
}

KVRecordPointer KVRecordStore::append(Key key, Value value) {
  const uint64_t offset = static_cast<uint64_t>(arena_.size());
  const uint64_t record_len = PackedKVRecord::required_size(key, value);
  assert(key.len <= std::numeric_limits<uint32_t>::max());
  assert(value.len <= std::numeric_limits<uint32_t>::max());
  assert(base_addr_ + offset <= kPackedAddressMax);
  assert(record_len <= std::numeric_limits<size_t>::max());

  const PackedKVHeader header{static_cast<uint32_t>(key.len),
                              static_cast<uint32_t>(value.len)};
  arena_.resize(static_cast<size_t>(offset + record_len));
  char *dst = arena_.data() + offset;
  std::memset(dst, 0, static_cast<size_t>(record_len));
  std::memcpy(dst, &header, sizeof(header));
  if (key.len > 0) {
    std::memcpy(dst + sizeof(PackedKVHeader), key.data,
                static_cast<size_t>(key.len));
  }
  if (value.len > 0) {
    std::memcpy(dst + sizeof(PackedKVHeader) + key.len, value.data,
                static_cast<size_t>(value.len));
  }
  ++record_count_;
  return KVRecordPointer::pack(mem_id_, base_addr_ + offset, record_len);
}

void KVRecordStore::reserve(uint64_t record_count,
                            uint64_t average_record_size) {
  const uint64_t bytes =
      PackedKVRecord::align_record_size(average_record_size) * record_count;
  arena_.reserve(static_cast<size_t>(bytes + 1));
}

Key KVRecordStore::key(KVRecordPointer pointer) const {
  if (!pointer.valid()) {
    return {};
  }
  const PackedKVHeader header = header_at(pointer);
  return Key(record_data(pointer) + sizeof(PackedKVHeader), header.key_len);
}

Value KVRecordStore::value(KVRecordPointer pointer) const {
  if (!pointer.valid()) {
    return {};
  }
  const PackedKVHeader header = header_at(pointer);
  return Value(record_data(pointer) + sizeof(PackedKVHeader) + header.key_len,
               header.value_len);
}

uint64_t KVRecordStore::raw_size(KVRecordPointer pointer) const {
  if (!pointer.valid()) {
    return 0;
  }
  if (pointer.has_embedded_length()) {
    return pointer.embedded_length();
  }
  const PackedKVHeader header = header_at(pointer);
  return PackedKVRecord::align_record_size(sizeof(PackedKVHeader) +
                                           header.key_len + header.value_len);
}

const char *KVRecordStore::record_data(KVRecordPointer pointer) const {
  assert(pointer.valid());
  const uint64_t offset = local_offset(pointer);
  assert(offset < arena_.size());
  return arena_.data() + offset;
}

PackedKVHeader KVRecordStore::header_at(KVRecordPointer pointer) const {
  assert(pointer.valid());
  [[maybe_unused]] const uint64_t offset = local_offset(pointer);
  assert(offset + sizeof(PackedKVHeader) <= arena_.size());
  PackedKVHeader header{};
  std::memcpy(&header, record_data(pointer), sizeof(header));
  assert(offset + sizeof(PackedKVHeader) + header.key_len + header.value_len <=
         arena_.size());
  return header;
}

uint64_t KVRecordStore::local_offset(KVRecordPointer pointer) const {
  assert(pointer.mem_id() == mem_id_);
  assert(pointer.p_addr() >= base_addr_);
  return pointer.p_addr() - base_addr_;
}

} // namespace mart
