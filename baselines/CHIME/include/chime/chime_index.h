#pragma once

#include "mart_common/index.h"
#include "mart_common/record_store.h"

#include <cstdint>
#include <cstddef>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

namespace chime_index {

struct ChimeIndexOptions {
  uint8_t mem_id = 0;
  uint64_t base_addr = 0;
};

class ChimeIndex final : public mart::Index {
public:
  ChimeIndex();
  explicit ChimeIndex(ChimeIndexOptions options);
  ~ChimeIndex() override;

  ChimeIndex(const ChimeIndex &) = delete;
  ChimeIndex &operator=(const ChimeIndex &) = delete;

  ChimeIndex(ChimeIndex &&) noexcept;
  ChimeIndex &operator=(ChimeIndex &&) noexcept;

  std::string_view name() const override;

  bool put(mart::Key key, mart::Value value) override;

  std::optional<mart::OwnedBytes> get(mart::Key key) const override;

  std::vector<mart::KVPair> scan(mart::Key start, size_t count) const override;

  void reserve_records(uint64_t record_count, uint64_t average_record_size);

  uint64_t record_count() const;

  std::optional<mart::KVRecordPointer> record_pointer(mart::Key key) const;

  uint64_t record_raw_size(mart::KVRecordPointer pointer) const;

  uint64_t leaf_count() const;

  uint16_t root_level() const;

private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

} // namespace chime_index
