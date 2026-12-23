#pragma once

#include "mart_common/varlen_kv.h"

#include <cstddef>
#include <optional>
#include <string_view>
#include <vector>

namespace mart {

class Index {
public:
  virtual ~Index() = default;

  virtual std::string_view name() const = 0;

  virtual bool put(Key key, Value value) = 0;

  virtual std::optional<OwnedBytes> get(Key key) const = 0;

  virtual std::vector<KVPair> scan(Key start, size_t count) const = 0;
};

} // namespace mart
