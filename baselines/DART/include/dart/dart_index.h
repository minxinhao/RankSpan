#pragma once

#include "dart/dart_art.h"
#include "dart/dart_local_key_lock.h"
#include "dart/dart_options.h"
#include "dart/dart_rdma_ctx.h"
#include "storage/index_kv.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace index_bench {
namespace dart {

// Adapter that exposes the DART ART to the common VarLenKVIndex concept used
// by YCSB trace replay (see YCSB-Use/ycsb_trace_adapter.h).
//
// All public methods return coroutine tasks; callers must co_await them from
// within a coroutine and drive them with a single top-level rdma_client::run().
class DartIndex {
 public:
  DartIndex(DartTree* tree, DartClient* client,
            DartLocalKeyLockTable* local_key_locks = nullptr);

  // Required by VarLenKVIndex (asynchronous form).
  [[nodiscard]] task<> put(const ByteKey& key, const ByteValue& value);
  [[nodiscard]] task<> remove(const ByteKey& key);
  [[nodiscard]] task<std::optional<KVSlice>> get(const ByteKey& key);
  [[nodiscard]] task<std::vector<KVPair>> scan(const ByteKey& begin, size_t limit);

  // Expose underlying tree for advanced tests.
  [[nodiscard]] DartTree* tree() noexcept { return tree_; }

 private:
  DartTree* tree_;
  DartClient* client_;
};

} // namespace dart
} // namespace index_bench
