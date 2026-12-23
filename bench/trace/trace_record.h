#pragma once

#include <cstddef>
#include <cstdint>
#include <type_traits>

// Keep the legacy qualified name/ABI. This is the existing v3 record format,
// not a new replay engine or a change to on-disk key selection/encoding.
namespace ycsb_trace {
struct TraceRecord {
  uint64_t keynum = 0;
  uint16_t scan_len = 0;
  uint16_t value_len = 8;
  uint8_t op_type = 2; // Existing wire opcode: Read.
  uint8_t flags = 0;
  uint16_t reserved = 0;
};
} // namespace ycsb_trace

namespace dmindex::replay {
inline constexpr size_t kTraceRecordBytes = 16;
static_assert(std::is_standard_layout_v<ycsb_trace::TraceRecord>);
static_assert(std::is_trivially_copyable_v<ycsb_trace::TraceRecord>);
static_assert(sizeof(ycsb_trace::TraceRecord) == kTraceRecordBytes);
static_assert(alignof(ycsb_trace::TraceRecord) == 8);
static_assert(offsetof(ycsb_trace::TraceRecord, keynum) == 0);
static_assert(offsetof(ycsb_trace::TraceRecord, scan_len) == 8);
static_assert(offsetof(ycsb_trace::TraceRecord, value_len) == 10);
static_assert(offsetof(ycsb_trace::TraceRecord, op_type) == 12);
static_assert(offsetof(ycsb_trace::TraceRecord, flags) == 13);
static_assert(offsetof(ycsb_trace::TraceRecord, reserved) == 14);

// Same uint32_t expression as both legacy GeneratorConfig implementations.
// Topology validation stays in the existing cold setup, not every operation.
constexpr uint32_t local_stream_id(uint32_t thread_id, uint32_t coro_id,
                                   uint32_t coros_per_thread) noexcept {
  return thread_id * coros_per_thread + coro_id;
}
} // namespace dmindex::replay
