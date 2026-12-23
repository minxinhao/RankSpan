#include "dmindex/replay/wall_perf.h"
#pragma once

#include "dmindex/rdma/native.h"
#include "dart/dart_scan_observation.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace index_bench {
namespace dart {

enum class DartRdmaPurpose : uint8_t {
  Other,
  InternalNode,
  LeafRecord,
  ParentSlot,
  RecordPublish,
  MutationLock,
};

enum class DartRemoteAllocKind : uint8_t {
  Other,
  InternalNode,
  LeafRecord,
};

class DartClient;

struct DartRemoteRead {
  uint64_t fptr = 0;
  void* local = nullptr;
  uint32_t len = 0;
  // Other inherits the purpose supplied to read_batch(). A request-specific
  // value keeps mixed doorbells attributable to leaf/slot/header reads.
  DartRdmaPurpose purpose = DartRdmaPurpose::Other;
};

struct DartRdmaStats {
  static constexpr size_t kMaxMemoryNodes = 16;

  uint64_t read_ops = 0;
  uint64_t read_bytes = 0;
  std::array<uint64_t, kMaxMemoryNodes> read_ops_by_mem{};
  std::array<uint64_t, kMaxMemoryNodes> read_bytes_by_mem{};
  uint64_t write_ops = 0;
  uint64_t write_bytes = 0;
  std::array<uint64_t, kMaxMemoryNodes> write_ops_by_mem{};
  std::array<uint64_t, kMaxMemoryNodes> write_bytes_by_mem{};
  uint64_t cas_ops = 0;
  uint64_t cas_success = 0;
  uint64_t cas_fail = 0;
  uint64_t faa_ops = 0;
  uint64_t doorbell_read_batches = 0;
  uint64_t doorbell_read_ops = 0;
  // Logical awaited read waves whose result may select the next remote
  // address. One read_batch call is one stage even when it spans MNs or is
  // split into several hardware completion groups.
  uint64_t dependent_address_stages = 0;
  uint64_t doorbell_internal_read_ops = 0;
  uint64_t doorbell_leaf_record_read_ops = 0;
  uint64_t doorbell_parent_slot_read_ops = 0;
  uint64_t doorbell_other_read_ops = 0;
  uint64_t doorbell_internal_only_batches = 0;
  uint64_t doorbell_leaf_only_batches = 0;
  uint64_t doorbell_parent_slot_only_batches = 0;
  uint64_t doorbell_mixed_batches = 0;
  uint64_t doorbell_other_only_batches = 0;
  uint64_t internal_read_ops = 0;
  uint64_t internal_read_bytes = 0;
  uint64_t leaf_record_read_ops = 0;
  uint64_t leaf_record_read_bytes = 0;
  uint64_t parent_slot_read_ops = 0;
  uint64_t internal_write_ops = 0;
  uint64_t internal_write_bytes = 0;
  uint64_t record_write_ops = 0;
  uint64_t record_write_bytes = 0;
  uint64_t lock_cas_ops = 0;
  uint64_t publish_cas_ops = 0;
  uint64_t remote_alloc_ops = 0;
  uint64_t remote_alloc_requested_bytes = 0;
  uint64_t remote_alloc_aligned_bytes = 0;
  std::array<uint64_t, kMaxMemoryNodes> remote_alloc_ops_by_mem{};
  std::array<uint64_t, kMaxMemoryNodes> remote_alloc_aligned_bytes_by_mem{};
  uint64_t internal_alloc_ops = 0;
  uint64_t internal_alloc_requested_bytes = 0;
  uint64_t internal_alloc_aligned_bytes = 0;
  uint64_t leaf_alloc_ops = 0;
  uint64_t leaf_alloc_requested_bytes = 0;
  uint64_t leaf_alloc_aligned_bytes = 0;
};

inline void dart_record_dependent_address_stage(
    DartRdmaStats& stats, size_t logical_reads = 1) noexcept {
  if (logical_reads != 0) ++stats.dependent_address_stages;
}

// Per-coroutine RDMA context for real RNIC operations.
// All local buffers passed to read/write/cas must reside in the registered
// business MR region managed by the BufferAlloc supplied at construction.
class DartRdmaCtx {
 public:
  dmindex::perf::Perf perf; // owned by this source/coroutine; reset at phase boundaries
 public:
  struct RemoteSlice {
    uint32_t mem_id = 0;
    uint64_t start = 0; // absolute remote offset (not shifted)
    uint64_t end = 0;
    uint64_t now = 0;
  };

  DartRdmaCtx(rdma_client* client, rdma_ctx* ctx, BufferAlloc* alloc);

  DartRdmaCtx(const DartRdmaCtx&) = delete;
  DartRdmaCtx& operator=(const DartRdmaCtx&) = delete;

  [[nodiscard]] rdma_client* client() const noexcept { return client_; }
  [[nodiscard]] rdma_ctx* rdma_ctx_ptr() const noexcept { return ctx_; }
  [[nodiscard]] BufferAlloc* buffer_alloc() const noexcept { return alloc_; }

  // Initialize remote allocation slice for a given mem_id.
  // remote_base is the absolute base address of the remote MR for mem_id.
  // The returned fptr from malloc_remote is mem_id + global_offset within
  // that MR, so make_raddr reconstructs remote_base + global_offset.
  void init_remote_slice(uint32_t mem_id, uint64_t remote_base,
                         uint64_t remote_len, uint32_t thread_index,
                         uint32_t thread_per_compute);
  void set_preferred_mem_id(uint32_t mem_id) noexcept {
    preferred_mem_id_ = mem_id;
  }

  // Bump-pointer allocate remote space. Returns encoded fptr (mem_id + offset).
  // Not thread-safe by design (per-coroutine allocator).
  [[nodiscard]] bool malloc_remote(
      uint32_t size, uint64_t& out_fptr,
      DartRemoteAllocKind kind = DartRemoteAllocKind::Other);

  // Adjust each slice's bump pointer by the given fptr offset.
  // Must be called after init_remote_slice once the caller knows the
  // allocator region offset (e.g. after root Node256 + skip table).
  void set_alloc_start_offset(uint64_t fptr);

  // Build r_addr from encoded fptr.
  [[nodiscard]] r_addr make_raddr(uint64_t fptr) const noexcept;

  // Coroutine RDMA primitives.
  task<> read(uint64_t fptr, void* lbuf, uint32_t len,
              DartRdmaPurpose purpose = DartRdmaPurpose::Other);
  task<> read_batch(std::span<const DartRemoteRead> reads,
                    DartRdmaPurpose purpose = DartRdmaPurpose::Other);
  task<> write(uint64_t fptr, void* lbuf, uint32_t len,
               DartRdmaPurpose purpose = DartRdmaPurpose::Other);
  task<bool> cas(uint64_t fptr, uint64_t& cmp, uint64_t swap,
                 DartRdmaPurpose purpose = DartRdmaPurpose::Other);
  task<uint64_t> faa(uint64_t fptr, uint64_t add);

  dmindex::rdma_observation::Observer observation;
  ScanTrace scan_trace;
  dmindex::perf::Perf cache_perf; // all cache lookups sampled to cover rare misses
  struct IoPurpose {
    uint64_t read_wr=0,read_bytes=0,single_groups=0,batch_groups=0,batch_wr=0;
    dmindex::rdma_observation::FutureCounts waits{};
  };
  std::array<IoPurpose,6> io_purposes{}; // internal/record/rep/parent/other/mixed
  bool observation_enabled=false;
  unsigned representative_depth=0;
  void configure_observation(dmindex::perf::Config c,uint64_t source) {
    observation_enabled=c.enabled;
    observation.reset(c.sample_log2,source);
    scan_trace.configure(c.enabled,c.sample_log2,source);
    auto cache_config=c;cache_config.sample_log2=0;cache_perf.Configure(cache_config,source);
    io_purposes={};representative_depth=0;
  }
  template<class F> decltype(auto) observe_submit(F&&f) {
    dmindex::rdma_observation::Scope binding(
        observation_enabled ? &observation : nullptr);
    return std::forward<F>(f)();
  }
  unsigned read_purpose(DartRdmaPurpose p) const {
    if(p==DartRdmaPurpose::InternalNode)return 0;
    if(p==DartRdmaPurpose::LeafRecord)return representative_depth?2:1;
    if(p==DartRdmaPurpose::ParentSlot)return 3;
    return 4;
  }
  static ScanPart io_part(unsigned p) {
    constexpr ScanPart names[]={ScanPart::ReadInternal,ScanPart::ReadRecord,
      ScanPart::ReadRepresentative,ScanPart::ReadParent,ScanPart::ReadOther,ScanPart::ReadMixed};
    return names[p];
  }
  void count_observed_read(DartRdmaPurpose p,uint32_t bytes) {
    if(!observation_enabled)return;
    auto &x=io_purposes[read_purpose(p)];++x.read_wr;x.read_bytes+=bytes;
  }
  unsigned batch_purpose(const std::array<bool,4>&v) const {
    if(size_t(v[0])+v[1]+v[2]+v[3]!=1)return 5;
    return v[0]?0:v[1]?(representative_depth?2:1):v[2]?3:4;
  }
  struct RepresentativeScope {
    DartRdmaCtx*ctx;
    ScanTrace::Guard timing;
    explicit RepresentativeScope(DartRdmaCtx*c)
      :ctx(c),timing(c->scan_trace.enter(ScanPart::Representative)) {++ctx->representative_depth;}
    RepresentativeScope(const RepresentativeScope&)=delete;
    ~RepresentativeScope(){--ctx->representative_depth;}
  };
  RepresentativeScope representative_scope(){return RepresentativeScope(this);}
  void print_observation(std::ostream&out,const char*phase,uint32_t cn,
      uint32_t thread,uint32_t coro,uint64_t ops) const {
    if(!observation_enabled)return;
    scan_trace.print(out,phase,cn,thread,coro,ops);
    cache_perf.Print(out,"dart",phase,ops);
    constexpr const char*names[]={"Internal","RecordData","Representative","ParentSlot","Other","Mixed"};
    for(size_t i=0;i<io_purposes.size();++i){
      const auto&x=io_purposes[i];
      out<<"dart_io_purpose phase="<<phase<<" cn="<<cn<<" thread="<<thread
         <<" coro="<<coro<<" purpose="<<names[i]<<" ops="<<ops
         <<" read_wr="<<x.read_wr<<" read_bytes="<<x.read_bytes
         <<" single_groups="<<x.single_groups<<" batch_groups="<<x.batch_groups
         <<" batch_wr="<<x.batch_wr<<" actual_await_calls="<<x.waits.awaits
         <<" actual_rdma_suspensions="<<x.waits.suspends
         <<" wait_samples="<<x.waits.samples<<" wait_wall_ns="<<x.waits.wait_ns
         <<" sample_log2="<<scan_trace.log2<<" scope=read_wr_object_and_unique_await\n";
    }
  }
  [[nodiscard]] DartRdmaStats stats() const noexcept { return stats_; }
  [[nodiscard]] uint64_t read_request_count() const noexcept { return stats_.read_ops; }
  [[nodiscard]] uint64_t leaf_read_count() const noexcept { return stats_.leaf_record_read_ops; }
  void reset_stats() noexcept { stats_ = {}; }

 private:
  rdma_client* client_ = nullptr;
  rdma_ctx* ctx_ = nullptr;
  // Allocator slices: per-thread/coro partition used by malloc_remote.
  std::vector<RemoteSlice> slices_;
  // Full remote MR bounds per mem_id, used for read/write/cas validation.
  // Coroutines may read nodes allocated by other coroutines, so bounds must
  // cover the entire remote MR, not just the local allocator partition.
  std::vector<RemoteSlice> mr_bounds_;
  std::vector<uint64_t> remote_bases_;  // per-mem_id MR base for global fptr decoding
  uint32_t preferred_mem_id_ = 0;

  BufferAlloc* alloc_;

  // Registered 8-byte buffer used exclusively for CAS compare/result.
  // Stack memory must never be passed to RDMA CAS operations.
  uint64_t* cas_buf_ = nullptr;
  uint64_t* faa_buf_ = nullptr;
  DartRdmaStats stats_;

  // Validate that [fptr, fptr + len) lies inside the registered remote MR.
  // Logs the offending fptr and aborts on failure.
  void check_raddr_in_mr(const char* op, uint64_t fptr, uint32_t len) const;
};

// Process-level RDMA cluster setup.
// One independent registered MR is created per worker thread and partitioned
// into per-coroutine BufferAllocs.  The worker tempmp is reserved exclusively
// for SGE/WR/control metadata.

} // namespace dart
} // namespace index_bench

#include "dmindex/runtime/adapters/dart/rdma_cluster.h"
