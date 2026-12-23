#pragma once
#include "aiordma.h"
#include "buffer_alloc.h"
#include "r_addr.h"
#include "r_alloc.h"
#include "rdma_ctx.h"
#include <cstdint>
#include <vector>

#if defined(DMINDEX_RDMA_BACKEND_DWTREE) == defined(DMINDEX_RDMA_BACKEND_MART)
#error "Select exactly one DMIndex RDMA backend using its CMake target"
#endif
namespace dmindex::rdma {
using Context = ::rdma_ctx;
using Worker = ::rdma_client;
using RemoteAddress = ::r_addr;
using BufferAllocator = ::BufferAlloc;
using RemoteAllocator = ::RAlloc;
using Read = ::SingleRead;
using Write = ::SingleWrite;

// Non-owning ordinary-function forwarding. No coroutine is created here.
// Batch vectors, buffers and CAS operands retain native lifetime requirements.
template <class NativeContext> class BasicTransport {
 public:
  explicit BasicTransport(NativeContext& context) noexcept : context_(&context) {}
  NativeContext& native() const noexcept { return *context_; }
  decltype(auto) read(RemoteAddress address, void* buffer, uint32_t bytes,
                      bool back = false) const {
    return context_->read(address, buffer, bytes, back);
  }
  decltype(auto) write(RemoteAddress address, void* buffer, uint32_t bytes,
                       bool back = false) const {
    return context_->write(address, buffer, bytes, back);
  }
  decltype(auto) cas(RemoteAddress address, uint64_t& expected, uint64_t desired,
                     bool back = false) const {
    return context_->cas(address, expected, desired, back);
  }
  decltype(auto) masked_cas(RemoteAddress address, uint64_t& expected,
                            uint64_t desired, uint64_t mask,
                            bool back = false) const {
    return context_->dev_cas_mask(address, expected, desired, mask, back);
  }
  decltype(auto) read_batch(std::vector<Read>& requests) const {
    return context_->doorbell_read(requests);
  }
  decltype(auto) write_batch(std::vector<Write>& requests) const {
    return context_->doorbell_write(requests);
  }
  decltype(auto) pure_read(RemoteAddress address, void* buffer, uint32_t bytes,
                           bool back = false) const {
    return context_->pure_read(address, buffer, bytes, back);
  }
  decltype(auto) pure_write(RemoteAddress address, void* buffer, uint32_t bytes,
                            bool back = false) const {
    return context_->pure_write(address, buffer, bytes, back);
  }
 private:
  NativeContext* context_;
};
using Transport = BasicTransport<Context>;
static_assert(sizeof(Transport) == sizeof(Context*));
}  // namespace dmindex::rdma
