#pragma once
#include "bltree_rdma_ctx.h"
#include <cstdint>

namespace dmindex::runtime::compact {
// One instance per coroutine, borrowing that coroutine's existing ctx/MR.
// Only between index operations: resets the native scratch before each word.
// Logical offsets address MN0's reserved control region through map_offset.
class NativeWords {
 public:
  explicit NativeWords(index_bench::bltree::BlTreeRdmaCtx &ctx) : ctx_(ctx) {}
  task<uint64_t> load(uint64_t offset) {
    ctx_.buffer_alloc()->ReSet(0);
    auto *word=ctx_.buffer_alloc()->alloc<uint64_t>(1,true);
    co_await ctx_.read(offset,word,sizeof(*word));
    ++reads;
    co_return *word;
  }
  task<> store(uint64_t offset,uint64_t value) {
    ctx_.buffer_alloc()->ReSet(0);
    auto *word=ctx_.buffer_alloc()->alloc<uint64_t>(1,true);
    *word=value;
    co_await ctx_.write(offset,word,sizeof(*word));
    ++writes;
  }
  task<bool> cas(uint64_t offset,uint64_t expected,uint64_t desired) {
    ctx_.buffer_alloc()->ReSet(0);
    const bool result=co_await ctx_.cas_n(offset,expected,desired);
    ++atomics;
    co_return result;
  }
  task<> pause() { co_await ctx_.client()->yield(); }
  uint64_t reads=0,writes=0,atomics=0;
 private:
  index_bench::bltree::BlTreeRdmaCtx &ctx_;
};
} // namespace dmindex::runtime::compact
