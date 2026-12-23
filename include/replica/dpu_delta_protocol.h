#pragma once
#include <cstdint>
#include <cstddef>
#include "dpu_scan_corpus.h"
namespace index_bench::tree_group::dpu_delta {
constexpr uint16_t Query=0xd300,Verification=0xd304,Bootstrap=0xd305,Reset=0xd306,End=0xd302,Prefill=0xd307,PrefillDone=0xd308,FullScan=0xd309,PrefillBatch=0xd316;
constexpr uint64_t BootstrapMagic=0x4450554d424f5831ULL;
constexpr uint64_t TimingTag=0x44554c54494d4500ULL;
constexpr unsigned TimingModes=5, GatherPayloadLimit=29;
constexpr unsigned TimingContiguousSource=1, TimingOriginalGather=2, TimingSoftwareCopy=3, TimingRawGather=4;
constexpr uint32_t TimingSourceFixture=1u<<18,BaseSliceReply=1u<<19;
constexpr uint32_t ReplyMagic=0x53434e31,StatusMask=0xffff,CacheHit=1u<<16,CacheMiss=1u<<17,ResetCapability=1u<<31,ImmediateCapability=1u<<29;
constexpr unsigned MaxChunks=170,DeltaCapacity=4096,RequestAt=0,RequestCommitSource=1024,ReplyAt=4096,ReplyCommit=12288,ReadAt=16384,LocalBytes=131072;
constexpr uint32_t CompressedReplyMagic=0x53435a34,MaxScanReply=65536,ScanCrossedShift=16;
struct Chunk {uint16_t offset=0,bytes=0;};
struct PrefillItem {
  uint64_t extent,control;
  uint32_t delta_offset,reserved=0;
};
static_assert(sizeof(PrefillItem)==24);
constexpr unsigned MaxPrefillBatch=40;
struct Header {uint64_t sequence=0,extent=0,control=0;uint32_t generation=0,delta_offset=0;uint16_t count=0,flags=Query;uint32_t bytes=0;uint64_t reserved=0;};
struct Response {uint64_t sequence=0;uint32_t magic=ReplyMagic,count=0,bytes=0,error=0;};
struct BootstrapRequest {uint64_t magic=BootstrapMagic,reply=0,commit=0;uint32_t rkey=0,capacity=0;};
struct BootstrapReply {uint64_t magic=BootstrapMagic,request=0,commit=0;uint32_t rkey=0,capacity=0;};
static_assert(sizeof(Header)==48&&sizeof(Chunk)==4&&sizeof(Response)==24&&sizeof(BootstrapRequest)==32&&sizeof(BootstrapReply)==32);
inline void from_device(){
#if defined(__aarch64__)
 asm volatile("dmb oshld" ::: "memory");
#elif defined(__x86_64__)
 asm volatile("lfence" ::: "memory");
#else
#error Unsupported DMA polling architecture
#endif
}
inline void to_device(){
#if defined(__aarch64__)
 asm volatile("dmb oshst" ::: "memory");
#elif defined(__x86_64__)
 asm volatile("" ::: "memory");
#endif
}
}
