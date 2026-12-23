#pragma once

#include <stdint.h>
#include "dpu_scan_corpus.h"

enum {
    DpaQuery = 0xd300,
    DpaEnd = 0xd302,
    DpaVerification = 0xd304,
    DpaBootstrap = 0xd305,
    DpaPrefill = 0xd307,
    DpaPrefillDone = 0xd308,
    DpaPrefillBatch = 0xd316,
    DpaReplyMagic = 0x53434e31,
    DpaCacheHit = 1u << 16,
    DpaCacheMiss = 1u << 17,
    DpaTimingSourceFixture = 1u << 18,
    DpaBaseSliceReply = 1u << 19,
    DpaGrouped = 1u << 30,
    DpaImmediate = 1u << 29,
    DpaMaxSlots = 4,
    DpaMaxQpsPerHandler = 8,
    DpaMaxHandlers = 128,
    DpaMaxConnections = 512,
    DpaMaxChunks = 170,
    DpaMaxGatherSges = 30,
    DpaTimingModes = 5,
    DpaTimingContiguousSource = 1,
    DpaTimingOriginalGather = 2,
    DpaTimingRawGather = 4,
    DpaTimingFixtureFill = 0xa5,
    DpaTimingFixtureBytes = 16u << 20,
    DpaDeltaCapacity = 4096,
    DpaMailboxStride = 4096,
    DpaRequestCapacity = 1024,
    DpaReplyStride = 8192,
    DpaRequestBytes = DpaMailboxStride * DpaMaxSlots,
    DpaMailboxBytes = DpaRequestBytes + DpaReplyStride * DpaMaxSlots,
    DpaSendQueue = 16,
    DpaCacheBlock = 64
};

#define DpaBootstrapMagic UINT64_C(0x4450554d424f5831)
#define DpaFinished UINT64_MAX
#define DpaTimingTag UINT64_C(0x44554c54494d4500)

struct DpaDeltaRequest {
    uint64_t sequence, extent, control;
    uint32_t generation, delta_offset;
    uint16_t count, flags;
    uint32_t bytes;
    uint64_t reserved;
};
struct DpaDeltaChunk {
    uint16_t offset, bytes;
};
struct DpaDeltaReply {
    uint64_t sequence;
    uint32_t magic, count, bytes, error;
};
struct DpaBootstrapRequest {
    uint64_t magic, reply, commit;
    uint32_t rkey, capacity;
};
struct DpaBootstrapReply {
    uint64_t magic, request, commit;
    uint32_t rkey, capacity;
};

enum { DpaPrefillDmaLanes = 3 };
struct DpaPrefillRead {
    uint64_t address;
    unsigned length;
    void* destination;
    unsigned descriptors;
};
struct DpaPrefillItem {
    uint64_t extent, control;
    uint32_t delta_offset, reserved;
};

struct DpaDeltaCacheEntry {
    uint64_t extent;
    uint32_t generation, offset;
    uint16_t bytes, records;
    uint32_t delta_offset;
};

static inline uint32_t dpa_delta_cache_index(uint64_t extent, uint32_t mask)
{
    extent ^= extent >> 30;
    extent *= UINT64_C(0xbf58476d1ce4e5b9);
    extent ^= extent >> 27;
    extent *= UINT64_C(0x94d049bb133111eb);
    extent ^= extent >> 31;
    return (uint32_t)extent & mask;
}
