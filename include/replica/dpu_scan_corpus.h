#pragma once
#include <stdint.h>
#include "marked_ds_length.h"

enum {
    DpaScanCorpusPublish = 0xd30a,
    DpaBaseHotRankReport = 0xd315,
    DpaBaseHeatSummaryReport = 0xd317,
    DpaBaseMissReport = 0xd318,
    DpaOrderedDeltaAck = 0xd319,
    DpaBaseRecycleAck = 0xd31a,
    DpaBaseRecycleRetire = 1,
    DpaBaseRecycleInstall = 2,
    DpaOrderedDeltaRevisionOffset = 16,
    DpaBaseRenewalBytes = 4u << 20,
    DpaRankCreditGroup = 16,
    DpaRankCreditReserveBytes = 5u << 18,
    DpaScanCorpusQuery = 0xd30b,
    DpaHotScanReport = 0xd30c,
    DpaHotScanPlanQuery = 0xd30d,
    DpaHotScanInstall = 0xd30e,
    DpaHotScanReadyQuery = 0xd30f,
    DpaHotScanRounds = 2,
    DpaHotScanSamplesPerSource = 512,
    DpaBaseHotMaxRangesPerSource = 4 * DpaHotScanSamplesPerSource,
    DpaBaseHotMaxSources = 16 * 4,
    DpaBaseHotMaxReportBytes = 32 * DpaBaseHotMaxSources * DpaBaseHotMaxRangesPerSource,
    DpaHotScanMaxReportBytes = DpaHotScanSamplesPerSource * 16 * 8,
    DpaScanCorpusMiss = 1,
    DpaOrderedDeltaReadCapability = 1u << 25,
    DpaBaseDeltaReplyCapability = 1u << 26,
    DpaScanCorpusReadCapability = 1u << 27,
    DpaScanCorpusCapability = 1u << 28,
    DpaHotDeltaPayloadStart = 64,
    DpaScanCorpusFrames = 32,
    DpaScanCorpusMaxFrames = 131072,
    DpaBaseViewStandardFrames = 3 * DpaScanCorpusMaxFrames,
    DpaBaseViewMaxFrames = 2 * DpaBaseViewStandardFrames,
    DpaScanCorpusLength = 200,
    DpaScanCorpusCapacity = 256u << 10,
    DpaScanCorpusMaxCapacity = 256u << 20,
    DpaOnlineBaseMaxCapacity = 512u << 20,
    DpaOnlineBaseMaxFrames = 4u * DpaBaseViewStandardFrames,
    DpaScanCorpusReplyMagic = 0x53435a34,
    DpaBaseFrameChecksum = 1u << 30
};

/* The first batch occupies one eighth of the existing pool. Keep both images
   aligned and immutable for the duration of the run. */
static inline uint32_t dpa_base_first_batch_bytes(uint32_t capacity)
{
    return (capacity / 8u) & ~4095u;
}

enum DpaOnlineDeltaMode {
    DpaCapturedDelta = 0,
    DpaCapturedDeltaWithDs,
    DpaLiveDeltaWithDs,
    DpaLiveDeltaFreshPlan
};

struct DpaScanCorpusRemote {
    uint64_t address;
    uint32_t rkey, capacity;
};

/* Placed immediately after the 4-byte Delta chunk descriptors. */
struct DpaDeltaBaseSlice {
    uint32_t offset, bytes, epoch_low, epoch_high;
};

struct DpaBaseExtent {
    uint64_t address, generation;
    uint32_t meta_bytes, base_bytes, first_frame, frame_count;
};

#define DPA_BASE_VIEW_LZ4 0x80000000u
#define DPA_BASE_VIEW_HOT_SPAN 0x40000000u
#define DPA_BASE_VIEW_PACKED_DELTA 0x20000000u
/* Whole 32 KiB Base and 4 KiB Delta fit in the two halves of a directory word. */
static inline uint32_t dpa_base_raw_end(uint32_t word) { return word & 0xffffu; }
static inline uint32_t dpa_packed_delta_end(uint32_t word) { return word >> 16; }


struct DpaBaseViewWireHeader {
    uint64_t epoch;
    uint32_t extents, frames;
};

/* The phase word is published last. Retire carries sorted uint64_t addresses.
   Install carries extent descriptors, absolute frame offsets and raw ends. */
struct DpaBaseRecycleHeader {
    uint64_t phase, epoch;
    uint32_t bytes, extents, frames, round;
};

/* For a COW event, begin/end carry the two halves of the predecessor address. */
#define DPA_BASE_HOT_PREDECESSOR 0x80000000u
struct DpaBaseHotSample {
    uint64_t address, control;
    uint32_t meta_bytes, base_bytes, begin, end;
};

struct DpaBaseHeatSummary {
    uint64_t address, control;
    uint32_t requested_bytes, visits;
    uint16_t meta_bytes, base_bytes, begin, end;
};

struct DpaOrderedDeltaView {
    uint64_t extent;
    uint32_t generation, offset;
    uint16_t records, bytes;
    // For online sorted replicas only: one plus the first descriptor's index.
#ifdef __cplusplus
    uint32_t reserved=0;
#else
    uint32_t reserved;
#endif
};

#define DpaOrderedDeltaDsOnly (UINT32_C(1)<<31)

static inline uint32_t dpa_ordered_delta_ds_start(uint32_t reserved)
{
    return reserved & ~DpaOrderedDeltaDsOnly;
}

/* The sidecar uses the immutable Base view's extent and frame ordinals.
   It stores one packed prefix cut per extent, followed by cumulative
   distinct-new-key counts (one byte per 16-record frame). */
struct DpaRankCreditHeader {
    uint64_t epoch;
    uint32_t extents, frames;
};

/* A patch carries replacement cuts and zero-record tombstones. */
#define DpaHotDeltaCatalogPatch (UINT32_C(1)<<31)

struct DpaHotDeltaDirectory {
    uint64_t epoch;
    uint32_t offset, count;
};

static inline uint32_t dpa_hot_delta_bank_bytes(uint32_t capacity)
{
    return (capacity / 2) & ~63u;
}

static inline uint32_t dpa_rank_delta_bank_bytes(uint32_t capacity,unsigned rank_credit)
{
    const uint32_t reserve=rank_credit?DpaRankCreditReserveBytes:0;
    return capacity>reserve?dpa_hot_delta_bank_bytes(capacity-reserve):0;
}

/* The first header and revision live at zero. Each catalog has its own
   slot after the body arena. Catalog entries use absolute MR offsets. */
struct DpaSharedDeltaLayout {
    uint32_t body_end, catalog_bytes;
};

static inline struct DpaSharedDeltaLayout dpa_shared_delta_layout(uint32_t capacity,unsigned rank_credit)
{
    const uint32_t reserve=rank_credit?DpaRankCreditReserveBytes:0;
    const uint32_t usable=capacity>reserve?(capacity-reserve)&~63u:0;
    const uint32_t slot=(usable/12)&~63u;
    const struct DpaSharedDeltaLayout layout={usable-2*slot,slot};
    return layout;
}

static inline uint32_t dpa_shared_delta_body_limit(uint32_t body_end)
{
    // Leave room to write a replacement while the current body is still live.
    return body_end-((body_end/16)&~63u);
}

static inline uint32_t dpa_hot_delta_refresh_bytes(uint32_t capacity)
{
    return (capacity / 8) & ~63u;
}

enum { DpaOrderedDeltaDemandHint = 1 };

struct DpaDeltaDemandHint {
    uint64_t extent, control;
};

struct DpaHotDeltaRefreshSource {
    struct DpaOrderedDeltaView view;
    uint32_t delta_offset, descriptor_bytes;
    uint32_t body_crc, ds_crc;
};

/* Both layouts retain the publication bit and nine-bit rank code. */
static inline unsigned dpa_length_ds_bytes(uint16_t descriptor,int new_key_bit_ds)
{
    return new_key_bit_ds ? decode_marked_ds_len((descriptor >> 9) & 31u) :
        ((descriptor >> 9) & 63u) * 8u;
}

struct DpaHotDeltaBuild {
    uint8_t *image;
    struct DpaHotDeltaRefreshSource *refresh_sources;
    uint32_t refresh_capacity, refresh_count;
    uint32_t capacity, min_tail, image_bytes, extents, stale, invalid;
    enum DpaOnlineDeltaMode mode;
    uint32_t new_key_bit_ds;
    uint64_t payload_bytes, dma_bytes, build_ns;
    uint64_t refresh_old_bytes, refresh_tail_bytes;
    uint32_t refresh_invalid_tail, refresh_invalid_merge, carry_complete, refresh_admitted;
    uint32_t ds_only_reserve, ds_only_bytes, ds_only_extents;
    uint32_t catalog_offset, catalog_capacity;
    struct DpaHotDeltaDirectory initial_catalog;
    uint64_t reused_body_bytes, written_body_bytes;
    uint32_t deferred_bodies, catalog_bytes, full_catalog_bytes, sparse_catalog;
    uint32_t refresh_shards, refresh_shard, retained_extents, examined_sources;
    const struct DpaDeltaDemandHint *demand_hints;
    uint32_t demand_hint_count, demand_filter;
};

struct DpaBaseBuildStats {
    uint64_t source_dma_ns, build_ns, source_dma_B;
};

struct DpaBaseHotStats {
    struct DpaBaseBuildStats build;
    uint64_t samples, report_bytes, report_dma_ns, crc_ns;
    uint64_t prefix_bytes, rank_directory_bytes;
    uint64_t shared_value_bytes, shared_value_elided_bytes, shared_value_extents;
    uint32_t candidates, extents, frames, stale, unprofitable;
};

struct DpaBaseFrameHeader {
    uint32_t raw_bytes, compressed_bytes;
};

struct DpaScanCorpusFrame {
    uint32_t offset, bytes;
};

struct DpaScanCorpusHeader {
    uint64_t epoch;
    uint32_t bytes, count;
};

static inline uint32_t dpa_base_view_frame_limit(uint32_t capacity)
{
    // Keep the existing directory bound for the original pool sizes.
    return capacity > (128u << 20) ? DpaBaseViewStandardFrames : DpaScanCorpusMaxFrames;
}

static inline uint32_t dpa_scan_corpus_directory_bytes(uint32_t count)
{
    return sizeof(struct DpaScanCorpusHeader) + count * sizeof(struct DpaScanCorpusFrame);
}

static inline const struct DpaScanCorpusFrame *dpa_scan_corpus_frames(
    const struct DpaScanCorpusHeader *header)
{
    return (const struct DpaScanCorpusFrame *)(header + 1);
}

struct DpaHotScanPlan {
    uint64_t epoch;
    uint64_t keys[DpaScanCorpusFrames];
    uint32_t count;
    uint32_t reserved;
};

static inline uint32_t dpa_hot_scan_slot_offset(uint32_t round)
{
    return (round - 1) * (DpaScanCorpusCapacity / DpaHotScanRounds);
}

static inline uint32_t dpa_scan_corpus_notification(uint64_t sequence, unsigned slot)
{
    return ((uint32_t)sequence << 2) | slot;
}
