#include <stdbool.h>
#include <doca_dpa_dev.h>
#include <doca_dpa_dev_verbs.h>
#include <doca_dpa_dev_buf.h>
#include <doca_dpa_dev_sync_event.h>
#include <dpaintrin.h>
#include "../common/channel.h"

_Static_assert(sizeof(struct DpaDeltaRequest) == 48, "ART-RA Delta request");
_Static_assert(sizeof(struct DpaPrefillItem) == 24, "ART-RA Delta prefill descriptor");
_Static_assert(sizeof(struct DpaDeltaChunk) == 4, "ART-RA Delta chunk");
_Static_assert(sizeof(struct DpaDeltaReply) == 24, "ART-RA Delta reply");
_Static_assert(DpaCacheBlock % 8 == 0 && DpaRequestBytes % 8 == 0 &&
               DpaReplyStride % 8 == 0, "Aligned Delta payload and reply slots");
typedef uint64_t DeltaWord __attribute__((may_alias));
_Static_assert(sizeof(struct DpaBootstrapReply) == 32, "ART-RA bootstrap reply");

static void fail_channel(struct DpaDeltaChannel *ch, unsigned error)
{
    ch->failed = error;
    __dpa_thread_memory_writeback();
    doca_dpa_dev_sync_event_update_set(ch->control_event, DpaFinished);
    doca_dpa_dev_thread_finish();
}

static void post_receive(struct DpaDeltaChannel *ch, unsigned bytes)
{
    struct doca_dpa_dev_verbs_recv_wr work = {0};
    struct doca_dpa_dev_verbs_sge sge = {
        .addr = ch->mailbox, .lkey = ch->mailbox_key, .length = bytes
    };
    if (bytes)
        doca_dpa_dev_verbs_recv_wr_set_sg_list(&work, &sge);
    doca_dpa_dev_verbs_recv_wr_set_sg_num_sge(&work, bytes ? 1 : 0);
    doca_dpa_dev_verbs_qp_post_recv_wr(ch->qp, &work);
    doca_dpa_dev_verbs_qp_commit_recv(ch->qp);
}

static uint64_t refill_receive(struct DpaDeltaChannel *ch, bool measure)
{
    const uint64_t begin = measure ? __dpa_thread_time() : 0;
    post_receive(ch, 0);
    return measure ? __dpa_thread_time() - begin : 0;
}

static uint64_t track_send(struct DpaDeltaChannel *ch, unsigned slot, bool signal, unsigned timing)
{
    const uint64_t start = timing ? __dpa_thread_time() : 0;
    if (signal) {
        const unsigned tx = ch->tx_tail++ % DpaSendQueue;
        ch->tx_slots[tx] = slot;
        ch->tx_sample[tx] = timing;
        ch->slot[slot].sending = 1;
        if (timing)
            ch->tx_tick[tx] = start;
    }
    return start;
}

static uint64_t post_write_sges(struct DpaDeltaChannel *ch, unsigned slot,
                            struct doca_dpa_dev_verbs_sge *sges, unsigned count,
                            uint64_t to, unsigned key, bool imm, bool signal, uint32_t notification,
                            unsigned timing)
{
    struct doca_dpa_dev_verbs_send_wr work = {0};
    doca_dpa_dev_verbs_send_wr_set_sg_list(&work, sges);
    doca_dpa_dev_verbs_send_wr_set_sg_num_sge(&work, count);
    if (signal)
        doca_dpa_dev_verbs_send_wr_set_send_flags(&work, DOCA_DPA_DEV_VERBS_SEND_WR_FLAGS_SIGNALED);
    doca_dpa_dev_verbs_send_wr_set_rdma_rkey(&work, key);
    doca_dpa_dev_verbs_send_wr_set_rdma_remote_addr(&work, to);
    doca_dpa_dev_verbs_send_wr_set_opcode(&work, imm ?
        DOCA_DPA_DEV_VERBS_SEND_WR_OPCODE_WRITE_WITH_IMM : DOCA_DPA_DEV_VERBS_SEND_WR_OPCODE_WRITE);
    if (imm)
        doca_dpa_dev_verbs_send_wr_set_imm_data(&work, notification);
    const uint64_t start = track_send(ch, slot, signal, timing);
    __dpa_thread_memory_writeback();
    doca_dpa_dev_verbs_qp_post_send_wr(ch->qp, &work);
    doca_dpa_dev_verbs_qp_commit_send(ch->qp);
    return start;
}

// mlx5 control, RDMA address and data segments from mlx5dv.h.
// The DOCA raw-post API supplies the producer index.
struct RawGatherData {
    uint32_t bytes, lkey;
    uint64_t address;
};
struct RawGatherWrite {
    uint32_t index_opcode, qpn_ds;
    uint8_t signature, reserved_ctrl[2], fm_ce_se;
    uint32_t immediate;
    uint64_t remote_address;
    uint32_t rkey, reserved_rdma;
    struct RawGatherData data[DpaMaxGatherSges];
};
_Static_assert(sizeof(struct RawGatherData) == 16, "mlx5 data segment");
_Static_assert(sizeof(struct RawGatherWrite) == 16 * (2 + DpaMaxGatherSges), "mlx5 write WQE");
_Static_assert(__builtin_offsetof(struct RawGatherWrite, data) == 32, "mlx5 data segment start");
_Static_assert(__builtin_offsetof(struct RawGatherWrite, immediate) == 12, "mlx5 immediate field");
_Static_assert(__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__, "DPA WQE byte order");

static struct RawGatherData raw_gather_data(uint64_t address, uint32_t bytes, uint32_t lkey)
{
    return (struct RawGatherData){__builtin_bswap32(bytes), __builtin_bswap32(lkey),
                                 __builtin_bswap64(address)};
}

static uint64_t post_raw_gather(struct DpaDeltaChannel *ch, unsigned slot,
                               const struct DpaDeltaReply *reply, const uint8_t *from,
                               const struct DpaDeltaChunk *chunks, unsigned count,
                               unsigned timing)
{
    _Alignas(64) struct RawGatherWrite wqe;
    const struct DpaBootstrapRequest peer = ch->slot[slot].peer;
    wqe.index_opcode = __builtin_bswap32(DOCA_DPA_DEV_VERBS_SEND_WR_OPCODE_WRITE_WITH_IMM);
    wqe.qpn_ds = __builtin_bswap32((ch->local_qpn << 8) | (3 + count));
    wqe.signature = 0;
    wqe.reserved_ctrl[0] = 0;
    wqe.reserved_ctrl[1] = 0;
    wqe.fm_ce_se = 2u << 2; // MLX5_WQE_CTRL_CQ_UPDATE.
    wqe.immediate = __builtin_bswap32(slot);
    wqe.remote_address = __builtin_bswap64(peer.reply);
    wqe.rkey = __builtin_bswap32(peer.rkey);
    wqe.reserved_rdma = 0;
    wqe.data[0] = raw_gather_data((uint64_t)reply, sizeof(*reply), ch->mailbox_key);
    for (unsigned i = 0; i < count; ++i)
        wqe.data[i + 1] = raw_gather_data((uint64_t)(from + chunks[i].offset),
                                        chunks[i].bytes, ch->cache_key);
    const uint64_t start = track_send(ch, slot, true, timing);
    __dpa_thread_memory_writeback();
    doca_dpa_dev_verbs_qp_post_send_raw_wqe(ch->qp, &wqe);
    doca_dpa_dev_verbs_qp_commit_send(ch->qp);
    return start;
}

static void post_write_from(struct DpaDeltaChannel *ch, unsigned slot, uint64_t from,
                            unsigned bytes, uint32_t source_key, uint64_t to, unsigned key,
                            bool imm, bool signal, uint32_t notification)
{
    struct doca_dpa_dev_verbs_sge sge = {
        .addr = from, .lkey = source_key, .length = bytes
    };
    post_write_sges(ch, slot, &sge, 1, to, key, imm, signal, notification, 0);
}

static void post_write(struct DpaDeltaChannel *ch, unsigned slot, uint64_t from,
                       unsigned bytes, uint64_t to, unsigned key, bool imm, bool signal)
{
    post_write_from(ch, slot, from, bytes, ch->mailbox_key, to, key, imm, signal, slot);
}

static struct DpaDeltaReply *reply_buffer(struct DpaDeltaChannel *ch, unsigned slot)
{
    return (struct DpaDeltaReply *)(ch->mailbox + DpaRequestBytes + slot * DpaReplyStride);
}

static void send_reply(struct DpaDeltaChannel *ch, unsigned slot, const struct DpaDeltaReply *reply)
{
    const struct DpaBootstrapRequest peer = ch->slot[slot].peer;
    post_write(ch, slot, (uint64_t)reply, reply->bytes, peer.reply, peer.rkey, true, true);
}

static bool bootstrap(struct DpaDeltaChannel *ch, unsigned received)
{
    const struct DpaDeltaRequest *request = (const struct DpaDeltaRequest *)ch->mailbox;
    if (received < sizeof(*request) || request->flags != DpaBootstrap || request->reserved != 2 ||
        !request->count || request->count > ch->max_slots ||
        received != sizeof(*request) + request->count * sizeof(struct DpaBootstrapRequest))
        return false;
    const struct DpaBootstrapRequest *peer = (const struct DpaBootstrapRequest *)(request + 1);
    for (unsigned i = 0; i < request->count; ++i) {
        if (peer[i].magic != DpaBootstrapMagic || !peer[i].reply || !peer[i].rkey ||
            peer[i].capacity < sizeof(struct DpaDeltaReply) + DpaDeltaCapacity)
            return false;
        ch->slot[i].peer = peer[i];
    }
    ch->slots = request->count;
    for (unsigned i = 0; i < ch->slots; ++i)
        post_receive(ch, 0);
    // Leave a posted RECV available while the current response is submitted.
    if (ch->recv_after_reply && ch->slots == 1)
        post_receive(ch, 0);

    struct DpaBootstrapReply *reply = (struct DpaBootstrapReply *)reply_buffer(ch, 0);
    *reply = (struct DpaBootstrapReply){
        .magic = DpaBootstrapMagic, .request = ch->mailbox,
        .rkey = ch->mailbox_key, .capacity = DpaRequestCapacity | DpaGrouped | DpaImmediate |
            (ch->scan_corpus ? DpaScanCorpusCapability : 0) |
            (ch->scan_corpus_read ? DpaScanCorpusReadCapability : 0) |
            (ch->ordered_delta_capacity ? DpaOrderedDeltaReadCapability : 0) |
            (ch->scan_corpus_read && !ch->scan_hot_plans && ch->cache_key && !ch->ordered_delta_capacity ?
                DpaBaseDeltaReplyCapability : 0)
    };
    unsigned reply_bytes = sizeof(*reply);
    if (ch->scan_corpus_read) {
        struct DpaScanCorpusRemote *remote = (struct DpaScanCorpusRemote *)(reply + 1);
        *remote = (struct DpaScanCorpusRemote){
            .address = ch->scan_corpus, .rkey = ch->scan_corpus_key,
            .capacity = ch->scan_corpus_capacity
        };
        reply_bytes += sizeof(*remote);
    }
    if (ch->ordered_delta_capacity) {
        struct DpaScanCorpusRemote *remote = (struct DpaScanCorpusRemote *)((uint8_t *)reply+reply_bytes);
        *remote = (struct DpaScanCorpusRemote){
            .address = ch->cache_bytes, .rkey = ch->cache_key, .capacity = ch->ordered_delta_capacity
        };
        reply_bytes += sizeof(*remote);
    }
    post_write(ch, 0, (uint64_t)reply, reply_bytes, peer[0].reply, peer[0].rkey, false, false);
    post_write(ch, 0, (uint64_t)&reply->magic, sizeof(reply->magic),
               peer[0].commit, peer[0].rkey, false, true);
    return true;
}

static const struct DpaDeltaCacheEntry *lookup(struct DpaDeltaChannel *ch,
                                              const struct DpaDeltaRequest *request)
{
    const struct DpaDeltaCacheEntry *entries = (const struct DpaDeltaCacheEntry *)ch->cache_entries;
    const volatile uint64_t *published = (const volatile uint64_t *)(entries + ch->cache_mask + 1);
    if (!*published)
        return 0;
    unsigned index = dpa_delta_cache_index(request->extent, ch->cache_mask);
    for (unsigned probes = 0; probes <= ch->cache_mask; ++probes) {
        const struct DpaDeltaCacheEntry *entry = &entries[index];
        if (!entry->extent)
            return 0;
        if (entry->extent == request->extent)
            return entry->generation == request->generation && entry->delta_offset == request->delta_offset ?
                entry : 0;
        index = (index + 1) & ch->cache_mask;
    }
    return 0;
}

static uint64_t scan_corpus_address(const struct DpaDeltaChannel *ch, unsigned round)
{
    if (!ch->scan_hot_plans)
        return ch->scan_corpus;
    return round && round <= DpaHotScanRounds ?
        ch->scan_corpus + dpa_hot_scan_slot_offset(round) : 0;
}

static void send_hot_scan_directory(struct DpaDeltaChannel *ch, unsigned slot,
                                    const struct DpaDeltaRequest *request,
                                    struct DpaDeltaReply *reply)
{
    const uint64_t corpus_address = scan_corpus_address(ch, request->generation);
    if (corpus_address) {
        const struct DpaHotScanPlan *plan =
            (const struct DpaHotScanPlan *)ch->scan_hot_plans + request->generation - 1;
        const struct DpaScanCorpusHeader *corpus = (const struct DpaScanCorpusHeader *)corpus_address;
        const bool ready = request->flags == DpaHotScanPlanQuery ||
            *(const volatile uint64_t *)&corpus->epoch == request->reserved;
        if (ready && *(const volatile uint64_t *)&plan->epoch == request->reserved) {
            __dpa_thread_fence(__DPA_SYSTEM, __DPA_RW, __DPA_RW);
            if (plan->count <= DpaScanCorpusFrames) {
                reply->count = plan->count;
                reply->bytes += plan->count * sizeof(uint64_t);
                uint64_t *keys = (uint64_t *)(reply + 1);
                for (unsigned j = 0; j < plan->count; ++j)
                    keys[j] = plan->keys[j];
            }
        }
    }
    send_reply(ch, slot, reply);
}

static void notify_host_control(struct DpaDeltaChannel *ch,
                                const struct DpaDeltaRequest *request)
{
    ch->control_request = *request;
    ++ch->control_sequence;
    __dpa_thread_memory_writeback();
    doca_dpa_dev_sync_event_update_set(ch->control_event, ch->control_sequence);
}

static void request_host_control(struct DpaDeltaChannel *ch, unsigned slot,
                                 const struct DpaDeltaRequest *request)
{
    ch->control_slot = slot + 1;
    notify_host_control(ch, request);
}

static void send_scan_corpus_frame(struct DpaDeltaChannel *ch, unsigned slot,
                                   const struct DpaDeltaRequest *request,
                                   struct DpaDeltaReply *reply)
{
    const uint64_t address = scan_corpus_address(ch, request->generation);
    const struct DpaScanCorpusHeader *corpus = (const struct DpaScanCorpusHeader *)address;
    const struct DpaBootstrapRequest peer = ch->slot[slot].peer;
    const uint32_t notification = dpa_scan_corpus_notification(request->sequence, slot);
    ++ch->requests;
    if (address && request->reserved == corpus->epoch && request->extent &&
        request->extent <= corpus->count && request->extent <= DpaScanCorpusMaxFrames) {
        const struct DpaScanCorpusFrame frame = dpa_scan_corpus_frames(corpus)[request->extent - 1];
        ++ch->cache_hits;
        post_write_from(ch, slot, address + frame.offset, frame.bytes,
                        ch->scan_corpus_key, peer.reply, peer.rkey, true, true, notification);
        return;
    }
    ++ch->cache_misses;
    reply->error = DpaScanCorpusMiss;
    post_write_from(ch, slot, (uint64_t)reply, reply->bytes, ch->mailbox_key,
                    peer.reply, peer.rkey, true, true, notification);
}

static uint64_t base_slice_address(const struct DpaDeltaChannel *ch,
                                   const struct DpaDeltaBaseSlice *slice, unsigned delta_bytes)
{
    if (!ch->scan_corpus || !ch->scan_corpus_read || ch->scan_hot_plans ||
        !ch->scan_corpus_key || !slice->bytes ||
        slice->bytes > DpaReplyStride - sizeof(struct DpaDeltaReply) - delta_bytes)
        return 0;
    const uint64_t epoch = ((uint64_t)slice->epoch_high << 32) | slice->epoch_low;
    const struct DpaScanCorpusHeader *corpus = (const struct DpaScanCorpusHeader *)ch->scan_corpus;
    if (!epoch || *(const volatile uint64_t *)&corpus->epoch != epoch)
        return 0;
    __dpa_thread_fence(__DPA_SYSTEM, __DPA_RW, __DPA_RW);
    if (corpus->count < 2 || corpus->count > DpaBaseViewMaxFrames ||
        corpus->bytes > ch->scan_corpus_capacity ||
        slice->offset < dpa_scan_corpus_directory_bytes(corpus->count) ||
        slice->offset > corpus->bytes || slice->bytes > corpus->bytes-slice->offset)
        return 0;
    return ch->scan_corpus + slice->offset;
}

static void query(struct DpaDeltaChannel *ch, unsigned slot, unsigned received, uint64_t start)
{
    struct DpaDeltaSlot *state = &ch->slot[slot];
    const struct DpaDeltaRequest *request = (const struct DpaDeltaRequest *)(ch->mailbox + slot * DpaMailboxStride);
    struct DpaDeltaReply *reply = reply_buffer(ch, slot);
    if (received < sizeof(*request) || request->sequence != state->last_sequence + 1) {
        fail_channel(ch, 1);
        return;
    }
    state->last_sequence = request->sequence;
    *reply = (struct DpaDeltaReply){
        .sequence = request->sequence, .magic = DpaReplyMagic, .bytes = sizeof(*reply)
    };
    if (request->flags == DpaEnd && received == sizeof(*request)) {
        state->closing = 1;
        send_reply(ch, slot, reply);
        return;
    }
    const bool defer_recv = ch->recv_after_reply && ch->slots == 1 &&
        (request->flags == DpaQuery || request->flags == DpaVerification);
    const unsigned mode = (unsigned)(request->reserved-DpaTimingTag);
    const bool measure = ch->timing_enabled && request->flags==DpaQuery &&
        request->reserved>=DpaTimingTag && request->reserved<DpaTimingTag+DpaTimingModes;
    const uint64_t recv_ticks = defer_recv ? 0 : refill_receive(ch, measure);
    if (ch->scan_corpus && request->flags == DpaScanCorpusQuery &&
        received == sizeof(*request) && !request->count && !request->bytes &&
        request->control == DpaScanCorpusLength) {
        send_scan_corpus_frame(ch, slot, request, reply);
        return;
    }
    if (ch->scan_hot_plans && received == sizeof(*request) && request->reserved) {
        if ((request->flags == DpaHotScanPlanQuery || request->flags == DpaHotScanReadyQuery) &&
            !request->count && !request->bytes) {
            send_hot_scan_directory(ch, slot, request, reply);
            return;
        }
        if ((request->flags == DpaHotScanReport || request->flags == DpaHotScanInstall) &&
            !ch->control_slot && request->extent && request->control &&
            request->control <= DpaScanCorpusCapacity && request->generation &&
            request->generation <= DpaHotScanRounds) {
            request_host_control(ch, slot, request);
            return;
        }
    }
    if (request->flags == DpaOrderedDeltaAck && ch->ordered_delta_capacity &&
        received == sizeof(*request) && request->reserved && request->generation>=2 &&
        request->count && request->delta_offset<request->count && !request->bytes &&
        ((request->extent && request->control &&
          request->control<=DpaBaseHotMaxReportBytes &&
          request->control%sizeof(struct DpaBaseHotSample)==0) ||
         (!request->extent && !request->control))) {
        notify_host_control(ch, request);
        send_reply(ch, slot, reply);
        return;
    }
    if (request->flags == DpaBaseRecycleAck && ch->scan_corpus_read &&
        received == sizeof(*request) && request->reserved &&
        request->generation>=2 && request->generation<=3 &&
        request->count && request->delta_offset<request->count &&
        !request->bytes && !request->control && !request->extent) {
        notify_host_control(ch, request);
        send_reply(ch, slot, reply);
        return;
    }
    const bool base_report = request->flags == DpaBaseHotRankReport ||
        (request->flags == DpaBaseHeatSummaryReport && request->generation == 1) ||
        (request->flags == DpaBaseMissReport && request->generation >= 2);
    if (ch->scan_corpus_read && base_report &&
        received == sizeof(*request) && !ch->control_slot && request->extent &&
        request->reserved && request->generation == ch->base_reported+1 &&
        request->generation <= 3 && request->count &&
        request->control <= DpaBaseHotMaxReportBytes &&
        request->control % sizeof(struct DpaBaseHotSample) == 0) {
        ch->base_reported = request->generation;
        if (ch->cache_entries) {
            // Other source slots can be sending Delta replies on this QP.
            // Acknowledge the immutable report from the SQ's owning handler.
            // The CN observes the separately published Base view via RDMA READ.
            notify_host_control(ch, request);
            send_reply(ch, slot, reply);
        } else {
            request_host_control(ch, slot, request);
        }
        return;
    }
    if (ch->scan_corpus && request->flags == DpaScanCorpusPublish &&
        received == sizeof(*request) && !ch->control_sequence && request->extent &&
        request->reserved && request->control >= sizeof(struct DpaScanCorpusHeader) &&
        request->control <= ch->scan_corpus_capacity) {
        request_host_control(ch, slot, request);
        return;
    }
    if (!ch->cache_entries) {
        fail_channel(ch, 2);
        return;
    }
    const unsigned tail = request->control & ((1u << 22) - 1);
    if (request->flags == DpaPrefill && !ch->control_sequence &&
        received == sizeof(*request) && !request->count && request->extent &&
        request->generation && ((request->control >> 32) & ((1u << 30) - 1)) == request->generation &&
        tail && tail <= DpaDeltaCapacity && ch->prefill_count < (ch->cache_mask + 1) / 2) {
        /* The same memory holds the staging list before the ARM publishes the lookup table. */
        struct DpaDeltaCacheEntry *staged = (struct DpaDeltaCacheEntry *)ch->cache_entries;
        staged[ch->prefill_count++] = (struct DpaDeltaCacheEntry){
            .extent = request->extent, .generation = request->generation, .bytes = tail,
            .records = (request->control >> 22) & 1023u, .delta_offset = request->delta_offset
        };
        ch->prefill_bytes += tail;
        send_reply(ch, slot, reply);
        return;
    }
    if (request->flags == DpaPrefillBatch && !ch->control_sequence &&
        request->count && received == sizeof(*request) +
            request->count * sizeof(struct DpaPrefillItem) &&
        ch->prefill_count + request->count <= (ch->cache_mask + 1) / 2) {
        const struct DpaPrefillItem *items = (const struct DpaPrefillItem *)(request + 1);
        struct DpaDeltaCacheEntry *staged = (struct DpaDeltaCacheEntry *)ch->cache_entries;
        for (unsigned i = 0; i < request->count; ++i) {
            const struct DpaPrefillItem *item = &items[i];
            const unsigned bytes = item->control & ((1u << 22) - 1);
            const unsigned generation = (item->control >> 32) & ((1u << 30) - 1);
            if (!item->extent || item->reserved || !generation ||
                !bytes || bytes > DpaDeltaCapacity || (item->control >> 62) != 1) {
                fail_channel(ch, 25);
                return;
            }
            staged[ch->prefill_count++] = (struct DpaDeltaCacheEntry){
                .extent = item->extent, .generation = generation, .bytes = bytes,
                .records = (item->control >> 22) & 1023u, .delta_offset = item->delta_offset
            };
            ch->prefill_bytes += bytes;
        }
        send_reply(ch, slot, reply);
        return;
    }
    if (request->flags == DpaPrefillDone && !ch->control_sequence &&
        received == sizeof(*request) && request->extent == ch->prefill_count &&
        request->control == ch->prefill_bytes) {
        request_host_control(ch, slot, request);
        return;
    }
    const unsigned delta_request_bytes = sizeof(*request) + request->count * sizeof(struct DpaDeltaChunk);
    _Static_assert(sizeof(struct DpaDeltaBaseSlice) == 16, "Base slice wire size");
    const bool base_slice_requested = ch->scan_corpus_read &&
        received == delta_request_bytes + sizeof(struct DpaDeltaBaseSlice);
    if (ch->ordered_delta_capacity ||
        (request->flags != DpaQuery && request->flags != DpaVerification) ||
        !request->extent || !request->generation ||
        ((request->control >> 32) & ((1u << 30) - 1)) != request->generation ||
        (request->control >> 62) != 1 || tail > DpaDeltaCapacity ||
        !request->count || request->count > DpaMaxChunks ||
        (received != delta_request_bytes && !base_slice_requested)) {
        fail_channel(ch, 2);
        return;
    }
    const uint64_t begin = measure ? __dpa_thread_time() : 0;
    const struct DpaDeltaChunk *chunks = (const struct DpaDeltaChunk *)(request + 1);
    const struct DpaDeltaCacheEntry *entry = lookup(ch, request);
    const uint64_t found = measure ? __dpa_thread_time() : 0;
    const bool fixture = measure && mode==DpaTimingContiguousSource && ch->fixture_offset;
    const bool raw = ch->raw_gather &&
        (ch->raw_gather == 1 || (measure && mode==DpaTimingRawGather)) && !fixture;
    const bool gather = ch->cache_key && request->count < DpaMaxGatherSges &&
        (!measure || mode==DpaTimingOriginalGather || fixture || (raw && mode==DpaTimingRawGather));
    const bool fused = ch->fused_gather && entry && gather && !fixture && !raw;
    struct doca_dpa_dev_verbs_sge sges[DpaMaxGatherSges];
    bool hit = entry != 0;
    unsigned total = 0;
    for (unsigned i = 0; i < request->count; ++i) {
        const struct DpaDeltaChunk part = chunks[i];
        const unsigned end = (unsigned)part.offset + part.bytes;
        if (!part.bytes || (part.bytes & 7) || (part.offset & 7) || end > tail) {
            fail_channel(ch, 3);
            return;
        }
        if (entry && end > entry->bytes)
            hit = false;
        // Descriptors are local until the complete request is validated.
        if (fused && hit) {
            sges[i + 1] = (struct doca_dpa_dev_verbs_sge){
                .addr = ch->cache_bytes + entry->offset + part.offset,
                .length = part.bytes, .lkey = ch->cache_key
            };
        }
        total += part.bytes;
    }
    if (total != request->bytes || total > DpaDeltaCapacity) {
        fail_channel(ch, 4);
        return;
    }
    ++ch->requests;
    reply->error = hit ? DpaCacheHit : DpaCacheMiss;
    struct DpaDeltaTiming *timing = measure && hit ? &ch->timing[mode] : 0;
    if (hit) {
        ++ch->cache_hits;
        const uint8_t *from = (const uint8_t *)(ch->cache_bytes + entry->offset);
        reply->count = request->count;
        reply->bytes += total;
        const uint64_t validated = measure ? __dpa_thread_time() : 0;
        if (timing) {
            ++timing->samples;
            timing->bytes += total;
            timing->ranges += request->count;
            timing->recv_before += recv_ticks;
            timing->slot_busy += state->arrived_while_sending;
            // A pending slot can survive reschedule while its previous reply
            // completes. The execution-unit time counter may move across
            // handlers, so only subtract timestamps from this invocation.
            if (state->request_dequeued!=UINT64_MAX) {
                timing->before_query += start-state->request_dequeued;
                timing->from_dequeue += begin-state->request_dequeued;
                if (state->arrived_while_sending)
                    timing->busy_to_query += start-state->request_dequeued;
            } else {
                ++timing->rescheduled;
            }
        }
        if (gather && raw) {
            ++ch->gather_replies;
            ++ch->raw_gather_replies;
            const uint64_t posted = post_raw_gather(ch, slot, reply, from, chunks, request->count,
                                                   measure ? mode+1 : 0);
            if (timing) {
                timing->lookup += found-begin;
                timing->validate += validated-found;
                timing->pack += posted-validated;
                timing->post += __dpa_thread_time()-posted;
            }
            goto reply_posted;
        }
        if (gather) {
            sges[0] = (struct doca_dpa_dev_verbs_sge){
                .addr = (uint64_t)reply, .length = sizeof(*reply), .lkey = ch->mailbox_key
            };
            if (!fused) {
                // Vary the registered fixture address using the live Extent's
                // cache offset. Keep the first source's cache-line alignment.
                unsigned pos = entry->offset % (DpaTimingFixtureBytes-DpaDeltaCapacity-64);
                uint64_t fixture_next = ch->cache_bytes+ch->fixture_offset+
                    (pos & ~63u)+(chunks[0].offset & 63u);
                if (fixture)
                    reply->error |= DpaTimingSourceFixture;
                for (unsigned i = 0; i < request->count; ++i) {
                    sges[i + 1] = (struct doca_dpa_dev_verbs_sge){
                        .addr = fixture?fixture_next:(uint64_t)(from + chunks[i].offset),
                        .length = chunks[i].bytes, .lkey = ch->cache_key
                    };
                    fixture_next += chunks[i].bytes;
                }
            }
            unsigned num_sges = request->count + 1;
            if (base_slice_requested && !fixture && num_sges < DpaMaxGatherSges) {
                const struct DpaDeltaBaseSlice *slice =
                    (const struct DpaDeltaBaseSlice *)(chunks + request->count);
                const uint64_t base_address = base_slice_address(ch, slice, total);
                if (base_address) {
                    sges[num_sges++] = (struct doca_dpa_dev_verbs_sge){
                        .addr = base_address, .length = slice->bytes, .lkey = ch->scan_corpus_key
                    };
                    reply->error |= DpaBaseSliceReply;
                    reply->bytes += slice->bytes;
                }
            }
            ++ch->gather_replies;
            const struct DpaBootstrapRequest peer = ch->slot[slot].peer;
            const uint64_t posted = post_write_sges(ch, slot, sges, num_sges,
                            peer.reply, peer.rkey, true, true, slot, measure ? mode+1 : 0);
            if (timing) {
                timing->lookup += found-begin;
                timing->validate += validated-found;
                timing->pack += posted-validated;
                timing->post += __dpa_thread_time()-posted;
            }
            goto reply_posted;
        }
        ++ch->copy_replies;
        ch->copy_bytes += total;
        DeltaWord *out = (DeltaWord *)(reply + 1);
        for (unsigned i = 0; i < request->count; ++i) {
            const DeltaWord *src = (const DeltaWord *)(from + chunks[i].offset);
            unsigned words = chunks[i].bytes / sizeof(DeltaWord);
            if (!measure || mode!=0)
                ch->copy_blocks32 += words / 4;
            while ((!measure || mode!=0) && words >= 4) {
                out[0] = src[0];
                out[1] = src[1];
                out[2] = src[2];
                out[3] = src[3];
                src += 4;
                out += 4;
                words -= 4;
            }
            while (words--)
                *out++ = *src++;
        }
        if (timing) {
            const struct DpaBootstrapRequest peer=ch->slot[slot].peer;
            struct doca_dpa_dev_verbs_sge sge={
                .addr=(uint64_t)reply,.length=reply->bytes,.lkey=ch->mailbox_key
            };
            const uint64_t posted=post_write_sges(ch,slot,&sge,1,
                peer.reply,peer.rkey,true,true,slot,mode+1);
            timing->lookup += found-begin;
            timing->validate += validated-found;
            timing->pack += posted-validated;
            timing->post += __dpa_thread_time()-posted;
            goto reply_posted;
        }
    } else {
        ++ch->cache_misses;
    }
    send_reply(ch, slot, reply);

reply_posted:
    if (defer_recv) {
        const uint64_t ticks = refill_receive(ch, timing != 0);
        if (timing)
            timing->recv_after += ticks;
    }
}

static void query_pending(struct DpaDeltaChannel *ch, unsigned slot)
{
    struct DpaDeltaSlot *state = &ch->slot[slot];
    const unsigned bytes = state->pending_bytes;
    state->pending_bytes = 0;
    __dpa_thread_fence(__DPA_SYSTEM, __DPA_RW, __DPA_RW);
    const uint64_t start = ch->timing_enabled ? __dpa_thread_time() : 0;
    query(ch, slot, bytes, start);
}

__dpa_global__ void dpa_delta_handler(uint64_t arg)
{
    struct DpaDeltaChannel *owner = (struct DpaDeltaChannel *)arg;
    doca_dpa_dev_device_set(owner->device);
    ++owner->activations;
    doca_dpa_dev_completion_request_notification(owner->completion);
    doca_dpa_dev_completion_element_t item;
    while (doca_dpa_dev_get_completion(owner->completion, &item)) {
        struct DpaDeltaChannel *ch = owner;
        if (owner->group_count > 1) {
            unsigned member = 0;
            const uint32_t qpn = doca_dpa_dev_completion_element_get_qpn(item);
            while (member < owner->group_count && owner->group_qpn[member] != qpn)
                ++member;
            if (member == owner->group_count) {
                DOCA_DPA_DEV_LOG_ERR("Unassigned QPN %u on shared DPA CQ", qpn);
                fail_channel(owner, 24);
                return;
            }
            ch = (struct DpaDeltaChannel *)owner->group_channel[member];
        }
        const doca_dpa_dev_completion_type_t type = doca_dpa_dev_get_completion_type(item);
        unsigned ready_slot = DpaMaxSlots;
        if (type == DOCA_DPA_DEV_COMP_SEND && ch->tx_head != ch->tx_tail) {
            const unsigned tx = ch->tx_head++ % DpaSendQueue;
            const unsigned slot = ch->tx_slots[tx];
            if (ch->tx_sample[tx])
                ch->timing[ch->tx_sample[tx]-1].send_cqe += __dpa_thread_time()-ch->tx_tick[tx];
            ch->slot[slot].sending = 0;
            ch->closed_slots += ch->slot[slot].closing;
            ready_slot = slot;
        } else if (type == DOCA_DPA_DEV_COMP_RECV_SEND && !ch->slots) {
            __dpa_thread_fence(__DPA_SYSTEM, __DPA_RW, __DPA_RW);
            if (!bootstrap(ch, doca_dpa_dev_completion_element_get_received_bytes(item))) {
                fail_channel(ch, 5);
                return;
            }
        } else if (type == DOCA_DPA_DEV_COMP_RECV_RDMA_WRITE_IMM) {
            const unsigned slot = doca_dpa_dev_get_completion_immediate(item);
            const unsigned bytes = doca_dpa_dev_completion_element_get_received_bytes(item);
            if (slot >= ch->slots || !bytes || bytes > DpaRequestCapacity ||
                ch->slot[slot].pending_bytes || ch->slot[slot].closing) {
                DOCA_DPA_DEV_LOG_ERR("Invalid IMM slot=%u slots=%u bytes=%u pending=%u closing=%u",
                    slot, ch->slots, bytes, slot < ch->slots ? ch->slot[slot].pending_bytes : 0,
                    slot < ch->slots ? ch->slot[slot].closing : 0);
                fail_channel(ch, 6);
                return;
            }
            ch->slot[slot].pending_bytes = bytes;
            ready_slot = slot;
            if (ch->timing_enabled) {
                ch->slot[slot].request_dequeued = __dpa_thread_time();
                ch->slot[slot].arrived_while_sending = ch->slot[slot].sending;
            }
        } else {
            if (type == DOCA_DPA_DEV_COMP_SEND_ERR || type == DOCA_DPA_DEV_COMP_RECV_ERR)
                DOCA_DPA_DEV_LOG_ERR("QP %u CQ error type=%u syndrome=%u vendor=%u",
                    doca_dpa_dev_completion_element_get_qpn(item), type,
                    doca_dpa_dev_completion_element_get_error_syndrome(item),
                    doca_dpa_dev_completion_element_get_vendor_error_syndrome(item));
            fail_channel(ch, 7 + type);
            return;
        }
        doca_dpa_dev_completion_ack(owner->completion, 1);
        if (ready_slot != DpaMaxSlots && ch->slot[ready_slot].pending_bytes &&
            !ch->slot[ready_slot].sending)
            query_pending(ch, ready_slot);
    }
    unsigned closed = 0;
    for (unsigned member = 0; member < owner->group_count; ++member) {
        struct DpaDeltaChannel *ch = (struct DpaDeltaChannel *)owner->group_channel[member];
        for (unsigned slot = 0; slot < ch->slots; ++slot) {
            struct DpaDeltaSlot *state = &ch->slot[slot];
            if (ch->timing_enabled && state->pending_bytes)
                state->request_dequeued = UINT64_MAX;
        }
        closed += ch->slots && ch->closed_slots == ch->slots;
    }
    if (closed == owner->group_count) {
        __dpa_thread_memory_writeback();
        for (unsigned member = 0; member < owner->group_count; ++member) {
            struct DpaDeltaChannel *ch = (struct DpaDeltaChannel *)owner->group_channel[member];
            doca_dpa_dev_sync_event_update_set(ch->control_event, DpaFinished);
        }
        doca_dpa_dev_thread_finish();
        return;
    }
    doca_dpa_dev_thread_reschedule();
}

__dpa_rpc__ uint64_t dpa_delta_bootstrap_receive(uint64_t arg)
{
    struct DpaDeltaChannel *ch = (struct DpaDeltaChannel *)arg;
    doca_dpa_dev_device_set(ch->device);
    post_receive(ch, DpaRequestCapacity);
    return 0;
}

__dpa_rpc__ uint64_t dpa_delta_control_reply(uint64_t arg, unsigned status)
{
    struct DpaDeltaChannel *ch = (struct DpaDeltaChannel *)arg;
    doca_dpa_dev_device_set(ch->device);
    if (!ch->control_slot)
        return 1;
    const unsigned slot = ch->control_slot - 1;
    struct DpaDeltaReply *reply = reply_buffer(ch, slot);
    *reply = (struct DpaDeltaReply){
        .sequence = ch->control_request.sequence, .magic = DpaReplyMagic,
        .bytes = sizeof(*reply), .error = status
    };
    ch->control_slot = 0;
    send_reply(ch, slot, reply);
    return 0;
}

__dpa_rpc__ uint64_t dpa_transport_clock(uint64_t ticks)
{
    const uint64_t begin = __dpa_thread_time();
    uint64_t elapsed;
    do { elapsed = __dpa_thread_time() - begin; } while (elapsed < ticks);
    return elapsed;
}
