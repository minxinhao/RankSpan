#pragma once

#include "protocol.h"

struct DpaDeltaSlot {
    struct DpaBootstrapRequest peer;
    uint64_t last_sequence, request_dequeued;
    uint16_t pending_bytes;
    uint8_t sending, closing, arrived_while_sending;
};

/* All fields are in DPA memory. The controller publishes these pointers before
 * posting the bootstrap receive and reads control requests after a sync event. */
struct DpaDeltaTiming {
    uint64_t samples, bytes, ranges, lookup, validate, pack, post, send_cqe;
    uint64_t from_dequeue, before_query, rescheduled;
    uint64_t recv_before, recv_after, slot_busy, busy_to_query;
};

struct DpaDeltaChannel {
    doca_dpa_dev_t device;
    doca_dpa_dev_verbs_qp_t qp;
    doca_dpa_dev_completion_t completion;
    doca_dpa_dev_sync_event_t control_event;
    doca_dpa_dev_uintptr_t mailbox, cache_entries, cache_bytes;
    uint32_t mailbox_key, cache_mask, cache_key, local_qpn;
    uint32_t ordered_delta_capacity;
    uint32_t fixture_offset;
    doca_dpa_dev_uintptr_t scan_corpus;
    doca_dpa_dev_uintptr_t scan_hot_plans;
    uint32_t scan_corpus_read;
    uint32_t scan_corpus_capacity;
    uint32_t scan_corpus_key;
    uint32_t max_slots, slots, timing_enabled;
    uint8_t recv_after_reply, fused_gather, raw_gather;
    struct DpaDeltaSlot slot[DpaMaxSlots];
    uint8_t tx_slots[DpaSendQueue], tx_sample[DpaSendQueue];
    uint64_t tx_tick[DpaSendQueue];
    struct DpaDeltaTiming timing[DpaTimingModes];
    uint32_t tx_head, tx_tail;
    uint32_t closed_slots, failed;
    uint32_t control_slot, base_reported;
    uint64_t control_sequence, prefill_count, prefill_bytes;
    struct DpaDeltaRequest control_request;
    uint64_t requests, cache_hits, cache_misses, activations;
    uint64_t gather_replies, raw_gather_replies, copy_replies, copy_bytes, copy_blocks32;
    uint32_t group_count;
    uint32_t group_qpn[DpaMaxQpsPerHandler];
    doca_dpa_dev_uintptr_t group_channel[DpaMaxQpsPerHandler];
};
