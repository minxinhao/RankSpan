/* Host control plane appended to the installed DOCA Verbs sample resource helpers. */
#include <inttypes.h>
#include <poll.h>
#include <stddef.h>
#include <time.h>
#include "../common/channel.h"

doca_dpa_func_t dpa_delta_bootstrap_receive;
doca_dpa_func_t dpa_delta_control_reply;
extern void *dpa_prefill_open(const char *, const char *);
extern uint32_t dpa_base_control_generation(uint64_t);
extern bool dpa_prefill_read_batch(void *, const struct DpaPrefillRead *, unsigned);
extern bool dpa_order_prefilled_delta(const struct DpaDeltaCacheEntry *, const uint8_t *, uint8_t *, bool);
extern bool dpa_prefill_read_blob(void *, uint64_t, unsigned, void *);
extern void *dpa_hot_scan_open(void);
extern void dpa_hot_scan_close(void *);
extern void dpa_base_hot_close(void *);
extern int dpa_base_hot_report(void **, void *, const struct DpaDeltaRequest *, struct DpaBaseHotStats *);
extern unsigned dpa_build_online_base(void *, void *, uint8_t *, unsigned,
                                      struct DpaBaseHotStats *, struct DpaHotDeltaBuild *);
extern bool dpa_base_recycle_register(void **, const uint8_t *, unsigned, const void *);
extern void *dpa_rank_credit_open(const uint8_t *, unsigned);
extern void dpa_rank_credit_close(void *);
extern bool dpa_rank_credit_start(void *, const uint8_t *, const uint8_t *,
                                  const struct DpaHotDeltaDirectory *, uint8_t *);
extern bool dpa_rank_credit_finished(void *);
extern void dpa_base_recycle_close(void *);
extern unsigned dpa_base_recycle_retire(void *, void *, void *, uint8_t *, unsigned);
extern unsigned dpa_base_recycle_fill(void *, void *, void *, uint8_t *, unsigned,
                                      struct DpaBaseHotStats *,
                                      bool (*)(void *, unsigned, const uint8_t *, unsigned), void *);
extern int dpa_hot_scan_report(void *, void *, const struct DpaDeltaRequest *, struct DpaHotScanPlan *);
extern unsigned dpa_hot_scan_compress(void *, const struct DpaDeltaRequest *, unsigned,
                                      uint8_t *, unsigned, uint64_t *);
extern bool dpa_prefill_close(void *);
extern bool dpa_build_delta_refresh(void *, void *,
                                   const uint8_t *(*)(void *, unsigned, unsigned, uint8_t *),
                                   const struct DpaHotDeltaRefreshSource *, unsigned,
                                   uint64_t, unsigned, struct DpaHotDeltaBuild *,
                                   struct DpaHotDeltaDirectory *);

struct NativeConnectionInfo {
    uint16_t state, lid;
    uint32_t qp, key;
    uint64_t address;
    uint8_t gid[16];
};
_Static_assert(sizeof(struct NativeConnectionInfo) == 40, "native RDMA setup wire size");
_Static_assert(offsetof(struct NativeConnectionInfo, address) == 16, "native RDMA address offset");

struct Cache {
    struct DpaDeltaCacheEntry *table;
    doca_dpa_dev_uintptr_t entries, data;
    uint32_t mask;
    unsigned capacity, used;
    uint64_t extents, bytes;
    uint64_t scan_corpus_bytes;
    bool published, delta_published, timing_enabled, compare_source;
    bool recv_after_reply, fused_gather, ordered_delta, online_ordered_delta;
    bool renew_base, base_renewed, early_base, recycle_base;
    void *base_recycle;
    uint64_t recycle_epoch, recycle_acks;
    uint32_t recycle_round;
    unsigned recycle_cn_count;
    bool arm_ordered_delta, arm_base_view, rank_credit, new_key_bit_ds;
    void *rank_credit_base;
    uint8_t *arm_delta_data, *arm_base_data;
    struct DpaHotDeltaRefreshSource *delta_refresh_sources, *delta_refresh_staged;
    struct DpaDeltaDemandHint *delta_demand_hints;
    unsigned delta_demand_count;
    bool delta_demand_refresh;
    unsigned delta_refresh_ms, delta_refresh_source_count, delta_refresh_source_capacity;
    uint64_t delta_refresh_epoch, delta_refresh_due_ns;
    bool delta_rolling, delta_successors, delta_direct_refresh, delta_shared_bodies, delta_static_cut;
    bool delta_catalog_patch;
    unsigned delta_refresh_shards;
    uint32_t delta_revision;
    unsigned delta_cn_count, delta_ack_count, delta_ds_only_reserve;
    uint64_t delta_ack_mask;
    enum DpaOnlineDeltaMode online_delta_mode;
    unsigned online_delta_min_tail;
    unsigned raw_gather;
    doca_dpa_dev_uintptr_t scan_corpus;
    struct doca_mmap_obj scan_map, delta_map;
    doca_dpa_dev_uintptr_t scan_hot_plans;
    struct DpaHotScanPlan plans[DpaHotScanRounds];
    void *scan_learner;
    void *base_learner;
    struct DpaBaseHotStats base_learning;
    unsigned scan_rounds;
    uint64_t scan_samples, scan_raw_bytes, scan_encode_ns;
    bool scan_corpus_read;
    unsigned scan_corpus_capacity;
    unsigned scan_frames;
    void *dma;
};

static bool check_doca(doca_error_t status, const char *step)
{
    if (status != DOCA_SUCCESS)
        fprintf(stderr, "DPA %s: %s\n", step, doca_error_get_descr(status));
    return status == DOCA_SUCCESS;
}
#define DPA_OK(call) check_doca((call), #call)

static bool create_cache(struct Cache *cache, struct verbs_resources *r, unsigned budget)
{
    const unsigned entries = 131072;
    const size_t directory = entries * sizeof(*cache->table) + 64;
    if (budget <= directory || (cache->compare_source && budget-directory<=DpaTimingFixtureBytes))
        return false;
    cache->table = calloc(entries, sizeof(*cache->table));
    cache->mask = entries - 1;
    cache->capacity = budget - directory;
    if (!cache->table ||
        !DPA_OK(doca_dpa_mem_alloc(r->dpa_ctx, directory, &cache->entries)) ||
        !DPA_OK(doca_dpa_memset(r->dpa_ctx, cache->entries, 0, directory)))
        return false;
    const char *gather = getenv("DMINDEX_DPA_DELTA_GATHER");
    const bool expose = !gather || strcmp(gather, "0") != 0;
    if (cache->arm_ordered_delta) {
        void *data = NULL;
        if (!expose || posix_memalign(&data, 4096, cache->capacity))
            return false;
        cache->arm_delta_data = data;
        cache->data = (uintptr_t)data;
        cache->delta_map = (struct doca_mmap_obj){
            .mmap_type = MMAP_TYPE_CPU, .doca_dpa = r->dpa_ctx, .doca_device = r->dev,
            .permissions = DOCA_ACCESS_FLAG_LOCAL_READ_WRITE | DOCA_ACCESS_FLAG_RDMA_READ,
            .memrange_addr = data, .memrange_len = cache->capacity
        };
        if (!DPA_OK(doca_mmap_obj_init(&cache->delta_map))) {
            cache->delta_map.mmap = NULL;
            return false;
        }
        memset(data,0,DpaHotDeltaPayloadStart);
        if (cache->rank_credit) {
            if (!dpa_rank_delta_bank_bytes(cache->capacity,1))
                return false;
            memset(cache->arm_delta_data+cache->capacity-DpaRankCreditReserveBytes,0,sizeof(uint64_t));
        }
        return true;
    }
    if (!DPA_OK(doca_dpa_mem_alloc(r->dpa_ctx, cache->capacity, &cache->data)) ||
        (cache->data & 7) != 0)
        return false;
    if (!expose)
        return true;
    struct doca_mmap **mmap = &cache->delta_map.mmap;
    return DPA_OK(doca_mmap_create(mmap)) &&
           DPA_OK(doca_mmap_set_permissions(*mmap, DOCA_ACCESS_FLAG_LOCAL_READ_WRITE |
                (cache->ordered_delta ? DOCA_ACCESS_FLAG_RDMA_READ : 0))) &&
           DPA_OK(doca_mmap_set_dpa_memrange(*mmap, r->dpa_ctx, cache->data, cache->capacity)) &&
           DPA_OK(doca_mmap_start(*mmap)) &&
           DPA_OK(doca_mmap_dev_get_dpa_handle(*mmap, r->dev, &cache->delta_map.dpa_mmap_handle));
}

static bool create_scan_corpus(struct Cache *cache, struct verbs_resources *r, unsigned capacity, bool remote_read)
{
    cache->scan_corpus_read = remote_read;
    cache->scan_corpus_capacity = capacity;
    unsigned permissions = DOCA_ACCESS_FLAG_LOCAL_READ_WRITE |
        (remote_read ? DOCA_ACCESS_FLAG_RDMA_READ : 0);
    if (cache->arm_base_view) {
        void *data = NULL;
        if (!remote_read || posix_memalign(&data, 4096, capacity))
            return false;
        cache->arm_base_data = data;
        cache->scan_corpus = (uintptr_t)data;
        memset(data, 0, sizeof(struct DpaScanCorpusHeader));
    } else {
        if (!DPA_OK(doca_dpa_mem_alloc(r->dpa_ctx, capacity, &cache->scan_corpus)) ||
            !DPA_OK(doca_dpa_memset(r->dpa_ctx, cache->scan_corpus, 0, capacity)))
            return false;
        permissions |= DOCA_ACCESS_FLAG_RDMA_WRITE;
    }
    cache->scan_map = (struct doca_mmap_obj){
        .mmap_type = cache->arm_base_view ? MMAP_TYPE_CPU : MMAP_TYPE_DPA,
        .doca_dpa = r->dpa_ctx, .doca_device = r->dev, .permissions = permissions,
        .memrange_addr = (void *)cache->scan_corpus, .memrange_len = capacity
    };
    if (!DPA_OK(doca_mmap_obj_init(&cache->scan_map))) {
        cache->scan_map.mmap = NULL;
        return false;
    }
    return true;
}

static bool create_hot_scan(struct Cache *cache, struct doca_dpa *context)
{
    cache->scan_learner = dpa_hot_scan_open();
    return cache->scan_learner &&
        DPA_OK(doca_dpa_mem_alloc(context, sizeof(cache->plans), &cache->scan_hot_plans)) &&
        DPA_OK(doca_dpa_memset(context, cache->scan_hot_plans, 0, sizeof(cache->plans)));
}

static bool publish_scan_body(struct doca_dpa *context, uint64_t address,
                              const uint8_t *bytes, unsigned length)
{
    const unsigned marker = sizeof(uint64_t);
    if (length < marker)
        return false;
    for (unsigned offset = marker; offset < length;) {
        const unsigned chunk = length - offset > (1u << 20) ? (1u << 20) : length - offset;
        if (!DPA_OK(doca_dpa_h2d_memcpy(context, address + offset, bytes + offset, chunk)))
            return false;
        offset += chunk;
    }
    return true;
}

static bool publish_scan_epoch(struct doca_dpa *context, uint64_t address,
                               const void *data, unsigned length)
{
    return publish_scan_body(context, address, data, length) &&
        DPA_OK(doca_dpa_h2d_memcpy(context, address, data, sizeof(uint64_t)));
}

static void publish_arm_body(uint8_t *target, const uint8_t *image, unsigned length)
{
    const size_t marker = sizeof(uint64_t);
    memcpy(target+marker,image+marker,length-marker);
}

static void publish_arm_epoch(uint8_t *target, const uint8_t *image)
{
    uint64_t epoch;
    memcpy(&epoch,image,sizeof(epoch));
    __atomic_store_n((uint64_t *)target,epoch,__ATOMIC_RELEASE);
}

static bool read_delta_cache_bytes(const struct Cache *cache, struct doca_dpa *context,
                                   unsigned offset, unsigned bytes, void *out)
{
    if (offset>cache->capacity || bytes>cache->capacity-offset)
        return false;
    if (cache->arm_delta_data) {
        memcpy(out,cache->arm_delta_data+offset,bytes);
        return true;
    }
    return DPA_OK(doca_dpa_d2h_memcpy(context,out,cache->data+offset,bytes));
}

static bool apply_hot_scan(struct Cache *cache, struct doca_dpa *context,
                            const struct DpaDeltaRequest *request)
{
    if (!request->generation || request->generation > DpaHotScanRounds)
        return false;
    struct DpaHotScanPlan *plan = &cache->plans[request->generation - 1];
    if (request->flags == DpaHotScanReport) {
        const int selected = dpa_hot_scan_report(cache->scan_learner, cache->dma, request, plan);
        if (selected < 0)
            return false;
        cache->scan_samples += request->control / sizeof(uint64_t);
        return selected == 0 || publish_scan_epoch(context,
            cache->scan_hot_plans + (request->generation - 1) * sizeof(*plan), plan, sizeof(*plan));
    }
    if (request->flags != DpaHotScanInstall || request->generation != cache->scan_rounds + 1 ||
        !plan->count || plan->epoch != request->reserved || request->delta_offset != 0)
        return false;
    const unsigned cap = DpaScanCorpusCapacity / DpaHotScanRounds;
    uint8_t *image = malloc(cap);
    if (!image)
        return false;
    const unsigned bytes = dpa_hot_scan_compress(cache->dma, request, plan->count, image, cap,
                                                  &cache->scan_encode_ns);
    const bool ok = bytes && publish_scan_epoch(context,
        cache->scan_corpus + dpa_hot_scan_slot_offset(request->generation), image, bytes);
    free(image);
    if (ok) {
        ++cache->scan_rounds;
        cache->scan_frames = plan->count;
        cache->scan_raw_bytes += request->control;
        cache->scan_corpus_bytes += bytes;
        cache->published = true;
    }
    return ok;
}

static uint64_t base_build_clock_ns(void)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (uint64_t)now.tv_sec * UINT64_C(1000000000) + now.tv_nsec;
}

struct BaseRecycleCopy {
    struct doca_dpa *context;
    uint64_t origin;
};

/* Keep the published Base immutable in either mapping. The epoch is
   visible to CN only once the complete directory and all frames are ready. */
static bool publish_online_base_image(struct Cache *cache,struct doca_dpa *context,
                                      unsigned offset,const uint8_t *image,unsigned bytes)
{
    if (!cache->arm_base_data)
        return publish_scan_epoch(context,cache->scan_corpus+offset,image,bytes);
    publish_arm_body(cache->arm_base_data+offset,image,bytes);
    publish_arm_epoch(cache->arm_base_data+offset,image);
    return true;
}

static bool copy_recycled_base(void *opaque,unsigned offset,const uint8_t *body,unsigned bytes)
{
    const struct BaseRecycleCopy *target=opaque;
    return DPA_OK(doca_dpa_h2d_memcpy(target->context,target->origin+offset,body,bytes));
}

static bool publish_base_recycle(struct Cache *cache,struct doca_dpa *context,bool install)
{
    uint8_t *catalog=malloc(DpaBaseRenewalBytes);
    if (!catalog)
        return false;
    struct BaseRecycleCopy target={context,cache->scan_corpus};
    unsigned length=install ?
        dpa_base_recycle_fill(cache->base_recycle,cache->base_learner,cache->dma,
                              catalog,DpaBaseRenewalBytes,&cache->base_learning,
                              copy_recycled_base,&target) :
        dpa_base_recycle_retire(cache->base_recycle,cache->base_learner,cache->dma,
                                catalog,DpaBaseRenewalBytes);
    const unsigned offset=cache->scan_corpus_capacity-DpaBaseRenewalBytes;
    const bool ok=length && publish_scan_epoch(context,cache->scan_corpus+offset,catalog,length);
    if (ok && !install) {
        const struct DpaBaseRecycleHeader *header=(const struct DpaBaseRecycleHeader *)catalog;
        fprintf(stderr,"art_ra_arm_base_recycle_retire round=%u extents=%u status=PASS\n",
                header->round,header->extents);
    }
    free(catalog);
    if (ok && install) {
        cache->base_renewed=true;
        dpa_base_hot_close(cache->base_learner);
        cache->base_learner=NULL;
    }
    return ok;
}

static bool publish_online_base(struct Cache *cache, struct doca_dpa *context,
                                unsigned last_report_cn, unsigned round)
{
    const bool renewal = round == 2;
    const unsigned first_capacity = cache->early_base && !renewal ?
        dpa_base_first_batch_bytes(cache->scan_corpus_capacity) : 0;
    const unsigned offset = renewal ? cache->scan_corpus_capacity-DpaBaseRenewalBytes : first_capacity;
    const unsigned capacity = renewal ? DpaBaseRenewalBytes :
        cache->scan_corpus_capacity - first_capacity - (cache->renew_base ? DpaBaseRenewalBytes : 0);
    struct DpaBaseHotStats *stats = &cache->base_learning;
    struct DpaBaseHotStats first = {0};
    unsigned first_length = 0;
    uint64_t first_publish_ns = 0;
    if (first_capacity) {
        uint8_t *image = malloc(first_capacity);
        if (!image)
            return false;
        first_length = dpa_build_online_base(cache->base_learner,cache->dma,image,
                                              first_capacity,&first,NULL);
        const uint64_t start = base_build_clock_ns();
        const bool ok = first_length &&
            publish_scan_epoch(context,cache->scan_corpus,image,first_length);
        first_publish_ns = base_build_clock_ns()-start;
        free(image);
        if (!ok)
            return false;
        fprintf(stderr,"art_ra_arm_base_first_batch extents=%u frames=%u image_B=%u "
                "build_ns=%" PRIu64 " publish_ns=%" PRIu64 " status=PASS\n",
                first.extents,first.frames,first_length,first.build.build_ns,first_publish_ns);
    }
    uint8_t *image = malloc(capacity);
    if (!image)
        return false;
    struct DpaHotDeltaBuild delta = {0};
    if (!renewal && cache->online_ordered_delta) {
        delta.capacity = cache->capacity;
        if (cache->delta_refresh_ms) {
            delta.capacity = cache->delta_rolling ? dpa_rank_delta_bank_bytes(cache->capacity,cache->rank_credit)
                : cache->capacity-dpa_hot_delta_refresh_bytes(cache->capacity);
            delta.refresh_sources = cache->delta_refresh_sources;
            delta.refresh_capacity = cache->delta_refresh_source_capacity;
        }
        if (cache->delta_shared_bodies) {
            const struct DpaSharedDeltaLayout layout=dpa_shared_delta_layout(cache->capacity,cache->rank_credit);
            delta.capacity=layout.body_end;
            delta.catalog_offset=layout.body_end+DpaHotDeltaPayloadStart;
            delta.catalog_capacity=layout.catalog_bytes-DpaHotDeltaPayloadStart;
            delta.image=cache->arm_delta_data;
        } else {
            delta.image=malloc(delta.capacity);
        }
        if (!delta.image) {
            free(image);
            return false;
        }
        delta.min_tail = cache->online_delta_min_tail;
        delta.mode = cache->online_delta_mode;
        delta.new_key_bit_ds = cache->new_key_bit_ds;
        delta.ds_only_reserve = cache->delta_ds_only_reserve;
    }
    const unsigned length = dpa_build_online_base(cache->base_learner, cache->dma, image,
                                                   capacity, stats, delta.image ? &delta : NULL);
    bool delta_ok = true;
    if (length && delta.image) {
        const uint64_t publish_start = base_build_clock_ns();
        delta_ok = delta.image_bytes>=DpaHotDeltaPayloadStart;
        if (delta_ok && cache->delta_shared_bodies) {
            const uint8_t *header=(const uint8_t *)&delta.initial_catalog;
            memcpy(cache->arm_delta_data+sizeof(uint64_t),header+sizeof(uint64_t),
                   sizeof(delta.initial_catalog)-sizeof(uint64_t));
            publish_arm_epoch(cache->arm_delta_data,header);
        } else if (delta_ok && cache->arm_delta_data) {
            publish_arm_body(cache->arm_delta_data,delta.image,delta.image_bytes);
            publish_arm_epoch(cache->arm_delta_data,delta.image);
        } else if (delta_ok) {
            delta_ok = publish_scan_epoch(context,cache->data,delta.image,delta.image_bytes);
        }
        if (delta_ok) {
            cache->extents = delta.extents;
            cache->bytes = delta.payload_bytes;
            cache->used = delta.image_bytes;
            cache->delta_published = true;
            if (cache->delta_refresh_ms) {
                struct DpaHotDeltaDirectory initial;
                memcpy(&initial,delta.image,sizeof(initial));
                cache->delta_refresh_epoch = initial.epoch;
                cache->delta_refresh_source_count = delta.refresh_count;
                if (cache->delta_rolling) {
                    cache->delta_revision = 1;
                    __atomic_store_n((uint64_t *)(cache->arm_delta_data+DpaOrderedDeltaRevisionOffset),
                                     UINT64_C(1),__ATOMIC_RELEASE);
                }
            }
            printf("art_ra_arm_online_delta extents=%u body_B=%" PRIu64 " image_B=%u"
                   " dma_B=%" PRIu64 " stale=%u invalid=%u build_ns=%" PRIu64
                   " publish_ns=%" PRIu64 " arm_ddr=%u ds_only=%u status=PASS\n",
                   delta.extents, delta.payload_bytes, delta.image_bytes, delta.dma_bytes,
                   delta.stale, delta.invalid, delta.build_ns, base_build_clock_ns()-publish_start,
                   (unsigned)cache->arm_ordered_delta,delta.ds_only_extents);
            fflush(stdout);
        }
    }
    if (!cache->delta_shared_bodies)
        free(delta.image);
    const uint64_t start = base_build_clock_ns();
    const bool registered = !cache->recycle_base || renewal ||
        (length && dpa_base_recycle_register(
            &cache->base_recycle,image,length,cache->base_learner));
    const bool ok = length && delta_ok && registered &&
        publish_online_base_image(cache,context,offset,image,length);
    free(image);
    dpa_base_hot_close(cache->base_learner);
    cache->base_learner = NULL;
    if (renewal) {
        if (ok) {
            cache->base_renewed = true;
            fprintf(stderr, "art_ra_arm_base_renewal samples=%" PRIu64 " candidates=%u extents=%u"
                    " source_dma_B=%" PRIu64 " build_ns=%" PRIu64 " publish_ns=%" PRIu64
                    " image_B=%u offset=%u status=PASS\n", stats->samples, stats->candidates,
                    stats->extents, stats->build.source_dma_B, stats->build.build_ns,
                    base_build_clock_ns()-start, length, offset);
        }
        return ok;
    }
    if (ok) {
        stats->extents += first.extents;
        stats->frames += first.frames;
        stats->stale += first.stale;
        stats->unprofitable += first.unprofitable;
        stats->crc_ns += first.crc_ns;
        stats->build.source_dma_B += first.build.source_dma_B;
        stats->build.source_dma_ns += first.build.source_dma_ns;
        stats->build.build_ns += first.build.build_ns;
        cache->published = true;
        if (cache->rank_credit) {
            cache->rank_credit_base=dpa_rank_credit_open(cache->arm_base_data,length);
            if (!cache->rank_credit_base ||
                !dpa_rank_credit_start(cache->rank_credit_base,cache->arm_base_data,cache->arm_delta_data,
                    (const struct DpaHotDeltaDirectory *)cache->arm_delta_data,
                    cache->arm_delta_data+cache->capacity-DpaRankCreditReserveBytes))
                fprintf(stderr,"art_ra_rank_credit_start status=FAIL\n");
        }
        if (cache->delta_refresh_ms && !cache->delta_static_cut)
            cache->delta_refresh_due_ns = base_build_clock_ns()+
                (uint64_t)cache->delta_refresh_ms*UINT64_C(1000000);
        cache->scan_rounds = 1;
        cache->scan_samples = stats->samples;
        cache->scan_raw_bytes = stats->build.source_dma_B;
        if (!cache->delta_published)
            cache->extents = stats->extents;
        cache->scan_corpus_bytes = first_length + length;
        cache->scan_frames = stats->frames ? stats->frames + 1 : 0;
        fprintf(stderr, "art_ra_arm_online_base samples=%" PRIu64 " report_B=%" PRIu64
                " report_dma_ns=%" PRIu64 " candidates=%u extents=%u frames=%u"
                " stale=%u unprofitable=%u source_dma_B=%" PRIu64 " source_dma_ns=%" PRIu64
                " crc_ns=%" PRIu64 " encode_ns=%" PRIu64 " build_ns=%" PRIu64
                " publish_ns=%" PRIu64 " image_B=%u last_report_cn=%u ack_before_build=1"
                " fixed_edge_B=%" PRIu64 " selected_edge_B=%" PRIu64 " shifted_extents=%u"
                " prefix_B=%" PRIu64 " rank_dir_B=%" PRIu64 " group=%u"
                " shared_value_extents=%" PRIu64 " shared_value_B=%" PRIu64
                " shared_value_elided_B=%" PRIu64 " status=PASS\n",
                stats->samples, stats->report_bytes, stats->report_dma_ns, stats->candidates,
                stats->extents, stats->frames, stats->stale, stats->unprofitable,
                stats->build.source_dma_B, stats->build.source_dma_ns, stats->crc_ns,
                UINT64_C(0), stats->build.build_ns, first_publish_ns+base_build_clock_ns()-start, first_length+length,
                last_report_cn, UINT64_C(0), UINT64_C(0), 0u, stats->prefix_bytes, stats->rank_directory_bytes, 1u,
                stats->shared_value_extents, stats->shared_value_bytes, stats->shared_value_elided_bytes);
    } else {
        fprintf(stderr, "DPA online Base build failed after reading %" PRIu64 " B\n",
                stats->build.source_dma_B);
    }
    return ok;
}

enum { ResidentDeltaReadWindow = 256u << 10 };

struct ResidentDeltaRead {
    struct doca_dpa *context;
    doca_dpa_dev_uintptr_t address;
    const uint8_t *arm_data;
    unsigned first, limit, begin, bytes;
    uint8_t *window;
    uint64_t device_copy_bytes, device_copy_ns, borrowed_bytes;
    unsigned device_copies;
    bool borrow_arm;
};

static const uint8_t *read_resident_delta(void *opaque, unsigned offset, unsigned bytes, uint8_t *out)
{
    struct ResidentDeltaRead *source = opaque;
    if (offset < source->first || offset >= source->limit ||
        bytes > source->limit-offset || bytes > ResidentDeltaReadWindow)
        return NULL;
    if (source->arm_data) {
        const uint8_t *body = source->arm_data+offset;
        if (source->borrow_arm) {
            source->borrowed_bytes += bytes;
            return body;
        }
        memcpy(out,body,bytes);
        return out;
    }
    if (offset < source->begin || bytes > source->bytes ||
        offset-source->begin > source->bytes-bytes) {
        const unsigned remaining = source->limit-offset;
        const unsigned length = remaining < ResidentDeltaReadWindow ? remaining : ResidentDeltaReadWindow;
        const uint64_t start = base_build_clock_ns();
        if (!DPA_OK(doca_dpa_d2h_memcpy(source->context, source->window,source->address+offset,length)))
            return NULL;
        source->device_copy_ns += base_build_clock_ns()-start;
        source->device_copy_bytes += length;
        ++source->device_copies;
        source->begin = offset;
        source->bytes = length;
    }
    memcpy(out,source->window+(offset-source->begin),bytes);
    return out;
}

static bool verify_refreshed_image(struct doca_dpa *context, uint64_t address,
                                   const uint8_t *image, unsigned bytes, uint8_t *scratch)
{
    for (unsigned offset = sizeof(uint64_t); offset < bytes;) {
        const unsigned remaining = bytes-offset;
        const unsigned size = remaining < ResidentDeltaReadWindow ? remaining : ResidentDeltaReadWindow;
        if (!DPA_OK(doca_dpa_d2h_memcpy(context,scratch,address+offset,size)))
            return false;
        if (memcmp(scratch,image+offset,size)) {
            fprintf(stderr,"ordered Delta refresh read-back mismatch at image offset %u, bytes %u\n",offset,size);
            return false;
        }
        offset += size;
    }
    return true;
}

static bool publish_ordered_delta_refresh(struct Cache *cache, struct doca_dpa *context)
{
    if (!cache->dma)
        return false;
    const bool timing=getenv("DMINDEX_DPA_DELTA_REFRESH_TIMING")!=NULL;
    const uint64_t after_due=timing?base_build_clock_ns()-cache->delta_refresh_due_ns:0;
    const bool shared=cache->delta_shared_bodies;
    const struct DpaSharedDeltaLayout layout=dpa_shared_delta_layout(cache->capacity,cache->rank_credit);
    const unsigned reserve=shared ? layout.catalog_bytes :
        cache->delta_rolling ? dpa_rank_delta_bank_bytes(cache->capacity,cache->rank_credit)
        : dpa_hot_delta_refresh_bytes(cache->capacity);
    const unsigned slot=shared?layout.body_end+reserve:reserve;
    const unsigned prior=cache->delta_rolling && !(cache->delta_revision&1u) ? slot : 0;
    const unsigned offset=cache->delta_rolling ? (prior ? 0 : slot) : cache->capacity-reserve;
    uint8_t *arm_dest=cache->arm_delta_data ? cache->arm_delta_data+offset : NULL;
    const bool direct=cache->delta_direct_refresh || shared;
    // The caller has already collected retirement acknowledgements for this bank.
    // Build its payload and directory while leaving the epoch and root revision alone.
    struct DpaHotDeltaDirectory deferred_header;
    struct DpaHotDeltaBuild refreshed = {
        .image = shared ? cache->arm_delta_data : direct ? arm_dest : malloc(reserve),
        .capacity = shared ? layout.body_end : reserve, .mode = cache->online_delta_mode,
        .new_key_bit_ds = cache->new_key_bit_ds,
        .catalog_offset = shared ? (offset?offset:layout.body_end)+DpaHotDeltaPayloadStart : 0,
        .catalog_capacity = shared ? reserve-DpaHotDeltaPayloadStart : 0,
        .sparse_catalog = cache->delta_catalog_patch,
        .refresh_shards = cache->delta_refresh_shards,
        .refresh_shard = cache->delta_refresh_shards ? cache->delta_revision%cache->delta_refresh_shards : 0,
        .demand_hints = cache->delta_demand_hints,
        .demand_hint_count = cache->delta_demand_count,
        .demand_filter = cache->delta_demand_refresh && cache->delta_revision>1 &&
            cache->delta_revision%4!=0,
        .carry_complete = cache->delta_rolling, .ds_only_reserve = cache->delta_ds_only_reserve,
        .refresh_sources = cache->delta_refresh_staged,
        .refresh_capacity = cache->delta_rolling ? cache->delta_refresh_source_capacity : 0
    };
    struct ResidentDeltaRead reader = {.context = context, .address = cache->data,
        .arm_data = cache->arm_delta_data, .first = shared?DpaHotDeltaPayloadStart:prior,
        .limit = shared?layout.body_end:prior+cache->used,
        .window = cache->arm_delta_data ? NULL : malloc(ResidentDeltaReadWindow),
        .borrow_arm = direct};
    const unsigned prior_capacity=shared ? layout.body_end+reserve :
        cache->delta_rolling ? reserve : offset;
    if (!refreshed.image || (!reader.arm_data && !reader.window) ||
        cache->used<DpaHotDeltaPayloadStart || cache->used>prior_capacity) {
        if (!direct)
            free(refreshed.image);
        free(reader.window);
        return false;
    }
    uint8_t prior_boundary[64], after_boundary[64];
    const unsigned boundary=shared?prior:prior+cache->used-sizeof(prior_boundary);
    const struct DpaHotDeltaBuild requested=refreshed;
    const bool prior_ok=read_delta_cache_bytes(cache,context,boundary,sizeof(prior_boundary),prior_boundary);
    bool built=prior_ok && dpa_build_delta_refresh(cache->dma, &reader, read_resident_delta,
        cache->delta_refresh_sources, cache->delta_refresh_source_count,
        cache->delta_refresh_epoch, offset, &refreshed, direct ? &deferred_header : NULL);
    if (prior_ok && !built && (requested.refresh_shards>1 || requested.demand_filter)) {
        // Only the inactive slot and free body space have been written.
        // Retry with the ordinary full refresh if the partial catalog cannot fit.
        refreshed=requested;
        refreshed.refresh_shards=0;
        refreshed.demand_filter=0;
        built=dpa_build_delta_refresh(cache->dma,&reader,read_resident_delta,
            cache->delta_refresh_sources,cache->delta_refresh_source_count,
            cache->delta_refresh_epoch,offset,&refreshed,&deferred_header);
    }
    const uint64_t start = base_build_clock_ns();
    const uint64_t dest=cache->data+offset;
    bool published = built && refreshed.image_bytes>=DpaHotDeltaPayloadStart &&
        refreshed.image_bytes<=(shared?layout.body_end+reserve:reserve);
    if (published && arm_dest && !direct) {
        if (cache->delta_rolling) {
            // The root revision at byte 16 is independent of both bank headers.
            memcpy(arm_dest+sizeof(uint64_t),refreshed.image+sizeof(uint64_t),
                   sizeof(struct DpaHotDeltaDirectory)-sizeof(uint64_t));
            memcpy(arm_dest+DpaHotDeltaPayloadStart,refreshed.image+DpaHotDeltaPayloadStart,
                   refreshed.image_bytes-DpaHotDeltaPayloadStart);
        } else {
            publish_arm_body(arm_dest,refreshed.image,refreshed.image_bytes);
        }
    } else if (published && !arm_dest) {
        published = publish_scan_body(context,dest,refreshed.image,refreshed.image_bytes) &&
            verify_refreshed_image(context,dest,refreshed.image,refreshed.image_bytes,reader.window);
    }
    published = published && read_delta_cache_bytes(cache,context,boundary,sizeof(after_boundary),
                                                    after_boundary);
    if (published && memcmp(prior_boundary,after_boundary,sizeof(prior_boundary))) {
        fprintf(stderr,"ordered Delta refresh modified the initial image boundary\n");
        published = false;
    }
    if (published && arm_dest) {
        const uint8_t *header=direct ? (const uint8_t *)&deferred_header : refreshed.image;
        if (direct)
            memcpy(arm_dest+sizeof(uint64_t),header+sizeof(uint64_t),
                   sizeof(deferred_header)-sizeof(uint64_t));
        publish_arm_epoch(arm_dest,header);
    } else if (published) {
        published = DPA_OK(doca_dpa_h2d_memcpy(context,dest,refreshed.image,sizeof(uint64_t)));
    }
    if (!direct)
        free(refreshed.image);
    free(reader.window);
    if (!published) {
        fprintf(stderr,"art_ra_arm_ordered_delta_refresh revision=%u built=%u image_B=%u status=FAIL\n",
                cache->delta_revision+1,(unsigned)built,refreshed.image_bytes);
        return false;
    }
    printf("art_ra_arm_ordered_delta_refresh extents=%u candidates=%u unchanged_or_unavailable=%u"
           " invalid=%u image_B=%u reserved_B=%u old_DPU_B=%" PRIu64 " new_MN_tail_B=%" PRIu64
           " mn_dma_B=%" PRIu64 " build_ns=%" PRIu64 " proof_publish_ns=%" PRIu64
           " invalid_tail=%u invalid_merge=%u admitted_new=%u ds_only=%u old_copy_calls=%u old_copy_B=%" PRIu64
           " old_copy_ns=%" PRIu64 " borrowed_B=%" PRIu64 " direct_bank=%u status=PASS\n",
           refreshed.extents, cache->delta_refresh_source_count, refreshed.stale,
           refreshed.invalid, refreshed.image_bytes, reserve, refreshed.refresh_old_bytes,
           refreshed.refresh_tail_bytes, refreshed.dma_bytes, refreshed.build_ns,
           base_build_clock_ns()-start, refreshed.refresh_invalid_tail, refreshed.refresh_invalid_merge,
           refreshed.refresh_admitted, refreshed.ds_only_extents,
           reader.device_copies, reader.device_copy_bytes, reader.device_copy_ns,
           reader.borrowed_bytes, (unsigned)direct);
    if (shared)
        printf("art_ra_arm_delta_shared revision=%u reused_body_B=%" PRIu64
               " written_body_B=%" PRIu64 " deferred=%u catalog_B=%u slot_B=%u live_image_B=%u status=PASS\n",
               cache->delta_revision+1,refreshed.reused_body_bytes,refreshed.written_body_bytes,
               refreshed.deferred_bodies,refreshed.catalog_bytes,reserve,refreshed.image_bytes);
    if (timing)
        printf("art_ra_arm_delta_refresh_schedule revision=%u after_due_ns=%" PRIu64 " status=PASS\n",
               cache->delta_revision+1,after_due);
    if (cache->delta_refresh_shards)
        printf("art_ra_arm_delta_refresh_shard revision=%u shard=%u active=%u examined=%u retained=%u status=PASS\n",
               cache->delta_revision+1,requested.refresh_shard,refreshed.refresh_shards,
               refreshed.examined_sources,refreshed.retained_extents);
    if (cache->delta_demand_refresh)
        printf("art_ra_arm_delta_demand_refresh revision=%u hints=%u filtered=%u"
               " examined=%u retained=%u status=PASS\n",cache->delta_revision+1,
               requested.demand_hint_count,refreshed.demand_filter,
               refreshed.examined_sources,refreshed.retained_extents);
    cache->delta_demand_count=0;
    if (cache->delta_catalog_patch)
        printf("art_ra_arm_delta_catalog_patch revision=%u coded=%u entries=%u"
               " sent_B=%u full_B=%u status=PASS\n",cache->delta_revision+1,
               !!(deferred_header.count&DpaHotDeltaCatalogPatch),
               deferred_header.count&~DpaHotDeltaCatalogPatch,refreshed.catalog_bytes,
               refreshed.full_catalog_bytes);
    cache->delta_refresh_due_ns = 0;
    if (cache->delta_rolling) {
        struct DpaHotDeltaRefreshSource *retired = cache->delta_refresh_sources;
        cache->delta_refresh_sources = cache->delta_refresh_staged;
        cache->delta_refresh_staged = retired;
        cache->delta_refresh_source_count = refreshed.refresh_count;
        cache->used = refreshed.image_bytes;
        ++cache->delta_revision;
        cache->delta_ack_mask = 0;
        cache->delta_ack_count = 0;
        __atomic_store_n((uint64_t *)(cache->arm_delta_data+DpaOrderedDeltaRevisionOffset),
                         cache->delta_revision,__ATOMIC_RELEASE);
        printf("art_ra_arm_ordered_delta_revision revision=%u bank=%u extents=%u status=PASS\n",
               cache->delta_revision,offset!=0,refreshed.extents);
        if (cache->delta_refresh_source_count)
            cache->delta_refresh_due_ns = base_build_clock_ns()+
                (uint64_t)cache->delta_refresh_ms*UINT64_C(1000000);
    }
    fflush(stdout);
    return true;
}

static bool receive_delta_successors(struct Cache *cache, const struct DpaDeltaRequest *request)
{
    if (!request->control)
        return request->extent==0;
    if (!cache->delta_successors || !request->extent ||
        request->control>DpaBaseHotMaxReportBytes ||
        request->control%sizeof(struct DpaBaseHotSample))
        return false;
    struct DpaBaseHotSample *samples=malloc(request->control);
    if (!samples)
        return false;
    if (!dpa_prefill_read_blob(cache->dma,request->extent,request->control,samples)) {
        free(samples);
        return false;
    }
    const unsigned count=request->control/sizeof(*samples);
    unsigned admitted=0;
    for (unsigned i=0;i<count;++i) {
        const struct DpaBaseHotSample *x=&samples[i];
        const uint32_t generation=dpa_base_control_generation(x->control);
        const bool demand=x->begin==DpaOrderedDeltaDemandHint &&
            cache->delta_demand_refresh && x->end==0;
        if (!x->address || !generation || (x->control>>62)!=1 ||
            (x->begin && !demand) || x->end>1 || (x->end && !cache->delta_ds_only_reserve) ||
            x->meta_bytes<8 || x->meta_bytes>UINT16_MAX ||
            x->base_bytes>32768 ||
            x->address>UINT64_MAX-x->meta_bytes-x->base_bytes-DpaDeltaCapacity) {
            free(samples);
            return false;
        }
        if (demand) {
            if (cache->delta_demand_count<cache->delta_refresh_source_capacity)
                cache->delta_demand_hints[cache->delta_demand_count++]=
                    (struct DpaDeltaDemandHint){x->address,x->control};
            continue;
        }
        if (cache->delta_refresh_source_count==cache->delta_refresh_source_capacity) {
            if (cache->delta_demand_refresh)
                continue;
            break;
        }
        const unsigned max_ds=8+2*DpaMaxChunks;
        struct DpaHotDeltaRefreshSource *next=
            &cache->delta_refresh_sources[cache->delta_refresh_source_count++];
        *next=(struct DpaHotDeltaRefreshSource){
            .view={.extent=x->address,.generation=generation,
                   .reserved=x->end?DpaOrderedDeltaDsOnly:0},
            .delta_offset=x->meta_bytes+x->base_bytes,
            .descriptor_bytes=x->meta_bytes<max_ds?x->meta_bytes:max_ds
        };
        ++admitted;
    }
    free(samples);
    printf("art_ra_arm_ordered_delta_successors revision=%u cn=%u received=%u queued=%u status=PASS\n",
           request->generation,request->delta_offset,count,admitted);
    return true;
}

static bool apply_ordered_delta_ack(struct Cache *cache, const struct DpaDeltaRequest *request)
{
    if (!cache->delta_rolling || request->reserved!=cache->delta_refresh_epoch ||
        request->generation!=cache->delta_revision || request->count!=cache->delta_cn_count ||
        request->delta_offset>=cache->delta_cn_count)
        return false;
    const uint64_t mask=UINT64_C(1)<<request->delta_offset;
    if (!(cache->delta_ack_mask&mask)) {
        if (!receive_delta_successors(cache,request))
            return false;
        cache->delta_ack_mask|=mask;
        ++cache->delta_ack_count;
    }
    return true;
}

static bool apply_scan_corpus(struct Cache *cache, struct doca_dpa *context,
                              const struct DpaDeltaRequest *request)
{
    if (cache->published || !cache->scan_corpus || request->flags != DpaScanCorpusPublish ||
        request->control < sizeof(struct DpaScanCorpusHeader) ||
        request->control > cache->scan_corpus_capacity)
        return false;
    const unsigned length = request->control;
    uint8_t *image = malloc(length);
    if (!image)
        return false;
    bool ok = false;
    if (!dpa_prefill_read_blob(cache->dma, request->extent, length, image))
        goto done;
    const struct DpaScanCorpusHeader *header = (const struct DpaScanCorpusHeader *)image;
    if (header->epoch != request->reserved || header->bytes != length ||
        !header->count || header->count > DpaScanCorpusMaxFrames ||
        dpa_scan_corpus_directory_bytes(header->count) > length)
        goto done;
    unsigned offset = dpa_scan_corpus_directory_bytes(header->count);
    for (unsigned i = 0; i < header->count; ++i) {
        const struct DpaScanCorpusFrame frame = dpa_scan_corpus_frames(header)[i];
        struct DpaDeltaReply reply;
        if (frame.offset != offset || frame.bytes <= sizeof(reply) ||
            frame.bytes > length - offset)
            goto done;
        memcpy(&reply, image + offset, sizeof(reply));
        const bool compressed = reply.magic == DpaScanCorpusReplyMagic &&
            frame.bytes > sizeof(reply) + sizeof(uint32_t);
        const bool raw = cache->scan_corpus_read && reply.magic == DpaReplyMagic;
        if (reply.sequence != i + 1 || !(compressed || raw) ||
            !reply.count || reply.count > DpaScanCorpusLength || reply.bytes != frame.bytes || reply.error)
            goto done;
        offset += frame.bytes;
    }
    if (offset != length)
        goto done;
    for (unsigned pos = 0; pos < length;) {
        const unsigned chunk = length - pos > (1u << 20) ? (1u << 20) : length - pos;
        if (!DPA_OK(doca_dpa_h2d_memcpy(context, cache->scan_corpus + pos, image + pos, chunk)))
            goto done;
        pos += chunk;
    }
    cache->scan_frames = header->count;
    cache->scan_corpus_bytes = length;
    cache->published = true;
    ok = true;
done:
    free(image);
    return ok;
}

static bool prepare_cache_entry(struct Cache *cache, const struct DpaDeltaCacheEntry *entry,
                                uint8_t *payload, struct DpaPrefillRead *read)
{
    const unsigned tail = entry->bytes;
    const unsigned padded = (tail + DpaCacheBlock - 1) & ~(DpaCacheBlock - 1);
    if (!entry->extent || !entry->generation || !tail || tail > DpaDeltaCapacity ||
        entry->delta_offset > UINT64_MAX - entry->extent || padded > cache->capacity - cache->used) {
        fprintf(stderr, "DPA invalid prefill descriptor index=%" PRIu64
                " extent=%" PRIu64 " generation=%u tail=%u delta_offset=%u used=%u capacity=%u\n",
                cache->extents, entry->extent, entry->generation, tail, entry->delta_offset,
                cache->used, cache->capacity);
        return false;
    }
    uint32_t index = dpa_delta_cache_index(entry->extent, cache->mask);
    while (cache->table[index].extent && cache->table[index].extent != entry->extent)
        index = (index + 1) & cache->mask;
    if (cache->table[index].extent) {
        fprintf(stderr, "DPA duplicate prefill descriptor index=%" PRIu64 " extent=%" PRIu64 "\n",
                cache->extents, entry->extent);
        return false;
    }
    *read = (struct DpaPrefillRead){ .address = entry->extent + entry->delta_offset,
        .length = tail, .destination = payload + cache->used };
    memset(payload + cache->used + tail, 0, padded - tail);
    cache->table[index] = *entry;
    cache->table[index].offset = cache->used;
    cache->used += padded;
    ++cache->extents;
    cache->bytes += tail;
    return true;
}

static bool order_prefill(struct Cache *cache, const struct DpaDeltaCacheEntry *staged,
                          size_t count, uint8_t *payload)
{
    unsigned offset = 0;
    for (size_t i = 0; i < count;) {
        struct DpaPrefillRead reads[DpaPrefillDmaLanes];
        uint8_t descriptors[DpaPrefillDmaLanes][8 + 2 * DpaMaxChunks];
        unsigned lanes = count - i < DpaPrefillDmaLanes ? count - i : DpaPrefillDmaLanes;
        for (unsigned j = 0; j < lanes; ++j) {
            const struct DpaDeltaCacheEntry *entry = &staged[i + j];
            const unsigned length = 8u + 2u * entry->records;
            if (!entry->records || length > sizeof(descriptors[j]) || length > entry->delta_offset)
                return false;
            reads[j] = (struct DpaPrefillRead){
                .address = entry->extent, .length = length,
                .destination = descriptors[j], .descriptors = 1
            };
        }
        if (!dpa_prefill_read_batch(cache->dma, reads, lanes))
            return false;
        for (unsigned j = 0; j < lanes; ++j) {
            const struct DpaDeltaCacheEntry *entry = &staged[i + j];
            if (!dpa_order_prefilled_delta(entry, descriptors[j], payload + offset, false))
                return false;
            offset += (entry->bytes + DpaCacheBlock - 1) & ~(DpaCacheBlock - 1);
        }
        i += lanes;
    }
    return offset == cache->used;
}

static bool apply_prefill(struct Cache *cache, struct doca_dpa *context,
                          const struct DpaDeltaRequest *request)
{
    if (cache->delta_published || request->flags != DpaPrefillDone ||
        request->extent > (cache->mask + 1) / 2 ||
        (!request->extent && (request->control || !cache->scan_corpus || cache->compare_source)))
        return false;

    const size_t count = request->extent;
    uint64_t fetch_ns = 0;
    unsigned dma_batches = 0;
    struct DpaDeltaCacheEntry *staged = NULL;
    uint8_t *payload = NULL;
    bool ok = false;
    if (!count)
        goto publish_directory;
    if (posix_memalign((void **)&staged, 64, count * sizeof(*staged)) ||
        posix_memalign((void **)&payload, 64, cache->capacity))
        goto cleanup;
    const size_t descriptor_bytes = count * sizeof(*staged);
    for (size_t offset = 0; offset < descriptor_bytes;) {
        size_t length = descriptor_bytes - offset;
        if (length > (256u << 10))
            length = 256u << 10;
        if (!DPA_OK(doca_dpa_d2h_memcpy(context, (uint8_t *)staged + offset,
                                       cache->entries + offset, length)))
            goto cleanup;
        offset += length;
    }
    const uint64_t fetch_start = base_build_clock_ns();
    for (size_t i = 0; i < count;) {
        struct DpaPrefillRead reads[DpaPrefillDmaLanes];
        unsigned batch = 0;
        for (; batch < DpaPrefillDmaLanes && i < count; ++batch, ++i) {
            if (!prepare_cache_entry(cache, &staged[i], payload, &reads[batch]))
                goto cleanup;
            if (cache->compare_source && cache->used > cache->capacity - DpaTimingFixtureBytes)
                goto cleanup;
        }
        if (!dpa_prefill_read_batch(cache->dma, reads, batch))
            goto cleanup;
        ++dma_batches;
    }
    fetch_ns = base_build_clock_ns() - fetch_start;
    if (request->control != cache->bytes)
        goto cleanup;
    if (cache->ordered_delta) {
        const uint64_t start = base_build_clock_ns();
        if (!order_prefill(cache, staged, count, payload)) {
            fprintf(stderr, "DPA ordered Delta prefix does not match its captured DS\n");
            goto cleanup;
        }
        printf("DPA_ORDERED_DELTA_PREFILL extents=%zu body_B=%u order_ns=%" PRIu64 "\n",
               count, cache->used, base_build_clock_ns() - start);
    }
    for (unsigned offset = 0; offset < cache->used;) {
        unsigned length = cache->used - offset;
        if (length > (4u << 20))
            length = 4u << 20;
        if (!DPA_OK(doca_dpa_h2d_memcpy(context, cache->data + offset, payload + offset, length)))
            goto cleanup;
        offset += length;
    }
    if (cache->compare_source &&
        !DPA_OK(doca_dpa_memset(context, cache->data+cache->capacity-DpaTimingFixtureBytes,
                              DpaTimingFixtureFill,DpaTimingFixtureBytes)))
        goto cleanup;
publish_directory:
    if (!DPA_OK(doca_dpa_h2d_memcpy(context, cache->entries, cache->table,
               (cache->mask + 1) * sizeof(*cache->table))))
        goto cleanup;
    _Alignas(64) uint64_t published = 1;
    if (!DPA_OK(doca_dpa_h2d_memcpy(context,
            cache->entries + (cache->mask + 1) * sizeof(*cache->table),
            &published, sizeof(published))))
        goto cleanup;
    cache->delta_published = true;
    if (!cache->scan_corpus)
        cache->published = true;
    printf("DPA_PREFILL_PASS extents=%" PRIu64 " bytes=%" PRIu64 " block_bytes=%u"
           " dma_batches=%u fetch_ns=%" PRIu64 "\n",
           cache->extents, cache->bytes, cache->used, dma_batches, fetch_ns);
    fflush(stdout);
    ok = true;
cleanup:
    free(payload);
    free(staged);
    return ok;
}

static bool create_channel(struct verbs_resources *r, struct verbs_resources *root,
                           struct verbs_resources *owner)
{
    r->cfg = root->cfg;
    r->pf_dev = root->pf_dev;
    r->pf_dpa_ctx = root->pf_dpa_ctx;
    r->dev = root->dev;
    r->dpa_ctx = root->dpa_ctx;
    r->dpa_ctx_handle = root->dpa_ctx_handle;
    r->verbs_context = root->verbs_context;
    r->verbs_pd = root->verbs_pd;
    r->dpa_uar = root->dpa_uar;
    r->gid = root->gid;
    if (!DPA_OK(doca_dpa_mem_alloc(r->dpa_ctx, DpaMailboxBytes, &r->local_dpa_buff_addr)) ||
        (r->local_dpa_buff_addr & 7) != 0 ||
        !DPA_OK(doca_dpa_memset(r->dpa_ctx, r->local_dpa_buff_addr, 0, DpaMailboxBytes)))
        return false;
    r->local_buff_mmap_obj = (struct doca_mmap_obj){
        .mmap_type = MMAP_TYPE_DPA, .doca_dpa = r->dpa_ctx, .doca_device = r->dev,
        .permissions = DOCA_ACCESS_FLAG_LOCAL_READ_WRITE | DOCA_ACCESS_FLAG_RDMA_WRITE,
        .memrange_addr = (void *)r->local_dpa_buff_addr, .memrange_len = DpaMailboxBytes
    };
    if (!DPA_OK(doca_mmap_obj_init(&r->local_buff_mmap_obj))) {
        r->local_buff_mmap_obj.mmap = NULL;
        return false;
    }
    if (!DPA_OK(doca_dpa_mem_alloc(r->dpa_ctx, sizeof(struct DpaDeltaChannel), &r->dpa_thread_arg_dev_ptr)) ||
        !DPA_OK(doca_dpa_memset(r->dpa_ctx, r->dpa_thread_arg_dev_ptr, 0, sizeof(struct DpaDeltaChannel))))
        return false;
    if (!owner) {
        if (!DPA_OK(doca_dpa_thread_create(r->dpa_ctx, &r->dpa_thread)) ||
            !DPA_OK(doca_dpa_thread_set_func_arg(r->dpa_thread, &dpa_delta_handler, r->dpa_thread_arg_dev_ptr)) ||
            !DPA_OK(doca_dpa_thread_start(r->dpa_thread)))
            return false;
        r->dpa_completion_obj = (struct dpa_completion_obj){
            .doca_dpa = r->dpa_ctx, .queue_size = 32, .thread = r->dpa_thread
        };
        if (!DPA_OK(dpa_completion_obj_init(&r->dpa_completion_obj))) {
            r->dpa_completion_obj.dpa_comp = NULL;
            return false;
        }
        if (!DPA_OK(doca_dpa_thread_run(r->dpa_thread)))
            return false;
        owner = r;
    }
    if (!DPA_OK(create_verbs_ah_attr(r->verbs_context, r->cfg->gid_index,
                                    DOCA_VERBS_ADDR_TYPE_IPv4, &r->verbs_ah_attr)))
        return false;
    if (!DPA_OK(create_verbs_qp(r->verbs_context, r->dpa_ctx, r->verbs_pd,
            owner->dpa_completion_obj.dpa_comp, r->dpa_uar, DpaSendQueue, DpaMaxSlots + 4,
            &r->dpa_qp_umem_dev_ptr, &r->dpa_qp_umem, &r->dpa_qp_dbr_umem_dev_ptr,
            &r->dpa_qp_dbr_umem, &r->verbs_qp))) {
        /* The SDK sample releases these partial resources on failure. */
        r->dpa_qp_umem = NULL;
        r->dpa_qp_dbr_umem = NULL;
        r->dpa_qp_umem_dev_ptr = 0;
        r->dpa_qp_dbr_umem_dev_ptr = 0;
        return false;
    }
    if (!DPA_OK(create_completion_sync_event(r)))
        return false;
    r->local_qp_number = doca_verbs_qp_get_qpn(r->verbs_qp);
    return true;
}

static bool connect_native(struct verbs_resources *r, const struct Cache *cache,
                           const struct verbs_resources *owner, unsigned members, enum doca_mtu_size path_mtu)
{
    const struct timeval timeout = {12, 0};
    if (setsockopt(r->conn_socket, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)))
        return false;
    struct NativeConnectionInfo local = {
        .state = 1, .qp = r->local_qp_number, .key = r->local_buff_mmap_obj.dpa_mmap_handle,
        .address = r->local_dpa_buff_addr
    };
    memcpy(local.gid, r->gid.raw, sizeof(local.gid));
    struct NativeConnectionInfo remote;
    if (send(r->conn_socket, &local, sizeof(local), MSG_NOSIGNAL) != sizeof(local) ||
        recv(r->conn_socket, &remote, sizeof(remote), MSG_WAITALL) != sizeof(remote) ||
        remote.state != 1 || !remote.qp)
        return false;
    r->remote_qp_number = remote.qp;
    memcpy(r->remote_gid.raw, remote.gid, sizeof(remote.gid));
    if (!DPA_OK(connect_verbs_qp(r, cache->scan_corpus_read ? DpaMaxSlots : 0, path_mtu)) ||
        !DPA_OK(doca_verbs_qp_get_dpa_handle(r->verbs_qp, r->dpa_ctx, &r->verbs_qp_handle)))
        return false;
    _Alignas(64) struct DpaDeltaChannel channel = {
        .device = r->dpa_ctx_handle, .qp = r->verbs_qp_handle,
        .completion = owner->dpa_completion_obj.handle, .control_event = r->comp_event_handle,
        .mailbox = r->local_dpa_buff_addr, .mailbox_key = r->local_buff_mmap_obj.dpa_mmap_handle,
        .cache_entries = cache->entries, .cache_bytes = cache->data, .cache_mask = cache->mask,
        .cache_key = cache->delta_map.dpa_mmap_handle, .timing_enabled = cache->timing_enabled,
        .ordered_delta_capacity = cache->ordered_delta ? cache->capacity : 0,
        .recv_after_reply = cache->recv_after_reply, .fused_gather = cache->fused_gather,
        .raw_gather = cache->raw_gather, .local_qpn = r->local_qp_number,
        .fixture_offset = cache->compare_source ? cache->capacity-DpaTimingFixtureBytes : 0,
        .scan_hot_plans = cache->scan_hot_plans,
        .scan_corpus_read = cache->scan_corpus_read,
        .scan_corpus_capacity = cache->scan_corpus_capacity,
        .scan_corpus = cache->scan_corpus, .scan_corpus_key = cache->scan_map.dpa_mmap_handle,
        .max_slots = DpaMaxSlots
    };
    if (r == owner) {
        channel.group_count = members;
        for (unsigned member = 0; member < members; ++member) {
            channel.group_qpn[member] = owner[member].local_qp_number;
            channel.group_channel[member] = owner[member].dpa_thread_arg_dev_ptr;
        }
    }
    uint64_t result;
    if (!DPA_OK(doca_dpa_h2d_memcpy(r->dpa_ctx, r->dpa_thread_arg_dev_ptr, &channel, sizeof(channel))) ||
        !DPA_OK(doca_dpa_rpc(r->dpa_ctx, &dpa_delta_bootstrap_receive, &result, r->dpa_thread_arg_dev_ptr)) || result)
        return false;
    uint16_t ready = 2, peer = 0;
    return send(r->conn_socket, &ready, sizeof(ready), MSG_NOSIGNAL) == sizeof(ready) &&
           recv(r->conn_socket, &peer, sizeof(peer), MSG_WAITALL) == sizeof(peer) && peer == ready;
}

static bool destroy_extra_channel(struct verbs_resources *r)
{
    bool ok = true;
    if (r->verbs_qp) ok &= DPA_OK(doca_verbs_qp_destroy(r->verbs_qp));
    if (r->dpa_qp_umem) ok &= DPA_OK(doca_umem_destroy(r->dpa_qp_umem));
    if (r->dpa_qp_dbr_umem) ok &= DPA_OK(doca_umem_destroy(r->dpa_qp_dbr_umem));
    if (r->dpa_qp_umem_dev_ptr) ok &= DPA_OK(doca_dpa_mem_free(r->dpa_ctx, r->dpa_qp_umem_dev_ptr));
    if (r->dpa_qp_dbr_umem_dev_ptr) ok &= DPA_OK(doca_dpa_mem_free(r->dpa_ctx, r->dpa_qp_dbr_umem_dev_ptr));
    if (r->verbs_ah_attr) ok &= DPA_OK(doca_verbs_ah_attr_destroy(r->verbs_ah_attr));
    if (r->dpa_completion_obj.dpa_comp) ok &= DPA_OK(dpa_completion_obj_destroy(&r->dpa_completion_obj));
    if (r->dpa_thread) ok &= DPA_OK(doca_dpa_thread_destroy(r->dpa_thread));
    if (r->comp_event) ok &= DPA_OK(doca_sync_event_destroy(r->comp_event));
    if (r->local_buff_mmap_obj.mmap) ok &= DPA_OK(doca_mmap_obj_destroy(&r->local_buff_mmap_obj));
    if (r->local_dpa_buff_addr) ok &= DPA_OK(doca_dpa_mem_free(r->dpa_ctx, r->local_dpa_buff_addr));
    if (r->dpa_thread_arg_dev_ptr) ok &= DPA_OK(doca_dpa_mem_free(r->dpa_ctx, r->dpa_thread_arg_dev_ptr));
    return ok;
}

doca_dpa_func_t dpa_transport_clock;

static uint64_t wall_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
    return (uint64_t)ts.tv_sec * 1000000000 + ts.tv_nsec;
}

static bool best_clock_rpc(struct doca_dpa *context, uint64_t ticks,
                           uint64_t *elapsed, uint64_t *actual_ticks)
{
    *elapsed = UINT64_MAX;
    for (unsigned i = 0; i < 3; ++i) {
        uint64_t before = wall_ns(), actual = 0;
        if (!DPA_OK(doca_dpa_rpc(context, &dpa_transport_clock, &actual, ticks)))
            return false;
        const uint64_t ns = wall_ns() - before;
        if (ns < *elapsed) {
            *elapsed = ns;
            *actual_ticks = actual;
        }
    }
    return true;
}

static double calibrate_clock(struct doca_dpa *context)
{
    uint64_t overhead = 0, actual = 0, elapsed = 0;
    if (!best_clock_rpc(context, 0, &overhead, &actual))
        return 0;
    for (uint64_t ticks = 10000; ticks <= 640000; ticks *= 4) {
        if (!best_clock_rpc(context, ticks, &elapsed, &actual) || actual < ticks)
            return 0;
        if (elapsed > overhead && (elapsed - overhead >= 1500000 || ticks == 640000))
            return (double)(elapsed - overhead) / actual;
    }
    return 0;
}

static void log_unfinished_channels(struct verbs_resources *endpoint, unsigned count, const uint64_t *events)
{
    for (unsigned i = 0; i < count; ++i) {
        if (events[i] == DpaFinished)
            continue;
        struct verbs_resources *r = &endpoint[i];
        _Alignas(64) struct DpaDeltaChannel ch;
        if (!DPA_OK(doca_dpa_d2h_memcpy(r->dpa_ctx, &ch, r->dpa_thread_arg_dev_ptr, sizeof(ch))))
            break;
        fprintf(stderr, "DPA_UNFINISHED rc=%u local_qp=%u peer_qp=%u slots=%u"
                        " requests=%" PRIu64 " activations=%" PRIu64
                        " sequence0=%" PRIu64 " pending0=%u tx_head=%u tx_tail=%u"
                        " control_flags=%u base_reported=%u failed=%u\n",
                i, r->local_qp_number, r->remote_qp_number, ch.slots, ch.requests,
                ch.activations, ch.slot[0].last_sequence, ch.slot[0].pending_bytes,
                ch.tx_head, ch.tx_tail, ch.control_request.flags, ch.base_reported, ch.failed);
    }
}

int main(int argc, char **argv)
{
    if (argc < 7 || argc > 10) {
        fprintf(stderr, "usage: dpa_delta_service PCI RUN_DIR PORT RC_COUNT BACKEND CACHE_MIB [QPS_PER_HANDLER [SCAN_CORPUS_BYTES [read]] ]\n");
        return 2;
    }
    const unsigned port = strtoul(argv[3], 0, 10);
    const unsigned count = strtoul(argv[4], 0, 10);
    const unsigned cache_mib = strtoul(argv[6], 0, 10);
    const unsigned qps_per_handler = argc >= 8 ? strtoul(argv[7], 0, 10) : 1;
    const unsigned long scan_capacity = argc >= 9 ? strtoul(argv[8], 0, 10) : DpaScanCorpusCapacity;
    const bool scan_read = argc == 10 && strcmp(argv[9], "read") == 0;
    if (argc == 10 && !scan_read)
        return 2;
    const bool base_with_delta = scan_read && strcmp(argv[5], "native-dpa-base-delta") == 0;
    const char *side_mode=getenv("DMINDEX_ART_RA_BIDELTA_SPEC_SIDE");
    if (side_mode && strcmp(side_mode,"1")==0) {
        const char *abi=getenv("DMINDEX_ART_RA_DPU_SIDE_TAGS");
        const char *bidelta=getenv("DMINDEX_ART_RA_BI_DELTA");
        const char *marked=getenv("DMINDEX_ART_RA_DS_FINGERPRINT");
        const char *live=getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_DS");
        const char *ordered=getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA");
        const char *arm_ddr=getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_ARM_DDR");
        if (!base_with_delta || !abi || strcmp(abi,"1") || !bidelta || strcmp(bidelta,"1") ||
            !marked || strcmp(marked,"new-key-bit") || !live || strcmp(live,"live") ||
            !ordered || strcmp(ordered,"1") || !arm_ddr || strcmp(arm_ddr,"1")) {
            fprintf(stderr,"Side/Len tags require the qualified live ARM Bi-Delta path\n");
            return 2;
        }
        printf("dpa_bi_delta_side_tags version=1\n");
        fflush(stdout);
    }
    const char *base_view_mode=getenv("DMINDEX_ART_RA_DPU_BASE_VIEW");
    const bool online_base=scan_read && base_view_mode && strcmp(base_view_mode,"1")==0;
    const unsigned corpus_limit=online_base?DpaOnlineBaseMaxCapacity:DpaScanCorpusMaxCapacity;
    if (argc >= 9 && ((!base_with_delta && strcmp(argv[5], "native-dpa-precompressed") != 0) ||
        scan_capacity < DpaScanCorpusCapacity || scan_capacity > corpus_limit ||
        scan_capacity % 4096))
        return 2;
    if (!port || port > UINT16_MAX || !count || !qps_per_handler ||
        qps_per_handler > DpaMaxQpsPerHandler || count > DpaMaxConnections ||
        count > DpaMaxHandlers * qps_per_handler ||
        cache_mib < 8 || cache_mib > 512)
        return 2;
    const unsigned handlers = (count + qps_per_handler - 1) / qps_per_handler;
    const char *mtu_value = getenv("DMINDEX_DPA_PATH_MTU");
    if (mtu_value && strcmp(mtu_value, "512") && strcmp(mtu_value, "1024"))
        return 2;
    const unsigned mtu_bytes = mtu_value && strcmp(mtu_value, "1024") == 0 ? 1024 : 512;
    const enum doca_mtu_size path_mtu = mtu_bytes == 1024 ? DOCA_MTU_SIZE_1K_BYTES : DOCA_MTU_SIZE_512_BYTES;

    struct verbs_config cfg = {
        .pf_device_name = "mlx5_0", .sf_device_name = "mlx5_2", .is_target = true, .gid_index = 1
    };
    struct verbs_resources endpoint[DpaMaxConnections] = {0};
    uint64_t events[DpaMaxConnections] = {0};
    for (unsigned i = 0; i < count; ++i)
        endpoint[i].conn_socket = -1;
    struct Cache cache = {0};
    const char* renew_base = getenv("DMINDEX_DPA_BASE_RENEW");
    cache.renew_base = renew_base && strcmp(renew_base,"1") == 0;
    const char *recycle_base = getenv("DMINDEX_DPA_BASE_RECYCLE");
    cache.recycle_base = recycle_base && strcmp(recycle_base,"1") == 0;
    if (cache.renew_base && (!scan_read || (base_with_delta && !cache.recycle_base) ||
                            scan_capacity<=DpaBaseRenewalBytes))
        return 2;
    if (cache.recycle_base && (!cache.renew_base || !online_base))
        return 2;
    const char *early_base = getenv("DMINDEX_DPA_BASE_EARLY_BATCH");
    cache.early_base = early_base && strcmp(early_base,"1") == 0;
    if (cache.early_base && (!online_base || cache.renew_base ||
        dpa_base_first_batch_bytes(scan_capacity)<DpaScanCorpusCapacity))
        return 2;
    unsigned opened = 0, completed = 0;
    uint64_t requests = 0, hits = 0, misses = 0, activations = 0;
    uint64_t gather_replies = 0, raw_gather_replies = 0, copy_replies = 0, copy_bytes = 0, copy_blocks32 = 0;
    struct DpaDeltaTiming timing[DpaTimingModes] = {0};
    double ns_per_tick = 0;
    bool ok = false;
    int listener = -1;
    char path[4096];

    if (!DPA_OK(doca_log_backend_create_standard()))
        return 1;
    if (!DPA_OK(create_local_resources(&cfg, &endpoint[0])))
        goto cleanup;
    opened = 1;
    const char *ordered=getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA");
    cache.ordered_delta=ordered && strcmp(ordered,"1")==0;
    if (cache.ordered_delta && !base_with_delta)
        goto cleanup;
    const char *base_view=getenv("DMINDEX_ART_RA_DPU_BASE_VIEW");
    cache.online_ordered_delta=cache.ordered_delta && base_view && strcmp(base_view,"1")==0;
    const char *delta_ds=getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_DS");
    if (cache.online_ordered_delta && delta_ds) {
        if (strcmp(delta_ds,"live")==0)
            cache.online_delta_mode=DpaLiveDeltaWithDs;
        else if (strcmp(delta_ds,"1")==0)
            cache.online_delta_mode=DpaCapturedDeltaWithDs;
        else if (strcmp(delta_ds,"live-exact")==0)
            cache.online_delta_mode=DpaLiveDeltaFreshPlan;
    }
    const char *arm_ddr = getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_ARM_DDR");
    cache.arm_ordered_delta = arm_ddr && strcmp(arm_ddr,"1")==0;
    const bool live_sidecar = cache.online_delta_mode==DpaLiveDeltaWithDs;
    const char *ds_tag=getenv("DMINDEX_ART_RA_DS_FINGERPRINT");
    cache.new_key_bit_ds=ds_tag && strcmp(ds_tag,"new-key-bit")==0;
    if (cache.new_key_bit_ds && (!live_sidecar || !cache.arm_ordered_delta))
        goto cleanup;
    if (cache.arm_ordered_delta && (!cache.online_ordered_delta || !scan_read ||
        (cache.online_delta_mode!=DpaLiveDeltaFreshPlan && !live_sidecar)))
        goto cleanup;
    const char *refresh = getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_REFRESH_MS");
    if (refresh && strcmp(refresh,"0")!=0) {
        char *end = NULL;
        const unsigned long delay = strtoul(refresh,&end,10);
        if (!delay || delay>10000 || end==refresh || *end ||
            !cache.online_ordered_delta || !scan_read ||
            (cache.online_delta_mode!=DpaLiveDeltaFreshPlan && !(live_sidecar && cache.arm_ordered_delta)) ||
            (cache.renew_base && !cache.recycle_base))
            goto cleanup;
        cache.delta_refresh_ms = (unsigned)delay;
    }
    const char *rolling = getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_ROLLING");
    cache.delta_rolling = rolling && strcmp(rolling,"1")==0;
    if (cache.delta_rolling && (!cache.delta_refresh_ms || !cache.arm_ordered_delta || !live_sidecar))
        goto cleanup;
    if (base_with_delta && cache.renew_base && !cache.delta_rolling)
        goto cleanup;
    const char *static_cut=getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_STATIC_CUT");
    cache.delta_static_cut=static_cut && strcmp(static_cut,"1")==0;
    if (cache.delta_static_cut && !cache.delta_rolling)
        goto cleanup;
    const char *arm_base=getenv("DMINDEX_DPA_BASE_ARM_DDR");
    cache.arm_base_view=arm_base && strcmp(arm_base,"1")==0;
    if (cache.arm_base_view && (!online_base || cache.early_base || cache.renew_base))
        goto cleanup;
    const char *rank_credit=getenv("DMINDEX_DPA_BASE_RANK_CREDIT");
    cache.rank_credit=rank_credit && strcmp(rank_credit,"1")==0;
    if (cache.rank_credit && (!cache.delta_rolling || !cache.arm_base_view))
        goto cleanup;
    const char *successors = getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_SUCCESSORS");
    cache.delta_successors = successors && strcmp(successors,"1")==0;
    if (cache.delta_successors && !cache.delta_rolling)
        goto cleanup;
    const char *direct_refresh = getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_DIRECT_REFRESH");
    cache.delta_direct_refresh = direct_refresh && strcmp(direct_refresh,"1")==0;
    if (cache.delta_direct_refresh && !cache.delta_rolling)
        goto cleanup;
    const char *shared_bodies=getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_SHARED_BODIES");
    cache.delta_shared_bodies=shared_bodies && strcmp(shared_bodies,"1")==0;
    if (cache.delta_shared_bodies && !cache.delta_rolling)
        goto cleanup;
    const char *catalog_patch=getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_CATALOG_PATCH");
    cache.delta_catalog_patch=catalog_patch && strcmp(catalog_patch,"1")==0;
    if (cache.delta_catalog_patch && (!cache.delta_shared_bodies || cache.rank_credit || cache.delta_static_cut))
        goto cleanup;
    const char *shards=getenv("DMINDEX_ART_RA_DPU_DELTA_REFRESH_SHARDS");
    cache.delta_refresh_shards=shards && strcmp(shards,"2")==0?2:0;
    if (cache.delta_refresh_shards && !cache.delta_catalog_patch)
        goto cleanup;
    const char *demand_refresh=getenv("DMINDEX_ART_RA_DPU_ORDERED_DELTA_DEMAND_REFRESH");
    cache.delta_demand_refresh=demand_refresh && strcmp(demand_refresh,"1")==0;
    if (cache.delta_demand_refresh && (!cache.delta_successors ||
        !cache.delta_catalog_patch || cache.delta_refresh_shards))
        goto cleanup;
    const char *ds_only = getenv("DMINDEX_ART_RA_DPU_DELTA_DS_ONLY_RESERVE_BYTES");
    if (ds_only && strcmp(ds_only,"0")!=0) {
        char *end=NULL;
        const unsigned long bytes=strtoul(ds_only,&end,10);
        if (!cache.delta_rolling || !bytes || bytes>UINT32_MAX || end==ds_only || *end)
            goto cleanup;
        cache.delta_ds_only_reserve=(unsigned)bytes;
    }
    cache.online_delta_min_tail=24;
    const char *prune=getenv("DMINDEX_ART_RA_DPU_DELTA_PRUNE_PREFILL");
    if (cache.online_ordered_delta && prune && strcmp(prune,"1")==0) {
        const char *min_saving=getenv("DMINDEX_ART_RA_DPU_DELTA_MIN_SAVING");
        char *end=NULL;
        const unsigned long saving=min_saving?strtoul(min_saving,&end,10):0;
        if (!min_saving || end==min_saving || *end || !saving || saving>DpaDeltaCapacity)
            goto cleanup;
        cache.online_delta_min_tail+=saving+sizeof(struct DpaDeltaRequest)+
            sizeof(struct DpaDeltaReply)+sizeof(struct DpaDeltaChunk);
    }
    const char *measure=getenv("DMINDEX_DPA_DELTA_TIMING");
    cache.timing_enabled=measure && strcmp(measure,"1")==0;
    const char *compare=getenv("DMINDEX_DPA_DELTA_SOURCE_COMPARE");
    cache.compare_source=cache.timing_enabled && compare && strcmp(compare,"1")==0;
    const char *recv_after=getenv("DMINDEX_DPA_DELTA_RECV_AFTER_REPLY");
    const char *fused=getenv("DMINDEX_DPA_DELTA_FUSED_GATHER");
    cache.recv_after_reply=base_with_delta && recv_after && strcmp(recv_after,"1")==0;
    cache.fused_gather=base_with_delta && fused && strcmp(fused,"1")==0;
    const char *raw=getenv("DMINDEX_DPA_DELTA_RAW_WQE");
    if (base_with_delta && raw) {
        if (strcmp(raw,"1")==0)
            cache.raw_gather=1;
        else if (cache.timing_enabled && strcmp(raw,"compare")==0)
            cache.raw_gather=2;
    }
    if (cache.timing_enabled) {
        ns_per_tick=calibrate_clock(endpoint[0].dpa_ctx);
        if (ns_per_tick<=0)
            goto cleanup;
    }
    const bool scan_online = strcmp(argv[5], "native-dpa-precompressed-online") == 0;
    const bool scan_corpus = scan_online || base_with_delta ||
                             strcmp(argv[5], "native-dpa-precompressed") == 0;
    if (scan_corpus && !create_scan_corpus(&cache, &endpoint[0], scan_capacity, scan_read))
        goto cleanup;
    if ((!scan_corpus || base_with_delta) &&
        !create_cache(&cache, &endpoint[0], cache_mib << 20))
        goto cleanup;
    if (cache.delta_refresh_ms) {
        const struct DpaSharedDeltaLayout layout=dpa_shared_delta_layout(cache.capacity,cache.rank_credit);
        const unsigned reserve=cache.delta_shared_bodies ? layout.catalog_bytes :
            cache.delta_rolling ? dpa_rank_delta_bank_bytes(cache.capacity,cache.rank_credit)
            : dpa_hot_delta_refresh_bytes(cache.capacity);
        const unsigned offset=cache.delta_shared_bodies ? layout.body_end+reserve :
            cache.delta_rolling ? reserve : cache.capacity-reserve;
        if (reserve<=DpaHotDeltaPayloadStart ||
            (!cache.delta_shared_bodies && cache.delta_ds_only_reserve>reserve-DpaHotDeltaPayloadStart))
            goto cleanup;
        cache.delta_refresh_source_capacity = cache.delta_rolling ? 65536 : reserve / 1024;
        if (cache.delta_demand_refresh) {
            cache.delta_demand_hints=calloc(cache.delta_refresh_source_capacity,
                                          sizeof(*cache.delta_demand_hints));
            if (!cache.delta_demand_hints)
                goto cleanup;
        }
        cache.delta_refresh_sources = calloc(cache.delta_refresh_source_capacity,
                                             sizeof(*cache.delta_refresh_sources));
        if (cache.delta_rolling)
            cache.delta_refresh_staged = calloc(cache.delta_refresh_source_capacity,
                                                 sizeof(*cache.delta_refresh_staged));
        if (reserve<DpaHotDeltaPayloadStart || !cache.delta_refresh_source_capacity ||
            !cache.delta_refresh_sources || (cache.delta_rolling && !cache.delta_refresh_staged))
            goto cleanup;
        if (cache.arm_delta_data) {
            memset(cache.arm_delta_data+offset,0,DpaHotDeltaPayloadStart);
        } else if (!DPA_OK(doca_dpa_memset(endpoint[0].dpa_ctx,
                       cache.data+offset,0,DpaHotDeltaPayloadStart))) {
            goto cleanup;
        }
    }
    if (scan_online && !create_hot_scan(&cache, endpoint[0].dpa_ctx))
        goto cleanup;
    cache.dma = dpa_prefill_open(argv[1], argv[2]);
    if (!cache.dma)
        goto cleanup;
    listener = socket(AF_INET, SOCK_STREAM, 0);
    int reuse = 1;
    struct sockaddr_in addr = {.sin_family = AF_INET, .sin_port = htons(port)};
    const char *bind_addr = getenv("DMINDEX_DPA_BIND_ADDR");
    if (!bind_addr || inet_pton(AF_INET, bind_addr, &addr.sin_addr) != 1)
        goto cleanup;
    if (listener < 0 || setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) ||
        bind(listener, (struct sockaddr *)&addr, sizeof(addr)) || listen(listener, count))
        goto cleanup;
    snprintf(path, sizeof(path), "%s/server.ready", argv[2]);
    FILE *ready = fopen(path, "w");
    if (!ready)
        goto cleanup;
    fputs("READY\n", ready);
    fclose(ready);
    printf("DPA_NATIVE_READY rc=%u handlers=%u qps_per_handler=%u cache_mib=%u path_mtu=%u\n",
           count, handlers, qps_per_handler, cache_mib, mtu_bytes);
    fflush(stdout);

    for (unsigned first = 0; first < count; first += qps_per_handler) {
        unsigned members = count - first;
        if (members > qps_per_handler)
            members = qps_per_handler;
        struct verbs_resources *owner = &endpoint[first];
        for (unsigned i = first; i < first + members; ++i) {
            if (i) {
                ++opened;
                if (!create_channel(&endpoint[i], &endpoint[0], i == first ? NULL : owner)) {
                    fprintf(stderr, "DPA connection resource allocation failed at RC %u\n", i + 1);
                    goto cleanup;
                }
            }
        }
        for (unsigned i = first; i < first + members; ++i) {
            struct pollfd wait = {.fd = listener, .events = POLLIN};
            if (poll(&wait, 1, 180000) != 1)
                goto cleanup;
            endpoint[i].conn_socket = accept(listener, 0, 0);
            if (endpoint[i].conn_socket < 0 ||
                !connect_native(&endpoint[i], &cache, owner, members, path_mtu))
                goto cleanup;
        }
    }
    snprintf(path, sizeof(path), "%s/stop", argv[2]);
    while (completed < count) {
        if (access(path, F_OK) == 0) {
            if (base_with_delta && !cache.published)
                log_unfinished_channels(endpoint, count, events);
            break;
        }
        const bool readers_released = !cache.delta_rolling || cache.delta_revision==1 ||
            cache.delta_ack_count==cache.delta_cn_count;
        // The first refresh can run alongside rank counting. Later refreshes
        // must wait before reusing the initial bank or its retired bodies.
        const bool credit_released = (cache.delta_revision&1u) ||
            dpa_rank_credit_finished(cache.rank_credit_base);
        if (readers_released && credit_released && cache.delta_refresh_due_ns &&
            base_build_clock_ns()>=cache.delta_refresh_due_ns &&
            !publish_ordered_delta_refresh(&cache, endpoint[0].dpa_ctx))
            goto cleanup;
        bool progressed = false;
        for (unsigned i = 0; i < count; ++i) {
            if (events[i] == DpaFinished)
                continue;
            struct verbs_resources *r = &endpoint[i];
            uint64_t event = 0;
            if (!DPA_OK(doca_sync_event_get(r->comp_event, &event)))
                goto cleanup;
            if (event == events[i])
                continue;
            progressed = true;
            events[i] = event;
            _Alignas(64) struct DpaDeltaChannel channel;
            if (!DPA_OK(doca_dpa_d2h_memcpy(r->dpa_ctx, &channel, r->dpa_thread_arg_dev_ptr, sizeof(channel))))
                goto cleanup;
            if (channel.failed) {
                fprintf(stderr, "DPA channel %u failed=%u\n", i, channel.failed);
                goto cleanup;
            }
            if (event == DpaFinished) {
                ++completed;
                requests += channel.requests;
                hits += channel.cache_hits;
                misses += channel.cache_misses;
                activations += channel.activations;
                gather_replies += channel.gather_replies;
                raw_gather_replies += channel.raw_gather_replies;
                copy_replies += channel.copy_replies;
                copy_bytes += channel.copy_bytes;
                copy_blocks32 += channel.copy_blocks32;
                for (unsigned mode=0;mode<DpaTimingModes;++mode) {
                    const struct DpaDeltaTiming *a=&channel.timing[mode];
                    struct DpaDeltaTiming *b=&timing[mode];
                    b->samples+=a->samples;
                    b->bytes+=a->bytes;
                    b->ranges+=a->ranges;
                    b->lookup+=a->lookup;
                    b->validate+=a->validate;
                    b->pack+=a->pack;
                    b->post+=a->post;
                    b->send_cqe+=a->send_cqe;
                    b->from_dequeue+=a->from_dequeue;
                    b->before_query+=a->before_query;
                    b->rescheduled+=a->rescheduled;
                    b->recv_before+=a->recv_before;
                    b->recv_after+=a->recv_after;
                    b->slot_busy+=a->slot_busy;
                    b->busy_to_query+=a->busy_to_query;
                }
            } else {
                uint64_t result = 0;
                bool filled, build_online_base = false;
                const bool base_report = scan_corpus &&
                    (channel.control_request.flags == DpaBaseHotRankReport ||
                     channel.control_request.flags == DpaBaseHeatSummaryReport ||
                     channel.control_request.flags == DpaBaseMissReport);
                const bool delta_ack = channel.control_request.flags==DpaOrderedDeltaAck;
                const bool recycle_ack=channel.control_request.flags==DpaBaseRecycleAck;
                if (recycle_ack) {
                    const uint32_t cn=channel.control_request.delta_offset;
                    filled=cache.recycle_base && !cache.base_renewed && cache.recycle_epoch &&
                        channel.control_request.generation==cache.recycle_round &&
                        channel.control_request.reserved==cache.recycle_epoch &&
                        channel.control_request.count==cache.recycle_cn_count &&
                        cn<cache.recycle_cn_count && !(cache.recycle_acks&(UINT64_C(1)<<cn));
                    if (filled) {
                        cache.recycle_acks|=UINT64_C(1)<<cn;
                        if (cache.recycle_acks==(UINT64_C(1)<<cache.recycle_cn_count)-1)
                            filled=publish_base_recycle(&cache,r->dpa_ctx,true);
                    }
                } else if (delta_ack)
                    filled = apply_ordered_delta_ack(&cache, &channel.control_request);
                else if (scan_online)
                    filled = apply_hot_scan(&cache, r->dpa_ctx, &channel.control_request);
                else if (base_report) {
                    int ready = -1;
                    const unsigned round = channel.control_request.generation;
                    const bool initial = round==1 && !cache.published;
                    const bool second = cache.recycle_base && cache.delta_rolling &&
                        cache.recycle_round==2 && round==3;
                    if (second && cache.base_renewed) {
                        cache.base_renewed=false;
                        cache.recycle_acks=0;
                    }
                    const bool renewal = (round==2 || second) &&
                        cache.renew_base && cache.published && !cache.base_renewed;
                    if (cache.scan_corpus_read && cache.dma && (initial || renewal)) {
                        if (renewal && !cache.base_learner)
                            cache.base_learning = (struct DpaBaseHotStats){0};
                        ready = dpa_base_hot_report(&cache.base_learner, cache.dma,
                            &channel.control_request, &cache.base_learning);
                    }
                    filled = ready >= 0;
                    build_online_base = ready > 0;
                } else if (channel.control_request.flags == DpaPrefillDone)
                    filled = apply_prefill(&cache, r->dpa_ctx, &channel.control_request);
                else
                    filled = apply_scan_corpus(&cache, r->dpa_ctx, &channel.control_request);
                if (!delta_ack && !recycle_ack && !(base_with_delta && base_report) &&
                    (!DPA_OK(doca_dpa_rpc(r->dpa_ctx, &dpa_delta_control_reply, &result,
                        r->dpa_thread_arg_dev_ptr, filled ? 0u : 1u)) || result))
                    goto cleanup;
                if (!filled)
                    goto cleanup;
                if (build_online_base) {
                    if (cache.delta_rolling) {
                        cache.delta_cn_count = channel.control_request.count;
                        if (!cache.delta_cn_count || cache.delta_cn_count>64)
                            goto cleanup;
                    }
                    if (cache.recycle_base && channel.control_request.generation>1) {
                        cache.recycle_round=channel.control_request.generation;
                        cache.recycle_epoch=channel.control_request.reserved;
                        cache.recycle_cn_count=channel.control_request.count;
                        if (!publish_base_recycle(&cache,r->dpa_ctx,false))
                            goto cleanup;
                    } else if (!publish_online_base(&cache, r->dpa_ctx, channel.control_request.delta_offset,
                                                    channel.control_request.generation)) {
                        goto cleanup;
                    }
                }
                if (!scan_online && cache.published && cache.dma && !cache.delta_refresh_ms &&
                    (!cache.renew_base || cache.base_renewed)) {
                    const bool closed = dpa_prefill_close(cache.dma);
                    cache.dma = NULL;
                    if (!closed)
                        goto cleanup;
                }
            }
        }
        if (!progressed)
            usleep(cache.published ? 10000 : 100);
    }
    ok = completed == count && cache.published &&
         (scan_read || (requests && hits)) &&
         (!base_with_delta || (cache.delta_published &&
              (cache.ordered_delta ? !requests : (cache.extents ? (requests && hits) : !requests))));
cleanup:
    if (listener >= 0) close(listener);
    for (unsigned i = 0; i < opened; ++i) {
        if (endpoint[i].conn_socket >= 0)
            close(endpoint[i].conn_socket);
    }
    for (unsigned i = opened; i > 1; --i)
        ok &= destroy_extra_channel(&endpoint[i - 1]);
    dpa_rank_credit_close(cache.rank_credit_base);
    if (cache.dma)
        ok &= dpa_prefill_close(cache.dma);
    if (cache.entries)
        ok &= DPA_OK(doca_dpa_mem_free(endpoint[0].dpa_ctx, cache.entries));
    if (cache.delta_map.mmap)
        ok &= DPA_OK(doca_mmap_obj_destroy(&cache.delta_map));
    if (cache.arm_delta_data)
        free(cache.arm_delta_data);
    else if (cache.data)
        ok &= DPA_OK(doca_dpa_mem_free(endpoint[0].dpa_ctx, cache.data));
    dpa_hot_scan_close(cache.scan_learner);
    dpa_base_hot_close(cache.base_learner);
    dpa_base_recycle_close(cache.base_recycle);
    free(cache.delta_refresh_sources);
    free(cache.delta_refresh_staged);
    free(cache.delta_demand_hints);
    if (cache.scan_hot_plans)
        ok &= DPA_OK(doca_dpa_mem_free(endpoint[0].dpa_ctx, cache.scan_hot_plans));
    if (cache.scan_map.mmap)
        ok &= DPA_OK(doca_mmap_obj_destroy(&cache.scan_map));
    if (cache.arm_base_data)
        free(cache.arm_base_data);
    else if (cache.scan_corpus)
        ok &= DPA_OK(doca_dpa_mem_free(endpoint[0].dpa_ctx, cache.scan_corpus));
    free(cache.table);
    if (opened)
        ok &= DPA_OK(destroy_local_resources(&endpoint[0]));
    snprintf(path, sizeof(path), "%s/scan-result.json", argv[2]);
    FILE *result = fopen(path, "w");
    if (!result)
        return 1;
    fprintf(result, "{\"status\":\"%s\",\"connections\":%u,\"completed\":%u,"
        "\"handlers\":%u,\"qps_per_handler\":%u,"
        "\"requests\":%" PRIu64 ",\"hits\":%" PRIu64 ",\"misses\":%" PRIu64 ",\"activations\":%" PRIu64 ","
        "\"prefill_extents\":%" PRIu64 ",\"prefill_bytes\":%" PRIu64 ",\"scan_corpus_frames\":%u,"
        "\"scan_corpus_bytes\":%" PRIu64 ",\"scan_corpus_reserved_B\":%u,\"scan_corpus_read\":%u,\"mailbox_B\":%u,\"channel_B\":%zu,\"scan_online_rounds\":%u,\"scan_online_samples\":%" PRIu64 ",\"scan_raw_bytes\":%" PRIu64
        ",\"scan_encode_ns\":%" PRIu64 ",\"delta_gather_replies\":%" PRIu64
        ",\"delta_raw_gather_replies\":%" PRIu64 ",\"delta_copy_replies\":%" PRIu64 ",\"delta_copy_bytes\":%" PRIu64
        ",\"delta_copy_blocks32\":%" PRIu64 "}\n",
        ok ? "PASS" : "FAIL", opened, completed, handlers, qps_per_handler,
        requests, hits, misses, activations, cache.extents,
        cache.delta_published ? cache.bytes : cache.scan_corpus_bytes, cache.scan_frames,
        cache.scan_corpus_bytes, cache.scan_corpus_capacity, cache.scan_corpus_read ? 1u : 0u, opened * DpaMailboxBytes, (size_t)opened * sizeof(struct DpaDeltaChannel),
        cache.scan_rounds, cache.scan_samples, cache.scan_raw_bytes, cache.scan_encode_ns,
        gather_replies, raw_gather_replies, copy_replies, copy_bytes, copy_blocks32);
    fclose(result);
    for (unsigned mode=0;mode<DpaTimingModes;++mode) {
        const struct DpaDeltaTiming *v=&timing[mode];
        if (!v->samples)
            continue;
        printf("DPA_DELTA_TIMING mode=%u ns_per_tick=%.6f samples=%" PRIu64
               " bytes=%" PRIu64 " ranges=%" PRIu64 " lookup=%" PRIu64
               " validate=%" PRIu64 " pack=%" PRIu64 " post=%" PRIu64
               " send_cqe=%" PRIu64 " from_dequeue=%" PRIu64 " before_query=%" PRIu64
               " rescheduled=%" PRIu64 " recv_before=%" PRIu64 " recv_after=%" PRIu64
               " slot_busy=%" PRIu64 " busy_to_query=%" PRIu64 "\n",
               mode,ns_per_tick,v->samples,v->bytes,v->ranges,
               v->lookup,v->validate,v->pack,v->post,v->send_cqe,
               v->from_dequeue,v->before_query,v->rescheduled,
               v->recv_before,v->recv_after,v->slot_busy,v->busy_to_query);
    }
    if (ok)
        puts("NATIVE_SHARED_CLEANUP_PASS");
    return ok ? 0 : 1;
}
