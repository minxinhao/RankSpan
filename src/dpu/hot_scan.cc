#include "../common/protocol.h"
#include "lz4.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstring>
#include <new>
#include <unordered_map>
#include <vector>

extern "C" bool dpa_prefill_read_blob(void *, uint64_t, unsigned, void *);

namespace {
struct Round {
  uint64_t epoch = 0;
  unsigned cn_count = 0, seen = 0;
  std::unordered_map<uint64_t, uint64_t> frequency;
};
using Rounds = std::array<Round, DpaHotScanRounds>;
} // namespace

extern "C" void *dpa_hot_scan_open() { return new (std::nothrow) Rounds; }

extern "C" void dpa_hot_scan_close(void *learner) { delete static_cast<Rounds *>(learner); }

extern "C" int dpa_hot_scan_report(void *learner, void *dma, const DpaDeltaRequest *request,
                                   DpaHotScanPlan *plan) {
  const auto round = request->generation, cn = request->delta_offset;
  const unsigned cn_count = request->count;
  if (!learner || !round || round > DpaHotScanRounds || !cn_count || cn_count > 8 ||
      cn >= cn_count || !request->control || request->control > DpaHotScanMaxReportBytes ||
      request->control % sizeof(uint64_t))
    return -1;
  try {
    auto &state = (*static_cast<Rounds *>(learner))[round - 1];
    if (!state.epoch) {
      state.epoch = request->reserved;
      state.cn_count = cn_count;
    }
    const unsigned bit = 1u << cn;
    if (state.epoch != request->reserved || state.cn_count != cn_count || (state.seen & bit))
      return -1;
    std::vector<uint64_t> samples(request->control / sizeof(uint64_t));
    if (!dpa_prefill_read_blob(dma, request->extent, request->control, samples.data()))
      return -1;
    for (auto key : samples)
      ++state.frequency[key];
    state.seen |= bit;
    if (state.seen != (1u << cn_count) - 1)
      return 0;

    std::vector<std::pair<uint64_t, uint64_t>> ranked(state.frequency.begin(),
                                                      state.frequency.end());
    const auto count = std::min<size_t>(DpaScanCorpusFrames, ranked.size());
    std::partial_sort(ranked.begin(), ranked.begin() + count, ranked.end(), [](auto a, auto b) {
      return a.second != b.second ? a.second > b.second : a.first < b.first;
    });
    plan->epoch = state.epoch;
    plan->count = count;
    for (size_t i = 0; i < count; ++i)
      plan->keys[i] = ranked[i].first;
    state.frequency.clear();
    return count ? 1 : -1;
  } catch (...) {
    return -1;
  }
}

extern "C" unsigned dpa_hot_scan_compress(void *dma, const DpaDeltaRequest *request,
                                          unsigned expected_frames, uint8_t *output,
                                          unsigned capacity, uint64_t *encode_ns) {
  if (request->control < sizeof(DpaScanCorpusHeader) || request->control > DpaScanCorpusCapacity)
    return 0;
  try {
    std::vector<uint8_t> raw(request->control);
    if (!dpa_prefill_read_blob(dma, request->extent, request->control, raw.data()))
      return 0;
    DpaScanCorpusHeader input{};
    std::memcpy(&input, raw.data(), sizeof(input));
    if (input.epoch != request->reserved || input.count != expected_frames || !input.count ||
        input.count > DpaScanCorpusFrames || input.bytes != raw.size())
      return 0;
    DpaScanCorpusHeader image{};
    image.epoch = input.epoch;
    image.count = input.count;
    const auto directory = dpa_scan_corpus_directory_bytes(input.count);
    if (directory > raw.size() || directory > capacity)
      return 0;
    unsigned from = directory, to = directory;
    for (unsigned i = 0; i < input.count; ++i) {
      DpaScanCorpusFrame frame;
      std::memcpy(&frame, raw.data() + sizeof(input) + i * sizeof(frame), sizeof(frame));
      DpaDeltaReply header;
      if (frame.offset != from || frame.bytes <= sizeof(header) ||
          frame.bytes > raw.size() - from || capacity - to <= sizeof(header) + sizeof(uint32_t))
        return 0;
      std::memcpy(&header, raw.data() + from, sizeof(header));
      if (header.magic != DpaReplyMagic || header.sequence != i + 1 ||
          header.bytes != frame.bytes || header.error || !header.count ||
          header.count > DpaScanCorpusLength)
        return 0;
      const uint32_t body = frame.bytes - sizeof(header);
      const unsigned prefix = sizeof(header) + sizeof(body);
      const unsigned cap = std::min(capacity - to - prefix, body);
      const auto start = std::chrono::steady_clock::now();
      const int encoded =
          LZ4_compress_default(reinterpret_cast<const char *>(raw.data() + from + sizeof(header)),
                               reinterpret_cast<char *>(output + to + prefix), body, cap);
      *encode_ns += std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now() - start)
                        .count();
      if (encoded <= 0 || unsigned(encoded) + sizeof(body) >= body)
        return 0;
      header.magic = DpaScanCorpusReplyMagic;
      header.bytes = prefix + encoded;
      std::memcpy(output + to, &header, sizeof(header));
      std::memcpy(output + to + sizeof(header), &body, sizeof(body));
      const DpaScanCorpusFrame entry{to, header.bytes};
      std::memcpy(output + sizeof(image) + i * sizeof(entry), &entry, sizeof(entry));
      from += frame.bytes;
      to += header.bytes;
    }
    if (from != raw.size())
      return 0;
    image.bytes = to;
    std::memcpy(output, &image, sizeof(image));
    return to;
  } catch (...) {
    return 0;
  }
}
