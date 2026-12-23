#pragma once
#include "locator/compact_codec_api.h"
namespace index_bench::compact_codec {
Result query_fast_reader(Kind, std::span<const uint8_t>, std::string_view, std::string_view);
uint32_t refine_fast_reader(Kind, std::span<const uint8_t>, std::string_view, std::string_view,
                            const Result &, std::string_view);
} // namespace index_bench::compact_codec
