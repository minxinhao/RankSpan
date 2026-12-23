#pragma once

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <span>
#include <string_view>

namespace index_bench::base_prefix_frame {

inline uint16_t read_u16(const char* src) {
    uint16_t value;
    std::memcpy(&value,src,sizeof(value));
    return value;
}
inline unsigned record_bytes(unsigned key,unsigned value) {
    return (8+key+value+7)&~7u;
}

inline std::string_view common_prefix(std::string_view raw,std::span<const uint32_t> pos) {
    auto prefix=raw.substr(pos.front()+8,read_u16(raw.data()+pos.front()));
    for (size_t i=1;i+1<pos.size() && !prefix.empty();++i) {
        const auto key=raw.substr(pos[i]+8,read_u16(raw.data()+pos[i]));
        const auto different=std::mismatch(prefix.begin(),prefix.end(),key.begin(),key.end());
        prefix=prefix.substr(0,different.first-prefix.begin());
    }
    return prefix;
}

}  // namespace index_bench::base_prefix_frame
