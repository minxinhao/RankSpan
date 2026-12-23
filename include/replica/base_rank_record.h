#pragma once

#include "base_prefix_frame.h"
#include <array>
#include <bit>
#include <optional>
#include <vector>

namespace index_bench::base_rank_record {

inline constexpr unsigned RanksPerGroup = 32;
inline constexpr uint8_t SharedValueInterval = 1;
inline constexpr uint16_t MixedValues = UINT16_MAX;

struct Header {
    uint16_t records, value_bytes, minimum;
    uint8_t width, flags;
};
static_assert(sizeof(Header)==8);
struct SharedValue {
    uint16_t offset, bytes;
};
static_assert(sizeof(SharedValue)==4);

template<class T> inline T load(const char* p) {
    T value;
    std::memcpy(&value,p,sizeof(value));
    return value;
}

template<class T> inline void append(std::vector<char>& out,T value) {
    const auto* p=reinterpret_cast<const char*>(&value);
    out.insert(out.end(),p,p+sizeof(value));
}

struct Directory {
    Header header;
    std::string_view prefix, lengths;
    uint32_t bytes;
    std::string_view shared_value;
    unsigned shared_offset=0;

    unsigned group_bytes() const { return 2+4*header.width; }
    const char* group(unsigned rank) const {
        return lengths.data()+(rank/RanksPerGroup)*group_bytes();
    }
    unsigned position(unsigned rank) const {
        if (rank==header.records) return bytes;
        const auto* p=group(rank);
        const unsigned local=rank%RanksPerGroup;
        const uint32_t mask=(uint32_t(1)<<local)-1;
        unsigned offset=load<uint16_t>(p)+local*header.minimum;
        for (unsigned k=0;k<header.width;++k)
            offset+=unsigned(std::popcount(load<uint32_t>(p+2+4*k)&mask))<<k;
        return offset;
    }
    unsigned length(unsigned rank) const {
        const auto* p=group(rank);
        unsigned result=header.minimum;
        for (unsigned k=0;k<header.width;++k)
            result+=((load<uint32_t>(p+2+4*k)>>(rank%RanksPerGroup))&1u)<<k;
        return result;
    }
};

inline std::optional<Directory> parse_prefix(std::string_view data,uint32_t bytes, size_t& consumed) {
    if (data.size()<2+sizeof(Header) || bytes>32768)
        return std::nullopt;
    const auto n=load<uint16_t>(data.data());
    if (n>data.size()-2-sizeof(Header))
        return std::nullopt;
    const auto header=load<Header>(data.data()+2+n);
    if (!header.records || header.records>2048 || header.width>15 ||
        (header.flags & ~SharedValueInterval) || header.minimum<4 || header.minimum>bytes)
        return std::nullopt;
    size_t offset=2+n+sizeof(Header);
    std::string_view shared_value;
    unsigned shared_offset=0;
    if (header.flags & SharedValueInterval) {
        if (data.size()-offset<sizeof(SharedValue) || header.value_bytes==MixedValues || header.records<2)
            return std::nullopt;
        const auto shared=load<SharedValue>(data.data()+offset);
        offset+=sizeof(shared);
        if (!shared.bytes || shared.offset+shared.bytes>header.value_bytes ||
            shared.bytes>data.size()-offset)
            return std::nullopt;
        shared_value=data.substr(offset,shared.bytes);
        shared_offset=shared.offset;
        offset+=shared.bytes;
    }
    const size_t size=((header.records+RanksPerGroup-1)/RanksPerGroup)*(2+4*header.width);
    if (size>data.size()-offset)
        return std::nullopt;
    consumed=offset+size;
    return Directory{header,data.substr(2,n),data.substr(offset,size),bytes,shared_value,shared_offset};
}

inline std::optional<Directory> parse(std::string_view data,uint32_t bytes) {
    size_t consumed=0;
    const auto dir=parse_prefix(data,bytes,consumed);
    return consumed==data.size()?dir:std::nullopt;
}

inline bool validate(const Directory& dir) {
    unsigned offset=0;
    const auto overhead=dir.header.value_bytes==MixedValues?6u:
        4u+dir.header.value_bytes-dir.shared_value.size();
    for (unsigned rank=0;rank<dir.header.records;++rank) {
        if (rank%RanksPerGroup==0 && load<uint16_t>(dir.group(rank))!=offset)
            return false;
        const auto bytes=dir.length(rank);
        if (bytes<overhead || bytes>dir.bytes-offset)
            return false;
        offset+=bytes;
    }
    return offset==dir.bytes;
}

struct Image {
    std::vector<char> context, data;
};

// Raw record bytes and positions come from the validated, immutable Base.
inline Image encode(std::string_view raw,std::span<const uint32_t> positions,
                    std::string_view prefix,bool share_value=false) {
    Image image;
    if (positions.size()<2 || positions.size()>2049 || positions.front()!=0 ||
        positions.back()!=raw.size() || raw.size()>32768 || positions[1]<8)
        return image;
    const auto rows=positions.size()-1;
    uint16_t value_width=load<uint16_t>(raw.data()+2);
    for (size_t i=0;i<rows;++i) {
        if (positions[i+1]>raw.size() || positions[i+1]<positions[i]+8)
            return {};
        const auto* record=raw.data()+positions[i];
        const auto key=load<uint16_t>(record),value=load<uint16_t>(record+2);
        if (positions[i+1]-positions[i]!=base_prefix_frame::record_bytes(key,value))
            return {};
        if (value!=value_width)
            value_width=MixedValues;
    }
    const bool mixed=value_width==MixedValues;
    SharedValue shared{};
    std::string_view value_template;
    if (share_value && !mixed && rows>1 && value_width) {
        const auto* first=raw.data()+8+load<uint16_t>(raw.data());
        std::vector<uint8_t> common(value_width,1);
        for (size_t i=1;i<rows;++i) {
            const auto* record=raw.data()+positions[i];
            const auto* value=record+8+load<uint16_t>(record);
            for (unsigned offset=0;offset<value_width;++offset)
                common[offset]&=first[offset]==value[offset];
        }
        for (unsigned start=0,end=0;start<value_width;start=end) {
            end=start+1;
            if (!common[start]) continue;
            while (end<value_width && common[end]) ++end;
            if (end-start>shared.bytes)
                shared={uint16_t(start),uint16_t(end-start)};
        }
        if (shared.bytes && (rows-1)*shared.bytes>sizeof(SharedValue))
            value_template={first+shared.offset,shared.bytes};
        else
            shared={};
    }
    std::vector<uint16_t> lengths;
    lengths.reserve(rows);
    image.data.reserve(raw.size());
    for (size_t i=0;i<rows;++i) {
        const auto row=raw.substr(positions[i],positions[i+1]-positions[i]);
        const auto key=load<uint16_t>(row.data()),value=load<uint16_t>(row.data()+2);
        if (row.size()!=base_prefix_frame::record_bytes(key,value) ||
            !row.substr(8,key).starts_with(prefix))
            return {};
        image.data.insert(image.data.end(),row.begin()+4,row.begin()+8);
        if (mixed) append(image.data,value);
        const auto split=row.begin()+8+key+shared.offset;
        image.data.insert(image.data.end(),row.begin()+8+prefix.size(),split);
        image.data.insert(image.data.end(),split+shared.bytes,row.begin()+8+key+value);
        lengths.push_back(4+(mixed?2:0)+key-prefix.size()+value-shared.bytes);
    }

    const auto [lo,hi]=std::minmax_element(lengths.begin(),lengths.end());
    const auto width=unsigned(std::bit_width(unsigned(*hi-*lo)));
    const Header header{uint16_t(rows),value_width,*lo,uint8_t(width),
                        uint8_t(shared.bytes?SharedValueInterval:0)};
    append(image.context,uint16_t(prefix.size()));
    image.context.insert(image.context.end(),prefix.begin(),prefix.end());
    append(image.context,header);
    if (shared.bytes) {
        append(image.context,shared);
        image.context.insert(image.context.end(),value_template.begin(),value_template.end());
    }
    unsigned offset=0;
    for (size_t i=0;i<rows;i+=RanksPerGroup) {
        append(image.context,uint16_t(offset));
        std::array<uint32_t,16> masks{};
        for (unsigned j=0;j<RanksPerGroup && i+j<rows;++j) {
            const auto n=lengths[i+j];
            offset+=n;
            for (unsigned k=0;k<width;++k)
                masks[k]|=uint32_t((n-header.minimum)>>k&1u)<<j;
        }
        for (unsigned k=0;k<width;++k)
            append(image.context,masks[k]);
    }
    if (offset!=image.data.size()) return {};
    return image;
}

inline bool restore(const Directory& dir,std::string_view input,unsigned lo,unsigned hi,
                    std::span<char> output) {
    if (lo>=hi || hi>dir.header.records)
        return false;
    size_t read=0,written=0;
    const bool mixed=dir.header.value_bytes==MixedValues;
    const unsigned header=mixed?6:4;
    for (unsigned rank=lo;rank<hi;++rank) {
        const auto encoded=dir.length(rank);
        if (encoded<header || encoded>input.size()-read)
            return false;
        const auto* src=input.data()+read;
        const auto value=mixed?load<uint16_t>(src+4):dir.header.value_bytes;
        const auto shared=dir.shared_value.size();
        if (shared>value || dir.shared_offset>value-shared || encoded<header+value-shared)
            return false;
        const auto payload=encoded-header;
        const auto full_key=dir.prefix.size()+payload-(value-shared);
        if (full_key>UINT16_MAX)
            return false;
        const auto key=uint16_t(full_key);
        const auto wire=base_prefix_frame::record_bytes(key,value);
        if (wire>output.size()-written)
            return false;
        auto* out=output.data()+written;
        std::memcpy(out,&key,2);
        std::memcpy(out+2,&value,2);
        std::memcpy(out+4,src,4);
        if (!dir.prefix.empty()) std::memcpy(out+8,dir.prefix.data(),dir.prefix.size());
        auto* suffix=out+8+dir.prefix.size();
        if (shared) {
            const size_t split=key-dir.prefix.size()+dir.shared_offset;
            std::memcpy(suffix,src+header,split);
            std::memcpy(suffix+split,dir.shared_value.data(),shared);
            std::memcpy(suffix+split+shared,src+header+split,payload-split);
        } else {
            std::memcpy(suffix,src+header,payload);
        }
        std::memset(out+8+key+value,0,wire-8-key-value);
        read+=encoded;
        written+=wire;
    }
    return read==input.size() && written==output.size();
}

}  // namespace index_bench::base_rank_record
