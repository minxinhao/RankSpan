#pragma once
// Frozen-Base routing experiments. Serialized metadata returns a CERTIFIED
// inclusive rank interval and its two byte boundaries, not an unchecked hint.
#include "prefix_hash.h"
#include <cstring>
#include <limits>
#include <vector>

namespace index_bench::base_route {
using prefix_hash::Input;
enum class Kind : uint8_t { Fixed8Raw=1, Fixed8Lcp, Adaptive8, Byte1024,
                           Project3, Project7, Affine7, Budget1024,
                           Affine7Stride, Affine8ZeroStride, Budget1024V2 };
inline const char *name(Kind k) {
  switch(k) {
  case Kind::Fixed8Raw:return "packed8-raw";case Kind::Fixed8Lcp:return "packed8-lcp";
  case Kind::Adaptive8:return "adaptive8";case Kind::Byte1024:return "byte1024";
  case Kind::Project3:return "project3";case Kind::Project7:return "project7";
  case Kind::Affine7:return "affine7";case Kind::Budget1024:return "budget1024";
  case Kind::Affine7Stride:return "affine7-stride";
  case Kind::Affine8ZeroStride:return "affine8-zero-stride";
  case Kind::Budget1024V2:return "budget1024-v2";
  } throw std::logic_error("unknown Base route");
}
struct Range { uint32_t lo,hi,byte_lo,byte_hi; size_t probes; };
class Packed {
  static constexpr size_t H=32;
  static constexpr uint32_t Magic=0x31545242;
  std::vector<uint8_t> blob_;
  template<class T> T get(size_t p) const {T x;std::memcpy(&x,blob_.data()+p,sizeof(x));return x;}
  template<class T> void put(size_t p,T x) {std::memcpy(blob_.data()+p,&x,sizeof(x));}
  static size_t lcp(std::string_view a,std::string_view b) {
    size_t n=0;while(n<std::min(a.size(),b.size())&&a[n]==b[n])++n;return n;
  }
  static uint64_t project(std::string_view s,size_t width) {
    // 0=EOS, byte values become 1..256. Fixed-width 9-bit symbols preserve
    // lexicographic order including embedded zero bytes and short strings.
    uint64_t code=0;
    for(size_t i=0;i<width;++i)code=(code<<9)|(i<s.size()?uint64_t(uint8_t(s[i]))+1:0);
    return code;
  }
  static uint64_t project8zero(std::string_view s) {
    // Non-strictly monotone: EOS and zero bytes may collide. The entire
    // collision class remains in the certified interval, so no EOS bit is
    // required by this weaker interface. Never use this as equality proof.
    uint64_t code=0;for(size_t i=0;i<8;++i)code=(code<<8)|(i<s.size()?uint8_t(s[i]):0);return code;
  }
  static bool affine(Kind k) {return k==Kind::Affine7||k==Kind::Affine7Stride||k==Kind::Affine8ZeroStride;}
  static uint32_t predict(uint64_t z,uint64_t min,uint64_t max,uint32_t n) {
    if(n<=1||max==min||z<=min)return 0;if(z>=max)return n-1;
    return uint32_t((__uint128_t(z-min)*(n-1))/(max-min));
  }
  uint32_t n() const {return get<uint16_t>(8);}
  uint32_t count() const {return get<uint16_t>(10);}
  uint32_t begin() const {return get<uint16_t>(16);}
  uint32_t end() const {return get<uint16_t>(18);}
  size_t table() const {return H+get<uint16_t>(12);}
  size_t stride() const {return get<uint16_t>(14);}
  bool uniform() const {return kind()==Kind::Fixed8Raw||kind()==Kind::Fixed8Lcp;}
  bool boundaries() const {return uint8_t(kind())<=uint8_t(Kind::Byte1024);}
  uint32_t boundary_rank(size_t i) const {return uniform()?uint32_t((i+1)*8):get<uint16_t>(table()+i*stride()+6);}
  uint32_t boundary_offset(size_t i) const {return get<uint16_t>(table()+i*stride()+4);}
  std::string_view boundary_key(size_t i) const {
    size_t p=table()+i*stride(),pool=table()+count()*stride();
    return {reinterpret_cast<const char*>(blob_.data()+pool+get<uint16_t>(p)),get<uint16_t>(p+2)};
  }
  Range exact(uint32_t r,uint32_t off,size_t probes=0) const {return {r,r,off,off,probes};}
  uint32_t sample_offset(uint32_t rank) const {
    if(get<uint16_t>(26))return begin()+rank*get<uint16_t>(26);
    size_t i=rank==n()?count()-1:rank/4;
    return get<uint16_t>(table()+16+i*2);
  }
  Range affine_range(uint32_t p,size_t probes) const {
    uint32_t low=p>get<uint16_t>(22)?p-get<uint16_t>(22):0;
    uint32_t high=std::min(n(),p+get<uint16_t>(24));
    if(!get<uint16_t>(26)){low=low/4*4;high=std::min(n(),(high+3)/4*4);}
    return {low,high,sample_offset(low),sample_offset(high),probes};
  }
  void init(Kind k,uint32_t records,uint32_t cnt,uint32_t first,uint32_t last,
            std::string_view common,uint16_t desc,size_t size) {
    if(records>65535||cnt>65535||first>last||last>65535||common.size()>65535)
      throw std::invalid_argument("16-bit Base route geometry");
    blob_.assign(size,0);put<uint32_t>(0,Magic);blob_[4]=1;blob_[5]=uint8_t(k);
    put<uint16_t>(6,H);put<uint16_t>(8,records);put<uint16_t>(10,cnt);
    put<uint16_t>(12,common.size());put<uint16_t>(14,desc);
    put<uint16_t>(16,first);put<uint16_t>(18,last);put<uint32_t>(28,size);
    if(!common.empty())std::memcpy(blob_.data()+H,common.data(),common.size());
  }
public:
  Packed(std::span<const Input> input,uint32_t last,Kind k) {
    const size_t N=input.size();const uint32_t first=N?input.front().offset:last;
    if(N>65535||last>65535)throw std::invalid_argument("Base too large for packed experiment");
    for(size_t i=0;i<N;++i) {
      auto next=i+1<N?input[i+1].offset:last;
      if(input[i].offset>=next||input[i].key.size()>next-input[i].offset||
          (i&&!(input[i-1].key<input[i].key)))throw std::invalid_argument("invalid ordered Base input");
    }
    if(k==Kind::Budget1024||k==Kind::Budget1024V2) {
      size_t cap=1024;
      for(size_t i=0;i<N;++i)cap=std::max(cap,size_t((i+1<N?input[i+1].offset:last)-input[i].offset));
      std::vector<Kind> candidates={Kind::Byte1024,Kind::Fixed8Lcp,Kind::Adaptive8,Kind::Project3,Kind::Project7,Kind::Affine7};
      if(k==Kind::Budget1024V2){candidates.push_back(Kind::Affine7Stride);candidates.push_back(Kind::Affine8ZeroStride);}
      for(auto candidate:candidates) {
        Packed p(input,last,candidate);
        if(p.max_window_bytes()<=cap && (blob_.empty()||p.serialized_bytes()<blob_.size()))blob_=std::move(p.blob_);
      }
      if(blob_.empty())throw std::logic_error("budget fallback missing");return;
    }
    std::string_view common;
    if(N>1&&k!=Kind::Fixed8Raw)common=input[0].key.substr(0,lcp(input.front().key,input.back().key));
    if(uint8_t(k)<=uint8_t(Kind::Byte1024)) {
      std::vector<size_t> cuts;
      if(k==Kind::Fixed8Raw||k==Kind::Fixed8Lcp) {
        for(size_t i=8;i<N;i+=8)cuts.push_back(i);
      } else if(N) {
        // Query-independent DP: pay separator suffix + actual descriptor bytes,
        // under a rank-span or byte-span constraint. No sampled queries used.
        const uint64_t inf=std::numeric_limits<uint64_t>::max()/4;
        std::vector<uint64_t> dp(N+1,inf);std::vector<size_t> prev(N+1);
        dp[0]=0;
        for(size_t j=1;j<=N;++j)for(size_t i=j;i-->0;) {
          auto a=input[i].offset,b=j<N?input[j].offset:last;
          if(k==Kind::Adaptive8&&j-i>8)break;
          if(k==Kind::Byte1024&&b-a>1024&&j-i>1)break;
          size_t cost=i?8+lcp(input[i-1].key,input[i].key)+1-common.size():0;
          if(dp[i]+cost<dp[j]){dp[j]=dp[i]+cost;prev[j]=i;}
        }
        for(size_t p=N;prev[p];p=prev[p])cuts.push_back(prev[p]);
        std::reverse(cuts.begin(),cuts.end());
      }
      if(cuts.empty())common={}; // No separator comparison needs a prefix.
      size_t width=(k==Kind::Fixed8Raw||k==Kind::Fixed8Lcp)?6:8;
      size_t pool=0;for(auto i:cuts)pool+=lcp(input[i-1].key,input[i].key)+1-common.size();
      if(pool>65535)throw std::invalid_argument("separator pool width");
      init(k,N,cuts.size(),first,last,common,width,H+common.size()+width*cuts.size()+pool);
      put<uint16_t>(20,k==Kind::Byte1024?1024:8);
      size_t cursor=0;
      for(size_t j=0;j<cuts.size();++j) {
        auto i=cuts[j];auto s=input[i].key.substr(common.size(),lcp(input[i-1].key,input[i].key)+1-common.size());
        size_t p=table()+j*width;put<uint16_t>(p,cursor);put<uint16_t>(p+2,s.size());
        put<uint16_t>(p+4,input[i].offset);if(width==8)put<uint16_t>(p+6,i);
        std::memcpy(blob_.data()+table()+width*cuts.size()+cursor,s.data(),s.size());cursor+=s.size();
      }
      return;
    }
    struct Bucket {uint64_t code;uint32_t rank,offset,after;};
    std::vector<Bucket> bs;size_t chars=k==Kind::Project3?3:7;
    for(size_t i=0;i<N;++i) {
      auto suffix=input[i].key.substr(common.size());
      uint64_t z=k==Kind::Affine8ZeroStride?project8zero(suffix):project(suffix,chars);
      if(bs.empty()||bs.back().code!=z)bs.push_back({z,uint32_t(i),input[i].offset,uint32_t(i+1)});
      else bs.back().after=i+1;
    }
    if(!affine(k)) {
      size_t w=k==Kind::Project3?4:8;init(k,N,bs.size(),first,last,common,w+4,H+common.size()+(w+4)*bs.size());
      put<uint16_t>(20,chars);
      for(size_t i=0;i<bs.size();++i) {
        size_t p=table()+i*(w+4);if(w==4)put<uint32_t>(p,bs[i].code);else put<uint64_t>(p,bs[i].code);
        put<uint16_t>(p+w,bs[i].offset);put<uint16_t>(p+w+2,bs[i].rank);
      }
      return;
    }
    uint64_t min=bs.empty()?0:bs.front().code,max=bs.empty()?0:bs.back().code;
    uint32_t below=0,above=0;
    auto certify=[&](uint64_t z,uint32_t lo,uint32_t hi) {
      auto p=predict(z,min,max,N);if(p>lo)below=std::max(below,p-lo);if(hi>p)above=std::max(above,hi-p);
    };
    for(size_t i=0;i<bs.size();++i) {
      certify(bs[i].code,bs[i].rank,bs[i].after);
      // Every missing-code interval has constant true rank; a monotone model's
      // worst errors occur at its endpoints. Certify BOTH sides of every gap.
      if(i&&bs[i].code-bs[i-1].code>1) {
        certify(bs[i-1].code+1,bs[i].rank,bs[i].rank);
        certify(bs[i].code-1,bs[i].rank,bs[i].rank);
      }
    }
    uint32_t record_stride=0;
    if(k!=Kind::Affine7 && N) {
      record_stride=(N>1?input[1].offset:last)-first;
      for(size_t i=0;i<N;++i)if((i+1<N?input[i+1].offset:last)-input[i].offset!=record_stride){record_stride=0;break;}
    }
    std::vector<uint16_t> offsets;
    if(!record_stride){for(size_t i=0;i<N;i+=4)offsets.push_back(input[i].offset);offsets.push_back(last);}
    init(k,N,offsets.size(),first,last,common,2,H+common.size()+16+2*offsets.size());
    put<uint16_t>(20,4);put<uint16_t>(22,below);put<uint16_t>(24,above);
    put<uint16_t>(26,record_stride);
    put<uint64_t>(table(),min);put<uint64_t>(table()+8,max);
    for(size_t i=0;i<offsets.size();++i)put<uint16_t>(table()+16+2*i,offsets[i]);
  }
  Kind kind() const {return Kind(blob_[5]);}
  size_t serialized_bytes() const {return blob_.size();}
  size_t resident_requested_bytes() const {return sizeof(*this)+blob_.capacity();}
  const std::vector<uint8_t> &bytes() const {return blob_;}
  explicit Packed(std::vector<uint8_t> bytes):blob_(std::move(bytes)) {
    if(blob_.size()<H||get<uint32_t>(0)!=Magic||blob_[4]!=1||get<uint32_t>(28)!=blob_.size()||
       table()>blob_.size()||begin()>end()||uint8_t(kind())<1||(uint8_t(kind())>7&&!affine(kind())))
      throw std::invalid_argument("invalid packed route image");
    size_t required=table()+count()*stride()+(affine(kind())?16:0);
    if(required>blob_.size())throw std::invalid_argument("truncated packed route image");
  }
  Range route(std::string_view q) const {
    if(!n()||q.empty())return exact(0,begin());
    auto c=std::string_view(reinterpret_cast<const char*>(blob_.data()+H),get<uint16_t>(12));
    size_t lim=std::min(c.size(),q.size());int cmp=lim?std::memcmp(c.data(),q.data(),lim):0;
    if(cmp>0||(!cmp&&q.size()<c.size()))return exact(0,begin(),1);
    if(cmp<0)return exact(n(),end(),1);
    q.remove_prefix(c.size());size_t probes=c.empty()?0:1;
    if(boundaries()) {
      size_t lo=0,hi=count();while(lo<hi){size_t mid=(lo+hi)/2;++probes;if(boundary_key(mid)<=q)lo=mid+1;else hi=mid;}
      return {lo?boundary_rank(lo-1):0,lo<count()?boundary_rank(lo):n(),
              lo?boundary_offset(lo-1):begin(),lo<count()?boundary_offset(lo):end(),probes};
    }
    uint64_t z=kind()==Kind::Affine8ZeroStride?project8zero(q):project(q,kind()==Kind::Project3?3:7);
    if(affine(kind())) {
      auto min=get<uint64_t>(table()),max=get<uint64_t>(table()+8);++probes;
      if(z<min)return exact(0,begin(),probes);if(z>max)return exact(n(),end(),probes);
      return affine_range(predict(z,min,max,n()),probes);
    }
    size_t w=stride()-4;
    auto code=[&](size_t i)->uint64_t{return w==4?get<uint32_t>(table()+i*stride()):get<uint64_t>(table()+i*stride());};
    auto rank=[&](size_t i){return i<count()?uint32_t(get<uint16_t>(table()+i*stride()+w+2)):n();};
    auto pos=[&](size_t i){return i<count()?uint32_t(get<uint16_t>(table()+i*stride()+w)):end();};
    size_t lo=0,hi=count();while(lo<hi){size_t mid=(lo+hi)/2;++probes;if(code(mid)<z)lo=mid+1;else hi=mid;}
    if(lo==count()||code(lo)!=z)return exact(rank(lo),pos(lo),probes);
    return {rank(lo),rank(lo+1),pos(lo),pos(lo+1),probes};
  }
  // Count-planned conservative byte endpoint: first stored boundary at/after
  // an upper rank. No complete per-record offset array is retained.
  uint32_t cover(uint32_t rank) const {
    if(!rank)return begin();if(rank>=n())return end();
    if(affine(kind()))return sample_offset(get<uint16_t>(26)?rank:std::min(n(),(rank+3)/4*4));
    size_t lo=0,hi=count();
    auto r=[&](size_t i){return boundaries()?boundary_rank(i):uint32_t(get<uint16_t>(table()+i*stride()+stride()-2));};
    while(lo<hi){size_t mid=(lo+hi)/2;if(r(mid)<rank)lo=mid+1;else hi=mid;}
    if(lo==count())return end();return boundaries()?boundary_offset(lo):get<uint16_t>(table()+lo*stride()+stride()-4);
  }
  uint32_t max_window_bytes() const {
    uint32_t max=0;
    if(affine(kind())) {for(uint32_t p=0;p<n();++p){auto r=affine_range(p,0);max=std::max(max,r.byte_hi-r.byte_lo);}return max;}
    uint32_t prev=begin();
    for(size_t i=0;i<count();++i) {
      uint32_t off=boundaries()?boundary_offset(i):get<uint16_t>(table()+i*stride()+stride()-4);
      max=std::max(max,off-prev);prev=off;
    }
    return std::max(max,end()-prev);
  }
};
} // namespace index_bench::base_route
