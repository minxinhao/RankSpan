#pragma once
// Semantic compatibility with YCSB 0.17.0 CoreWorkload, Utils,
// ScrambledZipfianGenerator and AcknowledgedCounterGenerator.
// Reference: https://github.com/brianfrankcooper/YCSB/tree/0.17.0
// YCSB is Apache-2.0; this is a C++ adaptation of its published algorithms.
#include <algorithm>
#include <charconv>
#include <cstdlib>
#include <string_view>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <string>
#include <vector>
namespace dmindex::replay::official_ycsb {
inline constexpr const char* reference_version = "YCSB-0.17.0";
// A full research window can contain 100M Scans plus 5% Insert.
inline constexpr uint64_t max_prebound_e_operations = 105'263'158;
inline int64_t hash(uint64_t value) {
  uint64_t h = 0xcbf29ce484222325ULL;
  for (unsigned i=0;i<8;++i) { h ^= value & 255; value >>= 8; h *= 1099511628211ULL; }
  int64_t signed_h; std::memcpy(&signed_h,&h,8);
  // Java Math.abs(Long.MIN_VALUE) remains negative.
  return signed_h < 0 && signed_h != std::numeric_limits<int64_t>::min() ? -signed_h : signed_h;
}
inline std::string key(uint64_t logical_id, unsigned zeropadding=1) {
  char buf[32]; auto result=std::to_chars(buf,buf+sizeof(buf),hash(logical_id));
  if(result.ec!=std::errc{}) throw std::runtime_error("YCSB key conversion");
  std::string out="user"; const auto len=size_t(result.ptr-buf);
  if(zeropadding>len)out.append(zeropadding-len,'0');out.append(buf,len);return out;
}
// The Java constructor is (min=0,max=10^10), inclusive, using its published zeta.
inline uint64_t zipf_rank(double u) {
  if(!(u>=0.0&&u<1.0))throw std::invalid_argument("YCSB uniform variate");
  constexpr double theta=.99, zetan=26.46902820178302, items=10000000001.0;
  static const double alpha=1.0/(1.0-theta);
  static const double zeta2=1.0+std::pow(.5,theta);
  static const double eta=(1.0-std::pow(2.0/items,1.0-theta))/(1.0-zeta2/zetan);
  const double uz=u*zetan;if(uz<1.0)return 0;if(uz<zeta2)return 1;
  return uint64_t(items*std::pow(eta*u-eta+1.0,alpha));
}
inline uint64_t predicted_items(uint64_t records,uint64_t operations,double inserts=.05) {
  // CoreWorkload uses an int cast (truncate) and an inclusive upper endpoint.
  const auto extra=uint64_t(double(operations)*inserts*2.0);
  if(records>uint64_t(std::numeric_limits<int32_t>::max())||extra>uint64_t(std::numeric_limits<int32_t>::max())-records-1)
    throw std::invalid_argument("official YCSB supported key universe");
  return records+extra+1;
}
inline uint64_t scrambled_candidate(double u,uint64_t item_count) {
  if(!item_count)throw std::invalid_argument("YCSB empty key universe");
  auto h=hash(zipf_rank(u));
  if(h<0)throw std::runtime_error("Java FNV MIN_VALUE edge produced a negative request");
  return uint64_t(h)%item_count;
}
inline uint64_t scan_start(uint64_t seed, uint64_t limit, uint64_t universe) {
  for (;;) {
    uint64_t bits = (seed += 0x9e3779b97f4a7c15ULL);
    bits = (bits ^ (bits >> 30)) * 0xbf58476d1ce4e5b9ULL;
    bits = (bits ^ (bits >> 27)) * 0x94d049bb133111ebULL;
    const auto id = scrambled_candidate(((bits ^ (bits >> 31)) >> 11) * 0x1.0p-53, universe);
    if (id < limit)
      return id;
  }
}
inline bool dataintegrity_enabled() {
  static const bool enabled=[] {
    const char* mode=std::getenv("DMINDEX_REPLAY_VALUE_MODE");
    if (!mode)
      return false;
    if (std::string_view(mode)!="dataintegrity-zero")
      throw std::invalid_argument("Unsupported trace Value mode");
    return true;
  }();
  return enabled;
}
inline void fill_dataintegrity_value(char* value, size_t width, std::string_view key) {
  constexpr std::string_view field=":field0";
  const auto key_bytes=std::min(width,key.size());
  const auto field_bytes=std::min(width-key_bytes,field.size());
  if (key_bytes)
    std::memcpy(value,key.data(),key_bytes);
  if (field_bytes)
    std::memcpy(value+key_bytes,field.data(),field_bytes);
  if (width>key_bytes+field_bytes)
    std::memset(value+key_bytes+field_bytes,0,width-key_bytes-field_bytes);
}
// Acknowledged prefix, not a reservation/highest-seen watermark. Used by the
// small semantic gate and offline reference schedule; replay must supply actual
// completed Insert acknowledgements, never generation-time inserted_count.
class AcknowledgedCounter {
 public:
  explicit AcknowledgedCounter(uint64_t record_count,size_t window=1u<<20)
      : next_(record_count),limit_(record_count-1),window_(window,false) {
    if(!record_count||!window||(window&(window-1)))throw std::invalid_argument("ack counter shape");
  }
  uint64_t reserve(){std::lock_guard<std::mutex>g(lock_);return next_++;}
  uint64_t last()const{std::lock_guard<std::mutex>g(lock_);return limit_;}
  void acknowledge(uint64_t id){
    std::lock_guard<std::mutex>g(lock_);
    if(id<=limit_||id>=next_||id-limit_>window_.size())throw std::runtime_error("ack outside pending window");
    auto slot=id&(window_.size()-1);if(window_[slot])throw std::runtime_error("duplicate ack");window_[slot]=true;
    while(window_[(limit_+1)&(window_.size()-1)]){window_[(limit_+1)&(window_.size()-1)]=false;++limit_;}
  }
 private:
  mutable std::mutex lock_;uint64_t next_,limit_;std::vector<bool>window_;
};
}
