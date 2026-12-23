#pragma once
#include "prefix_hash.h"
#include <map>
#include <vector>

namespace index_bench::prefix_hash {
// Controlled routing/space experiments, not a replacement production cache.
class RouteVariants {
public:
  enum class Kind { AllLeft, AllLeftBinary, AllSuccessor, BranchFull, Stride8, Boundary4, Boundary8, Boundary16 };
  static const char *name(Kind k) {
    switch (k) {
    case Kind::AllLeft:return "all-left";
    case Kind::AllLeftBinary:return "all-left-binary";
    case Kind::AllSuccessor:return "all-successor";
    case Kind::BranchFull:return "branch-full-left";
    case Kind::Stride8:return "stride8-full-left";
    case Kind::Boundary4:return "boundary4";
    case Kind::Boundary8:return "boundary8";
    case Kind::Boundary16:return "boundary16";
    }
    throw std::logic_error("unknown routing kind");
  }
private:
  struct Node { uint32_t lo=0, hi=0, begin=0, count=0; };
  struct Boundary { uint32_t offset, begin, length; };
  CountingResource memory_;
  Kind kind_;
  // Left-only variants use 4B payload, not the larger successor Node.
  std::pmr::unordered_map<std::pmr::string,uint32_t,Hash,Equal> left_{&memory_};
  std::pmr::unordered_map<std::pmr::string,Node,Hash,Equal> ordered_{&memory_};
  std::pmr::vector<uint8_t> children_{&memory_};
  std::pmr::vector<char> boundary_keys_{&memory_};
  std::pmr::vector<Boundary> boundaries_{&memory_};
  std::pmr::vector<uint32_t> probe_lengths_{&memory_};
  uint32_t base_begin_=0, end_=0;
  size_t max_length_=0, prefix_bytes_=0;
  bool is_boundary() const {
    return kind_==Kind::Boundary4 || kind_==Kind::Boundary8 || kind_==Kind::Boundary16;
  }
  static size_t lcp(std::string_view a,std::string_view b) {
    size_t i=0;while(i<std::min(a.size(),b.size()) && a[i]==b[i]) ++i;return i;
  }
  void add_left(std::string_view p,uint32_t off) {
    auto [it,inserted]=left_.emplace(std::pmr::string(p,&memory_),off);
    if(inserted) prefix_bytes_+=p.size();
    else it->second=std::min(it->second,off);
  }
public:
  RouteVariants(std::span<const Input> input,uint32_t end,Kind kind)
      :kind_(kind),base_begin_(input.empty()?end:input.front().offset),end_(end) {
    for(size_t i=0;i<input.size();++i) {
      if(input[i].offset>=end || (i && (!(input[i-1].key<input[i].key) || input[i-1].offset>=input[i].offset)))
        throw std::invalid_argument("routing requires sorted unique keys and valid offsets");
      max_length_=std::max(max_length_,input[i].key.size());
    }
    if(is_boundary()) {
      size_t stride=kind==Kind::Boundary4?4:kind==Kind::Boundary8?8:16;
      for(size_t i=stride;i<input.size();i+=stride) {
        // left < separator <= right, including left being a prefix of right.
        auto separator=input[i].key.substr(0,lcp(input[i-1].key,input[i].key)+1);
        boundaries_.push_back({input[i].offset,uint32_t(boundary_keys_.size()),uint32_t(separator.size())});
        boundary_keys_.insert(boundary_keys_.end(),separator.begin(),separator.end());
        prefix_bytes_+=separator.size();
      }
      return;
    }
    if(kind==Kind::AllSuccessor) {
      ordered_.emplace(std::pmr::string(&memory_),Node{base_begin_,end_,0,0});
      for(size_t i=0;i<input.size();++i) {
        auto [key,offset]=input[i];uint32_t next=i+1<input.size()?input[i+1].offset:end_;
        for(size_t len=1;len<=key.size();++len) {
          auto p=key.substr(0,len);auto it=ordered_.find(p);
          if(it==ordered_.end()) {
            ordered_.emplace(std::pmr::string(p,&memory_),Node{offset,next,0,0});
            prefix_bytes_+=len;
          } else it->second.hi=next;
        }
      }
      // Store sorted outgoing bytes once per actual tree edge. All offsets
      // still come from the same prefix map; there is no per-record key pool.
      for(const auto &[p,n]:ordered_) if(!p.empty())
        ++ordered_.find(std::string_view(p).substr(0,p.size()-1))->second.count;
      uint32_t total=0;
      for(auto &[p,n]:ordered_) {total+=n.count;n.begin=total;}
      children_.resize(total);
      for(const auto &[p,n]:ordered_) if(!p.empty()) {
        auto &parent=ordered_.find(std::string_view(p).substr(0,p.size()-1))->second;
        children_[--parent.begin]=uint8_t(p.back());
      }
      for(const auto &[p,n]:ordered_)
        std::sort(children_.begin()+n.begin,children_.begin()+n.begin+n.count);
      return;
    }
    add_left({},base_begin_);
    if(kind==Kind::BranchFull) {
      // Lower endpoints of an adjacent-key LCP must include ALL earlier keys
      // with that prefix, not just the left record of the adjacent pair.
      // A sorted temporary map propagates the first occurrence during build.
      std::map<std::string,uint32_t> selected;
      for(size_t i=0;i<input.size();++i) {
        selected.emplace(std::string(input[i].key),0);
        if(i) selected.emplace(std::string(input[i].key.substr(0,lcp(input[i-1].key,input[i].key))),0);
      }
      for(auto &[p,off]:selected) {
        auto it=std::lower_bound(input.begin(),input.end(),std::string_view(p),
          [](const Input &x,std::string_view q){return x.key<q;});
        add_left(p,it==input.end()?end_:it->offset);
      }
    } else for(auto [key,offset]:input) {
      for(size_t len=1;len<=key.size();++len) {
        if(kind==Kind::Stride8 && len%8!=0 && len!=key.size()) continue;
        auto p=key.substr(0,len);
        if(left_.find(p)==left_.end()) add_left(p,offset);
      }
    }
    if(kind==Kind::BranchFull || kind==Kind::Stride8) {
      std::map<uint32_t,bool> lengths;
      for(const auto &[key,off]:left_) lengths.emplace(key.size(),true);
      probe_lengths_.reserve(lengths.size());
      for(const auto &[len,unused]:lengths) probe_lengths_.push_back(len);
    }
  }
  Anchor route(std::string_view q) const {
    if(is_boundary()) {
      size_t lo=0,hi=boundaries_.size(),probes=0;
      while(lo<hi) {
        size_t mid=(lo+hi)/2; const auto &b=boundaries_[mid]; ++probes;
        std::string_view s(boundary_keys_.data()+b.begin,b.length);
        if(s<=q)lo=mid+1;else hi=mid;
      }
      return {lo?boundaries_[lo-1].offset:base_begin_,0,probes};
    }
    if(kind_==Kind::AllSuccessor) {
      size_t lo=0,hi=std::min(q.size(),max_length_)+1,probes=1;
      auto best=ordered_.find(std::string_view{});
      while(lo+1<hi) {
        size_t mid=(lo+hi)/2;++probes;auto it=ordered_.find(q.substr(0,mid));
        if(it!=ordered_.end()) {lo=mid;best=it;} else hi=mid;
      }
      const auto &n=best->second;
      if(lo==q.size())return {n.lo,lo,probes};
      auto first=children_.begin()+n.begin,last=first+n.count;
      auto successor=std::upper_bound(first,last,uint8_t(q[lo]));
      if(successor==last)return {n.hi,lo,probes};
      std::string p(q.substr(0,lo));p+=char(*successor);++probes;
      auto it=ordered_.find(std::string_view(p));
      if(it==ordered_.end())throw std::logic_error("missing stored child");
      return {it->second.lo,lo,probes};
    }
    if(kind_==Kind::AllLeftBinary) {
      size_t lo=0,hi=std::min(q.size(),max_length_)+1,probes=1;
      uint32_t off=base_begin_;
      while(lo+1<hi) {
        size_t mid=(lo+hi)/2;++probes;auto it=left_.find(q.substr(0,mid));
        if(it!=left_.end()) {lo=mid;off=it->second;} else hi=mid;
      }
      return {off,lo,probes};
    }
    if(kind_==Kind::BranchFull || kind_==Kind::Stride8) {
      size_t probes=0;
      auto it=std::upper_bound(probe_lengths_.begin(),probe_lengths_.end(),q.size());
      while(it!=probe_lengths_.begin()) {
        size_t len=*--it;++probes;
        auto entry=left_.find(q.substr(0,len));
        if(entry!=left_.end())return {entry->second,len,probes};
      }
      throw std::logic_error("missing scheduled root");
    }
    size_t probes=0,len=std::min(q.size(),max_length_);
    for(;;) {
      ++probes;auto it=left_.find(q.substr(0,len));
      if(it!=left_.end())return {it->second,len,probes};
      if(!len)throw std::logic_error("missing root");--len;
    }
  }
  size_t entries() const {return is_boundary()?boundaries_.size():kind_==Kind::AllSuccessor?ordered_.size():left_.size();}
  size_t prefix_bytes() const {return prefix_bytes_;}
  size_t resident_requested_bytes() const {return sizeof(*this)+memory_.live;}
  size_t build_peak_requested_bytes() const {return sizeof(*this)+memory_.peak;}
};
} // namespace index_bench::prefix_hash
