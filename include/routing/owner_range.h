#pragma once
#include "extent/tree_extent_wire.h"
namespace index_bench::tree_extent::sibling_range {
struct Owner {
 std::string prefix;uint16_t lo=0,hi=256;bool exact=false,whole=false;
 static Bound after_prefix(std::string p){while(!p.empty()&&uint8_t(p.back())==255)p.pop_back();if(p.empty())return {};p.back()=char(uint8_t(p.back())+1);return p;}
 Bound lower()const {if(exact||whole)return prefix;return prefix+char(lo);}
 Bound upper()const {if(exact)return prefix+char(0);if(whole||hi==256)return after_prefix(prefix);return prefix+char(hi);}
 bool contains(std::string_view key)const {auto a=lower(),b=upper();return (!a||key>=*a)&&(!b||key<*b);}
 void validate()const{require(exact||whole||(lo<hi&&hi<=256),"sibling range labels");auto a=lower(),b=upper();require(!a||!b||*a<*b,"range order");}
};
inline Owner decode_owner(const Bound&lo,const Bound&hi){
 require(bool(lo),"range lower fence absent");const auto&p=*lo;
 if(hi&&*hi==p+char(0))return Owner{p,0,256,true,false};
 if(hi==Owner::after_prefix(p))return Owner{p,0,256,false,true};
 require(!p.empty(),"range lower empty");
 auto parent=p.substr(0,p.size()-1);uint16_t first=uint8_t(p.back());
 if(hi==Owner::after_prefix(parent))return Owner{parent,first,256,false,false};
 require(hi&&hi->size()==p.size()&&hi->substr(0,parent.size())==parent,"unrepresentable sibling bounds");
 Owner out{parent,first,uint16_t(uint8_t(hi->back())),false,false};out.validate();return out;
}
// Single normalization contract for encoding and recovered Upper contexts.
inline Owner canonical_owner(const Bound&lo,const Bound&hi){return decode_owner(lo,hi);}
inline Owner canonical_owner(const Owner&o){return canonical_owner(o.lower(),o.upper());}
}
