#pragma once
#include "range_entry_route.h"
#include <functional>
namespace index_bench::range_entry {
// All writers changing a node's range set use this path. Ordinary leaf-token
// replacement uses the node Header lock. Addresses are not reused.
inline task<std::optional<ChildSlot>> rewrite_node(
 Io&io,ChildSlot parent,size_t parent_index,ChildSlot old,
 std::function<bool(Node&)> edit,std::function<art8::Address(size_t)> allocate){
 auto ph=co_await lock(io,parent);if(!ph)co_return std::nullopt;
 auto actual=co_await tree_group::read_word(io,token_address(parent,parent_index),Purpose::Upper);
 if(actual!=old.raw){co_await unlock(io,parent,*ph);co_return std::nullopt;}
 auto held=co_await lock(io,old);
 if(!held){co_await unlock(io,parent,*ph);co_return std::nullopt;}
 // Snapshot AFTER taking the old node lock, preserving completed leaf updates.
 std::vector<uint8_t>w(bytes(token_capacity(old)));
 co_await io.read(art8::remote(old.address()),w.data(),w.size(),Purpose::Upper);
 co_await freeze_mutable_slots(io,old,w,*held);
 auto free=*held;free.flags&=uint8_t(~2);std::memcpy(w.data(),&free,8);
 Node next=Node::decode(w);
 if(!edit(next)){co_await thaw_mutable_slots(io,old,w,*held);co_await unlock(io,old,*held);co_await unlock(io,parent,*ph);co_return std::nullopt;}
 size_t cap=minimum_capacity();while(cap<next.entries.size())cap*=2;
 auto wire=next.encode(cap);auto addr=allocate(wire.size());auto fresh=range_entry::with_label(internal(addr,cap,slot_cas_token(old)),old.label());
 co_await io.write(art8::remote(addr),wire.data(),wire.size(),Purpose::Upper);
 auto invalid=*held;invalid.flags=0;auto locked_word=std::bit_cast<uint64_t>(*held);
 art8::check((co_await io.cas(art8::remote(old.address()),locked_word,std::bit_cast<uint64_t>(invalid),Purpose::Upper))==locked_word,"retire old range node");
 art8::check((co_await io.cas(token_address(parent,parent_index),old.raw,fresh.raw,Purpose::Upper))==old.raw,"publish range node");
 ++io.stats.upper_retired_nodes;io.stats.upper_retired_bytes+=bytes(token_capacity(old));
 if(cap>token_capacity(old)){auto from=std::countr_zero(token_capacity(old))-2,to=std::countr_zero(cap)-2;++io.stats.upper_growth[from*8+to];}
 co_await unlock(io,parent,*ph);co_return fresh;
}
inline bool split_entry(Node&n,size_t index,ChildSlot expected,const std::vector<Entry>&parts){
 auto logical=n.logical_slot(index);if(!logical||n.entries[*logical].token.raw!=expected.raw)return false;index=*logical;
 auto old=n.entries[index].bounds;
 if(parts.empty()||parts.front().bounds.low!=old.low||parts.back().bounds.high!=old.high)return false;
 for(size_t i=1;i<parts.size();++i)if(parts[i-1].bounds.high+1!=parts[i].bounds.low)return false;
 n.entries.erase(n.entries.begin()+index);n.entries.insert(n.entries.begin()+index,parts.begin(),parts.end());return true;
}
inline bool insert_gap(Node&n,Entry e){
 auto it=std::lower_bound(n.entries.begin(),n.entries.end(),e.bounds.low,[](auto&a,auto low){return a.bounds.low<low;});
 if((it!=n.entries.end()&&it->bounds.low<=e.bounds.high)||(it!=n.entries.begin()&&(it-1)->bounds.high>=e.bounds.low))return false;
 n.entries.insert(it,e);return true;
}
}
