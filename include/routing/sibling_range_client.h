#pragma once
#include "sibling_range.h"
#include "extent/direct_meta_cache.h"
namespace index_bench::tree_extent::sibling_range {
// Client-side view over the real low/high-fence wire. Lifetime is pinned by meta.
// Does not derive full owner from a single alias label.
class ReadView {
 std::shared_ptr<const TightMetaBlob> meta_;
 Bound low_,high_;
 static Bound copy(std::optional<std::string_view>x){return x?Bound(std::string(*x)):Bound{};}
public:
 ReadView(std::shared_ptr<const TightMetaBlob>meta,std::string_view alias_path,uint32_t expected_gen)
  :meta_(std::move(meta)){
  require(bool(meta_),"range meta absent");
  if(Control::state(meta_->geometry.reserve_control)!=ExtentState::Open||
     (expected_gen&&meta_->generation!=expected_gen))throw art8::RetryRoute{};
  low_=copy(meta_->bound(meta_->geometry.low_fence));high_=copy(meta_->bound(meta_->geometry.high_fence));
  require(!low_||!high_||*low_<*high_,"range bounds order");
  auto path=art8::decode_domain(alias_path);
  Owner hint{path.prefix,0,256,path.exact,!path.exact};
  auto a=hint.lower(),b=hint.upper();
  // Every key admitted by this alias must belong to the decoded owner.
  if((low_&&(!a||*a<*low_))||(high_&&(!b||*b>*high_)))throw art8::RetryRoute{};
 }
 bool contains(std::string_view key)const{return (!low_||key>=*low_)&&(!high_||key<*high_);}
 Bound after()const{return high_;}
 std::optional<size_t> first_group(std::string_view query)const{
  if(high_&&query>=*high_)return {};
  if(low_&&query<*low_)query=*low_;
  return meta_->predecessor(query);
 }
 void validate_payload(std::span<const Record>rows)const{
  for(size_t i=0;i<rows.size();++i)require(contains(rows[i].key)&&(!i||rows[i-1].key<rows[i].key),"range payload outside owner/order");
 }
};
}
