#include "extent/art_ra_reader.h"
#include "delta/bi_delta_live.h"
#include "delta/bi_delta_replica.h"

#include <array>
#include <iostream>

namespace ra = index_bench::art_ra;
using index_bench::art8::check;

static void test_side_tags(bool overflow, unsigned width=8, unsigned key_bytes=6) {
  namespace dual=ra::bi_delta;
  const std::string key(key_bytes,'a');
  const ra::Record records[]={{key,std::string(width,'0')},
                              {key,std::string(width,'1')},
                              {"z",std::string(overflow?1200:width,'2')}};
  const std::array<unsigned,3> codes{100,100,410};
  const std::array<bool,3> sides{true,false,true};
  std::array<ra::Bytes,3> slots;
  std::array<ra::LengthDsEntry,3> tags;
  for (unsigned i=0;i<slots.size();++i) {
    auto& slot=slots[i];
    ra::append_record(slot,records[i]);
    slot.resize(marked_delta_slot_bytes(slot.size()),0);
    tags[i]=ra::LengthDsEntry::make_side(slot.size(),codes[i],sides[i],true);
    check(tags[i].published(true) && tags[i].code()==codes[i] &&
          tags[i].right()==sides[i] && (tags[i].raw&ra::LengthDsEntry::NewKeyBit),
          "Side tags retain independent physical side and logical rank");
  }
  check(tags[2].side_length_overflow()==overflow &&
        tags[2].side_record_bytes()==(overflow?0:slots[2].size()),"Side-tag Len overflow representation");
  ra::Bytes payload=slots[1];
  payload.insert(payload.end(),slots[2].begin(),slots[2].end());
  payload.insert(payload.end(),slots[0].begin(),slots[0].end());
  const auto left=unsigned(slots[1].size());
  const auto right=dual::Capacity-unsigned(slots[2].size()+slots[0].size());
  const auto control=dual::make(1,1,payload.size(),3,left);
  if (dual::wide_slots() && !overflow) {
    const auto* wire=reinterpret_cast<const uint8_t*>(tags.data());
    const auto cut=dual::published_cut(wire,3,payload.size());
    check(cut.records==3 && cut.bytes==payload.size() && cut.left_bytes==left &&
          dual::cut_fits_control(cut,control),"wide published prefix");
    auto restored=payload;
    check(dual::restore_slot_order(restored.data(),wire,cut),"wide dual prefix restore");
    auto ordered=slots[0];
    ordered.insert(ordered.end(),slots[1].begin(),slots[1].end());
    ordered.insert(ordered.end(),slots[2].begin(),slots[2].end());
    check(restored==ordered,"wide stable slot order before bucket sort");
    auto saved=tags[1].raw;
    tags[1].raw=0xc000;
    check(dual::published_cut(wire,3,payload.size()).records==1,"wide in-flight hole");
    tags[1].raw=saved;
  }
  ra::DeltaReadPlan plan;
  plan.spans={std::pair{0u,left},std::pair{right,dual::Capacity}};
  plan.size=2;
  plan.bytes=payload.size();
  const auto dir=std::span(reinterpret_cast<const uint8_t*>(tags.data()),sizeof(tags));
  std::vector<ra::RecordView> rows;
  check(ra::parse_side_bi_delta_payload(payload,plan,control,dir,rows) &&
        rows.size()==3 && rows[0].value==records[0].value && rows[1].value==records[1].value &&
        rows[2].value==records[2].value,"physical side replay follows global reservation order");
  if (!overflow) {
    const auto right_old=dual::Capacity-unsigned(slots[0].size());
    ra::DeltaReadPlan selected;
    selected.spans[0]={right_old,dual::Capacity};
    selected.size=1;
    selected.bytes=slots[0].size();
    rows.clear();
    check(ra::parse_side_bi_delta_payload(slots[0],selected,control,dir,rows) &&
          rows.size()==1 && rows[0].value==records[0].value,"cross-side candidate selected by actual address");
  }
  ra::Bytes raw_tail=slots[1];
  raw_tail.insert(raw_tail.end(),slots[2].begin(),slots[2].end());
  auto tail_plan=plan;
  tail_plan.spans[1].second-=slots[0].size();
  tail_plan.bytes=raw_tail.size();
  rows.clear();
  bool pending=false,full_needed=false;
  const bool assembled=ra::parse_side_ordered_and_tail(slots[0],raw_tail,tail_plan,control,dir,rows,&pending,&full_needed);
  check(overflow?(!assembled && full_needed):
        (assembled && rows.size()==3 && rows[0].value==records[0].value &&
         rows[1].key==rows[0].key && rows[1].value==records[1].value),
        "DPU prefix, crossed same-key MN version, dual tail and overflow fallback");
  rows.clear();
  tags[1].raw=ra::LengthDsEntry::Published|ra::LengthDsEntry::NewKeyBit|100;
  check(!tags[1].published(true) && !ra::parse_side_bi_delta_payload(payload,plan,control,dir,rows),
        "Len zero leaves a hole even when the Side and New bits are set");
  tags[1].raw|=2u<<9;
  check(!ra::parse_side_bi_delta_payload(payload,plan,control,dir,rows),
        "reserved Len two cannot be interpreted as a record");
}

static void test_subtree_bits() {
  using namespace index_bench::compact_codec;
  unsigned packed=0,fixed=0;
  for (unsigned n : {2u,3u,17u,129u,257u,513u,1025u}) {
    std::vector<std::string> keys;
    for (unsigned i=0;i<n;++i) {
      auto key=std::string("owner/");
      key.push_back(char((2*i)>>8));
      key.push_back(char(2*i));
      key.append(i%11,char(255-i%4));
      keys.push_back(std::move(key));
    }
    std::vector<std::string_view> views(keys.begin(),keys.end());
    auto locator=build_blind_views(views,"owner/");
    const bool pure=is_blind_tree_bits(locator);
    packed+=pure; fixed+=!pure;
    validate(Kind::Blind,locator);
    if (pure) {
      unsigned maxrun;
      std::memcpy(&maxrun,locator.data()+4,sizeof(maxrun));
      const unsigned prefix=unsigned(locator[2])|(unsigned(locator[3])<<8);
      const unsigned bits=(n-1)*std::bit_width(maxrun)+3*n-3-std::bit_width(n*n);
      check(locator.size()==16+prefix+(bits+7)/8,"pure TreeBits has no proof or suffix bytes");
    }
    const auto verify=[&](std::string_view key) {
      const unsigned expected=std::lower_bound(keys.begin(),keys.end(),key)-keys.begin();
      const auto visible=query(Kind::Blind,locator,key,"owner/");
      const auto rank=visible.kind==ResultKind::ExactRank ? visible.lo :
          refine_from_witness(Kind::Blind,locator,key,"owner/",visible,keys.at(visible.lo));
      check(rank==expected,"TreeBits exact rank including bounded tail and terminator");
    };
    verify("owner"); verify("owner/"); verify("owner0");
    for (const auto& key : keys) {
      verify(key);
      verify(key+char(255));
      verify(std::string_view(key).substr(0,key.size()-1));
    }
  }
  check(packed!=0 && fixed!=0,"TreeBits format and tiny fixed fallback exercised");
  std::cout<<"ART-RA pure TreeBits PASS packed="<<packed<<" fixed="<<fixed<<'\n';
}

static void test_wide_reservations() {
  namespace dual=ra::bi_delta;
  using Admission=ra::Control::Admission;
  const ra::ExtentLayout layout{4096,true,ra::Kind::Blind,512,true,false,false,true,true,false,true};
  layout.validate();
  unsigned wraps=0;
  for (unsigned size : {24u,40u,56u,64u,152u,160u,168u,224u,256u,288u,320u}) {
    for (unsigned policy=0;policy<3;++policy) {
      uint64_t word=dual::make(7,1);
      unsigned written=0;
      for (unsigned i=0;i<4096/size+1+dual::MaxSources;++i) {
        const bool right=policy==1 || (policy==2 && i%2);
        const auto request=dual::request(size,right);
        const auto old=word;
        check(dual::reservation_fields_safe(old,size),"wide fields before reservation");
        word=dual::after(old,request);
        check(dual::count(word)==i+1 && dual::generation(word)==7,"wide count/generation continuity");
        const auto result=ra::Control::admit(old,7,size,layout);
        if (i<4096/size) {
          check(result==Admission::Accepted && dual::record_offset(old,request)+size<=4096 &&
                dual::left(word)<=dual::tail(word) && dual::tail(word)==written+size,"wide slot extent");
          written+=size;
        } else {
          check(result==(i==4096/size?Admission::FirstOverflow:Admission::Retry),"one overflow owner");
          check(!ra::Control::readable(word,layout),"wide closed view cannot reopen");
          if (dual::raw_tail(word)<dual::raw_tail(old)) {
            ++wraps;
            check(dual::count(word)>dual::WideMaxRecords,"wrapped total must have invalid slot count");
          }
        }
      }
      const auto retired=ra::Control::redirect(word);
      check(!ra::Control::readable(retired,layout) && dual::generation(retired)==7,"wide Redirect");
    }
  }
  check(wraps>0 && !dual::valid_size(200) && !dual::valid_size(328),"wide size class boundaries");
  for (unsigned width:{32u,128u,256u})
    for (unsigned keys:{12u,16u,20u,24u,27u})
      test_side_tags(false,width,keys);
  test_side_tags(true);
  std::cout<<"Wide Side/Len reservation, prefix, tail, CRC, version and hole PASS wraps="<<wraps<<'\n';
}

void check_prefix_cache() {
  namespace bi=ra::bi_delta;
  const bool dual=bi::side_tagged();
  const bool marked=std::getenv("DMINDEX_ART_RA_DS_FINGERPRINT");
  const unsigned n=bi::Capacity/24;
  std::vector<ra::LengthDsEntry> tags;
  unsigned bytes=0,left=0;
  for(unsigned j=0;j<n;++j) {
    bool right=j%3==1;
    auto entry=dual ? ra::LengthDsEntry::make_side(24,(333+j)%512,right,true)
                    : ra::LengthDsEntry::make(24,(333+j)%512,marked);
    if(marked && !dual) entry.raw|=ra::LengthDsEntry::NewKeyBit;
    tags.push_back(entry); bytes+=24; if(!right) left+=24;
  }
  auto ctrl=dual ? bi::make(7,unsigned(ra::ExtentState::Open),bytes,n,left)
                 : ra::Control::Legacy::make(7,ra::ExtentState::Open)+n*ra::Control::increment(24,true);
  ra::ExtentMeta m{};
  m.length_ds=true;m.control=ctrl;m.B=24;m.N=1;
  m.ds={reinterpret_cast<const uint8_t*>(tags.data()),2*n};
  check(ra::CachedBaseMeta::published_ds_entries(m)==n,"cache prefix decode");
  const auto old=tags[1];
  tags[1].raw=dual?0x8000:0;
  check(ra::CachedBaseMeta::published_ds_entries(m)==1,"stop at first unpublished");
  ra::ReadCaches cache(4,256,8,4096,ra::Kind::Blind,true);
  cache.enable_d2_budget(2304);
  cache.configure_ds_prefix_cache(true);
  ra::Address a{0,64};
  cache.fill_meta(a,m);
  auto held=cache.meta(a);
  check(held && held->descriptor_count()==1 && held->observed_control()==ctrl,"partial snapshot");
  tags[1]=old;
  cache.refresh_prefix(a,held.get(),m);
  auto grown=cache.meta(a);
  check(grown && grown->descriptor_count()==n && held->descriptor_count()==1,"immutable refresh");
  auto saved=grown->view(ctrl,{},{},ra::Kind::Blind);
  check(saved.ds.size()==2*n && !memcmp(saved.ds.data(),tags.data(),2*n),"prefix identity");
  auto fields=cache.audit_meta_fields_quiescent();
  check(fields.ds==2*n && fields.charge==cache.meta_charge() &&
        fields.charge+cache.meta_table_bytes()+cache.audit_upper_quiescent().table_bytes==cache.d2_total(),
        "prefix budget reconciliation");
  auto stripped=m;stripped.ds={};
  cache.refresh_prefix(a,held.get(),stripped);
  check(cache.meta(a).get()==grown.get(),"stale refresh ignored");
  cache.refresh_prefix(a,grown.get(),stripped);
  check(!cache.meta(a)->descriptor_count(),"sidecar takes over");
  cache.refresh_prefix(a,cache.meta(a).get(),m);
  cache.account_directory(0,1400);
  cache.account_directory(1,310);
  cache.account_directory(2,215);
  check(cache.d2_total()<=cache.d2_limit() && cache.d2_peak()<=cache.d2_limit() &&
        !cache.meta(a) && grown->descriptor_count()==n,"budget pressure preserves pinned reader");
  if (dual) {
    tags[1].raw=0x8000|(1<<9);
    check(ra::CachedBaseMeta::published_ds_entries(m)==1,"overflow not cached");
    tags[1].raw=0x4000|(2<<9);
    check(ra::CachedBaseMeta::published_ds_entries(m)==1,"reserved not cached");
    tags[1]=old;
    m.control=bi::make(7,unsigned(ra::ExtentState::Open),bytes,n,left-8);
    check(ra::CachedBaseMeta::published_ds_entries(m)<n,"wrong side offsets rejected");
    test_side_tags(false);test_side_tags(true);
  }
  std::cout<<"D2 prefix snapshot/hole/pin/accounting PASS records="<<n<<"\\n";
}
int main() {
  if (std::getenv("DMINDEX_D2_WIRE_TEST")) { check_prefix_cache();return 0; }
  if (ra::bi_delta::wide_slots()) {
    test_wide_reservations();
    return 0;
  }
  if (std::getenv("DMINDEX_ART_RA_D1_SUBTREE_BITS")) test_subtree_bits();
  test_side_tags(false);
  test_side_tags(true);
  constexpr std::array<unsigned, 32> marked_sizes{
      0, 8, 16, 24, 32, 40, 48, 56, 64, 72, 80, 88, 96, 104, 112, 120,
      128, 136, 144, 152, 160, 168, 176, 184, 192, 224, 256, 288, 320, 512, 768, 1024};
  for (unsigned raw = 24; raw <= 4096; ++raw) {
    const unsigned aligned = (raw + 7) & ~7u;
    const auto first = std::lower_bound(marked_sizes.begin(), marked_sizes.end(), raw);
    const unsigned expected = first == marked_sizes.end() ? 0 : first - marked_sizes.begin();
    const auto slot = marked_delta_slot_bytes(raw);
    auto marked = ra::LengthDsEntry::make(slot, 173, true);
    marked.raw |= ra::LengthDsEntry::NewKeyBit;
    const auto legacy = ra::LengthDsEntry::make(aligned, 173);
    check(encode_marked_ds_len(raw) == expected && slot == (expected ? *first : aligned) &&
          marked.code() == 173 && marked.published() && marked.record_bytes(true) == marked_sizes[expected],
          "marked 2B DS class, padding and overflow");
    check(legacy.record_bytes() == (aligned <= 504 ? aligned : 0),
          "unmarked 2B DS retains align8 encoding");
    if (raw <= 192)
      check((marked.raw & ~ra::LengthDsEntry::NewKeyBit) == legacy.raw,
            "marked narrow record preserves the original descriptor");
  }
  const auto extent = ra::Slot::extent({3, 1024}, 136, 2048, 64);
  const auto internal = ra::Slot::internal({4, 256}, 32, 0);
  const ra::UpperSlot entries[] = {{extent, 255}, {internal, 0}};
  ra::UpperHeader header;
  header.capacity = 8;
  header.revision = 27;
  const auto upper = ra::encode_upper(header, "abc", entries);
  const auto node = ra::decode_upper(upper, 8);
  check(upper.size() == 88 && node.partial == "abc" && node.header.count == 2 &&
        node.header.revision == 27, "ART-RA Upper wire");
  check(node.slots[0].slot.raw == extent.raw && node.slots[0].end_char == 255 &&
        node.slots[1].slot.raw == internal.raw && node.slots[1].end_char == 0,
        "ART-RA Upper physical slot order");
  check(extent.read_bytes() == 144 && extent.address() == ra::Address{3, 1024} &&
        internal.read_bytes() == 304 && internal.address() == ra::Address{4, 256},
        "ART-RA slot geometry");
  check(ra::Slot::extent({0, 64}, 8192, 8192, 255).read_bytes() == 8192,
        "ART-RA maximum slot length");

  const auto entry = ra::DsEntry::make(4088, ra::DsEntry::CodeMask);
  check(entry.published() && entry.offset() == 4088 &&
        entry.code() == ra::DsEntry::CodeMask, "ART-RA DS wire");

  std::vector<ra::Record> rows;
  for (unsigned i = 0; i < 69; ++i)
    rows.push_back({"prefix" + std::string(1, char(i + 128)) +
                    std::string(i % 11, 'a'), "12345678"});
  for (const auto codec : {ra::Kind::ShortSep, ra::Kind::Direct, ra::Kind::Span,
                          ra::Kind::ColumnarAC, ra::Kind::Shared, ra::Kind::Blind}) {
    for (const bool ds : {false, true}) {
      const ra::ExtentLayout layout{1024, ds, codec};
      const ra::Range range{"prefix", 128, 196};
      for (const size_t n : {0, 1, 69}) {
        auto image = ra::build_extent(std::span<const ra::Record>(rows).first(n),
                                      range, 123, layout);
        const auto meta = ra::decode_extent_meta(image, layout);
        const ra::ExtentProbe probe{meta.control, meta.M, meta.B, meta.range};
        const auto short_read = std::span<const uint8_t>(image).first(ra::rebuild_probe_bytes(probe, layout));
        if (ra::decode_rebuild_count(short_read, layout, probe) != meta.N)
          throw std::runtime_error("short rebuild locator count");
        check(meta.N == n && meta.range.prefix == range.prefix &&
              meta.range.start == 128 && meta.range.end == 196 &&
              meta.ds.size() == (ds ? 192 : 0) &&
              meta.M + meta.B + layout.delta_capacity == image.size() &&
              ra::Control::readable(meta.control, layout), "ART-RA extent metadata");
        check(meta.locator.empty() == (n < 2) &&
              meta.anchors.size() == (n < 2 ? 0 : 4), "ART-RA locator/POS sections");
        if (n >= 2)
          index_bench::compact_codec::validate(codec, meta.locator);
        const auto base = std::span<const uint8_t>(image).subspan(meta.M, meta.B);
        std::vector<ra::RecordView> views;
        for (unsigned rank = 0; rank < n; ++rank) {
          const unsigned pos = meta.pos(rank);
          const auto record = ra::read_record(base.subspan(pos), true);
          check(record && record->key == rows[rank].key &&
                record->value == rows[rank].value &&
                pos + record->bytes == meta.pos(rank + 1), "ART-RA rank and record");
          views.push_back(*record);
        }
        check(ra::build_extent_views(views, range, 123, layout) == image,
              "ART-RA direct image assembly preserves wire bytes");
        if (n) {
          image[meta.M + 8] ^= 1;
          check(!ra::read_record(base, true) && ra::read_record(base, false),
                "ART-RA record CRC mode");
        }
      }
    }
  }

  for (const bool ds : {false, true}) {
    const ra::ExtentLayout layout{1024, ds};
    using Admission = ra::Control::Admission;
    uint64_t control = ra::Control::Legacy::make(123, ra::ExtentState::Open);
    const auto increment = ra::Control::increment(24, ds);
    for (unsigned i = 0; i < 42; ++i) {
      check(ra::Control::admit(control, 123, 24, layout) == Admission::Accepted,
            "ART-RA accepted FAA");
      control += increment;
    }
    check(ra::Control::tail(control, ds) == 1008 &&
          ra::Control::admit(control, 123, 24, layout) == Admission::FirstOverflow,
          "ART-RA first overflow returns accepted end");
    control += increment;
    check(!ra::Control::readable(control, layout) &&
          ra::Control::admit(control, 123, 24, layout) == Admission::Retry,
          "ART-RA late FAA cannot maintain");
    control = ra::Control::redirect(control);
    check(ra::Control::Legacy::state(control) == ra::ExtentState::Redirect &&
          ra::Control::tail(control, ds) == 1032, "ART-RA Redirect retains the tail");
  }
  std::cout << "ART-RA wire PASS\n";
}
