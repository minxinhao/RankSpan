#pragma once
#include <string_view>
#include <stdexcept>
namespace index_bench::tree_extent {
enum class RouteCacheMode { PrefixSlot, PrefixSlotArray };
inline const char* route_cache_name(RouteCacheMode mode){return mode==RouteCacheMode::PrefixSlot?"prefix-slot":"prefix-slot-array";}
inline RouteCacheMode parse_route_cache(std::string_view value){
 if(value=="prefix-slot")return RouteCacheMode::PrefixSlot;
 if(value=="prefix-slot-array")return RouteCacheMode::PrefixSlotArray;
 throw std::invalid_argument("route-cache must be prefix-slot or prefix-slot-array");
}
}
