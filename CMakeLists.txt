cmake_minimum_required(VERSION 3.20)
project(Vernier LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
include(CTest)
find_package(Threads REQUIRED)
find_package(TBB REQUIRED)
find_library(VERBS ibverbs REQUIRED)
find_library(NUMA numa REQUIRED)

# The locator, update path, and replica client share one record format.
add_library(vernier STATIC
  src/locator/compact_codec.cc
  src/locator/compact_codec_query_fast.cc
  src/delta/rank_bounds.cc
  src/delta/read_plan.cc
  src/extent/art_ra_reader.cc
  src/extent/art_ra_wire.cc
  src/extent/art_ra_cache.cc
  src/extent/tree_extent_index.cc
  src/extent/tree_extent_wire.cc
  src/extent/tree_extent_cache.cc
  src/extent/tree_extent_bounded_cache.cc
  src/routing/tree_extent_upper.cc
  src/routing/tree_extent_art_upper.cc
  src/routing/tree_extent_prefix_upper.cc
  src/routing/tree_extent_prefix_client.cc
  src/storage/tree_group_wire.cc
  src/storage/tree_group_io.cc
  src/storage/tree_group_cache.cc
  src/rdma/aiordma.cc
  src/rdma/bltree_rdma_ctx.cc
  src/rdma/rdma_cluster.cc
  third_party/cdrc/utils.cc)
target_include_directories(vernier PUBLIC include include/delta include/rdma third_party PRIVATE src)
target_compile_definitions(vernier PUBLIC
  DMINDEX_ENABLE_PERF=1 DMINDEX_CODEC_QUERY_FAST=1)
# The original checks must also run in optimized builds.
target_compile_options(vernier PUBLIC -mclflushopt -mclwb -UNDEBUG)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  # Keep the packed locator's inlining and popcount settings in sync with the measured build.
  set_source_files_properties(src/locator/compact_codec_query_fast.cc PROPERTIES
    COMPILE_OPTIONS "-mllvm;-inline-threshold=1000;-mpopcnt")
endif()
target_link_libraries(vernier PUBLIC
  ${VERBS} ${NUMA} Threads::Threads TBB::tbb ${CMAKE_DL_LIBS})

add_executable(vernier_bench bench/main.cc)
target_link_libraries(vernier_bench PRIVATE vernier)
add_executable(ycsb_trace_tool bench/ycsb_trace_tool.cc)
target_include_directories(ycsb_trace_tool PRIVATE include)
install(TARGETS vernier_bench ycsb_trace_tool RUNTIME DESTINATION bin)

if(BUILD_TESTING)
  add_subdirectory(test)
endif()
