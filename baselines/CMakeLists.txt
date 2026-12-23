cmake_minimum_required(VERSION 3.20)
project(VernierBaselines LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Threads REQUIRED)
find_package(TBB REQUIRED)
find_library(VERBS ibverbs REQUIRED)
find_library(NUMA numa REQUIRED)

# Each executable links only the RDMA backend used by its implementation.
add_library(dwtree_runtime STATIC
  common/src/aiordma.cc
  common/src/rdma_task_pool.cc
  ../third_party/cdrc/utils.cc)
target_compile_options(dwtree_runtime PUBLIC -mclflushopt -mclwb -UNDEBUG)

add_library(mart_runtime STATIC
  common/src/mart/aiordma.cc
  common/src/mart/util.cc
  common/src/mart/cdrc_utils.cc
  common/src/mart/record_store.cc)

# Reuse the wire and allocator headers. aiordma.h resolves to the baseline transport.
target_include_directories(dwtree_runtime PUBLIC common/include ../include/rdma)

# MART uses different definitions for several headers with the same names.
target_include_directories(mart_runtime PUBLIC common/include/mart)

foreach(backend IN ITEMS dwtree mart)
  string(TOUPPER "${backend}" family)
  target_include_directories(${backend}_runtime PUBLIC
    common/include ../include ../bench ../third_party)
  target_compile_definitions(${backend}_runtime PUBLIC
    DMINDEX_ENABLE_PERF=1 DMINDEX_RDMA_BACKEND_${family}=1)
  target_link_libraries(${backend}_runtime PUBLIC ${VERBS} ${NUMA} Threads::Threads TBB::tbb)
endforeach()

add_executable(test_dart
  DART/main.cc
  DART/src/dart_trace_driver.cc
  DART/src/dart_options.cc
  DART/src/dart_types.cc
  DART/src/dart_art.cc
  DART/src/dart_skip_table.cc
  DART/src/dart_rdma_ctx.cc
  DART/src/rdma_cluster.cc
  DART/src/dart_index.cc)
target_include_directories(test_dart PRIVATE DART/include)
target_compile_definitions(test_dart PRIVATE DEX_PAGE_SIZE_BYTES=2048)
target_link_libraries(test_dart PRIVATE dwtree_runtime)

add_executable(test_deft_trace
  Deft/main.cc
  Deft/src/deft_trace_driver.cc
  Deft/src/deft_types.cc
  Deft/src/deft_rdma_ctx.cc
  Deft/src/rdma_cluster.cc
  Deft/src/deft_record_store.cc
  Deft/src/deft_byte_page_ops.cc
  Deft/src/deft_byte_tree.cc
  Deft/src/deft_tree.cc
  Deft/src/deft_index.cc)
target_include_directories(test_deft_trace PRIVATE Deft/include)
target_link_libraries(test_deft_trace PRIVATE dwtree_runtime)

foreach(index IN ITEMS SMART CHIME)
  string(TOLOWER "${index}" name)
  set(target test_${name}_rdma_replay_trace)
  add_executable(${target}
    ${index}/main.cc
    ${index}/src/${name}_trace_driver.cc
    ${index}/src/${name}_rdma_client.cc
    ${index}/src/phase_coordination.cc
    ${index}/src/rdma_replay.cc
    ${index}/src/trace_stats.cc
    ${index}/src/verify_trace.cc)
  target_include_directories(${target} PRIVATE ${index}/include)
  target_link_libraries(${target} PRIVATE mart_runtime)
endforeach()
target_sources(test_chime_rdma_replay_trace PRIVATE CHIME/src/chime_index.cc)
set_source_files_properties(CHIME/main.cc CHIME/src/chime_trace_driver.cc
  PROPERTIES COMPILE_OPTIONS -UNDEBUG)

install(TARGETS test_dart test_deft_trace test_smart_rdma_replay_trace
  test_chime_rdma_replay_trace RUNTIME DESTINATION bin)
