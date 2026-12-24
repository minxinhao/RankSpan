add_executable(wire_test wire_test.cc)
target_link_libraries(wire_test PRIVATE vernier)
add_executable(model_test model_test.cc)
target_link_libraries(model_test PRIVATE vernier)
target_include_directories(model_test PRIVATE ${PROJECT_SOURCE_DIR}/bench)
add_test(NAME vernier.wire COMMAND wire_test)
add_test(NAME vernier.pure_tree COMMAND wire_test)
set_tests_properties(vernier.pure_tree PROPERTIES ENVIRONMENT "DMINDEX_ART_RA_D1_SUBTREE_BITS=1")
add_test(NAME vernier.model COMMAND model_test --art-ra)
add_test(NAME vernier.positions COMMAND model_test --point-positions)
set_tests_properties(vernier.positions PROPERTIES
    ENVIRONMENT "DMINDEX_ART_RA_BI_DELTA=1;DMINDEX_ART_RA_BIDELTA_SPEC_SIDE=1"
    PASS_REGULAR_EXPRESSION "GET positions, collision, overwrite, both ends, rebuild, cache reset PASS")
add_test(NAME vernier.prefix COMMAND wire_test)
set_tests_properties(vernier.prefix PROPERTIES
    ENVIRONMENT "DMINDEX_ART_RA_BI_DELTA=1;DMINDEX_ART_RA_BIDELTA_SPEC_SIDE=1;DMINDEX_ART_RA_D2_TOTAL_MIB=100;DMINDEX_D2_WIRE_TEST=1"
    PASS_REGULAR_EXPRESSION "D2 prefix snapshot/hole/pin/accounting PASS")
add_test(NAME vernier.traces COMMAND ycsb_trace_tool self-test)
add_test(NAME vernier.profiles COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/profiles.sh
         $<TARGET_FILE:vernier_bench>)
find_package(Python3 QUIET COMPONENTS Interpreter)
if(Python3_Interpreter_FOUND)
  add_test(NAME vernier.summary COMMAND ${Python3_EXECUTABLE} -B
           ${CMAKE_CURRENT_SOURCE_DIR}/summary_test.py)
endif()

option(VERNIER_TEST_DOCA "Test replica publication on the CPU with the DOCA SDK" OFF)
if(NOT VERNIER_TEST_DOCA)
  return()
endif()

enable_language(C)
find_package(PkgConfig REQUIRED)
pkg_check_modules(DOCA REQUIRED IMPORTED_TARGET doca-common doca-dma doca-argp)
find_library(LZ4 lz4 REQUIRED)
set(SDK /opt/mellanox/doca CACHE PATH "DOCA SDK with samples and applications")

# Match the layout of the DOCA sample tree used by src/dpu/stage_sdk.py.
set(staging ${CMAKE_CURRENT_BINARY_DIR}/replica)
foreach(f IN ITEMS src/dpu/protocol.h
    include/delta/bi_delta_live.h include/delta/bi_delta_replica.h
    include/delta/marked_ds_length.h include/replica/dpu_scan_corpus.h
    include/replica/base_prefix_frame.h include/replica/base_rank_record.h)
  get_filename_component(leaf ${f} NAME)
  configure_file(${PROJECT_SOURCE_DIR}/${f} ${staging}/common/${leaf} COPYONLY)
endforeach()
foreach(f IN ITEMS arm_base_build.cc prefill.cc hot_scan.cc)
  configure_file(${PROJECT_SOURCE_DIR}/src/dpu/${f} ${staging}/host/${f} COPYONLY)
endforeach()
configure_file(bi_prefill_test.cc ${staging}/host/bi_prefill_test.cc COPYONLY)
add_executable(test_replica
  ${staging}/host/bi_prefill_test.cc ${staging}/host/prefill.cc ${staging}/host/hot_scan.cc
  ${SDK}/samples/doca_dma/dma_common.c ${SDK}/samples/common.c ${SDK}/applications/common/utils.c)
target_include_directories(test_replica PRIVATE
  ${PROJECT_SOURCE_DIR}/include/replica ${PROJECT_SOURCE_DIR}/third_party/lz4
  ${SDK}/samples/doca_dma ${SDK}/samples ${SDK} ${SDK}/applications/common)
target_compile_definitions(test_replica PRIVATE DOCA_ALLOW_EXPERIMENTAL_API)
target_link_libraries(test_replica PRIVATE ${LZ4} Threads::Threads PkgConfig::DOCA)
add_test(NAME vernier.replica COMMAND test_replica)
set_tests_properties(vernier.replica PROPERTIES ENVIRONMENT
  "DMINDEX_ART_RA_BI_DELTA=1;DMINDEX_ART_RA_BIDELTA_SPEC_SIDE=1")
