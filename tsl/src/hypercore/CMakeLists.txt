set(SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/arrow_tts.c
    ${CMAKE_CURRENT_SOURCE_DIR}/arrow_tts_heap_pair.c
    ${CMAKE_CURRENT_SOURCE_DIR}/arrow_cache.c
    ${CMAKE_CURRENT_SOURCE_DIR}/arrow_array.c
    ${CMAKE_CURRENT_SOURCE_DIR}/arrow_cache_explain.c
    ${CMAKE_CURRENT_SOURCE_DIR}/attr_capture.c
    ${CMAKE_CURRENT_SOURCE_DIR}/direct_compress.c
    ${CMAKE_CURRENT_SOURCE_DIR}/hypercore_handler.c
    ${CMAKE_CURRENT_SOURCE_DIR}/hyperstripe_format.c
    ${CMAKE_CURRENT_SOURCE_DIR}/hyperstripe_handler.c
    ${CMAKE_CURRENT_SOURCE_DIR}/hyperstripe_slot.c
    ${CMAKE_CURRENT_SOURCE_DIR}/hypercore_proxy.c
    ${CMAKE_CURRENT_SOURCE_DIR}/hypercore_catchup.c
    ${CMAKE_CURRENT_SOURCE_DIR}/hypercore_rewrite.c
    ${CMAKE_CURRENT_SOURCE_DIR}/relstats.c
    ${CMAKE_CURRENT_SOURCE_DIR}/utils.c
    ${CMAKE_CURRENT_SOURCE_DIR}/vector_quals.c
    ${CMAKE_CURRENT_SOURCE_DIR}/sbtree.c
    ${CMAKE_CURRENT_SOURCE_DIR}/sbtree_merge.c
    ${CMAKE_CURRENT_SOURCE_DIR}/sbtree_probe.c
    ${CMAKE_CURRENT_SOURCE_DIR}/scan_cost.c
    ${CMAKE_CURRENT_SOURCE_DIR}/segment_index.c
  zonemap.c)
if(PG_VERSION VERSION_GREATER_EQUAL "17.0")
  list(APPEND SOURCES ${CMAKE_CURRENT_SOURCE_DIR}/import/analyze.c)
endif()
target_sources(${TSL_LIBRARY_NAME} PRIVATE ${SOURCES})
