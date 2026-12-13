add_subdirectory(function)
add_subdirectory(hashing)
set(SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/exec.c
    ${CMAKE_CURRENT_SOURCE_DIR}/grouping_policy_batch.c
    ${CMAKE_CURRENT_SOURCE_DIR}/grouping_policy_hash.c
    ${CMAKE_CURRENT_SOURCE_DIR}/path_tam.c
    ${CMAKE_CURRENT_SOURCE_DIR}/plan.c
    ${CMAKE_CURRENT_SOURCE_DIR}/plan_columnar_scan.c
    ${CMAKE_CURRENT_SOURCE_DIR}/plan_tam.c
    ${CMAKE_CURRENT_SOURCE_DIR}/tam_batch.c)
target_sources(${TSL_LIBRARY_NAME} PRIVATE ${SOURCES})
