# Add all *.c to sources in upperlevel directory
set(SOURCES ${CMAKE_CURRENT_SOURCE_DIR}/arrow_scan.c
            ${CMAKE_CURRENT_SOURCE_DIR}/arrow_scan_common.c)

target_sources(${TSL_LIBRARY_NAME} PRIVATE ${SOURCES})
