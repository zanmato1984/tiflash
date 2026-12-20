set(TIFORTH_ADAPTER_DIR "${CMAKE_CURRENT_LIST_DIR}")
if (NOT EXISTS "${TIFORTH_ADAPTER_DIR}/source/crates/tiforth-pipeline/Cargo.toml")
    message(FATAL_ERROR "Run tiforth/prepare.sh with a TiForth source checkout before configuring TiFlash")
endif ()

set(TIFORTH_BUILD_DIR "${CMAKE_CURRENT_BINARY_DIR}/tiforth")
set(TIFORTH_LIBRARY "${TIFORTH_BUILD_DIR}/release/${CMAKE_STATIC_LIBRARY_PREFIX}tiforth_tiflash${CMAKE_STATIC_LIBRARY_SUFFIX}")
add_custom_target(tiforth_bridge_build
    COMMAND cargo +1.94.0 rustc --release --locked --lib --crate-type staticlib --target-dir "${TIFORTH_BUILD_DIR}"
    BYPRODUCTS "${TIFORTH_LIBRARY}"
    WORKING_DIRECTORY "${TIFORTH_ADAPTER_DIR}/bridge"
    USES_TERMINAL
    VERBATIM)
add_library(tiforth_bridge STATIC IMPORTED)
set_target_properties(tiforth_bridge PROPERTIES IMPORTED_LOCATION "${TIFORTH_LIBRARY}")
add_dependencies(tiforth_bridge tiforth_bridge_build)

set(TIFORTH_NATIVE "${TIFORTH_ADAPTER_DIR}/native")
target_sources(dbms PRIVATE
    "${TIFORTH_NATIVE}/tiflash-bound/BoundAggregate.cpp"
    "${TIFORTH_NATIVE}/tiflash-bound/BoundPlan.cpp"
    "${TIFORTH_NATIVE}/tiflash-bound/BoundTransform.cpp"
    "${TIFORTH_NATIVE}/tiflash-bound/RouteLog.cpp"
    "${TIFORTH_NATIVE}/tiflash-pipeline-count/Aggregate.cpp"
    "${TIFORTH_NATIVE}/tiflash-pipeline-count/Trace.cpp"
    "${TIFORTH_NATIVE}/tiflash/NativeTrackerParent.cpp")
target_include_directories(dbms PRIVATE "${TIFORTH_NATIVE}")
target_include_directories(flash_service PRIVATE "${TIFORTH_NATIVE}")
target_compile_definitions(dbms PRIVATE TIFORTH_SERVER_ADAPTER=1)
target_link_libraries(dbms tiforth_bridge ${CMAKE_DL_LIBS})
