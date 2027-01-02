set(TIFLASH_SERVER_RUST_SOURCE "${CMAKE_CURRENT_LIST_DIR}")
if (NOT EXISTS "${TIFLASH_SERVER_RUST_SOURCE}/../source/crates/tiforth-pipeline/Cargo.toml")
    message(FATAL_ERROR "Run tiforth/prepare.sh with a TiForth source checkout before configuring TiFlash")
endif ()

set(TIFLASH_SERVER_RUST_BUILD "${CMAKE_CURRENT_BINARY_DIR}/tiflash-server-rust")
set(TIFLASH_SERVER_RUST_LIBRARY
    "${TIFLASH_SERVER_RUST_BUILD}/release/${CMAKE_STATIC_LIBRARY_PREFIX}tiflash_server_rust${CMAKE_STATIC_LIBRARY_SUFFIX}")
add_custom_target(tiforth_server_rust_build
    COMMAND cargo +1.94.0 build --release --locked --lib --target-dir "${TIFLASH_SERVER_RUST_BUILD}"
    BYPRODUCTS "${TIFLASH_SERVER_RUST_LIBRARY}"
    WORKING_DIRECTORY "${TIFLASH_SERVER_RUST_SOURCE}"
    USES_TERMINAL
    VERBATIM)
add_library(tiforth_server_rust STATIC IMPORTED GLOBAL)
set_target_properties(tiforth_server_rust PROPERTIES IMPORTED_LOCATION "${TIFLASH_SERVER_RUST_LIBRARY}")
add_dependencies(tiforth_server_rust tiforth_server_rust_build)

# Preserve the native helper targets and their public headers. Their Rust
# symbols now come from the server archive, not independent static libraries.
add_library(process_metrics INTERFACE)
target_include_directories(process_metrics INTERFACE "${TiFlash_SOURCE_DIR}/libs/libprocess_metrics/include")
target_link_libraries(process_metrics INTERFACE tiforth_server_rust)
add_library(libsymbolization INTERFACE)
target_include_directories(libsymbolization INTERFACE "${TiFlash_SOURCE_DIR}/libs/libsymbolization/include")
target_link_libraries(libsymbolization INTERFACE tiforth_server_rust)
