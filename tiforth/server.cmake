set(TIFORTH_ADAPTER_DIR "${CMAKE_CURRENT_LIST_DIR}")
set(TIFORTH_NATIVE "${TIFORTH_ADAPTER_DIR}/native")
target_sources(dbms PRIVATE
    "${TIFORTH_NATIVE}/tiflash-bound/BoundAggregate.cpp"
    "${TIFORTH_NATIVE}/tiflash-bound/BoundPlan.cpp"
    "${TIFORTH_NATIVE}/tiflash-bound/BoundTransform.cpp"
    "${TIFORTH_NATIVE}/tiflash-bound/Fragment.cpp"
    "${TIFORTH_NATIVE}/tiflash-bound/Gather.cpp"
    "${TIFORTH_NATIVE}/tiflash-bound/JoinPlan.cpp"
    "${TIFORTH_NATIVE}/tiflash-bound/RouteLog.cpp"
    "${TIFORTH_NATIVE}/tiflash-pipeline-count/Aggregate.cpp"
    "${TIFORTH_NATIVE}/tiflash-pipeline-count/Trace.cpp"
    "${TIFORTH_NATIVE}/tiflash-spill/Files.cpp"
    "${TIFORTH_NATIVE}/tiflash/Barriers.cpp"
    "${TIFORTH_NATIVE}/tiflash/NativeTrackerParent.cpp")
target_include_directories(dbms PRIVATE "${TIFORTH_NATIVE}")
target_include_directories(flash_service PRIVATE "${TIFORTH_NATIVE}")
target_compile_definitions(dbms PRIVATE TIFORTH_SERVER_ADAPTER=1)
target_link_libraries(dbms tiforth_server_rust ${CMAKE_DL_LIBS})
