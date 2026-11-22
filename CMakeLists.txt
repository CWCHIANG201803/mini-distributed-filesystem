cmake_minimum_required(VERSION 3.19)
project(Mini_FS LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)


option(ENABLE_COVERAGE "Enable coverage reporting" OFF)

if(ENABLE_COVERAGE)
    if(CMAKE_CXX_COMPILER_ID MATCHES "Clang" OR CMAKE_CXX_COMPILER_ID MATCHES "GNU")
        message(STATUS "Building with Coverage Instrumentation (--coverage)")
        add_compile_options(--coverage -O0)
        add_link_options(--coverage)
    endif()
endif()


set(ENABLE_SANITIZER "" CACHE STRING "Enable compiler sanitizer (address or thread)")
if(ENABLE_SANITIZER STREQUAL "address")
    message(STATUS "🛡️ ASan (AddressSanitizer) is ENABLED")
    # Captures pristine memory crash call-stacks
    add_compile_options(-fsanitize=address -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address)
elseif(ENABLE_SANITIZER STREQUAL "thread")
    message(STATUS "🧵 TSan (ThreadSanitizer) is ENABLED")
    # Instruments memory accesses to pinpoint data races
    add_compile_options(-fsanitize=thread)
    add_link_options(-fsanitize=thread)

    set(TSAN_SUPPRESSIONS_FILE "${CMAKE_BINARY_DIR}/tsan_suppressions.txt")
    file(WRITE "${TSAN_SUPPRESSIONS_FILE}"
        "# TSan Suppressions for Third-Party Libraries (gRPC / Abseil)\n"
        "race:grpc_core::\n"
        "race:grpc_event_engine::\n"
        "race:absl::\n"
        "race:grpc::\n"
        "race:grpc_\n"
        "race:ares_\n"
        "thread:grpcpp_sync_ser\n"
        "thread:event_engine\n"
    )

    if(TARGET mini_fs_system_tests)
        set_tests_properties(mini_fs_system_tests PROPERTIES
            ENVIRONMENT "TSAN_OPTIONS=suppressions=${TSAN_SUPPRESSIONS_FILE}"
        )
    endif()
elseif(ENABLE_SANITIZER)
    message(FATAL_ERROR "Unsupported sanitizer: ${ENABLE_SANITIZER}. Use 'address' or 'thread'.")
endif()

find_package(Crc32c CONFIG REQUIRED)

# 1. 尋找 gRPC 與 Protobuf 套件
find_package(gRPC CONFIG REQUIRED)
find_package(Protobuf CONFIG REQUIRED)
find_package(Boost REQUIRED COMPONENTS uuid)

# 2. 定義 proto 檔案路徑與生成的 C++ 檔案路徑
set(PROTO_FILES "${CMAKE_CURRENT_SOURCE_DIR}/mini_fs.proto" "${CMAKE_CURRENT_SOURCE_DIR}/wal_record.proto")
set(PROTO_SRCS "${CMAKE_CURRENT_BINARY_DIR}/mini_fs.pb.cc" "${CMAKE_CURRENT_BINARY_DIR}/wal_record.pb.cc")
set(PROTO_HDRS "${CMAKE_CURRENT_BINARY_DIR}/mini_fs.pb.h" "${CMAKE_CURRENT_BINARY_DIR}/wal_record.pb.h")
set(GRPC_SRCS "${CMAKE_CURRENT_BINARY_DIR}/mini_fs.grpc.pb.cc")
set(GRPC_HDRS "${CMAKE_CURRENT_BINARY_DIR}/mini_fs.grpc.pb.h")

# 🌟 新增這段：對自動生成的 Protobuf 檔案「豁免」 ASan 檢查，避免 ABI 衝突
if(ENABLE_SANITIZER STREQUAL "address")
    set_source_files_properties(
        ${PROTO_SRCS} ${GRPC_SRCS}
        PROPERTIES COMPILE_FLAGS "-fno-sanitize=address"
    )
endif()

# 3. 告訴 CMake 如何把 .proto 編譯成 .cc 和 .h (這段是 gRPC 官方標準寫法)
add_custom_command(
    OUTPUT ${PROTO_SRCS} ${PROTO_HDRS} ${GRPC_SRCS} ${GRPC_HDRS}
    COMMAND protobuf::protoc
    ARGS --grpc_out="${CMAKE_CURRENT_BINARY_DIR}"
         --cpp_out="${CMAKE_CURRENT_BINARY_DIR}"
         -I "${CMAKE_CURRENT_SOURCE_DIR}"
         --plugin=protoc-gen-grpc="$<TARGET_FILE:gRPC::grpc_cpp_plugin>"
         ${PROTO_FILES}
    DEPENDS ${PROTO_FILES}
)

add_library(utils_lib src/utils/utils.cpp)
target_include_directories(utils_lib PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(utils_lib PUBLIC Boost::uuid)

add_library(wal_lib src/master/wal_manager.cpp ${PROTO_HDRS})

# 秘訣 2: 告訴編譯器要去 build/ 目錄 (BINARY_DIR) 裡面尋找產生的 wal_record.pb.h
target_include_directories(wal_lib PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/src
    "${CMAKE_CURRENT_BINARY_DIR}"  # <--- 就是少了這一行！
)

# 連結外部套件
target_link_libraries(wal_lib
    PRIVATE
        Crc32c::crc32c
        protobuf::libprotobuf
)

add_library(threadpool_lib src/utils/thread_pool.cpp)
target_include_directories(threadpool_lib PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)

# generate executable
add_executable(chunkserver 
                src/chunkserver/chunkserver.cpp 
                src/chunkserver/chunkserver_main.cpp 
                src/fs/local_file_system.cpp 
                src/chunkserver/staging_buffer.cpp ${PROTO_SRCS} ${GRPC_SRCS})
# link required libraries
target_link_libraries(chunkserver PRIVATE gRPC::grpc++ protobuf::libprotobuf )
# add build to search path so that #include "mini_fs.grpc.pb.h" can work
target_include_directories(chunkserver PRIVATE 
                        "${CMAKE_CURRENT_BINARY_DIR}" 
                        "${CMAKE_SOURCE_DIR}/src"
                        ${CMAKE_CURRENT_SOURCE_DIR}/chunkserver
                        )

add_executable(master 
                src/master/master.cpp 
                src/master/master_main.cpp
                src/master/namespace_manager.cpp
                src/master/coroutine_timer_queue.cpp
                src/master/chunk_manager.cpp
                src/utils/thread_pool.cpp
                src/master/cow_coordinator.cpp
                ${PROTO_SRCS} ${GRPC_SRCS})
target_link_libraries(master PRIVATE gRPC::grpc++ protobuf::libprotobuf wal_lib utils_lib)
target_include_directories(master PRIVATE "${CMAKE_CURRENT_BINARY_DIR}" 
                        "${CMAKE_SOURCE_DIR}/src" 
                        ${CMAKE_CURRENT_SOURCE_DIR}/master
                        )

add_executable(client 
                src/client/client.cpp 
                src/client/client_main.cpp 
                src/client/command_line_interface.cpp ${PROTO_SRCS} ${GRPC_SRCS})
target_link_libraries(client PRIVATE gRPC::grpc++ protobuf::libprotobuf utils_lib)
target_include_directories(client PRIVATE "${CMAKE_CURRENT_BINARY_DIR}" "${CMAKE_SOURCE_DIR}/src" ${CMAKE_CURRENT_SOURCE_DIR}/client)

add_executable(main main.cpp)
target_include_directories(main PRIVATE "${CMAKE_CURRENT_BINARY_DIR}" "${CMAKE_SOURCE_DIR}/src" )



enable_testing()

# find gtest package
find_package(GTest CONFIG REQUIRED)

# 3. 建立測試用的執行檔 (假設我們等下把測試代碼放在 tests 資料夾裡)
add_executable(mini_fs_unit_tests
                tests/unit/master_test.cpp
                tests/unit/chunkserver_test.cpp
                tests/unit/namespace_manager_test.cpp
                tests/unit/client_test.cpp
                tests/unit/command_line_interface_test.cpp
                tests/unit/staging_buffer_test.cpp
                tests/unit/wal_manager_test.cpp
                tests/unit/logger_test.cc
                tests/unit/coroutine_timer_queue_test.cpp
                tests/unit/chunk_manager_test.cpp
                tests/unit/cow_coordinator_test.cpp
                tests/unit/thread_pool_test.cpp
                src/master/master.cpp
                src/chunkserver/chunkserver.cpp
                src/master/namespace_manager.cpp
                src/fs/local_file_system.cpp
                src/client/client.cpp
                src/client/command_line_interface.cpp
                src/chunkserver/staging_buffer.cpp
                src/master/wal_manager.cpp
                src/master/coroutine_timer_queue.cpp
                src/master/chunk_manager.cpp
                src/master/cow_coordinator.cpp
                src/utils/thread_pool.cpp
                ${PROTO_SRCS} ${GRPC_SRCS}

    )

# 4. 連結 gtest 函式庫，以及原本的 gRPC 依賴
target_link_libraries(mini_fs_unit_tests PRIVATE
    GTest::gtest
    GTest::gtest_main
    gRPC::grpc++
    GTest::gmock
    utils_lib
    wal_lib
    threadpool_lib
)
target_include_directories(mini_fs_unit_tests PRIVATE src "${CMAKE_CURRENT_BINARY_DIR}" ${CMAKE_CURRENT_SOURCE_DIR}/master ${CMAKE_CURRENT_SOURCE_DIR}/client ${CMAKE_CURRENT_SOURCE_DIR}/chunkserver ${CMAKE_CURRENT_SOURCE_DIR}/tests)

# 5. 註冊測試給 CTest (CMake 內建的測試跑者)
add_test(NAME mini_fs_unit_tests COMMAND mini_fs_unit_tests)


add_executable(mini_fs_integration_tests
                tests/integration/local_file_system_integration_test.cpp
                tests/integration/master_integration_test.cpp
                src/master/master.cpp
                src/master/chunk_manager.cpp
                src/chunkserver/chunkserver.cpp
                src/master/namespace_manager.cpp
                src/fs/local_file_system.cpp
                src/client/client.cpp
                src/client/command_line_interface.cpp
                src/chunkserver/staging_buffer.cpp
                src/master/wal_manager.cpp
                src/utils/thread_pool.cpp
                src/master/cow_coordinator.cpp
                src/master/coroutine_timer_queue.cpp
                ${PROTO_SRCS} ${GRPC_SRCS}
    )

target_link_libraries(mini_fs_integration_tests
    PRIVATE
    GTest::gtest_main
    GTest::gmock
    gRPC::grpc++
    utils_lib
    wal_lib
)

target_include_directories(mini_fs_integration_tests PRIVATE src "${CMAKE_CURRENT_BINARY_DIR}" ${CMAKE_CURRENT_SOURCE_DIR}/src ${CMAKE_CURRENT_SOURCE_DIR}/master ${CMAKE_CURRENT_SOURCE_DIR}/client ${CMAKE_CURRENT_SOURCE_DIR}/chunkserver ${CMAKE_CURRENT_SOURCE_DIR}/tests)
add_test(NAME mini_fs_integration_tests COMMAND mini_fs_integration_tests)


add_executable(mini_fs_system_tests 
    tests/system/mini_fs_end_to_end_test.cpp
    src/master/master.cpp
    src/master/chunk_manager.cpp
    src/master/namespace_manager.cpp
    src/chunkserver/chunkserver.cpp
    src/client/client.cpp
    src/fs/local_file_system.cpp
    src/chunkserver/staging_buffer.cpp
    src/master/cow_coordinator.cpp
    src/utils/thread_pool.cpp
    src/master/coroutine_timer_queue.cpp
    ${PROTO_SRCS}
    ${GRPC_SRCS}
)

target_link_libraries(mini_fs_system_tests
    PRIVATE
    GTest::gtest_main
    GTest::gmock
    gRPC::grpc++
    utils_lib
    wal_lib
)

target_include_directories(mini_fs_system_tests PRIVATE src "${CMAKE_CURRENT_BINARY_DIR}" ${CMAKE_CURRENT_SOURCE_DIR}/src ${CMAKE_CURRENT_SOURCE_DIR}/master ${CMAKE_CURRENT_SOURCE_DIR}/client ${CMAKE_CURRENT_SOURCE_DIR}/chunkserver ${CMAKE_CURRENT_SOURCE_DIR}/tests)
add_test(NAME mini_fs_system_tests COMMAND mini_fs_system_tests)