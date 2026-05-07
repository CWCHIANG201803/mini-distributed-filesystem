cmake_minimum_required(VERSION 3.19)
project(MiniDistributedFileSystem CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# For code coverage
option(ENABLE_COVERAGE "Enable code coverage reporting" OFF)

if(ENABLE_COVERAGE)
    message(STATUS "Code coverage is ENABLED")
    # GCC 和 Clang 都通用的 coverage 參數
    add_compile_options(--coverage -O0 -g)
    add_link_options(--coverage)
endif()

# 1. 尋找 gRPC 與 Protobuf 套件
find_package(gRPC CONFIG REQUIRED)
find_package(Protobuf CONFIG REQUIRED)
find_package(Boost REQUIRED COMPONENTS uuid)


# 2. 定義 proto 檔案路徑與生成的 C++ 檔案路徑
set(PROTO_FILE "${CMAKE_CURRENT_SOURCE_DIR}/gfs.proto")
set(PROTO_SRC "${CMAKE_CURRENT_BINARY_DIR}/gfs.pb.cc")
set(PROTO_HDR "${CMAKE_CURRENT_BINARY_DIR}/gfs.pb.h")
set(GRPC_SRC "${CMAKE_CURRENT_BINARY_DIR}/gfs.grpc.pb.cc")
set(GRPC_HDR "${CMAKE_CURRENT_BINARY_DIR}/gfs.grpc.pb.h")

# 3. 告訴 CMake 如何把 .proto 編譯成 .cc 和 .h (這段是 gRPC 官方標準寫法)
add_custom_command(
    OUTPUT "${PROTO_SRC}" "${PROTO_HDR}" "${GRPC_SRC}" "${GRPC_HDR}"
    COMMAND protobuf::protoc
    ARGS --grpc_out="${CMAKE_CURRENT_BINARY_DIR}"
         --cpp_out="${CMAKE_CURRENT_BINARY_DIR}"
         -I "${CMAKE_CURRENT_SOURCE_DIR}"
         --plugin=protoc-gen-grpc="$<TARGET_FILE:gRPC::grpc_cpp_plugin>"
         "${PROTO_FILE}"
    DEPENDS "${PROTO_FILE}"
)

add_library(staging_buffer src/staging_buffer.cpp)
target_include_directories(staging_buffer PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)

add_library(common_lib src/common/utils.cpp)
target_include_directories(common_lib PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(common_lib PUBLIC Boost::uuid)

add_executable(chunkserver src/chunk_server_main.cpp src/chunk_server.cpp src/local_file_system.cpp ${PROTO_SRC} ${GRPC_SRC})
target_link_libraries(chunkserver PRIVATE gRPC::grpc++ protobuf::libprotobuf staging_buffer)
target_include_directories(chunkserver PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")

add_executable(master src/master_main.cpp src/master.cpp src/namespace_manager.cpp ${PROTO_SRC} ${GRPC_SRC})
target_link_libraries(master PRIVATE gRPC::grpc++ protobuf::libprotobuf)
target_include_directories(master PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")


add_executable(client src/client_main.cpp src/client.cpp src/command_line_interface.cpp ${PROTO_SRC} ${GRPC_SRC})
target_link_libraries(client PRIVATE common_lib gRPC::grpc++ protobuf::libprotobuf)
target_include_directories(client PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")
include(CTest)

enable_testing()

# find gtest package
find_package(GTest CONFIG REQUIRED)

add_executable(mini_ds_unit_test
    tests/unit/master_test.cpp
    tests/unit/namespace_manager_test.cpp
    tests/unit/chunkserver_test.cpp
    tests/unit/client_test.cpp
    tests/unit/command_line_interface_test.cpp
    tests/unit/staging_buffer_test.cpp
    src/master.cpp
    src/namespace_manager.cpp
    src/chunk_server.cpp
    src/client.cpp
    src/command_line_interface.cpp
    src/staging_buffer.cpp
    ${PROTO_SRC}
    ${GRPC_SRC}
)

# 確保你的 target 有連結到 gRPC 和 GTest 的函式庫
target_link_libraries(mini_ds_unit_test
    PRIVATE
    GTest::gtest_main
    GTest::gmock  # <--- Add gmock library
    gRPC::grpc++
    protobuf::libprotobuf
    common_lib
)
target_include_directories(mini_ds_unit_test PRIVATE src "${CMAKE_CURRENT_BINARY_DIR}")
target_include_directories(mini_ds_unit_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
include(GoogleTest)
gtest_discover_tests(mini_ds_unit_test)

# 5. 註冊測試給 CTest (CMake 內建的測試跑者)
add_test(NAME GfsLiteTests COMMAND mini_ds_unit_test)

# ==========================================================
# 2. 編譯真正的主程式執行檔 (新增這個區塊)
# ==========================================================
add_executable(mini_ds_main
    src/main.cpp
    src/master.cpp
    src/namespace_manager.cpp
    src/chunk_server.cpp
    src/client.cpp
    src/local_file_system.cpp
    src/staging_buffer.cpp
    ${PROTO_SRC}
    ${GRPC_SRC}
)

target_link_libraries(mini_ds_main
    PRIVATE
    gRPC::grpc++
    protobuf::libprotobuf
    common_lib
)

target_include_directories(mini_ds_main PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")


# === integration test===
add_executable(mini_ds_integration_test
    tests/integration/local_file_system_test.cpp
    src/master.cpp
    src/namespace_manager.cpp
    src/chunk_server.cpp
    src/client.cpp
    src/local_file_system.cpp
    src/staging_buffer.cpp
    ${PROTO_SRC}
    ${GRPC_SRC}
)
target_link_libraries(mini_ds_integration_test
    PRIVATE
    GTest::gtest_main
    GTest::gmock
    gRPC::grpc++
    protobuf::libprotobuf
    common_lib
)
target_include_directories(mini_ds_integration_test PRIVATE src "${CMAKE_CURRENT_BINARY_DIR}")
target_include_directories(mini_ds_integration_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
gtest_discover_tests(mini_ds_integration_test)


# system testing
add_executable(mini_ds_system_tests 
    tests/system/mini_ds_e2e_test.cpp
    src/master.cpp
    src/namespace_manager.cpp
    src/chunk_server.cpp
    src/client.cpp
    src/local_file_system.cpp
    src/staging_buffer.cpp
    ${PROTO_SRC}
    ${GRPC_SRC}
)
target_link_libraries(mini_ds_system_tests
    PRIVATE
    GTest::gtest_main
    GTest::gmock
    gRPC::grpc++
    protobuf::libprotobuf
    common_lib
)

target_include_directories(mini_ds_system_tests PRIVATE src "${CMAKE_CURRENT_BINARY_DIR}")
target_include_directories(mini_ds_system_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
gtest_discover_tests(mini_ds_system_tests)
