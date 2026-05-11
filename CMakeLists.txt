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
find_package(Crc32c CONFIG REQUIRED)
find_package(gRPC CONFIG REQUIRED)
find_package(Protobuf CONFIG REQUIRED)
find_package(Boost REQUIRED COMPONENTS uuid)


# 2. 定義 proto 檔案路徑與生成的 C++ 檔案路徑
# 將你所有的 proto 檔案列在這裡
set(PROTO_FILES 
    "${CMAKE_CURRENT_SOURCE_DIR}/gfs.proto"
    "${CMAKE_CURRENT_SOURCE_DIR}/wal_record.proto"
)

# 定義生成出來的標準 Protobuf 檔案 (每個 proto 都會產生一組)
set(PROTO_SRCS 
    "${CMAKE_CURRENT_BINARY_DIR}/gfs.pb.cc"
    "${CMAKE_CURRENT_BINARY_DIR}/wal_record.pb.cc"
)
set(PROTO_HDRS 
    "${CMAKE_CURRENT_BINARY_DIR}/gfs.pb.h"
    "${CMAKE_CURRENT_BINARY_DIR}/wal_record.pb.h"
)

# 定義生成出來的 gRPC 檔案 (只針對有 service 的 proto)
set(GRPC_SRCS "${CMAKE_CURRENT_BINARY_DIR}/gfs.grpc.pb.cc")
set(GRPC_HDRS "${CMAKE_CURRENT_BINARY_DIR}/gfs.grpc.pb.h")

# ==========================================
# 3. 告訴 CMake 如何把 .proto 編譯成 .cc 和 .h
# ==========================================
add_custom_command(
    OUTPUT ${PROTO_SRCS} ${PROTO_HDRS} ${GRPC_SRCS} ${GRPC_HDRS}
    COMMAND protobuf::protoc
    ARGS --grpc_out="${CMAKE_CURRENT_BINARY_DIR}"
         --cpp_out="${CMAKE_CURRENT_BINARY_DIR}"
         -I "${CMAKE_CURRENT_SOURCE_DIR}"
         --plugin=protoc-gen-grpc="$<TARGET_FILE:gRPC::grpc_cpp_plugin>"
         ${PROTO_FILES}   # 一次把所有 proto 檔餵給編譯器
    DEPENDS ${PROTO_FILES}
)

add_library(staging_buffer src/staging_buffer.cpp)
target_include_directories(staging_buffer PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)

add_library(common_lib src/common/utils.cpp)
target_include_directories(common_lib PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(common_lib PUBLIC Boost::uuid)

add_library(wal_lib src/wal_manager.cpp ${PROTO_HDRS})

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

add_executable(chunkserver src/chunk_server_main.cpp src/chunk_server.cpp src/local_file_system.cpp ${PROTO_SRCS} ${GRPC_SRCS})
target_link_libraries(chunkserver PRIVATE gRPC::grpc++ protobuf::libprotobuf staging_buffer)
target_include_directories(chunkserver PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")

add_executable(master src/master_main.cpp src/master.cpp src/namespace_manager.cpp ${PROTO_SRCS} ${GRPC_SRCS})
target_link_libraries(master PRIVATE gRPC::grpc++ protobuf::libprotobuf wal_lib)
target_include_directories(master PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")


add_executable(client src/client_main.cpp src/client.cpp src/command_line_interface.cpp ${PROTO_SRCS} ${GRPC_SRCS})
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
    ${PROTO_SRCS}
    ${GRPC_SRCS}
)

# 確保你的 target 有連結到 gRPC 和 GTest 的函式庫
target_link_libraries(mini_ds_unit_test
    PRIVATE
    GTest::gtest_main
    GTest::gmock  # <--- Add gmock library
    gRPC::grpc++
    protobuf::libprotobuf
    common_lib
    Crc32c::crc32c
    wal_lib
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
    ${PROTO_SRCS}
    ${GRPC_SRCS}
)

target_link_libraries(mini_ds_main
    PRIVATE
    gRPC::grpc++
    protobuf::libprotobuf
    common_lib
    wal_lib
)

target_include_directories(mini_ds_main PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")


# === integration test===
add_executable(mini_ds_integration_test
    tests/integration/local_file_system_test.cpp
    tests/integration/wal_manager_test.cpp
    tests/integration/master_integration_test.cpp
    src/master.cpp
    src/namespace_manager.cpp
    src/chunk_server.cpp
    src/client.cpp
    src/local_file_system.cpp
    src/staging_buffer.cpp
    src/wal_manager.cpp
    ${PROTO_SRCS}
    ${GRPC_SRCS}
)
target_link_libraries(mini_ds_integration_test
    PRIVATE
    GTest::gtest_main
    GTest::gmock
    gRPC::grpc++
    protobuf::libprotobuf
    common_lib
    wal_lib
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
    ${PROTO_SRCS}
    ${GRPC_SRCS}
)
target_link_libraries(mini_ds_system_tests
    PRIVATE
    GTest::gtest_main
    GTest::gmock
    gRPC::grpc++
    protobuf::libprotobuf
    common_lib
    wal_lib
)

target_include_directories(mini_ds_system_tests PRIVATE src "${CMAKE_CURRENT_BINARY_DIR}")
target_include_directories(mini_ds_system_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
gtest_discover_tests(mini_ds_system_tests)
