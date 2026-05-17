cmake_minimum_required(VERSION 3.19)
project(Mini_FS LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# 1. 尋找 gRPC 與 Protobuf 套件
find_package(gRPC CONFIG REQUIRED)
find_package(Protobuf CONFIG REQUIRED)

# 2. 定義 proto 檔案路徑與生成的 C++ 檔案路徑
set(PROTO_FILE "${CMAKE_CURRENT_SOURCE_DIR}/mini_fs.proto")
set(PROTO_SRC "${CMAKE_CURRENT_BINARY_DIR}/mini_fs.pb.cc")
set(PROTO_HDR "${CMAKE_CURRENT_BINARY_DIR}/mini_fs.pb.h")
set(GRPC_SRC "${CMAKE_CURRENT_BINARY_DIR}/mini_fs.grpc.pb.cc")
set(GRPC_HDR "${CMAKE_CURRENT_BINARY_DIR}/mini_fs.grpc.pb.h")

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

# generate executable
add_executable(chunkserver src/chunkserver.cpp src/chunkserver_main.cpp ${PROTO_SRC} ${GRPC_SRC})
# link required libraries
target_link_libraries(chunkserver PRIVATE gRPC::grpc++ protobuf::libprotobuf)
# add build to search path so that #include "mini_fs.grpc.pb.h" can work
target_include_directories(chunkserver PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")

add_executable(master src/master.cpp src/master_main.cpp ${PROTO_SRC} ${GRPC_SRC})
target_link_libraries(master PRIVATE gRPC::grpc++ protobuf::libprotobuf)
target_include_directories(master PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")



add_executable(main main.cpp)