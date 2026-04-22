#include <iostream>
#include <grpcpp/grpcpp.h>
// 引入由 gfs.proto 自動生成的標頭檔
#include "gfs.grpc.pb.h"

void setupRequest(gfs::HeartbeatRequest &req)
{
    req.set_chunkserver_id("192.168.1.100:50051");
    req.set_total_space(1024 * 1024 * 1024); // 1GB
    req.set_used_space(0);
}

int main()
{
    std::cout << "GFS ChunkServer is starting..." << std::endl;
    std::cout << "gRPC version: " << grpc::Version() << std::endl;

    // 測試實例化我們剛剛在 proto 定義的 Request
    gfs::HeartbeatRequest request;
    setupRequest(request);

    std::cout
        << "Successfully created HeartbeatRequest for: "
        << request.chunkserver_id() << std::endl;

    return 0;
}