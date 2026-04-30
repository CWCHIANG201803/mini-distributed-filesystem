#include <iostream>
#include <thread>
#include "chunkserver.h"
#include <grpcpp/grpcpp.h>
#include "logger.h"
#include "local_file_system.h"

int main(int argc, char *argv[])
{
    // 1. 參數防呆檢查
    if (argc != 3)
    {
        LOG_ERROR("Usage: ./chunkserver_main <master_ip> <my_public_ip>");
        LOG_ERROR("Example: ./chunkserver_main master:50051 chunkserver1:50052");
        return -1;
    }

    std::string masterAddr = argv[1]; // like master:50051
    std::string myAddr = argv[2];     // chunkserver1:50052

    LOG_INFO("=== Starting ChunkServer ===");
    LOG_INFO("Connecting to Master at: " << masterAddr);
    LOG_INFO("My public address is: " << myAddr);

    auto realFS = std::make_shared<LocalFileSystem>();
    auto channel = grpc::CreateChannel(masterAddr, grpc::InsecureChannelCredentials());
    ChunkServer chunkServer(channel, myAddr, realFS);

    std::string listenAddress = "0.0.0.0:50051";
    size_t colonPos = myAddr.find_last_of(':');
    if (colonPos != std::string::npos)
    {
        // 切割出冒號後面的所有字元 (即 Port 號)
        std::string port = myAddr.substr(colonPos + 1);
        // 組合成 0.0.0.0:<Port>
        listenAddress = "0.0.0.0:" + port;
    }

    // 【關鍵修正 1】ChunkServer 也要當 Server，開門迎接 Client 的連線！
    grpc::ServerBuilder builder;
    builder.AddListeningPort(listenAddress, grpc::InsecureServerCredentials());
    builder.RegisterService(&chunkServer);
    std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
    LOG_INFO("[System] ChunkServer listening on " << myAddr);

    std::thread heartbeatThread([&]()
                                { chunkServer.Start(); });

    server->Wait();
    heartbeatThread.join();

    return 0;
}