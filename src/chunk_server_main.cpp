#include <iostream>
#include <thread>
#include "chunk_server.h"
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

    std::string master_addr = argv[1]; // like master:50051
    std::string my_addr = argv[2];     // chunkserver1:50052

    LOG_INFO("=== Starting ChunkServer ===");
    LOG_INFO("Connecting to Master at: " << master_addr);
    LOG_INFO("My public address is: " << my_addr);

    auto real_fs = std::make_shared<LocalFileSystem>();
    auto channel = grpc::CreateChannel(master_addr, grpc::InsecureChannelCredentials());
    ChunkServer chunk_server(channel, my_addr, real_fs);

    std::string listen_address = "0.0.0.0:50051";
    size_t colonPos = my_addr.find_last_of(':');
    if (colonPos != std::string::npos)
    {
        // 切割出冒號後面的所有字元 (即 Port 號)
        std::string port = my_addr.substr(colonPos + 1);
        // 組合成 0.0.0.0:<Port>
        listen_address = "0.0.0.0:" + port;
    }

    // 【關鍵修正 1】ChunkServer 也要當 Server，開門迎接 Client 的連線！
    grpc::ServerBuilder builder;
    builder.AddListeningPort(listen_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&chunk_server);
    std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
    LOG_INFO("[System] ChunkServer listening on " << my_addr);

    std::thread heartbeat_thread([&]()
                                 { chunk_server.Start(); });

    server->Wait();
    heartbeat_thread.join();

    return 0;
}