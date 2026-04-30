#include <iostream>
#include <thread>
#include <vector>
#include <memory>
#include <chrono>
#include <grpcpp/grpcpp.h>

#include "master.h"
#include "chunk_server.h"
#include "client.h"
#include "logger.h"
#include "local_file_system.h"

void RunMaster()
{
    std::string server_address("127.0.0.1:50051"); // Master 綁定 50051
    Master master_service;

    grpc::ServerBuilder builder;
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&master_service);

    std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
    LOG_INFO("[System] Master Server listening on " << server_address);
    server->Wait();
}

void RunChunkServer(const std::string &my_address)
{
    std::this_thread::sleep_for(std::chrono::seconds(1)); // 等 Master 準備好

    auto channel = grpc::CreateChannel("127.0.0.1:50051", grpc::InsecureChannelCredentials());
    auto realFS = std::make_shared<LocalFileSystem>();
    ChunkServer chunk_server(channel, my_address, realFS);

    // 【關鍵修正 1】ChunkServer 也要當 Server，開門迎接 Client 的連線！
    grpc::ServerBuilder builder;
    builder.AddListeningPort(my_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&chunk_server);
    std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
    LOG_INFO("[System] ChunkServer listening on " << my_address);

    // 【關鍵修正 2】同時處理 gRPC 監聽 與 心跳迴圈
    // 假設 chunk_server.Start() 是一個 while(true) 的心跳迴圈
    // 我們需要把它放進獨立執行緒，否則會卡住 server->Wait()
    std::thread heartbeat_thread([&]()
                                 { chunk_server.Start(); });

    server->Wait();
    heartbeat_thread.join();
}

void RunClient()
{
    // 等待 Master 和所有 ChunkServer 都就緒
    std::this_thread::sleep_for(std::chrono::seconds(3));

    auto channel = grpc::CreateChannel("127.0.0.1:50051", grpc::InsecureChannelCredentials());
    Client client(channel, "Client-VIP");

    std::string file_name = "/a/b/c.txt";
    LOG_INFO(">>> Client 開始建立檔案...");
    if (client.CreateFile(file_name))
    {
        std::string chunk_handle = client.GetChunkHandle(file_name);
        std::vector<std::string> replica_locations = client.GetReplicas(file_name);

        std::string data = "Hello, GFS In-Process World!";
        LOG_INFO(">>> Client 開始寫入資料到: " << replica_locations[0]);
        client.WriteChunk(chunk_handle, replica_locations[0], 0, data);
    }
}

int main()
{
    LOG_INFO("=== Starting GFS Lite Cluster ===");

    std::thread master_thread(RunMaster);

    std::vector<std::thread> cs_threads;
    for (int i = 1; i <= 3; ++i)
    {
        // 【關鍵修正 3】給每個 ChunkServer 真實的 127.0.0.1，並分配獨立的 Port (50052, 50053, 50054)
        std::string real_ip = "127.0.0.1:5005" + std::to_string(1 + i);
        cs_threads.emplace_back(RunChunkServer, real_ip);
    }

    std::thread client_thread(RunClient);

    master_thread.join();
    for (auto &t : cs_threads)
        t.join();
    client_thread.join();

    return 0;
}