#include <iostream>
#include <thread>
#include <vector>
#include <memory>
#include <chrono>
#include <grpcpp/grpcpp.h>

#include "master.h"
#include "chunkserver.h"
#include "client.h"
#include "logger.h"
#include "local_file_system.h"

// 啟動 Master 節點的函式
void RunMaster()
{
    std::string server_address("0.0.0.0:50051");
    Master master_service;

    grpc::ServerBuilder builder;
    // 設定 Master 監聽的 Port
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&master_service);

    std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
    LOG_INFO("🚀 [System] Master Server listening on " << server_address);

    // 讓 Server 持續運行
    server->Wait();
}

void RunClient()
{ // localhost:50051
    auto channel = grpc::CreateChannel("localhost:50051", grpc::InsecureChannelCredentials());
    Client client(channel, "192.168.0.5:50051");

    client.CreateFile("/a/b/c.txt");
}

// 啟動 ChunkServer 節點的函式
void RunChunkServer(const std::string &my_address)
{
    // 稍微等待 1 秒，確保 Master 已經啟動完畢，避免連線失敗狂噴 Error
    std::this_thread::sleep_for(std::chrono::seconds(1));

    // 建立連向 Master 的 Channel
    auto channel = grpc::CreateChannel("localhost:50051", grpc::InsecureChannelCredentials());

    // 實例化 ChunkServer 並傳入自己的假 IP 作為 ID
    ChunkServer chunk_server(channel, my_address, nullptr);

    // 啟動心跳迴圈
    chunk_server.Start();
}

int main()
{
    LOG_INFO("=== Starting GFS Lite Cluster ===");

    // 1. 在背景執行緒啟動 Master
    std::thread master_thread(RunMaster);

    // 2. 在背景執行緒啟動 3 台 ChunkServer
    std::vector<std::thread> cs_threads;
    for (int i = 1; i <= 2; ++i)
    {
        std::string fake_ip = "192.168.0." + std::to_string(100 + i) + ":50051";
        cs_threads.emplace_back(RunChunkServer, fake_ip);
    }

    // 3. launch the client
    std::thread client_thread(RunClient);

    // 4. 阻塞主執行緒，讓背景服務持續運作 (按下 Ctrl+C 結束)
    master_thread.join();
    for (auto &t : cs_threads)
    {
        t.join();
    }
    client_thread.join();

    return 0;
}