#include <gtest/gtest.h>
#include "master.h"
#include <grpcpp/grpcpp.h>

// 測試 Master 類別的初始化是否正常
TEST(MasterTest, InitializationTest)
{
    // 1. 準備被測試的物件
    Master master;
    // 2. 準備 gRPC 函式需要的三個參數
    grpc::ServerContext context;
    gfs::HeartbeatRequest request;
    gfs::HeartbeatReply reply;
    request.set_chunkserver_id("192.168.0.1:50051");
    ::grpc::Status status = master.SendHeartbeat(&context, &request, &reply);
    EXPECT_TRUE(status.ok());
    EXPECT_TRUE(reply.success());
}

// 測試 Master 內部的目錄樹路徑解析引擎
TEST(MasterTest, PathResolutionTest)
{
    NamespaceManager manager;

    // 1. 測試建立深層目錄 (應該要自動建立 /user 和 /jiang)
    auto dir_node = manager.CreateNode("/user/jiang", NodeType::DIRECTORY);
    EXPECT_NE(dir_node, nullptr); // 確保回傳不是空指標
    EXPECT_EQ(dir_node->type, NodeType::DIRECTORY);

    // 2. 測試在現有目錄下建立檔案
    auto file_node = manager.CreateNode("/user/jiang/data.txt", NodeType::FILE);
    EXPECT_NE(file_node, nullptr);
    EXPECT_EQ(file_node->type, NodeType::FILE);

    // 3. 測試尋找存在的檔案
    auto found_node = manager.FindNode("/user/jiang/data.txt");
    EXPECT_NE(found_node, nullptr);
    EXPECT_EQ(found_node->type, NodeType::FILE);

    // 4. 測試尋找存在的目錄
    auto found_dir = manager.FindNode("/user");
    EXPECT_NE(found_dir, nullptr);
    EXPECT_EQ(found_dir->type, NodeType::DIRECTORY);

    // 5. 測試尋找「不存在」的檔案
    auto not_found = manager.FindNode("/user/fake.txt");
    EXPECT_EQ(not_found, nullptr); // 找不到應該要回傳 nullptr
}

// 測試 Master 的 gRPC 介面：CreateFile
TEST(MasterServiceTest, CreateFileRpcTest)
{
    Master master; // 我們的待測物 (System Under Test)

    // 1. 準備 gRPC 必備的三本柱：Context, Request, Reply
    grpc::ServerContext context;
    gfs::CreateFileRequest request;
    gfs::CreateFileReply reply;

    // 2. 設定 Client 想要建立的檔名
    // (這裡會用到 gRPC 自動生出來的 setter)
    request.set_filename("/client/app/config.json");

    // 3. 模擬接收到 RPC 呼叫 (直接呼叫 C++ 函式，不走真實網路)
    grpc::Status status = master.CreateFile(&context, &request, &reply);

    // 4. 驗證 gRPC 的網路狀態是否正常
    EXPECT_TRUE(status.ok());

    // 5. 驗證我們的業務邏輯 (NamespaceManager) 是否成功建立
    EXPECT_TRUE(reply.success());

    // 6. 驗證 Master 有沒有正確指派 Chunk 資訊 (驗證我們寫死的假資料)
    EXPECT_EQ(reply.chunk_handle(), "chunk-9527");

    // 驗證 repeated 欄位的數量與內容
    EXPECT_EQ(reply.replica_locations_size(), 2);
    EXPECT_EQ(reply.replica_locations(0), "192.168.0.101:50051");
    EXPECT_EQ(reply.replica_locations(1), "192.168.0.102:50051");
}