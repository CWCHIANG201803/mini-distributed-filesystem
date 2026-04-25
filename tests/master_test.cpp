#include <gtest/gtest.h>
#include "master.h"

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

// 之後我們可以寫一個測試：手動餵一個 HeartbeatRequest 給 Master，
// 然後檢查它的 ChunkServerInfo map 裡面有沒有成功新增這台機器的狀態。