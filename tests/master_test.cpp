#include "master.h"

#include <gtest/gtest.h>

using namespace mini_fs;

// 測試 Master 類別的初始化是否正常
TEST(MasterTest, InitializationTest) {
  // 1. 準備被測試的物件
  Master master;
  // 2. 準備 gRPC 函式需要的三個參數
  grpc::ServerContext context;
  mini_fs::HeartbeatRequest request;
  mini_fs::HeartbeatReply reply;
  request.set_chunkserver_id("192.168.0.1:50051");
  ::grpc::Status status = master.SendHeartbeat(&context, &request, &reply);
  EXPECT_TRUE(status.ok());
  EXPECT_TRUE(reply.success());
}

// 之後我們可以寫一個測試：手動餵一個 HeartbeatRequest 給 Master，
// 然後檢查它的 ChunkServerInfo map 裡面有沒有成功新增這台機器的狀態。