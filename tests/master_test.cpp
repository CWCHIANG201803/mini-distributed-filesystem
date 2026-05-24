#include "master.h"

#include <gtest/gtest.h>

#include "utils/logger.h"

using namespace mini_fs;

class MasterServiceTest : public ::testing::Test {
 protected:
  // Variables here will be freshly instantiated before each TEST_F runs,
  // ensuring complete isolation between test cases.
  Master master_;
  grpc::ServerContext context_;
  mini_fs::CreateFileRequest request_;
  mini_fs::CreateFileReply reply_;

  // Use constructor to change state
  // Why? Under the context of testing, confirming existance of chunkserver
  // distracts the purpose of testing.
  MasterServiceTest() : master_(false) {}

  // SetUp() runs automatically before each TEST_F
  void SetUp() override {
    // disable log display
    Logger::enable_info = false;
    Logger::enable_error = false;
    // Set default request parameters
    request_.set_filename("/client/data.txt");
  }

  // Helper function to simulate ChunkServers sending heartbeats
  void RegisterFakeChunkServers(int count) {
    for (int i = 1; i <= count; ++i) {
      grpc::ServerContext hb_context;
      mini_fs::HeartbeatRequest hb_req;
      mini_fs::HeartbeatReply hb_reply;
      hb_req.set_chunkserver_id("192.168.0." + std::to_string(100 + i) +
                                ":50051");
      master_.SendHeartbeat(&hb_context, &hb_req, &hb_reply);
    }
  }
};

// ===================================================================
// Test: Heartbeat message can be processed successfully
// ===================================================================
TEST_F(MasterServiceTest, ProcessHeartbeatSuccessfully) {
  // Arrange: Prepare local variables specifically for the Heartbeat RPC
  // Note: We use local variables here because the fixture's variables
  // are for CreateFile.
  grpc::ServerContext context;
  mini_fs::HeartbeatRequest request;
  mini_fs::HeartbeatReply reply;

  request.set_chunkserver_id("192.168.0.1:50051");

  // Act: Call the SendHeartbeat RPC on the shared, clean master_ instance
  ::grpc::Status status = master_.SendHeartbeat(&context, &request, &reply);

  // Assert: Network status should be OK and business logic should return
  // success
  EXPECT_TRUE(status.ok());
  EXPECT_TRUE(reply.success());
}

// ===================================================================
// Test: Single Responsibility - Fail when no ChunkServers are available
// ===================================================================
TEST_F(MasterServiceTest, CreateFile_FailsWhenNoChunkServers) {
  // Act: Call CreateFile without registering any ChunkServers
  grpc::Status status = master_.CreateFile(&context_, &request_, &reply_);

  // Assert: Network is OK, but business logic should fail
  EXPECT_TRUE(status.ok());
  EXPECT_FALSE(reply_.success());
}

// ===================================================================
// Test: Single Responsibility - Succeed when enough ChunkServers exist
// ===================================================================
TEST_F(MasterServiceTest, CreateFile_SucceedsWithEnoughChunkServers) {
  // Arrange: Register 3 fake ChunkServers
  RegisterFakeChunkServers(3);

  // Act (The fake client sends the create file request)
  grpc::Status status = master_.CreateFile(&context_, &request_, &reply_);

  // Assert: Both network and business logic should succeed
  EXPECT_TRUE(status.ok());
  EXPECT_TRUE(reply_.success());
  EXPECT_EQ(reply_.replica_locations_size(), 3);
}

// ===================================================================
// Test: Single Responsibility - Verify Chunk Handle allocation logic
// ===================================================================
TEST_F(MasterServiceTest, CreateFile_AllocatesUniqueChunkHandles) {
  // Arrange
  RegisterFakeChunkServers(3);

  // Act 1: First creation (The fake client sends the create file request)
  master_.CreateFile(&context_, &request_, &reply_);
  EXPECT_EQ(reply_.chunk_handle(), "ch-1000");

  // Act 2: Second creation requires fresh Context and Reply objects
  grpc::ServerContext context2;
  mini_fs::CreateFileReply reply2;
  master_.CreateFile(&context2, &request_, &reply2);

  // Assert: Verify the atomic counter incremented correctly
  EXPECT_EQ(reply2.chunk_handle(), "ch-1001");
}

TEST_F(MasterServiceTest, GetChunkLocationSuccess) {
  // [Arrange]

  RegisterFakeChunkServers(3);
  // 1. 為了讓 Master 能查到資料，你必須先在它的肚子裡塞點東西。
  // 最簡單的做法：直接呼叫 CreateFile 建立一個測試檔案。
  mini_fs::CreateFileRequest create_req;
  create_req.set_filename("/test_read.txt");
  create_req.set_chunkindex(0);
  mini_fs::CreateFileReply create_reply;
  grpc::ServerContext create_context;
  auto create_status =
      master_.CreateFile(&create_context, &create_req, &create_reply);

  ASSERT_TRUE(create_status.ok());
  ASSERT_TRUE(create_reply.success())
      << "Fail to CreateFile, it may be due to insufficient chunkservers.";

  // 記住建立時產生的 chunk_handle
  std::string expected_handle = create_reply.chunk_handle();

  // [Act]
  // 2. 現在來測試我們的目標：GetChunkLocation
  mini_fs::GetChunkLocationRequest req;
  req.set_filename("/test_read.txt");
  req.set_chunk_index(0);
  mini_fs::GetChunkLocationReply reply;
  grpc::ServerContext context;

  auto status = master_.GetChunkLocation(&context, &req, &reply);

  // [Assert]
  // 3. 驗證查表結果！
  EXPECT_TRUE(status.ok());
  EXPECT_EQ(reply.chunk_handle(), expected_handle);
  EXPECT_GT(reply.secondary_locations_size(), 0);  // 確保有拿到至少一個 IP
}

TEST_F(MasterServiceTest, GetChunkLocationFileNotFound) {
  // [Arrange]
  // 什麼都不做，Master 裡面現在是空的。

  // [Act]
  mini_fs::GetChunkLocationRequest req;
  req.set_filename("/ghost_file.txt");  // 隨便問一個不存在的檔名
  req.set_chunk_index(0);
  mini_fs::GetChunkLocationReply reply;
  grpc::ServerContext context;

  auto status = master_.GetChunkLocation(&context, &req, &reply);

  // [Assert]
  // 驗證 Master 夠不夠聰明，會不會擋下這個錯誤
  EXPECT_FALSE(status.ok());
  // 建議在實作時回傳 NOT_FOUND，讓 Client 知道是檔案不存在
  EXPECT_EQ(status.error_code(), grpc::StatusCode::NOT_FOUND);
}