#include "chunkserver.h"

#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>

#include "chunkserver.h"
#include "file_system.h"
#include "utils/logger.h"

using ::testing::_;  // wildcard
using ::testing::DoAll;
using ::testing::Return;
using ::testing::SetArgReferee;

#include "mocks/mock_chunkserver_communicators.h"

namespace mini_fs {
// ===================================================================
// 1. Create Mock Service
// Inherit the gRPC auto-generated Service and use MOCK_METHOD to intercept
// functions
// ===================================================================
class MockMasterService : public MasterService::Service {
 public:
  // Syntax: MOCK_METHOD(return type, function name, (parameter list),
  // (qualifiers)); Get signature of the function and identify: return type,
  // func name, input param
  MOCK_METHOD(::grpc::Status, SendHeartbeat,
              (::grpc::ServerContext * context,
               const ::mini_fs::HeartbeatRequest* request,
               ::mini_fs::HeartbeatReply* response),
              (override));
};

// ===================================================================
// 2. Test Fixture
// Start a "mini fake Server" here so ChunkServer can connect to it
// ===================================================================
class ChunkServerTest : public ::testing::Test {
 protected:
  std::unique_ptr<ChunkServer> chunk_server_;

  void SetUp() override {
    Logger::enable_info = false;
    Logger::enable_error = false;
  }
};

// ===================================================================
// 3. Actual Test Cases
// ===================================================================
TEST_F(ChunkServerTest, SendHeartbeatSuccessfully) {
  // [Arrange: write script]
  // Expect (EXPECT_CALL) mock_master_ to be called SendHeartbeat once
  // (Times(1))

  auto mock_comm = std::make_unique<MockChunkServerMasterCommunicator>();
  EXPECT_CALL(*mock_comm, SendHeartbeat(testing::_, testing::_, testing::_))
      .Times(1)
      .WillOnce([](::grpc::ClientContext* context,
                   const ::mini_fs::HeartbeatRequest& request,
                   ::mini_fs::HeartbeatReply* response) {
        // Verify if ChunkServer obediently sends its own ID over
        EXPECT_EQ(request.chunkserver_id(), "192.168.1.100:50051");

        // Stand-in acting: set return value, pretend Master handled it
        // successfully
        response->set_success(true);
        return ::grpc::Status::OK;
      });

  chunk_server_ = std::make_unique<ChunkServer>(std::move(mock_comm),
                                                "192.168.1.100:50051", nullptr);

  // [Act: start run the target]
  bool result = chunk_server_->SendHeartbeatOnce();

  // [Assert: verify result]
  EXPECT_TRUE(result);  // should receive true
}

// 1. 製造假硬碟 (MockFileSystem)
class MockFileSystem : public IFileSystem {
 public:
  MOCK_METHOD(bool, WriteFile,
              (const std::string& chunk_handle, int offset,
               const std::string& data),
              (override));
  MOCK_METHOD(bool, ReadChunkData,
              (const std::string& chunk_handle, int offset, int length,
               std::string& out_data),
              (override));
};

// 2. 測試治具
class ChunkServerWriteTest : public ::testing::Test {
 protected:
  std::shared_ptr<MockFileSystem> mock_fs_;
  std::unique_ptr<ChunkServer> chunk_server_;

  void SetUp() override {
    mock_fs_ = std::make_shared<MockFileSystem>();
    // 1. 製造一個合法但不會實際對外溝通的 Dummy Channel
    auto dummy_channel =
        grpc::CreateChannel("localhost:0", grpc::InsecureChannelCredentials());
    // 把假硬碟注入給 ChunkServer！完全不碰真實硬碟！
    chunk_server_ = std::make_unique<ChunkServer>(
        std::make_unique<MockChunkServerMasterCommunicator>(),
        "192.168.1.100:50051", mock_fs_);
  }
};

// 3. 王牌測試案例
TEST_F(ChunkServerWriteTest, WriteNewChunkSuccessfully) {
  // [Arrange] 嚴格規範假硬碟會收到什麼參數

  std::string write_string = "Hello Mini Fs!";
  int32_t write_string_bytes = write_string.length();
  EXPECT_CALL(*mock_fs_, WriteFile("/tmp/mini_fs_chunks/chunk-1001", 0,
                                   write_string))
      .Times(1)
      .WillOnce(testing::Return(true));  // 假裝寫入成功

  // stage 1: data flow
  ::grpc::ServerContext push_context;
  mini_fs::PushDataRequest push_req;
  push_req.set_chunk_handle("chunk-1001");
  push_req.set_data_id("test-uuid-999");  // 發一張號碼牌
  push_req.set_data(write_string);
  mini_fs::PushDataReply push_rep;

  // 先打 PushData 讓 Server 把資料存進 StagingBuffer
  chunk_server_->PushData(&push_context, &push_req, &push_rep);
  EXPECT_TRUE(push_rep.success());

  // stage 2 : write data to replica
  ::grpc::ServerContext context;
  mini_fs::WriteChunkRequest write_req;
  write_req.set_chunk_handle("chunk-1001");
  write_req.set_data_id("test-uuid-999");  // 發一張號碼牌
  write_req.set_offset(0);
  mini_fs::WriteChunkReply write_rep;

  // [Act] 呼叫 ChunkServer
  ::grpc::Status status =
      chunk_server_->WriteChunk(&context, &write_req, &write_rep);

  // [Assert] 驗證回傳值
  EXPECT_TRUE(status.ok());
  EXPECT_TRUE(write_rep.success());
  EXPECT_EQ(write_rep.bytes_written(), write_string_bytes);
}

class ChunkServerReadTest : public ::testing::Test {
 protected:
  std::shared_ptr<MockFileSystem> mock_fs_;
  std::unique_ptr<ChunkServer> chunk_server_;
  void SetUp() override {
    mock_fs_ = std::make_shared<MockFileSystem>();
    auto dummy_channel =
        grpc::CreateChannel("localhost:0", grpc::InsecureChannelCredentials());
    chunk_server_ = std::make_unique<ChunkServer>(
        std::make_unique<MockChunkServerMasterCommunicator>(),
        "192.168.1.100:50051", mock_fs_);
  }
};

TEST_F(ChunkServerReadTest, ReadChunkSuccess) {
  // Arrange
  EXPECT_CALL(*mock_fs_, ReadChunkData("chunk-1001", 0, 100, _))
      .WillOnce(DoAll(SetArgReferee<3>("FakeDataFromMock"), Return(true)));

  mini_fs::ReadChunkRequest req;
  req.set_chunk_handle("chunk-1001");
  req.set_offset(0);
  req.set_length(100);
  mini_fs::ReadChunkReply reply;
  grpc::ServerContext context;

  // Act
  auto status = chunk_server_->ReadChunk(&context, &req, &reply);

  // Assert
  // 3. Assert
  EXPECT_TRUE(status.ok());
  EXPECT_TRUE(reply.success());
  EXPECT_EQ(reply.data(), "FakeDataFromMock");
}
}  // namespace mini_fs
