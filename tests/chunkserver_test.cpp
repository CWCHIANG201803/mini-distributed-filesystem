#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>

#include "chunk_server.h"
#include "file_system.h"
#include "logger.h"
#include "mocks/mock_chunkserver_communicators.h"

using ::testing::_;
using ::testing::DoAll;
using ::testing::Return;
using ::testing::SetArgReferee;

// ===================================================================
// 2. Test Fixture
// Start a "mini fake Server" here so ChunkServer can connect to it
// ===================================================================
class ChunkServerTest : public ::testing::Test {
 protected:
  std::unique_ptr<mini_fs::ChunkServer> chunk_server_;

  void SetUp() override { Logger::enable_info = false; }
};

// ===================================================================
// 3. Actual Test Cases
// ===================================================================
TEST_F(ChunkServerTest, SendHeartbeatSuccessfully) {
  // [Arrange: write script]

  auto mock_comm = std::make_unique<MockChunkServerMasterCommunicator>();

  EXPECT_CALL(*mock_comm, SendHeartbeat(testing::_, testing::_, testing::_))
      .Times(1)
      .WillOnce([](::grpc::ClientContext* context,  // 🌟 改成 ClientContext
                   const ::mini_fs::HeartbeatRequest&
                       request,  // 🌟 這裡通常是傳參考 (Reference)
                   ::mini_fs::HeartbeatReply* response) {
        // Verify if ChunkServer obediently sends its own ID over
        // 注意：因為現在 request 是參考，所以要用 . 而不是 ->
        EXPECT_EQ(request.chunkserver_id(), "192.168.1.100:50051");

        // Stand-in acting: set return value, pretend Master handled it
        // successfully
        response->set_success(true);
        return ::grpc::Status::OK;
      });

  chunk_server_ = std::make_unique<mini_fs::ChunkServer>(
      std::move(mock_comm), "192.168.1.100:50051", nullptr);

  // [Act: start run the target]
  bool result = chunk_server_->SendHeartbeatOnce();

  // [Assert: verify result]
  EXPECT_TRUE(result);  // should receive true
}

// 1. 製造假硬碟 (MockFileSystem)
class MockFileSystem : public IFileSystem {
 public:
  MOCK_METHOD(bool, WriteFile,
              (const std::string& path, int offset, const std::string& data),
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
  std::unique_ptr<mini_fs::ChunkServer> chunk_server_;

  void SetUp() override {
    mock_fs_ = std::make_shared<MockFileSystem>();

    // 把假硬碟注入給 ChunkServer！完全不碰真實硬碟！
    chunk_server_ = std::make_unique<mini_fs::ChunkServer>(
        std::make_unique<MockChunkServerMasterCommunicator>(),
        "192.168.1.100:50051", mock_fs_);
  }
};

// 3. 王牌測試案例
TEST_F(ChunkServerWriteTest, WriteNewChunkSuccessfully) {
  // [Arrange] 嚴格規範假硬碟會收到什麼參數
  EXPECT_CALL(*mock_fs_,
              WriteFile("/tmp/gfs_chunks/chunk-1001", 0, "Hello GFS!"))
      .Times(1)
      .WillOnce(testing::Return(true));  // 假裝寫入成功

  ::grpc::ServerContext context;
  mini_fs::WriteChunkRequest req;
  req.set_chunk_handle("chunk-1001");
  req.set_offset(0);
  req.set_data("Hello GFS!");
  mini_fs::WriteChunkReply rep;

  // [Act] 呼叫 ChunkServer
  ::grpc::Status status = chunk_server_->WriteChunk(&context, &req, &rep);

  // [Assert] 驗證回傳值
  EXPECT_TRUE(status.ok());
  EXPECT_TRUE(rep.success());
  EXPECT_EQ(rep.bytes_written(), 10);
}

class ChunkServerReadTest : public ::testing::Test {
 protected:
  std::shared_ptr<MockFileSystem> mock_fs_;
  std::unique_ptr<mini_fs::ChunkServer> chunk_server_;
  void SetUp() override {
    mock_fs_ = std::make_shared<MockFileSystem>();
    chunk_server_ = std::make_unique<mini_fs::ChunkServer>(
        std::make_unique<MockChunkServerMasterCommunicator>(),
        "192.168.1.100:50051", mock_fs_);
  }
};

TEST_F(ChunkServerWriteTest, ReadChunkSuccess) {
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