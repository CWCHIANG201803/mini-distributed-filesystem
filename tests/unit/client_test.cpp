#include "client.h"

#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include "logger.h"
#include "mocks/mock_client_communicators.h"

using ::testing::_;  // Wildcard matcher.
using ::testing::Return;

class ClientTest : public ::testing::Test {
 protected:
  std::unique_ptr<mini_fs::Client> client_;

  void SetUp() override { Logger::enable_info = false; }
};

TEST_F(ClientTest, CreateFileSuccessfullyOnce) {
  // [Arrange]
  auto mock_master_comm = std::make_unique<MockClientMasterCommunicator>();
  auto mock_cs_comm = std::make_unique<MockClientChunkServerCommunicator>();

  EXPECT_CALL(*mock_master_comm, CreateFile(_, _, _))
      .Times(1)
      .WillOnce([](::grpc::ClientContext* context,
                   const ::mini_fs::CreateFileRequest& request,
                   ::mini_fs::CreateFileReply* response) {
        EXPECT_EQ(request.filename(), "/a/b/c.txt");

        response->set_chunk_handle("chunk-1001");
        response->add_replica_locations("192.168.0.101:50051");
        response->add_replica_locations("192.168.0.102:50051");
        response->add_replica_locations("192.168.0.103:50051");

        // Set success flag to true.
        response->set_success(true);

        return ::grpc::Status::OK;
      });

  // [Act]
  client_ = std::make_unique<mini_fs::Client>(std::move(mock_master_comm),
                                              std::move(mock_cs_comm),
                                              "192.168.1.100:50051", 0);
  bool result = client_->CreateFile("/a/b/c.txt");

  // [Assert]
  EXPECT_TRUE(result);
}

TEST_F(ClientTest, CreateFileFailTwiceSuccessLast) {
  auto mock_comm = std::make_unique<MockClientMasterCommunicator>();
  auto mock_cs_comm = std::make_unique<MockClientChunkServerCommunicator>();
  EXPECT_CALL(*mock_comm, CreateFile(_, _, _))
      .Times(3)
      .WillOnce([](::grpc::ClientContext* context,
                   const ::mini_fs::CreateFileRequest& request,
                   ::mini_fs::CreateFileReply* response) {
        // 1st call: Mock insufficient chunk servers.
        response->set_success(false);
        return ::grpc::Status::OK;
      })
      .WillOnce([](::grpc::ClientContext* context,
                   const ::mini_fs::CreateFileRequest& request,
                   ::mini_fs::CreateFileReply* response) {
        // 2nd call: Still insufficient chunk servers.
        response->set_success(false);
        return ::grpc::Status::OK;
      })
      .WillOnce([](::grpc::ClientContext* context,
                   const ::mini_fs::CreateFileRequest& request,
                   ::mini_fs::CreateFileReply* response) {
        // 3rd call: Success with enough chunk servers.
        response->set_chunk_handle("chunk-1000");
        response->add_replica_locations("192.168.0.101:50051");
        response->add_replica_locations("192.168.0.102:50051");
        response->add_replica_locations("192.168.0.103:50051");
        response->set_success(true);
        return ::grpc::Status::OK;
      });
  client_ = std::make_unique<mini_fs::Client>(
      std::move(mock_comm), std::move(mock_cs_comm), "192.168.1.100:50051", 0);
  bool result = client_->CreateFile("/a/b/c.txt");
  EXPECT_TRUE(result);
}

TEST_F(ClientTest, UnableCreateFile) {
  auto mock_comm = std::make_unique<MockClientMasterCommunicator>();
  auto mock_cs_comm = std::make_unique<MockClientChunkServerCommunicator>();
  EXPECT_CALL(*mock_comm, CreateFile(_, _, _))
      .Times(6)  // Expect client to call 6 times (3 retries + initial call).
      .WillRepeatedly([](::grpc::ClientContext* context,
                         const ::mini_fs::CreateFileRequest& request,
                         ::mini_fs::CreateFileReply* response) {
        // Simulate master saying machines are not enough (insufficient
        // resources).
        response->set_success(false);
        return ::grpc::Status::OK;
      });
  client_ = std::make_unique<mini_fs::Client>(
      std::move(mock_comm), std::move(mock_cs_comm), "192.168.1.100:50051", 0);
  bool result = client_->CreateFile("/a/b/c.txt");
  EXPECT_FALSE(result);
}

TEST_F(ClientTest, GetChunkLocationSuccess_ReturnsHandleAndLocations) {
  // [Arrange] Setup the mock communicators
  auto mock_comm = std::make_unique<MockClientMasterCommunicator>();
  auto mock_cs_comm = std::make_unique<MockClientChunkServerCommunicator>();

  EXPECT_CALL(*mock_comm, GetChunkLocation(testing::_, testing::_, testing::_))
      .Times(1)
      .WillOnce([](::grpc::ClientContext* context,
                   const ::mini_fs::GetChunkLocationRequest& request,
                   ::mini_fs::GetChunkLocationReply* response) {
        // Verify if the Client sends the correct request
        EXPECT_EQ(request.filename(), "/test_read.txt");
        EXPECT_EQ(request.chunk_index(), 0);

        // 🌟 Use the newly designed SSOT proto fields!
        response->set_chunk_handle("chunk-999");
        response->set_primary_location(
            "192.168.0.101:50052");  // Set the Primary
        response->add_secondary_locations(
            "192.168.0.102:50052");  // Set Secondary 1
        response->add_secondary_locations(
            "192.168.0.103:50052");  // Set Secondary 2 (usually 3 replicas in
                                     // total)

        return ::grpc::Status::OK;
      });

  client_ = std::make_unique<mini_fs::Client>(
      std::move(mock_comm), std::move(mock_cs_comm), "192.168.1.100:50051", 0);

  // Variables to catch the outputs
  std::string handle;
  std::string primary_ip;                  // 🌟 Explicit variable for primary
  std::vector<std::string> secondary_ips;  // 🌟 Explicit vector for secondaries

  // [Act] 🌟 The API signature of Client needs to be updated to match the new
  // flow
  bool result = client_->GetChunkLocationFromMaster("/test_read.txt", 0, handle,
                                                    primary_ip, secondary_ips);

  // [Assert] Verify the parsed result
  EXPECT_TRUE(result);
  EXPECT_EQ(handle, "chunk-999");

  // 🌟 Verify Primary and Secondaries explicitly
  EXPECT_EQ(primary_ip, "192.168.0.101:50052");
  ASSERT_EQ(secondary_ips.size(), 2);
  EXPECT_EQ(secondary_ips[0], "192.168.0.102:50052");
  EXPECT_EQ(secondary_ips[1], "192.168.0.103:50052");
}

// 專門用來測試 Client 與 ChunkServer 互動的 Test Fixture
class ClientToChunkServerTest : public ::testing::Test {
 protected:
  void SetUp() override {}
};

// 測試：成功從 ChunkServer 讀取資料
TEST_F(ClientToChunkServerTest, FetchDataSuccess_ReturnsData) {
  // [Arrange] 預期 Client 會透過網路打過來
  auto mock_cs_comm = std::make_unique<MockClientChunkServerCommunicator>();

  EXPECT_CALL(*mock_cs_comm, ReadChunk("192.168.1.100:50052", _, _, _))
      .Times(1)
      .WillOnce([](const std::string& ip, ::grpc::ClientContext* context,
                   const ::mini_fs::ReadChunkRequest& request,
                   ::mini_fs::ReadChunkReply* response) {
        // 驗證 Client 有沒有傳對參數
        EXPECT_EQ(request.chunk_handle(), "chunk-999");
        EXPECT_EQ(request.offset(), 0);
        EXPECT_EQ(request.length(), 100);

        // 模擬 ChunkServer 成功從硬碟讀出資料並回傳
        response->set_data("Hello Distributed World!");
        response->set_success(true);
        return ::grpc::Status::OK;
      });

  auto dummy_master_comm = std::make_unique<MockClientMasterCommunicator>();
  mini_fs::Client client(std::move(dummy_master_comm), std::move(mock_cs_comm),
                         "dummy_client", 0);

  std::string result_data;

  // [Act] 呼叫 Client 的 API，並傳入假的 ChunkServer IP
  bool result = client.FetchDataFromChunkServer(
      "192.168.1.100:50052", "chunk-999", 0, 100, result_data);

  // [Assert] 驗證 Client 是否順利把資料拿回來了
  EXPECT_TRUE(result);
  EXPECT_EQ(result_data, "Hello Distributed World!");
}