#include "client.h"

#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include "logger.h"

using ::testing::_;  // Wildcard matcher.
using ::testing::Return;

// Mock class name should be unique; otherwise, it will lead to unexpected
// behavior.
class ClientMockMasterService : public gfs::MasterService::Service {
 public:
  MOCK_METHOD(::grpc::Status, CreateFile,
              (::grpc::ServerContext * context,
               const ::gfs::CreateFileRequest* request,
               ::gfs::CreateFileReply* response),
              (override));
  // 新增：攔截 GetChunkLocation 請求
  MOCK_METHOD(::grpc::Status, GetChunkLocation,
              (::grpc::ServerContext * context,
               const ::gfs::GetChunkLocationRequest* request,
               ::gfs::GetChunkLocationReply* response),
              (override));
};

// Fake ChunkServer Service
class ClientMockChunkServerService : public gfs::ChunkServerService::Service {
 public:
  MOCK_METHOD(::grpc::Status, ReadChunk,
              (::grpc::ServerContext * context,
               const ::gfs::ReadChunkRequest* request,
               ::gfs::ReadChunkReply* response),
              (override));
};

class ClientTest : public ::testing::Test {
 protected:
  ClientMockMasterService mock_master_;
  std::unique_ptr<grpc::Server> server_;
  std::unique_ptr<Client> client_;

  void SetUp() override {
    Logger::enable_info = false;
    grpc::ServerBuilder builder;
    int bound_port = 0;  // Receive OS-assigned random port.

    // 1. Specify port as 0 to let the OS randomly assign an unused port.
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(),
                             &bound_port);
    builder.RegisterService(&mock_master_);
    server_ = builder.BuildAndStart();

    // 2. Create a dedicated dynamic address for client to connect to
    //    (e.g., 127.0.0.1:48212).
    std::string actual_address = "127.0.0.1:" + std::to_string(bound_port);
    LOG_INFO("[Test Debug] Fake Server has launched at " << actual_address);

    auto channel =
        grpc::CreateChannel(actual_address, grpc::InsecureChannelCredentials());
    client_ = std::make_unique<Client>(channel, "192.168.1.100:50051", 0);
  }

  void TearDown() override { server_->Shutdown(); }
};

TEST_F(ClientTest, CreateFileSuccessfullyOnce) {
  // [Arrange]
  EXPECT_CALL(mock_master_, CreateFile(_, _, _))
      .Times(1)
      .WillOnce([](::grpc::ServerContext* context,
                   const ::gfs::CreateFileRequest* request,
                   ::gfs::CreateFileReply* response) {
        EXPECT_EQ(request->filename(), "/a/b/c.txt");

        response->set_chunk_handle("chunk-1001");
        response->add_replica_locations("192.168.0.101:50051");
        response->add_replica_locations("192.168.0.102:50051");
        response->add_replica_locations("192.168.0.103:50051");

        // Set success flag to true.
        response->set_success(true);

        return ::grpc::Status::OK;
      });

  // [Act]
  bool result = client_->CreateFile("/a/b/c.txt");

  // [Assert]
  EXPECT_TRUE(result);
}

TEST_F(ClientTest, CreateFileFailTwiceSuccessLast) {
  EXPECT_CALL(mock_master_, CreateFile(_, _, _))
      .Times(3)
      .WillOnce([](::grpc::ServerContext* context,
                   const ::gfs::CreateFileRequest* request,
                   ::gfs::CreateFileReply* response) {
        // 1st call: Mock insufficient chunk servers.
        response->set_success(false);
        return ::grpc::Status::OK;
      })
      .WillOnce([](::grpc::ServerContext* context,
                   const ::gfs::CreateFileRequest* request,
                   ::gfs::CreateFileReply* response) {
        // 2nd call: Still insufficient chunk servers.
        response->set_success(false);
        return ::grpc::Status::OK;
      })
      .WillOnce([](::grpc::ServerContext* context,
                   const ::gfs::CreateFileRequest* request,
                   ::gfs::CreateFileReply* response) {
        // 3rd call: Success with enough chunk servers.
        response->set_chunk_handle("chunk-1000");
        response->add_replica_locations("192.168.0.101:50051");
        response->add_replica_locations("192.168.0.102:50051");
        response->add_replica_locations("192.168.0.103:50051");
        response->set_success(true);
        return ::grpc::Status::OK;
      });

  bool result = client_->CreateFile("/a/b/c.txt");
  EXPECT_TRUE(result);
}

TEST_F(ClientTest, UnableCreateFile) {
  EXPECT_CALL(mock_master_, CreateFile(_, _, _))
      .Times(6)  // Expect client to call 6 times (3 retries + initial call).
      .WillRepeatedly([](::grpc::ServerContext* context,
                         const ::gfs::CreateFileRequest* request,
                         ::gfs::CreateFileReply* response) {
        // Simulate master saying machines are not enough (insufficient
        // resources).
        response->set_success(false);
        return ::grpc::Status::OK;
      });

  bool result = client_->CreateFile("/a/b/c.txt");
  EXPECT_FALSE(result);
}

TEST_F(ClientTest, GetChunkLocationSuccess_ReturnsHandleAndIPs) {
  // [Arrange] 預期 Client 會去呼叫 Master 詢問位置
  EXPECT_CALL(mock_master_, GetChunkLocation(_, _, _))
      .Times(1)
      .WillOnce([](::grpc::ServerContext* context,
                   const ::gfs::GetChunkLocationRequest* request,
                   ::gfs::GetChunkLocationReply* response) {
        // 驗證 Client 送出的請求內容是否正確
        EXPECT_EQ(request->filename(), "/test_read.txt");
        EXPECT_EQ(request->chunk_index(), 0);

        // 模擬 Master 查表後，回傳 Chunk Handle 和兩台 ChunkServer 的 IP
        response->set_chunk_handle("chunk-999");
        response->add_replica_locations("192.168.0.101:50052");
        response->add_replica_locations("192.168.0.102:50052");

        return ::grpc::Status::OK;
      });

  // 準備接收回傳值的變數
  std::string handle;
  std::vector<std::string> ips;

  // [Act] 呼叫 Client 的 API
  bool result =
      client_->GetChunkLocationFromMaster("/test_read.txt", 0, handle, ips);

  // [Assert] 驗證 Client 是否有把 Master 給的回應正確解析出來
  EXPECT_TRUE(result);
  EXPECT_EQ(handle, "chunk-999");
  ASSERT_EQ(ips.size(), 2);
  EXPECT_EQ(ips[0], "192.168.0.101:50052");
  EXPECT_EQ(ips[1], "192.168.0.102:50052");
}

// 專門用來測試 Client 與 ChunkServer 互動的 Test Fixture
class ClientToChunkServerTest : public ::testing::Test {
 protected:
  ClientMockChunkServerService mock_chunkserver_;
  std::unique_ptr<grpc::Server> server_;
  std::string cs_address_;  // 動態分配到的假 ChunkServer IP

  void SetUp() override {
    grpc::ServerBuilder builder;
    int bound_port = 0;

    // 啟動假的 ChunkServer 並綁定隨機 Port
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(),
                             &bound_port);
    builder.RegisterService(&mock_chunkserver_);
    server_ = builder.BuildAndStart();

    cs_address_ = "127.0.0.1:" + std::to_string(bound_port);
    LOG_INFO("[Test Debug] Fake ChunkServer has launched at " << cs_address_);
  }

  void TearDown() override { server_->Shutdown(); }
};

// 測試：成功從 ChunkServer 讀取資料
TEST_F(ClientToChunkServerTest, FetchDataSuccess_ReturnsData) {
  // [Arrange] 預期 Client 會透過網路打過來
  EXPECT_CALL(mock_chunkserver_, ReadChunk(_, _, _))
      .Times(1)
      .WillOnce([](::grpc::ServerContext* context,
                   const ::gfs::ReadChunkRequest* request,
                   ::gfs::ReadChunkReply* response) {
        // 驗證 Client 有沒有傳對參數
        EXPECT_EQ(request->chunk_handle(), "chunk-999");
        EXPECT_EQ(request->offset(), 0);
        EXPECT_EQ(request->length(), 100);

        // 模擬 ChunkServer 成功從硬碟讀出資料並回傳
        response->set_data("Hello Distributed World!");
        response->set_success(true);
        return ::grpc::Status::OK;
      });

  // 建立一個 Client (Master 連線不重要，給假的即可，因為這個測試不會用到)
  auto dummy_channel =
      grpc::CreateChannel("127.0.0.1:1", grpc::InsecureChannelCredentials());
  Client client(dummy_channel, "dummy_master_ip");

  std::string result_data;

  // [Act] 呼叫 Client 的 API，並傳入假的 ChunkServer IP
  bool result = client.FetchDataFromChunkServer(cs_address_, "chunk-999", 0,
                                                100, result_data);

  // [Assert] 驗證 Client 是否順利把資料拿回來了
  EXPECT_TRUE(result);
  EXPECT_EQ(result_data, "Hello Distributed World!");
}