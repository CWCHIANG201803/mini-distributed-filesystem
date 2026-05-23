#include "client.h"

#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include "utils/logger.h"

using ::testing::_;  // wildcard
using ::testing::Return;

using namespace mini_fs;

// Mock class name should be unique, othersie, it will lead to unexpected
// behavior.
class ClientMockMasterService : public mini_fs::MasterService::Service {
 public:
  MOCK_METHOD(::grpc::Status, CreateFile,
              (::grpc::ServerContext * context,
               const ::mini_fs::CreateFileRequest* request,
               ::mini_fs::CreateFileReply* response),
              (override));
  MOCK_METHOD(::grpc::Status, GetChunkLocation,
              (::grpc::ServerContext * context,
               const ::mini_fs::GetChunkLocationRequest* request,
               ::mini_fs::GetChunkLocationReply* response),
              (override));
};

class ClientTest : public ::testing::Test {
 protected:
  ClientMockMasterService mock_master_;
  std::unique_ptr<grpc::Server> server_;
  std::unique_ptr<Client> client_;

  void SetUp() override {
    grpc::ServerBuilder builder;
    int bound_port = 0;  // 用來接收 OS 分配的隨機 Port

    // 1. 指定 Port 為 0，讓作業系統隨機分配一個沒人用的 Port
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(),
                             &bound_port);
    builder.RegisterService(&mock_master_);
    server_ = builder.BuildAndStart();

    // 2. 組裝出專屬的動態位址，讓 Client 連接過去 (例如 127.0.0.1:48212)
    std::string actual_address = "127.0.0.1:" + std::to_string(bound_port);
    std::cout << "[Test Debug] Fake Server has launched at " << actual_address
              << std::endl;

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
                   const ::mini_fs::CreateFileRequest* request,
                   ::mini_fs::CreateFileReply* response) {
        EXPECT_EQ(request->filename(), "/a/b/c.txt");

        response->set_chunk_handle("chunk-1001");
        response->add_replica_locations("192.168.0.101:50051");
        response->add_replica_locations("192.168.0.102:50051");
        response->add_replica_locations("192.168.0.103:50051");

        // 補上這一行！讓 rep.success() 變成 true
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
                   const ::mini_fs::CreateFileRequest* request,
                   ::mini_fs::CreateFileReply* response) {
        // 1st: mock the number of chunk server is not enough
        response->set_success(false);
        return ::grpc::Status::OK;
      })
      .WillOnce([](::grpc::ServerContext* context,
                   const ::mini_fs::CreateFileRequest* request,
                   ::mini_fs::CreateFileReply* response) {
        // 2nd: still reply insufficient of chunk server
        response->set_success(false);
        return ::grpc::Status::OK;
      })
      .WillOnce([](::grpc::ServerContext* context,
                   const ::mini_fs::CreateFileRequest* request,
                   ::mini_fs::CreateFileReply* response) {
        // 3rd: reply correct result once the number of chunk server is enough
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
      .Times(6)  // 預期 Client 總共會來敲 3 次門
      .WillRepeatedly([](::grpc::ServerContext* context,
                         const ::mini_fs::CreateFileRequest* request,
                         ::mini_fs::CreateFileReply* response) {
        // 第 1 次敲門：模擬 Master 說機器不夠 (不塞 handle 跟 ip，直接回傳 OK)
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
                   const ::mini_fs::GetChunkLocationRequest* request,
                   ::mini_fs::GetChunkLocationReply* response) {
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

// Fake ChunkServer Service
class MockClientChunkServerService
    : public mini_fs::ChunkServerService::Service {
 public:
  MOCK_METHOD(::grpc::Status, ReadChunk,
              (::grpc::ServerContext * context,
               const ::mini_fs::ReadChunkRequest* request,
               ::mini_fs::ReadChunkReply* response),
              (override));
};

class ClientToChunkServerTest : public ::testing::Test {
 protected:
  MockClientChunkServerService mock_chunkserver_;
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
                   const ::mini_fs::ReadChunkRequest* request,
                   ::mini_fs::ReadChunkReply* response) {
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