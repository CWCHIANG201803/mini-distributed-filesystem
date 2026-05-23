#include "client.h"

#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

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