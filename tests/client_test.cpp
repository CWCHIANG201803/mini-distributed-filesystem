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