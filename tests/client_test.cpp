#include "client.h"

#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include "utils/logger.h"

using ::testing::_;  // wildcard
using ::testing::Return;

#include "mocks/mock_client_communicators.h"

namespace mini_fs {
// Mock class name should be unique, othersie, it will lead to unexpected
// behavior.
class MockClientMasterService : public mini_fs::MasterService::Service {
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
  std::unique_ptr<Client> client_;
  void SetUp() override { Logger::enable_info = false; }
};

TEST_F(ClientTest, CreateFileSuccessfullyOnce) {
  /*
   * [NOTE] Local Mock Instantiation vs. Fixture (SetUp) Instantiation
   * * 1. Why local variables?
   * We declare these mock communicators as local variables because their
   ownership
   * (std::unique_ptr) is transferred to the 'Client' via std::move() in this
   test.
   * If we instantiated and moved them in the Test Fixture's SetUp(), the
   pointers
   * would become nullptr. Calling EXPECT_CALL on them later in the test body
   would
   * dereference a null pointer, causing a Segmentation Fault.
   * * 2. Future Refactoring Guide:
   * If we have many test cases and want to refactor the Client initialization
   * into SetUp() to reduce boilerplate, we MUST use the "Raw Pointer Observer"
   pattern.
   * - In SetUp(): Create local unique_ptrs, save their addresses using .get()
   to
   * class-level raw pointers, and then std::move() the unique_ptrs into the
   Client.
   * - In TEST_F: Use the saved raw pointers to set up EXPECT_CALLs.
   */
  auto mock_master_comm = std::make_unique<MockClientMasterCommunicator>();
  auto mock_cs_comm = std::make_unique<MockClientChunkServerCommunicator>();
  // [Arrange]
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

        // 補上這一行！讓 rep.success() 變成 true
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
  auto mock_master_comm = std::make_unique<MockClientMasterCommunicator>();
  auto mock_cs_comm = std::make_unique<MockClientChunkServerCommunicator>();
  EXPECT_CALL(*mock_master_comm, CreateFile(_, _, _))
      .Times(3)
      .WillOnce([](::grpc::ClientContext* context,
                   const ::mini_fs::CreateFileRequest& request,
                   ::mini_fs::CreateFileReply* response) {
        // 1st: mock the number of chunk server is not enough
        response->set_success(false);
        return ::grpc::Status::OK;
      })
      .WillOnce([](::grpc::ClientContext* context,
                   const ::mini_fs::CreateFileRequest& request,
                   ::mini_fs::CreateFileReply* response) {
        // 2nd: still reply insufficient of chunk server
        response->set_success(false);
        return ::grpc::Status::OK;
      })
      .WillOnce([](::grpc::ClientContext* context,
                   const ::mini_fs::CreateFileRequest& request,
                   ::mini_fs::CreateFileReply* response) {
        // 3rd: reply correct result once the number of chunk server is enough
        response->set_chunk_handle("chunk-1000");
        response->add_replica_locations("192.168.0.101:50051");
        response->add_replica_locations("192.168.0.102:50051");
        response->add_replica_locations("192.168.0.103:50051");
        response->set_success(true);
        return ::grpc::Status::OK;
      });
  client_ = std::make_unique<mini_fs::Client>(std::move(mock_master_comm),
                                              std::move(mock_cs_comm),
                                              "192.168.1.100:50051", 0);
  bool result = client_->CreateFile("/a/b/c.txt");
  EXPECT_TRUE(result);
}

TEST_F(ClientTest, UnableCreateFile) {
  auto mock_master_comm = std::make_unique<MockClientMasterCommunicator>();
  auto mock_cs_comm = std::make_unique<MockClientChunkServerCommunicator>();
  EXPECT_CALL(*mock_master_comm, CreateFile(_, _, _))
      .Times(6)  // 預期 Client 總共會來敲 3 次門
      .WillRepeatedly([](::grpc::ClientContext* context,
                         const ::mini_fs::CreateFileRequest& request,
                         ::mini_fs::CreateFileReply* response) {
        // 第 1 次敲門：模擬 Master 說機器不夠 (不塞 handle 跟 ip，直接回傳 OK)
        response->set_success(false);
        return ::grpc::Status::OK;
      });
  client_ = std::make_unique<mini_fs::Client>(std::move(mock_master_comm),
                                              std::move(mock_cs_comm),
                                              "192.168.1.100:50051", 0);
  bool result = client_->CreateFile("/a/b/c.txt");
  EXPECT_FALSE(result);
}

TEST_F(ClientTest, ReadFileSuccess) {
  auto mock_master_comm = std::make_unique<MockClientMasterCommunicator>();
  auto mock_cs_comm = std::make_unique<MockClientChunkServerCommunicator>();

  EXPECT_CALL(*mock_master_comm, GetChunkLocation(_, _, _))
      .Times(1)
      .WillOnce([](::grpc::ClientContext* context,
                   const mini_fs::GetChunkLocationRequest& request,
                   ::mini_fs::GetChunkLocationReply* response) {
        EXPECT_EQ(request.filename(), "/a/b/c.txt");

        response->set_chunk_handle("chunk-1001");
        response->set_primary_location("192.168.0.101:50051");
        response->add_secondary_locations("192.168.0.102:50051");
        response->add_secondary_locations("192.168.0.103:50051");

        // Set success flag to true.
        response->set_success(true);

        return ::grpc::Status::OK;
      });

  // // 🌟 [Control Flow] 模擬發送寫入指令給 Primary
  EXPECT_CALL(*mock_cs_comm, ReadChunk(_, _, _, _))
      .Times(1)
      .WillOnce([](const std::string& ip, ::grpc::ClientContext* context,
                   const ::mini_fs::ReadChunkRequest& request,
                   ::mini_fs::ReadChunkReply* response) {
        // 驗證 Client 有沒有傳對參數
        EXPECT_EQ(ip, "192.168.0.101:50051");
        EXPECT_EQ(request.chunk_handle(), "chunk-1001");
        EXPECT_EQ(request.offset(), 0);
        EXPECT_EQ(request.length(), 100);

        // 模擬 ChunkServer 成功從硬碟讀出資料並回傳
        response->set_data("how are you doing");
        response->set_success(true);
        return ::grpc::Status::OK;
      });

  // [Act]
  client_ = std::make_unique<mini_fs::Client>(std::move(mock_master_comm),
                                              std::move(mock_cs_comm),
                                              "192.168.1.100:50051", 0);

  std::string out_data;
  grpc::Status status = client_->ReadFile("/a/b/c.txt", 0, 100, out_data);
  EXPECT_TRUE(status.ok());
  EXPECT_EQ(out_data, "how are you doing");
}

TEST_F(ClientTest, GetChunkLocationSuccess_ReturnsHandleAndLocations) {
  // [Arrange] 預期 Client 會去呼叫 Master 詢問位置
  auto mock_master_comm = std::make_unique<MockClientMasterCommunicator>();
  auto mock_cs_comm = std::make_unique<MockClientChunkServerCommunicator>();
  EXPECT_CALL(*mock_master_comm, GetChunkLocation(_, _, _))
      .Times(1)
      .WillOnce([](::grpc::ClientContext* context,
                   const ::mini_fs::GetChunkLocationRequest& request,
                   ::mini_fs::GetChunkLocationReply* response) {
        // 驗證 Client 送出的請求內容是否正確
        EXPECT_EQ(request.filename(), "/test_read.txt");
        EXPECT_EQ(request.chunk_index(), 0);

        // 模擬 Master 查表後，回傳 Chunk Handle 和兩台 ChunkServer 的 IP
        response->set_chunk_handle("chunk-999");
        response->set_primary_location(
            "192.168.0.101:50052");  // Set the Primary
        response->add_secondary_locations("192.168.0.102:50052");
        response->add_secondary_locations("192.168.0.103:50052");

        return ::grpc::Status::OK;
      });

  // 準備接收回傳值的變數
  std::string handle;
  std::string primary_ip;                  // 🌟 Explicit variable for primary
  std::vector<std::string> secondary_ips;  // 🌟 Explicit vector for secondaries
  client_ = std::make_unique<mini_fs::Client>(std::move(mock_master_comm),
                                              std::move(mock_cs_comm),
                                              "192.168.1.100:50051", 0);
  // [Act] 呼叫 Client 的 API
  bool result = client_->GetChunkLocationFromMaster("/test_read.txt", 0, handle,
                                                    primary_ip, secondary_ips);

  // [Assert] 驗證 Client 是否有把 Master 給的回應正確解析出來
  EXPECT_TRUE(result);
  EXPECT_EQ(handle, "chunk-999");
  EXPECT_EQ(primary_ip, "192.168.0.101:50052");
  ASSERT_EQ(secondary_ips.size(), 2);
  EXPECT_EQ(secondary_ips[0], "192.168.0.102:50052");
  EXPECT_EQ(secondary_ips[1], "192.168.0.103:50052");
}

TEST_F(ClientTest, WriteFileSuccess) {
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

  EXPECT_CALL(*mock_master_comm, GetChunkLocation(_, _, _))
      .Times(1)
      .WillOnce([](::grpc::ClientContext* context,
                   const mini_fs::GetChunkLocationRequest& request,
                   ::mini_fs::GetChunkLocationReply* response) {
        EXPECT_EQ(request.filename(), "/a/b/c.txt");

        response->set_chunk_handle("chunk-1001");
        response->set_primary_location("192.168.0.101:50051");
        response->add_secondary_locations("192.168.0.102:50051");
        response->add_secondary_locations("192.168.0.103:50051");

        // Set success flag to true.
        response->set_success(true);

        return ::grpc::Status::OK;
      });

  EXPECT_CALL(*mock_cs_comm, PushData(_, _, _, _))
      .Times(3)
      .WillRepeatedly([](const std::string& chunkserver_ip,
                         grpc::ClientContext* context,
                         const ::mini_fs::PushDataRequest& request,
                         ::mini_fs::PushDataReply* reply) {
        // 必須設定 success 為 true 並回傳 OK
        reply->set_success(true);
        return ::grpc::Status::OK;
      });

  // 🌟 [Control Flow] 模擬發送寫入指令給 Primary
  EXPECT_CALL(*mock_cs_comm, WriteChunk(_, _, _, _))
      .Times(1)  // 注意：寫入指令只要發給 Primary 一次就好！
      .WillOnce([](const std::string& chunkserver_ip,
                   grpc::ClientContext* context,
                   const ::mini_fs::WriteChunkRequest& request,
                   ::mini_fs::WriteChunkReply* reply) {
        // 驗證是不是真的發給 Primary
        EXPECT_EQ(chunkserver_ip, "192.168.0.101:50051");

        reply->set_success(true);
        reply->set_bytes_written(17);  // "how are you doing" 的長度
        return ::grpc::Status::OK;
      });

  // [Act]
  client_ = std::make_unique<mini_fs::Client>(std::move(mock_master_comm),
                                              std::move(mock_cs_comm),
                                              "192.168.1.100:50051", 0);

  bool create_result = client_->CreateFile("/a/b/c.txt");
  EXPECT_TRUE(create_result);

  ::grpc::Status status =
      client_->WriteFile("/a/b/c.txt", "how are you doing", 0);

  // [Assert] 驗證 WriteFile 是否成功跑完所有流程
  EXPECT_TRUE(status.ok());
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
  auto mock_cs_comm = std::make_unique<MockClientChunkServerCommunicator>();
  // [Arrange] 預期 Client 會透過網路打過來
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
  // 建立一個 Client (Master 連線不重要，給假的即可，因為這個測試不會用到)
  Client client(std::move(dummy_master_comm), std::move(mock_cs_comm),
                "dummy_client", 0);

  std::string result_data;

  // [Act] 呼叫 Client 的 API，並傳入假的 ChunkServer IP
  bool result = client.FetchDataFromChunkServer(
      "192.168.1.100:50052", "chunk-999", 0, 100, result_data);

  // [Assert] 驗證 Client 是否順利把資料拿回來了
  EXPECT_TRUE(result);
  EXPECT_EQ(result_data, "Hello Distributed World!");
}
}  // namespace mini_fs
