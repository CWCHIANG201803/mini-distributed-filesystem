#include "client/client.h"

#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include "utils/logger.h"

using ::testing::_;  // wildcard
using ::testing::Return;

#include "mocks/mock_client_communicators.h"
#include "mocks/mock_push_data_stream.h"

namespace mini_fs {
class ClientTest : public ::testing::Test {
 protected:
  std::unique_ptr<Client> client_;
  void SetUp() override {
    Logger::enable_info = false;
    Logger::enable_debug = false;
    Logger::enable_error = false;
  }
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

// 🌟 新增：針對 AllocateChunk 的專屬測試
TEST_F(ClientTest, AllocateChunkSuccessfully) {
  auto mock_master_comm = std::make_unique<MockClientMasterCommunicator>();
  auto mock_cs_comm = std::make_unique<MockClientChunkServerCommunicator>();

  EXPECT_CALL(*mock_master_comm, AllocateChunk(_, _, _))
      .Times(1)
      .WillOnce([](::grpc::ClientContext* context,
                   const ::mini_fs::AllocateChunkRequest& request,
                   ::mini_fs::AllocateChunkReply* response) {
        EXPECT_EQ(request.filename(), "/a/b/c.txt");
        EXPECT_EQ(request.chunk_index(), 0);

        response->set_chunk_handle("chunk-1001");
        response->set_primary_location("192.168.0.101:50051");
        response->add_secondary_locations("192.168.0.102:50051");
        response->add_secondary_locations("192.168.0.103:50051");
        response->set_success(true);

        return ::grpc::Status::OK;
      });

  client_ = std::make_unique<mini_fs::Client>(std::move(mock_master_comm),
                                              std::move(mock_cs_comm),
                                              "192.168.1.100:50051", 0);

  std::string handle, primary;
  std::vector<std::string> secondaries;
  bool result =
      client_->AllocateChunk("/a/b/c.txt", 0, handle, primary, secondaries);

  EXPECT_TRUE(result);
  EXPECT_EQ(handle, "chunk-1001");
  EXPECT_EQ(primary, "192.168.0.101:50051");
  EXPECT_EQ(secondaries.size(), 2);
}

TEST_F(ClientTest, AllocateChunkFailTwiceSuccessLast) {
  auto mock_master_comm = std::make_unique<MockClientMasterCommunicator>();
  auto mock_cs_comm = std::make_unique<MockClientChunkServerCommunicator>();
  EXPECT_CALL(*mock_master_comm, AllocateChunk(_, _, _))
      .Times(3)
      .WillOnce([](::grpc::ClientContext* context,
                   const ::mini_fs::AllocateChunkRequest& request,
                   ::mini_fs::AllocateChunkReply* response) {
        response->set_success(false);
        return ::grpc::Status::OK;
      })
      .WillOnce([](::grpc::ClientContext* context,
                   const ::mini_fs::AllocateChunkRequest& request,
                   ::mini_fs::AllocateChunkReply* response) {
        response->set_success(false);
        return ::grpc::Status::OK;
      })
      .WillOnce([](::grpc::ClientContext* context,
                   const ::mini_fs::AllocateChunkRequest& request,
                   ::mini_fs::AllocateChunkReply* response) {
        response->set_chunk_handle("chunk-1000");
        response->set_primary_location("192.168.0.101:50051");
        response->set_success(true);
        return ::grpc::Status::OK;
      });

  client_ = std::make_unique<mini_fs::Client>(std::move(mock_master_comm),
                                              std::move(mock_cs_comm),
                                              "192.168.1.100:50051", 0);

  std::string handle, primary;
  std::vector<std::string> secondaries;
  bool result =
      client_->AllocateChunk("/a/b/c.txt", 0, handle, primary, secondaries);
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

  // 1. 準備一條假的管線 (Mock Stream)
  auto mock_stream = std::make_unique<mini_fs::MockPushDataStream>();

  EXPECT_CALL(*mock_stream, Write(testing::_))
      .WillOnce([](const ::mini_fs::PushDataRequest& request) {
        // 驗證 Client 有沒有正確打包下游接力名單 (Ticket 的核心 AC)
        // 扣除第一台，應該剩下 2 台 Secondary 需要接力
        EXPECT_EQ(request.downstream_replicas_size(), 2);
        EXPECT_EQ(request.downstream_replicas(0), "192.168.0.102:50051");
        EXPECT_EQ(request.downstream_replicas(1), "192.168.0.103:50051");

        // 驗證控制代號與資料是否完好
        EXPECT_FALSE(request.data_id().empty());
        EXPECT_EQ(request.data(), "how are you doing");

        return true;  // 假裝管線暢通，寫入成功
      });

  // 預期 Client 傳完資料後，會乖乖呼叫 Finish() 關閉管線
  EXPECT_CALL(*mock_stream, Finish())
      .WillOnce(testing::Return(::grpc::Status::OK));

  // 當 Client 準備發送資料，要求打開通往 Primary
  // 的水管時，把我們的假管線交給它！
  EXPECT_CALL(*mock_cs_comm, OpenPushDataStream("192.168.0.101:50051"))
      .Times(1)
      .WillOnce(testing::Return(testing::ByMove(std::move(mock_stream))));

  // 🌟 [Control Flow] 模擬發送寫入指令給 Primary
  EXPECT_CALL(*mock_cs_comm, WriteChunk(_, _, _, _))
      .Times(1)  // 注意：寫入指令只要發給 Primary 一次就好！
      .WillOnce([](const std::string& chunkserver_ip,
                   grpc::ClientContext* context,
                   const ::mini_fs::WriteChunkRequest& request,
                   ::mini_fs::WriteChunkReply* reply) {
        // 驗證是不是真的發給 Primary
        EXPECT_EQ(chunkserver_ip, "192.168.0.101:50051");

        // 驗證輕量級控制指令的參數
        EXPECT_EQ(request.chunk_handle(), "chunk-1001");
        EXPECT_EQ(request.offset(), 0);

        // 🌟 最重要的一步：假裝 ChunkServer 處理成功！
        reply->set_success(true);
        reply->set_bytes_written(17);  // "how are you doing" 的長度
        return ::grpc::Status::OK;
      });

  // [Act]
  client_ = std::make_unique<mini_fs::Client>(std::move(mock_master_comm),
                                              std::move(mock_cs_comm),
                                              "192.168.0.101:50051", 0);

  bool create_result = client_->CreateFile("/a/b/c.txt");
  EXPECT_TRUE(create_result);

  ::grpc::Status status =
      client_->WriteFile("/a/b/c.txt", "how are you doing", 0);

  // [Assert] 驗證 WriteFile 是否成功跑完所有流程
  EXPECT_TRUE(status.ok());
}

// 🌟 邊界測試：驗證空檔案 (0 Bytes) 能否正確建立管線並寫入
TEST_F(ClientTest, WriteEmptyFileSuccess) {
  auto mock_master_comm = std::make_unique<MockClientMasterCommunicator>();
  auto mock_cs_comm = std::make_unique<MockClientChunkServerCommunicator>();

  // 1. Master 正常回傳位置
  EXPECT_CALL(*mock_master_comm, GetChunkLocation(_, _, _))
      .Times(1)
      .WillOnce([](::grpc::ClientContext* context,
                   const mini_fs::GetChunkLocationRequest& request,
                   ::mini_fs::GetChunkLocationReply* response) {
        EXPECT_EQ(request.filename(), "/empty_file.txt");

        response->set_chunk_handle("chunk-empty-999");
        response->set_primary_location("192.168.0.101:50051");
        response->add_secondary_locations("192.168.0.102:50051");
        response->set_success(true);

        return ::grpc::Status::OK;
      });

  // 2. Data Flow: 驗證即便資料是空的，也會打開水管並送出一包 Metadata
  auto mock_stream = std::make_unique<mini_fs::MockPushDataStream>();

  EXPECT_CALL(*mock_stream, Write(testing::_))
      .WillOnce([](const ::mini_fs::PushDataRequest& request) {
        // 🎯 核心斷言：即便 data 是空的，也要確保有傳送！
        EXPECT_EQ(request.data(), "");
        EXPECT_EQ(request.downstream_replicas_size(), 1);  // 剩下 1 台小弟
        EXPECT_EQ(request.downstream_replicas(0), "192.168.0.102:50051");
        EXPECT_FALSE(request.data_id().empty());
        return true;
      });

  EXPECT_CALL(*mock_stream, Finish())
      .WillOnce(testing::Return(::grpc::Status::OK));

  EXPECT_CALL(*mock_cs_comm, OpenPushDataStream("192.168.0.101:50051"))
      .Times(1)
      .WillOnce(testing::Return(testing::ByMove(std::move(mock_stream))));

  // 3. Control Flow: 驗證寫入 0 bytes
  EXPECT_CALL(*mock_cs_comm, WriteChunk(_, _, _, _))
      .Times(1)
      .WillOnce([](const std::string& chunkserver_ip,
                   grpc::ClientContext* context,
                   const ::mini_fs::WriteChunkRequest& request,
                   ::mini_fs::WriteChunkReply* reply) {
        EXPECT_EQ(chunkserver_ip, "192.168.0.101:50051");

        reply->set_success(true);
        // 🎯 核心斷言：成功寫入了 0 Bytes
        reply->set_bytes_written(0);
        return ::grpc::Status::OK;
      });

  // [Act]
  client_ = std::make_unique<mini_fs::Client>(std::move(mock_master_comm),
                                              std::move(mock_cs_comm),
                                              "192.168.0.100:50051", 0);

  // 傳入空字串 "" (長度為 0)
  ::grpc::Status status = client_->WriteFile("/empty_file.txt", "", 0);

  // [Assert]
  EXPECT_TRUE(status.ok());
}

class ClientToChunkServerTest : public ::testing::Test {
 protected:
  void SetUp() override {}

  void TearDown() override {}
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
