#include "chunkserver/chunkserver.h"

#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>

#include "chunkserver/chunkserver.h"
#include "fs/file_system.h"
#include "utils/constants.h"
#include "utils/logger.h"

using ::testing::_;  // wildcard
using ::testing::DoAll;
using ::testing::Return;
using ::testing::SetArgReferee;

#include "mocks/mock_chunkserver_communicators.h"
#include "mocks/mock_push_data_stream.h"

namespace mini_fs {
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
    auto mock_comm = std::make_unique<MockChunkServerMasterCommunicator>();
    auto mock_cs_peer_comm =
        std::make_unique<MockChunkServerPeerCommunicator>();
    mock_master_comm_ = mock_comm.get();
    mock_peer_comm_ = mock_cs_peer_comm.get();
    chunk_server_ = std::make_unique<mini_fs::ChunkServer>(
        std::move(mock_comm), std::move(mock_cs_peer_comm), "127.0.0.1:50051",
        nullptr);
  }
  MockChunkServerMasterCommunicator* mock_master_comm_;
  MockChunkServerPeerCommunicator* mock_peer_comm_;
};

TEST_F(ChunkServerTest, SendHeartbeatSuccessfully) {
  // [Arrange: write script]
  // Expect (EXPECT_CALL) mock_master_ to be called SendHeartbeat once
  // (Times(1))

  EXPECT_CALL(*mock_master_comm_,
              SendHeartbeat(testing::_, testing::_, testing::_))
      .Times(1)
      .WillOnce([](::grpc::ClientContext* context,
                   const ::mini_fs::HeartbeatRequest& request,
                   ::mini_fs::HeartbeatReply* response) {
        // Verify if ChunkServer obediently sends its own ID over
        EXPECT_EQ(request.chunkserver_id(), "127.0.0.1:50051");

        // Stand-in acting: set return value, pretend Master handled it
        // successfully
        response->set_success(true);
        return ::grpc::Status::OK;
      });

  // [Act: start run the target]
  bool result = chunk_server_->SendHeartbeatOnce();

  // [Assert: verify result]
  EXPECT_TRUE(result);  // should receive true
}

TEST_F(ChunkServerTest, PushData_IncompleteRequest_ReturnsInvalidArgument) {
  mini_fs::PushDataRequest req;
  // 故意什麼都不設定，或只設定一半
  req.set_chunk_handle("ch-123");

  mini_fs::PushDataReply rep;

  // 🌟 模擬串流：只讀一次，回傳這包壞掉的 req
  bool has_read = false;
  auto mock_reader = [&](mini_fs::PushDataRequest* out_req) {
    if (!has_read) {
      *out_req = req;
      has_read = true;
      return true;
    }
    return false;
  };

  ::grpc::Status status = chunk_server_->PushDataInternal(mock_reader, &rep);

  EXPECT_FALSE(status.ok());
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::INVALID_ARGUMENT);
  EXPECT_FALSE(rep.success());
}

// Testing: padding very large chunk of data malickously (defensive testing)
TEST_F(ChunkServerTest, PushData_OversizedData_ReturnsOutOfRange) {
  mini_fs::PushDataRequest req;
  req.set_chunk_handle("ch-123");
  req.set_data_id("data-123");

  // 產生一個比 kChunkSize (假設為 64MB) 還大 1 Byte 的字串
  // 註：如果你的測試環境記憶體不夠，這裡可以改成 kChunkSize + 1
  req.set_data(
      std::string(mini_fs::constants::chunkserver::kChunkSize + 1, 'X'));

  mini_fs::PushDataReply rep;

  // 🌟 模擬串流
  bool has_read = false;
  auto mock_reader = [&](mini_fs::PushDataRequest* out_req) {
    if (!has_read) {
      *out_req = req;
      has_read = true;
      return true;
    }
    return false;
  };

  ::grpc::Status status = chunk_server_->PushDataInternal(mock_reader, &rep);

  EXPECT_FALSE(status.ok());
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::OUT_OF_RANGE);
  EXPECT_FALSE(rep.success());
}

// 測試 3：WriteChunk 找不到提貨單 (Staging Buffer 中沒有資料)
TEST_F(ChunkServerTest, WriteChunk_DataNotFound_ReturnsNotFound) {
  mini_fs::WriteChunkRequest req;
  req.set_chunk_handle("ch-999");
  req.set_data_id("ghost-data-id");  // 暫存區絕對沒有這個 ID
  req.set_offset(0);

  mini_fs::WriteChunkReply rep;
  ::grpc::ServerContext context;

  // 直接呼叫 WriteChunk (沒有事先 PushData)
  ::grpc::Status status = chunk_server_->WriteChunk(&context, &req, &rep);

  EXPECT_FALSE(status.ok());
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::NOT_FOUND);
}

// 測試 4：Heartbeat 遇到 Master 當機時的處理
TEST_F(ChunkServerTest, SendHeartbeatOnce_FailsWhenMasterDown) {
  mini_fs::HeartbeatRequest req;
  mini_fs::HeartbeatReply rep;

  EXPECT_CALL(*mock_master_comm_,
              SendHeartbeat(testing::_, testing::_, testing::_))
      .WillOnce(testing::Return(
          ::grpc::Status(::grpc::StatusCode::UNAVAILABLE, "Master is dead")));

  // 執行心跳發送
  bool success = chunk_server_->SendHeartbeatOnce();

  // 驗證 ChunkServer 應該優雅地回傳 false，而不是直接 Crash
  EXPECT_FALSE(success);
}

// 🌟 測試：流水線成功轉發，且正確執行 Pop Front 剔除自己
TEST_F(ChunkServerTest,
       PushData_ForwardsToNextReplica_WhenDownstreamIsNotEmpty) {
  // [Arrange] 準備一包帶有 2 個下游的資料
  mini_fs::PushDataRequest req;
  req.set_chunk_handle("ch-pipeline-1");
  req.set_data_id("data-id-999");
  req.set_data("Linear Pipeline Data!");
  // 假設名單上有 B 跟 C
  req.add_downstream_replicas("192.168.1.102:50051");  // B (Next)
  req.add_downstream_replicas("192.168.1.103:50051");  // C (Next-Next)

  mini_fs::PushDataReply rep;

  // 🌟 模擬串流
  bool has_read = false;
  auto mock_reader = [&](mini_fs::PushDataRequest* out_req) {
    if (!has_read) {
      *out_req = req;
      has_read = true;
      return true;
    }
    return false;
  };

  // 攔截 OpenPushDataStream，檢查轉發出去的封包對不對！
  auto mock_stream = std::make_unique<MockPushDataStream>();
  EXPECT_CALL(*mock_stream, Write(_))
      .WillOnce([](const mini_fs::PushDataRequest& fwd_req) {
        // 核心斷言：檢查 B 拿到的名單是不是只剩下 C (長度為 1)
        EXPECT_EQ(fwd_req.downstream_replicas_size(), 1);
        EXPECT_EQ(fwd_req.downstream_replicas(0), "192.168.1.103:50051");
        // 資料是否完好無損
        EXPECT_EQ(fwd_req.data(), "Linear Pipeline Data!");
        return true;
      });
  EXPECT_CALL(*mock_stream, Finish()).WillOnce(Return(::grpc::Status::OK));

  EXPECT_CALL(*mock_peer_comm_, OpenPushDataStream("192.168.1.102:50051"))
      .WillOnce(Return(testing::ByMove(std::move(mock_stream))));

  // [Act]
  ::grpc::Status status = chunk_server_->PushDataInternal(mock_reader, &rep);

  // [Assert]
  EXPECT_TRUE(status.ok());
  EXPECT_TRUE(rep.success());
}

TEST_F(ChunkServerTest, PushData_ReturnsError_WhenForwardingFails) {
  // [Arrange]
  mini_fs::PushDataRequest req;
  req.set_chunk_handle("ch-pipeline-2");
  req.set_data_id("data-id-888");
  req.set_data("Data to drop");
  req.add_downstream_replicas("192.168.1.102:50051");  // B (Next)

  mini_fs::PushDataReply rep;

  bool has_read = false;
  auto mock_reader = [&](mini_fs::PushDataRequest* out_req) {
    if (!has_read) {
      *out_req = req;
      has_read = true;
      return true;
    }
    return false;
  };

  // 模擬 B 機器掛掉了，連線回傳 UNAVAILABLE
  auto mock_stream = std::make_unique<MockPushDataStream>();
  EXPECT_CALL(*mock_stream, Write(_)).WillOnce(Return(true));
  EXPECT_CALL(*mock_stream, Finish())
      .WillOnce(Return(::grpc::Status(::grpc::StatusCode::UNAVAILABLE,
                                      "Next replica is dead")));

  EXPECT_CALL(*mock_peer_comm_, OpenPushDataStream("192.168.1.102:50051"))
      .WillOnce(Return(testing::ByMove(std::move(mock_stream))));

  // [Act]
  ::grpc::Status status = chunk_server_->PushDataInternal(mock_reader, &rep);

  // [Assert] 驗證自己 (A) 也會對上游回傳相同的錯誤
  EXPECT_FALSE(status.ok());
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::UNAVAILABLE);
  EXPECT_EQ(status.error_message(), "Next replica is dead");
}

// ========= ChunkServerTest End =========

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
  MOCK_METHOD(bool, DeleteChunk, (const std::string& chunk_handle), (override));
};

// 2. 測試治具
class ChunkServerWriteTest : public ::testing::Test {
 protected:
  std::shared_ptr<MockFileSystem> mock_fs_;
  std::unique_ptr<ChunkServer> chunk_server_;

  std::chrono::steady_clock::time_point fake_now_;

  void SetUp() override {
    mock_fs_ = std::make_shared<MockFileSystem>();
    fake_now_ = std::chrono::steady_clock::now();

    auto mock_time_provider = [this]() { return fake_now_; };

    // 把假硬碟注入給 ChunkServer！完全不碰真實硬碟！
    chunk_server_ = std::make_unique<ChunkServer>(
        std::make_unique<MockChunkServerMasterCommunicator>(),
        std::make_unique<MockChunkServerPeerCommunicator>(),
        "192.168.1.100:50051", mock_fs_, mock_time_provider);
  }

  void FastForwardTime(std::chrono::seconds sec) { fake_now_ += sec; }
};

TEST_F(ChunkServerWriteTest, WriteNewChunkSuccessfully) {
  // [Arrange] 嚴格規範假硬碟會收到什麼參數
  std::string write_string = "Hello Mini Fs!";
  int32_t write_string_bytes = write_string.length();
  EXPECT_CALL(*mock_fs_, WriteFile("chunk-1001", 0,
                                   write_string))
      .Times(1)
      .WillOnce(testing::Return(true));  // 假裝寫入成功

  // stage 1: data flow
  mini_fs::PushDataRequest push_req;
  push_req.set_chunk_handle("chunk-1001");
  push_req.set_data_id("test-uuid-999");  // 發一張號碼牌
  push_req.set_data(write_string);
  mini_fs::PushDataReply push_rep;

  bool has_read = false;
  auto mock_reader = [&](mini_fs::PushDataRequest* out_req) {
    if (!has_read) {
      *out_req = push_req;
      has_read = true;
      return true;
    }
    return false;
  };

  // 先打 PushData 讓 Server 把資料存進 StagingBuffer
  chunk_server_->PushDataInternal(mock_reader, &push_rep);
  EXPECT_TRUE(push_rep.success());

  // 🌟 補上這段：先發給自己一個租約，假裝 Master 剛授權給我
  mini_fs::GrantLeaseRequest lease_req;
  lease_req.set_chunk_handle("chunk-1001");  // 假設你要寫入的 chunk 是這個
  lease_req.set_lease_duration_seconds(60);
  mini_fs::GrantLeaseReply lease_rep;
  grpc::ServerContext lease_context;

  // 直接呼叫 ChunkServer 的 RPC Handler
  chunk_server_->GrantLease(&lease_context, &lease_req, &lease_rep);
  ASSERT_TRUE(lease_rep.success());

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

// ===================================================================
// Test: ChunkServer rejects write when local lease expires (Split-Brain
// Prevention)
// ===================================================================
TEST_F(ChunkServerWriteTest, WriteRejectedWhenLocalLeaseExpires) {
  // [Arrange]
  std::string chunk_handle = "chunk-expire-999";
  std::string data_id = "test-uuid-expire";

  // 1. 把資料放進 Staging Buffer (資料流成功)
  mini_fs::PushDataRequest push_req;
  push_req.set_chunk_handle(chunk_handle);
  push_req.set_data_id(data_id);
  push_req.set_data("Late data");
  mini_fs::PushDataReply push_rep;

  bool has_read = false;
  auto mock_reader = [&](mini_fs::PushDataRequest* out_req) {
    if (!has_read) {
      *out_req = push_req;
      has_read = true;
      return true;
    }
    return false;
  };
  chunk_server_->PushDataInternal(mock_reader, &push_rep);
  ASSERT_TRUE(push_rep.success());

  // 2. 🌟 關鍵：Master 發放了一個「只有 1 秒鐘」的超短租約
  mini_fs::GrantLeaseRequest lease_req;
  lease_req.set_chunk_handle(chunk_handle);
  lease_req.set_lease_duration_seconds(1);  // TTL = 1s
  mini_fs::GrantLeaseReply lease_rep;
  grpc::ServerContext lease_context;

  chunk_server_->GrantLease(&lease_context, &lease_req, &lease_rep);

  ASSERT_TRUE(lease_rep.success());

  // 3. 模擬網路斷線/時間流逝 (等待 1.5 秒，確保租約過期)
  FastForwardTime(std::chrono::seconds(15));

  // [Act]
  // Client 拿著舊資訊跑來寫入
  ::grpc::ServerContext context;
  mini_fs::WriteChunkRequest write_req;
  write_req.set_chunk_handle(chunk_handle);
  write_req.set_data_id(data_id);
  write_req.set_offset(0);
  mini_fs::WriteChunkReply write_rep;

  ::grpc::Status status =
      chunk_server_->WriteChunk(&context, &write_req, &write_rep);

  // [Assert]
  // 必須被 ChunkServer 的 Lease Guard 無情拒絕！
  EXPECT_FALSE(status.ok());
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::PERMISSION_DENIED);
}

class ChunkServerReadTest : public ::testing::Test {
 protected:
  std::shared_ptr<MockFileSystem> mock_fs_;
  std::unique_ptr<ChunkServer> chunk_server_;
  void SetUp() override {
    mock_fs_ = std::make_shared<MockFileSystem>();
    chunk_server_ = std::make_unique<ChunkServer>(
        std::make_unique<MockChunkServerMasterCommunicator>(),
        std::make_unique<MockChunkServerPeerCommunicator>(),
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
