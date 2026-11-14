#include "chunkserver/chunkserver.h"

#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <future>

#include "chunkserver/chunkserver.h"
#include "fs/file_system.h"
#include "utils/constants.h"
#include "utils/logger.h"

using ::testing::_;  // wildcard
using ::testing::DoAll;
using ::testing::Return;
using ::testing::SetArgReferee;

#include "mocks/mock_chunkserver_communicators.h"
#include "mocks/mock_file_system.h"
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

// ===================================================================
// Test Fixture for Async I/O Worker Pool (Clone/Snapshot)
// ===================================================================
class ChunkServerCloneTest : public ::testing::Test {
 protected:
  std::shared_ptr<MockFileSystem> mock_fs_;
  MockChunkServerMasterCommunicator* mock_master_comm_;
  std::unique_ptr<ChunkServer> chunk_server_;

  void SetUp() override {
    mock_fs_ = std::make_shared<MockFileSystem>();

    auto mock_comm = std::make_unique<MockChunkServerMasterCommunicator>();
    mock_master_comm_ = mock_comm.get();  // 保留指標以設定 EXPECT_CALL

    // 注入 Mock 依賴，並指定啟用 2 個 I/O Worker
    chunk_server_ = std::make_unique<ChunkServer>(
        std::move(mock_comm),
        std::make_unique<MockChunkServerPeerCommunicator>(),
        "192.168.1.100:50051", mock_fs_,
        []() { return std::chrono::steady_clock::now(); }, 2);
  }
};

// 測試：驗證 CloneChunk RPC 是 Non-blocking 且會在背景成功回報 Master
TEST_F(ChunkServerCloneTest,
       CloneChunk_IsNonBlocking_And_ReportsToMasterAsync) {
  // [Arrange]
  mini_fs::CloneChunkRequest req;
  req.set_original_chunk_handle("chunk-A");
  req.set_new_chunk_handle("chunk-A-cow");

  mini_fs::CloneChunkReply rep;
  grpc::ServerContext context;

  std::promise<void> task_executed_promise;
  std::future<void> task_executed_future = task_executed_promise.get_future();

  // 1. 設定 MockFileSystem 預期行為：
  // 🌟 將 CopyChunk 替換為 CloneChunk
  // 模擬底層快照雖然很快，但我們依然加上 20 毫秒的延遲，來驗證 Non-blocking
  // 機制
  EXPECT_CALL(*mock_fs_, CloneChunk("chunk-A", "chunk-A-cow"))
      .WillOnce([](const std::string&, const std::string&) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        return true;  // 模擬 Clone 成功
      });

  // 2. 設定 MockMasterCommunicator 預期行為：
  // 預期 Worker 複製完畢後，會主動呼叫 ReportCloneComplete 告訴 Master
  EXPECT_CALL(*mock_master_comm_,
              ReportCloneComplete(testing::_, testing::_, testing::_))
      .WillOnce([&task_executed_promise](
                    ::grpc::ClientContext*,
                    const ::mini_fs::ReportCloneCompleteRequest& report_req,
                    ::mini_fs::ReportCloneCompleteReply*) {
        // 驗證回報的內容是否正確
        EXPECT_EQ(report_req.new_chunk_handle(), "chunk-A-cow");
        EXPECT_TRUE(report_req.success());

        // 觸發 Promise，通知測試的主執行緒「非同步任務已完全走完」
        task_executed_promise.set_value();
        return ::grpc::Status::OK;
      });

  // [Act]
  // 記錄呼叫 RPC 前的時間
  auto start_time = std::chrono::steady_clock::now();

  // 模擬 gRPC Worker 接收到請求 (這會把 Lambda 塞進 Queue)
  ::grpc::Status status = chunk_server_->CloneChunk(&context, &req, &rep);

  auto end_time = std::chrono::steady_clock::now();
  auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                        end_time - start_time)
                        .count();

  // [Assert]
  // 驗證 1: RPC 呼叫本身是成功的，且立刻回覆 Master 收到指令
  EXPECT_TRUE(status.ok());
  EXPECT_TRUE(rep.success());

  // 驗證 2: 絕對的 Non-blocking 證明
  // 由於底層 I/O 被 Mock sleep 了 20ms，如果主執行緒有任何卡頓，耗時一定大於
  // 20ms 要求耗時必須小於 10ms，證明 Queue 成功解耦了執行緒
  EXPECT_LT(elapsed_ms, 10) << "The RPC handler blocked the thread!";

  // 驗證 3: 等待非同步任務實際執行完畢 (防止測試提早結束導致 Worker 崩潰)
  // 設定 1 秒的 Timeout，避免 Queue 寫爛時 CI 伺服器死鎖
  std::future_status wait_status =
      task_executed_future.wait_for(std::chrono::seconds(1));
  EXPECT_EQ(wait_status, std::future_status::ready)
      << "Async worker failed to process the job in time.";
}

TEST_F(ChunkServerCloneTest, GracefulShutdown_DoesNotDeadlock) {
  // [Arrange]
  // Fixture 的 SetUp 已經幫我們建立好了 chunk_server_ (包含 2 個背景 jthread)

  // 故意塞入一個會稍微耗時的任務，確保 Worker 正在運作中
  chunk_server_->EnqueueIOTask(
      []() { std::this_thread::sleep_for(std::chrono::milliseconds(10)); });

  // [Act & Assert]
  // 主動提早銷毀 ChunkServer 物件
  // 如果 IOWorkerLoop 的 stop_token 處理有瑕疵（例如沒正確喚醒 CV），
  // 這裡的 reset() 就會因為 jthread::join() 等不到執行緒結束而永久卡死
  // (Deadlock)。 只要這行能順利執行完畢且不
  // Timeout，就證明優雅關機實作是完美的。
  chunk_server_.reset();

  SUCCEED() << "ChunkServer destroyed successfully without blocking.";
}

TEST_F(ChunkServerCloneTest, ConcurrencyStressTest_NoTaskLost) {
  std::atomic<int> completed_tasks{0};
  const int num_producers = 4;
  const int tasks_per_producer = 100;
  const int total_expected_tasks = num_producers * tasks_per_producer;

  // [Act] 建立 4 條併發的發送端執行緒，狂塞任務
  std::vector<std::thread> producers;
  for (int i = 0; i < num_producers; ++i) {
    producers.emplace_back([this, &completed_tasks, tasks_per_producer]() {
      for (int j = 0; j < tasks_per_producer; ++j) {
        chunk_server_->EnqueueIOTask([&completed_tasks]() {
          // 背景 I/O Worker 取出任務後，增加計數
          completed_tasks.fetch_add(1, std::memory_order_relaxed);
        });
      }
    });
  }

  // 等待所有發送端把任務「塞完」
  for (auto& t : producers) {
    t.join();
  }

  // [Assert] 等待背景 I/O Workers 把這 400 個任務「做完」
  // 設定 2 秒鐘的 Timeout 防止無限等待
  auto start_time = std::chrono::steady_clock::now();
  bool all_done = false;

  while (std::chrono::steady_clock::now() - start_time <
         std::chrono::seconds(2)) {
    if (completed_tasks.load() == total_expected_tasks) {
      all_done = true;
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }

  EXPECT_TRUE(all_done) << "Completed tasks: " << completed_tasks.load()
                        << " / " << total_expected_tasks;
}

TEST_F(ChunkServerCloneTest, RejectsCloneWhenLeaseNotExpired) {
  // [Arrange]
  std::string original_chunk_handle = "chunk-A";
  std::string data_id = "test-uuid-expire";

  // 1. 把資料放進 Staging Buffer (資料流成功)
  mini_fs::PushDataRequest push_req;
  push_req.set_chunk_handle(original_chunk_handle);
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
  lease_req.set_chunk_handle(original_chunk_handle);
  lease_req.set_lease_duration_seconds(60);  // TTL = 1s

  mini_fs::GrantLeaseReply lease_rep;
  grpc::ServerContext lease_context;

  chunk_server_->GrantLease(&lease_context, &lease_req, &lease_rep);
  ASSERT_TRUE(lease_rep.success());

  std::string new_chunk_handle = original_chunk_handle + "-cow";

  EXPECT_CALL(*mock_fs_, CloneChunk(::testing::_, ::testing::_)).Times(0);
  EXPECT_CALL(*mock_master_comm_,
              ReportCloneComplete(::testing::_, ::testing::_, ::testing::_))
      .Times(0);

  grpc::ServerContext clone_context;

  mini_fs::CloneChunkRequest clone_req;
  clone_req.set_original_chunk_handle(original_chunk_handle);
  clone_req.set_new_chunk_handle(new_chunk_handle);

  mini_fs::CloneChunkReply clone_rep;
  ::grpc::Status status =
      chunk_server_->CloneChunk(&clone_context, &clone_req, &clone_rep);

  ASSERT_THAT(status.error_code(), ::grpc::StatusCode::FAILED_PRECONDITION);
}

TEST_F(ChunkServerCloneTest, ReportsFailureToMasterWhenDiskCloneFails) {
  grpc::ServerContext context;

  mini_fs::CloneChunkRequest req;
  req.set_original_chunk_handle("chunk-A");
  req.set_new_chunk_handle("chunk-A-cow");

  mini_fs::CloneChunkReply rep;

  std::promise<void> task_executed_promise;
  std::future<void> task_executed_future = task_executed_promise.get_future();

  // 模擬 Clone 失敗，並加入延遲以驗證非阻塞
  EXPECT_CALL(*mock_fs_, CloneChunk("chunk-A", "chunk-A-cow"))
      .WillOnce([](const std::string&, const std::string&) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        return false;
      });

  EXPECT_CALL(*mock_master_comm_,
              ReportCloneComplete(testing::_, testing::_, testing::_))
      .WillOnce([&task_executed_promise](
                    ::grpc::ClientContext*,
                    const ::mini_fs::ReportCloneCompleteRequest& report_req,
                    ::mini_fs::ReportCloneCompleteReply*) {
        // 驗證是否如實回報失敗 (success = false)
        EXPECT_EQ(report_req.new_chunk_handle(), "chunk-A-cow");
        EXPECT_FALSE(report_req.success());

        task_executed_promise.set_value();
        return ::grpc::Status::OK;
      });

  auto start_time = std::chrono::steady_clock::now();

  ::grpc::Status status = chunk_server_->CloneChunk(&context, &req, &rep);

  auto end_time = std::chrono::steady_clock::now();
  auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                        end_time - start_time)
                        .count();

  // 驗證：即使背景會失敗，前端 RPC 依然要立即回傳 OK，且耗時極短
  EXPECT_TRUE(status.ok());
  EXPECT_TRUE(rep.success());
  EXPECT_LT(elapsed_ms, 10) << "The RPC handler blocked the thread!";

  std::future_status wait_status =
      task_executed_future.wait_for(std::chrono::seconds(1));

  EXPECT_EQ(wait_status, std::future_status::ready)
      << "Async worker failed to process the job in time.";
}

}  // namespace mini_fs
