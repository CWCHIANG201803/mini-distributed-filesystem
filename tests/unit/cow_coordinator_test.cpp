

#include "master/cow_coordinator.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <latch>

#include "master/chunk_manager.h"
#include "mocks/mock_master_communicators.h"
#include "mocks/mock_time_engine.h"
#include "utils/logger.h"
#include "utils/utils.h"

namespace mini_fs::test {
using ::testing::_;
using ::testing::Invoke;
using ::testing::Return;

class CoWCoordinatorTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // 建立基礎建設
    time_engine_ = std::make_unique<MockTimeEngine>();
    thread_pool_ = std::make_unique<ThreadPool>(2);
    mock_comm_ = std::make_unique<MockMasterChunkServerCommunicator>();

    // 初始化 Coordinator
    cow_coordinator_ = std::make_unique<CoWCoordinator>(
        &chunk_manager_, mock_comm_.get(), time_engine_->GetQueue(),
        *thread_pool_, time_engine_->GetProvider());

    // 準備假資料：設定一個存在的舊 Chunk 及其 Lease
    std::string old_handle = "ch-1000";
    chunk_manager_.RestoreChunk(
        old_handle, {"192.168.1.100", "192.168.1.101", "192.168.1.102"});

    LeaseInfo lease;
    lease.primary = "192.168.1.100";
    // lease time is 10 sec
    lease.expiration_time =
        time_engine_->GetProvider()() + std::chrono::seconds(10);
    chunk_manager_.UpdateLease(old_handle, lease);
    Logger::enable_debug = false;
    Logger::enable_info = false;
  }

  void TearDown() override {
    // 確保 ThreadPool 在測試結束時優雅關閉
    thread_pool_.reset();
  }

  std::unique_ptr<MockTimeEngine> time_engine_;
  std::unique_ptr<ThreadPool> thread_pool_;
  std::unique_ptr<MockMasterChunkServerCommunicator> mock_comm_;
  ChunkManager chunk_manager_;
  std::unique_ptr<CoWCoordinator> cow_coordinator_;
};

// ============================================================================
// Test 1: 快樂路徑 (租約過期 -> 分配新 Chunk -> 發送 RPC -> 收到回呼)
// ============================================================================
TEST_F(CoWCoordinatorTest, SuccessfulCloneFlow) {
  const std::string file_name = "test.txt";
  const int chunk_index = 0;
  const std::string old_handle = "ch-1000";
  const std::vector<std::string> expected_ips = {
      "192.168.1.100", "192.168.1.101", "192.168.1.102"};

  std::mutex mock_mtx;
  std::string allocated_new_handle;
  std::unordered_set<std::string> called_targets;
  std::promise<void> all_rpcs_sent_promise;
  auto all_rpcs_sent_future = all_rpcs_sent_promise.get_future();

  // 1. 預期 3 台 Replica 各收到一次 CloneChunk，且 new_chunk_handle 相同
  // under the hood of function `WaitForClone`, CloneChunk is called to clone
  // chunk
  EXPECT_CALL(*mock_comm_, CloneChunk(_, _, _, _))
      .Times(expected_ips.size())
      .WillRepeatedly([&](::grpc::ClientContext*, const std::string& target_ip,
                          const ::mini_fs::CloneChunkRequest& req,
                          ::mini_fs::CloneChunkReply* reply) {
        EXPECT_EQ(req.original_chunk_handle(), old_handle);
        reply->set_success(true);

        std::lock_guard<std::mutex> lock(mock_mtx);
        if (allocated_new_handle.empty()) {
          allocated_new_handle = req.new_chunk_handle();
        } else {
          EXPECT_EQ(allocated_new_handle, req.new_chunk_handle());
        }
        called_targets.insert(target_ip);
        if (called_targets.size() == expected_ips.size()) {
          all_rpcs_sent_promise.set_value();
        }
        return ::grpc::Status::OK;
      });

  // 2. 模擬 Client 請求 CoW，確認 Lease 過期前處於掛起狀態
  auto cow_future =
      cow_coordinator_->WaitForClone(file_name, chunk_index, old_handle);
  EXPECT_EQ(cow_future.wait_for(std::chrono::milliseconds(10)),
            std::future_status::timeout);

  // 3. 推進時間 15 秒 (超越 Lease 的 10 秒)
  time_engine_->Advance(std::chrono::seconds(15));

  // 4. 等待 3 台 Replica 的 RPC 全部發射完畢
  ASSERT_EQ(all_rpcs_sent_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  EXPECT_FALSE(allocated_new_handle.empty());

  // 5. 逐台回報，驗證 Barrier 與去重邏輯
  // async operation.
  cow_coordinator_->OnReportCloneComplete(allocated_new_handle, "192.168.1.100",
                                          true);
  // 故意讓 .100 重複回報一次，不應灌水計數
  cow_coordinator_->OnReportCloneComplete(allocated_new_handle, "192.168.1.100",
                                          true);
  cow_coordinator_->OnReportCloneComplete(allocated_new_handle, "192.168.1.101",
                                          true);

  // 進度仍為 2/3，Client 必須持續阻塞
  EXPECT_EQ(cow_future.wait_for(std::chrono::milliseconds(20)),
            std::future_status::timeout);

  // 最後一台 .102 回報完成 (3/3)
  cow_coordinator_->OnReportCloneComplete(allocated_new_handle, "192.168.1.102",
                                          true);

  // 6. 驗證 Client 立刻甦醒並拿到新的 Handle
  ASSERT_EQ(cow_future.wait_for(std::chrono::milliseconds(100)),
            std::future_status::ready);
  EXPECT_EQ(cow_future.get(), allocated_new_handle);
}

TEST_F(CoWCoordinatorTest, WaitForClone_DeduplicatesSameFileAndChunkIndex) {
  const std::string file_name = "/a.txt";
  constexpr int32_t kChunkIndex = 0;
  const std::string old_handle = "ch-1000";  // SetUp() 已掛上 10 秒舊 Lease
  const std::vector<std::string> expected_ips = {
      "192.168.1.100", "192.168.1.101", "192.168.1.102"};

  struct Capture {
    std::mutex mtx;
    std::string new_handle;
    std::unordered_set<std::string> called_targets;
    bool signaled = false;
    std::promise<void> all_dispatched;
  };
  auto capture = std::make_shared<Capture>();
  auto dispatched_future = capture->all_dispatched.get_future();

  // 嚴格斷言：3 個 Client 併發請求同檔同 chunk，只會觸發一輪 CoW (3 次 RPC)
  EXPECT_CALL(*mock_comm_, CloneChunk(_, _, _, _))
      .Times(expected_ips.size())
      .WillRepeatedly(
          [capture, old_handle, expected_count = expected_ips.size()](
              ::grpc::ClientContext*, const std::string& target_ip,
              const ::mini_fs::CloneChunkRequest& req,
              ::mini_fs::CloneChunkReply* reply) {
            EXPECT_EQ(req.original_chunk_handle(), old_handle);
            reply->set_success(true);

            std::lock_guard<std::mutex> lock(capture->mtx);
            if (capture->new_handle.empty()) {
              capture->new_handle = req.new_chunk_handle();
            } else {
              EXPECT_EQ(capture->new_handle, req.new_chunk_handle());
            }
            capture->called_targets.insert(target_ip);
            if (!capture->signaled &&
                capture->called_targets.size() == expected_count) {
              capture->signaled = true;
              capture->all_dispatched.set_value();
            }
            return ::grpc::Status::OK;
          });

  // 1. 3 個 Client 同時對同一個 (filename, chunk_index) 發起 CoW
  auto future1 =
      cow_coordinator_->WaitForClone(file_name, kChunkIndex, old_handle);
  auto future2 =
      cow_coordinator_->WaitForClone(file_name, kChunkIndex, old_handle);
  auto future3 =
      cow_coordinator_->WaitForClone(file_name, kChunkIndex, old_handle);

  // 2. 舊 Lease 尚未過期前，所有 Client 皆應掛起等待
  EXPECT_EQ(future1.wait_for(std::chrono::milliseconds(10)),
            std::future_status::timeout);
  EXPECT_EQ(future2.wait_for(std::chrono::milliseconds(10)),
            std::future_status::timeout);
  EXPECT_EQ(future3.wait_for(std::chrono::milliseconds(10)),
            std::future_status::timeout);

  // 3. 推進時間超越 10 秒 Lease，喚醒協程並派發 CloneChunk RPC
  time_engine_->Advance(std::chrono::seconds(15));

  ASSERT_EQ(dispatched_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  dispatched_future.get();

  std::string new_handle;
  {
    std::lock_guard<std::mutex> lock(capture->mtx);
    new_handle = capture->new_handle;
    for (const auto& ip : expected_ips) {
      EXPECT_EQ(capture->called_targets.count(ip), 1);
    }
  }
  ASSERT_FALSE(new_handle.empty());
  EXPECT_NE(new_handle, old_handle);

  // 4. 模擬 3 台 Replica 回報複製完成
  for (const auto& ip : expected_ips) {
    cow_coordinator_->OnReportCloneComplete(new_handle, ip, true);
  }

  // 5. 3 個 Client 應同時甦醒並取得相同的 new_handle
  ASSERT_EQ(future1.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  ASSERT_EQ(future2.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  ASSERT_EQ(future3.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);

  EXPECT_EQ(future1.get(), new_handle);
  EXPECT_EQ(future2.get(), new_handle);
  EXPECT_EQ(future3.get(), new_handle);
}

TEST_F(CoWCoordinatorTest,
       WaitForClone_IsolatesDifferentFilesSharingSameChunk) {
  const std::vector<std::string> replicas = {
      "192.168.0.101:50051", "192.168.0.102:50051", "192.168.0.103:50051"};
  const std::string old_handle = chunk_manager_.AllocateNewChunk(replicas);
  ASSERT_FALSE(old_handle.empty());

  struct MultiCapture {
    std::mutex mtx;
    std::unordered_map<std::string, std::unordered_set<std::string>>
        dispatched_by_handle;
    size_t total_calls = 0;
    bool signaled = false;
    std::promise<void> all_dispatched;
  };
  auto capture = std::make_shared<MultiCapture>();
  auto dispatched_future = capture->all_dispatched.get_future();
  const size_t expected_total_calls = 2 * replicas.size();

  EXPECT_CALL(*mock_comm_,
              CloneChunk(testing::_, testing::_, testing::_, testing::_))
      .Times(expected_total_calls)
      .WillRepeatedly([capture, old_handle, expected_total_calls](
                          grpc::ClientContext*, const std::string& target_ip,
                          const mini_fs::CloneChunkRequest& req,
                          mini_fs::CloneChunkReply* reply) {
        EXPECT_EQ(req.original_chunk_handle(), old_handle);
        reply->set_success(true);

        std::lock_guard<std::mutex> lock(capture->mtx);
        capture->dispatched_by_handle[req.new_chunk_handle()].insert(target_ip);
        capture->total_calls++;
        if (!capture->signaled &&
            capture->total_calls == expected_total_calls) {
          capture->signaled = true;
          capture->all_dispatched.set_value();
        }
        return grpc::Status::OK;
      });

  // 兩個不同檔案對同一個 old_handle 同時觸發 CoW
  auto future_a = cow_coordinator_->WaitForClone("/a.txt", 0, old_handle);
  auto future_b = cow_coordinator_->WaitForClone("/b.txt", 0, old_handle);

  ASSERT_EQ(dispatched_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  dispatched_future.get();

  std::vector<std::string> allocated_handles;
  {
    std::lock_guard<std::mutex> lock(capture->mtx);
    ASSERT_EQ(capture->dispatched_by_handle.size(), 2);
    for (const auto& [new_handle, targets] : capture->dispatched_by_handle) {
      EXPECT_FALSE(new_handle.empty());
      EXPECT_NE(new_handle, old_handle);
      EXPECT_EQ(targets.size(), replicas.size());
      allocated_handles.push_back(new_handle);
    }
  }

  for (const auto& new_handle : allocated_handles) {
    for (const auto& ip : replicas) {
      cow_coordinator_->OnReportCloneComplete(new_handle, ip, true);
    }
  }

  ASSERT_EQ(future_a.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  ASSERT_EQ(future_b.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);

  const std::string handle_a = future_a.get();
  const std::string handle_b = future_b.get();
  EXPECT_NE(handle_a, old_handle);
  EXPECT_NE(handle_b, old_handle);
  EXPECT_NE(handle_a, handle_b);
}

TEST_F(CoWCoordinatorTest,
       CloneChunkRpcFailure_FailsFastReclaimsChunkAndAllowsRetry) {
  const std::string file_name = "/a.txt";
  constexpr int32_t kChunkIndex = 0;
  const std::string old_handle = "ch-1000";  // SetUp() 已掛上 10 秒舊 Lease
  const std::vector<std::string> expected_ips = {
      "192.168.1.100", "192.168.1.101", "192.168.1.102"};
  const std::string failing_ip = expected_ips.back();

  struct Capture {
    std::mutex mtx;
    std::string new_handle;
    std::unordered_set<std::string> called_targets;
    bool signaled = false;
    std::promise<void> all_dispatched;
  };

  // =========================================================================
  // Phase 1: 模擬其中 1 台 CloneChunk RPC 回傳失敗 -> Fail-Fast 並回收 Handle
  // =========================================================================
  auto capture_fail = std::make_shared<Capture>();
  auto dispatched_fail = capture_fail->all_dispatched.get_future();

  EXPECT_CALL(*mock_comm_, CloneChunk(_, _, _, _))
      .Times(expected_ips.size())
      .WillRepeatedly([capture_fail, old_handle, failing_ip,
                       expected_count = expected_ips.size()](
                          ::grpc::ClientContext*, const std::string& target_ip,
                          const ::mini_fs::CloneChunkRequest& req,
                          ::mini_fs::CloneChunkReply* reply) {
        EXPECT_EQ(req.original_chunk_handle(), old_handle);

        {
          std::lock_guard<std::mutex> lock(capture_fail->mtx);
          if (capture_fail->new_handle.empty()) {
            capture_fail->new_handle = req.new_chunk_handle();
          } else {
            EXPECT_EQ(capture_fail->new_handle, req.new_chunk_handle());
          }
          capture_fail->called_targets.insert(target_ip);
          if (!capture_fail->signaled &&
              capture_fail->called_targets.size() == expected_count) {
            capture_fail->signaled = true;
            capture_fail->all_dispatched.set_value();
          }
        }

        if (target_ip == failing_ip) {
          reply->set_success(false);
          return ::grpc::Status(::grpc::StatusCode::UNAVAILABLE,
                                "simulated replica failure");
        }
        reply->set_success(true);
        return ::grpc::Status::OK;
      });

  auto cow_future =
      cow_coordinator_->WaitForClone(file_name, kChunkIndex, old_handle);
  EXPECT_EQ(cow_future.wait_for(std::chrono::milliseconds(10)),
            std::future_status::timeout);

  // 推進時間讓舊 Lease 過期，觸發第一輪 CoW
  time_engine_->Advance(std::chrono::seconds(15));

  // 不需等任何 OnReportCloneComplete，Client 必須立刻收到空字串 (Fail-Fast)
  ASSERT_EQ(cow_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  EXPECT_EQ(cow_future.get(), "");

  // 等 3 台 RPC 都在 ThreadPool 裡跑完，避免第一輪殘留任務干擾第二輪 Mock
  ASSERT_EQ(dispatched_fail.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  dispatched_fail.get();

  std::string failed_handle;
  {
    std::lock_guard<std::mutex> lock(capture_fail->mtx);
    failed_handle = capture_fail->new_handle;
  }
  ASSERT_FALSE(failed_handle.empty());
  EXPECT_NE(failed_handle, old_handle);

  // 驗證失敗配發出的 new_handle 已被 ChunkManager 回收
  EXPECT_FALSE(chunk_manager_.GetReplicas(failed_handle).has_value());

  testing::Mock::VerifyAndClearExpectations(mock_comm_.get());

  // =========================================================================
  // Phase 2: 同一個 (file_name, chunk_index) 立刻重試 -> 應正常成功
  // =========================================================================
  auto capture_retry = std::make_shared<Capture>();
  auto dispatched_retry = capture_retry->all_dispatched.get_future();

  EXPECT_CALL(*mock_comm_, CloneChunk(_, _, _, _))
      .Times(expected_ips.size())
      .WillRepeatedly(
          [capture_retry, old_handle, expected_count = expected_ips.size()](
              ::grpc::ClientContext*, const std::string& target_ip,
              const ::mini_fs::CloneChunkRequest& req,
              ::mini_fs::CloneChunkReply* reply) {
            EXPECT_EQ(req.original_chunk_handle(), old_handle);
            reply->set_success(true);

            std::lock_guard<std::mutex> lock(capture_retry->mtx);
            if (capture_retry->new_handle.empty()) {
              capture_retry->new_handle = req.new_chunk_handle();
            } else {
              EXPECT_EQ(capture_retry->new_handle, req.new_chunk_handle());
            }
            capture_retry->called_targets.insert(target_ip);
            if (!capture_retry->signaled &&
                capture_retry->called_targets.size() == expected_count) {
              capture_retry->signaled = true;
              capture_retry->all_dispatched.set_value();
            }
            return ::grpc::Status::OK;
          });

  // 舊 Lease 在 Phase 1 已過期，重試會直接派發 CloneChunk
  auto cow_future_retry =
      cow_coordinator_->WaitForClone(file_name, kChunkIndex, old_handle);

  ASSERT_EQ(dispatched_retry.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  dispatched_retry.get();

  std::string retry_handle;
  {
    std::lock_guard<std::mutex> lock(capture_retry->mtx);
    retry_handle = capture_retry->new_handle;
  }
  ASSERT_FALSE(retry_handle.empty());
  EXPECT_NE(retry_handle, old_handle);
  EXPECT_NE(retry_handle, failed_handle);

  // 模擬 3 台回報完成
  for (const auto& ip : expected_ips) {
    cow_coordinator_->OnReportCloneComplete(retry_handle, ip, true);
  }

  ASSERT_EQ(cow_future_retry.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  EXPECT_EQ(cow_future_retry.get(), retry_handle);
}

TEST_F(CoWCoordinatorTest,
       ReportCloneCompleteFailure_FailsFastReclaimsChunkAndAllowsRetry) {
  const std::string file_name = "test.txt";
  const int chunk_index = 0;
  const std::string old_handle = "ch-1000";
  const std::vector<std::string> expected_ips = {
      "192.168.1.100", "192.168.1.101", "192.168.1.102"};

  struct Capture {
    std::mutex mtx;
    std::string new_handle;
    std::unordered_set<std::string> called_targets;
    bool signaled = false;
    std::promise<void> all_dispatched;
  };

  auto capture_init = std::make_shared<Capture>();
  auto dispatched_init = capture_init->all_dispatched.get_future();

  // 1. 預期 3 台 Replica 各收到一次 CloneChunk，且 new_chunk_handle 相同
  // under the hood of function `WaitForClone`, CloneChunk is called to clone
  // chunk
  EXPECT_CALL(*mock_comm_, CloneChunk(_, _, _, _))
      .Times(expected_ips.size())
      .WillRepeatedly([capture_init, old_handle, expected_ips](
                          ::grpc::ClientContext*, const std::string& target_ip,
                          const ::mini_fs::CloneChunkRequest& req,
                          ::mini_fs::CloneChunkReply* reply) {
        EXPECT_EQ(req.original_chunk_handle(), old_handle);
        reply->set_success(true);

        std::lock_guard<std::mutex> lock(capture_init->mtx);
        if (capture_init->new_handle.empty()) {
          capture_init->new_handle = req.new_chunk_handle();
        } else {
          EXPECT_EQ(capture_init->new_handle, req.new_chunk_handle());
        }
        capture_init->called_targets.insert(target_ip);
        if (capture_init->called_targets.size() == expected_ips.size()) {
          capture_init->all_dispatched.set_value();
        }
        return ::grpc::Status::OK;
      });

  // 2. 模擬 Client 請求 CoW，確認 Lease 過期前處於掛起狀態
  auto cow_future_init =
      cow_coordinator_->WaitForClone(file_name, chunk_index, old_handle);
  EXPECT_EQ(cow_future_init.wait_for(std::chrono::milliseconds(10)),
            std::future_status::timeout);

  // 3. 推進時間 15 秒 (超越 Lease 的 10 秒)
  time_engine_->Advance(std::chrono::seconds(15));

  // 4. 等待 3 台 Replica 的 RPC 全部發射完畢
  ASSERT_EQ(dispatched_init.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  dispatched_init.get();

  std::string handle_init;
  {
    std::lock_guard<std::mutex> lock(capture_init->mtx);
    handle_init = capture_init->new_handle;
  }

  ASSERT_FALSE(handle_init.empty());
  EXPECT_NE(handle_init, old_handle);

  // 5. 逐台回報，驗證 Barrier 與去重邏輯
  // async operation.
  cow_coordinator_->OnReportCloneComplete(handle_init, "192.168.1.100", true);
  cow_coordinator_->OnReportCloneComplete(handle_init, "192.168.1.101", false);
  cow_coordinator_->OnReportCloneComplete(handle_init, "192.168.1.102", true);

  ASSERT_EQ(cow_future_init.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  EXPECT_EQ(cow_future_init.get(), "");

  EXPECT_FALSE(chunk_manager_.GetReplicas(handle_init).has_value());

  testing::Mock::VerifyAndClear(mock_comm_.get());

  auto capture_retry = std::make_shared<Capture>();
  auto dispatched_retry = capture_retry->all_dispatched.get_future();

  EXPECT_CALL(*mock_comm_, CloneChunk(_, _, _, _))
      .Times(expected_ips.size())
      .WillRepeatedly(
          [capture_retry, old_handle, expected_count = expected_ips.size()](
              ::grpc::ClientContext*, const std::string& target_ip,
              const ::mini_fs::CloneChunkRequest& req,
              ::mini_fs::CloneChunkReply* reply) {
            EXPECT_EQ(req.original_chunk_handle(), old_handle);
            reply->set_success(true);

            std::lock_guard<std::mutex> lock(capture_retry->mtx);
            if (capture_retry->new_handle.empty()) {
              capture_retry->new_handle = req.new_chunk_handle();
            } else {
              EXPECT_EQ(capture_retry->new_handle, req.new_chunk_handle());
            }
            capture_retry->called_targets.insert(target_ip);
            if (!capture_retry->signaled &&
                capture_retry->called_targets.size() == expected_count) {
              capture_retry->signaled = true;
              capture_retry->all_dispatched.set_value();
            }
            return ::grpc::Status::OK;
          });

  auto cow_future_retry =
      cow_coordinator_->WaitForClone(file_name, chunk_index, old_handle);

  ASSERT_EQ(dispatched_retry.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  dispatched_retry.get();

  std::string handle_retry;
  {
    std::lock_guard<std::mutex> lock(capture_retry->mtx);
    handle_retry = capture_retry->new_handle;
  }

  ASSERT_FALSE(handle_retry.empty());
  EXPECT_NE(handle_retry, old_handle);

  // 模擬 3 台回報完成
  for (const auto& ip : expected_ips) {
    cow_coordinator_->OnReportCloneComplete(handle_retry, ip, true);
  }

  ASSERT_EQ(cow_future_retry.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  EXPECT_EQ(cow_future_retry.get(), handle_retry);
}

TEST_F(CoWCoordinatorTest, MultipleReplicaFailures_DoNotThrowFutureError) {
  const std::string file_name = "test.txt";
  const int chunk_index = 0;
  const std::string old_handle = "ch-1000";
  const std::vector<std::string> expected_ips = {
      "192.168.1.100", "192.168.1.101", "192.168.1.102"};

  struct Capture {
    std::mutex mtx;
    std::string new_handle;
    std::unordered_set<std::string> called_targets;
    bool signaled = false;
    std::promise<void> all_dispatched;
  };

  auto capture_init = std::make_shared<Capture>();
  auto dispatched_init = capture_init->all_dispatched.get_future();

  // 1. 預期 3 台 Replica 各收到一次 CloneChunk，且 new_chunk_handle 相同
  // under the hood of function `WaitForClone`, CloneChunk is called to clone
  // chunk
  EXPECT_CALL(*mock_comm_, CloneChunk(_, _, _, _))
      .Times(expected_ips.size())
      .WillRepeatedly([capture_init, old_handle, expected_ips](
                          ::grpc::ClientContext*, const std::string& target_ip,
                          const ::mini_fs::CloneChunkRequest& req,
                          ::mini_fs::CloneChunkReply* reply) {
        EXPECT_EQ(req.original_chunk_handle(), old_handle);
        reply->set_success(true);

        std::lock_guard<std::mutex> lock(capture_init->mtx);
        if (capture_init->new_handle.empty()) {
          capture_init->new_handle = req.new_chunk_handle();
        } else {
          EXPECT_EQ(capture_init->new_handle, req.new_chunk_handle());
        }
        capture_init->called_targets.insert(target_ip);
        if (capture_init->called_targets.size() == expected_ips.size()) {
          capture_init->all_dispatched.set_value();
        }
        return ::grpc::Status::OK;
      });

  // 2. 模擬 Client 請求 CoW，確認 Lease 過期前處於掛起狀態
  auto cow_future_init =
      cow_coordinator_->WaitForClone(file_name, chunk_index, old_handle);
  EXPECT_EQ(cow_future_init.wait_for(std::chrono::milliseconds(10)),
            std::future_status::timeout);

  // 3. 推進時間 15 秒 (超越 Lease 的 10 秒)
  time_engine_->Advance(std::chrono::seconds(15));

  // 4. 等待 3 台 Replica 的 RPC 全部發射完畢
  ASSERT_EQ(dispatched_init.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  dispatched_init.get();

  std::string handle_init;
  {
    std::lock_guard<std::mutex> lock(capture_init->mtx);
    handle_init = capture_init->new_handle;
  }

  ASSERT_FALSE(handle_init.empty());
  EXPECT_NE(handle_init, old_handle);

  std::latch start_gate(expected_ips.size());
  {
    std::vector<std::jthread> reporters;
    for (const auto& ip : expected_ips) {
      reporters.emplace_back([&, ip]() {
        start_gate.arrive_and_wait();  // 等 3 條執行緒都就定位再同時放行
        EXPECT_NO_THROW(
            cow_coordinator_->OnReportCloneComplete(handle_init, ip, false));
      });
    }
  }  // std::jthread 離開作用域自動 join，確保全部跑完

  ASSERT_EQ(cow_future_init.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  EXPECT_EQ(cow_future_init.get(), "");
}

}  // namespace mini_fs::test