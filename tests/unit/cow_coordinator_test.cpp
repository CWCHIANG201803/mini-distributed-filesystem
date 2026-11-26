

#include "master/cow_coordinator.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <chrono>
#include <future>

#include "master/chunk_manager.h"
#include "mocks/mock_master_communicators.h"
#include "mocks/mock_time_engine.h"
#include "utils/logger.h"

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
  auto cow_future = cow_coordinator_->WaitForClone(old_handle);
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

// ============================================================================
// Test 2: 併發防禦 (多個 Client 同時存取同一個 Pending Chunk)
// ============================================================================
TEST_F(CoWCoordinatorTest, ConcurrentRequestsDeduplication) {
  std::string old_handle = "ch-1000";
  constexpr size_t kReplicaCount = 3;  // 對應 SetUp() 裡註冊的 Replica 數量

  std::mutex mock_mtx;
  std::string allocated_new_handle;
  std::vector<std::string> called_targets;
  std::promise<void> all_rpcs_sent_promise;
  auto all_rpcs_sent_future = all_rpcs_sent_promise.get_future();

  // 🌟 嚴格斷言：3 個 Client 併發等待，仍只觸發一輪 CoW（每台 Replica 各收 1
  // 次）
  EXPECT_CALL(*mock_comm_, CloneChunk(_, _, _, _))
      .Times(kReplicaCount)
      .WillRepeatedly([&](::grpc::ClientContext*, const std::string& target_ip,
                          const ::mini_fs::CloneChunkRequest& req,
                          ::mini_fs::CloneChunkReply* reply) {
        reply->set_success(true);
        std::lock_guard<std::mutex> lock(mock_mtx);
        if (allocated_new_handle.empty()) {
          allocated_new_handle = req.new_chunk_handle();
        } else {
          // 確保所有 Replica 收到的都是同一個 new_handle
          EXPECT_EQ(allocated_new_handle, req.new_chunk_handle());
        }
        called_targets.push_back(target_ip);
        if (called_targets.size() == kReplicaCount) {
          all_rpcs_sent_promise.set_value();
        }
        return ::grpc::Status::OK;
      });

  auto future1 = cow_coordinator_->WaitForClone(old_handle);
  auto future2 = cow_coordinator_->WaitForClone(old_handle);
  auto future3 = cow_coordinator_->WaitForClone(old_handle);

  time_engine_->Advance(std::chrono::seconds(15));

  // 等待 3 台 Replica 的 RPC 全部發射完畢
  ASSERT_EQ(all_rpcs_sent_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);

  // 逐一模擬各台 Replica 回報完成
  for (const auto& ip : called_targets) {
    cow_coordinator_->OnReportCloneComplete(allocated_new_handle, ip, true);
  }

  EXPECT_EQ(future1.get(), allocated_new_handle);
  EXPECT_EQ(future2.get(), allocated_new_handle);
  EXPECT_EQ(future3.get(), allocated_new_handle);
}

}  // namespace mini_fs::test