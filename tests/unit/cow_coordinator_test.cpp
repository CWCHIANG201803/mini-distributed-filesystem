

#include "master/cow_coordinator.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <chrono>
#include <future>

#include "master/chunk_manager.h"
#include "mocks/mock_master_communicators.h"
#include "mocks/mock_time_engine.h"
#include "utils/thread_pool.h"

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
  std::string old_handle = "ch-1000";
  std::promise<std::string> rpc_called_promise;
  auto rpc_called_future = rpc_called_promise.get_future();

  // 1. 設定 Mock 期望值：預期 CloneChunk 會被呼叫一次
  EXPECT_CALL(*mock_comm_, CloneChunk(_, "192.168.1.100", _, _))
      .WillOnce([&](::grpc::ClientContext*, const std::string&,
                    const ::mini_fs::CloneChunkRequest& req,
                    ::mini_fs::CloneChunkReply* reply) {
        reply->set_success(true);
        // 通知測試執行緒：RPC 已經成功發射出去了，並把 new_handle 傳出來
        rpc_called_promise.set_value(req.new_chunk_handle());
        return ::grpc::Status::OK;
      });

  // 2. 模擬 Client 請求 CoW
  auto cow_future = cow_coordinator_->WaitForClone(old_handle);

  // 此時 Lease 還沒過期，Future 應該還沒解析
  EXPECT_EQ(cow_future.wait_for(std::chrono::milliseconds(10)),
            std::future_status::timeout);

  // 3. 推進時間 15 秒 (超越 Lease 的 10 秒)
  time_engine_->Advance(std::chrono::seconds(15));

  // 4. 等待 ThreadPool 真的把 RPC 發送出去 (避免 Race Condition)
  // 這行確保我們不會在 ThreadPool 還沒做事之前就往下走
  std::string allocated_new_handle = rpc_called_future.get();
  EXPECT_NE(allocated_new_handle, "");

  // 5. 模擬 ChunkServer 遠端複製完成，透過 RPC 回報給 Master
  cow_coordinator_->OnReportCloneComplete(allocated_new_handle, true);

  // 6. 驗證最終結果：原本掛起的 Client 應該要甦醒並拿到新的 Handle
  ASSERT_EQ(cow_future.wait_for(std::chrono::milliseconds(100)),
            std::future_status::ready);
  EXPECT_EQ(cow_future.get(), allocated_new_handle);
}

// ============================================================================
// Test 2: 併發防禦 (多個 Client 同時存取同一個 Pending Chunk)
// ============================================================================
TEST_F(CoWCoordinatorTest, ConcurrentRequestsDeduplication) {
  std::string old_handle = "ch-1000";
  std::promise<std::string> rpc_called_promise;
  auto rpc_called_future = rpc_called_promise.get_future();

  // 🌟 嚴格斷言：即使有多個 Client 等待，RPC 只准發送「一次」
  EXPECT_CALL(*mock_comm_, CloneChunk(_, _, _, _))
      .Times(1)
      .WillOnce([&](::grpc::ClientContext*, const std::string&,
                    const ::mini_fs::CloneChunkRequest& req,
                    ::mini_fs::CloneChunkReply* reply) {
        reply->set_success(true);
        rpc_called_promise.set_value(req.new_chunk_handle());
        return ::grpc::Status::OK;
      });

  // 模擬三個不同 Client 在極短時間內幾乎同時觸發 GetChunkLocation
  auto future1 = cow_coordinator_->WaitForClone(old_handle);
  auto future2 = cow_coordinator_->WaitForClone(old_handle);
  auto future3 = cow_coordinator_->WaitForClone(old_handle);

  // 推進時間，觸發協程繼續執行
  time_engine_->Advance(std::chrono::seconds(15));

  // 等待唯一的一次 RPC 發送
  std::string allocated_new_handle = rpc_called_future.get();

  // 模擬回報完成
  cow_coordinator_->OnReportCloneComplete(allocated_new_handle, true);

  // 驗證三個 Future 全部都解析為同一個 new_handle
  EXPECT_EQ(future1.get(), allocated_new_handle);
  EXPECT_EQ(future2.get(), allocated_new_handle);
  EXPECT_EQ(future3.get(), allocated_new_handle);
}

}  // namespace mini_fs::test