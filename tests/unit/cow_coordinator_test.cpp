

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

// ============================================================================
// Test 2: 併發防禦 (多個 Client 同時存取同一個 Pending Chunk)
// ============================================================================
TEST_F(CoWCoordinatorTest, ConcurrentRequestsDeduplication) {
  const std::string file_name = "abc.txt";
  const int chunk_index = 0;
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

  auto future1 =
      cow_coordinator_->WaitForClone(file_name, chunk_index, old_handle);
  auto future2 =
      cow_coordinator_->WaitForClone(file_name, chunk_index, old_handle);
  auto future3 =
      cow_coordinator_->WaitForClone(file_name, chunk_index, old_handle);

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

TEST_F(CoWCoordinatorTest, WaitForClone_DeduplicatesSameFileAndChunkIndex) {
  const std::vector<std::string> replicas = {
      "192.168.0.101:50051", "192.168.0.102:50051", "192.168.0.103:50051"};
  const std::string old_handle = chunk_manager_.AllocateNewChunk(replicas);
  ASSERT_FALSE(old_handle.empty());

  struct Capture {
    std::mutex mtx;
    std::string new_handle;
    std::unordered_set<std::string> called_targets;
    bool signaled = false;
    std::promise<void> all_dispatched;
  };
  auto capture = std::make_shared<Capture>();
  auto dispatched_future = capture->all_dispatched.get_future();

  EXPECT_CALL(*mock_comm_,
              CloneChunk(testing::_, testing::_, testing::_, testing::_))
      .Times(replicas.size())
      .WillRepeatedly([capture, old_handle, expected_count = replicas.size()](
                          grpc::ClientContext*, const std::string& target_ip,
                          const mini_fs::CloneChunkRequest& req,
                          mini_fs::CloneChunkReply* reply) {
        EXPECT_EQ(req.original_chunk_handle(), old_handle);
        reply->set_success(true);

        std::lock_guard<std::mutex> lock(capture->mtx);
        if (capture->new_handle.empty()) {
          capture->new_handle = req.new_chunk_handle();
        } else {
          EXPECT_EQ(capture->new_handle, req.new_chunk_handle());
        }
        capture->called_targets.insert(target_ip);
        // let the last called replica server trigger the promise
        if (!capture->signaled &&
            capture->called_targets.size() == expected_count) {
          capture->signaled = true;
          capture->all_dispatched.set_value();
        }
        return grpc::Status::OK;
      });

  // 連續對同一個 (filename, chunk_index) 觸發兩次 CoW
  auto future1 = cow_coordinator_->WaitForClone(
      "/a.txt", 0, old_handle);  // CloneChunk is called
  auto future2 = cow_coordinator_->WaitForClone("/a.txt", 0, old_handle);

  ASSERT_EQ(dispatched_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  dispatched_future.get();

  std::string new_handle;
  {
    std::lock_guard<std::mutex> lock(capture->mtx);
    new_handle = capture->new_handle;
  }
  ASSERT_FALSE(new_handle.empty());
  EXPECT_NE(new_handle, old_handle);

  for (const auto& ip : replicas) {
    cow_coordinator_->OnReportCloneComplete(new_handle, ip, true);
  }

  ASSERT_EQ(future1.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  ASSERT_EQ(future2.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);

  EXPECT_EQ(future1.get(), new_handle);
  EXPECT_EQ(future2.get(), new_handle);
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

}  // namespace mini_fs::test