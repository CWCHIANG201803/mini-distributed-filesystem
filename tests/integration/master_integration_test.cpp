
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <future>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include "chunkserver/chunkserver.h"
#include "fs/local_file_system.h"
#include "master/master.h"
#include "master/wal_manager.h"
#include "mocks/mock_master_communicators.h"
#include "utils/logger.h"

namespace mini_fs {
namespace fs = std::filesystem;

struct CloneChunkCapture {
  std::mutex mtx;
  std::string new_handle;
  std::unordered_set<std::string> called_targets;
  bool signaled = false;
  std::promise<void> all_dispatched_promise;
  std::future<void> all_dispatched_future = all_dispatched_promise.get_future();

  // 等待所有副本都收到 CloneChunk RPC，並回傳配發到的 new_handle
  std::string WaitForDispatchedHandle(
      std::chrono::seconds timeout = std::chrono::seconds(2)) {
    EXPECT_EQ(all_dispatched_future.wait_for(timeout),
              std::future_status::ready);
    if (all_dispatched_future.wait_for(std::chrono::seconds(0)) ==
        std::future_status::ready) {
      all_dispatched_future.get();
    }
    std::lock_guard<std::mutex> lock(mtx);
    return new_handle;
  }
};

struct LocationCallResult {
  ::grpc::Status status;
  mini_fs::GetChunkLocationReply reply;
};

class MasterIntegrationTest : public ::testing::Test {
 protected:
  std::mutex time_mtx_;
  std::chrono::steady_clock::time_point fake_now_;  // 🌟 時光機核心
  std::unique_ptr<mini_fs::Master> master_;  // 供第二個測試使用的全域 Master
  // 🌟 保留裸指標（所有權仍在 master_ 內），供測試設定 EXPECT_CALL
  ::testing::NiceMock<MockMasterChunkServerCommunicator>* mock_comm_ = nullptr;
  std::string test_log_path_;

  std::chrono::steady_clock::time_point GetFakeNow() {
    std::lock_guard<std::mutex> lock(time_mtx_);
    return fake_now_;
  }

  void SetUp() override {
    test_log_path_ = "/tmp/gfs_test_wal.log";
    // 確保每次測試前，環境是乾淨的
    if (fs::exists(test_log_path_)) {
      fs::remove(test_log_path_);
    }
    Logger::enable_info = false;
    Logger::enable_error = false;

    auto mock_comm = std::make_unique<
        ::testing::NiceMock<MockMasterChunkServerCommunicator>>();
    mock_comm_ = mock_comm.get();
    ON_CALL(*mock_comm_,
            GrantLease(testing::_, testing::_, testing::_, testing::_))
        .WillByDefault([](grpc::ClientContext*, const std::string&,
                          const mini_fs::GrantLeaseRequest&,
                          mini_fs::GrantLeaseReply* reply) {
          reply->set_success(true);
          return grpc::Status::OK;
        });

    // 初始化 Master 實例，注入假時間
    master_ = std::make_unique<mini_fs::Master>(
        test_log_path_, std::move(mock_comm), false,
        mini_fs::constants::master::TRASH_TTL_SECONDS,
        mini_fs::constants::master::LEASE_TTL_SECONDS,
        [this]() { return GetFakeNow(); });
  }

  void TearDown() override {
    if (fs::exists(test_log_path_)) {
      fs::remove(test_log_path_);
    }
  }

  // ==========================================
  // 輔助函式 (Helpers)
  // ==========================================
  void FastForwardTime(std::chrono::seconds sec) {
    std::lock_guard<std::mutex> lock(time_mtx_);
    fake_now_ += sec;
  }

  void TriggerSweepOnce() { master_->SweepOnce(); }

  void RegisterFakeChunkServers(int count) {
    for (int i = 1; i <= count; ++i) {
      ::grpc::ServerContext hb_ctx;
      mini_fs::HeartbeatRequest hb_req;
      mini_fs::HeartbeatReply hb_rep;
      hb_req.set_chunkserver_id("192.168.0." + std::to_string(100 + i) +
                                ":50051");
      master_->SendHeartbeat(&hb_ctx, &hb_req, &hb_rep);
    }
  }

  void CreateFakeFile(const std::string& file_name) {
    mini_fs::CreateFileRequest create_req;
    create_req.set_filename(file_name);
    mini_fs::CreateFileReply create_rep;
    ::grpc::ServerContext create_context;
    master_->CreateFile(&create_context, &create_req, &create_rep);
    ASSERT_TRUE(create_rep.success()) << "Failed to create file namespace.";

    mini_fs::AllocateChunkRequest alloc_req;
    alloc_req.set_filename(file_name);
    alloc_req.set_chunk_index(0);

    mini_fs::AllocateChunkReply alloc_rep;
    ::grpc::ServerContext alloc_context;
    master_->AllocateChunk(&alloc_context, &alloc_req, &alloc_rep);
    ASSERT_TRUE(alloc_rep.success()) << "Failed to allocate chunk in Helper.";
  }

  void CreateSnapshotOrFail(const std::string& src, const std::string& target);

  void GetChunkLocationOrFail(
      const std::string& file, int chunk_index = 0,
      mini_fs::GetChunkLocationReply* out_reply = nullptr);
  std::future<LocationCallResult> GetChunkLocationAsync(const std::string& file,
                                                        int chunk_index = 0);
  void ReportCloneCompleteOrFail(const std::string& cs_id,
                                 const std::string& new_handle,
                                 bool success = true);
  void RebootMaster(bool reregister_servers = true);
  std::shared_ptr<CloneChunkCapture> ExpectCloneChunkFanOut(
      const std::string& expected_old_handle, size_t expected_replicas);
};  // namespace std::filesystem

void MasterIntegrationTest::CreateSnapshotOrFail(const std::string& src,
                                                 const std::string& target) {
  ::grpc::ServerContext snap_context;

  mini_fs::SnapshotRequest snap_req;
  snap_req.set_source_path(src);
  snap_req.set_target_path(target);

  mini_fs::SnapshotResponse snap_rep;

  ::grpc::Status snap_status =
      master_->CreateSnapshot(&snap_context, &snap_req, &snap_rep);

  ASSERT_TRUE(snap_status.ok());
  ASSERT_TRUE(snap_rep.success());
}

void MasterIntegrationTest::GetChunkLocationOrFail(
    const std::string& file, int chunk_index,
    mini_fs::GetChunkLocationReply* out_reply) {
  mini_fs::GetChunkLocationReply local_reply;
  mini_fs::GetChunkLocationReply* target =
      out_reply != nullptr ? out_reply : &local_reply;

  ::grpc::ServerContext ctx;
  mini_fs::GetChunkLocationRequest req;
  req.set_filename(file);
  req.set_chunk_index(chunk_index);

  ::grpc::Status status = master_->GetChunkLocation(&ctx, &req, target);
  ASSERT_TRUE(status.ok()) << "GetChunkLocation failed: "
                           << status.error_message();
  ASSERT_TRUE(target->success());
  ASSERT_FALSE(target->chunk_handle().empty());
  ASSERT_FALSE(target->primary_location().empty());
}

std::future<LocationCallResult> MasterIntegrationTest::GetChunkLocationAsync(
    const std::string& file, int chunk_index) {
  return std::async(std::launch::async, [this, file, chunk_index]() {
    LocationCallResult res;
    ::grpc::ServerContext ctx;
    mini_fs::GetChunkLocationRequest req;
    req.set_filename(file);
    req.set_chunk_index(chunk_index);
    res.status = master_->GetChunkLocation(&ctx, &req, &res.reply);
    return res;
  });
}

void MasterIntegrationTest::ReportCloneCompleteOrFail(
    const std::string& cs_id, const std::string& new_handle, bool success) {
  ::grpc::ServerContext rep_ctx;
  mini_fs::ReportCloneCompleteRequest rep_req;
  rep_req.set_chunkserver_id(cs_id);
  rep_req.set_new_chunk_handle(new_handle);
  rep_req.set_success(success);
  mini_fs::ReportCloneCompleteReply rep_reply;

  ASSERT_TRUE(
      master_->ReportCloneComplete(&rep_ctx, &rep_req, &rep_reply).ok());
}

void MasterIntegrationTest::RebootMaster(bool reregister_servers) {
  master_.reset();
  auto mock_comm_reboot = std::make_unique<
      ::testing::NiceMock<MockMasterChunkServerCommunicator>>();
  mock_comm_ = mock_comm_reboot.get();
  ON_CALL(*mock_comm_,
          GrantLease(testing::_, testing::_, testing::_, testing::_))
      .WillByDefault([](grpc::ClientContext*, const std::string&,
                        const mini_fs::GrantLeaseRequest&,
                        mini_fs::GrantLeaseReply* reply) {
        reply->set_success(true);
        return grpc::Status::OK;
      });

  master_ = std::make_unique<mini_fs::Master>(
      test_log_path_, std::move(mock_comm_reboot), false,
      mini_fs::constants::master::TRASH_TTL_SECONDS,
      mini_fs::constants::master::LEASE_TTL_SECONDS,
      [this]() { return GetFakeNow(); });

  if (reregister_servers) {
    RegisterFakeChunkServers(3);
  }
}

std::shared_ptr<CloneChunkCapture>
MasterIntegrationTest::ExpectCloneChunkFanOut(
    const std::string& expected_old_handle, size_t expected_replicas = 3) {
  auto capture = std::make_shared<CloneChunkCapture>();
  EXPECT_CALL(*mock_comm_,
              CloneChunk(testing::_, testing::_, testing::_, testing::_))
      .Times(expected_replicas)
      .WillRepeatedly([capture, expected_old_handle, expected_replicas](
                          grpc::ClientContext*, const std::string& target_ip,
                          const mini_fs::CloneChunkRequest& req,
                          mini_fs::CloneChunkReply* reply) {
        EXPECT_EQ(req.original_chunk_handle(), expected_old_handle);
        reply->set_success(true);

        std::lock_guard<std::mutex> lock(capture->mtx);
        if (capture->new_handle.empty()) {
          capture->new_handle = req.new_chunk_handle();
        } else {
          EXPECT_EQ(capture->new_handle, req.new_chunk_handle());
        }
        capture->called_targets.insert(target_ip);
        if (!capture->signaled &&
            capture->called_targets.size() == expected_replicas) {
          capture->signaled = true;
          capture->all_dispatched_promise.set_value();
        }
        return grpc::Status::OK;
      });
  return capture;
}

TEST_F(MasterIntegrationTest, CrashAndRecoverSuccessfully) {
  // ==========================================
  // [前世] 模擬 Master 第一次啟動並接收寫入
  // ==========================================
  // 1. 直接利用 SetUp() 建立好的 master_ 與 Helper 函式
  RegisterFakeChunkServers(3);

  const std::string src = "/test1.txt";
  CreateFakeFile(src);

  // ==========================================
  // 💀 [斷電] 模擬 Master 崩潰
  // ==========================================
  RebootMaster();

  GetChunkLocationOrFail(src);
}

// ===================================================================
// Test 2: Snapshot (CoW) 整合測試 - 刪除原檔案，備份檔應不受影響
// ===================================================================
TEST_F(MasterIntegrationTest, CreateSnapshot_ProtectsChunksFromDeletion) {
  // 1. Arrange: 準備環境並建立帶有 Chunk 的原檔案
  RegisterFakeChunkServers(3);

  const std::string src = "/docs/original.txt";
  const std::string target = "/docs/backup.txt";

  CreateFakeFile(src);

  CreateSnapshotOrFail(src, target);

  // 3. Act 2: 刪除原檔案 (Lazy Deletion)
  mini_fs::DeleteFileRequest del_req;
  del_req.set_filename(src);
  mini_fs::DeleteFileReply del_rep;
  ::grpc::ServerContext del_ctx;
  master_->DeleteFile(&del_ctx, &del_req, &del_rep);
  ASSERT_TRUE(del_rep.success());

  // 4. Act 3: 快轉時間，讓垃圾清道夫徹底清除原檔案的 Metadata
  FastForwardTime(std::chrono::seconds(100));
  TriggerSweepOnce();

  RegisterFakeChunkServers(3);  // simulate send a new heart beat

  GetChunkLocationOrFail(target);
}

TEST_F(MasterIntegrationTest,
       CreateSnapshot_HeartbeatInterceptsSnapshotPendingLease) {
  RegisterFakeChunkServers(3);

  std::string src = "/docs/original.txt";
  std::string target = "/docs/original_copy.txt";
  CreateFakeFile(src);

  mini_fs::GetChunkLocationReply rep;
  GetChunkLocationOrFail(src, 0, &rep);

  std::string target_chunk = rep.chunk_handle();
  std::string primary_server = rep.primary_location();

  CreateSnapshotOrFail(src, target);

  FastForwardTime(std::chrono::seconds(30));
  // put ch-1000 to request_lease_extensions
  {
    ::grpc::ServerContext hb_ctx;

    mini_fs::HeartbeatRequest hb_req;
    hb_req.set_chunkserver_id(primary_server);
    hb_req.add_request_lease_extensions(target_chunk);

    mini_fs::HeartbeatReply hb_rep;

    // chunk server sent heart beat to the master; master grant the lease
    // extension
    ::grpc::Status hb_status =
        master_->SendHeartbeat(&hb_ctx, &hb_req, &hb_rep);
    ASSERT_TRUE(hb_status.ok());

    ASSERT_EQ(hb_rep.granted_lease_extensions_size(), 0);
  }

  FastForwardTime(std::chrono::seconds(31));

  // 4. Assert: 驗證 Lease 確實自然過期
  {
    // 直接透過 Master 的公開 API 取得 Lease 狀態
    auto lease_info = master_->GetLeaseState(target_chunk);

    ASSERT_TRUE(lease_info.has_value());
    ASSERT_LT(lease_info.value().expiration_time, GetFakeNow());
  }
}

// ===================================================================
// Test 4: CoW 攔截與非同步複製完整生命週期整合測試
// ===================================================================
TEST_F(MasterIntegrationTest,
       GetChunkLocation_InterceptsAndCompletesCoWAfterLeaseExpires) {
  // 1. Arrange: 註冊 3 台 ChunkServer、建立檔案並先核發一次舊 Lease
  RegisterFakeChunkServers(3);

  const std::vector<std::string> expected_ips = {
      "192.168.0.101:50051", "192.168.0.102:50051", "192.168.0.103:50051"};

  const std::string original_file_path = "/docs/original.txt";
  const std::string snap_file_path = "/docs/snap1.txt";
  int chunk_index = 0;

  CreateFakeFile(original_file_path);

  mini_fs::GetChunkLocationReply loc_rep;
  GetChunkLocationOrFail(original_file_path, chunk_index, &loc_rep);
  std::string old_handle = loc_rep.chunk_handle();

  // 建立快照，將 old_handle 標記為 SnapshotPending 且 RefCount = 2
  CreateSnapshotOrFail(original_file_path, snap_file_path);

  // 2. 設定 Mock 攔截 Master 背景發出的 CloneChunk RPC

  std::mutex mock_mtx;
  std::string allocated_new_handle;
  std::unordered_set<std::string> called_targets;
  std::promise<void> clone_rpc_promise;
  auto clone_rpc_future = clone_rpc_promise.get_future();

  EXPECT_CALL(*mock_comm_,
              CloneChunk(testing::_, testing::_, testing::_, testing::_))
      .Times(expected_ips.size())
      .WillRepeatedly([&](grpc::ClientContext*, const std::string& target_ip,
                          const mini_fs::CloneChunkRequest& req,
                          mini_fs::CloneChunkReply* reply) {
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
          clone_rpc_promise.set_value();
        }
        return grpc::Status::OK;
      });

  // 3. Act 1: 在背景執行緒對原檔發起寫入意圖 (應掛起等待舊 Lease 過期)
  mini_fs::GetChunkLocationReply cow_rep;
  std::promise<::grpc::Status> client_done_promise;
  auto client_done_future = client_done_promise.get_future();

  std::jthread client_thread([&]() {
    ::grpc::ServerContext ctx;
    mini_fs::GetChunkLocationRequest req;
    req.set_filename(original_file_path);
    req.set_chunk_index(chunk_index);
    ::grpc::Status st = master_->GetChunkLocation(&ctx, &req, &cow_rep);
    client_done_promise.set_value(st);
  });

  // 驗證租約過期前，Client 請求確實處於掛起狀態
  EXPECT_EQ(client_done_future.wait_for(std::chrono::milliseconds(50)),
            std::future_status::timeout);

  // 4. Act 2: 快轉時間讓 Lease 過期 -> 模擬心跳維持節點存活 -> 觸發 SweepOnce
  // 喚醒協程
  FastForwardTime(
      std::chrono::seconds(mini_fs::constants::master::LEASE_TTL_SECONDS + 1));
  RegisterFakeChunkServers(3);
  TriggerSweepOnce();

  // 等待 ThreadPool 成功發射 CloneChunk RPC，並取得新配發的 Chunk Handle
  ASSERT_EQ(clone_rpc_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  clone_rpc_future.get();

  const std::string new_handle = allocated_new_handle;
  EXPECT_FALSE(new_handle.empty());
  EXPECT_NE(new_handle, old_handle);
  for (const auto& ip : expected_ips) {
    EXPECT_EQ(called_targets.count(ip), 1);
  }

  // 5. Act 3: 模擬 3 台 ChunkServer 陸續回報 ReportCloneComplete
  auto report_complete = [&](const std::string& cs_id) {
    ::grpc::ServerContext rep_ctx;
    mini_fs::ReportCloneCompleteRequest rep_req;
    rep_req.set_chunkserver_id(cs_id);
    rep_req.set_new_chunk_handle(new_handle);
    rep_req.set_success(true);
    mini_fs::ReportCloneCompleteReply rep_reply;

    ASSERT_TRUE(
        master_->ReportCloneComplete(&rep_ctx, &rep_req, &rep_reply).ok());
  };

  report_complete(expected_ips[0]);
  report_complete(expected_ips[0]);  // 故意重複回報，驗證去重防線
  report_complete(expected_ips[1]);

  // 進度僅 2/3，Client 必須持續阻塞
  EXPECT_EQ(client_done_future.wait_for(std::chrono::milliseconds(30)),
            std::future_status::timeout);

  // 第 3 台回報完成 (3/3)，喚醒 Client
  report_complete(expected_ips[2]);

  // 6. Assert 1: Client 甦醒並拿到新的 Chunk Handle，且 1 Primary + 2 Secondary
  // 完整就位
  ASSERT_EQ(client_done_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  EXPECT_TRUE(client_done_future.get().ok());
  EXPECT_TRUE(cow_rep.success());
  EXPECT_EQ(cow_rep.chunk_handle(), new_handle);
  EXPECT_FALSE(cow_rep.primary_location().empty());
  EXPECT_EQ(cow_rep.secondary_locations_size(), 2);

  // 7. Assert 2: 驗證快照隔離，/docs/snap1.txt 依然安全指向 old_handle
  {
    mini_fs::GetChunkLocationReply rep;
    GetChunkLocationOrFail(snap_file_path, 0, &rep);
    EXPECT_EQ(rep.chunk_handle(), old_handle);
  }
}

TEST_F(MasterIntegrationTest, WalReplayRestoresSnapshotAndTriggersCoW) {
  RegisterFakeChunkServers(3);
  const std::vector<std::string> expected_ips = {
      "192.168.0.101:50051", "192.168.0.102:50051", "192.168.0.103:50051"};

  const std::string src_file = "/docs/original.txt";
  const std::string target_file = "/docs/backup.txt";
  CreateFakeFile(src_file);

  // collect the old handle by sending request
  mini_fs::GetChunkLocationReply loc_rep;
  GetChunkLocationOrFail(src_file, 0, &loc_rep);
  std::string src_handle = loc_rep.chunk_handle();

  CreateSnapshotOrFail(src_file, target_file);
  RebootMaster();

  std::mutex mock_mtx;
  std::string target_handle_new;
  std::unordered_set<std::string> called_targets;
  std::promise<void> clone_rpc_promise;
  auto clone_rpc_future = clone_rpc_promise.get_future();

  EXPECT_CALL(*mock_comm_,
              CloneChunk(testing::_, testing::_, testing::_, testing::_))
      .Times(expected_ips.size())
      .WillRepeatedly([&](grpc::ClientContext*, const std::string& target_ip,
                          const mini_fs::CloneChunkRequest& req,
                          mini_fs::CloneChunkReply* reply) {
        EXPECT_EQ(req.original_chunk_handle(), src_handle);
        reply->set_success(true);

        std::lock_guard<std::mutex> lock(mock_mtx);
        if (target_handle_new.empty()) {
          target_handle_new = req.new_chunk_handle();
        } else {
          EXPECT_EQ(target_handle_new, req.new_chunk_handle());
        }
        called_targets.insert(target_ip);
        if (called_targets.size() == expected_ips.size()) {
          clone_rpc_promise.set_value();
        }
        return grpc::Status::OK;
      });

  // 1. 背景發起 GetChunkLocation(target_file) 來觸發 CoW（會阻塞直到 3
  // 台回報完成）
  mini_fs::GetChunkLocationReply target_rep;
  auto cow_call_future = std::async(std::launch::async, [&]() {
    ::grpc::ServerContext loc_ctx;
    mini_fs::GetChunkLocationRequest loc_req;
    loc_req.set_filename(target_file);
    loc_req.set_chunk_index(0);
    return master_->GetChunkLocation(&loc_ctx, &loc_req, &target_rep);
  });

  ASSERT_EQ(clone_rpc_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  clone_rpc_future.get();

  ASSERT_FALSE(target_handle_new.empty());
  EXPECT_NE(src_handle, target_handle_new);

  for (const auto& ip : expected_ips) {
    ReportCloneCompleteOrFail(ip, target_handle_new, true);
  }

  ASSERT_EQ(cow_call_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  const auto status = cow_call_future.get();
  ASSERT_TRUE(status.ok()) << "RPC failed " << status.error_message();

  EXPECT_EQ(target_rep.chunk_handle(), target_handle_new);

  // 5. 隔離與收斂驗證：查詢原檔仍指向 src_handle，且不會再觸發第 4 次
  // CloneChunk

  mini_fs::GetChunkLocationReply src_rep;
  GetChunkLocationOrFail(src_file, 0, &src_rep);
  EXPECT_EQ(src_rep.chunk_handle(), src_handle);
}

TEST_F(MasterIntegrationTest, WalReplayPersistsCoWHandleSwitch) {
  RegisterFakeChunkServers(3);
  const std::vector<std::string> expected_ips = {
      "192.168.0.101:50051", "192.168.0.102:50051", "192.168.0.103:50051"};

  const std::string src_file = "/docs/original.txt";
  const std::string target_file = "/docs/backup.txt";
  CreateFakeFile(src_file);

  mini_fs::GetChunkLocationReply loc_rep;
  GetChunkLocationOrFail(src_file, 0, &loc_rep);
  std::string src_handle = loc_rep.chunk_handle();

  CreateSnapshotOrFail(src_file, target_file);

  // 1. 取代原本 25 行的 mutex / promise / EXPECT_CALL 樣板
  auto clone_capture = ExpectCloneChunkFanOut(src_handle, expected_ips.size());

  // 2. 取代原本手動建立 ServerContext / Request / Reply 的 std::async
  auto cow_future = GetChunkLocationAsync(target_file);

  // 驗證舊 Lease 尚未過期前，CoW 請求確實處於阻塞狀態
  EXPECT_EQ(cow_future.wait_for(std::chrono::milliseconds(50)),
            std::future_status::timeout);

  FastForwardTime(
      std::chrono::seconds(mini_fs::constants::master::LEASE_TTL_SECONDS + 1));
  RegisterFakeChunkServers(3);
  TriggerSweepOnce();

  // 3. 等待 3 台 Replica 都收到 CloneChunk RPC，並直接拿回新配發的 handle
  const std::string target_handle_new =
      clone_capture->WaitForDispatchedHandle();
  ASSERT_FALSE(target_handle_new.empty());
  EXPECT_NE(src_handle, target_handle_new);

  // // 5. Act 3: 模擬 3 台 ChunkServer 陸續回報 ReportCloneComplete
  for (const auto& ip : expected_ips) {
    ReportCloneCompleteOrFail(ip, target_handle_new, true);
  }

  ASSERT_EQ(cow_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);

  const LocationCallResult cow_res = cow_future.get();
  ASSERT_TRUE(cow_res.status.ok()) << cow_res.status.error_message();
  EXPECT_EQ(cow_res.reply.chunk_handle(), target_handle_new);

  RebootMaster();
  EXPECT_CALL(*mock_comm_,
              CloneChunk(testing::_, testing::_, testing::_, testing::_))
      .Times(0);
  {
    mini_fs::GetChunkLocationReply rep;
    GetChunkLocationOrFail(src_file, 0, &rep);
    EXPECT_EQ(rep.chunk_handle(), src_handle);
  }

  {
    mini_fs::GetChunkLocationReply rep;
    GetChunkLocationOrFail(target_file, 0, &rep);
    EXPECT_EQ(rep.chunk_handle(), target_handle_new);
  }
}
}  // namespace mini_fs
