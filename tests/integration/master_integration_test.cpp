
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <memory>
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
class MasterIntegrationTest : public ::testing::Test {
 protected:
  std::chrono::steady_clock::time_point fake_now_;  // 🌟 時光機核心
  std::unique_ptr<mini_fs::Master> master_;  // 供第二個測試使用的全域 Master
  std::string test_log_path_;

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
    ON_CALL(*mock_comm,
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
        [this]() { return fake_now_; });
  }

  void TearDown() override {
    if (fs::exists(test_log_path_)) {
      fs::remove(test_log_path_);
    }
  }

  // ==========================================
  // 輔助函式 (Helpers)
  // ==========================================
  void FastForwardTime(std::chrono::seconds sec) { fake_now_ += sec; }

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
};  // namespace std::filesystem

TEST_F(MasterIntegrationTest, CrashAndRecoverSuccessfully) {
  // ==========================================
  // [前世] 模擬 Master 第一次啟動並接收寫入
  // ==========================================
  // 1. 直接利用 SetUp() 建立好的 master_ 與 Helper 函式
  RegisterFakeChunkServers(3);
  CreateFakeFile(
      "/test1.txt");  // 這個 Helper 裡面已經確保 File 建立與 Chunk 0 配發成功

  // ==========================================
  // 💀 [斷電] 模擬 Master 崩潰
  // ==========================================
  // 提早釋放獨佔指標，觸發 Master 解構，銷毀所有 Namespace 記憶體
  master_.reset();

  // ==========================================
  // [今生] 模擬 Master 斷電後重啟
  // ==========================================
  auto mock_comm_reboot = std::make_unique<
      ::testing::NiceMock<MockMasterChunkServerCommunicator>>();
  ON_CALL(*mock_comm_reboot,
          GrantLease(testing::_, testing::_, testing::_, testing::_))
      .WillByDefault([](grpc::ClientContext*, const std::string&,
                        const mini_fs::GrantLeaseRequest&,
                        mini_fs::GrantLeaseReply* reply) {
        reply->set_success(true);
        return grpc::Status::OK;
      });

  // 2. 重新實例化 master_，建構子內部會自動讀取同一個 test_log_path_ 來還原狀態
  master_ = std::make_unique<mini_fs::Master>(
      test_log_path_, std::move(mock_comm_reboot), false,
      mini_fs::constants::master::TRASH_TTL_SECONDS,
      mini_fs::constants::master::LEASE_TTL_SECONDS,
      [this]() { return fake_now_; });

  // 3. 機器重新發送 Heartbeat (重啟後記憶體中的 ChunkServer 狀態是空的)
  RegisterFakeChunkServers(3);

  // 4. 驗證：模擬 Client 去問剛剛建立的檔案在哪裡
  ::grpc::ServerContext context2;
  mini_fs::GetChunkLocationRequest req2;
  req2.set_filename("/test1.txt");
  req2.set_chunk_index(0);
  mini_fs::GetChunkLocationReply rep2;

  // 如果系統有確實從 WAL 恢復，這個 RPC 就會回傳成功！
  ::grpc::Status status = master_->GetChunkLocation(&context2, &req2, &rep2);

  EXPECT_TRUE(status.ok());
  EXPECT_TRUE(rep2.success());
  EXPECT_FALSE(rep2.chunk_handle().empty());
}

// ===================================================================
// Test 2: Snapshot (CoW) 整合測試 - 刪除原檔案，備份檔應不受影響
// ===================================================================
TEST_F(MasterIntegrationTest, CreateSnapshot_ProtectsChunksFromDeletion) {
  // 1. Arrange: 準備環境並建立帶有 Chunk 的原檔案
  RegisterFakeChunkServers(3);
  CreateFakeFile("/docs/original.txt");

  // 2. Act 1: 對檔案進行 Snapshot 備份
  mini_fs::SnapshotRequest snap_req;
  snap_req.set_source_path("/docs/original.txt");
  snap_req.set_target_path("/docs/backup.txt");
  mini_fs::SnapshotResponse snap_rep;
  ::grpc::ServerContext snap_ctx;

  // 🌟 注意：這裡已全部替換為 master_->
  ::grpc::Status snap_status =
      master_->CreateSnapshot(&snap_ctx, &snap_req, &snap_rep);

  // Assert 1: Snapshot 必須成功
  ASSERT_TRUE(snap_status.ok());
  ASSERT_TRUE(snap_rep.success());

  // 3. Act 2: 刪除原檔案 (Lazy Deletion)
  mini_fs::DeleteFileRequest del_req;
  del_req.set_filename("/docs/original.txt");
  mini_fs::DeleteFileReply del_rep;
  ::grpc::ServerContext del_ctx;
  master_->DeleteFile(&del_ctx, &del_req, &del_rep);
  ASSERT_TRUE(del_rep.success());

  // 4. Act 3: 快轉時間，讓垃圾清道夫徹底清除原檔案的 Metadata
  FastForwardTime(std::chrono::seconds(100));
  TriggerSweepOnce();

  RegisterFakeChunkServers(3);  // simulate send a new heart beat

  // 5. 終極 Assert: 透過 GetChunkLocation 讀取備份檔的 Chunk
  mini_fs::GetChunkLocationRequest loc_req;
  loc_req.set_filename("/docs/backup.txt");
  loc_req.set_chunk_index(0);
  mini_fs::GetChunkLocationReply loc_rep;
  ::grpc::ServerContext loc_ctx;

  ::grpc::Status loc_status =
      master_->GetChunkLocation(&loc_ctx, &loc_req, &loc_rep);

  // 完美黑箱觀察：Client 依舊能順利讀取 backup.txt 的資料
  EXPECT_TRUE(loc_status.ok());
  EXPECT_FALSE(loc_rep.chunk_handle().empty());
  EXPECT_FALSE(loc_rep.primary_location().empty());
}

TEST_F(MasterIntegrationTest,
       CreateSnapshot_HeartbeatInterceptsSnapshotPendingLease) {
  RegisterFakeChunkServers(3);
  CreateFakeFile("/docs/original.txt");

  std::string target_chunk;
  std::string primary_server;

  {
    mini_fs::GetChunkLocationRequest loc_req;
    loc_req.set_filename("/docs/original.txt");
    loc_req.set_chunk_index(0);

    mini_fs::GetChunkLocationReply loc_rep;
    ::grpc::ServerContext loc_ctx;
    ::grpc::Status loc_status =
        master_->GetChunkLocation(&loc_ctx, &loc_req, &loc_rep);
    ASSERT_TRUE(loc_status.ok());

    target_chunk = loc_rep.chunk_handle();
    primary_server = loc_rep.primary_location();
  }

  {
    mini_fs::SnapshotRequest snap_req;
    snap_req.set_source_path("/docs/original.txt");
    snap_req.set_target_path("/docs/original_copy.txt");

    mini_fs::SnapshotResponse snap_rep;
    ::grpc::ServerContext snap_ctx;
    ::grpc::Status snap_status =
        master_->CreateSnapshot(&snap_ctx, &snap_req, &snap_rep);

    ASSERT_TRUE(snap_status.ok());
  }

  FastForwardTime(std::chrono::seconds(30));
  // put ch-1000 to request_lease_extensions
  {
    ::grpc::ServerContext hb_ctx;
    mini_fs::HeartbeatRequest hb_req;
    mini_fs::HeartbeatReply hb_rep;

    hb_req.set_chunkserver_id(primary_server);
    hb_req.add_request_lease_extensions(target_chunk);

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
    ASSERT_LT(lease_info.value().expiration_time, fake_now_);
  }
}

}  // namespace mini_fs
