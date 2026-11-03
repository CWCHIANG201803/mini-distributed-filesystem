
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
  void SetUp() override {
    test_log_path_ = "/tmp/gfs_test_wal.log";
    // 確保每次測試前，環境是乾淨的
    if (fs::exists(test_log_path_)) {
      fs::remove(test_log_path_);
    }
    Logger::enable_info = false;
    Logger::enable_error = false;
  }

  void TearDown() override {
    if (fs::exists(test_log_path_)) {
      fs::remove(test_log_path_);
    }
  }

  std::string test_log_path_;
};  // namespace std::filesystem

TEST_F(MasterIntegrationTest, CrashAndRecoverSuccessfully) {
  std::string test_wal_path = "/tmp/gfs_master_recovery.log";
  // 確保測試前是乾淨的
  fs::remove(test_wal_path);

  // ==========================================
  // [前世] 模擬 Master 第一次啟動並接收寫入
  // ==========================================
  {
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

    mini_fs::Master master(test_wal_path, std::move(mock_comm), false);

    // 🌟 核心修正：手動註冊 3 台 ChunkServer 繞過副本檢查
    for (int i = 0; i < 3; ++i) {
      ::grpc::ServerContext hb_ctx;
      mini_fs::HeartbeatRequest hb_req;
      mini_fs::HeartbeatReply hb_rep;
      hb_req.set_chunkserver_id("127.0.0.1:5005" + std::to_string(i));
      master.SendHeartbeat(&hb_ctx, &hb_req, &hb_rep);
    }

    // 1. 模擬 Client 發送 RPC 建立檔案 Namespace
    ::grpc::ServerContext context1;
    mini_fs::CreateFileRequest req1;
    req1.set_filename("/test1.txt");
    mini_fs::CreateFileReply rep1;
    master.CreateFile(&context1, &req1, &rep1);

    EXPECT_TRUE(rep1.success());

    // 2. 🌟 關鍵修正：模擬 Client 進行第二階段，要求配發 Chunk 0
    ::grpc::ServerContext alloc_context;
    mini_fs::AllocateChunkRequest alloc_req;
    alloc_req.set_filename("/test1.txt");
    alloc_req.set_chunk_index(0);
    mini_fs::AllocateChunkReply alloc_rep;
    master.AllocateChunk(&alloc_context, &alloc_req, &alloc_rep);

    EXPECT_TRUE(alloc_rep.success());
    EXPECT_FALSE(alloc_rep.chunk_handle().empty());
  }

  // 💀 關鍵點：離開這個大括號，master 物件被解構，
  // Namespace 記憶體全毀，但 WAL 檔案已經留在硬碟上了！

  // ==========================================
  // [今生] 模擬 Master 斷電後重啟
  // ==========================================
  {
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

    // 重啟時，建構子內部應該會呼叫 wal_manager_->ReplayLogs()
    mini_fs::Master master_reboot(test_wal_path, std::move(mock_comm_reboot),
                                  false);

    // 🌟 必須重新 Heartbeat，Master 才會知道這幾台機器還活著
    for (int i = 0; i < 3; ++i) {
      ::grpc::ServerContext hb_ctx;
      mini_fs::HeartbeatRequest hb_req;
      mini_fs::HeartbeatReply hb_rep;
      hb_req.set_chunkserver_id("127.0.0.1:5005" + std::to_string(i));
      master_reboot.SendHeartbeat(&hb_ctx, &hb_req, &hb_rep);
    }

    // 模擬 Client 去問剛剛建立的檔案在哪裡
    ::grpc::ServerContext context2;
    mini_fs::GetChunkLocationRequest req2;
    req2.set_filename("/test1.txt");
    req2.set_chunk_index(0);
    mini_fs::GetChunkLocationReply rep2;

    // 如果系統有確實從 WAL 恢復，這個 RPC 就會回傳成功！
    ::grpc::Status status =
        master_reboot.GetChunkLocation(&context2, &req2, &rep2);

    EXPECT_TRUE(rep2.success());
    EXPECT_FALSE(rep2.chunk_handle().empty());
  }
}
}  // namespace mini_fs
