
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <memory>
#include <thread>
#include <vector>

#include "chunk_server.h"
#include "local_file_system.h"
#include "logger.h"
#include "master.h"
#include "wal_manager.h"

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
    mini_fs::Master master(test_wal_path);

    // 模擬 Client 發送 RPC 建立檔案
    ::grpc::ServerContext context1;
    mini_fs::CreateFileRequest req1;
    req1.set_filename("/test1.txt");
    mini_fs::CreateFileReply rep1;
    master.CreateFile(&context1, &req1, &rep1);

    EXPECT_TRUE(rep1.success());
  }
  // 💀 關鍵點：離開這個大括號，master 物件被解構，
  // Namespace 記憶體全毀，但 WAL 檔案已經留在硬碟上了！

  // ==========================================
  // [今生] 模擬 Master 斷電後重啟
  // ==========================================
  {
    // 重啟時，建構子內部應該會呼叫 wal_manager_->ReplayLogs()
    mini_fs::Master master_reboot(test_wal_path);

    // 模擬 Client 去問剛剛建立的檔案在哪裡
    ::grpc::ServerContext context2;
    mini_fs::GetChunkLocationRequest req2;
    req2.set_filename("/test1.txt");
    req2.set_chunk_index(0);
    mini_fs::GetChunkLocationReply rep2;

    // 如果系統有確實從 WAL 恢復，這個 RPC 就會回傳成功！
    master_reboot.GetChunkLocation(&context2, &req2, &rep2);

    EXPECT_TRUE(rep2.success());
    EXPECT_FALSE(rep2.chunk_handle().empty());
  }
}