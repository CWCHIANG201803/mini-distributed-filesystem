#include "wal_manager.h"

#include <gtest/gtest.h>

#include <filesystem>

#include "logger.h"
namespace fs = std::filesystem;

class WALManagerTest : public ::testing::Test {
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
};

// 🎯 核心測試：寫入多筆 Log，並驗證是否能完美按照順序讀回來
TEST_F(WALManagerTest, AppendAndReplayMultipleLogs) {
  {
    // [Act 1] 模擬 Master 啟動，寫入 3 筆 Log
    mini_fs::WALManager wal(test_log_path_);

    for (int i = 1; i <= 3; ++i) {
      mini_fs::WALRecord record;
      record.set_sequence_number(i);
      record.set_action(mini_fs::WALRecord::ACTION_CREATE_FILE);
      record.set_file_name("/test_file_" + std::to_string(i) + ".txt");
      record.set_chunk_handle("chunk-" + std::to_string(1000 + i));

      EXPECT_TRUE(wal.AppendLog(record));
    }
  }  // 這裡大括號結束，wal 物件解構，模擬 Master 當機/關閉

  // 驗證檔案真的有被生出來
  EXPECT_TRUE(std::filesystem::exists(test_log_path_));

  {
    // [Act 2] 模擬 Master 重啟，讀取 Log
    mini_fs::WALManager wal_reboot(test_log_path_);
    std::vector<mini_fs::WALRecord> recovered_logs = wal_reboot.ReplayLogs();

    // [Assert] 驗證是否完美讀回 3 筆資料
    ASSERT_EQ(recovered_logs.size(), 3);

    // 抽查第二筆資料是否精準還原
    EXPECT_EQ(recovered_logs[1].sequence_number(), 2);
    EXPECT_EQ(recovered_logs[1].file_name(), "/test_file_2.txt");
    EXPECT_EQ(recovered_logs[1].chunk_handle(), "chunk-1002");
  }
}