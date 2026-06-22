/**
 * @file wal_manager_test.cpp
 * * 📝 DEVELOPER NOTE: WHY IS THIS CATEGORIZED AS A UNIT TEST?
 * * Academic definitions dictate that a pure unit test should never touch
 * external resources like the file system. However, this test suite is
 * intentionally categorized under 'unit/' due to the following pragmatic
 * engineering trade-offs:
 * * 1. Single Subject Under Test (SUT):
 * The sole objective of this test is to validate the internal binary
 * encoding/decoding boundaries, sequence sequencing, and crash-recovery logic
 * of the WALManager class. No distributed components or network RPCs are
 * involved here.
 * * 2. High-Fidelity Validation over Mocking:
 * The core responsibility of a Write-Ahead Log is data durability (ensuring
 * data is safely flushed to the physical disk). Mocking the file system layer
 * (e.g., via an in-memory stream) would bypass the validation of binary
 * serialization alignment and file stream behaviors, rendering the test
 * ineffective in catching real-world I/O bugs.
 * * 3. Execution Speed & Isolation:
 * The I/O operations are kept minimal (appending only a few small records) and
 * are executed within milliseconds, preserving the fast-feedback loop expected
 * of unit tests. Strict isolation and environment cleanliness are guaranteed
 * via explicit environment cleanup in SetUp() and TearDown().
 * * In modern software engineering parlance, this fits the definition of a
 * "Sociable Unit Test" or "State-Based Unit Test"—a highly valuable pattern
 * heavily utilized in low-level storage engines and infrastructure development.
 */

#include "master/wal_manager.h"

#include <gtest/gtest.h>

#include <filesystem>
namespace fs = std::filesystem;

namespace mini_fs {

class WALManagerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    test_log_path_ = "/tmp/gfs_test_wal.log";
    // 確保每次測試前，環境是乾淨的
    if (fs::exists(test_log_path_)) {
      fs::remove(test_log_path_);
    }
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
}  // namespace mini_fs
