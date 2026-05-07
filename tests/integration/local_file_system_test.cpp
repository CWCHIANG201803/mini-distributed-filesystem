#include "local_file_system.h"

#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <thread>
#include <vector>

#include "chunk_server.h"
#include "client.h"
#include "logger.h"
#include "master.h"

namespace {

class LocalFileSystemTest : public ::testing::Test {
 protected:
  void SetUp() override {
    sandbox_dir_ = "/tmp/gfs_integration_test";
    fs_ = std::make_unique<LocalFileSystem>(sandbox_dir_);
    Logger::enable_info = false;
    Logger::enable_error = false;
  }

  void TearDown() override {
    // like destructor
    std::filesystem::remove_all(sandbox_dir_);
  }

  std::string sandbox_dir_;
  std::unique_ptr<LocalFileSystem> fs_;
};

// 驗證：基礎的寫入與讀取回傳
TEST_F(LocalFileSystemTest, BasicWriteAndReadBack) {
  std::string chunk_handle = "chunk_001";
  std::string data = "Hello, GFS Integration!";

  ASSERT_TRUE(fs_->WriteFile(chunk_handle, 0, data));

  std::string out_data;
  ASSERT_TRUE(fs_->ReadChunkData(chunk_handle, 0, data.length(), out_data));
  EXPECT_EQ(out_data, data);
}

// 驗證：在檔案中間「覆寫」資料 (這是最核心的 seekp 驗證)
TEST_F(LocalFileSystemTest, OverwriteInMiddle) {
  std::string chunk_handle = "chunk_002";
  // 1. 先寫入 10 個 A
  fs_->WriteFile(chunk_handle, 0, "AAAAAAAAAA");

  // 2. 在 Offset 5 的位置寫入一個 "B"
  // 期望結果：AAAAABAAAA
  ASSERT_TRUE(fs_->WriteFile(chunk_handle, 5, "B"));

  std::string out_data;
  fs_->ReadChunkData(chunk_handle, 0, 10, out_data);
  EXPECT_EQ(out_data, "AAAAABAAAA");
}

// 驗證：錯誤處理（讀取不存在的檔案）
TEST_F(LocalFileSystemTest, ReadNonExistentFile) {
  std::string out_data;
  // 預期要回傳 false，且不崩潰
  EXPECT_FALSE(fs_->ReadChunkData("ghost", 0, 10, out_data));
}

}  // namespace