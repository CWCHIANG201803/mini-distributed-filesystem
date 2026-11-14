#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <memory>
#include <thread>
#include <vector>

#include "fs/local_file_system.h"
#include "utils/logger.h"

namespace mini_fs {

class LocalFileSystemTest : public ::testing::Test {
 protected:
  void SetUp() override {
    sandbox_dir_ = "/tmp/mini_fs_integration_test";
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

// ###

// 測試 1：讀取超過檔案大小 (EOF 邊界測試)
TEST_F(LocalFileSystemTest, ReadBeyondEOF_ReturnsFalse) {
  std::string chunk_handle = "short_chunk";

  // 先寫入 5 個 bytes
  ASSERT_TRUE(fs_->WriteFile(chunk_handle, 0, "12345"));

  std::string out_data;
  // [Act] 故意從 Offset 10 開始讀取 (檔案根本沒那麼大)
  bool success = fs_->ReadChunkData(chunk_handle, 10, 5, out_data);

  // [Assert] 預期防禦機制會攔截，或是 ifstream 讀不到東西回傳 false
  EXPECT_FALSE(success);
}

// 測試 2：沒有寫入權限 (Permission Denied 測試)
// 這招非常經典，我們直接利用 C++ std::filesystem 把沙盒變成「唯讀」
TEST_F(LocalFileSystemTest, WriteToReadOnlyDirectory_ReturnsFalse) {
  // 1. 剝奪寫入權限 (chmod 400)
  std::filesystem::permissions(sandbox_dir_, std::filesystem::perms::owner_read,
                               std::filesystem::perm_options::replace);

  // 2. [Act] 試圖在唯讀資料夾內建立/寫入新 Chunk
  bool success = fs_->WriteFile("forbidden_chunk", 0, "hack_data");

  // 3. [Assert] 預期系統底層的 std::ofstream 開檔失敗，回傳 false
  EXPECT_FALSE(success);

  // 4. ⚠️ 致命關鍵：測試結束前，必須把權限還給沙盒！
  // 否則 TearDown() 的 remove_all 會因為沒有權限刪除而直接讓整個測試崩潰
  std::filesystem::permissions(sandbox_dir_, std::filesystem::perms::owner_all,
                               std::filesystem::perm_options::replace);
}

// 測試 3：嘗試建立在非法的基礎路徑上 (Constructor / Init 測試)
TEST_F(LocalFileSystemTest, InvalidBasePath_HandledGracefully) {
  // 故意給一個作業系統絕對不允許建立資料夾的深層無效路徑
  // 通常 /dev/null/ 是不能當作資料夾前綴的
  std::string bad_path = "/dev/null/impossible_dir";

  LocalFileSystem bad_fs(bad_path);
  // 如果它沒噴 Exception 而是安靜吃下來，那我們測它寫入一定會失敗
  bool success = bad_fs.WriteFile("test", 0, "data");
  EXPECT_FALSE(success);
}

// ==================================================================
// 🎯 針對 CreateNewFile 與 CopyFile 的測試
// ==================================================================

// 測試 4：CreateNewFile 正常建立與建立失敗
TEST_F(LocalFileSystemTest, CreateNewFile_SuccessAndFailure) {
  // mini_fs::LocalFileSystem fs(sandbox_dir_);

  std::filesystem::path src =
      "dummy_src.txt";  // 你的實作中 src 似乎只用來印 Log
  std::filesystem::path dest =
      std::filesystem::path(sandbox_dir_) / "new_empty_file.txt";

  // [Act & Assert] 1. 正常建立空檔案
  EXPECT_TRUE(fs_->CreateNewFile(src, dest));
  EXPECT_TRUE(std::filesystem::exists(dest));

  // [Act & Assert] 2. 故意建立在作業系統不允許的非法路徑
  std::filesystem::path bad_dest = "/dev/null/bad_file.txt";
  EXPECT_FALSE(fs_->CreateNewFile(src, bad_dest));
}

// 測試 5：CopyFile 正常複製與各種失敗情境
TEST_F(LocalFileSystemTest, CopyFile_SuccessAndFailure) {
  // mini_fs:: LocalFileSystem fs(sandbox_dir_);

  std::filesystem::path src =
      std::filesystem::path(sandbox_dir_) / "source.txt";
  std::filesystem::path dest =
      std::filesystem::path(sandbox_dir_) / "copied.txt";

  // [Act & Assert] 1. 來源檔案根本不存在時，拷貝必須失敗
  EXPECT_FALSE(fs_->CopyFile(src, dest));

  // ----------------------------------------------------

  // 準備工作：先真正寫入一個來源檔案
  fs_->WriteFile("source.txt", 0, "data_to_copy");

  // [Act & Assert] 2. 正常拷貝
  EXPECT_TRUE(fs_->CopyFile(src, dest));
  EXPECT_TRUE(std::filesystem::exists(dest));

  // ----------------------------------------------------

  // 準備工作：製造一個唯讀的資料夾
  std::filesystem::path readonly_dir =
      std::filesystem::path(sandbox_dir_) / "readonly_dir";
  std::filesystem::create_directories(readonly_dir);
  std::filesystem::permissions(readonly_dir, std::filesystem::perms::owner_read,
                               std::filesystem::perm_options::replace);

  // [Act & Assert] 3. 試圖拷貝到唯讀資料夾內的一個新子目錄裡 (會觸發
  // create_directories 失敗)
  std::filesystem::path bad_dest = readonly_dir / "sub_dir" / "copied.txt";
  EXPECT_FALSE(fs_->CopyFile(src, bad_dest));

  // ⚠️ 善後工作：把權限還回去，以免 TearDown 刪除沙盒時崩潰
  std::filesystem::permissions(readonly_dir, std::filesystem::perms::owner_all,
                               std::filesystem::perm_options::replace);
}

TEST_F(LocalFileSystemTest, DeletePhysicalChunkSuccessfully) {
  // 1. 在沙盒內寫入一個實體的 Chunk 檔案
  std::string chunk_handle = "ch-orphan-9999";
  std::string data = "Garbage Data";
  fs_->WriteFile(chunk_handle, 0, data);

  // 驗證檔案真的存在於硬碟
  std::filesystem::path chunk_path =
      std::filesystem::path(sandbox_dir_) / chunk_handle;
  EXPECT_TRUE(std::filesystem::exists(chunk_path));

  // 2. 呼叫我們 Phase 4 剛實作的 DeleteChunk
  bool success = fs_->DeleteChunk(chunk_handle);
  EXPECT_TRUE(success);

  // 3. 驗證實體檔案確實被抹除
  EXPECT_FALSE(std::filesystem::exists(chunk_path));
}

// ==================================================================
// 🎯 針對 CloneChunk (Copy-on-Write) 的整合測試
// ==================================================================

// 測試 1：驗證 CloneChunk 的資料完整性 (Data Integrity)
TEST_F(LocalFileSystemTest, CloneChunkDataIntegrity) {
  const std::string kOriginalHandle = "chunk-cow-1001";
  const std::string kCloneHandle = "chunk-cow-1001-clone";
  const std::string kTestData = "Hello, Mini DFS CoW Snapshot!";

  // 1. 寫入原始資料
  ASSERT_TRUE(fs_->WriteFile(kOriginalHandle, 0, kTestData));

  // 2. 執行 CloneChunk
  EXPECT_TRUE(fs_->CloneChunk(kOriginalHandle, kCloneHandle));

  // 3. 驗證資料完整性
  std::string read_back_data;
  ASSERT_TRUE(
      fs_->ReadChunkData(kCloneHandle, 0, kTestData.length(), read_back_data));
  EXPECT_EQ(read_back_data, kTestData);
}

// 測試 2：驗證 Copy-on-Write 語意 (修改 Clone 出來的 Chunk 不應影響原始 Chunk)
TEST_F(LocalFileSystemTest, ClonedChunkIsIndependent) {
  const std::string kOriginalHandle = "chunk-cow-1002";
  const std::string kCloneHandle = "chunk-cow-1002-clone";
  const std::string kInitialData = "Data Block A";
  const std::string kOverwriteData = "Data Block B";

  // 1. 建立並 Clone
  ASSERT_TRUE(fs_->WriteFile(kOriginalHandle, 0, kInitialData));
  ASSERT_TRUE(fs_->CloneChunk(kOriginalHandle, kCloneHandle));

  // 2. [Act] 覆寫 Clone 出來的檔案
  // 覆寫長度與原資料相同，模擬 Block 修改
  ASSERT_TRUE(fs_->WriteFile(kCloneHandle, 0, kOverwriteData));

  // 3. [Assert] 驗證 Original 不受影響
  std::string original_read;
  ASSERT_TRUE(fs_->ReadChunkData(kOriginalHandle, 0, kInitialData.length(),
                                 original_read));
  EXPECT_EQ(original_read, kInitialData)
      << "Copy-on-Write isolation failed: Original chunk was modified!";

  // 4. [Assert] 驗證 Clone 確實被修改
  std::string clone_read;
  ASSERT_TRUE(
      fs_->ReadChunkData(kCloneHandle, 0, kOverwriteData.length(), clone_read));
  EXPECT_EQ(clone_read, kOverwriteData);
}

// 測試 3：錯誤處理 (嘗試 Clone 不存在的 Chunk)
TEST_F(LocalFileSystemTest, CloneNonExistentChunkFails) {
  const std::string kMissingHandle = "chunk-not-found";
  const std::string kCloneHandle = "chunk-missing-clone";

  // 預期回傳 false 且不應發生 Exception
  EXPECT_FALSE(fs_->CloneChunk(kMissingHandle, kCloneHandle));

  // 確認目標檔案確實沒有被意外建立
  std::filesystem::path dest_path =
      std::filesystem::path(sandbox_dir_) / kCloneHandle;
  EXPECT_FALSE(std::filesystem::exists(dest_path));
}

}  // namespace mini_fs
