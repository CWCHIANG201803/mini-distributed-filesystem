#include "master/namespace_manager.h"

#include <gtest/gtest.h>

#include "utils/logger.h"

namespace mini_fs {

// Test Fixture for NamespaceManager
// Ensures a clean, empty directory tree (root_) for every single test case.
class NamespaceManagerTest : public ::testing::Test {
 protected:
  NamespaceManager nm_;

  // SetUp is called before each TEST_F execution.
  void SetUp() override {
    // NamespaceManager constructor initializes an empty root_ automatically.
    Logger::enable_info = false;
    Logger::enable_error = false;
    Logger::enable_debug = false;
  }
};

// ===================================================================
// Test 1: Verify creation and retrieval of a file at the root level
// ===================================================================
TEST_F(NamespaceManagerTest, CreateAndFindSingleFile) {
  // Act: Create a file named "/test_file.txt"
  MetadataNode* new_node = nm_.CreateNode("/test_file.txt", NodeType::FILE);

  // Assert: Check if the node exists and has the correct type
  ASSERT_NE(new_node, nullptr);
  EXPECT_EQ(new_node->type, NodeType::FILE);

  // Act & Assert: Retrieve the same node and verify consistency
  MetadataNode* found_node = nm_.FindNode("/test_file.txt");
  EXPECT_EQ(found_node, new_node);
}

// ===================================================================
// Test 2: Verify recursive directory creation (mkdir -p behavior)
// ===================================================================
TEST_F(NamespaceManagerTest, CreateNestedPathAutomatically) {
  // Act: Create a file deep within multiple non-existent directories
  std::string deep_path = "/home/vscode/project/main.cpp";
  MetadataNode* file_node = nm_.CreateNode(deep_path, NodeType::FILE);

  // Assert: The target file node should be created
  ASSERT_NE(file_node, nullptr);
  EXPECT_EQ(file_node->type, NodeType::FILE);

  // Assert: Verify that intermediate parent directories were created
  MetadataNode* parent_dir = nm_.FindNode("/home/vscode/project");
  ASSERT_NE(parent_dir, nullptr);
  EXPECT_EQ(parent_dir->type, NodeType::DIRECTORY);

  MetadataNode* root_dir = nm_.FindNode("/home");
  ASSERT_NE(root_dir, nullptr);
  EXPECT_EQ(root_dir->type, NodeType::DIRECTORY);
}

// ===================================================================
// Test 3: Verify searching for a non-existent path
// ===================================================================
TEST_F(NamespaceManagerTest, FindNonExistentPathReturnsNull) {
  // Act: Search for a path that was never created
  MetadataNode* result = nm_.FindNode("/this/path/does/not/exist");

  // Assert: Should return nullptr instead of crashing
  EXPECT_EQ(result, nullptr);
}

// ===================================================================
// Test 4: Verify that files and directories are correctly distinguished
// ===================================================================
TEST_F(NamespaceManagerTest, DistinguishFileTypeCorrectly) {
  // Arrange: Create a directory and a file
  nm_.CreateNode("/vcpkg", NodeType::DIRECTORY);
  nm_.CreateNode("/vcpkg.json", NodeType::FILE);

  // Act & Assert
  EXPECT_EQ(nm_.FindNode("/vcpkg")->type, NodeType::DIRECTORY);
  EXPECT_EQ(nm_.FindNode("/vcpkg.json")->type, NodeType::FILE);
}

// ===================================================================
// Test 5: Verify Lazy Deletion correctly renames the file in-place
// ===================================================================
TEST_F(NamespaceManagerTest, DeleteNodeRenamesInPlace) {
  // Arrange: Create a target file in a nested directory
  nm_.CreateNode("/docs/secret.txt", NodeType::FILE);
  uint64_t timestamp = 1700000000;

  // Act: Perform lazy deletion
  bool success = nm_.DeleteNode("/docs/secret.txt", timestamp);

  // Assert: Deletion operation should report success
  EXPECT_TRUE(success);

  // Assert: The original file should no longer exist
  EXPECT_EQ(nm_.FindNode("/docs/secret.txt"), nullptr);

  // Assert: The file should be renamed in-place with a hidden prefix
  // Format: ~deleted_<timestamp>_<filename>
  MetadataNode* hidden_node =
      nm_.FindNode("/docs/~deleted_1700000000_secret.txt");
  ASSERT_NE(hidden_node, nullptr);
  EXPECT_EQ(hidden_node->type, NodeType::FILE);
}

// ===================================================================
// Test: Verify DeleteNode handles non-existent files gracefully
// ===================================================================
TEST_F(NamespaceManagerTest, DeleteNonExistentNodeReturnsFalse) {
  uint64_t timestamp = 1700000000;

  // Act & Assert: Attempting to delete a file that isn't there
  EXPECT_FALSE(nm_.DeleteNode("/ghost/file.txt", timestamp));
}
// Test: SweepTrash - Should not remove files if TTL has not expired
TEST_F(NamespaceManagerTest, SweepTrash_DoesNotRemoveUnexpiredFiles) {
  // Arrange: 建立檔案並假裝分配一個 Chunk
  MetadataNode* node = nm_.CreateNode("/docs/unexpired.txt", NodeType::FILE);
  node->chunk_handles.push_back("ch-2001");

  uint64_t delete_time = 100000;
  nm_.DeleteNode("/docs/unexpired.txt",
                 delete_time);  // 進行 Lazy Deletion 隱藏改名

  // Act: 呼叫 SweepTrash，假設目前時間只過了 5 秒，TTL 是 60 秒
  uint64_t current_time = delete_time + 5;
  uint64_t ttl = 60;
  std::vector<std::string> orphans = nm_.SweepTrash(current_time, ttl);

  // Assert: 尚未過期，不應該產生孤兒 Chunk
  EXPECT_TRUE(orphans.empty());

  // Assert: 隱藏的 metadata 仍然存在於記憶體中
  std::string hidden_name =
      "~deleted_" + std::to_string(delete_time) + "_unexpired.txt";
  EXPECT_NE(nm_.FindNode("/docs/" + hidden_name), nullptr);
}

// ===================================================================
// Test: SweepTrash - Should permanently delete node and return chunks
// ===================================================================
TEST_F(NamespaceManagerTest, SweepTrash_ReclaimsExpiredChunks) {
  // Arrange: 建立檔案並假裝分配兩個 Chunks
  MetadataNode* node = nm_.CreateNode("/docs/expired.txt", NodeType::FILE);
  node->chunk_handles.push_back("ch-3001");
  node->chunk_handles.push_back("ch-3002");

  uint64_t delete_time = 100000;
  nm_.DeleteNode("/docs/expired.txt", delete_time);  // 隱藏改名

  // Act: 呼叫 SweepTrash，假設目前時間已經過了 100 秒，超過了 TTL (60)
  uint64_t current_time = delete_time + 100;
  uint64_t ttl = 60;
  std::vector<std::string> orphans = nm_.SweepTrash(current_time, ttl);

  // Assert: 應該成功取回那兩個孤兒 Chunk
  ASSERT_EQ(orphans.size(), 2);
  EXPECT_EQ(orphans[0], "ch-3001");
  EXPECT_EQ(orphans[1], "ch-3002");

  // Assert: 隱藏的 metadata 必須從 Namespace 中徹底消失 (OOM Prevention)
  std::string hidden_name =
      "~deleted_" + std::to_string(delete_time) + "_expired.txt";
  EXPECT_EQ(nm_.FindNode("/docs/" + hidden_name), nullptr);
}

// ===================================================================
// Test 10: SweepTrash - Batch processing with mixed expiration times
// ===================================================================
TEST_F(NamespaceManagerTest, SweepTrash_BatchProcessesCorrectly) {
  // Arrange: 建立三個檔案
  MetadataNode* node1 = nm_.CreateNode("/test/file1.txt", NodeType::FILE);
  node1->chunk_handles.push_back("ch-4001");

  MetadataNode* node2 = nm_.CreateNode("/test/file2.txt", NodeType::FILE);
  node2->chunk_handles.push_back("ch-4002");

  MetadataNode* node3 = nm_.CreateNode("/test/file3.txt", NodeType::FILE);
  node3->chunk_handles.push_back("ch-4003");

  // 模擬依序刪除檔案 (時間戳記遞增)
  uint64_t time1 = 100000;
  uint64_t time2 = 100010;
  uint64_t time3 = 100050;

  nm_.DeleteNode("/test/file1.txt", time1);
  nm_.DeleteNode("/test/file2.txt", time2);
  nm_.DeleteNode("/test/file3.txt", time3);

  // Act: 假設目前時間來到 100065，TTL 是 60。
  // time1 (距今 65s) -> 過期
  // time2 (距今 55s) -> 尚未過期
  // time3 (距今 15s) -> 尚未過期
  uint64_t current_time = 100065;
  uint64_t ttl = 60;
  std::vector<std::string> orphans = nm_.SweepTrash(current_time, ttl);

  // Assert: 只應該取回 file1 的 Chunk
  ASSERT_EQ(orphans.size(), 1);
  EXPECT_EQ(orphans[0], "ch-4001");

  // Assert: file1 的 metadata 必須被徹底刪除
  std::string hidden1 = "~deleted_" + std::to_string(time1) + "_file1.txt";
  EXPECT_EQ(nm_.FindNode("/test/" + hidden1), nullptr);

  // Assert: file2 和 file3 尚未過期，其隱藏的 metadata 必須還在記憶體中
  std::string hidden2 = "~deleted_" + std::to_string(time2) + "_file2.txt";
  EXPECT_NE(nm_.FindNode("/test/" + hidden2), nullptr);

  std::string hidden3 = "~deleted_" + std::to_string(time3) + "_file3.txt";
  EXPECT_NE(nm_.FindNode("/test/" + hidden3), nullptr);
}

// ===================================================================
// Test 11: Snapshot 單一檔案 (成功複製 Metadata 並提取 Chunks)
// ===================================================================
TEST_F(NamespaceManagerTest, SnapshotSingleFile_Success) {
  // Arrange
  MetadataNode* src = nm_.CreateNode("/docs/report.txt", NodeType::FILE);
  src->chunk_handles = {"ch-1001", "ch-1002"};

  // Act
  std::vector<std::string> copied_chunks;
  bool success = nm_.CreateSnapshot("/docs/report.txt",
                                    "/docs/report_backup.txt", copied_chunks);

  // Assert
  EXPECT_TRUE(success);
  EXPECT_EQ(copied_chunks.size(), 2);
  EXPECT_EQ(copied_chunks[0], "ch-1001");
  EXPECT_EQ(copied_chunks[1], "ch-1002");

  MetadataNode* target = nm_.FindNode("/docs/report_backup.txt");
  ASSERT_NE(target, nullptr);
  EXPECT_EQ(target->type, NodeType::FILE);
  EXPECT_EQ(target->chunk_handles.size(), 2);
}

// ===================================================================
// Test 12: Snapshot 目錄 (深度遞迴複製 Deep Copy)
// ===================================================================
TEST_F(NamespaceManagerTest, SnapshotDirectory_Success) {
  // Arrange: 建立 /project，內含檔案 /project/main.cpp 與子目錄 /project/src
  MetadataNode* file1 = nm_.CreateNode("/project/main.cpp", NodeType::FILE);
  file1->chunk_handles = {"ch-2001"};

  MetadataNode* file2 =
      nm_.CreateNode("/project/src/utils.cpp", NodeType::FILE);
  file2->chunk_handles = {"ch-2002", "ch-2003"};

  // Act: 複製整個 /project 到 /project_backup
  std::vector<std::string> copied_chunks;
  bool success =
      nm_.CreateSnapshot("/project", "/project_backup", copied_chunks);

  // Assert
  EXPECT_TRUE(success);
  // 應該要蒐集到所有子檔案的 Chunks (共 3 個)
  EXPECT_EQ(copied_chunks.size(), 3);

  // 驗證樹狀結構是否完美 Clone
  MetadataNode* backup_dir = nm_.FindNode("/project_backup");
  ASSERT_NE(backup_dir, nullptr);
  EXPECT_EQ(backup_dir->type, NodeType::DIRECTORY);

  MetadataNode* backup_file2 = nm_.FindNode("/project_backup/src/utils.cpp");
  ASSERT_NE(backup_file2, nullptr);
  EXPECT_EQ(backup_file2->type, NodeType::FILE);
  EXPECT_EQ(backup_file2->chunk_handles.size(), 2);
}

// ===================================================================
// Test 13: 失敗邊界 - 來源不存在或目標已存在
// ===================================================================
TEST_F(NamespaceManagerTest, Snapshot_FailsIfSourceNotFoundOrTargetExists) {
  nm_.CreateNode("/a/file.txt", NodeType::FILE);

  std::vector<std::string> copied_chunks;
  // 1. Source 不存在
  EXPECT_FALSE(
      nm_.CreateSnapshot("/a/ghost.txt", "/b/ghost.txt", copied_chunks));

  // 2. Target 已經存在
  nm_.CreateNode("/b/file.txt", NodeType::FILE);
  EXPECT_FALSE(nm_.CreateSnapshot("/a/file.txt", "/b/file.txt", copied_chunks));

  // 3. Target dir 存在, 不過目標不存在
  nm_.CreateNode("/c", NodeType::DIRECTORY);
  EXPECT_TRUE(nm_.CreateSnapshot("/a/file.txt", "/c/file.txt", copied_chunks));
  EXPECT_TRUE(nm_.CreateSnapshot("/a/file.txt", "/file.txt", copied_chunks));

  // 4. Target dir 不存在
  EXPECT_FALSE(
      nm_.CreateSnapshot("/a/file.txt", "/a/d/file.txt", copied_chunks));

  EXPECT_TRUE(nm_.CreateSnapshot("/a/file.txt", "/a/xyz.txt", copied_chunks));
}

// ===================================================================
// Test 14: 失敗邊界 - 目標的父目錄不存在 (我們不應該在 Snapshot
// 時自動建立父目錄)
// ===================================================================
TEST_F(NamespaceManagerTest, Snapshot_FailsIfTargetParentNotFound) {
  nm_.CreateNode("/docs/file.txt", NodeType::FILE);

  std::vector<std::string> copied_chunks;
  // /backup 目錄根本不存在，不允許直接複製成 /backup/docs/file.txt
  EXPECT_FALSE(nm_.CreateSnapshot("/docs/file.txt", "/backup/docs/file.txt",
                                  copied_chunks));
}

// ===================================================================
// Test 15: 失敗邊界 - 防止無限迴圈 (Cyclic Snapshot)
// ===================================================================
TEST_F(NamespaceManagerTest, Snapshot_FailsIfCyclicDependency) {
  nm_.CreateNode("/workspace/data", NodeType::DIRECTORY);

  std::vector<std::string> copied_chunks;
  // 致命操作：嘗試把 /workspace 複製到 /workspace/backup
  // 如果不防呆，遞迴 CloneNode 會把剛建立的 backup 又複製一份，導致 Stack
  // Overflow
  EXPECT_FALSE(
      nm_.CreateSnapshot("/workspace", "/workspace/backup", copied_chunks));
}

}  // namespace mini_fs
