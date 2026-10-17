#include "master/namespace_manager.h"

#include <gtest/gtest.h>

#include "utils/logger.h"

using namespace mini_fs;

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
// Test 6: Verify DeleteNode handles non-existent files gracefully
// ===================================================================
TEST_F(NamespaceManagerTest, DeleteNonExistentNodeReturnsFalse) {
  uint64_t timestamp = 1700000000;

  // Act & Assert: Attempting to delete a file that isn't there
  EXPECT_FALSE(nm_.DeleteNode("/ghost/file.txt", timestamp));
}
}  // namespace mini_fs
