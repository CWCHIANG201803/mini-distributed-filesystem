#include "master/chunk_manager.h"

#include <gtest/gtest.h>

#include <chrono>

namespace mini_fs::test {

class ChunkManagerTest : public ::testing::Test {
 protected:
  ChunkManager chunk_manager_;

  void SetUp() override {
    // 每次測試前都有乾淨的 ChunkManager 實例
  }
};

// ===================================================================
// Test 1: 分配 Chunk 並確認 Replica 紀錄正確
// ===================================================================
TEST_F(ChunkManagerTest, AllocateAndGetReplicas) {
  std::vector<std::string> chosen_servers = {"192.168.1.10", "192.168.1.11",
                                             "192.168.1.12"};

  // Act
  std::string handle = chunk_manager_.AllocateNewChunk(chosen_servers);

  // Assert
  ASSERT_FALSE(handle.empty());

  auto replicas = chunk_manager_.GetReplicas(handle);
  ASSERT_TRUE(replicas.has_value());
  EXPECT_EQ(replicas.value().size(), 3);
  EXPECT_EQ(replicas.value()[0], "192.168.1.10");
}

// ===================================================================
// Test 2: 一般檔案刪除 (RefCount 1 -> 0)，應產生 Orphan Chunk
// ===================================================================
TEST_F(ChunkManagerTest, DecrementToZeroCreatesOrphan) {
  std::vector<std::string> chosen_servers = {"serverA", "serverB", "serverC"};
  std::string handle = chunk_manager_.AllocateNewChunk(chosen_servers);
  ASSERT_FALSE(handle.empty());  // 確保分配成功

  // Act: 檔案被徹底刪除，遞減 RefCount
  chunk_manager_.DecrementRefCount({handle});

  // Assert: RefCount 歸零，應該進入 Orphan Pool
  auto orphans = chunk_manager_.PopOrphanChunks(10);
  ASSERT_EQ(orphans.size(), 1);
  EXPECT_EQ(orphans[0], handle);

  // Assert: 清除後 Replica 紀錄也應該被抹除以釋放記憶體
  EXPECT_FALSE(chunk_manager_.GetReplicas(handle).has_value());
}

// ===================================================================
// Test 3: Copy-on-Write 核心邏輯 - Snapshot 會保護 Chunk 不被刪除
// ===================================================================
TEST_F(ChunkManagerTest, CoWSnapshotIncrementsRefCount) {
  std::vector<std::string> chosen_servers = {"serverA", "serverB", "serverC"};
  std::string handle = chunk_manager_.AllocateNewChunk(chosen_servers);
  ASSERT_FALSE(handle.empty());  // 確保分配成功

  // Act 1: 進行 Snapshot，遞增 RefCount (此時 RefCount = 2)
  chunk_manager_.IncrementRefCount({handle});

  // Act 2: 原檔案被刪除 (RefCount = 1)
  chunk_manager_.DecrementRefCount({handle});

  // Assert 1: 因為 Snapshot 還在，不應該產生 Orphan
  auto orphans_after_first_delete = chunk_manager_.PopOrphanChunks(10);
  EXPECT_TRUE(orphans_after_first_delete.empty());

  // Assert 2: Replica 資訊必須還在
  EXPECT_TRUE(chunk_manager_.GetReplicas(handle).has_value());

  // Act 3: Snapshot 也被刪除了 (RefCount = 0)
  chunk_manager_.DecrementRefCount({handle});

  // Assert 3: 終於變成 Orphan 可以被回收了
  auto orphans_after_second_delete = chunk_manager_.PopOrphanChunks(10);
  ASSERT_EQ(orphans_after_second_delete.size(), 1);
  EXPECT_EQ(orphans_after_second_delete[0], handle);
}

// ===================================================================
// Test 4: PopOrphanChunks 應該遵守批次上限限制 (Limit)
// ===================================================================
TEST_F(ChunkManagerTest, PopOrphanChunksRespectsLimit) {
  std::vector<std::string> handles;
  std::vector<std::string> chosen_servers = {"serverA", "serverB", "serverC"};
  for (int i = 0; i < 5; ++i) {
    std::string handle = chunk_manager_.AllocateNewChunk(chosen_servers);
    ASSERT_FALSE(handle.empty());
    handles.push_back(handle);
  }

  // 讓 5 個 Chunk 都歸零變成 Orphans
  chunk_manager_.DecrementRefCount(handles);

  // Act: 嘗試只拿出 3 個
  auto orphans = chunk_manager_.PopOrphanChunks(3);

  // Assert
  EXPECT_EQ(orphans.size(), 3);

  // Act: 拿出剩下的
  auto remaining_orphans = chunk_manager_.PopOrphanChunks(10);
  EXPECT_EQ(remaining_orphans.size(), 2);
}

// ===================================================================
// Test 5: Lease 管理的讀寫
// ===================================================================
TEST_F(ChunkManagerTest, LeaseReadWrite) {
  std::string handle =
      chunk_manager_.AllocateNewChunk({"server1", "server2", "server3"});

  // Act: 更新 Lease
  LeaseInfo new_lease;
  new_lease.primary = "server1";
  new_lease.secondaries = {"server2", "server3"};
  new_lease.expiration_time =
      std::chrono::steady_clock::now() + std::chrono::seconds(60);

  chunk_manager_.UpdateLease(handle, new_lease);

  // Assert: 讀取 Lease
  auto fetched_lease = chunk_manager_.GetLease(handle);
  ASSERT_TRUE(fetched_lease.has_value());
  EXPECT_EQ(fetched_lease.value().primary, "server1");
  EXPECT_EQ(fetched_lease.value().secondaries.size(), 2);
}

TEST_F(ChunkManagerTest, SnapshotPendingState) {
  std::string handle =
      chunk_manager_.AllocateNewChunk({"server1", "server2", "server3"});

  chunk_manager_.MarkSnapshotPending({"ch-1000", "ch-1001"});

  ASSERT_TRUE(chunk_manager_.IsSnapshotPending("ch-1000"));
  ASSERT_FALSE(chunk_manager_.IsSnapshotPending("ch-1002"));

  chunk_manager_.ClearSnapshotPending("ch-1000");
  ASSERT_FALSE(chunk_manager_.IsSnapshotPending("ch-1000"));
}

}  // namespace mini_fs::test