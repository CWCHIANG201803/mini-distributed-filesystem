#include "chunkserver/staging_buffer.h"  // 依據你的實際路徑調整

#include <gtest/gtest.h>

#include <chrono>
#include <thread>
#include <vector>

class StagingBufferTest : public ::testing::Test {
 protected:
  mini_fs::StagingBuffer buffer_;
};

// --- 場景：基礎的存入與讀取 (Happy Path) ---
TEST_F(StagingBufferTest, BasicPutAndGet) {
  buffer_.Put("data-1", "Hello GFS");

  auto result = buffer_.Get("data-1");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result.value(), "Hello GFS");

  // 讀取不存在的資料應回傳 nullopt
  auto not_found = buffer_.Get("ghost-data");
  EXPECT_FALSE(not_found.has_value());
}

// --- 場景：手動刪除資料 ---
TEST_F(StagingBufferTest, RemoveData) {
  buffer_.Put("data-2", "To be deleted");
  buffer_.Remove("data-2");

  auto result = buffer_.Get("data-2");
  EXPECT_FALSE(result.has_value());
}

// --- 場景：🌟 消滅紅色的核心！測試過期清理邏輯 ---
TEST_F(StagingBufferTest, CleanupExpiredData) {
  buffer_.Put("old-1", "expired data 1");
  buffer_.Put("old-2", "expired data 2");

  // 🌟 魔法：我們手動把「現在」往未來調 5 秒鐘！
  auto fake_future_time =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);

  buffer_.Put("new-1", "fresh data");  // 這筆是用真實現在時間存的

  // [Act] 告訴 Buffer：「假設現在是 5 秒後，幫我清理超過 1 秒的資料」
  size_t removed = buffer_.CleanupExpiredData(1, fake_future_time);

  // [Assert] 驗證結果
  EXPECT_EQ(removed, 3);
  EXPECT_FALSE(buffer_.Get("old-1").has_value());
  EXPECT_FALSE(buffer_.Get("new-1")
                   .has_value());  // 注意：因為我們飛到了5秒後，連 new-1
                                   // 也會被當成過期刪掉，這符合預期邏輯！
}

TEST_F(StagingBufferTest, CleanupExpiredData_WithKeptItems) {
  // 基準時間 T0
  auto t0 = std::chrono::steady_clock::now();

  // 1. 在 T0 存入兩筆舊資料
  buffer_.Put("old-1", "expired data 1", t0);
  buffer_.Put("old-2", "expired data 2", t0);

  // 未來時間 T5 (T0 的 5 秒後)
  auto t5 = t0 + std::chrono::seconds(5);

  // 2. 🌟 在 T5 存入一筆新資料 (它的出生時間是 5 秒後)
  buffer_.Put("new-1", "fresh data", t5);

  // 3. [Act] 站在 T5 的時間點，清理超過 1 秒的資料
  size_t removed = buffer_.CleanupExpiredData(1, t5);

  // 4. [Assert]
  // old-1 和 old-2 已經 5 歲了 (> 1)，會被刪除 (走 if 分支，執行次數 2)
  EXPECT_EQ(removed, 2);
  EXPECT_FALSE(buffer_.Get("old-1").has_value());
  EXPECT_FALSE(buffer_.Get("old-2").has_value());

  // new-1 才剛出生 0 歲 (<= 1)，會被保留 (走 else 分支，執行次數 1) 🚀
  EXPECT_TRUE(buffer_.Get("new-1").has_value());
}

// --- 場景：🔥 百人併發壓力測試 (Thread Safety) ---
TEST_F(StagingBufferTest, ConcurrentAccessWithoutCrashing) {
  int num_threads = 50;
  int ops_per_thread = 100;
  std::vector<std::thread> workers;

  // 啟動 50 個執行緒，同時對 Buffer 進行狂轟濫炸的讀寫刪
  for (int i = 0; i < num_threads; ++i) {
    workers.emplace_back([this, i, ops_per_thread]() {
      for (int j = 0; j < ops_per_thread; ++j) {
        std::string id = "id-" + std::to_string(i) + "-" + std::to_string(j);

        // 同時寫入
        buffer_.Put(id, "concurrent-data");
        // 同時讀取
        buffer_.Get(id);
        // 一半機率同時刪除
        if (j % 2 == 0) {
          buffer_.Remove(id);
        }
      }
    });
  }

  // 等待所有執行緒收工
  for (auto& t : workers) {
    t.join();
  }

  // 如果這一步能走到，代表 shared_mutex 成功擋下了 Race Condition，沒有引發
  // Segfault
  SUCCEED();
}