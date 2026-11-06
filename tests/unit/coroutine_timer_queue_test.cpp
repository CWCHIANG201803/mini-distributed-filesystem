#include "master/coroutine_timer_queue.h"

#include <gtest/gtest.h>

#include <chrono>
#include <functional>

#include "utils/task.h"

namespace mini_fs::test {

// 模擬時間引擎：用來取代真實的系統時鐘，讓測試具有絕對的確定性
class MockTimeEngine {
 public:
  MockTimeEngine() : current_time_(std::chrono::steady_clock::now()) {
    provider_ = [this]() { return current_time_; };
  }

  void Advance(std::chrono::milliseconds delta) {
    current_time_ += delta;
    timer_queue_.WakeUpExpired(current_time_);
  }

  CoroutineTimerQueue* GetQueue() { return &timer_queue_; }
  std::function<TimePoint()> GetProvider() { return provider_; }

 private:
  TimePoint current_time_;
  std::function<TimePoint()> provider_;
  CoroutineTimerQueue timer_queue_;
};

// 測試用的協程：掛起 60 秒後，才會將 is_finished 設為 true
Task SuspendTestCoroutine(MockTimeEngine& engine, bool& is_finished) {
  auto expire_time = engine.GetProvider()() + std::chrono::seconds(60);

  // 協程在這裡掛起，控制權還給呼叫者
  co_await WaitUntil(expire_time, engine.GetQueue(), engine.GetProvider());

  // 當時間推進並超過 expire_time 後，協程會從這裡自動恢復執行
  is_finished = true;
}

TEST(CoroutineTimerQueueTest, SuspendAndResumeWithTimeTravel) {
  MockTimeEngine engine;
  bool is_finished = false;

  // 1. 啟動協程。它會立刻遇到 co_await 並掛起。
  SuspendTestCoroutine(engine, is_finished);

  // 驗證協程確實處於掛起狀態，未執行到賦值動作
  EXPECT_FALSE(is_finished);

  // 驗證佇列中目前有一個等待中的任務
  EXPECT_FALSE(engine.GetQueue()->IsEmpty());

  // 2. 模擬時間推進 30 秒
  engine.Advance(std::chrono::seconds(30));

  // 驗證 30 秒仍未過期，協程依然掛起
  EXPECT_FALSE(is_finished);

  // 3. 再推進 35 秒 (總共推進了 65 秒，已超過原本設定的 60 秒)
  engine.Advance(std::chrono::seconds(35));

  // 驗證協程被成功喚醒並完成後續執行
  EXPECT_TRUE(is_finished);

  // 驗證任務已被移出佇列
  EXPECT_TRUE(engine.GetQueue()->IsEmpty());
}

}  // namespace mini_fs::test