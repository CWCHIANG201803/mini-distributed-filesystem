#include "utils/thread_pool.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <thread>
#include <vector>

namespace mini_fs::test {

// 1. 基本執行驗證：確認推入的 Task 真的都有被正確執行
TEST(ThreadPoolTest, ExecutesAllTasks) {
  ThreadPool pool(4);
  std::atomic<int> counter{0};
  const int kNumTasks = 100;

  std::promise<int> all_done_promise;
  auto all_done_future = all_done_promise.get_future();

  for (int i = 0; i < kNumTasks; ++i) {
    pool.Enqueue([&counter, &all_done_promise, kNumTasks]() {
      int current_val = counter.fetch_add(1, std::memory_order_relaxed) + 1;
      if (current_val == kNumTasks) {
        all_done_promise.set_value(counter);
      }
    });
  }

  // 使用 wait_for 而不是 wait，這是 TDD 的好習慣：
  // 防止因為程式 Bug 導致測試執行緒永久卡死 (Deadlock)
  std::future_status status = all_done_future.wait_for(std::chrono::seconds(2));

  EXPECT_EQ(status, std::future_status::ready);
  EXPECT_EQ(counter.load(), kNumTasks);
}

// 2. 壓力與併發驗證：多條執行緒同時瘋狂 Enqueue，驗證內部 Mutex 沒有 Data Race
TEST(ThreadPoolTest, ConcurrentEnqueue) {
  ThreadPool pool(4);
  std::atomic<int> counter{0};
  const int kNumProducers = 10;
  const int kTasksPerProducer = 100;

  auto producer_task = [&pool, &counter, kTasksPerProducer]() {
    for (int i = 0; i < kTasksPerProducer; ++i) {
      pool.Enqueue(
          [&counter]() { counter.fetch_add(1, std::memory_order_relaxed); });
    }
  };

  std::vector<std::thread> producers;
  for (int i = 0; i < kNumProducers; ++i) {
    producers.emplace_back(producer_task);
  }

  for (auto& t : producers) {
    t.join();
  }

  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  EXPECT_EQ(counter.load(), kNumProducers * kTasksPerProducer);
}

// 3. 優雅關機驗證：確保 ThreadPool 被銷毀時，不會因為背景還有任務而 Segfault
TEST(ThreadPoolTest, GracefulShutdown) {
  std::atomic<int> counter{0};
  std::promise<void> first_task_started;
  auto started_future = first_task_started.get_future();
  std::atomic<bool> notified{false};

  {
    ThreadPool pool(2);
    for (int i = 0; i < 10; ++i) {
      pool.Enqueue([&]() {
        // 確保至少有一條 Worker 已經領到任務並開跑
        if (!notified.exchange(true)) {
          // we need a way to identify which thread comes to change the state
          // so, notified.exchange will return the state before change
          // before || after
          //  false ||  true --> first change
          //  true  ||  true --> after the first change
          first_task_started.set_value();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        counter.fetch_add(1, std::memory_order_relaxed);
      });
    }

    // 等第一個任務確實開跑後，才離開作用域觸發解構
    ASSERT_EQ(started_future.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
  }

  EXPECT_GT(counter.load(), 0);
}

// 1. 驗證顯式呼叫 Shutdown() 多次（含解構子觸發的第三次）不會拋出
// std::system_error 或 crash
TEST(ThreadPoolTest, ShutdownIsIdempotent) {
  std::promise<void> task_done_promise;
  auto task_done_future = task_done_promise.get_future();

  {
    ThreadPool pool(2);
    pool.Enqueue([&task_done_promise]() { task_done_promise.set_value(); });

    ASSERT_EQ(task_done_future.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);

    // 連續呼叫兩次 Shutdown，都不應拋出例外
    EXPECT_NO_THROW(pool.Shutdown());
    EXPECT_NO_THROW(pool.Shutdown());
    // 離開作用域時 ~ThreadPool() 會再次呼叫 Shutdown()，作為第三次驗證
  }
}

// 2. 驗證 Shutdown() 確實會 join 等待「已開始執行」的任務跑完才返回
TEST(ThreadPoolTest, ShutdownWaitsForInFlightTask) {
  ThreadPool pool(2);
  std::promise<void> task_started_promise;
  auto task_started_future = task_started_promise.get_future();
  std::atomic<bool> task_finished{false};

  pool.Enqueue([&task_started_promise, &task_finished]() {
    task_started_promise.set_value();
    // 模擬正在進行中的短暫 I/O 或 RPC
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    task_finished.store(true, std::memory_order_release);
  });

  // 確保 Worker 已經拿到任務並開始執行
  ASSERT_EQ(task_started_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);

  // 如果 Shutdown() 漏寫 join()，這裡會立刻返回，導致下一行斷言失敗
  pool.Shutdown();
  EXPECT_TRUE(task_finished.load(std::memory_order_acquire));
}

}  // namespace mini_fs::test