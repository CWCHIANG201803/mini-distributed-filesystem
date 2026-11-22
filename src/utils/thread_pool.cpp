#include "thread_pool.h"

namespace mini_fs {

ThreadPool::ThreadPool(size_t num_threads) {
  for (size_t i = 0; i < num_threads; ++i) {
    workers_.emplace_back([this](std::stop_token stoken) {
      while (!stoken.stop_requested()) {
        std::function<void()> task;

        {
          std::unique_lock<std::mutex> lock(queue_mutex_);
          // 結合 stop_token 與 lambda 條件，避免 Spurious Wakeup
          bool wait_success =
              condition_.wait(lock, stoken, [this] { return !tasks_.empty(); });

          // 如果收到 stop_token 的中斷訊號且佇列為空，wait 會回傳 false
          if (!wait_success) {
            return;
          }

          task = std::move(tasks_.front());
          tasks_.pop();
        }

        // 離開 Critical Section 後才執行 Task，避免卡死其他 Worker
        if (task) {
          task();
        }
      }
    });
  }
}

ThreadPool::~ThreadPool() { Shutdown(); }

void ThreadPool::Enqueue(std::function<void()> task) {
  {
    std::lock_guard<std::mutex> lock(queue_mutex_);

    if (is_shutdown_) return;
    tasks_.push(std::move(task));
  }
  condition_.notify_one();
}

void ThreadPool::Shutdown() {
  {
    std::lock_guard<std::mutex> lock(queue_mutex_);
    is_shutdown_ = true;
  }
  for (auto& worker : workers_) {
    worker.request_stop();
  }
  // 喚醒所有正在 wait 的 Worker，讓它們收到中斷訊號並退出
  condition_.notify_all();

  // 2. 確保所有 Worker 都已真正結束才返回
  for (auto& worker : workers_) {
    if (worker.joinable()) {
      worker.join();
    }
  }
}
}  // namespace mini_fs