#ifndef MINI_FS_THREAD_POOL_H_
#define MINI_FS_THREAD_POOL_H_

#include <condition_variable>
#include <functional>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>

namespace mini_fs {

class ThreadPool {
 public:
  explicit ThreadPool(size_t num_threads);

  // 讓解構子處理優雅關閉
  ~ThreadPool();

  void Enqueue(std::function<void()> task);

  void Shutdown();

 private:
  bool is_shutdown_ = false;
  std::queue<std::function<void()>> tasks_;
  std::mutex queue_mutex_;

  // 必須使用 _any 才能支援 std::stop_token
  std::condition_variable_any condition_;
  std::vector<std::jthread> workers_;
};

}  // namespace mini_fs

#endif