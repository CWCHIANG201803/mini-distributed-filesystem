#ifndef MINI_FS_COROUTINE_TIMER_QUEUE_H_
#define MINI_FS_COROUTINE_TIMER_QUEUE_H_

#include <chrono>
#include <coroutine>
#include <functional>
#include <mutex>
#include <queue>
#include <vector>

namespace mini_fs {

using TimePoint = std::chrono::steady_clock::time_point;

struct TimerEntry {
  TimePoint expire_time;
  std::coroutine_handle<> handle;

  bool operator>(const TimerEntry& other) const {
    return expire_time > other.expire_time;
  }
};

class CoroutineTimerQueue {
 public:
  void Push(TimePoint tp, std::coroutine_handle<> h);
  void WakeUpExpired(TimePoint current_time);
  bool IsEmpty() const;

 private:
  std::priority_queue<TimerEntry, std::vector<TimerEntry>,
                      std::greater<TimerEntry>>
      queue_;
  mutable std::mutex mtx_;
};

// TimerAwaiter 非常輕量，作為編譯器展開協程的元件，
// 建議維持 Header-only 並使用 inline 修飾輔助函式。
struct TimerAwaiter {
  TimePoint expire_time;
  CoroutineTimerQueue* queue;
  std::function<TimePoint()> time_provider;

  bool await_ready() const noexcept { return time_provider() >= expire_time; }

  void await_suspend(std::coroutine_handle<> handle) noexcept {
    queue->Push(expire_time, handle);
  }

  void await_resume() const noexcept {}
};

inline TimerAwaiter WaitUntil(TimePoint target_time, CoroutineTimerQueue* q,
                              std::function<TimePoint()> provider) {
  return TimerAwaiter{target_time, q, provider};
}

}  // namespace mini_fs
#endif