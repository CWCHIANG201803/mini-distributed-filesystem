#include "coroutine_timer_queue.h"

namespace mini_fs {

void CoroutineTimerQueue::Push(TimePoint tp, std::coroutine_handle<> h) {
  std::lock_guard<std::mutex> lock(mtx_);
  queue_.push({tp, h});
}

void CoroutineTimerQueue::WakeUpExpired(TimePoint current_time) {
  std::vector<std::coroutine_handle<>> ready_handles;

  {
    std::lock_guard<std::mutex> lock(mtx_);
    while (!queue_.empty() && queue_.top().expire_time <= current_time) {
      ready_handles.push_back(queue_.top().handle);
      queue_.pop();
    }
  }

  for (auto& handle : ready_handles) {
    if (handle && !handle.done()) {
      handle.resume();
    }
  }
}

bool CoroutineTimerQueue::IsEmpty() const {
  std::lock_guard<std::mutex> lock(mtx_);
  return queue_.empty();
}

}  // namespace mini_fs