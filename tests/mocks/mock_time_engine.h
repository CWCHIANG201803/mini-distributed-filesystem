#pragma once
#include <functional>

#include "master/coroutine_timer_queue.h"

namespace mini_fs {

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
}  // namespace mini_fs