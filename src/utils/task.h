#ifndef MINI_FS_TASK_H_
#define MINI_FS_TASK_H_

#include <coroutine>
#include <exception>

namespace mini_fs {

// 一個輕量級的純 C++20 協程回傳型別
struct Task {
  struct promise_type {
    Task get_return_object() {
      return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
    }
    // 協程一被呼叫就立刻執行，直到遇到第一個 co_await 才掛起
    std::suspend_never initial_suspend() { return {}; }
    // 協程結束後不要卡住，直接銷毀狀態機
    std::suspend_never final_suspend() noexcept { return {}; }
    void return_void() {}
    void unhandled_exception() {
      std::terminate();
    }  // 發生未捕捉的例外直接終止
  };

  std::coroutine_handle<promise_type> coro_;

  explicit Task(std::coroutine_handle<promise_type> h) : coro_(h) {}
  ~Task() {
    // 因為 final_suspend 是 suspend_never，這裡不需要手動 destroy()
  }
};

}  // namespace mini_fs
#endif