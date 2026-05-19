#pragma once
#include <iostream>
#include <mutex>  // 💡 引入互斥鎖

class Logger {
 public:
  // C++17 inline static 支援，依然保持純 Header-only，免去定義在 .cpp 的麻煩
  static inline bool enable_info = true;
  static inline bool enable_error = true;
  static inline bool enable_debug = true;
  static inline bool enable_warn = true;

  // 💡 建立一個全域共用的互斥鎖，用來保護標準輸出串流 (stdout / stderr)
  static inline std::mutex log_mutex;
};

// Macro Wrapper for INFO
#define LOG_INFO(msg)                                      \
  do {                                                     \
    if (Logger::enable_info) {                             \
      std::lock_guard<std::mutex> lock(Logger::log_mutex); \
      std::cout << "[INFO] " << msg << std::endl;          \
    }                                                      \
  } while (0)

// Macro Wrapper for ERROR
#define LOG_ERROR(msg)                                     \
  do {                                                     \
    if (Logger::enable_error) {                            \
      std::lock_guard<std::mutex> lock(Logger::log_mutex); \
      std::cerr << "[ERROR] " << msg << std::endl;         \
    }                                                      \
  } while (0)

// Macro Wrapper for DEBUG
#define LOG_DEBUG(msg)                                     \
  do {                                                     \
    if (Logger::enable_debug) {                            \
      std::lock_guard<std::mutex> lock(Logger::log_mutex); \
      std::cout << "[DEBUG] " << msg << std::endl;         \
    }                                                      \
  } while (0)

// Macro Wrapper for WARN
#define LOG_WARN(msg)                                      \
  do {                                                     \
    if (Logger::enable_warn) {                             \
      std::lock_guard<std::mutex> lock(Logger::log_mutex); \
      std::cout << "[WARN] " << msg << std::endl;          \
    }                                                      \
  } while (0)
