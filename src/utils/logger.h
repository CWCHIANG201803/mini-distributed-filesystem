#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <ctime>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>

class Logger {
 public:
  // 保持與既有呼叫點相容，並升級為 atomic 以確保 TSan 下動態切換零 Data Race
  static inline std::atomic<bool> enable_info{true};
  static inline std::atomic<bool> enable_error{true};
  static inline std::atomic<bool> enable_debug{true};
  static inline std::atomic<bool> enable_warn{true};

  // 設定 Process 層級預設 NodeID（適用多行程部署，如 "Master" / "CS-1"）
  static void SetProcessNodeId(std::string_view node_id) {
    std::lock_guard<std::mutex> lock(GetNodeIdMutex());
    GetProcessNodeIdStorage().assign(node_id);
  }

  static std::string GetEffectiveNodeId() {
    const std::string& tl_node_id = GetThreadLocalNodeId();
    if (!tl_node_id.empty()) {
      return tl_node_id;
    }
    std::lock_guard<std::mutex> lock(GetNodeIdMutex());
    return GetProcessNodeIdStorage();
  }

  // RAII Guard：供 In-Process E2E 測試依執行緒標記 NodeID，支援巢狀作用域
  class ScopedNodeContext {
   public:
    explicit ScopedNodeContext(std::string_view node_id)
        : prev_node_id_(GetThreadLocalNodeId()) {
      GetThreadLocalNodeId().assign(node_id);
    }

    ~ScopedNodeContext() {
      GetThreadLocalNodeId().assign(std::move(prev_node_id_));
    }

    ScopedNodeContext(const ScopedNodeContext&) = delete;
    ScopedNodeContext& operator=(const ScopedNodeContext&) = delete;
    ScopedNodeContext(ScopedNodeContext&&) = delete;
    ScopedNodeContext& operator=(ScopedNodeContext&&) = delete;

   private:
    std::string prev_node_id_;
  };

  // 為 Phase 2 預留的 thread_local Trace ID 讀取介面（Phase 1 預設為空）
  static std::string_view GetCurrentTraceId() {
    return GetThreadLocalTraceId();
  }

  // 取得短編號 Thread ID（T:1, T:2...），零 syscall 開銷且跨 macOS/Linux 一致
  static uint32_t GetThreadId() {
    static std::atomic<uint32_t> next_tid{1};
    thread_local const uint32_t tid =
        next_tid.fetch_add(1, std::memory_order_relaxed);
    return tid;
  }

  // 格式化前綴：[HH:MM:SS.mmm] [NodeID] [T:tid] [trace=<id>] [LEVEL]
  // NodeID 與 trace_id 未設定時自動省略，保持單元測試 Log 簡潔
  static void WritePrefix(std::ostringstream& oss, std::string_view level) {
    const auto now = std::chrono::system_clock::now();
    const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                        now.time_since_epoch()) %
                    1000;
    const std::time_t now_c = std::chrono::system_clock::to_time_t(now);
    std::tm local_tm{};
    localtime_r(&now_c, &local_tm);

    char time_buf[16];
    std::snprintf(time_buf, sizeof(time_buf), "%02d:%02d:%02d.%03lld",
                  local_tm.tm_hour, local_tm.tm_min, local_tm.tm_sec,
                  static_cast<long long>(ms.count()));

    oss << '[' << time_buf << ']';

    const std::string node_id = GetEffectiveNodeId();
    if (!node_id.empty()) {
      oss << " [" << node_id << ']';
    }

    oss << " [T:" << GetThreadId() << ']';

    const std::string_view trace_id = GetCurrentTraceId();
    if (!trace_id.empty()) {
      oss << " [trace=" << trace_id << ']';
    }

    oss << " [" << level << "] ";
  }

  static void FlushLine(std::ostream& os, const std::string& line) {
    std::lock_guard<std::mutex> lock(GetLogMutex());
    os.write(line.data(), static_cast<std::streamsize>(line.size()));
    os.flush();
  }

 protected:
  // Phase 2 的 ScopedTraceContext 可直接透過此介面設定 thread_local trace_id
  static std::string& GetThreadLocalTraceId() {
    thread_local std::string trace_id;
    return trace_id;
  }

 private:
  static std::mutex& GetLogMutex() {
    static auto* mu = new std::mutex();
    return *mu;
  }
  // Immortal Singleton --> avoid static Destruction Order Fiasco
  static std::mutex& GetNodeIdMutex() {
    static auto* mu = new std::mutex();
    return *mu;
  }

  static std::string& GetProcessNodeIdStorage() {
    static auto* node_id = new std::string();
    return *node_id;
  }

  static std::string& GetThreadLocalNodeId() {
    thread_local std::string node_id;
    return node_id;
  }
};

// 內部共用實作巨集：先在鎖外組裝完整字串，再單次原子輸出
#define MINI_GFS_LOG_IMPL(enabled_flag, level_str, msg)   \
  do {                                                    \
    if ((enabled_flag).load(std::memory_order_relaxed)) { \
      std::ostringstream mini_gfs_oss_;                   \
      Logger::WritePrefix(mini_gfs_oss_, (level_str));    \
      mini_gfs_oss_ << msg << '\n';                       \
      Logger::FlushLine(std::cerr, mini_gfs_oss_.str());  \
    }                                                     \
  } while (0)

#define LOG_INFO(msg) MINI_GFS_LOG_IMPL(Logger::enable_info, "INFO", msg)
#define LOG_ERROR(msg) MINI_GFS_LOG_IMPL(Logger::enable_error, "ERROR", msg)
#define LOG_DEBUG(msg) MINI_GFS_LOG_IMPL(Logger::enable_debug, "DEBUG", msg)
#define LOG_WARN(msg) MINI_GFS_LOG_IMPL(Logger::enable_warn, "WARN", msg)