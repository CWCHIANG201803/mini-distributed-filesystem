#pragma once
#include <chrono>
#include <string>

namespace mini_fs {
namespace utils {

// 專門產生資料流水號的工具
std::string GenerateDataID();
uint64_t GetCurrentEpochSeconds();
std::chrono::seconds UpdateSleepDuration(uint64_t next_expiry,
                                         uint64_t default_duration = 5);
}  // namespace utils
}  // namespace mini_fs
