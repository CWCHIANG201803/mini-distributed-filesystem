#pragma once

#include <chrono>
#include <string>
#include <vector>

namespace mini_fs {
struct LeaseInfo {
  std::string primary;
  std::vector<std::string> secondaries;
  std::chrono::steady_clock::time_point expiration_time;
};
}  // namespace mini_fs