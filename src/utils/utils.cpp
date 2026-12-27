#include "utils.h"

#include <boost/uuid/uuid.hpp>
#include <boost/uuid/uuid_generators.hpp>
#include <boost/uuid/uuid_io.hpp>

namespace mini_fs::utils {

std::string GenerateDataID() {
  static boost::uuids::random_generator gen;
  return boost::uuids::to_string(gen());
}

uint64_t GetCurrentEpochSeconds() {
  auto now = std::chrono::system_clock::now();
  auto duration = now.time_since_epoch();
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::seconds>(duration).count());
}

std::chrono::seconds UpdateSleepDuration(uint64_t next_expiry,
                                         uint64_t default_duration) {
  std::chrono::seconds sleep_duration(default_duration);  // 預設最多睡 5 秒
  if (next_expiry > 0) {
    uint64_t now = mini_fs::utils::GetCurrentEpochSeconds();
    if (next_expiry > now) {
      uint64_t time_to_wait = next_expiry - now;
      sleep_duration = std::chrono::seconds(
          std::min(time_to_wait, (uint64_t)(default_duration)));
    } else {
      sleep_duration = std::chrono::seconds(0);
    }
  }
  return sleep_duration;
}

size_t GetIndexAtRandom(int counts) {
  if (counts <= 0) return 0;
  std::random_device rd;
  std::mt19937 gen(rd());
  std::uniform_int_distribution<size_t> dist(0, counts - 1);
  return dist(gen);
}

}  // namespace mini_fs::utils