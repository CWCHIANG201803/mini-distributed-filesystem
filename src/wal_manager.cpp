#include "wal_manager.h"

#include <crc32c/crc32c.h>

#include <filesystem>

#include "common/constants.h"
#include "logger.h"
namespace fs = std::filesystem;

mini_fs::WALManager::WALManager(const std::string& log_file_path)
    : log_file_(EnsureDirAndReturnPath(log_file_path),
                std::ios::app | std::ios::binary),
      log_file_path_(log_file_path) {
  // check if the parent directory exists. If not create one

  if (!log_file_.is_open()) {
    LOG_ERROR("The file " << log_file_path_ << " is not opened successfully");
    return;
  }

  LOG_INFO("The file " << log_file_path_ << " has been opened successfully");
}

// Append a single operation record to disk and ensure it is flushed to disk
bool mini_fs::WALManager::AppendLog(const mini_fs::WALRecord& record) {
  // Check if the input is valid first
  if (record.sequence_number() < 0 ||
      record.action() != mini_fs::WALRecord::ACTION_CREATE_FILE ||
      record.file_name().empty()) {
    LOG_ERROR("The input is invalid!");
    return false;
  }

  std::string serialized_data;
  record.SerializeToString(&serialized_data);

  uint32_t length = serialized_data.size();
  uint64_t current_lsn = next_lsn_++;
  uint32_t check_sum = crc32c::Crc32c(serialized_data);

  log_file_.write(reinterpret_cast<const char*>(&WAL_MAGIC), sizeof(WAL_MAGIC));
  log_file_.write(reinterpret_cast<const char*>(&length), sizeof(length));
  log_file_.write(reinterpret_cast<char*>(&current_lsn), 8);
  log_file_.write(serialized_data.data(), length);
  log_file_.write(reinterpret_cast<char*>(&check_sum), 4);

  log_file_.flush();

  return log_file_.good();
}

// Called during system restart, read and parse all logs from the beginning
std::vector<mini_fs::WALRecord> mini_fs::WALManager::ReplayLogs() {
  // Locally declare an std::ifstream for the recovery task
  std::ifstream file(log_file_path_, std::ios::in | std::ios::binary);

  std::vector<mini_fs::WALRecord> result;
  if (!file.is_open()) {
    LOG_ERROR("Unable to open file for reading: " << log_file_path_);
    return result;
  }

  // Instead of using file.EOF(), check if the read magic number is correct
  // Why uint64_t? For safety of serialization
  uint64_t magic;
  while (file.read(reinterpret_cast<char*>(&magic), sizeof(magic))) {
    if (magic != WAL_MAGIC) {
      break;
    }
    uint32_t length;  // Data size
    if (!file.read(reinterpret_cast<char*>(&length), sizeof(length))) {
      LOG_ERROR("Failed to read length");
      break;
    }

    uint64_t lsn;
    if (!file.read(reinterpret_cast<char*>(&lsn), sizeof(lsn))) {
      LOG_ERROR("Failed to read LSN");
      break;
    }

    // Read the payload according to length and restore it
    std::string buffer(length, '\0');
    if (!file.read(&buffer[0], length)) {
      LOG_ERROR("Failed to read data");
      break;
    }

    uint32_t check_sum;
    if (!file.read(reinterpret_cast<char*>(&check_sum), sizeof(check_sum))) {
      LOG_ERROR("Failed to read checksum");
      break;
    }

    mini_fs::WALRecord record;
    record.ParseFromString(buffer);
    result.push_back(record);
  }

  return result;
}