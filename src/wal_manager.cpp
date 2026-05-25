#include "wal_manager.h"

#include <crc32c/crc32c.h>

#include <filesystem>

#include "utils/constants.h"
#include "utils/logger.h"

namespace fs = std::filesystem;
using namespace mini_fs;

WALManager::WALManager(const std::string& log_file_path)
    : log_file_(EnsureDirAndReturnPath(log_file_path),
                std::ios::app | std::ios::binary),
      log_file_path_(log_file_path) {
  if (!log_file_.is_open()) {
    LOG_ERROR("[WALManager] The file " << log_file_path_
                                       << " is not opened successfully");
    return;
  }

  LOG_INFO("[WALManager] The file " << log_file_path_
                                    << " has been opened successfully");
}

// 將一筆操作紀錄 Append 到硬碟，並確保 Flush 落盤
bool WALManager::AppendLog(const WriteAheadLogRecord& record) {
  // check the input is valid first!
  if (record.sequence_number() < 0 ||
      record.action() != WriteAheadLogRecord::ACTION_CREATE_FILE ||
      record.file_name().empty()) {
    LOG_ERROR("[WALManager] The input is not valid! ");
    return false;
  }

  std::string serialized_data;
  record.SerializeToString(&serialized_data);

  uint32_t length = serialized_data.size();
  uint64_t current_lsn = next_lsn_++;
  uint32_t checksum = crc32c::Crc32c(serialized_data);

  log_file_.write(reinterpret_cast<const char*>(&WAL_MAGIC), sizeof(WAL_MAGIC));
  log_file_.write(reinterpret_cast<const char*>(&length), sizeof(length));
  log_file_.write(reinterpret_cast<char*>(&current_lsn), 8);
  log_file_.write(serialized_data.data(), length);
  log_file_.write(reinterpret_cast<char*>(&checksum), 4);

  log_file_.flush();

  return log_file_.good();
}

// 系統重啟時呼叫，從頭讀取並解析出所有的 Log
std::vector<WriteAheadLogRecord> WALManager::ReplayLogs() {
  // locally declare a std::ifstream for the recovering task.
  std::ifstream file(log_file_path_,
                     std::ios::in | std::ios::out | std::ios::binary);

  std::vector<WriteAheadLogRecord> result;
  if (!file.is_open()) {
    LOG_ERROR(
        "[WALManager] Unable to open file for writing: " << log_file_path_);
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
      LOG_ERROR("[WALManager] Failed to read length");
      break;
    }

    uint64_t lsn;
    if (!file.read(reinterpret_cast<char*>(&lsn), sizeof(lsn))) {
      LOG_ERROR("[WALManager] Failed to read LSN");
      break;
    }

    // Read the payload according to length and restore it
    std::string buffer(length, '\0');
    if (!file.read(&buffer[0], length)) {
      LOG_ERROR("[WALManager] Failed to read data");
      break;
    }

    uint32_t check_sum;
    if (!file.read(reinterpret_cast<char*>(&check_sum), sizeof(check_sum))) {
      LOG_ERROR("[WALManager] Failed to read checksum");
      break;
    }

    WriteAheadLogRecord record;
    record.ParseFromString(buffer);
    result.push_back(record);
  }
  return result;
}