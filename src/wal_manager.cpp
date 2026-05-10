#include "wal_manager.h"

#include <crc32c/crc32c.h>

#include <filesystem>

#include "common/constants.h"
#include "logger.h"
namespace fs = std::filesystem;

mini_fs::WALManager::WALManager(const std::string& log_file_path)
    : log_file_(EnsureDirAndReturnPath(log_file_path),
                std::ios::app | std::ios::binary) {
  // check if the parent directory exists. If not create one

  if (!log_file_.is_open()) {
    LOG_ERROR("The file " << log_file_path_ << " is not opened successfully");
    return;
  }

  LOG_ERROR("The file " << log_file_path_ << " has been opened successfully");
}

// 將一筆操作紀錄 Append 到硬碟，並確保 Flush 落盤
bool mini_fs::WALManager::AppendLog(const mini_fs::WALRecord& record) {
  // check the input is valid first!
  if (record.sequence_number() < 0 ||
      record.action() != mini_fs::WALRecord::ACTION_CREATE_FILE ||
      record.file_name().empty()) {
    LOG_ERROR("The input is not valid! ");
    return false;
  }

  std::string serialized_data;
  record.SerializeToString(&serialized_data);

  uint32_t length = serialized_data.size();
  uint32_t size = record.ByteSizeLong();
  uint64_t current_lsn = next_lsn_++;
  uint32_t checksum = crc32c::Crc32c(serialized_data);

  log_file_.write(reinterpret_cast<const char*>(&WAL_MAGIC), 4);
  log_file_.write(reinterpret_cast<const char*>(&size), sizeof(size));
  log_file_.write(reinterpret_cast<char*>(&current_lsn), 8);
  log_file_.write(serialized_data.data(), length);
  log_file_.write(reinterpret_cast<char*>(&checksum), 4);

  log_file_.flush();

  return log_file_.good();
}

// 系統重啟時呼叫，從頭讀取並解析出所有的 Log
std::vector<mini_fs::WALRecord> mini_fs::WALManager::ReplayLogs() {
  // locally declare a std::ifstream for the recovering task.
  std::ifstream file(log_file_path_,
                     std::ios::in | std::ios::out | std::ios::binary);

  if (!file.is_open()) {
    LOG_ERROR("Unable to open file for writing: " << log_file_path_);
    return {};
  }

  uint32_t size;
  // 1. 試著讀取 4 bytes，如果讀不到代表檔案結束 (EOF)
  if (!file.read(reinterpret_cast<char*>(&size), sizeof(size))) {
    return {};
  }

  // 2. 準備一個夠大的字串/Buffer，讀取真正的 protobuf 資料
  std::string buffer(size, '\0');
  file.read(&buffer[0], size);

  // 🛡️ 防禦 2：如果甚麼都沒讀到 (例如剛好在 EOF)
  if (file.gcount() == 0 && size > 0) {
    return {};
  }

  if (file.bad()) {
    LOG_ERROR("Error occurred while reading data from " << log_file_path_);
    return {};
  }

  WALRecord record;
  record.ParseFromString(buffer);

  return {};
}