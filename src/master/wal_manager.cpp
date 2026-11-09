#include "wal_manager.h"

#include <crc32c/crc32c.h>

#include <filesystem>

#include "utils/constants.h"
#include "utils/logger.h"

/*
================================================================================
DEVELOPER NOTE: WRITE-AHEAD LOG (WAL) BINARY SERIALIZATION DESIGN
================================================================================

1. DESIGN RATIONALE: WHY BINARY BLOCK I/O INSTEAD OF TEXT-BASED (JSON/CSV)?
--------------------------------------------------------------------------------
This module implements a structured binary append-only log for the Write-Ahead
Logging (WAL) mechanism. Text-based formats (e.g., JSON) were explicitly
rejected due to the following engineering trade-offs:

- Zero CPU Overhead (No Formatting Tax):
  By utilizing `reinterpret_cast<const char*>`, we bypass the costly string
  tokenization, memory allocation, and formatting operations required by text
  parsers. Metadata points (such as LSN and payload length) are flushed directly
  from RAM to disk as raw byte streams with zero type conversion开销.

- Storage Efficiency (Fixed-Size Optimization):
  Primitive types are stored in their native machine representations (e.g.,
  always exactly 8 bytes for a uint64_t LSN). Text format spaces scale with the
  magnitude of numbers (e.g., "18446744073709551615" takes 20 bytes in ASCII),
  whereas binary blocks guarantee predictable, minimal disk footprints.

- Low Recovery RTO (Fast Crash Replay):
  The file layout follows a strict [Header + Payload + Checksum] contract:
  [ MAGIC (4B) | LENGTH (4B) | LSN (8B) | PROTOBUF DATA (动Length) | CHECKSUM
(4B) ] During system recovery (Replay Log), the Master node can read fixed-size
offsets to immediately determine memory allocation boundaries without parsing
variable- length delimiters, accelerating the crash recovery sequence
significantly.


2. FUTURE MAINTENANCE & DEBUGGING PLAYBOOK
--------------------------------------------------------------------------------
Because raw binary files appear as unreadable data ("garbage characters") in
standard text editors (like vim, nano, or cat), maintainers must use the
following low-level diagnostic protocols for inspection and debugging:

Method A: Hex Dump Inspection (CLI Quick Check)
  Use the standard Linux `hexdump` utility with canonical hex+ASCII display (-C)
  to verify file integrity, magic numbers, and boundary offsets.

  Command:
    $ hexdump -C master_wal.log | head -n 20

  What to Look For:
    - Ensure the first few bytes perfectly match the hex representation of
WAL_MAGIC.
    - Check the far-right ASCII panel to spot plain-text fragments (e.g., file
paths or string fields inside the Protobuf payload) to orient your file offset
analysis.

Method B: Visual Hex Editing (VS Code Integration)
  For active development, install the "Hex Editor" extension in VS Code. Open up
  the `.log` file and trigger "Toggle Hex Editor". This provides a clean
interface to trace fields block-by-block and manually validate length or
checksum alignments.

Method C: Dedicated Inspection Tooling (The Production Approach)
  As the log scales, manual hex tracking becomes error-prone. A standalone tool,
  `wal_dump`, should be maintained within the project's utility binaries.
  The utility should stream-read the log using the WAL manager's reverse parsing
  logic, validate the CRC32 checksums, and dump the state machine transitions
into human-readable JSON via stdout for deep log auditing.
================================================================================
*/

namespace mini_fs {
namespace fs = std::filesystem;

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
bool WALManager::AppendLog(const WALRecord& record) {
  // 修正 1: 放行所有已知的合法 Action (排除 UNKNOWN)
  if (record.action() == WALRecord::ACTION_UNKNOWN) {
    LOG_ERROR("[WALManager] The input is not valid: Unknown Action!");
    return false;
  }

  // 修正 2: 無論是哪種 Action (建立、刪除、快照)，我們都借用 file_name
  // 作為主路徑
  if (record.file_name().empty()) {
    LOG_ERROR("[WALManager] The input is not valid: file_name is empty!");
    return false;
  }

  // Snapshot 專屬防呆：目標路徑也不能是空的
  if (record.action() == WALRecord::ACTION_CREATE_SNAPSHOT &&
      record.target_path().empty()) {
    LOG_ERROR(
        "[WALManager] The input is not valid: target_path is empty for "
        "Snapshot!");
    return false;
  }

  std::string serialized_data;
  if (!record.SerializeToString(&serialized_data)) {
    return false;
  }

  uint32_t length = serialized_data.size();
  uint64_t current_lsn = next_lsn_++;
  uint32_t checksum = crc32c::Crc32c(serialized_data);

  log_file_.write(
      reinterpret_cast<const char*>(&mini_fs::constants::walmgr::WAL_MAGIC),
      sizeof(mini_fs::constants::walmgr::WAL_MAGIC));
  log_file_.write(reinterpret_cast<const char*>(&length), sizeof(length));
  log_file_.write(reinterpret_cast<char*>(&current_lsn), 8);
  log_file_.write(serialized_data.data(), length);
  log_file_.write(reinterpret_cast<char*>(&checksum), 4);

  log_file_.flush();

  return log_file_.good();
}

// 系統重啟時呼叫，從頭讀取並解析出所有的 Log
std::vector<WALRecord> WALManager::ReplayLogs() {
  // locally declare a std::ifstream for the recovering task.
  std::ifstream file(log_file_path_,
                     std::ios::in | std::ios::out | std::ios::binary);

  std::vector<WALRecord> result;
  if (!file.is_open()) {
    LOG_ERROR(
        "[WALManager] Unable to open file for writing: " << log_file_path_);
    return result;
  }

  // Instead of using file.EOF(), check if the read magic number is correct
  // Why uint64_t? For safety of serialization
  uint64_t magic;
  while (file.read(reinterpret_cast<char*>(&magic), sizeof(magic))) {
    if (magic != mini_fs::constants::walmgr::WAL_MAGIC) {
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

    WALRecord record;
    if (!record.ParseFromString(buffer)) {
      return {};
    }
    result.push_back(record);
  }
  return result;
}
}  // namespace mini_fs