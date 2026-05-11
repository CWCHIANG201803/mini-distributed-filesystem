#ifndef GFS_WAL_MANAGER_H_
#define GFS_WAL_MANAGER_H_

#include <fstream>
#include <string>
#include <vector>

#include "iwal_manager.h"
#include "wal_record.pb.h"  // 你剛剛定義的 Protobuf

namespace mini_fs {

class WALManager : public IWALManager {
 public:
  // 建構子傳入 log 檔案的存放路徑 (例如: "/tmp/gfs_master/master_wal.log")
  explicit WALManager(const std::string& log_file_path);
  ~WALManager() = default;

  // 將一筆操作紀錄 Append 到硬碟，並確保 Flush 落盤
  bool AppendLog(const mini_fs::WALRecord& record) override;

  // 系統重啟時呼叫，從頭讀取並解析出所有的 Log
  std::vector<mini_fs::WALRecord> ReplayLogs() override;

 private:
  std::string log_file_path_;
  // 💡 提示：你可能需要小心管理 fstream 的開啟模式 (ios::app, ios::in,
  // ios::binary)
  std::ofstream log_file_;
  uint64_t next_lsn_ = 0;
  static std::string EnsureDirAndReturnPath(const std::string& path) {
    std::filesystem::path p(path);
    if (p.has_parent_path()) {
      std::filesystem::create_directories(p.parent_path());
    }
    return path;
  }
};

}  // namespace mini_fs

#endif  // GFS_WAL_MANAGER_H_