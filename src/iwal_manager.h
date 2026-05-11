#ifndef GFS_LITE_IWALManager_H_
#define GFS_LITE_IWALManager_H_

#include <vector>

#include "wal_record.pb.h"  // 你剛剛定義的 Protobuf

class IWALManager {
 public:
  virtual ~IWALManager() = default;
  // 將一筆操作紀錄 Append 到硬碟，並確保 Flush 落盤
  virtual bool AppendLog(const mini_fs::WALRecord& record) = 0;

  // 系統重啟時呼叫，從頭讀取並解析出所有的 Log
  virtual std::vector<mini_fs::WALRecord> ReplayLogs() = 0;
};

#endif