#include "wal_manager.h"

using namespace mini_fs;

WALManager::WALManager(const std::string& log_file_path)
    : log_file_path_(log_file_path) {}
WALManager::~WALManager() {}

// 將一筆操作紀錄 Append 到硬碟，並確保 Flush 落盤
bool WALManager::AppendLog(const WriteAheadLogRecord& record) { return false; }

// 系統重啟時呼叫，從頭讀取並解析出所有的 Log
std::vector<WriteAheadLogRecord> WALManager::ReplayLogs() { return {}; }