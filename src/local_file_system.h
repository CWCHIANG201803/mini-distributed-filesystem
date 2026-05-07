#ifndef GFS_LITE_LOCAL_FILE_SYSTEM_H_
#define GFS_LITE_LOCAL_FILE_SYSTEM_H_

#include <filesystem>

#include "file_system.h"

namespace fs = std::filesystem;

class LocalFileSystem : public IFileSystem {
 public:
  explicit LocalFileSystem(const std::string& base_path = "/tmp/gfs_chunks");
  bool WriteFile(const std::string& chunk_handle, int offset,
                 const std::string& data) override;
  bool CopyFile(const fs::path& src, const fs::path& dest);
  bool CreateNewFile(const fs::path& src, const fs::path& dest);
  bool ReadChunkData(const std::string& chunk_handle, int offset, int length,
                     std::string& out_data) override;

 private:
  std::string base_path_;
  // 輔助函數：幫我們把 Handle 轉成絕對路徑
  std::string GetFullPath(const std::string& chunk_handle) const {
    return base_path_ + "/" + chunk_handle;
  }
};

#endif  // GFS_LITE_LOCAL_FILE_SYSTEM_H_