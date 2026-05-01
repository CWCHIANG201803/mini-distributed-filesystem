#ifndef GFS_LITE_LOCAL_FILE_SYSTEM_H_
#define GFS_LITE_LOCAL_FILE_SYSTEM_H_

#include <filesystem>

#include "file_system.h"

namespace fs = std::filesystem;

class LocalFileSystem : public IFileSystem {
 public:
  bool WriteFile(const std::string& path, int offset,
                 const std::string& data) override;
  bool CopyFile(const fs::path& src, const fs::path& dest);
  bool CreateNewFile(const fs::path& src, const fs::path& dest);
  bool ReadChunkData(const std::string& chunk_handle, int offset, int length,
                     std::string& out_data) override;
};

#endif  // GFS_LITE_LOCAL_FILE_SYSTEM_H_