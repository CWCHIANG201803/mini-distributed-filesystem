#ifndef GFS_LITE_FILE_SYSTEM_H_
#define GFS_LITE_FILE_SYSTEM_H_

#include <string>

// Abstraction interface for file system operations.
class IFileSystem {
 public:
  virtual ~IFileSystem() = default;
  virtual bool WriteFile(const std::string& path, int offset,
                         const std::string& data) = 0;
};

#endif  // GFS_LITE_FILE_SYSTEM_H_