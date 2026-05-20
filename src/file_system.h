#pragma once
#include <string>

namespace mini_fs {

// abstraction interface
class IFileSystem {
 public:
  virtual ~IFileSystem() = default;
  virtual bool WriteFile(const std::string& path, int offset,
                         const std::string& data) = 0;
};
}