#pragma once
#include "file_system.h"

namespace mini_fs {
class LocalFileSystem : public IFileSystem {
 public:
  bool WriteFile(const std::string& path, int offset,
                 const std::string& data) override;
};
}  // namespace mini_fs
