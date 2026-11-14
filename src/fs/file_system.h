#pragma once
#include <string>

namespace mini_fs {

// abstraction interface
class IFileSystem {
 public:
  virtual ~IFileSystem() = default;
  virtual bool WriteFile(const std::string& chunk_handle, int offset,
                         const std::string& data) = 0;
  virtual bool ReadChunkData(const std::string& chunk_handle, int offset,
                             int length, std::string& out_data) = 0;
  virtual bool DeleteChunk(const std::string& chunk_handle) = 0;
  [[nodiscard]] virtual bool CloneChunk(const std::string& original_handle,
                                        const std::string& new_handle) = 0;
};
}  // namespace mini_fs