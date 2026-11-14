#pragma once
#include <filesystem>

#include "file_system.h"

namespace mini_fs {
class LocalFileSystem : public IFileSystem {
 public:
  explicit LocalFileSystem(
      const std::string& base_path = "/tmp/mini_fs_chunks");
  bool WriteFile(const std::string& chunk_handle, int offset,
                 const std::string& data) override;
  bool ReadChunkData(const std::string& chunk_handle, int offset, int length,
                     std::string& out_data) override;
  bool DeleteChunk(const std::string& chunk_handle) override;
  [[nodiscard]] bool CloneChunk(const std::string& src_handle,
                                const std::string& dest_handle) override;
  bool CopyFile(const std::filesystem::path& src,
                const std::filesystem::path& des);
  bool CreateNewFile(const std::filesystem::path& src,
                     const std::filesystem::path& des);

 private:
  std::string base_path_;
  // Helper: convert the chunk Handle to absolute path
  std::string GetFullPath(const std::string& chunk_handle) const;
};
}  // namespace mini_fs
