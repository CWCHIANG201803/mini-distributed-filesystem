#include "local_file_system.h"

#include <atomic>
#include <fstream>

#include "utils/logger.h"

#if defined(__APPLE__)
#include <sys/clonefile.h>
#elif defined(__linux__)
#include <fcntl.h>
#include <linux/fs.h>
#include <sys/ioctl.h>
#include <unistd.h>
#endif

namespace mini_fs {
namespace fs = std::filesystem;

LocalFileSystem::LocalFileSystem(const std::string& base_path)
    : base_path_(base_path) {
  std::error_code ec;
  if (!std::filesystem::exists(base_path_, ec)) {
    std::filesystem::create_directories(base_path_, ec);
    if (ec) {
      LOG_ERROR("Failed to create base path: " << ec.message());
    }
  }
}

bool LocalFileSystem::CreateNewFile(const fs::path& src, const fs::path& des) {
  LOG_INFO("Create a new file " << src.filename() << " in the directory "
                                << des.parent_path());
  std::ofstream createFile(des, std::ios::out | std::ios::binary);
  if (!createFile) {
    LOG_ERROR("Unable to create the file " << des);
    return false;
  }
  return true;
}  // namespace std::filesystem

bool LocalFileSystem::CopyFile(const fs::path& src, const fs::path& dest) {
  std::error_code ec;
  if (!fs::exists(src, ec)) {
    LOG_ERROR("The source path " << src << " does not exist!");
    return false;
  }

  if (!fs::exists(dest.parent_path(), ec)) {
    LOG_INFO("The destination directory " << dest.parent_path()
                                          << " does not exist!");
    if (!fs::create_directories(dest.parent_path(), ec)) {
      LOG_INFO("Unable to create the directory " << dest.parent_path());
      return false;
    }
  }

  fs::copy_file(src, dest, fs::copy_options::skip_existing, ec);
  if (ec) {
    LOG_ERROR("Failed to copy file: " << ec.message());
    return false;
  }

  return true;
}

bool LocalFileSystem::WriteFile(const std::string& chunk_handle, int offset,
                                const std::string& data) {
  // Path should be a complete storage path, e.g.,
  // "/tmp/mini_fs_chunks/chunk-1001".
  std::string path = GetFullPath(chunk_handle);
  fs::path dest = fs::path(path);
  fs::path parent_dir = dest.parent_path();

  std::error_code ec;  // 🛡️ 準備好護身符
  // 1. Safely create the directory.
  if (!fs::exists(parent_dir, ec)) {
    if (!fs::create_directories(parent_dir, ec)) {
      LOG_ERROR("Unable to create the directory "
                << parent_dir << ", reason: " << ec.message());
      return false;
    }
  }

  // 2. If the file does not exist, create an empty file.
  if (!fs::exists(dest, ec)) {
    LOG_INFO("Create a new file " << dest.filename() << " in the directory "
                                  << parent_dir);
    std::ofstream create_file(dest, std::ios::out | std::ios::binary);
    if (!create_file) {
      LOG_ERROR("Unable to create the file " << dest);
      return false;
    }
    create_file.close();  // Close the empty file so fstream can open it.
  }

  // 3. Open the file, seek to offset, and write the data from network.
  std::fstream file(dest, std::ios::in | std::ios::out | std::ios::binary);
  if (!file.is_open()) {
    LOG_ERROR("Unable to open file for writing: " << dest);
    return false;
  }

  file.seekp(offset, std::ios::beg);
  file.write(data.data(), data.size());

  if (!file.good()) {
    LOG_ERROR("Error occurred while writing data to " << dest);
    return false;
  }

  LOG_INFO("Successfully wrote " << data.size() << " bytes to "
                                 << dest.filename() << " at offset " << offset);
  return true;
}

bool LocalFileSystem::ReadChunkData(const std::string& chunk_handle, int offset,
                                    int length, std::string& out_data) {
  std::error_code ec;
  std::string path = GetFullPath(chunk_handle);
  if (!fs::exists(path, ec)) {
    LOG_ERROR("the chunk handle " << chunk_handle << "does not exist!");
    return false;
  }

  std::ifstream file(path, std::ios::in | std::ios::binary);
  if (!file.is_open()) {
    LOG_ERROR("Unable to open file " << path << "for reading:");
    return false;
  }

  file.seekg(offset, std::ios::beg);
  if (file.bad()) {
    LOG_ERROR("Fatal stream error during seekg in " << path);
    return false;
  }
  // prepare a container loading the result.
  out_data.resize(length);

  file.read(&out_data[0], length);

  std::streamsize bytes_read = file.gcount();
  out_data.resize(bytes_read);  // 自動裁剪，完美抹除後半段的髒記憶體

  if (bytes_read == 0 && length > 0) {
    LOG_ERROR("Read 0 bytes. Offset "
              << offset << " is at or beyond EOF for file " << path);
    return false;
  }

  if (file.bad()) {
    LOG_ERROR("Fatal error occurred while reading data from " << path);
    return false;
  }

  LOG_INFO("Read " << bytes_read << " bytes successfully from "
                   << chunk_handle);
  return true;
}

bool LocalFileSystem::DeleteChunk(const std::string& chunk_handle) {
  // remove chunk from the file system
  std::filesystem::path chunk_path =
      std::filesystem::path(base_path_) / chunk_handle;
  std::error_code ec;

  // 使用帶有 error_code 的 remove 版本，避免拋出例外
  bool success = std::filesystem::remove(chunk_path, ec);

  if (ec) {
    LOG_ERROR("[LocalFS] Failed to delete physical chunk "
              << chunk_handle << ": " << ec.message());
    return false;
  }

  if (success) {
    LOG_INFO("[LocalFS] Physically reclaimed disk space for chunk: "
             << chunk_handle);
  } else {
    // 檔案可能已經不存在（例如被手動砍掉或重複刪除），不算嚴重錯誤
    LOG_DEBUG("[LocalFS] Chunk " << chunk_handle
                                 << " not found on disk during deletion.");
  }

  return true;
}

bool LocalFileSystem::CloneChunk(const std::string& original_handle,
                                 const std::string& new_handle) {
  fs::path src_path = GetFullPath(original_handle);
  fs::path dest_path = GetFullPath(new_handle);
  std::error_code ec;

  if (!fs::exists(src_path, ec)) {
    LOG_ERROR("Original chunk does not exist: " << src_path);
    return false;
  }

  // 確保目標資料夾存在
  fs::path parent_dir = dest_path.parent_path();
  if (!fs::exists(parent_dir, ec)) {
    fs::create_directories(parent_dir, ec);
  }

  // 產生同目錄下的唯一暫存檔名，避免多台 ChunkServer 併發寫入同一目標檔
  static std::atomic<uint64_t> tmp_seq{0};
  fs::path temp_path =
      dest_path.string() + ".tmp." + std::to_string(tmp_seq.fetch_add(1));

  bool cloned = false;

#if defined(__APPLE__)
  // macOS APFS Clone
  if (clonefile(src_path.c_str(), dest_path.c_str(), 0) == 0) {
    LOG_INFO(
        "[LocalFS] Successfully cloned via APFS clonefile: " << new_handle);
    cloned = true;
  } else {
    LOG_INFO("[LocalFS] APFS clonefile failed, falling back to copy_file.");
  }
#elif defined(__linux__)
  auto try_ficlone = [&]() -> bool {
    int src_fd = open(src_path.c_str(), O_RDONLY);
    if (src_fd < 0) return false;

    int dest_fd = open(dest_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (dest_fd < 0) {
      close(src_fd);
      return false;
    }

    int result = ioctl(dest_fd, FICLONE, src_fd);
    close(dest_fd);
    close(src_fd);

    if (result != 0) {
      std::error_code rm_ec;
      fs::remove(temp_path, rm_ec);
      return false;
    }

    return true;
  };

  if (try_ficlone()) {
    LOG_INFO("[LocalFS] Successfully cloned via Linux FICLONE: " << new_handle);
    cloned = true;
  }
#endif

  // Fallback 策略：如果作業系統不支援，或是 Ext4 這類不具備 CoW
  // 的檔案系統，則使用標準複製
  return CopyFile(src_path, dest_path);
}

std::string LocalFileSystem::GetFullPath(
    const std::string& chunk_handle) const {
  return base_path_ + "/" + chunk_handle;
}
}  // namespace mini_fs