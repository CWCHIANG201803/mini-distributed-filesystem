#include "local_file_system.h"

#include <fstream>

#include "utils/logger.h"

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

bool LocalFileSystem::CopyChunk(const std::string& src_handle,
                                const std::string& dest_handle) {
  fs::path src_path = GetFullPath(src_handle);
  fs::path dest_path = GetFullPath(dest_handle);

  // 直接重用你寫好的 CopyFile 邏輯
  bool success = CopyFile(src_path, dest_path);

  if (success) {
    LOG_INFO("[LocalFS] Successfully copied chunk to " << dest_handle);
  } else {
    LOG_ERROR("[LocalFS] Failed to copy chunk from " << src_handle << " to "
                                                     << dest_handle);
  }

  return false;
}

std::string LocalFileSystem::GetFullPath(
    const std::string& chunk_handle) const {
  return base_path_ + "/" + chunk_handle;
}
}  // namespace mini_fs