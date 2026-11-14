
#pragma once
#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>

#include "fs/file_system.h"

namespace mini_fs {
// 1. 製造假硬碟 (MockFileSystem)
class MockFileSystem : public IFileSystem {
 public:
  MOCK_METHOD(bool, WriteFile,
              (const std::string& chunk_handle, int offset,
               const std::string& data),
              (override));
  MOCK_METHOD(bool, ReadChunkData,
              (const std::string& chunk_handle, int offset, int length,
               std::string& out_data),
              (override));
  MOCK_METHOD(bool, DeleteChunk, (const std::string& chunk_handle), (override));

  MOCK_METHOD(bool, CloneChunk,
              (const std::string& src_handle, const std::string& dest_handle),
              (override));
};
}  // namespace mini_fs
