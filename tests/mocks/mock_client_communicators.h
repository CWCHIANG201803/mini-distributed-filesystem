#pragma once  // 🌟 非常重要，防止重複 include

#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>

// 記得 include 你原本的介面定義
#include "client.h"

// 1. Mock Master 通訊器
class MockClientMasterCommunicator : public ClientMasterCommunicator {
 public:
  MOCK_METHOD(::grpc::Status, CreateFile,
              (::grpc::ClientContext*, const ::gfs::CreateFileRequest&,
               ::gfs::CreateFileReply*),
              (override));

  MOCK_METHOD(::grpc::Status, GetChunkLocation,
              (::grpc::ClientContext*, const ::gfs::GetChunkLocationRequest&,
               ::gfs::GetChunkLocationReply*),
              (override));
};

// 2. Mock ChunkServer 通訊器
class MockClientChunkServerCommunicator : public ClientChunkServerCommunicator {
 public:
  MOCK_METHOD(grpc::Status, ReadChunk,
              (const std::string&, grpc::ClientContext*,
               const gfs::ReadChunkRequest&, gfs::ReadChunkReply*),
              (override));

  MOCK_METHOD(grpc::Status, WriteChunk,
              (const std::string&, grpc::ClientContext*,
               const gfs::WriteChunkRequest&, gfs::WriteChunkReply*),
              (override));
};