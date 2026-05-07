#pragma once  // 🌟 非常重要，防止重複 include

#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>

// 記得 include 你原本的介面定義
#include "client.h"

// 1. Mock Master 通訊器
class MockClientMasterCommunicator : public ClientMasterCommunicator {
 public:
  MOCK_METHOD(::grpc::Status, CreateFile,
              (::grpc::ClientContext*, const ::mini_fs::CreateFileRequest&,
               ::mini_fs::CreateFileReply*),
              (override));

  MOCK_METHOD(::grpc::Status, GetChunkLocation,
              (::grpc::ClientContext*,
               const ::mini_fs::GetChunkLocationRequest&,
               ::mini_fs::GetChunkLocationReply*),
              (override));
};

// 2. Mock ChunkServer 通訊器
class MockClientChunkServerCommunicator : public ClientChunkServerCommunicator {
 public:
  MOCK_METHOD(grpc::Status, ReadChunk,
              (const std::string&, grpc::ClientContext*,
               const mini_fs::ReadChunkRequest&, mini_fs::ReadChunkReply*),
              (override));

  MOCK_METHOD(grpc::Status, WriteChunk,
              (const std::string&, grpc::ClientContext*,
               const mini_fs::WriteChunkRequest&, mini_fs::WriteChunkReply*),
              (override));

  MOCK_METHOD(grpc::Status, PushData,
              (const std::string&, grpc::ClientContext*,
               const mini_fs::PushDataRequest&, mini_fs::PushDataReply*),
              (override));
};