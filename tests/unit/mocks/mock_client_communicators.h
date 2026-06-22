#pragma once
#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>

#include "master/master.h"
#include "network/i_client_communicator.h"

namespace mini_fs {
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
}  // namespace mini_fs
