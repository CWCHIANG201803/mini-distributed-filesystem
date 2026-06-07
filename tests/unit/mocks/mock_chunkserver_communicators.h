#pragma once
#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>

#include "chunkserver.h"

namespace mini_fs {
class MockChunkServerMasterCommunicator : public ChunkServerMasterCommunicator {
 public:
  // 使用 MOCK_METHOD 巨集攔截呼叫
  MOCK_METHOD(grpc::Status, SendHeartbeat,
              (grpc::ClientContext*, const mini_fs::HeartbeatRequest&,
               mini_fs::HeartbeatReply*),
              (override));
};

class MockChunkServerPeerCommunicator : public ChunkServerPeerCommunicator {
 public:
  MOCK_METHOD(grpc::Status, ForwardData,
              (const std::string& target_ip,
               const mini_fs::PushDataRequest& forward_request),
              (override));

  MOCK_METHOD(grpc::Status, PushData,
              (grpc::ClientContext * context,
               const mini_fs::PushDataRequest& request,
               mini_fs::PushDataReply* reply),
              (override));
};

}  // namespace mini_fs
