#pragma once
#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>

#include "chunk_server.h"

// 🌟 按照你的好品味，完美正名！
class MockChunkServerMasterCommunicator : public ChunkServerMasterCommunicator {
 public:
  MOCK_METHOD(grpc::Status, SendHeartbeat,
              (grpc::ClientContext*, const mini_fs::HeartbeatRequest&,
               mini_fs::HeartbeatReply*),
              (override));
};