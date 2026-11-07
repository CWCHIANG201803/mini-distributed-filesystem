#pragma once
#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>

#include "network/i_chunkserver_communicators.h"

namespace mini_fs {
class MockChunkServerMasterCommunicator : public ChunkServerMasterCommunicator {
 public:
  // 使用 MOCK_METHOD 巨集攔截呼叫
  MOCK_METHOD(grpc::Status, SendHeartbeat,
              (grpc::ClientContext*, const mini_fs::HeartbeatRequest&,
               mini_fs::HeartbeatReply*),
              (override));
  MOCK_METHOD(grpc::Status, ReportCloneComplete,
              (grpc::ClientContext*, const mini_fs::ReportCloneCompleteRequest&,
               mini_fs::ReportCloneCompleteReply*),
              (override));
};

class MockChunkServerPeerCommunicator : public ChunkServerPeerCommunicator {
 public:
  MOCK_METHOD(std::unique_ptr<IPushDataStream>, OpenPushDataStream,
              (const std::string& target_ip), (override));
};

}  // namespace mini_fs
