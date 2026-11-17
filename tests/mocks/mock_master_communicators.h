#pragma once
#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>

#include "master/master.h"
#include "network/i_master_communicator.h"

namespace mini_fs {
class MockMasterChunkServerCommunicator : public MasterChunkServerCommunicator {
 public:
  MOCK_METHOD(grpc::Status, GrantLease,
              (grpc::ClientContext*, const std::string&,
               const mini_fs::GrantLeaseRequest&, mini_fs::GrantLeaseReply*),
              (override));

  MOCK_METHOD(grpc::Status, CloneChunk,
              (grpc::ClientContext * context, const std::string& target_ip,
               const mini_fs::CloneChunkRequest& request,
               mini_fs::CloneChunkReply* reply),
              (override));
};
}  // namespace mini_fs