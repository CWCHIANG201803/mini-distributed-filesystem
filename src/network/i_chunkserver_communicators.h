#pragma once
#include <grpcpp/grpcpp.h>

#include "i_push_data_stream.h"
#include "mini_fs.grpc.pb.h"

namespace mini_fs {
/**
 * WHY DO WE NEED THIS INTERFACE / ADAPTER?
 * * 1. Dependency Inversion Principle (DIP):
 * Instead of letting the high-level 'ChunkServer' depend directly on a concrete
 * gRPC implementation ('GrpcChunkServerMasterCommunicator'), we introduce this
 * abstract interface. Now, both the server and the network stack depend on this
 * shared abstraction.
 * * 2. Strict Boundary & Principle of Least Privilege:
 * By accepting the interface type in the constructor, we constrain
 * 'ChunkServer's access strictly to the scoped operations defined here (e.g.,
 * SendHeartbeat). The server remains completely oblivious to underlying network
 * details like gRPC channels, stubs, or serialization.
 * * BENEFITS:
 * * - Enhanced Testability (Seamless Mock Injection):
 * We can effortlessly substitute the live gRPC communicator with a mock object
 * ('MockChunkServerMasterCommunicator') during unit tests using Google Mock.
 * This allows us to isolate and test the business logic of 'ChunkServer'
 * without spinning up real network sockets or gRPC servers.
 * * - Architectural Decoupling:
 * If we decide to swap out gRPC for another communication protocol (e.g.,
 * HTTP/REST or an in-memory queue for local simulation) in the future,
 * 'ChunkServer's core logic remains untouched. Only a new implementation of
 * this interface needs to be supplied.
 */
class ChunkServerMasterCommunicator {
 public:
  virtual ~ChunkServerMasterCommunicator() = default;

  // 只需要宣告我們會用到的功能！
  virtual grpc::Status SendHeartbeat(grpc::ClientContext* context,
                                     const mini_fs::HeartbeatRequest& request,
                                     mini_fs::HeartbeatReply* reply) = 0;
  virtual grpc::Status ReportCloneComplete(
      grpc::ClientContext* context,
      const mini_fs::ReportCloneCompleteRequest& request,
      mini_fs::ReportCloneCompleteReply* reply) = 0;
};

class ChunkServerPeerCommunicator {
 public:
  virtual ~ChunkServerPeerCommunicator() = default;

  virtual std::unique_ptr<IPushDataStream> OpenPushDataStream(
      const std::string& target_ip) = 0;
};

}  // namespace mini_fs