#include "master.h"

#include <gtest/gtest.h>

using namespace mini_fs;

class MasterServiceTest : public ::testing::Test {
 protected:
  // Variables here will be freshly instantiated before each TEST_F runs,
  // ensuring complete isolation between test cases.
  Master master_;
  grpc::ServerContext context_;

  // SetUp() runs automatically before each TEST_F
  void SetUp() override {
    // Set default request parameters
  }

  // Helper function to simulate ChunkServers sending heartbeats
  void RegisterFakeChunkServers(int count) {
    for (int i = 1; i <= count; ++i) {
      grpc::ServerContext hb_context;
      mini_fs::HeartbeatRequest hb_req;
      mini_fs::HeartbeatReply hb_reply;
      hb_req.set_chunkserver_id("192.168.0." + std::to_string(100 + i) +
                                ":50051");
      master_.SendHeartbeat(&hb_context, &hb_req, &hb_reply);
    }
  }
};

TEST_F(MasterServiceTest, ProcessHeartbeatSuccessfully) {
  // Arrange: Prepare local variables specifically for the Heartbeat RPC
  // Note: We use local variables here because the fixture's variables
  // are for CreateFile.
  grpc::ServerContext context;
  mini_fs::HeartbeatRequest request;
  mini_fs::HeartbeatReply reply;

  request.set_chunkserver_id("192.168.0.1:50051");

  // Act: Call the SendHeartbeat RPC on the shared, clean master_ instance
  ::grpc::Status status = master_.SendHeartbeat(&context, &request, &reply);

  // Assert: Network status should be OK and business logic should return
  // success
  EXPECT_TRUE(status.ok());
  EXPECT_TRUE(reply.success());
}