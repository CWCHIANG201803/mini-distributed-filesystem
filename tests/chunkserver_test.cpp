#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>
#include "chunkserver.h"
#include "../src/logger.h"

using ::testing::_; // wildcard
using ::testing::Return;

// ===================================================================
// 1. Create Mock Service
// Inherit the gRPC auto-generated Service and use MOCK_METHOD to intercept functions
// ===================================================================
class MockMasterService : public gfs::MasterService::Service
{
public:
    // Syntax: MOCK_METHOD(return type, function name, (parameter list), (qualifiers));
    // Get signature of the function and identify: return type, func name, input param
    MOCK_METHOD(::grpc::Status, SendHeartbeat,
                (::grpc::ServerContext * context, const ::gfs::HeartbeatRequest *request, ::gfs::HeartbeatReply *response),
                (override));
};

// ===================================================================
// 2. Test Fixture
// Start a "mini fake Server" here so ChunkServer can connect to it
// ===================================================================
class ChunkServerTest : public ::testing::Test
{
protected:
    MockMasterService mock_master_;
    std::unique_ptr<grpc::Server> server_;
    std::string fake_server_address_ = "localhost:50051";
    std::unique_ptr<ChunkServer> chunk_server_;

    void SetUp() override
    {
        Logger::enable_info = false;
        // Building a fake master server.
        grpc::ServerBuilder builder;
        builder.AddListeningPort(fake_server_address_, grpc::InsecureServerCredentials());
        builder.RegisterService(&mock_master_);
        server_ = builder.BuildAndStart();

        // Create a Channel pointing to this fake Server and inject it to ChunkServer
        // Though it is called chunk "server" literally, in fact it acts as a client.
        auto channel = grpc::CreateChannel(fake_server_address_, grpc::InsecureChannelCredentials());
        chunk_server_ = std::make_unique<ChunkServer>(channel, "192.168.1.100:50051");
    }

    void TearDown() override
    {
        server_->Shutdown();
    }
};

// ===================================================================
// 3. Actual Test Cases
// ===================================================================
TEST_F(ChunkServerTest, SendHeartbeatSuccessfully)
{
    // [Arrange: write script]
    // Expect (EXPECT_CALL) mock_master_ to be called SendHeartbeat once (Times(1))
    EXPECT_CALL(mock_master_, SendHeartbeat(_, _, _))
        .Times(1)
        .WillOnce([](::grpc::ServerContext *context, const ::gfs::HeartbeatRequest *request, ::gfs::HeartbeatReply *response)
                  {
                    // Verify if ChunkServer obediently sends its own ID over
                    EXPECT_EQ(request->chunkserver_id(), "192.168.1.100:50051");
            
                    // Stand-in acting: set return value, pretend Master handled it successfully
                    response->set_success(true);
                    return ::grpc::Status::OK; });

    // [Act: start run the target]
    bool result = chunk_server_->SendHeartbeatOnce();

    // [Assert: verify result]
    EXPECT_TRUE(result); // should receive true
}