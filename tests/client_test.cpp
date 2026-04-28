#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>
#include "client.h"
#include "../src/logger.h"

using ::testing::_; // wildcard
using ::testing::Return;

// Mock class name should be unique, othersie, it will lead to unexpected behavior.
class ClientMockMasterService : public gfs::MasterService::Service
{
public:
    MOCK_METHOD(::grpc::Status, CreateFile,
                (::grpc::ServerContext * context, const ::gfs::CreateFileRequest *request, ::gfs::CreateFileReply *response),
                (override));
};

class ClientTest : public ::testing::Test
{
protected:
    ClientMockMasterService mock_master_;
    std::unique_ptr<grpc::Server> server_;
    std::unique_ptr<Client> client_;

    void SetUp() override
    {
        Logger::enable_info = false;
        grpc::ServerBuilder builder;
        int bound_port = 0; // used to receive OS-assigned random Port

        // 1. Specify Port as 0, let the OS randomly assign an unused Port
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &bound_port);
        builder.RegisterService(&mock_master_);
        server_ = builder.BuildAndStart();

        // 2. Assemble a dedicated dynamic address for Client to connect to (e.g., 127.0.0.1:48212)
        std::string actual_address = "127.0.0.1:" + std::to_string(bound_port);
        LOG_INFO("[Test Debug] Fake Server has launched at " << actual_address);

        auto channel = grpc::CreateChannel(actual_address, grpc::InsecureChannelCredentials());
        client_ = std::make_unique<Client>(channel, "192.168.1.100:50051");
    }

    void TearDown() override
    {
        server_->Shutdown();
    }
};

TEST_F(ClientTest, CreateFileSuccessfullyOnce)
{
    // [Arrange]
    EXPECT_CALL(mock_master_, CreateFile(_, _, _))
        .Times(1)
        .WillOnce([](::grpc::ServerContext *context, const ::gfs::CreateFileRequest *request, ::gfs::CreateFileReply *response)
                  {
            EXPECT_EQ(request->filename(), "/a/b/c.txt");

            response->set_chunk_handle("chunk-1001");
            response->add_replica_locations("192.168.0.101:50051");
            response->add_replica_locations("192.168.0.102:50051");
            response->add_replica_locations("192.168.0.103:50051");
            
            // Add this line! make rep.success() become true
            response->set_success(true); 
            
            return ::grpc::Status::OK; });

    // [Act]
    bool result = client_->CreateFile("/a/b/c.txt");

    // [Assert]
    EXPECT_TRUE(result);
}

TEST_F(ClientTest, CreateFileFailTwiceSuccessLast)
{
    EXPECT_CALL(mock_master_, CreateFile(_, _, _))
        .Times(3)
        .WillOnce([](::grpc::ServerContext *context, const ::gfs::CreateFileRequest *request, ::gfs::CreateFileReply *response)
                  {
        // 1st: mock the number of chunk server is not enough
        response->set_success(false);
        return ::grpc::Status::OK; })
        .WillOnce([](::grpc::ServerContext *context, const ::gfs::CreateFileRequest *request, ::gfs::CreateFileReply *response)
                  {
        // 2nd: still reply insufficient of chunk server
        response->set_success(false);
        return ::grpc::Status::OK; })
        .WillOnce([](::grpc::ServerContext *context, const ::gfs::CreateFileRequest *request, ::gfs::CreateFileReply *response)
                  {
        // 3rd: reply correct result once the number of chunk server is enough
        response->set_chunk_handle("chunk-1000");
        response->add_replica_locations("192.168.0.101:50051");
        response->add_replica_locations("192.168.0.102:50051");
        response->add_replica_locations("192.168.0.103:50051");
        response->set_success(true);
        return ::grpc::Status::OK; });

    bool result = client_->CreateFile("/a/b/c.txt");
    EXPECT_TRUE(result);
}

TEST_F(ClientTest, UnableCreateFile)
{
    EXPECT_CALL(mock_master_, CreateFile(_, _, _))
        .Times(6) // expect Client to come knocking 3 times in total
        .WillRepeatedly([](::grpc::ServerContext *context, const ::gfs::CreateFileRequest *request, ::gfs::CreateFileReply *response)
                        {
        // 1st knock: simulate Master saying machines are not enough (don't fill handle and IP, just return OK)
        response->set_success(false);
        return ::grpc::Status::OK; });

    bool result = client_->CreateFile("/a/b/c.txt");
    EXPECT_FALSE(result);
}