#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <thread>
#include <vector>

#include "chunk_server.h"
#include "client.h"
#include "local_file_system.h"
#include "logger.h"
#include "master.h"

// Create an integration test Fixture (corresponding to the preparation work in
// main)
class MiniFSIntegrationTest : public ::testing::Test {
 protected:
  // Store pointers to servers and services, ensuring they remain alive during
  // tests
  std::unique_ptr<mini_fs::Master> master_service_;
  std::unique_ptr<grpc::Server> master_server_;

  std::vector<std::unique_ptr<mini_fs::ChunkServer>> chunk_services_;
  std::vector<std::unique_ptr<grpc::Server>> chunk_servers_;
  std::vector<std::thread> heartbeat_threads_;

  void SetUp() override {
    Logger::enable_info = true;
    LOG_INFO("=== [Integration Test] Start the cluster ===");

    // 1. Start Master (corresponding to your RunMaster, but don't call Wait)
    master_service_ = std::make_unique<mini_fs::Master>();
    grpc::ServerBuilder master_builder;
    master_builder.AddListeningPort("127.0.0.1:50051",
                                    grpc::InsecureServerCredentials());
    master_builder.RegisterService(master_service_.get());
    master_server_ = master_builder.BuildAndStart();
    LOG_INFO("[System] Master Server listening on 127.0.0.1:50051");

    // 2. Start 3 ChunkServers (corresponding to your RunChunkServer loop)
    for (int i = 1; i <= 3; ++i) {
      std::string address = "127.0.0.1:5005" + std::to_string(1 + i);
      auto channel = grpc::CreateChannel("127.0.0.1:50051",
                                         grpc::InsecureChannelCredentials());
      auto real_fs = std::make_shared<LocalFileSystem>();

      auto cs_service = std::make_unique<mini_fs::ChunkServer>(
          std::make_unique<GrpcChunkServerMasterCommunicator>(channel), address,
          real_fs);

      grpc::ServerBuilder cs_builder;
      cs_builder.AddListeningPort(address, grpc::InsecureServerCredentials());
      cs_builder.RegisterService(cs_service.get());

      chunk_servers_.push_back(cs_builder.BuildAndStart());
      LOG_INFO("[System] ChunkServer listening on " << address);

      // Start Heartbeat in the background
      heartbeat_threads_.emplace_back(
          [cs = cs_service.get()]() { cs->Start(); });
      chunk_services_.push_back(std::move(cs_service));
    }

    // Wait a bit to let all ChunkServers have time to send Heartbeats to Master
    std::this_thread::sleep_for(std::chrono::seconds(2));
  }

  void TearDown() override {
    LOG_INFO("=== [Integration Test] Shutdown the cluster ===");
    // Gracefully shutdown all servers when the test ends
    for (auto& server : chunk_servers_) {
      server->Shutdown();
    }
    master_server_->Shutdown();

    // Detach threads (because our Start() is an infinite loop, let the OS
    // reclaim it directly)
    for (auto& t : heartbeat_threads_) {
      t.detach();
    }
  }
};

// Ace test: This is your RunClient()!
TEST_F(MiniFSIntegrationTest, EndToEndFileCreationAndReadWrite) {
  // [Arrange] Create a Client
  auto channel = grpc::CreateChannel("127.0.0.1:50051",
                                     grpc::InsecureChannelCredentials());
  mini_fs::Client client(
      std::make_unique<GrpcClientMasterCommunicator>(channel),
      std::make_unique<GrpcClientChunkServerCommunicator>(),
      "Integration-Client",
      1000);  // 縮短重試等待時間為 1 秒

  std::string file_name = "/integration/c.txt";
  std::string chunk_handle;
  std::string write_data = "Hello, GFS Integration World!";
  std::string out_data;
  std::string primary_ip;
  std::vector<std::string> secondary_ips;

  // [Act & Assert] Use program auto-check instead of manually viewing LOGs

  // 1. Create a file
  bool create_success = client.CreateFile(file_name);
  ASSERT_TRUE(create_success) << "File creation failed! Possibly Master didn't "
                                 "receive enough Heartbeats";

  size_t offset = 0;
  ::grpc::Status status = client.Write(file_name, write_data, offset);
  ASSERT_TRUE(status.ok()) << "Failed to write to ChunkServer!";

  // 🌟 新增這段：讀取之前，先去問 Master 這個檔案的第 0 個 Chunk 在哪裡？
  bool get_loc_success = client.GetChunkLocationFromMaster(
      file_name, 0, chunk_handle, primary_ip, secondary_ips);
  ASSERT_TRUE(get_loc_success) << "Failed to get chunk location for reading!";
  ASSERT_FALSE(primary_ip.empty()) << "Primary IP is empty!";

  // 4. Read data (現在 primary_ip 和 chunk_handle 有真正的值了！)
  bool read_success = client.FetchDataFromChunkServer(
      primary_ip, chunk_handle, 0, write_data.length(), out_data);
  ASSERT_TRUE(read_success) << "Failed to read from ChunkServer!";

  // 5. Ultimate verification: The read string must equal the written string!
  EXPECT_EQ(out_data, write_data);
  LOG_INFO(
      ">>> 🎉 Perfect! Passed the integration test! Read and written data are "
      "completely consistent!");
}