#include <grpcpp/grpcpp.h>

#include <chrono>
#include <iostream>
#include <memory>
#include <thread>
#include <vector>

#include "chunk_server.h"
#include "client.h"
#include "local_file_system.h"
#include "logger.h"
#include "master.h"

void RunMaster() {
  std::string server_address("127.0.0.1:50051");  // Master listens on 50051.
  mini_fs::Master master_service;

  grpc::ServerBuilder builder;
  builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
  builder.RegisterService(&master_service);

  std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
  LOG_INFO("[System] Master Server listening on " << server_address);
  server->Wait();
}

void RunChunkServer(const std::string& my_address) {
  // Wait for master to be ready.
  std::this_thread::sleep_for(std::chrono::seconds(1));

  auto channel = grpc::CreateChannel("127.0.0.1:50051",
                                     grpc::InsecureChannelCredentials());
  auto real_fs = std::make_shared<LocalFileSystem>();
  mini_fs::ChunkServer chunk_server(
      std::make_unique<GrpcChunkServerMasterCommunicator>(channel), my_address,
      real_fs);

  // ChunkServer must also act as a server to receive client connections.
  grpc::ServerBuilder builder;
  builder.AddListeningPort(my_address, grpc::InsecureServerCredentials());
  builder.RegisterService(&chunk_server);
  std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
  LOG_INFO("[System] ChunkServer listening on " << my_address);

  // Run heartbeat loop in a separate thread to allow gRPC server to wait.
  std::thread heartbeat_thread([&]() { chunk_server.Start(); });

  server->Wait();
  heartbeat_thread.join();
}

void RunClient() {
  // Wait for master and all chunk servers to be ready.
  std::this_thread::sleep_for(std::chrono::seconds(3));

  auto channel = grpc::CreateChannel("127.0.0.1:50051",
                                     grpc::InsecureChannelCredentials());
  mini_fs::Client client(
      std::make_unique<GrpcClientMasterCommunicator>(channel),
      std::make_unique<GrpcClientChunkServerCommunicator>(), "Client-VIP");

  std::string file_name = "/a/b/c.txt";
  LOG_INFO(">>> Client starts creating file...");
  std::string chunk_handle;
  if (!client.CreateFile(file_name)) {
    LOG_ERROR("Unable to create the file " << file_name);
    return;
  }

  chunk_handle = client.GetChunkHandle(file_name);
  std::vector<std::string> replica_locations = client.GetReplicas(file_name);

  std::string data = "Hello, GFS In-Process World!";
  LOG_INFO(">>> Client starts writing data to: " << replica_locations[0]);
  size_t offset = 0;
  ::grpc::Status status = client.WriteFile(file_name, data, offset);

  LOG_INFO(">>> Client starts reading file...");

  // bool result =
  // client_->GetChunkLocationFromMaster("/test_read.txt", 0, handle, ips);
  std::string primary_ip;
  std::vector<std::string> secondary_ips;
  client.GetChunkLocationFromMaster(file_name, 0, chunk_handle, primary_ip,
                                    secondary_ips);
  std::string out_data;
  client.FetchDataFromChunkServer(primary_ip, chunk_handle, 0, 100, out_data);
}

int main() {
  LOG_INFO("=== Starting GFS Lite Cluster ===");

  std::thread master_thread(RunMaster);

  std::vector<std::thread> cs_threads;
  for (int i = 1; i <= 3; ++i) {
    // Assign each ChunkServer a unique port (50052, 50053, 50054).
    std::string server_address = "127.0.0.1:5005" + std::to_string(1 + i);
    cs_threads.emplace_back(RunChunkServer, server_address);
  }

  std::thread client_thread(RunClient);

  master_thread.join();
  for (auto& t : cs_threads) {
    t.join();
  }
  client_thread.join();

  return 0;
}