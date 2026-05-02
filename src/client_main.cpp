#include <grpcpp/grpcpp.h>

#include <iostream>

#include "client.h"
#include "logger.h"

int main(int argc, char* argv[]) {
  if (argc != 2) {
    LOG_ERROR("Usage: ./build/gfs_client <master_ip>");
    LOG_ERROR("Example: ./build/gfs_client master:50051");
    return -1;
  }

  std::string master_addr = argv[1];
  auto channel =
      grpc::CreateChannel(master_addr, grpc::InsecureChannelCredentials());

  // As explained by AI, there is no need to have ip for the client
  Client client(std::make_unique<GrpcClientMasterCommunicator>(channel),
                std::make_unique<GrpcClientChunkServerCommunicator>(),
                "Terminal-Agent-007");

  // The following is a temporary implementation for testing the system.
  // In the future, we should implement the client like a shell in which user
  // can provide command line for action
  // ==========================================
  // 🚀 Core Test Logic: Sending data to the cloud fleet
  // ==========================================
  std::string filename = "/workspace/hello_docker_gfs.txt";
  std::string payload = "Hello, Distributed Docker World! My GFS is alive!";

  LOG_INFO(">>> Stage 1: Requesting Master to create file [" << filename
                                                             << "]");

  if (client.CreateFile(filename)) {
    std::string chunk_handle = client.GetChunkHandle(filename);
    std::vector<std::string> replicas = client.GetReplicas(filename);

    if (!replicas.empty()) {
      std::string target_chunkserver = replicas[0];
      LOG_INFO(
          "✅ Replica list acquired! Preparing to write data to target "
          "ChunkServer: "
          << target_chunkserver);

      LOG_INFO(">>> Stage 2: Transmitting physical data payload...");
      if (client.WriteChunk(chunk_handle, target_chunkserver, 0, payload)) {
        LOG_INFO("========================================");
        LOG_INFO(
            "🎉 Success! Cross-container data write completed successfully!");
        LOG_INFO("========================================");
      } else {
        LOG_ERROR("❌ Failed to write data to the target ChunkServer!");
      }
    } else {
      LOG_ERROR(
          "❌ Master returned an empty ChunkServer list! (No available nodes)");
    }
  } else {
    LOG_ERROR(
        "❌ Failed to create file via Master! (Resource allocation failed)");
  }

  return 0;
}