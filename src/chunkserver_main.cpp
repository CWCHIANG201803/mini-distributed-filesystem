#include <iostream>

#include "chunkserver.h"
#include "utils/logger.h"

using namespace mini_fs;
int main() {
  auto channel = grpc::CreateChannel("localhost:50051",
                                     grpc::InsecureChannelCredentials());
  ChunkServer chunkServer(channel);
  chunkServer.Start();

  LOG_INFO("Hello, project ");
  return 0;
}