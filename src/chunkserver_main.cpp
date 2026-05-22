#include <grpcpp/grpcpp.h>

#include <iostream>

#include "chunkserver.h"
#include "local_file_system.h"
#include "utils/logger.h"

using namespace mini_fs;
int main() {
  auto realFS = std::make_shared<LocalFileSystem>();
  auto channel = grpc::CreateChannel("localhost:50051",
                                     grpc::InsecureChannelCredentials());
  ChunkServer chunkServer(channel, "", realFS);

  chunkServer.Start();

  LOG_INFO("Hello, project ");
  return 0;
}