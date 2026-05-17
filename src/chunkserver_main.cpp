#include <iostream>

#include "chunkserver.h"

using namespace mini_fs;
int main() {
  auto channel = grpc::CreateChannel("localhost:50051",
                                     grpc::InsecureChannelCredentials());
  ChunkServer chunkServer(channel);
  chunkServer.Start();

  std::cout << "Hello, project " << std::endl;
  return 0;
}