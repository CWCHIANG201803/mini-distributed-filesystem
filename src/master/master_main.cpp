#include <iostream>

#include "master.h"
#include "utils/logger.h"

using namespace mini_fs;

int main() {
  // 1. Define ip and port to listen (0.0.0.0 means all network card)
  std::string server_address("0.0.0.0:50051");

  // 2. Instantiate the master service
  Master master_service;

  // 3. Use grpc::ServerBuilder to build the server
  grpc::ServerBuilder builder;

  // 4. open the port to listen (use Insecure certificate under testing)
  builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());

  // 5. Register the master service
  builder.RegisterService(&master_service);

  // 4. Start the server
  std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
  LOG_INFO("Master server listening on " << server_address);

  // 5. The main thread will be blocked until the server is shut down manually
  server->Wait();
  return 0;
}