#include <grpcpp/grpcpp.h>

#include <iostream>

#include "client.h"
#include "logger.h"

int main(int argc, char* argv[]) {
  if (argc != 2) {
    LOG_ERROR("Usage: ./client <master_ip>");
    LOG_ERROR("Example: ./client master:50051");
    return -1;
  }

  std::string master_addr = argv[1];  // like master:50051
  auto channel =
      grpc::CreateChannel(master_addr, grpc::InsecureChannelCredentials());
  Client client(channel, "Client-VIP");

  return 0;
}