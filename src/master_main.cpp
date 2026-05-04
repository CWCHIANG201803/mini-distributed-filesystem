#include <grpcpp/grpcpp.h>

#include <iostream>

#include "logger.h"
#include "master.h"

int main(int argc, char* argv[]) {
  // 1. 給定一個安全的預設值 (符合 Docker 環境)
  std::string server_address = "0.0.0.0:50051";

  // 2. 如果使用者有帶參數，才去覆寫它 (加上防呆檢查)
  if (argc == 2) {
    server_address = argv[1];
  } else if (argc > 2) {
    LOG_ERROR("Usage: ./build/master [listen_address]");
    LOG_ERROR("Example: ./build/master 0.0.0.0:50051");
    return -1;
  }

  // 3. Instantiate our Master service
  mini_fs::Master master_service;

  // 4. Use grpc::ServerBuilder to set up the service
  grpc::ServerBuilder builder;

  // ⚠️ 關鍵修正：把原本寫死的字串，換成變數 server_address
  builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
  builder.RegisterService(&master_service);

  // 5. Actually start the Server
  std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
  LOG_INFO(" Master server listening on " << server_address);

  // 6. Keep the main thread waiting here
  server->Wait();

  return 0;
}