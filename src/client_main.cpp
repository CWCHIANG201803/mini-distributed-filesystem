#include "client.h"
#include "command_line_interface.h"

int main(int argc, char* argv[]) {
  if (argc != 2) {
    std::cout << "Usage: ./build/client <master_ip>\n";
    std::cout << "Example: ./build/client 127.0.0.1:50051\n";
    return -1;
  }

  std::string master_addr = argv[1];
  auto channel =
      grpc::CreateChannel(master_addr, grpc::InsecureChannelCredentials());

  Client client(std::make_unique<GrpcClientMasterCommunicator>(channel),
                std::make_unique<GrpcClientChunkServerCommunicator>(),
                "Terminal-Agent-007");

  CommandLineInterface cli(client);

  // 🌟 完美的 CLI 啟動畫面與主迴圈
  std::cout << "=========================================\n";
  std::cout << "  Welcome to Mini Distributed File System Command Line!\n";
  std::cout << "  Commands: create, write, read, exit\n";
  std::cout << "=========================================\n";

  std::string line;
  while (true) {
    std::cout << "mini-fs> " << std::flush;
    // std::getline 會等待使用者輸入。如果遇到 EOF (例如按 Ctrl+D) 就會回傳
    // false 結束
    if (!std::getline(std::cin, line)) {
      std::cout << "\nBye!\n";
      break;
    }

    // 如果 ExecuteLine 回傳 false (例如輸入了 exit)，就打破迴圈
    if (!cli.ExecuteLine(line)) {
      break;
    }
  }

  return 0;
}