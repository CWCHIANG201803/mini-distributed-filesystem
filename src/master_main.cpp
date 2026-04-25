#include <iostream>
#include "master.h"
#include <grpcpp/grpcpp.h>

int main()
{
    // 1. 定義要監聽的 IP 和 Port (0.0.0.0 代表監聽所有網卡)
    std::string server_address("0.0.0.0:50051");

    // 2. 實例化我們的 Master 服務
    Master master_service;

    // 3. 使用 grpc::ServerBuilder 來把服務架設起來
    grpc::ServerBuilder builder;

    // 開啟監聽埠 (測試環境用 Insecure 憑證即可)
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());

    // 將我們的 Master 註冊進去
    builder.RegisterService(&master_service);

    // 4. 正式啟動 Server
    std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
    std::cout << "Master server listening on " << server_address << std::endl;

    // 5. 讓主執行緒停在這裡等待，直到 Server 被手動關閉
    server->Wait();

    return 0;
}