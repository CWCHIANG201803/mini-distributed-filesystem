#include "command_line_interface.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <sstream>

#include "client.h"
#include "mocks/mock_client_communicators.h"

using ::testing::_;
using ::testing::HasSubstr;
using ::testing::Return;

class CommandLineInterfaceTest : public ::testing::Test {
 protected:
  std::unique_ptr<mini_fs::Client> client_;
  std::ostringstream dummy_out_;  // 用來攔截 CLI 輸出的字串流！

  void SetUp() override {
    // 注入假的 Communicator，讓 Client 不會真的打網路
    auto mock_master_comm = std::make_unique<MockClientMasterCommunicator>();
    auto mock_cs_comm = std::make_unique<MockClientChunkServerCommunicator>();

    // 為了測試 Create，我們讓 Mock Master 永遠回傳成功
    EXPECT_CALL(*mock_master_comm, CreateFile(_, _, _))
        .WillRepeatedly([](auto, auto, auto response) {
          response->set_success(true);
          response->set_chunk_handle("mock-chunk-001");
          response->add_replica_locations("127.0.0.1:50052");
          return grpc::Status::OK;
        });

    client_ = std::make_unique<mini_fs::Client>(
        std::move(mock_master_comm), std::move(mock_cs_comm), "TestClient", 0);
  }
};

// 📖 說明文件 1：如何建立檔案
TEST_F(CommandLineInterfaceTest, CommandCreate_ValidInput_ShowsSuccess) {
  CommandLineInterface cli(*client_, dummy_out_);

  // [Act] 模擬使用者在終端機輸入這行
  cli.ExecuteLine("create /docs/my_file.txt");

  // [Assert] 驗證輸出畫面是否正確
  EXPECT_THAT(dummy_out_.str(),
              HasSubstr("[SUCCESS] File /docs/my_file.txt created"));
}

// 📖 說明文件 2：建立檔案忘記打檔名會怎樣？
TEST_F(CommandLineInterfaceTest, CommandCreate_MissingArgs_ShowsUsage) {
  CommandLineInterface cli(*client_, dummy_out_);

  // [Act] 模擬使用者只打了 create
  cli.ExecuteLine("create");

  // [Assert] 驗證是否印出 Usage 教學
  EXPECT_THAT(dummy_out_.str(), HasSubstr("Usage: create <filename>"));
}

// 📖 說明文件 3：如何寫入檔案 (完全體)
TEST_F(CommandLineInterfaceTest, CommandWrite_ValidInput) {
  // [Arrange] 準備專屬的劇本演員
  auto mock_master = std::make_unique<MockClientMasterCommunicator>();
  auto mock_cs = std::make_unique<MockClientChunkServerCommunicator>();

  // 劇本 1：預期 CLI 會去問 Master「檔案在哪裡？」
  EXPECT_CALL(*mock_master,
              GetChunkLocation(testing::_, testing::_, testing::_))
      .WillOnce([](::grpc::ClientContext*,
                   const ::mini_fs::GetChunkLocationRequest&,
                   ::mini_fs::GetChunkLocationReply* response) {
        response->set_chunk_handle("mock-chunk-999");
        response->set_primary_location("192.168.1.100:50052");  // 給一個假的 IP
        response->add_secondary_locations(
            "192.168.3.100:50052");  // 給一個假的 IP
        response->add_secondary_locations(
            "192.168.4.100:50052");  // 給一個假的 IP
        response->add_secondary_locations(
            "192.168.5.100:50052");  // 給一個假的 IP
        return ::grpc::Status::OK;
      });

  // 劇本 2：預期 CLI 拿到 IP 後，會直接向 ChunkServer 寫入資料
  EXPECT_CALL(*mock_cs, WriteChunk("192.168.1.100:50052", testing::_,
                                   testing::_, testing::_))
      .WillOnce([](const std::string&, ::grpc::ClientContext*,
                   const ::mini_fs::WriteChunkRequest& req,
                   ::mini_fs::WriteChunkReply* response) {
        // 驗證 CLI 有沒有乖乖把資料送過來
        EXPECT_EQ(req.data(), "Hello World!");

        response->set_success(true);
        response->set_bytes_written(req.data().length());
        return ::grpc::Status::OK;
      });

  // 把設定好的 Mock 塞給全新的 Client
  mini_fs::Client test_client(std::move(mock_master), std::move(mock_cs),
                              "TestClient", 0);

  // 我們自己建一個 dummy_out 來攔截螢幕輸出
  std::ostringstream dummy_out;
  CommandLineInterface cli(test_client, dummy_out);

  // [Act] 模擬使用者打 write 指令
  cli.ExecuteLine("write /docs/my_file.txt Hello World!");

  // [Assert] 驗證螢幕輸出是否正確 (12 bytes 是 "Hello World!" 的長度)
  EXPECT_THAT(dummy_out.str(), testing::HasSubstr("[SUCCESS] Wrote 12 bytes"));
}

// 📖 說明文件 4：如何讀取檔案
TEST_F(CommandLineInterfaceTest, CommandRead_MissingArgs_ShowsUsage) {
  CommandLineInterface cli(*client_, dummy_out_);

  // [Act] 模擬使用者打錯參數數量
  cli.ExecuteLine("read /docs/my_file.txt 0");  // 漏了 length

  // [Assert] 驗證是否教導使用者正確用法
  EXPECT_THAT(dummy_out_.str(),
              HasSubstr("Usage: read <filename> <offset> <length>"));
}