#include "client/command_line_interface.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <sstream>

#include "mocks/mock_client_communicators.h"

using ::testing::_;
using ::testing::HasSubstr;
using ::testing::Return;

namespace mini_fs {

class CommandLineInterfaceTest : public ::testing::Test {
 protected:
  std::unique_ptr<Client> client_;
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

    client_ = std::make_unique<Client>(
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

// // 📖 說明文件 3：如何寫入檔案 (完全體)
TEST_F(CommandLineInterfaceTest, CommandWrite_ValidInput) {
  auto mock_master = std::make_unique<MockClientMasterCommunicator>();
  auto mock_cs = std::make_unique<MockClientChunkServerCommunicator>();

  // 保存指標以便後續設定 EXPECT_CALL (因為 unique_ptr 會被 move 走)
  auto* master_ptr = mock_master.get();
  auto* cs_ptr = mock_cs.get();

  std::string target_primary = "192.168.1.100:50052";
  std::vector<std::string> target_secondaries = {"192.168.3.100:50052",
                                                 "192.168.4.100:50052"};

  // --- 劇本 1：Master 告知位置 ---
  EXPECT_CALL(*master_ptr, GetChunkLocation(_, _, _))
      .WillOnce([&](::grpc::ClientContext*,
                    const ::mini_fs::GetChunkLocationRequest&,
                    ::mini_fs::GetChunkLocationReply* response) {
        response->set_chunk_handle("mock-chunk-999");
        response->set_primary_location(target_primary);
        for (const auto& ip : target_secondaries)
          response->add_secondary_locations(ip);
        return ::grpc::Status::OK;
      });

  // --- 劇本 2：Data Flow (PushData) ---
  EXPECT_CALL(*cs_ptr, PushData(_, _, _, _))
      .Times(1)  // 🚀 線性管線下，Client 真的只會主動 Push 1 次！
      .WillOnce([](const std::string& chunkserver_ip,
                   grpc::ClientContext* context,
                   const ::mini_fs::PushDataRequest& request,
                   ::mini_fs::PushDataReply* reply) {
        // 1. 驗證 Client 是否真的只把資料倒給第一台機器 (Head Node)
        EXPECT_EQ(chunkserver_ip, "192.168.1.100:50052");

        // 2. 驗證 Client 有沒有正確打包下游接力名單 (Ticket 的核心 AC)
        // 扣除第一台，應該剩下 2 台 Secondary 需要接力
        EXPECT_EQ(request.downstream_replicas_size(), 2);
        EXPECT_EQ(request.downstream_replicas(0), "192.168.3.100:50052");
        EXPECT_EQ(request.downstream_replicas(1), "192.168.4.100:50052");

        // 3. 驗證控制代號與資料是否完好
        EXPECT_FALSE(request.data_id().empty());
        EXPECT_EQ(request.data(), "Hello World!");

        // 假裝這台 ChunkServer 成功收下，管線暢通
        reply->set_success(true);
        return ::grpc::Status::OK;
      });

  // --- 劇本 3：Control Flow (WriteChunk) ---
  // 預期只會對 Primary 下指令
  EXPECT_CALL(*cs_ptr, WriteChunk(target_primary, _, _, _))
      .WillOnce([](const std::string&, ::grpc::ClientContext*,
                   const ::mini_fs::WriteChunkRequest& req,
                   ::mini_fs::WriteChunkReply* response) {
        EXPECT_EQ(req.chunk_handle(), "mock-chunk-999");
        // 注意：新版 WriteChunkRequest 沒有 .data() 了，我們驗證 offset
        EXPECT_EQ(req.offset(), 0);
        response->set_success(true);
        response->set_bytes_written(12);
        return ::grpc::Status::OK;
      });

  // 注入 Mock 並執行
  mini_fs::Client test_client(std::move(mock_master), std::move(mock_cs),
                              "TestClient", 0);
  std::ostringstream dummy_out;
  CommandLineInterface cli(test_client, dummy_out);

  cli.ExecuteLine("write /docs/my_file.txt Hello World!");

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
}  // namespace mini_fs
