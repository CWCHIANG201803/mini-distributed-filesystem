#include <functional>
#include <iostream>
#include <memory>  // 給 std::make_unique 用
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

#include "client.h"
#include "utils/logger.h"

using CommandHandler = std::function<void(std::stringstream&)>;

namespace mini_fs {
class CommandLineInterface {
 public:
  // 依賴注入：傳入 Client 和負責輸出的 ostream (預設為 std::cout)
  CommandLineInterface(Client& client, std::ostream& out = std::cout);
  // 🌟 回傳 bool：true 代表繼續執行，false 代表結束程式
  bool ExecuteLine(const std::string& line);

 private:
  Client& client_;
  std::ostream& out_;
  std::unordered_map<std::string, CommandHandler> cmd_map_;
};

}  // namespace mini_fs
