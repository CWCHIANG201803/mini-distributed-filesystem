#include "command_line_interface.h"

namespace mini_fs {
CommandLineInterface::CommandLineInterface(Client& client, std::ostream& out)
    : client_(client), out_(out) {
  // create file
  cmd_map_["create"] = [this](std::stringstream& ss) {
    std::string filename;
    if (!(ss >> filename)) {
      out_ << "Usage: create <filename>\n";
      return;
    }
    if (client_.CreateFile(filename)) {
      out_ << "[SUCCESS] File " << filename << " created.\n";
    } else {
      out_ << "[ERROR] Failed to create file.\n";
    }
  };

  // write file
  cmd_map_["write"] = [this](std::stringstream& ss) {
    std::string filename, data;
    if (!(ss >> filename)) {
      out_ << "Usage: write <filename> <data_string>\n";
      return;
    }
    std::getline(ss >> std::ws, data);  // 抓取剩下的字串

    // 🌟 關鍵改動：直接調用封裝好的 Write API
    // 在簡單的 CLI 中，我們預設從 offset 0 開始寫入
    size_t offset = 0;
    ::grpc::Status status = client_.WriteFile(filename, data, offset);

    if (status.ok()) {
      out_ << "[SUCCESS] Wrote " << data.length() << " bytes to " << filename
           << "\n";
    } else {
      // 透過 gRPC Status 拿到詳細的錯誤訊息，這比單純的 bool 好用多了
      out_ << "[ERROR] Write failed: " << status.error_message()
           << " (Code: " << status.error_code() << ")\n";
    }
  };

  // read chunk
  cmd_map_["read"] = [this](std::stringstream& ss) {
    std::string file_name;
    int offset, length;
    if (!(ss >> file_name >> offset >> length)) {
      out_ << "Usage: read <filename> <offset> <length>\n";
      return;
    }

    std::string chunk_handle;
    std::string primary_ip;
    std::vector<std::string> secondary_ips;
    std::string out_data;

    ::grpc::Status status =
        client_.ReadFile(file_name, offset, length, out_data);

    if (status.ok()) {
      out_ << "[SUCCESS] Read " << out_data.size() << " bytes from "
           << file_name << "\n";
      out_ << "The read content: " << out_data << "\n";
    } else {
      // 透過 gRPC Status 拿到詳細的錯誤訊息，這比單純的 bool 好用多了
      out_ << "[ERROR] Read failed: " << status.error_message()
           << " (Code: " << status.error_code() << ")\n";
    }
  };

  cmd_map_["snapshot"] = [this](std::stringstream& ss) {
    std::string source_path, target_path;
    if (!(ss >> source_path >> target_path)) {
      out_ << "Usage: snapshot <source_path> <target_path>\n";
      return;
    }

    ::grpc::Status status = client_.Snapshot(source_path, target_path);
    if (status.ok()) {
      out_ << "[SUCCESS] Snapshot created from " << source_path << " to "
           << target_path << "\n";
    } else {
      out_ << "[ERROR] Snapshot failed: " << status.error_message()
           << " (Code: " << status.error_code() << ")\n";
    }
  };
}

bool CommandLineInterface::ExecuteLine(const std::string& line) {
  if (line.empty()) return true;
  std::stringstream ss(line);
  std::string command;
  ss >> command;

  // 內建指令處理
  if (command == "exit" || command == "quit") {
    out_ << "Bye!\n";
    return false;  // 通知外部迴圈中斷
  }

  auto it = cmd_map_.find(command);
  if (it != cmd_map_.end()) {
    it->second(ss);
  } else {
    out_ << "Unknown command: " << command << "\n";
  }

  return true;  // 預設繼續執行
}
}  // namespace mini_fs