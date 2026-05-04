#include "command_line_interface.h"

CommandLineInterface::CommandLineInterface(mini_fs::Client& client,
                                           std::ostream& out)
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
    std::getline(ss >> std::ws, data);  // 抓取剩下的字串，並忽略開頭空白

    std::string chunk_handle;
    std::string primary_ip;
    std::vector<std::string> secondary_ips;
    if (client_.GetChunkLocationFromMaster(filename, 0, chunk_handle,
                                           primary_ip, secondary_ips) &&
        !secondary_ips.empty()) {
      if (client_.WriteChunk(chunk_handle, primary_ip, 0, data)) {
        out_ << "[SUCCESS] Wrote " << data.length() << " bytes to " << filename
             << "\n";
      } else {
        out_ << "[ERROR] Failed to write data to ChunkServer.\n";
      }
    } else {
      out_ << "[ERROR] Could not get location for " << filename << "\n";
    }
  };

  // read chunk
  cmd_map_["read"] = [this](std::stringstream& ss) {
    std::string filename;
    int offset, length;
    if (!(ss >> filename >> offset >> length)) {
      out_ << "Usage: read <filename> <offset> <length>\n";
      return;
    }

    std::string chunk_handle;
    std::string primary_ip;
    std::vector<std::string> secondary_ips;
    std::string out_data;
    if (client_.GetChunkLocationFromMaster(filename, 0, chunk_handle,
                                           primary_ip, secondary_ips) &&
        !secondary_ips.empty()) {
      if (client_.FetchDataFromChunkServer(primary_ip, chunk_handle, offset,
                                           length, out_data)) {
        out_ << "[DATA] " << out_data << "\n";
      } else {
        out_ << "[ERROR] Failed to read data from ChunkServer.\n";
      }
    } else {
      out_ << "[ERROR] Could not get location for " << filename << "\n";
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
