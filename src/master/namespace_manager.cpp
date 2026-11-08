#include "namespace_manager.h"

#include <sstream>

#include "utils/logger.h"

namespace mini_fs {
namespace fs = std::filesystem;

NamespaceManager::NamespaceManager() {
  root_ = std::make_unique<MetadataNode>();
  root_->type = NodeType::DIRECTORY;
}

std::vector<std::string> NamespaceManager::SplitPath(const std::string& path) {
  std::vector<std::string> parts;
  std::stringstream ss(path);
  std::string item;
  while (std::getline(ss, item, '/')) {
    if (!item.empty()) {
      parts.push_back(item);
    }
  }
  return parts;
}

MetadataNode* NamespaceManager::FindNode(const std::string& path) {
  std::shared_lock<std::shared_mutex> lock(tree_mtx_);
  return FindNodeInternal(path);
}

MetadataNode* NamespaceManager::FindNodeInternal(const std::string& path) {
  std::vector<std::string> tokens = SplitPath(path);

  MetadataNode* curNode = root_.get();
  int n = tokens.size();
  for (int idx = 0; idx < n; ++idx) {
    std::string token = tokens[idx];
    if (!curNode->children.count(token)) return nullptr;

    curNode = curNode->children.at(token).get();
  }
  return curNode;
}

MetadataNode* NamespaceManager::CreateNode(const std::string& path,
                                           NodeType type) {
  std::unique_lock<std::shared_mutex> lock(tree_mtx_);
  std::vector<std::string> tokens = SplitPath(path);

  MetadataNode* curNode = root_.get();
  int n = tokens.size();
  for (int idx = 0; idx < n; ++idx) {
    std::string token = tokens[idx];
    if (!curNode->children.count(token)) {
      curNode->children.insert({token, std::make_unique<MetadataNode>()});
      curNode->children.at(token)->type =
          (idx == n - 1) ? type : NodeType::DIRECTORY;
    }
    curNode = curNode->children.at(token).get();
  }

  return curNode;
}

bool NamespaceManager::DeleteNode(const std::string& path, uint64_t timestamp) {
  // check if the path exists
  // we don't want to touch real file system, and just search over the data
  // structure only
  std::unique_lock<std::shared_mutex> lock(tree_mtx_);

  fs::path p = path;
  std::string file_name =
      p.filename().string();  // may be dir or file , need to test
  std::string dir_path = p.parent_path().string();

  MetadataNode* parent_node = FindNodeInternal(dir_path);
  if (!parent_node || parent_node->type != NodeType::DIRECTORY) {
    return false;
  }

  // 2. 檢查檔案是否存在於父節點下，且明確是一個檔案
  auto it = parent_node->children.find(file_name);
  if (it == parent_node->children.end() ||
      it->second->type == NodeType::DIRECTORY) {
    return false;  // 找不到檔案，或該目標是個資料夾
  }

  // 3. 🪄 C++17 Extract 零分配改名魔法
  auto target_handle = parent_node->children.extract(it);

  // 使用傳入的 timestamp，確保測試可預測性
  std::string deleted_file_name =
      "~deleted_" + std::to_string(timestamp) + "_" + file_name;

  target_handle.key() = deleted_file_name;  // 直接修改 Handle 的 Key
  parent_node->children.insert(
      std::move(target_handle));  // 原封不動塞回 Map 中

  LOG_DEBUG("The file " << file_name << " has been hidden as "
                        << deleted_file_name);

  std::string full_hidden_path =
      (dir_path == "/" ? "" : dir_path) + "/" + deleted_file_name;
  // push to the queue
  trash_queue_.push({full_hidden_path, timestamp});

  // successfully confirmed the node is file to be deleted
  return true;
}

std::vector<std::string> NamespaceManager::SweepTrash(
    uint64_t current_timestamp, uint64_t ttl_seconds) {
  std::unique_lock<std::shared_mutex> lock(tree_mtx_);
  std::vector<std::string> orphan_chunks;

  // 只要佇列不為空，且最前端的檔案已經過期
  while (!trash_queue_.empty()) {
    auto [hidden_path, deleted_time] = trash_queue_.front();

    if (current_timestamp - deleted_time < ttl_seconds) {
      break;
    }

    trash_queue_.pop();

    // 尋找並徹底刪除該節點
    fs::path p = hidden_path;
    std::string file_name = p.filename().string();
    std::string dir_path = p.parent_path().string();

    MetadataNode* parent = FindNodeInternal(dir_path);
    if (!parent || parent->type != NodeType::DIRECTORY) {
      continue;
    }

    auto it = parent->children.find(file_name);
    if (it != parent->children.end()) {
      // Extract all chunk handles before permanent deletion
      for (const std::string& chunk_handle : it->second->chunk_handles) {
        orphan_chunks.push_back(chunk_handle);
      }

      // Permanently destroy the MetadataNode and reclaim RAM
      parent->children.erase(it);
      LOG_DEBUG("Permanently deleted metadata for: " << hidden_path);
    }
  }

  return orphan_chunks;
}

uint64_t NamespaceManager::GetNextTrashExpiryTime(uint64_t ttl_seconds) {
  std::shared_lock<std::shared_mutex> lock(tree_mtx_);
  if (trash_queue_.empty()) {
    return 0;  // 代表目前沒有垃圾
  }
  return trash_queue_.front().second + ttl_seconds;
}

bool NamespaceManager::CreateSnapshot(
    const std::string& src_path, const std::string& target_path,
    std::vector<std::string>& out_copied_chunks) {
  std::string src_file_name = fs::path(src_path).filename().string();
  std::string src_dir_path = fs::path(src_path).parent_path().string();

  MetadataNode* src_parent_node = FindNodeInternal(src_dir_path);
  if (!src_parent_node || src_parent_node->type != NodeType::DIRECTORY) {
    return false;
  }

  auto it = src_parent_node->children.find(src_file_name);
  if (it == src_parent_node->children.end()) {
    return false;
  }

  std::string target_file_name = fs::path(target_path).filename().string();
  std::string target_dir_path = fs::path(target_path).parent_path().string();
  if ((target_dir_path == src_dir_path)) {
    if (target_file_name == src_file_name) {
      return false;
    }
    {
      std::unique_lock<std::shared_mutex> lock(tree_mtx_);

      auto target_handle = src_parent_node->children.extract(it);
      target_handle.key() = target_file_name;
      src_parent_node->children.insert(std::move(target_handle));
      out_copied_chunks =
          src_parent_node->children.at(target_file_name)->chunk_handles;
    }
    return true;
  }
  return false;
}

std::unique_ptr<MetadataNode> NamespaceManager::CloneNode(
    MetadataNode* src_node, std::vector<std::string>& out_copied_chunks) {
  return nullptr;
}

}  // namespace mini_fs