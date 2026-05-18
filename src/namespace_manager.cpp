#include "namespace_manager.h"

#include <sstream>

using namespace mini_fs;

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
  // TODO: 實作向下尋找邏輯
  return nullptr;
}

MetadataNode* NamespaceManager::CreateNode(const std::string& path,
                                           NodeType type) {
  std::unique_lock<std::shared_mutex> lock(tree_mtx_);
  // TODO: 實作自動建立路徑與節點邏輯
  return nullptr;
}
