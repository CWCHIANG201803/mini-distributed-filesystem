#include "chunk_manager.h"

namespace mini_fs {
ChunkManager::ChunkManager() {}

std::string ChunkManager::AllocateNewChunk(
    const std::vector<std::string>& chosen_servers) {
  return "";
}

std::optional<std::vector<std::string>> ChunkManager::GetReplicas(
    const std::string& file_name) const {
  return std::nullopt;
}

void ChunkManager::DecrementRefCount(const std::vector<std::string>& handles) {
  return;
}

void ChunkManager::IncrementRefCount(const std::vector<std::string>& handles) {
  return;
}
std::vector<std::string> ChunkManager::PopOrphanChunks(uint32_t refCnt) {
  return {};
}
void ChunkManager::UpdateLease(const std::string& chunk_handle,
                               LeaseInfo& info) {
  return;
}
std::optional<LeaseInfo> ChunkManager::GetLease(
    const std::string& chunk_handle) {
  return std::nullopt;
}
}  // namespace mini_fs