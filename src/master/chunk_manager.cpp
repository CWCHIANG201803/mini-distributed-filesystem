#include "chunk_manager.h"

#include <charconv>  // std::from_chars

namespace mini_fs {
ChunkManager::ChunkManager() : next_chunk_handle_(1000) {}

std::string ChunkManager::AllocateNewChunk(
    const std::vector<std::string>& chosen_servers) {
  if (chosen_servers.size() < 3) {
    return "";
  }

  uint64_t handle = next_chunk_handle_.fetch_add(1);
  std::string handle_str = "ch-" + std::to_string(handle);

  {
    std::unique_lock<std::shared_mutex> lock(mtx_);
    for (const auto& loc : chosen_servers) {
      chunk_replica_map_[handle_str].push_back(loc);
    }

    chunk_ref_counts_[handle_str] = 1;
  }

  return handle_str;
}

std::optional<std::vector<std::string>> ChunkManager::GetReplicas(
    const std::string& chunk_handle) {
  std::shared_lock<std::shared_mutex> lock(mtx_);

  auto it = chunk_replica_map_.find(chunk_handle);
  if (it == chunk_replica_map_.end() || it->second.empty()) {
    return std::nullopt;
  }

  return it->second;
}

void ChunkManager::DecrementRefCount(
    const std::vector<std::string>& chunk_handles) {
  std::unique_lock<std::shared_mutex> lock(mtx_);
  for (const auto& chunk_handle : chunk_handles) {
    auto it = chunk_ref_counts_.find(chunk_handle);

    if (it == chunk_ref_counts_.end() || it->second <= 0) {
      continue;
    }

    it->second--;

    if (it->second <= 1) {
      // when the snapshot is ongoing, the reference count must be >=2.
      // If that is 1, which means no snapshot is ongoing or the file was
      // undergoing snapshotting and soon it is deleted.
      snapshot_pending_chunks_.erase(chunk_handle);
    }

    if (it->second == 0) {
      orphan_chunks_pool_.push_back(chunk_handle);
      chunk_replica_map_.erase(chunk_handle);
      chunk_leases_.erase(chunk_handle);
      chunk_ref_counts_.erase(chunk_handle);
    }
  }
}

void ChunkManager::IncrementRefCount(
    const std::vector<std::string>& chunk_handles) {
  std::unique_lock<std::shared_mutex> lock(mtx_);
  for (const auto& chunk_handle : chunk_handles) {
    if (!chunk_replica_map_.count(chunk_handle)) {
      continue;
    }
    chunk_ref_counts_[chunk_handle]++;
  }
}

std::vector<std::string> ChunkManager::PopOrphanChunks(uint32_t limit) {
  std::vector<std::string> orphans;
  {
    std::unique_lock<std::shared_mutex> lock(mtx_);
    while (!orphan_chunks_pool_.empty() && orphans.size() < limit) {
      orphans.push_back(orphan_chunks_pool_.front());
      orphan_chunks_pool_.pop_front();
    }
  }
  return orphans;
}

void ChunkManager::UpdateLease(const std::string& chunk_handle,
                               const LeaseInfo& info) {
  // chunk_leases_
  {
    std::unique_lock<std::shared_mutex> lock(mtx_);
    if (!chunk_replica_map_.count(chunk_handle)) {
      return;
    }

    chunk_leases_[chunk_handle] = info;
  }
}
std::optional<LeaseInfo> ChunkManager::GetLease(
    const std::string& chunk_handle) {
  std::shared_lock<std::shared_mutex> lock(mtx_);
  auto it = chunk_leases_.find(chunk_handle);
  if (it == chunk_leases_.end()) {
    return std::nullopt;
  }
  return it->second;
}

void ChunkManager::RestoreChunk(
    const std::string& chunk_handle,
    const std::vector<std::string>& chosen_servers) {
  // the handle and chosen_servers already exists
  std::unique_lock<std::shared_mutex> lock(mtx_);

  chunk_replica_map_[chunk_handle] = chosen_servers;

  chunk_ref_counts_[chunk_handle] = 1;
  if (chunk_handle.starts_with("ch-")) {
    uint64_t id = 0;
    const char* start = chunk_handle.data() + 3;
    const char* end = chunk_handle.data() + chunk_handle.size();

    // std::from_chars 不會拋出例外，而是透過回傳的 errc 來表示狀態
    auto [ptr, ec] = std::from_chars(start, end, id);

    if (ec != std::errc()) {  // std::errc() 代表成功無錯誤
      // 解析失敗時流程會自然跳過，實務上可以補一行 LOG_WARN 即可
      return;
    }
    uint64_t current = next_chunk_handle_.load();
    if (id >= current) {
      next_chunk_handle_.store(id + 1);
    }
  }
}

void ChunkManager::MarkSnapshotPending(
    const std::vector<std::string>& chunk_handles) {
  std::unique_lock<std::shared_mutex> lock(mtx_);
  for (const auto& handle : chunk_handles) {
    snapshot_pending_chunks_.insert(handle);
  }
}

bool ChunkManager::IsSnapshotPending(const std::string& chunk_handle) {
  std::shared_lock<std::shared_mutex> lock(mtx_);
  return snapshot_pending_chunks_.count(chunk_handle) > 0;
}

void ChunkManager::ClearSnapshotPending(const std::string& chunk_handle) {
  std::unique_lock<std::shared_mutex> lock(mtx_);
  snapshot_pending_chunks_.erase(chunk_handle);
}
}  // namespace mini_fs