#pragma once

#include <atomic>
#include <deque>
#include <memory>
#include <mutex>  // std::unique_lock
#include <optional>
#include <shared_mutex>  // std::shared_mutex
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "lease_info.h"

namespace mini_fs {

class ChunkManager {
 public:
  ChunkManager();
  std::string AllocateNewChunk(const std::vector<std::string>& chosen_servers);
  std::optional<std::vector<std::string>> GetReplicas(
      const std::string& chunk_handle);
  void DecrementRefCount(const std::vector<std::string>& handles);
  void IncrementRefCount(const std::vector<std::string>& handles);
  std::vector<std::string> PopOrphanChunks(uint32_t limit);
  void UpdateLease(const std::string& chunk_handle, const LeaseInfo& info);
  std::optional<LeaseInfo> GetLease(const std::string& chunk_handle);
  void RestoreChunk(const std::string& handle,
                    const std::vector<std::string>& chosen_servers);

  void MarkSnapshotPending(const std::vector<std::string>& handles);
  bool IsSnapshotPending(const std::string& chunk_handle);
  void ClearSnapshotPending(const std::string& chunk_handle);

 private:
  std::shared_mutex mtx_;
  std::atomic<uint64_t> next_chunk_handle_;

  // 核心資料表
  std::unordered_map<std::string, std::vector<std::string>> chunk_replica_map_;
  std::unordered_map<std::string, LeaseInfo> chunk_leases_;

  // 🌟 新增：CoW 的靈魂，追蹤 Chunk 被多少個 File 參照
  // key: chunk_handle, value: ref_count
  std::unordered_map<std::string, uint32_t> chunk_ref_counts_;

  std::unordered_set<std::string> snapshot_pending_chunks_;

  // 已經沒有任何 File 參照的孤兒 Chunks，等待被 ChunkServer 清除
  std::deque<std::string> orphan_chunks_pool_;
};
}  // namespace mini_fs