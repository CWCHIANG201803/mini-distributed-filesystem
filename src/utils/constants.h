#pragma once
#include <cstddef>

namespace mini_fs::constants {

namespace master {
inline constexpr uint64_t TRASH_TTL_SECONDS = 60;
inline constexpr size_t MAX_PIGGYBACK_SIZE = 100;
inline constexpr uint64_t LEASE_TTL_SECONDS = 60;
}  // namespace master

namespace chunkserver {
inline constexpr size_t kMB = 1024 * 1024;
inline constexpr size_t kChunkSize = 64 * kMB;
}  // namespace chunkserver

namespace walmgr {
// for WAL
static constexpr uint64_t WAL_MAGIC = 0x4D494E4944534653;  // "MINIDSFS"
}  // namespace walmgr

}  // namespace mini_fs::constants
