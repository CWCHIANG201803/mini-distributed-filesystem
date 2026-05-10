
#include <cstddef>

static const size_t kMB = 1024 * 1024;
static const size_t kChunkSize = 64 * kMB;

// for WAL (Mini Distributed File System)
static constexpr uint64_t WAL_MAGIC = 0x4D494E4944534653;  // "MINIDSFS"