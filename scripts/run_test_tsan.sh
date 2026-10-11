#!/bin/bash
set -e

# ==============================================================================
# Mini GFS - TSan Incremental Test Runner
# ==============================================================================

# 1. Get project root directory (using readlink -f to resolve)
SCRIPT_PATH="$(readlink -f "${BASH_SOURCE[0]}")"
SCRIPT_DIR="$(dirname "${SCRIPT_PATH}")"
PROJECT_ROOT="$(dirname "${SCRIPT_DIR}")"

# 2. Define an independent TSan build directory to avoid polluting the standard build/
BUILD_DIR="${PROJECT_ROOT}/build_tsan"
SUPPRESSIONS_FILE="${BUILD_DIR}/tsan_suppressions.txt"

# Automatically get the optimal number of CPU cores for compilation
CPU_CORES=$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 4)

echo "=========================================================="
echo "🧵 Mini GFS: Running ThreadSanitizer (Incremental Mode)"
echo "📂 Project Root : ${PROJECT_ROOT}"
echo "📦 TSan Build Dir: ${BUILD_DIR}"
echo "=========================================================="

# 3. Perform CMake Configure only on initial run or when cache is missing
if [ ! -f "${BUILD_DIR}/CMakeCache.txt" ]; then
    echo "⚙️  Initializing CMake configuration for TSan..."
    
    # 🌟 取得 vcpkg toolchain 路徑 (優先取環境變數，預設指向 DevContainer 路徑)
    VCPKG_TOOLCHAIN="${VCPKG_ROOT:-/home/vscode/vcpkg}/scripts/buildsystems/vcpkg.cmake"

    cmake -S "${PROJECT_ROOT}" -B "${BUILD_DIR}" -G Ninja \
        -DCMAKE_BUILD_TYPE=Debug \
        -DCMAKE_C_COMPILER=clang \
        -DCMAKE_CXX_COMPILER=clang++ \
        -DCMAKE_TOOLCHAIN_FILE="${VCPKG_TOOLCHAIN}" \
        -DENABLE_SANITIZER=thread \
        -DCMAKE_EXPORT_COMPILE_COMMANDS=ON
else
    echo "⚡ Existing TSan build cache detected. Skipping full configure."
fi

# 4. Ensure suppressions file exists (filters out gRPC/Abseil internal false positives)
if [ ! -f "${SUPPRESSIONS_FILE}" ]; then
    cat << 'EOF' > "${SUPPRESSIONS_FILE}"
# TSan Suppressions for Third-Party Libraries (gRPC / Abseil)
race:^grpc_core::
race:^grpc_event_engine::
race:^absl::
race:^grpc::
race:^ares_
EOF
fi

# 5. Perform incremental build (compiles only the changed .cpp files)
echo "🔨 Building targets incrementally (-j ${CPU_CORES})..."
echo ${BUILD_DIR}
cmake --build "${BUILD_DIR}" -j "${CPU_CORES}"

# 6. Inject TSan runtime options
export TSAN_OPTIONS="suppressions=${SUPPRESSIONS_FILE} halt_on_error=1"

# 7. Execute test suites sequentially
echo ""
echo "🚀 [1/2] Running Unit Tests..."
"${BUILD_DIR}/mini_fs_unit_tests"

echo ""
echo "🚀 [2/2] Running Integration Tests..."
"${BUILD_DIR}/mini_fs_integration_tests"

# echo ""
# echo "🚀 [3/3] Running System Tests..."
# "${BUILD_DIR}/mini_fs_system_tests"

echo ""
echo "=========================================================="
echo "🎉 ALL TSan Tests Passed! No Data Race Detected!"
echo "=========================================================="
