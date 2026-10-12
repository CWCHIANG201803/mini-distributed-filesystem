#!/bin/bash
set -e

# ==============================================================================
# Mini GFS - Normal Build Runner (Incremental & Clean)
# ==============================================================================

# 1. 取得專案根目錄 (使用 readlink -f 解析真實絕對路徑)
SCRIPT_PATH="$(readlink -f "${BASH_SOURCE[0]}")"
SCRIPT_DIR="$(dirname "${SCRIPT_PATH}")"
PROJECT_ROOT="$(dirname "${SCRIPT_DIR}")"

# 2. 定義標準建置目錄
BUILD_DIR="${PROJECT_ROOT}/build"

# 自動獲取最佳編譯核心數
CPU_CORES=$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 4)

echo "=========================================================="
echo "🚀 Mini GFS: Running Normal Build (Debug / No Sanitizer)"
echo "📂 Project Root : ${PROJECT_ROOT}"
echo "📦 Build Dir    : ${BUILD_DIR}"
echo "=========================================================="

# 3. 僅在初次建置或快取遺失時進行 CMake Configure
if [ ! -f "${BUILD_DIR}/CMakeCache.txt" ]; then
    echo "⚙️  Initializing CMake configuration for Normal Build..."
    
    # 取得 vcpkg 工具鏈路徑
    VCPKG_TOOLCHAIN="${VCPKG_ROOT:-/home/vscode/vcpkg}/scripts/buildsystems/vcpkg.cmake"

    cmake -S "${PROJECT_ROOT}" -B "${BUILD_DIR}" -G Ninja \
        -DCMAKE_BUILD_TYPE=Debug \
        -DCMAKE_C_COMPILER=clang \
        -DCMAKE_CXX_COMPILER=clang++ \
        -DCMAKE_TOOLCHAIN_FILE="${VCPKG_TOOLCHAIN}" \
        -DENABLE_SANITIZER="" \
        -DENABLE_COVERAGE=OFF \
        -DCMAKE_EXPORT_COMPILE_COMMANDS=ON
else
    echo "⚡ Existing build cache detected. Skipping full configure."
fi

# 4. 執行增量編譯
echo "🔨 Building targets (-j ${CPU_CORES})..."
cmake --build "${BUILD_DIR}" -j "${CPU_CORES}"

echo ""
echo "=========================================================="
echo "✅ Normal Build Completed Successfully!"
echo "   Run tests via: ${BUILD_DIR}/mini_fs_unit_tests"
echo "=========================================================="