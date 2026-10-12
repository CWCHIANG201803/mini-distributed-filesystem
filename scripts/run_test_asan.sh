#!/bin/bash
set -e

# 1. 自動定位專案根目錄
SCRIPT_PATH="$(readlink -f "${BASH_SOURCE[0]}")"
SCRIPT_DIR="$(dirname "${SCRIPT_PATH}")"
PROJECT_ROOT="$(dirname "${SCRIPT_DIR}")"
cd "$PROJECT_ROOT"

# 2. 強制綁定 LLVM / Clang 工具鏈
export CC=clang
export CXX=clang++

# 3. 建立並配置專屬的 build_asan 目錄
BUILD_DIR="${PROJECT_ROOT}/build_asan"
echo "🔧 Configuring CMake for ASan in ${BUILD_DIR}..."

cmake -S . -B "$BUILD_DIR" \
    -DCMAKE_BUILD_TYPE=Debug \
    -DCMAKE_TOOLCHAIN_FILE=/home/vscode/vcpkg/scripts/buildsystems/vcpkg.cmake \
    -DENABLE_SANITIZER=address

# 4. 增量編譯
echo "🔨 Building targets under ASan..."
cmake --build "$BUILD_DIR" -j "$(nproc)"

# 5. ASan 執行期環境變數設定
# - detect_leaks=1: 開啟 LeakSanitizer 偵測記憶體洩漏
# - symbolize=1: 確保印出符號與原始碼行號
# - abort_on_error=1: 遇到越界或 UAF 時立即中斷
export ASAN_OPTIONS="detect_leaks=1:symbolize=1:abort_on_error=1:color=always"

# 6. 依據測試金字塔執行測試
echo "🧪 Running Unit Tests under ASan..."
"$BUILD_DIR/mini_fs_unit_tests"

echo "🧪 Running Integration Tests under ASan..."
"$BUILD_DIR/mini_fs_integration_tests"

echo "✅ All ASan test suites passed cleanly!"