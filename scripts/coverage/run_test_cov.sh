#!/bin/bash
set -e

# 1. 強制綁定 LLVM / Clang 工具鏈
export CC=clang
export CXX=clang++

# 2. 精準定位：因位於 scripts/coverage/，專案根目錄需往上退兩層
SCRIPT_PATH="$(readlink -f "${BASH_SOURCE[0]}")"
SCRIPT_DIR="$(dirname "${SCRIPT_PATH}")"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$PROJECT_ROOT"

# 3. 指定專屬 build_cov 目錄
BUILD_DIR="${PROJECT_ROOT}/build_cov"
mkdir -p "$BUILD_DIR"

# 4. 配置 CMake (已存在快取時增量跳過)
cmake -S "$PROJECT_ROOT" -B "$BUILD_DIR" \
  -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_TOOLCHAIN_FILE=/home/vscode/vcpkg/scripts/buildsystems/vcpkg.cmake \
  -DENABLE_COVERAGE=ON

# 5. 平行增量編譯
cmake --build "$BUILD_DIR" -j "$(nproc)"

# 6. 歸零計數器數據，保留已編譯目標
find "$BUILD_DIR" -name "*.gcda" -delete
rm -f "$BUILD_DIR/coverage.info" "$BUILD_DIR/coverage_filtered.info"

# 7. 依序執行測試套件收集數據
"$BUILD_DIR/mini_fs_unit_tests"
"$BUILD_DIR/mini_fs_integration_tests"
"$BUILD_DIR/mini_fs_system_tests"

# 8. 擷取覆蓋率 (llvm-gcov.sh 就在同一目錄 SCRIPT_DIR 下)
lcov --capture --directory "$BUILD_DIR" \
     --output-file "$BUILD_DIR/coverage.info" \
     --gcov-tool "$SCRIPT_DIR/llvm-gcov.sh"

# 過濾外部標頭檔、Protobuf 生成檔與測試碼
lcov --remove "$BUILD_DIR/coverage.info" \
     '/usr/*' \
     '*/vcpkg_installed/*' \
     '*/tests/*' \
     '*.pb.cc' \
     '*.pb.h' \
     --output-file "$BUILD_DIR/coverage_filtered.info"

# 產生 HTML 報表
genhtml "$BUILD_DIR/coverage_filtered.info" \
        --output-directory "$BUILD_DIR/coverage_report"

# 9. 啟動本機伺服器
echo "[INFO] Cleaning up leftover server on port 8080..."
fuser -k 8080/tcp 2>/dev/null || true

echo "[INFO] Starting HTTP server on port 8080..."
python3 -m http.server 8080 --directory "$BUILD_DIR/coverage_report"