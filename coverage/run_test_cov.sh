#!/bin/bash

# 1. 🌟 強制綁定 LLVM / Clang 工具鏈 🌟
export CC=clang
export CXX=clang++

# 2. 獲取腳本所在的絕對路徑，並切換到專案根目錄執行 CMake
# 這樣不論你在哪裡執行這個 script，路徑都不會跑掉
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

# 2. 徹底清空舊檔案
rm -rf build/
mkdir build

# 3. 🌟 注入 Debug 模式與 vcpkg 🌟
# (注意：請確保 CMakeLists.txt 裡沒有 add_link_options("-fuse-ld=lld"))
cmake -S . -B build \
  -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_TOOLCHAIN_FILE=/home/vscode/vcpkg/scripts/buildsystems/vcpkg.cmake \
  -DENABLE_COVERAGE=ON

# 4. 編譯 (Clang 比較省記憶體，你可以試試 -j 2，如果 OOM 再降回 -j 1)
cmake --build build

# 5. 確保計數器歸零
find build -name "*.gcda" -delete

# 6. 獨立執行所有測試
./build/mini_fs_unit_tests
./build/mini_fs_integration_tests
./build/mini_fs_system_tests

# 8. 🌟 使用 LLVM 的 gcov 相容工具來解析數據 🌟
# 關鍵改動：--gcov-tool 必須指向現行位置 "$SCRIPT_DIR/llvm-gcov.sh"
lcov --capture --directory build --output-file build/coverage.info --gcov-tool "$SCRIPT_DIR/llvm-gcov.sh"
lcov --remove build/coverage.info '/usr/*' '*/vcpkg_installed/*' '*/tests/*' --output-file build/coverage_filtered.info
genhtml build/coverage_filtered.info --output-directory build/coverage_report

# 9. 啟動 Server (自動清理舊的 8080 行程)
echo "[INFO] Cleaning up any leftover server on port 8080..."
fuser -k 8080/tcp 2>/dev/null || true

echo "[INFO] Starting HTTP server on port 8080..."
python3 -m http.server 8080 --directory build/coverage_report