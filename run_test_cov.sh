#!/bin/bash

# 1. 🌟 強制綁定 LLVM / Clang 工具鏈 🌟
export CC=clang
export CXX=clang++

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
cmake --build build -j 2

# 5. 確保計數器歸零
find build -name "*.gcda" -delete

# 6. 獨立執行所有測試
./build/mini_ds_unit_test
./build/mini_ds_integration_test
./build/mini_ds_system_tests

# 7. 🌟 使用 LLVM 的 gcov 相容工具來解析數據 🌟
# 確保你的 llvm-gcov.sh 裡面寫的是: exec llvm-cov gcov "$@"
lcov --capture --directory build --output-file build/coverage.info --gcov-tool $(pwd)/llvm-gcov.sh
lcov --remove build/coverage.info '/usr/*' '*/vcpkg_installed/*' '*/tests/*' --output-file build/coverage_filtered.info
genhtml build/coverage_filtered.info --output-directory build/coverage_report

# 8. 啟動 Server (記得用無痕視窗看！)
python3 -m http.server 8080 --directory build/coverage_report