# ==========================================
# Stage 1: 工廠機 (Builder) - 負責環境與靜態編譯
# ==========================================
FROM ubuntu:22.04 AS builder

# 1. 安裝 C++ 開發與編譯必備工具 (🚨 增加了 autoconf 等底層工具)
RUN apt-get update && apt-get install -y \
    build-essential cmake ninja-build git curl zip unzip tar pkg-config \
    autoconf automake libtool m4

# 2. 安裝與設定 vcpkg
ENV VCPKG_ROOT=/opt/vcpkg
ENV VCPKG_FORCE_SYSTEM_BINARIES=1 
RUN git clone https://github.com/microsoft/vcpkg.git $VCPKG_ROOT && \
    $VCPKG_ROOT/bootstrap-vcpkg.sh

# 🚨 終極魔法：手動為 M 系列晶片 (ARM64) 建立靜態編譯設定檔 (Triplet)
RUN echo 'set(VCPKG_TARGET_ARCHITECTURE arm64)\nset(VCPKG_CRT_LINKAGE static)\nset(VCPKG_LIBRARY_LINKAGE static)\nset(VCPKG_CMAKE_SYSTEM_NAME Linux)\n' > $VCPKG_ROOT/triplets/community/arm64-linux-static.cmake

# 3. 把本地端的原始碼全部複製進工廠機
WORKDIR /app
COPY . /app

# 4. 執行 CMake 設定與靜態編譯
RUN cmake -B build -G Ninja \
    -DCMAKE_TOOLCHAIN_FILE=$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake \
    -DVCPKG_TARGET_TRIPLET=arm64-linux-static \
    -DCMAKE_BUILD_TYPE=Release

# 5. 正式編譯 master 與 chunkserver
RUN cmake --build build --target main

# ==========================================
# Stage 2: 生產機 (Runner) 保持不變
# ==========================================
FROM ubuntu:22.04 AS runner

WORKDIR /app


COPY --from=builder /app/build/main /app/main
# COPY --from=builder /app/build/master /app/master
# COPY --from=builder /app/build/chunkserver /app/chunkserver
# COPY --from=builder /app/build/client /app/client

RUN chmod +x /app/main
# RUN chmod +x /app/master /app/chunkserver /app/client