

# Builder

FROM ubuntu:24.04 AS builder

ARG DEBIAN_FRONTEND=noninteractive
ARG BRPC_VERSION=1.8.0

ENV TZ=Asia/Shanghai

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    cmake \
    git \
    pkg-config \
    ca-certificates \
    libssl-dev \
    libgflags-dev \
    libprotobuf-dev \
    libprotoc-dev \
    protobuf-compiler \
    libleveldb-dev \
    libsnappy-dev \
    libspdlog-dev \
    libfmt-dev \
    libhiredis-dev \
    librdkafka-dev \
    libyaml-cpp-dev \
    libmariadb-dev \
    libmariadb-dev-compat \
    libboost-dev \
    zlib1g-dev \
    liblz4-dev \
    libzstd-dev \
    libsasl2-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app


# Build and install Muduo

COPY . /app
RUN cmake -S /app/third_party/muduo \
        -B /tmp/muduo-build \
        -DCMAKE_BUILD_TYPE=Release \
        -DMUDUO_BUILD_EXAMPLES=OFF \
        -DCMAKE_INSTALL_PREFIX=/usr/local \
    && cmake --build /tmp/muduo-build -j"$(nproc)" \
    && cmake --install /tmp/muduo-build \
    && ldconfig


# Build and install bRPC
# Keep static-link behavior consistent with the host build.

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

RUN mkdir -p /tmp/brpc-src \
    && curl -fL \
        --retry 5 \
        --retry-all-errors \
        --retry-delay 3 \
        --connect-timeout 30 \
        --max-time 900 \
        "https://archive.apache.org/dist/brpc/${BRPC_VERSION}/apache-brpc-${BRPC_VERSION}-src.tar.gz" \
        -o /tmp/brpc.tar.gz \
    && tar -xzf /tmp/brpc.tar.gz \
        --strip-components=1 \
        -C /tmp/brpc-src \
    && cmake -S /tmp/brpc-src -B /tmp/brpc-build \
        -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_INSTALL_PREFIX=/usr/local \
        -DLINK_SO=OFF \
        -DWITH_DEBUG_SYMBOLS=OFF \
        -DBUILD_UNIT_TESTS=OFF \
    && cmake --build /tmp/brpc-build -j"$(nproc)" \
    && cmake --install /tmp/brpc-build \
    && rm -rf /tmp/brpc-src /tmp/brpc-build /tmp/brpc.tar.gz \
    && ldconfig


# Build game_gateway and game_server


RUN cmake -S /app -B /app/build-docker \
        -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_PREFIX_PATH=/usr/local \
    && cmake --build /app/build-docker \
        --target game_gateway game_server \
        -j"$(nproc)" \
    && test -x /app/build-docker/game_gateway \
    && test -x /app/build-docker/game_server



# Common runtime

FROM ubuntu:24.04 AS runtime-base

ARG DEBIAN_FRONTEND=noninteractive

ENV TZ=Asia/Shanghai

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    libssl3 \
    libgflags2.2 \
    libprotobuf32 \
    libleveldb1d \
    libsnappy1v5 \
    libhiredis1.1.0 \
    librdkafka1 \
    libyaml-cpp0.8 \
    libmariadb3 \
    libspdlog1.12 \
    libfmt9 \
    zlib1g \
    liblz4-1 \
    libzstd1 \
    libsasl2-2 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

RUN mkdir -p /app/bin /app/config /app/logs



# Gateway runtime

FROM runtime-base AS gateway-runtime

COPY --from=builder \
    /app/build-docker/game_gateway \
    /app/bin/game_gateway

RUN set -eu; \
    if ldd /app/bin/game_gateway | grep -q "not found"; then \
        echo "ERROR: game_gateway has missing shared libraries"; \
        ldd /app/bin/game_gateway; \
        exit 1; \
    fi

EXPOSE 8080 9090

CMD ["/app/bin/game_gateway"]



# GameServer runtime

FROM runtime-base AS gameserver-runtime

COPY --from=builder \
    /app/build-docker/game_server \
    /app/bin/game_server

RUN set -eu; \
    if ldd /app/bin/game_server | grep -q "not found"; then \
        echo "ERROR: game_server has missing shared libraries"; \
        ldd /app/bin/game_server; \
        exit 1; \
    fi

EXPOSE 9000

CMD ["/app/bin/game_server"]
