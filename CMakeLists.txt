
cmake_minimum_required(VERSION 3.10)
project(game_gateway)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wall -Wextra -fcoroutines")

# --------------------------
# 基础依赖
# --------------------------
find_package(Threads REQUIRED)
find_package(Protobuf REQUIRED)
find_package(yaml-cpp REQUIRED)
find_package(spdlog REQUIRED)
find_package(fmt REQUIRED)
find_package(OpenSSL REQUIRED)

# --------------------------
# Apache bRPC
# --------------------------
find_path(BRPC_INCLUDE_DIR
    NAMES brpc/channel.h
    PATHS
        /usr/local/include
        /usr/include
)

find_library(BRPC_LIBRARY
    NAMES brpc
    PATHS
        /usr/local/lib
        /usr/local/lib64
        /usr/lib
        /usr/lib64
)

if(NOT BRPC_INCLUDE_DIR OR NOT BRPC_LIBRARY)
    message(FATAL_ERROR
        "Apache bRPC not found. Install brpc headers and library first.")
endif()

# bRPC 静态库依赖 gflags
find_path(GFLAGS_INCLUDE_DIR
    NAMES gflags/gflags.h
    PATHS
        /usr/include
        /usr/local/include
)

find_library(GFLAGS_LIBRARY
    NAMES gflags
    PATHS
        /usr/lib
        /usr/lib64
        /usr/lib/x86_64-linux-gnu
        /usr/local/lib
)

if(NOT GFLAGS_INCLUDE_DIR OR NOT GFLAGS_LIBRARY)
    message(FATAL_ERROR
        "gflags not found. Install libgflags-dev first.")
endif()

# 创建 gflags 导入目标
add_library(gflags::gflags UNKNOWN IMPORTED)

set_target_properties(gflags::gflags PROPERTIES
    IMPORTED_LOCATION "${GFLAGS_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${GFLAGS_INCLUDE_DIR}"
)

# bRPC 可能使用的其他静态依赖
find_library(BRPC_LEVELDB_LIBRARY
    NAMES leveldb
    PATHS /usr/lib /usr/lib64 /usr/lib/x86_64-linux-gnu /usr/local/lib
)

find_library(BRPC_SNAPPY_LIBRARY
    NAMES snappy
    PATHS /usr/lib /usr/lib64 /usr/lib/x86_64-linux-gnu /usr/local/lib
)

find_package(ZLIB QUIET)

# 创建 bRPC 导入目标
add_library(brpc::brpc UNKNOWN IMPORTED)

set_target_properties(brpc::brpc PROPERTIES
    IMPORTED_LOCATION "${BRPC_LIBRARY}"
    IMPORTED_LINK_INTERFACE_LANGUAGES CXX
    INTERFACE_INCLUDE_DIRECTORIES "${BRPC_INCLUDE_DIR}"
)

# 静态 bRPC 的依赖必须在 libbrpc.a 后
set(BRPC_LINK_DEPENDENCIES
    gflags::gflags
    protobuf::libprotobuf
    OpenSSL::SSL
    OpenSSL::Crypto
    Threads::Threads
)

if(BRPC_LEVELDB_LIBRARY)
    list(APPEND BRPC_LINK_DEPENDENCIES "${BRPC_LEVELDB_LIBRARY}")
endif()

if(BRPC_SNAPPY_LIBRARY)
    list(APPEND BRPC_LINK_DEPENDENCIES "${BRPC_SNAPPY_LIBRARY}")
endif()

if(ZLIB_FOUND)
    list(APPEND BRPC_LINK_DEPENDENCIES ZLIB::ZLIB)
endif()

list(APPEND BRPC_LINK_DEPENDENCIES
    ${CMAKE_DL_LIBS}
    rt
)

set_target_properties(brpc::brpc PROPERTIES
    INTERFACE_LINK_LIBRARIES "${BRPC_LINK_DEPENDENCIES}"
)

message(STATUS "bRPC include: ${BRPC_INCLUDE_DIR}")
message(STATUS "bRPC library: ${BRPC_LIBRARY}")
message(STATUS "gflags library: ${GFLAGS_LIBRARY}")
message(STATUS "Protobuf library: ${Protobuf_LIBRARIES}")

# --------------------------
# GameServer RPC Protobuf
# --------------------------

protobuf_generate_cpp(
    GAME_SERVER_PROTO_SRCS
    GAME_SERVER_PROTO_HDRS
    ${CMAKE_CURRENT_SOURCE_DIR}/proto/game_server.proto
)

add_library(game_server_proto
    ${GAME_SERVER_PROTO_SRCS}
    ${GAME_SERVER_PROTO_HDRS}
)

target_include_directories(game_server_proto
    PUBLIC
    ${CMAKE_CURRENT_BINARY_DIR}
)

target_link_libraries(game_server_proto
    PUBLIC
    protobuf::libprotobuf
)

# --------------------------
# 全局头文件和第三方库目录
# --------------------------
#include_directories(include)
#include_directories(proto)
#include_directories(third_party/libco)
#link_directories(third_party/libco/build)
include_directories(include)
include_directories(proto)

# --------------------------
# libco
# --------------------------
add_subdirectory(third_party/libco EXCLUDE_FROM_ALL)

# --------------------------
# 公共基础库
# --------------------------
add_library(signal_handler src/common/signal_handler.cpp)
target_include_directories(signal_handler PUBLIC include)

add_library(config_manager src/common/config_manager.cpp)
add_library(context_holder src/common/context_holder.cpp)
add_library(trace src/common/trace.cpp)

target_link_libraries(config_manager yaml-cpp)

target_include_directories(config_manager PUBLIC include)
target_include_directories(context_holder PUBLIC include)
target_include_directories(trace PUBLIC include)

# --------------------------
# 公共配置模块
# --------------------------
add_library(common_config
    src/common/config.cpp
    src/config/config.cpp
)

target_link_libraries(common_config yaml-cpp)

add_library(logger src/common/logger.cpp)
target_link_libraries(logger spdlog::spdlog)
target_include_directories(logger PUBLIC include)

# --------------------------
# 限流模块
# --------------------------
add_library(limiter
    src/middleware/limiter/token_bucket.cpp
)
target_include_directories(limiter PUBLIC include)

# --------------------------
# 熔断模块
# --------------------------
add_library(breaker
    src/middleware/breaker/circuit_breaker.cpp
)
target_include_directories(breaker PUBLIC include)

# --------------------------
# UDP 服务模块
# --------------------------
add_library(udp
    src/network/udp/udp_server.cpp
)

target_include_directories(udp PUBLIC include)
target_link_libraries(udp hiredis Threads::Threads)

# --------------------------
# 网络模块
# --------------------------
add_library(network
    src/network/server.cpp
    src/network/codec.cpp
    src/network/connection.cpp
    src/network/dispatcher.cpp
    src/network/async_send_queue.cpp
    src/network/session_manager.cpp
    proto/user_service.pb.cc
    src/network/worker_queue.cpp
    src/network/message_bus.cpp
    src/network/response_queue.cpp
)

target_include_directories(network PUBLIC include ${CMAKE_CURRENT_BINARY_DIR})
add_dependencies(network game_server_proto)

target_link_libraries(network
    PUBLIC
    Threads::Threads
    muduo_net
    muduo_base
    protobuf::libprotobuf
    game_server_proto
    trace
    redis_client
    hiredis
    udp
    common_config
    limiter
    breaker
    monitor
    spdlog::spdlog
    fmt::fmt
    atomic
)

# --------------------------
# 协程模块
# --------------------------
add_library(coroutine
    src/coroutine/thread_pool.cpp
    src/coroutine/coroutine_scheduler.cpp
    src/coroutine_cpp20/advanced_scheduler.cpp
)

target_include_directories(coroutine
    PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libco
)

target_link_libraries(coroutine
    PUBLIC
    colib_static
    Threads::Threads
    ${CMAKE_DL_LIBS}
)

# --------------------------
# 内存池模块
# --------------------------
add_library(memory
    src/memory/memory_pool.cpp
)

target_include_directories(memory PUBLIC include)
target_link_libraries(memory Threads::Threads)

# --------------------------
# 中间件
# --------------------------
add_library(mysql_pool
    src/middleware/mysql/mysql_pool.cpp
    src/middleware/mysql/mysql_conn.cpp
)

target_link_libraries(mysql_pool PUBLIC mariadb config_manager logger)

add_library(monitor
    src/middleware/monitor/prometheus.cpp
)

target_include_directories(monitor PUBLIC include)

add_library(redis_client
    src/middleware/redis/redis_client.cpp
)

target_link_libraries(redis_client hiredis)

add_library(kafka_producer
    src/middleware/kafka/kafka_producer.cpp
)

target_link_libraries(kafka_producer rdkafka)

# --------------------------
# bRPC 客户端
# --------------------------
add_library(brpc_client
    src/middleware/brpc/brpc_client.cpp
)

target_include_directories(brpc_client
    PUBLIC
    include
)

# 不要在这里单独把 protobuf 放在 brpc::brpc 前面
# brpc::brpc 已经通过 INTERFACE_LINK_LIBRARIES 声明静态库依赖
target_link_libraries(brpc_client
    PUBLIC
    brpc::brpc
    Threads::Threads
)

# --------------------------
# 独立 GameServer RPC 服务端
# --------------------------

add_library(game_server_rpc_client
    src/game_server/game_server_client.cpp
    src/game_server/game_server_node_manager.cpp
    src/game_server/game_server_router.cpp
)

target_include_directories(game_server_rpc_client
    PUBLIC include ${CMAKE_CURRENT_BINARY_DIR}
)

target_link_libraries(game_server_rpc_client
    PUBLIC game_server_proto brpc_client yaml-cpp Threads::Threads
)

# SessionManager and Server use the node manager and RPC client.
target_link_libraries(network PUBLIC game_server_rpc_client)

add_executable(game_server
    src/game_server/main.cpp
    src/game_server/game_server_service.cpp
    src/game_server/game_handler_registry.cpp
    src/game_server/handler/player_info_handler.cpp
)

target_include_directories(game_server
    PRIVATE
    include
    ${CMAKE_CURRENT_BINARY_DIR}
)

target_link_libraries(game_server
    PRIVATE
    game_server_proto
    brpc::brpc
    mysql_pool
    config_manager
    logger
    monitor
    Threads::Threads
)

# --------------------------
# 登录业务
# --------------------------
add_library(business_login
    src/business/login/login_handler.cpp
)

target_include_directories(business_login PUBLIC include)

target_link_libraries(business_login
    PUBLIC
    network
    coroutine
    memory
    mysql_pool
    redis_client
    kafka_producer
    brpc_client
    common_config
    limiter
    breaker
    OpenSSL::Crypto
)

# --------------------------
# Gateway 主程序
# --------------------------
add_executable(game_gateway
    src/main.cpp
    src/game_server/gateway_registry_service.cpp
)

target_link_libraries(game_gateway
    PRIVATE
    network
    coroutine
    business_login
    game_server_rpc_client
    muduo_net
    muduo_base
    monitor
    logger
    signal_handler
    limiter
    breaker
    yaml-cpp
    config_manager
    context_holder
    trace
    Threads::Threads
)

# --------------------------
# 测试
# --------------------------
enable_testing()

add_subdirectory(third_party/googletest EXCLUDE_FROM_ALL)

# Fixed-size memory pool unit tests. The test process initializes one small
# pool once; it does not reserve 1 GiB or reinitialize the allocator per case.
add_executable(memory_pool_tests
    tests/memory/memory_tests.cpp
)
target_link_libraries(memory_pool_tests
    PRIVATE memory gtest Threads::Threads
)
add_test(NAME memory_pool_tests COMMAND memory_pool_tests)
set_tests_properties(memory_pool_tests PROPERTIES TIMEOUT 30)

# Worker queue and response queue unit tests.
add_executable(worker_queue_tests
    tests/unit/worker_queue_tests.cpp
)

target_link_libraries(worker_queue_tests
    PRIVATE
    network
    business_login
    game_server_rpc_client
    gtest_main
    Threads::Threads
)

add_test(
    NAME worker_queue_tests
    COMMAND worker_queue_tests
)

set_tests_properties(worker_queue_tests PROPERTIES
    TIMEOUT 30
)

# Redis session integration tests.
add_executable(redis_session_tests
    tests/integration/redis_session_tests.cpp
)

target_link_libraries(redis_session_tests
    PRIVATE
    network
    business_login
    game_server_rpc_client
    gtest_main
    Threads::Threads
)

add_test(
    NAME redis_session_tests
    COMMAND redis_session_tests
)

set_tests_properties(redis_session_tests PROPERTIES
    TIMEOUT 30
)

# --------------------------
# 性能测试
# --------------------------
add_executable(full_benchmark
    tests/benchmark/full_benchmark.cpp
)

target_link_libraries(full_benchmark
    coroutine
    Threads::Threads
)

# --------------------------
# 心跳客户端
# --------------------------
add_executable(heartbeat_client
    tests/client/heartbeat_client.cpp
)

target_link_libraries(heartbeat_client
    network
    protobuf::libprotobuf
    Threads::Threads
    spdlog::spdlog
    fmt::fmt
)

# --------------------------
# 压测客户端
# --------------------------
add_executable(stress_client
    tests/stress/stress_client.cpp
    tests/stress/client_conn.cpp
    tests/stress/stress_io.cpp
    tests/stress/stress_protocol.cpp
    tests/stress/stress_stat.cpp
)

target_link_libraries(stress_client
    network
    game_server_proto
    protobuf::libprotobuf
    Threads::Threads
    spdlog::spdlog
    fmt::fmt
    signal_handler
)

# --------------------------
# GameServer RPC 连通性测试
# --------------------------

add_executable(game_server_rpc_smoke
    tests/rpc/game_server_rpc_smoke.cpp
)

target_include_directories(game_server_rpc_smoke
    PRIVATE
    ${CMAKE_CURRENT_BINARY_DIR}
)

target_link_libraries(game_server_rpc_smoke
    PRIVATE
    game_server_rpc_client
    Threads::Threads
)

add_executable(game_server_node_manager_smoke
    tests/rpc/game_server_node_manager_smoke.cpp
)

target_link_libraries(game_server_node_manager_smoke
    PRIVATE
    game_server_rpc_client
    Threads::Threads
)

# --------------------------
# GameServerRouter 路由一致性测试
# --------------------------
add_executable(game_server_router_smoke
    tests/rpc/game_server_router_smoke.cpp
)
target_link_libraries(game_server_router_smoke
    PRIVATE game_server_rpc_client Threads::Threads
)


# --------------------------
# Gateway Registry RPC 注册/心跳测试
# --------------------------
add_executable(game_server_registry_smoke
    tests/rpc/game_server_registry_smoke.cpp
    src/game_server/gateway_registry_service.cpp
)
target_include_directories(game_server_registry_smoke
    PRIVATE include ${CMAKE_CURRENT_BINARY_DIR}
)
target_link_libraries(game_server_registry_smoke
    PRIVATE game_server_rpc_client brpc::brpc Threads::Threads
)

# Stage 3 business handler, RPC failure and metrics regression tests.
add_executable(game_server_handler_tests
    tests/unit/game_server_handler_tests.cpp
    src/game_server/game_server_service.cpp
    src/game_server/game_handler_registry.cpp
    src/game_server/handler/player_info_handler.cpp
)
target_link_libraries(game_server_handler_tests
    PRIVATE game_server_proto brpc::brpc mysql_pool config_manager logger monitor gtest_main Threads::Threads
)
add_test(NAME game_server_handler_tests COMMAND game_server_handler_tests)

add_executable(game_server_rpc_resilience_tests
    tests/integration/game_server_rpc_resilience_tests.cpp
)
target_link_libraries(game_server_rpc_resilience_tests
    PRIVATE game_server_rpc_client brpc::brpc gtest_main Threads::Threads
)
add_test(NAME game_server_rpc_resilience_tests COMMAND game_server_rpc_resilience_tests)
set_tests_properties(game_server_rpc_resilience_tests PROPERTIES TIMEOUT 20)

add_executable(gateway_metrics_tests
    tests/unit/gateway_metrics_tests.cpp
)
target_link_libraries(gateway_metrics_tests PRIVATE monitor gtest_main Threads::Threads)
add_test(NAME gateway_metrics_tests COMMAND gateway_metrics_tests)

# Real TCP client: logs in through Gateway and requests GET_PLAYER_INFO.
add_executable(gateway_forwarding_client
    tests/e2e/gateway_forwarding_client.cpp
)
target_link_libraries(gateway_forwarding_client
    PRIVATE network game_server_proto protobuf::libprotobuf Threads::Threads
)
