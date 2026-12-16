#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "game_server/game_server_client.h"

namespace game_server {

class GameServerNodeManager final {
public:
    struct Options {
        int rpc_timeout_ms = 500;
        int health_check_interval_ms = 3000;
        int heartbeat_timeout_ms = 5000;
        int registry_listen_port = 9001;
        int max_retry = 0;
        std::string gateway_id = "gw-1";
    };

    struct NodeStatus {
        std::string id;
        std::string endpoint;
        std::string instance_id;
        std::string last_error;
        bool enabled = false;
        bool registered = false;
        bool healthy = false;
        bool heartbeat_required = false;
        std::chrono::steady_clock::time_point last_check{};
        std::chrono::steady_clock::time_point last_success{};
        std::chrono::steady_clock::time_point last_heartbeat{};
    };

    static GameServerNodeManager& Instance();

    GameServerNodeManager() = default;
    ~GameServerNodeManager();

    GameServerNodeManager(const GameServerNodeManager&) = delete;
    GameServerNodeManager& operator=(const GameServerNodeManager&) = delete;

    bool LoadFromYaml(const std::string& config_path, std::string* error = nullptr);
    bool Start(std::string* error = nullptr);
    void Stop();

    // Dynamic registration is idempotent for the same ID/endpoint.
    // An existing ID cannot silently move to another endpoint.
    bool RegisterNode(const std::string& id,
                      const std::string& endpoint,
                      const std::string& instance_id,
                      std::string* error = nullptr);

    // Heartbeats are accepted only from the registered instance and endpoint.
    bool HeartbeatNode(const std::string& id,
                       const std::string& endpoint,
                       const std::string& instance_id,
                       uint64_t sequence,
                       std::string* error = nullptr);

    std::shared_ptr<GameServerClient> SelectHealthyNode() const;
    std::shared_ptr<GameServerClient> FindNode(const std::string& game_server_id) const;
    std::shared_ptr<GameServerClient> FindHealthyNode(const std::string& game_server_id) const;
    bool IsHealthy(const std::string& game_server_id) const;
    std::vector<NodeStatus> GetStatuses() const;
    Options options() const;

private:
    struct Node {
        NodeStatus status;
        std::shared_ptr<GameServerClient> client;
        uint64_t heartbeat_sequence = 0;
        uint64_t generation = 0;
    };

    void HealthCheckLoop();
    void CheckNodesOnce();

    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::unordered_map<std::string, Node> nodes_;
    Options options_;
    std::thread health_thread_;
    std::atomic<bool> running_{false};
    std::atomic<uint64_t> wake_version_{0};
    mutable std::atomic<uint64_t> selection_cursor_{0};
};

}  // namespace game_server
