#include "game_server/game_server_node_manager.h"

#include <yaml-cpp/yaml.h>

#include <algorithm>
#include <exception>
#include <iostream>
#include <utility>

namespace game_server {
namespace {

bool ValidNodeIdentity(const std::string& id,
                       const std::string& endpoint,
                       const std::string& instance_id) {
    if (id.empty() || endpoint.empty() || instance_id.empty()) return false;
    if (id.find_first_of(" \t\r\n") != std::string::npos ||
        endpoint.find_first_of(" \t\r\n") != std::string::npos ||
        instance_id.find_first_of(" \t\r\n") != std::string::npos) {
        return false;
    }
    return endpoint.find(':') != std::string::npos;
}

}  // namespace

GameServerNodeManager& GameServerNodeManager::Instance() {
    static GameServerNodeManager manager;
    return manager;
}

GameServerNodeManager::~GameServerNodeManager() {
    Stop();
}

bool GameServerNodeManager::LoadFromYaml(
    const std::string& config_path,
    std::string* error) {
    if (running_.load(std::memory_order_acquire)) {
        if (error) *error = "cannot reload GameServer nodes while manager is running";
        return false;
    }

    try {
        const YAML::Node root = YAML::LoadFile(config_path);
        const YAML::Node config = root["game_servers"];
        if (!config || !config.IsMap()) {
            if (error) *error = "missing game_servers configuration";
            return false;
        }

        Options new_options;
        if (config["rpc_timeout_ms"])
            new_options.rpc_timeout_ms = config["rpc_timeout_ms"].as<int>();
        if (config["health_check_interval_ms"])
            new_options.health_check_interval_ms =
                config["health_check_interval_ms"].as<int>();
        if (config["heartbeat_timeout_ms"])
            new_options.heartbeat_timeout_ms =
                config["heartbeat_timeout_ms"].as<int>();
        if (config["registry_listen_port"])
            new_options.registry_listen_port =
                config["registry_listen_port"].as<int>();
        if (config["max_retry"])
            new_options.max_retry = config["max_retry"].as<int>();
        if (root["gateway"] && root["gateway"]["gateway_id"])
            new_options.gateway_id = root["gateway"]["gateway_id"].as<std::string>();

        if (new_options.rpc_timeout_ms <= 0 ||
            new_options.health_check_interval_ms <= 0 ||
            new_options.heartbeat_timeout_ms <= 0 ||
            new_options.registry_listen_port <= 0 ||
            new_options.registry_listen_port > 65535 ||
            new_options.max_retry < 0 || new_options.gateway_id.empty()) {
            if (error) *error = "invalid game_servers options";
            return false;
        }

        std::unordered_map<std::string, Node> new_nodes;
        const YAML::Node configured_nodes = config["nodes"];
        if (configured_nodes && !configured_nodes.IsSequence()) {
            if (error) *error = "game_servers.nodes must be a sequence";
            return false;
        }

        if (configured_nodes) {
            for (const auto& item : configured_nodes) {
                if (!item.IsMap() || !item["id"] || !item["endpoint"]) {
                    if (error) *error = "each GameServer node requires id and endpoint";
                    return false;
                }
                const std::string id = item["id"].as<std::string>();
                const std::string endpoint = item["endpoint"].as<std::string>();
                const bool enabled = item["enabled"] ? item["enabled"].as<bool>() : true;
                if (!ValidNodeIdentity(id, endpoint, "static") ||
                    new_nodes.contains(id)) {
                    if (error) *error = "invalid or duplicate GameServer node id/endpoint";
                    return false;
                }
                for (const auto& entry : new_nodes) {
                    if (entry.second.status.endpoint == endpoint) {
                        if (error) *error = "duplicate GameServer endpoint: " + endpoint;
                        return false;
                    }
                }

                Node node;
                node.status.id = id;
                node.status.endpoint = endpoint;
                node.status.enabled = enabled;
                node.status.registered = true;  // Static configuration is a registry entry.
                node.status.healthy = false;
                node.status.heartbeat_required = false;
                node.status.last_error = enabled ? "waiting for health check"
                                                 : "node disabled by configuration";
                if (enabled) {
                    // Do not resolve DNS or create an RPC channel while loading
                    // configuration. The health loop retries after startup.
                    node.client = std::make_shared<GameServerClient>(id, endpoint);
                }
                new_nodes.emplace(id, std::move(node));
            }
        }

        {
            std::lock_guard<std::mutex> lock(mutex_);
            nodes_.swap(new_nodes);
            options_ = std::move(new_options);
            selection_cursor_.store(0, std::memory_order_relaxed);
        }
        return true;
    } catch (const std::exception& ex) {
        if (error) *error = ex.what();
        return false;
    }
}

bool GameServerNodeManager::Start(std::string* error) {
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true,
                                          std::memory_order_acq_rel)) {
        if (error) *error = "GameServerNodeManager already started";
        return false;
    }

    try {
        health_thread_ = std::thread(&GameServerNodeManager::HealthCheckLoop, this);
    } catch (const std::exception& ex) {
        running_.store(false, std::memory_order_release);
        cv_.notify_all();
        if (health_thread_.joinable()) health_thread_.join();
        if (error) *error = ex.what();
        return false;
    }
    return true;
}

void GameServerNodeManager::Stop() {
    running_.store(false, std::memory_order_release);
    wake_version_.fetch_add(1, std::memory_order_acq_rel);
    cv_.notify_all();
    if (health_thread_.joinable()) health_thread_.join();
}

bool GameServerNodeManager::RegisterNode(
    const std::string& id,
    const std::string& endpoint,
    const std::string& instance_id,
    std::string* error) {
    if (!ValidNodeIdentity(id, endpoint, instance_id)) {
        if (error) *error = "invalid GameServer registration fields";
        return false;
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto existing = nodes_.find(id);
        if (existing != nodes_.end()) {
            if (existing->second.status.endpoint != endpoint) {
                if (error) *error = "GameServer ID is already bound to another endpoint";
                return false;
            }
            if (!existing->second.status.enabled) {
                if (error) *error = "GameServer node is disabled by Gateway configuration";
                return false;
            }
            const auto& current = existing->second.status;
            if (current.heartbeat_required &&
                current.instance_id != instance_id &&
                current.last_heartbeat.time_since_epoch().count() != 0 &&
                std::chrono::steady_clock::now() - current.last_heartbeat <=
                    std::chrono::milliseconds(options_.heartbeat_timeout_ms)) {
                if (error) *error = "another live GameServer instance owns this node ID";
                return false;
            }
        }
        for (const auto& [other_id, node] : nodes_) {
            if (other_id != id && node.status.endpoint == endpoint) {
                if (error) *error = "GameServer endpoint is already registered by another ID";
                return false;
            }
        }
    }

    std::shared_ptr<GameServerClient> new_client;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto existing = nodes_.find(id);
        if (existing != nodes_.end() && existing->second.client &&
            existing->second.client->endpoint() == endpoint) {
            new_client = existing->second.client;
        }
    }
    if (!new_client) {
        new_client = std::make_shared<GameServerClient>(id, endpoint);
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& [other_id, other_node] : nodes_) {
            if (other_id != id && other_node.status.endpoint == endpoint) {
                if (error) *error = "GameServer endpoint was concurrently registered by another ID";
                return false;
            }
        }
        auto it = nodes_.find(id);
        if (it != nodes_.end()) {
            if (it->second.status.endpoint != endpoint ||
                !it->second.status.enabled) {
                if (error) *error = "GameServer registration changed during validation";
                return false;
            }
            const auto& current = it->second.status;
            if (current.heartbeat_required &&
                current.instance_id != instance_id &&
                current.last_heartbeat.time_since_epoch().count() != 0 &&
                std::chrono::steady_clock::now() - current.last_heartbeat <=
                    std::chrono::milliseconds(options_.heartbeat_timeout_ms)) {
                if (error) *error = "another live GameServer instance owns this node ID";
                return false;
            }
            const bool same_instance =
                it->second.status.heartbeat_required &&
                it->second.status.instance_id == instance_id;

            it->second.client = std::move(new_client);
            it->second.status.registered = true;
            it->second.status.heartbeat_required = true;
            it->second.status.instance_id = instance_id;
            it->second.status.last_heartbeat = std::chrono::steady_clock::now();
            it->second.status.healthy = false;
            it->second.status.last_error = "registered; waiting for health check";
            ++it->second.generation;

            // A retry from the same process must not reset the sequence.
            // A replacement process starts a new sequence namespace.
            if (!same_instance) {
                it->second.heartbeat_sequence = 0;
            }
        } else {
            Node node;
            node.status.id = id;
            node.status.endpoint = endpoint;
            node.status.instance_id = instance_id;
            node.status.enabled = true;
            node.status.registered = true;
            node.status.heartbeat_required = true;
            node.status.last_heartbeat = std::chrono::steady_clock::now();
            node.status.last_error = "registered; waiting for health check";
            node.client = std::move(new_client);
            node.generation = 1;
            nodes_.emplace(id, std::move(node));
        }
    }
    wake_version_.fetch_add(1, std::memory_order_acq_rel);
    cv_.notify_all();
    return true;
}

bool GameServerNodeManager::HeartbeatNode(
    const std::string& id,
    const std::string& endpoint,
    const std::string& instance_id,
    uint64_t sequence,
    std::string* error) {
    if (id.empty() || endpoint.empty() || instance_id.empty() || sequence == 0) {
        if (error) *error = "invalid heartbeat fields";
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = nodes_.find(id);
    if (it == nodes_.end() || !it->second.status.registered) {
        if (error) *error = "GameServer is not registered";
        return false;
    }
    Node& node = it->second;
    if (!node.status.enabled || node.status.endpoint != endpoint ||
        node.status.instance_id != instance_id ||
        !node.status.heartbeat_required) {
        if (error) *error = "heartbeat identity does not match registration";
        return false;
    }
    if (sequence <= node.heartbeat_sequence) {
        if (error) *error = "stale heartbeat sequence";
        return false;
    }

    node.heartbeat_sequence = sequence;
    node.status.last_heartbeat = std::chrono::steady_clock::now();
    return true;
}

void GameServerNodeManager::CheckNodesOnce() {
    struct CheckTarget {
        std::string id;
        std::string endpoint;
        std::string instance_id;
        std::shared_ptr<GameServerClient> client;
        bool heartbeat_required = false;
        std::chrono::steady_clock::time_point last_heartbeat{};
        uint64_t generation = 0;
    };

    std::vector<CheckTarget> clients;
    Options options;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        options = options_;
        clients.reserve(nodes_.size());
        for (const auto& [id, node] : nodes_) {
            if (node.status.enabled && node.status.registered && node.client) {
                clients.push_back({
                    id,
                    node.status.endpoint,
                    node.status.instance_id,
                    node.client,
                    node.status.heartbeat_required,
                    node.status.last_heartbeat,
                    node.generation
                });
            }
        }
    }

    for (const auto& target : clients) {
        if (!running_.load(std::memory_order_acquire)) {
            break;
        }

        const auto now = std::chrono::steady_clock::now();
        const bool snapshot_timed_out =
            target.heartbeat_required &&
            (target.last_heartbeat.time_since_epoch().count() == 0 ||
             now - target.last_heartbeat >
                 std::chrono::milliseconds(options.heartbeat_timeout_ms));

        if (snapshot_timed_out) {
            std::lock_guard<std::mutex> lock(mutex_);
            auto it = nodes_.find(target.id);
            if (it == nodes_.end()) {
                continue;
            }

            Node& current = it->second;
            if (current.client != target.client ||
                current.generation != target.generation ||
                current.status.endpoint != target.endpoint ||
                current.status.instance_id != target.instance_id) {
                continue;
            }

            const auto current_heartbeat = current.status.last_heartbeat;
            const auto current_now = std::chrono::steady_clock::now();
            if (current_heartbeat.time_since_epoch().count() != 0 &&
                current_now - current_heartbeat <=
                    std::chrono::milliseconds(options.heartbeat_timeout_ms)) {
                continue;
            }

            const bool was_healthy = current.status.healthy;
            current.status.healthy = false;
            current.status.last_check = current_now;
            current.status.last_error = "GameServer heartbeat timeout";
            if (was_healthy) {
                std::clog << "[NodeHealth] id=" << target.id
                          << " healthy=false reason=heartbeat_timeout"
                          << std::endl;
            }
            continue;
        }

        std::string check_error;
        const bool initialized = target.client->Init(
            options.rpc_timeout_ms, options.max_retry, &check_error);
        const bool healthy = initialized &&
            target.client->HealthCheck(
                options.rpc_timeout_ms, options.gateway_id, &check_error);

        std::lock_guard<std::mutex> lock(mutex_);
        auto it = nodes_.find(target.id);
        if (it == nodes_.end()) {
            continue;
        }

        Node& current = it->second;
        if (current.client != target.client ||
            current.generation != target.generation ||
            current.status.endpoint != target.endpoint ||
            current.status.instance_id != target.instance_id) {
            continue;
        }

        const auto checked_at = std::chrono::steady_clock::now();
        if (current.status.heartbeat_required &&
            (current.status.last_heartbeat.time_since_epoch().count() == 0 ||
             checked_at - current.status.last_heartbeat >
                 std::chrono::milliseconds(options.heartbeat_timeout_ms))) {
            const bool was_healthy = current.status.healthy;
            current.status.healthy = false;
            current.status.last_check = checked_at;
            current.status.last_error = "GameServer heartbeat timeout";
            if (was_healthy) {
                std::clog << "[NodeHealth] id=" << target.id
                          << " healthy=false reason=heartbeat_timeout"
                          << std::endl;
            }
            continue;
        }

        const bool was_healthy = current.status.healthy;
        current.status.healthy = healthy;
        current.status.last_check = checked_at;
        if (was_healthy != healthy) {
            std::clog << "[NodeHealth] id=" << target.id
                      << " healthy=" << (healthy ? "true" : "false")
                      << " reason="
                      << (healthy ? "health_check_ok" : check_error)
                      << std::endl;
        }
        if (healthy) {
            current.status.last_success = checked_at;
            current.status.last_error.clear();
        } else {
            current.status.last_error = std::move(check_error);
        }
    }
}

void GameServerNodeManager::HealthCheckLoop() {
    uint64_t observed_version =
        wake_version_.load(std::memory_order_acquire);
    while (running_.load(std::memory_order_acquire)) {
        CheckNodesOnce();
        std::unique_lock<std::mutex> lock(mutex_);
        const int interval_ms = options_.health_check_interval_ms;
        cv_.wait_for(
            lock,
            std::chrono::milliseconds(interval_ms),
            [this, &observed_version] {
                return !running_.load(std::memory_order_acquire) ||
                       wake_version_.load(std::memory_order_acquire) !=
                           observed_version;
            });
        observed_version = wake_version_.load(std::memory_order_acquire);
    }
}

std::shared_ptr<GameServerClient> GameServerNodeManager::SelectHealthyNode() const {
    std::vector<std::shared_ptr<GameServerClient>> healthy;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& [id, node] : nodes_) {
            (void)id;
            if (node.status.enabled && node.status.registered &&
                node.status.healthy && node.client) {
                healthy.push_back(node.client);
            }
        }
    }
    if (healthy.empty()) return nullptr;
    std::sort(healthy.begin(), healthy.end(),
              [](const auto& lhs, const auto& rhs) {
                  return lhs->id() < rhs->id();
              });
    const auto index = selection_cursor_.fetch_add(1, std::memory_order_relaxed) %
                       healthy.size();
    return healthy[static_cast<std::size_t>(index)];
}

std::shared_ptr<GameServerClient> GameServerNodeManager::FindNode(
    const std::string& game_server_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = nodes_.find(game_server_id);
    if (it == nodes_.end() || !it->second.status.enabled ||
        !it->second.status.registered) return nullptr;
    return it->second.client;
}

std::shared_ptr<GameServerClient> GameServerNodeManager::FindHealthyNode(
    const std::string& game_server_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = nodes_.find(game_server_id);
    if (it == nodes_.end() || !it->second.status.enabled ||
        !it->second.status.registered || !it->second.status.healthy) return nullptr;
    return it->second.client;
}

bool GameServerNodeManager::IsHealthy(const std::string& game_server_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = nodes_.find(game_server_id);
    return it != nodes_.end() && it->second.status.enabled &&
           it->second.status.registered && it->second.status.healthy;
}

std::vector<GameServerNodeManager::NodeStatus>
GameServerNodeManager::GetStatuses() const {
    std::vector<NodeStatus> result;
    std::lock_guard<std::mutex> lock(mutex_);
    result.reserve(nodes_.size());
    for (const auto& [id, node] : nodes_) {
        (void)id;
        result.push_back(node.status);
    }
    std::sort(result.begin(), result.end(),
              [](const NodeStatus& a, const NodeStatus& b) {
                  return a.id < b.id;
              });
    return result;
}

GameServerNodeManager::Options GameServerNodeManager::options() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return options_;
}

}  // namespace game_server
