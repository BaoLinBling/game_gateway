#include "game_server/handler/player_info_handler.h"

#include "game_server/game_commands.h"
#include "middleware/mysql/mysql_pool.h"

#include <exception>
#include <utility>

namespace gameserver {

PlayerInfoHandler::PlayerInfoHandler()
    : lookup_(&PlayerInfoHandler::LoadFromMySQL) {}

PlayerInfoHandler::PlayerInfoHandler(ProfileLookup lookup)
    : lookup_(std::move(lookup)) {}

GameHandlerResult PlayerInfoHandler::Handle(
    const ForwardRequest& request) const {
    if (request.cmd() != CMD_GET_PLAYER_INFO) {
        return {404, "unsupported player info command", {}};
    }

    PlayerInfoRequest business_request;
    if (!business_request.ParseFromString(request.payload())) {
        return {400, "invalid PlayerInfoRequest protobuf", {}};
    }
    if (business_request.uid() == 0 ||
        business_request.uid() != request.uid()) {
        return {403, "PlayerInfoRequest uid does not match authenticated session", {}};
    }

    PlayerInfoResponse business_response;
    std::string error;
    if (!lookup_ || !lookup_(request.uid(), &business_response, &error)) {
        int32_t code = 404;
        if (error == "database unavailable") {
            code = 503;
        } else if (error.rfind("player profile query failed:", 0) == 0) {
            code = 500;
        }
        return {code, error.empty() ? "player profile not found" : error, {}};
    }

    std::string payload;
    if (!business_response.SerializeToString(&payload)) {
        return {500, "failed to serialize PlayerInfoResponse", {}};
    }
    return {0, "ok", std::move(payload)};
}

bool PlayerInfoHandler::LoadFromMySQL(
    uint64_t uid, PlayerInfoResponse* response, std::string* error) {
    if (uid == 0 || response == nullptr) {
        if (error) *error = "invalid player profile lookup arguments";
        return false;
    }

    try {
        auto connection = MySQLPool::getInstance().getConnection(1000);
        if (!connection) {
            if (error) *error = "database unavailable";
            return false;
        }
        const std::string uid_text = std::to_string(uid);
        const bool profile_ready = connection->execPrepared(
            "INSERT INTO player_profiles (uid, nickname, level, experience) "
            "VALUES (?, ?, 1, 0) ON DUPLICATE KEY UPDATE uid = VALUES(uid)",
            {uid_text, "Player-" + uid_text});
        if (!profile_ready) {
            if (error) *error = "player profile query failed: profile initialization failed";
            return false;
        }

        const auto rows = connection->queryPrepared(
            "SELECT uid, nickname, level, experience, "
            "DATE_FORMAT(created_at, '%Y-%m-%d %H:%i:%s') AS created_at "
            "FROM player_profiles WHERE uid = ? LIMIT 1",
            {uid_text});

        if (rows.empty()) {
            if (error) *error = "player profile query failed: profile row missing after initialization";
            return false;
        }

        const auto& row = rows.front();
        const auto get = [&row](const char* key) -> std::string {
            const auto it = row.find(key);
            return it == row.end() ? std::string{} : it->second;
        };

        response->set_uid(uid);
        response->set_nickname(get("nickname"));
        response->set_level(static_cast<uint32_t>(std::stoul(get("level"))));
        response->set_experience(std::stoull(get("experience")));
        response->set_created_at(get("created_at"));
        return true;
    } catch (const std::exception& ex) {
        if (error) *error = std::string("player profile query failed: ") + ex.what();
        return false;
    }
}

}  // namespace gameserver
