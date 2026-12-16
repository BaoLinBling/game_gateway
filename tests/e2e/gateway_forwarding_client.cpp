#include "game_server.pb.h"
#include "game_server/game_commands.h"
#include "network/cmd.h"
#include "network/codec.h"
#include "user_service.pb.h"

#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace {

bool SendAll(int fd, const std::string& data) {
    std::size_t sent = 0;
    while (sent < data.size()) {
        const ssize_t n = ::send(fd, data.data() + sent, data.size() - sent, 0);
        if (n <= 0) return false;
        sent += static_cast<std::size_t>(n);
    }
    return true;
}

bool RecvAll(int fd, char* data, std::size_t size) {
    std::size_t received = 0;
    while (received < size) {
        const ssize_t n = ::recv(fd, data + received, size - received, 0);
        if (n <= 0) return false;
        received += static_cast<std::size_t>(n);
    }
    return true;
}

bool ReceivePacket(int fd, uint16_t* command, uint32_t* uid, std::string* payload) {
    std::vector<char> bytes(sizeof(network::PacketHeader));
    if (!RecvAll(fd, bytes.data(), bytes.size())) return false;
    network::PacketHeader raw{};
    std::memcpy(&raw, bytes.data(), sizeof(raw));
    const uint32_t total = ntohl(raw.length);
    if (total < sizeof(network::PacketHeader) || total > 64 * 1024) return false;
    bytes.resize(total);
    if (!RecvAll(fd, bytes.data() + sizeof(network::PacketHeader),
                 total - sizeof(network::PacketHeader))) return false;
    network::PacketHeader decoded{};
    if (!network::Codec::Decode(bytes, decoded, *payload)) return false;
    *command = decoded.cmd;
    *uid = decoded.uid;
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 5 || argc > 8) {
        std::cerr << "Usage: " << argv[0]
                  << " <host> <port> <phone> <password> [expected_uid] [hold_before_forward_ms] [expected_business_code]\n";
        return 2;
    }
    const std::string host = argv[1];
    const int port = std::stoi(argv[2]);
    const std::string phone = argv[3];
    const std::string password = argv[4];
    const uint64_t expected_uid = argc >= 6 ? std::stoull(argv[5]) : 0;
    const int hold_ms = argc >= 7 ? std::stoi(argv[6]) : 0;
    const int expected_code = argc >= 8 ? std::stoi(argv[7]) : 0;

    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return 1;
    timeval socket_timeout{10, 0};
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &socket_timeout, sizeof(socket_timeout));
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &socket_timeout, sizeof(socket_timeout));
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(static_cast<uint16_t>(port));
    if (::inet_pton(AF_INET, host.c_str(), &address.sin_addr) != 1 ||
        ::connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0) {
        std::cerr << "Gateway connect failed: " << host << ':' << port << '\n';
        ::close(fd);
        return 1;
    }

    user::LoginRequest login;
    login.set_phone(phone);
    login.set_pwd(password);
    std::string login_payload;
    if (!login.SerializeToString(&login_payload) ||
        !SendAll(fd, network::Codec::Encode(network::CMD_LOGIN_REQ, 1, 0, login_payload))) {
        std::cerr << "Login request send failed\n";
        ::close(fd);
        return 1;
    }

    uint16_t response_command = 0;
    uint32_t response_uid = 0;
    std::string response_payload;
    if (!ReceivePacket(fd, &response_command, &response_uid, &response_payload) ||
        response_command != network::CMD_LOGIN_RESP) {
        std::cerr << "Invalid login response\n";
        ::close(fd);
        return 1;
    }
    user::LoginResponse login_response;
    if (!login_response.ParseFromString(response_payload) || !login_response.ok()) {
        std::cerr << "Login rejected, err=" << login_response.err() << '\n';
        ::close(fd);
        return 1;
    }
    const uint64_t uid = login_response.user_id();
    if (expected_uid != 0 && uid != expected_uid) {
        std::cerr << "Unexpected authenticated uid=" << uid << '\n';
        ::close(fd);
        return 1;
    }
    std::cout << "LOGIN_OK uid=" << uid << std::endl;
    if (hold_ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(hold_ms));

    gameserver::PlayerInfoRequest player_request;
    player_request.set_uid(uid);
    std::string player_payload;
    if (!player_request.SerializeToString(&player_payload)) {
        ::close(fd);
        return 1;
    }
    gameserver::ForwardRequest envelope;
    envelope.set_cmd(gameserver::CMD_GET_PLAYER_INFO);
    envelope.set_payload(player_payload);
    std::string envelope_payload;
    if (!envelope.SerializeToString(&envelope_payload) ||
        !SendAll(fd, network::Codec::Encode(
            network::CMD_GAME_FORWARD_REQ, 2, static_cast<uint32_t>(uid), envelope_payload))) {
        std::cerr << "Business request send failed\n";
        ::close(fd);
        return 1;
    }

    response_payload.clear();
    if (!ReceivePacket(fd, &response_command, &response_uid, &response_payload) ||
        response_command != network::CMD_GAME_FORWARD_RESP || response_uid != uid) {
        std::cerr << "Invalid GameServer forwarding response\n";
        ::close(fd);
        return 1;
    }
    gameserver::ForwardResponse forward_response;
    if (!forward_response.ParseFromString(response_payload)) {
        std::cerr << "Malformed ForwardResponse\n";
        ::close(fd);
        return 1;
    }
    std::cout << "FORWARD_CODE=" << forward_response.code()
              << " MESSAGE=" << forward_response.message()
              << " GAME_SERVER=" << forward_response.game_server_id() << '\n';
    if (forward_response.code() != expected_code) {
        std::cerr << "Expected business code " << expected_code
                  << " but got " << forward_response.code() << '\n';
        ::close(fd);
        return 1;
    }
    if (expected_code != 0) {
        ::close(fd);
        std::cout << "EXPECTED_FORWARD_FAILURE_OK code="
                  << expected_code << '\n';
        return 0;
    }
    if (expected_code == 0) {
        gameserver::PlayerInfoResponse player_response;
        if (!player_response.ParseFromString(forward_response.payload()) ||
            player_response.uid() != uid) {
            std::cerr << "Invalid PlayerInfoResponse payload\n";
            ::close(fd);
            return 1;
        }
        std::cout << "PLAYER_INFO uid=" << player_response.uid()
                  << " nickname=" << player_response.nickname()
                  << " level=" << player_response.level()
                  << " experience=" << player_response.experience() << '\n';
    }
    const std::string original_game_server_id = forward_response.game_server_id();
    ::close(fd);

    // Force a real disconnect, then reconnect with the same durable JWT.
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    const int reconnect_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (reconnect_fd < 0 ||
        ::setsockopt(reconnect_fd, SOL_SOCKET, SO_RCVTIMEO,
                    &socket_timeout, sizeof(socket_timeout)) != 0 ||
        ::setsockopt(reconnect_fd, SOL_SOCKET, SO_SNDTIMEO,
                    &socket_timeout, sizeof(socket_timeout)) != 0 ||
        ::connect(reconnect_fd, reinterpret_cast<sockaddr*>(&address),
                  sizeof(address)) != 0) {
        std::cerr << "Gateway reconnect TCP connection failed\n";
        if (reconnect_fd >= 0) ::close(reconnect_fd);
        return 1;
    }

    user::ReconnectRequest reconnect_request;
    reconnect_request.set_user_id(uid);
    reconnect_request.set_jwt(login_response.jwt());
    std::string reconnect_payload;
    if (!reconnect_request.SerializeToString(&reconnect_payload) ||
        !SendAll(reconnect_fd, network::Codec::Encode(
            network::CMD_RECONNECT_REQ, 3, static_cast<uint32_t>(uid),
            reconnect_payload))) {
        std::cerr << "Reconnect request send failed\n";
        ::close(reconnect_fd);
        return 1;
    }

    uint16_t reconnect_command = 0;
    uint32_t reconnect_uid = 0;
    std::string reconnect_response_payload;
    if (!ReceivePacket(reconnect_fd, &reconnect_command, &reconnect_uid,
                       &reconnect_response_payload) ||
        reconnect_command != network::CMD_RECONNECT_RESP ||
        reconnect_uid != uid) {
        std::cerr << "Invalid reconnect response\n";
        ::close(reconnect_fd);
        return 1;
    }
    user::ReconnectResponse reconnect_response;
    if (!reconnect_response.ParseFromString(reconnect_response_payload) ||
        !reconnect_response.ok() || reconnect_response.user_id() != uid) {
        std::cerr << "Reconnect rejected, err=" << reconnect_response.err() << '\n';
        ::close(reconnect_fd);
        return 1;
    }
    std::cout << "RECONNECT_OK uid=" << uid << std::endl;

    if (!SendAll(reconnect_fd, network::Codec::Encode(
            network::CMD_GAME_FORWARD_REQ, 4, static_cast<uint32_t>(uid),
            envelope_payload))) {
        std::cerr << "Post-reconnect business request send failed\n";
        ::close(reconnect_fd);
        return 1;
    }
    std::string second_forward_payload;
    uint16_t second_command = 0;
    uint32_t second_uid = 0;
    if (!ReceivePacket(reconnect_fd, &second_command, &second_uid,
                       &second_forward_payload) ||
        second_command != network::CMD_GAME_FORWARD_RESP || second_uid != uid) {
        std::cerr << "Invalid post-reconnect business response\n";
        ::close(reconnect_fd);
        return 1;
    }
    gameserver::ForwardResponse second_response;
    gameserver::PlayerInfoResponse second_player;
    if (!second_response.ParseFromString(second_forward_payload) ||
        second_response.code() != 0 ||
        second_response.game_server_id() != original_game_server_id ||
        !second_player.ParseFromString(second_response.payload()) ||
        second_player.uid() != uid) {
        std::cerr << "Post-reconnect route/business validation failed\n";
        ::close(reconnect_fd);
        return 1;
    }
    std::cout << "ROUTE_PINNED game_server=" << original_game_server_id << std::endl;
    ::close(reconnect_fd);
    std::cout << "STAGE3_GATEWAY_E2E_OK\n";
    return 0;
}
