
#pragma once

#include <arpa/inet.h>
#include <netdb.h>
#include <sys/socket.h>

#include <charconv>
#include <memory>
#include <string>

namespace game_server {

inline bool ResolveBrpcEndpoint(
    const std::string& endpoint,
    std::string* resolved,
    std::string* error = nullptr) {

    if (resolved == nullptr || endpoint.empty()) {
        if (error) *error = "invalid endpoint";
        return false;
    }

    const auto separator = endpoint.rfind(':');
    if (separator == std::string::npos ||
        separator == 0 ||
        separator + 1 >= endpoint.size()) {
        if (error) *error = "endpoint must use host:port format: " + endpoint;
        return false;
    }

    const std::string host = endpoint.substr(0, separator);
    const std::string port_text = endpoint.substr(separator + 1);

    unsigned int port = 0;
    const auto result = std::from_chars(
        port_text.data(),
        port_text.data() + port_text.size(),
        port);

    if (result.ec != std::errc{} ||
        result.ptr != port_text.data() + port_text.size() ||
        port == 0 ||
        port > 65535) {
        if (error) *error = "invalid endpoint port: " + endpoint;
        return false;
    }

    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;

    addrinfo* raw_result = nullptr;

    const std::string service = std::to_string(port);
    const int rc = ::getaddrinfo(
        host.c_str(),
        service.c_str(),
        &hints,
        &raw_result);

    if (rc != 0) {
        if (error) {
            *error = "DNS resolution failed for " + endpoint +
                     ": " + ::gai_strerror(rc);
        }
        return false;
    }

    std::unique_ptr<addrinfo, decltype(&::freeaddrinfo)>
        addresses(raw_result, ::freeaddrinfo);

    for (addrinfo* addr = addresses.get();
         addr != nullptr;
         addr = addr->ai_next) {

        if (addr->ai_family != AF_INET ||
            addr->ai_addr == nullptr) {
            continue;
        }

        const auto* ipv4 =
            reinterpret_cast<const sockaddr_in*>(addr->ai_addr);

        char ip[INET_ADDRSTRLEN]{};

        if (::inet_ntop(
                AF_INET,
                &ipv4->sin_addr,
                ip,
                sizeof(ip)) == nullptr) {
            continue;
        }

        *resolved = std::string(ip) + ":" + service;
        return true;
    }

    if (error) {
        *error = "no IPv4 address found for endpoint: " + endpoint;
    }

    return false;
}

}  // namespace game_server

