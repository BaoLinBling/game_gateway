#include "network/codec.h"

#include <arpa/inet.h>

#include <cstring>

#include <spdlog/spdlog.h>

namespace network {

namespace {

constexpr uint32_t kMaxPacketSize =
    64 * 1024;

}

uint32_t Codec::CalcChecksum(
    const std::string& payload) {

    uint32_t sum = 0;

    for (unsigned char c : payload) {

        sum += c;
    }

    return sum;
}

std::string Codec::Encode(
    uint16_t cmd,
    uint32_t seq,
    uint32_t uid,
    const std::string& payload) {

    PacketHeader header;

    header.magic =
        htonl(kMagic);

    header.version =
        htons(kVersion);

    header.cmd =
        htons(cmd);

    header.seq =
        htonl(seq);

    header.uid =
        htonl(uid);

    header.length =
        htonl(
            sizeof(PacketHeader)
            + payload.size());

    header.checksum =
        htonl(
            CalcChecksum(payload));

    std::string out;

    out.resize(
        sizeof(PacketHeader)
        + payload.size());

    memcpy(
        out.data(),
        &header,
        sizeof(PacketHeader));

    memcpy(
        out.data()
            + sizeof(PacketHeader),
        payload.data(),
        payload.size());

    return out;
}

bool Codec::Decode(
    std::vector<char>& buffer,
    PacketHeader& header,
    std::string& payload) {

    if (buffer.size() <
        sizeof(PacketHeader)) {

        return false;
    }

    PacketHeader net_header;

    memcpy(
        &net_header,
        buffer.data(),
        sizeof(PacketHeader));

    header.magic =
        ntohl(net_header.magic);

    header.version =
        ntohs(net_header.version);

    header.cmd =
        ntohs(net_header.cmd);

    header.seq =
        ntohl(net_header.seq);

    header.uid =
        ntohl(net_header.uid);

    header.length =
        ntohl(net_header.length);

    header.checksum =
        ntohl(net_header.checksum);

    if (header.magic !=
        kMagic) {

        SPDLOG_WARN(
            "invalid magic={}",
            header.magic);

        return false;
    }

    if (header.version !=
        kVersion) {

        SPDLOG_WARN(
            "invalid version={}",
            header.version);

        return false;
    }

    if (header.length <
            sizeof(PacketHeader) ||
        header.length >
            kMaxPacketSize) {

        SPDLOG_WARN(
            "invalid packet size={}",
            header.length);

        return false;
    }

    if (buffer.size() <
        header.length) {

        return false;
    }

    payload.assign(
        buffer.data()
            + sizeof(PacketHeader),
        header.length
            - sizeof(PacketHeader));

    uint32_t checksum =
        CalcChecksum(payload);

    if (checksum !=
        header.checksum) {

        SPDLOG_WARN(
            "checksum failed");

        return false;
    }

    buffer.erase(
        buffer.begin(),
        buffer.begin()
            + header.length);

    return true;
}
}