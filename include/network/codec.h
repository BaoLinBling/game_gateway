#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace network {

#pragma pack(push, 1)

struct PacketHeader {

    uint32_t magic;

    uint16_t version;

    uint16_t cmd;

    uint32_t seq;

    uint32_t uid;

    uint32_t length;

    uint32_t checksum;
};

#pragma pack(pop)

class Codec {
public:

    static constexpr uint32_t kMagic =
        0x12345678;

    static constexpr uint16_t kVersion =
        1;

    static std::string Encode(
        uint16_t cmd,
        uint32_t seq,
        uint32_t uid,
        const std::string& payload);

    static bool Decode(
        std::vector<char>& buffer,
        PacketHeader& header,
        std::string& payload);

private:

    static uint32_t CalcChecksum(
        const std::string& payload);
};

}