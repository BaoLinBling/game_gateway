#pragma once

#include <cstdint>

namespace network {

enum Cmd : uint16_t {

    // heartbeat
    CMD_HEARTBEAT_REQ = 1,
    CMD_HEARTBEAT_RESP = 2,

    // login
    CMD_LOGIN_REQ = 1001,
    CMD_LOGIN_RESP = 1002,

    // reconnect
    CMD_RECONNECT_REQ = 1003,
    CMD_RECONNECT_RESP = 1004,

    //Session control
    CMD_KICK = 1005,
    CMD_DUPLICATE_LOGIN = 1006,

    // Gateway -> GameServer business forwarding
    CMD_GAME_FORWARD_REQ = 2001,
    CMD_GAME_FORWARD_RESP = 2002,
};

}