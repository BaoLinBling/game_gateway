#pragma once

#include <cstdint>

namespace gameserver {

// Client business command IDs carried by ForwardRequest.cmd.
inline constexpr uint32_t CMD_GET_PLAYER_INFO = 3001;

}  // namespace gameserver
