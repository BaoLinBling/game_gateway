#pragma once

namespace network {

enum class ConnState {

    CONNECTING,      // TCP建立中

    CONNECTED,       // TCP已建立

    AUTHED,          // 登录成功

    ACTIVE,          // 正常活跃

    RECONNECTING,    // 重连恢复中

    KICKED,          // 被顶号

    CLOSED           // 已关闭
    
};

}