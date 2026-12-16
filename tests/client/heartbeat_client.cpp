#include <arpa/inet.h>
#include <unistd.h>

#include <iostream>
#include <vector>

#include "network/cmd.h"
#include "network/codec.h"

#include "user_service.pb.h"

using namespace network;

int main() {

    GOOGLE_PROTOBUF_VERIFY_VERSION;

    int fd = socket(AF_INET, SOCK_STREAM, 0);

    if (fd < 0) {
        std::cerr << "socket failed\n";
        return -1;
    }

    sockaddr_in addr{};

    addr.sin_family = AF_INET;
    addr.sin_port = htons(8080);

    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

    if (connect(fd,
                (sockaddr*)&addr,
                sizeof(addr)) < 0) {

        std::cerr << "connect failed\n";
        return -1;
    }

    std::cout << "connected to gateway\n";

    
    // protobuf request
    

    user::HeartbeatRequest req;

    req.set_ts(time(nullptr));

    std::string body;

    req.SerializeToString(&body);

    
    // packet encode
    

    auto packet =
        Codec::Encode(
            CMD_HEARTBEAT_REQ,
            1,
            10001,
            body);

    
    // send
    

    ssize_t n =
        send(fd,
             packet.data(),
             packet.size(),
             0);

    if (n <= 0) {

        std::cerr << "send failed\n";

        close(fd);

        return -1;
    }

    std::cout << "heartbeat sent\n";

    
    // recv
    

    std::vector<char> buffer(4096);
    n = recv(fd,buffer.data(),buffer.size(),0);

    if (n <= 0) {

        std::cerr << "recv failed\n";

        close(fd);

        return -1;
    }

    std::cout << "recv bytes: "
              << n
              << std::endl;

    
    // decode
    

    PacketHeader header;

    std::string payload;

    buffer.resize(n);

    bool ok =Codec::Decode(buffer,header,payload);

    if (!ok) {

        std::cerr << "decode failed\n";

        close(fd);

        return -1;
    }

    std::cout << "cmd: "
              << header.cmd
              << std::endl;

    
    // protobuf parse
    

    user::HeartbeatResponse resp;

    if (!resp.ParseFromString(payload)) {

        std::cerr << "protobuf parse failed\n";

        close(fd);

        return -1;
    }

    std::cout << "heartbeat response ts: "
              << resp.ts()
              << std::endl;

    close(fd);

    google::protobuf::ShutdownProtobufLibrary();

    return 0;
}
