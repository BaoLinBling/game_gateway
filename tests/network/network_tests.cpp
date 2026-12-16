#include <gtest/gtest.h>

#include <cerrno>
#include <cstdint>
#include <fcntl.h>
#include <string>
#include <unistd.h>
#include <vector>

#include "network/codec.h"

namespace {

bool SetNonBlocking(int fd) {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    return flags >= 0 && ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

bool WriteAll(int fd, const std::string& data) {
    std::size_t offset = 0;
    while (offset < data.size()) {
        const ssize_t written =
            ::write(fd, data.data() + offset, data.size() - offset);
        if (written < 0 && errno == EINTR) {
            continue;
        }
        if (written <= 0) {
            return false;
        }
        offset += static_cast<std::size_t>(written);
    }
    return true;
}

void ReadUntilWouldBlock(int fd, std::vector<char>& buffer) {
    char chunk[1024];
    for (;;) {
        const ssize_t count = ::read(fd, chunk, sizeof(chunk));
        if (count > 0) {
            buffer.insert(buffer.end(), chunk, chunk + count);
            continue;
        }
        if (count < 0 && errno == EINTR) {
            continue;
        }
        EXPECT_EQ(count, -1);
        EXPECT_TRUE(errno == EAGAIN || errno == EWOULDBLOCK);
        return;
    }
}

}  // namespace

TEST(NetworkCodecTest, PartialPacketIsRetainedUntilComplete) {
    std::vector<char> buffer;
    const std::string packet = network::Codec::Encode(1001, 7, 42, "hello");
    ASSERT_GT(packet.size(), sizeof(network::PacketHeader));

    buffer.insert(buffer.end(), packet.begin(), packet.begin() + 4);
    network::PacketHeader header{};
    std::string payload;
    EXPECT_FALSE(network::Codec::Decode(buffer, header, payload));

    buffer.insert(buffer.end(), packet.begin() + 4, packet.end());
    ASSERT_TRUE(network::Codec::Decode(buffer, header, payload));
    EXPECT_EQ(header.cmd, 1001);
    EXPECT_EQ(header.seq, 7u);
    EXPECT_EQ(header.uid, 42u);
    EXPECT_EQ(payload, "hello");
    EXPECT_TRUE(buffer.empty());
}

TEST(NetworkCodecTest, MultiplePacketsCanBeDecodedFromOneBuffer) {
    std::vector<char> buffer;
    const std::string first = network::Codec::Encode(1001, 1, 11, "hello");
    const std::string second = network::Codec::Encode(1002, 2, 22, "world");
    buffer.insert(buffer.end(), first.begin(), first.end());
    buffer.insert(buffer.end(), second.begin(), second.end());

    network::PacketHeader header{};
    std::string payload;
    ASSERT_TRUE(network::Codec::Decode(buffer, header, payload));
    EXPECT_EQ(header.cmd, 1001);
    EXPECT_EQ(header.uid, 11u);
    EXPECT_EQ(payload, "hello");

    ASSERT_TRUE(network::Codec::Decode(buffer, header, payload));
    EXPECT_EQ(header.cmd, 1002);
    EXPECT_EQ(header.uid, 22u);
    EXPECT_EQ(payload, "world");
    EXPECT_TRUE(buffer.empty());
}

TEST(NetworkCodecTest, NonBlockingReadDrainsPipeUntilWouldBlock) {
    int fds[2] = {-1, -1};
    ASSERT_EQ(::pipe(fds), 0);
    ASSERT_TRUE(SetNonBlocking(fds[0]));

    const std::string packet = network::Codec::Encode(1001, 3, 9, "pipe-test");
    ASSERT_TRUE(WriteAll(fds[1], packet));

    std::vector<char> buffer;
    ReadUntilWouldBlock(fds[0], buffer);
    EXPECT_EQ(buffer.size(), packet.size());

    network::PacketHeader header{};
    std::string payload;
    ASSERT_TRUE(network::Codec::Decode(buffer, header, payload));
    EXPECT_EQ(payload, "pipe-test");

    EXPECT_EQ(::close(fds[0]), 0);
    EXPECT_EQ(::close(fds[1]), 0);
}

int main(int argc, char** argv) {
    testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
