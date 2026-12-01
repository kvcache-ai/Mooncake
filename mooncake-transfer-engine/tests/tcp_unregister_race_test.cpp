// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Classic TCP unregister race (#6001): a WRITE accepted against a registered
// buffer must not land in a replacement mapping after unregisterLocalMemory
// has returned. The body is deliberately withheld until after unregister.

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <thread>

#include <arpa/inet.h>
#include <endian.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <unistd.h>

#include <glog/logging.h>

#include "transfer_engine.h"
#include "transfer_metadata.h"

using namespace mooncake;

namespace {

struct RawTcpHeader {
    uint64_t size;
    uint64_t addr;
    uint8_t opcode;
};
static_assert(sizeof(RawTcpHeader) == 24);

struct ForceTcpEnv {
    ForceTcpEnv() {
        const char* old = std::getenv("MC_FORCE_TCP");
        if (old) {
            had_ = true;
            old_ = old;
        }
        setenv("MC_FORCE_TCP", "1", 1);
    }
    ~ForceTcpEnv() {
        if (had_)
            setenv("MC_FORCE_TCP", old_.c_str(), 1);
        else
            unsetenv("MC_FORCE_TCP");
    }
    bool had_ = false;
    std::string old_;
};

constexpr size_t kBufSize = 2 << 20;  // 2 MiB

class TcpUnregisterRaceTest : public ::testing::Test {
   protected:
    TransferEngine* engine_ = nullptr;
    void* dst_ = nullptr;
    int data_port_ = 0;
    std::unique_ptr<ForceTcpEnv> force_tcp_;

    void SetUp() override {
        static bool logging_ready = false;
        if (!logging_ready) {
            google::InitGoogleLogging("tcp_unregister_race_test");
            FLAGS_logtostderr = 1;
            logging_ready = true;
        }
        setenv("MOONCAKE_LOCAL_HOSTNAME", "127.0.0.1", 1);
        force_tcp_ = std::make_unique<ForceTcpEnv>();
        engine_ = new TransferEngine(true);
        ASSERT_EQ(engine_->init(P2PHANDSHAKE, "", "", 0, "tcp"), 0);
        dst_ = mmap(nullptr, kBufSize, PROT_READ | PROT_WRITE,
                    MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        ASSERT_NE(dst_, MAP_FAILED);
        memset(dst_, 'o', kBufSize);
        ASSERT_EQ(engine_->registerLocalMemory(dst_, kBufSize), 0);
        auto desc =
            engine_->getMetadata()->getSegmentDescByID(LOCAL_SEGMENT_ID);
        ASSERT_NE(desc, nullptr);
        data_port_ = desc->tcp_data_port;
    }

    void TearDown() override {
        if (engine_) {
            delete engine_;
            engine_ = nullptr;
        }
        if (dst_ != MAP_FAILED && dst_ != nullptr) {
            munmap(dst_, kBufSize);
            dst_ = nullptr;
        }
        force_tcp_.reset();
    }

    int connectToDataPort() {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) return -1;
        timeval timeout{8, 0};
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
        sockaddr_in server{};
        server.sin_family = AF_INET;
        server.sin_port = htons(static_cast<uint16_t>(data_port_));
        server.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        if (connect(fd, reinterpret_cast<sockaddr*>(&server), sizeof(server)) !=
            0) {
            close(fd);
            return -1;
        }
        return fd;
    }

    bool sendAll(int fd, const void* buf, size_t len) {
        const char* p = static_cast<const char*>(buf);
        for (size_t sent = 0; sent < len;) {
            ssize_t n = send(fd, p + sent, len - sent, MSG_NOSIGNAL);
            if (n <= 0) return false;
            sent += static_cast<size_t>(n);
        }
        return true;
    }

    bool sendHeader(int fd, uint64_t addr, uint64_t size) {
        RawTcpHeader header{htole64(size), htole64(addr), 0x81};
        return sendAll(fd, &header, sizeof(header));
    }

    bool sendBody(int fd, char fill, size_t size) {
        std::array<char, 65536> chunk;
        chunk.fill(fill);
        for (size_t sent = 0; sent < size;) {
            size_t n = std::min(chunk.size(), size - sent);
            if (!sendAll(fd, chunk.data(), n)) return false;
            sent += n;
        }
        return true;
    }

    uint64_t recvAck(int fd) {
        uint64_t frame = 0;
        recv(fd, &frame, sizeof(frame), MSG_WAITALL);
        return le64toh(frame);
    }
};

TEST_F(TcpUnregisterRaceTest, SplitBodyOverwritesReplacementAfterUnregister) {
    int fd = connectToDataPort();
    ASSERT_GE(fd, 0);

    ASSERT_TRUE(sendHeader(fd, reinterpret_cast<uint64_t>(dst_), kBufSize));
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    int rc = engine_->unregisterLocalMemory(dst_);
    ASSERT_EQ(rc, 0);

    void* replacement = mmap(dst_, kBufSize, PROT_READ | PROT_WRITE,
                             MAP_PRIVATE | MAP_ANONYMOUS | MAP_FIXED, -1, 0);
    ASSERT_EQ(replacement, dst_);
    memset(dst_, 'R', kBufSize);

    ASSERT_TRUE(sendBody(fd, 'n', kBufSize));
    uint64_t ack = recvAck(fd);

    size_t overwritten = 0;
    for (size_t i = 0; i < kBufSize; ++i)
        overwritten += static_cast<char*>(dst_)[i] == 'n';

    printf("unregister_rc=%d ack=0x%lx replacement overwritten=%zu/%zu\n", rc,
           static_cast<unsigned long>(ack), overwritten, kBufSize);
    close(fd);

    EXPECT_EQ(overwritten, 0u)
        << "replacement mapping was written after unregister returned";
}

TEST_F(TcpUnregisterRaceTest, ControlNormalWriteCompletes) {
    int fd = connectToDataPort();
    ASSERT_GE(fd, 0);

    ASSERT_TRUE(sendHeader(fd, reinterpret_cast<uint64_t>(dst_), kBufSize));
    ASSERT_TRUE(sendBody(fd, 'n', kBufSize));
    uint64_t ack = recvAck(fd);

    size_t correct = 0;
    for (size_t i = 0; i < kBufSize; ++i)
        correct += static_cast<char*>(dst_)[i] == 'n';

    printf("control ack=0x%lx bytes_correct=%zu/%zu\n",
           static_cast<unsigned long>(ack), correct, kBufSize);
    close(fd);

    EXPECT_EQ(correct, kBufSize);
}

}  // namespace
