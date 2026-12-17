// Copyright 2024 KVCache.AI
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

#include "cuda_alike.h"
#include "transfer_engine.h"

#include <gtest/gtest.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

namespace {

using mooncake::Status;
using mooncake::TransferEngine;
using mooncake::Transport;

constexpr size_t kRegionBytes = 1 << 20;

void writeSignalFile(const std::string& dir, const char* name) {
    std::ofstream out(dir + "/" + name);
    out << "1";
}

bool waitForSignalFile(const std::string& dir, const char* name,
                       int timeout_ms = 30000) {
    const std::string path = dir + "/" + name;
    for (int elapsed = 0; elapsed < timeout_ms; elapsed += 50) {
        if (access(path.c_str(), F_OK) == 0) {
            return true;
        }
        usleep(50000);
    }
    return false;
}

int runChildTarget(const std::string& dir) {
    if (cudaSetDevice(0) != cudaSuccess) return 10;
    TransferEngine engine(true);
    if (engine.init(P2PHANDSHAKE, "127.0.0.1:0", "127.0.0.1", 0) != 0) {
        return 11;
    }

    char* base = nullptr;
    if (cudaMalloc(&base, 2 * kRegionBytes) != cudaSuccess) return 12;
    char* alias_a = base;
    char* alias_b = base + kRegionBytes;
    if (cudaMemset(alias_b, 0, kRegionBytes) != cudaSuccess) {
        cudaFree(base);
        return 13;
    }

    if (engine.registerLocalMemory(alias_a, kRegionBytes, "cuda:0") != 0 ||
        engine.registerLocalMemory(alias_b, kRegionBytes, "cuda:0") != 0) {
        cudaFree(base);
        return 14;
    }

    std::ofstream(dir + "/seg_name") << engine.getLocalIpAndPort();
    std::ofstream(dir + "/b_addr") << reinterpret_cast<uint64_t>(alias_b);

    // Unregister alias A while alias B remains live, then let the peer open
    // the segment and write to B.
    if (engine.unregisterLocalMemory(alias_a) != 0) {
        cudaFree(base);
        return 15;
    }
    // A second unregister of A must fail without dropping B's shared base.
    if (engine.unregisterLocalMemory(alias_a) == 0) {
        cudaFree(base);
        return 16;
    }
    writeSignalFile(dir, "unregistered");

    if (!waitForSignalFile(dir, "done")) {
        cudaFree(base);
        return 17;
    }

    std::vector<unsigned char> host(kRegionBytes, 0);
    if (cudaMemcpy(host.data(), alias_b, kRegionBytes,
                   cudaMemcpyDeviceToHost) != cudaSuccess) {
        cudaFree(base);
        return 18;
    }
    size_t matched = 0;
    for (unsigned char byte : host) {
        matched += (byte == 0xAB);
    }

    int rc = 0;
    if (matched != kRegionBytes) rc = 19;
    if (engine.unregisterLocalMemory(alias_b) != 0) rc = 20;
    if (engine.unregisterLocalMemory(alias_b) == 0) rc = 21;
    cudaFree(base);
    return rc;
}

int runChildInitiator(const std::string& dir) {
    if (cudaSetDevice(0) != cudaSuccess) return 30;
    TransferEngine engine(true);
    if (engine.init(P2PHANDSHAKE, "127.0.0.1:0", "127.0.0.1", 0) != 0) {
        return 31;
    }

    char* src = nullptr;
    if (cudaMalloc(&src, kRegionBytes) != cudaSuccess) return 32;
    if (cudaMemset(src, 0xAB, kRegionBytes) != cudaSuccess) {
        cudaFree(src);
        return 33;
    }
    if (engine.registerLocalMemory(src, kRegionBytes, "cuda:0") != 0) {
        cudaFree(src);
        return 34;
    }

    if (!waitForSignalFile(dir, "unregistered")) {
        cudaFree(src);
        return 35;
    }

    std::string peer;
    uint64_t b_addr = 0;
    {
        std::ifstream f(dir + "/seg_name");
        f >> peer;
    }
    {
        std::ifstream f(dir + "/b_addr");
        f >> b_addr;
    }

    Transport::SegmentHandle seg = engine.openSegment(peer);
    if (static_cast<int64_t>(seg) < 0) {
        writeSignalFile(dir, "done");
        cudaFree(src);
        return 36;
    }

    auto batch = engine.allocateBatchID(1);
    Transport::TransferRequest req;
    req.opcode = Transport::TransferRequest::WRITE;
    req.source = src;
    req.target_id = seg;
    req.target_offset = b_addr;
    req.length = kRegionBytes;

    Status s = engine.submitTransfer(batch, {req});
    int rc = 0;
    if (!s.ok()) {
        rc = 37;
    } else {
        Transport::TransferStatus st{};
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < deadline) {
            engine.getTransferStatus(batch, 0, st);
            if (st.s == Transport::COMPLETED || st.s == Transport::FAILED) {
                break;
            }
            usleep(1000);
        }
        if (st.s != Transport::COMPLETED) rc = 38;
    }

    engine.freeBatchID(batch);
    engine.unregisterLocalMemory(src);
    writeSignalFile(dir, "done");
    cudaFree(src);
    return rc;
}

pid_t spawnRole(const char* exe_path, const char* role,
                const std::string& dir) {
    pid_t pid = fork();
    if (pid == 0) {
        setenv("MC_INTRANODE_NVLINK", "1", 1);
        setenv("MC_INTRA_ALIAS_TEST_ROLE", role, 1);
        setenv("MC_INTRA_ALIAS_TEST_DIR", dir.c_str(), 1);
        char* const argv[] = {const_cast<char*>(exe_path), nullptr};
        execv(exe_path, argv);
        _exit(127);
    }
    return pid;
}

class IntraNodeNvlinkAliasTest : public ::testing::Test {
   protected:
    void SetUp() override {
        int device_count = 0;
        if (cudaGetDeviceCount(&device_count) != cudaSuccess ||
            device_count < 1) {
            GTEST_SKIP() << "CUDA device unavailable";
        }
    }
};

TEST_F(IntraNodeNvlinkAliasTest, AliasLifecycleAndUnregisterAfterFree) {
    setenv("MC_INTRANODE_NVLINK", "1", 1);
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);

    TransferEngine engine(true);
    ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:0", "127.0.0.1", 0), 0);

    char* base = nullptr;
    ASSERT_EQ(cudaMalloc(&base, 3 * kRegionBytes), cudaSuccess);
    char* alias_a = base + kRegionBytes;
    char* alias_b = base + 2 * kRegionBytes;

    ASSERT_EQ(engine.registerLocalMemory(alias_a, kRegionBytes, "cuda:0"), 0);
    // Overlapped re-registration is rejected by TransferEngine and must not
    // disturb alias_a's registration state.
    EXPECT_NE(engine.registerLocalMemory(alias_a, kRegionBytes, "cuda:0"), 0);
    ASSERT_EQ(engine.registerLocalMemory(alias_b, kRegionBytes, "cuda:0"), 0);

    // Unregistering the base address when only offset aliases were registered
    // must fail and preserve the live aliases.
    EXPECT_NE(engine.unregisterLocalMemory(base), 0);

    // Unregister alias A, then verify double-unregister fails without dropping
    // alias B.
    EXPECT_EQ(engine.unregisterLocalMemory(alias_a), 0);
    EXPECT_NE(engine.unregisterLocalMemory(alias_a), 0);

    // Freeing the underlying cudaMalloc block before unregistering the last
    // alias must still release the tracked base cleanly.
    ASSERT_EQ(cudaFree(base), cudaSuccess);
    EXPECT_EQ(engine.unregisterLocalMemory(alias_b), 0);
    EXPECT_NE(engine.unregisterLocalMemory(alias_b), 0);
}

TEST_F(IntraNodeNvlinkAliasTest,
       CrossProcessWriteToLiveAliasSucceedsAfterSiblingUnregister) {
    namespace fs = std::filesystem;
    std::string dir_tmpl = "/tmp/mc_intra_alias_XXXXXX";
    char* dir_cstr = mkdtemp(dir_tmpl.data());
    ASSERT_NE(dir_cstr, nullptr);
    const std::string dir(dir_cstr);

    pid_t target_pid = spawnRole("/proc/self/exe", "target", dir);
    ASSERT_GT(target_pid, 0);
    pid_t init_pid = spawnRole("/proc/self/exe", "init", dir);
    ASSERT_GT(init_pid, 0);

    int target_status = 0;
    int init_status = 0;
    ASSERT_EQ(waitpid(init_pid, &init_status, 0), init_pid);
    ASSERT_EQ(waitpid(target_pid, &target_status, 0), target_pid);
    fs::remove_all(dir);

    ASSERT_TRUE(WIFEXITED(init_status));
    ASSERT_TRUE(WIFEXITED(target_status));
    EXPECT_EQ(WEXITSTATUS(init_status), 0);
    EXPECT_EQ(WEXITSTATUS(target_status), 0);
}

}  // namespace

int main(int argc, char** argv) {
    if (const char* role = getenv("MC_INTRA_ALIAS_TEST_ROLE")) {
        const char* dir = getenv("MC_INTRA_ALIAS_TEST_DIR");
        if (!dir) return 2;
        if (strcmp(role, "target") == 0) return runChildTarget(dir);
        if (strcmp(role, "init") == 0) return runChildInitiator(dir);
        return 3;
    }
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
