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

#include <gtest/gtest.h>

#include <errno.h>
#include <fcntl.h>
#include <linux/magic.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/vfs.h>
#include <unistd.h>

#include <atomic>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common.h"
#include "multi_transport.h"
#include "shm_hugepage_test_util.h"
#include "transfer_metadata.h"
#include "transport/shm_transport/shm_transport.h"

namespace mooncake {

class MultiTransportTestPeer {
   public:
    static Status selectTransport(MultiTransport& multi,
                                  const Transport::TransferRequest& entry,
                                  Transport*& transport,
                                  bool* allows_reuse = nullptr) {
        return multi.selectTransport(entry, transport, allows_reuse);
    }

    static Status selectTransports(
        MultiTransport& multi,
        const std::vector<Transport::TransferRequest>& entries,
        std::vector<Transport*>& transports) {
        return multi.selectTransports(entries, transports);
    }
};

class ShmTransportTestPeer {
   public:
    static int install(ShmTransport& transport, std::string& local_server_name,
                       std::shared_ptr<TransferMetadata> metadata) {
        std::shared_ptr<Topology> topo;
        return transport.install(local_server_name, metadata, topo);
    }

    static Status relocate(ShmTransport& transport, uint64_t& address,
                           uint64_t length, Transport::SegmentID target_id) {
        return transport.relocateSharedMemoryAddress(address, length,
                                                     target_id);
    }

    static Status relocatePinned(
        ShmTransport& transport, uint64_t& address, uint64_t length,
        Transport::SegmentID target_id,
        std::unique_ptr<ShmTransport::MappingPin>& pin) {
        pin = std::make_unique<ShmTransport::MappingPin>();
        return transport.relocateSharedMemoryAddress(address, length, target_id,
                                                     pin.get());
    }

    static uint32_t pinCount(ShmTransport& transport,
                             Transport::SegmentID target_id, uint64_t addr) {
        RWSpinlock::ReadGuard guard(transport.relocate_lock_);
        auto it = transport.relocate_map_.find(target_id);
        if (it == transport.relocate_map_.end()) return 0;
        auto mapping = it->second.find(addr);
        if (mapping == it->second.end() || !mapping->second) return 0;
        return mapping->second->pin_count.load();
    }

    static size_t mappingCount(ShmTransport& transport,
                               Transport::SegmentID target_id) {
        RWSpinlock::ReadGuard guard(transport.relocate_lock_);
        auto it = transport.relocate_map_.find(target_id);
        return it == transport.relocate_map_.end() ? 0 : it->second.size();
    }

    static size_t maxMappingsPerTarget() {
        return ShmTransport::kMaxMappingsPerTarget;
    }

    static void* createSharedMemory(ShmTransport& transport,
                                    const std::string& path, size_t size,
                                    int* error = nullptr) {
        return transport.createSharedMemory(path, size, error);
    }

    static int registerLocalMemory(ShmTransport& transport, void* addr,
                                   size_t length,
                                   const std::string& location = "cpu:0") {
        return transport.registerLocalMemory(addr, length, location, true,
                                             true);
    }

    static int registerLocalMemoryBatch(
        ShmTransport& transport,
        const std::vector<Transport::BufferEntry>& buffer_list,
        const std::string& location = "cpu:0") {
        return transport.registerLocalMemoryBatch(buffer_list, location);
    }
};

namespace {

constexpr Transport::SegmentID kPeerSegmentId = 1;
constexpr uint64_t kRemoteAddress = 0x10000000;

class ScopedShmFile {
   public:
    explicit ScopedShmFile(size_t length, const std::string& tag = "test")
        : name_(std::string(kPosixShmNamePrefix) + tag + "_" +
                std::to_string(getpid()) + "_" +
                std::to_string(reinterpret_cast<uintptr_t>(this))),
          length_(length) {
        shm_unlink(name_.c_str());
        fd_ = shm_open(name_.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
        EXPECT_GE(fd_, 0);
        if (fd_ >= 0) {
            EXPECT_EQ(ftruncate(fd_, static_cast<off_t>(length_)), 0);
            addr_ = mmap(nullptr, length_, PROT_READ | PROT_WRITE, MAP_SHARED,
                         fd_, 0);
            EXPECT_NE(addr_, MAP_FAILED);
        }
    }

    ~ScopedShmFile() {
        if (addr_ && addr_ != MAP_FAILED) munmap(addr_, length_);
        if (fd_ >= 0) close(fd_);
        shm_unlink(name_.c_str());
    }

    const std::string& name() const { return name_; }
    void* addr() const { return addr_; }

   private:
    std::string name_;
    size_t length_;
    int fd_{-1};
    void* addr_{nullptr};
};

void addPeerBuffers(
    TransferMetadata& metadata,
    const std::vector<std::pair<std::string, uint64_t>>& buffers,
    size_t length) {
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = "127.0.0.1:19001";
    desc->protocol = "tcp";
    for (const auto& buffer_info : buffers) {
        TransferMetadata::BufferDesc buffer;
        buffer.name = "cpu:0";
        buffer.addr = buffer_info.second;
        buffer.length = length;
        buffer.shm_name = buffer_info.first;
        desc->buffers.push_back(buffer);
    }
    metadata.addLocalSegment(kPeerSegmentId, desc->name, std::move(desc));
}

void addPeerSegment(TransferMetadata& metadata, const std::string& shm_name,
                    uint64_t remote_addr, size_t length) {
    addPeerBuffers(metadata, {{shm_name, remote_addr}}, length);
}

}  // namespace

TEST(ShmNameTest, PrefixDetectsPosixNames) {
    EXPECT_TRUE(isPosixShmName("/mooncake_1234_abcdefgh"));
    EXPECT_TRUE(isPosixShmName("mooncake_1234_abcdefgh"));
    EXPECT_TRUE(isPosixShmName("/dev/hugepages/mooncake_1234_abcdefgh"));
    EXPECT_TRUE(isFilesystemShmPath("/dev/hugepages/mooncake_1234_abcdefgh"));
    EXPECT_FALSE(isFilesystemShmPath("/mooncake_1234_abcdefgh"));
    EXPECT_TRUE(pathHasDotDotComponent("/dev/hugepages/../../tmp/mooncake_x"));
    EXPECT_FALSE(isFilesystemShmPath("/dev/hugepages/../../tmp/mooncake_x"));
    EXPECT_FALSE(pathHasDotDotComponent("/dev/hugepages/mooncake_x"));
    EXPECT_FALSE(isPosixShmName(""));
    EXPECT_FALSE(isPosixShmName("/mooncake_"));
    EXPECT_FALSE(isPosixShmName("mooncake_"));
    EXPECT_FALSE(isPosixShmName("cuda-ipc-handle"));
    EXPECT_FALSE(isPosixShmName("/dev/hugepages/other_file"));
}

TEST(ShmTransportTest, SharesRelocationAcrossThreads) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    ScopedShmFile shm_file(page_size);
    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    addPeerSegment(*metadata, shm_file.name(), kRemoteAddress, page_size);

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    constexpr size_t kThreadCount = 8;
    std::vector<uint64_t> relocated(kThreadCount, kRemoteAddress);
    std::vector<std::thread> threads;
    threads.reserve(kThreadCount);
    for (size_t i = 0; i < kThreadCount; ++i) {
        threads.emplace_back([&transport, &relocated, i, page_size]() {
            auto status = ShmTransportTestPeer::relocate(
                transport, relocated[i], page_size, kPeerSegmentId);
            EXPECT_TRUE(status.ok()) << status.ToString();
        });
    }
    for (auto& thread : threads) thread.join();

    for (uint64_t address : relocated) EXPECT_EQ(address, relocated.front());
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, kPeerSegmentId), 1);

    auto* mapped = reinterpret_cast<char*>(relocated.front());
    mapped[0] = 0x5a;
    EXPECT_EQ(static_cast<unsigned char*>(shm_file.addr())[0], 0x5a);
}

TEST(ShmTransportTest, ConsumerDoesNotCreateMissingFile) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    const std::string shm_name = std::string(kPosixShmNamePrefix) + "missing_" +
                                 std::to_string(getpid());
    shm_unlink(shm_name.c_str());

    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    addPeerSegment(*metadata, shm_name, kRemoteAddress, page_size);

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    uint64_t address = kRemoteAddress;
    auto status = ShmTransportTestPeer::relocate(transport, address, page_size,
                                                 kPeerSegmentId);
    EXPECT_FALSE(status.ok());

    std::string_view key = shm_name;
    if (!key.empty() && key.front() == '/') key.remove_prefix(1);
    std::string path = std::string("/dev/shm/") + std::string(key);
    EXPECT_EQ(access(path.c_str(), F_OK), -1);
    EXPECT_EQ(errno, ENOENT);
}

TEST(ShmTransportTest, RejectsBackingFileShorterThanBuffer) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    const std::string shm_name =
        std::string(kPosixShmNamePrefix) + "short_" + std::to_string(getpid());
    shm_unlink(shm_name.c_str());
    int fd = shm_open(shm_name.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(ftruncate(fd, static_cast<off_t>(page_size / 2)), 0);
    close(fd);

    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    addPeerSegment(*metadata, shm_name, kRemoteAddress, page_size);

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    uint64_t address = kRemoteAddress;
    auto status = ShmTransportTestPeer::relocate(transport, address, page_size,
                                                 kPeerSegmentId);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, kPeerSegmentId), 0);

    shm_unlink(shm_name.c_str());
}

TEST(ShmTransportTest, CreateSharedMemoryDoesNotTruncateExisting) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    ScopedShmFile shm_file(page_size);
    std::memset(shm_file.addr(), 0x3c, page_size);

    ShmTransport transport;
    int error = 0;
    void* mapped = ShmTransportTestPeer::createSharedMemory(
        transport, shm_file.name(), page_size, &error);
    EXPECT_EQ(mapped, nullptr);
    EXPECT_EQ(error, EEXIST);
    EXPECT_EQ(static_cast<unsigned char*>(shm_file.addr())[0], 0x3c);
}

TEST(ShmTransportTest, RelocateMissKeepsExistingMappings) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    ScopedShmFile shm_file(page_size);
    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    addPeerSegment(*metadata, shm_file.name(), kRemoteAddress, page_size);

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    uint64_t address = kRemoteAddress;
    ASSERT_TRUE(ShmTransportTestPeer::relocate(transport, address, page_size,
                                               kPeerSegmentId)
                    .ok());
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, kPeerSegmentId), 1);

    uint64_t missing = kRemoteAddress + page_size * 4;
    auto status = ShmTransportTestPeer::relocate(transport, missing, page_size,
                                                 kPeerSegmentId);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, kPeerSegmentId), 1);
}

TEST(ShmTransportTest, RelocateInvalidatesStaleShmName) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    ScopedShmFile first(page_size, "first");
    ScopedShmFile second(page_size, "second");
    std::memset(first.addr(), 0x11, page_size);
    std::memset(second.addr(), 0x22, page_size);

    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    addPeerSegment(*metadata, first.name(), kRemoteAddress, page_size);

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    uint64_t address = kRemoteAddress;
    ASSERT_TRUE(ShmTransportTestPeer::relocate(transport, address, page_size,
                                               kPeerSegmentId)
                    .ok());
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, kPeerSegmentId), 1);
    std::memset(reinterpret_cast<void*>(address), 0xaa, page_size);
    EXPECT_EQ(static_cast<unsigned char*>(first.addr())[0], 0xaa);
    EXPECT_EQ(static_cast<unsigned char*>(second.addr())[0], 0x22);

    addPeerSegment(*metadata, second.name(), kRemoteAddress, page_size);
    address = kRemoteAddress;
    ASSERT_TRUE(ShmTransportTestPeer::relocate(transport, address, page_size,
                                               kPeerSegmentId)
                    .ok());
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, kPeerSegmentId), 1);
    std::memset(reinterpret_cast<void*>(address), 0xbb, page_size);
    EXPECT_EQ(static_cast<unsigned char*>(first.addr())[0], 0xaa);
    EXPECT_EQ(static_cast<unsigned char*>(second.addr())[0], 0xbb);
}

TEST(ShmTransportTest, RelocateUnlinkedObjectDropsMapping) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    ScopedShmFile shm_file(page_size);
    std::memset(shm_file.addr(), 0x11, page_size);

    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    addPeerSegment(*metadata, shm_file.name(), kRemoteAddress, page_size);

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    uint64_t address = kRemoteAddress;
    ASSERT_TRUE(ShmTransportTestPeer::relocate(transport, address, page_size,
                                               kPeerSegmentId)
                    .ok());
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, kPeerSegmentId), 1);
    std::memset(reinterpret_cast<void*>(address), 0xaa, page_size);
    EXPECT_EQ(static_cast<unsigned char*>(shm_file.addr())[0], 0xaa);

    ASSERT_EQ(shm_unlink(shm_file.name().c_str()), 0);
    address = kRemoteAddress;
    auto status = ShmTransportTestPeer::relocate(transport, address, page_size,
                                                 kPeerSegmentId);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, kPeerSegmentId), 0);
    EXPECT_EQ(static_cast<unsigned char*>(shm_file.addr())[0], 0xaa);
}

TEST(ShmTransportTest, RelocatePrunesAddrsNotInDescriptor) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    ScopedShmFile first(page_size, "keep");
    ScopedShmFile second(page_size, "drop");
    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    addPeerBuffers(*metadata,
                   {{first.name(), kRemoteAddress},
                    {second.name(), kRemoteAddress + page_size}},
                   page_size);

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    uint64_t first_addr = kRemoteAddress;
    uint64_t second_addr = kRemoteAddress + page_size;
    ASSERT_TRUE(ShmTransportTestPeer::relocate(transport, first_addr, page_size,
                                               kPeerSegmentId)
                    .ok());
    ASSERT_TRUE(ShmTransportTestPeer::relocate(transport, second_addr,
                                               page_size, kPeerSegmentId)
                    .ok());
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, kPeerSegmentId), 2);

    addPeerBuffers(*metadata, {{first.name(), kRemoteAddress}}, page_size);
    first_addr = kRemoteAddress;
    ASSERT_TRUE(ShmTransportTestPeer::relocate(transport, first_addr, page_size,
                                               kPeerSegmentId)
                    .ok());
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, kPeerSegmentId), 1);
}

TEST(ShmTransportTest, RelocateCapsMappingsPerTarget) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    const size_t cap = ShmTransportTestPeer::maxMappingsPerTarget();
    std::vector<std::unique_ptr<ScopedShmFile>> files;
    std::vector<std::pair<std::string, uint64_t>> buffers;
    files.reserve(cap + 1);
    buffers.reserve(cap + 1);
    for (size_t i = 0; i < cap + 1; ++i) {
        files.push_back(std::make_unique<ScopedShmFile>(
            page_size, "cap" + std::to_string(i)));
        buffers.emplace_back(files.back()->name(),
                             kRemoteAddress + i * page_size);
    }

    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    addPeerBuffers(*metadata, buffers, page_size);

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    for (const auto& buffer : buffers) {
        uint64_t address = buffer.second;
        ASSERT_TRUE(ShmTransportTestPeer::relocate(transport, address,
                                                   page_size, kPeerSegmentId)
                        .ok());
    }
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, kPeerSegmentId),
              cap);
}

TEST(ShmTransportTest, RelocatePinSurvivesCap) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    const size_t cap = ShmTransportTestPeer::maxMappingsPerTarget();
    std::vector<std::unique_ptr<ScopedShmFile>> files;
    std::vector<std::pair<std::string, uint64_t>> buffers;
    files.reserve(cap + 1);
    buffers.reserve(cap + 1);
    for (size_t i = 0; i < cap + 1; ++i) {
        files.push_back(std::make_unique<ScopedShmFile>(
            page_size, "pin-cap" + std::to_string(i)));
        buffers.emplace_back(files.back()->name(),
                             kRemoteAddress + i * page_size);
    }

    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    addPeerBuffers(*metadata, buffers, page_size);

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    uint64_t pinned_addr = buffers.front().second;
    std::unique_ptr<ShmTransport::MappingPin> pin;
    ASSERT_TRUE(ShmTransportTestPeer::relocatePinned(
                    transport, pinned_addr, page_size, kPeerSegmentId, pin)
                    .ok());
    ASSERT_TRUE(pin && *pin);
    EXPECT_EQ(ShmTransportTestPeer::pinCount(transport, kPeerSegmentId,
                                             buffers.front().second),
              1u);

    for (size_t i = 1; i < buffers.size(); ++i) {
        uint64_t address = buffers[i].second;
        ASSERT_TRUE(ShmTransportTestPeer::relocate(transport, address,
                                                   page_size, kPeerSegmentId)
                        .ok());
    }
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, kPeerSegmentId),
              cap);
    EXPECT_EQ(ShmTransportTestPeer::pinCount(transport, kPeerSegmentId,
                                             buffers.front().second),
              1u);

    std::memset(reinterpret_cast<void*>(pinned_addr), 0xab, page_size);
    EXPECT_EQ(static_cast<unsigned char*>(files.front()->addr())[0], 0xab);

    pin.reset();
    EXPECT_EQ(ShmTransportTestPeer::pinCount(transport, kPeerSegmentId,
                                             buffers.front().second),
              0u);
}

TEST(ShmTransportTest, RelocatePinSurvivesPrune) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    ScopedShmFile first(page_size, "keep");
    ScopedShmFile second(page_size, "drop");
    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    addPeerBuffers(*metadata,
                   {{first.name(), kRemoteAddress},
                    {second.name(), kRemoteAddress + page_size}},
                   page_size);

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    uint64_t first_addr = kRemoteAddress;
    uint64_t second_addr = kRemoteAddress + page_size;
    ASSERT_TRUE(ShmTransportTestPeer::relocate(transport, first_addr, page_size,
                                               kPeerSegmentId)
                    .ok());
    std::unique_ptr<ShmTransport::MappingPin> pin;
    ASSERT_TRUE(ShmTransportTestPeer::relocatePinned(
                    transport, second_addr, page_size, kPeerSegmentId, pin)
                    .ok());
    ASSERT_TRUE(pin && *pin);
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, kPeerSegmentId), 2);

    addPeerBuffers(*metadata, {{first.name(), kRemoteAddress}}, page_size);
    first_addr = kRemoteAddress;
    ASSERT_TRUE(ShmTransportTestPeer::relocate(transport, first_addr, page_size,
                                               kPeerSegmentId)
                    .ok());
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, kPeerSegmentId), 1);

    std::memset(reinterpret_cast<void*>(second_addr), 0xcd, page_size);
    EXPECT_EQ(static_cast<unsigned char*>(second.addr())[0], 0xcd);

    pin.reset();
    std::memset(reinterpret_cast<void*>(first_addr), 0xef, page_size);
    EXPECT_EQ(static_cast<unsigned char*>(first.addr())[0], 0xef);
}

TEST(ShmTransportTest, RelocateCopySurvivesConcurrentCap) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    const size_t cap = ShmTransportTestPeer::maxMappingsPerTarget();
    std::vector<std::unique_ptr<ScopedShmFile>> files;
    std::vector<std::pair<std::string, uint64_t>> buffers;
    files.reserve(cap + 1);
    buffers.reserve(cap + 1);
    for (size_t i = 0; i < cap + 1; ++i) {
        files.push_back(std::make_unique<ScopedShmFile>(
            page_size, "race" + std::to_string(i)));
        buffers.emplace_back(files.back()->name(),
                             kRemoteAddress + i * page_size);
    }

    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    addPeerBuffers(*metadata, buffers, page_size);

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    uint64_t pinned_addr = buffers.front().second;
    std::unique_ptr<ShmTransport::MappingPin> pin;
    ASSERT_TRUE(ShmTransportTestPeer::relocatePinned(
                    transport, pinned_addr, page_size, kPeerSegmentId, pin)
                    .ok());
    ASSERT_TRUE(pin && *pin);

    std::atomic<bool> stop{false};
    std::thread copier([&]() {
        std::vector<char> src(page_size, 0x5a);
        // The cap loop may finish before this thread is scheduled.
        do {
            std::memcpy(reinterpret_cast<void*>(pinned_addr), src.data(),
                        page_size);
        } while (!stop.load());
    });
    for (int round = 0; round < 4; ++round) {
        for (const auto& buffer : buffers) {
            uint64_t address = buffer.second;
            auto status = ShmTransportTestPeer::relocate(
                transport, address, page_size, kPeerSegmentId);
            EXPECT_TRUE(status.ok()) << status.ToString();
        }
    }
    stop.store(true);
    copier.join();
    pin.reset();
    EXPECT_EQ(static_cast<unsigned char*>(files.front()->addr())[0], 0x5a);
}

TEST(ShmTransportTest, SubmitIsAllOrNothingWhenRelocateFailsMidBatch) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    ScopedShmFile shm_file(page_size);
    std::memset(shm_file.addr(), 0x11, page_size);

    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    addPeerSegment(*metadata, shm_file.name(), kRemoteAddress, page_size);

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    std::vector<char> src(page_size, 0x22);
    Transport::TransferRequest ok;
    ok.opcode = Transport::TransferRequest::WRITE;
    ok.source = src.data();
    ok.target_id = kPeerSegmentId;
    ok.target_offset = kRemoteAddress;
    ok.length = page_size;

    Transport::TransferRequest bad = ok;
    bad.target_offset = kRemoteAddress + page_size * 8;

    auto batch = transport.allocateBatchID(2);
    ASSERT_NE(batch, static_cast<Transport::BatchID>(ERR_MEMORY));
    auto status = transport.submitTransfer(batch, {ok, bad});
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(static_cast<unsigned char*>(shm_file.addr())[0], 0x11);
    ASSERT_TRUE(transport.freeBatchID(batch).ok());
}

TEST(ShmTransportTest, LocalSegmentCopiesWithoutShmOpen) {
    const size_t length = 4096;
    std::vector<char> src(length, 0x44);
    std::vector<char> dst(length, 0);

    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    Transport::TransferRequest req;
    req.opcode = Transport::TransferRequest::WRITE;
    req.source = src.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(dst.data());
    req.length = length;

    auto batch = transport.allocateBatchID(1);
    ASSERT_TRUE(transport.submitTransfer(batch, {req}).ok());
    Transport::TransferStatus st;
    ASSERT_TRUE(transport.getTransferStatus(batch, 0, st).ok());
    EXPECT_EQ(st.s, Transport::TransferStatusEnum::COMPLETED);
    EXPECT_EQ(dst, src);
    ASSERT_TRUE(transport.freeBatchID(batch).ok());
}

TEST(ShmTransportTest, RegisterRejectsSubRangeAndOverflow) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    void* base = transport.allocateSharedMemory(page_size * 2);
    ASSERT_NE(base, nullptr);
    auto* mid = static_cast<char*>(base) + page_size;
    EXPECT_EQ(
        ShmTransportTestPeer::registerLocalMemory(transport, mid, page_size),
        ERR_INVALID_ARGUMENT);
    EXPECT_EQ(ShmTransportTestPeer::registerLocalMemory(transport, base,
                                                        page_size * 2 + 1),
              ERR_INVALID_ARGUMENT);

    std::vector<char> heap(page_size);
    EXPECT_EQ(ShmTransportTestPeer::registerLocalMemory(transport, heap.data(),
                                                        page_size),
              0);

    ASSERT_EQ(
        ShmTransportTestPeer::registerLocalMemory(transport, base, page_size),
        0);
    auto desc = metadata->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_TRUE(desc);
    ASSERT_EQ(desc->buffers.size(), 1u);
    EXPECT_EQ(desc->buffers[0].addr, reinterpret_cast<uint64_t>(base));
    EXPECT_EQ(desc->buffers[0].length, page_size);
    EXPECT_TRUE(isPosixShmName(desc->buffers[0].shm_name));

    ASSERT_EQ(transport.freeSharedMemory(base), 0);
}

TEST(ShmTransportTest, RegisterBatchSkipsMallocAndExportsShm) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    std::vector<char> heap(page_size);
    Transport::BufferEntry heap_entry{heap.data(), page_size};
    EXPECT_EQ(
        ShmTransportTestPeer::registerLocalMemoryBatch(transport, {heap_entry}),
        0);
    auto desc = metadata->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_TRUE(desc);
    for (const auto& buffer : desc->buffers) {
        EXPECT_FALSE(isPosixShmName(buffer.shm_name));
    }

    void* base = transport.allocateSharedMemory(page_size);
    ASSERT_NE(base, nullptr);
    std::string shm_name;
    ASSERT_TRUE(transport.getShmName(base, &shm_name));
    ASSERT_FALSE(shm_name.empty());
    EXPECT_EQ(shm_name.front(), '/');
    EXPECT_TRUE(isPosixShmName(shm_name));

    Transport::BufferEntry shm_entry{base, page_size};
    EXPECT_EQ(ShmTransportTestPeer::registerLocalMemoryBatch(
                  transport, {heap_entry, shm_entry}),
              0);
    desc = metadata->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_TRUE(desc);
    int posix_buffers = 0;
    for (const auto& buffer : desc->buffers) {
        if (isPosixShmName(buffer.shm_name)) ++posix_buffers;
    }
    EXPECT_EQ(posix_buffers, 1);
    ASSERT_EQ(transport.freeSharedMemory(base), 0);
}

TEST(ShmTransportTest, RegisterShorterPrefixAndPeerRelocate) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    const size_t alloc_len = page_size * 2;
    const size_t prefix_len = page_size;
    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    void* base = transport.allocateSharedMemory(alloc_len);
    ASSERT_NE(base, nullptr);
    std::string shm_name;
    ASSERT_TRUE(transport.getShmName(base, &shm_name));

    ASSERT_EQ(
        ShmTransportTestPeer::registerLocalMemory(transport, base, prefix_len),
        0);
    auto desc = metadata->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_TRUE(desc);
    ASSERT_FALSE(desc->buffers.empty());
    EXPECT_EQ(desc->buffers[0].length, prefix_len);

    addPeerSegment(*metadata, shm_name, kRemoteAddress, prefix_len);
    uint64_t relocated = kRemoteAddress;
    ASSERT_TRUE(ShmTransportTestPeer::relocate(transport, relocated, prefix_len,
                                               kPeerSegmentId)
                    .ok());
    EXPECT_NE(relocated, kRemoteAddress);
    auto* mapped = reinterpret_cast<char*>(relocated);
    mapped[0] = 0x5d;
    EXPECT_EQ(static_cast<char*>(base)[0], 0x5d);

    ASSERT_EQ(transport.freeSharedMemory(base), 0);
}

class ShmHugepageAllocateTest : public ::testing::TestWithParam<size_t> {};

TEST_P(ShmHugepageAllocateTest, AllocateRegisterAndRelocate) {
    const size_t length = GetParam();
    auto mount = FindHugetlbfsMount(length);
    if (!mount) {
        GTEST_SKIP() << "No writable " << HugepageSizeLabel(length)
                     << " hugetlbfs mount";
    }

    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    SharedMemoryOptions opt;
    opt.use_hugepage = true;
    opt.hugepage_size = length;
    opt.hugetlbfs_path = *mount;
    opt.populate = false;

    void* base = transport.allocateSharedMemory(length, opt);
    if (!base) {
        GTEST_SKIP() << HugepageSizeLabel(length)
                     << " hugetlbfs mount present but allocation failed "
                        "(no free hugepages?)";
    }
    std::string shm_name;
    ASSERT_TRUE(transport.getShmName(base, &shm_name));
    EXPECT_TRUE(isFilesystemShmPath(shm_name));
    EXPECT_TRUE(isPosixShmName(shm_name));
    EXPECT_EQ(shm_name.rfind(*mount, 0), 0u);

    ASSERT_EQ(
        ShmTransportTestPeer::registerLocalMemory(transport, base, length), 0);
    auto desc = metadata->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_TRUE(desc);
    ASSERT_FALSE(desc->buffers.empty());
    EXPECT_TRUE(isFilesystemShmPath(desc->buffers[0].shm_name));
    EXPECT_EQ(desc->buffers[0].length, length);

    addPeerSegment(*metadata, shm_name, kRemoteAddress, length);
    uint64_t relocated = kRemoteAddress;
    ASSERT_TRUE(ShmTransportTestPeer::relocate(transport, relocated, length,
                                               kPeerSegmentId)
                    .ok());
    EXPECT_NE(relocated, kRemoteAddress);
    auto* mapped = reinterpret_cast<char*>(relocated);
    mapped[0] = 0x5a;
    EXPECT_EQ(static_cast<char*>(base)[0], 0x5a);

    ASSERT_EQ(transport.freeSharedMemory(base), 0);
    EXPECT_EQ(access(shm_name.c_str(), F_OK), -1);
}

INSTANTIATE_TEST_SUITE_P(HugepageSizes, ShmHugepageAllocateTest,
                         ::testing::Values(SharedMemoryOptions::kHugepage2MB,
                                           SharedMemoryOptions::kHugepage512MB,
                                           SharedMemoryOptions::kHugepage1GB),
                         [](const testing::TestParamInfo<size_t>& info) {
                             return HugepageSizeTestName(info.param);
                         });

TEST(ShmTransportTest, HugepageRejectsUnsupportedSize) {
    ShmTransport transport;
    SharedMemoryOptions opt;
    opt.use_hugepage = true;
    opt.hugepage_size = 64ULL * 1024;  // not a Store/TE hugepage size
    opt.hugetlbfs_path = "/tmp/mooncake_hugepages_2m";
    EXPECT_EQ(transport.allocateSharedMemory(opt.hugepage_size, opt), nullptr);
}

TEST(ShmTransportTest, HugepageRejectsUnalignedLength) {
    ShmTransport transport;
    SharedMemoryOptions opt;
    opt.use_hugepage = true;
    opt.hugepage_size = SharedMemoryOptions::kHugepage2MB;
    opt.hugetlbfs_path = "/tmp/mooncake_hugepages_2m";
    opt.populate = false;
    EXPECT_EQ(transport.allocateSharedMemory(4096, opt), nullptr);
}

TEST(ShmTransportTest, HugepageRejectsPageSizeMismatch) {
    auto mount_2m = FindHugetlbfsMount(SharedMemoryOptions::kHugepage2MB);
    if (!mount_2m) {
        GTEST_SKIP() << "No writable 2MB hugetlbfs mount";
    }
    // Request 1GB against a 2MB mount → must fail (no tmpfs fallback).
    ShmTransport transport;
    SharedMemoryOptions opt;
    opt.use_hugepage = true;
    opt.hugepage_size = SharedMemoryOptions::kHugepage1GB;
    opt.hugetlbfs_path = *mount_2m;
    opt.populate = false;
    EXPECT_EQ(
        transport.allocateSharedMemory(SharedMemoryOptions::kHugepage1GB, opt),
        nullptr);
}

TEST(ShmTransportTest, HugepageDoesNotFallbackToTmpfs) {
    ShmTransport transport;
    SharedMemoryOptions opt;
    opt.use_hugepage = true;
    opt.hugepage_size = SharedMemoryOptions::kHugepage2MB;
    opt.hugetlbfs_path = "/tmp/mooncake_not_a_hugetlbfs_mount";
    opt.populate = false;
    EXPECT_EQ(
        transport.allocateSharedMemory(SharedMemoryOptions::kHugepage2MB, opt),
        nullptr);
}

TEST(ShmTransportTest, HugepageRejectsRelativeMount) {
    ShmTransport transport;
    SharedMemoryOptions opt;
    opt.use_hugepage = true;
    opt.hugepage_size = SharedMemoryOptions::kHugepage2MB;
    opt.hugetlbfs_path = "hugepages";
    opt.populate = false;
    EXPECT_EQ(
        transport.allocateSharedMemory(SharedMemoryOptions::kHugepage2MB, opt),
        nullptr);
}

TEST(ShmTransportTest, HugepageRejectsDotDotMount) {
    ShmTransport transport;
    SharedMemoryOptions opt;
    opt.use_hugepage = true;
    opt.hugepage_size = SharedMemoryOptions::kHugepage2MB;
    opt.hugetlbfs_path = "/dev/hugepages/../hugepages";
    opt.populate = false;
    EXPECT_EQ(
        transport.allocateSharedMemory(SharedMemoryOptions::kHugepage2MB, opt),
        nullptr);
}

TEST(ShmTransportTest, RelocateRejectsTraversalFilesystemPath) {
    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    addPeerSegment(*metadata, "/dev/hugepages/../../tmp/mooncake_poison",
                   kRemoteAddress, 4096);

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    uint64_t address = kRemoteAddress;
    EXPECT_FALSE(
        ShmTransportTestPeer::relocate(transport, address, 4096, kPeerSegmentId)
            .ok());
}

TEST(ShmTransportTest, RelocateRejectsNonHugetlbfsFilesystemPath) {
    char tmpl[] = "/tmp/mooncake_XXXXXX";
    int fd = mkstemp(tmpl);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(ftruncate(fd, 4096), 0);
    close(fd);

    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    addPeerSegment(*metadata, tmpl, kRemoteAddress, 4096);

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    uint64_t address = kRemoteAddress;
    EXPECT_FALSE(
        ShmTransportTestPeer::relocate(transport, address, 4096, kPeerSegmentId)
            .ok());
    unlink(tmpl);
}

#ifndef ENABLE_MULTI_PROTOCOL
TEST(ShmTransportTest, InstallReplacesNonShmProtocol) {
    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = "127.0.0.1:19000";
    desc->protocol = "tcp";
    metadata->addLocalSegment(LOCAL_SEGMENT_ID, desc->name, std::move(desc));

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);
    auto installed = metadata->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_TRUE(installed);
    EXPECT_EQ(installed->protocol, "shm");
}
#endif

#ifdef ENABLE_MULTI_PROTOCOL
TEST(ShmTransportTest, InstallDoesNotTreatUbshmemAsShm) {
    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = "127.0.0.1:19000";
    desc->protocol = "ubshmem";
    metadata->addLocalSegment(LOCAL_SEGMENT_ID, desc->name, std::move(desc));

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);
    auto installed = metadata->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_TRUE(installed);
    EXPECT_EQ(installed->protocol, "ubshmem,shm");
}
#endif

class ShmRoutingTest : public ::testing::Test {
   protected:
    static constexpr uint64_t kRemoteAddr = 0x10000000;

    void SetUp() override {
        metadata_ = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
        local_name_ = "127.0.0.1:19000";
        multi_ = std::make_unique<MultiTransport>(metadata_, local_name_);
        ASSERT_NE(multi_->installTransport("shm", nullptr), nullptr);
        shm_ = multi_->getTransport("shm");
        ASSERT_NE(shm_, nullptr);
    }

    void AddBuffer(TransferMetadata::SegmentDesc& desc,
                   const std::string& shm_name,
                   const std::string& buffer_protocol,
                   uint64_t addr = kRemoteAddr, uint64_t length = 4096) {
        TransferMetadata::BufferDesc buffer;
        buffer.name = "cpu:0";
        buffer.addr = addr;
        buffer.length = length;
        buffer.shm_name = shm_name;
#ifdef ENABLE_MULTI_PROTOCOL
        buffer.protocol = buffer_protocol;
#else
        (void)buffer_protocol;
#endif
        desc.buffers.push_back(buffer);
    }

    Transport::SegmentID AddPeer(const std::string& segment_name,
                                 const std::string& shm_name,
                                 const std::string& protocol = "shm",
                                 const std::string& buffer_protocol = "") {
        auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
        desc->name = segment_name;
        desc->protocol = protocol;
        AddBuffer(*desc, shm_name,
                  buffer_protocol.empty() ? protocol : buffer_protocol);
        const Transport::SegmentID id = next_segment_id_++;
        metadata_->addLocalSegment(id, segment_name, std::move(desc));
        return id;
    }

    Transport::TransferRequest MakeWrite(
        Transport::SegmentID id, uint64_t target_offset = kRemoteAddr) const {
        Transport::TransferRequest request;
        request.opcode = Transport::TransferRequest::WRITE;
        request.source = nullptr;
        request.target_id = id;
        request.target_offset = target_offset;
        request.length = 64;
        return request;
    }

    std::shared_ptr<TransferMetadata> metadata_;
    std::string local_name_;
    std::unique_ptr<MultiTransport> multi_;
    Transport* shm_{nullptr};
    Transport::SegmentID next_segment_id_{10};
};

TEST_F(ShmRoutingTest, SameHostSelectsShm) {
    auto id = AddPeer("127.0.0.1:19001", "mooncake_1_abcdefgh");
    auto request = MakeWrite(id);
    Transport* transport = nullptr;
    auto status =
        MultiTransportTestPeer::selectTransport(*multi_, request, transport);
    EXPECT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(transport, shm_);
}

#ifndef ENABLE_MULTI_PROTOCOL
TEST_F(ShmRoutingTest, CrossHostStillSelectsShmWithoutMultiProtocol) {
    auto id = AddPeer("10.0.0.2:19001", "mooncake_1_abcdefgh");
    auto request = MakeWrite(id);
    Transport* transport = nullptr;
    auto status =
        MultiTransportTestPeer::selectTransport(*multi_, request, transport);
    EXPECT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(transport, shm_);
}
#endif

#ifdef ENABLE_MULTI_PROTOCOL
TEST_F(ShmRoutingTest, SameHostShmBeatsTcp) {
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = "127.0.0.1:19001";
    desc->protocol = "tcp,shm";
    AddBuffer(*desc, "", "tcp");
    AddBuffer(*desc, "mooncake_1_abcdefgh", "shm");
    const auto id = next_segment_id_++;
    metadata_->addLocalSegment(id, desc->name, std::move(desc));

    auto request = MakeWrite(id);
    Transport* transport = nullptr;
    auto status =
        MultiTransportTestPeer::selectTransport(*multi_, request, transport);
    EXPECT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(transport, shm_);
}

TEST_F(ShmRoutingTest, CrossHostSkipsShm) {
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = "10.0.0.2:19001";
    desc->protocol = "tcp,shm";
    AddBuffer(*desc, "", "tcp");
    AddBuffer(*desc, "mooncake_1_abcdefgh", "shm");
    const auto id = next_segment_id_++;
    metadata_->addLocalSegment(id, desc->name, std::move(desc));

    auto request = MakeWrite(id);
    Transport* transport = nullptr;
    auto status =
        MultiTransportTestPeer::selectTransport(*multi_, request, transport);
    EXPECT_TRUE(status.IsNotSupportedTransport()) << status.ToString();
    EXPECT_NE(transport, shm_);
}

TEST_F(ShmRoutingTest, TcpOnlyBufferDoesNotSelectShm) {
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = "127.0.0.1:19001";
    desc->protocol = "tcp,shm";
    AddBuffer(*desc, "", "tcp");
    const auto id = next_segment_id_++;
    metadata_->addLocalSegment(id, desc->name, std::move(desc));

    auto request = MakeWrite(id);
    Transport* transport = nullptr;
    auto status =
        MultiTransportTestPeer::selectTransport(*multi_, request, transport);
    EXPECT_TRUE(status.IsNotSupportedTransport()) << status.ToString();
    EXPECT_NE(transport, shm_);
}

TEST_F(ShmRoutingTest, HipBufferDoesNotSelectShm) {
    auto id =
        AddPeer("127.0.0.1:19001", "mooncake_1_abcdefgh", "tcp,hip", "hip");
    auto request = MakeWrite(id);
    Transport* transport = nullptr;
    auto status =
        MultiTransportTestPeer::selectTransport(*multi_, request, transport);
    EXPECT_TRUE(status.IsNotSupportedTransport()) << status.ToString();
    EXPECT_NE(transport, shm_);
}
#endif

TEST_F(ShmRoutingTest, HomogeneousProtocolAllowsReuse) {
    auto id = AddPeer("127.0.0.1:19001", "mooncake_1_abcdefgh");
    auto request = MakeWrite(id);
    Transport* transport = nullptr;
    bool allows_reuse = false;
    auto status = MultiTransportTestPeer::selectTransport(
        *multi_, request, transport, &allows_reuse);
    EXPECT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(transport, shm_);
    EXPECT_TRUE(allows_reuse);
}

#ifdef ENABLE_MULTI_PROTOCOL
TEST_F(ShmRoutingTest, CommaProtocolDisablesReuse) {
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = "127.0.0.1:19001";
    desc->protocol = "tcp,shm";
    AddBuffer(*desc, "", "tcp");
    AddBuffer(*desc, "mooncake_1_abcdefgh", "shm");
    const auto id = next_segment_id_++;
    metadata_->addLocalSegment(id, desc->name, std::move(desc));

    auto request = MakeWrite(id);
    Transport* transport = nullptr;
    bool allows_reuse = true;
    auto status = MultiTransportTestPeer::selectTransport(
        *multi_, request, transport, &allows_reuse);
    EXPECT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(transport, shm_);
    EXPECT_FALSE(allows_reuse);
}
#endif

TEST_F(ShmRoutingTest, InvalidSegmentClearsReuse) {
    auto request = MakeWrite(9999);
    Transport* transport = nullptr;
    bool allows_reuse = true;
    auto status = MultiTransportTestPeer::selectTransport(
        *multi_, request, transport, &allows_reuse);
    EXPECT_FALSE(status.ok());
    EXPECT_FALSE(allows_reuse);
}

TEST_F(ShmRoutingTest, ReuseLoopMatchesPerRequestSelect) {
    auto first = AddPeer("127.0.0.1:19001", "mooncake_1_abcdefgh");
    auto second = AddPeer("127.0.0.1:19002", "mooncake_2_abcdefgh");
    const std::vector<Transport::TransferRequest> entries = {
        MakeWrite(first), MakeWrite(first), MakeWrite(second),
        MakeWrite(first)};

    std::vector<Transport*> got;
    auto status =
        MultiTransportTestPeer::selectTransports(*multi_, entries, got);
    ASSERT_TRUE(status.ok()) << status.ToString();
    ASSERT_EQ(got.size(), entries.size());
    for (size_t i = 0; i < entries.size(); ++i) {
        Transport* expected = nullptr;
        auto per_request = MultiTransportTestPeer::selectTransport(
            *multi_, entries[i], expected);
        ASSERT_TRUE(per_request.ok()) << per_request.ToString();
        EXPECT_EQ(got[i], expected) << "index " << i;
        EXPECT_EQ(got[i], shm_);
    }
}

TEST_F(ShmRoutingTest, ReuseLoopDoesNotReuseUnsupportedTarget) {
    auto first = AddPeer("127.0.0.1:19001", "mooncake_1_abcdefgh");
    auto second = AddPeer("127.0.0.1:19002", "mooncake_2_abcdefgh", "rdma");
    const std::vector<Transport::TransferRequest> entries = {
        MakeWrite(first), MakeWrite(first), MakeWrite(second)};

    std::vector<Transport*> got;
    auto status =
        MultiTransportTestPeer::selectTransports(*multi_, entries, got);
    EXPECT_TRUE(status.IsNotSupportedTransport()) << status.ToString();
    EXPECT_EQ(got.size(), 2u);
    EXPECT_EQ(got[0], shm_);
    EXPECT_EQ(got[1], shm_);
}

#ifdef ENABLE_MULTI_PROTOCOL
TEST_F(ShmRoutingTest, ReuseLoopDoesNotSkipMixedProtocolOffsets) {
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = "127.0.0.1:19001";
    desc->protocol = "tcp,shm";
    AddBuffer(*desc, "", "tcp", kRemoteAddr);
    AddBuffer(*desc, "mooncake_1_abcdefgh", "shm", kRemoteAddr + 4096);
    const auto id = next_segment_id_++;
    metadata_->addLocalSegment(id, desc->name, std::move(desc));

    const std::vector<Transport::TransferRequest> entries = {
        MakeWrite(id, kRemoteAddr + 4096), MakeWrite(id, kRemoteAddr)};
    std::vector<Transport*> got;
    auto status =
        MultiTransportTestPeer::selectTransports(*multi_, entries, got);
    EXPECT_TRUE(status.IsNotSupportedTransport()) << status.ToString();
    EXPECT_EQ(got.size(), 1u);
    EXPECT_EQ(got[0], shm_);
}
#endif


TEST(ShmTransportTest, SubmitTransferNullPointerIsAtomicAndBatchFreeable) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    ScopedShmFile shm_file(page_size);
    std::memset(shm_file.addr(), 0x11, page_size);

    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    addPeerSegment(*metadata, shm_file.name(), kRemoteAddress, page_size);

    ShmTransport transport;
    std::string local = "127.0.0.1:19000";
    ASSERT_EQ(ShmTransportTestPeer::install(transport, local, metadata), 0);

    std::vector<char> src(page_size, 0x22);
    Transport::TransferRequest ok;
    ok.opcode = Transport::TransferRequest::WRITE;
    ok.source = src.data();
    ok.target_id = kPeerSegmentId;
    ok.target_offset = kRemoteAddress;
    ok.length = page_size;

    Transport::TransferRequest bad_null = ok;
    bad_null.source = nullptr;

    // {ok, bad_null} must not partially copy ok or leak the batch.
    auto batch1 = transport.allocateBatchID(2);
    ASSERT_NE(batch1, static_cast<Transport::BatchID>(ERR_MEMORY));
    auto st1 = transport.submitTransfer(batch1, {ok, bad_null});
    EXPECT_TRUE(st1.IsInvalidArgument()) << st1.ToString();
    EXPECT_EQ(static_cast<unsigned char*>(shm_file.addr())[0], 0x11);
    EXPECT_TRUE(transport.freeBatchID(batch1).ok());

    // {bad_null, ok} must not leave trailing tasks unfinished (BatchBusy).
    auto batch2 = transport.allocateBatchID(2);
    ASSERT_NE(batch2, static_cast<Transport::BatchID>(ERR_MEMORY));
    auto st2 = transport.submitTransfer(batch2, {bad_null, ok});
    EXPECT_TRUE(st2.IsInvalidArgument()) << st2.ToString();
    EXPECT_EQ(static_cast<unsigned char*>(shm_file.addr())[0], 0x11);
    EXPECT_TRUE(transport.freeBatchID(batch2).ok());
}

TEST_F(ShmRoutingTest, SubmitTransferTaskNullPointerFailsAllTasksAtomically) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    ScopedShmFile shm_file(page_size);
    std::memset(shm_file.addr(), 0x33, page_size);
    const auto peer_id = AddPeer("127.0.0.1:19099", shm_file.name());

    std::vector<char> src(page_size, 0x55);
    Transport::TransferRequest ok;
    ok.opcode = Transport::TransferRequest::WRITE;
    ok.source = src.data();
    ok.target_id = peer_id;
    ok.target_offset = kRemoteAddr;
    ok.length = page_size;

    Transport::TransferRequest bad_null = ok;
    bad_null.source = nullptr;

    // {bad_null, ok}: trailing task must be marked failed so batch is freeable.
    auto batch1 = multi_->allocateBatchID(2);
    ASSERT_NE(batch1, static_cast<Transport::BatchID>(ERR_MEMORY));
    auto st1 = multi_->submitTransfer(batch1, {bad_null, ok});
    EXPECT_TRUE(st1.IsInvalidArgument()) << st1.ToString();
    EXPECT_EQ(static_cast<unsigned char*>(shm_file.addr())[0], 0x33);
    for (size_t i = 0; i < 2; ++i) {
        Transport::TransferStatus ts;
        ASSERT_TRUE(multi_->getTransferStatus(batch1, i, ts).ok());
        EXPECT_EQ(ts.s, Transport::TransferStatusEnum::FAILED) << "task " << i;
    }
    EXPECT_TRUE(multi_->freeBatchID(batch1).ok());

    // {ok, bad_null}: must fail atomically without copying ok into peer SHM.
    auto batch2 = multi_->allocateBatchID(2);
    ASSERT_NE(batch2, static_cast<Transport::BatchID>(ERR_MEMORY));
    auto st2 = multi_->submitTransfer(batch2, {ok, bad_null});
    EXPECT_TRUE(st2.IsInvalidArgument()) << st2.ToString();
    EXPECT_EQ(static_cast<unsigned char*>(shm_file.addr())[0], 0x33);
    for (size_t i = 0; i < 2; ++i) {
        Transport::TransferStatus ts;
        ASSERT_TRUE(multi_->getTransferStatus(batch2, i, ts).ok());
        EXPECT_EQ(ts.s, Transport::TransferStatusEnum::FAILED) << "task " << i;
    }
    EXPECT_TRUE(multi_->freeBatchID(batch2).ok());
}

}  // namespace mooncake
