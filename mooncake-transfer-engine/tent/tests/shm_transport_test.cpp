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

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "tent/common/config.h"
#include "tent/runtime/control_plane.h"
#include "tent/transport/shm/shm_transport.h"

#ifdef __linux__
namespace {
struct ShmReleaseCalls {
    void* addr;
    const char* path;
    bool fail_unlink = false;
    bool fail_unmap = false;
    int unlinks = 0;
    int unmaps = 0;
    size_t unmapped_size = 0;
    std::function<void()> after_unmap{};

    bool shouldFailUnlink(const char* name) {
        if (std::strcmp(name, path) != 0) return false;
        ++unlinks;
        return std::exchange(fail_unlink, false);
    }
};

thread_local ShmReleaseCalls* release_calls = nullptr;
thread_local void* next_mmap_address = nullptr;
}  // namespace

extern "C" int __real_shm_unlink(const char* path);
extern "C" int __real_unlink(const char* path);
extern "C" int __real_munmap(void* addr, size_t size);
extern "C" void* __real_mmap(void* addr, size_t size, int prot, int flags,
                             int fd, off_t offset);

extern "C" void* __wrap_mmap(void* addr, size_t size, int prot, int flags,
                             int fd, off_t offset) {
    if (next_mmap_address && !addr && flags == MAP_SHARED) {
        addr = std::exchange(next_mmap_address, nullptr);
        flags |= MAP_FIXED_NOREPLACE;
    }
    return __real_mmap(addr, size, prot, flags, fd, offset);
}

extern "C" int __wrap_shm_unlink(const char* path) {
    if (release_calls && release_calls->shouldFailUnlink(path)) {
        errno = EACCES;
        return -1;
    }
    return __real_shm_unlink(path);
}

extern "C" int __wrap_unlink(const char* path) {
    if (release_calls && release_calls->shouldFailUnlink(path)) {
        errno = EACCES;
        return -1;
    }
    return __real_unlink(path);
}

extern "C" int __wrap_munmap(void* addr, size_t size) {
    if (release_calls && addr == release_calls->addr) {
        ++release_calls->unmaps;
        if (std::exchange(release_calls->fail_unmap, false)) {
            errno = EINVAL;
            return -1;
        }
        int result = __real_munmap(addr, size);
        if (result == 0) {
            release_calls->unmapped_size = size;
            if (release_calls->after_unmap) release_calls->after_unmap();
        }
        return result;
    }
    return __real_munmap(addr, size);
}
#endif

namespace mooncake {
namespace tent {

class ShmTransportTestPeer {
   public:
    static Status relocate(ShmTransport& transport, uint64_t& address,
                           uint64_t length, SegmentID target_id) {
        ShmTransport::ResolvedTarget target{address};
        auto status =
            transport.relocateSharedMemoryAddress(target, length, target_id);
        address = target.addr;
        return status;
    }

    static size_t mappingCount(ShmTransport& transport, SegmentID target_id) {
        RWSpinlock::ReadGuard guard(transport.relocate_lock_);
        auto it = transport.relocate_map_.find(target_id);
        return it == transport.relocate_map_.end() ? 0 : it->second.size();
    }

    static bool hasTarget(ShmTransport& transport, SegmentID target_id) {
        RWSpinlock::ReadGuard guard(transport.relocate_lock_);
        return transport.relocate_map_.find(target_id) !=
               transport.relocate_map_.end();
    }

    static void* createSharedMemory(ShmTransport& transport,
                                    const std::string& path, size_t size) {
        return transport.createSharedMemory(path, size);
    }

#if defined(USE_SUNRISE) && !defined(USE_CUDA) && !defined(USE_HIP)
    static bool canCopyOnCpu(ShmTransport& transport, const Request& request) {
        return transport.canCopyOnCpu(request, {request.target_offset});
    }

    static void expectAliasedMappingUsesPlatform(ShmTransport& transport,
                                                 const Request& request) {
        const auto backing =
            transport.localBackingFile(request.source, request.length);
        ASSERT_TRUE(backing.has_value());

        auto resolve = [&](ShmTransport::ResolvedTarget& target) {
            // Provide the peer's buffer description from the local fixture,
            // while evaluating the request as a peer copy.
            auto status = transport.relocateSharedMemoryAddress(
                target, request.length, LOCAL_SEGMENT_ID);
            ASSERT_TRUE(status.ok()) << status.ToString();
            ASSERT_TRUE(target.backing.has_value());
            EXPECT_EQ(*target.backing, *backing);
            EXPECT_NE(target.addr, request.target_offset);
            EXPECT_FALSE(transport.canCopyOnCpu(request, target));
        };

        ShmTransport::ResolvedTarget first{request.target_offset};
        {
            SCOPED_TRACE("first lookup");
            ASSERT_NO_FATAL_FAILURE(resolve(first));
        }
        ShmTransport::ResolvedTarget cached{request.target_offset};
        {
            SCOPED_TRACE("cached lookup");
            ASSERT_NO_FATAL_FAILURE(resolve(cached));
        }
        EXPECT_EQ(cached.addr, first.addr);
    }
#endif
};

namespace {

class ScopedShmFile {
   public:
    explicit ScopedShmFile(size_t length)
        : name_("/mooncake_tent_shm_test_" + std::to_string(getpid())),
          length_(length) {
        shm_unlink(name_.c_str());
        fd_ = shm_open(name_.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
        EXPECT_GE(fd_, 0);
        if (fd_ >= 0) {
            EXPECT_EQ(ftruncate(fd_, length_), 0);
        }
    }

    ~ScopedShmFile() {
        if (fd_ >= 0) close(fd_);
        shm_unlink(name_.c_str());
    }

    const std::string& name() const { return name_; }

   private:
    std::string name_;
    size_t length_;
    int fd_{-1};
};

Status installLocalSegmentWithShm(ControlService& metadata,
                                  const std::string& shm_path,
                                  uint64_t remote_addr, size_t length) {
    return metadata.segmentManager().updateLocal(
        [&](SegmentDesc& segment) -> Status {
            segment.name = "shm_test_segment";
            segment.machine_id = "shm_test_machine";
            segment.type = SegmentType::Memory;
            auto& memory = std::get<MemorySegmentDesc>(segment.detail);
            memory.buffers.clear();
            BufferDesc buffer;
            buffer.addr = remote_addr;
            buffer.length = length;
            buffer.location = "cpu:0";
            buffer.shm_path = shm_path;
            memory.buffers.push_back(std::move(buffer));
            return Status::OK();
        });
}

#ifdef __linux__
class ShmReleaseTest : public ::testing::TestWithParam<bool> {
   protected:
    void SetUp() override {
        if (GetParam()) {
            char dir[] = "/tmp/mooncake_shm_release_XXXXXX";
            ASSERT_NE(mkdtemp(dir), nullptr);
            directory_ = dir;
        }
        auto conf = std::make_shared<Config>();
        conf->set("transports/shm/cxl_mount_path", directory_);
        metadata_ = std::make_shared<ControlService>("p2p", "", nullptr);
        std::string name = "shm_release_test";
        ASSERT_TRUE(transport_.install(name, metadata_, nullptr, conf).ok());
        const long page_size = sysconf(_SC_PAGESIZE);
        ASSERT_GT(page_size, 0);
        size_ = 2 * static_cast<size_t>(page_size);
        options_.location = "cpu:0";
        ASSERT_TRUE(
            transport_.allocateLocalMemory(&addr_, size_, options_).ok());
        path_ = directory_.empty() ? options_.shm_path
                                   : directory_ + "/" + options_.shm_path;
        calls_ = {addr_, path_.c_str()};
        release_calls = &calls_;
    }

    void TearDown() override {
        release_calls = nullptr;
        // Reclaim the test's resources even if the transport lost its record.
        if (addr_ && calls_.unmapped_size < size_) {
            munmap(static_cast<char*>(addr_) + calls_.unmapped_size,
                   size_ - calls_.unmapped_size);
        }
        if (!path_.empty()) removeBackingName();
        if (!directory_.empty()) rmdir(directory_.c_str());
    }

    int removeBackingName() {
        return directory_.empty() ? shm_unlink(path_.c_str())
                                  : unlink(path_.c_str());
    }

    std::shared_ptr<ControlService> metadata_;
    ShmTransport transport_;
    MemoryOptions options_;
    void* addr_ = nullptr;
    size_t size_ = 0;
    std::string directory_;
    std::string path_;
    ShmReleaseCalls calls_{};
};

#if defined(USE_SUNRISE) && !defined(USE_CUDA) && !defined(USE_HIP)
TEST_P(ShmReleaseTest, CopiesOverlappingInteriorRanges) {
    auto* bytes = static_cast<char*>(addr_);
    Request request{};
    request.source = bytes + 1;
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset = reinterpret_cast<uint64_t>(bytes + 2);
    request.length = 4;
    ShmSubBatch batch;
    batch.max_size = 2;
    auto copy = [&](Request::OpCode opcode, const char* expected) {
        std::memcpy(bytes, "abcdef", 6);
        request.opcode = opcode;
        const int task_id = batch.size();
        ASSERT_TRUE(transport_.submitTransferTasks(&batch, {request}).ok());
        TransferStatus status;
        ASSERT_TRUE(transport_.getTransferStatus(&batch, task_id, status).ok());
        EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
        EXPECT_EQ(std::string(bytes, 6), expected);
    };
    copy(Request::WRITE, "abbcde");
    copy(Request::READ, "acdeff");
}

TEST_P(ShmReleaseTest, CpuCopyRequiresCompleteHostRanges) {
    auto* bytes = static_cast<char*>(addr_);
    Request request{};
    request.source = bytes + 1;
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset = reinterpret_cast<uint64_t>(bytes + 2);
    request.length = size_ - 2;
    EXPECT_TRUE(ShmTransportTestPeer::canCopyOnCpu(transport_, request));

    ++request.length;
    EXPECT_FALSE(ShmTransportTestPeer::canCopyOnCpu(transport_, request));
    --request.length;
    char unknown = 0;
    request.source = &unknown;
    request.length = 1;
    EXPECT_FALSE(ShmTransportTestPeer::canCopyOnCpu(transport_, request));

    request.source = bytes + 1;
    request.target_id = LOCAL_SEGMENT_ID + 1;
    EXPECT_FALSE(ShmTransportTestPeer::canCopyOnCpu(transport_, request));
}

TEST_P(ShmReleaseTest, AliasedPeerMappingUsesPlatform) {
    const auto base = reinterpret_cast<uint64_t>(addr_);
    ASSERT_TRUE(
        installLocalSegmentWithShm(*metadata_, options_.shm_path, base, size_)
            .ok());
    Request request{};
    request.source = static_cast<char*>(addr_) + 1;
    request.target_id = LOCAL_SEGMENT_ID + 1;
    request.target_offset = base + 1;
    request.length = size_ - 1;
    ShmTransportTestPeer::expectAliasedMappingUsesPlatform(transport_, request);
}
#endif

TEST_P(ShmReleaseTest, FreeRequiresOriginalAllocationSize) {
    EXPECT_TRUE(
        transport_.freeLocalMemory(addr_, size_ / 2).IsInvalidArgument());
    EXPECT_EQ(calls_.unlinks, 0);
    EXPECT_EQ(calls_.unmaps, 0);
    EXPECT_TRUE(transport_.freeLocalMemory(addr_, size_).ok());
}

TEST_P(ShmReleaseTest, FreeRetriesFailedUnlink) {
    calls_.fail_unlink = true;
    EXPECT_TRUE(transport_.freeLocalMemory(addr_, size_).IsInternalError());
    EXPECT_EQ(calls_.unlinks, 1);
    EXPECT_EQ(calls_.unmaps, 0);

    BufferDesc desc;
    desc.addr = reinterpret_cast<uint64_t>(addr_);
    desc.length = size_;
    EXPECT_TRUE(transport_.addMemoryBuffer(desc, options_).IsInvalidArgument());
    EXPECT_TRUE(desc.shm_path.empty());

    EXPECT_TRUE(transport_.freeLocalMemory(addr_, size_).ok());
    EXPECT_EQ(calls_.unlinks, 2);
    EXPECT_EQ(calls_.unmaps, 1);
}

TEST_P(ShmReleaseTest, FreeRetriesFailedUnmapWithoutUnlinkingAgain) {
    calls_.fail_unmap = true;
    EXPECT_TRUE(transport_.freeLocalMemory(addr_, size_).IsInternalError());
    EXPECT_EQ(calls_.unlinks, 1);
    EXPECT_EQ(calls_.unmaps, 1);

    BufferDesc desc;
    desc.addr = reinterpret_cast<uint64_t>(addr_);
    desc.length = size_;
    EXPECT_TRUE(transport_.addMemoryBuffer(desc, options_).IsInvalidArgument());
    EXPECT_TRUE(desc.shm_path.empty());

    EXPECT_TRUE(transport_.freeLocalMemory(addr_, size_).ok());
    EXPECT_EQ(calls_.unlinks, 1);
    EXPECT_EQ(calls_.unmaps, 2);
}

TEST_P(ShmReleaseTest, FreeAcceptsAlreadyAbsentBackingName) {
    ASSERT_EQ(removeBackingName(), 0);
    EXPECT_TRUE(transport_.freeLocalMemory(addr_, size_).ok());
    EXPECT_EQ(calls_.unmaps, 1);
}

TEST(ShmTransportTest, FreePreservesNewAllocationAtReusedAddress) {
    const long page_size = sysconf(_SC_PAGESIZE);
    ASSERT_GT(page_size, 0);
    const auto size = static_cast<size_t>(page_size);
    ShmTransport transport;
    MemoryOptions original;
    original.location = "cpu:0";
    void* addr = nullptr;
    ASSERT_TRUE(transport.allocateLocalMemory(&addr, size, original).ok());

    MemoryOptions replacement;
    replacement.location = "cpu:0";
    void* reused_addr = nullptr;
    ShmReleaseCalls calls{addr, original.shm_path.c_str()};
    calls.after_unmap = [&] {
        // Register the new mapping before the old free can erase its record.
        next_mmap_address = addr;
        EXPECT_TRUE(
            transport.allocateLocalMemory(&reused_addr, size, replacement)
                .ok());
        next_mmap_address = nullptr;
    };
    release_calls = &calls;
    const auto status = transport.freeLocalMemory(addr, size);
    release_calls = nullptr;
    EXPECT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(reused_addr, addr);

    if (reused_addr) {
        const auto free_status = transport.freeLocalMemory(reused_addr, size);
        EXPECT_TRUE(free_status.ok()) << free_status.ToString();
        if (!free_status.ok()) {
            munmap(reused_addr, size);
            shm_unlink(replacement.shm_path.c_str());
        }
    } else if (!status.ok()) {
        if (!calls.unmapped_size) munmap(addr, size);
        shm_unlink(original.shm_path.c_str());
    }
}

INSTANTIATE_TEST_SUITE_P(Backing, ShmReleaseTest, ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& info) {
                             return info.param ? "File" : "Posix";
                         });
#endif

TEST(ShmTransportTest, SharesAndReleasesRelocationAcrossThreads) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    constexpr uint64_t kRemoteAddress = 0x10000000;
    constexpr size_t kThreadCount = 8;
    ScopedShmFile shm_file(page_size);

    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(installLocalSegmentWithShm(*metadata, shm_file.name(),
                                           kRemoteAddress, page_size)
                    .ok());

    ShmTransport transport;
    std::string local_segment_name = "shm_test_segment";
    ASSERT_TRUE(transport
                    .install(local_segment_name, metadata, nullptr,
                             std::make_shared<Config>())
                    .ok());

    uint64_t missing_address = kRemoteAddress + page_size;
    EXPECT_TRUE(ShmTransportTestPeer::relocate(transport, missing_address,
                                               page_size, LOCAL_SEGMENT_ID)
                    .IsNeedsRefreshCache());
    EXPECT_FALSE(ShmTransportTestPeer::hasTarget(transport, LOCAL_SEGMENT_ID));

    std::atomic<size_t> ready{0};
    std::atomic<bool> start{false};
    std::vector<uint64_t> relocated(kThreadCount, kRemoteAddress);
    std::vector<uint8_t> succeeded(kThreadCount, 0);
    std::vector<std::thread> threads;
    threads.reserve(kThreadCount);
    for (size_t i = 0; i < kThreadCount; ++i) {
        threads.emplace_back([&, i] {
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            succeeded[i] =
                ShmTransportTestPeer::relocate(transport, relocated[i],
                                               page_size, LOCAL_SEGMENT_ID)
                    .ok();
        });
    }
    while (ready.load(std::memory_order_acquire) != kThreadCount) {
        std::this_thread::yield();
    }
    start.store(true, std::memory_order_release);
    for (auto& thread : threads) thread.join();

    for (uint8_t success : succeeded) EXPECT_TRUE(success);
    for (uint64_t address : relocated) EXPECT_EQ(address, relocated.front());
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, LOCAL_SEGMENT_ID),
              1u);

    auto* mapped = reinterpret_cast<void*>(relocated.front());
    ASSERT_TRUE(transport.uninstall().ok());
    unsigned char residency = 0;
    errno = 0;
    EXPECT_EQ(mincore(mapped, page_size, &residency), -1);
    EXPECT_EQ(errno, ENOMEM);

    uint64_t address_after_uninstall = kRemoteAddress;
    EXPECT_TRUE(ShmTransportTestPeer::relocate(transport,
                                               address_after_uninstall,
                                               page_size, LOCAL_SEGMENT_ID)
                    .IsInvalidArgument());
}

// B1: consumer CXL path must not create a missing file (would SIGBUS later).
TEST(ShmTransportTest, CxlConsumerDoesNotCreateMissingFile) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    constexpr uint64_t kRemoteAddress = 0x20000000;

    char tmpl[] = "/tmp/mooncake_shm_cxl_XXXXXX";
    ASSERT_NE(mkdtemp(tmpl), nullptr);
    const std::string cxl_dir(tmpl);
    const std::string shm_name =
        "mooncake_cxl_missing_" + std::to_string(getpid());
    const std::string full_path = cxl_dir + "/" + shm_name;

    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(installLocalSegmentWithShm(*metadata, shm_name, kRemoteAddress,
                                           page_size)
                    .ok());

    auto conf = std::make_shared<Config>();
    conf->set("transports/shm/cxl_mount_path", cxl_dir);

    ShmTransport transport;
    std::string local_segment_name = "shm_test_segment";
    ASSERT_TRUE(
        transport.install(local_segment_name, metadata, nullptr, conf).ok());

    uint64_t address = kRemoteAddress;
    auto status = ShmTransportTestPeer::relocate(transport, address, page_size,
                                                 LOCAL_SEGMENT_ID);
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.IsInternalError());

    // The consumer must not have created the missing backing file.
    struct stat st;
    EXPECT_EQ(stat(full_path.c_str(), &st), -1);
    EXPECT_EQ(errno, ENOENT);

    ASSERT_TRUE(transport.uninstall().ok());
    EXPECT_EQ(rmdir(cxl_dir.c_str()), 0);
}

// Stale/truncated backing files must be rejected before mmap; otherwise
// access past EOF can SIGBUS even without O_CREAT.
TEST(ShmTransportTest, RejectsBackingFileShorterThanBuffer) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    constexpr uint64_t kRemoteAddress = 0x21000000;

    char tmpl[] = "/tmp/mooncake_shm_cxl_short_XXXXXX";
    ASSERT_NE(mkdtemp(tmpl), nullptr);
    const std::string cxl_dir(tmpl);
    const std::string shm_name =
        "mooncake_cxl_short_" + std::to_string(getpid());
    const std::string full_path = cxl_dir + "/" + shm_name;

    // Create a truncated backing file (half a page) while metadata claims
    // a full page.
    int fd = open(full_path.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(ftruncate(fd, page_size / 2), 0);
    close(fd);

    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(installLocalSegmentWithShm(*metadata, shm_name, kRemoteAddress,
                                           page_size)
                    .ok());

    auto conf = std::make_shared<Config>();
    conf->set("transports/shm/cxl_mount_path", cxl_dir);

    ShmTransport transport;
    std::string local_segment_name = "shm_test_segment";
    ASSERT_TRUE(
        transport.install(local_segment_name, metadata, nullptr, conf).ok());

    uint64_t address = kRemoteAddress;
    auto status = ShmTransportTestPeer::relocate(transport, address, page_size,
                                                 LOCAL_SEGMENT_ID);
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.IsInternalError());
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, LOCAL_SEGMENT_ID),
              0u);

    ASSERT_TRUE(transport.uninstall().ok());
    EXPECT_EQ(unlink(full_path.c_str()), 0);
    EXPECT_EQ(rmdir(cxl_dir.c_str()), 0);
}

// B2: creating with an existing name must not truncate the live object.
TEST(ShmTransportTest, CreateSharedMemoryDoesNotTruncateExisting) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    const std::string name = "mooncake_excl_test_" + std::to_string(getpid());
    shm_unlink(name.c_str());

    int fd = shm_open(name.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(ftruncate(fd, page_size), 0);
    void* existing =
        mmap(nullptr, page_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    ASSERT_NE(existing, MAP_FAILED);
    close(fd);
    std::memset(existing, 0xAB, page_size);

    ShmTransport transport;
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    std::string local_segment_name = "shm_test_segment";
    ASSERT_TRUE(transport
                    .install(local_segment_name, metadata, nullptr,
                             std::make_shared<Config>())
                    .ok());

    errno = 0;
    void* created =
        ShmTransportTestPeer::createSharedMemory(transport, name, page_size);
    EXPECT_EQ(created, nullptr);
    EXPECT_EQ(errno, EEXIST);

    // Existing mapping content must be intact (not truncated to zero).
    auto* bytes = static_cast<unsigned char*>(existing);
    EXPECT_EQ(bytes[0], 0xAB);
    EXPECT_EQ(bytes[page_size - 1], 0xAB);

    // allocateLocalMemory should still succeed by picking a different name.
    MemoryOptions options;
    options.location = "cpu:0";
    void* allocated = nullptr;
    ASSERT_TRUE(
        transport.allocateLocalMemory(&allocated, page_size, options).ok());
    ASSERT_NE(allocated, nullptr);
    EXPECT_NE(options.shm_path, name);
    ASSERT_TRUE(transport.freeLocalMemory(allocated, page_size).ok());

    munmap(existing, page_size);
    shm_unlink(name.c_str());
    ASSERT_TRUE(transport.uninstall().ok());
}

// NeedsRefreshCache must not munmap cached mappings: memcpy may still be
// in flight on a previously resolved address after the relocate lock is
// released (no transfer-level refcount/quiesce yet).
TEST(ShmTransportTest, NeedsRefreshCacheKeepsExistingMappings) {
    const size_t page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    constexpr uint64_t kRemoteAddress = 0x30000000;
    ScopedShmFile shm_file(page_size);

    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(installLocalSegmentWithShm(*metadata, shm_file.name(),
                                           kRemoteAddress, page_size)
                    .ok());

    ShmTransport transport;
    std::string local_segment_name = "shm_test_segment";
    ASSERT_TRUE(transport
                    .install(local_segment_name, metadata, nullptr,
                             std::make_shared<Config>())
                    .ok());

    uint64_t address = kRemoteAddress;
    ASSERT_TRUE(ShmTransportTestPeer::relocate(transport, address, page_size,
                                               LOCAL_SEGMENT_ID)
                    .ok());
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, LOCAL_SEGMENT_ID),
              1u);
    auto* mapped = reinterpret_cast<void*>(address);

    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([&](SegmentDesc& segment) -> Status {
                        auto& memory =
                            std::get<MemorySegmentDesc>(segment.detail);
                        memory.buffers.clear();
                        return Status::OK();
                    })
                    .ok());

    uint64_t missing_address = kRemoteAddress + page_size;
    auto status = ShmTransportTestPeer::relocate(transport, missing_address,
                                                 page_size, LOCAL_SEGMENT_ID);
    EXPECT_TRUE(status.IsNeedsRefreshCache());
    // Mapping must remain alive for any in-flight reader.
    EXPECT_EQ(ShmTransportTestPeer::mappingCount(transport, LOCAL_SEGMENT_ID),
              1u);
    EXPECT_TRUE(ShmTransportTestPeer::hasTarget(transport, LOCAL_SEGMENT_ID));

    unsigned char residency = 0;
    errno = 0;
    EXPECT_EQ(mincore(mapped, page_size, &residency), 0);

    ASSERT_TRUE(transport.uninstall().ok());
}

// Regression for the all-or-nothing submission contract: a mid-batch
// relocation failure (the second of three requests targets an unknown
// segment) must return an error without executing any transfer. The
// sub-batch must stay empty and the valid first request's data must not
// have been copied, otherwise the engine's submit-stage failover would
// execute the accepted prefix twice.
TEST(ShmTransportTest, SubmitIsAllOrNothingWhenRelocateFailsMidBatch) {
    constexpr size_t kLen = 16;
    constexpr SegmentID kUnknownSegment = 0x7fff;

    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ShmTransport transport;
    std::string local_segment_name = "shm_test_segment";
    ASSERT_TRUE(transport
                    .install(local_segment_name, metadata, nullptr,
                             std::make_shared<Config>())
                    .ok());

    Transport::SubBatchRef batch = nullptr;
    ASSERT_TRUE(transport.allocateSubBatch(batch, 8).ok());

    // Real destination memory for the valid requests; stays zeroed unless
    // a transfer executes despite the mid-batch failure.
    std::vector<uint8_t> target(kLen, 0);
    std::vector<uint8_t> source(kLen, 0xA5);
    auto makeRequest = [&](SegmentID target_id, uint64_t target_offset) {
        Request req;
        req.opcode = Request::WRITE;
        req.source = source.data();
        req.target_id = target_id;
        req.target_offset = target_offset;
        req.length = kLen;
        return req;
    };
    std::vector<Request> requests{
        makeRequest(LOCAL_SEGMENT_ID,
                    reinterpret_cast<uint64_t>(target.data())),
        // Unknown target segment: relocation fails fast with an error.
        makeRequest(kUnknownSegment, 0x1000),
        makeRequest(LOCAL_SEGMENT_ID,
                    reinterpret_cast<uint64_t>(target.data()))};

    auto status = transport.submitTransferTasks(batch, requests);
    EXPECT_FALSE(status.ok());

    // Nothing was accepted: the sub-batch is unchanged.
    auto* shm_batch = dynamic_cast<ShmSubBatch*>(batch);
    ASSERT_NE(shm_batch, nullptr);
    EXPECT_EQ(shm_batch->task_list.size(), 0u);
    TransferStatus ts{};
    EXPECT_FALSE(transport.getTransferStatus(batch, 0, ts).ok());

    // Nothing was executed: the target still reads as zeroed (the old
    // per-request loop would have already copied request 0's pattern).
    for (size_t i = 0; i < kLen; ++i) EXPECT_EQ(target[i], 0u);

    ASSERT_TRUE(transport.freeSubBatch(batch).ok());
    ASSERT_TRUE(transport.uninstall().ok());
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
